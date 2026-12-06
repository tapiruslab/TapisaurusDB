//! # Enterprise Row-Level Security (RLS) & Zero-Downtime Key Rotation (`KeyRing`)
//!
//! Provides multi-tenant isolation and live cryptographic key rotation:
//! - **`RlsEngine`:** Enforces per-collection tenant isolation (`tenant_id`) on reads and writes,
//!   automatically stamping tenant ownership and blocking cross-tenant data leakage.
//! - **`KeyRing`:** Versioned AES-256-GCM key ring supporting live `rotate_key()` with zero
//!   downtime — new writes encrypt under the latest `key_id` while historical ciphertexts
//!   continue decrypting seamlessly via their embedded `key_id`.

use std::collections::HashMap;
use std::sync::RwLock;

use serde::{Deserialize, Serialize};

use crate::auth::Role;
use crate::encryption::{Cipher, EncryptedData};

// ── Row-Level Security (RLS) & Multi-Tenant Isolation ────────────────────────

/// Authenticated caller security context evaluated against RLS policies.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TenantContext {
    pub tenant_id: String,
    pub username: String,
    pub role: Role,
}

impl TenantContext {
    pub fn new(tenant_id: impl Into<String>, username: impl Into<String>, role: Role) -> Self {
        Self {
            tenant_id: tenant_id.into(),
            username: username.into(),
            role,
        }
    }
}

/// Declarative Row-Level Security policy attached to a collection/table.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RlsPolicy {
    pub collection: String,
    pub tenant_field: String,
    pub enforce_on_read: bool,
    pub enforce_on_write: bool,
    pub admin_bypass: bool,
}

impl RlsPolicy {
    pub fn tenant_isolated(collection: impl Into<String>) -> Self {
        Self {
            collection: collection.into(),
            tenant_field: "tenant_id".to_string(),
            enforce_on_read: true,
            enforce_on_write: true,
            admin_bypass: false,
        }
    }
}

/// Thread-safe Row-Level Security policy registry and enforcer.
#[derive(Debug, Default)]
pub struct RlsEngine {
    policies: RwLock<HashMap<String, RlsPolicy>>,
}

impl RlsEngine {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register_policy(&self, policy: RlsPolicy) {
        if let Ok(mut guard) = self.policies.write() {
            guard.insert(policy.collection.clone(), policy);
        }
    }

    pub fn remove_policy(&self, collection: &str) -> bool {
        self.policies
            .write()
            .map(|mut g| g.remove(collection).is_some())
            .unwrap_or(false)
    }

    pub fn get_policy(&self, collection: &str) -> Option<RlsPolicy> {
        self.policies
            .read()
            .ok()
            .and_then(|g| g.get(collection).cloned())
    }

    /// Evaluate whether `ctx` is permitted to read `doc` in `collection`.
    pub fn can_read(&self, collection: &str, ctx: &TenantContext, doc: &serde_json::Value) -> bool {
        let Some(policy) = self.get_policy(collection) else {
            return true;
        };
        if !policy.enforce_on_read || (policy.admin_bypass && ctx.role == Role::Admin) {
            return true;
        }
        doc.get(&policy.tenant_field)
            .and_then(|v| v.as_str())
            .is_some_and(|tid| tid == ctx.tenant_id)
    }

    /// Filter a vector of JSON documents down to those visible to `ctx`.
    pub fn filter_readable(
        &self,
        collection: &str,
        ctx: &TenantContext,
        docs: Vec<serde_json::Value>,
    ) -> Vec<serde_json::Value> {
        let Some(policy) = self.get_policy(collection) else {
            return docs;
        };
        if !policy.enforce_on_read || (policy.admin_bypass && ctx.role == Role::Admin) {
            return docs;
        }
        docs.into_iter()
            .filter(|doc| {
                doc.get(&policy.tenant_field)
                    .and_then(|v| v.as_str())
                    .is_some_and(|tid| tid == ctx.tenant_id)
            })
            .collect()
    }

    /// Validate write ownership and automatically stamp `tenant_field` if absent.
    /// Rejects cross-tenant write spoofing with a clear authorization error.
    pub fn validate_and_stamp_write(
        &self,
        collection: &str,
        ctx: &TenantContext,
        doc: &mut serde_json::Value,
    ) -> Result<(), String> {
        let Some(policy) = self.get_policy(collection) else {
            return Ok(());
        };
        if !policy.enforce_on_write || (policy.admin_bypass && ctx.role == Role::Admin) {
            return Ok(());
        }
        let Some(obj) = doc.as_object_mut() else {
            return Err("RLS write enforcement requires a JSON object document".into());
        };
        match obj.get(&policy.tenant_field) {
            Some(existing) => {
                if existing.as_str() != Some(ctx.tenant_id.as_str()) {
                    return Err(format!(
                        "RLS violation on '{collection}': tenant '{}' cannot write row owned by '{}'",
                        ctx.tenant_id,
                        existing.as_str().unwrap_or("<non-string>")
                    ));
                }
            }
            None => {
                obj.insert(
                    policy.tenant_field.clone(),
                    serde_json::Value::String(ctx.tenant_id.clone()),
                );
            }
        }
        Ok(())
    }
}

// ── Zero-Downtime Cryptographic Key Rotation (`KeyRing`) ─────────────────────

/// Versioned AES-256-GCM ciphertext envelope identifying which key sealed it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VersionedCiphertext {
    pub key_id: u32,
    pub encrypted: EncryptedData,
}

/// Live AES-256-GCM key ring supporting zero-downtime key rotation and lazy re-encryption.
pub struct KeyRing {
    active_key_id: RwLock<u32>,
    ciphers: RwLock<HashMap<u32, Cipher>>,
}

impl KeyRing {
    /// Initialize a `KeyRing` with initial key version `1`.
    pub fn new(initial_key: [u8; 32]) -> Self {
        let mut map = HashMap::new();
        map.insert(1u32, Cipher::new(initial_key));
        Self {
            active_key_id: RwLock::new(1),
            ciphers: RwLock::new(map),
        }
    }

    pub fn from_passphrase(passphrase: &str) -> Self {
        let mut map = HashMap::new();
        map.insert(1u32, Cipher::from_passphrase(passphrase));
        Self {
            active_key_id: RwLock::new(1),
            ciphers: RwLock::new(map),
        }
    }

    pub fn active_key_id(&self) -> u32 {
        *self.active_key_id.read().unwrap()
    }

    pub fn key_count(&self) -> usize {
        self.ciphers.read().unwrap().len()
    }

    /// Install a brand-new 256-bit key as the active sealing key while retaining older keys
    /// for seamless zero-downtime decryption of historical data.
    pub fn rotate_key(&self, new_key: [u8; 32]) -> u32 {
        let mut active = self.active_key_id.write().unwrap();
        let mut map = self.ciphers.write().unwrap();
        let next_id = *active + 1;
        map.insert(next_id, Cipher::new(new_key));
        *active = next_id;
        next_id
    }

    /// Encrypt `plaintext` using the currently active `key_id`.
    pub fn encrypt(&self, plaintext: &[u8]) -> Result<VersionedCiphertext, String> {
        let kid = *self.active_key_id.read().unwrap();
        let map = self.ciphers.read().unwrap();
        let cipher = map
            .get(&kid)
            .ok_or_else(|| format!("Active key_id {kid} missing in KeyRing"))?;
        let encrypted = cipher.encrypt(plaintext)?;
        Ok(VersionedCiphertext {
            key_id: kid,
            encrypted,
        })
    }

    /// Decrypt `payload` transparently using the historical or active key matching `payload.key_id`.
    pub fn decrypt(&self, payload: &VersionedCiphertext) -> Result<Vec<u8>, String> {
        let map = self.ciphers.read().unwrap();
        let cipher = map
            .get(&payload.key_id)
            .ok_or_else(|| format!("Unknown key_id {} in KeyRing", payload.key_id))?;
        cipher.decrypt(&payload.encrypted)
    }

    /// Re-encrypt a historical ciphertext under the latest active key (for background rotation sweeps).
    pub fn rewrap(&self, payload: &VersionedCiphertext) -> Result<VersionedCiphertext, String> {
        let active = self.active_key_id();
        if payload.key_id == active {
            return Ok(payload.clone());
        }
        let plain = self.decrypt(payload)?;
        self.encrypt(&plain)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_rls_tenant_isolation_and_spoof_prevention() {
        let rls = RlsEngine::new();
        rls.register_policy(RlsPolicy::tenant_isolated("invoices"));

        let tenant_a = TenantContext::new("acme", "alice", Role::ReadWrite);
        let tenant_b = TenantContext::new("globex", "bob", Role::ReadWrite);

        let mut doc = serde_json::json!({ "amount": 500 });
        rls.validate_and_stamp_write("invoices", &tenant_a, &mut doc)
            .unwrap();
        assert_eq!(doc["tenant_id"], "acme");
        assert!(rls.can_read("invoices", &tenant_a, &doc));
        assert!(!rls.can_read("invoices", &tenant_b, &doc));

        // Cross-tenant write spoofing MUST be rejected
        let mut spoof = serde_json::json!({ "tenant_id": "acme", "amount": 9999 });
        assert!(rls
            .validate_and_stamp_write("invoices", &tenant_b, &mut spoof)
            .is_err());
    }

    #[test]
    fn test_zero_downtime_key_rotation_and_rewrap() {
        let ring = KeyRing::new([0x11u8; 32]);
        let ct_v1 = ring.encrypt(b"sensitive-patient-record").unwrap();
        assert_eq!(ct_v1.key_id, 1);

        // Rotate to key v2 without downtime
        let v2 = ring.rotate_key([0x22u8; 32]);
        assert_eq!(v2, 2);
        let ct_v2 = ring.encrypt(b"new-record").unwrap();
        assert_eq!(ct_v2.key_id, 2);

        // Both v1 and v2 decrypt seamlessly!
        assert_eq!(ring.decrypt(&ct_v1).unwrap(), b"sensitive-patient-record");
        assert_eq!(ring.decrypt(&ct_v2).unwrap(), b"new-record");

        // Rewrap upgrades v1 ciphertext to v2
        let upgraded = ring.rewrap(&ct_v1).unwrap();
        assert_eq!(upgraded.key_id, 2);
        assert_eq!(
            ring.decrypt(&upgraded).unwrap(),
            b"sensitive-patient-record"
        );
    }
}
