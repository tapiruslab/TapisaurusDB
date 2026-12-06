//! # SQL Common Table Expressions (`WITH` / `WITH RECURSIVE`) & Window Functions (`OVER (...)`)
//!
//! Pure Safe Rust parser and evaluator enabling full analytical SQL queries across
//! TapisaurusDB's REST, PostgreSQL (`5432`), and MySQL (`3306`) wire protocols:
//! - Non-recursive & `WITH RECURSIVE` CTEs (chained, with cycle/depth safety guard)
//! - Window functions: `ROW_NUMBER()`, `RANK()`, `DENSE_RANK()`, `SUM()`, `AVG()`, `COUNT()`,
//!   `MIN()`, `MAX()`, `LAG()`, `LEAD()` with `PARTITION BY` and multi-column `ORDER BY`.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use tapisaurus_core::document::model::{Document, Value};

use crate::ast::Statement;
use crate::executor::{DatabaseContext, QueryResult};
use crate::parser::parse_query;

/// Supported SQL window function kinds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum WindowFunc {
    RowNumber,
    Rank,
    DenseRank,
    Sum,
    Avg,
    Count,
    Min,
    Max,
    Lag,
    Lead,
}

/// Parsed `FUNC(arg) OVER (PARTITION BY ... ORDER BY ...) AS alias` specification.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WindowSpec {
    pub func: WindowFunc,
    pub arg_col: Option<String>,
    pub offset: usize,
    pub partition_by: Vec<String>,
    pub order_by: Vec<(String, i8)>,
    pub alias: String,
}

/// A single `name AS (query)` CTE definition inside a `WITH` clause.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CteDef {
    pub name: String,
    pub base_query: Box<Statement>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recursive_step: Option<Box<Statement>>,
    #[serde(default)]
    pub union_all: bool,
}

/// Parse a `WITH [RECURSIVE] cte1 AS (...), cte2 AS (...) <main_query>` statement.
pub fn parse_with_cte(input: &str) -> Result<Statement, String> {
    let trimmed = input.trim().trim_end_matches(';').trim();
    let upper = trimmed.to_uppercase();
    if !upper.starts_with("WITH ") && !upper.starts_with("WITH\t") && !upper.starts_with("WITH\n") {
        return Err("Expected WITH keyword".into());
    }

    let mut rest = trimmed[4..].trim();
    let mut recursive = false;
    if rest.to_uppercase().starts_with("RECURSIVE ")
        || rest.to_uppercase().starts_with("RECURSIVE\t")
        || rest.to_uppercase().starts_with("RECURSIVE\n")
    {
        recursive = true;
        rest = rest[9..].trim();
    }

    let mut ctes = Vec::new();
    loop {
        // Parse CTE name (optionally followed by column list `(a, b)`)
        let as_idx = find_top_level_keyword(rest, "AS")
            .ok_or_else(|| format!("Expected AS in WITH CTE definition near '{rest}'"))?;
        let name_part = rest[..as_idx].trim();
        let name = name_part
            .split('(')
            .next()
            .unwrap_or(name_part)
            .trim()
            .trim_matches(|c| c == '"' || c == '`')
            .to_string();
        if name.is_empty() {
            return Err("Empty CTE name in WITH clause".into());
        }

        let after_as = rest[as_idx + 2..].trim();
        if !after_as.starts_with('(') {
            return Err(format!("Expected '(' after AS for CTE '{name}'"));
        }
        let close_paren =
            find_matching_paren(after_as).ok_or_else(|| format!("Unclosed '(' in CTE '{name}'"))?;
        let inner_sql = after_as[1..close_paren].trim();

        let (base_query, recursive_step, union_all) = if recursive {
            if let Some((left, right, is_all)) = split_top_level_union(inner_sql) {
                (
                    Box::new(parse_query(left)?),
                    Some(Box::new(parse_query(right)?)),
                    is_all,
                )
            } else {
                (Box::new(parse_query(inner_sql)?), None, true)
            }
        } else {
            (Box::new(parse_query(inner_sql)?), None, true)
        };

        ctes.push(CteDef {
            name,
            base_query,
            recursive_step,
            union_all,
        });

        rest = after_as[close_paren + 1..].trim();
        if let Some(after_comma) = rest.strip_prefix(',') {
            rest = after_comma.trim();
            continue;
        }
        break;
    }

    if rest.is_empty() {
        return Err("Missing main SELECT query after WITH clause".into());
    }
    let main_query = Box::new(parse_query(rest)?);
    Ok(Statement::WithCte {
        recursive,
        ctes,
        main_query,
    })
}

/// Detect whether a `SELECT ... FROM ...` query contains SQL window functions (`OVER (...)`).
pub fn has_window_function(select_sql: &str) -> bool {
    let upper = select_sql.to_uppercase();
    if let Some(from_idx) = find_top_level_keyword(&upper, "FROM") {
        let proj = &upper[..from_idx];
        proj.contains("OVER(") || proj.contains("OVER (")
    } else {
        false
    }
}

/// Parse a `SELECT <cols + window exprs> FROM <source> [WHERE ...] [ORDER BY ...] [LIMIT ...]` query.
pub fn parse_window_select(input: &str) -> Result<Statement, String> {
    let trimmed = input.trim().trim_end_matches(';').trim();
    let upper = trimmed.to_uppercase();
    if !upper.starts_with("SELECT ")
        && !upper.starts_with("SELECT\t")
        && !upper.starts_with("SELECT\n")
    {
        return Err("Window query must start with SELECT".into());
    }

    let from_idx = find_top_level_keyword(trimmed, "FROM")
        .ok_or_else(|| "Window SELECT requires a FROM clause".to_string())?;
    let proj_raw = trimmed[6..from_idx].trim();
    let from_and_rest = trimmed[from_idx..].trim();

    let items = split_top_level_commas(proj_raw);
    let mut windows = Vec::new();
    let mut select_cols = Vec::new();

    for item in items {
        let item_trim = item.trim();
        let item_upper = item_trim.to_uppercase();
        if item_upper.contains("OVER(") || item_upper.contains("OVER (") {
            let spec = parse_single_window_expr(item_trim, windows.len() + 1)?;
            select_cols.push(spec.alias.clone());
            windows.push(spec);
        } else if item_trim != "*" {
            let col = extract_col_alias_or_name(item_trim);
            select_cols.push(col);
        }
    }

    if windows.is_empty() {
        return Err("No valid OVER(...) window expression found".into());
    }

    // Parse base query without window projections (preserves WHERE / JOIN / ORDER BY / LIMIT)
    let base_sql = format!("SELECT * {from_and_rest}");
    let base = Box::new(parse_query(&base_sql)?);

    Ok(Statement::WindowQuery {
        base,
        windows,
        select_cols,
    })
}

fn parse_single_window_expr(expr: &str, idx: usize) -> Result<WindowSpec, String> {
    let over_pos = find_top_level_keyword(expr, "OVER")
        .ok_or_else(|| format!("Expected OVER clause in '{expr}'"))?;
    let fn_part = expr[..over_pos].trim();
    let after_over = expr[over_pos + 4..].trim();
    if !after_over.starts_with('(') {
        return Err(format!("Expected '(' after OVER in '{expr}'"));
    }
    let close_paren = find_matching_paren(after_over)
        .ok_or_else(|| format!("Unclosed OVER(...) parenthesis in '{expr}'"))?;
    let over_body = after_over[1..close_paren].trim();
    let trailing = after_over[close_paren + 1..].trim();

    // Parse function name + argument(s)
    let fn_open = fn_part
        .find('(')
        .ok_or_else(|| format!("Expected '(' in window function '{fn_part}'"))?;
    let fn_close = fn_part
        .rfind(')')
        .ok_or_else(|| format!("Expected ')' in window function '{fn_part}'"))?;
    let fn_name = fn_part[..fn_open].trim().to_uppercase();
    let fn_args_raw = fn_part[fn_open + 1..fn_close].trim();

    let func = match fn_name.as_str() {
        "ROW_NUMBER" => WindowFunc::RowNumber,
        "RANK" => WindowFunc::Rank,
        "DENSE_RANK" => WindowFunc::DenseRank,
        "SUM" => WindowFunc::Sum,
        "AVG" => WindowFunc::Avg,
        "COUNT" => WindowFunc::Count,
        "MIN" => WindowFunc::Min,
        "MAX" => WindowFunc::Max,
        "LAG" => WindowFunc::Lag,
        "LEAD" => WindowFunc::Lead,
        other => return Err(format!("Unsupported window function '{other}'")),
    };

    let mut arg_col = None;
    let mut offset = 1usize;
    if !fn_args_raw.is_empty() && fn_args_raw != "*" {
        let arg_parts: Vec<&str> = fn_args_raw.split(',').map(|s| s.trim()).collect();
        if !arg_parts[0].is_empty() {
            arg_col = Some(clean_ident(arg_parts[0]));
        }
        if arg_parts.len() >= 2 {
            if let Ok(off) = arg_parts[1].parse::<usize>() {
                offset = off;
            }
        }
    }

    // Parse PARTITION BY and ORDER BY inside OVER (...)
    let mut partition_by = Vec::new();
    let mut order_by = Vec::new();

    let order_pos = find_top_level_keyword(over_body, "ORDER");
    let part_pos = find_top_level_keyword(over_body, "PARTITION");

    if let Some(pp) = part_pos {
        let after_part = over_body[pp + 9..].trim();
        let after_by = strip_leading_keyword(after_part, "BY").unwrap_or(after_part);
        let end_rel = order_pos
            .map(|op| op.saturating_sub(pp + 9))
            .unwrap_or(after_part.len());
        let part_slice = if let Some(abs_end) = order_pos {
            let by_start = over_body[pp..abs_end]
                .to_uppercase()
                .find("BY")
                .map(|i| pp + i + 2)
                .unwrap_or(pp + 9);
            over_body[by_start..abs_end].trim()
        } else {
            after_by.trim()
        };
        let _ = end_rel;
        for col in part_slice.split(',') {
            let c = clean_ident(col);
            if !c.is_empty() {
                partition_by.push(c);
            }
        }
    }

    if let Some(op) = order_pos {
        let after_order = over_body[op + 5..].trim();
        let order_slice = strip_leading_keyword(after_order, "BY").unwrap_or(after_order);
        for spec in order_slice.split(',') {
            let tokens: Vec<&str> = spec.split_whitespace().collect();
            if tokens.is_empty() {
                continue;
            }
            let col = clean_ident(tokens[0]);
            let dir = if tokens.len() >= 2 && tokens[1].eq_ignore_ascii_case("DESC") {
                -1i8
            } else {
                1i8
            };
            if !col.is_empty() {
                order_by.push((col, dir));
            }
        }
    }

    let alias = if trailing.to_uppercase().starts_with("AS ") {
        clean_ident(trailing[3..].trim())
    } else if !trailing.is_empty() {
        clean_ident(trailing)
    } else {
        format!("{}_{}", fn_name.to_lowercase(), idx)
    };

    Ok(WindowSpec {
        func,
        arg_col,
        offset,
        partition_by,
        order_by,
        alias,
    })
}

/// Execute `Statement::WithCte` by materializing scoped CTE collections (supporting `WITH RECURSIVE`),
/// evaluating `main_query`, and cleaning up temporary CTE collections afterwards.
pub fn execute_with_cte(
    ctx: &DatabaseContext,
    recursive: bool,
    ctes: Vec<CteDef>,
    main_query: Statement,
) -> Result<QueryResult, String> {
    let mut created_temp_names: Vec<String> = Vec::new();
    const MAX_RECURSIVE_DEPTH: usize = 256;

    for cte in ctes {
        let base_docs = match ctx.execute(*cte.base_query)? {
            QueryResult::Documents(docs) => docs,
            _ => Vec::new(),
        };

        let mut accumulated = base_docs;

        if recursive {
            if let Some(step_stmt) = cte.recursive_step {
                let mut seen_hashes = std::collections::HashSet::new();
                for d in &accumulated {
                    seen_hashes.insert(serde_json::to_string(&d.fields).unwrap_or_default());
                }

                // Seed the CTE table with initial anchor rows
                ctx.drop_collection(&cte.name);
                let col = ctx.get_or_create_collection(&cte.name);
                for d in &accumulated {
                    let _ = col.insert(d.clone());
                }

                for _depth in 0..MAX_RECURSIVE_DEPTH {
                    let next_docs = match ctx.execute((*step_stmt).clone())? {
                        QueryResult::Documents(docs) => docs,
                        _ => Vec::new(),
                    };
                    let mut newly_added = Vec::new();
                    for d in next_docs {
                        let key = serde_json::to_string(&d.fields).unwrap_or_default();
                        if cte.union_all || seen_hashes.insert(key) {
                            newly_added.push(d);
                        }
                    }
                    if newly_added.is_empty() {
                        break;
                    }
                    // Replace working set with newly discovered frontier for next hop
                    ctx.drop_collection(&cte.name);
                    let next_col = ctx.get_or_create_collection(&cte.name);
                    for d in &newly_added {
                        let _ = next_col.insert(d.clone());
                    }
                    accumulated.extend(newly_added);
                }
            }
        }

        ctx.drop_collection(&cte.name);
        let final_col = ctx.get_or_create_collection(&cte.name);
        for d in accumulated {
            let _ = final_col.insert(d);
        }
        created_temp_names.push(cte.name);
    }

    let result = ctx.execute(main_query);

    for temp_name in created_temp_names {
        ctx.drop_collection(&temp_name);
    }

    result
}

/// Execute `Statement::WindowQuery` over the materialized result rows of `base`.
pub fn execute_window_query(
    ctx: &DatabaseContext,
    base: Statement,
    windows: Vec<WindowSpec>,
    _select_cols: Vec<String>,
) -> Result<QueryResult, String> {
    let mut docs = match ctx.execute(base)? {
        QueryResult::Documents(d) => d,
        other => return Ok(other),
    };

    if docs.is_empty() {
        return Ok(QueryResult::Documents(docs));
    }

    for spec in &windows {
        // Group row indices by partition_by key
        let mut partitions: BTreeMap<String, Vec<usize>> = BTreeMap::new();
        for (idx, doc) in docs.iter().enumerate() {
            let pkey = if spec.partition_by.is_empty() {
                String::new()
            } else {
                spec.partition_by
                    .iter()
                    .map(|col| value_sort_key(get_doc_field(doc, col)))
                    .collect::<Vec<_>>()
                    .join("\x1f")
            };
            partitions.entry(pkey).or_default().push(idx);
        }

        // Compute window values per partition
        for mut row_indices in partitions.into_values() {
            if !spec.order_by.is_empty() {
                row_indices.sort_by(|&a, &b| {
                    for (col, dir) in &spec.order_by {
                        let va = get_doc_field(&docs[a], col);
                        let vb = get_doc_field(&docs[b], col);
                        let ord = compare_values(va, vb);
                        if ord != std::cmp::Ordering::Equal {
                            return if *dir < 0 { ord.reverse() } else { ord };
                        }
                    }
                    a.cmp(&b)
                });
            }

            let part_len = row_indices.len();
            // Precompute partition totals when no ORDER BY is given (SQL frame default = whole partition)
            let has_order = !spec.order_by.is_empty();
            let mut running_sum = 0.0f64;
            let mut running_count = 0i64;
            let mut running_min: Option<f64> = None;
            let mut running_max: Option<f64> = None;

            let whole_vals: Vec<Option<f64>> = row_indices
                .iter()
                .map(|&idx| {
                    spec.arg_col
                        .as_deref()
                        .and_then(|c| value_as_f64(get_doc_field(&docs[idx], c)))
                })
                .collect();
            let whole_sum: f64 = whole_vals.iter().flatten().sum();
            let whole_cnt: i64 = if spec.arg_col.is_some() {
                whole_vals.iter().flatten().count() as i64
            } else {
                part_len as i64
            };
            let whole_min = whole_vals.iter().flatten().copied().reduce(f64::min);
            let whole_max = whole_vals.iter().flatten().copied().reduce(f64::max);

            let mut current_rank = 1i64;
            let mut current_dense_rank = 1i64;
            let mut prev_order_key: Option<String> = None;

            let mut computed: Vec<(usize, Value)> = Vec::with_capacity(part_len);

            for (pos, &doc_idx) in row_indices.iter().enumerate() {
                let order_key = if has_order {
                    Some(
                        spec.order_by
                            .iter()
                            .map(|(col, _)| value_sort_key(get_doc_field(&docs[doc_idx], col)))
                            .collect::<Vec<_>>()
                            .join("\x1f"),
                    )
                } else {
                    None
                };

                if pos > 0 && order_key != prev_order_key {
                    current_rank = (pos + 1) as i64;
                    current_dense_rank += 1;
                }
                prev_order_key = order_key;

                if let Some(v) = whole_vals[pos] {
                    running_sum += v;
                    running_count += 1;
                    running_min = Some(running_min.map_or(v, |m| m.min(v)));
                    running_max = Some(running_max.map_or(v, |m| m.max(v)));
                } else if spec.arg_col.is_none() {
                    running_count += 1;
                }

                let val = match spec.func {
                    WindowFunc::RowNumber => Value::Integer((pos + 1) as i64),
                    WindowFunc::Rank => Value::Integer(current_rank),
                    WindowFunc::DenseRank => Value::Integer(current_dense_rank),
                    WindowFunc::Sum => {
                        let s = if has_order { running_sum } else { whole_sum };
                        Value::Float(s)
                    }
                    WindowFunc::Avg => {
                        let (s, c) = if has_order {
                            (running_sum, running_count)
                        } else {
                            (whole_sum, whole_cnt)
                        };
                        if c > 0 {
                            Value::Float(s / c as f64)
                        } else {
                            Value::Null
                        }
                    }
                    WindowFunc::Count => {
                        let c = if has_order { running_count } else { whole_cnt };
                        Value::Integer(c)
                    }
                    WindowFunc::Min => match if has_order { running_min } else { whole_min } {
                        Some(v) => Value::Float(v),
                        None => Value::Null,
                    },
                    WindowFunc::Max => match if has_order { running_max } else { whole_max } {
                        Some(v) => Value::Float(v),
                        None => Value::Null,
                    },
                    WindowFunc::Lag => {
                        if pos >= spec.offset {
                            let target_idx = row_indices[pos - spec.offset];
                            spec.arg_col
                                .as_deref()
                                .map(|c| get_doc_field(&docs[target_idx], c).clone())
                                .unwrap_or(Value::Null)
                        } else {
                            Value::Null
                        }
                    }
                    WindowFunc::Lead => {
                        if pos + spec.offset < part_len {
                            let target_idx = row_indices[pos + spec.offset];
                            spec.arg_col
                                .as_deref()
                                .map(|c| get_doc_field(&docs[target_idx], c).clone())
                                .unwrap_or(Value::Null)
                        } else {
                            Value::Null
                        }
                    }
                };

                computed.push((doc_idx, val));
            }

            for (doc_idx, val) in computed {
                docs[doc_idx].set(&spec.alias, val);
            }
        }
    }

    Ok(QueryResult::Documents(docs))
}

fn get_doc_field<'a>(doc: &'a Document, col: &str) -> &'a Value {
    static NULL: Value = Value::Null;
    doc.get_nested(col).unwrap_or(&NULL)
}

fn value_as_f64(v: &Value) -> Option<f64> {
    match v {
        Value::Integer(i) => Some(*i as f64),
        Value::Float(f) => Some(*f),
        _ => None,
    }
}

fn value_sort_key(v: &Value) -> String {
    match v {
        Value::Null => String::new(),
        Value::String(s) => s.clone(),
        Value::Integer(i) => i.to_string(),
        Value::Float(f) => format!("{f:.6}"),
        Value::Boolean(b) => b.to_string(),
        other => serde_json::to_string(other).unwrap_or_default(),
    }
}

fn compare_values(a: &Value, b: &Value) -> std::cmp::Ordering {
    match (a, b) {
        (Value::Integer(x), Value::Integer(y)) => x.cmp(y),
        (Value::Float(x), Value::Float(y)) => x.partial_cmp(y).unwrap_or(std::cmp::Ordering::Equal),
        (Value::Integer(x), Value::Float(y)) => (*x as f64)
            .partial_cmp(y)
            .unwrap_or(std::cmp::Ordering::Equal),
        (Value::Float(x), Value::Integer(y)) => x
            .partial_cmp(&(*y as f64))
            .unwrap_or(std::cmp::Ordering::Equal),
        (Value::String(x), Value::String(y)) => x.cmp(y),
        (Value::Boolean(x), Value::Boolean(y)) => x.cmp(y),
        (Value::Null, Value::Null) => std::cmp::Ordering::Equal,
        (Value::Null, _) => std::cmp::Ordering::Less,
        (_, Value::Null) => std::cmp::Ordering::Greater,
        _ => value_sort_key(a).cmp(&value_sort_key(b)),
    }
}

fn clean_ident(raw: &str) -> String {
    let trimmed = raw
        .trim()
        .trim_matches(|c| c == '"' || c == '`' || c == '\'');
    trimmed.rsplit('.').next().unwrap_or(trimmed).to_string()
}

fn extract_col_alias_or_name(item: &str) -> String {
    let upper = item.to_uppercase();
    if let Some(pos) = upper.rfind(" AS ") {
        clean_ident(&item[pos + 4..])
    } else {
        clean_ident(item)
    }
}

fn strip_leading_keyword<'a>(s: &'a str, kw: &str) -> Option<&'a str> {
    let trimmed = s.trim_start();
    if trimmed.len() >= kw.len() && trimmed[..kw.len()].eq_ignore_ascii_case(kw) {
        let rest = &trimmed[kw.len()..];
        if rest.is_empty() || rest.starts_with(char::is_whitespace) {
            return Some(rest.trim_start());
        }
    }
    None
}

fn find_matching_paren(s: &str) -> Option<usize> {
    let mut depth = 0usize;
    let mut in_sq = false;
    let mut in_dq = false;
    for (idx, ch) in s.char_indices() {
        match ch {
            '\'' if !in_dq => in_sq = !in_sq,
            '"' if !in_sq => in_dq = !in_dq,
            '(' if !in_sq && !in_dq => depth += 1,
            ')' if !in_sq && !in_dq => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return Some(idx);
                }
            }
            _ => {}
        }
    }
    None
}

pub(crate) fn find_top_level_keyword_pub(s: &str, keyword: &str) -> Option<usize> {
    find_top_level_keyword(s, keyword)
}

fn find_top_level_keyword(s: &str, keyword: &str) -> Option<usize> {
    let bytes = s.as_bytes();
    let kw_len = keyword.len();
    let mut depth = 0usize;
    let mut in_sq = false;
    let mut in_dq = false;

    for i in 0..bytes.len() {
        match bytes[i] {
            b'\'' if !in_dq => in_sq = !in_sq,
            b'"' if !in_sq => in_dq = !in_dq,
            b'(' if !in_sq && !in_dq => depth += 1,
            b')' if !in_sq && !in_dq => depth = depth.saturating_sub(1),
            _ => {}
        }
        if depth == 0
            && !in_sq
            && !in_dq
            && i + kw_len <= bytes.len()
            && s.is_char_boundary(i)
            && s.is_char_boundary(i + kw_len)
            && s[i..i + kw_len].eq_ignore_ascii_case(keyword)
        {
            let before_ok = i == 0 || !bytes[i - 1].is_ascii_alphanumeric() && bytes[i - 1] != b'_';
            let after_ok = i + kw_len == bytes.len()
                || (!bytes[i + kw_len].is_ascii_alphanumeric() && bytes[i + kw_len] != b'_');
            if before_ok && after_ok {
                return Some(i);
            }
        }
    }
    None
}

fn split_top_level_commas(s: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let mut depth = 0usize;
    let mut in_sq = false;
    let mut in_dq = false;
    let mut start = 0usize;

    for (idx, ch) in s.char_indices() {
        match ch {
            '\'' if !in_dq => in_sq = !in_sq,
            '"' if !in_sq => in_dq = !in_dq,
            '(' if !in_sq && !in_dq => depth += 1,
            ')' if !in_sq && !in_dq => depth = depth.saturating_sub(1),
            ',' if depth == 0 && !in_sq && !in_dq => {
                out.push(&s[start..idx]);
                start = idx + 1;
            }
            _ => {}
        }
    }
    if start < s.len() {
        out.push(&s[start..]);
    }
    out
}

fn split_top_level_union(s: &str) -> Option<(&str, &str, bool)> {
    let union_pos = find_top_level_keyword(s, "UNION")?;
    let left = s[..union_pos].trim();
    let right_raw = s[union_pos + 5..].trim();
    if let Some(after_all) = strip_leading_keyword(right_raw, "ALL") {
        Some((left, after_all.trim(), true))
    } else {
        Some((left, right_raw, false))
    }
}
