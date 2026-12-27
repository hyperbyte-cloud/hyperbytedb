use crate::domain::chdb_naming::QuotedTableName;
use crate::domain::column_mapping::ColumnMapping;
use crate::domain::rollup::RollupCombine;

use super::conditions::quote_phys_identifier;

pub fn build_coalesced_fact_view(fact_table: &QuotedTableName, mapping: &ColumnMapping) -> String {
    build_coalesced_fact_view_impl(fact_table, mapping, false, None, None)
}

/// Like [`build_coalesced_fact_view`], with `filter` applied to the fact rows
/// before they are grouped. Only predicates on `series_id` and `time` (the
/// grouping keys) belong here: a group is kept or dropped as a whole either
/// way, so filtering early returns the same rows and lets the
/// `(series_id, time)` sort key skip the rest of the table.
///
/// `dedup_windows`, when known, are the only time ranges where a
/// `(series_id, time)` key can have more than one row (see [`dedup_windows`]);
/// rows outside them are read as they are.
pub(super) fn build_coalesced_fact_view_filtered(
    fact_table: &QuotedTableName,
    mapping: &ColumnMapping,
    filter: Option<&str>,
    dedup_windows: Option<&[(i64, i64)]>,
) -> String {
    build_coalesced_fact_view_impl(fact_table, mapping, false, filter, dedup_windows)
}

/// Most windows a split view spells out; past this the view deduplicates
/// everything rather than carry a long OR.
const MAX_DEDUP_WINDOWS: usize = 64;

/// The time ranges, as `[start, end)` in nanoseconds, where a fact table can
/// hold two rows for one `(series_id, time)`, from its active parts given as
/// `(min_time_secs, max_time_secs, level)`.
///
/// A merged part (level > 0) has one row per key: `ReplacingMergeTree` merges
/// keep the latest. Two rows for a key are therefore in two parts whose time
/// ranges both hold that time, or in a part not merged yet. The windows are
/// the times covered by two or more parts, plus each unmerged part's range.
/// Part times are whole seconds, so each range runs to the end of its last
/// second.
pub fn dedup_windows(parts: &[(i64, i64, u64)]) -> Vec<(i64, i64)> {
    const NS: i64 = 1_000_000_000;
    let ns = |s: i64| s.saturating_mul(NS);
    let mut events: Vec<(i64, i32)> = Vec::with_capacity(parts.len() * 2);
    let mut windows: Vec<(i64, i64)> = Vec::new();
    for &(min, max, level) in parts {
        let (start, end) = (ns(min), ns(max.saturating_add(1)));
        events.push((start, 1));
        events.push((end, -1));
        if level == 0 {
            windows.push((start, end));
        }
    }
    // Ends sort before starts at the same instant: touching ranges share no time.
    events.sort_by_key(|&(t, d)| (t, d));
    let mut depth = 0;
    let mut open = 0;
    for (t, d) in events {
        let before = depth;
        depth += d;
        if before < 2 && depth >= 2 {
            open = t;
        } else if before >= 2 && depth < 2 && t > open {
            windows.push((open, t));
        }
    }
    windows.sort_unstable();
    let mut merged: Vec<(i64, i64)> = Vec::with_capacity(windows.len());
    for (a, b) in windows {
        match merged.last_mut() {
            Some(last) if a <= last.1 => last.1 = last.1.max(b),
            _ => merged.push((a, b)),
        }
    }
    merged
}

pub(super) fn build_coalesced_fact_view_impl(
    fact_table: &QuotedTableName,
    mapping: &ColumnMapping,
    include_row_metadata: bool,
    filter: Option<&str>,
    dedup_windows: Option<&[(i64, i64)]>,
) -> String {
    let mut field_cols: Vec<&String> = mapping.field_names.iter().collect();
    field_cols.sort();
    let field_aggs: Vec<String> = field_cols
        .iter()
        .map(|f| {
            let q = quote_phys_identifier(f);
            let agg = match mapping.field_rollups.get(*f) {
                Some(RollupCombine::Sum) => format!("sum({q})"),
                Some(RollupCombine::Min) => format!("min({q})"),
                Some(RollupCombine::Max) => format!("max({q})"),
                Some(RollupCombine::First) => format!("argMin({q}, `time`)"),
                Some(RollupCombine::Last) | None => format!("argMax({q}, `ingest_seq`)"),
            };
            format!("{agg} AS {q}")
        })
        .collect();
    let select_fields = if field_aggs.is_empty() {
        String::new()
    } else {
        format!(", {}", field_aggs.join(", "))
    };
    let row_meta = if include_row_metadata {
        ", max(`ingest_seq`) AS `_mv_src_ingest_seq`, any(`origin_node_id`) AS `_mv_src_origin_node_id`"
    } else {
        ""
    };
    // Rollup combines (sum, min, max, first) are aggregation, not dedup:
    // every row counts, so they always group.
    let splittable = !include_row_metadata && mapping.field_rollups.is_empty();
    if let Some(windows) = dedup_windows.filter(|w| splittable && w.len() <= MAX_DEDUP_WINDOWS) {
        let raw_fields: String = field_cols
            .iter()
            .map(|f| format!(", {}", quote_phys_identifier(f)))
            .collect();
        let base = filter.map(|f| format!("({f}) AND ")).unwrap_or_default();
        if windows.is_empty() {
            let filter = filter.map(|f| format!(" WHERE {f}")).unwrap_or_default();
            return format!("(SELECT `series_id`, `time`{raw_fields} FROM {fact_table}{filter})");
        }
        let in_windows = windows
            .iter()
            .map(|(a, b)| {
                format!(
                    "(`time` >= fromUnixTimestamp64Nano(toInt64({a}), 'UTC') AND `time` < fromUnixTimestamp64Nano(toInt64({b}), 'UTC'))"
                )
            })
            .collect::<Vec<_>>()
            .join(" OR ");
        return format!(
            "(SELECT `series_id`, `time`{raw_fields} FROM {fact_table} WHERE {base}NOT ({in_windows}) \
             UNION ALL SELECT `series_id`, `time`{select_fields} FROM {fact_table} WHERE {base}({in_windows}) GROUP BY `series_id`, `time`)"
        );
    }
    let filter = filter.map(|f| format!(" WHERE {f}")).unwrap_or_default();
    format!(
        "(SELECT `series_id`, `time`{row_meta}{select_fields} FROM {fact_table}{filter} GROUP BY `series_id`, `time`)"
    )
}
