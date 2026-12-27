//! Aggregating each series before its tags are joined.
//!
//! A query grouped by time and tags reads its tags from the series table, one
//! row per series. Joining them onto every fact row and then grouping costs a
//! hash lookup per point; grouping by `(bucket, series_id)` first and joining
//! the far fewer partial aggregates gives the same groups, because a series
//! has exactly one set of tags. The partials are ClickHouse aggregate states
//! (`avgState`, merged by `avgMerge` per tag group), so every aggregate here
//! combines exactly, not only the ones that can be summed.
//!
//! TSBS `double-groupby-1` (mean per host and hour over 12 hours of 4,000
//! hosts) took 1.25 s of CPU with the join first and 0.89 s with it after.

use crate::domain::chdb_naming::QuotedTableName;
use crate::domain::column_mapping::ColumnMapping;
use crate::error::HyperbytedbError;
use crate::timeseriesql::ast::*;

use super::SeriesJoin;
use super::aggregates::translate_aggregate_arg;
use super::coalesce::build_coalesced_fact_view_filtered;
use super::conditions::{format_float, quote_identifier, quote_phys_identifier, translate_expr};
use super::select::{
    and_terms, default_field_alias, expr_references_tag, is_time_only_comparison, pushdown_filter,
    split_windows, time_bucket_expr,
};

/// The FROM source, outer WHERE and output fields of a query rewritten by
/// [`preaggregated_source`].
pub(super) struct Preaggregated {
    pub from: String,
    pub outer_condition: Option<Expr>,
    pub fields: Vec<String>,
}

/// One aggregate split into the state the inner query keeps per series and
/// the expression that merges those states per tag group.
struct Split {
    states: Vec<String>,
    merge: String,
}

const STATE_PREFIX: &str = "__hb_pa";

/// `func` as aggregate states, numbering them from `next`. `None` for
/// anything but a plain aggregate of one field.
fn split_aggregate(
    func: &FunctionCall,
    m: &ColumnMapping,
    next: usize,
) -> Result<Option<Split>, HyperbytedbError> {
    let field_arg = |e: &Expr| match e {
        Expr::Identifier(n) | Expr::FieldRef { name: n, .. } => m.field_names.contains(n),
        _ => false,
    };
    let name = func.name.to_ascii_lowercase();
    let (arg, params, kinds): (&Expr, String, &[&str]) = match (name.as_str(), func.args.as_slice())
    {
        ("count", [Expr::Call(inner)]) if inner.name.eq_ignore_ascii_case("distinct") => {
            match inner.args.as_slice() {
                [a] => (a, String::new(), &["uniqExact"]),
                _ => return Ok(None),
            }
        }
        ("mean", [a]) => (a, String::new(), &["avg"]),
        ("sum", [a]) => (a, String::new(), &["sum"]),
        ("count", [a]) => (a, String::new(), &["count"]),
        ("min", [a]) => (a, String::new(), &["min"]),
        ("max", [a]) => (a, String::new(), &["max"]),
        ("first", [a]) => (a, String::new(), &["argMin"]),
        ("last", [a]) => (a, String::new(), &["argMax"]),
        ("spread", [a]) => (a, String::new(), &["max", "min"]),
        ("stddev", [a]) => (a, String::new(), &["stddevSamp"]),
        ("median", [a]) => (a, "(0.5)".to_string(), &["quantileExactInclusive"]),
        ("percentile", [a, p]) => {
            let pct = match p {
                Expr::IntegerLiteral(n) => *n as f64 / 100.0,
                Expr::FloatLiteral(f) => *f / 100.0,
                _ => return Ok(None),
            };
            (a, format!("({})", format_float(pct)), &["quantileExactLow"])
        }
        _ => return Ok(None),
    };
    if !field_arg(arg) {
        return Ok(None);
    }
    let col = translate_aggregate_arg(arg, Some(m))?;
    let args = if matches!(kinds[0], "argMin" | "argMax") {
        format!("{col}, `time`")
    } else {
        col
    };
    let mut states = Vec::new();
    let mut merges = Vec::new();
    for (i, kind) in kinds.iter().enumerate() {
        let alias = format!("`{STATE_PREFIX}{}`", next + i);
        states.push(format!("{kind}State{params}({args}) AS {alias}"));
        merges.push(format!("{kind}Merge{params}({alias})"));
    }
    let merge = match merges.as_slice() {
        [one] => one.clone(),
        [max, min] => format!("({max} - {min})"),
        _ => return Ok(None),
    };
    Ok(Some(Split { states, merge }))
}

/// Which side of the join a WHERE term belongs on.
enum Side {
    /// Fact rows: time and field terms.
    Inner,
    /// Series rows: terms on tags alone, true or false for a whole series.
    Outer,
}

fn term_side(term: &Expr, m: &ColumnMapping) -> Option<Side> {
    if is_time_only_comparison(term) || !expr_references_tag(term, m) {
        return Some(Side::Inner);
    }
    (!expr_references_field(term, m)).then_some(Side::Outer)
}

/// Whether `expr` names anything but a tag: a field, `time`, or a name the
/// measurement does not have (InfluxDB reads those as null fields).
fn expr_references_field(expr: &Expr, m: &ColumnMapping) -> bool {
    match expr {
        Expr::Identifier(name) => !m.tag_keys.contains(name) || m.field_names.contains(name),
        Expr::FieldRef { name, typ } => match typ {
            Some(FieldType::Tag) => false,
            _ => !m.tag_keys.contains(name) || m.field_names.contains(name),
        },
        Expr::BinaryExpr(be) => {
            expr_references_field(&be.left, m) || expr_references_field(&be.right, m)
        }
        Expr::UnaryExpr(_, e) => expr_references_field(e, m),
        Expr::Call(fc) => fc.args.iter().any(|a| expr_references_field(a, m)),
        _ => false,
    }
}

/// For `SELECT <aggregates of fields> ... GROUP BY time(w), <tags>`, a FROM
/// source holding one row per series and bucket with each aggregate's state,
/// joined to its series' tags, and the output fields that merge those states.
/// The outer query's `time` is the bucket start, which buckets to itself, so
/// its GROUP BY, ORDER BY and fill stay as they are; time and field terms of
/// the WHERE move inside, and tag terms stay outside.
///
/// `None` when the query is anything else: fields that are not one plain
/// aggregate of one field each, a WHERE term mixing tags with fields,
/// rollups, tombstones (a forced join) or `INTO`.
pub(super) fn preaggregated_source(
    stmt: &SelectStatement,
    fact_table: &str,
    series: Option<&SeriesJoin<'_>>,
    mapping: Option<&ColumnMapping>,
    use_ifnull_fill: bool,
    fill_value: f64,
) -> Result<Option<Preaggregated>, HyperbytedbError> {
    let (Some(sj), Some(m)) = (series, mapping) else {
        return Ok(None);
    };
    if sj.force || stmt.into.is_some() {
        return Ok(None);
    }
    if !m.field_rollups.is_empty() || !m.mean_fields.is_empty() {
        return Ok(None);
    }
    let Some(gb) = stmt.group_by.as_ref() else {
        return Ok(None);
    };
    let mut bucket = None;
    let mut tags = 0;
    for d in &gb.dimensions {
        match d {
            Dimension::Time { interval, offset } => {
                bucket = Some(time_bucket_expr(
                    interval,
                    offset.as_ref(),
                    stmt.timezone.as_deref(),
                ));
            }
            Dimension::Tag(t) if m.tag_keys.contains(t) => tags += 1,
            _ => return Ok(None),
        }
    }
    let Some(bucket) = bucket.filter(|_| tags > 0) else {
        return Ok(None);
    };

    let mut states = Vec::new();
    let mut fields = Vec::new();
    for f in &stmt.fields {
        let Expr::Call(func) = &f.expr else {
            return Ok(None);
        };
        let Some(split) = split_aggregate(func, m, states.len())? else {
            return Ok(None);
        };
        states.extend(split.states);
        let merged = if use_ifnull_fill {
            format!("ifNull({}, {})", split.merge, format_float(fill_value))
        } else {
            split.merge
        };
        fields.push(
            match f.alias.clone().or_else(|| default_field_alias(&f.expr)) {
                Some(a) => format!("{merged} AS {}", quote_identifier(&a)?),
                None => merged,
            },
        );
    }
    if states.is_empty() {
        return Ok(None);
    }

    let mut inner_terms = Vec::new();
    let mut outer_terms: Vec<Expr> = Vec::new();
    if let Some(cond) = stmt.condition.as_ref() {
        let mut terms = Vec::new();
        and_terms(cond, &mut terms);
        for t in terms {
            match term_side(t, m) {
                Some(Side::Inner) => {
                    let mut sql = String::new();
                    translate_expr(t, &mut sql, true, Some(m))?;
                    inner_terms.push(sql);
                }
                Some(Side::Outer) => outer_terms.push(t.clone()),
                None => return Ok(None),
            }
        }
    }

    let mut tag_cols: Vec<String> = m
        .tag_keys
        .iter()
        .map(|t| m.physical_tag_column_name(t))
        .filter(|c| sj.tag_columns.is_empty() || sj.tag_columns.contains(c))
        .collect();
    if tag_cols.is_empty() {
        return Ok(None);
    }
    tag_cols.sort();
    let projected = tag_cols
        .iter()
        .map(|c| format!("s.{}", quote_phys_identifier(c)))
        .collect::<Vec<_>>()
        .join(", ");

    let pushed = pushdown_filter(stmt, m, Some(sj));
    let fact = build_coalesced_fact_view_filtered(
        &QuotedTableName::new_quoted(fact_table.to_string()),
        m,
        pushed.fact.as_deref(),
        split_windows(Some(sj), stmt, m),
    );
    let series_side = match pushed.series.as_deref() {
        Some(selector) => format!("(SELECT * FROM {} WHERE {selector})", sj.table),
        None => sj.table.to_string(),
    };
    let inner_where = if inner_terms.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", inner_terms.join(" AND "))
    };
    let state_cols = (0..states.len())
        .map(|i| format!("t.`{STATE_PREFIX}{i}`"))
        .collect::<Vec<_>>()
        .join(", ");
    let inner = format!(
        "SELECT {bucket} AS `__hb_bucket`, `series_id`, {} FROM {fact}{inner_where} GROUP BY `__hb_bucket`, `series_id`",
        states.join(", ")
    );
    let from = format!(
        "(SELECT t.`__hb_bucket` AS `time`, t.`series_id` AS `series_id`, {state_cols}, {projected} \
         FROM ({inner}) AS t ANY LEFT JOIN {series_side} AS s ON t.`series_id` = s.`series_id`)"
    );
    let outer_condition = outer_terms.into_iter().reduce(|left, right| {
        Expr::BinaryExpr(Box::new(BinaryExpr {
            left,
            op: BinaryOp::And,
            right,
        }))
    });
    Ok(Some(Preaggregated {
        from,
        outer_condition,
        fields,
    }))
}
