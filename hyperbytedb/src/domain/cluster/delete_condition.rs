//! The condition of a `DELETE` or `DROP SERIES` in a form a node can test a
//! point against. The SQL predicate deletes stored rows; this refuses a write
//! taken before the delete that arrives after it.

use std::sync::OnceLock;

use serde::{Deserialize, Serialize};

use crate::domain::point::Point;
use crate::timeseriesql::ast::{BinaryExpr, BinaryOp, Expr, UnaryOp};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Comparison {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

impl Comparison {
    fn from_op(op: &BinaryOp) -> Option<Self> {
        Some(match op {
            BinaryOp::Eq => Self::Eq,
            BinaryOp::Neq => Self::Ne,
            BinaryOp::Lt => Self::Lt,
            BinaryOp::Lte => Self::Le,
            BinaryOp::Gt => Self::Gt,
            BinaryOp::Gte => Self::Ge,
            _ => return None,
        })
    }

    /// The comparison with its sides swapped.
    fn flipped(self) -> Self {
        match self {
            Self::Lt => Self::Gt,
            Self::Le => Self::Ge,
            Self::Gt => Self::Lt,
            Self::Ge => Self::Le,
            same => same,
        }
    }

    fn holds<T: Ord + ?Sized>(self, a: &T, b: &T) -> bool {
        match self {
            Self::Eq => a == b,
            Self::Ne => a != b,
            Self::Lt => a < b,
            Self::Le => a <= b,
            Self::Gt => a > b,
            Self::Ge => a >= b,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum DeleteCondition {
    /// Every row (`true`), or none.
    Constant(bool),
    And(Box<DeleteCondition>, Box<DeleteCondition>),
    Or(Box<DeleteCondition>, Box<DeleteCondition>),
    Not(Box<DeleteCondition>),
    /// Nanoseconds since the epoch.
    Time(Comparison, i64),
    /// A tag the point does not have compares as `''`, as in storage.
    Tag {
        key: String,
        op: Comparison,
        value: String,
    },
    TagMatches {
        key: String,
        pattern: String,
        #[serde(skip)]
        compiled: OnceLock<Option<regex::Regex>>,
    },
}

impl DeleteCondition {
    /// The condition `expr` states, or `None` for one this cannot express.
    /// Identifiers other than `time` are tags: a delete on a field is refused
    /// before this. `now` is what `now()` stands for.
    #[must_use]
    pub fn from_expr(expr: Option<&Expr>, now: i64) -> Option<Self> {
        let Some(expr) = expr else {
            return Some(Self::Constant(true));
        };
        match expr {
            Expr::UnaryExpr(UnaryOp::Not, inner) => {
                Some(Self::Not(Box::new(Self::from_expr(Some(inner), now)?)))
            }
            Expr::BinaryExpr(b) => match b.op {
                BinaryOp::And | BinaryOp::Or => {
                    let left = Box::new(Self::from_expr(Some(&b.left), now)?);
                    let right = Box::new(Self::from_expr(Some(&b.right), now)?);
                    Some(if b.op == BinaryOp::And {
                        Self::And(left, right)
                    } else {
                        Self::Or(left, right)
                    })
                }
                BinaryOp::RegexMatch | BinaryOp::RegexNotMatch => Self::regex(b),
                _ => Self::comparison(b, now),
            },
            _ => None,
        }
    }

    fn regex(b: &BinaryExpr) -> Option<Self> {
        let (Some(key), Expr::Regex(pattern)) = (identifier(&b.left), &b.right) else {
            return None;
        };
        if key == "time" {
            return None;
        }
        let matches = Self::TagMatches {
            key: key.to_string(),
            pattern: pattern.clone(),
            compiled: OnceLock::new(),
        };
        Some(if b.op == BinaryOp::RegexMatch {
            matches
        } else {
            Self::Not(Box::new(matches))
        })
    }

    fn comparison(b: &BinaryExpr, now: i64) -> Option<Self> {
        let op = Comparison::from_op(&b.op)?;
        let (key, op, other) = match (identifier(&b.left), identifier(&b.right)) {
            (Some(key), None) => (key, op, &b.right),
            (None, Some(key)) => (key, op.flipped(), &b.left),
            _ => return None,
        };
        if key == "time" {
            return Some(Self::Time(op, nanos(other, now)?));
        }
        match other {
            Expr::StringLiteral(value) => Some(Self::Tag {
                key: key.to_string(),
                op,
                value: value.clone(),
            }),
            // Tags are strings: the query translation makes this false too.
            Expr::IntegerLiteral(_) | Expr::FloatLiteral(_) => Some(Self::Constant(false)),
            _ => None,
        }
    }

    /// Whether the delete covers `point`.
    #[must_use]
    pub fn matches(&self, point: &Point) -> bool {
        let tag = |key: &str| point.tags.get(key).map_or("", String::as_str);
        match self {
            Self::Constant(all) => *all,
            Self::And(a, b) => a.matches(point) && b.matches(point),
            Self::Or(a, b) => a.matches(point) || b.matches(point),
            Self::Not(a) => !a.matches(point),
            Self::Time(op, at) => op.holds(&point.timestamp, at),
            Self::Tag { key, op, value } => op.holds(tag(key), value.as_str()),
            Self::TagMatches {
                key,
                pattern,
                compiled,
            } => compiled
                .get_or_init(|| regex::Regex::new(pattern).ok())
                .as_ref()
                .is_some_and(|re| re.is_match(tag(key))),
        }
    }

    /// Whether `point` has every tag the condition names. A `DROP SERIES`
    /// without `FROM` skips the measurements that lack one.
    #[must_use]
    pub fn tags_present(&self, point: &Point) -> bool {
        match self {
            Self::Constant(_) | Self::Time(..) => true,
            Self::And(a, b) | Self::Or(a, b) => a.tags_present(point) && b.tags_present(point),
            Self::Not(a) => a.tags_present(point),
            Self::Tag { key, .. } | Self::TagMatches { key, .. } => point.tags.contains_key(key),
        }
    }

    /// Whether its patterns compile: one that does not would match nothing
    /// under `=~` but everything under `!~`.
    #[must_use]
    fn patterns_compile(&self) -> bool {
        match self {
            Self::And(a, b) | Self::Or(a, b) => a.patterns_compile() && b.patterns_compile(),
            Self::Not(a) => a.patterns_compile(),
            Self::TagMatches {
                pattern, compiled, ..
            } => compiled
                .get_or_init(|| regex::Regex::new(pattern).ok())
                .is_some(),
            Self::Constant(_) | Self::Time(..) | Self::Tag { .. } => true,
        }
    }

    /// [`Self::from_expr`], refusing a pattern this node cannot compile.
    #[must_use]
    pub fn checked(expr: Option<&Expr>, now: i64) -> Option<Self> {
        Self::from_expr(expr, now).filter(Self::patterns_compile)
    }
}

fn identifier(e: &Expr) -> Option<&str> {
    match e {
        Expr::Identifier(name) | Expr::FieldRef { name, .. } => Some(name),
        _ => None,
    }
}

/// The instant a constant beside `time` stands for.
fn nanos(e: &Expr, now: i64) -> Option<i64> {
    match e {
        Expr::IntegerLiteral(n) => Some(*n),
        Expr::DurationLiteral(d) => Some(d.to_nanos()),
        Expr::Now => Some(now),
        Expr::UnaryExpr(UnaryOp::Neg, inner) => nanos(inner, now)?.checked_neg(),
        Expr::BinaryExpr(b) => {
            let (l, r) = (nanos(&b.left, now)?, nanos(&b.right, now)?);
            match b.op {
                BinaryOp::Add => l.checked_add(r),
                BinaryOp::Sub => l.checked_sub(r),
                _ => None,
            }
        }
        Expr::StringLiteral(s) | Expr::TimeLiteral(s) => {
            let s = s.trim();
            if let Ok(t) = chrono::DateTime::parse_from_rfc3339(s) {
                return t.timestamp_nanos_opt();
            }
            chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f")
                .ok()
                .or_else(|| {
                    chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d")
                        .ok()?
                        .and_hms_opt(0, 0, 0)
                })?
                .and_utc()
                .timestamp_nanos_opt()
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::timeseriesql::ast::Statement;

    const NOW: i64 = 1_000_000_000_000;

    fn condition(where_clause: &str) -> Option<DeleteCondition> {
        let sql = format!("DELETE FROM cpu{where_clause}");
        let Statement::Delete(del) = crate::timeseriesql::parse(&sql).unwrap().remove(0) else {
            panic!("not a delete");
        };
        DeleteCondition::checked(del.condition.as_ref(), NOW)
    }

    fn point(tags: &[(&str, &str)], timestamp: i64) -> Point {
        Point {
            measurement: "cpu".into(),
            tags: tags
                .iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                .collect(),
            fields: Default::default(),
            timestamp,
            series_id_cache: Default::default(),
        }
    }

    #[test]
    fn a_condition_covers_the_points_its_delete_would() {
        let a = [("host", "a")];
        for (sql, tags, time, covered) in [
            ("", &a[..], 5, true),
            (" WHERE host = 'a'", &a[..], 5, true),
            (" WHERE host = 'b'", &a[..], 5, false),
            (" WHERE 'a' = host", &a[..], 5, true),
            (" WHERE host != 'a'", &[], 5, true),
            (" WHERE host = ''", &[], 5, true),
            (" WHERE host =~ /^(a|b)$/", &a[..], 5, true),
            (" WHERE host !~ /^(a|b)$/", &a[..], 5, false),
            (" WHERE time < 6", &a[..], 5, true),
            (" WHERE time < 5", &a[..], 5, false),
            (" WHERE 5 <= time", &a[..], 5, true),
            (" WHERE time >= 5 AND time < 6", &a[..], 5, true),
            (" WHERE host = 'a' AND time < 5", &a[..], 5, false),
            (" WHERE host = 'b' OR time = 5", &a[..], 5, true),
            (
                " WHERE time < now() - 10s",
                &a[..],
                NOW - 10_000_000_001,
                true,
            ),
            (
                " WHERE time < now() - 10s",
                &a[..],
                NOW - 10_000_000_000,
                false,
            ),
            (
                " WHERE time < '1970-01-01T00:00:01Z'",
                &a[..],
                999_999_999,
                true,
            ),
            (
                " WHERE time < '1970-01-02'",
                &a[..],
                86_400_000_000_000,
                false,
            ),
            (" WHERE host = 5", &a[..], 5, false),
        ] {
            let c = condition(sql).unwrap_or_else(|| panic!("no condition for {sql:?}"));
            assert_eq!(c.matches(&point(tags, time)), covered, "{sql:?}");
            // As it reaches the replicas.
            let sent: DeleteCondition =
                serde_json::from_str(&serde_json::to_string(&c).unwrap()).unwrap();
            assert_eq!(sent.matches(&point(tags, time)), covered, "sent {sql:?}");
        }
    }

    /// Refusing a write on a guess would lose data; without a condition the
    /// late write is stored, as before.
    #[test]
    fn what_it_cannot_express_has_no_condition() {
        for sql in [
            " WHERE time < 'some day'",
            " WHERE host = region",
            " WHERE host !~ /(/",
        ] {
            assert!(condition(sql).is_none(), "{sql:?}");
        }
    }
}
