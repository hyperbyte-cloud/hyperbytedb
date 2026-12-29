use serde::{Deserialize, Serialize};

#[derive(Debug, Clone)]
pub enum Statement {
    Select(SelectStatement),
    ShowDatabases,
    ShowMeasurements(ShowMeasurementsStatement),
    ShowTagKeys(ShowTagKeysStatement),
    ShowTagValues(ShowTagValuesStatement),
    ShowFieldKeys(ShowFieldKeysStatement),
    ShowSeries(ShowSeriesStatement),
    /// `SHOW SERIES | MEASUREMENT | TAG KEY | TAG VALUES | FIELD KEY [EXACT]
    /// CARDINALITY`, as in InfluxDB 1.x.
    ShowCardinality(ShowCardinalityStatement),
    CreateDatabase(CreateDatabaseStatement),
    DropDatabase(String),
    DropMeasurement {
        name: String,
        rp: Option<String>,
    },
    DropSeries(DropSeriesStatement),
    ShowRetentionPolicies(String),
    ShowUsers,
    /// `SHOW GRANTS FOR <user>`: database and privilege, admin only.
    ShowGrants(String),
    DropUser(String),
    CreateRetentionPolicyStmt {
        name: String,
        db: String,
        duration: Option<Duration>,
        replication: u32,
        shard_duration: Option<Duration>,
        is_default: bool,
    },
    AlterRetentionPolicyStmt {
        name: String,
        db: String,
        duration: Option<Duration>,
        replication: Option<u32>,
        shard_duration: Option<Duration>,
        is_default: Option<bool>,
    },
    DropRetentionPolicyStmt {
        name: String,
        db: String,
    },
    CreateUser {
        username: String,
        password: String,
        admin: bool,
    },
    SetPassword {
        username: String,
        password: String,
    },
    /// `GRANT READ | WRITE | ALL [PRIVILEGES] [ON <db>] TO <user>`; READ
    /// and WRITE need `ON`.
    Grant {
        username: String,
        database: Option<String>,
        privilege: crate::domain::user::DatabasePrivilege,
    },
    Revoke {
        username: String,
        database: Option<String>,
        privilege: crate::domain::user::DatabasePrivilege,
    },
    Delete(DeleteStatement),
    CreateContinuousQuery(CreateContinuousQueryStatement),
    ShowContinuousQueries,
    DropContinuousQuery {
        name: String,
        db: String,
    },
    CreateMaterializedView(CreateMaterializedViewStatement),
    ShowMaterializedViews,
    /// `SET <setting> = <value> | DEFAULT`: a runtime setting, replicated to
    /// every node. `None` clears the override.
    SetSetting {
        name: String,
        value: Option<crate::domain::setting::SettingValue>,
    },
    /// `SHOW SETTINGS`.
    ShowSettings,
    DropMaterializedView {
        name: String,
        db: String,
    },
}

#[derive(Debug, Clone)]
pub struct SelectStatement {
    pub fields: Vec<Field>,
    pub into: Option<Measurement>,
    pub from: Vec<MeasurementSource>,
    pub condition: Option<Expr>,
    pub group_by: Option<GroupBy>,
    pub order_by: Option<OrderBy>,
    pub limit: Option<u64>,
    pub offset: Option<u64>,
    pub slimit: Option<u64>,
    pub soffset: Option<u64>,
    pub fill: Option<FillOption>,
    pub timezone: Option<String>,
}

impl SelectStatement {
    /// InfluxQL `f(*)` and `f(/re/)`: one `f(field)` per matching field, in
    /// name order, named `f_field` (`alias_field` when the call is aliased),
    /// as InfluxDB names them. Functions other than `count`, `first`, `last`,
    /// `distinct` and `mode` take numbers only and skip string and boolean
    /// fields. `fields` is each field's name and type
    /// ([`FieldValue::type_discriminant`](crate::domain::point::FieldValue::type_discriminant)),
    /// when known. A call that matches no field is left as it is.
    #[must_use]
    pub fn expand_field_wildcards(&self, fields: &[(String, Option<u8>)]) -> Self {
        let expansions: Vec<Vec<Field>> = self
            .fields
            .iter()
            .map(|f| wildcard_call_fields(f, fields))
            .collect();
        if expansions.iter().all(Vec::is_empty) {
            return self.clone();
        }
        // Names the other fields take: an alias, or a plain field's own.
        let mut taken: std::collections::HashSet<String> = self
            .fields
            .iter()
            .zip(&expansions)
            .filter(|(_, e)| e.is_empty())
            .filter_map(|(f, _)| match (&f.alias, &f.expr) {
                (Some(a), _) => Some(a.clone()),
                (None, Expr::Identifier(n) | Expr::FieldRef { name: n, .. }) => Some(n.clone()),
                _ => None,
            })
            .collect();
        let mut out = self.clone();
        out.fields = Vec::with_capacity(self.fields.len());
        for (field, expanded) in self.fields.iter().zip(expansions) {
            if expanded.is_empty() {
                out.fields.push(field.clone());
                continue;
            }
            for mut f in expanded {
                // A name already taken gets `_1`, `_2`, ... as
                // `with_output_names` gives unaliased fields.
                if let Some(name) = f.alias.take() {
                    let mut unique = name.clone();
                    let mut n = 1;
                    while taken.contains(&unique) {
                        unique = format!("{name}_{n}");
                        n += 1;
                    }
                    taken.insert(unique.clone());
                    f.alias = Some(unique);
                }
                out.fields.push(f);
            }
        }
        out
    }
}

/// See [`SelectStatement::expand_field_wildcards`]: empty when `field` is
/// not a wildcard call or matches nothing.
fn wildcard_call_fields(field: &Field, fields: &[(String, Option<u8>)]) -> Vec<Field> {
    let Expr::Call(call) = &field.expr else {
        return Vec::new();
    };
    let matches: Box<dyn Fn(&str) -> bool> = match call.args.first() {
        Some(Expr::Star | Expr::Wildcard) => Box::new(|_| true),
        Some(Expr::Regex(pattern)) => match regex::Regex::new(pattern) {
            Ok(re) => Box::new(move |name| re.is_match(name)),
            Err(_) => return Vec::new(),
        },
        _ => return Vec::new(),
    };
    let any_type = matches!(
        call.name.to_ascii_lowercase().as_str(),
        "count" | "first" | "last" | "distinct" | "mode"
    );
    // String (3) and boolean (4) fields.
    let numeric = |t: Option<u8>| !matches!(t, Some(3 | 4));
    let prefix = field
        .alias
        .clone()
        .unwrap_or_else(|| call.name.to_ascii_lowercase());
    let mut names: Vec<&(String, Option<u8>)> = fields
        .iter()
        .filter(|(name, t)| matches(name) && (any_type || numeric(*t)))
        .collect();
    names.sort_by(|a, b| a.0.cmp(&b.0));
    names
        .into_iter()
        .map(|(name, _)| {
            let mut args = call.args.clone();
            args[0] = Expr::Identifier(name.clone());
            Field {
                expr: Expr::Call(FunctionCall {
                    name: call.name.clone(),
                    args,
                }),
                alias: Some(format!("{prefix}_{name}")),
            }
        })
        .collect()
}

#[derive(Debug, Clone)]
pub enum MeasurementSource {
    Concrete(Measurement),
    Subquery(Box<SelectStatement>),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateDatabaseStatement {
    pub name: String,
    pub duration: Option<Duration>,
    pub replication: Option<u32>,
    pub shard_duration: Option<Duration>,
    pub rp_name: Option<String>,
}

#[derive(Debug, Clone)]
pub struct DropSeriesStatement {
    pub database: Option<String>,
    pub from: Option<MeasurementName>,
    pub condition: Option<Expr>,
}

/// Partial update for ALTER RETENTION POLICY.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RetentionPolicyChange {
    pub duration: Option<Option<Duration>>,
    pub replication: Option<u32>,
    pub shard_duration: Option<Duration>,
    pub is_default: Option<bool>,
}

#[derive(Debug, Clone)]
pub struct ShowMeasurementsStatement {
    pub database: Option<String>,
    pub measurement_filter: Option<TagKeySelector>,
    pub condition: Option<Expr>,
    pub limit: Option<u64>,
    pub offset: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct ShowTagKeysStatement {
    pub database: Option<String>,
    pub from: Option<Measurement>,
    pub condition: Option<Expr>,
    pub limit: Option<u64>,
    pub offset: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct ShowTagValuesStatement {
    pub database: Option<String>,
    pub from: Option<Measurement>,
    pub tag_key: TagKeySelector,
    pub condition: Option<Expr>,
    pub limit: Option<u64>,
    pub offset: Option<u64>,
}

#[derive(Debug, Clone)]
pub enum TagKeySelector {
    All,
    Eq(String),
    Neq(String),
    Regex(String),
    In(Vec<String>),
}

#[derive(Debug, Clone)]
pub struct ShowFieldKeysStatement {
    pub database: Option<String>,
    pub from: Option<Measurement>,
}

/// What a `SHOW ... CARDINALITY` counts.
#[derive(Debug, Clone)]
pub enum CardinalityKind {
    Series,
    Measurement,
    TagKey,
    /// `SHOW TAG VALUES CARDINALITY WITH KEY ...`.
    TagValues(TagKeySelector),
    FieldKey,
}

#[derive(Debug, Clone)]
pub struct ShowCardinalityStatement {
    pub kind: CardinalityKind,
    /// `EXACT`. The counts are exact either way; without it InfluxDB reports
    /// series and measurement cardinality as an estimate, under another
    /// column name, which is kept for clients that read it.
    pub exact: bool,
    pub database: Option<String>,
    pub from: Option<Measurement>,
    /// `SHOW MEASUREMENT CARDINALITY WITH MEASUREMENT ...`.
    pub measurement_filter: Option<TagKeySelector>,
    pub condition: Option<Expr>,
    pub limit: Option<u64>,
    pub offset: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct ShowSeriesStatement {
    pub database: Option<String>,
    pub from: Option<Measurement>,
    pub condition: Option<Expr>,
    pub limit: Option<u64>,
    pub offset: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct Field {
    pub expr: Expr,
    pub alias: Option<String>,
}

#[derive(Debug, Clone)]
pub enum Expr {
    Identifier(String),
    Star,
    StringLiteral(String),
    IntegerLiteral(i64),
    FloatLiteral(f64),
    BooleanLiteral(bool),
    DurationLiteral(Duration),
    TimeLiteral(String),
    Regex(String),
    Call(FunctionCall),
    BinaryExpr(Box<BinaryExpr>),
    UnaryExpr(UnaryOp, Box<Expr>),
    Wildcard,
    FieldRef {
        name: String,
        typ: Option<FieldType>,
    },
    Now,
}

#[derive(Debug, Clone)]
pub struct FunctionCall {
    pub name: String,
    pub args: Vec<Expr>,
}

#[derive(Debug, Clone)]
pub struct BinaryExpr {
    pub left: Expr,
    pub op: BinaryOp,
    pub right: Expr,
}

#[derive(Debug, Clone, PartialEq)]
pub enum BinaryOp {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Eq,
    Neq,
    Lt,
    Lte,
    Gt,
    Gte,
    And,
    Or,
    RegexMatch,
    RegexNotMatch,
}

#[derive(Debug, Clone)]
pub enum UnaryOp {
    Neg,
    Not,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Duration {
    pub value: i64,
    pub unit: DurationUnit,
}

impl Duration {
    /// Convert to nanoseconds, saturating at `i64::MIN`/`i64::MAX` instead of
    /// overflowing. (The signature is infallible and widely called, so
    /// saturation is used rather than returning an error.)
    pub fn to_nanos(&self) -> i64 {
        let per_unit: i64 = match self.unit {
            DurationUnit::Nanosecond => 1,
            DurationUnit::Microsecond => 1_000,
            DurationUnit::Millisecond => 1_000_000,
            DurationUnit::Second => 1_000_000_000,
            DurationUnit::Minute => 60 * 1_000_000_000,
            DurationUnit::Hour => 3_600 * 1_000_000_000,
            DurationUnit::Day => 86_400 * 1_000_000_000,
            DurationUnit::Week => 7 * 86_400 * 1_000_000_000,
        };
        self.value.saturating_mul(per_unit)
    }

    pub fn to_clickhouse_interval(&self) -> String {
        let (val, unit) = match self.unit {
            DurationUnit::Nanosecond => (self.value, "NANOSECOND"),
            DurationUnit::Microsecond => (self.value, "MICROSECOND"),
            DurationUnit::Millisecond => (self.value, "MILLISECOND"),
            DurationUnit::Second => (self.value, "SECOND"),
            DurationUnit::Minute => (self.value, "MINUTE"),
            DurationUnit::Hour => (self.value, "HOUR"),
            DurationUnit::Day => (self.value, "DAY"),
            DurationUnit::Week => (self.value.saturating_mul(7), "DAY"),
        };
        format!("INTERVAL {val} {unit}")
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum DurationUnit {
    Nanosecond,
    Microsecond,
    Millisecond,
    Second,
    Minute,
    Hour,
    Day,
    Week,
}

#[derive(Debug, Clone)]
pub enum FillOption {
    Null,
    None,
    Previous,
    Linear,
    Value(f64),
}

#[derive(Debug, Clone)]
pub struct GroupBy {
    pub dimensions: Vec<Dimension>,
}

impl GroupBy {
    pub fn time_dimension(&self) -> Option<&Dimension> {
        self.dimensions
            .iter()
            .find(|d| matches!(d, Dimension::Time { .. }))
    }

    pub fn tag_dimensions(&self) -> Vec<&str> {
        self.dimensions
            .iter()
            .filter_map(|d| match d {
                Dimension::Tag(name) => Some(name.as_str()),
                _ => None,
            })
            .collect()
    }

    /// Whether GROUP BY references any tag dimension, including `*` (all tags).
    pub fn references_tags(&self) -> bool {
        self.dimensions.iter().any(|d| {
            matches!(
                d,
                Dimension::AllTags | Dimension::Regex(_) | Dimension::Tag(_)
            )
        })
    }

    /// Expand InfluxQL `GROUP BY *` into explicit tag keys for SQL translation.
    pub fn expand_all_tags(&self, tag_keys: &[String]) -> (Self, Vec<String>) {
        let mut expanded_dims = Vec::new();
        let mut resolved_tags = Vec::new();
        let mut sorted_keys = tag_keys.to_vec();
        sorted_keys.sort();

        for d in &self.dimensions {
            match d {
                Dimension::AllTags => {
                    for key in &sorted_keys {
                        expanded_dims.push(Dimension::Tag(key.clone()));
                        resolved_tags.push(key.clone());
                    }
                }
                Dimension::Tag(name) if name == "*" => {
                    for key in &sorted_keys {
                        expanded_dims.push(Dimension::Tag(key.clone()));
                        resolved_tags.push(key.clone());
                    }
                }
                Dimension::Tag(name) => {
                    expanded_dims.push(d.clone());
                    resolved_tags.push(name.clone());
                }
                other => expanded_dims.push(other.clone()),
            }
        }

        (
            Self {
                dimensions: expanded_dims,
            },
            resolved_tags,
        )
    }
}

#[derive(Debug, Clone)]
pub enum Dimension {
    Time {
        interval: Duration,
        offset: Option<Duration>,
    },
    Tag(String),
    /// InfluxQL `GROUP BY *` — all tag keys on the source measurement.
    AllTags,
    Regex(String),
}

#[derive(Debug, Clone)]
pub struct OrderBy {
    pub time_desc: bool,
}

#[derive(Debug, Clone)]
pub struct Measurement {
    pub database: Option<String>,
    pub retention_policy: Option<String>,
    pub name: MeasurementName,
}

impl Measurement {
    pub fn name_str(&self) -> Option<&str> {
        match &self.name {
            MeasurementName::Name(n) => Some(n.as_str()),
            MeasurementName::Regex(_) => None,
        }
    }
}

impl MeasurementSource {
    pub fn name_str(&self) -> Option<&str> {
        match self {
            MeasurementSource::Concrete(m) => m.name_str(),
            MeasurementSource::Subquery(_) => None,
        }
    }

    #[cfg(test)]
    pub fn as_concrete(&self) -> Option<&Measurement> {
        match self {
            MeasurementSource::Concrete(m) => Some(m),
            MeasurementSource::Subquery(_) => None,
        }
    }
}

#[derive(Debug, Clone)]
pub enum MeasurementName {
    Name(String),
    Regex(String),
}

#[derive(Debug, Clone)]
pub enum FieldType {
    Field,
    Tag,
}

#[derive(Debug, Clone)]
pub struct DeleteStatement {
    pub from: String,
    pub condition: Option<Expr>,
}

#[derive(Debug, Clone)]
pub struct CreateContinuousQueryStatement {
    pub name: String,
    pub database: String,
    pub query: SelectStatement,
    pub raw_query: String,
    pub resample_every: Option<Duration>,
    pub resample_for: Option<Duration>,
}

#[derive(Debug, Clone)]
pub struct CreateMaterializedViewStatement {
    pub name: String,
    pub database: String,
    pub query: SelectStatement,
    pub raw_query: String,
    /// When true, run a one-time historical backfill on CREATE (`WITH BACKFILL`).
    pub backfill_on_create: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn select(q: &str) -> SelectStatement {
        match crate::timeseriesql::parse(q).unwrap().remove(0) {
            Statement::Select(s) => s,
            other => panic!("{other:?}"),
        }
    }

    fn expanded(q: &str) -> Vec<(String, String)> {
        let fields = [
            ("b".to_string(), Some(0)),
            ("a".to_string(), Some(1)),
            ("s".to_string(), Some(3)),
            ("flag".to_string(), Some(4)),
        ];
        select(q)
            .expand_field_wildcards(&fields)
            .fields
            .into_iter()
            .map(|f| {
                let Expr::Call(c) = f.expr else {
                    panic!("{:?}", f.expr)
                };
                let Some(Expr::Identifier(arg)) = c.args.first() else {
                    panic!("{:?}", c.args)
                };
                (arg.clone(), f.alias.unwrap_or_default())
            })
            .collect()
    }

    #[test]
    fn wildcard_aggregates_expand_to_one_call_per_field() {
        let pair = |a: &str, b: &str| (a.to_string(), b.to_string());
        // Numbers only, in name order.
        assert_eq!(
            expanded("SELECT mean(*) FROM m"),
            vec![pair("a", "mean_a"), pair("b", "mean_b")]
        );
        // Selectors take every field.
        assert_eq!(
            expanded("SELECT last(*) FROM m"),
            vec![
                pair("a", "last_a"),
                pair("b", "last_b"),
                pair("flag", "last_flag"),
                pair("s", "last_s"),
            ]
        );
        // A regex picks fields; an alias names them.
        assert_eq!(
            expanded("SELECT max(/^(a|s)$/) AS top FROM m"),
            vec![pair("a", "top_a")]
        );
        // Names already taken get a suffix, as unaliased duplicates do.
        assert_eq!(
            expanded("SELECT mean(/^a$/), mean(/^a$/), last(b) AS last_b, last(/^b$/) FROM m"),
            vec![
                pair("a", "mean_a"),
                pair("a", "mean_a_1"),
                pair("b", "last_b"),
                pair("b", "last_b_1"),
            ]
        );
    }

    #[test]
    fn test_duration_to_nanos_saturates_instead_of_overflowing() {
        let d = Duration {
            value: i64::MAX,
            unit: DurationUnit::Week,
        };
        assert_eq!(d.to_nanos(), i64::MAX);

        let d = Duration {
            value: i64::MIN,
            unit: DurationUnit::Hour,
        };
        assert_eq!(d.to_nanos(), i64::MIN);

        let d = Duration {
            value: 2,
            unit: DurationUnit::Hour,
        };
        assert_eq!(d.to_nanos(), 7_200_000_000_000);
    }

    #[test]
    fn test_to_clickhouse_interval_week_saturates() {
        let d = Duration {
            value: i64::MAX,
            unit: DurationUnit::Week,
        };
        assert_eq!(
            d.to_clickhouse_interval(),
            format!("INTERVAL {} DAY", i64::MAX)
        );

        let d = Duration {
            value: 2,
            unit: DurationUnit::Week,
        };
        assert_eq!(d.to_clickhouse_interval(), "INTERVAL 14 DAY");
    }
}
