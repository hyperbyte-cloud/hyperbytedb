use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// Top-level query response matching InfluxDB v1 JSON format exactly.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueryResponse {
    pub results: Vec<StatementResult>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StatementResult {
    pub statement_id: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub series: Option<Vec<SeriesResult>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SeriesResult {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tags: Option<HashMap<String, String>>,
    pub columns: Vec<String>,
    pub values: Vec<Vec<serde_json::Value>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partial: Option<bool>,
}

impl QueryResponse {
    pub fn error(statement_id: u32, msg: impl Into<String>) -> Self {
        Self {
            results: vec![StatementResult {
                statement_id,
                series: None,
                error: Some(msg.into()),
            }],
        }
    }

    pub fn empty(statement_id: u32) -> Self {
        Self {
            results: vec![StatementResult {
                statement_id,
                series: Some(vec![]),
                error: None,
            }],
        }
    }

    pub fn single(statement_id: u32, series: Vec<SeriesResult>) -> Self {
        Self {
            results: vec![StatementResult {
                statement_id,
                series: Some(series),
                error: None,
            }],
        }
    }
}

/// The time column's value: an integer in the requested epoch unit, or
/// RFC3339 with trailing fractional zeros removed.
pub fn time_value_from_nanos(nanos: i64, epoch: Option<&str>) -> serde_json::Value {
    use serde_json::Value;
    match epoch {
        Some("ns") | Some("n") => Value::from(nanos),
        Some("u") | Some("us") => Value::from(nanos / 1_000),
        Some("ms") => Value::from(nanos / 1_000_000),
        Some("s") => Value::from(nanos / 1_000_000_000),
        _ => Value::String(rfc3339_nanos(nanos)),
    }
}

/// `nanos` since the epoch as RFC3339 in UTC, fractional seconds without
/// trailing zeros: what `chrono`'s `%Y-%m-%dT%H:%M:%S` plus the trimmed
/// fraction gave, written directly. Every row of a result has one; through
/// `chrono::format` they were a large share of building 48,000 rows.
pub fn rfc3339_nanos(nanos: i64) -> String {
    const NS: i64 = 1_000_000_000;
    let secs = nanos.div_euclid(NS);
    let frac = nanos.rem_euclid(NS);
    let days = secs.div_euclid(86_400);
    let sod = secs.rem_euclid(86_400);
    let (y, m, d) = civil_from_days(days);
    if !(0..=9999).contains(&y) {
        // Outside four-digit years: leave it to chrono's formatting.
        let dt = chrono::DateTime::from_timestamp_nanos(nanos);
        let mut out = dt.format("%Y-%m-%dT%H:%M:%S").to_string();
        let f = format!("{frac:09}");
        let trimmed = f.trim_end_matches('0');
        if !trimmed.is_empty() {
            out.push('.');
            out.push_str(trimmed);
        }
        out.push('Z');
        return out;
    }
    let mut buf = [0u8; 30];
    let put = |buf: &mut [u8], at: usize, v: i64, width: usize| {
        let mut v = v;
        for i in (0..width).rev() {
            buf[at + i] = b'0' + (v % 10) as u8;
            v /= 10;
        }
    };
    put(&mut buf, 0, y, 4);
    buf[4] = b'-';
    put(&mut buf, 5, i64::from(m), 2);
    buf[7] = b'-';
    put(&mut buf, 8, i64::from(d), 2);
    buf[10] = b'T';
    put(&mut buf, 11, sod / 3600, 2);
    buf[13] = b':';
    put(&mut buf, 14, sod / 60 % 60, 2);
    buf[16] = b':';
    put(&mut buf, 17, sod % 60, 2);
    let mut len = 19;
    if frac != 0 {
        buf[19] = b'.';
        put(&mut buf, 20, frac, 9);
        len = 29;
        while buf[len - 1] == b'0' {
            len -= 1;
        }
    }
    buf[len] = b'Z';
    len += 1;
    String::from_utf8_lossy(&buf[..len]).into_owned()
}

/// Proleptic Gregorian `(year, month, day)` of `days` since 1970-01-01
/// (Howard Hinnant's `civil_from_days`).
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

#[cfg(test)]
mod rfc3339_tests {
    use super::*;

    /// The direct formatting matches chrono's everywhere chrono reaches:
    /// leap days, century rules, whole seconds, every fraction length,
    /// before 1970.
    #[test]
    fn matches_chrono() {
        let chrono_text = |nanos: i64| {
            let dt = chrono::DateTime::from_timestamp_nanos(nanos);
            let mut out = dt.format("%Y-%m-%dT%H:%M:%S").to_string();
            let f = format!("{:09}", dt.timestamp_subsec_nanos());
            let t = f.trim_end_matches('0');
            if !t.is_empty() {
                out.push('.');
                out.push_str(t);
            }
            out.push('Z');
            out
        };
        let mut x: u64 = 0x1234_5678_9abc_def0;
        let mut samples = vec![
            0i64,
            1,
            -1,
            951_782_400_000_000_000,    // 2000-02-29
            4_107_542_400_000_000_000,  // 2100-02-28
            1_767_225_600_123_400_000,  // fraction 1234
            -2_208_988_800_000_000_001, // 1899-12-31T23:59:59.999999999
            i64::MAX,
            i64::MIN,
        ];
        for _ in 0..20_000 {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            samples.push(x as i64);
            samples.push((x % 4_000_000_000_000_000_000) as i64 / 1_000_000 * 1_000_000);
        }
        for n in samples {
            assert_eq!(rfc3339_nanos(n), chrono_text(n), "{n}");
        }
    }
}
