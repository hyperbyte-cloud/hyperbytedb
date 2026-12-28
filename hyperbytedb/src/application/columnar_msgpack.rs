//! Columnar MessagePack batch for `POST /write` when built with `columnar-ingest`.
//!
//! See [docs/benchmarks.md § Columnar MessagePack](../../../../docs/benchmarks.md#columnar-messagepack-write-format-v1).

use std::fmt::Write as _;

use crate::application::ingest_metadata::validate_point_count;
use crate::application::msgpack_limits::peek_columnar_values_len;
use crate::domain::database::Precision;
use crate::error::HyperbytedbError;

/// `Content-Type` for columnar msgpack v1 writes.
pub const CONTENT_TYPE: &str = "application/vnd.hyperbytedb.columnar-msgpack.v1";

pub use crate::domain::columnar_batch::{
    ColumnarMsgpackBatch, columnar_batch_to_points, columnar_timestamps_ns,
};

/// Decode the wire format from raw bytes.
pub fn decode_columnar_batch(body: &[u8]) -> Result<ColumnarMsgpackBatch, HyperbytedbError> {
    if body.is_empty() {
        return Err(HyperbytedbError::ColumnarMsgpackParse {
            reason: "empty body".into(),
        });
    }
    rmp_serde::from_slice(body).map_err(|e| HyperbytedbError::ColumnarMsgpackParse {
        reason: e.to_string(),
    })
}

/// Like [`decode_columnar_batch`] but rejects batches above `max_points` before
/// allocating the `values` vector (`0` = default cap).
pub fn decode_columnar_batch_limited(
    body: &[u8],
    max_points: usize,
) -> Result<ColumnarMsgpackBatch, HyperbytedbError> {
    if body.is_empty() {
        return Err(HyperbytedbError::ColumnarMsgpackParse {
            reason: "empty body".into(),
        });
    }
    if let Some(count) = peek_columnar_values_len(body)? {
        validate_point_count(count, max_points)?;
    }
    decode_columnar_batch(body)
}

/// Encode columnar wire data as line protocol without expanding to `Vec<Point>`.
pub fn columnar_wire_to_line_protocol(
    wire: &ColumnarMsgpackBatch,
    precision: Precision,
) -> Result<Vec<u8>, HyperbytedbError> {
    if wire.field.is_empty() {
        return Err(HyperbytedbError::ColumnarMsgpackParse {
            reason: "field name must be non-empty".into(),
        });
    }
    let n = wire.values.len();
    if n == 0 {
        return Ok(Vec::new());
    }

    let ts_raw: Vec<i64> = if let Some(ref ts) = wire.timestamps {
        if ts.len() != n {
            return Err(HyperbytedbError::ColumnarMsgpackParse {
                reason: format!(
                    "timestamps length {} does not match values length {}",
                    ts.len(),
                    n
                ),
            });
        }
        ts.clone()
    } else {
        let now = chrono::Utc::now()
            .timestamp_nanos_opt()
            .ok_or(HyperbytedbError::WallClockTimestampUnavailable)?;
        let raw = precision.from_nanos(now);
        vec![raw; n]
    };

    let mut tags = String::new();
    for (k, v) in &wire.tags {
        let _ = write!(tags, ",{k}={v}");
    }

    let mut out = String::with_capacity(n.saturating_mul(64 + tags.len() + wire.field.len()));
    for (i, value) in wire.values.iter().enumerate() {
        if i > 0 {
            out.push('\n');
        }
        let _ = write!(
            out,
            "{}{tags} {}={value} {}",
            wire.measurement, wire.field, ts_raw[i]
        );
    }
    Ok(out.into_bytes())
}

/// Decode a columnar body and expand it to points (`precision` matches the
/// `/write` query param).
///
/// Test support: the simulation rig checks its encoder against it.
#[doc(hidden)]
pub fn parse_columnar_msgpack_to_points(
    body: &[u8],
    precision: Option<&str>,
) -> Result<Vec<crate::domain::point::Point>, HyperbytedbError> {
    columnar_batch_to_points(&decode_columnar_batch(body)?, precision)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::application::line_protocol::{
        encode_points_to_line_protocol, parse_line_body_to_points,
    };

    #[test]
    fn columnar_round_trip_via_line_protocol_ms() {
        let batch = ColumnarMsgpackBatch {
            measurement: "cpu".into(),
            tags: {
                let mut m = BTreeMap::new();
                m.insert("host".into(), "h1".into());
                m
            },
            field: "idle".into(),
            values: vec![0.1, 0.2],
            timestamps: Some(vec![1_700_000_000_000_i64, 1_700_000_000_001_i64]),
        };
        let body = rmp_serde::to_vec_named(&batch).expect("encode");
        let points = parse_columnar_msgpack_to_points(&body, Some("ms")).expect("parse");
        assert_eq!(points.len(), 2);

        let lp = encode_points_to_line_protocol(&points, Precision::Millisecond).expect("lp");
        let back = parse_line_body_to_points(&lp, Some("ms")).expect("parse lp");
        assert_eq!(back.len(), 2);
        assert_eq!(back[0].measurement, "cpu");
        assert_eq!(back[0].tags.get("host"), Some(&"h1".to_string()));
    }
}
