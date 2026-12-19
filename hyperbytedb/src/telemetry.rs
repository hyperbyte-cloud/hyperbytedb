//! Request tracing over OpenTelemetry (the `otel` feature).
//!
//! The write path's spans live on the [`TARGET`] target at DEBUG, so the log
//! layer (INFO by default) never formats them. They are recorded only when
//! the server is built with `otel` and `OTEL_EXPORTER_OTLP_ENDPOINT` is set;
//! otherwise each costs a filter check. Trace context crosses nodes in a
//! W3C `traceparent` header, so a coordinator's write and the primaries'
//! handling of its forwards land in one trace.
//!
//! Added to see where an admitted write waits (fan-out, admission, WAL,
//! scheduling), which a CPU profile cannot show. Remove this module, its
//! call sites and the `otel` feature if it stops earning its keep.

/// Target of every tracing span meant for export.
pub const TARGET: &str = "hb_trace";

/// Add the current span's trace context to an outgoing peer request.
pub fn inject(
    req: crate::ports::http_client::PeerRequestBuilder,
) -> crate::ports::http_client::PeerRequestBuilder {
    #[cfg(feature = "otel")]
    {
        otel::inject(req)
    }
    #[cfg(not(feature = "otel"))]
    {
        req
    }
}

/// Make `span` a child of the trace context in an incoming request.
pub fn set_parent(span: &tracing::Span, headers: &axum::http::HeaderMap) {
    #[cfg(feature = "otel")]
    otel::set_parent(span, headers);
    #[cfg(not(feature = "otel"))]
    let _ = (span, headers);
}

/// Install logging, plus the OTLP layer when the `otel` feature is built in
/// and `OTEL_EXPORTER_OTLP_ENDPOINT` is set. Returns a guard that flushes
/// queued spans when dropped.
///
/// The log filter can be replaced at runtime with `SET log_level`.
pub fn init_logging(
    filter: tracing_subscriber::EnvFilter,
    json: bool,
) -> anyhow::Result<TelemetryGuard> {
    use tracing_subscriber::Layer;
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::util::SubscriberInitExt;

    let (filter, log_level) = reloadable(filter);
    #[cfg(feature = "otel")]
    if std::env::var_os("OTEL_EXPORTER_OTLP_ENDPOINT").is_some() {
        return otel::init(filter, json).map(|mut guard| {
            guard.log_level = Some(log_level);
            guard
        });
    }
    let registry = tracing_subscriber::registry();
    if json {
        registry
            .with(tracing_subscriber::fmt::layer().json().with_filter(filter))
            .try_init()
    } else {
        registry
            .with(tracing_subscriber::fmt::layer().with_filter(filter))
            .try_init()
    }
    .map_err(|e| anyhow::anyhow!("failed to set logging subscriber: {e}"))?;
    let mut guard = TelemetryGuard::default();
    guard.log_level = Some(log_level);
    Ok(guard)
}

type ReloadFilter =
    tracing_subscriber::reload::Layer<tracing_subscriber::EnvFilter, tracing_subscriber::Registry>;

/// Wrap the log filter so `SET log_level` can swap it.
fn reloadable(filter: tracing_subscriber::EnvFilter) -> (ReloadFilter, LogLevel) {
    let initial = filter.to_string();
    let (layer, handle) = tracing_subscriber::reload::Layer::new(filter);
    (layer, LogLevel { initial, handle })
}

/// This process's log filter, for `SET log_level`.
#[derive(Clone)]
pub struct LogLevel {
    initial: String,
    handle: tracing_subscriber::reload::Handle<
        tracing_subscriber::EnvFilter,
        tracing_subscriber::Registry,
    >,
}

impl LogLevel {
    /// Let `settings` replace the filter; without an override it is the one
    /// logging started with.
    pub fn register(&self, settings: &crate::application::runtime_settings::RuntimeSettings) {
        use crate::application::runtime_settings as rs;
        settings.set_fallback(
            rs::LOG_LEVEL,
            rs::SettingValue::Text(self.initial.clone()),
            rs::Source::Config,
        );
        let handle = self.handle.clone();
        settings.register_applier(
            rs::LOG_LEVEL,
            std::sync::Arc::new(move |v| {
                let text = v.as_text().unwrap_or_default();
                let filter = tracing_subscriber::EnvFilter::try_new(text).map_err(|e| {
                    crate::error::HyperbytedbError::Internal(format!("log_level: {e}").into())
                })?;
                handle.reload(filter).map_err(|e| {
                    crate::error::HyperbytedbError::Internal(format!("log_level: {e}").into())
                })?;
                tracing::info!(filter = text, "log filter replaced");
                Ok(())
            }),
        );
    }
}

/// Flushes and shuts down the span exporter on drop.
#[derive(Default)]
pub struct TelemetryGuard {
    #[cfg(feature = "otel")]
    provider: Option<opentelemetry_sdk::trace::SdkTracerProvider>,
    log_level: Option<LogLevel>,
}

impl TelemetryGuard {
    /// What `SET log_level` changes; `None` without [`init_logging`].
    #[must_use]
    pub fn log_level(&self) -> Option<LogLevel> {
        self.log_level.clone()
    }
}

impl Drop for TelemetryGuard {
    fn drop(&mut self) {
        #[cfg(feature = "otel")]
        if let Some(p) = self.provider.take() {
            let _ = p.shutdown();
        }
    }
}

#[cfg(feature = "otel")]
mod otel {
    use opentelemetry::propagation::{Extractor, Injector, TextMapPropagator};
    use opentelemetry::trace::TracerProvider as _;
    use opentelemetry_sdk::propagation::TraceContextPropagator;
    use opentelemetry_sdk::trace::{Sampler, SdkTracerProvider};
    use tracing_opentelemetry::OpenTelemetrySpanExt;
    use tracing_subscriber::Layer;
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::util::SubscriberInitExt;

    use super::{TARGET, TelemetryGuard};

    /// Fraction of writes traced (`HYPERBYTEDB_TRACE_SAMPLE`, default 0.02).
    /// Forwarded work follows its parent's decision.
    fn sample_ratio() -> f64 {
        std::env::var("HYPERBYTEDB_TRACE_SAMPLE")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(0.02)
    }

    pub(super) fn init(filter: super::ReloadFilter, json: bool) -> anyhow::Result<TelemetryGuard> {
        let exporter = opentelemetry_otlp::SpanExporter::builder()
            .with_http()
            .build()
            .map_err(|e| anyhow::anyhow!("OTLP exporter: {e}"))?;
        let provider = SdkTracerProvider::builder()
            .with_batch_exporter(exporter)
            .with_sampler(Sampler::ParentBased(Box::new(Sampler::TraceIdRatioBased(
                sample_ratio(),
            ))))
            .with_resource(
                opentelemetry_sdk::Resource::builder()
                    .with_service_name("hyperbytedb")
                    .build(),
            )
            .build();
        let tracer = provider.tracer("hyperbytedb");
        opentelemetry::global::set_text_map_propagator(TraceContextPropagator::new());

        let spans = tracing_opentelemetry::layer()
            .with_tracer(tracer)
            .with_filter(
                tracing_subscriber::filter::Targets::new()
                    .with_target(TARGET, tracing::Level::DEBUG),
            );
        // The log layer goes on the bare registry: the reloadable filter is
        // typed for it.
        let logs: Box<dyn Layer<tracing_subscriber::Registry> + Send + Sync> = if json {
            Box::new(tracing_subscriber::fmt::layer().json().with_filter(filter))
        } else {
            Box::new(tracing_subscriber::fmt::layer().with_filter(filter))
        };
        tracing_subscriber::registry()
            .with(logs)
            .with(spans)
            .try_init()
            .map_err(|e| anyhow::anyhow!("failed to set logging subscriber: {e}"))?;
        tracing::info!(ratio = sample_ratio(), "exporting request traces over OTLP");
        Ok(TelemetryGuard {
            provider: Some(provider),
            log_level: None,
        })
    }

    struct HeaderInjector<'a>(&'a mut axum::http::HeaderMap);

    impl Injector for HeaderInjector<'_> {
        fn set(&mut self, key: &str, value: String) {
            if let (Ok(k), Ok(v)) = (
                axum::http::HeaderName::from_bytes(key.as_bytes()),
                axum::http::HeaderValue::from_str(&value),
            ) {
                self.0.insert(k, v);
            }
        }
    }

    struct HeaderExtractor<'a>(&'a axum::http::HeaderMap);

    impl Extractor for HeaderExtractor<'_> {
        fn get(&self, key: &str) -> Option<&str> {
            self.0.get(key).and_then(|v| v.to_str().ok())
        }

        fn keys(&self) -> Vec<&str> {
            self.0.keys().map(|k| k.as_str()).collect()
        }
    }

    pub(super) fn inject(
        req: crate::ports::http_client::PeerRequestBuilder,
    ) -> crate::ports::http_client::PeerRequestBuilder {
        let cx = tracing::Span::current().context();
        let mut headers = axum::http::HeaderMap::new();
        TraceContextPropagator::new().inject_context(&cx, &mut HeaderInjector(&mut headers));
        req.headers(headers)
    }

    pub(super) fn set_parent(span: &tracing::Span, headers: &axum::http::HeaderMap) {
        let cx = TraceContextPropagator::new().extract(&HeaderExtractor(headers));
        let _ = span.set_parent(cx);
    }
}

// ── Per-stage latency: one histogram per request path, a `stage` label per lap.

/// Records the time since the previous lap (or since creation) under a
/// stage name.
pub struct StageTimer {
    metric: &'static str,
    last: std::time::Instant,
}

impl StageTimer {
    #[must_use]
    pub fn new(metric: &'static str) -> Self {
        Self {
            metric,
            last: std::time::Instant::now(),
        }
    }

    /// Record the time since the last lap as `stage`, and start the next.
    pub fn lap(&mut self, stage: &'static str) {
        let now = std::time::Instant::now();
        metrics::histogram!(self.metric, "stage" => stage)
            .record(now.duration_since(self.last).as_secs_f64());
        self.last = now;
    }
}

/// Measure how late the async runtime wakes a task: sleep 10 ms, record how
/// much longer it took. Starved workers (blocked on a lock, or the whole
/// pod frozen by its CPU quota) show up here whatever the cause.
pub fn spawn_scheduling_probe() {
    tokio::spawn(async {
        let nominal = std::time::Duration::from_millis(10);
        loop {
            let start = std::time::Instant::now();
            tokio::time::sleep(nominal).await;
            let late = start.elapsed().saturating_sub(nominal);
            metrics::histogram!("hyperbytedb_runtime_wake_delay_seconds")
                .record(late.as_secs_f64());
            tokio::time::sleep(std::time::Duration::from_millis(40)).await;
        }
    });
}
