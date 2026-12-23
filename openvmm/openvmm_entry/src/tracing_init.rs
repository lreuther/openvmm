// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

use anyhow::Context as _;
use anyhow::anyhow;
use std::io::IsTerminal;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::Layer as _;
use tracing_subscriber::filter::FilterFn;
use tracing_subscriber::filter::filter_fn;
use tracing_subscriber::fmt::format::FmtSpan;
use tracing_subscriber::fmt::format::Format;
use tracing_subscriber::fmt::time::uptime;

const PERF_TARGET: &str = "openvmm::perf";
const PERF_TARGET_PREFIX: &str = "openvmm::perf::";

/// The target of periodic events that contain metrics as fields.
const METRICS_TARGET: &str = "migration_transport::metrics";

#[cfg(windows)]
const OPENVMM_PROVIDER_GUID: guid::Guid = guid::guid!("22bc55fe-2116-5adc-12fb-3fadfd7e360c");
#[cfg(windows)]
const OPENVMM_KEYWORD_TRACE_LEVEL: u64 = 0x1;

/// Keeps optional tracing exporters alive until process shutdown.
pub struct TracingGuard {
    #[cfg(feature = "otel")]
    _otel: Option<otel_tracing::TracerProviderGuard>,
}

/// Reads an environment variable, falling back to a legacy variable (replacing
/// "OPENVMM_" with "HVLITE_") if the original is not set.
fn legacy_openvmm_env(name: &str) -> Result<String, std::env::VarError> {
    std::env::var(name).or_else(|_| {
        std::env::var(format!(
            "HVLITE_{}",
            name.strip_prefix("OPENVMM_").unwrap_or(name)
        ))
    })
}

/// Returns the filter for all outputs. `log` overrides the default level.
fn global_filter(log: Option<&str>, enable_metrics: bool) -> anyhow::Result<EnvFilter> {
    // Enable tracing for paravisor_log by default since this is passed through
    // from the guest (but still allow it to be disabled via OPENVMM_LOG).
    let mut directives = "paravisor_log=trace".to_owned();
    if enable_metrics {
        directives += &format!(",{METRICS_TARGET}=debug");
    }
    directives += &format!(",{}", log.unwrap_or("info"));
    EnvFilter::try_new(directives).context("invalid OPENVMM_LOG")
}

/// Returns the filter for stderr. Excludes events for other outputs.
fn stderr_filter(log_metrics: bool) -> FilterFn<impl Fn(&tracing::Metadata<'_>) -> bool> {
    filter_fn(move |metadata| {
        let target = metadata.target();
        target != PERF_TARGET
            && !target.starts_with(PERF_TARGET_PREFIX)
            && (log_metrics || target != METRICS_TARGET)
    })
}

/// Enables tracing output to stderr.
pub fn enable_tracing() -> anyhow::Result<TracingGuard> {
    use tracing_subscriber::fmt::writer::BoxMakeWriter;
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::util::SubscriberInitExt;

    fn env_bool(result: Result<String, std::env::VarError>) -> bool {
        result.is_ok_and(|v| !v.is_empty() && v != "0")
    }

    let log_metrics = env_bool(std::env::var("OPENVMM_LOG_METRICS"));
    let log = legacy_openvmm_env("OPENVMM_LOG").ok();
    let filter = global_filter(log.as_deref(), log_metrics)?;

    if env_bool(legacy_openvmm_env("OPENVMM_DISABLE_TRACING_RATELIMITS")) {
        tracelimit::disable_rate_limiting(true);
    }

    let is_terminal = std::io::stderr().is_terminal();
    let writer = if is_terminal {
        // Convert LF to CRLF in logs since the output terminal may be in raw mode.
        BoxMakeWriter::new(|| tracing_helpers::formatter::CrlfWriter::new(std::io::stderr()))
    } else {
        BoxMakeWriter::new(std::io::stderr)
    };

    let span_events = if env_bool(std::env::var("OPENVMM_LOG_SPANS")) {
        FmtSpan::NEW | FmtSpan::CLOSE
    } else {
        FmtSpan::NONE
    };

    let format = Format::default()
        .with_timer(uptime())
        .with_ansi(is_terminal);
    let fmt_layer = tracing_subscriber::fmt::layer()
        .event_format(format)
        .with_span_events(span_events)
        .fmt_fields(tracing_helpers::formatter::FieldFormatter)
        .log_internal_errors(true)
        .with_writer(writer)
        .with_filter(stderr_filter(log_metrics));

    let sub = tracing_subscriber::Registry::default()
        .with(fmt_layer)
        .with(filter);

    #[cfg(feature = "otel")]
    let (sub, otel_guard) = {
        let (otel_layer, otel_guard) = if env_bool(std::env::var("OPENVMM_OTEL")) {
            let build_info = openvmm_build_info::get();
            let (layer, guard) = otel_tracing::init_native_layer("openvmm", build_info.version())
                .context("failed to initialize OpenTelemetry tracing")?;
            (Some(layer), Some(guard))
        } else {
            (None, None)
        };
        (sub.with(otel_layer), otel_guard)
    };

    // Enable an ETW layer on Windows.
    // TODO: include the process name and maybe a VM ID?
    #[cfg(windows)]
    let sub = {
        let mut etw =
            win_etw_tracing::TracelogSubscriber::new(OPENVMM_PROVIDER_GUID, "Microsoft.HvLite")
                .map_err(|e| anyhow!("failed to start ETW provider: {:?}", e))?;

        // Set a keyword for events at "trace" level to distinguish them from "debug" level events,
        // since both are logged at the ETW "Verbose" level.
        etw.set_trace_keyword(OPENVMM_KEYWORD_TRACE_LEVEL);
        sub.with(etw)
    };

    sub.try_init()
        .map_err(|e| anyhow!(e).context("failed to enable tracing"))?;

    Ok(TracingGuard {
        #[cfg(feature = "otel")]
        _otel: otel_guard,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use parking_lot::Mutex;
    use std::sync::Arc;
    use tracing_subscriber::layer::Context;
    use tracing_subscriber::layer::SubscriberExt;

    /// Records the targets of all events.
    #[derive(Clone, Default)]
    struct Targets(Arc<Mutex<Vec<String>>>);

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Targets {
        fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
            self.0.lock().push(event.metadata().target().to_owned());
        }
    }

    /// Returns the targets of the events in stderr and in the other outputs.
    fn outputs(
        log: Option<&str>,
        enable_metrics: bool,
        log_metrics: bool,
    ) -> (Vec<String>, Vec<String>) {
        let (stderr, others) = (Targets::default(), Targets::default());
        let subscriber = tracing_subscriber::registry()
            .with(stderr.clone().with_filter(stderr_filter(log_metrics)))
            .with(global_filter(log, enable_metrics).unwrap())
            .with(others.clone());
        tracing::subscriber::with_default(subscriber, || {
            tracing::debug!(target: METRICS_TARGET, value = 1);
            tracing::info!(target: PERF_TARGET, "perf");
            tracing::info!(target: "info", "info");
            tracing::debug!(target: "debug", "debug");
            tracing::trace!(target: "paravisor_log", "paravisor");
        });
        let targets = |targets: Targets| std::mem::take(&mut *targets.0.lock());
        (targets(stderr), targets(others))
    }

    #[test]
    fn metrics_reach_only_the_requested_outputs() {
        const DEFAULT: [&str; 2] = ["info", "paravisor_log"];
        let (stderr, others) = outputs(None, false, false);
        assert_eq!(stderr, DEFAULT);
        assert!(!others.iter().any(|target| target == METRICS_TARGET));

        // Metrics for other outputs do not appear in stderr.
        let (stderr, others) = outputs(None, true, false);
        assert_eq!(stderr, DEFAULT);
        assert_eq!(others[0], METRICS_TARGET);
        let (stderr, _) = outputs(Some("debug"), false, false);
        assert_eq!(stderr, ["info", "debug", "paravisor_log"]);

        let (stderr, _) = outputs(None, true, true);
        assert_eq!(stderr, [METRICS_TARGET, "info", "paravisor_log"]);

        // OPENVMM_LOG has priority.
        let log = format!("info,{METRICS_TARGET}=off,paravisor_log=off");
        let (stderr, others) = outputs(Some(&log), true, true);
        assert_eq!(stderr, ["info"]);
        assert_eq!(others, [PERF_TARGET, "info"]);
    }
}
