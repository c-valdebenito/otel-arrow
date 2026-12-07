// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Transport-neutral telemetry for adopting published client TLS material.

use otel_arrow_dfe_engine::context::PipelineContext;
use otel_arrow_dfe_telemetry::error::Error;
use otel_arrow_dfe_telemetry::instrument::{Counter, Gauge};
use otel_arrow_dfe_telemetry::metrics::{MeasurementMetricSet, MetricSet, MetricSetSnapshot};
use otel_arrow_dfe_telemetry::reporter::MetricsReporter;
use otel_arrow_dfe_telemetry_macros::{AttributeEnum, attribute_set, metric_set};
use std::future::Future;
use tokio::time::Instant;

#[derive(Debug, Clone, Copy, AttributeEnum)]
enum InstallationOutcome {
    Success,
    Failure,
}

#[attribute_set(item, measurement)]
#[derive(Debug, Clone, Copy)]
struct InstallationAttributes {
    outcome: InstallationOutcome,
}

#[metric_set(name = "exporter.tls.installation", measurement_attributes = InstallationAttributes)]
#[derive(Debug, Default, Clone)]
struct InstallationMetrics {
    /// Completed attempts to adopt updated TLS material for new work.
    #[metric(unit = "{attempt}")]
    attempts: Counter<u64>,
}

#[metric_set(name = "exporter.tls.update")]
#[derive(Debug, Default, Clone)]
struct UpdateMetrics {
    /// Whether newer validated material remains uninstalled (0 or 1).
    #[metric(unit = "1")]
    pending: Gauge<u64>,
    /// Monotonic elapsed time in the continuous exporter-observed pending period.
    #[metric(unit = "s")]
    pending_duration: Gauge<f64>,
}

/// Exporter-local installation accounting, independent of providers and transports.
///
/// Create only for active automatic reload. Observe before constructing a replacement
/// and again against the latest publication after construction, even on failure.
/// Record only completed replacement attempts, never startup or cancelled builds.
pub(super) struct TlsInstallationMetrics {
    attempts: MeasurementMetricSet<InstallationMetrics>,
    update: MetricSet<UpdateMetrics>,
    pending_since: Option<Instant>,
}

impl TlsInstallationMetrics {
    pub(super) fn register(pipeline: &PipelineContext) -> Self {
        Self {
            attempts: InstallationMetrics::register(pipeline),
            update: UpdateMetrics::register(pipeline),
            pending_since: None,
        }
    }

    /// Reconcile against the latest publication, not just the snapshot being built.
    pub(super) fn observe(&mut self, installed: u64, published: u64) {
        if published > installed {
            _ = self.pending_since.get_or_insert_with(Instant::now);
        } else {
            self.pending_since = None;
        }
    }

    pub(super) fn record_attempt(&mut self, success: bool) {
        self.attempts
            .with(InstallationAttributes {
                outcome: if success {
                    InstallationOutcome::Success
                } else {
                    InstallationOutcome::Failure
                },
            })
            .attempts
            .inc();
    }

    /// Account only completed builds and reconcile publications made while awaiting one.
    pub(super) async fn installation(
        &mut self,
        installed: u64,
        candidate: u64,
        published: impl Fn() -> u64,
        replacement: impl Future<Output = Option<bool>>,
    ) {
        self.observe(installed, published());
        let result = replacement.await;
        if let Some(success) = result {
            self.record_attempt(success);
        }
        self.observe(
            if result == Some(true) {
                candidate
            } else {
                installed
            },
            published(),
        );
    }

    fn sample(&mut self) {
        self.update
            .pending
            .set(u64::from(self.pending_since.is_some()));
        self.update.pending_duration.set(
            self.pending_since
                .map_or(0.0, |since| since.elapsed().as_secs_f64()),
        );
    }

    pub(super) fn report(&mut self, reporter: &mut MetricsReporter) -> Result<(), Error> {
        self.sample();
        reporter.report_measurement(&mut self.attempts)?;
        reporter.report(&mut self.update)
    }

    pub(super) fn terminal_snapshots(&mut self) -> Vec<MetricSetSnapshot> {
        self.sample();
        let mut snapshots = self.attempts.terminal_snapshots();
        snapshots.extend(self.update.terminal_snapshots());
        snapshots
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::FutureExt;
    use otel_arrow_dfe_engine::testing::test_pipeline_ctx;
    use std::cell::Cell;
    use std::time::Duration;
    use tokio::sync::oneshot;

    fn update(snapshots: &[MetricSetSnapshot]) -> (u64, f64) {
        let snapshot = snapshots
            .iter()
            .find(|snapshot| snapshot.descriptor().name == "exporter.tls.update")
            .expect("TLS update snapshot");
        let value = |name| {
            let index = snapshot
                .descriptor()
                .metrics
                .iter()
                .position(|metric| metric.name == name)
                .expect("update metric");
            snapshot.get_metrics()[index].to_f64()
        };
        (value("pending") as u64, value("pending.duration"))
    }

    fn attempts(snapshots: &[MetricSetSnapshot], outcome: &str) -> u64 {
        snapshots
            .iter()
            .filter(|snapshot| {
                snapshot.descriptor().name == "exporter.tls.installation"
                    && snapshot.measurement_attribute_value("outcome") == Some(outcome)
            })
            .map(|snapshot| snapshot.get_metrics()[0].to_u64_lossy())
            .sum()
    }

    /// Scenario: failure is followed by a successful build superseded during construction,
    /// idle telemetry collection, and a coalesced replacement that catches up.
    /// Guarantees: every completed build has one outcome, pending time stays continuous
    /// across failures/publications, idle samples advance, and catching up emits zeros.
    #[tokio::test(start_paused = true)]
    async fn pending_survives_failure_and_publication_during_build() {
        let (pipeline, _) = test_pipeline_ctx();
        let mut metrics = TlsInstallationMetrics::register(&pipeline);
        let published = Cell::new(1);
        metrics
            .installation(0, 1, || published.get(), async { Some(false) })
            .await;
        tokio::time::advance(Duration::from_secs(2)).await;

        {
            let (complete, completed) = oneshot::channel();
            let build = metrics.installation(0, 1, || published.get(), async {
                completed.await.expect("controlled construction")
            });
            tokio::pin!(build);
            assert!(build.as_mut().now_or_never().is_none());
            tokio::time::advance(Duration::from_secs(3)).await;
            published.set(2);
            complete.send(Some(true)).unwrap();
            build.await;
        }
        let (rx, mut reporter) = MetricsReporter::create_new_and_receiver(8);
        metrics.report(&mut reporter).unwrap();
        let snapshots: Vec<_> = rx.try_iter().collect();
        assert_eq!(update(&snapshots), (1, 5.0));
        assert_eq!(attempts(&snapshots, "failure"), 1);
        assert_eq!(attempts(&snapshots, "success"), 1);

        tokio::time::advance(Duration::from_secs(4)).await;
        metrics.report(&mut reporter).unwrap();
        let snapshots: Vec<_> = rx.try_iter().collect();
        assert_eq!(update(&snapshots), (1, 9.0));
        assert_eq!(
            snapshots.len(),
            1,
            "idle reporting must not recount attempts"
        );

        published.set(4);
        metrics
            .installation(1, 4, || published.get(), async { Some(true) })
            .await;
        let snapshots = metrics.terminal_snapshots();
        assert_eq!(update(&snapshots), (0, 0.0));
        assert_eq!(attempts(&snapshots, "success"), 1);
        assert_eq!(attempts(&snapshots, "failure"), 0);

        published.set(5);
        metrics.observe(4, published.get());
        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(update(&metrics.terminal_snapshots()), (1, 1.0));
    }

    /// Scenario: a replacement is cancelled while constructing, then a duplicate
    /// notification is skipped and terminal state is collected without new work.
    /// Guarantees: cancellation/skips invent no outcomes and terminal sampling retains lag.
    #[tokio::test(start_paused = true)]
    async fn cancelled_and_skipped_builds_are_not_completed_attempts() {
        let (pipeline, _) = test_pipeline_ctx();
        let mut metrics = TlsInstallationMetrics::register(&pipeline);
        {
            let build = metrics.installation(0, 1, || 1, std::future::pending());
            tokio::pin!(build);
            assert!(build.as_mut().now_or_never().is_none());
        }
        tokio::time::advance(Duration::from_secs(7)).await;
        metrics.installation(0, 1, || 1, async { None }).await;
        let snapshots = metrics.terminal_snapshots();
        assert_eq!(snapshots.len(), 1);
        assert_eq!(update(&snapshots), (1, 7.0));
    }

    /// Scenario: reporting is backpressured after installation failure and an exporter
    /// replacement registers independent bookkeeping on the same node scope.
    /// Guarantees: terminal snapshots retain deferred outcomes/current lag, while
    /// replacement starts at zero with no startup attempts and no extra item identity.
    #[tokio::test(start_paused = true)]
    async fn deferred_reporting_and_replacement_are_isolated() {
        let (pipeline, _) = test_pipeline_ctx();
        let mut original = TlsInstallationMetrics::register(&pipeline);
        original
            .installation(0, 1, || 1, async { Some(false) })
            .await;
        let (_rx, mut reporter) = MetricsReporter::create_new_and_receiver(0);
        original.report(&mut reporter).unwrap();
        tokio::time::advance(Duration::from_secs(6)).await;
        let snapshots = original.terminal_snapshots();
        assert_eq!(attempts(&snapshots, "failure"), 1);
        assert_eq!(update(&snapshots), (1, 6.0));

        let mut replacement = TlsInstallationMetrics::register(&pipeline);
        assert_eq!(
            replacement.update.entity_key(),
            original.update.entity_key()
        );
        assert_eq!(
            replacement.attempts.entity_key(),
            original.update.entity_key()
        );
        let snapshots = replacement.terminal_snapshots();
        assert_eq!(snapshots.len(), 1, "startup has no attempt outcomes");
        assert_eq!(update(&snapshots), (0, 0.0));
        assert_eq!(snapshots[0].measurement_attributes().count(), 0);
    }
}
