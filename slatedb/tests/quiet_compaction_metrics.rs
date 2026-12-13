//! Check metric registration with the process logger isolated in this test binary.

use std::sync::Arc;
use std::time::Duration;

use log::{Level, Log, Metadata, Record};
use object_store::memory::InMemory;
use parking_lot::Mutex;
use slatedb::compactor::stats::{COMPACTOR_EPOCH, SSTS_WRITTEN, WORKER_ID_LABEL};
use slatedb::config::{CompactorOptions, MetricLevel, Settings};
use slatedb::RawDb as Db;
use slatedb_common::metrics::{lookup_metric, DefaultMetricsRecorder};
use slatedb_common::{utils::timeout, DefaultSystemClock};

struct DuplicateWarnings(Mutex<Vec<String>>);

impl Log for DuplicateWarnings {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.level() == Level::Warn && metadata.target() == "slatedb_common::metrics"
    }

    fn log(&self, record: &Record<'_>) {
        if self.enabled(record.metadata()) {
            let message = record.args().to_string();
            if message.starts_with("duplicate metric registration:") {
                self.0.lock().push(message);
            }
        }
    }

    fn flush(&self) {}
}

#[tokio::test]
async fn quiet_compactor_registers_each_metric_once() {
    static WARNINGS: DuplicateWarnings = DuplicateWarnings(Mutex::new(Vec::new()));
    log::set_logger(&WARNINGS).expect("install the duplicate registration logger");
    log::set_max_level(log::LevelFilter::Warn);

    for deferred in [false, true] {
        let recorder = Arc::new(DefaultMetricsRecorder::new());
        let db = Db::builder("quiet-metrics", Arc::new(InMemory::new()))
            .with_settings(Settings {
                metric_level: MetricLevel::Debug,
                compactor_options: Some(CompactorOptions {
                    quiet_embedded: true,
                    ..Default::default()
                }),
                ..Default::default()
            })
            .with_metrics_recorder(recorder.clone())
            .with_deferred_compactor_init(deferred)
            .build()
            .await
            .expect("open the database with quiet compaction");
        timeout(
            Arc::new(DefaultSystemClock::new()),
            Duration::from_secs(10),
            || "the compactor epoch did not advance",
            async {
                while lookup_metric(&recorder, COMPACTOR_EPOCH).is_none_or(|epoch| epoch <= 0) {
                    tokio::task::yield_now().await;
                }
                Ok(())
            },
        )
        .await
        .expect("the coordinator must finish initialization");
        db.close().await.expect("close the database");

        let warnings = WARNINGS.0.lock();
        assert!(warnings.is_empty(), "deferred={deferred}: {warnings:?}");
        let metrics = recorder.snapshot();
        assert_eq!(metrics.by_name(SSTS_WRITTEN).len(), 2);
        assert!(metrics
            .by_name_and_labels(SSTS_WRITTEN, &[(WORKER_ID_LABEL, "embedded")])
            .is_some());
    }
}
