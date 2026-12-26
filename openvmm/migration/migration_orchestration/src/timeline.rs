// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! When each part of an attempt started and ended.

use crate::clock::HostTime;
use inspect::Inspect;
use openvmm_defs::migration::BlackoutTime;
use parking_lot::Mutex;
use std::fmt::Write;
use std::time::Duration;

/// Shorter operations do not matter for the blackout.
const RELEVANT: Duration = Duration::from_micros(50);

/// Records the operations of an attempt.
#[derive(Default)]
pub struct Timeline(Mutex<Vec<Entry>>);

#[derive(Debug, Clone, PartialEq, Eq)]
struct Entry {
    name: String,
    start: HostTime,
    end: HostTime,
}

impl Timeline {
    /// Records how long `operation` takes.
    pub async fn time<T>(&self, name: &str, operation: impl Future<Output = T>) -> T {
        let start = HostTime::now();
        let result = operation.await;
        self.record(name, start);
        result
    }

    /// Records an operation that ends now.
    pub fn record(&self, name: &str, start: HostTime) {
        self.add(name, start, HostTime::now());
    }

    fn add(&self, name: &str, start: HostTime, end: HostTime) {
        let duration = end.since(start);
        tracing::debug!(name, start = ?start, ?duration, "timeline");
        self.0.lock().push(Entry {
            name: name.into(),
            start,
            end,
        });
    }

    /// Describes the operations that define the time between two points.
    ///
    /// Something that follows an operation usually waited for it. The path
    /// therefore goes backwards from the end: before each operation is the one
    /// that ended last.
    pub fn critical_path(&self, start: HostTime, end: HostTime) -> String {
        let mut entries = self.0.lock().clone();
        entries.retain(|entry| entry.end > start && entry.end.since(entry.start) >= RELEVANT);
        entries.sort_by_key(|entry| entry.end);
        let mut path = Vec::new();
        let mut time = end;
        while let Some(entry) = entries.pop() {
            if entry.end <= time {
                time = entry.start;
                path.push(entry);
            }
        }
        let mut text = String::new();
        for entry in path.iter().rev() {
            let duration = entry.end.since(entry.start.max(start));
            let separator = if text.is_empty() { "" } else { ", " };
            let ms = duration.as_secs_f64() * 1000.0;
            let _ = write!(text, "{separator}{} {ms:.1} ms", entry.name);
        }
        text
    }

    /// Writes a warning if the VM did not run for longer than `limit`. `start` and
    /// `end` are the times of the blackout on this node.
    pub fn check_blackout(
        &self,
        time: BlackoutTime,
        limit: Duration,
        start: HostTime,
        end: HostTime,
    ) {
        if Duration::from_micros(time.duration_us) > limit {
            tracing::warn!(
                duration_us = time.duration_us,
                uncertainty_us = time.uncertainty_us,
                ?limit,
                critical_path = self.critical_path(start, end),
                "the VM did not run for a long time"
            );
        }
    }
}

impl Inspect for Timeline {
    fn inspect(&self, req: inspect::Request<'_>) {
        let mut resp = req.respond();
        for (index, Entry { name, start, end }) in self.0.lock().iter().enumerate() {
            resp.child(&index.to_string(), |req| {
                req.respond()
                    .field("name", name)
                    .display_debug("start", start)
                    .display_debug("duration", &end.since(*start));
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_with_tracing::test;

    #[test]
    fn critical_path_contains_the_last_operations() {
        // The first call defines the start of the clock.
        HostTime::now();
        std::thread::sleep(Duration::from_millis(11));
        let end = HostTime::now();
        let point = |ms: u64| end.microseconds_before((10 - ms) * 1000);
        let points = [0, 2, 3, 5, 9, 10].map(point);
        let timeline = Timeline::default();
        for (name, from, to) in [
            ("stop", 0, 1),
            // Ends in parallel, and nobody waits for it.
            ("save", 1, 2),
            ("memory", 1, 4),
            ("restore", 4, 5),
            ("later", 5, 5),
        ] {
            timeline.add(name, points[from], points[to]);
        }
        let path = timeline.critical_path(points[0], points[5]);
        let names = path.split(", ").map(|part| part.split(' ').next().unwrap());
        assert!(names.eq(["stop", "memory", "restore"]), "{path}");
        assert_eq!(timeline.critical_path(points[5], points[5]), "");
    }
}
