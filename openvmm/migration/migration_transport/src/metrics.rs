// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Work that repeats in each metrics interval.

use crate::backend::BackendIo;
use crate::core::Core;
use crate::stats::Rates;
use pal_async::timer::Instant;
use pal_async::timer::PolledTimer;

/// Updates the rates of all channels and connections until it is cancelled.
pub(crate) async fn run(core: &Core, io: &dyn BackendIo) {
    let mut timer = PolledTimer::new(&*core.driver);
    let mut next = Instant::now();
    loop {
        let now = Instant::now();
        let channels = core.table.lock().channels();
        for channel in channels {
            channel.counters().update_rates(now);
        }
        for (rates, stats) in core.connection_rates.iter().zip(io.connection_stats()) {
            Rates::update(rates, stats.bytes_sent, stats.bytes_received, now);
        }
        next = next
            .saturating_add(core.config.timeouts.metrics_interval)
            .max(now);
        timer.sleep_until(next).await;
    }
}
