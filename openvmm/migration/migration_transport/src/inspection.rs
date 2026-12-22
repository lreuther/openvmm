// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Shows the state of an instance to a person that investigates a problem.
//!
//! The most important question is why an operation does not complete. A pending
//! generation therefore names each channel that it waits for.

use crate::channel::table;
use crate::core::Core;
use inspect::AsDebug;
use inspect::Inspect;
use inspect::Request;
use inspect::Response;

impl Inspect for Core {
    fn inspect(&self, req: Request<'_>) {
        let config = &self.config;
        let mut resp = req.respond();
        resp.field("instance_id", &config.instance_id)
            .field("role", AsDebug(config.role))
            .merge(inspect::adhoc(|req| self.inspect_lifecycle(req)))
            .field("negotiated", self.negotiated())
            .field("failure_detection", self.monitor.get())
            .field("buffer_memory_limit", config.limits.memory_budget)
            .field("control_delay_bounds", table::delay_bounds(self))
            .field("backend", &**self.io())
            .field("rates", inspect::iter_by_index(&self.connection_rates))
            .field("queued_control_frames", self.control.len())
            .field("codec", self.codec.get());
        if config.latency_probes.is_some() {
            resp.field("control_round_trips", self.probes.round_trips())
                .counter("control_delay_exceeded", self.probes.exceeded());
        }
        self.inspect_channels(&mut resp);
    }
}

impl Core {
    fn inspect_channels(&self, resp: &mut Response<'_>) {
        // The lock of the table is not held while the channels are inspected.
        let mut channels = {
            let table = self.table.lock();
            resp.merge(&*table);
            table.channels()
        };
        channels.sort_by_key(|channel| channel.id());
        let channels = channels.iter().map(|channel| (channel.id(), channel));
        resp.field("channels", inspect::iter_by_key(channels));
    }
}
