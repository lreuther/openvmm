// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Counts the resources of this process.

use anyhow::Context;
use pal_async::DefaultDriver;
use pal_async::timer::PolledTimer;
use serde::Deserialize;
use serde::Serialize;
use std::time::Duration;
use std::time::Instant;

// Windows creates thread-pool workers and handles on demand, so the counts of
// a process vary even without a leak. These increases are tolerated.
const THREAD_TOLERANCE: u64 = if cfg!(windows) { 2 } else { 0 };
const HANDLE_TOLERANCE: u64 = if cfg!(windows) { 8 } else { 0 };

/// The resources that this process uses.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Resources {
    /// The number of threads.
    pub threads: u64,
    /// The number of file descriptors or handles.
    pub handles: u64,
    /// The memory that belongs only to this process, in bytes.
    pub memory: u64,
}

impl Resources {
    /// Returns the current values, or `None` if the platform is not supported.
    pub fn now() -> Option<Self> {
        platform::now()
    }

    /// Waits until the process uses no more threads and handles than before,
    /// except for what the platform tolerates. Returns the current values.
    pub async fn wait_for_release(
        &self,
        driver: &DefaultDriver,
        limit: Duration,
    ) -> anyhow::Result<Self> {
        let mut timer = PolledTimer::new(driver);
        let start = Instant::now();
        loop {
            let now = Self::now().context("failed to count the resources")?;
            if now.threads <= self.threads + THREAD_TOLERANCE
                && now.handles <= self.handles + HANDLE_TOLERANCE
            {
                return Ok(now);
            }
            anyhow::ensure!(
                start.elapsed() < limit,
                "resources are leaked: {self:?} before, {now:?} afterwards"
            );
            timer.sleep(Duration::from_millis(10)).await;
        }
    }
}

#[cfg(target_os = "linux")]
mod platform {
    use super::Resources;

    pub fn now() -> Option<Resources> {
        let count = |path| Some(fs_err::read_dir(path).ok()?.count() as u64);
        let status = fs_err::read_to_string("/proc/self/status").ok()?;
        let memory = status
            .lines()
            .find_map(|line| line.strip_prefix("RssAnon:"))?;
        let memory: u64 = memory.trim().strip_suffix(" kB")?.parse().ok()?;
        Some(Resources {
            threads: count("/proc/self/task")?,
            handles: count("/proc/self/fd")?,
            memory: memory * 1024,
        })
    }
}

#[cfg(windows)]
mod platform {
    // UNSAFETY: Needed to query the counters of this process.
    #![expect(unsafe_code)]

    use super::Resources;
    use windows::Win32::System::ProcessStatus::GetProcessMemoryInfo;
    use windows::Win32::System::ProcessStatus::PROCESS_MEMORY_COUNTERS;
    use windows::Win32::System::Threading::GetCurrentProcess;
    use windows::Win32::System::Threading::GetProcessHandleCount;

    pub fn now() -> Option<Resources> {
        let mut handles = 0;
        let mut memory = PROCESS_MEMORY_COUNTERS::default();
        // SAFETY: the handle of the current process is always valid, and the
        // pointers refer to structures of the expected type and size.
        unsafe {
            GetProcessHandleCount(GetCurrentProcess(), &mut handles).ok()?;
            GetProcessMemoryInfo(
                GetCurrentProcess(),
                &mut memory,
                size_of::<PROCESS_MEMORY_COUNTERS>() as u32,
            )
            .ok()?;
        }
        Some(Resources {
            threads: crate::usage::thread_count()?,
            handles: handles.into(),
            memory: memory.PagefileUsage as u64,
        })
    }
}

#[cfg(not(any(target_os = "linux", windows)))]
mod platform {
    pub fn now() -> Option<super::Resources> {
        None
    }
}
