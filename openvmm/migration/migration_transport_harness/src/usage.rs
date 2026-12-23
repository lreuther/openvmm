// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! CPU time and memory of this process.

use serde::Deserialize;
use serde::Serialize;
use std::collections::BTreeMap;

/// The CPU time of a group of threads, in seconds.
#[derive(Debug, Copy, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ThreadUsage {
    /// The time in user mode.
    pub user: f64,
    /// The time in kernel mode.
    pub kernel: f64,
}

impl ThreadUsage {
    /// Returns the total time.
    pub fn total(&self) -> f64 {
        self.user + self.kernel
    }

    fn since(&self, start: &Self) -> Self {
        Self {
            user: self.user - start.user,
            kernel: self.kernel - start.kernel,
        }
    }
}

/// The resources that a process used.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Usage {
    /// The CPU time of the process.
    pub process: ThreadUsage,
    /// The CPU time of the threads that still run, by name. Threads with the
    /// same name are combined. Empty if the platform is not supported.
    pub threads: BTreeMap<String, ThreadUsage>,
    /// The highest memory consumption of the process until now, in bytes.
    pub peak_memory: u64,
}

impl Usage {
    /// Returns the current values, or `None` if the platform is not supported.
    pub fn now() -> Option<Self> {
        platform::now()
    }

    /// Returns the difference to an earlier measurement. The peak memory is not
    /// a difference.
    pub fn since(&self, start: &Self) -> Self {
        let threads = self.threads.iter().map(|(name, usage)| {
            let start = start.threads.get(name).copied().unwrap_or_default();
            (name.clone(), usage.since(&start))
        });
        Self {
            process: self.process.since(&start.process),
            threads: threads.collect(),
            peak_memory: self.peak_memory,
        }
    }
}

/// Returns the number of threads of this process.
#[cfg(windows)]
pub(crate) fn thread_count() -> Option<u64> {
    platform::thread_count()
}

#[cfg(target_os = "linux")]
mod platform {
    use super::ThreadUsage;
    use super::Usage;

    /// The unit of the times in `/proc`. It is the same on all architectures
    /// that OpenVMM supports.
    const TICKS_PER_SECOND: f64 = 100.0;

    /// Parses a `stat` file. Returns the name and the CPU time.
    fn parse_stat(stat: &str) -> Option<(&str, ThreadUsage)> {
        // The name can contain spaces and parentheses.
        let (head, fields) = stat.rsplit_once(") ")?;
        let (_, name) = head.split_once('(')?;
        let mut fields = fields.split(' ').skip(11);
        let mut ticks = || Some(fields.next()?.parse::<u64>().ok()? as f64 / TICKS_PER_SECOND);
        Some((
            name,
            ThreadUsage {
                user: ticks()?,
                kernel: ticks()?,
            },
        ))
    }

    pub fn now() -> Option<Usage> {
        let stat = fs_err::read_to_string("/proc/self/stat").ok()?;
        let mut usage = Usage {
            process: parse_stat(&stat)?.1,
            ..Default::default()
        };
        for thread in fs_err::read_dir("/proc/self/task").ok()? {
            // A thread can end at any time.
            let Ok(stat) =
                thread.and_then(|thread| fs_err::read_to_string(thread.path().join("stat")))
            else {
                continue;
            };
            let (name, times) = parse_stat(&stat)?;
            let sum = usage.threads.entry(name.to_owned()).or_default();
            sum.user += times.user;
            sum.kernel += times.kernel;
        }
        let status = fs_err::read_to_string("/proc/self/status").ok()?;
        let peak = status
            .lines()
            .find_map(|line| line.strip_prefix("VmHWM:"))?;
        let peak: u64 = peak.trim().strip_suffix(" kB")?.parse().ok()?;
        usage.peak_memory = peak * 1024;
        Some(usage)
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use test_with_tracing::test;

        #[test]
        fn stat_with_an_unusual_name() {
            let stat = "7 (a) (b c) R 1 2 3 4 5 6 7 8 9 10 150 25 0 0 20 0 1 0 99";
            let (name, usage) = parse_stat(stat).unwrap();
            assert_eq!(name, "a) (b c");
            assert_eq!((usage.user, usage.kernel), (1.5, 0.25));
            assert!(parse_stat("7 (a) R 1 2").is_none());
        }
    }
}

#[cfg(windows)]
mod platform {
    // UNSAFETY: Needed to query the counters of this process and its threads.
    #![expect(unsafe_code)]

    use super::ThreadUsage;
    use super::Usage;
    use std::collections::BTreeMap;
    use std::os::windows::io::AsRawHandle;
    use std::os::windows::io::FromRawHandle;
    use std::os::windows::io::OwnedHandle;
    use windows::Win32::Foundation::FILETIME;
    use windows::Win32::Foundation::HANDLE;
    use windows::Win32::Foundation::HLOCAL;
    use windows::Win32::Foundation::LocalFree;
    use windows::Win32::System::Diagnostics::ToolHelp::CreateToolhelp32Snapshot;
    use windows::Win32::System::Diagnostics::ToolHelp::TH32CS_SNAPTHREAD;
    use windows::Win32::System::Diagnostics::ToolHelp::THREADENTRY32;
    use windows::Win32::System::Diagnostics::ToolHelp::Thread32First;
    use windows::Win32::System::Diagnostics::ToolHelp::Thread32Next;
    use windows::Win32::System::ProcessStatus::GetProcessMemoryInfo;
    use windows::Win32::System::ProcessStatus::PROCESS_MEMORY_COUNTERS;
    use windows::Win32::System::Threading::GetCurrentProcess;
    use windows::Win32::System::Threading::GetProcessTimes;
    use windows::Win32::System::Threading::GetThreadDescription;
    use windows::Win32::System::Threading::GetThreadTimes;
    use windows::Win32::System::Threading::OpenThread;
    use windows::Win32::System::Threading::THREAD_QUERY_LIMITED_INFORMATION;

    fn thread_usage(user: &FILETIME, kernel: &FILETIME) -> ThreadUsage {
        let seconds = |time: &FILETIME| {
            let time = (u64::from(time.dwHighDateTime) << 32) | u64::from(time.dwLowDateTime);
            time as f64 / 1e7
        };
        ThreadUsage {
            user: seconds(user),
            kernel: seconds(kernel),
        }
    }

    /// Returns the IDs of the threads of this process.
    fn thread_ids() -> windows::core::Result<Vec<u32>> {
        // SAFETY: the function has no preconditions, and returns a new handle.
        let snapshot = unsafe {
            OwnedHandle::from_raw_handle(CreateToolhelp32Snapshot(TH32CS_SNAPTHREAD, 0)?.0)
        };
        let snapshot = HANDLE(snapshot.as_raw_handle());
        let mut entry = THREADENTRY32 {
            dwSize: size_of::<THREADENTRY32>() as u32,
            ..Default::default()
        };
        let mut ids = Vec::new();
        // SAFETY: the snapshot is open, and `entry` contains its size.
        unsafe { Thread32First(snapshot, &mut entry)? };
        loop {
            if entry.th32OwnerProcessID == std::process::id() {
                ids.push(entry.th32ThreadID);
            }
            // SAFETY: see above. The call fails after the last thread.
            if unsafe { Thread32Next(snapshot, &mut entry) }.is_err() {
                return Ok(ids);
            }
        }
    }

    fn thread(id: u32) -> windows::core::Result<(String, ThreadUsage)> {
        // SAFETY: the function has no preconditions, and returns a new handle.
        let thread = unsafe {
            OwnedHandle::from_raw_handle(OpenThread(THREAD_QUERY_LIMITED_INFORMATION, false, id)?.0)
        };
        let thread = HANDLE(thread.as_raw_handle());
        let mut times = [FILETIME::default(); 4];
        let [creation, exit, kernel, user] = &mut times;
        // SAFETY: the handle is open, and the pointers are valid. The function
        // allocates the description, which is freed after it is copied.
        let name = unsafe {
            GetThreadTimes(thread, creation, exit, kernel, user)?;
            let description = GetThreadDescription(thread)?;
            let name = description.to_string().unwrap_or_default();
            LocalFree(Some(HLOCAL(description.0.cast())));
            name
        };
        Ok((name, thread_usage(user, kernel)))
    }

    pub fn thread_count() -> Option<u64> {
        Some(thread_ids().ok()?.len() as u64)
    }

    pub fn now() -> Option<Usage> {
        let mut times = [FILETIME::default(); 4];
        let [creation, exit, kernel, user] = &mut times;
        let mut memory = PROCESS_MEMORY_COUNTERS::default();
        // SAFETY: the handle of the current process is always valid, and the
        // pointers refer to structures of the expected type and size.
        unsafe {
            GetProcessTimes(GetCurrentProcess(), creation, exit, kernel, user).ok()?;
            GetProcessMemoryInfo(
                GetCurrentProcess(),
                &mut memory,
                size_of::<PROCESS_MEMORY_COUNTERS>() as u32,
            )
            .ok()?;
        }
        let mut threads = BTreeMap::<_, ThreadUsage>::new();
        // A thread can end at any time.
        for (name, usage) in thread_ids()
            .ok()?
            .into_iter()
            .filter_map(|id| thread(id).ok())
        {
            let sum = threads.entry(name).or_default();
            sum.user += usage.user;
            sum.kernel += usage.kernel;
        }
        Some(Usage {
            process: thread_usage(user, kernel),
            threads,
            peak_memory: memory.PeakWorkingSetSize as u64,
        })
    }
}

#[cfg(all(test, any(target_os = "linux", windows)))]
mod tests {
    use super::*;
    use test_with_tracing::test;

    #[test]
    fn measures_the_work_of_a_thread() {
        let (send, recv) = std::sync::mpsc::channel::<()>();
        let start = Usage::now().unwrap();
        let (done, finished) = std::sync::mpsc::channel();
        let thread = std::thread::Builder::new()
            .name("busy-thread".into())
            .spawn(move || {
                let end = std::time::Instant::now() + std::time::Duration::from_millis(200);
                while std::time::Instant::now() < end {}
                done.send(()).unwrap();
                // Stay alive until the measurement.
                let _ = recv.recv();
            })
            .unwrap();
        finished.recv().unwrap();
        let usage = Usage::now().unwrap().since(&start);
        drop(send);
        thread.join().unwrap();
        // Other processes can use the CPU, too, so there is no exact value.
        assert!(usage.threads["busy-thread"].total() > 0.0);
        assert!(usage.process.total() > 0.0);
        assert!(usage.peak_memory > 0);
    }
}
