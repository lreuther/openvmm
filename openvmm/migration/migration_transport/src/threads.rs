// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! The threads of an instance.

use pal_async::DefaultPool;
use pal_async::driver::SpawnDriver;
use pal_async::task::Spawn;
use std::io;
use std::sync::Arc;

/// Starts a thread that runs the tasks of the returned driver.
///
/// The thread ends when the driver and its tasks are gone.
pub(crate) fn spawn_driver(
    name: impl Into<String>,
    processors: Option<&[u32]>,
) -> Arc<dyn SpawnDriver> {
    let (_thread, driver) = DefaultPool::spawn_on_thread(name);
    if let Some(processors) = processors {
        let processors = processors.to_vec();
        let task = async move { restrict_current_thread(&processors) };
        driver.spawn("affinity", task).detach();
    }
    Arc::new(driver)
}

/// Lets the current thread run only on `processors`. An empty list has no
/// effect.
pub(crate) fn restrict_current_thread(processors: &[u32]) {
    if processors.is_empty() {
        return;
    }
    // The transport also works on other processors, only slower.
    if let Err(error) = set_affinity(processors) {
        tracing::warn!(
            error = &error as &dyn std::error::Error,
            ?processors,
            "could not restrict a thread to its processors"
        );
    }
}

#[cfg(target_os = "linux")]
fn set_affinity(processors: &[u32]) -> io::Result<()> {
    use pal::unix::affinity;

    let mut set = affinity::CpuSet::new();
    for &processor in processors {
        if processor >= affinity::max_procs() {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        set.set(processor);
    }
    affinity::set_current_thread_affinity(&set)
}

#[cfg(windows)]
fn set_affinity(processors: &[u32]) -> io::Result<()> {
    pal::windows::affinity::set_current_thread_affinity(processors)
}

#[cfg(not(any(target_os = "linux", windows)))]
fn set_affinity(_processors: &[u32]) -> io::Result<()> {
    Err(io::ErrorKind::Unsupported.into())
}

#[cfg(all(test, any(target_os = "linux", windows)))]
mod tests {
    use super::*;
    use pal_async::async_test;
    use test_with_tracing::test;

    #[cfg(target_os = "linux")]
    use pal::unix::affinity::get_cpu_number;
    #[cfg(windows)]
    use pal::windows::affinity::get_cpu_number;

    #[async_test]
    async fn threads_run_on_their_processors() {
        // Processor 0 always exists, but a container can exclude it.
        let is_allowed = std::thread::spawn(|| set_affinity(&[0]).is_ok());
        if !is_allowed.join().unwrap() {
            return;
        }
        let driver = spawn_driver("test", Some(&[0]));
        for _ in 0..10 {
            let task = driver.spawn("test", async { get_cpu_number() });
            assert_eq!(task.await, 0);
        }
    }

    #[test]
    fn invalid_processors_are_ignored() {
        restrict_current_thread(&[u32::MAX]);
        restrict_current_thread(&[]);
    }
}
