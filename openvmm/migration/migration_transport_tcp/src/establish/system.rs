// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Settings of Linux that limit the buffers of all sockets.

use super::EstablishError;
use migration_transport_defs::tcp::TcpStreamLimits;
use std::fs::File;
use std::io;
use std::path::Path;

/// Access to the settings below `/proc/sys/net`.
pub trait Settings {
    fn read(&self, name: &str) -> io::Result<String>;
    fn write(&self, name: &str, value: u64) -> io::Result<()>;
}

/// The settings of this system.
pub struct SystemSettings;

impl Settings for SystemSettings {
    fn read(&self, name: &str) -> io::Result<String> {
        fs_err::read_to_string(Path::new("/proc/sys/net").join(name))
    }

    fn write(&self, name: &str, value: u64) -> io::Result<()> {
        fs_err::write(Path::new("/proc/sys/net").join(name), value.to_string())
    }
}

fn parse(value: Option<&str>) -> io::Result<u64> {
    value
        .and_then(|value| value.parse().ok())
        .ok_or_else(|| io::ErrorKind::InvalidData.into())
}

/// Returns the largest size to which the kernel grows a buffer whose size is not
/// set. `name` is `tcp_rmem` or `tcp_wmem`.
pub fn autotuning_maximum(settings: &dyn Settings, name: &str) -> io::Result<u64> {
    // The values are the minimum, the default and the maximum.
    let values = settings.read(&format!("ipv4/{name}"))?;
    parse(values.split_whitespace().nth(2))
}

/// Raises the maximum sizes for socket buffers on this system, so that sockets
/// can have the sizes in `limits`.
///
/// Linux silently reduces a requested buffer size to `net.core.rmem_max` or
/// `net.core.wmem_max`. Many distributions set them too low for fast networks.
/// These settings apply to the whole system. The function therefore only raises
/// them, and does nothing if they are sufficient. To change them, the process
/// needs `CAP_NET_ADMIN` in the initial user namespace, and must run in the
/// initial network namespace.
///
/// All processes that call this function at the same time must pass the same
/// `lock_file`. The function creates it if it does not exist.
///
/// If this fails with [`EstablishError::SystemLimit`], connections still work,
/// but with smaller buffers. The function has no effect on other operating
/// systems. It can block for a short time.
pub fn raise_system_limits(
    limits: &TcpStreamLimits,
    lock_file: &Path,
) -> Result<(), EstablishError> {
    if !cfg!(target_os = "linux") {
        return Ok(());
    }
    raise(&SystemSettings, limits, || {
        let file: File = fs_err::File::create(lock_file)?.into();
        // The lock ends when the file is closed.
        file.lock()?;
        Ok(file)
    })
}

fn raise<L>(
    settings: &dyn Settings,
    limits: &TcpStreamLimits,
    lock: impl FnOnce() -> io::Result<L>,
) -> Result<(), EstablishError> {
    let required = [
        ("core/rmem_max", limits.receive_buffer),
        ("core/wmem_max", limits.send_buffer),
    ]
    .map(|(name, size)| (name, super::options::request(size.unwrap_or(0)) as u64));
    let error = |setting, required| {
        move |error| EstablishError::SystemLimit {
            setting,
            required,
            error,
        }
    };
    let read = |name| parse(Some(settings.read(name)?.trim()));
    let is_low = |&(name, required): &(&'static str, u64)| {
        let is_low = required != 0 && read(name).map_err(error(name, required))? < required;
        Ok(is_low.then_some((name, required)))
    };
    let low = required
        .iter()
        .filter_map(|setting| is_low(setting).transpose());
    let Some(&(name, size)) = low.collect::<Result<Vec<_>, _>>()?.first() else {
        return Ok(());
    };

    let _lock = lock().map_err(error(name, size))?;
    for (name, required) in required {
        // Another process can have raised it in the meantime.
        let Some((name, required)) = is_low(&(name, required))? else {
            continue;
        };
        settings
            .write(name, required)
            .map_err(error(name, required))?;
        tracing::info!(setting = name, value = required, "raised a system limit");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use parking_lot::Mutex;
    use std::collections::HashMap;
    use test_with_tracing::test;

    struct TestSettings {
        values: Mutex<HashMap<String, String>>,
        writes: Mutex<Vec<(String, u64)>>,
        read_only: bool,
    }

    impl TestSettings {
        fn new(values: &[(&str, &str)]) -> Self {
            let values = values
                .iter()
                .map(|(name, value)| (name.to_string(), format!("{value}\n")));
            Self {
                values: Mutex::new(values.collect()),
                writes: Default::default(),
                read_only: false,
            }
        }
    }

    impl Settings for TestSettings {
        fn read(&self, name: &str) -> io::Result<String> {
            let values = self.values.lock();
            let value = values.get(name).cloned();
            value.ok_or_else(|| io::ErrorKind::NotFound.into())
        }

        fn write(&self, name: &str, value: u64) -> io::Result<()> {
            if self.read_only {
                return Err(io::ErrorKind::PermissionDenied.into());
            }
            self.values.lock().insert(name.into(), value.to_string());
            self.writes.lock().push((name.into(), value));
            Ok(())
        }
    }

    const LIMITS: TcpStreamLimits = TcpStreamLimits {
        receive_buffer: Some(4_000_000),
        send_buffer: Some(1_000_000),
        ..TcpStreamLimits::UNLIMITED
    };

    #[cfg(target_os = "linux")]
    #[test]
    fn limits_are_only_raised() {
        let settings =
            TestSettings::new(&[("core/rmem_max", "212992"), ("core/wmem_max", "500000")]);
        let mut locked = false;
        raise(&settings, &LIMITS, || {
            locked = true;
            Ok(())
        })
        .unwrap();
        assert!(locked);
        // The kernel doubles the requested size.
        let expected = [("core/rmem_max".to_owned(), 2_000_000)];
        assert_eq!(*settings.writes.lock(), expected);

        // Now they are sufficient.
        for limits in [LIMITS, TcpStreamLimits::UNLIMITED] {
            raise(&settings, &limits, || -> io::Result<()> { panic!() }).unwrap();
        }
    }

    #[test]
    fn another_process_can_raise_the_limit_first() {
        let settings = TestSettings::new(&[("core/rmem_max", "1"), ("core/wmem_max", "4000000")]);
        raise(&settings, &LIMITS, || {
            let mut values = settings.values.lock();
            values.insert("core/rmem_max".into(), "8000000".into());
            Ok(())
        })
        .unwrap();
        assert!(settings.writes.lock().is_empty());
    }

    #[test]
    fn missing_privileges_are_reported() {
        let mut settings =
            TestSettings::new(&[("core/rmem_max", "1"), ("core/wmem_max", "4000000")]);
        settings.read_only = true;
        let result = raise(&settings, &LIMITS, || Ok(()));
        assert!(matches!(
            result,
            Err(EstablishError::SystemLimit { setting: "core/rmem_max", error, .. })
                if error.kind() == io::ErrorKind::PermissionDenied
        ));
        // Other network namespaces do not have the settings.
        let result = raise(&TestSettings::new(&[]), &LIMITS, || Ok(()));
        assert!(matches!(result, Err(EstablishError::SystemLimit { .. })));
    }

    #[test]
    fn autotuning_maximum_is_the_third_value() {
        let settings = TestSettings::new(&[
            ("ipv4/tcp_rmem", "4096\t131072\t33554432"),
            ("ipv4/tcp_wmem", "4096"),
        ]);
        let maximum = |name| autotuning_maximum(&settings, name);
        assert_eq!(maximum("tcp_rmem").unwrap(), 33554432);
        assert!(maximum("tcp_wmem").is_err());
    }

    /// Changes a setting of the whole system, and needs root.
    #[cfg(target_os = "linux")]
    #[test]
    #[ignore]
    fn raises_the_real_limit() {
        let maximum = || parse(Some(SystemSettings.read("core/rmem_max").unwrap().trim())).unwrap();
        let previous = maximum();
        let limits = TcpStreamLimits {
            receive_buffer: Some(2 * (previous as u32 + 4096)),
            ..TcpStreamLimits::UNLIMITED
        };
        let lock_file = std::env::temp_dir().join("migration-transport-test.lock");
        raise_system_limits(&limits, &lock_file).unwrap();
        let raised = maximum();
        SystemSettings.write("core/rmem_max", previous).unwrap();
        fs_err::remove_file(lock_file).unwrap();
        assert_eq!(raised, previous + 4096);
    }
}
