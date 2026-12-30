// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Locks for files that only one VM can use at a time.
//!
//! A lock belongs to the open file, so it moves to another process together with the handle,
//! and ends when the last copy of the handle is closed. On Linux, it only excludes others who
//! use locks, too.

use std::fs::File;
use std::fs::OpenOptions;
use std::io;
use std::path::Path;

/// Whether somebody else can use a file at the same time.
#[derive(Debug, Copy, Clone, Default, PartialEq, Eq)]
pub enum FileLock {
    /// There is no lock.
    #[default]
    None,
    /// Nobody else can lock the file, or write to it. An error if this is not possible.
    Required,
    /// As [`Self::Required`], but the file has no lock if its file system does not support this.
    /// Any other error is one, because the next try could lock the file.
    IfSupported,
}

/// Opens a file and locks it. `size` is the size of a new and empty file.
pub fn open_locked(
    options: &mut OpenOptions,
    path: &Path,
    size: Option<u64>,
    lock: FileLock,
) -> io::Result<File> {
    #[cfg(windows)]
    if lock != FileLock::None {
        use std::os::windows::fs::OpenOptionsExt;
        const FILE_SHARE_READ: u32 = 1;
        options.share_mode(FILE_SHARE_READ);
    }
    // The content belongs to somebody else until the file is locked.
    let file = options.create(size.is_some()).open(path)?;
    if lock != FileLock::None {
        match lock_file(&file) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                return Err(io::Error::new(
                    error.kind(),
                    "another process uses the file",
                ));
            }
            Err(error) if lock == FileLock::Required || !is_not_supported(&error) => {
                let text = format!("cannot lock the file: {error}");
                return Err(io::Error::new(error.kind(), text));
            }
            Err(error) => tracing::warn!(
                error = &error as &dyn std::error::Error,
                path = %path.display(),
                "cannot lock the file, so another VM could use it at the same time"
            ),
        }
    }
    if let Some(size) = size {
        file.set_len(0)?;
        file.set_len(size)?;
    }
    Ok(file)
}

/// Whether nobody can lock the file, now or later.
fn is_not_supported(error: &io::Error) -> bool {
    // `ENOLCK` does not prove this. A network file system also returns it if its server does not
    // answer.
    #[cfg(target_os = "linux")]
    if error.raw_os_error() == Some(libc::EINVAL) {
        return true;
    }
    // `ENOSYS` and `EOPNOTSUPP`.
    error.kind() == io::ErrorKind::Unsupported
}

/// Returns [`io::ErrorKind::WouldBlock`] if somebody else has locked the file.
#[cfg(target_os = "linux")]
fn lock_file(file: &File) -> io::Result<()> {
    use nix::errno::Errno;
    use nix::fcntl::FcntlArg;
    let whole_file = libc::flock {
        l_type: libc::F_WRLCK as _,
        l_whence: libc::SEEK_SET as _,
        l_start: 0,
        l_len: 0,
        l_pid: 0,
    };
    match nix::fcntl::fcntl(file, FcntlArg::F_OFD_SETLK(&whole_file)) {
        Ok(_) => Ok(()),
        // Both values are possible.
        Err(Errno::EACCES) => Err(Errno::EAGAIN.into()),
        Err(error) => Err(error.into()),
    }
}

/// The open has already failed if somebody else can write to the file.
#[cfg(windows)]
fn lock_file(_file: &File) -> io::Result<()> {
    Ok(())
}

#[cfg(not(any(windows, target_os = "linux")))]
fn lock_file(_file: &File) -> io::Result<()> {
    Err(io::ErrorKind::Unsupported.into())
}

#[cfg(test)]
#[cfg(any(windows, target_os = "linux"))]
mod tests {
    use super::*;
    use test_with_tracing::test;

    fn open(path: &Path, size: Option<u64>, lock: FileLock) -> io::Result<File> {
        let mut options = OpenOptions::new();
        open_locked(options.read(true).write(true), path, size, lock)
    }

    /// If a lock server does not answer, another node can have the lock.
    #[cfg(target_os = "linux")]
    #[test]
    fn temporary_error_does_not_mean_that_locks_are_not_supported() {
        for (error, expected) in [
            (libc::ENOSYS, true),
            (libc::EOPNOTSUPP, true),
            (libc::EINVAL, true),
            (libc::ENOLCK, false),
            (libc::EIO, false),
            (libc::ESTALE, false),
            (libc::ETIMEDOUT, false),
            (libc::EINTR, false),
        ] {
            let error = io::Error::from_raw_os_error(error);
            assert_eq!(is_not_supported(&error), expected, "{error}");
        }
    }

    #[test]
    fn locked_file_has_one_user() {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("disk");
        let first = open(&path, Some(100), FileLock::Required).unwrap();
        io::Write::write_all(&mut &first, b"content").unwrap();
        // The process that opens a file passes it to another one.
        let copy = first.try_clone().unwrap();
        drop(first);
        for lock in [FileLock::Required, FileLock::IfSupported] {
            for size in [None, Some(200)] {
                let error = open(&path, size, lock).unwrap_err();
                if cfg!(target_os = "linux") {
                    assert_eq!(error.to_string(), "another process uses the file");
                }
            }
        }
        // Others did not change the file.
        drop(copy);
        let content = std::fs::read(&path).unwrap();
        assert!(content.len() == 100 && content.starts_with(b"content"));
        let last = open(&path, Some(8), FileLock::IfSupported).unwrap();
        drop(last);
        assert_eq!(std::fs::read(&path).unwrap(), [0; 8]);
    }
}
