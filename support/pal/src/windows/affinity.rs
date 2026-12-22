// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Thread affinity support for Windows.

use std::io;
use windows_sys::Win32::System::SystemInformation::GROUP_AFFINITY;
use windows_sys::Win32::System::Threading::GetActiveProcessorCount;
use windows_sys::Win32::System::Threading::GetActiveProcessorGroupCount;
use windows_sys::Win32::System::Threading::GetCurrentProcessorNumber;
use windows_sys::Win32::System::Threading::GetCurrentThread;
use windows_sys::Win32::System::Threading::SetThreadGroupAffinity;

/// Returns the number of the processor the current thread was running on during the call to this function.
pub fn get_cpu_number() -> u32 {
    // SAFETY: Function has no preconditions.
    unsafe { GetCurrentProcessorNumber() }
}

/// Lets the current thread run only on `processors`.
///
/// The indexes count the active processors of all groups, in the order of the
/// groups. A thread can only run on processors of one group, so all of them must
/// belong to the same group.
pub fn set_current_thread_affinity(processors: &[u32]) -> io::Result<()> {
    // SAFETY: Function has no preconditions.
    let groups = unsafe { GetActiveProcessorGroupCount() };
    // SAFETY: Function has no preconditions.
    let sizes = (0..groups).map(|group| unsafe { GetActiveProcessorCount(group) });
    let (group, mask) = group_mask(sizes, processors)?;
    let affinity = GROUP_AFFINITY {
        Mask: mask,
        Group: group,
        Reserved: [0; 3],
    };
    // SAFETY: calling as documented, with a valid affinity and the
    // pseudo-handle of the current thread.
    let r = unsafe { SetThreadGroupAffinity(GetCurrentThread(), &affinity, std::ptr::null_mut()) };
    if r == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Returns the group that contains `processors`, and their mask within it.
/// `sizes` contains the number of processors of each group.
fn group_mask(
    sizes: impl IntoIterator<Item = u32>,
    processors: &[u32],
) -> io::Result<(u16, usize)> {
    let invalid = |message| Err(io::Error::new(io::ErrorKind::InvalidInput, message));
    let Some(&first) = processors.first() else {
        return invalid("a thread needs a processor");
    };
    let mut start = 0;
    for (group, size) in (0..).zip(sizes) {
        let range = start..start + size;
        start = range.end;
        if !range.contains(&first) {
            continue;
        }
        let mut mask = 0;
        for processor in processors {
            if !range.contains(processor) {
                return invalid("the processors do not belong to one group");
            }
            mask |= 1 << (processor - range.start);
        }
        return Ok((group, mask));
    }
    invalid("the processor does not exist")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_group_mask() {
        let mask = |processors: &[u32]| group_mask([64, 48, 48], processors).ok();
        assert_eq!(mask(&[0, 2]), Some((0, 0b101)));
        assert_eq!(mask(&[63]), Some((0, 1 << 63)));
        assert_eq!(mask(&[65, 64]), Some((1, 0b11)));
        assert_eq!(mask(&[112, 159]), Some((2, 1 | 1 << 47)));
        assert_eq!(mask(&[63, 64]), None);
        assert_eq!(mask(&[160]), None);
        assert_eq!(mask(&[]), None);
    }

    #[test]
    fn test_set_affinity() {
        // The affinity stays with the thread, so do not change this one.
        let thread = std::thread::spawn(|| {
            set_current_thread_affinity(&[0]).unwrap();
            get_cpu_number()
        });
        assert_eq!(thread.join().unwrap(), 0);
    }
}
