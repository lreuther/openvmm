// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! A guest that changes a non-volatile variable all the time, for tests that interrupt or
//! move the VM.

use core::time::Duration;
use uefi::Status;
use uefi::boot;
use uefi::cstr16;
use uefi::println;
use uefi::proto::console::text::Key;
use uefi::runtime;
use uefi::runtime::ResetType;
use uefi::runtime::VariableAttributes;
use uefi::runtime::VariableVendor;
use uefi::system;

const NAME: &uefi::CStr16 = cstr16!("PetriCounter");
const VENDOR: VariableVendor = VariableVendor(uefi::guid!("6d1a8c1e-52a5-4b8e-9a30-2f6f0c1f7a11"));

/// Reads the variable. Another size than the one that this guest writes is an error.
fn read() -> Option<Result<u32, usize>> {
    let (value, _) = runtime::get_variable_boxed(NAME, &VENDOR).ok()?;
    let value = <[u8; 4]>::try_from(&*value).map_err(|_| value.len());
    Some(value.map(u32::from_le_bytes))
}

/// Prints a counter, stores it, and checks the variable. The key `r` resets the VM.
pub fn count() -> ! {
    // The firmware would reset the VM after 5 minutes.
    boot::set_watchdog_timer(0, 0x10000, None).unwrap();
    println!("stored counter: {:?}", read());
    println!("guest ready");
    let attributes = VariableAttributes::NON_VOLATILE
        | VariableAttributes::BOOTSERVICE_ACCESS
        | VariableAttributes::RUNTIME_ACCESS;
    for counter in 0u32.. {
        println!("tick {};", counter);
        let result = runtime::set_variable(NAME, &VENDOR, attributes, &counter.to_le_bytes());
        if let Err(error) = result {
            println!("variable error: {:?}", error);
        }
        if read() != Some(Ok(counter)) {
            println!("variable error: {:?} instead of {}", read(), counter);
        }
        let key = system::with_stdin(|input| input.read_key());
        if let Ok(Some(Key::Printable(key))) = key
            && char::from(key) == 'r'
        {
            println!("reset");
            runtime::reset(ResetType::COLD, Status::SUCCESS, None);
        }
        boot::stall(Duration::from_millis(20));
    }
    unreachable!("the counter does not reach its end")
}
