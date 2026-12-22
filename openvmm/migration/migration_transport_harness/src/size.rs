// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Sizes on the command line.

use anyhow::Context;
use serde::Deserialize;
use serde::Serialize;
use std::fmt;
use std::fmt::Display;
use std::str::FromStr;

const UNITS: [(char, u32); 4] = [('T', 40), ('G', 30), ('M', 20), ('K', 10)];

/// A number of bytes, e.g. `4096`, `64K`, `64KB` or `64KiB`. All units are
/// powers of 1024.
#[derive(Debug, Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ByteSize(pub u64);

impl FromStr for ByteSize {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let error = || format!("invalid size {s:?}");
        let number = s
            .strip_suffix("iB")
            .or_else(|| s.strip_suffix('B'))
            .unwrap_or(s);
        let (number, shift) = UNITS
            .iter()
            .find_map(|&(unit, shift)| Some((number.strip_suffix(unit)?, shift)))
            .unwrap_or((number, 0));
        let number: u64 = number.parse().with_context(error)?;
        let size = number.checked_mul(1 << shift).with_context(error)?;
        Ok(Self(size))
    }
}

impl Display for ByteSize {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (unit, shift) in UNITS {
            if self.0 != 0 && self.0.is_multiple_of(1 << shift) {
                return write!(f, "{}{unit}iB", self.0 >> shift);
            }
        }
        write!(f, "{}", self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_with_tracing::test;

    #[test]
    fn sizes_round_trip() {
        for (text, size, display) in [
            ("0", 0, "0"),
            ("4097", 4097, "4097"),
            ("64K", 64 << 10, "64KiB"),
            ("1024KB", 1 << 20, "1MiB"),
            ("3GiB", 3 << 30, "3GiB"),
            ("2T", 2 << 40, "2TiB"),
        ] {
            let parsed: ByteSize = text.parse().unwrap();
            assert_eq!(parsed.0, size);
            assert_eq!(parsed.to_string(), display);
            assert_eq!(display.parse::<ByteSize>().unwrap(), parsed);
        }
        for text in ["", "K", "iB", "-1", "1.5G", "4X", "99999999T"] {
            assert!(text.parse::<ByteSize>().is_err(), "{text}");
        }
    }
}
