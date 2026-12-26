// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

#![cfg_attr(all(target_os = "linux", target_env = "gnu"), no_main)]
#![expect(missing_docs)]

use arbitrary::Arbitrary;
use arbitrary::Unstructured;
use migration_orchestration::fuzzing;
use xtask_fuzz::fuzz_target;

/// The other node can send anything, but the parsers only have to do more if the message
/// is almost valid.
#[derive(Debug, Arbitrary)]
enum Input<'a> {
    Any(&'a [u8]),
    MissingPageRanges {
        block: u16,
        #[arbitrary(with = ranges)]
        ranges: Vec<(u32, u32)>,
        wrong_count: Option<u32>,
        rest: &'a [u8],
    },
    MissingPageBitmap {
        block: u64,
        words: Vec<(u16, u64)>,
        wrong_count: Option<u32>,
        #[arbitrary(with = |u: &mut Unstructured<'_>| u.int_in_range(-8..=8))]
        wrong_size: i8,
    },
    Pages {
        ranges: Vec<(u64, u8)>,
        #[arbitrary(with = |u: &mut Unstructured<'_>| u.int_in_range(-1..=1))]
        wrong_size: i8,
    },
    Request(Vec<(u64, u64)>),
}

/// The pages of a block.
const PAGES: u32 = 1 << 18;

/// Returns ranges in ascending order, unless a distance is negative.
fn ranges(u: &mut Unstructured<'_>) -> arbitrary::Result<Vec<(u32, u32)>> {
    let mut end = 0_u32;
    u.arbitrary_iter::<(i16, u16)>()?
        .map(|range| {
            let (distance, count) = range?;
            let first = end.saturating_add_signed(distance.into());
            end = first + u32::from(count);
            Ok((first, count.into()))
        })
        .collect()
}

fn do_fuzz(input: Input<'_>) {
    let data = match input {
        Input::Any(data) => data.into(),
        Input::MissingPageRanges {
            block,
            ranges,
            wrong_count,
            rest,
        } => {
            let count = ranges.iter().fold(0_u32, |sum, r| sum.wrapping_add(r.1));
            let words = ranges.iter().flat_map(|&(first, count)| [first, count]);
            let mut content = words.flat_map(u32::to_le_bytes).collect::<Vec<_>>();
            content.extend(rest);
            fuzzing::missing_pages(
                block.into(),
                wrong_count.unwrap_or(count),
                ranges.len() as u32,
                &content,
            )
        }
        Input::MissingPageBitmap {
            block,
            words,
            wrong_count,
            wrong_size,
        } => {
            let mut bitmap = vec![0_u64; PAGES as usize / 64];
            for (index, bits) in words {
                let index = usize::from(index) % bitmap.len();
                bitmap[index] |= bits;
            }
            let count = bitmap.iter().map(|word| word.count_ones()).sum();
            let mut content = bitmap.into_iter().flat_map(u64::to_le_bytes).collect();
            resize(&mut content, wrong_size.into());
            fuzzing::missing_pages(block, wrong_count.unwrap_or(count), 0, &content)
        }
        Input::Pages {
            mut ranges,
            wrong_size,
        } => {
            // The header would be too large.
            ranges.truncate(MAX_RANGES);
            let ranges = ranges.into_iter().map(|(page, count)| (page, count.into()));
            let ranges = ranges.collect::<Vec<_>>();
            let pages = ranges.iter().map(|r| r.1).sum::<u64>();
            let mut content = vec![0; pages as usize * 4096];
            resize(&mut content, wrong_size.into());
            fuzzing::pages(&ranges, Some(&content))
        }
        Input::Request(mut ranges) => {
            ranges.truncate(MAX_RANGES);
            fuzzing::pages(&ranges, None)
        }
    };
    fuzzing::decode(&data);
}

/// The ranges that a header can always contain.
const MAX_RANGES: usize = 300;

fn resize(content: &mut Vec<u8>, change: isize) {
    content.resize(content.len().saturating_add_signed(change), 0);
}

fuzz_target!(|input: Input<'_>| {
    xtask_fuzz::init_tracing_if_repro();
    do_fuzz(input)
});
