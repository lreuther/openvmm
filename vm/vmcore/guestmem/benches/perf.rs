// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Performance tests.

// UNSAFETY: testing unsafe interfaces
#![expect(unsafe_code)]
#![expect(missing_docs)]

#[cfg(feature = "write_log")]
use guestmem::AccessType;
use guestmem::AlignedHeapMemory;
use guestmem::GuestMemory;
use guestmem::GuestMemoryAccess;
use guestmem::write_log::WriteLog;
use std::hint::black_box;
use std::ptr::NonNull;
use std::sync::Arc;

criterion::criterion_main!(benches);

criterion::criterion_group!(benches, bench_access, bench_write_log);

struct PerfGuestMemory {
    memory: AlignedHeapMemory,
    #[cfg(feature = "bitmap")]
    bitmap: Vec<u8>,
    write_log: Option<Arc<WriteLog>>,
}

impl PerfGuestMemory {
    fn new(size: usize) -> Self {
        PerfGuestMemory {
            memory: AlignedHeapMemory::new(size),
            #[cfg(feature = "bitmap")]
            bitmap: vec![!0u8; size.div_ceil(guestmem::PAGE_SIZE).div_ceil(8)],
            write_log: None,
        }
    }

    #[cfg(feature = "write_log")]
    fn with_write_log(size: usize) -> Self {
        let mut this = Self::new(size);
        let mapping = this.memory.mapping().unwrap();
        this.write_log = Some(Arc::new(WriteLog::new(
            mapping,
            size as u64,
            Default::default(),
        )));
        this
    }
}

// SAFETY: the mapping and max address are forwarded from an owned
// `AlignedHeapMemory`, which upholds the contract, and the bitmap is owned
// heap storage covering every page that is never mutated.
unsafe impl GuestMemoryAccess for PerfGuestMemory {
    fn mapping(&self) -> Option<NonNull<u8>> {
        self.memory.mapping()
    }

    fn max_address(&self) -> u64 {
        self.memory.max_address()
    }

    fn write_log(&self) -> Option<Arc<WriteLog>> {
        self.write_log.clone()
    }

    #[cfg(feature = "bitmap")]
    fn access_bitmap(&self) -> Option<guestmem::BitmapInfo> {
        if std::env::var("GUESTMEM_NO_BITMAP").is_ok_and(|v| !v.is_empty()) {
            return None;
        }
        Some(guestmem::BitmapInfo {
            read_bitmap: NonNull::new(self.bitmap.as_ptr().cast_mut()).unwrap(),
            write_bitmap: NonNull::new(self.bitmap.as_ptr().cast_mut()).unwrap(),
            bit_offset: 0,
        })
    }
}

fn bench_access(c: &mut criterion::Criterion) {
    let backing = PerfGuestMemory::new(16 * 1024 * 1024);
    let mem = GuestMemory::new("perf", backing);
    c.bench_function("read-plain-1", |b| {
        b.iter(|| {
            let v = mem.read_plain::<u8>(0).unwrap();
            black_box(v);
        });
    })
    .bench_function("read-plain-8", |b| {
        b.iter(|| {
            let v = mem.read_plain::<u64>(0).unwrap();
            black_box(v);
        });
    })
    .bench_function("read-at-1", |b| read_at_n::<1>(b, &mem))
    .bench_function("read-at-4", |b| read_at_n::<4>(b, &mem))
    .bench_function("read-at-8", |b| read_at_n::<8>(b, &mem))
    .bench_function("read-at-32", |b| read_at_n::<32>(b, &mem))
    .bench_function("read-at-256", |b| read_at_n::<256>(b, &mem))
    .bench_function("read-at-4096", |b| read_at_n::<4096>(b, &mem))
    .bench_function("write-plain-8", |b| {
        b.iter(|| mem.write_plain(8, black_box(&1_u64)).unwrap());
    })
    .bench_function("write-at-1", |b| write_at_n::<1>(b, &mem))
    .bench_function("write-at-4", |b| write_at_n::<4>(b, &mem))
    .bench_function("write-at-8", |b| write_at_n::<8>(b, &mem))
    .bench_function("write-at-32", |b| write_at_n::<32>(b, &mem))
    .bench_function("write-at-256", |b| write_at_n::<256>(b, &mem))
    .bench_function("write-at-4096", |b| write_at_n::<4096>(b, &mem))
    .bench_function("fill-at-1", |b| fill_at_n::<1>(b, &mem))
    .bench_function("fill-at-32", |b| fill_at_n::<32>(b, &mem))
    .bench_function("fill-at-256", |b| fill_at_n::<256>(b, &mem))
    .bench_function("fill-at-4096", |b| fill_at_n::<4096>(b, &mem));
}

/// Ignores the memory.
#[cfg(feature = "write_log")]
struct Locked;

// SAFETY: this does not keep a reference.
#[cfg(feature = "write_log")]
unsafe impl<'a> guestmem::LockedRange<'a> for Locked {
    fn push_sub_range(&mut self, _: &'a [std::sync::atomic::AtomicU8]) {}
}

/// Measures the cost of the log for writes and locks, and the search for changed pages.
fn bench_write_log(c: &mut criterion::Criterion) {
    #[cfg(feature = "write_log")]
    {
        use guestmem::page_bitmap::Block;
        use guestmem::page_bitmap::PageBitmap;
        use guestmem::ranges::PagedRange;
        use memory_range::MemoryRange;

        const SIZE: usize = 16 * 1024 * 1024;
        let backing = PerfGuestMemory::with_write_log(SIZE);
        let log = backing.write_log.clone().unwrap();
        let mem = GuestMemory::new("perf", backing);
        let mut run = |name: &str| {
            c.bench_function(&format!("write-plain-8-log-{name}"), |b| {
                b.iter(|| mem.write_plain(8, black_box(&1_u64)).unwrap());
            })
            .bench_function(&format!("write-at-8-log-{name}"), |b| {
                write_at_n::<8>(b, &mem);
            })
            .bench_function(&format!("lock-range-4096-log-{name}"), |b| {
                let range = PagedRange::new(0, 4096, &[1]).unwrap();
                b.iter(|| mem.lock_range(AccessType::Write, range, Locked).unwrap());
            });
        };
        run("off");
        let session = log.start().unwrap();
        run("on");
        drop(session);

        // Only the addresses of the memory matter.
        const TIB: u64 = 1 << 40;
        let log = Arc::new(WriteLog::new(NonNull::dangling(), TIB, Default::default()));
        let session = log.start().unwrap();
        let mut pages = PageBitmap::default();
        let blocks = || Block::covering(MemoryRange::new(0..TIB));
        c.bench_function("take-1-tib-idle", |b| {
            b.iter(|| {
                for block in blocks() {
                    session.take(block, &mut pages);
                }
            });
        });
    }
    #[cfg(not(feature = "write_log"))]
    let _ = c;
}

fn read_at_n<const N: usize>(b: &mut criterion::Bencher<'_>, mem: &GuestMemory) {
    let mut dest = [0u8; N];
    b.iter(|| {
        mem.read_at(0, &mut dest).unwrap();
        black_box(&dest);
    })
}

fn write_at_n<const N: usize>(b: &mut criterion::Bencher<'_>, mem: &GuestMemory) {
    let src = [0u8; N];
    b.iter(|| {
        mem.write_at(0, &src).unwrap();
    })
}

fn fill_at_n<const N: usize>(b: &mut criterion::Bencher<'_>, mem: &GuestMemory) {
    b.iter(|| {
        mem.fill_at(0, 0u8, N).unwrap();
    })
}
