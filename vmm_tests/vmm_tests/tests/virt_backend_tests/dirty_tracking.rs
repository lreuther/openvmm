// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Tests that a backend finds all changed memory while VPs write it.
//!
//! The VPs run a small loop in 64-bit mode, which increments a counter in each
//! page. No page may be lost, regardless of when a VP writes it.

use super::fixture::Fixture;
use super::native::backend_test;
use anyhow::Context as _;
use guestmem::GuestMemory;
use guestmem::page_bitmap::Block;
use guestmem::page_bitmap::PageBitmap;
use hvdef::Vtl;
use membacking::GuestMemoryBuilder;
use membacking::GuestMemoryManager;
use membacking::RamBackingRequest;
use memory_range::MemoryRange;
use pal_async::DefaultDriver;
use std::any::TypeId;
use std::cell::OnceCell;
use std::collections::BTreeSet;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::task::Context;
use std::task::Poll;
use std::task::Wake;
use std::task::Waker;
use std::thread::Thread;
use std::time::Duration;
use std::time::Instant;
use virt::BindProcessor;
use virt::Hv1;
use virt::Hypervisor;
use virt::Partition;
use virt::PartitionMemoryMapper;
use virt::Processor;
use virt::StopVpSource;
use virt::VpHaltReason;
use virt::VpIndex;
use virt::dirty_tracking::DirtyTracker;
use virt::dirty_tracking::DirtyTracking;
use virt::dirty_tracking::DirtyTrackingError;
use virt::dirty_tracking::RefreshDetail;
use virt::io::CpuIo;
use virt::vp::AccessVpState as _;
use virt::x86::vp::Activity;
use virt::x86::vp::Registers;
use virt_support_dirty_tracking::testing::DeliberateError;
use virt_support_dirty_tracking::testing::RaceTest;
use vm_topology::memory::MemoryLayout;
use vmcore::synic::MonitorPageGpas;
use vmcore::synic::SynicPortAccess;
use x86defs::Cr0;
use x86defs::Cr4;
use x86defs::Efer;
use x86defs::LargePde;
use x86defs::Pte;

pub(super) const MIB: u64 = 1 << 20;
const GIB: u64 = 1 << 30;
pub(super) const PAGE: u64 = 4096;

const VPS: u32 = 4;
/// The VP that only writes the first pages, and their number.
const SHORT_LIST_VP: u64 = 1;
const SHORT_LIST: usize = 256;
/// The words at the start of a page that the test compares. Each VP writes another
/// one.
const CONTENT: usize = 8;
/// The delay between two writes of a VP, in iterations of a loop. In one pass, the VPs
/// must not write all pages. Otherwise, a later write hides each lost one.
const DELAY: u64 = 40_000;
/// Where the hypervisor writes its data, after the counters.
const HYPERVISOR_DATA: u64 = 16;
/// The pages that only the hypervisor writes.
const HYPERVISOR_PAGES: u64 = 64;

/// The first RAM range contains what the VPs need.
const PAGE_TABLE: u64 = PAGE;
const CODE: u64 = 0x10000;
const PAGE_LIST: u64 = 0x20000;

/// Increments the counter at RDX in each page of the list at RBX, and starts
/// again at the end. RSI is the position in the list, and R8 the delay.
const INCREMENT_COUNTERS: &[u8] = &[
    0x48, 0x89, 0xde, // start: mov rsi, rbx
    0x48, 0xad, // next: lodsq
    0x48, 0x85, 0xc0, // test rax, rax
    0x74, 0xf6, // jz start
    0xf0, 0xff, 0x04, 0x10, // lock inc dword ptr [rax + rdx]
    0x44, 0x89, 0xc1, // mov ecx, r8d
    0xff, 0xc9, // wait: dec ecx
    0x75, 0xfc, // jnz wait
    0xeb, 0xec, // jmp next
];

/// Lets KVM write the wall clock to all addresses of the list at RBX.
const WRITE_KVM_CLOCK: &[u8] = &[
    0x48, 0x89, 0xde, // start: mov rsi, rbx
    0x48, 0xad, // next: lodsq
    0x48, 0x85, 0xc0, // test rax, rax
    0x74, 0xf6, // jz start
    0x48, 0x89, 0xc2, // mov rdx, rax
    0x48, 0xc1, 0xea, 0x20, // shr rdx, 32
    0xb9, 0x00, 0x4d, 0x56, 0x4b, // mov ecx, MSR_KVM_WALL_CLOCK_NEW
    0x0f, 0x30, // wrmsr
    0xeb, 0xe9, // jmp next
];

/// Writes the page at RAX, and covers it with the message page of the synthetic interrupt
/// controller. Then increments the first word at RBX, and waits for the second one.
/// Uncovers the page, and increments the third word.
const COVER_PAGE: &[u8] = &[
    0xf0, 0xff, 0x00, // lock inc dword ptr [rax]
    0xb9, 0x83, 0x00, 0x00, 0x40, // mov ecx, HV_X64_MSR_SIMP
    0x83, 0xc8, 0x01, // or eax, 1
    0x31, 0xd2, // xor edx, edx
    0x0f, 0x30, // wrmsr
    0xf0, 0xff, 0x03, // lock inc dword ptr [rbx]
    0x83, 0x7b, 0x04, 0x00, // wait: cmp dword ptr [rbx + 4], 0
    0x74, 0xfa, // je wait
    0x83, 0xe0, 0xfe, // and eax, not 1
    0x0f, 0x30, // wrmsr
    0xf0, 0xff, 0x43, 0x08, // lock inc dword ptr [rbx + 8]
    0xeb, 0xfe, // end: jmp end
];

/// The offset of `next` in the first two programs.
const NEXT: u64 = 3;

/// What the VPs do.
#[derive(Copy, Clone, PartialEq, Eq)]
enum Program {
    /// They write all pages all the time.
    WriteAll,
    /// See [`COVER_PAGE`]. Each VP uses two adjacent pages at the start of a range.
    CoverPages,
}

/// The thread of a VP. This ends when `run` is dropped.
pub(super) struct VpThread {
    /// Lets the VP run until the sender of the channel is dropped.
    run: mpsc::Sender<mesh::OneshotReceiver<()>>,
    /// The result after the VP has stopped.
    stopped: mpsc::Receiver<anyhow::Result<()>>,
}

/// A partition with RAM in many blocks. Each range has pages in two of them.
struct TestVm {
    tracking: Arc<dyn DirtyTracking>,
    synic: Option<Arc<dyn SynicPortAccess>>,
    vps: Vec<VpThread>,
    memory: GuestMemory,
    ram: Vec<MemoryRange>,
    /// The pages that only the hypervisor writes.
    hypervisor_pages: MemoryRange,
    _manager: GuestMemoryManager,
}

fn layout() -> anyhow::Result<MemoryLayout> {
    // The end of the first 4 GiB is not RAM.
    let ranges =
        [1, 2, 3, 5, 6, 7, 8].map(|gib| MemoryRange::new(gib * GIB - 2 * MIB..gib * GIB + 2 * MIB));
    let mut end = 2 * MIB;
    let mut gaps = Vec::new();
    for range in ranges {
        gaps.push(MemoryRange::new(end..range.start()));
        end = range.end();
    }
    let size = 2 * MIB + ranges.iter().map(MemoryRange::len).sum::<u64>();
    Ok(MemoryLayout::new(size, &gaps, &[], &[], None)?)
}

/// Prepares a page table that maps the RAM, and the code. Returns the initial
/// registers of each VP.
fn prepare_vps(
    memory: &GuestMemory,
    ram: &[MemoryRange],
    hypervisor_pages: MemoryRange,
    program: Program,
) -> anyhow::Result<Vec<Registers>> {
    let table_entry = |gpa| {
        let entry = Pte::new().with_present(true).with_read_write(true);
        entry.with_address(gpa)
    };
    let page = LargePde::new().with_present(true).with_read_write(true);
    let page = page.with_large_page(true);
    let blocks = ram.last().unwrap().end().div_ceil(GIB);
    let directory = PAGE_TABLE + PAGE;
    memory.write_plain(PAGE_TABLE, &table_entry(directory))?;
    for block in 0..blocks {
        let table = directory + (1 + block) * PAGE;
        memory.write_plain(directory + block * 8, &table_entry(table))?;
        for index in 0..512 {
            let page = page.with_large_page_base(block * 512 + index);
            memory.write_plain(table + index * 8, &page)?;
        }
    }
    let hypervisor_code = CODE + PAGE;
    memory.write_at(CODE, INCREMENT_COUNTERS)?;
    memory.write_at(hypervisor_code, WRITE_KVM_CLOCK)?;
    let cover_code = CODE + 2 * PAGE;
    memory.write_at(cover_code, COVER_PAGE)?;

    let pages = ram[1..].iter();
    let pages = pages.flat_map(|ram| (ram.start()..ram.end()).step_by(PAGE as usize));
    let (hypervisor_list, list): (Vec<_>, Vec<_>) =
        pages.partition(|&page| hypervisor_pages.contains_addr(page));
    let hypervisor_list = hypervisor_list.iter().map(|page| page + HYPERVISOR_DATA);
    // A zero ends each list. A processor keeps the translations of a short list, so a
    // write without a record shows that nobody has flushed them.
    let short_list = list[..SHORT_LIST].iter().copied();
    let first_hypervisor_page = PAGE_LIST + (list.len() as u64 + 1) * 8;
    let first_short_page = first_hypervisor_page + (hypervisor_list.len() as u64 + 1) * 8;
    let entries = list.iter().copied().chain([0]).chain(hypervisor_list);
    let entries = entries.chain([0]).chain(short_list).chain([0]);
    for (index, entry) in entries.enumerate() {
        memory.write_plain(PAGE_LIST + index as u64 * 8, &entry)?;
    }

    let common = long_mode(PAGE_TABLE);
    let registers = (0..VPS).map(|vp| {
        let vp = u64::from(vp);
        let writes_clock = !hypervisor_pages.is_empty() && vp == 0;
        let covered_page = ram[1 + vp as usize].start();
        if program == Program::CoverPages {
            return Registers {
                rax: covered_page,
                rbx: covered_page + PAGE,
                rip: cover_code,
                ..common
            };
        }
        let uses_short_list = vp == SHORT_LIST_VP;
        let (rip, rbx) = if writes_clock {
            (hypervisor_code, first_hypervisor_page)
        } else if uses_short_list {
            (CODE, first_short_page)
        } else {
            (CODE, PAGE_LIST)
        };
        // The other VPs start at different pages.
        let start = match writes_clock || uses_short_list {
            true => 0,
            false => vp * list.len() as u64 / u64::from(VPS),
        };
        Registers {
            rbx,
            rdx: vp * 4,
            rsi: rbx + start * 8,
            r8: DELAY,
            rip: rip + NEXT,
            ..common
        }
    });
    Ok(registers.collect())
}

/// Returns the registers of a VP in 64-bit mode.
pub(super) fn long_mode(page_table: u64) -> Registers {
    let code = x86defs::SegmentRegister {
        base: 0,
        limit: !0,
        selector: 8,
        attributes: x86defs::X64_DEFAULT_CODE_SEGMENT_ATTRIBUTES,
    };
    let data = x86defs::SegmentRegister {
        selector: 16,
        attributes: x86defs::X64_DEFAULT_DATA_SEGMENT_ATTRIBUTES,
        ..code
    };
    Registers {
        rflags: 2,
        cs: code.into(),
        ds: data.into(),
        es: data.into(),
        ss: data.into(),
        cr0: Cr0::new().with_pe(true).with_et(true).with_pg(true).into(),
        cr3: page_table,
        cr4: Cr4::new().with_pae(true).into(),
        efer: Efer::new().with_lme(true).with_lma(true).into(),
        ..Default::default()
    }
}

/// Whether the hypervisor writes guest memory itself in this test.
fn has_hypervisor_writes<H: Hypervisor>() -> bool {
    let kvm = cfg_select! {
        target_os = "linux" => Some(TypeId::of::<virt_kvm::Kvm>()),
        _ => None,
    };
    kvm == Some(TypeId::of::<H>())
}

impl TestVm {
    /// Creates a VM, and calls `test` with it.
    async fn with<H: Hypervisor>(
        driver: DefaultDriver,
        hv: &mut H,
        hv1: bool,
        program: Program,
        test: impl FnOnce(&Self) -> anyhow::Result<()>,
    ) -> anyhow::Result<()>
    where
        H::Partition: 'static + Partition + PartitionMemoryMapper + Hv1,
    {
        let layout = layout()?;
        let ram = layout.ram().iter().map(|ram| ram.range);
        let ram = ram.collect::<Vec<_>>();
        let end = layout.end_of_ram();
        let mut manager = GuestMemoryBuilder::new()
            .supports_memory_fault_resolution(true)
            .add_backing(RamBackingRequest::new(ram.clone()).transparent_hugepages(true))
            .build(end)
            .await?;
        let memory = manager.client().guest_memory().await?;
        let fixture = Fixture::with_memory(
            driver,
            VPS,
            layout,
            memory.clone(),
            Some(manager.memory_fault_resolver()),
        )
        .await?;
        let (partition, binders) = fixture.build_with_vps(hv, hv1)?;
        let partition = Arc::new(partition);
        manager
            .attach_partition(
                Vtl::Vtl0,
                &partition.memory_mapper(Vtl::Vtl0),
                None,
                partition.host_access(),
                partition.supports_device_memory(),
            )
            .await?;
        if let Some(time) = partition.supports_time_control() {
            time.thaw_time();
        }

        let hypervisor_pages = if has_hypervisor_writes::<H>() {
            MemoryRange::new(end - HYPERVISOR_PAGES * PAGE..end)
        } else {
            MemoryRange::EMPTY
        };
        let registers = prepare_vps(&memory, &ram, hypervisor_pages, program)?;
        let vps = binders.into_iter().zip(registers).zip(0..);
        let vps = vps.map(|((binder, registers), index)| {
            VpThread::new(partition.clone(), VpIndex::new(index), binder, registers)
        });
        test(&Self {
            tracking: partition
                .dirty_tracking()
                .context("no support for the tracking")?,
            synic: if hv1 { Some(partition.synic()?) } else { None },
            vps: vps.collect(),
            memory,
            ram,
            hypervisor_pages,
            _manager: manager,
        })
    }
}

impl VpThread {
    pub fn new<P: 'static + Partition>(
        partition: Arc<P>,
        vp_index: VpIndex,
        mut binder: impl 'static + BindProcessor + Send,
        registers: Registers,
    ) -> Self {
        let (run, requests) = mpsc::channel();
        let (stopped_send, stopped) = mpsc::channel();
        std::thread::spawn(move || {
            // Only a new VP can be bound, so this happens once.
            let result = binder.bind().map_err(Into::into).and_then(|mut vp| {
                set_registers(&mut vp, &registers)?;
                for stop in requests {
                    run_vp(&partition, vp_index, &mut vp, stop)?;
                    stopped_send.send(Ok(())).ok();
                }
                anyhow::Ok(())
            });
            stopped_send.send(result).ok();
        });
        Self { run, stopped }
    }
}

/// Interrupts a VP so that its thread polls it again.
struct VpWaker<P> {
    partition: Arc<P>,
    vp: VpIndex,
    thread: Thread,
}

impl<P: Partition> Wake for VpWaker<P> {
    fn wake(self: Arc<Self>) {
        self.partition.request_yield(self.vp);
        self.thread.unpark();
    }
}

fn set_registers(vp: &mut impl Processor, registers: &Registers) -> anyhow::Result<()> {
    let mut state = vp.access_state(Vtl::Vtl0);
    let initial = state.registers()?;
    state.set_registers(&Registers {
        tr: initial.tr,
        ldtr: initial.ldtr,
        fs: initial.fs,
        gs: initial.gs,
        ..*registers
    })?;
    state.set_activity(&Activity::default())?;
    state.commit()?;
    Ok(())
}

fn run_vp<P: 'static + Partition>(
    partition: &Arc<P>,
    vp_index: VpIndex,
    vp: &mut impl Processor,
    stop: mesh::OneshotReceiver<()>,
) -> anyhow::Result<()> {
    let waker = Waker::from(Arc::new(VpWaker {
        partition: partition.clone(),
        vp: vp_index,
        thread: std::thread::current(),
    }));
    let cx = &mut Context::from_waker(&waker);
    let source = StopVpSource::new();
    let mut run = pin!(vp.run_vp(source.checker(), &NoDevices));
    let mut stop = pin!(stop);
    let mut stopping = false;
    loop {
        if !stopping && stop.as_mut().poll(cx).is_ready() {
            stopping = true;
            source.stop();
        }
        match run.as_mut().poll(cx) {
            Poll::Ready(Err(VpHaltReason::Stop(_))) => break Ok(()),
            Poll::Ready(Err(reason)) => break Err(anyhow::anyhow!("unexpected exit: {reason:?}")),
            Poll::Pending => std::thread::park(),
        }
    }
}

struct NoDevices;

impl CpuIo for NoDevices {
    fn is_mmio(&self, _address: u64) -> bool {
        false
    }

    fn acknowledge_pic_interrupt(&self) -> Option<u8> {
        None
    }

    fn handle_eoi(&self, _irq: u32) {}

    async fn read_mmio(&self, _vp: VpIndex, _address: u64, data: &mut [u8]) {
        data.fill(!0);
    }

    async fn write_mmio(&self, _vp: VpIndex, _address: u64, _data: &[u8]) {}

    async fn read_io(&self, _vp: VpIndex, _port: u16, data: &mut [u8]) {
        data.fill(!0);
    }

    async fn write_io(&self, _vp: VpIndex, _port: u16, _data: &[u8]) {}

    /// The VP ends with an unexpected exit.
    fn fatal_error(&self, error: Box<dyn std::error::Error + Send + Sync>) -> VpHaltReason {
        tracing::error!(error = &*error as &dyn std::error::Error, "fatal error");
        VpHaltReason::TripleFault { vtl: Vtl::Vtl0 }
    }
}

/// Calls `f` while all VPs run. They have stopped when this returns.
pub(super) fn while_running<R>(vps: &[VpThread], f: impl FnOnce() -> R) -> anyhow::Result<R> {
    let stops = vps.iter().map(|vp| {
        let (stop, stopped) = mesh::oneshot();
        vp.run.send(stopped).context("a VP thread has ended")?;
        Ok(stop)
    });
    let stops = stops.collect::<anyhow::Result<Vec<_>>>()?;
    let result = f();
    drop(stops);
    for vp in vps {
        vp.stopped.recv().context("a VP thread has ended")??;
    }
    Ok(result)
}

/// Copies the memory in several passes while the VPs write it. Returns the numbers of
/// lost changes in the passes, and at the end. Stops at the first one if there is a
/// deliberate `error`.
fn race(
    vm: &TestVm,
    walkers: usize,
    passes: usize,
    error: Option<DeliberateError>,
) -> anyhow::Result<[usize; 2]> {
    let memory = &vm.memory;
    let read = |gpa| memory.read_plain::<[u32; CONTENT]>(gpa).unwrap();
    let mut lost = 0;
    let mut returned = 0;
    let tracker = OnceCell::new();
    let test = while_running(&vm.vps, || {
        // The VPs already use the memory, as at the start of a migration.
        std::thread::sleep(Duration::from_millis(5));
        let _ = tracker.set(vm.tracking.start(&vm.ram)?);
        let tracker = tracker.get().unwrap();
        let mut test = RaceTest::new(&**tracker, &vm.ram, &read, walkers);
        test = test.with_late_pages(vm.hypervisor_pages);
        if let Some(error) = error {
            test = test.with_error(error);
        }
        for pass in 0..passes {
            let detail = [RefreshDetail::Blocks, RefreshDetail::Ranges][pass % 2];
            let violations = test.pass(detail);
            lost += violations.lost;
            returned += violations.returned;
            if error.is_some() && lost > 0 {
                break;
            }
        }
        anyhow::Ok(test)
    })??;
    let lost_at_end = test.finish().lost;
    // The VM continues if the migration fails.
    while_running(&vm.vps, || {
        std::thread::sleep(Duration::from_millis(5));
        drop(tracker);
        std::thread::sleep(Duration::from_millis(5));
    })?;
    tracing::info!(walkers, passes, lost, lost_at_end, returned, "race");
    Ok([lost, lost_at_end])
}

backend_test!(no_change_is_lost_while_vps_run, creates_partition, hv1: false, requires: [dirty_tracking]);
async fn no_change_is_lost_while_vps_run<H: Hypervisor>(
    driver: DefaultDriver,
    hv: &mut H,
) -> anyhow::Result<()>
where
    H::Partition: 'static + Partition + PartitionMemoryMapper + Hv1,
{
    TestVm::with(driver, hv, false, Program::WriteAll, |vm| {
        // Each number of walkers is another attempt for the same VM.
        for walkers in [1, 2, 4, 8] {
            let lost = race(vm, walkers, 300, None)?;
            anyhow::ensure!(lost == [0, 0], "{walkers} walkers lost {lost:?} changes");
        }
        // The VPs did something.
        for page in vm.ram[1..]
            .iter()
            .flat_map(|ram| [ram.start(), ram.end() - PAGE])
        {
            let content = vm.memory.read_plain::<[u32; CONTENT]>(page)?;
            let count = content.iter().filter(|&&word| word != 0).count();
            let expected = if vm.hypervisor_pages.contains_addr(page) {
                1
            } else {
                // One VP only writes the first pages.
                VPS as usize - 1 - !vm.hypervisor_pages.is_empty() as usize
            };
            anyhow::ensure!(count >= expected, "page {page:#x} contains {content:?}");
        }
        Ok(())
    })
    .await
}

backend_test!(race_test_finds_errors, creates_partition, hv1: false, requires: [dirty_tracking]);
async fn race_test_finds_errors<H: Hypervisor>(
    driver: DefaultDriver,
    hv: &mut H,
) -> anyhow::Result<()>
where
    H::Partition: 'static + Partition + PartitionMemoryMapper + Hv1,
{
    TestVm::with(driver, hv, false, Program::WriteAll, |vm| {
        for error in [DeliberateError::DropPage, DeliberateError::ReadBeforeReset] {
            // The check at the end would find it even if the passes did not.
            let [lost, _] = race(vm, 4, 2000, Some(error))?;
            anyhow::ensure!(lost > 0, "{error:?} was not found");
        }
        Ok(())
    })
    .await
}

backend_test!(changes_below_the_monitor_page_are_returned, creates_partition, hv1: true, requires: [dirty_tracking, monitor_page]);
async fn changes_below_the_monitor_page_are_returned<H: Hypervisor>(
    driver: DefaultDriver,
    hv: &mut H,
) -> anyhow::Result<()>
where
    H::Partition: 'static + Partition + PartitionMemoryMapper + Hv1,
{
    TestVm::with(driver, hv, true, Program::WriteAll, |vm| {
        let memory = &vm.memory;
        let synic = vm.synic.as_ref().unwrap();
        let monitor = synic.monitor_support().unwrap();
        let set_monitor_page = |gpa: Option<u64>| {
            let gpas = gpa.map(|child_to_parent| MonitorPageGpas {
                parent_to_child: 0,
                child_to_parent,
            });
            monitor.set_monitor_page(Vtl::Vtl0, gpas)
        };
        let page = vm.ram[2].start();
        let collect = |tracker: &dyn DirtyTracker| {
            tracker.refresh(RefreshDetail::Ranges)?;
            let mut changed = BTreeSet::new();
            for block in Block::covering(MemoryRange::new(0..vm.ram.last().unwrap().end())) {
                let mut pages = PageBitmap::default();
                tracker.collect(block, &mut pages)?;
                let start = block.range().start();
                changed.extend(
                    pages
                        .runs()
                        .flatten()
                        .map(|page| start + page as u64 * PAGE),
                );
            }
            anyhow::Ok(changed)
        };

        // The page has already changed when the monitor page covers it.
        let tracker = vm.tracking.start(&vm.ram)?;
        collect(&*tracker)?;
        let expected = vm.ram[1..].iter();
        let expected = expected.flat_map(|ram| (ram.start()..ram.end()).step_by(PAGE as usize));
        let expected = expected.collect::<BTreeSet<_>>();
        let read = |&page: &u64| memory.read_plain::<[u32; CONTENT]>(page).unwrap();
        let before = expected.iter().map(read).collect::<Vec<_>>();
        while_running(&vm.vps, || {
            let start = Instant::now();
            for (page, before) in expected.iter().zip(&before) {
                while read(page) == *before {
                    anyhow::ensure!(start.elapsed() < Duration::from_secs(30));
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
            Ok(())
        })??;
        set_monitor_page(Some(page))?;
        let changed = collect(&*tracker)?;
        let missing = expected.difference(&changed).collect::<Vec<_>>();
        anyhow::ensure!(missing.is_empty(), "missing pages: {missing:x?}");
        drop(tracker);
        set_monitor_page(None)?;

        // The monitor page moves all the time. No VP writes these pages, because it
        // would exit.
        let end = vm.ram[0].end();
        let stop = AtomicBool::new(false);
        let lost = std::thread::scope(|scope| {
            let mover = scope.spawn(|| {
                let mut moves = 0;
                while !stop.load(Ordering::Relaxed) {
                    let page = end - PAGE * (1 + moves % 2);
                    set_monitor_page(Some(page)).unwrap();
                    set_monitor_page(None).unwrap();
                    moves += 1;
                }
                moves
            });
            let lost = race(vm, 4, 200, None);
            stop.store(true, Ordering::Relaxed);
            let moves = mover.join().unwrap();
            tracing::info!(moves, "moved the monitor page");
            anyhow::ensure!(moves > 100);
            lost
        })?;
        anyhow::ensure!(lost == [0, 0], "lost {lost:?} changes");
        Ok(())
    })
    .await
}

backend_test!(changes_below_a_page_of_the_hypervisor_are_returned, creates_partition, hv1: true, requires: [dirty_tracking]);
/// The VM gets the old content back if it removes the page of the hypervisor.
async fn changes_below_a_page_of_the_hypervisor_are_returned<H: Hypervisor>(
    driver: DefaultDriver,
    hv: &mut H,
) -> anyhow::Result<()>
where
    H::Partition: 'static + Partition + PartitionMemoryMapper + Hv1,
{
    for uncover in [false, true] {
        TestVm::with(driver.clone(), hv, true, Program::CoverPages, |vm| {
            let blocks = Block::covering(MemoryRange::new(0..vm.ram.last().unwrap().end()));
            let tracker = vm.tracking.start(&vm.ram)?;
            tracker.refresh(RefreshDetail::Ranges)?;
            for block in blocks {
                tracker.collect(block, &mut PageBitmap::default())?;
            }
            // One VP after the other. On WHP, a write can be lost if the VP faults on a
            // large page while another VP enables such a page. This test is not about
            // that.
            for (vp, ram) in vm.vps.iter().zip(&vm.ram[1..]) {
                let page = ram.start();
                let flags = page + PAGE;
                let wait_for_flag = |flag: u64| {
                    let start = Instant::now();
                    while vm.memory.read_plain::<u32>(flags + flag * 4)? == 0 {
                        anyhow::ensure!(start.elapsed() < Duration::from_secs(30));
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    Ok(())
                };
                while_running(std::slice::from_ref(vp), || {
                    wait_for_flag(0)?;
                    if uncover {
                        vm.memory.write_plain(flags + 4, &1_u32)?;
                        wait_for_flag(2)?;
                    }
                    anyhow::Ok(())
                })??;
            }
            tracker.begin_final()?;
            for ram in &vm.ram[1..][..VPS as usize] {
                let page = ram.start();
                let block = Block::containing(page);
                let mut pages = PageBitmap::default();
                tracker.collect_final(block, &mut pages)?;
                let index = ((page - block.range().start()) / PAGE) as usize;
                anyhow::ensure!(
                    pages.runs().any(|run| run.contains(&index)),
                    "page {page:#x} is missing, uncovered: {uncover}"
                );
            }
            Ok(())
        })
        .await?;
    }
    Ok(())
}

backend_test!(unchanged_memory_is_not_returned, creates_partition, hv1: false, requires: [dirty_tracking]);
async fn unchanged_memory_is_not_returned<H: Hypervisor>(
    driver: DefaultDriver,
    hv: &mut H,
) -> anyhow::Result<()>
where
    H::Partition: 'static + Partition + PartitionMemoryMapper + Hv1,
{
    TestVm::with(driver, hv, false, Program::WriteAll, |vm| {
        let blocks = Block::covering(MemoryRange::new(0..vm.ram.last().unwrap().end()));
        let blocks = blocks.collect::<Vec<_>>();
        for _ in 0..2 {
            let tracker = vm.tracking.start(&vm.ram)?;
            let second = vm.tracking.start(&vm.ram);
            anyhow::ensure!(matches!(second, Err(DirtyTrackingError::InUse)));
            while_running(&vm.vps, || {
                std::thread::sleep(Duration::from_millis(20));
            })?;

            let mut pages = PageBitmap::default();
            let first = tracker.refresh(RefreshDetail::Ranges)?;
            anyhow::ensure!(first != Default::default());
            for &block in &blocks {
                tracker.collect(block, &mut pages)?;
            }
            anyhow::ensure!(!pages.is_empty());

            pages.clear();
            let unchanged = tracker.refresh(RefreshDetail::Ranges)?;
            anyhow::ensure!(unchanged.pages.unwrap_or(0) == 0, "{unchanged:?}");
            for &block in &blocks {
                tracker.collect(block, &mut pages)?;
            }
            anyhow::ensure!(pages.is_empty(), "{pages:?}");
            tracker.begin_final()?;
            for &block in &blocks {
                tracker.collect_final(block, &mut pages)?;
            }
            anyhow::ensure!(pages.is_empty(), "{pages:?}");
        }
        Ok(())
    })
    .await
}
