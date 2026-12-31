// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

//! Tests that VPs wait for memory whose content arrives while they run.
//!
//! Each VP accesses missing pages in another way, and a thread of this process
//! accesses pages between them, as a device does. None of them must ever see the
//! content that the pages had before.

use super::dirty_tracking::MIB;
use super::dirty_tracking::PAGE;
use super::dirty_tracking::VpThread;
use super::dirty_tracking::long_mode;
use super::dirty_tracking::while_running;
use super::fixture::Fixture;
use super::native::backend_test;
#[cfg(target_os = "linux")]
use anyhow::Context as _;
use guestmem::GuestMemory;
use guestmem::page_bitmap::Block;
use guestmem::page_bitmap::PageBitmap;
use hvdef::Vtl;
use membacking::FaultHandling;
use membacking::GuestMemoryBuilder;
use membacking::GuestMemoryManager;
use membacking::MissingPages;
use membacking::RamBackingRequest;
use memory_range::MemoryRange;
use pal_async::DefaultDriver;
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;
use virt::BindProcessor;
use virt::Hv1;
use virt::Hypervisor;
use virt::Partition;
use virt::PartitionAccessState;
use virt::PartitionMemoryMapper;
use virt::Processor;
use virt::VpIndex;
use virt::vm;
use virt::vm::AccessVmState as _;
use virt::vp::AccessVpState as _;
use virt::x86::vp::Registers;
use vm_topology::memory::MemoryLayout;
use x86defs::LargePde;
use x86defs::Pte;

const RAM: u64 = 64 * MIB;

/// Everything below this address is present.
const PAGE_TABLES: u64 = PAGE;
const CODE: u64 = 0x10000;
const LISTS: u64 = 0x20000;
const RESULTS: u64 = 0x40000;
const STACK: u64 = 0x60000;
/// The upper levels of a second page table. They are missing.
const MISSING_TABLES: u64 = 2 * MIB;
/// The second page table maps the same memory again at this address.
const ALIAS: u64 = 1 << 39;
/// The pages that a VP accesses. They are in different windows, and between pages
/// that are present.
const PAGES_PER_VP: u64 = 100;
const STRIDE: u64 = 9;

const OLD: u64 = 0x1111;
const NEW: u64 = 0x2222;
/// The offsets in each page of a number, a counter, and a function that returns.
const COUNTER: u64 = 8;
const FUNCTION: u64 = 16;
const RET: u8 = 0xc3;

/// How long a wait can take that must end.
const TIMEOUT: Duration = Duration::from_secs(10);

/// Copies the number in each page of the list at RSI to the results at RBX.
const READ: &[u8] = &[
    0x48, 0xad, // next: lodsq
    0x48, 0x85, 0xc0, // test rax, rax
    0x74, 0x0c, // jz end
    0x48, 0x8b, 0x08, // mov rcx, [rax]
    0x48, 0x89, 0x0b, // mov [rbx], rcx
    0x48, 0x83, 0xc3, 0x08, // add rbx, 8
    0xeb, 0xed, // jmp next
    0xeb, 0xfe, // end: jmp end
];

/// Increments the counter in each page of the list, and then the one at RBX.
const WRITE: &[u8] = &[
    0x48, 0xad, // next: lodsq
    0x48, 0x85, 0xc0, // test rax, rax
    0x74, 0x09, // jz end
    0xf0, 0xff, 0x40, 0x08, // lock inc dword ptr [rax + 8]
    0xf0, 0xff, 0x03, // lock inc dword ptr [rbx]
    0xeb, 0xf0, // jmp next
    0xeb, 0xfe, // end: jmp end
];

/// Calls the function in each page of the list, and increments the counter at RBX.
const FETCH: &[u8] = &[
    0x48, 0xad, // next: lodsq
    0x48, 0x85, 0xc0, // test rax, rax
    0x74, 0x0b, // jz end
    0x48, 0x8d, 0x50, 0x10, // lea rdx, [rax + 16]
    0xff, 0xd2, // call rdx
    0xf0, 0xff, 0x03, // lock inc dword ptr [rbx]
    0xeb, 0xee, // jmp next
    0xeb, 0xfe, // end: jmp end
];

/// What each VP does. The last one uses the second page table.
const PROGRAMS: [&[u8]; 4] = [READ, WRITE, FETCH, READ];
const VPS: u64 = PROGRAMS.len() as u64;
/// The thread of this process, in the numbers of the accessors after the VPs.
///
/// On WHP, a VP exits at its first access to each page. So only this thread notices if
/// a missing page is open.
const DEVICE: u64 = VPS;
const ACCESSORS: u64 = VPS + 1;

/// The number of a missing page.
fn page(accessor: u64, index: u64) -> u64 {
    let first = 4 * MIB / PAGE;
    first + (index * ACCESSORS + accessor) * STRIDE
}

fn results(vp: u64) -> u64 {
    RESULTS + vp * 2 * PAGE
}

struct TestVm {
    memory: GuestMemory,
    missing: MissingPages,
    requests: Mutex<mesh::Receiver<MemoryRange>>,
    vps: Vec<VpThread>,
    /// See [`Partition::prevent_vp_entry`].
    prevent_entry: Box<dyn Fn()>,
    _manager: GuestMemoryManager,
}

/// This never skips a test. Without the permission, nobody would notice that the most
/// important part is not tested.
fn fault_handling() -> anyhow::Result<FaultHandling> {
    cfg_select! {
        windows => Ok(FaultHandling::new()),
        _ => {
            let device = userfaultfd::Device::open()
                .context("the tests need access to /dev/userfaultfd, see the Guide")?;
            Ok(device.create()?.into())
        }
    }
}

/// Writes what is present, and the old content of the missing pages.
fn prepare(memory: &GuestMemory) -> anyhow::Result<Vec<Registers>> {
    let table = |gpa| {
        let entry = Pte::new().with_present(true).with_read_write(true);
        entry.with_address(gpa)
    };
    let directory = PAGE_TABLES + PAGE;
    memory.write_plain(PAGE_TABLES, &table(directory))?;
    memory.write_plain(PAGE_TABLES + 8, &table(MISSING_TABLES))?;
    memory.write_plain(directory, &table(directory + PAGE))?;
    write_large_pages(memory, directory + PAGE)?;
    for page in 4 * MIB / PAGE..RAM / PAGE {
        memory.write_plain(page * PAGE, &OLD)?;
    }
    let registers = (0..VPS).map(|vp| {
        let code = CODE + vp * PAGE;
        memory.write_at(code, PROGRAMS[vp as usize])?;
        let list = LISTS + vp * PAGE;
        let alias = if vp == 3 { ALIAS } else { 0 };
        for index in 0..PAGES_PER_VP {
            let address = alias + page(vp, index) * PAGE;
            memory.write_plain(list + index * 8, &address)?;
        }
        Ok(Registers {
            rip: code,
            rsi: list,
            rbx: results(vp),
            rsp: STACK + (vp + 1) * PAGE,
            ..long_mode(PAGE_TABLES)
        })
    });
    registers.collect()
}

/// Fills a page directory that maps the first 1 GiB.
fn write_large_pages(memory: &GuestMemory, directory: u64) -> anyhow::Result<()> {
    for index in 0..512 {
        let page = LargePde::new().with_present(true).with_read_write(true);
        let page = page.with_large_page(true).with_large_page_base(index);
        memory.write_plain(directory + index * 8, &page)?;
    }
    Ok(())
}

fn missing_pages() -> impl Iterator<Item = u64> {
    let tables = [0, 1].map(|index| MISSING_TABLES / PAGE + index);
    let pages = (0..ACCESSORS)
        .flat_map(|accessor| (0..PAGES_PER_VP).map(move |index| page(accessor, index)));
    tables.into_iter().chain(pages)
}

/// Returns the content of a missing page.
fn new_content(page: u64) -> anyhow::Result<Vec<u8>> {
    let content = GuestMemory::allocate(PAGE as usize);
    if page == MISSING_TABLES / PAGE {
        let entry = Pte::new().with_present(true).with_read_write(true);
        content.write_plain(0, &entry.with_address(MISSING_TABLES + PAGE))?;
    } else if page == MISSING_TABLES / PAGE + 1 {
        write_large_pages(&content, 0)?;
    } else {
        content.write_plain(0, &NEW)?;
        content.write_plain(FUNCTION, &RET)?;
    }
    let mut data = vec![0; PAGE as usize];
    content.read_at(0, &mut data)?;
    Ok(data)
}

/// Creates RAM that can be closed.
async fn new_ram(
    driver: DefaultDriver,
    large_pages: bool,
) -> anyhow::Result<(Fixture, GuestMemoryManager)> {
    let layout = MemoryLayout::new(RAM, &[], &[], &[], None)?;
    let backing = RamBackingRequest::new(vec![MemoryRange::new(0..RAM)]);
    let manager = GuestMemoryBuilder::new()
        .supports_memory_fault_resolution(true)
        .add_backing(backing.transparent_hugepages(large_pages))
        .build(RAM)
        .await?;
    let memory = manager.client().guest_memory().await?;
    let resolver = Some(manager.memory_fault_resolver());
    let fixture = Fixture::with_memory(driver, VPS as u32, layout, memory, resolver).await?;
    Ok((fixture, manager))
}

/// Maps the RAM into the partition, and closes it.
async fn close_ram<P: 'static + Partition + PartitionMemoryMapper>(
    manager: &mut GuestMemoryManager,
    partition: &Arc<P>,
) -> anyhow::Result<(MissingPages, mesh::Receiver<MemoryRange>)> {
    manager
        .attach_partition(
            Vtl::Vtl0,
            &partition.memory_mapper(Vtl::Vtl0),
            None,
            partition.host_access(),
            partition.supports_device_memory(),
        )
        .await?;
    anyhow::ensure!(partition.supports_missing_pages());
    let ram = vec![MemoryRange::new(0..RAM)];
    let closable = manager.closable_ram().map_err(anyhow::Error::msg)?;
    Ok(closable.close(ram, fault_handling()?).await?)
}

impl TestVm {
    async fn new<H: Hypervisor>(
        driver: DefaultDriver,
        hv: &mut H,
        large_pages: bool,
        hv1: bool,
    ) -> anyhow::Result<Self>
    where
        H::Partition: 'static + Partition + PartitionMemoryMapper + Hv1,
    {
        let (fixture, mut manager) = new_ram(driver, large_pages).await?;
        let memory = manager.client().guest_memory().await?;
        let (partition, binders) = fixture.build_with_vps(hv, hv1)?;
        let partition = Arc::new(partition);
        // A migration also closes the memory of a complete VM.
        let (missing, requests) = close_ram(&mut manager, &partition).await?;
        let registers = prepare(missing.install_view())?;
        let mut bitmap = PageBitmap::default();
        missing_pages().for_each(|page| bitmap.insert(page as usize..page as usize + 1));
        missing.set_missing(Block::containing(0), &bitmap)?;
        missing.activate()?;
        if let Some(time) = partition.supports_time_control() {
            time.thaw_time();
        }
        let vps = binders.into_iter().zip(registers).zip(0..);
        let vps = vps.map(|((binder, registers), index)| {
            VpThread::new(partition.clone(), VpIndex::new(index), binder, registers)
        });
        Ok(Self {
            memory,
            missing,
            requests: Mutex::new(requests),
            vps: vps.collect(),
            prevent_entry: Box::new({
                let partition = partition.clone();
                move || partition.prevent_vp_entry()
            }),
            _manager: manager,
        })
    }

    /// Returns the next page that somebody waits for.
    fn request(&self) -> anyhow::Result<MemoryRange> {
        let start = Instant::now();
        loop {
            if let Ok(range) = self.requests.lock().try_recv() {
                return Ok(range);
            }
            anyhow::ensure!(start.elapsed() < TIMEOUT, "nobody waits for a page");
            std::thread::yield_now();
        }
    }

    fn install(&self, range: MemoryRange) -> anyhow::Result<()> {
        let content = new_content(range.start() / PAGE)?;
        let installed = self.missing.install(range, &content)?;
        anyhow::ensure!(installed.installed == 1, "{range}: {installed:?}");
        Ok(())
    }

    /// Installs each page only when somebody waits for it. Each access to a missing
    /// page must therefore cause a request.
    fn install_requested(&self, count: usize) -> anyhow::Result<()> {
        for _ in 0..count {
            self.install(self.request()?)?;
        }
        Ok(())
    }

    /// Runs `f` while a thread reads its missing pages. Each one is in a window that
    /// the VPs use, too.
    fn with_device(&self, f: impl FnOnce() -> anyhow::Result<()>) -> anyhow::Result<()> {
        let memory = &self.memory;
        std::thread::scope(|scope| {
            let device = scope.spawn(move || {
                for index in 0..PAGES_PER_VP {
                    let number = memory.read_plain::<u64>(page(DEVICE, index) * PAGE)?;
                    anyhow::ensure!(number == NEW, "the device saw the content {number:#x}");
                }
                Ok(())
            });
            let result = f();
            // Otherwise, a failure could leave the thread waiting forever.
            if result.is_err() {
                self.missing.give_up(&self.prevent_entry)?;
            }
            device.join().unwrap().and(result)
        })
    }

    /// Waits until the VPs have accessed all pages, and checks what they saw.
    fn check_results(&self) -> anyhow::Result<()> {
        let start = Instant::now();
        let counter = |gpa| self.memory.read_plain::<u32>(gpa);
        let numbers = |vp| {
            let results = (0..PAGES_PER_VP).map(|index| results(vp) + index * 8);
            let numbers = results.map(|gpa| self.memory.read_plain::<u64>(gpa));
            numbers.collect::<Result<Vec<_>, _>>()
        };
        loop {
            let numbers = [numbers(0)?, numbers(3)?].concat();
            if let Some(number) = numbers.iter().find(|&&number| ![0, NEW].contains(&number)) {
                anyhow::bail!("a VP saw the old content {number:#x}");
            }
            let counts = [counter(results(1))?, counter(results(2))?];
            if numbers.iter().all(|&number| number == NEW) && counts == [PAGES_PER_VP as u32; 2] {
                break;
            }
            anyhow::ensure!(start.elapsed() < TIMEOUT, "{counts:?} {numbers:x?}");
            std::thread::yield_now();
        }
        for index in 0..PAGES_PER_VP {
            let count = counter(page(1, index) * PAGE + COUNTER)?;
            anyhow::ensure!(count == 1, "page {index} was written {count} times");
        }
        Ok(())
    }
}

backend_test!(pages_of_the_hypervisor_are_known, creates_partition, hv1: true, requires: [missing_pages, hv1]);
/// The restore of a VM must not have to wait for a page that is not known before.
async fn pages_of_the_hypervisor_are_known<H: Hypervisor>(
    driver: DefaultDriver,
    hv: &mut H,
) -> anyhow::Result<()>
where
    H::Partition: 'static + Partition + PartitionAccessState + PartitionMemoryMapper + Hv1,
{
    let (fixture, mut manager) = new_ram(driver, false).await?;
    let (partition, mut binders) = fixture.build_with_vps(hv, true)?;
    let partition = Arc::new(partition);
    let (missing, mut requests) = close_ram(&mut manager, &partition).await?;
    let mut all = PageBitmap::default();
    all.insert(0..(RAM / PAGE) as usize);
    missing.set_missing(Block::containing(0), &all)?;
    missing.activate()?;

    let binders = binders.iter_mut().map(|binder| binder.bind());
    let mut processors = binders.collect::<Result<Vec<_>, _>>()?;
    // The first two belong to the VM.
    let pages = (3..).step_by(2).take(2 + processors.len());
    let pages = pages.collect::<Vec<u64>>();
    let mut set_pages = |enable: u64| {
        let mut values = pages.iter().map(|page| (page * PAGE) | enable);
        let mut access = partition.access_state(Vtl::Vtl0);
        access.set_hypercall(&vm::HypercallMsrs {
            guest_os_id: 1,
            hypercall: values.next().unwrap(),
        })?;
        access.set_reference_tsc_page(&vm::ReferenceTscPage {
            tsc_reference_page: values.next().unwrap(),
        })?;
        for processor in &mut processors {
            let mut access = processor.access_state(Vtl::Vtl0);
            let mut msrs = access.synic_msrs()?;
            msrs.vp_assist_page = values.next().unwrap();
            access.set_synic_msrs(&msrs)?;
        }
        anyhow::Ok(partition.hypervisor_accessed_pages()?)
    };
    let done = AtomicBool::new(false);
    let (enabled, requested) = std::thread::scope(|scope| {
        let pages = scope.spawn(|| {
            let mut requested = Vec::new();
            while !done.load(Ordering::Acquire) {
                if let Ok(range) = requests.try_recv() {
                    missing.install(range, &[0; PAGE as usize])?;
                    requested.push(range.start_4k_gpn());
                }
                std::thread::yield_now();
            }
            anyhow::Ok(requested)
        });
        let enabled = set_pages(1);
        done.store(true, Ordering::Release);
        anyhow::Ok((enabled?, pages.join().unwrap()?))
    })?;
    tracing::info!(?enabled, ?requested);
    // The Windows hypervisor accesses these pages only if the guest does.
    let expected: &[u64] = if cfg!(windows) { &[] } else { &pages };
    anyhow::ensure!(enabled == expected, "{enabled:?}");
    let unknown = requested.iter().find(|page| !enabled.contains(page));
    anyhow::ensure!(unknown.is_none(), "{requested:?}");
    anyhow::ensure!(requested.is_empty() == cfg!(windows), "{requested:?}");
    let disabled = set_pages(0)?;
    anyhow::ensure!(disabled.is_empty(), "{disabled:?}");
    Ok(())
}

backend_test!(vps_wait_for_missing_pages, creates_partition, hv1: false, requires: [missing_pages]);
async fn vps_wait_for_missing_pages<H: Hypervisor>(
    driver: DefaultDriver,
    hv: &mut H,
) -> anyhow::Result<()>
where
    H::Partition: 'static + Partition + PartitionMemoryMapper + Hv1,
{
    for large_pages in [false, true] {
        let vm = TestVm::new(driver.clone(), hv, large_pages, false).await?;
        while_running(&vm.vps, || {
            vm.with_device(|| {
                vm.install_requested(missing_pages().count())?;
                anyhow::ensure!(vm.missing.missing() == 0);
                vm.check_results()
            })
        })??;
        let start = Instant::now();
        while !vm.missing.is_open() {
            anyhow::ensure!(start.elapsed() < TIMEOUT, "a part of the memory is closed");
            std::thread::yield_now();
        }
    }
    Ok(())
}

backend_test!(vps_stop_while_they_wait, creates_partition, hv1: false, requires: [missing_pages]);
async fn vps_stop_while_they_wait<H: Hypervisor>(
    driver: DefaultDriver,
    hv: &mut H,
) -> anyhow::Result<()>
where
    H::Partition: 'static + Partition + PartitionMemoryMapper + Hv1,
{
    let vm = TestVm::new(driver, hv, true, false).await?;
    let mut waiting = Vec::new();
    let mut longest = Duration::ZERO;
    for round in 0..20 {
        let stop = while_running(&vm.vps, || {
            if round == 0 {
                // Each VP waits for its first page.
                for _ in 0..VPS {
                    waiting.push(vm.request()?);
                }
            } else {
                // The guest repeats its accesses.
                std::thread::sleep(Duration::from_millis(1));
            }
            anyhow::Ok(Instant::now())
        })??;
        longest = longest.max(stop.elapsed());
    }
    tracing::info!(?longest, "stops of waiting VPs");
    anyhow::ensure!(longest < Duration::from_secs(1), "a stop took {longest:?}");
    // The stops cause no other requests.
    anyhow::ensure!(vm.requests.lock().try_recv().is_err());
    while_running(&vm.vps, || {
        for &range in &waiting {
            vm.install(range)?;
        }
        vm.with_device(|| {
            vm.install_requested(missing_pages().count() - waiting.len())?;
            vm.check_results()
        })
    })??;
    Ok(())
}

backend_test!(lost_pages_end_all_waits, creates_partition, hv1: false, requires: [missing_pages]);
async fn lost_pages_end_all_waits<H: Hypervisor>(
    driver: DefaultDriver,
    hv: &mut H,
) -> anyhow::Result<()>
where
    H::Partition: 'static + Partition + PartitionMemoryMapper + Hv1,
{
    let vm = &TestVm::new(driver, hv, true, false).await?;
    let result = while_running(&vm.vps, || {
        let waiting = (0..VPS)
            .map(|_| vm.request())
            .collect::<anyhow::Result<Vec<_>>>()?;
        // A thread of this process waits, too, as a device can.
        std::thread::scope(|scope| {
            let gpa = page(DEVICE, 50) * PAGE;
            let memory = &vm.memory;
            let device = scope.spawn(move || memory.read_plain::<u64>(gpa));
            let requested = vm.request()?;
            anyhow::ensure!(requested.start() == gpa, "{requested}");
            let start = Instant::now();
            // This must not need the thread of the device.
            vm.missing.give_up(&vm.prevent_entry)?;
            let result = device.join().unwrap();
            tracing::info!(duration = ?start.elapsed(), ?waiting, "the pages are lost");
            anyhow::ensure!(result.is_err(), "the device saw {result:x?}");
            anyhow::ensure!(start.elapsed() < Duration::from_secs(2));
            anyhow::Ok(())
        })
    });
    match result {
        // The VPs only waited for the stop.
        Ok(result) => result?,
        // A VP that waits in user mode learns that its page is lost.
        Err(error) if cfg!(windows) => {
            anyhow::ensure!(error.to_string().contains("unexpected exit"), "{error}");
        }
        Err(error) => return Err(error),
    }
    for vp in [0, 3] {
        let number = vm.memory.read_plain::<u64>(results(vp))?;
        anyhow::ensure!(number == 0, "VP {vp} saw {number:#x}");
    }
    Ok(())
}

/// Lets a VP enable its VP assist page.
#[cfg(target_os = "linux")]
fn enable_vp_assist_page(gpa: u64) -> Vec<u8> {
    let mut code = vec![0x31, 0xd2]; // xor edx, edx
    code.push(0xb9); // mov ecx, msr
    code.extend(hvdef::HV_X64_MSR_VP_ASSIST_PAGE.to_le_bytes());
    code.push(0xb8); // mov eax, value
    code.extend((gpa as u32 | 1).to_le_bytes());
    code.extend([0x0f, 0x30]); // wrmsr
    code.extend([0xeb, 0xfe]); // end: jmp end
    code
}

#[cfg(target_os = "linux")]
backend_test!(waiting_kernel_does_not_delay_the_stop, creates_partition, hv1: true, requires: [missing_pages, hv1]);
/// The kernel itself writes the VP assist page. Nothing can interrupt this while the page
/// is missing. The other VPs must stop nevertheless: if one of them accessed a lost page,
/// this would end the process.
#[cfg(target_os = "linux")]
async fn waiting_kernel_does_not_delay_the_stop<H: Hypervisor>(
    driver: DefaultDriver,
    hv: &mut H,
) -> anyhow::Result<()>
where
    H::Partition: 'static + Partition + PartitionMemoryMapper + Hv1,
{
    let vm = &TestVm::new(driver, hv, false, true).await?;
    let assist_page = page(DEVICE, 1) * PAGE;
    // The first VP, because the stop starts with it.
    vm.memory
        .write_at(CODE, &enable_vp_assist_page(assist_page))?;
    while_running(&vm.vps, || {
        let waiting = (0..VPS)
            .map(|_| vm.request())
            .collect::<anyhow::Result<Vec<_>>>();
        let start = Instant::now();
        // Without this, nothing would end the wait of the kernel.
        vm.missing.give_up(&vm.prevent_entry)?;
        tracing::info!(duration = ?start.elapsed(), ?waiting, "the pages are lost");
        anyhow::ensure!(start.elapsed() < Duration::from_secs(2));
        let kernel = waiting?.iter().any(|range| range.start() == assist_page);
        anyhow::ensure!(kernel, "the kernel does not wait");
        Ok(())
    })?
}
