//! Per-thread hardware-counter snapshots at the selected program's JIT boundary.
#![allow(clippy::arithmetic_side_effects)]

use {
    serde_json::{Value, json},
    std::{
        arch::{asm, x86_64::__rdtscp},
        ffi::{c_int, c_long, c_ulong, c_void},
        fs::File,
        io::{self, Read},
        mem::{size_of, size_of_val},
        os::fd::{AsRawFd, FromRawFd, OwnedFd},
        ptr::{self, NonNull},
        sync::atomic::{Ordering, compiler_fence},
        thread,
        time::{Duration, Instant},
    },
};

const EVENTS: [(u32, u64); 5] = [
    (0, 0),                     // CPU cycles
    (0, 1),                     // Retired native instructions
    (0, 5),                     // Branch misses
    (4, 0x0000_0001_0800_01a0), // Frontend-empty cycles, same event as the external perf driver
    (4, 0xa2d6),                // Retirement load-wait cycles
];
const SYS_PERF_EVENT_OPEN: c_long = 298;
const PERF_EVENT_IOC_ENABLE: c_ulong = 0x2400;
const PERF_IOC_FLAG_GROUP: c_ulong = 1;

unsafe extern "C" {
    fn syscall(number: c_long, ...) -> c_long;
    fn ioctl(fd: c_int, request: c_ulong, ...) -> c_int;
    fn mmap(
        address: *mut c_void,
        length: usize,
        protection: c_int,
        flags: c_int,
        fd: c_int,
        offset: c_long,
    ) -> *mut c_void;
    fn munmap(address: *mut c_void, length: usize) -> c_int;
    fn getpagesize() -> c_int;
}

// Linux perf_event_attr through config2 (PERF_ATTR_SIZE_VER2).
#[repr(C)]
#[derive(Default)]
struct PerfAttr {
    ty: u32,
    size: u32,
    config: u64,
    sample_period: u64,
    sample_type: u64,
    read_format: u64,
    flags: u64,
    wakeup_events: u32,
    bp_type: u32,
    config1: u64,
    config2: u64,
}

// Prefix of Linux perf_event_mmap_page, including the userspace-read fields.
#[repr(C)]
struct PerfPage {
    version: u32,
    compat_version: u32,
    lock: u32,
    index: u32,
    offset: i64,
    time_enabled: u64,
    time_running: u64,
    capabilities: u64,
    pmc_width: u16,
}

struct PerfEvent {
    fd: OwnedFd,
    page: NonNull<PerfPage>,
    page_size: usize,
}

impl PerfEvent {
    fn open(ty: u32, config: u64, group: c_int) -> io::Result<Self> {
        let leader = group == -1;
        let attributes = PerfAttr {
            ty,
            size: size_of::<PerfAttr>() as u32,
            config,
            read_format: 1 | 2 | 8, // enabled time, running time, group values
            flags: (1 << 5) | (1 << 6) | if leader { 1 | (1 << 2) } else { 0 },
            ..PerfAttr::default()
        };
        // SAFETY: the ABI-compatible attributes live for the duration of the call.
        // pid=0 and cpu=-1 bind events to the calling thread, excluding kernel/HV.
        let fd = unsafe { syscall(SYS_PERF_EVENT_OPEN, &attributes, 0, -1, group, 8u64) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: a successful perf_event_open transfers ownership of this fd.
        let fd = unsafe { OwnedFd::from_raw_fd(fd as c_int) };
        // SAFETY: getpagesize has no preconditions.
        let page_size = unsafe { getpagesize() } as usize;
        // SAFETY: map the event's metadata page read-only with MAP_SHARED.
        let page = unsafe { mmap(ptr::null_mut(), page_size, 1, 1, fd.as_raw_fd(), 0) };
        if page == usize::MAX as *mut c_void {
            return Err(io::Error::last_os_error());
        }
        Ok(Self {
            fd,
            page: NonNull::new(page.cast()).expect("perf metadata mapping"),
            page_size,
        })
    }

    #[inline(always)]
    fn read(&self) -> u64 {
        let page = self.page.as_ptr();
        loop {
            // SAFETY: the metadata page is mapped and the kernel owns its writes.
            let sequence = unsafe { ptr::addr_of!((*page).lock).read_volatile() };
            if sequence & 1 != 0 {
                continue;
            }
            compiler_fence(Ordering::Acquire);
            // SAFETY: read the stable perf ABI prefix while guarded by its seqlock.
            let (index, offset, capabilities, width) = unsafe {
                (
                    ptr::addr_of!((*page).index).read_volatile(),
                    ptr::addr_of!((*page).offset).read_volatile(),
                    ptr::addr_of!((*page).capabilities).read_volatile(),
                    ptr::addr_of!((*page).pmc_width).read_volatile(),
                )
            };
            assert!(capabilities & (1 << 2) != 0, "userspace RDPMC unavailable");
            assert!(index != 0, "pinned perf group is not scheduled");
            assert!((1..=64).contains(&width), "perf counter width");
            let low: u32;
            let high: u32;
            // SAFETY: cap_user_rdpmc and a scheduled event authorize this index.
            unsafe {
                asm!("rdpmc", in("ecx") index - 1, out("eax") low, out("edx") high, options(nostack, preserves_flags));
            }
            let raw = (u64::from(high) << 32) | u64::from(low);
            let shift = 64 - width;
            let signed = ((raw << shift) as i64) >> shift;
            compiler_fence(Ordering::Acquire);
            // SAFETY: the page stays mapped; retry if the kernel changed its state.
            if unsafe { ptr::addr_of!((*page).lock).read_volatile() } == sequence {
                return offset.wrapping_add(signed) as u64;
            }
        }
    }
}

impl Drop for PerfEvent {
    fn drop(&mut self) {
        // SAFETY: this object owns the complete mmap allocation.
        unsafe {
            munmap(self.page.as_ptr().cast(), self.page_size);
        }
    }
}

#[derive(Clone, Copy)]
pub struct Snapshot {
    tsc: u64,
    cpu: u32,
    counts: [u64; 5],
}

#[derive(Clone, Copy, Default)]
struct Totals {
    calls: u64,
    nested_calls: u64,
    tsc: u64,
    counts: [u64; 5],
}

pub struct JitPerf {
    events: [PerfEvent; 5],
    totals: Totals,
    tsc_hz: f64,
}

#[inline(always)]
fn timestamp() -> (u64, u32) {
    let mut cpu = 0;
    // SAFETY: this tool targets x86-64 with RDTSCP, verified on the benchmark host.
    // LFENCEs keep the measurement boundary ordered with surrounding execution.
    let tsc = unsafe {
        asm!("lfence", options(nostack, preserves_flags));
        let value = __rdtscp(&mut cpu);
        asm!("lfence", options(nostack, preserves_flags));
        value
    };
    (tsc, cpu)
}

impl JitPerf {
    pub fn new() -> io::Result<Self> {
        let mut events = Vec::with_capacity(EVENTS.len());
        for (ty, config) in EVENTS {
            let group = events
                .first()
                .map_or(-1, |event: &PerfEvent| event.fd.as_raw_fd());
            events.push(PerfEvent::open(ty, config, group)?);
        }
        // SAFETY: the group leader is live and the ioctl enables its whole group.
        if unsafe {
            ioctl(
                events[0].fd.as_raw_fd(),
                PERF_EVENT_IOC_ENABLE,
                PERF_IOC_FLAG_GROUP,
            )
        } != 0
        {
            return Err(io::Error::last_os_error());
        }
        for event in &events {
            event.read();
        }
        let instant = Instant::now();
        let (begin, cpu) = timestamp();
        thread::sleep(Duration::from_millis(50));
        let (end, end_cpu) = timestamp();
        let seconds = instant.elapsed().as_secs_f64();
        assert_eq!(cpu, end_cpu, "CPU migration during TSC calibration");
        Ok(Self {
            events: events.try_into().ok().expect("five hardware counters"),
            totals: Totals::default(),
            tsc_hz: end.wrapping_sub(begin) as f64 / seconds,
        })
    }

    #[inline(always)]
    pub fn start(&self) -> Snapshot {
        let (tsc, cpu) = timestamp();
        let counts = std::array::from_fn(|index| self.events[index].read());
        // SAFETY: serialize counter reads before allowing the measured body to run.
        unsafe {
            asm!("lfence", options(nostack, preserves_flags));
        }
        Snapshot { tsc, cpu, counts }
    }

    pub fn stop(&mut self, begin: Snapshot) {
        let end = self.start();
        assert_eq!(begin.cpu, end.cpu, "CPU migration during JIT invocation");
        self.totals.calls += 1;
        self.totals.tsc += end.tsc.wrapping_sub(begin.tsc);
        for (index, count) in self.totals.counts.iter_mut().enumerate() {
            *count += end.counts[index].wrapping_sub(begin.counts[index]);
        }
    }

    pub fn add_nested_calls(&mut self, count: u64) {
        self.totals.nested_calls += count;
    }

    pub fn reset(&mut self) {
        self.totals = Totals::default();
    }

    pub fn calls(&self) -> u64 {
        self.totals.calls
    }

    pub fn calibrate(&mut self) -> Value {
        let mut samples = Vec::new();
        for _ in 0..11 {
            self.reset();
            for _ in 0..1024 {
                let start = self.start();
                self.stop(start);
            }
            samples.push(self.totals);
        }
        samples.sort_unstable_by_key(|sample| sample.counts[0]);
        let sample = samples[samples.len() / 2];
        self.reset();
        json!({
            "calls": sample.calls,
            "cycles_per_call": sample.counts[0] as f64 / sample.calls as f64,
            "instructions_per_call": sample.counts[1] as f64 / sample.calls as f64,
            "ns_per_call": sample.tsc as f64 * 1e9 / self.tsc_hz / sample.calls as f64,
        })
    }

    pub fn report(&self) -> io::Result<Value> {
        let total = self.totals;
        assert!(total.calls != 0, "selected program did not execute");
        let mut values = [0u64; 8];
        let mut file = File::from(self.events[0].fd.try_clone()?);
        // SAFETY: every byte pattern is valid for u64; read the perf group ABI.
        let bytes = unsafe {
            std::slice::from_raw_parts_mut(values.as_mut_ptr().cast::<u8>(), size_of_val(&values))
        };
        file.read_exact(bytes)?;
        assert_eq!(values[0], EVENTS.len() as u64, "perf group size");
        let running = values[2] as f64 / values[1] as f64;
        assert!(
            running >= 0.999,
            "perf counters were multiplexed: {running}"
        );
        Ok(json!({
            "invocations": total.calls,
            "nested_invocations": total.nested_calls,
            "counts": {
                "cycles": total.counts[0],
                "instructions": total.counts[1],
                "branch_misses": total.counts[2],
                "frontend_empty_cycles": total.counts[3],
                "waiting_load_cycles": total.counts[4],
            },
            "tsc_ticks": total.tsc,
            "tsc_hz": self.tsc_hz,
            "ns_per_invocation": total.tsc as f64 * 1e9 / self.tsc_hz / total.calls as f64,
            "cycles_per_invocation": total.counts[0] as f64 / total.calls as f64,
            "instructions_per_invocation": total.counts[1] as f64 / total.calls as f64,
            "ipc": total.counts[1] as f64 / total.counts[0] as f64,
            "counter_running_fraction": running,
        }))
    }
}
