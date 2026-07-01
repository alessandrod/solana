use {
    std::{ffi::c_char, fmt, marker::PhantomData, os::raw::c_uint, ptr},
    thiserror::Error,
};

#[derive(Debug, Error)]
pub enum MallctlError {
    #[error("jemalloc mallctl {name} failed: {error}")]
    Mallctl {
        name: String,
        error: jemalloc_ctl::Error,
    },

    #[error("jemalloc mallctl {name} failed with errno code {code}")]
    Command { name: String, code: i32 },
}

const MALLCTL_ARENAS_ALL: usize = 4096;
// jemalloc's decay_ms_valid accepts positive decay times up to
// `NSTIME_SEC_MAX * 1000` ms, and nstime.h defines `NSTIME_SEC_MAX` as
// 18_446_744_072 seconds.
// sources:
// - https://github.com/jemalloc/jemalloc/blob/e13ca993e8ccb9ba9847cc330696e02839f328f7/include/jemalloc/internal/decay.h#L145-L149
// - https://github.com/jemalloc/jemalloc/blob/e13ca993e8ccb9ba9847cc330696e02839f328f7/include/jemalloc/internal/nstime.h#L5
const JEMALLOC_MAX_DECAY_MILLIS: u64 = 18_446_744_072 * 1_000;

#[derive(Debug, Clone, Copy, Default)]
pub struct Jemalloc;

impl Jemalloc {
    pub fn create_arena() -> Result<Arena, MallctlError> {
        read_raw("arenas.create").map(|id| Arena {
            id: ArenaId::from_raw(id),
        })
    }

    pub fn thread_arena() -> Result<ArenaId, MallctlError> {
        read_raw("thread.arena").map(ArenaId::from_raw)
    }

    pub fn tcache_enabled() -> Result<bool, MallctlError> {
        read_raw("thread.tcache.enabled")
    }

    pub fn disable_tcache() -> Result<(), MallctlError> {
        write_raw("thread.tcache.enabled", false)
    }

    pub fn advance_epoch() -> Result<(), MallctlError> {
        jemalloc_ctl::epoch::advance()
            .map(|_| ())
            .map_err(|error| MallctlError::Mallctl {
                name: "epoch".to_string(),
                error,
            })
    }

    pub fn stats() -> Result<Stats, MallctlError> {
        Ok(Stats {
            allocated: read_stats_ctl("stats.allocated", jemalloc_ctl::stats::allocated::read)?,
            active: read_stats_ctl("stats.active", jemalloc_ctl::stats::active::read)?,
            metadata: read_stats_ctl("stats.metadata", jemalloc_ctl::stats::metadata::read)?,
            resident: read_stats_ctl("stats.resident", jemalloc_ctl::stats::resident::read)?,
            mapped: read_stats_ctl("stats.mapped", jemalloc_ctl::stats::mapped::read)?,
            retained: read_stats_ctl("stats.retained", jemalloc_ctl::stats::retained::read)?,
        })
    }

    pub fn merged_arena_stats() -> Result<ArenaStats, MallctlError> {
        arena_stats(StatsArena::Merged)
    }

    pub fn page_size() -> Result<usize, MallctlError> {
        read_raw("arenas.page")
    }
}

fn bind_arena(arena: ArenaId) -> Result<ArenaId, MallctlError> {
    update_raw("thread.arena", arena.as_raw()).map(ArenaId::from_raw)
}

#[repr(transparent)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ArenaId(c_uint);

impl ArenaId {
    pub const fn from_raw(raw: c_uint) -> Self {
        Self(raw)
    }

    pub const fn as_raw(self) -> c_uint {
        self.0
    }
}

impl fmt::Display for ArenaId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Arena {
    id: ArenaId,
}

impl Arena {
    pub const fn id(self) -> ArenaId {
        self.id
    }

    /// Permanently bind the current thread to this arena.
    ///
    /// Dropping the returned binding does not restore the previous arena.
    pub fn bind(self) -> Result<ThreadArenaBinding, MallctlError> {
        bind_arena(self.id).map(|_| ThreadArenaBinding {
            disable_tcache_on_drop: false,
            _not_send_or_sync: PhantomData,
        })
    }

    /// Temporarily bind the current thread to this arena, restoring the previous arena on drop.
    pub fn enter(self) -> Result<ThreadArenaGuard, MallctlError> {
        bind_arena(self.id).map(|previous_arena| ThreadArenaGuard {
            previous_arena,
            _not_send_or_sync: PhantomData,
        })
    }

    pub fn set_dirty_decay(self, decay: Decay) -> Result<(), MallctlError> {
        write_raw(&self.mallctl_name("dirty_decay_ms"), decay.to_mallctl())
    }

    pub fn dirty_decay(self) -> Result<Decay, MallctlError> {
        read_raw(&self.mallctl_name("dirty_decay_ms")).map(Decay::from_mallctl)
    }

    pub fn set_muzzy_decay(self, decay: Decay) -> Result<(), MallctlError> {
        write_raw(&self.mallctl_name("muzzy_decay_ms"), decay.to_mallctl())
    }

    pub fn muzzy_decay(self) -> Result<Decay, MallctlError> {
        read_raw(&self.mallctl_name("muzzy_decay_ms")).map(Decay::from_mallctl)
    }

    pub fn set_oversize_threshold(self, bytes: usize) -> Result<(), MallctlError> {
        write_raw(&self.mallctl_name("oversize_threshold"), bytes)
    }

    pub fn oversize_threshold(self) -> Result<usize, MallctlError> {
        read_raw(&self.mallctl_name("oversize_threshold"))
    }

    pub fn set_retain_grow_limit(self, bytes: usize) -> Result<(), MallctlError> {
        write_raw(&self.mallctl_name("retain_grow_limit"), bytes)
    }

    pub fn retain_grow_limit(self) -> Result<usize, MallctlError> {
        read_raw(&self.mallctl_name("retain_grow_limit"))
    }

    pub fn decay(self) -> Result<(), MallctlError> {
        command_raw(&self.mallctl_name("decay"))
    }

    pub fn purge(self) -> Result<(), MallctlError> {
        command_raw(&self.mallctl_name("purge"))
    }

    pub fn stats(self) -> Result<ArenaStats, MallctlError> {
        arena_stats(StatsArena::Arena(self.id))
    }

    fn mallctl_name(self, name: &str) -> String {
        format!("arena.{}.{}", self.id.as_raw(), name)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JemallocArenaConfig {
    pub dirty_decay: Decay,
    pub muzzy_decay: Decay,
    pub oversize_threshold: usize,
    pub retain_grow_limit: usize,
}

#[derive(Debug, Error)]
pub enum JemallocArenaSetError {
    #[error("jemalloc arena set count must be positive")]
    Empty,

    #[error(transparent)]
    Mallctl(#[from] MallctlError),
}

#[derive(Debug)]
pub struct JemallocArenaSet {
    arenas: Vec<Arena>,
}

impl JemallocArenaSet {
    pub fn new(
        arena_count: usize,
        config: JemallocArenaConfig,
    ) -> Result<Self, JemallocArenaSetError> {
        if arena_count == 0 {
            return Err(JemallocArenaSetError::Empty);
        }

        let mut arenas = Vec::with_capacity(arena_count);
        for _ in 0..arena_count {
            let arena = Jemalloc::create_arena()?;
            arena.set_dirty_decay(config.dirty_decay)?;
            arena.set_muzzy_decay(config.muzzy_decay)?;
            arena.set_oversize_threshold(config.oversize_threshold)?;
            arena.set_retain_grow_limit(config.retain_grow_limit)?;
            arenas.push(arena);
        }

        Ok(Self { arenas })
    }

    pub fn len(&self) -> usize {
        self.arenas.len()
    }

    pub fn is_empty(&self) -> bool {
        self.arenas.is_empty()
    }

    pub fn get(&self, index: usize) -> Option<Arena> {
        self.arenas.get(index).copied()
    }

    pub fn iter(&self) -> impl ExactSizeIterator<Item = (usize, Arena)> + '_ {
        self.arenas.iter().copied().enumerate()
    }
}

/// A permanent jemalloc arena binding for this thread.
///
/// Dropping this binding does not restore the previous arena.
#[derive(Debug)]
pub struct ThreadArenaBinding {
    disable_tcache_on_drop: bool,
    _not_send_or_sync: PhantomData<*mut ()>,
}

impl ThreadArenaBinding {
    /// Disable the current thread's tcache when the binding is dropped.
    ///
    /// Jemalloc frees all the memory cached in an arena when the last thread bound to it exits.
    /// This function can be used to keep the memory cached if the arena is going to be reused.
    ///
    /// # Why
    ///
    /// When a thread exits, its tcache gets destroyed. `tcache_cleanup()` gets called from the TLS
    /// cleanup callback, and the code does[^source]:
    ///
    /// ```c
    /// if arena_nthreads_get(arena, false) == 0 && !background_thread_enabled() {
    ///     arena_decay(..., all=true)
    /// }
    /// ```
    ///
    /// So when the last thread bound to the arena exits[^exit], that `all=true` releases all the
    /// dirty memory, which is not ideal if the arena is going to be reused.
    ///
    /// If this function is called, once the guard is dropped `thread.tcache.enabled` is _manually_
    /// set to false _before_ the thread terminates. At that point `tcache_cleanup()` is still
    /// called, but since it's not called from the TLS destruction path, the
    /// `arena_nthreads_get(...) == 0` check is skipped. Then finally when the thread _does_ exit
    /// after dropping the guard, its tcache is already disabled, `tcache_cleanup()` is not called
    /// again and the arena stays allocated.
    ///
    /// [^source]: https://github.com/jemalloc/jemalloc/blob/81034ce1f1373e37dc865038e1bc8eeecf559ce8/src/tcache.c#L1250-L1254
    #[must_use = "keep the returned binding alive until the tcache should be disabled"]
    pub const fn disable_tcache_on_drop(mut self) -> Self {
        self.disable_tcache_on_drop = true;
        self
    }
}

impl Drop for ThreadArenaBinding {
    fn drop(&mut self) {
        if self.disable_tcache_on_drop {
            let _ = Jemalloc::disable_tcache();
        }
    }
}

/// A temporary jemalloc arena binding that restores the previous arena on drop.
#[must_use = "dropping ThreadArenaGuard restores the previous jemalloc arena"]
#[derive(Debug)]
pub struct ThreadArenaGuard {
    previous_arena: ArenaId,
    _not_send_or_sync: PhantomData<*mut ()>,
}

impl ThreadArenaGuard {
    pub const fn previous_arena(&self) -> ArenaId {
        self.previous_arena
    }
}

impl Drop for ThreadArenaGuard {
    fn drop(&mut self) {
        let _ = bind_arena(self.previous_arena);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decay {
    Never,
    Immediate,
    Millis(u64),
}

impl Decay {
    pub fn to_mallctl(self) -> isize {
        match self {
            Self::Never => -1,
            Self::Immediate => 0,
            Self::Millis(millis) => millis.min(JEMALLOC_MAX_DECAY_MILLIS) as isize,
        }
    }

    fn from_mallctl(millis: isize) -> Self {
        match millis {
            millis if millis < 0 => Self::Never,
            0 => Self::Immediate,
            millis => Self::Millis(millis as u64),
        }
    }
}

impl fmt::Display for Decay {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Never => formatter.write_str("never"),
            Self::Immediate => formatter.write_str("immediate"),
            Self::Millis(millis) => write!(formatter, "{millis} ms"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stats {
    pub allocated: usize,
    pub active: usize,
    pub metadata: usize,
    pub resident: usize,
    pub mapped: usize,
    pub retained: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ArenaStats {
    pub mapped: usize,
    pub retained: usize,
    pub active: usize,
    pub dirty: usize,
    pub muzzy: usize,
    pub active_pages: usize,
    pub dirty_pages: usize,
    pub muzzy_pages: usize,
    pub dirty_decay: Decay,
    pub muzzy_decay: Decay,
    pub dirty_purges: PurgeStats,
    pub muzzy_purges: PurgeStats,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PurgeStats {
    pub sweeps: u64,
    pub madvise: u64,
    pub purged_pages: u64,
}

#[derive(Debug, Clone, Copy)]
enum StatsArena {
    Merged,
    Arena(ArenaId),
}

impl StatsArena {
    fn stat_name(self, stat_name: &str) -> String {
        match self {
            Self::Merged => format!("stats.arenas.{MALLCTL_ARENAS_ALL}.{stat_name}"),
            Self::Arena(arena_id) => format!("stats.arenas.{}.{stat_name}", arena_id.as_raw()),
        }
    }

    fn dirty_decay_name(self) -> String {
        self.decay_name("dirty_decay_ms")
    }

    fn muzzy_decay_name(self) -> String {
        self.decay_name("muzzy_decay_ms")
    }

    fn decay_name(self, decay_name: &str) -> String {
        match self {
            Self::Merged => format!("arenas.{decay_name}"),
            Self::Arena(arena_id) => format!("arena.{}.{decay_name}", arena_id.as_raw()),
        }
    }
}

fn arena_stats(arena: StatsArena) -> Result<ArenaStats, MallctlError> {
    let page_size = Jemalloc::page_size()?;
    let active_pages: usize = read_arena_stat(arena, "pactive")?;
    let dirty_pages: usize = read_arena_stat(arena, "pdirty")?;
    let muzzy_pages: usize = read_arena_stat(arena, "pmuzzy")?;

    Ok(ArenaStats {
        mapped: read_arena_stat(arena, "mapped")?,
        retained: read_arena_stat(arena, "retained")?,
        active: active_pages.saturating_mul(page_size),
        dirty: dirty_pages.saturating_mul(page_size),
        muzzy: muzzy_pages.saturating_mul(page_size),
        active_pages,
        dirty_pages,
        muzzy_pages,
        dirty_decay: Decay::from_mallctl(read_raw(&arena.dirty_decay_name())?),
        muzzy_decay: Decay::from_mallctl(read_raw(&arena.muzzy_decay_name())?),
        dirty_purges: PurgeStats {
            sweeps: read_arena_stat(arena, "dirty_npurge")?,
            madvise: read_arena_stat(arena, "dirty_nmadvise")?,
            purged_pages: read_arena_stat(arena, "dirty_purged")?,
        },
        muzzy_purges: PurgeStats {
            sweeps: read_arena_stat(arena, "muzzy_npurge")?,
            madvise: read_arena_stat(arena, "muzzy_nmadvise")?,
            purged_pages: read_arena_stat(arena, "muzzy_purged")?,
        },
    })
}

fn read_arena_stat<T: Copy>(arena: StatsArena, stat_name: &str) -> Result<T, MallctlError> {
    read_raw(&arena.stat_name(stat_name))
}

fn read_stats_ctl<T>(
    name: &str,
    read: impl FnOnce() -> std::result::Result<T, jemalloc_ctl::Error>,
) -> Result<T, MallctlError> {
    read().map_err(|error| MallctlError::Mallctl {
        name: name.to_string(),
        error,
    })
}

fn read_raw<T: Copy>(name: &str) -> Result<T, MallctlError> {
    let mallctl_name = mallctl_name(name);

    // SAFETY: callers choose T according to jemalloc's documented mallctl type for `name`.
    unsafe { jemalloc_ctl::raw::read::<T>(&mallctl_name) }.map_err(|error| MallctlError::Mallctl {
        name: name.to_string(),
        error,
    })
}

fn write_raw<T: Copy>(name: &str, value: T) -> Result<(), MallctlError> {
    let mallctl_name = mallctl_name(name);

    // SAFETY: callers choose T according to jemalloc's documented mallctl type for `name`.
    unsafe { jemalloc_ctl::raw::write::<T>(&mallctl_name, value) }.map_err(|error| {
        MallctlError::Mallctl {
            name: name.to_string(),
            error,
        }
    })
}

fn update_raw<T: Copy>(name: &str, value: T) -> Result<T, MallctlError> {
    let mallctl_name = mallctl_name(name);

    // SAFETY: callers choose T according to jemalloc's documented mallctl type for `name`.
    unsafe { jemalloc_ctl::raw::update::<T>(&mallctl_name, value) }.map_err(|error| {
        MallctlError::Mallctl {
            name: name.to_string(),
            error,
        }
    })
}

fn command_raw(name: &str) -> Result<(), MallctlError> {
    let mallctl_name = mallctl_name(name);
    // SAFETY: `mallctl_name` is nul-terminated, and this command form does not read or write
    // any old or new values.
    let ret = unsafe {
        jemalloc_sys::mallctl(
            mallctl_name.as_ptr().cast::<c_char>(),
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            0,
        )
    };

    if ret == 0 {
        Ok(())
    } else {
        Err(MallctlError::Command {
            name: name.to_string(),
            code: ret,
        })
    }
}

fn mallctl_name(name: &str) -> Vec<u8> {
    let capacity = name.len().saturating_add(1);
    let mut mallctl_name = Vec::with_capacity(capacity);
    mallctl_name.extend_from_slice(name.as_bytes());
    mallctl_name.push(0);
    mallctl_name
}

#[cfg(test)]
#[global_allocator]
static GLOBAL: jemallocator::Jemalloc = jemallocator::Jemalloc;

#[cfg(test)]
mod tests {
    use crate::jemalloc::{
        Decay, JEMALLOC_MAX_DECAY_MILLIS, Jemalloc, JemallocArenaConfig, JemallocArenaSet,
        JemallocArenaSetError,
    };

    #[test]
    fn test_decay_to_mallctl() {
        assert_eq!(Decay::Never.to_mallctl(), -1);
        assert_eq!(Decay::Immediate.to_mallctl(), 0);
        assert_eq!(Decay::Millis(1).to_mallctl(), 1);
        assert_eq!(
            Decay::Millis(u64::MAX).to_mallctl(),
            JEMALLOC_MAX_DECAY_MILLIS as isize
        );
    }

    #[test]
    fn test_decay_from_mallctl() {
        assert_eq!(Decay::from_mallctl(-2), Decay::Never);
        assert_eq!(Decay::from_mallctl(-1), Decay::Never);
        assert_eq!(Decay::from_mallctl(0), Decay::Immediate);
        assert_eq!(Decay::from_mallctl(1), Decay::Millis(1));
    }

    #[test]
    fn test_arena_set_rejects_empty_count() {
        let result = JemallocArenaSet::new(
            0,
            JemallocArenaConfig {
                dirty_decay: Decay::Never,
                muzzy_decay: Decay::Never,
                oversize_threshold: 1,
                retain_grow_limit: 1,
            },
        );

        assert!(matches!(result, Err(JemallocArenaSetError::Empty)));
    }

    #[test]
    fn test_arena_set_creates_configured_arenas() {
        let config = JemallocArenaConfig {
            dirty_decay: Decay::Never,
            muzzy_decay: Decay::Immediate,
            oversize_threshold: 1024 * 1024,
            retain_grow_limit: 2 * 1024 * 1024,
        };

        let arenas = JemallocArenaSet::new(2, config).unwrap();

        assert_eq!(arenas.len(), 2);
        assert!(!arenas.is_empty());
        for (index, arena) in arenas.iter() {
            assert_eq!(arenas.get(index), Some(arena));
            assert_eq!(arena.dirty_decay().unwrap(), config.dirty_decay);
            assert_eq!(arena.muzzy_decay().unwrap(), config.muzzy_decay);
            assert_eq!(
                arena.oversize_threshold().unwrap(),
                config.oversize_threshold
            );
            assert_eq!(arena.retain_grow_limit().unwrap(), config.retain_grow_limit);
        }
        assert_eq!(arenas.get(2), None);
    }

    #[test]
    fn test_enter_arena() {
        let arena = Jemalloc::create_arena().unwrap();
        let original_arena = Jemalloc::thread_arena().unwrap();

        {
            let guard = arena.enter().unwrap();
            assert_eq!(guard.previous_arena(), original_arena);
            assert_eq!(Jemalloc::thread_arena().unwrap(), arena.id());
        }

        assert_eq!(Jemalloc::thread_arena().unwrap(), original_arena);
    }

    #[test]
    fn test_bind_arena() {
        let arena = Jemalloc::create_arena().unwrap();

        std::thread::spawn(move || {
            let binding = arena.bind().unwrap();
            assert_eq!(Jemalloc::thread_arena().unwrap(), arena.id());

            drop(binding);

            assert_eq!(Jemalloc::thread_arena().unwrap(), arena.id());
        })
        .join()
        .unwrap();
    }

    #[test]
    fn test_disable_tcache_on_drop() {
        let arena = Jemalloc::create_arena().unwrap();

        std::thread::spawn(move || {
            let binding = arena.bind().unwrap().disable_tcache_on_drop();
            assert_eq!(Jemalloc::thread_arena().unwrap(), arena.id());

            drop(binding);

            assert_eq!(Jemalloc::thread_arena().unwrap(), arena.id());
            assert!(!Jemalloc::tcache_enabled().unwrap());
        })
        .join()
        .unwrap();
    }

    #[test]
    fn test_disable_tcache_on_drop_avoids_thread_exit_purge() {
        const DIRTY_BYTES: usize = 8 * 1024 * 1024;

        let arena = Jemalloc::create_arena().unwrap();
        arena.set_dirty_decay(Decay::Never).unwrap();
        arena.set_muzzy_decay(Decay::Never).unwrap();

        let stats_before_thread_exit = std::thread::spawn(move || {
            let _arena_binding = arena.bind().unwrap().disable_tcache_on_drop();

            let allocation = vec![0u8; DIRTY_BYTES];
            assert_eq!(allocation.len(), DIRTY_BYTES);
            drop(allocation);

            Jemalloc::advance_epoch().unwrap();
            let stats = arena.stats().unwrap();
            assert!(
                stats.dirty_pages > 0,
                "test requires dirty pages before thread exit"
            );

            stats
        })
        .join()
        .unwrap();

        Jemalloc::advance_epoch().unwrap();
        let stats_after_thread_exit = arena.stats().unwrap();

        assert_eq!(
            stats_after_thread_exit.dirty_purges,
            stats_before_thread_exit.dirty_purges
        );
        assert_eq!(
            stats_after_thread_exit.muzzy_purges,
            stats_before_thread_exit.muzzy_purges
        );
    }
}
