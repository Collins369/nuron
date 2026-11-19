//! OS thread-to-physical-core pinning via `core_affinity`.
//!
//! Flaw BF-09 mitigation: [`pin_current_thread`] first queries the set of
//! available cores. If the requested logical core index is in range it pins
//! directly; if out of range (e.g. a config written for a 12-core host run on
//! a 4-vCPU machine) it falls back gracefully to `requested % available.len()`
//! instead of panicking. If no cores are available (or pinning fails), it
//! returns [`PinningResult::Unavailable`] without panicking.

use std::sync::OnceLock;

use core_affinity::CoreId;

/// Process-initial snapshot of the host's available logical cores.
///
/// `core_affinity::get_core_ids()` inspects `sched_getaffinity(0)`, i.e. the
/// affinity mask of the *calling thread*. Once [`pin_current_thread`] narrows
/// that mask to a single core, any later query on the same thread would report
/// only one core. Caching the first observation keeps both the pinning decision
/// and [`available_core_count`] invariant to earlier pinning performed on the
/// same thread, so the topology (and therefore the fallback modulo) stays
/// deterministic.
static INITIAL_CORES: OnceLock<Option<Vec<CoreId>>> = OnceLock::new();

/// The process's initial available core list, captured on first use.
///
/// Returns `None` if the affinity mask could not be queried at process start.
fn initial_cores() -> Option<&'static [CoreId]> {
    INITIAL_CORES
        .get_or_init(core_affinity::get_core_ids)
        .as_deref()
}

/// Outcome of a thread-pinning attempt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PinningResult {
    /// Requested logical index was in range; pinned directly to `actual`
    /// physical core id (the `usize`).
    PinnedExact(usize),
    /// Requested index was out of range; mapped modulo the available count to
    /// `actual` physical core id.
    PinnedFallback {
        /// The out-of-range core id that was requested.
        requested: usize,
        /// The physical core id actually pinned.
        actual: usize,
    },
    /// No cores available or the pinning syscall failed.
    Unavailable,
}

/// Pin the calling thread to `requested_core_id`, gracefully degrading rather
/// than panicking when the host topology is smaller than the request.
pub fn pin_current_thread(requested_core_id: usize) -> PinningResult {
    let cores: &'static [CoreId] = match initial_cores() {
        Some(cores) => cores,
        None => return PinningResult::Unavailable,
    };

    if cores.is_empty() {
        return PinningResult::Unavailable;
    }

    let in_range = requested_core_id < cores.len();
    // Map the logical index into the available set, modulo the count when
    // out of range (BF-09).
    let index = if in_range {
        requested_core_id
    } else {
        requested_core_id % cores.len()
    };

    let core = cores[index];
    if !core_affinity::set_for_current(core) {
        return PinningResult::Unavailable;
    }

    if in_range {
        PinningResult::PinnedExact(core.id)
    } else {
        PinningResult::PinnedFallback {
            requested: requested_core_id,
            actual: core.id,
        }
    }
}

/// Number of logical cores available to this process, or `None` if the
/// affinity mask could not be queried.
pub fn available_core_count() -> Option<usize> {
    initial_cores().map(<[CoreId]>::len)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn low_core_id_pins_exact_or_unavailable_never_panics() {
        match pin_current_thread(0) {
            PinningResult::PinnedExact(_) | PinningResult::Unavailable => {}
            PinningResult::PinnedFallback { .. } => {
                // Only possible if the affinity set reports an empty list,
                // which is already handled as Unavailable above.
                panic!("core 0 should never require fallback");
            }
        }
    }

    #[test]
    fn high_core_id_falls_back_without_panicking() {
        // A core id far beyond any host (e.g. 12-core config on a smaller box)
        // must fall back gracefully, never panic, and report an in-range actual.
        match pin_current_thread(usize::MAX) {
            PinningResult::PinnedFallback { requested, actual } => {
                assert_eq!(requested, usize::MAX);
                if let Some(n) = available_core_count() {
                    assert!(actual < n, "fallback actual core must be in available set");
                }
            }
            PinningResult::Unavailable => {}
            PinningResult::PinnedExact(_) => {
                panic!("usize::MAX can never be an in-range core id");
            }
        }
    }

    #[test]
    fn fallback_is_deterministic_modulo() {
        if let Some(n) = available_core_count() {
            if n > 0 {
                // requested = n exactly => index 0 (modulo), i.e. PinnedFallback.
                match pin_current_thread(n) {
                    PinningResult::PinnedFallback { requested, actual } => {
                        assert_eq!(requested, n);
                        assert!(actual < n);
                    }
                    PinningResult::Unavailable => {}
                    PinningResult::PinnedExact(_) => {
                        panic!("requested == available count is out of range (0-based)");
                    }
                }
            }
        }
    }
}
