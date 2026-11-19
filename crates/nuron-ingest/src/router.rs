//! `fxhash` mint-based sharded channel dispatcher (Slice 2.3).
//!
//! [`ShardRouter`] deterministically routes mint-keyed [`ShardedEvent`]s to one
//! of `num_workers` bounded crossbeam channels using
//! `fxhash::hash32(&mint) % num_workers` (mitigates flaw BF-08). Sends are
//! non-blocking (`try_send`), so a slow worker can never stall the gRPC
//! ingestion thread; a full channel simply drops the event and increments a
//! counter. The router also:
//!
//! * maintains a **bounded, sharded** `bonding_curve -> (mint, creator)` registry
//!   so standalone 49/81-byte curve account updates (which lack the mint in
//!   their raw data, per BF-04) can resolve their mint once registered via a
//!   `Create`/`Buy`/`Sell` instruction, and can carry the creator even when the
//!   81-byte account update arrives before the mint mapping (BF-04 / F-02);
//! * detects `creator_sold` when a sell's trader equals the registered creator;
//! * updates the [`GlobalChainClock`] monotonically on slot/blockhash updates;
//! * records a full-path `LatencyStage::Ingest` sample (including registry
//!   lookup/registration time) into the [`TelemetryRingBuffer`] (F-05).

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Instant;

use nuron_core::arc_swap::{ArcSwap, ArcSwapOption};
use crossbeam_channel::{Receiver, Sender, TrySendError};
use fxhash;
use nuron_core::clock::GlobalChainClock;
use nuron_core::telemetry::{LatencyEvent, LatencyStage, TelemetryRingBuffer};
use nuron_core::MintPubkey;

use crate::filters::SPL_TOKEN_PROGRAM_ID;

/// Default registry capacity, matching `config/nuron.toml` `max_token_capacity`.
const DEFAULT_REGISTRY_CAPACITY: usize = 131_072;

/// Deterministically map a mint pubkey to a worker shard index.
///
/// Uses `fxhash::hash32(&mint) % num_workers`. When `num_workers == 0` this
/// returns `0` (a graceful guard; [`ShardRouter::new`] enforces
/// `num_workers > 0` at construction).
#[inline]
pub fn shard_for_mint(mint: &MintPubkey, num_workers: usize) -> usize {
    if num_workers == 0 {
        return 0;
    }
    fxhash::hash32(mint) as usize % num_workers
}

/// A mint-keyed event dispatched to a worker shard. `Copy` / stack-allocated.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShardedEvent {
    /// A new curve was created/initialized.
    CurveInitialized {
        mint: MintPubkey,
        bonding_curve: [u8; 32],
        creator: [u8; 32],
        /// The SPL Token / Token-2022 program id (MT-02).
        token_program: [u8; 32],
        /// Mayhem-mode flag (from `create_v2` args) (MT-02).
        is_mayhem_mode: bool,
        slot: u64,
        ingest_ts_ns: u64,
    },
    /// A trade (buy or sell) was observed.
    CurveTrade {
        mint: MintPubkey,
        slot: u64,
        trader: [u8; 32],
        is_buy: bool,
        sol_amount: u64,
        token_amount: u64,
        virtual_sol_reserves: u64,
        virtual_token_reserves: u64,
        real_token_reserves: u64,
        creator_sold: bool,
        /// The curve creator, when known (F-01 / CC-09).
        creator: Option<[u8; 32]>,
        ingest_ts_ns: u64,
    },
    /// A standalone bonding-curve account update.
    CurveAccountUpdate {
        mint: MintPubkey,
        bonding_curve: [u8; 32],
        slot: u64,
        virtual_sol_reserves: u64,
        virtual_token_reserves: u64,
        real_token_reserves: u64,
        complete: bool,
        /// Mayhem-mode flag from bonding-curve byte `81` when present (MT-02).
        is_mayhem_mode: Option<bool>,
        /// Whether the curve is paired to a non-SOL quote (`quote_mint != 0`)
        /// (MT-02).
        is_non_sol_quote: bool,
        /// The curve creator, when known (F-01 / CC-09).
        creator: Option<[u8; 32]>,
        ingest_ts_ns: u64,
    },
    /// A wallet ATA balance update.
    WalletAtaUpdate {
        mint: MintPubkey,
        token_balance: u64,
        slot: u64,
        ingest_ts_ns: u64,
    },
}

impl ShardedEvent {
    /// The mint pubkey this event is routed by.
    #[inline]
    pub fn mint(&self) -> &MintPubkey {
        match self {
            ShardedEvent::CurveInitialized { mint, .. }
            | ShardedEvent::CurveTrade { mint, .. }
            | ShardedEvent::CurveAccountUpdate { mint, .. }
            | ShardedEvent::WalletAtaUpdate { mint, .. } => mint,
        }
    }

    /// The slot this event was observed at.
    #[inline]
    pub fn slot(&self) -> u64 {
        match self {
            ShardedEvent::CurveInitialized { slot, .. }
            | ShardedEvent::CurveTrade { slot, .. }
            | ShardedEvent::CurveAccountUpdate { slot, .. }
            | ShardedEvent::WalletAtaUpdate { slot, .. } => *slot,
        }
    }

    /// The ingestion timestamp (nanoseconds) attached to this event.
    #[inline]
    pub fn ingest_ts_ns(&self) -> u64 {
        match self {
            ShardedEvent::CurveInitialized { ingest_ts_ns, .. }
            | ShardedEvent::CurveTrade { ingest_ts_ns, .. }
            | ShardedEvent::CurveAccountUpdate { ingest_ts_ns, .. }
            | ShardedEvent::WalletAtaUpdate { ingest_ts_ns, .. } => *ingest_ts_ns,
        }
    }
}

/// The outcome of a routing attempt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RouteOutcome {
    /// The event was enqueued on its shard channel.
    Routed,
    /// The shard channel was full; the event was dropped (non-blocking).
    DroppedFull,
    /// The shard receiver was disconnected.
    Disconnected,
    /// A bonding-curve account update could not be resolved to a mint.
    Unmapped,
}

/// A `bonding_curve -> (mint, creator)` registry entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CurveRecord {
    /// The token mint pubkey associated with the bonding curve.
    pub mint: MintPubkey,
    /// The curve creator, if known.
    pub creator: Option<[u8; 32]>,
    /// The SPL Token / Token-2022 program id (default `SPL_TOKEN_PROGRAM_ID`)
    /// (MT-02).
    pub token_program: [u8; 32],
    /// Mayhem-mode flag (default `false`) (MT-02).
    pub is_mayhem_mode: bool,
    /// Whether the curve is paired to a non-SOL quote (default `false`) (MT-02).
    pub is_non_sol_quote: bool,
    /// The highest slot at which this curve was observed (for TTL eviction).
    pub last_seen_slot: u64,
}

/// One open-addressed registry cell: a live curve or a tombstone.
///
/// Tombstones preserve probe chains after an eviction, so a lock-free lookup
/// never stops early and never has to scan the whole table. Every cell is an
/// [`ArcSwapOption`]; readers are wait-free and writers use read-copy-update.
#[derive(Clone, Copy, Debug)]
struct CurveCell {
    bonding_curve: [u8; 32],
    record: CurveRecord,
    tombstone: bool,
}

impl CurveCell {
    fn new(bonding_curve: [u8; 32], record: CurveRecord) -> Self {
        Self { bonding_curve, record, tombstone: false }
    }

    fn tombstone() -> Self {
        Self {
            bonding_curve: [0u8; 32],
            record: CurveRecord {
                mint: [0u8; 32],
                creator: None,
                token_program: SPL_TOKEN_PROGRAM_ID,
                is_mayhem_mode: false,
                is_non_sol_quote: false,
                last_seen_slot: 0,
            },
            tombstone: true,
        }
    }
}

/// One `mint -> (creator, last_seen_slot)` secondary-index cell.
#[derive(Clone, Copy, Debug)]
struct CreatorCell {
    mint: MintPubkey,
    creator: [u8; 32],
    last_seen_slot: u64,
    tombstone: bool,
}

impl CreatorCell {
    fn tombstone(mint: MintPubkey) -> Self {
        Self { mint, creator: [0u8; 32], last_seen_slot: 0, tombstone: true }
    }
}

/// One parked creator awaiting its `bonding_curve -> mint` mapping (F-02).
#[derive(Clone, Copy, Debug)]
struct PendingCell {
    bonding_curve: [u8; 32],
    creator: [u8; 32],
}

/// A queued capacity-eviction candidate. `seq` detects ring wraparound.
#[derive(Clone, Copy, Debug)]
struct EvictEntry {
    seq: u64,
    key: [u8; 32],
    last_seen_slot: u64,
}

/// Bound on the lock-free pending-creator table (always strictly bounded).
const PENDING_CREATORS_CAPACITY: usize = 16_384;

/// The atomically swappable registry layout (open-addressed tables + bounds).
struct RegistryLayout {
    capacity: usize,
    by_curve: Vec<ArcSwapOption<CurveCell>>,
    creator_by_mint: Vec<ArcSwapOption<CreatorCell>>,
    pending: Vec<ArcSwapOption<PendingCell>>,
    evict_ring: Vec<ArcSwapOption<EvictEntry>>,
}

impl RegistryLayout {
    fn new(capacity: usize) -> Self {
        let capacity = capacity.max(1);
        // Keep the open-addressed tables at <= 50% load so probes stay O(1).
        let table_len = capacity.saturating_mul(2);
        let pending_capacity = capacity.clamp(1, PENDING_CREATORS_CAPACITY);
        Self {
            capacity,
            by_curve: (0..table_len).map(|_| ArcSwapOption::const_empty()).collect(),
            creator_by_mint: (0..table_len).map(|_| ArcSwapOption::const_empty()).collect(),
            pending: (0..pending_capacity).map(|_| ArcSwapOption::const_empty()).collect(),
            evict_ring: (0..capacity).map(|_| ArcSwapOption::const_empty()).collect(),
        }
    }
}

/// Deterministic open-addressing start index for a 32-byte registry key.
#[inline]
fn table_index(key: &[u8; 32], len: usize) -> usize {
    (fxhash::hash64(key) as usize) % len.max(1)
}

/// The result of a single open-addressed upsert probe.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Upsert {
    Inserted,
    Updated,
    Tombstone,
    Occupied,
    Full,
}

/// Insert a curve cell directly into a table (setup / migration only).
fn insert_curve_direct(table: &[ArcSwapOption<CurveCell>], cell: CurveCell) -> bool {
    let n = table.len();
    if n == 0 {
        return false;
    }
    let start = table_index(&cell.bonding_curve, n);
    let mut first_tombstone = None;
    for probe in 0..n {
        let idx = (start + probe) % n;
        match table[idx].load_full() {
            Some(existing) if existing.tombstone => {
                first_tombstone.get_or_insert(idx);
            }
            Some(_) => {}
            None => {
                let idx = first_tombstone.unwrap_or(idx);
                table[idx].store(Some(Arc::new(cell)));
                return true;
            }
        }
    }
    if let Some(idx) = first_tombstone {
        table[idx].store(Some(Arc::new(cell)));
        return true;
    }
    false
}

/// Insert a creator cell directly into its table (setup / migration only).
fn insert_creator_direct(
    table: &[ArcSwapOption<CreatorCell>],
    mint: MintPubkey,
    creator: [u8; 32],
    slot: u64,
) -> bool {
    let n = table.len();
    if n == 0 {
        return false;
    }
    let start = table_index(&mint, n);
    let mut first_tombstone = None;
    for probe in 0..n {
        let idx = (start + probe) % n;
        match table[idx].load_full() {
            Some(existing) if existing.tombstone => {
                first_tombstone.get_or_insert(idx);
            }
            Some(existing) if existing.mint == mint => {
                let cell = CreatorCell { mint, creator, last_seen_slot: existing.last_seen_slot.max(slot), tombstone: false };
                table[idx].store(Some(Arc::new(cell)));
                return true;
            }
            Some(_) => {}
            None => {
                let idx = first_tombstone.unwrap_or(idx);
                let cell = CreatorCell { mint, creator, last_seen_slot: slot, tombstone: false };
                table[idx].store(Some(Arc::new(cell)));
                return true;
            }
        }
    }
    false
}

/// Look up a curve record (wait-free: no lock, no allocation besides the load).
fn lookup_curve(table: &[ArcSwapOption<CurveCell>], key: &[u8; 32]) -> Option<CurveRecord> {
    let n = table.len();
    if n == 0 {
        return None;
    }
    let start = table_index(key, n);
    for probe in 0..n {
        let idx = (start + probe) % n;
        let cell = table[idx].load_full()?;
        if !cell.tombstone && cell.bonding_curve == *key {
            return Some(cell.record);
        }
    }
    None
}

/// Look up the creator registered for a mint (wait-free).
fn lookup_creator(table: &[ArcSwapOption<CreatorCell>], mint: &MintPubkey) -> Option<[u8; 32]> {
    let n = table.len();
    if n == 0 {
        return None;
    }
    let start = table_index(mint, n);
    for probe in 0..n {
        let idx = (start + probe) % n;
        let cell = table[idx].load_full()?;
        if !cell.tombstone && cell.mint == *mint {
            return Some(cell.creator);
        }
    }
    None
}

/// A parked creator for a curve whose mint is not yet known.
fn lookup_pending(table: &[ArcSwapOption<PendingCell>], bonding_curve: &[u8; 32]) -> Option<[u8; 32]> {
    let n = table.len();
    if n == 0 {
        return None;
    }
    let start = table_index(bonding_curve, n);
    for probe in 0..n {
        let idx = (start + probe) % n;
        let cell = table[idx].load_full()?;
        if cell.bonding_curve == *bonding_curve {
            return Some(cell.creator);
        }
    }
    None
}

/// Park (or overwrite) a pending creator; the table is strictly bounded.
fn insert_pending(table: &[ArcSwapOption<PendingCell>], bonding_curve: [u8; 32], creator: [u8; 32]) {
    let n = table.len();
    if n == 0 {
        return;
    }
    let start = table_index(&bonding_curve, n);
    let cell = PendingCell { bonding_curve, creator };
    for probe in 0..n {
        let idx = (start + probe) % n;
        match table[idx].load_full() {
            Some(existing) if existing.bonding_curve == bonding_curve => {
                table[idx].store(Some(Arc::new(cell)));
                return;
            }
            Some(_) => {}
            None => {
                table[idx].store(Some(Arc::new(cell)));
                return;
            }
        }
    }
    // Bounded: overwrite the entry at the hash index rather than growing.
    table[start].store(Some(Arc::new(cell)));
}

/// Update the last-seen slot of a curve (wait-free read, lock-free RCU write).
fn touch_curve(table: &[ArcSwapOption<CurveCell>], key: &[u8; 32], slot: u64) {
    let n = table.len();
    if n == 0 {
        return;
    }
    let start = table_index(key, n);
    for probe in 0..n {
        let idx = (start + probe) % n;
        let mut done = false;
        table[idx].rcu(|current| match current {
            Some(cell) if !cell.tombstone && cell.bonding_curve == *key => {
                done = true;
                if slot > cell.record.last_seen_slot {
                    let mut record = cell.record;
                    record.last_seen_slot = slot;
                    Some(Arc::new(CurveCell::new(*key, record)))
                } else {
                    current.clone()
                }
            }
            Some(_) => current.clone(),
            None => {
                done = true;
                current.clone()
            }
        });
        if done {
            return;
        }
    }
}

/// Set/refresh a curve's creator, returning its mint when already mapped.
fn touch_curve_creator(
    table: &[ArcSwapOption<CurveCell>],
    key: &[u8; 32],
    creator: [u8; 32],
    slot: u64,
) -> Option<MintPubkey> {
    let n = table.len();
    if n == 0 {
        return None;
    }
    let start = table_index(key, n);
    for probe in 0..n {
        let idx = (start + probe) % n;
        let mut found = None;
        let mut done = false;
        table[idx].rcu(|current| match current {
            Some(cell) if !cell.tombstone && cell.bonding_curve == *key => {
                done = true;
                found = Some(cell.record.mint);
                let mut record = cell.record;
                record.creator = Some(creator);
                record.last_seen_slot = record.last_seen_slot.max(slot);
                Some(Arc::new(CurveCell::new(*key, record)))
            }
            Some(_) => current.clone(),
            None => {
                done = true;
                current.clone()
            }
        });
        if done {
            return found;
        }
    }
    None
}

/// Update a mint's creator-index activity slot (N-02).
fn refresh_creator(table: &[ArcSwapOption<CreatorCell>], mint: &MintPubkey, slot: u64) {
    let n = table.len();
    if n == 0 {
        return;
    }
    let start = table_index(mint, n);
    for probe in 0..n {
        let idx = (start + probe) % n;
        let mut done = false;
        table[idx].rcu(|current| match current {
            Some(cell) if !cell.tombstone && cell.mint == *mint => {
                done = true;
                if slot > cell.last_seen_slot {
                    Some(Arc::new(CreatorCell { last_seen_slot: slot, ..**cell }))
                } else {
                    current.clone()
                }
            }
            Some(_) => current.clone(),
            None => {
                done = true;
                current.clone()
            }
        });
        if done {
            return;
        }
    }
}

/// Open-addressed upsert of a curve record (insert or refresh in place).
fn upsert_curve(
    table: &[ArcSwapOption<CurveCell>],
    bonding_curve: [u8; 32],
    mint: MintPubkey,
    effective: Option<[u8; 32]>,
    meta: Option<([u8; 32], bool, bool)>,
    slot: u64,
) -> Upsert {
    let n = table.len();
    if n == 0 {
        return Upsert::Full;
    }
    let start = table_index(&bonding_curve, n);
    let new_cell = CurveCell::new(
        bonding_curve,
        CurveRecord {
            mint,
            creator: effective,
            token_program: SPL_TOKEN_PROGRAM_ID,
            is_mayhem_mode: false,
            is_non_sol_quote: false,
            last_seen_slot: slot,
        },
    );
    let mut first_tombstone = None;
    for probe in 0..n {
        let idx = (start + probe) % n;
        let mut state = Upsert::Occupied;
        table[idx].rcu(|current| match current {
            Some(cell) if !cell.tombstone && cell.bonding_curve == bonding_curve => {
                let mut record = cell.record;
                record.mint = mint;
                record.creator = effective;
                // MT-02: authoritative Create metadata overwrites; a Buy/Sell
                // (`meta == None`) preserves the previously stored values.
                if let Some((token_program, is_mayhem_mode, is_non_sol_quote)) = meta {
                    record.token_program = token_program;
                    record.is_mayhem_mode = is_mayhem_mode;
                    record.is_non_sol_quote = is_non_sol_quote;
                }
                record.last_seen_slot = record.last_seen_slot.max(slot);
                state = Upsert::Updated;
                Some(Arc::new(CurveCell::new(bonding_curve, record)))
            }
            Some(cell) if cell.tombstone => {
                state = Upsert::Tombstone;
                current.clone()
            }
            Some(_) => {
                state = Upsert::Occupied;
                current.clone()
            }
            None => {
                state = Upsert::Inserted;
                Some(Arc::new(new_cell))
            }
        });
        match state {
            Upsert::Inserted | Upsert::Updated => return state,
            Upsert::Tombstone => {
                first_tombstone.get_or_insert(idx);
            }
            _ => {}
        }
    }
    let Some(idx) = first_tombstone else {
        return Upsert::Full;
    };
    let mut state = Upsert::Occupied;
    table[idx].rcu(|current| match current {
        Some(cell) if cell.tombstone => {
            state = Upsert::Inserted;
            Some(Arc::new(new_cell))
        }
        None => {
            state = Upsert::Inserted;
            Some(Arc::new(new_cell))
        }
        Some(cell) if !cell.tombstone && cell.bonding_curve == bonding_curve => {
            let mut record = cell.record;
            record.mint = mint;
            record.creator = effective;
            if let Some((token_program, is_mayhem_mode, is_non_sol_quote)) = meta {
                record.token_program = token_program;
                record.is_mayhem_mode = is_mayhem_mode;
                record.is_non_sol_quote = is_non_sol_quote;
            }
            record.last_seen_slot = record.last_seen_slot.max(slot);
            state = Upsert::Updated;
            Some(Arc::new(CurveCell::new(bonding_curve, record)))
        }
        Some(_) => {
            state = Upsert::Occupied;
            current.clone()
        }
    });
    match state {
        Upsert::Inserted | Upsert::Updated => state,
        _ => Upsert::Full,
    }
}

/// Open-addressed upsert of the `mint -> creator` secondary index.
fn upsert_creator(table: &[ArcSwapOption<CreatorCell>], mint: MintPubkey, creator: [u8; 32], slot: u64) {
    let n = table.len();
    if n == 0 {
        return;
    }
    let start = table_index(&mint, n);
    for probe in 0..n {
        let idx = (start + probe) % n;
        let mut done = false;
        table[idx].rcu(|current| match current {
            Some(cell) if !cell.tombstone && cell.mint == mint => {
                done = true;
                Some(Arc::new(CreatorCell {
                    mint,
                    creator,
                    last_seen_slot: cell.last_seen_slot.max(slot),
                    tombstone: false,
                }))
            }
            Some(cell) if cell.tombstone => {
                done = true;
                Some(Arc::new(CreatorCell { mint, creator, last_seen_slot: slot, tombstone: false }))
            }
            Some(_) => current.clone(),
            None => {
                done = true;
                Some(Arc::new(CreatorCell { mint, creator, last_seen_slot: slot, tombstone: false }))
            }
        });
        if done {
            return;
        }
    }
}

/// Remove a curve (leaving a tombstone) when it is at most `max_last_seen`.
fn remove_curve(
    table: &[ArcSwapOption<CurveCell>],
    key: &[u8; 32],
    max_last_seen: Option<u64>,
) -> Option<CurveRecord> {
    let n = table.len();
    if n == 0 {
        return None;
    }
    let start = table_index(key, n);
    for probe in 0..n {
        let idx = (start + probe) % n;
        let mut removed = None;
        let mut stop = false;
        table[idx].rcu(|current| match current {
            Some(cell) if !cell.tombstone && cell.bonding_curve == *key => {
                stop = true;
                if max_last_seen.is_none_or(|m| cell.record.last_seen_slot <= m) {
                    removed = Some(cell.record);
                    Some(Arc::new(CurveCell::tombstone()))
                } else {
                    current.clone()
                }
            }
            Some(_) => current.clone(),
            None => {
                stop = true;
                current.clone()
            }
        });
        if removed.is_some() {
            return removed;
        }
        if stop {
            return None;
        }
    }
    None
}

/// Remove a `mint -> creator` entry, leaving a tombstone.
fn remove_creator(table: &[ArcSwapOption<CreatorCell>], mint: &MintPubkey) -> bool {
    let n = table.len();
    if n == 0 {
        return false;
    }
    let start = table_index(mint, n);
    for probe in 0..n {
        let idx = (start + probe) % n;
        let mut removed = false;
        let mut stop = false;
        table[idx].rcu(|current| match current {
            Some(cell) if !cell.tombstone && cell.mint == *mint => {
                stop = true;
                removed = true;
                Some(Arc::new(CreatorCell::tombstone(*mint)))
            }
            Some(_) => current.clone(),
            None => {
                stop = true;
                current.clone()
            }
        });
        if removed {
            return true;
        }
        if stop {
            return false;
        }
    }
    false
}

/// A bounded, fully lock-free `bonding_curve -> (mint, creator)` registry.
///
/// No blocking synchronization primitive is used anywhere: every table cell is
/// an [`ArcSwapOption`] updated with read-copy-update, and the tables plus
/// their bounds live in one [`RegistryLayout`] that is swapped atomically. Eviction
/// uses a lock-free bounded sequence ring so capacity enforcement stays O(1)
/// on the ingest hot path (with a bounded global scan only as a last resort).
pub struct CurveRegistry {
    layout: ArcSwap<RegistryLayout>,
    len: AtomicUsize,
    evict_head: AtomicU64,
    evict_tail: AtomicU64,
}

impl CurveRegistry {
    fn new(max_capacity: usize) -> Self {
        Self {
            layout: ArcSwap::from_pointee(RegistryLayout::new(max_capacity)),
            len: AtomicUsize::new(0),
            evict_head: AtomicU64::new(0),
            evict_tail: AtomicU64::new(0),
        }
    }

    fn set_capacity(&self, capacity: usize) {
        let capacity = capacity.max(1);
        let old = self.layout.load_full();
        if old.capacity == capacity {
            return;
        }
        let new_layout = RegistryLayout::new(capacity);
        let mut migrated = 0u64;
        let mut seq = 0u64;
        for cell in old.by_curve.iter() {
            if migrated as usize >= capacity {
                break;
            }
            let Some(live) = cell.load_full() else {
                continue;
            };
            if live.tombstone {
                continue;
            }
            if insert_curve_direct(&new_layout.by_curve, *live) {
                push_evict_entry(&new_layout, seq, &live.bonding_curve, live.record.last_seen_slot);
                seq += 1;
                migrated += 1;
            }
        }
        for cell in old.creator_by_mint.iter() {
            let Some(live) = cell.load_full() else {
                continue;
            };
            if live.tombstone {
                continue;
            }
            insert_creator_direct(&new_layout.creator_by_mint, live.mint, live.creator, live.last_seen_slot);
        }
        self.evict_head.store(seq, Ordering::Release);
        self.evict_tail.store(0, Ordering::Release);
        self.len.store(migrated as usize, Ordering::Release);
        self.layout.store(Arc::new(new_layout));
    }

    fn capacity(&self) -> usize {
        self.layout.load().capacity
    }

    fn len(&self) -> usize {
        self.len.load(Ordering::Relaxed)
    }

    /// Look up the registry record for a bonding curve.
    fn lookup(&self, bonding_curve: &[u8; 32]) -> Option<CurveRecord> {
        lookup_curve(&self.layout.load().by_curve, bonding_curve)
    }

    /// Look up the creator for a mint.
    fn creator_for(&self, mint: &MintPubkey) -> Option<[u8; 32]> {
        lookup_creator(&self.layout.load().creator_by_mint, mint)
    }

    /// One-layout-load hot path: resolve a mint's creator and refresh its
    /// activity slot in a single snapshot (used by `route_curve_trade`).
    fn creator_for_and_refresh(&self, mint: &MintPubkey, slot: u64) -> Option<[u8; 32]> {
        let layout = self.layout.load();
        let creator = lookup_creator(&layout.creator_by_mint, mint);
        if creator.is_some() {
            refresh_creator(&layout.creator_by_mint, mint, slot);
        }
        creator
    }

    /// Register (or refresh) the `bonding_curve -> (mint, creator)` mapping.
    ///
    /// `meta` carries the authoritative `(token_program, is_mayhem_mode,
    /// is_non_sol_quote)` tuple from a `Create`/`CreateV2`; `None` (Buy/Sell
    /// path) preserves any previously stored token-program metadata (MT-02).
    #[allow(clippy::too_many_arguments)]
    fn register(
        &self,
        bonding_curve: [u8; 32],
        mint: MintPubkey,
        creator: Option<[u8; 32]>,
        meta: Option<([u8; 32], bool, bool)>,
        slot: u64,
    ) {
        let layout = self.layout.load();
        let effective = match creator {
            Some(c) => Some(c),
            None => lookup_pending(&layout.pending, &bonding_curve)
                .or_else(|| lookup_creator(&layout.creator_by_mint, &mint)),
        };

        // Capacity enforcement happens *before* the insert so the registry is
        // never observed above its bound. An update of an existing key does not
        // evict (matches the historical FIFO semantics).
        let is_new = lookup_curve(&layout.by_curve, &bonding_curve).is_none();
        if is_new && self.len.load(Ordering::Relaxed) >= layout.capacity
            && !self.evict_oldest(&layout)
        {
            return;
        }

        let mut outcome =
            upsert_curve(&layout.by_curve, bonding_curve, mint, effective, meta, slot);
        if matches!(outcome, Upsert::Full) {
            // Only reachable if concurrent writers filled the table; evict once
            // and retry so the bound is always honoured.
            outcome = if self.evict_oldest(&layout) {
                upsert_curve(&layout.by_curve, bonding_curve, mint, effective, meta, slot)
            } else {
                Upsert::Full
            };
        }
        match outcome {
            Upsert::Inserted => {
                self.len.fetch_add(1, Ordering::Relaxed);
                self.push_evict(&layout, &bonding_curve, slot);
            }
            Upsert::Updated => {}
            _ => return,
        }
        if let Some(c) = effective {
            upsert_creator(&layout.creator_by_mint, mint, c, slot);
        }
    }

    /// Record the creator for a curve, even before its mint is known.
    fn register_creator(&self, bonding_curve: [u8; 32], creator: [u8; 32], slot: u64) {
        let layout = self.layout.load();
        match touch_curve_creator(&layout.by_curve, &bonding_curve, creator, slot) {
            Some(mint) => upsert_creator(&layout.creator_by_mint, mint, creator, slot),
            None => insert_pending(&layout.pending, bonding_curve, creator),
        }
    }

    /// Refresh the last-seen slot of a curve (without changing mint/creator).
    fn touch(&self, bonding_curve: &[u8; 32], slot: u64) {
        touch_curve(&self.layout.load().by_curve, bonding_curve, slot);
    }

    /// Queue a capacity-eviction candidate in the lock-free sequence ring.
    fn push_evict(&self, layout: &RegistryLayout, key: &[u8; 32], slot: u64) {
        let seq = self.evict_head.fetch_add(1, Ordering::Relaxed);
        push_evict_entry(layout, seq, key, slot);
    }

    /// Evict the oldest queued curve (O(1)); falls back to a bounded global
    /// scan only when the sequence ring has wrapped/was consumed.
    fn evict_oldest(&self, layout: &RegistryLayout) -> bool {
        let capacity = layout.capacity;
        let mut scanned = 0usize;
        loop {
            let tail = self.evict_tail.load(Ordering::Relaxed);
            let head = self.evict_head.load(Ordering::Acquire);
            if tail >= head || scanned > capacity {
                break;
            }
            self.evict_tail.store(tail + 1, Ordering::Release);
            if let Some(entry) = layout.evict_ring[(tail as usize) % capacity].load_full() {
                if entry.seq == tail {
                    if let Some(rec) = remove_curve(&layout.by_curve, &entry.key, Some(entry.last_seen_slot)) {
                        self.len.fetch_sub(1, Ordering::Relaxed);
                        if rec.creator.is_some() {
                            remove_creator(&layout.creator_by_mint, &rec.mint);
                        }
                        return true;
                    }
                }
            }
            scanned += 1;
        }
        self.evict_globally_oldest(layout)
    }

    /// Bounded last-resort eviction (only when the sequence ring is exhausted).
    fn evict_globally_oldest(&self, layout: &RegistryLayout) -> bool {
        let mut best: Option<([u8; 32], u64)> = None;
        for cell in layout.by_curve.iter() {
            let Some(live) = cell.load_full() else {
                continue;
            };
            if live.tombstone {
                continue;
            }
            let slot = live.record.last_seen_slot;
            if best.is_none_or(|(_, s)| slot < s) {
                best = Some((live.bonding_curve, slot));
            }
        }
        let Some((key, slot)) = best else {
            return false;
        };
        match remove_curve(&layout.by_curve, &key, Some(slot)) {
            Some(rec) => {
                self.len.fetch_sub(1, Ordering::Relaxed);
                if rec.creator.is_some() {
                    remove_creator(&layout.creator_by_mint, &rec.mint);
                }
                true
            }
            None => false,
        }
    }

    /// Evict every curve whose `last_seen_slot` is strictly less than `min_slot`.
    ///
    /// Returns the number of curves evicted. Stale `creator_by_mint` entries are
    /// evicted independently by their own `last_seen_slot` (N-02). No lock is
    /// taken, so this can run concurrently with the ingest thread (the sweeper).
    fn evict_older_than(&self, min_slot: u64) -> usize {
        let layout = self.layout.load();
        let mut evicted = 0usize;
        for cell in layout.by_curve.iter() {
            let Some(live) = cell.load_full() else {
                continue;
            };
            if live.tombstone || live.record.last_seen_slot >= min_slot {
                continue;
            }
            if let Some(_rec) =
                remove_curve(&layout.by_curve, &live.bonding_curve, Some(live.record.last_seen_slot))
            {
                // N-02: a curve's TTL eviction must NOT drop a still-active
                // `creator_by_mint` entry; the independent slot scan below
                // evicts it only when its own activity is stale.
                evicted += 1;
            }
        }
        for cell in layout.creator_by_mint.iter() {
            let Some(live) = cell.load_full() else {
                continue;
            };
            if live.tombstone || live.last_seen_slot >= min_slot {
                continue;
            }
            remove_creator(&layout.creator_by_mint, &live.mint);
        }
        if evicted > 0 {
            self.len.fetch_sub(evicted, Ordering::Relaxed);
        }
        evicted
    }
}

/// Publish one capacity-eviction candidate into the bounded sequence ring.
fn push_evict_entry(layout: &RegistryLayout, seq: u64, key: &[u8; 32], slot: u64) {
    let idx = (seq as usize) % layout.capacity.max(1);
    layout.evict_ring[idx].store(Some(Arc::new(EvictEntry {
        seq,
        key: *key,
        last_seen_slot: slot,
    })));
}

/// A lock-free-per-shard, bounded, mint-sharded event dispatcher.
pub struct ShardRouter {
    senders: Vec<Sender<ShardedEvent>>,
    registry: CurveRegistry,
    clock: Arc<GlobalChainClock>,
    telemetry: Arc<TelemetryRingBuffer>,

    routed_events: AtomicU64,
    dropped_full_events: AtomicU64,
    disconnected_events: AtomicU64,
    unmapped_curve_events: AtomicU64,
    clock_updates: AtomicU64,
    /// Per-shard count of events presented to routing (parsed & dispatched).
    parsed_by_shard: Vec<AtomicU64>,
    /// Per-shard count of events successfully enqueued on their shard channel.
    routed_by_shard: Vec<AtomicU64>,
    /// `true` once a real non-zero chain blockhash has refreshed the clock.
    has_valid_blockhash: AtomicBool,

    /// Optional callback invoked on every routed `SOL/USD` price update (F-02).
    sol_price_listener: Option<Arc<dyn Fn(u64, u64) + Send + Sync>>,
    sol_price_updates: AtomicU64,
    latest_sol_price_micro_usd: AtomicU64,
    latest_sol_price_slot: AtomicU64,

    /// Optional callback invoked once per strictly-higher observed slot
    /// (ST-01): drives `PositionManager::on_slot_tick` and max-slots shutdown.
    slot_listener: Option<Arc<dyn Fn(u64) + Send + Sync>>,
    /// The highest slot already notified to `slot_listener` (dedup latch).
    last_notified_slot: AtomicU64,
}

impl ShardRouter {
    /// Construct a router with `num_workers` bounded shard channels.
    ///
    /// # Panics
    ///
    /// Panics if `num_workers == 0` or `channel_capacity_per_shard == 0`
    /// (enforced at construction).
    pub fn new(
        num_workers: usize,
        channel_capacity_per_shard: usize,
        clock: Arc<GlobalChainClock>,
        telemetry: Arc<TelemetryRingBuffer>,
    ) -> (Self, Vec<Receiver<ShardedEvent>>) {
        assert!(num_workers > 0, "num_workers must be > 0");
        assert!(
            channel_capacity_per_shard > 0,
            "channel_capacity_per_shard must be > 0"
        );

        let mut senders = Vec::with_capacity(num_workers);
        let mut receivers = Vec::with_capacity(num_workers);
        for _ in 0..num_workers {
            let (tx, rx) = crossbeam_channel::bounded(channel_capacity_per_shard);
            senders.push(tx);
            receivers.push(rx);
        }

        let router = Self {
            senders,
            registry: CurveRegistry::new(DEFAULT_REGISTRY_CAPACITY),
            clock,
            telemetry,
            routed_events: AtomicU64::new(0),
            dropped_full_events: AtomicU64::new(0),
            disconnected_events: AtomicU64::new(0),
            unmapped_curve_events: AtomicU64::new(0),
            clock_updates: AtomicU64::new(0),
            parsed_by_shard: (0..num_workers).map(|_| AtomicU64::new(0)).collect(),
            routed_by_shard: (0..num_workers).map(|_| AtomicU64::new(0)).collect(),
            has_valid_blockhash: AtomicBool::new(false),
            sol_price_listener: None,
            sol_price_updates: AtomicU64::new(0),
            latest_sol_price_micro_usd: AtomicU64::new(0),
            latest_sol_price_slot: AtomicU64::new(0),
            slot_listener: None,
            last_notified_slot: AtomicU64::new(0),
        };
        (router, receivers)
    }

    /// Override the registry capacity bound (default 131_072).
    pub fn with_registry_capacity(self, capacity: usize) -> Self {
        self.registry.set_capacity(capacity);
        self
    }

    /// Install a callback invoked with `(price_micro_usd, slot)` whenever a
    /// `SOL/USD` price update is routed (F-02).
    pub fn with_sol_price_listener<F>(mut self, f: F) -> Self
    where
        F: Fn(u64, u64) + Send + Sync + 'static,
    {
        self.sol_price_listener = Some(Arc::new(f));
        self
    }

    /// Install a callback invoked once per strictly-higher observed slot
    /// (ST-01). The listener fires exactly once for each new slot, even when
    /// `update_clock` and `advance_slot` are both called for the same slot.
    pub fn with_slot_listener<F>(mut self, f: F) -> Self
    where
        F: Fn(u64) + Send + Sync + 'static,
    {
        self.slot_listener = Some(Arc::new(f));
        self
    }

    /// Notify the slot listener (if any) exactly once per new slot, using
    /// `last_notified_slot` as an atomic dedup latch (ST-01).
    fn notify_slot(&self, slot: u64) {
        if slot == 0 {
            return;
        }
        if let Some(f) = &self.slot_listener {
            let prev = self.last_notified_slot.fetch_max(slot, Ordering::AcqRel);
            if slot > prev {
                f(slot);
            }
        }
    }

    /// Route a live `SOL/USD` price update: records the latest price atomically
    /// and invokes the optional listener (F-02).
    pub fn route_sol_price_update(&self, price_micro_usd: u64, slot: u64) {
        self.latest_sol_price_micro_usd
            .store(price_micro_usd, Ordering::Relaxed);
        self.latest_sol_price_slot.store(slot, Ordering::Relaxed);
        self.sol_price_updates.fetch_add(1, Ordering::Relaxed);
        if let Some(f) = &self.sol_price_listener {
            f(price_micro_usd, slot);
        }
    }

    /// Number of `SOL/USD` price updates routed.
    pub fn sol_price_updates(&self) -> u64 {
        self.sol_price_updates.load(Ordering::Relaxed)
    }

    /// The most recently routed `SOL/USD` price in micro-USD (`0` if none).
    pub fn latest_sol_price_micro_usd(&self) -> u64 {
        self.latest_sol_price_micro_usd.load(Ordering::Relaxed)
    }

    /// The slot of the most recently routed `SOL/USD` price.
    pub fn latest_sol_price_slot(&self) -> u64 {
        self.latest_sol_price_slot.load(Ordering::Relaxed)
    }

    /// Number of worker shards.
    #[inline]
    pub fn num_workers(&self) -> usize {
        self.senders.len()
    }

    /// Deterministic shard index for a mint.
    #[inline]
    pub fn shard_for_mint(&self, mint: &MintPubkey) -> usize {
        shard_for_mint(mint, self.senders.len())
    }

    /// Update the global chain clock monotonically (slot/blockhash metadata).
    ///
    /// Returns `true` if this snapshot became the stored value. Increments the
    /// `clock_updates` metric only when the update is actually applied, and
    /// notifies the `slot_listener` (if any) when a strictly-higher slot is
    /// observed (ST-01).
    pub fn update_clock(&self, slot: u64, recent_blockhash: [u8; 32], timestamp_ns: u64) -> bool {
        // Mainnet safety: a zero blockhash is never a valid chain blockhash, so
        // it must never overwrite a previously received non-zero hash. Treat it
        // as a slot-only advance that preserves the stored blockhash.
        if recent_blockhash == [0u8; 32] {
            return self.advance_slot(slot, timestamp_ns);
        }
        self.has_valid_blockhash.store(true, Ordering::Release);
        let applied = self.clock.update_monotonic(slot, recent_blockhash, timestamp_ns);
        if applied {
            self.clock_updates.fetch_add(1, Ordering::Relaxed);
        }
        self.notify_slot(slot);
        applied
    }

    /// Whether a real non-zero chain blockhash has refreshed the clock.
    #[inline]
    pub fn has_valid_blockhash(&self) -> bool {
        self.has_valid_blockhash.load(Ordering::Acquire)
    }

    /// Advance the global slot monotonically while **preserving** the current
    /// blockhash (ST-03 / CC-18).
    ///
    /// Returns `true` when the snapshot was applied (`slot >= current.slot`).
    /// Increments `clock_updates` only when applied, and notifies the
    /// `slot_listener` (if any) when a strictly-higher slot is observed.
    pub fn advance_slot(&self, slot: u64, timestamp_ns: u64) -> bool {
        let applied = self.clock.advance_slot_preserving_blockhash(slot, timestamp_ns);
        if applied {
            self.clock_updates.fetch_add(1, Ordering::Relaxed);
        }
        self.notify_slot(slot);
        applied
    }

    /// Register (or refresh) the `bonding_curve -> (mint, creator)` mapping.
    ///
    /// A `None` creator preserves any previously registered creator for the
    /// same mint, so a `Buy`/`Sell` seen before `Create` never clobbers it.
    pub fn register_curve(
        &self,
        bonding_curve: [u8; 32],
        mint: MintPubkey,
        creator: Option<[u8; 32]>,
        slot: u64,
    ) {
        self.registry.register(bonding_curve, mint, creator, None, slot);
    }

    /// Register a curve with authoritative token-program metadata (MT-02).
    #[allow(clippy::too_many_arguments)]
    pub fn register_curve_meta(
        &self,
        bonding_curve: [u8; 32],
        mint: MintPubkey,
        creator: Option<[u8; 32]>,
        token_program: [u8; 32],
        is_mayhem_mode: bool,
        is_non_sol_quote: bool,
        slot: u64,
    ) {
        self.registry.register(
            bonding_curve,
            mint,
            creator,
            Some((token_program, is_mayhem_mode, is_non_sol_quote)),
            slot,
        );
    }

    /// Record the creator for a curve, even before its mint is known (F-02).
    pub fn register_creator_for_curve(&self, bonding_curve: [u8; 32], creator: [u8; 32], slot: u64) {
        self.registry.register_creator(bonding_curve, creator, slot);
    }

    /// Look up the registry record for a bonding curve.
    pub fn lookup_curve(&self, bonding_curve: &[u8; 32]) -> Option<CurveRecord> {
        self.registry.lookup(bonding_curve)
    }

    /// Look up the creator for a mint (used for `creator_sold` detection).
    pub fn creator_for_mint(&self, mint: &MintPubkey) -> Option<[u8; 32]> {
        self.registry.creator_for(mint)
    }

    /// Evict every curve last seen before `min_slot` (Phase 3 TTL sweeper).
    pub fn evict_curves_older_than(&self, min_slot: u64) -> usize {
        self.registry.evict_older_than(min_slot)
    }

    /// Number of curves currently tracked.
    pub fn registry_len(&self) -> usize {
        self.registry.len()
    }

    /// The registry capacity bound.
    pub fn registry_capacity(&self) -> usize {
        self.registry.capacity()
    }

    /// Core dispatch given an already-captured start time (F-05): shard,
    /// non-blocking `try_send`, telemetry, metrics.
    fn dispatch_timed(&self, event: ShardedEvent, start: Instant) -> RouteOutcome {
        let shard = shard_for_mint(event.mint(), self.senders.len());
        if let Some(counter) = self.parsed_by_shard.get(shard) {
            counter.fetch_add(1, Ordering::Relaxed);
        }
        let result = self.senders[shard].try_send(event);
        let duration_ns = start.elapsed().as_nanos() as u64;

        match result {
            Ok(()) => {
                self.routed_events.fetch_add(1, Ordering::Relaxed);
                if let Some(counter) = self.routed_by_shard.get(shard) {
                    counter.fetch_add(1, Ordering::Relaxed);
                }
                self.telemetry.record(LatencyEvent {
                    slot: event.slot(),
                    stage: LatencyStage::Ingest,
                    duration_ns,
                    timestamp_ns: event.ingest_ts_ns(),
                });
                RouteOutcome::Routed
            }
            Err(TrySendError::Full(_)) => {
                self.dropped_full_events.fetch_add(1, Ordering::Relaxed);
                RouteOutcome::DroppedFull
            }
            Err(TrySendError::Disconnected(_)) => {
                self.disconnected_events.fetch_add(1, Ordering::Relaxed);
                RouteOutcome::Disconnected
            }
        }
    }

    /// Directly dispatch a pre-built event (timing starts here).
    pub fn dispatch(&self, event: ShardedEvent) -> RouteOutcome {
        let start = Instant::now();
        self.dispatch_timed(event, start)
    }

    /// Register a curve and dispatch a [`ShardedEvent::CurveInitialized`].
    pub fn route_curve_initialized(
        &self,
        mint: MintPubkey,
        bonding_curve: [u8; 32],
        creator: [u8; 32],
        slot: u64,
        ingest_ts_ns: u64,
    ) -> RouteOutcome {
        self.route_curve_initialized_meta(
            mint,
            bonding_curve,
            creator,
            SPL_TOKEN_PROGRAM_ID,
            false,
            slot,
            ingest_ts_ns,
        )
    }

    /// Register a curve with token-program metadata and dispatch a
    /// [`ShardedEvent::CurveInitialized`] (MT-02).
    #[allow(clippy::too_many_arguments)]
    pub fn route_curve_initialized_meta(
        &self,
        mint: MintPubkey,
        bonding_curve: [u8; 32],
        creator: [u8; 32],
        token_program: [u8; 32],
        is_mayhem_mode: bool,
        slot: u64,
        ingest_ts_ns: u64,
    ) -> RouteOutcome {
        let start = Instant::now();
        self.register_curve_meta(
            bonding_curve,
            mint,
            Some(creator),
            token_program,
            is_mayhem_mode,
            false,
            slot,
        );
        self.dispatch_timed(
            ShardedEvent::CurveInitialized {
                mint,
                bonding_curve,
                creator,
                token_program,
                is_mayhem_mode,
                slot,
                ingest_ts_ns,
            },
            start,
        )
    }

    /// Dispatch a [`ShardedEvent::CurveTrade`], detecting `creator_sold`.
    #[allow(clippy::too_many_arguments)]
    pub fn route_curve_trade(
        &self,
        mint: MintPubkey,
        trader: [u8; 32],
        is_buy: bool,
        sol_amount: u64,
        token_amount: u64,
        virtual_sol_reserves: u64,
        virtual_token_reserves: u64,
        real_token_reserves: u64,
        slot: u64,
        ingest_ts_ns: u64,
    ) -> RouteOutcome {
        let start = Instant::now();
        // F-01 / CC-09 + N-02: one layout load resolves the known creator and
        // refreshes the mint's activity so TTL eviction never drops it.
        let creator = self.registry.creator_for_and_refresh(&mint, slot);
        let creator_sold = !is_buy && creator == Some(trader);
        self.dispatch_timed(
            ShardedEvent::CurveTrade {
                mint,
                slot,
                trader,
                is_buy,
                sol_amount,
                token_amount,
                virtual_sol_reserves,
                virtual_token_reserves,
                real_token_reserves,
                creator_sold,
                creator,
                ingest_ts_ns,
            },
            start,
        )
    }

    /// Dispatch a [`ShardedEvent::CurveAccountUpdate`] for a known mint.
    #[allow(clippy::too_many_arguments)]
    pub fn route_curve_account_update(
        &self,
        mint: MintPubkey,
        bonding_curve: [u8; 32],
        slot: u64,
        virtual_sol_reserves: u64,
        virtual_token_reserves: u64,
        real_token_reserves: u64,
        complete: bool,
        ingest_ts_ns: u64,
    ) -> RouteOutcome {
        self.route_curve_account_update_meta(
            mint,
            bonding_curve,
            slot,
            virtual_sol_reserves,
            virtual_token_reserves,
            real_token_reserves,
            complete,
            None,
            false,
            ingest_ts_ns,
        )
    }

    /// Dispatch a [`ShardedEvent::CurveAccountUpdate`] with mayhem/quote
    /// metadata (MT-02).
    #[allow(clippy::too_many_arguments)]
    pub fn route_curve_account_update_meta(
        &self,
        mint: MintPubkey,
        bonding_curve: [u8; 32],
        slot: u64,
        virtual_sol_reserves: u64,
        virtual_token_reserves: u64,
        real_token_reserves: u64,
        complete: bool,
        is_mayhem_mode: Option<bool>,
        is_non_sol_quote: bool,
        ingest_ts_ns: u64,
    ) -> RouteOutcome {
        let start = Instant::now();
        self.registry.touch(&bonding_curve, slot);
        // F-01 / CC-09: propagate the known creator onto the account update.
        let creator = self.registry.creator_for(&mint);
        self.dispatch_timed(
            ShardedEvent::CurveAccountUpdate {
                mint,
                bonding_curve,
                slot,
                virtual_sol_reserves,
                virtual_token_reserves,
                real_token_reserves,
                complete,
                is_mayhem_mode,
                is_non_sol_quote,
                creator,
                ingest_ts_ns,
            },
            start,
        )
    }

    /// Resolve a standalone bonding-curve account update by its pubkey (with an
    /// optional creator carried by the 81-byte layout) and route it, or count it
    /// as `Unmapped` when the mint is unknown.
    #[allow(clippy::too_many_arguments)]
    pub fn route_curve_account_update_with_creator(
        &self,
        bonding_curve: [u8; 32],
        slot: u64,
        virtual_sol_reserves: u64,
        virtual_token_reserves: u64,
        real_token_reserves: u64,
        complete: bool,
        creator: Option<[u8; 32]>,
        ingest_ts_ns: u64,
    ) -> RouteOutcome {
        self.route_curve_account_update_with_creator_meta(
            bonding_curve,
            slot,
            virtual_sol_reserves,
            virtual_token_reserves,
            real_token_reserves,
            complete,
            creator,
            None,
            false,
            ingest_ts_ns,
        )
    }

    /// Resolve a standalone bonding-curve account update with mayhem/quote
    /// metadata (MT-02).
    #[allow(clippy::too_many_arguments)]
    pub fn route_curve_account_update_with_creator_meta(
        &self,
        bonding_curve: [u8; 32],
        slot: u64,
        virtual_sol_reserves: u64,
        virtual_token_reserves: u64,
        real_token_reserves: u64,
        complete: bool,
        creator: Option<[u8; 32]>,
        is_mayhem_mode: Option<bool>,
        is_non_sol_quote: bool,
        ingest_ts_ns: u64,
    ) -> RouteOutcome {
        let start = Instant::now();
        if let Some(c) = creator {
            self.register_creator_for_curve(bonding_curve, c, slot);
        }
        match self.lookup_curve(&bonding_curve) {
            Some(record) => {
                self.registry.touch(&bonding_curve, slot);
                // F-01 / CC-09: prefer the 81-byte creator, else the registered one.
                let resolved_creator =
                    creator.or_else(|| self.registry.creator_for(&record.mint));
                self.dispatch_timed(
                    ShardedEvent::CurveAccountUpdate {
                        mint: record.mint,
                        bonding_curve,
                        slot,
                        virtual_sol_reserves,
                        virtual_token_reserves,
                        real_token_reserves,
                        complete,
                        is_mayhem_mode,
                        is_non_sol_quote,
                        creator: resolved_creator,
                        ingest_ts_ns,
                    },
                    start,
                )
            }
            None => {
                self.unmapped_curve_events.fetch_add(1, Ordering::Relaxed);
                RouteOutcome::Unmapped
            }
        }
    }

    /// Resolve a standalone bonding-curve account update by its pubkey (no
    /// creator) and route it, or count it as `Unmapped`.
    #[allow(clippy::too_many_arguments)]
    pub fn route_curve_account_update_by_pubkey(
        &self,
        bonding_curve: [u8; 32],
        slot: u64,
        virtual_sol_reserves: u64,
        virtual_token_reserves: u64,
        real_token_reserves: u64,
        complete: bool,
        ingest_ts_ns: u64,
    ) -> RouteOutcome {
        self.route_curve_account_update_with_creator(
            bonding_curve,
            slot,
            virtual_sol_reserves,
            virtual_token_reserves,
            real_token_reserves,
            complete,
            None,
            ingest_ts_ns,
        )
    }

    /// Dispatch a [`ShardedEvent::WalletAtaUpdate`].
    pub fn route_wallet_ata_update(
        &self,
        mint: MintPubkey,
        token_balance: u64,
        slot: u64,
        ingest_ts_ns: u64,
    ) -> RouteOutcome {
        let start = Instant::now();
        self.dispatch_timed(
            ShardedEvent::WalletAtaUpdate {
                mint,
                token_balance,
                slot,
                ingest_ts_ns,
            },
            start,
        )
    }

    /// Total successfully routed events.
    pub fn routed_events(&self) -> u64 {
        self.routed_events.load(Ordering::Relaxed)
    }

    /// Total events dropped because a shard channel was full.
    pub fn dropped_full_events(&self) -> u64 {
        self.dropped_full_events.load(Ordering::Relaxed)
    }

    /// Total events dropped because a shard receiver was disconnected (F-10).
    pub fn disconnected_events(&self) -> u64 {
        self.disconnected_events.load(Ordering::Relaxed)
    }

    /// Total curve account updates that could not be resolved to a mint.
    pub fn unmapped_curve_events(&self) -> u64 {
        self.unmapped_curve_events.load(Ordering::Relaxed)
    }

    /// Total applied clock updates.
    pub fn clock_updates(&self) -> u64 {
        self.clock_updates.load(Ordering::Relaxed)
    }

    /// Per-shard count of events presented to routing (parsed and dispatched).
    pub fn parsed_by_shard(&self) -> Vec<u64> {
        self.parsed_by_shard.iter().map(|c| c.load(Ordering::Relaxed)).collect()
    }

    /// Per-shard count of events successfully routed onto their shard channel.
    pub fn routed_by_shard(&self) -> Vec<u64> {
        self.routed_by_shard.iter().map(|c| c.load(Ordering::Relaxed)).collect()
    }

    /// Total events presented to routing (sum of [`Self::parsed_by_shard`]).
    pub fn parsed_events(&self) -> u64 {
        self.parsed_by_shard.iter().map(|c| c.load(Ordering::Relaxed)).sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn router(num_workers: usize, capacity: usize) -> (ShardRouter, Vec<Receiver<ShardedEvent>>) {
        ShardRouter::new(
            num_workers,
            capacity,
            Arc::new(GlobalChainClock::default()),
            Arc::new(TelemetryRingBuffer::<4096>::new()),
        )
    }

    #[test]
    fn shard_for_mint_is_deterministic() {
        let mint: MintPubkey = [7u8; 32];
        let a = shard_for_mint(&mint, 8);
        let b = shard_for_mint(&mint, 8);
        assert_eq!(a, b);
        assert!(a < 8);
        // Zero workers guards gracefully.
        assert_eq!(shard_for_mint(&mint, 0), 0);
    }

    #[test]
    fn identical_mints_route_to_same_shard() {
        let (r, _rx) = router(4, 16);
        let mint: MintPubkey = [9u8; 32];
        assert_eq!(r.shard_for_mint(&mint), r.shard_for_mint(&mint));
    }

    #[test]
    fn dispatch_routes_and_increments_metrics() {
        let (r, rx) = router(2, 16);
        let mint: MintPubkey = [1u8; 32];
        let outcome = r.route_wallet_ata_update(mint, 100, 5, 0);
        assert_eq!(outcome, RouteOutcome::Routed);
        assert_eq!(r.routed_events(), 1);
        assert_eq!(r.dropped_full_events(), 0);
        // The event lands on the correct shard channel.
        let shard = r.shard_for_mint(&mint);
        let ev = rx[shard].try_recv().unwrap();
        assert_eq!(ev.mint(), &mint);
        assert_eq!(ev.slot(), 5);
    }

    #[test]
    fn try_send_drops_on_full_channel_never_blocks() {
        let (r, _rx) = router(1, 1); // capacity 1, receiver never drained
        let mint: MintPubkey = [2u8; 32];
        assert_eq!(r.route_wallet_ata_update(mint, 1, 1, 0), RouteOutcome::Routed);
        // Channel now full; next send must drop without blocking.
        assert_eq!(
            r.route_wallet_ata_update(mint, 2, 2, 0),
            RouteOutcome::DroppedFull
        );
        assert_eq!(r.routed_events(), 1);
        assert_eq!(r.dropped_full_events(), 1);
    }

    #[test]
    fn disconnected_channel_increments_disconnected_counter() {
        let (r, rx) = router(1, 16);
        let mint: MintPubkey = [8u8; 32];
        drop(rx); // disconnect the receiver
        assert_eq!(r.route_wallet_ata_update(mint, 1, 1, 0), RouteOutcome::Disconnected);
        assert_eq!(r.disconnected_events(), 1);
        assert_eq!(r.dropped_full_events(), 0);
    }

    #[test]
    fn clock_updates_are_monotonic_and_counted() {
        let (r, _rx) = router(1, 8);
        assert!(r.update_clock(10, [1u8; 32], 1));
        assert!(r.update_clock(20, [2u8; 32], 2));
        // Lower slot rejected, not counted.
        assert!(!r.update_clock(15, [3u8; 32], 3));
        assert_eq!(r.clock_updates(), 2);
    }

    #[test]
    fn advance_slot_preserves_blockhash_and_counts() {
        let clock = Arc::new(GlobalChainClock::new(0, [0xAB; 32], 0));
        let (r, _rx) = ShardRouter::new(1, 8, Arc::clone(&clock), Arc::new(TelemetryRingBuffer::<4096>::new()));
        assert!(r.advance_slot(10, 10));
        let m = clock.load();
        assert_eq!(m.slot, 10);
        assert_eq!(m.recent_blockhash, [0xAB; 32], "advance_slot must preserve blockhash");
        // Lower slot rejected.
        assert!(!r.advance_slot(5, 5));
        assert_eq!(r.clock_updates(), 1);
    }

    #[test]
    fn per_shard_parsed_and_routed_counts_track_dispatch() {
        let (r, _rx) = router(4, 1024);
        for i in 0..100u64 {
            let _ = r.route_wallet_ata_update([i as u8; 32], 1, i, 0);
        }
        let parsed = r.parsed_by_shard();
        let routed = r.routed_by_shard();
        assert_eq!(parsed.len(), 4);
        assert_eq!(routed.len(), 4);
        assert_eq!(parsed.iter().sum::<u64>(), 100);
        assert_eq!(routed.iter().sum::<u64>(), 100);
        assert_eq!(r.parsed_events(), 100);
        assert_eq!(r.routed_events(), 100);
        // Per-shard counts reconcile with the mint -> shard mapping.
        for (shard, count) in routed.iter().enumerate() {
            let expected = (0..100u64)
                .filter(|i| r.shard_for_mint(&[*i as u8; 32]) == shard)
                .count() as u64;
            assert_eq!(*count, expected);
        }
    }

    #[test]
    fn zero_blockhash_never_overwrites_a_valid_clock_hash() {
        let clock = Arc::new(GlobalChainClock::default());
        let (r, _rx) = ShardRouter::new(1, 8, Arc::clone(&clock), Arc::new(TelemetryRingBuffer::<4096>::new()));
        assert!(r.update_clock(10, [0xAB; 32], 10));
        assert!(r.has_valid_blockhash());
        // A zero-vector blockhash must be treated as a slot-only advance.
        assert!(r.update_clock(11, [0u8; 32], 11));
        let meta = clock.load();
        assert_eq!(meta.slot, 11);
        assert_eq!(meta.recent_blockhash, [0xAB; 32], "zero hash must never clobber");
    }

    #[test]
    fn slot_listener_fires_once_per_new_slot() {
        let (tx, rx) = crossbeam_channel::unbounded::<u64>();
        let (r, _rx) = router(1, 8);
        let r = r.with_slot_listener(move |slot| {
            let _ = tx.send(slot);
        });
        r.update_clock(10, [1u8; 32], 1);
        r.advance_slot(10, 2); // same slot: no duplicate notification
        r.advance_slot(11, 3);
        r.update_clock(12, [2u8; 32], 4);
        r.advance_slot(9, 5); // lower slot: no notification
        let slots: Vec<u64> = rx.try_iter().collect();
        assert_eq!(slots, vec![10, 11, 12]);
    }

    #[test]
    fn unmapped_curve_update_is_counted() {
        let (r, _rx) = router(1, 8);
        let bc = [5u8; 32];
        let outcome = r.route_curve_account_update_by_pubkey(bc, 1, 0, 0, 0, false, 0);
        assert_eq!(outcome, RouteOutcome::Unmapped);
        assert_eq!(r.unmapped_curve_events(), 1);
        assert_eq!(r.routed_events(), 0);
    }

    #[test]
    fn creator_sold_is_detected_when_seller_is_creator() {
        let (r, rx) = router(1, 16);
        let mint: MintPubkey = [3u8; 32];
        let bonding_curve = [4u8; 32];
        let creator = [0xAAu8; 32];
        let buyer = [0xBBu8; 32];

        r.register_curve(bonding_curve, mint, Some(creator), 0);

        // A buy by a non-creator is not a creator sell.
        r.route_curve_trade(mint, buyer, true, 1, 2, 3, 4, 5, 1, 0);
        // A sell by the creator IS a creator sell.
        r.route_curve_trade(mint, creator, false, 1, 2, 3, 4, 5, 2, 0);

        let ev_buy = rx[0].try_recv().unwrap();
        let ev_sell = rx[0].try_recv().unwrap();
        match (ev_buy, ev_sell) {
            (
                ShardedEvent::CurveTrade { creator_sold: cs_buy, .. },
                ShardedEvent::CurveTrade { creator_sold: cs_sell, .. },
            ) => {
                assert!(!cs_buy);
                assert!(cs_sell);
            }
            _ => panic!("expected CurveTrade events"),
        }
    }

    #[test]
    fn creator_arriving_before_mint_mapping_is_preserved() {
        let (r, _rx) = router(1, 16);
        let mint: MintPubkey = [10u8; 32];
        let bonding_curve = [11u8; 32];
        let creator = [0xCCu8; 32];

        // 81-byte account update (creator) arrives BEFORE the mint mapping.
        r.register_creator_for_curve(bonding_curve, creator, 1);
        assert_eq!(r.creator_for_mint(&mint), None);

        // Buy/Sell instruction later maps the curve to its mint.
        r.register_curve(bonding_curve, mint, None, 2);
        assert_eq!(r.creator_for_mint(&mint), Some(creator));
    }

    #[test]
    fn n02_creator_by_mint_evicts_by_its_own_last_seen_slot() {
        let (r, _rx) = router(1, 1024);
        let mint: MintPubkey = [20u8; 32];
        let bonding_curve = [21u8; 32];
        let creator = [0xDDu8; 32];

        // Register a curve with a known creator at slot 10.
        r.register_curve(bonding_curve, mint, Some(creator), 10);
        assert_eq!(r.creator_for_mint(&mint), Some(creator));

        // A trade at slot 100 refreshes the mint's activity.
        r.route_curve_trade(mint, creator, false, 1, 2, 3, 4, 5, 100, 0);

        // Evict curves older than 50: the curve (last_seen 10) is evicted, but
        // the still-active creator_by_mint entry (last_seen 100) must survive.
        assert_eq!(r.evict_curves_older_than(50), 1);
        assert_eq!(
            r.creator_for_mint(&mint),
            Some(creator),
            "active mint's creator must survive TTL eviction"
        );

        // Evict older than 200: now the creator_by_mint entry is stale too.
        r.evict_curves_older_than(200);
        assert_eq!(r.creator_for_mint(&mint), None);
    }

    #[test]
    fn telemetry_records_ingest_stage() {
        let telemetry = Arc::new(TelemetryRingBuffer::new());
        let (r, _rx) = ShardRouter::new(
            1,
            16,
            Arc::new(GlobalChainClock::default()),
            Arc::clone(&telemetry),
        );
        let mint: MintPubkey = [6u8; 32];
        for i in 0..10u64 {
            r.route_wallet_ata_update(mint, i, i, i * 1000);
        }
        let snap = telemetry.snapshot();
        assert_eq!(snap.len(), 10);
        assert!(snap.iter().all(|e| e.stage == LatencyStage::Ingest));
    }

    #[test]
    fn registry_eviction_and_capacity_bound() {
        let (r, _rx) = router(1, 1024);
        let r = r.with_registry_capacity(4);
        assert_eq!(r.registry_capacity(), 4);

        // Register 6 curves at increasing slots.
        for i in 0..6u64 {
            let mint = [i as u8; 32];
            let bc = [100 + i as u8; 32];
            r.register_curve(bc, mint, None, i);
        }
        // Capacity is 4: the two oldest curves (slot 0 and 1) were evicted.
        assert_eq!(r.registry_len(), 4);
        assert_eq!(r.lookup_curve(&[100u8; 32]), None); // slot 0, evicted
        assert_eq!(r.lookup_curve(&[101u8; 32]), None); // slot 1, evicted
        assert!(r.lookup_curve(&[102u8; 32]).is_some()); // slot 2, retained

        // TTL eviction removes curves last seen before a min slot.
        let evicted = r.evict_curves_older_than(5);
        assert_eq!(evicted, 3); // slots 2, 3, 4 are all < 5
        assert_eq!(r.registry_len(), 1); // only slot 5 remains
        assert!(r.lookup_curve(&[105u8; 32]).is_some());
    }

    #[test]
    #[should_panic(expected = "num_workers must be > 0")]
    fn zero_workers_panics_at_construction() {
        let _ = router(0, 8);
    }
}
