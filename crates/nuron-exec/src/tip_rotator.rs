//! Cache-aligned lock-free tip-account rotator.
//!
//! [`TipRotator`] holds the 16 static Solami Beam partner-validator tip pubkeys
//! in a single 64-byte-aligned `[[u8; 32]; 16]` table (one cache line) and
//! selects a random tip recipient with `fastrand::usize(..16)` (~2 ns) on the
//! hot path.

#![forbid(unsafe_code)]

use std::path::Path;

use nuron_core::config::TIP_ACCOUNT_COUNT;

use crate::ExecError;

/// The fixed number of tip accounts (matches `nuron_core::config`).
pub const TIP_COUNT: usize = TIP_ACCOUNT_COUNT;

/// The exact 16 Phase-1 placeholder tip-account Base58 strings from
/// `config/tip_accounts.json` (ST-04 / CC-19).
///
/// These deterministic pubkeys must never be used for real live execution.
pub const PHASE1_PLACEHOLDER_TIP_ACCOUNTS_B58: [&str; 16] = [
    "6pW9fC5Djw37jFtwvqMbFUPd6jBkSG5y92w9DTGBF5kT",
    "Csag9qhHRSCPWp3VzYrUekKxdg2sQQfUsr4VSWBLStZR",
    "9kJnTVKknAfXxMCLPbP6PoS6pZaamc2mo7L1eWKdvi26",
    "BPq2Erqz8v85s61YSsfghTfQ5d31tRBV14h6n7T1UgJp",
    "CzpMy7ZQT7tHcZQGrzzvhEWyquKTGxa6ZmqDqQ5aagXJ",
    "8AVXR8QL1AaPVJ6NQt3dHJrEchvQm9gVAt7QxVG2ypF7",
    "BwGUqqgAcSXtNDczwbUZ8aQDGbUfy4bo7uHrjp9mPuws",
    "AwByhKVRjwKcr56Hs5MwNLuXnHVBwum5pvE5Y3jPM4RZ",
    "3xRav1T3S8SNmVcoTrRj8xWj5gAfDhW5P6U4u2w7XQZo",
    "6JEPGj88PTdJTyGqbiehzwwg4qZSTmPgAJ5aQjbWAHp8",
    "52EtMDYNYwNtmYK1Avv4S187JpWT3xmemw8nqQnYChTp",
    "AHZUVLU3xDBuXfBTeEi5bvVdxSYQ1wAgK39dq8PZbzcC",
    "2dN69PwdrY6iYiSGBeZhwHohaSuWbJvywF1t4BV1qzA4",
    "7wUWA9krxdg4EckUEh4ZRK8rK4LcyExiJjcZpoRK3fr6",
    "3vSfbQTKtLpVTSeURphLJdL2nQdarzEnhWeohZzUWK72",
    "GkKK1qiKZAV6Jx4r4ug5kmrKMnQpbCy86PAXJ1q29MAA",
];

/// The 15 official Solami tip-account Base58 strings from
/// `solami::swqos::TIP_ACCOUNTS` (10 `*beam` accounts) union
/// `solami::swqos::fetch_tip_accounts()` (`https://api.solami.dev/onchain/tip-addresses`).
pub const OFFICIAL_SOLAMI_TIP_ACCOUNTS_B58: [&str; 15] = [
    "15qWd4huAkoxvhDsHMfpUn27TW1YBYMMJJ2jkAkbeam",
    "9XuGciSwr5wb7dLTQm91JhuBTvj3GG8WjuRDc3obeam",
    "kiQioJNyFG7pU36ELLsRKXkeT48kFbk3b6rSgrWbeam",
    "kjmVhW1UzJrW2sU5bY5NtZ79jpvjSStsj37Pzmabeam",
    "kREnjPWFpt4AHeY5pijPmyXaCrMnbatUQJo7d3Xbeam",
    "praRZG6N6MdbsT4EFpKgZJWReZGXQhAMFcH68oCbeam",
    "SqoKQKU5uwBxovq3R7yEBxFwptc4z7vwoghU3M9beam",
    "sV72TY66T1RfmDSeHPPbwX6wwJ3bBv5hd4ehJ8tbeam",
    "swf8MyEeLo7gtRUo27UuJj6naCASUrypU7dbteSbeam",
    "uiuaQsxA47JybQAVN4FTfYuoEDkMiXV1r591Aewbeam",
    "6993ZufwyEDNdB94kciDTGB17ANXguiNH22VmMQU1ami",
    "E1BkG293HQocKfCkfPS7tEvs8Enh6FK8pUKi17EH1ami",
    "2Ga87xvZwpP9WRsSdiPiWre21cQbDcFhGLmT5EMo1ami",
    "CGzT5jzT68vGUWVagQAQqESfrCEHSKYe9DAjfgfC1ami",
    "148HEjLv8JFZYZzduhSitV1VtQHRKLc5auX1RzdyGtxx",
];

/// A cache-aligned 16-pubkey tip table.
///
/// `#[repr(C, align(64))]` keeps the 512-byte table (`16 * 32`) cache-aligned
/// and free of false-sharing.
#[repr(C, align(64))]
pub struct TipRotator {
    accounts: [[u8; 32]; TIP_COUNT],
}

impl TipRotator {
    /// Construct a rotator from 16 tip pubkeys.
    ///
    /// Validates that no tip account is `[0u8; 32]` or the sentinel
    /// `[0xAA; 32]` (`nuron_armory::SENTINEL_TIP_ACCOUNT`), and that all 16 are
    /// distinct.
    pub fn new(accounts: [[u8; 32]; TIP_COUNT]) -> Result<Self, ExecError> {
        let sentinel = nuron_armory::SENTINEL_TIP_ACCOUNT;
        for account in &accounts {
            if *account == [0u8; 32] || *account == sentinel {
                return Err(ExecError::InvalidTipAccount);
            }
        }
        for i in 0..TIP_COUNT {
            for j in (i + 1)..TIP_COUNT {
                if accounts[i] == accounts[j] {
                    return Err(ExecError::InvalidTipAccount);
                }
            }
        }
        Ok(Self { accounts })
    }

    /// Construct a rotator from an already-validated cyclic table (`10..=16`
    /// distinct official accounts wrapped into 16 slots by
    /// `nuron_core::config::load_tip_accounts_json`).
    fn from_loaded_table(accounts: [[u8; 32]; TIP_COUNT]) -> Result<Self, ExecError> {
        let sentinel = nuron_armory::SENTINEL_TIP_ACCOUNT;
        let mut distinct = std::collections::HashSet::with_capacity(TIP_COUNT);
        for account in &accounts {
            if *account == [0u8; 32] || *account == sentinel {
                return Err(ExecError::InvalidTipAccount);
            }
            distinct.insert(*account);
        }
        if distinct.len() < nuron_core::config::MIN_TIP_ACCOUNT_COUNT {
            return Err(ExecError::InvalidTipAccount);
        }
        Ok(Self { accounts })
    }

    /// Parse a `config/tip_accounts.json` JSON text payload into a rotator.
    pub fn from_json_str(json: &str) -> Result<Self, ExecError> {
        let accounts: [[u8; 32]; TIP_COUNT] =
            nuron_core::config::load_tip_accounts_json(json).map_err(|_| ExecError::InvalidTipAccount)?;
        Self::from_loaded_table(accounts)
    }

    /// Read a `config/tip_accounts.json` file into a rotator.
    pub fn from_json_file(path: impl AsRef<Path>) -> Result<Self, ExecError> {
        let accounts: [[u8; 32]; TIP_COUNT] =
            nuron_core::config::load_tip_accounts_file(path).map_err(|_| ExecError::InvalidTipAccount)?;
        Self::from_loaded_table(accounts)
    }

    /// Select a random tip account (~2 ns via `fastrand`).
    #[inline(always)]
    pub fn select_tip_account(&self) -> &[u8; 32] {
        &self.accounts[fastrand::usize(..TIP_COUNT)]
    }

    /// Select a random tip account, avoiding `avoid` by stepping to the next
    /// non-matching entry when the random pick equals it.
    #[inline(always)]
    pub fn select_tip_account_avoiding(&self, avoid: &[u8; 32]) -> &[u8; 32] {
        let idx = fastrand::usize(..TIP_COUNT);
        for step in 0..TIP_COUNT {
            let candidate = &self.accounts[(idx + step) % TIP_COUNT];
            if candidate != avoid {
                return candidate;
            }
        }
        &self.accounts[idx]
    }

    /// The full 16-account tip table.
    #[inline(always)]
    pub fn accounts(&self) -> &[[u8; 32]; TIP_COUNT] {
        &self.accounts
    }

    /// Whether `pubkey` is a Phase-1 placeholder tip account (ST-04 / CC-19).
    ///
    /// Returns `true` when:
    /// 1. all 32 bytes are identical (`[0x51; 32]..=[0x60; 32]` uniform-byte
    ///    test keys), or
    /// 2. its Base58 form matches one of [`PHASE1_PLACEHOLDER_TIP_ACCOUNTS_B58`].
    pub fn is_placeholder_tip_account(pubkey: &[u8; 32]) -> bool {
        if pubkey.iter().all(|&b| b == pubkey[0]) {
            return true;
        }
        let b58 = bs58::encode(pubkey).into_string();
        PHASE1_PLACEHOLDER_TIP_ACCOUNTS_B58.contains(&b58.as_str())
    }

    /// Whether any of the 16 configured tip accounts is a placeholder
    /// (ST-04 / CC-19).
    pub fn has_placeholder_accounts(&self) -> bool {
        self.accounts
            .iter()
            .any(Self::is_placeholder_tip_account)
    }

    /// Validate that this rotator is safe for live execution, returning
    /// [`ExecError::PlaceholderTipAccountsInLiveMode`] when any placeholder tip
    /// account is present (ST-04 / CC-19).
    pub fn validate_for_live_execution(&self) -> Result<(), ExecError> {
        if self.has_placeholder_accounts() {
            Err(ExecError::PlaceholderTipAccountsInLiveMode)
        } else {
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn distinct_accounts() -> [[u8; 32]; TIP_COUNT] {
        std::array::from_fn(|i| {
            let mut a = [0u8; 32];
            a[0] = (i as u8) + 1;
            a[31] = (i as u8) + 2;
            a
        })
    }

    #[test]
    fn new_accepts_distinct_nonzero_non_sentinel() {
        let r = TipRotator::new(distinct_accounts()).expect("valid accounts");
        assert_eq!(r.accounts().len(), TIP_COUNT);
    }

    #[test]
    fn rejects_zero_sentinel_and_duplicate() {
        // Zero account.
        let mut accounts = distinct_accounts();
        accounts[3] = [0u8; 32];
        assert!(TipRotator::new(accounts).is_err());

        // Sentinel account.
        let mut accounts = distinct_accounts();
        accounts[3] = nuron_armory::SENTINEL_TIP_ACCOUNT;
        assert!(TipRotator::new(accounts).is_err());

        // Duplicate account.
        let mut accounts = distinct_accounts();
        accounts[5] = accounts[0];
        assert!(TipRotator::new(accounts).is_err());
    }

    #[test]
    fn selection_stays_in_bounds_and_covers_all_accounts() {
        let accounts = distinct_accounts();
        let r = TipRotator::new(accounts).unwrap();
        let mut seen = std::collections::HashSet::new();
        for _ in 0..10_000 {
            let tip = r.select_tip_account();
            assert!(accounts.contains(tip));
            seen.insert(*tip);
        }
        // With 10k draws every account should be hit at least once.
        assert_eq!(seen.len(), TIP_COUNT, "all 16 tip accounts selected");

        // Avoiding a specific account never returns it.
        let avoid = accounts[0];
        for _ in 0..10_000 {
            assert_ne!(*r.select_tip_account_avoiding(&avoid), avoid);
        }
    }

    #[test]
    fn placeholder_detection_and_live_validation() {
        // Uniform-byte test keys ([0x51; 32]..[0x60; 32]) are placeholders.
        for b in 0x51u8..=0x60u8 {
            assert!(TipRotator::is_placeholder_tip_account(&[b; 32]));
        }
        // A non-uniform key is not a placeholder by the uniform-byte rule.
        assert!(!TipRotator::is_placeholder_tip_account(&distinct_accounts()[0]));

        // The 16 Phase-1 placeholder Base58 strings are detected.
        for s in PHASE1_PLACEHOLDER_TIP_ACCOUNTS_B58 {
            let bytes = bs58::decode(s).into_vec().unwrap();
            let mut pk = [0u8; 32];
            pk.copy_from_slice(&bytes);
            assert!(TipRotator::is_placeholder_tip_account(&pk), "{s}");
        }

        // A rotator built from the Phase-1 placeholder list is rejected for live
        // execution with the exact guard error.
        let phase1: [[u8; 32]; TIP_COUNT] = std::array::from_fn(|i| {
            let bytes = bs58::decode(PHASE1_PLACEHOLDER_TIP_ACCOUNTS_B58[i])
                .into_vec()
                .unwrap();
            let mut pk = [0u8; 32];
            pk.copy_from_slice(&bytes);
            pk
        });
        let phase1_rotator = TipRotator::new(phase1).unwrap();
        assert!(phase1_rotator.has_placeholder_accounts());
        assert!(matches!(
            phase1_rotator.validate_for_live_execution(),
            Err(ExecError::PlaceholderTipAccountsInLiveMode)
        ));

        // The real `config/tip_accounts.json` now carries official Solami tip
        // accounts and must pass live validation.
        let from_file = TipRotator::from_json_file("../../config/tip_accounts.json").unwrap();
        assert!(!from_file.has_placeholder_accounts());
        assert!(from_file.validate_for_live_execution().is_ok());

        // Distinct non-placeholder accounts pass live validation.
        let ok = TipRotator::new(distinct_accounts()).unwrap();
        assert!(!ok.has_placeholder_accounts());
        assert!(ok.validate_for_live_execution().is_ok());
    }

    #[test]
    fn config_json_contains_all_official_solami_tip_accounts() {
        let rotator = TipRotator::from_json_file("../../config/tip_accounts.json").unwrap();
        let configured: std::collections::HashSet<[u8; 32]> =
            rotator.accounts().iter().copied().collect();
        let official_set: std::collections::HashSet<[u8; 32]> = OFFICIAL_SOLAMI_TIP_ACCOUNTS_B58
            .iter()
            .map(|s| {
                let bytes = bs58::decode(s).into_vec().unwrap();
                let mut pk = [0u8; 32];
                pk.copy_from_slice(&bytes);
                pk
            })
            .collect();
        assert_eq!(official_set.len(), 15);
        for official in solami::TIP_ACCOUNTS {
            assert!(
                configured.contains(&official.to_bytes()),
                "official Solami tip account {official} must be present in config/tip_accounts.json"
            );
            assert!(official_set.contains(&official.to_bytes()));
        }
        assert_eq!(
            configured, official_set,
            "config/tip_accounts.json must contain strictly the 15 official Solami tip accounts"
        );
        assert!(
            rotator.validate_for_live_execution().is_ok(),
            "official tip accounts must pass live validation"
        );
    }
}
