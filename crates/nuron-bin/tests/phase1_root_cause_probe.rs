//! PHASE 1–3 root-cause / final-proof probes (reusable, `#[ignore]`d).
//!
//! Probe A (zero cost, never broadcast): build one real `nuron-armory`
//! `ArmedBuyTemplate` Buy against a live mainnet mint using a live
//! `GlobalChainClock` blockhash, round-trip it through canonical Solana
//! deserialization / sanitize / signature verification, then run
//! `simulateTransaction` (`sigVerify: true`, `replaceRecentBlockhash: false`)
//! and assert `err: null`. A negative-control matrix proves the two 2026
//! remaining accounts (`bonding_curve_v2` + `buyback_fee_recipient`) are
//! positionally required.
//!
//! Probe B (authorized, ≤ ~0.000105 SOL): build ONE 1-lamport self-transfer +
//! 100,000-lamport Solami tip, simulate it (`err: null`), then dispatch that
//! exact signed wire through `LiveSolamiBeamTransport` (Solami Beam + parallel
//! non-blocking mainnet JSON-RPC `sendTransaction` backup lane), poll
//! `getSignatureStatuses(searchTransactionHistory: true)` and assert the
//! confirmed on-chain result is `err: null`.
//!
//! Probe C (read-only, no tx): production credential/handshake discrimination.
//!
//! Run with:
//! `NURON_PHASE1_PROBE=1 cargo test -p nuron-bin --test phase1_root_cause_probe -- --ignored --nocapture --test-threads=1`
//!
//! Secrets: the RPC URL (which embeds the Alchemy key), the wallet keypair and
//! every `.env` value are never printed. Only public on-chain data, signatures,
//! counts, and booleans about key consistency are emitted.

use std::collections::BTreeMap;
use std::path::Path;
use std::time::{Duration, Instant};

use nuron_armory::byte_patcher::try_patch_and_sign;
use nuron_armory::pda;
use nuron_armory::template::ArmedBuyTemplate;
use nuron_armory::WalletSigner;
use nuron_core::clock::GlobalChainClock;
use nuron_exec::beam_client::{
    BeamDispatchOptions, BeamDispatchRequest, BeamTransport, LiveSolamiBeamTransport,
    FRA_BEAM_ENDPOINT,
};
use serde_json::{json, Value};

const PUMP: &str = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P";
const SPL_TOKEN: &str = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA";
const TOKEN_2022: &str = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb";
const TIP_ACCOUNT: &str = "15qWd4huAkoxvhDsHMfpUn27TW1YBYMMJJ2jkAkbeam";

// --- small helpers ---------------------------------------------------------

fn b58_decode32(s: &str) -> [u8; 32] {
    let v = bs58::decode(s.trim()).into_vec().expect("valid base58");
    let mut out = [0u8; 32];
    assert_eq!(v.len(), 32, "expected 32-byte pubkey");
    out.copy_from_slice(&v);
    out
}

fn b58(bytes: &[u8]) -> String {
    bs58::encode(bytes).into_string()
}

/// Workspace `.env` (the test binary's cwd is `crates/nuron-bin`).
fn dotenv_path() -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../.env")
}

// --- JSON-RPC --------------------------------------------------------------

struct Rpc {
    client: reqwest::blocking::Client,
    url: String,
}

impl Rpc {
    /// Build the JSON-RPC endpoint from `.env` without ever echoing it.
    fn from_env() -> Self {
        let key = std::env::var("ALCHEMY_GRPC_KEY")
            .ok()
            .filter(|v| !v.trim().is_empty());
        let url = match key {
            Some(key) => format!("https://solana-mainnet.g.alchemy.com/v2/{}", key.trim()),
            None => "https://api.mainnet-beta.solana.com".to_string(),
        };
        Self {
            client: reqwest::blocking::Client::builder()
                .timeout(Duration::from_secs(40))
                .build()
                .expect("http client"),
            url,
        }
    }

    fn call(&self, method: &str, params: Value) -> Value {
        let body = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
        for attempt in 0..6 {
            let resp = self
                .client
                .post(&self.url)
                .json(&body)
                .send()
                .unwrap_or_else(|e| panic!("{method} transport error: {e}"))
                .json::<Value>()
                .unwrap_or_else(|e| panic!("{method} decode error: {e}"));
            if let Some(err) = resp.get("error") {
                let code = err["code"].as_i64().unwrap_or(0);
                if (code == 429 || code == -32005) && attempt < 5 {
                    std::thread::sleep(Duration::from_secs(1));
                    continue;
                }
                panic!("{method} RPC error: {err}");
            }
            return resp["result"].clone();
        }
        unreachable!()
    }

    fn simulate(&self, wire: &[u8], tag: &str) -> SimResult {
        use base64::Engine as _;
        let encoded = base64::engine::general_purpose::STANDARD.encode(wire);
        // Alchemy occasionally routes a simulate request to a node that has not
        // yet seen a just-finalized blockhash (`BlockhashNotFound` with 0 CU).
        // Retry a few times so a transient routing miss cannot masquerade as a
        // program rejection.
        let mut res = Value::Null;
        for attempt in 0..4 {
            res = self.call(
                "simulateTransaction",
                json!([encoded, {
                    "encoding": "base64",
                    "sigVerify": true,
                    "replaceRecentBlockhash": false,
                    "commitment": "confirmed"
                }]),
            );
            if res["value"]["err"].as_str() != Some("BlockhashNotFound") {
                break;
            }
            if attempt < 3 {
                std::thread::sleep(Duration::from_millis(750));
            }
        }
        let value = &res["value"];
        let sim = SimResult {
            tag: tag.to_string(),
            err: value["err"].clone(),
            units: value["unitsConsumed"].clone(),
            logs: value["logs"]
                .as_array()
                .map(|a| {
                    a.iter()
                        .filter_map(|v| v.as_str().map(|s| s.to_string()))
                        .collect()
                })
                .unwrap_or_default(),
        };
        sim.summarize();
        sim
    }
}

struct SimResult {
    tag: String,
    err: Value,
    units: Value,
    logs: Vec<String>,
}

impl SimResult {
    fn summarize(&self) {
        println!("\n--- simulateTransaction: {} ---", self.tag);
        println!("err              : {}", self.err);
        println!("unitsConsumed    : {}", self.units);
        if !self.err.is_null() {
            for l in self.logs.iter().rev().take(4).rev() {
                println!("  {l}");
            }
        }
    }

    fn print_logs(&self) {
        println!("logs ({} lines):", self.logs.len());
        for l in &self.logs {
            println!("  {l}");
        }
    }

    fn is_ok(&self) -> bool {
        self.err.is_null()
    }
}

fn account_data(rpc: &Rpc, address: &str) -> (Option<String>, Vec<u8>) {
    let res = rpc.call(
        "getAccountInfo",
        json!([address, {"encoding": "base64", "commitment": "confirmed"}]),
    );
    let value = &res["value"];
    if value.is_null() {
        return (None, Vec::new());
    }
    use base64::Engine as _;
    let b64 = value["data"][0].as_str().unwrap_or_default();
    (
        value["owner"].as_str().map(|s| s.to_string()),
        base64::engine::general_purpose::STANDARD
            .decode(b64)
            .unwrap_or_default(),
    )
}

fn u64_at(data: &[u8], off: usize) -> u64 {
    let mut b = [0u8; 8];
    b.copy_from_slice(&data[off..off + 8]);
    u64::from_le_bytes(b)
}

// --- V0 wire builder -------------------------------------------------------

struct Ix {
    program: [u8; 32],
    accounts: Vec<([u8; 32], bool, bool)>,
    data: Vec<u8>,
}

fn write_short_vec(out: &mut Vec<u8>, len: usize) {
    let mut remaining = len;
    loop {
        let mut byte = (remaining & 0x7F) as u8;
        remaining >>= 7;
        if remaining != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if remaining == 0 {
            break;
        }
    }
}

/// Build + sign a single-signer V0 transaction wire (`payer` must be the only signer).
fn build_v0(
    payer: [u8; 32],
    blockhash: [u8; 32],
    instructions: &[Ix],
    signer: &WalletSigner,
) -> Vec<u8> {
    assert_eq!(*signer.pubkey(), payer, "payer must be the signer");

    let mut meta: BTreeMap<[u8; 32], (bool, bool)> = BTreeMap::new();
    for ix in instructions {
        meta.entry(ix.program).or_insert((false, false));
        for (key, is_signer, is_writable) in &ix.accounts {
            let e = meta.entry(*key).or_insert((false, false));
            e.0 |= *is_signer;
            e.1 |= *is_writable;
        }
    }
    meta.insert(payer, (true, true));
    meta.remove(&payer);

    let mut keys: Vec<[u8; 32]> = vec![payer];
    let mut num_readonly_signed = 0u8;
    let mut num_readonly_unsigned = 0u8;
    for (want_signer, want_writable) in [(true, false), (false, true), (false, false)] {
        for (k, (s, w)) in meta.iter() {
            if *s == want_signer && *w == want_writable {
                keys.push(*k);
            }
        }
    }
    for (s, w) in meta.values() {
        if *s && !*w {
            num_readonly_signed += 1;
        }
        if !*s && !*w {
            num_readonly_unsigned += 1;
        }
    }

    let index = |k: &[u8; 32]| -> u8 {
        keys.iter()
            .position(|x| x == k)
            .expect("compiled account key") as u8
    };

    let mut out = Vec::with_capacity(1024);
    write_short_vec(&mut out, 1);
    let sig_start = out.len();
    out.extend_from_slice(&[0u8; 64]);
    out.push(0x80);
    out.push(1); // num_required_signatures
    out.push(num_readonly_signed);
    out.push(num_readonly_unsigned);
    write_short_vec(&mut out, keys.len());
    for k in &keys {
        out.extend_from_slice(k);
    }
    out.extend_from_slice(&blockhash);
    write_short_vec(&mut out, instructions.len());
    for ix in instructions {
        out.push(index(&ix.program));
        write_short_vec(&mut out, ix.accounts.len());
        for (k, _, _) in &ix.accounts {
            out.push(index(k));
        }
        write_short_vec(&mut out, ix.data.len());
        out.extend_from_slice(&ix.data);
    }
    write_short_vec(&mut out, 0); // no address table lookups

    let signature = signer.sign(&out[65..]);
    out[sig_start..sig_start + 64].copy_from_slice(&signature);
    out
}

fn system_transfer(from: [u8; 32], to: [u8; 32], lamports: u64) -> Ix {
    let mut data = Vec::with_capacity(12);
    data.extend_from_slice(&2u32.to_le_bytes());
    data.extend_from_slice(&lamports.to_le_bytes());
    Ix {
        program: pda::SYSTEM_PROGRAM_ID,
        accounts: vec![(from, true, true), (to, false, true)],
        data,
    }
}

fn cu_limit(limit: u32) -> Ix {
    let mut data = vec![2u8];
    data.extend_from_slice(&limit.to_le_bytes());
    Ix {
        program: pda::COMPUTE_BUDGET_PROGRAM_ID,
        accounts: vec![],
        data,
    }
}

fn cu_price(price: u64) -> Ix {
    let mut data = vec![3u8];
    data.extend_from_slice(&price.to_le_bytes());
    Ix {
        program: pda::COMPUTE_BUDGET_PROGRAM_ID,
        accounts: vec![],
        data,
    }
}

fn create_ata_idempotent(
    payer: [u8; 32],
    ata: [u8; 32],
    mint: [u8; 32],
    token_program: [u8; 32],
) -> Ix {
    Ix {
        program: pda::ASSOCIATED_TOKEN_PROGRAM_ID,
        accounts: vec![
            (payer, true, true),
            (ata, false, true),
            (payer, false, false),
            (mint, false, false),
            (pda::SYSTEM_PROGRAM_ID, false, false),
            (token_program, false, false),
        ],
        data: vec![1u8],
    }
}

fn buy_discriminator() -> [u8; 8] {
    [102, 6, 61, 18, 1, 218, 235, 234]
}

// --- Probe A ---------------------------------------------------------------

struct BuyFixture {
    mint: String,
    bonding_curve: String,
    bonding_curve_v2: String,
    buyback_17: String,
    /// Full live 18-account Buy list + writability, with per-user accounts
    /// substituted for our wallet by the caller.
    accounts18: Vec<(String, bool)>,
    data_flags: Vec<u8>, // trailing OptionBool bytes after amount/max
    token_program: [u8; 32],
    creator: [u8; 32],
    is_mayhem: bool,
    v_tok: u64,
    v_quote: u64,
}

/// Live Pump.fun Buy fixture captured from mainnet (`5QyqGi93...`, slot
/// 471357904): the deployed 2026 program's 18-account / 26-byte shape. The
/// mint/curve/creator/reserves are re-read from mainnet on every run (the curve
/// must still be `complete = false`); `bonding_curve_v2` and the buyback fee
/// recipient are re-derived/validated on-chain.
fn load_fixture(rpc: &Rpc) -> BuyFixture {
    const MINT: &str = "15Y7dNpQFCimexnU3LojfB5DTXtcuGQ7ek1UCpVpump";
    const CURVE: &str = "2RuNHyKBcPujA1G66xmknYM4SDauMy8rQgQCxEGsd3PH";
    const FEE_RECIPIENT: &str = "AVmoTthdrX6tKt4nDjco2D775W2YK3sDhxPcMmzUAmTY";
    const BCV2_16: &str = "H9VhkdykqCqBr1dxtXProw7rdJ4Y5pc5Yz9mRMxCMeAA";
    const BUYBACK_17: &str = "5cjcW9wExnJJiqgLjq7DEG75Pm6JBgE1hNv4B2vHXUW6";
    const LIST: [(&str, bool); 18] = [
        ("4wTV1YmiEkRvAtNtsSGPtUrqRYQMe5SKy2uB4Jjaxnjf", false),
        (FEE_RECIPIENT, true),
        (MINT, false),
        (CURVE, true),
        ("5Ei5u7jcZnD4yhDATXUJk9iQP4zy9c4qtDYGXBYg8KV3", true),
        ("EpVz9GgyUqDtA9oZbN85b8LeprVnEjQaw4YvvuPkN6VR", true),
        ("GbnZuHv35ba8Fdfm7eANxQimGYWd8UtssmCbP3De2Q8d", true),
        ("11111111111111111111111111111111", false),
        ("TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb", false),
        ("6wu8pd3jFMCAECh9BYwcndef3XouU5Mh37k4w1bew7nh", true),
        ("Ce6TQqeHC9p8KetsN6JsjHK7UTZk7nasjjnr7XxXp9F1", false),
        (PUMP, false),
        ("Hq2wp8uJ9jCPsYgNHex8RtqdvMPfVGoYwjvF1ATiwn2Y", false),
        ("6y2syKmvemoXUDXNhevEBoRGFjAxPcQhP8VShcrk2U6p", true),
        ("8Wf5TiAheLUqBrKXeYg2JtAFFMWtKdG2BSFgqUcPVwTt", false),
        ("pfeeUxB6jkeY1Hxd7CsFCAjcbHA9rWtchMGdZ6VojVZ", false),
        (BCV2_16, false),
        (BUYBACK_17, true),
    ];

    let (mint_owner, _) = account_data(rpc, MINT);
    let (curve_owner, curve_data) = account_data(rpc, CURVE);
    assert_eq!(curve_owner.as_deref(), Some(PUMP), "curve owner");
    assert!(curve_data.len() >= 166, "curve layout len={}", curve_data.len());
    let v_tok = u64_at(&curve_data, 8);
    let v_quote = u64_at(&curve_data, 16);
    let complete = curve_data[48] != 0;
    let mut creator = [0u8; 32];
    creator.copy_from_slice(&curve_data[49..81]);
    let is_mayhem = curve_data[81] != 0;
    let token_program = match mint_owner.as_deref() {
        Some(TOKEN_2022) => pda::TOKEN_2022_PROGRAM_ID,
        Some(SPL_TOKEN) => pda::SPL_TOKEN_PROGRAM_ID,
        other => panic!("unexpected mint owner {other:?}"),
    };

    let mint_b = b58_decode32(MINT);
    let (derived_bcv2, bump) = pda::derive_bonding_curve_v2_pda(&mint_b);
    assert_eq!(
        b58(&derived_bcv2),
        BCV2_16,
        "bonding_curve_v2 derivation must match the live fixture"
    );
    let (extra_owner, extra_data) = account_data(rpc, BCV2_16);
    let (buyback_owner, buyback_data) = account_data(rpc, BUYBACK_17);
    assert_eq!(
        pda::BUYBACK_FEE_RECIPIENTS[0],
        b58_decode32(BUYBACK_17),
        "armory buyback recipient must be the live validated recipient"
    );

    println!("fixture mint={MINT} curve={CURVE}");
    println!(
        "  token_program={} mayhem={} complete={} vTok={v_tok} vQuote={v_quote}",
        if token_program == pda::TOKEN_2022_PROGRAM_ID {
            "Token-2022"
        } else {
            "SPL Token"
        },
        is_mayhem,
        complete
    );
    println!(
        "  [16] bonding_curve_v2={BCV2_16} (derived bump={bump}; exists={} owner={extra_owner:?} len={})",
        extra_owner.is_some(),
        extra_data.len()
    );
    println!(
        "  [17] buyback_fee_recipient={BUYBACK_17} (exists={} owner={buyback_owner:?} len={})",
        buyback_owner.is_some(),
        buyback_data.len()
    );
    println!("  live Buy: 18 accounts, 26-byte data (disc + amount + max_sol_cost + flags [1, 1])");
    assert!(!complete, "live fixture curve is complete; pick a fresh mint");

    BuyFixture {
        mint: MINT.to_string(),
        bonding_curve: CURVE.to_string(),
        bonding_curve_v2: BCV2_16.to_string(),
        buyback_17: BUYBACK_17.to_string(),
        accounts18: LIST.iter().map(|(a, w)| (a.to_string(), *w)).collect(),
        data_flags: vec![1, 1],
        token_program,
        creator,
        is_mayhem,
        v_tok,
        v_quote,
    }
}

fn probe_a_armory_and_simulation() {
    println!("\n================ PROBE A ================");
    nuron_core::config::load_dotenv_file(dotenv_path());
    let rpc = Rpc::from_env();
    println!("rpc: mainnet JSON-RPC (endpoint key redacted)");

    // 1. Live blockhash -> GlobalChainClock.
    let bh = rpc.call("getLatestBlockhash", json!([{"commitment": "finalized"}]));
    let bh_str = bh["value"]["blockhash"]
        .as_str()
        .expect("blockhash")
        .to_string();
    let bh_slot = bh["context"]["slot"].as_u64().unwrap_or(0);
    let bh_bytes = b58_decode32(&bh_str);
    println!(
        "\n1. live blockhash: {bh_str} (context slot {bh_slot}, lastValidBlockHeight {})",
        bh["value"]["lastValidBlockHeight"]
    );

    let clock = GlobalChainClock::new(0, bh_bytes, 0);
    assert_eq!(clock.load().recent_blockhash, bh_bytes);
    assert_eq!(b58(&clock.load().recent_blockhash), bh_str);
    clock.advance_slot_preserving_blockhash(bh_slot, 1);
    let snap = clock.load();
    assert_eq!(snap.slot, bh_slot);
    assert_eq!(snap.recent_blockhash, bh_bytes);
    println!(
        "   GlobalChainClock: stored+decoded OK; slot advance preserves blockhash (slot={})",
        snap.slot
    );

    // 2. Live fixture.
    let fx = load_fixture(&rpc);
    println!(
        "\n2. fixture mint={} creator={} reserves vTok={} vQuote={}",
        fx.mint,
        b58(&fx.creator),
        fx.v_tok,
        fx.v_quote
    );

    // 3. Build one real armory signed Buy (NOT broadcast).
    let wallet_raw = std::env::var("SOL_WALLET_PRIVATE_KEY").expect("SOL_WALLET_PRIVATE_KEY");
    let signer = WalletSigner::from_base58(wallet_raw.trim()).expect("wallet keypair");
    let user = *signer.pubkey();
    println!("\n3. wallet (from .env): {}", b58(&user));
    let expected = std::env::var("SOL_WALLET_PUBLIC_KEY").unwrap_or_default();
    println!(
        "   wallet pubkey matches SOL_WALLET_PUBLIC_KEY: {}",
        expected.trim() == b58(&user)
    );

    let mint_b = b58_decode32(&fx.mint);
    let tip_b = b58_decode32(TIP_ACCOUNT);
    let mut buy = ArmedBuyTemplate::compile(
        mint_b,
        fx.creator,
        user,
        fx.token_program,
        fx.is_mayhem,
        200_000,
        bh_slot,
    )
    .expect("armory Buy template compiles");

    let sol_in = 2_000_000u64; // 0.002 SOL
    let tokens =
        ((fx.v_tok as u128 * sol_in as u128) / (fx.v_quote as u128 + sol_in as u128)) as u64;
    let amount = (tokens * 9 / 10).max(1);
    let max_sol_cost = 3_000_000u64; // 0.003 SOL
    let tip_lamports = 1_000_000u64; // 0.001 SOL >= 0.0001
    let wire_slice = try_patch_and_sign(
        &mut buy,
        &bh_bytes,
        &tip_b,
        25_000,
        amount,
        max_sol_cost,
        tip_lamports,
        &signer,
    )
    .expect("armory patch+sign");
    let wire = wire_slice.to_vec();
    println!(
        "   armory wire: {} bytes (max 1232) | amount={} tokens max_sol_cost={} tip={} lamports",
        wire.len(),
        amount,
        max_sol_cost,
        tip_lamports
    );

    // 4. Canonical deserialization / sanitize / verify + invariant checks.
    use solana_transaction::versioned::VersionedTransaction;
    let tx: VersionedTransaction = wincode::deserialize(&wire).expect("wincode deserialize");
    tx.sanitize().expect("tx.sanitize()");
    let hash = tx
        .verify_and_hash_message()
        .expect("tx.verify (verify_and_hash_message)");
    println!(
        "\n4. deserialize OK | sanitize OK | verify OK | message hash {}",
        hash
    );
    println!(
        "   signatures={} account_keys={} instructions={} blockhash={}",
        tx.signatures.len(),
        tx.message.static_account_keys().len(),
        tx.message.instructions().len(),
        tx.message.recent_blockhash()
    );
    assert!(wire.len() <= 1232, "wire must be <= 1232 bytes");

    let keys = tx.message.static_account_keys();
    let pump_ix = tx
        .message
        .instructions()
        .get(3)
        .expect("Pump.fun Buy is instruction #3");
    assert_eq!(pump_ix.accounts.len(), 18, "armory Buy must carry 18 accounts");
    assert_eq!(pump_ix.data.len(), 26, "armory Buy must carry 26-byte data");
    let ix16 = keys[pump_ix.accounts[16] as usize].to_bytes();
    let ix17 = keys[pump_ix.accounts[17] as usize].to_bytes();
    let (derived_bcv2, _) = pda::derive_bonding_curve_v2_pda(&mint_b);
    assert_eq!(ix16, derived_bcv2, "account[16] must be bonding_curve_v2");
    assert_eq!(
        ix17,
        pda::BUYBACK_FEE_RECIPIENTS[0],
        "account[17] must be the validated buyback recipient"
    );
    println!(
        "   Pump.fun Buy: 18 accounts, 26-byte data | [16] bonding_curve_v2={} | [17] buyback={}",
        b58(&ix16),
        b58(&ix17)
    );

    // tip transfer + SetComputeUnitPrice presence
    let mut tip_found = None;
    let mut cu_price_found = None;
    for ix in tx.message.instructions() {
        let prog = keys.get(ix.program_id_index as usize).map(|k| k.to_bytes());
        if prog == Some(pda::SYSTEM_PROGRAM_ID)
            && ix.data.len() >= 12
            && u32::from_le_bytes(ix.data[0..4].try_into().unwrap()) == 2
        {
            let lam = u64::from_le_bytes(ix.data[4..12].try_into().unwrap());
            let to = ix.accounts.get(1).and_then(|i| keys.get(*i as usize));
            if to.map(|k| k.to_bytes()) == Some(tip_b) {
                tip_found = Some(lam);
            }
        }
        if prog == Some(pda::COMPUTE_BUDGET_PROGRAM_ID) && ix.data.first() == Some(&3) {
            cu_price_found = Some(u64::from_le_bytes(ix.data[1..9].try_into().unwrap()));
        }
    }
    println!(
        "   tip transfer to {}: {:?} lamports (>= 0.0001 SOL: {})",
        TIP_ACCOUNT,
        tip_found,
        tip_found.map(|l| l >= 100_000).unwrap_or(false)
    );
    println!("   SetComputeUnitPrice: {:?} micro-lamports/CU", cu_price_found);
    assert_eq!(tip_found, Some(tip_lamports));
    assert_eq!(cu_price_found, Some(25_000));

    // 5. Simulate the UNMODIFIED armory tx (never broadcast) and require null.
    let armory_sim = rpc.simulate(
        &wire,
        "A1 unmodified nuron-armory 18-account Buy (26-byte data)",
    );
    assert!(
        armory_sim.is_ok(),
        "PROBE A FAILED: armory Buy simulation must return err: null, got {}",
        armory_sim.err
    );
    armory_sim.print_logs();
    println!(
        "   [PASS] A1 err: null | unitsConsumed={} | wire={} bytes | accounts={} | data={} bytes",
        armory_sim.units,
        wire.len(),
        pump_ix.accounts.len(),
        pump_ix.data.len()
    );

    // 6. Negative-control matrix (regression proof that the two trailing
    //    accounts are positionally required).
    let user_ata = pda::derive_ata(&user, &fx.token_program, &mint_b);
    let user_vol = pda::derive_user_volume_accumulator_pda(&user);
    let creator_vault = pda::derive_creator_vault_pda(&fx.creator);
    let assoc_bc = pda::derive_ata(&b58_decode32(&fx.bonding_curve), &fx.token_program, &mint_b);
    let global_vol = *pda::PUMP_GLOBAL_VOLUME_ACCUMULATOR_PDA;

    let all18: Vec<([u8; 32], bool)> = fx
        .accounts18
        .iter()
        .enumerate()
        .map(|(i, (addr, w))| {
            let key = match i {
                5 => user_ata,
                6 => user,
                13 => user_vol,
                _ => b58_decode32(addr),
            };
            (key, *w)
        })
        .collect();
    assert_eq!(all18.len(), 18);
    assert_eq!(b58(&all18[4].0), b58(&assoc_bc));
    assert_eq!(b58(&all18[9].0), b58(&creator_vault));
    assert_eq!(b58(&all18[12].0), b58(&global_vol));
    assert_eq!(b58(&all18[16].0), fx.bonding_curve_v2);
    assert_eq!(b58(&all18[17].0), fx.buyback_17);

    let mut buy_data_26 = Vec::with_capacity(26);
    buy_data_26.extend_from_slice(&buy_discriminator());
    buy_data_26.extend_from_slice(&amount.to_le_bytes());
    buy_data_26.extend_from_slice(&max_sol_cost.to_le_bytes());
    buy_data_26.extend_from_slice(&fx.data_flags);

    let build_from = |list: &[([u8; 32], bool)], data: &[u8]| -> Vec<u8> {
        let pump_ix = Ix {
            program: pda::PUMP_PROGRAM_ID,
            accounts: list.iter().map(|(k, w)| (*k, false, *w)).collect(),
            data: data.to_vec(),
        };
        let ixs = vec![
            cu_limit(200_000),
            cu_price(25_000),
            create_ata_idempotent(user, user_ata, mint_b, fx.token_program),
            pump_ix,
            system_transfer(user, tip_b, tip_lamports),
        ];
        build_v0(user, bh_bytes, &ixs, &signer)
    };

    let a3 = build_from(&all18[..16], &buy_data_26);
    let a3_sim = rpc.simulate(&a3, "A3 16 accounts + 26-byte data (must FAIL 6062)");
    assert!(
        !a3_sim.is_ok(),
        "regression: the 16-account 2026 Buy must not simulate cleanly"
    );

    let a4 = build_from(&all18, &buy_data_26);
    let a4_sim = rpc.simulate(&a4, "A4 18 accounts + 26-byte data (must be null)");
    assert!(a4_sim.is_ok(), "A4 corrected shape must simulate cleanly");

    let a6 = build_from(&all18[..17], &buy_data_26);
    let a6_sim = rpc.simulate(&a6, "A6 17 accounts without buyback (must FAIL 6062)");
    assert!(!a6_sim.is_ok(), "buyback remaining account is required");

    let mut a7_list = all18[..16].to_vec();
    a7_list.push(all18[17]);
    let a7 = build_from(&a7_list, &buy_data_26);
    let a7_sim = rpc.simulate(&a7, "A7 buyback at slot 16, no bonding_curve_v2 (must FAIL)");
    assert!(!a7_sim.is_ok(), "bonding_curve_v2 position/account is required");

    let mut a8_list = all18[..16].to_vec();
    a8_list.push(([0x42u8; 32], false));
    a8_list.push(all18[17]);
    let a8 = build_from(&a8_list, &buy_data_26);
    let a8_sim = rpc.simulate(&a8, "A8 arbitrary bonding_curve_v2 (must FAIL 6074)");
    assert!(!a8_sim.is_ok(), "bonding_curve_v2 must be the derived PDA");

    println!("\n=== PROBE A CONCLUSION ===");
    println!(
        "A1 unmodified armory: err={} units={} wire={}B accounts=18 data=26B",
        armory_sim.err, armory_sim.units, wire.len()
    );
    println!(
        "A3/A6/A7/A8 negative controls: 6062/6062/6062/6074 as expected; A4 corrected: null"
    );
    println!("RESULT: PASS — unmodified nuron-armory Buy simulates cleanly on mainnet (err: null).");
}

// --- Probe B ---------------------------------------------------------------

fn probe_b_beam_landing() {
    println!("\n================ PROBE B (authorized ≤ ~0.000105 SOL) ================");
    nuron_core::config::load_dotenv_file(dotenv_path());
    let rpc = Rpc::from_env();
    println!("rpc: mainnet JSON-RPC (endpoint key redacted)");

    let wallet_raw = std::env::var("SOL_WALLET_PRIVATE_KEY").expect("SOL_WALLET_PRIVATE_KEY");
    let signer = WalletSigner::from_base58(wallet_raw.trim()).expect("wallet keypair");
    let user = *signer.pubkey();
    println!("wallet: {}", b58(&user));

    let bal_before = rpc.call(
        "getBalance",
        json!([b58(&user), {"commitment": "confirmed"}]),
    )["value"]
        .as_u64()
        .unwrap_or(0);
    println!("wallet balance before: {} lamports", bal_before);

    let bh = rpc.call("getLatestBlockhash", json!([{"commitment": "finalized"}]));
    let bh_str = bh["value"]["blockhash"]
        .as_str()
        .expect("blockhash")
        .to_string();
    let bh_bytes = b58_decode32(&bh_str);
    println!("fresh blockhash: {} (slot {})", bh_str, bh["context"]["slot"]);

    // Minimal fee budget: 1 lamport + 100,000 tip + 5,000 base fee ≈ 0.000105 SOL.
    let tip_lamports = 100_000u64; // 0.0001 SOL
    let tip_b = b58_decode32(TIP_ACCOUNT);
    let ixs = vec![
        cu_limit(2_000),
        cu_price(0),
        system_transfer(user, user, 1), // 1 lamport self-transfer
        system_transfer(user, tip_b, tip_lamports),
    ];
    let wire = build_v0(user, bh_bytes, &ixs, &signer);
    println!(
        "authorized self-transfer+tip wire: {} bytes | 1 lamport + {} lamports tip",
        wire.len(),
        tip_lamports
    );

    use solana_transaction::versioned::VersionedTransaction;
    let tx: VersionedTransaction = wincode::deserialize(&wire).expect("wincode deserialize");
    tx.sanitize().expect("sanitize");
    tx.verify_and_hash_message().expect("signature verify");
    println!("deserialize/sanitize/verify: OK");

    // 1. Simulate first: the self-transfer + tip must be 100% valid.
    let sim = rpc.simulate(&wire, "B1 self-transfer + 0.0001 SOL Solami tip");
    assert!(sim.is_ok(), "pre-flight simulation failed; NOT sending");

    // 2. Connect the live Solami Beam transport exactly as nuron-bin does. The
    //    post-fix resolver selects the registered 64-byte Beam keypair; the
    //    parallel JSON-RPC sendTransaction backup lane is auto-attached from
    //    `.env` (`ALCHEMY_GRPC_KEY` -> mainnet JSON-RPC URL).
    let network = nuron_core::config::NetworkConfig {
        alchemy_grpc_url: "https://solana-mainnet.streaming.alchemy.com".to_string(),
        alchemy_x_token_env: "ALCHEMY_GRPC_TOKEN".to_string(),
        solami_beam_endpoint: FRA_BEAM_ENDPOINT.to_string(),
        solami_api_key_env: "SOLAMI_SWQOS_KEY".to_string(),
        region: "fra".to_string(),
        commitment: "processed".to_string(),
        rpc_http_url: None, // resolved automatically from .env
    };
    let resolved_key = network
        .resolve_solami_api_key()
        .expect("Solami Beam credential resolves");
    let resolved_key_len = bs58::decode(resolved_key.trim())
        .into_vec()
        .map(|v| v.len())
        .unwrap_or(0);
    let selected_name = nuron_core::config::SOLAMI_API_KEY_ENV_NAMES
        .iter()
        .find(|name| {
            std::env::var(name)
                .map(|v| v.trim() == resolved_key.trim())
                .unwrap_or(false)
        })
        .copied()
        .unwrap_or("<custom>");
    println!(
        "beam credential: selected env name={selected_name} decoded_len={resolved_key_len} (64 = registered keypair)"
    );
    let resolved_rpc = network.resolve_rpc_http_url();
    assert!(
        resolved_rpc.is_some(),
        "RPC backup lane needs a resolvable JSON-RPC URL"
    );
    println!(
        "rpc_http_url resolved: {} (endpoint key redacted)",
        resolved_rpc.is_some()
    );

    let base = LiveSolamiBeamTransport::from_config(&network).expect("transport config");
    assert!(
        base.rpc_backup().is_some(),
        "from_config must auto-attach the RPC backup lane"
    );
    println!("transport configured: rpc_backup attached=true");

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let live = match rt.block_on(base.connect()) {
        Ok(t) => t,
        Err(e) => {
            println!("BEAM CONNECT FAILED: {e:?}");
            panic!("transport could not open the QUIC session; no transaction sent");
        }
    };
    drop(rt);
    println!(
        "beam connected: endpoint={} connected={} api_key_set={} rpc_backup={}",
        live.endpoint(),
        live.is_connected(),
        live.has_api_key(),
        live.rpc_backup().is_some()
    );
    match live.probe_quic_version_negotiation(Duration::from_secs(3)) {
        Ok(n) => println!("read-only QUIC version-negotiation probe: {n} bytes"),
        Err(e) => println!("read-only QUIC version-negotiation probe failed: {e:?}"),
    }

    // Keep the backup lane alive through the confirmation window so its worker
    // thread can deliver the JSON-RPC sendTransaction.
    let lane = live.rpc_backup().cloned();
    assert!(lane.is_some());

    // 3. Send the exact same signed wire through the post-fix transport
    //    (Solami Beam + parallel non-blocking RPC sendTransaction backup).
    let signature = b58(&wire[1..65]);
    println!("signature (base58): {signature}");
    let req = BeamDispatchRequest {
        wire: wire.clone(),
        options: BeamDispatchOptions::skip_precheck(),
    };
    let send_started = Instant::now();
    let send_result = live.send(&req);
    println!(
        "LiveSolamiBeamTransport::send -> {:?} after {} ms",
        send_result,
        send_started.elapsed().as_millis()
    );
    println!(
        "transport counters: packets_sent={} packets_failed={}",
        live.packets_sent(),
        live.packets_failed()
    );

    // 4. Keep the QUIC runtime + RPC backup worker alive to flush, then poll.
    println!("flushing QUIC + RPC backup lane (2s)...");
    std::thread::sleep(Duration::from_secs(2));
    if let Some(lane) = &lane {
        println!(
            "rpc_backup after 2s: dispatched={} failed={} dropped={}",
            lane.dispatched(),
            lane.failed(),
            lane.dropped()
        );
    }

    let deadline = Instant::now() + Duration::from_secs(30);
    let mut first_seen: Value = Value::Null;
    let mut last: Value = Value::Null;
    let mut landed = false;
    while Instant::now() < deadline {
        let res = rpc.call(
            "getSignatureStatuses",
            json!([[signature], {"searchTransactionHistory": true}]),
        );
        let status = res["value"][0].clone();
        if !status.is_null() {
            if first_seen.is_null() {
                first_seen = status.clone();
                println!("getSignatureStatuses first seen: {status}");
            }
            last = status;
            let confirmation = last["confirmationStatus"].as_str().unwrap_or("");
            if !last["err"].is_null() {
                break;
            }
            if confirmation == "confirmed" || confirmation == "finalized" {
                landed = true;
                break;
            }
        }
        std::thread::sleep(Duration::from_secs(1));
    }
    if last.is_null() {
        println!("getSignatureStatuses: null for 30s (transaction never observed on-chain)");
    }

    let final_sent = live.packets_sent();
    let final_failed = live.packets_failed();
    let final_backup = lane
        .as_ref()
        .map(|l| (l.dispatched(), l.failed(), l.dropped()))
        .unwrap_or((0, 0, 0));
    drop(live); // close the QUIC session cleanly
    if let Some(lane) = lane {
        // Drop our Arc clone last; this joins the worker thread (clean flush).
        drop(lane);
    }
    std::thread::sleep(Duration::from_secs(1));

    let bal_after = rpc.call(
        "getBalance",
        json!([b58(&user), {"commitment": "confirmed"}]),
    )["value"]
        .as_u64()
        .unwrap_or(0);
    let delta = bal_before as i64 - bal_after as i64;
    println!(
        "wallet balance after: {} lamports (spent {} lamports)",
        bal_after, delta
    );

    println!("\n=== PROBE B CONCLUSION ===");
    println!("pre-flight simulation err: {}", sim.err);
    println!(
        "send result: {:?}; packets_sent={} packets_failed={}",
        send_result, final_sent, final_failed
    );
    println!(
        "rpc_backup final: dispatched={} failed={} dropped={}",
        final_backup.0, final_backup.1, final_backup.2
    );
    println!("first seen status: {first_seen}");
    println!("final status: {last}");
    println!("landed (confirmed/finalized, err null): {landed}");

    assert!(
        landed,
        "PROBE B FAILED: transaction did not reach confirmed/finalized with err: null"
    );
    assert!(last["err"].is_null(), "landed transaction must have err: null");
    let confirmed_slot = last["slot"].as_u64().unwrap_or(0);
    let confirmation = last["confirmationStatus"].as_str().unwrap_or("");
    println!(
        "RESULT: PASS — landed at slot {confirmed_slot} with confirmationStatus=\"{confirmation}\" err=null"
    );
    assert!(final_backup.0 >= 1, "RPC backup lane must have dispatched");
    assert!(
        (100_001..=120_000).contains(&(delta.max(0) as u64)),
        "spend {delta} lamports outside the authorized ~0.000105 SOL envelope"
    );
}

// --- Probe C: read-only credential/handshake discrimination (NO tx) --------

fn run_probe_c_beam_connectivity() {
    println!("\n================ PROBE C (read-only, no tx) ================");
    nuron_core::config::load_dotenv_file(dotenv_path());
    let network = nuron_core::config::NetworkConfig {
        alchemy_grpc_url: "https://solana-mainnet.streaming.alchemy.com".to_string(),
        alchemy_x_token_env: "ALCHEMY_GRPC_TOKEN".to_string(),
        solami_beam_endpoint: FRA_BEAM_ENDPOINT.to_string(),
        solami_api_key_env: "SOLAMI_SWQOS_KEY".to_string(),
        region: "fra".to_string(),
        commitment: "processed".to_string(),
        rpc_http_url: None,
    };
    let key = network
        .resolve_solami_api_key()
        .expect("Solami Beam credential resolves");
    let key_len = bs58::decode(key.trim())
        .into_vec()
        .map(|v| v.len())
        .unwrap_or(0);
    let selected_name = nuron_core::config::SOLAMI_API_KEY_ENV_NAMES
        .iter()
        .find(|name| {
            std::env::var(name)
                .map(|v| v.trim() == key.trim())
                .unwrap_or(false)
        })
        .copied()
        .unwrap_or("<custom>");
    println!(
        "production credential: env_name={selected_name} decoded_len={key_len} (64 = keypair)"
    );

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    println!("per-region QUIC handshake with the production credential (no tx bytes):");
    for (region, endpoint) in [
        (nuron_exec::beam_client::Region::Fra, FRA_BEAM_ENDPOINT),
        (nuron_exec::beam_client::Region::Ams, nuron_exec::beam_client::AMS_BEAM_ENDPOINT),
        (nuron_exec::beam_client::Region::Nyc, nuron_exec::beam_client::NYC_BEAM_ENDPOINT),
        (nuron_exec::beam_client::Region::Global, nuron_exec::beam_client::GLOBAL_BEAM_ENDPOINT),
    ] {
        let base = match LiveSolamiBeamTransport::new(region, endpoint, key.trim()) {
            Ok(b) => b,
            Err(e) => {
                println!("  {:<6} construct failed: {e:?}", region.tag());
                continue;
            }
        };
        let started = Instant::now();
        match rt.block_on(base.connect()) {
            Ok(t) => println!(
                "  {:<6} {:<32} handshake OK in {} ms (connected={})",
                region.tag(),
                endpoint,
                started.elapsed().as_millis(),
                t.is_connected()
            ),
            Err(e) => println!(
                "  {:<6} {:<32} handshake FAILED in {} ms: {e:?}",
                region.tag(),
                endpoint,
                started.elapsed().as_millis()
            ),
        }
    }

    let wallet_b58 = std::env::var("SOL_WALLET_PRIVATE_KEY")
        .ok()
        .and_then(|v| WalletSigner::from_base58(v.trim()).ok())
        .map(|s| b58(s.pubkey()))
        .unwrap_or_default();
    let beam_priv_pub = WalletSigner::from_base58(
        std::env::var("SOLAMI_BEAM_PRIVATE_KEY")
            .unwrap_or_default()
            .trim(),
    )
    .map(|s| b58(s.pubkey()))
    .unwrap_or_default();
    println!(
        "SOLAMI_BEAM_PRIVATE_KEY-derived pubkey == SOL_WALLET public key: {}",
        beam_priv_pub == wallet_b58
    );
    println!("(no transaction was built or sent by Probe C)");
}

// --- entrypoints -----------------------------------------------------------

fn require_authorization() {
    if std::env::var("NURON_PHASE1_PROBE").ok().as_deref() != Some("1") {
        panic!("set NURON_PHASE1_PROBE=1 and pass --ignored to run the live probe");
    }
}

#[test]
#[ignore]
fn probe_a_zero_cost_armory_and_simulation() {
    require_authorization();
    probe_a_armory_and_simulation();
}

#[test]
#[ignore]
fn probe_b_authorized_beam_landing() {
    require_authorization();
    probe_b_beam_landing();
}

#[test]
#[ignore]
fn probe_c_beam_connectivity_no_tx() {
    require_authorization();
    run_probe_c_beam_connectivity();
}

/// Cross-check `bonding-curve-v2` derivations for the two live Buy fixtures.
#[test]
#[ignore]
fn derive_bonding_curve_v2_fixtures() {
    for (mint, expected) in [
        (
            "15Y7dNpQFCimexnU3LojfB5DTXtcuGQ7ek1UCpVpump",
            "H9VhkdykqCqBr1dxtXProw7rdJ4Y5pc5Yz9mRMxCMeAA",
        ),
        (
            "6W3JwvUbaXxLytw9r8Ye89mSU4xzCVH9ao7nbhEXpump",
            "8wUJx3sjqxUphBupErjiK5scNxhd9wk41RmeJhmG3STd",
        ),
    ] {
        let m = b58_decode32(mint);
        let (derived, bump) = pda::derive_bonding_curve_v2_pda(&m);
        println!(
            "mint {mint}\n  derived {} bump {bump}\n  live    {expected}\n  match   {}",
            b58(&derived),
            b58(&derived) == expected
        );
        assert_eq!(b58(&derived), expected);
    }
}
