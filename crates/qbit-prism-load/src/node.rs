//! In-process fake qbit node for the load harness.
//!
//! Started from `crates/qbit-prism-server/tests/support/fake_qbitd.rs` and
//! extended with everything a multi-block, multi-frontend load run needs: a
//! real height to hash map, a hash to parent map, strictly increasing
//! chainwork, `submitblock`, `waitfornewblock`, and an in-process way to mint
//! an external tip.

use anyhow::{Context, Result};
use axum::{extract::State, routing::post, Json, Router};
use chrono::{DateTime, Utc};
use qbit_prism_server::codec;
use serde::Serialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::{sync::Notify, task::JoinHandle};

/// The genesis hash the frontends pin at startup (`getblockhash [0]`).
pub const GENESIS: &str = "0000000000000000000000000000000000000000000000000000000000000000";
/// Height the synthetic chain starts at, so `getblockhash` has real history.
pub const START_HEIGHT: u64 = 100;
/// Rejection string a real node returns for a block that does not extend the
/// current tip. A string result is a recorded rejection for the coordinator.
pub const PARENT_MISMATCH: &str = "prev-blk-not-found";

/// How a tip came to exist.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TipOrigin {
    /// Pre-existing synthetic history.
    Bootstrap,
    /// Accepted through `submitblock`, i.e. a pool block.
    Pool,
    /// Minted in process, i.e. somebody else's block.
    External,
    /// A real node's block that is neither a recorded mint nor a recorded
    /// pool submission (#547). The fake node never produces one.
    Unattributed,
}

/// Why an external tip was minted (#547).
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MintPurpose {
    /// `--external-tips`, in warm-up.
    WarmUp,
    /// `--churn-tips`, in the churn phase.
    Churn,
    /// A real node's keepalive, so its template never ages past regtest's
    /// minimum-difficulty gap. The fake node never mints one.
    Keepalive,
    /// A fault's tip (#554): the settlement-lock fault mints one while the
    /// lock is held, so its jobs have to wait for the release.
    Fault,
}

/// Something that can put an external tip on the frontends' node.
pub trait ExternalMint: Send + Sync {
    /// The fake node mints in place and returns the tip. A real node asks its
    /// peer and returns `None`: the tip reaches the pool node later, and the
    /// report takes it from there.
    fn mint_external(&self, purpose: MintPurpose) -> Option<TipChange>;

    /// The node's tip once every mint asked of it is on that tip, and `None`
    /// while one is still on its way. A scheduled block mined before then
    /// could be on a parent the next block replaces (#638).
    fn settled_tip(&self) -> Option<String>;

    /// Whether the node has finished with `block_hash`, the display hash of
    /// a block a session submitted: it answered a `submitblock` for it, and
    /// an accepted one is on its chain. A tip minted before then can take the
    /// block's height first (#638).
    fn block_answered(&self, block_hash: &str) -> bool;

    /// Hold, or release, the mints the node asks for on its own (a real
    /// node's keepalives) while a scheduled block is due or outstanding, so
    /// none is asked for between [`ExternalMint::settled_tip`] and the
    /// block's verdict (#638). A node that mints only when asked has none.
    fn hold_keepalives(&self, _held: bool) {}
}

impl ExternalMint for NodeState {
    fn mint_external(&self, _purpose: MintPurpose) -> Option<TipChange> {
        Some(self.mint_external_block())
    }

    /// The fake node mints in place, so its tip is always settled.
    fn settled_tip(&self) -> Option<String> {
        Some(self.tip().0)
    }

    fn block_answered(&self, block_hash: &str) -> bool {
        // The submission is recorded before an accepted block becomes the
        // tip, so an accepted one is answered only once it is on the chain.
        let accepted = match self
            .submissions()
            .iter()
            .find(|record| record.block_hash == block_hash)
        {
            None => return false,
            Some(record) => record.accepted,
        };
        !accepted
            || self
                .tip_changes()
                .iter()
                .any(|change| change.hash == block_hash)
    }
}

/// A tip transition, stamped on both clocks.
#[derive(Clone, Debug)]
pub struct TipChange {
    pub hash: String,
    pub height: u64,
    pub origin: TipOrigin,
    pub monotonic: Instant,
    pub wall: DateTime<Utc>,
}

/// A template change on an unchanged tip (`--template-changes-per-minute`):
/// the node's template took another `coinbasevalue`, and nothing else moved.
/// The node's record of its own schedule, stamped on both clocks like a
/// [`TipChange`].
#[derive(Clone, Debug)]
pub struct TemplateChange {
    /// The tip the template builds on, before and after the change.
    pub tip: String,
    /// That tip's height; the template's is one more.
    pub tip_height: u64,
    /// Which change on this tip this is, from 1.
    pub on_tip: u64,
    /// Which change of the node's life this is, from 1.
    pub count: u64,
    /// The `coinbasevalue` served from this change until the next.
    pub coinbasevalue: u64,
    /// The tip's own monotonic stamp plus `on_tip` change periods.
    pub monotonic: Instant,
    /// The tip's own wall stamp plus the same offset: the monotonic schedule
    /// placed on the wall clock, not a second reading of it.
    pub wall: DateTime<Utc>,
}

/// One `submitblock` call.
#[derive(Clone, Debug, Serialize)]
pub struct SubmissionRecord {
    pub block_hash: String,
    pub parent: String,
    /// The height the block would take. `None` when it cannot be known: a
    /// real node's block on a parent the node does not hold (#547). The fake
    /// node always knows it.
    pub height: Option<u64>,
    pub accepted: bool,
    pub rejection: Option<String>,
    pub received_at: DateTime<Utc>,
    pub block_bytes: usize,
}

struct Chain {
    tip: String,
    height: u64,
    heights: Vec<String>,
    parents: HashMap<String, String>,
    chainwork: u128,
    changes: Vec<TipChange>,
}

pub struct NodeState {
    chain: std::sync::Mutex<Chain>,
    submissions: std::sync::Mutex<Vec<SubmissionRecord>>,
    tip_notify: Notify,
    bits: String,
    /// Serve [`retarget_bits`] instead of `bits` for every template.
    retarget: bool,
    /// Same-tip template changes; see [`TemplateChurn`].
    churn: TemplateChurn,
    address_prefix: String,
    rpc_calls: std::sync::Mutex<HashMap<String, u64>>,
}

/// Steps of the per-block walk, each about 0.8 percent of the mantissa.
const RETARGET_STEPS: u32 = 8;
const RETARGET_STEP_DIVISOR: u32 = 128;

/// The template bits a retargeting node serves for `height`: the base
/// mantissa lowered by a triangle wave of period 16 heights, so consecutive
/// heights always differ, the difficulty walks up for eight blocks and back
/// down for eight, and the whole walk stays within about 6.7 percent above
/// the base difficulty. Per-block retargets in production are small and in
/// both directions; what matters to the refresh path is that the scaled
/// network difficulty differs on every tip, and this guarantees it.
pub fn retarget_bits(base: &str, height: u64) -> Result<String> {
    let bits = codec::parse_u32_hex(base)?;
    let exponent = bits >> 24;
    let mantissa = bits & 0x00ff_ffff;
    let phase = u32::try_from(height % u64::from(2 * RETARGET_STEPS))?;
    let step = if phase <= RETARGET_STEPS {
        phase
    } else {
        2 * RETARGET_STEPS - phase
    };
    let lowered = mantissa - step * (mantissa / RETARGET_STEP_DIVISOR);
    anyhow::ensure!(
        (0x8000..=0x007f_ffff).contains(&lowered),
        "retarget mantissa {lowered:#x} leaves the compact encoding"
    );
    Ok(format!("{:08x}", (exponent << 24) | lowered))
}

/// The `coinbasevalue` of every template the node serves without churn, and
/// of the first template on a tip with it.
pub const BASE_COINBASE_VALUE: u64 = 5_000_000_000;
/// What one same-tip template change adds to `coinbasevalue`, in sats: fees
/// arriving in the node's mempool. Small beside the subsidy, so a payout
/// moves by a few sats and no recipient crosses a floor because of it.
pub const TEMPLATE_CHANGE_FEE_SATS: u64 = 1_000;
/// The highest `--template-changes-per-minute`: ten changes a second. A
/// frontend sees at most one changed template per poll, so a rate above its
/// poll frequency (30 a minute at the default `--blockpoll-seconds 2`)
/// already changes the template on every poll; the bound leaves room for
/// polls down to 100 ms and keeps the node's record of a long run small.
pub const MAX_TEMPLATE_CHANGES_PER_MINUTE: f64 = 600.0;

/// How the fake node's template changes while its tip does not
/// (`--template-changes-per-minute`), as a node with a busy mempool's does.
///
/// The schedule is a function of the node's monotonic clock and the instant
/// the current tip was set, and of nothing else: the `n`-th change on a tip
/// happens `n` periods after the tip's own stamp, whoever polls and however
/// often. Each change adds [`TEMPLATE_CHANGE_FEE_SATS`] to `coinbasevalue`,
/// which the server's template fingerprint covers; `previousblockhash`,
/// `height` and `bits` are the tip's and never move with it, and a new tip
/// starts again from [`BASE_COINBASE_VALUE`], its fees collected.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct TemplateChurn {
    changes_per_minute: f64,
    /// Nanoseconds between two changes; `None` without churn.
    period_nanos: Option<u128>,
}

impl TemplateChurn {
    /// No churn: one template per tip, as before the flag.
    pub const OFF: Self = Self {
        changes_per_minute: 0.0,
        period_nanos: None,
    };

    /// `changes_per_minute` changes a minute on an unchanged tip; 0 is
    /// [`TemplateChurn::OFF`]. The rate is finite, not negative and at most
    /// [`MAX_TEMPLATE_CHANGES_PER_MINUTE`] (EP-VALIDATION): this is the one
    /// check, and `cli::Args::validate` calls it.
    pub fn new(changes_per_minute: f64) -> Result<Self> {
        anyhow::ensure!(
            changes_per_minute.is_finite()
                && (0.0..=MAX_TEMPLATE_CHANGES_PER_MINUTE).contains(&changes_per_minute),
            "--template-changes-per-minute must be finite and 0..{MAX_TEMPLATE_CHANGES_PER_MINUTE}, \
             not {changes_per_minute}"
        );
        if changes_per_minute == 0.0 {
            return Ok(Self::OFF);
        }
        // At least 100 ms at the bound. A rate so small that its period
        // leaves the integer range saturates, and never changes anything.
        let period_nanos = (60.0e9 / changes_per_minute).round() as u128;
        Ok(Self {
            changes_per_minute,
            period_nanos: Some(period_nanos.max(1)),
        })
    }

    /// The rate the node runs, as it was asked for.
    pub fn changes_per_minute(&self) -> f64 {
        self.changes_per_minute
    }

    pub fn is_on(&self) -> bool {
        self.period_nanos.is_some()
    }

    /// Changes made on a tip that has been the tip for `on_tip`.
    pub fn changes_after(&self, on_tip: Duration) -> u64 {
        match self.period_nanos {
            Some(period) => u64::try_from(on_tip.as_nanos() / period).unwrap_or(u64::MAX),
            None => 0,
        }
    }

    /// How long after its tip's stamp the `n`-th change on a tip happens.
    fn offset_of(&self, n: u64) -> Option<Duration> {
        let nanos = self.period_nanos?.checked_mul(u128::from(n))?;
        u64::try_from(nanos).ok().map(Duration::from_nanos)
    }

    /// The `coinbasevalue` a template carries after `changes` on its tip.
    pub fn coinbase_value(changes: u64) -> u64 {
        BASE_COINBASE_VALUE.saturating_add(changes.saturating_mul(TEMPLATE_CHANGE_FEE_SATS))
    }
}

fn synthetic_hash(seed: &str) -> String {
    hex::encode(Sha256::digest(seed.as_bytes()))
}

impl NodeState {
    pub fn new(bits: &str, address_prefix: &str) -> Self {
        Self::with_retarget(bits, address_prefix, false)
    }

    pub fn with_retarget(bits: &str, address_prefix: &str, retarget: bool) -> Self {
        Self::with_churn(bits, address_prefix, retarget, TemplateChurn::OFF)
    }

    /// [`NodeState::with_retarget`], with same-tip template changes.
    pub fn with_churn(
        bits: &str,
        address_prefix: &str,
        retarget: bool,
        churn: TemplateChurn,
    ) -> Self {
        let mut heights = vec![GENESIS.to_owned()];
        let mut parents = HashMap::new();
        let mut previous = GENESIS.to_owned();
        for height in 1..=START_HEIGHT {
            let hash = synthetic_hash(&format!("prism-load-bootstrap-{height}"));
            parents.insert(hash.clone(), previous.clone());
            heights.push(hash.clone());
            previous = hash;
        }
        let tip = heights[START_HEIGHT as usize].clone();
        let changes = vec![TipChange {
            hash: tip.clone(),
            height: START_HEIGHT,
            origin: TipOrigin::Bootstrap,
            monotonic: Instant::now(),
            wall: Utc::now(),
        }];
        Self {
            chain: std::sync::Mutex::new(Chain {
                tip,
                height: START_HEIGHT,
                heights,
                parents,
                // Chainwork must be positive and strictly increasing for the
                // whole run: `observe_chain_view` refuses less work and refuses
                // equal work at a different tip.
                chainwork: u128::from(START_HEIGHT) + 1,
                changes,
            }),
            submissions: std::sync::Mutex::new(Vec::new()),
            tip_notify: Notify::new(),
            bits: bits.to_owned(),
            retarget,
            churn,
            address_prefix: address_prefix.to_owned(),
            rpc_calls: std::sync::Mutex::new(HashMap::new()),
        }
    }

    /// The bits `getblocktemplate` serves for a template at `height`.
    pub fn template_bits(&self, height: u64) -> String {
        if self.retarget {
            retarget_bits(&self.bits, height).expect("base bits validated at start")
        } else {
            self.bits.clone()
        }
    }

    pub fn retargets(&self) -> bool {
        self.retarget
    }

    pub fn tip(&self) -> (String, u64) {
        let chain = self.chain.lock().expect("node chain lock");
        (chain.tip.clone(), chain.height)
    }

    /// The tip, its height and the monotonic instant it was set, read
    /// together: a template's change count is counted from that instant, so
    /// it has to be the stamp of the tip the template names.
    fn tip_and_stamp(&self) -> (String, u64, Instant) {
        let chain = self.chain.lock().expect("node chain lock");
        let since = chain
            .changes
            .last()
            .expect("the bootstrap tip is a recorded change")
            .monotonic;
        (chain.tip.clone(), chain.height, since)
    }

    /// The same-tip template changes this node was opened with.
    pub fn template_churn(&self) -> TemplateChurn {
        self.churn
    }

    /// Every same-tip template change the node has made by now, in order:
    /// for each tip it has had, one change per period from that tip's stamp
    /// until the next tip replaced it, and until now on the current tip.
    /// Empty without churn. A tip change is never among them, and they add
    /// nothing to [`NodeState::tip_changes`].
    pub fn template_changes(&self) -> Vec<TemplateChange> {
        self.template_changes_until(Instant::now())
    }

    /// How many of those changes fall after `from` and at or before `to`,
    /// whatever the node has done since `to`: a tip set later adds nothing
    /// to an interval that ended before it.
    pub fn template_changes_between(&self, from: Instant, to: Instant) -> u64 {
        self.template_changes_until(to)
            .iter()
            .filter(|change| change.monotonic > from && change.monotonic <= to)
            .count() as u64
    }

    /// [`NodeState::template_changes`] as of `now` on the monotonic clock:
    /// the changes made at or before `now`, also when `now` is in the past
    /// and the node has had later tips.
    pub fn template_changes_until(&self, now: Instant) -> Vec<TemplateChange> {
        let mut made = Vec::new();
        if !self.churn.is_on() {
            return made;
        }
        let tips = self.tip_changes();
        for (index, tip) in tips.iter().enumerate() {
            // A tip set after `now` had made no change by then, and neither
            // had any tip after it.
            if tip.monotonic > now {
                break;
            }
            // A tip's changes stop where the next tip begins, or at `now`
            // when that comes first. The change whose instant is the next
            // tip's own stamp never served.
            let replaced = tips
                .get(index + 1)
                .map(|next| next.monotonic)
                .filter(|next| *next <= now);
            let lived = replaced
                .unwrap_or(now)
                .saturating_duration_since(tip.monotonic);
            let mut on_tip = self.churn.changes_after(lived);
            if replaced.is_some() && on_tip > 0 && self.churn.offset_of(on_tip) == Some(lived) {
                on_tip -= 1;
            }
            for n in 1..=on_tip {
                let Some(offset) = self.churn.offset_of(n) else {
                    break;
                };
                made.push(TemplateChange {
                    tip: tip.hash.clone(),
                    tip_height: tip.height,
                    on_tip: n,
                    count: made.len() as u64 + 1,
                    coinbasevalue: TemplateChurn::coinbase_value(n),
                    monotonic: tip.monotonic + offset,
                    // An offset is at most the tip's own lifetime, so both
                    // conversions hold; neither is allowed to panic.
                    wall: chrono::Duration::from_std(offset)
                        .ok()
                        .and_then(|offset| tip.wall.checked_add_signed(offset))
                        .unwrap_or(tip.wall),
                });
            }
        }
        made
    }

    pub fn chainwork_hex(&self) -> String {
        format!(
            "{:x}",
            self.chain.lock().expect("node chain lock").chainwork
        )
    }

    pub fn tip_changes(&self) -> Vec<TipChange> {
        self.chain.lock().expect("node chain lock").changes.clone()
    }

    pub fn submissions(&self) -> Vec<SubmissionRecord> {
        self.submissions
            .lock()
            .expect("node submission lock")
            .clone()
    }

    pub fn rpc_call_counts(&self) -> HashMap<String, u64> {
        self.rpc_calls.lock().expect("node rpc lock").clone()
    }

    /// The payout script the frontends see for one of this run's addresses.
    /// P2MR is `5220` followed by a 32-byte program (`coordinator.rs`,
    /// `authorize`).
    pub fn payout_script_hex(address: &str) -> String {
        format!("5220{}", hex::encode(Sha256::digest(address.as_bytes())))
    }

    fn advance(&self, hash: String, origin: TipOrigin) -> TipChange {
        let change = {
            let mut chain = self.chain.lock().expect("node chain lock");
            let parent = chain.tip.clone();
            chain.height += 1;
            chain.chainwork += 1;
            chain.parents.insert(hash.clone(), parent);
            chain.heights.push(hash.clone());
            chain.tip = hash.clone();
            let change = TipChange {
                hash,
                height: chain.height,
                origin,
                monotonic: Instant::now(),
                wall: Utc::now(),
            };
            chain.changes.push(change.clone());
            change
        };
        self.tip_notify.notify_waiters();
        change
    }

    /// Mint a tip that is not a pool block, so time-to-usable-work can be
    /// measured without landing anything of the pool's own.
    pub fn mint_external_block(&self) -> TipChange {
        let seed = {
            let chain = self.chain.lock().expect("node chain lock");
            format!("prism-load-external-{}-{}", chain.height + 1, chain.tip)
        };
        self.advance(synthetic_hash(&seed), TipOrigin::External)
    }

    fn submit_block(&self, block_hex: &str) -> Value {
        let Ok(block) = hex::decode(block_hex) else {
            return json!("bad-block-hex");
        };
        if block.len() < 80 {
            return json!("bad-block-length");
        }
        let header: [u8; 32] = codec::double_sha256(&block[..80]);
        let hash = codec::hash_display(&header);
        let mut parent = block[4..36].to_vec();
        parent.reverse();
        let parent = hex::encode(parent);
        let (tip, height) = self.tip();
        let accepted = parent == tip;
        let record = SubmissionRecord {
            block_hash: hash.clone(),
            parent,
            height: Some(height + 1),
            accepted,
            rejection: (!accepted).then(|| PARENT_MISMATCH.to_owned()),
            received_at: Utc::now(),
            block_bytes: block.len(),
        };
        self.submissions
            .lock()
            .expect("node submission lock")
            .push(record);
        if !accepted {
            return json!(PARENT_MISMATCH);
        }
        self.advance(hash, TipOrigin::Pool);
        Value::Null
    }

    /// Long-poll until the tip changes or the timeout expires.
    async fn wait_for_new_block(&self, timeout_ms: u64) -> Value {
        let (before, _) = self.tip();
        // `Notified` only enqueues when first polled, so enable it before the
        // second tip read: otherwise a tip change in between is missed and the
        // caller waits out the whole timeout.
        let waiter = self.tip_notify.notified();
        tokio::pin!(waiter);
        waiter.as_mut().enable();
        let (after, height) = self.tip();
        if after != before {
            return json!({"hash": after, "height": height});
        }
        let _ = tokio::time::timeout(Duration::from_millis(timeout_ms.min(120_000)), waiter).await;
        let (hash, height) = self.tip();
        json!({"hash": hash, "height": height})
    }

    /// Answer one JSON-RPC request. The id is echoed exactly, `result` is
    /// always present, and an unknown method is answered with -32601, as
    /// `crates/qbit-prism-server/src/rpc.rs` requires.
    pub async fn handle(&self, request: &Value) -> Value {
        let method = request["method"].as_str().unwrap_or("").to_owned();
        *self
            .rpc_calls
            .lock()
            .expect("node rpc lock")
            .entry(method.clone())
            .or_insert(0) += 1;
        let params = &request["params"];
        // `curtime` is generated per call so a long phase cannot age the
        // template past `PRISM_TEMPLATE_MAX_AGE_SECONDS`.
        let now = Utc::now().timestamp();
        let (tip, height, tip_since) = self.tip_and_stamp();
        let result = match method.as_str() {
            "getblockchaininfo" => json!({
                "chain": "test",
                "initialblockdownload": false,
                "blocks": height,
                "headers": height,
                "bestblockhash": tip,
                "chainwork": self.chainwork_hex(),
            }),
            "getnetworkinfo" => json!({ "connections": 2 }),
            "getbestblockhash" => json!(tip),
            "getblocktemplate" => json!({
                "height": height + 1,
                // The tip's own value without churn; with it, one fee step
                // per change period since this tip was set.
                "coinbasevalue": TemplateChurn::coinbase_value(
                    self.churn.changes_after(tip_since.elapsed()),
                ),
                "previousblockhash": tip,
                "version": 0x2000_0000u32,
                "bits": self.template_bits(height + 1),
                "curtime": now,
                "mintime": now - 1,
                "transactions": [],
            }),
            "getblockhash" => {
                let requested = params[0].as_u64();
                let chain = self.chain.lock().expect("node chain lock");
                match requested.and_then(|h| chain.heights.get(h as usize)) {
                    Some(hash) => json!(hash),
                    None => {
                        return json!({
                            "id": request["id"], "result": Value::Null,
                            "error": {"code": -8, "message": "Block height out of range"}
                        })
                    }
                }
            }
            "getblockheader" => {
                let requested = params[0].as_str().unwrap_or_default();
                let chain = self.chain.lock().expect("node chain lock");
                match chain.parents.get(requested) {
                    Some(parent) => json!({"previousblockhash": parent}),
                    // Genesis has no parent; the coordinator reads the field
                    // with `unwrap_or_default`.
                    None => json!({}),
                }
            }
            "validateaddress" => {
                let address = params[0].as_str().unwrap_or_default();
                if address.starts_with(&self.address_prefix) {
                    json!({"isvalid": true, "scriptPubKey": Self::payout_script_hex(address)})
                } else {
                    json!({ "isvalid": false })
                }
            }
            "submitblock" => self.submit_block(params[0].as_str().unwrap_or_default()),
            "waitfornewblock" => {
                self.wait_for_new_block(params[0].as_u64().unwrap_or(5_000))
                    .await
            }
            // A `--ctv-settlement` frontend (#548) reads the relay floor from
            // `getmempoolinfo` for every fanout fee policy it builds, and its
            // explicit market rate (`frontend::apply_ctv_settlement`) is held
            // to it: 0.00001 per kvB is 1,000 bits per 1,000 weight, the rate
            // it pins. `estimatesmartfee` is read only by a frontend without
            // an explicit rate, which the harness never launches.
            "estimatesmartfee" => json!({"feerate": "0.00001"}),
            "getmempoolinfo" => json!({"minrelaytxfee": "0.00001", "mempoolminfee": "0.00001"}),
            _ => {
                return json!({
                    "id": request["id"], "result": Value::Null,
                    "error": {"code": -32601, "message": "unexpected RPC"}
                })
            }
        };
        json!({"id": request["id"], "result": result, "error": Value::Null})
    }
}

/// A running fake node.
pub struct FakeNode {
    pub url: String,
    pub state: Arc<NodeState>,
    task: JoinHandle<()>,
}

impl Drop for FakeNode {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl FakeNode {
    pub async fn open(bits: &str, address_prefix: &str) -> Result<Self> {
        Self::open_with_retarget(bits, address_prefix, false).await
    }

    /// [`FakeNode::open`], serving per-height [`retarget_bits`] when asked.
    /// The base bits are checked against the walk before anything listens.
    pub async fn open_with_retarget(
        bits: &str,
        address_prefix: &str,
        retarget: bool,
    ) -> Result<Self> {
        Self::open_with_churn(bits, address_prefix, retarget, TemplateChurn::OFF).await
    }

    /// [`FakeNode::open_with_retarget`], with same-tip template changes.
    pub async fn open_with_churn(
        bits: &str,
        address_prefix: &str,
        retarget: bool,
        churn: TemplateChurn,
    ) -> Result<Self> {
        if retarget {
            for height in 0..2 * u64::from(RETARGET_STEPS) {
                retarget_bits(bits, height)?;
            }
        }
        let state = Arc::new(NodeState::with_churn(bits, address_prefix, retarget, churn));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .context("bind fake node listener")?;
        let url = format!("http://{}/", listener.local_addr()?);
        let app = Router::new()
            .route("/", post(answer))
            .with_state(state.clone());
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        Ok(Self { url, state, task })
    }
}

async fn answer(State(state): State<Arc<NodeState>>, Json(request): Json<Value>) -> Json<Value> {
    Json(state.handle(&request).await)
}
