//! Mempool entry methods, and transaction and block submission.

use std::{
    collections::{BTreeSet, HashSet},
    sync::PoisonError,
};

use bitcoin::{Block, OutPoint, ScriptBuf, Transaction, Txid, consensus::deserialize};
use rbtc::{
    chainstate::is_unspendable,
    inbound::{BlockSubmission, InboundDataSource, TestAcceptResult},
    transaction_admission::{MAX_PACKAGE_TRANSACTIONS, MempoolEntry, TransactionAdmissionPool},
    utxo::OutPointKey,
};
use serde_json::{Map, Value, json};
use tokio::sync::oneshot;

use super::{
    super::bounded_reject_reason,
    Chain, LocalRpcOperatorError, NodeRpcOperator, Params, RpcResult, STORAGE, array, boolean,
    error, hash, string,
    transaction::{amount, btc, decode_transaction, has_valid_ops, hex_or},
};

const NOT_IN_MEMPOOL: LocalRpcOperatorError = error(-5, "Transaction not in mempool");

/// Core's `entryToJSON`. Whether a peer has requested the transaction yet is
/// not recorded here, so `unbroadcast` is left out.
fn entry_json(entry: &MempoolEntry) -> Value {
    let inputs = entry.transaction.input.iter();
    let depends = inputs
        .map(|input| input.previous_output.txid)
        .filter(|parent| entry.ancestors.contains(parent))
        .collect::<BTreeSet<_>>();
    json!({
        "vsize": entry.policy_vsize,
        "weight": entry.transaction.weight().to_wu(),
        "time": entry.admitted_at,
        "height": entry.admitted_height,
        "descendantcount": entry.descendants.len(),
        "descendantsize": entry.descendant_vbytes,
        "ancestorcount": entry.ancestors.len(),
        "ancestorsize": entry.ancestor_vbytes,
        "wtxid": entry.wtxid,
        "chunkweight": entry.chunk_weight,
        "fees": {
            "base": btc(entry.fee_sats),
            // This node has no fee deltas.
            "modified": btc(entry.fee_sats),
            "ancestor": btc(entry.ancestor_fee_sats),
            "descendant": btc(entry.descendant_fee_sats),
            "chunk": btc(entry.chunk_fee_sats),
        },
        "depends": depends,
        "spentby": entry.children,
        "bip125-replaceable": entry.signals_replacement,
    })
}

pub(super) fn get_entry(node: &NodeRpcOperator, params: &Params<'_>) -> RpcResult {
    let txid = hash(params.required(0)?)?;
    let entry = node.with_pool(|pool| pool.describe(txid));
    entry.as_ref().map(entry_json).ok_or(NOT_IN_MEMPOOL)
}

/// Lists one side of a transaction's relatives. A cluster holds at most 64.
pub(super) fn get_relatives(
    node: &NodeRpcOperator,
    params: &Params<'_>,
    side: fn(MempoolEntry) -> BTreeSet<Txid>,
) -> RpcResult {
    let txid: Txid = hash(params.required(0)?)?;
    let verbose = params.get(1).map_or(Ok(false), boolean)?;
    node.with_pool(|pool| {
        let mut relatives = side(pool.describe(txid).ok_or(NOT_IN_MEMPOOL)?);
        relatives.remove(&txid);
        if !verbose {
            return Ok(json!(relatives));
        }
        let entries = relatives.iter().map(|txid| {
            let entry = pool.describe(*txid).ok_or(NOT_IN_MEMPOOL)?;
            Ok((txid.to_string(), entry_json(&entry)))
        });
        entries.collect::<RpcResult<Map<_, _>>>().map(Value::Object)
    })
}

/// The caller's bounds on the feerate, in satoshis per 1000 virtual bytes, and
/// on the value of one unspendable output.
fn limits(params: &Params<'_>) -> RpcResult<(u64, u64)> {
    let rate = params.get(1).map(amount).transpose()?;
    let rate = rate.map_or(10_000_000, bitcoin::Amount::to_sat);
    if rate >= 100_000_000 {
        return Err(error(
            -8,
            "Fee rates larger than or equal to 1BTC/kvB are not accepted",
        ));
    }
    let burn = params.get(2).map(amount).transpose()?;
    Ok((rate, burn.map_or(0, bitcoin::Amount::to_sat)))
}

fn exceeds_rate(result: &TestAcceptResult, rate: u64) -> bool {
    let measured = result.fee_sats.zip(result.vsize);
    // A zero bound means no bound, as in Core.
    rate != 0
        && measured
            .is_some_and(|(fee, vsize)| u128::from(fee) * 1_000 > u128::from(rate) * vsize as u128)
}

fn submitted(value: &Value, max_burn: u64) -> RpcResult<Transaction> {
    const FAILED: &str = "TX decode failed. Make sure the tx has at least one input.";
    let transaction = decode_transaction(&hex_or(value, FAILED)?, None)
        .filter(|transaction| !transaction.input.is_empty())
        .ok_or(error(-22, FAILED))?;
    let burns = |script: &ScriptBuf| is_unspendable(script) || !has_valid_ops(script);
    let mut outputs = transaction.output.iter();
    if outputs.any(|output| output.value.to_sat() > max_burn && burns(&output.script_pubkey)) {
        return Err(error(
            -25,
            "Unspendable output exceeds maximum configured by user (maxburnamount)",
        ));
    }
    Ok(transaction)
}

/// Checks the transaction against the live mempool, then queues it for the
/// normal admission path, which decides again on its own.
pub(super) fn send_raw_transaction(node: &NodeRpcOperator, params: &Params<'_>) -> RpcResult {
    let (rate, max_burn) = limits(params)?;
    let transaction = submitted(params.required(0)?, max_burn)?;
    let chain = node.submission_chain()?;
    let txid = transaction.compute_txid();
    if node.pooled(&txid).is_some() {
        return Ok(json!(txid));
    }
    if chain.has_unspent_output(&transaction)? {
        return Err(error(-27, "Transaction outputs already in utxo set"));
    }
    for input in &transaction.input {
        // Admission below refuses a coinbase by name.
        if !transaction.is_coinbase()
            && node
                .previous_output(&chain, input.previous_output)?
                .is_none()
        {
            return Err(error(-25, "bad-txns-inputs-missingorspent"));
        }
    }
    let results = chain.source.test_accept(vec![transaction.clone()]);
    let results = results.map_err(|_| STORAGE)?;
    let result = results.first().ok_or(STORAGE)?;
    if !result.allowed {
        return Err(error(
            -26,
            "Transaction was rejected; testmempoolaccept gives the reason",
        ));
    }
    if exceeds_rate(result, rate) {
        return Err(error(
            -25,
            "Fee exceeds maximum configured by user (maxfeerate)",
        ));
    }
    enqueue(chain.source.as_ref(), transaction)?;
    Ok(json!(txid))
}

fn enqueue(source: &dyn InboundDataSource, transaction: Transaction) -> RpcResult<()> {
    let queued = source.submit_transaction(transaction);
    // The queue refuses only what it already holds or what is not standard,
    // and the check before has excluded the latter.
    queued.map(|_| ()).map_err(|_| STORAGE)
}

/// Core's `IsChildWithParentsTree`: the last transaction spends every other
/// one, and those do not spend each other.
fn is_child_with_parents(package: &[Transaction]) -> bool {
    let Some((child, parents)) = package.split_last() else {
        return false;
    };
    let spent = |transaction: &Transaction| {
        let inputs = transaction.input.iter();
        inputs
            .map(|input| input.previous_output.txid)
            .collect::<HashSet<_>>()
    };
    let txids = parents
        .iter()
        .map(Transaction::compute_txid)
        .collect::<HashSet<_>>();
    txids.len() == parents.len()
        && txids.is_subset(&spent(child))
        && parents
            .iter()
            .all(|parent| txids.is_disjoint(&spent(parent)))
}

/// As `send_raw_transaction`, for one child with its unconfirmed parents. The
/// package is taken as a whole or not at all.
pub(super) fn submit_package(node: &NodeRpcOperator, params: &Params<'_>) -> RpcResult {
    let values = array(params.required(0)?)?;
    if !(1..=MAX_PACKAGE_TRANSACTIONS).contains(&values.len()) {
        return Err(error(
            -8,
            "Array must contain between 1 and 25 transactions.",
        ));
    }
    let (rate, max_burn) = limits(params)?;
    let package = values
        .iter()
        .map(|value| submitted(value, max_burn))
        .collect::<RpcResult<Vec<_>>>()?;
    if package.len() > 1 && !is_child_with_parents(&package) {
        return Err(error(
            -25,
            "package topology disallowed. not child-with-parents or parents depend on each other.",
        ));
    }
    let chain = node.submission_chain()?;
    let mut results = Map::new();
    let mut new = Vec::new();
    for transaction in package {
        let wtxid = transaction.compute_wtxid();
        let txid = transaction.compute_txid();
        let Some(entry) = node.with_pool(|pool| pool.describe(txid)) else {
            new.push(transaction);
            continue;
        };
        let entry = if entry.wtxid == wtxid {
            let fees = json!({"base": btc(entry.fee_sats)});
            json!({"txid": txid, "vsize": entry.policy_vsize, "fees": fees})
        } else {
            json!({"txid": txid, "other-wtxid": entry.wtxid})
        };
        results.insert(wtxid.to_string(), entry);
    }
    let mut accepted = true;
    if !new.is_empty() {
        let tested = chain.source.test_accept(new.clone());
        for result in tested.map_err(|_| STORAGE)? {
            let refusal = if exceeds_rate(&result, rate) {
                Some("max feerate exceeded".to_owned())
            } else {
                result.reject_reason
            };
            accepted &= result.allowed && refusal.is_none();
            let entry = if let Some(reason) = refusal {
                json!({"txid": result.txid, "error": bounded_reject_reason(&reason)})
            } else {
                let fee = result.fee_sats.ok_or(STORAGE)?;
                json!({"txid": result.txid, "vsize": result.vsize, "fees": {"base": btc(fee)}})
            };
            results.insert(result.wtxid.to_string(), entry);
        }
    }
    let mut replaced = BTreeSet::new();
    if accepted {
        replaced = node.with_pool(|pool| pool.conflicts(&new));
        // The child first: a drain in between then keeps it as an orphan
        // instead of refusing a parent that pays too little on its own.
        for transaction in new.into_iter().rev() {
            enqueue(chain.source.as_ref(), transaction)?;
        }
    }
    Ok(json!({
        "package_msg": if accepted { "success" } else { "transaction failed" },
        "tx-results": results,
        "replaced-transactions": replaced,
    }))
}

impl Chain {
    fn has_unspent_output(&self, transaction: &Transaction) -> RpcResult<bool> {
        let txid = transaction.compute_txid();
        for vout in (0..).take(transaction.output.len()) {
            let outpoint = OutPointKey::from(OutPoint::new(txid, vout));
            if self.source.utxo(outpoint).map_err(|_| STORAGE)?.is_some() {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

/// What became of a submitted block: a verdict to wait for, or BIP22's answer.
enum Submitted {
    Queued(oneshot::Receiver<Result<(), String>>),
    Answered(Value),
}

impl NodeRpcOperator {
    pub(in crate::node) fn with_pool<T>(
        &self,
        read: impl FnOnce(&TransactionAdmissionPool) -> T,
    ) -> T {
        read(
            &self
                .transaction_pool
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
        )
    }

    /// The queue behind this feeds ordinary relay, which cannot keep the
    /// origin of a transaction private.
    fn submission_chain(&self) -> RpcResult<Chain> {
        if self.private_broadcast {
            return Err(error(
                -32041,
                "Raw transaction submission is disabled with private broadcast; use the wallet PSBT broadcast endpoint",
            ));
        }
        self.chain()
    }

    fn queue_block(&self, params: &Params<'_>) -> RpcResult<Submitted> {
        let raw = params.required(0)?;
        let decoded = hex_or(raw, "Block decode failed")?;
        let block: Block = deserialize(&decoded).map_err(|_| error(-22, "Block decode failed"))?;
        if self.chain()?.find(block.block_hash()).is_ok() {
            return Ok(Submitted::Answered(json!("duplicate")));
        }
        match self.submit_block_for_verdict(&json!([raw])) {
            Ok(queued) => match queued.submission {
                BlockSubmission::Queued(verdict) => Ok(Submitted::Queued(verdict)),
                BlockSubmission::Duplicate => Ok(Submitted::Answered(json!("duplicate"))),
                BlockSubmission::Full => Err(error(-32040, "Block submission queue is full")),
            },
            // BIP22 returns the reason of an invalid block as the result.
            Err(rejected) if rejected.code == -25 => {
                Ok(Submitted::Answered(json!(rejected.message)))
            }
            Err(error) => Err(error),
        }
    }

    /// Core's `submitblock`: null for a connected block, else the reason.
    pub(in crate::node) async fn submit_block(&self, params: &Value) -> RpcResult {
        let params = Params::new(params, 2)?;
        params.get(1).map(string).transpose()?;
        match self.queue_block(&params)? {
            Submitted::Answered(answer) => Ok(answer),
            Submitted::Queued(verdict) => match verdict.await {
                Ok(Ok(())) => Ok(Value::Null),
                Ok(Err(reason)) if reason.starts_with("unknown parent") => {
                    Ok(json!("prev-blk-not-found"))
                }
                Ok(Err(reason)) if reason.starts_with("duplicate header") => Ok(json!("duplicate")),
                Ok(Err(reason)) => Ok(json!(bounded_reject_reason(&reason))),
                Err(_) => Err(error(
                    -32603,
                    "The node stopped before the block was decided",
                )),
            },
        }
    }
}

/// The synchronous dispatcher cannot wait for the verdict.
pub(super) fn submit_block_without_waiting(
    node: &NodeRpcOperator,
    params: &Params<'_>,
) -> RpcResult {
    Ok(match node.queue_block(params)? {
        Submitted::Answered(answer) => answer,
        Submitted::Queued(_) => json!("inconclusive"),
    })
}
