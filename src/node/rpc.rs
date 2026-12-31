//! Bitcoin Core RPC methods answered from state the node already holds.
//!
//! Names, parameters, result fields and error codes follow Bitcoin Core 31.
//! Error texts are fixed strings, so a caller's input is never echoed back.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    str::FromStr,
    sync::{Arc, MutexGuard, PoisonError, RwLock, RwLockReadGuard},
    time::Instant,
};

use bitcoin::{
    Block, BlockHash, CompactTarget, MerkleBlock, Network, OutPoint, Target, Txid,
    block::Header,
    consensus::{deserialize, serialize},
    constants::genesis_block,
    hashes::Hash,
    hex::{DisplayHex, FromHex},
};
use rbtc::{
    api::{ExplorerIndex, LocalRpcOperatorError},
    blockchain::block_subsidy_with_interval,
    chainstate::is_unspendable,
    deployments::{
        DeploymentConfig, block_deployment_context_with_config, deployment_info, halving_interval,
        is_bip30_exception,
    },
    headers::{HeaderDag, HeaderInfo},
    inbound::InboundDataSource,
    utxo::Utxo,
};
use serde_json::{Value, json};

use super::{NodeRpcOperator, RuntimeControl, unix_time};

mod mempool;
mod net;
mod psbt;
pub(super) mod transaction;
mod util;

type RpcResult<T = Value> = Result<T, LocalRpcOperatorError>;
type Handler = fn(&NodeRpcOperator, &Params<'_>) -> RpcResult;

/// Method name, largest accepted parameter count, and handler.
pub(super) const CORE_RPC_METHODS: &[(&str, usize, Handler)] = &[
    ("analyzepsbt", 1, |_, params| psbt::analyze_psbt(params)),
    ("clearbanned", 0, |node, _| net::clear_banned(node)),
    ("combinepsbt", 1, |_, params| psbt::combine_psbt(params)),
    (
        "combinerawtransaction",
        1,
        transaction::combine_raw_transaction,
    ),
    ("converttopsbt", 3, |_, params| {
        psbt::convert_to_psbt(params)
    }),
    ("createpsbt", 5, psbt::create_psbt),
    ("createmultisig", 3, util::create_multisig),
    (
        "createrawtransaction",
        5,
        transaction::create_raw_transaction,
    ),
    ("decodepsbt", 1, psbt::decode_psbt),
    (
        "decoderawtransaction",
        2,
        transaction::decode_raw_transaction,
    ),
    ("decodescript", 1, transaction::decode_script),
    ("deriveaddresses", 2, util::derive_addresses),
    ("disconnectnode", 1, net::disconnect_node),
    ("finalizepsbt", 2, |_, params| psbt::finalize_psbt(params)),
    ("getaddednodeinfo", 1, net::get_added_node_info),
    ("getaddrmaninfo", 0, |node, _| net::get_addrman_info(node)),
    ("getbestblockhash", 0, |node, _| {
        Ok(json!(node.status.response().execution.hash))
    }),
    ("getblockcount", 0, |node, _| {
        Ok(json!(node.status.response().execution.height))
    }),
    ("getblockstats", 2, |node, params| {
        get_block_stats(&node.chain()?, params)
    }),
    ("getchaintips", 0, |node, _| get_chain_tips(&node.chain()?)),
    ("getchaintxstats", 2, |node, params| {
        get_chain_tx_stats(&node.chain()?, params)
    }),
    ("getconnectioncount", 0, |node, _| {
        Ok(json!(node.connection_count()))
    }),
    ("getdeploymentinfo", 1, |node, params| {
        get_deployment_info(&node.chain()?, params)
    }),
    ("getdescriptorinfo", 1, util::get_descriptor_info),
    ("getdifficulty", 0, |node, _| {
        let chain = node.chain()?;
        Ok(json!(chain.at(chain.height)?.header.difficulty_float()))
    }),
    ("getmemoryinfo", 1, |_, params| get_memory_info(params)),
    ("getmempoolancestors", 2, |node, params| {
        mempool::get_relatives(node, params, |entry| entry.ancestors)
    }),
    ("getmempooldescendants", 2, |node, params| {
        mempool::get_relatives(node, params, |entry| entry.descendants)
    }),
    ("getmempoolentry", 1, mempool::get_entry),
    ("getmininginfo", 0, |node, _| node.get_mining_info()),
    ("getnettotals", 0, |node, _| net::get_net_totals(node)),
    ("getnetworkhashps", 2, |node, params| {
        let blocks = params.get(0).map_or(Ok(120), integer)?;
        let height = params.get(1).map_or(Ok(-1), integer)?;
        network_hash_ps(&node.chain()?, blocks, height)
    }),
    ("getnodeaddresses", 2, net::get_node_addresses),
    ("getrawtransaction", 3, transaction::get_raw_transaction),
    ("getrpcinfo", 0, |node, _| Ok(get_rpc_info(node))),
    ("gettxoutproof", 2, |node, params| {
        get_tx_out_proof(&node.chain()?, params)
    }),
    ("joinpsbts", 1, |_, params| psbt::join_psbts(params)),
    ("ping", 0, |node, _| {
        net::ping(node);
        Ok(Value::Null)
    }),
    ("sendrawtransaction", 3, mempool::send_raw_transaction),
    ("submitblock", 2, mempool::submit_block_without_waiting),
    ("submitpackage", 3, mempool::submit_package),
    ("uptime", 0, |node, _| {
        Ok(json!(node.status.started.elapsed().as_secs()))
    }),
    ("utxoupdatepsbt", 1, psbt::utxo_update_psbt),
    ("validateaddress", 1, util::validate_address),
    ("verifymessage", 3, util::verify_message),
    ("verifytxoutproof", 1, |node, params| {
        verify_tx_out_proof(&node.chain()?, params)
    }),
];

/// Lists one command in `getrpcinfo` for as long as it lives.
pub(super) struct ActiveCommand<'a>(&'a RuntimeControl, u64);

impl<'a> ActiveCommand<'a> {
    pub(super) fn start(control: &'a RuntimeControl, method: &str) -> Self {
        let mut active = control.active_commands();
        let id = active.last_key_value().map_or(0, |(id, _)| id + 1);
        active.insert(id, (method.to_owned(), Instant::now()));
        Self(control, id)
    }
}

impl Drop for ActiveCommand<'_> {
    fn drop(&mut self) {
        self.0.active_commands().remove(&self.1);
    }
}

impl RuntimeControl {
    fn active_commands(&self) -> MutexGuard<'_, BTreeMap<u64, (String, Instant)>> {
        let active = self.active_commands.lock();
        active.unwrap_or_else(PoisonError::into_inner)
    }
}

/// The log destination is not kept after the start, so `logpath` is left out.
fn get_rpc_info(node: &NodeRpcOperator) -> Value {
    let active = node.runtime_control.active_commands();
    let commands = active.values().map(|(method, start)| {
        let duration = u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX);
        json!({"method": method, "duration": duration})
    });
    json!({"active_commands": commands.collect::<Vec<_>>()})
}

const fn error(code: i64, message: &'static str) -> LocalRpcOperatorError {
    LocalRpcOperatorError { code, message }
}

const INVALID_PARAMS: LocalRpcOperatorError = error(-32602, "Invalid params");
const WRONG_COUNT: LocalRpcOperatorError = error(-1, "Wrong number of parameters");
const WRONG_TYPE: LocalRpcOperatorError = error(
    -3,
    "JSON value is not of the expected type for this parameter",
);
const NOT_READY: LocalRpcOperatorError = error(-28, "Node data is not ready");
const BLOCK_NOT_FOUND: LocalRpcOperatorError = error(-5, "Block not found");
const STORAGE: LocalRpcOperatorError = error(-32020, "Node storage failure");

/// Positional parameters; a JSON null means the parameter was left out.
pub(super) struct Params<'a>(&'a [Value]);

impl<'a> Params<'a> {
    fn new(params: &'a Value, maximum: usize) -> RpcResult<Self> {
        match params {
            Value::Null => Ok(Self(&[])),
            Value::Array(values) if values.len() <= maximum => Ok(Self(values)),
            Value::Array(_) => Err(WRONG_COUNT),
            _ => Err(INVALID_PARAMS),
        }
    }

    fn get(&self, index: usize) -> Option<&'a Value> {
        self.0.get(index).filter(|value| !value.is_null())
    }

    fn required(&self, index: usize) -> RpcResult<&'a Value> {
        let value = self.0.get(index).ok_or(WRONG_COUNT)?;
        Some(value)
            .filter(|value| !value.is_null())
            .ok_or(WRONG_TYPE)
    }
}

fn string(value: &Value) -> RpcResult<&str> {
    value.as_str().ok_or(WRONG_TYPE)
}

fn integer(value: &Value) -> RpcResult<i64> {
    value.as_i64().ok_or(if value.is_number() {
        error(-1, "JSON integer out of range")
    } else {
        WRONG_TYPE
    })
}

fn boolean(value: &Value) -> RpcResult<bool> {
    value.as_bool().ok_or(WRONG_TYPE)
}

fn array(value: &Value) -> RpcResult<&Vec<Value>> {
    value.as_array().ok_or(WRONG_TYPE)
}

fn hash<T: FromStr>(value: &Value) -> RpcResult<T> {
    string(value)?
        .parse()
        .map_err(|_| error(-8, "Hash must be a hexadecimal string of 64 characters"))
}

fn hex(value: &Value) -> RpcResult<Vec<u8>> {
    Vec::from_hex(string(value)?)
        .ok()
        .filter(|bytes| !bytes.is_empty())
        .ok_or(error(-8, "Parameter must be a hexadecimal string"))
}

/// One consistent read view: the executed tip and its header chain.
struct Chain {
    source: Arc<dyn InboundDataSource>,
    headers: Arc<RwLock<HeaderDag>>,
    deployments: DeploymentConfig,
    height: u32,
}

impl Chain {
    fn headers(&self) -> RwLockReadGuard<'_, HeaderDag> {
        self.headers.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn at(&self, height: u32) -> RpcResult<HeaderInfo> {
        self.headers().active_header_at(height).ok_or(STORAGE)
    }

    /// Resolves an executed active-chain block; others are not kept here.
    fn find(&self, hash: BlockHash) -> RpcResult<HeaderInfo> {
        let headers = self.headers();
        headers
            .active_height_of(hash)
            .filter(|height| *height <= self.height)
            .and_then(|height| headers.active_header_at(height))
            .ok_or(BLOCK_NOT_FOUND)
    }

    fn median_time(&self, hash: BlockHash) -> RpcResult<u32> {
        self.headers().median_time_past(hash).ok_or(STORAGE)
    }

    fn block(&self, hash: BlockHash) -> RpcResult<Block> {
        // The genesis block is fixed, so it is not stored.
        let genesis = genesis_block(self.deployments.network());
        if hash == genesis.block_hash() {
            return Ok(genesis);
        }
        let raw = self.source.block(hash).map_err(|_| STORAGE)?;
        let raw = raw.ok_or(error(-1, "Block not available (pruned data)"))?;
        deserialize(&raw).map_err(|_| STORAGE)
    }

    fn spent(&self, hash: BlockHash) -> RpcResult<HashMap<OutPoint, Utxo>> {
        if self.headers().active_height_of(hash) == Some(0) {
            return Ok(HashMap::new());
        }
        self.source
            .block_spent(hash)
            .map_err(|_| STORAGE)?
            .ok_or(error(-1, "Undo data not available (pruned data)"))
    }

    fn transaction_count(&self, height: u32) -> RpcResult<Option<u32>> {
        let Some(explorer) = self.source.explorer() else {
            return Ok(None);
        };
        let block = explorer.block(height).map_err(|_| STORAGE)?;
        Ok(block.map(|block| block.transaction_count))
    }

    /// Block holding a confirmed transaction, from the explorer index.
    fn confirming_block(&self, txid: Txid) -> RpcResult<Option<HeaderInfo>> {
        let Some(explorer) = self.source.explorer() else {
            return Ok(None);
        };
        explorer
            .transaction(&txid.to_string())
            .map_err(|_| STORAGE)?
            .and_then(|transaction| transaction.confirmed_height)
            .filter(|height| *height <= self.height)
            .map(|height| self.at(height))
            .transpose()
    }
}

impl NodeRpcOperator {
    pub(super) fn execute_core(&self, method: &str, params: &Value) -> Option<RpcResult> {
        let (_, maximum, handler) = CORE_RPC_METHODS.iter().find(|(name, ..)| *name == method)?;
        Some(Params::new(params, *maximum).and_then(|params| handler(self, &params)))
    }

    fn chain(&self) -> RpcResult<Chain> {
        let source = self.source.as_ref().ok_or(NOT_READY)?;
        let source = source.current().map_err(|_| NOT_READY)?;
        let (headers, deployments) = source.template_source().ok_or(NOT_READY)?;
        let height = source.start_height().map_err(|_| STORAGE)?;
        Ok(Chain {
            source,
            headers,
            deployments,
            height,
        })
    }

    fn network(&self) -> RpcResult<Network> {
        self.status.response().network.parse().map_err(|_| STORAGE)
    }

    fn connection_count(&self) -> u64 {
        let inbound = self.status.inbound.as_ref();
        inbound.map_or(0, |inbound| inbound.snapshot().active)
            + u64::from(self.active_peer.is_some())
    }

    fn get_mining_info(&self) -> RpcResult {
        let chain = self.chain()?;
        let tip = chain.at(chain.height)?;
        let headers = chain.headers();
        let now = unix_time().map_err(|_| STORAGE)?;
        let earliest = headers.median_time_past(tip.hash).ok_or(STORAGE)? + 1;
        let next = Header {
            prev_blockhash: tip.hash,
            merkle_root: bitcoin::TxMerkleNode::all_zeros(),
            time: now.max(earliest),
            ..tip.header
        };
        let next_bits = headers.expected_next_bits(&next).map_err(|_| STORAGE)?;
        drop(headers);
        let pool = self.transaction_pool.lock();
        let mut info = json!({
            "blocks": tip.height,
            "bits": bits_hex(tip.header.bits),
            "difficulty": tip.header.difficulty_float(),
            "target": target_hex(tip.header.bits),
            "networkhashps": network_hash_ps(&chain, 120, -1)?,
            "pooledtx": pool.unwrap_or_else(PoisonError::into_inner).len(),
            // Block templates here have no minimum feerate.
            "blockmintxfee": 0.0,
            "chain": chain.deployments.network().to_core_arg(),
            "next": {
                "height": tip.height + 1,
                "bits": bits_hex(next_bits),
                "difficulty": Target::from(next_bits).difficulty_float(),
                "target": target_hex(next_bits),
            },
            "warnings": [],
        });
        if let Some(challenge) = chain.deployments.signet_challenge() {
            info["signet_challenge"] = json!(challenge.to_lower_hex_string());
        }
        Ok(info)
    }
}

fn bits_hex(bits: CompactTarget) -> String {
    format!("{:08x}", bits.to_consensus())
}

fn target_hex(bits: CompactTarget) -> String {
    Target::from(bits).to_be_bytes().to_lower_hex_string()
}

fn network_hash_ps(chain: &Chain, blocks: i64, height: i64) -> RpcResult {
    if blocks < -1 || blocks == 0 {
        return Err(error(
            -8,
            "Invalid nblocks. Must be a positive number or -1.",
        ));
    }
    let height = match height {
        -1 => chain.height,
        _ => u32::try_from(height)
            .ok()
            .filter(|height| *height <= chain.height)
            .ok_or(error(-8, "Block does not exist at specified height"))?,
    };
    if height == 0 {
        return Ok(json!(0));
    }
    let lookup = u32::try_from(blocks)
        .unwrap_or(if blocks == -1 {
            // Blocks since the last difficulty change.
            height % chain.headers().difficulty_adjustment_interval() + 1
        } else {
            u32::MAX
        })
        .min(height);
    let headers = chain.headers();
    let at = |height| headers.active_header_at(height).ok_or(STORAGE);
    let (first, last) = (at(height - lookup)?, at(height)?);
    let (mut earliest, mut latest) = (last.header.time, last.header.time);
    for height in height - lookup..height {
        let time = at(height)?.header.time;
        earliest = earliest.min(time);
        latest = latest.max(time);
    }
    if earliest == latest {
        return Ok(json!(0));
    }
    // Total chain work stays far below 2^128.
    let work = (last.chainwork - first.chainwork).to_be_bytes();
    let work = u128::from_be_bytes(work[16..].try_into().expect("a half of 32 bytes"));
    #[allow(clippy::cast_precision_loss)]
    Ok(json!(work as f64 / f64::from(latest - earliest)))
}

fn get_memory_info(params: &Params<'_>) -> RpcResult {
    match params.get(0).map_or(Ok("stats"), string)? {
        // This node keeps no secrets, so it has no locked memory pool.
        "stats" => Ok(json!({"locked": {
            "used": 0, "free": 0, "total": 0, "locked": 0, "chunks_used": 0, "chunks_free": 0,
        }})),
        "mallocinfo" => Err(error(-8, "mallocinfo mode not available")),
        _ => Err(error(-8, "unknown mode")),
    }
}

fn get_chain_tips(chain: &Chain) -> RpcResult {
    let executed = chain.at(chain.height)?;
    let headers = chain.headers();
    let best = headers.active_tip();
    let mut tips = vec![json!({
        "height": executed.height,
        "hash": executed.hash,
        "branchlen": 0,
        "status": "active",
    })];
    // Blocks of a branch are never kept, so a side tip is always headers-only.
    let mut push = |tip: HeaderInfo, fork: u32| {
        tips.push(json!({
            "height": tip.height,
            "hash": tip.hash,
            "branchlen": tip.height - fork.min(executed.height),
            "status": "headers-only",
        }));
    };
    if best.height > executed.height {
        push(best, executed.height);
    }
    for side in headers.side_tips() {
        push(side.tip, side.tip.height - side.branch_length);
    }
    Ok(tips.into())
}

/// Blocks in Core's default one-month window, also the largest window whose
/// transactions one call counts.
const MAX_TX_STATS_WINDOW: u32 = 30 * 24 * 6;

fn get_chain_tx_stats(chain: &Chain, params: &Params<'_>) -> RpcResult {
    let last = match params.get(1) {
        Some(value) => chain.find(hash(value)?)?,
        None => chain.at(chain.height)?,
    };
    let longest = last.height.saturating_sub(1);
    let count = match params.get(0) {
        None => MAX_TX_STATS_WINDOW.min(longest),
        Some(value) => u32::try_from(integer(value)?)
            .ok()
            .filter(|count| *count <= longest)
            .ok_or(error(
                -8,
                "Invalid block count: should be between 0 and the block's height - 1",
            ))?,
    };
    if count > MAX_TX_STATS_WINDOW {
        return Err(error(
            -8,
            "Block count is above this node's 4320-block bound",
        ));
    }
    let first = chain.at(last.height - count)?;
    // The total transaction count is not tracked, so Core's optional txcount
    // is left out, as Core does when it does not know it.
    let mut stats = json!({
        "time": last.header.time,
        "window_final_block_hash": last.hash,
        "window_final_block_height": last.height,
        "window_block_count": count,
    });
    if count > 0 {
        let interval =
            i64::from(chain.median_time(last.hash)?) - i64::from(chain.median_time(first.hash)?);
        stats["window_interval"] = json!(interval);
        let transactions = (first.height + 1..=last.height)
            .map(|height| chain.transaction_count(height))
            .collect::<RpcResult<Option<Vec<_>>>>()?;
        if let Some(transactions) = transactions {
            let transactions = transactions.into_iter().map(i64::from).sum::<i64>();
            stats["window_tx_count"] = json!(transactions);
            if interval > 0 {
                #[allow(clippy::cast_precision_loss)]
                let rate = transactions as f64 / interval as f64;
                stats["txrate"] = json!(rate);
            }
        }
    }
    Ok(stats)
}

fn get_deployment_info(chain: &Chain, params: &Params<'_>) -> RpcResult {
    let block = match params.get(0) {
        Some(value) => chain.find(hash(value)?)?,
        None => chain.at(chain.height)?,
    };
    let flags = block_deployment_context_with_config(&chain.deployments, block.height, block.hash)
        .script_flags;
    let flags = [
        (
            "CHECKLOCKTIMEVERIFY",
            bitcoinconsensus::VERIFY_CHECKLOCKTIMEVERIFY,
        ),
        (
            "CHECKSEQUENCEVERIFY",
            bitcoinconsensus::VERIFY_CHECKSEQUENCEVERIFY,
        ),
        ("DERSIG", bitcoinconsensus::VERIFY_DERSIG),
        ("NULLDUMMY", bitcoinconsensus::VERIFY_NULLDUMMY),
        ("P2SH", bitcoinconsensus::VERIFY_P2SH),
        ("TAPROOT", bitcoinconsensus::VERIFY_TAPROOT),
        ("WITNESS", bitcoinconsensus::VERIFY_WITNESS),
    ]
    .into_iter()
    .filter(|(_, flag)| flags & flag != 0)
    .map(|(name, _)| name)
    .collect::<Vec<_>>();
    Ok(json!({
        "hash": block.hash,
        "height": block.height,
        "script_flags": flags,
        "deployments": deployment_info(&chain.headers(), block.height, &chain.deployments),
    }))
}

fn get_block_stats(chain: &Chain, params: &Params<'_>) -> RpcResult {
    let info = match params.required(0)? {
        height @ Value::Number(_) => {
            let height = integer(height)?;
            if height < 0 {
                return Err(error(-8, "Target block height is negative"));
            }
            let height = u32::try_from(height).ok();
            chain.at(height
                .filter(|height| *height <= chain.height)
                .ok_or(error(-8, "Target block height is after the current tip"))?)?
        }
        value => chain.find(hash(value)?)?,
    };
    let selected = params
        .get(1)
        .map_or(Ok([].as_slice()), |names| array(names).map(Vec::as_slice))?
        .iter()
        .map(string)
        .collect::<RpcResult<Vec<_>>>()?;
    let mut stats = block_stats(
        &chain.block(info.hash)?,
        &chain.spent(info.hash)?,
        info.height,
        chain.deployments.network(),
    )?;
    stats["mediantime"] = json!(chain.median_time(info.hash)?);
    if selected.is_empty() {
        return Ok(stats);
    }
    selected
        .into_iter()
        .map(|name| {
            let value = stats
                .get(name)
                .ok_or(error(-8, "Invalid selected statistic"))?;
            Ok((name.to_owned(), value.clone()))
        })
        .collect::<RpcResult<serde_json::Map<_, _>>>()
        .map(Value::Object)
}

/// Core's `getblockstats` arithmetic; every amount is in satoshis.
#[allow(clippy::too_many_lines)]
fn block_stats(
    block: &Block,
    spent: &HashMap<OutPoint, Utxo>,
    height: u32,
    network: Network,
) -> RpcResult {
    // An outpoint, a height and the coinbase flag for every stored output.
    const PER_UTXO_OVERHEAD: usize = 36 + 4 + 1;
    let signed = |value: u64| i64::try_from(value).map_err(|_| STORAGE);
    let size = |bytes: usize| signed(bytes as u64);
    let hash = block.block_hash();
    let uncounted_coinbase = height == 0 || is_bip30_exception(network, height, hash);
    let (mut inputs, mut outputs, mut utxos) = (0, 0, 0);
    let (mut size_increase, mut actual_size_increase, mut total_out) = (0, 0, 0);
    let (mut fees, mut rates, mut sizes) = (Vec::new(), Vec::new(), Vec::new());
    let mut total_weight = 0;
    let (mut segwit_count, mut segwit_size, mut segwit_weight) = (0, 0, 0);
    for transaction in &block.txdata {
        let coinbase = transaction.is_coinbase();
        outputs += size(transaction.output.len())?;
        let mut value_out = 0;
        for output in &transaction.output {
            value_out += signed(output.value.to_sat())?;
            let bytes = size(output.size() + PER_UTXO_OVERHEAD)?;
            size_increase += bytes;
            if (coinbase && uncounted_coinbase) || is_unspendable(&output.script_pubkey) {
                continue;
            }
            utxos += 1;
            actual_size_increase += bytes;
        }
        if coinbase {
            continue;
        }
        inputs += size(transaction.input.len())?;
        total_out += value_out;
        let mut value_in = 0;
        for input in &transaction.input {
            let previous = spent.get(&input.previous_output).ok_or(STORAGE)?;
            value_in += signed(previous.value_sats)?;
            let script = previous.script_pubkey.len();
            let bytes =
                size(8 + bitcoin::VarInt::from(script).size() + script + PER_UTXO_OVERHEAD)?;
            size_increase -= bytes;
            actual_size_increase -= bytes;
        }
        let bytes = size(transaction.total_size())?;
        let weight = signed(transaction.weight().to_wu())?;
        let fee = value_in - value_out;
        if transaction
            .input
            .iter()
            .any(|input| !input.witness.is_empty())
        {
            segwit_count += 1;
            segwit_size += bytes;
            segwit_weight += weight;
        }
        total_weight += weight;
        sizes.push(bytes);
        fees.push(fee);
        rates.push((fee * 4 / weight, weight));
    }
    fees.sort_unstable();
    rates.sort_unstable();
    sizes.sort_unstable();
    let count = size(fees.len())?;
    let (total_fee, total_size) = (fees.iter().sum::<i64>(), sizes.iter().sum::<i64>());
    let average = |total: i64| if count == 0 { 0 } else { total / count };
    let first = |sorted: &[i64]| sorted.first().copied().unwrap_or_default();
    let last = |sorted: &[i64]| sorted.last().copied().unwrap_or_default();
    let rate = |entry: Option<&(i64, i64)>| entry.map_or(0, |(rate, _)| *rate);
    // The feerate at the 10th, 25th, 50th, 75th and 90th weight percentile.
    let percentiles = [10, 25, 50, 75, 90].map(|percent| {
        let mut cumulative = 0;
        let reached = rates.iter().find(|(_, weight)| {
            cumulative += weight;
            cumulative * 100 >= total_weight * percent
        });
        rate(reached)
    });
    Ok(json!({
        "avgfee": average(total_fee),
        "avgfeerate": if total_weight == 0 { 0 } else { total_fee * 4 / total_weight },
        "avgtxsize": average(total_size),
        "blockhash": hash,
        "feerate_percentiles": percentiles,
        "height": height,
        "ins": inputs,
        "maxfee": last(&fees),
        "maxfeerate": rate(rates.last()),
        "maxtxsize": last(&sizes),
        "medianfee": truncated_median(&fees),
        "mediantxsize": truncated_median(&sizes),
        "minfee": first(&fees),
        "minfeerate": rate(rates.first()),
        "mintxsize": first(&sizes),
        "outs": outputs,
        "subsidy": block_subsidy_with_interval(height, halving_interval(network)),
        "swtotal_size": segwit_size,
        "swtotal_weight": segwit_weight,
        "swtxs": segwit_count,
        "time": block.header.time,
        "total_out": total_out,
        "total_size": total_size,
        "total_weight": total_weight,
        "totalfee": total_fee,
        "txs": block.txdata.len(),
        "utxo_increase": outputs - inputs,
        "utxo_size_inc": size_increase,
        "utxo_increase_actual": utxos - inputs,
        "utxo_size_inc_actual": actual_size_increase,
    }))
}

fn truncated_median(sorted: &[i64]) -> i64 {
    let middle = sorted.len() / 2;
    match sorted.len() {
        0 => 0,
        length if length % 2 == 0 => i64::midpoint(sorted[middle - 1], sorted[middle]),
        _ => sorted[middle],
    }
}

fn get_tx_out_proof(chain: &Chain, params: &Params<'_>) -> RpcResult {
    let requested = array(params.required(0)?)?;
    let mut txids = BTreeSet::new();
    for value in requested {
        if !txids.insert(hash::<Txid>(value)?) {
            return Err(error(-8, "Invalid parameter, duplicated txid"));
        }
    }
    let first = txids
        .first()
        .ok_or(error(-8, "Parameter 'txids' cannot be empty"))?;
    let info = match params.get(1) {
        Some(value) => chain.find(hash(value)?)?,
        None => chain
            .confirming_block(*first)?
            .ok_or(error(-5, "Transaction not yet in block"))?,
    };
    let block = chain.block(info.hash)?;
    let found = block
        .txdata
        .iter()
        .filter(|transaction| txids.contains(&transaction.compute_txid()));
    if found.count() != txids.len() {
        return Err(error(
            -5,
            "Not all transactions found in specified or retrieved block",
        ));
    }
    let proof = MerkleBlock::from_block_with_predicate(&block, |txid| txids.contains(txid));
    Ok(json!(serialize(&proof).to_lower_hex_string()))
}

fn verify_tx_out_proof(chain: &Chain, params: &Params<'_>) -> RpcResult {
    let proof: MerkleBlock =
        deserialize(&hex(params.required(0)?)?).map_err(|_| error(-1, "Proof decode failed"))?;
    let (mut matches, mut positions) = (Vec::new(), Vec::new());
    if proof.extract_matches(&mut matches, &mut positions).is_err() {
        return Ok(json!([]));
    }
    let not_found = error(-5, "Block not found in chain");
    let info = chain
        .find(proof.header.block_hash())
        .map_err(|_| not_found)?;
    let count = chain.transaction_count(info.height)?.ok_or(not_found)?;
    // Another count means that inner nodes were passed off as transactions.
    if count != proof.txn.num_transactions() {
        return Ok(json!([]));
    }
    Ok(json!(matches))
}
