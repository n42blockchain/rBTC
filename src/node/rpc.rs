//! Bitcoin Core RPC methods answered from state the node already holds.
//!
//! Names, parameters, result fields and error codes follow Bitcoin Core 31.
//! Error texts are fixed strings, so a caller's input is never echoed back.

use std::sync::{Arc, PoisonError, RwLock, RwLockReadGuard};

use bitcoin::{CompactTarget, Target, block::Header, hashes::Hash, hex::DisplayHex};
use rbtc::{
    api::LocalRpcOperatorError,
    deployments::DeploymentConfig,
    headers::{HeaderDag, HeaderInfo},
};
use serde_json::{Value, json};

use super::{NodeRpcOperator, unix_time};

type RpcResult<T = Value> = Result<T, LocalRpcOperatorError>;
type Handler = fn(&NodeRpcOperator, &Params<'_>) -> RpcResult;

/// Method name, largest accepted parameter count, and handler.
pub(super) const CORE_RPC_METHODS: &[(&str, usize, Handler)] = &[
    ("getbestblockhash", 0, |node, _| {
        Ok(json!(node.status.response().execution.hash))
    }),
    ("getblockcount", 0, |node, _| {
        Ok(json!(node.status.response().execution.height))
    }),
    ("getconnectioncount", 0, |node, _| {
        Ok(json!(node.connection_count()))
    }),
    ("getdifficulty", 0, |node, _| {
        let chain = node.chain()?;
        Ok(json!(chain.at(chain.height)?.header.difficulty_float()))
    }),
    ("getmemoryinfo", 1, |_, params| get_memory_info(params)),
    ("getmininginfo", 0, |node, _| node.get_mining_info()),
    ("getnetworkhashps", 2, |node, params| {
        let blocks = params.get(0).map_or(Ok(120), integer)?;
        let height = params.get(1).map_or(Ok(-1), integer)?;
        network_hash_ps(&node.chain()?, blocks, height)
    }),
    ("uptime", 0, |node, _| {
        Ok(json!(node.status.started.elapsed().as_secs()))
    }),
];

const fn error(code: i64, message: &'static str) -> LocalRpcOperatorError {
    LocalRpcOperatorError { code, message }
}

const INVALID_PARAMS: LocalRpcOperatorError = error(-32602, "Invalid params");
const WRONG_TYPE: LocalRpcOperatorError = error(
    -3,
    "JSON value is not of the expected type for this parameter",
);
const NOT_READY: LocalRpcOperatorError = error(-28, "Node data is not ready");
const STORAGE: LocalRpcOperatorError = error(-32020, "Node storage failure");

/// Positional parameters; a JSON null means the parameter was left out.
pub(super) struct Params<'a>(&'a [Value]);

impl<'a> Params<'a> {
    fn new(params: &'a Value, maximum: usize) -> RpcResult<Self> {
        match params {
            Value::Null => Ok(Self(&[])),
            Value::Array(values) if values.len() <= maximum => Ok(Self(values)),
            _ => Err(INVALID_PARAMS),
        }
    }

    fn get(&self, index: usize) -> Option<&'a Value> {
        self.0.get(index).filter(|value| !value.is_null())
    }
}

fn string(value: &Value) -> RpcResult<&str> {
    value.as_str().ok_or(WRONG_TYPE)
}

fn integer(value: &Value) -> RpcResult<i64> {
    value.as_i64().ok_or(WRONG_TYPE)
}

/// One consistent read view: the executed tip and its header chain.
struct Chain {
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
            headers,
            deployments,
            height,
        })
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
