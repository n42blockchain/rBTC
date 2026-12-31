use super::*;
use serde_json::{Value, json};

/// A node on the 103-block regtest chain that Bitcoin Core generated for its
/// own `rpc_getblockstats.py`.
struct Node {
    operator: NodeRpcOperator,
    blocks: Vec<Block>,
    _directory: TempDir,
    _lease: SharedInboundSourceLease,
}

fn core_chain() -> Value {
    serde_json::from_str(include_str!(
        "../../../tests/data/bitcoin-core-31/rpc_getblockstats.json"
    ))
    .unwrap()
}

impl Node {
    fn new() -> Self {
        let blocks = core_chain()["blocks"]
            .as_array()
            .unwrap()
            .iter()
            .map(|raw| {
                deserialize::<Block>(&Vec::from_hex(raw.as_str().unwrap()).unwrap()).unwrap()
            })
            .collect::<Vec<_>>();
        let directory = TempDir::new().unwrap();
        let path = directory.path();
        let network = Network::Regtest;
        let deployments = DeploymentConfig::for_network(network);
        let chainstate = RedbChainStore::open(path.join("chainstate.redb"), network).unwrap();
        let explorer = RedbExplorerIndex::open(path.join("explorer.redb"), network).unwrap();
        let ledger =
            PrunedBlockLedger::open(path.join("blocks"), LedgerRetention::default()).unwrap();
        let mut headers = HeaderDag::new(network);
        for block in &blocks[1..] {
            headers.insert(block.header).unwrap();
        }
        let contexts = (1_u32..)
            .zip(&blocks[1..])
            .map(|(height, block)| {
                rbtc::deployments::block_deployment_context_with_config(
                    &deployments,
                    height,
                    block.block_hash(),
                )
            })
            .collect::<Vec<_>>();
        let applied = rbtc::block_execution::connect_active_blocks(
            &chainstate,
            &headers,
            &blocks[1..],
            u64::from(blocks[1].header.time),
            u64::MAX,
            &contexts,
        )
        .unwrap();
        let batch = (1_u32..)
            .zip(blocks[1..].iter().zip(&applied))
            .map(|(height, (block, applied))| (height, block, applied))
            .collect::<Vec<_>>();
        explorer.connect_batch(&batch).unwrap();
        ledger
            .append(1, &blocks[1..].iter().map(serialize).collect::<Vec<_>>())
            .unwrap();
        let shared = Arc::new(SharedInboundSource::new(0, None, ServiceFlags::NONE));
        let operator = template_test_operator(Some(Arc::clone(&shared)), true);
        let tip = headers.active_tip();
        operator.status.progress.lock().unwrap().execution = NodeTipResponse {
            height: tip.height,
            hash: tip.hash.to_string(),
        };
        let lease = shared.install(Arc::new(NodeInboundSource {
            headers: Arc::new(RwLock::new(headers.active_chain_snapshot())),
            chainstate: Arc::new(chainstate),
            ledger: Arc::new(ledger),
            transaction_pool: Arc::clone(&operator.transaction_pool),
            pending_transactions: Arc::default(),
            pending_blocks: Arc::default(),
            submitted_blocks: Arc::new(Notify::new()),
            basic_filter: None,
            explorer: Some(Arc::new(explorer)),
            deployments,
            mempool_full_rbf: true,
        }));
        Self {
            operator,
            blocks,
            _directory: directory,
            _lease: lease,
        }
    }

    fn call(&self, method: &str, params: &Value) -> Result<Value, i64> {
        self.operator
            .execute(method, params)
            .expect("the method exists")
            .map_err(|error| error.code)
    }
}

/// One row per parameter check: method, parameters, expected error code.
#[test]
fn new_methods_reject_bad_parameters_with_core_error_codes() {
    let node = Node::new();
    for (name, maximum, _) in rpc::CORE_RPC_METHODS {
        assert_eq!(
            node.call(name, &json!(vec![Value::Null; maximum + 1])),
            Err(-32602),
            "{name} accepts too many parameters"
        );
        assert_eq!(node.call(name, &json!({})), Err(-32602), "{name}");
        assert!(node.operator.methods().contains(name), "{name}");
    }
    let unknown = "11".repeat(32);
    for (method, params, code) in [
        ("getmemoryinfo", json!([1]), -3),
        ("getmemoryinfo", json!(["mallocinfo"]), -8),
        ("getmemoryinfo", json!(["foobar"]), -8),
        ("getnetworkhashps", json!(["a"]), -3),
        ("getnetworkhashps", json!([0]), -8),
        ("getnetworkhashps", json!([-2]), -8),
        ("getnetworkhashps", json!([1, -2]), -8),
        ("getnetworkhashps", json!([1, 104]), -8),
        ("getblockstats", json!([]), -32602),
        ("getblockstats", json!([-1]), -8),
        ("getblockstats", json!([104]), -8),
        ("getblockstats", json!(["00"]), -8),
        ("getblockstats", json!([true]), -3),
        ("getblockstats", json!([unknown]), -5),
        ("getblockstats", json!([1, "txs"]), -3),
        ("getblockstats", json!([1, ["txs", "nope"]]), -8),
        ("getchaintxstats", json!(["1"]), -3),
        ("getchaintxstats", json!([-1]), -8),
        ("getchaintxstats", json!([103]), -8),
        ("getchaintxstats", json!([1, "0"]), -8),
        ("getchaintxstats", json!([1, unknown]), -5),
        ("getdeploymentinfo", json!(["zz"]), -8),
        ("getdeploymentinfo", json!([unknown]), -5),
        ("gettxoutproof", json!([]), -32602),
        ("gettxoutproof", json!([[]]), -8),
        ("gettxoutproof", json!([["00"]]), -8),
        ("gettxoutproof", json!([[unknown, unknown]]), -8),
        ("gettxoutproof", json!([[unknown]]), -5),
        ("gettxoutproof", json!([[unknown], unknown]), -5),
        ("verifytxoutproof", json!(["zz"]), -8),
        ("verifytxoutproof", json!(["00"]), -1),
    ] {
        assert_eq!(node.call(method, &params), Err(code), "{method} {params}");
    }
}

#[test]
fn chain_status_methods_match_core_regtest_values() {
    let node = Node::new();
    let tip = "7474991c2ae3c94c4813d75b4c752028304b773dd4dce8d460dfa2d1e7b542a3";
    assert_eq!(node.call("getblockcount", &json!([])), Ok(json!(103)));
    assert_eq!(node.call("getbestblockhash", &json!([])), Ok(json!(tip)));
    assert_eq!(node.call("getconnectioncount", &json!([])), Ok(json!(0)));
    assert!(node.call("uptime", &json!([])).unwrap().is_u64());
    // The regtest difficulty and target that Core's mining_basic.py expects;
    // Core prints 16 significant digits.
    let difficulty = node.call("getdifficulty", &json!([])).unwrap();
    assert_eq!(
        format!("{:.15e}", difficulty.as_f64().unwrap()),
        "4.656542373906925e-10"
    );
    let info = node.call("getmininginfo", &json!([])).unwrap();
    let target = "7fffff0000000000000000000000000000000000000000000000000000000000";
    assert_eq!(info["blocks"], 103);
    assert_eq!(info["bits"], "207fffff");
    assert_eq!(info["target"], target);
    assert_eq!(info["chain"], "regtest");
    assert_eq!(
        info["next"],
        json!({"height": 104, "bits": "207fffff", "difficulty": difficulty, "target": target})
    );
    // Every regtest block has work two. The window of 103 blocks starts at
    // genesis, the window of one block spans the last two headers.
    let time = |height: u8| f64::from(node.blocks[usize::from(height)].header.time);
    let rate =
        |first: u8, last: u8| json!(2.0 * f64::from(last - first) / (time(last) - time(first)));
    assert_eq!(info["networkhashps"], rate(0, 103));
    assert_eq!(
        node.call("getnetworkhashps", &json!([1, 1])),
        Ok(rate(0, 1))
    );
    assert_eq!(
        node.call("getnetworkhashps", &json!([120, 0])),
        Ok(json!(0))
    );
    assert_eq!(
        node.call("getmemoryinfo", &json!([])).unwrap()["locked"]["used"],
        0
    );
}

#[test]
fn block_stats_match_the_values_core_recorded() {
    let node = Node::new();
    for expected in core_chain()["stats"].as_array().unwrap() {
        for block in [&expected["height"], &expected["blockhash"]] {
            assert_eq!(
                &node.call("getblockstats", &json!([block])).unwrap(),
                expected
            );
        }
        assert_eq!(
            node.call(
                "getblockstats",
                &json!([expected["height"], ["txs", "maxfee"]])
            ),
            Ok(json!({"txs": expected["txs"], "maxfee": expected["maxfee"]}))
        );
    }
}

#[test]
fn chain_tips_and_transaction_statistics_cover_the_active_chain() {
    let node = Node::new();
    let tip = node.blocks[103].block_hash();
    assert_eq!(
        node.call("getchaintips", &json!([])),
        Ok(json!([{"height": 103, "hash": tip, "branchlen": 0, "status": "active"}]))
    );
    // Block 102 holds two transactions and block 103 five, as Core recorded.
    let stats = node.call("getchaintxstats", &json!([2])).unwrap();
    assert_eq!(stats["window_final_block_hash"], json!(tip));
    assert_eq!(stats["window_final_block_height"], 103);
    assert_eq!(stats["window_block_count"], 2);
    assert_eq!(stats["window_tx_count"], 7);
    let default = node.call("getchaintxstats", &json!([])).unwrap();
    assert_eq!(default["window_block_count"], 102);
    assert_eq!(default["window_tx_count"], 107);
    let empty = node.call("getchaintxstats", &json!([0, tip])).unwrap();
    assert_eq!(empty["window_block_count"], 0);
    assert!(empty.get("window_interval").is_none());
}

#[test]
fn deployment_info_reports_buried_and_always_active_forks() {
    let info = Node::new().call("getdeploymentinfo", &json!([])).unwrap();
    assert_eq!(info["height"], 103);
    assert_eq!(
        info["script_flags"],
        json!([
            "CHECKLOCKTIMEVERIFY",
            "CHECKSEQUENCEVERIFY",
            "DERSIG",
            "NULLDUMMY",
            "P2SH",
            "TAPROOT",
            "WITNESS"
        ])
    );
    assert_eq!(
        info["deployments"]["bip34"],
        json!({"type": "buried", "active": true, "height": 1})
    );
    assert_eq!(
        info["deployments"]["taproot"],
        json!({
            "type": "bip9",
            "height": 0,
            "active": true,
            "bip9": {
                "start_time": -1,
                "timeout": i64::MAX,
                "min_activation_height": 0,
                "status": "active",
                "since": 0,
                "status_next": "active",
            },
        })
    );
}

#[test]
fn transaction_proofs_round_trip_and_reject_a_wrong_root() {
    let node = Node::new();
    let block = &node.blocks[103];
    let txid = block.txdata[3].compute_txid();
    let proof = node.call("gettxoutproof", &json!([[txid]])).unwrap();
    assert_eq!(
        node.call("gettxoutproof", &json!([[txid], block.block_hash()])),
        Ok(proof.clone())
    );
    assert_eq!(
        node.call("verifytxoutproof", &json!([proof])),
        Ok(json!([txid]))
    );
    let elsewhere = json!([[txid], node.blocks[102].block_hash()]);
    assert_eq!(node.call("gettxoutproof", &elsewhere), Err(-5));
    // One changed byte of the merkle root invalidates the proof.
    let mut raw = Vec::<u8>::from_hex(proof.as_str().unwrap()).unwrap();
    raw[40] ^= 1;
    let broken = json!([raw.to_lower_hex_string()]);
    assert_eq!(node.call("verifytxoutproof", &broken), Ok(json!([])));
}
