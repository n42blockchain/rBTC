use super::*;
use serde_json::{Value, json};

/// A node on the 103-block regtest chain that Bitcoin Core generated for its
/// own `rpc_getblockstats.py`.
struct Node {
    operator: NodeRpcOperator,
    blocks: Vec<Block>,
    source: Arc<NodeInboundSource>,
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
        Self::with_blocks(103)
    }

    /// A node that has only the first `height` blocks of the chain.
    fn with_blocks(height: usize) -> Self {
        let all_blocks = core_chain()["blocks"]
            .as_array()
            .unwrap()
            .iter()
            .map(|raw| {
                deserialize::<Block>(&Vec::from_hex(raw.as_str().unwrap()).unwrap()).unwrap()
            })
            .collect::<Vec<_>>();
        let blocks = &all_blocks[..=height];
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
        let source = Arc::new(NodeInboundSource {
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
        });
        let lease = shared.install(Arc::clone(&source) as Arc<dyn InboundDataSource>);
        Self {
            operator,
            blocks: all_blocks,
            source,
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

#[allow(clippy::too_many_lines)]
/// One row per parameter check: method, parameters, expected error code.
#[test]
fn new_methods_reject_bad_parameters_with_core_error_codes() {
    let node = Node::new();
    for (name, maximum, _) in rpc::CORE_RPC_METHODS {
        assert_eq!(
            node.call(name, &json!(vec![Value::Null; maximum + 1])),
            Err(-1),
            "{name} accepts too many parameters"
        );
        assert_eq!(node.call(name, &json!({})), Err(-32602), "{name}");
        assert!(node.operator.methods().contains(name), "{name}");
    }
    let unknown = "11".repeat(32);
    let key = "0279be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798";
    let ranged = checked(&format!("wpkh({TPUB}/1/1/*)"));
    let single = checked(&format!("wpkh({TPUB}/1/1/0)"));
    let raw = serialize(&node.blocks[103].txdata[1]).to_lower_hex_string();
    let empty_psbt = node.call("createpsbt", &json!([[], []])).unwrap();
    let address = "mpLQjfK79b7CCV4VMJWEWAj5Mpx8Up5zxB";
    for (method, params, code) in [
        ("getmemoryinfo", json!([1]), -3),
        ("getmemoryinfo", json!(["mallocinfo"]), -8),
        ("getmemoryinfo", json!(["foobar"]), -8),
        ("getnetworkhashps", json!(["a"]), -3),
        ("getnetworkhashps", json!([0]), -8),
        ("getnetworkhashps", json!([-2]), -8),
        ("getnetworkhashps", json!([1, -2]), -8),
        ("getnetworkhashps", json!([1, 104]), -8),
        ("getblockstats", json!([]), -1),
        ("getblockstats", json!([1.5]), -1),
        ("getnetworkhashps", json!([1.5]), -1),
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
        ("gettxoutproof", json!([]), -1),
        ("gettxoutproof", json!([[]]), -8),
        ("gettxoutproof", json!([["00"]]), -8),
        ("gettxoutproof", json!([[unknown, unknown]]), -8),
        ("gettxoutproof", json!([[unknown]]), -5),
        ("gettxoutproof", json!([[unknown], unknown]), -5),
        ("verifytxoutproof", json!(["zz"]), -8),
        ("getrawtransaction", json!([]), -1),
        ("getrawtransaction", json!(["zz"]), -8),
        ("getrawtransaction", json!([unknown, "1"]), -3),
        ("getrawtransaction", json!([unknown]), -5),
        ("getrawtransaction", json!([unknown, 1, unknown]), -5),
        ("decoderawtransaction", json!([1]), -3),
        ("decoderawtransaction", json!(["zz"]), -22),
        ("decoderawtransaction", json!(["00"]), -22),
        ("decoderawtransaction", json!(["00", 1]), -3),
        ("decodescript", json!(["zz"]), -8),
        ("combinerawtransaction", json!(["00"]), -3),
        ("combinerawtransaction", json!([[]]), -22),
        ("combinerawtransaction", json!([["00"]]), -22),
        ("createrawtransaction", json!([[]]), -1),
        ("createrawtransaction", json!([{}, []]), -3),
        ("createrawtransaction", json!([[1], []]), -3),
        (
            "createrawtransaction",
            json!([[{"txid": "zz", "vout": 0}], []]),
            -8,
        ),
        ("createrawtransaction", json!([[{"txid": unknown}], []]), -8),
        (
            "createrawtransaction",
            json!([[{"txid": unknown, "vout": -1}], []]),
            -8,
        ),
        (
            "createrawtransaction",
            json!([[{"txid": unknown, "vout": 0, "sequence": 4_294_967_296_u64}], []]),
            -8,
        ),
        (
            "createrawtransaction",
            json!([[{"txid": unknown, "vout": 0, "sequence": 4_294_967_295_u64}], [], 0, true]),
            -8,
        ),
        ("createrawtransaction", json!([[], [], -1]), -8),
        ("createrawtransaction", json!([[], [], 0, 1]), -3),
        ("createrawtransaction", json!([[], [], 0, true, 4]), -8),
        ("createrawtransaction", json!([[], 1]), -3),
        ("createrawtransaction", json!([[], [1]]), -8),
        ("createrawtransaction", json!([[], [{"a": 1, "b": 1}]]), -8),
        ("createrawtransaction", json!([[], {"a": 1, "b": 1}]), -8),
        ("createrawtransaction", json!([[], {"a": 1}]), -5),
        (
            "createrawtransaction",
            json!([[], [{"data": "00"}, {"data": "00"}]]),
            -8,
        ),
        ("createrawtransaction", json!([[], {"data": "z"}]), -8),
        (
            "createrawtransaction",
            json!([[], [{address: 1}, {address: 1}]]),
            -8,
        ),
        ("createrawtransaction", json!([[], {address: true}]), -3),
        ("createrawtransaction", json!([[], {address: -1}]), -3),
        ("createrawtransaction", json!([[], {address: "1."}]), -3),
        ("createrawtransaction", json!([[], {address: ".5"}]), -3),
        ("createrawtransaction", json!([[], {address: " 1"}]), -3),
        (
            "createrawtransaction",
            json!([[], {address: "0.000000001"}]),
            -3,
        ),
        (
            "createrawtransaction",
            json!([[], {address: 0.000_000_001}]),
            -3,
        ),
        (
            "createrawtransaction",
            json!([[], {address: 21_000_001}]),
            -3,
        ),
        ("verifytxoutproof", json!(["00"]), -1),
        ("verifytxoutproof", json!([""]), -8),
        ("createrawtransaction", json!([null, []]), -3),
        ("createrawtransaction", json!([[], {"data": ""}]), -8),
        ("createrawtransaction", json!([[], {"data": 1}]), -8),
        ("createpsbt", json!([[], 1]), -3),
        ("converttopsbt", json!(["zz"]), -22),
        ("converttopsbt", json!(["00", 1]), -3),
        ("decodepsbt", json!([1]), -3),
        ("decodepsbt", json!(["cHNidP8="]), -22),
        ("analyzepsbt", json!(["AAAA"]), -22),
        ("finalizepsbt", json!(["AAAA"]), -22),
        ("finalizepsbt", json!([empty_psbt, 1]), -3),
        ("utxoupdatepsbt", json!(["AAAA"]), -22),
        ("combinepsbt", json!([1]), -3),
        ("combinepsbt", json!([[]]), -8),
        ("combinepsbt", json!([["AAAA"]]), -22),
        ("joinpsbts", json!([[empty_psbt]]), -8),
        ("validateaddress", json!([1]), -3),
        ("verifymessage", json!(["invalid_addr", "", ""]), -5),
        ("verifymessage", json!([address, "invalid_sig", ""]), -3),
        ("verifymessage", json!([address, ""]), -1),
        ("createmultisig", json!(["1", [key]]), -3),
        ("createmultisig", json!([1, ["zz"]]), -5),
        ("createmultisig", json!([1, [key], "bech32m"]), -5),
        ("createmultisig", json!([0, [key]]), -8),
        ("createmultisig", json!([2, [key]]), -8),
        ("createmultisig", json!([1, vec![key; 16]]), -8),
        ("createmultisig", json!([1, vec![key; 21], "bech32"]), -8),
        ("getdescriptorinfo", json!([1]), -3),
        ("getdescriptorinfo", json!([""]), -5),
        (
            "getdescriptorinfo",
            json!([format!("pk({key})#aaaaaaaa")]),
            -5,
        ),
        ("getdescriptorinfo", json!([format!("pk({TPRV})")]), -5),
        ("deriveaddresses", json!(["a"]), -5),
        ("deriveaddresses", json!([ranged]), -8),
        ("deriveaddresses", json!([ranged, 10_000_000_000_u64]), -8),
        (
            "deriveaddresses",
            json!([ranged, [1_000_000_000, 2_000_000_000]]),
            -8,
        ),
        ("deriveaddresses", json!([ranged, [2, 0]]), -8),
        ("deriveaddresses", json!([ranged, [-1, 0]]), -8),
        ("deriveaddresses", json!([ranged, [0]]), -8),
        ("deriveaddresses", json!([ranged, "1"]), -8),
        ("deriveaddresses", json!([single, 1]), -8),
        (
            "deriveaddresses",
            json!([checked(&format!("pkh({TPUB}/1h/2)"))]),
            -5,
        ),
        (
            "deriveaddresses",
            json!([checked(&format!("pk({TPUB})"))]),
            -5,
        ),
        ("getmempoolentry", json!([unknown]), -5),
        ("getmempoolancestors", json!([unknown]), -5),
        ("getmempoolancestors", json!([unknown, 1]), -3),
        ("getmempooldescendants", json!([unknown]), -5),
        ("sendrawtransaction", json!(["00"]), -22),
        ("sendrawtransaction", json!([raw, 1]), -8),
        ("sendrawtransaction", json!([raw, "x"]), -3),
        ("sendrawtransaction", json!([raw, 0, true]), -3),
        ("sendrawtransaction", json!([raw]), -27),
        ("submitpackage", json!([[]]), -8),
        ("submitpackage", json!([vec![&raw; 26]]), -8),
        ("submitpackage", json!([["00"]]), -22),
        ("submitpackage", json!([[raw, raw]]), -25),
        ("submitblock", json!(["zz"]), -22),
        ("submitblock", json!(["00"]), -22),
        ("getnodeaddresses", json!([-1]), -8),
        ("getnodeaddresses", json!([1, "ipv5"]), -8),
        ("getaddednodeinfo", json!([1]), -3),
        ("getaddednodeinfo", json!(["203.0.113.7:8333"]), -24),
        ("disconnectnode", json!(["203.0.113.7:8333"]), -29),
        ("clearbanned", json!([]), -28),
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
    let genesis = node.call("getblockstats", &json!([0])).unwrap();
    assert_eq!(genesis["txs"], 1);
    assert_eq!(genesis["utxo_increase"], 1);
    assert_eq!(genesis["utxo_increase_actual"], 0);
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

/// Core's `data/rpc_decodescript.json`, byte for byte.
#[test]
fn decoded_scripts_match_core() {
    let node = Node::new();
    let cases = include_str!("../../../tests/data/bitcoin-core-31/rpc_decodescript.json");
    let cases: Vec<(String, Value)> = serde_json::from_str(cases).unwrap();
    assert_eq!(cases.len(), 10);
    for (script, expected) in cases {
        assert_eq!(
            node.call("decodescript", &json!([script])),
            Ok(expected),
            "{script}"
        );
    }
}

#[test]
fn raw_transactions_of_core_blocks_are_found_and_decoded() {
    let node = Node::new();
    let block = &node.blocks[103];
    let mut fees = 0.0;
    for transaction in &block.txdata {
        let raw = json!(serialize(transaction).to_lower_hex_string());
        let txid = transaction.compute_txid();
        assert_eq!(
            node.call("getrawtransaction", &json!([txid])),
            Ok(raw.clone())
        );
        let found = node.call("getrawtransaction", &json!([txid, 2])).unwrap();
        assert_eq!(found["blockhash"], json!(block.block_hash()));
        assert_eq!(found["confirmations"], 1);
        assert_eq!(found["hex"], raw);
        fees += found.get("fee").map_or(0.0, |fee| fee.as_f64().unwrap());
        // The decoded form is the same without the chain fields.
        let decoded = node.call("decoderawtransaction", &json!([raw])).unwrap();
        for (name, value) in decoded.as_object().unwrap() {
            if name != "vin" {
                assert_eq!(&found[name], value, "{name}");
            }
        }
        assert_eq!(decoded["txid"], json!(txid));
        assert_eq!(decoded["weight"], transaction.weight().to_wu());
    }
    // Core recorded a total fee of 85,560 satoshis for this block.
    assert_eq!(format!("{fees:.8}"), "0.00085560");
    let elsewhere = json!([
        block.txdata[1].compute_txid(),
        1,
        node.blocks[1].block_hash()
    ]);
    assert_eq!(node.call("getrawtransaction", &elsewhere), Err(-5));
}

#[test]
fn a_transaction_without_inputs_is_created_and_decoded_as_core_does() {
    let node = Node::new();
    let pay = |amount: Value| {
        let output = json!({"mpLQjfK79b7CCV4VMJWEWAj5Mpx8Up5zxB": amount});
        node.call("createrawtransaction", &json!([[], output]))
    };
    assert_eq!(pay(json!("1e2")), pay(json!(100)));
    assert_eq!(
        pay(json!("20999999.97690001")),
        pay(json!(20_999_999.976_900_01))
    );
    let created = node
        .call("createrawtransaction", &json!([[], {"data": "21"}]))
        .unwrap();
    // Version, no input, one output of value zero, its script, lock time.
    let expected = [
        "02000000",
        "00",
        "01",
        "0000000000000000",
        "03",
        "6a0121",
        "00000000",
    ];
    assert_eq!(created, json!(expected.concat()));
    let decoded = node
        .call("decoderawtransaction", &json!([created]))
        .unwrap();
    assert_eq!(decoded["vin"], json!([]));
    assert_eq!(decoded["vout"][0]["scriptPubKey"]["type"], "nulldata");
}

/// Signs one input of a two-of-three multisig transaction with each of two
/// keys and merges the two half-signed copies.
#[test]
fn partial_multisig_signatures_are_combined() {
    use bitcoin::{
        PublicKey, ScriptBuf, TxOut, Witness,
        opcodes::all::OP_CHECKMULTISIG,
        script::Builder,
        secp256k1::{Message, Secp256k1, SecretKey},
        sighash::{EcdsaSighashType, SighashCache},
    };
    let secp = Secp256k1::new();
    let secrets = [1_u8, 2, 3].map(|byte| SecretKey::from_slice(&[byte; 32]).unwrap());
    let keys = secrets.map(|secret| PublicKey::new(secret.public_key(&secp)));
    let mut script = Builder::new().push_int(2);
    for key in &keys {
        script = script.push_key(key);
    }
    let script = script
        .push_int(3)
        .push_opcode(OP_CHECKMULTISIG)
        .into_script();
    let mut unsigned = Node::new().blocks[102].txdata[1].clone();
    unsigned.input[0].script_sig = ScriptBuf::new();
    for wrapped in [false, true] {
        let previous = [TxOut {
            value: bitcoin::Amount::from_sat(5_000),
            script_pubkey: if wrapped {
                script.to_p2wsh()
            } else {
                script.to_p2sh()
            },
        }];
        let half_signed = [2, 0].map(|signer: usize| {
            let mut cache = SighashCache::new(&unsigned);
            let kind = EcdsaSighashType::All;
            let digest = if wrapped {
                cache
                    .p2wsh_signature_hash(0, &script, previous[0].value, kind)
                    .unwrap()
                    .to_byte_array()
            } else {
                cache
                    .legacy_signature_hash(0, &script, kind.to_u32())
                    .unwrap()
                    .to_byte_array()
            };
            let signature = secp.sign_ecdsa(&Message::from_digest(digest), &secrets[signer]);
            let signature = bitcoin::ecdsa::Signature {
                signature,
                sighash_type: kind,
            };
            let mut signed = unsigned.clone();
            if wrapped {
                signed.input[0].witness =
                    Witness::from_slice(&[&[][..], &signature.to_vec(), script.as_bytes()]);
            } else {
                signed.input[0].script_sig = Builder::new()
                    .push_int(0)
                    .push_slice(signature.serialize())
                    .push_slice(bitcoin::script::PushBytesBuf::try_from(script.to_bytes()).unwrap())
                    .into_script();
            }
            signed
        });
        let merge = |variants: &[Transaction]| {
            rpc::transaction::merge_signatures(variants, unsigned.clone(), &previous)
        };
        let signed = merge(&half_signed);
        assert!(rpc::transaction::is_signed(&signed, 0, &previous));
        // A complete copy wins, and one signature alone stays incomplete.
        assert_eq!(merge(&[unsigned.clone(), signed.clone()]), signed);
        let incomplete = merge(&half_signed[..1]);
        assert!(!rpc::transaction::is_signed(&incomplete, 0, &previous));
        assert_eq!(merge(&[incomplete, half_signed[1].clone()]), signed);
    }
}

/// Core's `data/rpc_psbt.json`, byte for byte.
#[test]
fn psbt_methods_match_core() {
    let node = Node::new();
    let cases = include_str!("../../../tests/data/bitcoin-core-31/rpc_psbt.json");
    let cases: Value = serde_json::from_str(cases).unwrap();
    let rows = |name: &str| cases[name].as_array().unwrap();
    for (index, psbt) in rows("invalid").iter().enumerate() {
        let decoded = node.call("decodepsbt", &json!([psbt]));
        assert_eq!(decoded, Err(-22), "{index}");
    }
    for row in rows("invalid_with_msg") {
        let decoded = node.call("decodepsbt", &json!([row[0]]));
        let reason = row[1].as_str().unwrap();
        if reason.contains("musig2") || reason == "Size of value was not the stated size" {
            // BIP373 fields are not interpreted here, only shown as unknown.
            assert!(decoded.unwrap().to_string().contains("\"unknown\":{\""));
        } else {
            assert_eq!(decoded, Err(-22), "{reason}");
        }
    }
    for psbt in rows("valid") {
        let decoded = node.call("decodepsbt", &json!([psbt])).unwrap();
        assert!(decoded["inputs"].is_array(), "{psbt}");
    }
    for case in rows("creator") {
        let expected = Ok(case["result"].clone());
        let parameters = json!([case["inputs"], case["outputs"], 0, false]);
        assert_eq!(node.call("createpsbt", &parameters), expected);
        let raw = node.call("createrawtransaction", &parameters).unwrap();
        assert_eq!(node.call("converttopsbt", &json!([raw])), expected);
    }
    for case in rows("combiner") {
        let combined = node.call("combinepsbt", &json!([case["combine"]]));
        // Core writes the same signatures sorted by key hash, not by key.
        let decoded = node.call("decodepsbt", &json!([combined.unwrap()]));
        assert_eq!(decoded, node.call("decodepsbt", &json!([case["result"]])));
    }
    let mut typed: bitcoin::Psbt = rows("creator")[0]["result"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    typed.inputs[0].sighash_type = Some(bitcoin::EcdsaSighashType::Single.into());
    let mut plain = typed.clone();
    plain.inputs[0].sighash_type = None;
    let pair = json!([[plain.to_string(), typed.to_string()]]);
    let combined = node.call("combinepsbt", &pair);
    assert_eq!(combined, Ok(json!(typed.to_string())));
    for case in rows("finalizer") {
        let finalized = node.call("finalizepsbt", &json!([case["finalize"], false]));
        assert_eq!(
            finalized,
            Ok(json!({"psbt": case["result"], "complete": true}))
        );
        let analysis = node
            .call("analyzepsbt", &json!([case["finalize"]]))
            .unwrap();
        assert_eq!(analysis["next"], "finalizer");
        // 0.5 and 2 bitcoin in, 1.4999 and 1 bitcoin out.
        assert_eq!(analysis["fee"], 0.0001);
    }
    for case in rows("extractor") {
        let extracted = node.call("finalizepsbt", &json!([case["extract"]]));
        assert_eq!(
            extracted,
            Ok(json!({"hex": case["result"], "complete": true}))
        );
        let analysis = node.call("analyzepsbt", &json!([case["extract"]])).unwrap();
        assert_eq!(analysis["next"], "extractor");
    }
    let signer = &rows("signer")[0]["psbt"];
    let analysis = node.call("analyzepsbt", &json!([signer])).unwrap();
    assert_eq!(analysis["next"], "signer", "{analysis}");
    let joined = node.call("joinpsbts", &json!([[signer, signer]]));
    assert_eq!(joined, Err(-8));
}

/// Extended keys of Core's descriptor tests.
const TPUB: &str = "tpubD6NzVbkrYhZ4WaWSyoBvQwbpLkojyoTZPRsgXELWz3Popb3qkjcJyJUGLnL4qHHoQvao8ESaAstxYSnhyswJ76uZPStJRJCTKvosUCJZL5B";
const TPRV: &str = "tprv8ZgxMBicQKsPd7Uf69XL1XwhmjHopUGep8GuEiJDZmbQz6o58LninorQAfcKZWARbtRtfnLcJ5MQ2AtHcQJCCRUcMRvmDUjyEmNUWwx8UbK";

fn checked(descriptor: &str) -> String {
    let checksum = bdk_wallet::miniscript::descriptor::checksum::desc_checksum(descriptor);
    format!("{descriptor}#{}", checksum.unwrap())
}

/// Values of Core's `rpc_deriveaddresses.py`.
#[test]
fn derived_addresses_match_core() {
    let node = Node::new();
    let first = "bcrt1qjqmxmkpmxt80xz4y3746zgt0q3u3ferr34acd5";
    let next = [
        "bcrt1qhku5rq7jz8ulufe2y6fkcpnlvpsta7rq4442dy",
        "bcrt1qpgptk2gvshyl0s9lqshsmx932l9ccsv265tvaq",
    ];
    let derive = |descriptor: &str, range: Option<Value>| {
        let mut parameters = vec![json!(descriptor)];
        parameters.extend(range);
        node.call("deriveaddresses", &json!(parameters))
    };
    let recorded = format!("wpkh({TPUB}/1/1/0)#s9ga3alw");
    assert_eq!(derive(&recorded, None), Ok(json!([first])));
    let ranged = checked(&format!("wpkh({TPUB}/1/1/*)"));
    assert_eq!(derive(&ranged, Some(json!([1, 2]))), Ok(json!(next)));
    assert_eq!(
        derive(&ranged, Some(json!(2))),
        Ok(json!([first, next[0], next[1]]))
    );
    let last = json!([2_147_483_647, 2_147_483_647]);
    let last_address = "bcrt1qtzs23vgzpreks5gtygwxf8tv5rldxvvsyfpdkg";
    assert_eq!(derive(&ranged, Some(last)), Ok(json!([last_address])));
    let multipath = checked(&format!("wpkh({TPUB}/1/<0;1>/*)"));
    let other = [
        "bcrt1q7c8mdmdktrzs8xgpjmqw90tjn65j5a3yj04m3n",
        "bcrt1qs6n37uzu0v0qfzf0r0csm0dwa7prc0v5uavgy0",
    ];
    assert_eq!(
        derive(&multipath, Some(json!([1, 2]))),
        Ok(json!([other, next]))
    );
    let named = checked(&format!("addr({first})"));
    assert_eq!(derive(&named, None), Ok(json!([first])));
}

/// Descriptors of Core's `rpc_getdescriptorinfo.py`.
#[test]
fn descriptor_information_matches_core() {
    let node = Node::new();
    let info = |descriptor: &str| {
        node.call("getdescriptorinfo", &json!([descriptor]))
            .unwrap()
    };
    let key = "0279be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798";
    let keys = format!("{key},02c6047f9441ed7d6d3045406e95c07cd85c778e4b8cef3ca7abac09b95c709ee5");
    for (descriptor, ranged, solvable) in [
        (format!("pk({key})"), false, true),
        (format!("sh(wpkh({key}))"), false, true),
        (format!("sh(wsh(pkh({key})))"), false, true),
        (format!("multi(1,{keys})"), false, true),
        (format!("sh(wsh(multi(1,{keys})))"), false, true),
        (format!("pk({TPUB})"), false, true),
        (format!("pkh({TPUB}/1h/2)"), false, true),
        (format!("pkh([d34db33f/44h/0h/0h]{TPUB}/1/*)"), true, true),
        (format!("pkh([d34db33f/44'/0'/0']{TPUB}/1/*)"), true, true),
        ("raw(00)".to_owned(), false, false),
    ] {
        let expected = checked(&descriptor);
        assert_eq!(
            info(&descriptor),
            json!({
                "descriptor": expected,
                "checksum": expected.split_once('#').unwrap().1,
                "isrange": ranged,
                "issolvable": solvable,
                "hasprivatekeys": false,
            })
        );
        assert_eq!(info(&expected), info(&descriptor));
    }
    let multipath = info(&format!("wpkh({TPUB}/<0;1>/*)"));
    let paths = [0, 1].map(|path| checked(&format!("wpkh({TPUB}/{path}/*)")));
    assert_eq!(multipath["descriptor"], json!(paths[0]));
    assert_eq!(multipath["multipath_expansion"], json!(paths));
}

/// The signature of Core's `rpc_signmessagewithprivkey.py`.
#[test]
fn message_signatures_and_addresses_match_core() {
    let node = Node::new();
    let address = "mpLQjfK79b7CCV4VMJWEWAj5Mpx8Up5zxB";
    let signature =
        "INbVnW4e6PeRmsv2Qgu8NuopvrVjkcxob+sX8OcZG0SALhWybUjzMLPdAsXI46YZGb0KQTRii+wWIQzRpG/U+S0=";
    let message = "This is just a test message";
    let verify = |address: &str, message: &str| {
        node.call("verifymessage", &json!([address, signature, message]))
    };
    assert_eq!(verify(address, message), Ok(json!(true)));
    assert_eq!(verify(address, "another message"), Ok(json!(false)));
    let witness = "bcrt1qjqmxmkpmxt80xz4y3746zgt0q3u3ferr34acd5";
    assert_eq!(verify(witness, message), Err(-3));

    // This pair is in the first case of Core's `rpc_psbt.json`.
    let witness = "bcrt1qmpwzkuwsqc9snjvgdt4czhjsnywa5yjdqpxskv";
    let valid = node.call("validateaddress", &json!([witness])).unwrap();
    assert_eq!(
        valid,
        json!({
            "isvalid": true,
            "address": witness,
            "scriptPubKey": "0014d85c2b71d0060b09c9886aeb815e50991dda124d",
            "isscript": false,
            "iswitness": true,
            "witness_version": 0,
            "witness_program": "d85c2b71d0060b09c9886aeb815e50991dda124d",
        })
    );
    // This answer is that of Bitcoin Core 32.2.
    assert_eq!(
        node.call("validateaddress", &json!(["bcrt1pfeesnyr2tx"])),
        Ok(json!({
            "isvalid": true,
            "address": "bcrt1pfeesnyr2tx",
            "scriptPubKey": "51024e73",
            "isscript": true,
            "iswitness": true,
        }))
    );
    // Addresses of another network are not valid here.
    let other = node.call(
        "validateaddress",
        &json!(["1BvBMSEYstWetqTFn5Au4m4GFg7xJaNVN2"]),
    );
    assert_eq!(other.unwrap()["isvalid"], false);
}

#[test]
fn multisig_addresses_pay_to_their_redeem_script() {
    let node = Node::new();
    let block = &node.blocks[1];
    let compressed = [
        "0279be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798",
        "02c6047f9441ed7d6d3045406e95c07cd85c778e4b8cef3ca7abac09b95c709ee5",
    ];
    // The key of the genesis block's output.
    let genesis = bitcoin::constants::genesis_block(Network::Regtest);
    let uncompressed = genesis.txdata[0].output[0]
        .script_pubkey
        .p2pk_public_key()
        .unwrap();
    assert_eq!(block.header.prev_blockhash, genesis.block_hash());
    for (kind, keys, prefix, warns) in [
        ("legacy", json!(compressed), "sh(multi(2,", false),
        ("p2sh-segwit", json!(compressed), "sh(wsh(multi(2,", false),
        ("bech32", json!(compressed), "wsh(multi(2,", false),
        (
            "bech32",
            json!([compressed[0], uncompressed]),
            "sh(multi(2,",
            true,
        ),
    ] {
        let created = node
            .call("createmultisig", &json!([2, keys, kind]))
            .unwrap();
        assert_eq!(created.get("warnings").is_some(), warns);
        let descriptor = created["descriptor"].as_str().unwrap();
        assert!(descriptor.starts_with(prefix), "{descriptor}");
        // The descriptor and the redeem script lead to the same address.
        let derived = node.call("deriveaddresses", &json!([descriptor]));
        assert_eq!(derived, Ok(json!([created["address"]])));
        let script = node
            .call("decodescript", &json!([created["redeemScript"]]))
            .unwrap();
        let expected = match kind {
            "p2sh-segwit" => &script["segwit"]["p2sh-segwit"],
            "bech32" if !warns => &script["segwit"]["address"],
            _ => &script["p2sh"],
        };
        assert_eq!(&created["address"], expected);
    }
}

/// Block 103 has four transactions, each spending the one before it. A node at
/// block 102 takes them as unconfirmed transactions.
#[test]
fn chained_transactions_are_submitted_and_described() {
    let node = Node::with_blocks(102);
    let chain = &node.blocks[103].txdata[1..];
    let raws = chain
        .iter()
        .map(|transaction| serialize(transaction).to_lower_hex_string())
        .collect::<Vec<_>>();
    let txids = chain
        .iter()
        .map(|transaction| transaction.compute_txid().to_string())
        .collect::<Vec<_>>();
    let drain = || node.source.pending_transactions.lock().unwrap().drain();

    let send = |raw: &str, rate: f64| node.call("sendrawtransaction", &json!([raw, rate]));
    assert_eq!(send(&raws[1], 0.1), Err(-25), "its parent is unknown");
    // 2,880 satoshis for 144 virtual bytes.
    assert_eq!(send(&raws[0], 0.000_19), Err(-25));
    assert!(drain().is_empty());
    assert_eq!(send(&raws[0], 0.000_2), Ok(json!(txids[0])));
    assert_eq!(drain(), chain[..1]);
    let coinbase = serialize(&node.blocks[103].txdata[0]).to_lower_hex_string();
    assert_eq!(send(&coinbase, 0.1), Err(-26));
    let known = serialize(&node.blocks[102].txdata[0]).to_lower_hex_string();
    assert_eq!(send(&known, 0.1), Err(-27));

    let submit = |raws: &[String]| node.call("submitpackage", &json!([raws]));
    assert_eq!(submit(&raws[..3]), Err(-25), "a grandparent is no parent");
    let missing = submit(&raws[1..3]).unwrap();
    assert_eq!(missing["package_msg"], "transaction failed");
    assert!(drain().is_empty());
    let result = submit(&raws[..2]).unwrap();
    assert_eq!(result["package_msg"], "success");
    assert_eq!(result["replaced-transactions"], json!([]));
    let first = &result["tx-results"][chain[0].compute_wtxid().to_string()];
    let expected = json!({"txid": txids[0], "vsize": 144, "fees": {"base": 0.000_028_8}});
    assert_eq!(first, &expected);
    assert_eq!(drain().len(), 2);

    let context = transaction_admission_context(
        &node.source.chainstate,
        &node.source.headers.read().unwrap(),
        &node.source.deployments,
        true,
    )
    .unwrap();
    node.operator
        .transaction_pool
        .lock()
        .unwrap()
        .admit_package_at(
            node.source.chainstate.as_ref(),
            chain.to_vec(),
            context,
            1_700_000_000,
        )
        .unwrap();
    // The first one is known now, and is not queued a second time.
    assert_eq!(send(&raws[0], 0.1), Ok(json!(txids[0])));
    assert_eq!(
        submit(&raws[..2]).unwrap()["tx-results"],
        result["tx-results"]
    );
    assert!(drain().is_empty());

    let input = chain[1].input[0].previous_output;
    let spent = json!([[{"txid": input.txid, "vout": input.vout}]]);
    let spender = node.call("gettxspendingprevout", &spent).unwrap();
    assert_eq!(spender[0]["spendingtxid"], json!(txids[1]));

    let entry = |index: usize| {
        node.call("getmempoolentry", &json!([txids[index]]))
            .unwrap()
    };
    let second = entry(1);
    assert_eq!(second["time"], 1_700_000_000);
    assert_eq!(second["height"], 102);
    assert_eq!(second["ancestorcount"], 2);
    assert_eq!(second["descendantcount"], 3);
    assert_eq!(second["depends"], json!([txids[0]]));
    assert_eq!(second["spentby"], json!([txids[2]]));
    // Core recorded a total fee of 85,560 satoshis for this block.
    assert_eq!(entry(3)["fees"]["ancestor"], 0.000_855_6);
    assert_eq!(entry(0)["fees"]["descendant"], 0.000_855_6);
    let relatives = |method: &str| node.call(method, &json!([txids[1]])).unwrap();
    assert_eq!(relatives("getmempoolancestors"), json!([txids[0]]));
    let descendants = relatives("getmempooldescendants");
    assert_eq!(descendants.as_array().unwrap().len(), 2);
    let verbose = node.call("getmempoolancestors", &json!([txids[1], true]));
    assert_eq!(verbose.unwrap()[&txids[0]], entry(0));

    // Pooled parents supply the outputs that signatures and fees depend on.
    let combined = node.call("combinerawtransaction", &json!([[raws[1]]]));
    assert_eq!(combined, Ok(json!(raws[1])));
    let psbt = node.call("converttopsbt", &json!([raws[1], true])).unwrap();
    let updated = node.call("utxoupdatepsbt", &json!([psbt])).unwrap();
    let analysis = node.call("analyzepsbt", &json!([updated])).unwrap();
    assert_eq!(analysis["fee"], second["fees"]["base"]);
}

#[tokio::test]
async fn submitted_blocks_get_the_verdict_of_the_execution_loop() {
    let node = Node::with_blocks(102);
    let raw = |height: usize| json!([serialize(&node.blocks[height]).to_lower_hex_string()]);
    let operator = &node.operator;
    let submit = |params: Value| async move { operator.submit_block(&params).await };
    assert_eq!(submit(raw(102)).await, Ok(json!("duplicate")));
    let mut unsolved = node.blocks[103].clone();
    while unsolved
        .header
        .validate_pow(unsolved.header.target())
        .is_ok()
    {
        unsolved.header.nonce += 1;
    }
    let unsolved = json!([serialize(&unsolved).to_lower_hex_string()]);
    let dummy = json!([unsolved[0], 1]);
    assert_eq!(submit(dummy).await.unwrap_err().code, -3);
    assert_eq!(submit(unsolved).await, Ok(json!("high-hash")));
    for (verdict, answer) in [
        (Ok(()), Value::Null),
        (Err("bad-block".to_owned()), json!("bad-block")),
        (Err("duplicate header 00".to_owned()), json!("duplicate")),
        (
            Err("unknown parent 00".to_owned()),
            json!("prev-blk-not-found"),
        ),
    ] {
        let decide = async {
            let mut pending = node.source.pending_blocks.lock().unwrap().drain();
            assert_eq!(pending.len(), 1);
            assert_eq!(pending[0].block, node.blocks[103]);
            pending.remove(0).verdict.send(verdict).unwrap();
        };
        let (result, ()) = tokio::join!(submit(raw(103)), decide);
        assert_eq!(result, Ok(answer));
    }
    // Without a wait there is no verdict yet.
    let queued = node.call("submitblock", &raw(103));
    assert_eq!(queued, Ok(json!("inconclusive")));
    assert_eq!(submit(raw(103)).await, Ok(json!("duplicate")));
}

#[tokio::test]
async fn a_full_size_block_reaches_its_verdict_over_http() {
    use tower::ServiceExt;

    let node = Node::with_blocks(102);
    let mut block = node.blocks[103].clone();
    // Consensus counts four weight units for each of these bytes.
    block.txdata[0].output.push(TxOut {
        value: Amount::ZERO,
        script_pubkey: ScriptBuf::from_bytes(vec![0x6a; 990_000]),
    });
    block.header.merkle_root = block.compute_merkle_root().unwrap();
    while block.header.validate_pow(block.header.target()).is_err() {
        block.header.nonce += 1;
    }
    let token = "r".repeat(32);
    let directory = TempDir::new().unwrap();
    let audit = directory.path().join("audit.jsonl");
    let app = rpc_router_with_operator(
        Arc::clone(node.source.explorer.as_ref().unwrap()),
        None,
        LocalAuthToken::new(&token).unwrap(),
        AuthorizationAuditLog::open(audit).unwrap(),
        Some(Arc::new(node.operator)),
    );
    let raw = serialize(&block).to_lower_hex_string();
    for method in ["submitblock", "rbtc.submitblock"] {
        let body = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": [raw]});
        let request = axum::http::Request::post("/rpc")
            .header("authorization", format!("Bearer {token}"))
            .body(axum::body::Body::from(body.to_string()))
            .unwrap();
        let decide = async {
            let mut pending = node.source.pending_blocks.lock().unwrap().drain();
            assert_eq!(pending[0].block, block);
            pending.remove(0).verdict.send(Ok(())).unwrap();
        };
        let (response, ()) = tokio::join!(app.clone().oneshot(request), decide);
        let body = axum::body::to_bytes(response.unwrap().into_body(), 4_096);
        let answer: Value = serde_json::from_slice(&body.await.unwrap()).unwrap();
        assert!(answer.get("error").is_none(), "{answer}");
    }
}

#[test]
fn network_methods_report_and_control_peers() {
    let directory = TempDir::new().unwrap();
    let store = RedbPeerStore::open(directory.path().join("peers.redb"), Network::Regtest);
    let store = Arc::new(store.unwrap());
    let mut node = Node::new();
    let shared = node.operator.source.as_ref().unwrap();
    shared.install_peer_store(Some(Arc::clone(&store)));
    let (first, second) = ("203.0.113.7:8333", "[2a01:4f8::7]:8334");
    for address in [first, second] {
        let added = node.call("addnode", &json!([address, "add"])).unwrap();
        assert_eq!(added["added"], true);
    }

    let listed = node.call("getnodeaddresses", &json!([0])).unwrap();
    assert_eq!(listed.as_array().unwrap().len(), 2);
    let listed = node.call("getnodeaddresses", &json!([1, "ipv6"])).unwrap();
    assert_eq!(listed[0]["address"], "2a01:4f8::7");
    assert_eq!(listed[0]["port"], 8_334);
    assert_eq!(listed[0]["network"], "ipv6");
    assert_eq!(listed[0]["services"], 9, "NETWORK and WITNESS");
    let count = |new: u8, tried: u8| json!({"new": new, "tried": tried, "total": new + tried});
    let counts = node.call("getaddrmaninfo", &json!([])).unwrap();
    assert_eq!(counts["all_networks"], count(2, 0));
    assert_eq!(counts["ipv4"], count(1, 0));
    assert_eq!(counts["onion"], count(0, 0));

    // A banned address is not handed out until the ban is cleared.
    node.call("setban", &json!([first, "add"])).unwrap();
    let ipv4 = || node.call("getnodeaddresses", &json!([0, "ipv4"])).unwrap();
    assert_eq!(ipv4(), json!([]));
    assert_eq!(node.call("clearbanned", &json!([])), Ok(Value::Null));
    assert_eq!(ipv4().as_array().unwrap().len(), 1);
    assert_eq!(node.call("listbanned", &json!([])), Ok(json!([])));

    let entry = |address: &str, addresses: Value| {
        let connected = addresses != json!([]);
        json!({"addednode": address, "connected": connected, "addresses": addresses})
    };
    let info = node.call("getaddednodeinfo", &json!([]));
    assert_eq!(
        info,
        Ok(json!([entry(first, json!([])), entry(second, json!([]))]))
    );
    node.call("addnode", &json!([second, "remove"])).unwrap();
    assert_eq!(node.call("getaddednodeinfo", &json!([second])), Err(-24));

    let control = Arc::clone(&node.operator.runtime_control);
    let asked = || control.disconnect_requested.load(Ordering::Acquire);
    assert_eq!(node.call("disconnectnode", &json!([first])), Err(-29));
    assert!(!asked());
    node.operator.active_peer = Some(first.parse().unwrap());
    let connected = json!([{"address": first, "connected": "outbound"}]);
    let info = node.call("getaddednodeinfo", &json!([first]));
    assert_eq!(info, Ok(json!([entry(first, connected)])));
    assert_eq!(node.call("ping", &json!([])), Ok(Value::Null));
    assert!(!asked());
    assert_eq!(
        node.call("disconnectnode", &json!([first])),
        Ok(Value::Null)
    );
    assert!(asked());

    // Without an inbound listener there is no upload target.
    let totals = node.call("getnettotals", &json!([])).unwrap();
    assert!(totals["totalbytesrecv"].is_u64() && totals["totalbytessent"].is_u64());
    assert_eq!(
        totals["uploadtarget"],
        json!({
            "timeframe": 86_400,
            "target": 0,
            "target_reached": false,
            "serve_historical_blocks": true,
            "bytes_left_in_cycle": 0,
            "time_left_in_cycle": 0,
        })
    );
}

#[tokio::test]
async fn running_commands_are_listed_until_they_end() {
    let node = Node::with_blocks(102);
    let block = json!([serialize(&node.blocks[103]).to_lower_hex_string()]);
    let waiting = node.operator.execute_async("submitblock", &block);
    let info = async {
        let empty = json!([]);
        let info = node.operator.execute_async("getrpcinfo", &empty).await;
        node.source.pending_blocks.lock().unwrap().drain();
        info.unwrap().unwrap()
    };
    let (_, info) = tokio::join!(waiting, info);
    let commands = info["active_commands"].as_array().unwrap();
    let methods = commands.iter().map(|command| &command["method"]);
    assert_eq!(methods.collect::<Vec<_>>(), ["submitblock", "getrpcinfo"]);
    assert!(commands[0]["duration"].is_u64());
    let left = node.call("getrpcinfo", &json!([])).unwrap();
    assert_eq!(left, json!({"active_commands": []}));
}

#[tokio::test]
async fn admission_refuses_a_coinbase_from_the_rpc_and_from_a_peer() {
    let node = Node::new();
    let mut coinbase = node.blocks[103].txdata[0].clone();
    // Without a witness the pool remembers the rejection by txid.
    coinbase.input[0].witness.clear();
    let raw = serialize(&coinbase).to_lower_hex_string();
    let verdicts = node.call("testmempoolaccept", &json!([[raw]])).unwrap();
    assert_eq!(verdicts[0]["allowed"], false);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let remote = listener.local_addr().unwrap();
    let txid = coinbase.compute_txid();
    let serve = async {
        let (mut peer, _) = accept_peer(listener, peer_version(7)).await;
        for message in [
            NetworkMessage::Tx(coinbase),
            NetworkMessage::Headers(Vec::new()),
        ] {
            peer.write_message(message).await.unwrap();
        }
        peer
    };
    let magic = Network::Regtest.magic();
    let connect = connect_outbound(remote, magic, 8, "/rbtcd:test/".to_owned(), 0);
    let (_peer, session) = tokio::join!(serve, connect);
    let mut session = session.unwrap();
    session.receive_headers().await.unwrap();

    let mut headers = HeaderDag::new(Network::Regtest);
    for block in &node.blocks[1..] {
        headers.insert(block.header).unwrap();
    }
    admit_pending_peer_transactions(
        &mut session,
        &node.source.transaction_pool,
        None,
        None,
        &VecDeque::new(),
        &broadcast::channel(1).0,
        &node.source.chainstate,
        &headers,
        &node.source.deployments,
        true,
        None,
    )
    .unwrap();
    let pool = node.source.transaction_pool.lock().unwrap();
    assert!(pool.is_empty() && pool.is_recently_rejected(txid));
}
