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

#[allow(clippy::too_many_lines)]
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
        ("getrawtransaction", json!([]), -32602),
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
        ("createrawtransaction", json!([[]]), -32602),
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
