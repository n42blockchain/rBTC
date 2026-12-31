use super::*;
use serde_json::{Value, json};

/// An operator over a real regtest data source whose tip is block one.
struct Node {
    operator: NodeRpcOperator,
    _directory: TempDir,
    _lease: SharedInboundSourceLease,
}

impl Node {
    fn new() -> Self {
        let directory = TempDir::new().unwrap();
        let (source, _, _) = dry_run_test_source(directory.path());
        let shared = Arc::new(SharedInboundSource::new(0, None, ServiceFlags::NONE));
        let lease = shared.install(Arc::new(source));
        Self {
            operator: template_test_operator(Some(shared), true),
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
    for (method, params, code) in [
        ("getmemoryinfo", json!([1]), -3),
        ("getmemoryinfo", json!(["mallocinfo"]), -8),
        ("getmemoryinfo", json!(["foobar"]), -8),
        ("getnetworkhashps", json!(["a"]), -3),
        ("getnetworkhashps", json!([0]), -8),
        ("getnetworkhashps", json!([-2]), -8),
        ("getnetworkhashps", json!([1, -2]), -8),
        ("getnetworkhashps", json!([1, 2]), -8),
    ] {
        assert_eq!(node.call(method, &params), Err(code), "{method} {params}");
    }
}

#[test]
fn chain_status_methods_match_core_regtest_values() {
    let node = Node::new();
    let genesis = "0f9188f13cb7b2c71f2a335e3a4fc328bf5beb436012afca590b1a11466e2206";
    assert_eq!(node.call("getblockcount", &json!([])), Ok(json!(0)));
    assert_eq!(
        node.call("getbestblockhash", &json!([])),
        Ok(json!(genesis))
    );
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
    assert_eq!(info["blocks"], 1);
    assert_eq!(info["bits"], "207fffff");
    assert_eq!(info["target"], target);
    assert_eq!(info["chain"], "regtest");
    assert_eq!(
        info["next"],
        json!({"height": 2, "bits": "207fffff", "difficulty": difficulty, "target": target})
    );
    // One block of work two, 600 seconds after genesis.
    assert_eq!(info["networkhashps"], json!(2.0 / 600.0));
    assert_eq!(
        node.call("getnetworkhashps", &json!([-1])),
        Ok(json!(2.0 / 600.0))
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
