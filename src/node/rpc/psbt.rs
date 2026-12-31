//! Partially signed transaction methods. None of them takes a private key.

use std::{collections::BTreeMap, fmt::LowerHex};

use bdk_wallet::miniscript::psbt::PsbtExt;
use bitcoin::{
    Amount, OutPoint, Psbt, PublicKey, ScriptBuf, TapLeafHash, Transaction, TxOut, Witness,
    XOnlyPublicKey,
    bip32::KeySource,
    ecdsa,
    hashes::hash160,
    hex::DisplayHex,
    psbt::{
        Input,
        raw::{Key, ProprietaryKey},
    },
    secp256k1::{self, Secp256k1},
    transaction::Version,
};
use rand::seq::SliceRandom;
use rbtc::{
    api::MAX_RPC_BODY_BYTES,
    chainstate::is_unspendable,
    psbt_envelope::{decode_base64, validate_envelope},
};
use serde_json::{Map, Value, json};

use super::{
    NodeRpcOperator, Params, RpcResult, STORAGE, array, boolean, error, string,
    transaction::{
        btc, construct_transaction, decode_transaction, encode_transaction, hex_or, is_signed,
        multisig, script_asm, script_json, transaction_json, witness_json,
    },
};

/// Core's `DecodeBase64PSBT`.
fn decode(value: &Value) -> RpcResult<Psbt> {
    const FAILED: super::LocalRpcOperatorError = error(-22, "TX decode failed");
    let raw = decode_base64(string(value)?, MAX_RPC_BODY_BYTES).map_err(|_| FAILED)?;
    let psbt = Psbt::deserialize(&raw).map_err(|_| FAILED)?;
    validate_envelope(&raw, psbt.inputs.len(), psbt.outputs.len()).map_err(|_| FAILED)?;
    for (input, spending) in psbt.inputs.iter().zip(&psbt.unsigned_tx.input) {
        let outpoint = spending.previous_output;
        if input.non_witness_utxo.as_ref().is_some_and(|parent| {
            parent.compute_txid() != outpoint.txid || parent.output.len() <= outpoint.vout as usize
        }) {
            return Err(error(
                -22,
                "TX decode failed Non-witness UTXO does not match outpoint",
            ));
        }
    }
    Ok(psbt)
}

fn blank(mut transaction: Transaction) -> RpcResult<Psbt> {
    for input in &mut transaction.input {
        input.script_sig = ScriptBuf::new();
        input.witness = Witness::new();
    }
    Psbt::from_unsigned_tx(transaction).map_err(|_| STORAGE)
}

fn encoded(psbt: &Psbt) -> Value {
    json!(psbt.to_string())
}

/// The output every input spends, where the PSBT names it.
fn funding(psbt: &Psbt) -> Vec<Option<TxOut>> {
    let inputs = psbt.inputs.iter().zip(&psbt.unsigned_tx.input);
    inputs
        .map(|(input, spending)| match &input.non_witness_utxo {
            Some(parent) => parent
                .output
                .get(spending.previous_output.vout as usize)
                .cloned(),
            None => input.witness_utxo.clone(),
        })
        .collect()
}

/// The fee, when every spent output is known and all values are in range.
fn fee(psbt: &Psbt, funding: &[Option<TxOut>]) -> Option<u64> {
    let add = |total: Amount, output: &TxOut| {
        total
            .checked_add(output.value)
            .filter(|total| *total <= Amount::MAX_MONEY)
    };
    let mut spent = funding.iter();
    let spent = spent.try_fold(Amount::ZERO, |total, output| add(total, output.as_ref()?))?;
    let mut created = psbt.unsigned_tx.output.iter();
    let created = created.try_fold(Amount::ZERO, add)?;
    spent.checked_sub(created).map(Amount::to_sat)
}

pub(super) fn create_psbt(node: &NodeRpcOperator, params: &Params<'_>) -> RpcResult {
    Ok(encoded(&blank(construct_transaction(node, params)?)?))
}

pub(super) fn convert_to_psbt(params: &Params<'_>) -> RpcResult {
    let raw = hex_or(params.required(0)?, "TX decode failed")?;
    let permit_signatures = params.get(1).map_or(Ok(false), boolean)?;
    let transaction = decode_transaction(&raw, params.get(2).map(boolean).transpose()?)
        .ok_or(error(-22, "TX decode failed"))?;
    let mut inputs = transaction.input.iter();
    if !permit_signatures
        && inputs.any(|input| !input.script_sig.is_empty() || !input.witness.is_empty())
    {
        return Err(error(
            -22,
            "Inputs must not have scriptSigs and scriptWitnesses",
        ));
    }
    Ok(encoded(&blank(transaction)?))
}

pub(super) fn combine_psbt(params: &Params<'_>) -> RpcResult {
    let mut psbts = array(params.required(0)?)?.iter().map(decode);
    let mut merged = psbts
        .next()
        .ok_or(error(-8, "Parameter 'txs' cannot be empty"))??;
    for psbt in psbts {
        let psbt = psbt?;
        // The library leaves the signature hash type out.
        for (input, other) in merged.inputs.iter_mut().zip(&psbt.inputs) {
            input.sighash_type = input.sighash_type.or(other.sighash_type);
        }
        merged
            .combine(psbt)
            .map_err(|_| error(-8, "PSBTs not compatible (different transactions)"))?;
    }
    Ok(encoded(&merged))
}

pub(super) fn join_psbts(params: &Params<'_>) -> RpcResult {
    let values = array(params.required(0)?)?;
    if values.len() <= 1 {
        return Err(error(-8, "At least two PSBTs are required to join PSBTs."));
    }
    let psbts = values.iter().map(decode).collect::<RpcResult<Vec<_>>>()?;
    let mut joined = psbts[0].clone();
    joined.unsigned_tx.version = joined.unsigned_tx.version.max(Version::ONE);
    let (mut inputs, mut outputs) = (Vec::new(), Vec::new());
    for psbt in psbts {
        let transaction = psbt.unsigned_tx;
        let target = &mut joined.unsigned_tx;
        target.version = target.version.max(transaction.version);
        if transaction.lock_time.to_consensus_u32() < target.lock_time.to_consensus_u32() {
            target.lock_time = transaction.lock_time;
        }
        inputs.extend(transaction.input.into_iter().zip(psbt.inputs));
        outputs.extend(transaction.output.into_iter().zip(psbt.outputs));
        for (key, value) in psbt.xpub {
            joined.xpub.entry(key).or_insert(value);
        }
        for (key, value) in psbt.unknown {
            joined.unknown.entry(key).or_insert(value);
        }
        for (key, value) in psbt.proprietary {
            joined.proprietary.entry(key).or_insert(value);
        }
    }
    let mut spent = std::collections::HashSet::<OutPoint>::new();
    if !inputs
        .iter()
        .all(|(input, _)| spent.insert(input.previous_output))
    {
        return Err(error(-8, "Input exists in multiple PSBTs"));
    }
    // The order must not tell which input came from which PSBT.
    inputs.shuffle(&mut rand::rng());
    outputs.shuffle(&mut rand::rng());
    (joined.unsigned_tx.input, joined.inputs) = inputs.into_iter().unzip();
    (joined.unsigned_tx.output, joined.outputs) = outputs.into_iter().unzip();
    Ok(encoded(&joined))
}

/// Largest total of parent transactions that one update adds.
const MAX_ADDED_PARENT_BYTES: usize = 1_000_000;

/// Adds the spent outputs known from the mempool and the chainstate.
pub(super) fn utxo_update_psbt(node: &NodeRpcOperator, params: &Params<'_>) -> RpcResult {
    let mut psbt = decode(params.required(0)?)?;
    let chain = node.chain()?;
    let mut added_bytes = 0;
    for (input, spending) in psbt.inputs.iter_mut().zip(&psbt.unsigned_tx.input) {
        let outpoint = spending.previous_output;
        if input.non_witness_utxo.is_none() {
            input.non_witness_utxo = node
                .pooled(&outpoint.txid)
                .filter(|parent| parent.output.len() > outpoint.vout as usize);
            let added = input.non_witness_utxo.as_ref();
            added_bytes += added.map_or(0, Transaction::total_size);
            if added_bytes > MAX_ADDED_PARENT_BYTES {
                return Err(error(-1, "Parent transactions are too large for one PSBT"));
            }
        }
        let output = match &input.non_witness_utxo {
            Some(parent) => parent.output.get(outpoint.vout as usize).cloned(),
            None => node.previous_output(&chain, outpoint)?,
        };
        if let Some(output) = output.filter(|output| output.script_pubkey.is_witness_program()) {
            input.witness_utxo = Some(output);
        }
    }
    Ok(encoded(&psbt))
}

fn is_final(input: &Input) -> bool {
    input.final_script_sig.is_some() || input.final_script_witness.is_some()
}

/// The transaction with every final script, and whether each input satisfies
/// the consensus script rules.
fn verified(psbt: &Psbt, funding: &[Option<TxOut>]) -> (Transaction, Vec<bool>) {
    let transaction = psbt.clone().extract_tx_unchecked_fee_rate();
    // An unknown output leaves its own input incomplete; a placeholder keeps
    // the others checkable, except for Taproot, which commits to all of them.
    let previous = funding
        .iter()
        .map(|output| output.clone().unwrap_or(TxOut::NULL))
        .collect::<Vec<_>>();
    let valid = (0..previous.len())
        .map(|index| {
            funding[index].is_some()
                && is_final(&psbt.inputs[index])
                && is_signed(&transaction, index, &previous)
        })
        .collect();
    (transaction, valid)
}

pub(super) fn finalize_psbt(params: &Params<'_>) -> RpcResult {
    let mut psbt = decode(params.required(0)?)?;
    let extract = params.get(1).map_or(Ok(true), boolean)?;
    let secp = Secp256k1::verification_only();
    for index in 0..psbt.inputs.len() {
        // An input that cannot be finalized yet stays as it is.
        let _ = psbt.finalize_inp_mut(&secp, index);
    }
    let (transaction, valid) = verified(&psbt, &funding(&psbt));
    let complete = valid.into_iter().all(|valid| valid);
    Ok(if complete && extract {
        json!({
            "hex": encode_transaction(&transaction).to_lower_hex_string(),
            "complete": true,
        })
    } else {
        json!({"psbt": encoded(&psbt), "complete": complete})
    })
}

/// What an input that is not final still needs, and the role that adds it.
fn missing(input: &Input, output: &TxOut) -> (Map<String, Value>, &'static str) {
    let mut missing = Map::new();
    let mut script = output.script_pubkey.clone();
    if script.is_p2sh() {
        match &input.redeem_script {
            Some(redeem) if redeem.to_p2sh() == script => script.clone_from(redeem),
            _ => {
                let hash = script.as_bytes()[2..22].to_lower_hex_string();
                missing.insert("redeemscript".to_owned(), json!(hash));
                return (missing, "updater");
            }
        }
    }
    if script.is_p2wsh() {
        match &input.witness_script {
            Some(witness) if witness.to_p2wsh() == script => script.clone_from(witness),
            _ => {
                let hash = script.as_bytes()[2..34].to_lower_hex_string();
                missing.insert("witnessscript".to_owned(), json!(hash));
                return (missing, "updater");
            }
        }
    }
    let known = |hash: hash160::Hash| {
        let keys = input.bip32_derivation.keys().copied().map(PublicKey::new);
        keys.chain(input.partial_sigs.keys().copied())
            .find(|key| key.pubkey_hash().to_raw_hash() == hash)
    };
    let hash = match script.as_bytes() {
        bytes if script.is_p2pkh() => Some(&bytes[3..23]),
        bytes if script.is_p2wpkh() => Some(&bytes[2..22]),
        _ => None,
    };
    let (required, keys) = if let Some(hash) = hash {
        let raw = <[u8; 20]>::try_from(hash).expect("a hash of 20 bytes");
        let Some(key) = known(bitcoin::hashes::Hash::from_byte_array(raw)) else {
            missing.insert("pubkeys".to_owned(), json!([hash.to_lower_hex_string()]));
            return (missing, "updater");
        };
        (1, vec![key])
    } else if let Some(key) = script.p2pk_public_key() {
        (1, vec![key])
    } else if let Some((required, keys)) = multisig(&script) {
        let keys = keys.into_iter().map(PublicKey::from_slice);
        (required, keys.filter_map(Result::ok).collect())
    } else {
        // Taproot and other scripts: no list of keys, only whether a signer
        // has the data it needs.
        let known =
            !script.is_p2tr() || input.tap_internal_key.is_some() || !input.tap_scripts.is_empty();
        return (missing, if known { "signer" } else { "updater" });
    };
    let unsigned = keys
        .iter()
        .filter(|key| !input.partial_sigs.contains_key(key))
        .map(|key| key.pubkey_hash().to_string())
        .collect::<Vec<_>>();
    if keys.len() - unsigned.len() >= required {
        return (missing, "finalizer");
    }
    missing.insert("signatures".to_owned(), json!(unsigned));
    (missing, "signer")
}

/// Core's `AnalyzePSBT`, without the size and feerate estimates.
pub(super) fn analyze_psbt(params: &Params<'_>) -> RpcResult {
    const ROLES: [&str; 4] = ["updater", "signer", "finalizer", "extractor"];
    let psbt = decode(params.required(0)?)?;
    let funding = funding(&psbt);
    for output in funding.iter().flatten() {
        let problem = if output.value > Amount::MAX_MONEY {
            "PSBT is not valid. An input has invalid value"
        } else if is_unspendable(&output.script_pubkey) {
            "PSBT is not valid. An input spends unspendable output"
        } else {
            continue;
        };
        return Ok(json!({"next": "creator", "error": problem}));
    }
    let secp = Secp256k1::verification_only();
    let (_, valid) = verified(&psbt, &funding);
    let mut next = ROLES.len() - 1;
    let mut inputs = Vec::new();
    for (index, output) in funding.iter().enumerate() {
        let (missing, role) = match output {
            _ if valid[index] => (Map::new(), "extractor"),
            None => (Map::new(), "updater"),
            Some(_) if psbt.clone().finalize_inp_mut(&secp, index).is_ok() => {
                (Map::new(), "finalizer")
            }
            Some(output) => missing(&psbt.inputs[index], output),
        };
        next = next.min(ROLES.iter().position(|name| *name == role).ok_or(STORAGE)?);
        let mut entry = json!({
            "has_utxo": output.is_some(),
            "is_final": valid[index],
            "next": role,
        });
        if !missing.is_empty() {
            entry["missing"] = json!(missing);
        }
        inputs.push(entry);
    }
    let mut result = json!({"next": ROLES[next]});
    if !inputs.is_empty() {
        result["inputs"] = json!(inputs);
    }
    if let Some(fee) = fee(&psbt, &funding) {
        result["fee"] = btc(fee);
    }
    Ok(result)
}

/// Collects the fields of one PSBT map; empty ones are left out, as in Core.
struct Fields(Map<String, Value>);

impl Fields {
    fn set(&mut self, name: &str, value: Option<Value>) {
        if let Some(value) = value {
            self.0.insert(name.to_owned(), value);
        }
    }

    fn list(&mut self, name: &str, values: impl Iterator<Item = Value>) {
        let values = values.collect::<Vec<_>>();
        self.set(name, (!values.is_empty()).then(|| json!(values)));
    }

    fn preimages<H: AsRef<[u8]>>(&mut self, name: &str, preimages: &BTreeMap<H, Vec<u8>>) {
        let preimages = preimages.iter().map(|(hash, preimage)| {
            let hash = hash.as_ref().to_lower_hex_string();
            (hash, json!(preimage.to_lower_hex_string()))
        });
        let preimages = preimages.collect::<Map<_, _>>();
        self.set(name, (!preimages.is_empty()).then(|| json!(preimages)));
    }

    fn key_paths(&mut self, paths: &BTreeMap<secp256k1::PublicKey, KeySource>) {
        self.list(
            "bip32_derivs",
            paths.iter().map(|(key, source)| key_path(key, source)),
        );
    }

    fn taproot_key_paths(
        &mut self,
        paths: &BTreeMap<XOnlyPublicKey, (Vec<TapLeafHash>, KeySource)>,
    ) {
        self.list(
            "taproot_bip32_derivs",
            paths.iter().map(|(key, (leaves, source))| {
                let mut entry = key_path(key, source);
                entry["leaf_hashes"] = json!(leaves);
                entry
            }),
        );
    }

    fn unknown(&mut self, map: &BTreeMap<Key, Vec<u8>>) {
        let unknown = unknown(map);
        self.set("unknown", (!map.is_empty()).then_some(unknown));
    }
}

fn key_path(key: &impl LowerHex, (fingerprint, path): &KeySource) -> Value {
    let steps = path.into_iter().map(|step| format!("/{step}"));
    json!({
        "pubkey": format!("{key:x}"),
        "master_fingerprint": fingerprint,
        "path": format!("m{}", steps.collect::<String>().replace('\'', "h")),
    })
}

fn unknown(map: &BTreeMap<Key, Vec<u8>>) -> Value {
    map.iter()
        .map(|(key, value)| {
            let name = format!("{:02x}{}", key.type_value, key.key.to_lower_hex_string());
            (name, json!(value.to_lower_hex_string()))
        })
        .collect::<Map<_, _>>()
        .into()
}

fn proprietary((key, value): (&ProprietaryKey, &Vec<u8>)) -> Value {
    json!({
        "identifier": key.prefix.to_lower_hex_string(),
        "subtype": key.subtype,
        "key": key.key.to_lower_hex_string(),
        "value": value.to_lower_hex_string(),
    })
}

#[allow(clippy::too_many_lines)]
pub(super) fn decode_psbt(node: &NodeRpcOperator, params: &Params<'_>) -> RpcResult {
    let network = node.network()?;
    let psbt = decode(params.required(0)?)?;
    let script = |script: &Option<ScriptBuf>| {
        let script = script.as_ref()?;
        let mut entry = script_json(script, network, true);
        // Core names neither a descriptor nor an address here.
        for name in ["desc", "address"] {
            entry.as_object_mut()?.remove(name);
        }
        Some(entry)
    };
    let mut inputs = Vec::new();
    for input in &psbt.inputs {
        let mut fields = Fields(Map::new());
        let output = |output: &TxOut| {
            json!({
                "amount": btc(output.value.to_sat()),
                "scriptPubKey": script_json(&output.script_pubkey, network, true),
            })
        };
        fields.set("witness_utxo", input.witness_utxo.as_ref().map(output));
        let parent = input.non_witness_utxo.as_ref();
        let parent = parent.map(|parent| transaction_json(parent, network, None));
        fields.set("non_witness_utxo", parent.transpose()?);
        let signatures = input.partial_sigs.iter();
        let signatures = signatures.map(|(key, signature): (&PublicKey, &ecdsa::Signature)| {
            (key.to_string(), json!(signature.to_string()))
        });
        let signatures = signatures.collect::<Map<_, _>>();
        fields.set(
            "partial_signatures",
            (!signatures.is_empty()).then(|| json!(signatures)),
        );
        let sighash = input.sighash_type.map(|kind| {
            // Core shows an empty string for a type without a name.
            let name = kind.ecdsa_hash_ty().map(|kind| kind.to_string());
            json!(name.unwrap_or_default().replace("SIGHASH_", ""))
        });
        fields.set("sighash", sighash);
        fields.set("redeem_script", script(&input.redeem_script));
        fields.set("witness_script", script(&input.witness_script));
        fields.key_paths(&input.bip32_derivation);
        let script_sig = input.final_script_sig.as_ref();
        fields.set(
            "final_scriptSig",
            script_sig.map(
                |script| json!({"asm": script_asm(script, true), "hex": script.to_hex_string()}),
            ),
        );
        let witness = input.final_script_witness.as_ref();
        fields.set("final_scriptwitness", witness.map(witness_json));
        fields.preimages("ripemd160_preimages", &input.ripemd160_preimages);
        fields.preimages("sha256_preimages", &input.sha256_preimages);
        fields.preimages("hash160_preimages", &input.hash160_preimages);
        fields.preimages("hash256_preimages", &input.hash256_preimages);
        let signature = input.tap_key_sig.as_ref();
        let signature = signature.map(|signature| json!(signature.to_vec().to_lower_hex_string()));
        fields.set("taproot_key_path_sig", signature);
        fields.list(
            "taproot_script_path_sigs",
            input
                .tap_script_sigs
                .iter()
                .map(|((key, leaf), signature)| {
                    json!({
                        "pubkey": key,
                        "leaf_hash": leaf,
                        "sig": signature.to_vec().to_lower_hex_string(),
                    })
                }),
        );
        // One entry per leaf, with every control block given for it.
        let mut leaves = BTreeMap::<_, Vec<String>>::new();
        for (control, (script, version)) in &input.tap_scripts {
            let control = control.serialize().to_lower_hex_string();
            leaves.entry((script, version)).or_default().push(control);
        }
        fields.list(
            "taproot_scripts",
            leaves.into_iter().map(|((script, version), controls)| {
                json!({
                    "script": script.to_hex_string(),
                    "leaf_ver": version.to_consensus(),
                    "control_blocks": controls,
                })
            }),
        );
        fields.taproot_key_paths(&input.tap_key_origins);
        let key = input.tap_internal_key;
        fields.set("taproot_internal_key", key.map(|key| json!(key)));
        let root = input.tap_merkle_root;
        fields.set("taproot_merkle_root", root.map(|root| json!(root)));
        fields.list("proprietary", input.proprietary.iter().map(proprietary));
        fields.unknown(&input.unknown);
        inputs.push(fields.0);
    }
    let outputs = psbt.outputs.iter().map(|output| {
        let mut fields = Fields(Map::new());
        fields.set("redeem_script", script(&output.redeem_script));
        fields.set("witness_script", script(&output.witness_script));
        fields.key_paths(&output.bip32_derivation);
        let key = output.tap_internal_key;
        fields.set("taproot_internal_key", key.map(|key| json!(key)));
        let leaves = output.tap_tree.iter().flat_map(|tree| tree.script_leaves());
        fields.list(
            "taproot_tree",
            leaves.map(|leaf| {
                json!({
                    "depth": leaf.merkle_branch().len(),
                    "leaf_ver": leaf.version().to_consensus(),
                    "script": leaf.script().to_hex_string(),
                })
            }),
        );
        fields.taproot_key_paths(&output.tap_key_origins);
        fields.list("proprietary", output.proprietary.iter().map(proprietary));
        fields.unknown(&output.unknown);
        fields.0
    });
    let outputs = outputs.collect::<Vec<_>>();
    let xpubs = psbt.xpub.iter().map(|(xpub, source)| {
        let mut entry = key_path(&xpub.public_key, source);
        let entry_fields = entry.as_object_mut()?;
        entry_fields.remove("pubkey");
        entry_fields.insert("xpub".to_owned(), json!(xpub));
        Some(entry)
    });
    let mut result = json!({
        "tx": transaction_json(&psbt.unsigned_tx, network, None)?,
        "global_xpubs": xpubs.collect::<Option<Vec<_>>>(),
        "psbt_version": psbt.version,
        "proprietary": psbt.proprietary.iter().map(proprietary).collect::<Vec<_>>(),
        "unknown": unknown(&psbt.unknown),
        "inputs": inputs,
        "outputs": outputs,
    });
    if let Some(fee) = fee(&psbt, &funding(&psbt)) {
        result["fee"] = btc(fee);
    }
    Ok(result)
}
