//! Raw transaction and script methods.

use bdk_wallet::miniscript::{Miniscript, Segwitv0, descriptor::checksum::desc_checksum};
use bitcoin::{
    Address, Amount, Denomination, Network, OutPoint, PublicKey, Script, ScriptBuf, Sequence,
    Transaction, TxIn, TxOut, Txid, Witness, WitnessVersion, XOnlyPublicKey,
    absolute::LockTime,
    consensus::{deserialize, serialize},
    ecdsa,
    hashes::Hash,
    hex::DisplayHex,
    opcodes::all as opcodes,
    script::{Instruction, PushBytesBuf, read_scriptint_non_minimal},
    sighash::SighashCache,
    transaction::Version,
};
use rbtc::{
    blockchain::MAX_BLOCK_WEIGHT,
    chainstate::is_unspendable,
    utxo::{OutPointKey, Utxo},
};
use serde_json::{Value, json};
use std::{collections::HashMap, str::FromStr};

use super::{
    Chain, INVALID_PARAMS, NodeRpcOperator, Params, RpcResult, STORAGE, WRONG_TYPE, array, boolean,
    error, hash, hex, integer, string,
};

/// Core's limits for one valid script and one pushed element.
const MAX_SCRIPT_SIZE: usize = 10_000;
pub(super) const MAX_ELEMENT_SIZE: usize = 520;
pub(super) const MAX_MULTISIG_KEYS: usize = 20;

/// Satoshis as Core's bitcoin amount. Every amount up to 21 million bitcoin
/// has its own nearest double, so the printed decimal is exact.
#[allow(clippy::cast_precision_loss)]
pub(super) fn btc(sats: u64) -> Value {
    json!(sats as f64 / 100_000_000.0)
}

/// Core's `AmountFromValue`: a bitcoin amount as a number or a string.
pub(super) fn amount(value: &Value) -> RpcResult<Amount> {
    let number = match value {
        // Core takes the grammar of a JSON number, without blanks around it.
        Value::String(text) if text.contains(char::is_whitespace) => None,
        Value::String(text) => serde_json::from_str::<f64>(text).ok(),
        Value::Number(number) => number.as_f64(),
        _ => return Err(error(-3, "Amount is not a number or string")),
    };
    number
        .map(|number| (number, format!("{number:.8}")))
        // Eight decimals, unless that would round the given number.
        .filter(|(number, text)| text.parse() == Ok(*number))
        .and_then(|(_, text)| Amount::from_str_in(&text, Denomination::Bitcoin).ok())
        .filter(|amount| *amount <= Amount::MAX_MONEY)
        .ok_or(error(-3, "Invalid amount"))
}

pub(super) fn address(text: &str, network: Network) -> Option<Address> {
    Address::from_str(text).ok()?.require_network(network).ok()
}

/// Core's `DecodeHexTx`: tries the witness format and the plain format, which
/// differ in how they read a transaction without inputs.
pub(super) fn decode_transaction(raw: &[u8], witness: Option<bool>) -> Option<Transaction> {
    let extended = || {
        deserialize::<Transaction>(raw)
            .ok()
            .filter(|transaction| !transaction.input.is_empty())
    };
    let plain = || {
        let (version, input, output, lock_time) =
            deserialize::<(Version, Vec<TxIn>, Vec<TxOut>, LockTime)>(raw).ok()?;
        Some(Transaction {
            version,
            lock_time,
            input,
            output,
        })
    };
    match witness {
        Some(true) => extended(),
        Some(false) => plain(),
        None => {
            let extended = extended();
            if extended.as_ref().is_some_and(has_sane_scripts) {
                return extended;
            }
            let plain = plain();
            if plain.as_ref().is_some_and(has_sane_scripts) {
                return plain;
            }
            extended.or(plain)
        }
    }
}

pub(super) fn encode_transaction(transaction: &Transaction) -> Vec<u8> {
    if transaction.input.is_empty() {
        // The bitcoin crate writes the witness marker here; Core does not.
        return serialize(&(
            transaction.version,
            &transaction.input,
            &transaction.output,
            transaction.lock_time,
        ));
    }
    serialize(transaction)
}

fn has_sane_scripts(transaction: &Transaction) -> bool {
    let sane = |script: &Script| script.len() <= MAX_SCRIPT_SIZE && has_valid_ops(script);
    (transaction.is_coinbase()
        || transaction
            .input
            .iter()
            .all(|input| sane(&input.script_sig)))
        && transaction
            .output
            .iter()
            .all(|output| sane(&output.script_pubkey))
}

pub(super) fn has_valid_ops(script: &Script) -> bool {
    script.instructions().all(|instruction| match instruction {
        Ok(Instruction::PushBytes(bytes)) => bytes.len() <= MAX_ELEMENT_SIZE,
        Ok(Instruction::Op(op)) => op.to_u8() <= opcodes::OP_NOP10.to_u8(),
        Err(_) => false,
    })
}

/// Core's `ScriptToAsmStr`.
pub(super) fn script_asm(script: &Script, decode_signatures: bool) -> String {
    let decode_signatures = decode_signatures && !is_unspendable(script);
    script
        .instructions()
        .map(|instruction| match instruction {
            Ok(Instruction::PushBytes(bytes)) if bytes.len() <= 4 => {
                read_scriptint_non_minimal(bytes.as_bytes())
                    .expect("four bytes always hold a script number")
                    .to_string()
            }
            Ok(Instruction::PushBytes(bytes)) => {
                let bytes = bytes.as_bytes();
                match ecdsa::Signature::from_slice(bytes) {
                    Ok(signature) if decode_signatures => format!(
                        "{}[{}]",
                        bytes[..bytes.len() - 1].to_lower_hex_string(),
                        signature.sighash_type.to_string().replace("SIGHASH_", "")
                    ),
                    _ => bytes.to_lower_hex_string(),
                }
            }
            Ok(Instruction::Op(op)) => match op.to_u8() {
                0x4f => "-1".to_owned(),
                number @ 0x51..=0x60 => (number - 0x50).to_string(),
                0xb1 => "OP_CHECKLOCKTIMEVERIFY".to_owned(),
                0xb2 => "OP_CHECKSEQUENCEVERIFY".to_owned(),
                0xbb..=0xfe => "OP_UNKNOWN".to_owned(),
                _ => op.to_string(),
            },
            Err(_) => "[error]".to_owned(),
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// The key of a pay-to-pubkey script, when its length matches its header.
fn p2pk_key(script: &Script) -> Option<&[u8]> {
    let key = match script.as_bytes() {
        [33, key @ .., 0xac] if key.len() == 33 => key,
        [65, key @ .., 0xac] if key.len() == 65 => key,
        _ => return None,
    };
    is_key_sized(key).then_some(key)
}

fn is_key_sized(key: &[u8]) -> bool {
    match key.first() {
        Some(2 | 3) => key.len() == 33,
        Some(4 | 6 | 7) => key.len() == 65,
        _ => false,
    }
}

/// Required signatures and keys of a bare multisig script.
pub(super) fn multisig(script: &Script) -> Option<(usize, Vec<&[u8]>)> {
    let instructions = script
        .instructions_minimal()
        .collect::<Result<Vec<_>, _>>()
        .ok()?;
    let [
        required,
        keys @ ..,
        total,
        Instruction::Op(opcodes::OP_CHECKMULTISIG),
    ] = instructions.as_slice()
    else {
        return None;
    };
    let count = |instruction: &Instruction<'_>| usize::try_from(instruction.script_num()?).ok();
    let keys = keys
        .iter()
        .map(|key| {
            let key = key.push_bytes()?.as_bytes();
            is_key_sized(key).then_some(key)
        })
        .collect::<Option<Vec<_>>>()?;
    let required = count(required)?;
    (count(total)? == keys.len()
        && keys.len() <= MAX_MULTISIG_KEYS
        && (1..=keys.len()).contains(&required))
    .then_some((required, keys))
}

/// Core's name for the output type of a script.
pub(super) fn script_type(script: &Script) -> &'static str {
    match script.witness_version() {
        _ if script.is_p2sh() => "scripthash",
        Some(WitnessVersion::V0) if script.is_p2wpkh() => "witness_v0_keyhash",
        Some(WitnessVersion::V0) if script.is_p2wsh() => "witness_v0_scripthash",
        Some(WitnessVersion::V0) => "nonstandard",
        Some(_) if script.is_p2tr() => "witness_v1_taproot",
        Some(_) if script.as_bytes() == [0x51, 2, 0x4e, 0x73] => "anchor",
        Some(_) => "witness_unknown",
        None if script.is_op_return()
            && Script::from_bytes(&script.as_bytes()[1..]).is_push_only() =>
        {
            "nulldata"
        }
        None if p2pk_key(script).is_some() => "pubkey",
        None if script.is_p2pkh() => "pubkeyhash",
        None if multisig(script).is_some() => "multisig",
        None => "nonstandard",
    }
}

/// Core's descriptor for a script whose keys and inner scripts are unknown.
fn script_descriptor(script: &Script, network: Network) -> String {
    let valid = |key: &[u8]| PublicKey::from_slice(key).is_ok();
    let taproot_key = || XOnlyPublicKey::from_slice(&script.as_bytes()[2..]).ok();
    let body = if let Some(key) = p2pk_key(script).filter(|key| valid(key)) {
        format!("pk({})", key.to_lower_hex_string())
    } else if let Some(body) = multisig_descriptor(script) {
        body
    } else if let Some(key) = script.is_p2tr().then(taproot_key).flatten() {
        format!("rawtr({key})")
    } else if let Ok(address) = Address::from_script(script, network) {
        format!("addr({address})")
    } else {
        format!("raw({})", script.to_hex_string())
    };
    with_checksum(&body)
}

pub(super) fn multisig_descriptor(script: &Script) -> Option<String> {
    let (required, keys) = multisig(script)?;
    let mut body = format!("multi({required}");
    for key in keys {
        PublicKey::from_slice(key).ok()?;
        body.push(',');
        body.push_str(&key.to_lower_hex_string());
    }
    Some(body + ")")
}

pub(super) fn with_checksum(body: &str) -> String {
    let checksum = desc_checksum(body).expect("a descriptor has only valid characters");
    format!("{body}#{checksum}")
}

/// Core's `ScriptToUniv` for an output script.
pub(super) fn script_json(script: &Script, network: Network, include_hex: bool) -> Value {
    let mut entry = json!({
        "asm": script_asm(script, false),
        "desc": script_descriptor(script, network),
        "type": script_type(script),
    });
    if include_hex {
        entry["hex"] = json!(script.to_hex_string());
    }
    if let Ok(address) = Address::from_script(script, network) {
        entry["address"] = json!(address);
    }
    entry
}

/// Core's `TxToUniv`. With `spent` the result also has the fee and, on every
/// input, the previous output.
pub(super) fn transaction_json(
    transaction: &Transaction,
    network: Network,
    spent: Option<&HashMap<OutPoint, Utxo>>,
) -> RpcResult {
    let coinbase = transaction.is_coinbase();
    let mut value_in = 0_u64;
    let inputs = transaction.input.iter().map(|input| {
        let mut entry = if coinbase {
            json!({"coinbase": input.script_sig.to_hex_string()})
        } else {
            json!({
                "txid": input.previous_output.txid,
                "vout": input.previous_output.vout,
                "scriptSig": {
                    "asm": script_asm(&input.script_sig, true),
                    "hex": input.script_sig.to_hex_string(),
                },
            })
        };
        if !input.witness.is_empty() {
            entry["txinwitness"] = witness_json(&input.witness);
        }
        if let Some(spent) = spent.filter(|_| !coinbase) {
            let previous = spent.get(&input.previous_output).ok_or(STORAGE)?;
            value_in += previous.value_sats;
            entry["prevout"] = json!({
                "generated": previous.is_coinbase,
                "height": previous.height,
                "value": btc(previous.value_sats),
                "scriptPubKey": script_json(
                    Script::from_bytes(&previous.script_pubkey), network, true,
                ),
            });
        }
        entry["sequence"] = json!(input.sequence.0);
        Ok(entry)
    });
    let inputs = inputs.collect::<RpcResult<Vec<_>>>()?;
    let outputs = transaction
        .output
        .iter()
        .enumerate()
        .map(|(index, output)| {
            json!({
                "value": btc(output.value.to_sat()),
                "n": index,
                "scriptPubKey": script_json(&output.script_pubkey, network, true),
            })
        });
    let mut entry = json!({
        "txid": transaction.compute_txid(),
        "hash": transaction.compute_wtxid(),
        "version": u32::from_ne_bytes(transaction.version.0.to_ne_bytes()),
        "size": encode_transaction(transaction).len(),
        "vsize": transaction.vsize(),
        "weight": transaction.weight().to_wu(),
        "locktime": transaction.lock_time.to_consensus_u32(),
        "vin": inputs,
        "vout": outputs.collect::<Vec<_>>(),
    });
    if spent.is_some() && !coinbase {
        let value_out = transaction
            .output
            .iter()
            .map(|output| output.value.to_sat());
        let fee = value_in.checked_sub(value_out.sum()).ok_or(STORAGE)?;
        entry["fee"] = btc(fee);
    }
    Ok(entry)
}

pub(super) fn witness_json(witness: &Witness) -> Value {
    witness
        .iter()
        .map(DisplayHex::to_lower_hex_string)
        .collect()
}

pub(super) fn decode_raw_transaction(node: &NodeRpcOperator, params: &Params<'_>) -> RpcResult {
    let raw = params.required(0)?;
    let witness = params.get(1).map(boolean).transpose()?;
    let transaction = decode_transaction(&hex_or(raw, "TX decode failed")?, witness)
        .ok_or(error(-22, "TX decode failed"))?;
    transaction_json(&transaction, node.network()?, None)
}

/// Hex whose malformed form is, as in Core, a decode error.
pub(super) fn hex_or(value: &Value, message: &'static str) -> RpcResult<Vec<u8>> {
    string(value)?;
    hex(value).map_err(|_| error(-22, message))
}

pub(super) fn decode_script(node: &NodeRpcOperator, params: &Params<'_>) -> RpcResult {
    let network = node.network()?;
    let script = match params.required(0)? {
        Value::String(text) if text.is_empty() => ScriptBuf::new(),
        script => ScriptBuf::from_bytes(hex(script)?),
    };
    let mut entry = script_json(&script, network, false);
    let kind = script_type(&script);
    let wrappable = matches!(
        kind,
        "multisig"
            | "nonstandard"
            | "pubkey"
            | "pubkeyhash"
            | "witness_v0_keyhash"
            | "witness_v0_scripthash"
    ) && has_valid_ops(&script)
        && !is_unspendable(&script)
        && !script.instructions().flatten().any(
            |instruction| matches!(instruction, Instruction::Op(op) if is_op_success(op.to_u8())),
        );
    if !wrappable {
        return Ok(entry);
    }
    let p2sh = |script: &Script| Address::p2sh_from_hash(script.script_hash(), network);
    entry["p2sh"] = json!(p2sh(&script));
    let segwit = match kind {
        // Segwit signature checks do not take uncompressed keys.
        "pubkey" => match PublicKey::from_slice(p2pk_key(&script).ok_or(STORAGE)?) {
            Ok(key) if key.compressed => {
                ScriptBuf::new_p2wpkh(&key.wpubkey_hash().map_err(|_| STORAGE)?)
            }
            _ => return Ok(entry),
        },
        "multisig"
            if multisig(&script)
                .is_some_and(|(_, keys)| keys.iter().any(|key| key.len() != 33)) =>
        {
            return Ok(entry);
        }
        "pubkeyhash" => ScriptBuf::new_p2wpkh(&bitcoin::WPubkeyHash::from_byte_array(
            script.as_bytes()[3..23]
                .try_into()
                .expect("a hash of 20 bytes"),
        )),
        "multisig" | "nonstandard" => script.to_p2wsh(),
        _ => return Ok(entry),
    };
    let mut wrapped = script_json(&segwit, network, true);
    if segwit.is_p2wsh() {
        if let Some(body) = witness_script_descriptor(&script) {
            wrapped["desc"] = json!(with_checksum(&format!("wsh({body})")));
        }
    }
    wrapped["p2sh-segwit"] = json!(p2sh(&segwit));
    entry["segwit"] = wrapped;
    Ok(entry)
}

/// Core's `IsOpSuccess` within the range of valid pre-tapscript opcodes.
const fn is_op_success(op: u8) -> bool {
    matches!(
        op,
        80 | 98 | 126..=129 | 131..=134 | 137 | 138 | 141 | 142 | 149..=153
    )
}

fn witness_script_descriptor(script: &Script) -> Option<String> {
    multisig_descriptor(script).or_else(|| {
        let miniscript = Miniscript::<PublicKey, Segwitv0>::parse(script).ok()?;
        let body = miniscript.to_string();
        // A bare key hash cannot be written as a descriptor.
        (!body.contains("raw_pk")).then_some(body)
    })
}

pub(super) fn create_raw_transaction(node: &NodeRpcOperator, params: &Params<'_>) -> RpcResult {
    let transaction = construct_transaction(node, params)?;
    Ok(json!(
        encode_transaction(&transaction).to_lower_hex_string()
    ))
}

/// Core's `ConstructTransaction` over the parameters inputs, outputs,
/// locktime, replaceable and version.
pub(super) fn construct_transaction(
    node: &NodeRpcOperator,
    params: &Params<'_>,
) -> RpcResult<Transaction> {
    let bad = |message| error(-8, message);
    let lock_time = u32::try_from(params.get(2).map_or(Ok(0), integer)?)
        .map_err(|_| bad("Invalid parameter, locktime out of range"))?;
    let replaceable = params.get(3).map(boolean).transpose()?;
    let version = i32::try_from(params.get(4).map_or(Ok(2), integer)?)
        .ok()
        .filter(|version| (1..=3).contains(version))
        .ok_or(bad("Invalid parameter, version out of range(1~3)"))?;
    let default_sequence = if replaceable.unwrap_or(true) {
        Sequence::ENABLE_RBF_NO_LOCKTIME
    } else if lock_time != 0 {
        Sequence::ENABLE_LOCKTIME_NO_RBF
    } else {
        Sequence::MAX
    };
    let mut input = Vec::new();
    for entry in array(params.required(0)?)? {
        if !entry.is_object() {
            return Err(WRONG_TYPE);
        }
        let vout = entry
            .get("vout")
            .and_then(Value::as_i64)
            .ok_or(bad("Invalid parameter, missing vout key"))?;
        let vout = u32::try_from(vout).map_err(|_| bad("Invalid parameter, vout out of range"))?;
        let sequence = match entry.get("sequence") {
            Some(Value::Number(sequence)) => sequence
                .as_u64()
                .and_then(|sequence| u32::try_from(sequence).ok())
                .map(Sequence)
                .ok_or(bad("Invalid parameter, sequence number is out of range"))?,
            _ => default_sequence,
        };
        input.push(TxIn {
            previous_output: OutPoint::new(hash(&entry["txid"])?, vout),
            sequence,
            ..TxIn::default()
        });
    }
    let output = parse_outputs(params.required(1)?, node.network()?)?;
    if replaceable == Some(true)
        && !input.is_empty()
        && !input.iter().any(|input| input.sequence.is_rbf())
    {
        return Err(bad(
            "Invalid parameter combination: Sequence number(s) contradict replaceable option",
        ));
    }
    Ok(Transaction {
        version: Version(version),
        lock_time: LockTime::from_consensus(lock_time),
        input,
        output,
    })
}

fn parse_outputs(outputs: &Value, network: Network) -> RpcResult<Vec<TxOut>> {
    let bad = |message| error(-8, message);
    let entries = match outputs {
        Value::Array(entries) => entries.as_slice(),
        // Parsed JSON objects keep neither key order nor repeated keys.
        Value::Object(fields) if fields.len() > 1 => {
            return Err(bad(
                "Invalid parameter, give several outputs as an array to keep their order",
            ));
        }
        Value::Object(fields) if fields.is_empty() => &[],
        Value::Object(_) => std::slice::from_ref(outputs),
        _ => return Err(WRONG_TYPE),
    };
    let mut parsed = Vec::<TxOut>::new();
    let mut has_data = false;
    for entry in entries {
        let mut fields = entry
            .as_object()
            .ok_or(bad(
                "Invalid parameter, key-value pair not an object as expected",
            ))?
            .iter();
        let (Some((name, value)), None) = (fields.next(), fields.next()) else {
            return Err(bad(
                "Invalid parameter, key-value pair must contain exactly one key",
            ));
        };
        if name == "data" {
            if std::mem::replace(&mut has_data, true) {
                return Err(bad("Invalid parameter, duplicate key: data"));
            }
            let data = hex(value).map_err(|_| bad("Data must be hexadecimal string"))?;
            let data = PushBytesBuf::try_from(data).map_err(|_| INVALID_PARAMS)?;
            parsed.push(TxOut {
                value: Amount::ZERO,
                script_pubkey: ScriptBuf::new_op_return(data),
            });
            continue;
        }
        let value = amount(value)?;
        let script_pubkey = address(name, network)
            .ok_or(error(-5, "Invalid Bitcoin address"))?
            .script_pubkey();
        if parsed
            .iter()
            .any(|output| output.script_pubkey == script_pubkey)
        {
            return Err(bad("Invalid parameter, duplicated address"));
        }
        parsed.push(TxOut {
            value,
            script_pubkey,
        });
    }
    Ok(parsed)
}

/// Largest transaction one answer carries. No standard transaction is larger.
const MAX_ANSWER_TRANSACTION_WEIGHT: u64 = MAX_BLOCK_WEIGHT / 10;

pub(super) fn get_raw_transaction(node: &NodeRpcOperator, params: &Params<'_>) -> RpcResult {
    let txid: Txid = hash(params.required(0)?)?;
    let verbosity = match params.get(1) {
        None => 0,
        Some(Value::Bool(verbose)) => i64::from(*verbose),
        Some(value) => integer(value)?,
    };
    let network = node.network()?;
    let genesis = bitcoin::constants::genesis_block(network);
    if txid.to_raw_hash() == genesis.header.merkle_root.to_raw_hash() {
        return Err(error(
            -5,
            "The genesis block coinbase is not considered an ordinary transaction and cannot be retrieved",
        ));
    }
    let named_block = params.get(2).map(hash).transpose()?;
    let pooled = named_block.is_none().then(|| node.pooled(&txid)).flatten();
    let (transaction, block) = if let Some(transaction) = pooled {
        (transaction, None)
    } else {
        let chain = node.chain()?;
        let info = match named_block {
            Some(hash) => chain
                .find(hash)
                .map_err(|_| error(-5, "Block hash not found"))?,
            None => chain
                .confirming_block(txid)?
                .ok_or(error(-5, "No such mempool or blockchain transaction"))?,
        };
        let transaction = chain
            .block(info.hash)?
            .txdata
            .into_iter()
            .find(|transaction| transaction.compute_txid() == txid)
            .ok_or(error(-5, "No such transaction found in the provided block"))?;
        (transaction, Some((chain, info)))
    };
    if transaction.weight().to_wu() > MAX_ANSWER_TRANSACTION_WEIGHT {
        return Err(error(
            -1,
            "Transaction is too large for one answer; read its block with rbtc.getblockchunk",
        ));
    }
    let raw = encode_transaction(&transaction).to_lower_hex_string();
    if verbosity <= 0 {
        return Ok(json!(raw));
    }
    let spent = match &block {
        Some((chain, info)) if verbosity >= 2 => Some(chain.spent(info.hash)?),
        _ => None,
    };
    let mut entry = transaction_json(&transaction, network, spent.as_ref())?;
    entry["hex"] = json!(raw);
    if let Some((chain, info)) = block {
        if named_block.is_some() {
            entry["in_active_chain"] = json!(true);
        }
        entry["blockhash"] = json!(info.hash);
        entry["confirmations"] = json!(chain.height - info.height + 1);
        entry["time"] = json!(info.header.time);
        entry["blocktime"] = json!(info.header.time);
    }
    Ok(entry)
}

impl NodeRpcOperator {
    pub(super) fn pooled(&self, txid: &Txid) -> Option<Transaction> {
        self.with_pool(|pool| pool.transaction(txid))
    }

    /// An unspent output of the chain or of a pooled transaction.
    pub(super) fn previous_output(
        &self,
        chain: &Chain,
        outpoint: OutPoint,
    ) -> RpcResult<Option<TxOut>> {
        if let Some(parent) = self.pooled(&outpoint.txid) {
            return Ok(parent.output.get(outpoint.vout as usize).cloned());
        }
        let utxo = chain
            .source
            .utxo(OutPointKey::from(outpoint))
            .map_err(|_| STORAGE)?;
        Ok(utxo.map(|utxo| TxOut {
            value: Amount::from_sat(utxo.value_sats),
            script_pubkey: ScriptBuf::from_bytes(utxo.script_pubkey),
        }))
    }
}

pub(super) fn combine_raw_transaction(node: &NodeRpcOperator, params: &Params<'_>) -> RpcResult {
    let variants = array(params.required(0)?)?
        .iter()
        .map(|value| {
            decode_transaction(&hex_or(value, "TX decode failed")?, None)
                .ok_or(error(-22, "TX decode failed"))
        })
        .collect::<RpcResult<Vec<_>>>()?;
    let first = variants.first().ok_or(error(-22, "Missing transactions"))?;
    let chain = node.chain()?;
    let previous = first
        .input
        .iter()
        .map(|input| {
            node.previous_output(&chain, input.previous_output)?
                .ok_or(error(-25, "Input not found or already spent"))
        })
        .collect::<RpcResult<Vec<_>>>()?;
    let merged = merge_signatures(&variants, first.clone(), &previous);
    Ok(json!(encode_transaction(&merged).to_lower_hex_string()))
}

/// Gives every input of `merged` the signatures found in the variants.
pub(in crate::node) fn merge_signatures(
    variants: &[Transaction],
    mut merged: Transaction,
    previous: &[TxOut],
) -> Transaction {
    for input in &mut merged.input {
        input.script_sig = ScriptBuf::new();
        input.witness = Witness::new();
    }
    let blank = merged.clone();
    for index in 0..merged.input.len() {
        let mut candidates = variants
            .iter()
            .filter_map(|variant| variant.input.get(index))
            .collect::<Vec<_>>();
        candidates.dedup();
        let complete = candidates.iter().find(|candidate| {
            let mut signed = blank.clone();
            copy_signature(&mut signed.input[index], candidate);
            is_signed(&signed, index, previous)
        });
        if let Some(candidate) = complete {
            copy_signature(&mut merged.input[index], candidate);
        } else if let Some(partial) = merge_multisig(&blank, index, &previous[index], &candidates) {
            copy_signature(&mut merged.input[index], &partial);
        }
    }
    merged
}

fn copy_signature(target: &mut TxIn, source: &TxIn) {
    target.script_sig.clone_from(&source.script_sig);
    target.witness.clone_from(&source.witness);
}

/// Whether one input satisfies every consensus script rule.
pub(in crate::node) fn is_signed(
    transaction: &Transaction,
    index: usize,
    previous: &[TxOut],
) -> bool {
    let outputs = previous
        .iter()
        .map(|output| bitcoinconsensus::Utxo {
            script_pubkey: output.script_pubkey.as_bytes().as_ptr(),
            script_pubkey_len: u32::try_from(output.script_pubkey.len()).unwrap_or(u32::MAX),
            value: i64::try_from(output.value.to_sat()).unwrap_or(i64::MAX),
        })
        .collect::<Vec<_>>();
    bitcoinconsensus::verify(
        previous[index].script_pubkey.as_bytes(),
        previous[index].value.to_sat(),
        &serialize(transaction),
        Some(&outputs),
        index,
    )
    .is_ok()
}

/// Collects the valid signatures of every candidate for one multisig input,
/// bare or behind P2SH, P2WSH or both, as Core's signature merge does.
fn merge_multisig(
    transaction: &Transaction,
    index: usize,
    previous: &TxOut,
    candidates: &[&TxIn],
) -> Option<TxIn> {
    let mut result = transaction.input[index].clone();
    let mut script = previous.script_pubkey.clone();
    let mut redeem = None;
    if script.is_p2sh() {
        let inner = candidates.iter().find_map(|input| {
            let last = input.script_sig.instructions().last()?.ok()?;
            let inner = Script::from_bytes(last.push_bytes()?.as_bytes());
            (inner.to_p2sh() == script).then(|| inner.to_owned())
        })?;
        redeem = Some(inner.clone());
        script = inner;
    }
    let segwit = script.is_p2wsh();
    if segwit {
        script = candidates.iter().find_map(|input| {
            let inner = Script::from_bytes(input.witness.last()?);
            (inner.to_p2wsh() == script).then(|| inner.to_owned())
        })?;
    }
    let (required, keys) = multisig(&script)?;
    let pushes = candidates.iter().flat_map(|input| {
        let script_sig = input.script_sig.instructions().flatten();
        let script_sig = script_sig.filter_map(|push| Some(push.push_bytes()?.as_bytes()));
        input.witness.iter().chain(script_sig).collect::<Vec<_>>()
    });
    let signatures = pushes
        .filter_map(|push| ecdsa::Signature::from_slice(push).ok())
        .collect::<Vec<_>>();
    let mut cache = SighashCache::new(transaction);
    let secp = bitcoin::secp256k1::Secp256k1::verification_only();
    let mut valid = Vec::new();
    for key in &keys {
        let key = PublicKey::from_slice(key).ok()?;
        let signature = signatures.iter().find(|signature| {
            let digest = if segwit {
                cache
                    .p2wsh_signature_hash(index, &script, previous.value, signature.sighash_type)
                    .map(Hash::to_byte_array)
                    .ok()
            } else {
                cache
                    .legacy_signature_hash(index, &script, signature.sighash_type.to_u32())
                    .map(Hash::to_byte_array)
                    .ok()
            };
            digest.is_some_and(|digest| {
                let message = bitcoin::secp256k1::Message::from_digest(digest);
                key.verify(&secp, &message, signature).is_ok()
            })
        });
        valid.extend(signature.map(|signature| signature.to_vec()));
    }
    valid.truncate(required);
    // The empty element that CHECKMULTISIG drops, then the signatures. Core
    // leaves an empty element for each signature that is still missing.
    let mut stack = vec![Vec::new()];
    stack.extend(valid);
    stack.resize(required + 1, Vec::new());
    if segwit {
        stack.push(script.to_bytes());
        result.witness = Witness::from_slice(&stack);
        stack = Vec::new();
    }
    stack.extend(redeem.map(ScriptBuf::into_bytes));
    let mut script_sig = ScriptBuf::new();
    for element in stack {
        script_sig.push_slice(PushBytesBuf::try_from(element).ok()?);
    }
    result.script_sig = script_sig;
    Some(result)
}
