//! Address, descriptor and message methods. None of them takes a private key.

use std::str::FromStr;

use bdk_wallet::miniscript::{
    Descriptor, DescriptorPublicKey, ForEachKey,
    descriptor::{Wildcard, checksum::desc_checksum},
};
use bitcoin::{
    Address, AddressType, Network, NetworkKind, PublicKey, ScriptBuf,
    hex::{DisplayHex, FromHex},
    opcodes::all::OP_CHECKMULTISIG,
    script::Builder,
    secp256k1::Secp256k1,
    sign_message::{MessageSignature, signed_msg_hash},
};
use rbtc::psbt_envelope::decode_base64;
use serde_json::{Value, json};

use super::{
    LocalRpcOperatorError, NodeRpcOperator, Params, RpcResult, array, error, integer, string,
    transaction::{
        MAX_ELEMENT_SIZE, MAX_MULTISIG_KEYS, address, multisig_descriptor, script_type,
        with_checksum,
    },
};

pub(super) fn validate_address(node: &NodeRpcOperator, params: &Params<'_>) -> RpcResult {
    let Some(address) = address(string(params.required(0)?)?, node.network()?) else {
        return Ok(json!({
            "isvalid": false,
            "error_locations": [],
            "error": "Invalid or unsupported Segwit (Bech32) or Base58 encoding.",
        }));
    };
    let script = address.script_pubkey();
    let program = address.witness_program();
    let mut result = json!({
        "isvalid": true,
        "address": address,
        "scriptPubKey": script.to_hex_string(),
        "iswitness": program.is_some(),
    });
    let kind = script_type(&script);
    match kind {
        // Core does not say what an unknown witness version holds.
        "witness_unknown" => {}
        _ => {
            result["isscript"] = json!(!matches!(kind, "pubkeyhash" | "witness_v0_keyhash"));
        }
    }
    // For the anchor Core gives neither the version nor the program.
    if let Some(program) = program.filter(|_| kind != "anchor") {
        result["witness_version"] = json!(program.version().to_num());
        let program = program.program().as_bytes();
        result["witness_program"] = json!(program.to_lower_hex_string());
    }
    Ok(result)
}

pub(super) fn verify_message(node: &NodeRpcOperator, params: &Params<'_>) -> RpcResult {
    let expected = address(string(params.required(0)?)?, node.network()?)
        .ok_or(error(-5, "Invalid address"))?;
    let (signature, message) = (string(params.required(1)?)?, string(params.required(2)?)?);
    if expected.address_type() != Some(AddressType::P2pkh) {
        return Err(error(-3, "Address does not refer to key"));
    }
    let signature = decode_base64(signature, signature.len())
        .map_err(|_| error(-3, "Malformed base64 encoding"))?;
    let valid = MessageSignature::from_slice(&signature).is_ok_and(|signature| {
        let secp = Secp256k1::verification_only();
        signature
            .is_signed_by_address(&secp, &expected, signed_msg_hash(message))
            .unwrap_or(false)
    });
    Ok(json!(valid))
}

pub(super) fn create_multisig(node: &NodeRpcOperator, params: &Params<'_>) -> RpcResult {
    let network = node.network()?;
    let required = integer(params.required(0)?)?;
    let mut keys = Vec::new();
    for key in array(params.required(1)?)? {
        let key = Vec::from_hex(string(key)?).ok();
        let key = key.and_then(|key| PublicKey::from_slice(&key).ok());
        keys.push(key.ok_or(error(-5, "Pubkey must be a valid hex-encoded public key"))?);
    }
    let kind = params.get(2).map_or(Ok("legacy"), string)?;
    if !["legacy", "p2sh-segwit", "bech32"].contains(&kind) {
        return Err(error(
            -5,
            "Unknown address type, or one without multisig support",
        ));
    }
    let count = i64::try_from(keys.len()).unwrap_or(i64::MAX);
    if required < 1 {
        return Err(error(
            -8,
            "a multisignature address must require at least one key to redeem",
        ));
    }
    if count < required {
        return Err(error(-8, "not enough keys supplied"));
    }
    if keys.len() > MAX_MULTISIG_KEYS {
        return Err(error(-8, "Number of keys involved is larger than 20"));
    }
    let script = keys
        .iter()
        .fold(Builder::new().push_int(required), Builder::push_key)
        .push_int(count)
        .push_opcode(OP_CHECKMULTISIG)
        .into_script();
    // Segwit signature checks do not take uncompressed keys.
    let segwit = kind != "legacy" && keys.iter().all(|key| key.compressed);
    if !segwit && script.len() > MAX_ELEMENT_SIZE {
        return Err(error(-8, "redeemScript exceeds size limit of 520 bytes"));
    }
    let body = multisig_descriptor(&script).ok_or(super::STORAGE)?;
    let p2sh = |script: &ScriptBuf| Address::p2sh_from_hash(script.script_hash(), network);
    let (address, body) = match kind {
        "bech32" if segwit => (Address::p2wsh(&script, network), format!("wsh({body})")),
        _ if segwit => (p2sh(&script.to_p2wsh()), format!("sh(wsh({body}))")),
        _ => (p2sh(&script), format!("sh({body})")),
    };
    let mut result = json!({
        "address": address,
        "redeemScript": script.to_hex_string(),
        "descriptor": with_checksum(&body),
    });
    if kind != "legacy" && !segwit {
        result["warnings"] = json!([
            "Unable to make chosen address type, please ensure no uncompressed public keys are present."
        ]);
    }
    Ok(result)
}

const INVALID_DESCRIPTOR: LocalRpcOperatorError = error(
    -5,
    "Descriptor is invalid, of an unsupported kind, or has private keys",
);

enum Parsed {
    /// `addr()` or `raw()`: one script whose keys are unknown.
    Script(ScriptBuf),
    /// One descriptor for every path of a multipath descriptor.
    Keys(Vec<Descriptor<DescriptorPublicKey>>),
}

/// Parses a descriptor without private keys, and checks its checksum if any.
fn parse(text: &str, network: Network) -> RpcResult<Parsed> {
    let (body, checksum) = split_checksum(text);
    if checksum.is_some_and(|given| desc_checksum(body).ok().as_deref() != Some(given)) {
        return Err(error(-5, "Provided checksum does not match"));
    }
    let inner = |name| body.strip_prefix(name)?.strip_suffix(')');
    if let Some(text) = inner("addr(") {
        let address = address(text, network).ok_or(error(-5, "Address is not valid"))?;
        return Ok(Parsed::Script(address.script_pubkey()));
    }
    if let Some(text) = inner("raw(") {
        let script = ScriptBuf::from_hex(text).map_err(|_| INVALID_DESCRIPTOR)?;
        return Ok(Parsed::Script(script));
    }
    let descriptor =
        Descriptor::<DescriptorPublicKey>::from_str(body).map_err(|_| INVALID_DESCRIPTOR)?;
    if descriptor.for_any_key(|key| {
        let key = match key {
            DescriptorPublicKey::Single(_) => return false,
            DescriptorPublicKey::XPub(key) => key.xkey.network,
            DescriptorPublicKey::MultiXPub(key) => key.xkey.network,
        };
        key != NetworkKind::from(network)
    }) {
        return Err(error(-5, "Descriptor has a key of another network"));
    }
    descriptor
        .into_single_descriptors()
        .map(Parsed::Keys)
        .map_err(|_| INVALID_DESCRIPTOR)
}

fn split_checksum(text: &str) -> (&str, Option<&str>) {
    text.split_once('#')
        .map_or((text, None), |(body, checksum)| (body, Some(checksum)))
}

pub(super) fn get_descriptor_info(node: &NodeRpcOperator, params: &Params<'_>) -> RpcResult {
    let text = string(params.required(0)?)?;
    let parsed = parse(text, node.network()?)?;
    let (body, _) = split_checksum(text);
    let mut result = json!({
        "descriptor": with_checksum(body),
        "checksum": desc_checksum(body).map_err(|_| INVALID_DESCRIPTOR)?,
        "isrange": false,
        "issolvable": false,
        "hasprivatekeys": false,
    });
    if let Parsed::Keys(descriptors) = parsed {
        // Core keeps the hardened marker of the input.
        let marker = if body.contains('\'') { "'" } else { "h" };
        let texts = descriptors.iter().map(|descriptor| {
            let text = format!("{descriptor:#}").replace('\'', marker);
            with_checksum(&text)
        });
        let texts = texts.collect::<Vec<_>>();
        result["isrange"] = json!(descriptors.iter().any(Descriptor::has_wildcard));
        result["issolvable"] = json!(true);
        result["descriptor"] = json!(texts[0]);
        if texts.len() > 1 {
            result["multipath_expansion"] = json!(texts);
        }
    }
    Ok(result)
}

/// Bounds the key derivations of one call: addresses times descriptor length.
const MAX_DERIVATION_WORK: u64 = 100_000;

pub(super) fn derive_addresses(node: &NodeRpcOperator, params: &Params<'_>) -> RpcResult {
    let network = node.network()?;
    let text = string(params.required(0)?)?;
    let range = params.get(1).map(parse_range).transpose()?;
    if split_checksum(text).1.is_none() {
        return Err(error(-5, "Missing checksum"));
    }
    let parsed = parse(text, network)?;
    let ranged = matches!(&parsed, Parsed::Keys(keys) if keys.iter().any(Descriptor::has_wildcard));
    let (begin, end) = match (range, ranged) {
        (Some(_), false) => {
            return Err(error(
                -8,
                "Range should not be specified for an un-ranged descriptor",
            ));
        }
        (None, true) => {
            return Err(error(-8, "Range must be specified for a ranged descriptor"));
        }
        (range, _) => range.unwrap_or((0, 0)),
    };
    let to_address = |script: &ScriptBuf| {
        Address::from_script(script, network)
            .map_err(|_| error(-5, "Descriptor does not have a corresponding address"))
    };
    let descriptors = match parsed {
        Parsed::Script(script) => return Ok(json!([to_address(&script)?])),
        Parsed::Keys(descriptors) => descriptors,
    };
    let length = (text.len() * descriptors.len()) as u64;
    if u64::from(end - begin + 1).saturating_mul(length) > MAX_DERIVATION_WORK {
        return Err(error(-8, "Range is too large"));
    }
    // Hardened steps need a private key, and make the derivation below panic.
    let hardened = |key: &DescriptorPublicKey| {
        key.has_hardened_step()
            || matches!(key, DescriptorPublicKey::XPub(key) if key.wildcard == Wildcard::Hardened)
    };
    if descriptors.iter().any(|keys| keys.for_any_key(hardened)) {
        return Err(error(-5, "Cannot derive script without private keys"));
    }
    let secp = Secp256k1::verification_only();
    let derived = descriptors.iter().map(|descriptor| {
        let addresses = (begin..=end).map(|index| {
            let derived = descriptor.derived_descriptor(&secp, index);
            to_address(&derived.map_err(|_| INVALID_DESCRIPTOR)?.script_pubkey())
        });
        addresses.collect::<RpcResult<Vec<_>>>()
    });
    let mut derived = derived.collect::<RpcResult<Vec<_>>>()?;
    Ok(if derived.len() == 1 {
        json!(derived.remove(0))
    } else {
        json!(derived)
    })
}

/// Core's `ParseDescriptorRange`: an end, or a begin and an end.
fn parse_range(value: &Value) -> RpcResult<(u32, u32)> {
    let (begin, end) = match value {
        Value::Array(range) => match range.as_slice() {
            [begin, end] => (begin.as_i64(), end.as_i64()),
            _ => (None, None),
        },
        _ => (Some(0), value.as_i64()),
    };
    let (Some(begin), Some(end)) = (begin, end) else {
        return Err(error(
            -8,
            "Range must be specified as end or as [begin,end]",
        ));
    };
    if begin > end {
        return Err(error(
            -8,
            "Range specified as [begin,end] must not have begin after end",
        ));
    }
    let begin =
        u32::try_from(begin).map_err(|_| error(-8, "Range should be greater or equal than 0"))?;
    let end = u32::try_from(end)
        .ok()
        .filter(|end| end >> 31 == 0)
        .ok_or(error(-8, "End of range is too high"))?;
    Ok((begin, end))
}
