//! Network-specific buried deployments and consensus script flags.
//!
//! Values mirror the Bitcoin Core 26 sources bundled by the pinned
//! `bitcoinconsensus` dependency, including regtest's `-vbparams` override
//! semantics for Taproot.

use std::{
    collections::HashMap,
    fmt,
    str::FromStr,
    sync::{Arc, PoisonError, RwLock},
};

use bitcoin::{BlockHash, Network, consensus::serialize, hashes::Hash, p2p::Magic};
use serde_json::json;
use thiserror::Error;

use crate::{
    block_execution::BlockDeploymentContext, blockchain::block_subsidy_with_interval,
    headers::HeaderDag, signet::DEFAULT_SIGNET_CHALLENGE,
};

const VERSION_BITS_TOP_MASK: u32 = 0xE000_0000;
const VERSION_BITS_TOP_BITS: u32 = 0x2000_0000;
const TAPROOT_BIT: u32 = 2;
const TAPROOT_START_TIME: u32 = 1_619_222_400;
const TAPROOT_TIMEOUT: u32 = 1_628_640_000;
const ALWAYS_ACTIVE: i64 = -1;
const NEVER_ACTIVE: i64 = -2;
const CONFIG_ENCODING_VERSION: u8 = 1;
const BURIED_CONFIG_ENCODING_VERSION: u8 = 2;
const CUSTOM_SIGNET_CONFIG_ENCODING_VERSION: u8 = 3;
// Versions 1-3 above describe the same parameters without a network tag, so two
// networks that happen to share every deployment value produce identical bytes.
// Versions 4-6 append the network and are what `consensus_id` emits now; the
// older encodings are still accepted once, for in-place migration.
const NETWORK_BOUND_CONFIG_ENCODING_VERSION: u8 = 4;
const NETWORK_BOUND_BURIED_CONFIG_ENCODING_VERSION: u8 = 5;
const NETWORK_BOUND_CUSTOM_SIGNET_CONFIG_ENCODING_VERSION: u8 = 6;
const BITCOIN_HALVING_INTERVAL: u32 = 210_000;
const REGTEST_HALVING_INTERVAL: u32 = 150;
const BIP34_IMPLIES_BIP30_LIMIT: u32 = 1_983_702;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ActivationHeights {
    bip34: u32,
    bip65: u32,
    bip66: u32,
    csv: u32,
    segwit: u32,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ThresholdState {
    Defined,
    Started,
    LockedIn,
    Active,
    Failed,
}

impl ThresholdState {
    const fn name(self) -> &'static str {
        match self {
            Self::Defined => "defined",
            Self::Started => "started",
            Self::LockedIn => "locked_in",
            Self::Active => "active",
            Self::Failed => "failed",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct VersionBitsParams {
    period: u32,
    threshold: u32,
    start_time: i64,
    timeout: i64,
    min_activation_height: i32,
}

/// Complete deployment parameters used while validating one network.
#[derive(Clone)]
pub struct DeploymentConfig {
    network: Network,
    taproot: VersionBitsParams,
    activation_heights: ActivationHeights,
    signet_challenge: Option<Arc<[u8]>>,
    custom_signet: bool,
    taproot_state_cache: Arc<RwLock<HashMap<BlockHash, ThresholdState>>>,
}

impl fmt::Debug for DeploymentConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DeploymentConfig")
            .field("network", &self.network)
            .field("taproot", &self.taproot)
            .field("activation_heights", &self.activation_heights)
            .field("signet_challenge", &self.signet_challenge)
            .field("custom_signet", &self.custom_signet)
            .finish_non_exhaustive()
    }
}

impl PartialEq for DeploymentConfig {
    fn eq(&self, other: &Self) -> bool {
        self.network == other.network
            && self.taproot == other.taproot
            && self.activation_heights == other.activation_heights
            && self.signet_challenge == other.signet_challenge
            && self.custom_signet == other.custom_signet
    }
}

impl Eq for DeploymentConfig {}

/// Invalid deployment configuration.
#[derive(Debug, Error, Eq, PartialEq)]
pub enum DeploymentConfigError {
    /// Core-compatible version-bits overrides are a regtest-only facility.
    #[error("--vbparams is only supported with --network regtest")]
    RegtestOnly,
    /// Core-compatible buried-deployment overrides are a regtest-only facility.
    #[error("--testactivationheight is only supported with --network regtest")]
    TestActivationRegtestOnly,
    /// The value did not have Core's deployment:start:end[:min_height] shape.
    #[error("malformed --vbparams; expected deployment:start:end[:min_activation_height]")]
    Malformed,
    /// rBTC does not implement the named version-bits deployment.
    #[error("unsupported version-bits deployment: {0}")]
    UnknownDeployment(String),
    /// Start time was not a signed 64-bit integer.
    #[error("invalid version-bits start time: {0}")]
    StartTime(String),
    /// Timeout was not a signed 64-bit integer.
    #[error("invalid version-bits timeout: {0}")]
    Timeout(String),
    /// Minimum activation height was not a signed 32-bit integer.
    #[error("invalid version-bits minimum activation height: {0}")]
    MinimumActivationHeight(String),
    /// A buried-deployment override did not have Core's name@height shape.
    #[error("malformed --testactivationheight; expected name@height")]
    TestActivationMalformed,
    /// The buried deployment name is not supported by Bitcoin Core 26.
    #[error("unsupported buried deployment: {0}")]
    UnknownBuriedDeployment(String),
    /// The buried activation height was outside Core's accepted range.
    #[error("invalid buried activation height: {0}")]
    BuriedActivationHeight(String),
    /// The deployment configuration and header DAG select different networks.
    #[error("deployment configuration network does not match header network")]
    NetworkMismatch,
    /// Custom Signet parameters only apply to the Signet network.
    #[error("--signetchallenge is only supported with --network signet")]
    SignetOnly,
}

impl DeploymentConfig {
    /// Returns the pinned default deployment parameters for `network`.
    #[must_use]
    pub fn for_network(network: Network) -> Self {
        let taproot = match network {
            Network::Bitcoin => VersionBitsParams {
                period: 2_016,
                threshold: 1_815,
                start_time: i64::from(TAPROOT_START_TIME),
                timeout: i64::from(TAPROOT_TIMEOUT),
                min_activation_height: 709_632,
            },
            Network::Testnet => VersionBitsParams {
                period: 2_016,
                threshold: 1_512,
                start_time: i64::from(TAPROOT_START_TIME),
                timeout: i64::from(TAPROOT_TIMEOUT),
                min_activation_height: 0,
            },
            Network::Regtest => VersionBitsParams {
                period: 144,
                threshold: 108,
                start_time: ALWAYS_ACTIVE,
                timeout: i64::MAX,
                min_activation_height: 0,
            },
            Network::Testnet4 | Network::Signet => VersionBitsParams {
                period: 2_016,
                threshold: 1_815,
                start_time: ALWAYS_ACTIVE,
                timeout: i64::MAX,
                min_activation_height: 0,
            },
        };
        Self {
            network,
            taproot,
            activation_heights: activation_heights(network),
            signet_challenge: (network == Network::Signet)
                .then(|| Arc::<[u8]>::from(DEFAULT_SIGNET_CHALLENGE)),
            custom_signet: false,
            taproot_state_cache: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Selects the one Core-compatible custom Signet challenge script.
    pub fn set_signet_challenge(
        &mut self,
        challenge: Vec<u8>,
    ) -> Result<(), DeploymentConfigError> {
        if self.network != Network::Signet {
            return Err(DeploymentConfigError::SignetOnly);
        }
        self.signet_challenge = Some(Arc::from(challenge));
        self.custom_signet = true;
        Ok(())
    }

    /// Whether this selects a custom Signet rather than Core's default Signet.
    #[must_use]
    pub fn is_custom_signet(&self) -> bool {
        self.custom_signet
    }

    /// P2P message start derived from the serialized challenge on Signet.
    #[must_use]
    pub fn message_start(&self) -> Magic {
        let Some(challenge) = self.signet_challenge.as_deref() else {
            return self.network.magic();
        };
        let hash = bitcoin::hashes::sha256d::Hash::hash(&serialize(&challenge.to_vec()));
        Magic::from_bytes(
            hash.to_byte_array()[..4]
                .try_into()
                .expect("four-byte hash prefix"),
        )
    }

    /// Applies one Bitcoin Core-compatible regtest `-vbparams` value.
    ///
    /// The currently implemented deployment name is `taproot`. Repeated calls
    /// use the last supplied value, matching Core's option processing.
    pub fn apply_vbparams(&mut self, value: &str) -> Result<(), DeploymentConfigError> {
        if self.network != Network::Regtest {
            return Err(DeploymentConfigError::RegtestOnly);
        }
        let fields = value.split(':').collect::<Vec<_>>();
        if !(3..=4).contains(&fields.len()) {
            return Err(DeploymentConfigError::Malformed);
        }
        if fields[0] != "taproot" {
            return Err(DeploymentConfigError::UnknownDeployment(
                fields[0].to_owned(),
            ));
        }
        let start_time = fields[1]
            .parse::<i64>()
            .map_err(|_| DeploymentConfigError::StartTime(fields[1].to_owned()))?;
        let timeout = fields[2]
            .parse::<i64>()
            .map_err(|_| DeploymentConfigError::Timeout(fields[2].to_owned()))?;
        let min_activation_height = fields.get(3).map_or(Ok(0), |height| {
            height
                .parse::<i32>()
                .map_err(|_| DeploymentConfigError::MinimumActivationHeight((*height).to_owned()))
        })?;
        self.taproot = VersionBitsParams {
            period: 144,
            threshold: 108,
            start_time,
            timeout,
            min_activation_height,
        };
        // A cloned default configuration may share a cache with a live header
        // DAG. Detach instead of clearing it so the original configuration
        // keeps its valid entries while this override starts from an empty,
        // parameter-specific cache.
        self.taproot_state_cache = Arc::new(RwLock::new(HashMap::new()));
        Ok(())
    }

    /// Applies one Bitcoin Core-compatible regtest `name@height` buried override.
    pub fn apply_test_activation_height(
        &mut self,
        value: &str,
    ) -> Result<(), DeploymentConfigError> {
        if self.network != Network::Regtest {
            return Err(DeploymentConfigError::TestActivationRegtestOnly);
        }
        let (name, height) = value
            .split_once('@')
            .ok_or(DeploymentConfigError::TestActivationMalformed)?;
        let height = height
            .parse::<u32>()
            .ok()
            .filter(|height| *height < i32::MAX as u32)
            .ok_or_else(|| DeploymentConfigError::BuriedActivationHeight(value.to_owned()))?;
        match name {
            "bip34" => self.activation_heights.bip34 = height,
            "dersig" => self.activation_heights.bip66 = height,
            "cltv" => self.activation_heights.bip65 = height,
            "csv" => self.activation_heights.csv = height,
            "segwit" => self.activation_heights.segwit = height,
            _ => {
                return Err(DeploymentConfigError::UnknownBuriedDeployment(
                    name.to_owned(),
                ));
            }
        }
        Ok(())
    }

    /// Canonical bytes that bind persisted execution state to these settings.
    ///
    /// The network is part of the identity: Testnet4 and default Signet
    /// otherwise agree on every deployment value, halving interval, and buried
    /// activation height, so their identities would be byte-identical.
    #[must_use]
    pub fn consensus_id(&self) -> Vec<u8> {
        let mut encoded = self.legacy_consensus_id();
        if let Some(version) = encoded.first_mut() {
            *version = match *version {
                BURIED_CONFIG_ENCODING_VERSION => NETWORK_BOUND_BURIED_CONFIG_ENCODING_VERSION,
                CUSTOM_SIGNET_CONFIG_ENCODING_VERSION => {
                    NETWORK_BOUND_CUSTOM_SIGNET_CONFIG_ENCODING_VERSION
                }
                _ => NETWORK_BOUND_CONFIG_ENCODING_VERSION,
            };
        }
        encoded.push(network_tag(self.network));
        encoded
    }

    /// The pre-network-binding identity, accepted once so an existing execution
    /// database can migrate to [`Self::consensus_id`] without a reindex.
    ///
    /// Relying on this is safe because the execution store separately binds the
    /// network's genesis hash and refuses a mismatch, so the collision this
    /// encoding permits was never reachable in practice.
    #[must_use]
    pub fn legacy_consensus_id(&self) -> Vec<u8> {
        let mut encoded = vec![0_u8; 29];
        encoded[0] = CONFIG_ENCODING_VERSION;
        encoded[1..5].copy_from_slice(&self.taproot.period.to_le_bytes());
        encoded[5..9].copy_from_slice(&self.taproot.threshold.to_le_bytes());
        encoded[9..17].copy_from_slice(&self.taproot.start_time.to_le_bytes());
        encoded[17..25].copy_from_slice(&self.taproot.timeout.to_le_bytes());
        encoded[25..29].copy_from_slice(&self.taproot.min_activation_height.to_le_bytes());
        if self.activation_heights != activation_heights(self.network) {
            encoded[0] = BURIED_CONFIG_ENCODING_VERSION;
            for height in [
                self.activation_heights.bip34,
                self.activation_heights.bip65,
                self.activation_heights.bip66,
                self.activation_heights.csv,
                self.activation_heights.segwit,
            ] {
                encoded.extend_from_slice(&height.to_le_bytes());
            }
        }
        if self.is_custom_signet() {
            encoded[0] = CUSTOM_SIGNET_CONFIG_ENCODING_VERSION;
            let challenge = self
                .signet_challenge
                .as_deref()
                .expect("custom Signet has a challenge");
            encoded.extend_from_slice(
                &u32::try_from(challenge.len())
                    .expect("Bitcoin script length fits u32")
                    .to_le_bytes(),
            );
            encoded.extend_from_slice(challenge);
        }
        encoded
    }

    /// Returns the network whose consensus parameters this value describes.
    #[must_use]
    pub const fn network(&self) -> Network {
        self.network
    }

    pub(crate) fn signet_challenge(&self) -> Option<&[u8]> {
        self.signet_challenge.as_deref()
    }

    pub(crate) const fn minimum_block_version(&self, height: u32) -> i32 {
        minimum_block_version_for_heights(self.activation_heights, height)
    }
}

/// One BIP9 deployment as a block template must present it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TemplateDeployment {
    /// BIP9 deployment name, matching Core's `getblocktemplate` vocabulary.
    pub name: &'static str,
    /// Version bit this deployment signals on.
    pub bit: u32,
    /// Started: a miner may signal, and this node does by default.
    pub signalling: bool,
    /// Locked in: a miner must signal for the block to be counted correctly.
    pub required: bool,
}

/// Block version for a template, with the deployments that produced it.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct TemplateVersionBits {
    /// Version to put in the template's header.
    pub version: i32,
    /// Deployments currently signalling or requiring a bit.
    pub deployments: Vec<TemplateDeployment>,
}

impl TemplateVersionBits {
    /// Mask of bits a miner must not clear.
    #[must_use]
    pub fn required_mask(&self) -> u32 {
        self.deployments
            .iter()
            .filter(|deployment| deployment.required)
            .fold(0, |mask, deployment| mask | (1 << deployment.bit))
    }
}

/// Computes the block version a template at `candidate_height` should carry.
///
/// The version is the BIP9 top bits with every started or locked-in
/// deployment's bit set, raised to the buried minimum version for the height
/// so a template can never fall below a version the validator already
/// rejects. Deployments configured as always- or never-active contribute no
/// bit: there is nothing left to signal about them.
///
/// In practice every deployment on the configured networks is long active, so
/// this yields a bare `0x20000000` — but that value is now derived rather
/// than assumed, and the machinery reports honestly if a future deployment is
/// added.
///
/// # Errors
///
/// Returns an error when `headers` describes a different network than `config`.
pub fn template_version_bits(
    headers: &HeaderDag,
    candidate_height: u32,
    config: &DeploymentConfig,
) -> Result<TemplateVersionBits, DeploymentConfigError> {
    if headers.network() != config.network {
        return Err(DeploymentConfigError::NetworkMismatch);
    }
    let mut deployments = Vec::new();
    if config.taproot.start_time != ALWAYS_ACTIVE && config.taproot.start_time != NEVER_ACTIVE {
        let state = threshold_state_cached(
            headers,
            candidate_height,
            config.taproot,
            &config.taproot_state_cache,
        );
        match state {
            ThresholdState::Started => deployments.push(TemplateDeployment {
                name: "taproot",
                bit: TAPROOT_BIT,
                signalling: true,
                required: false,
            }),
            ThresholdState::LockedIn => deployments.push(TemplateDeployment {
                name: "taproot",
                bit: TAPROOT_BIT,
                signalling: true,
                required: true,
            }),
            ThresholdState::Defined | ThresholdState::Active | ThresholdState::Failed => {}
        }
    }
    let signalled = deployments
        .iter()
        .fold(VERSION_BITS_TOP_BITS, |version, deployment| {
            version | (1 << deployment.bit)
        });
    let version = i32::try_from(signalled)
        .unwrap_or(i32::MAX)
        .max(config.minimum_block_version(candidate_height));
    Ok(TemplateVersionBits {
        version,
        deployments,
    })
}

/// Derives block and script consensus flags for one candidate.
///
/// Core 26 reduced block script flags to an unconditional
/// `P2SH | WITNESS | TAPROOT` plus two hash-keyed exceptions, so neither the
/// candidate's timestamp nor Taproot's BIP9 state is an input here. See
/// [`taproot_active`] for the deployment state itself.
#[must_use]
pub fn block_deployment_context(
    network: Network,
    height: u32,
    block_hash: BlockHash,
) -> BlockDeploymentContext {
    block_deployment_context_with_config(
        &DeploymentConfig::for_network(network),
        height,
        block_hash,
    )
}

/// Derives candidate consensus flags using an explicitly selected configuration.
#[must_use]
pub fn block_deployment_context_with_config(
    config: &DeploymentConfig,
    height: u32,
    block_hash: BlockHash,
) -> BlockDeploymentContext {
    block_deployment_context_with_bip34_anchor(config, height, block_hash, false)
}

/// Derives candidate flags using the active header chain for Core's BIP30 optimization.
pub fn block_deployment_context_for_headers(
    config: &DeploymentConfig,
    headers: &HeaderDag,
    height: u32,
    block_hash: BlockHash,
) -> Result<BlockDeploymentContext, DeploymentConfigError> {
    if headers.network() != config.network {
        return Err(DeploymentConfigError::NetworkMismatch);
    }
    let bip34_anchor_matches = bip34_anchor(config.network).is_some_and(|(anchor_height, hash)| {
        headers
            .active_header_at(anchor_height)
            .is_some_and(|header| header.hash == hash)
    });
    Ok(block_deployment_context_with_bip34_anchor(
        config,
        height,
        block_hash,
        bip34_anchor_matches,
    ))
}

fn block_deployment_context_with_bip34_anchor(
    config: &DeploymentConfig,
    height: u32,
    block_hash: BlockHash,
    bip34_anchor_matches: bool,
) -> BlockDeploymentContext {
    let network = config.network;
    let bip30_enforced = bip30_enforced(network, height, block_hash, bip34_anchor_matches);
    let bip30_overwrite = is_bip30_exception(network, height, block_hash);
    let subsidy_sats = block_subsidy_with_interval(height, halving_interval(network));
    let heights = config.activation_heights;
    // Core 26 enables these mutually dependent interpreter flags for ordinary
    // blocks and handles their historical activation through the exceptions
    // above plus separate consensus gates such as the witness commitment check.
    let mut script_flags = script_flag_exception(network, block_hash).unwrap_or(
        bitcoinconsensus::VERIFY_P2SH
            | bitcoinconsensus::VERIFY_WITNESS
            | bitcoinconsensus::VERIFY_TAPROOT,
    );
    if height >= heights.bip66 {
        script_flags |= bitcoinconsensus::VERIFY_DERSIG;
    }
    if height >= heights.bip65 {
        script_flags |= bitcoinconsensus::VERIFY_CHECKLOCKTIMEVERIFY;
    }
    if height >= heights.csv {
        script_flags |= bitcoinconsensus::VERIFY_CHECKSEQUENCEVERIFY;
    }
    if height >= heights.segwit {
        script_flags |= bitcoinconsensus::VERIFY_NULLDUMMY;
    }
    BlockDeploymentContext {
        script_flags,
        bip34_active: height >= heights.bip34,
        csv_active: height >= heights.csv,
        segwit_active: height >= heights.segwit,
        signet_challenge: config.signet_challenge.clone(),
        bip30_enforced,
        bip30_overwrite,
        subsidy_sats,
    }
}

/// Stable one-byte discriminant binding an execution identity to its network.
const fn network_tag(network: Network) -> u8 {
    match network {
        Network::Bitcoin => 1,
        Network::Testnet => 2,
        Network::Testnet4 => 3,
        Network::Signet => 4,
        Network::Regtest => 5,
    }
}

pub(crate) const fn halving_interval(network: Network) -> u32 {
    match network {
        Network::Regtest => REGTEST_HALVING_INTERVAL,
        Network::Bitcoin | Network::Testnet | Network::Testnet4 | Network::Signet => {
            BITCOIN_HALVING_INTERVAL
        }
    }
}

/// Whether Taproot is unconditionally active for this network configuration.
#[must_use]
pub fn taproot_always_active(network: Network) -> bool {
    DeploymentConfig::for_network(network).taproot.start_time == ALWAYS_ACTIVE
}

/// Computes Taproot's BIP9 state for a candidate on the active header chain.
///
/// Mainnet and legacy testnet use the Core 26 deployment parameters. Newer
/// test networks and default regtest configure Taproot as always active.
///
/// Block validation does not consult this: Core 26 enables `SCRIPT_VERIFY_TAPROOT`
/// unconditionally outside its two script-flag exception blocks. It is retained
/// as the version-bits machinery that a future deployment needs, and for
/// reporting a deployment's status.
pub fn taproot_active(
    headers: &HeaderDag,
    candidate_height: u32,
    config: &DeploymentConfig,
) -> Result<bool, DeploymentConfigError> {
    if headers.network() != config.network {
        return Err(DeploymentConfigError::NetworkMismatch);
    }
    if config.taproot.start_time == ALWAYS_ACTIVE {
        return Ok(true);
    }
    if config.taproot.start_time == NEVER_ACTIVE {
        return Ok(false);
    }
    Ok(threshold_state_cached(
        headers,
        candidate_height,
        config.taproot,
        &config.taproot_state_cache,
    ) == ThresholdState::Active)
}

/// Describes every deployment after active-chain block `block`, in the shape of
/// Core's `getdeploymentinfo`.
pub(crate) fn deployment_info(
    headers: &HeaderDag,
    block: u32,
    config: &DeploymentConfig,
) -> serde_json::Value {
    let heights = config.activation_heights;
    let mut info = serde_json::Map::new();
    for (name, height) in [
        ("bip34", heights.bip34),
        ("bip66", heights.bip66),
        ("bip65", heights.bip65),
        ("csv", heights.csv),
        ("segwit", heights.segwit),
    ] {
        let active = block + 1 >= height;
        info.insert(
            name.to_owned(),
            json!({"type": "buried", "active": active, "height": height}),
        );
    }
    let params = config.taproot;
    if params.start_time == NEVER_ACTIVE {
        return info.into();
    }
    let state_at = |height| {
        if params.start_time == ALWAYS_ACTIVE {
            ThresholdState::Active
        } else {
            threshold_state_cached(headers, height, params, &config.taproot_state_cache)
        }
    };
    let (state, next) = (state_at(block), state_at(block + 1));
    let period_start = block - block % params.period;
    let mut since = 0;
    if params.start_time != ALWAYS_ACTIVE && state != ThresholdState::Defined {
        since = period_start;
        while since > 0 && state_at(since - params.period) == state {
            since -= params.period;
        }
    }
    let active_since = if state == ThresholdState::Active {
        Some(since)
    } else {
        (next == ThresholdState::Active).then_some(block + 1)
    };
    let mut bip9 = json!({
        "start_time": params.start_time,
        "timeout": params.timeout,
        "min_activation_height": params.min_activation_height,
        "status": state.name(),
        "since": since,
        "status_next": next.name(),
    });
    if matches!(state, ThresholdState::Started | ThresholdState::LockedIn) {
        let signals = (period_start..=block)
            .filter_map(|height| headers.active_header_at(height))
            .map(|header| signals_taproot(header.header.version.to_consensus()))
            .collect::<Vec<_>>();
        let elapsed = block % params.period + 1;
        let count = signals.iter().filter(|signal| **signal).count();
        let mut statistics = json!({"period": params.period, "elapsed": elapsed, "count": count});
        if state == ThresholdState::Started {
            let missed = signals.len() - count;
            statistics["threshold"] = json!(params.threshold);
            statistics["possible"] = json!((params.period - params.threshold) as usize >= missed);
        }
        bip9["bit"] = json!(TAPROOT_BIT);
        bip9["statistics"] = statistics;
        bip9["signalling"] = signals
            .iter()
            .map(|signal| if *signal { '#' } else { '-' })
            .collect::<String>()
            .into();
    }
    let mut taproot = json!({"type": "bip9", "active": active_since.is_some(), "bip9": bip9});
    if let Some(height) = active_since {
        taproot["height"] = json!(height);
    }
    info.insert("taproot".to_owned(), taproot);
    info.into()
}

#[cfg(test)]
fn threshold_state(
    headers: &HeaderDag,
    candidate_height: u32,
    params: VersionBitsParams,
) -> ThresholdState {
    let Some(parent_height) = candidate_height.checked_sub(1) else {
        return ThresholdState::Defined;
    };
    let completed_periods = candidate_height / params.period;
    if completed_periods == 0 {
        return ThresholdState::Defined;
    }
    let mut state = ThresholdState::Defined;
    for period_index in 1..=completed_periods {
        let period_end = period_index
            .checked_mul(params.period)
            .and_then(|height| height.checked_sub(1))
            .expect("active header height is bounded by u32");
        if period_end > parent_height {
            break;
        }
        if headers.active_header_at(period_end).is_none() {
            return ThresholdState::Defined;
        }
        state = next_threshold_state(headers, period_end, params, state);
    }
    state
}

fn threshold_state_cached(
    headers: &HeaderDag,
    candidate_height: u32,
    params: VersionBitsParams,
    cache: &RwLock<HashMap<BlockHash, ThresholdState>>,
) -> ThresholdState {
    let Some(parent_height) = candidate_height.checked_sub(1) else {
        return ThresholdState::Defined;
    };
    let completed_periods = candidate_height / params.period;
    if completed_periods == 0 {
        return ThresholdState::Defined;
    }

    // Walk back only to the newest cached period on this exact branch. The
    // period-end hash makes side-chain states independent even when heights
    // and signalling counts coincide.
    let mut pending = Vec::new();
    let mut state = ThresholdState::Defined;
    for period_index in (1..=completed_periods).rev() {
        let period_end = period_index
            .checked_mul(params.period)
            .and_then(|height| height.checked_sub(1))
            .expect("active header height is bounded by u32");
        if period_end > parent_height {
            continue;
        }
        let Some(period_end_header) = headers.active_header_at(period_end) else {
            return ThresholdState::Defined;
        };
        if let Some(cached) = cache
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&period_end_header.hash)
            .copied()
        {
            state = cached;
            break;
        }
        pending.push((period_end, period_end_header.hash));
    }

    for (period_end, period_end_hash) in pending.into_iter().rev() {
        state = next_threshold_state(headers, period_end, params, state);
        cache
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(period_end_hash, state);
    }
    state
}

fn next_threshold_state(
    headers: &HeaderDag,
    period_end: u32,
    params: VersionBitsParams,
    state: ThresholdState,
) -> ThresholdState {
    let period_end_header = headers
        .active_header_at(period_end)
        .expect("completed active-chain period has an end header");
    let period_mtp = i64::from(
        headers
            .median_time_past(period_end_header.hash)
            .expect("active header has median time past"),
    );
    match state {
        ThresholdState::Defined if period_mtp >= params.start_time => ThresholdState::Started,
        ThresholdState::Started => {
            let period_start = period_end + 1 - params.period;
            let signals = (period_start..=period_end)
                .filter_map(|height| headers.active_header_at(height))
                .filter(|header| signals_taproot(header.header.version.to_consensus()))
                .count();
            if signals >= usize::try_from(params.threshold).expect("threshold fits usize") {
                ThresholdState::LockedIn
            } else if period_mtp >= params.timeout {
                ThresholdState::Failed
            } else {
                ThresholdState::Started
            }
        }
        ThresholdState::LockedIn
            if i64::from(period_end.saturating_add(1))
                >= i64::from(params.min_activation_height) =>
        {
            ThresholdState::Active
        }
        other => other,
    }
}

fn signals_taproot(version: i32) -> bool {
    let version = u32::from_ne_bytes(version.to_ne_bytes());
    version & VERSION_BITS_TOP_MASK == VERSION_BITS_TOP_BITS && version & (1 << TAPROOT_BIT) != 0
}

const fn activation_heights(network: Network) -> ActivationHeights {
    match network {
        Network::Bitcoin => ActivationHeights {
            bip34: 227_931,
            bip65: 388_381,
            bip66: 363_725,
            csv: 419_328,
            segwit: 481_824,
        },
        Network::Testnet => ActivationHeights {
            bip34: 21_111,
            bip65: 581_885,
            bip66: 330_776,
            csv: 770_112,
            segwit: 834_624,
        },
        Network::Testnet4 | Network::Signet => ActivationHeights {
            bip34: 1,
            bip65: 1,
            bip66: 1,
            csv: 1,
            segwit: 1,
        },
        Network::Regtest => ActivationHeights {
            bip34: 1,
            bip65: 1,
            bip66: 1,
            csv: 1,
            segwit: 0,
        },
    }
}

const fn minimum_block_version_for_heights(heights: ActivationHeights, height: u32) -> i32 {
    if height >= heights.bip65 {
        4
    } else if height >= heights.bip66 {
        3
    } else if height >= heights.bip34 {
        2
    } else {
        1
    }
}

fn script_flag_exception(network: Network, hash: BlockHash) -> Option<u32> {
    let exception = match network {
        Network::Bitcoin
            if hash
                == parse_hash(
                    "00000000000002dc756eebf4f49723ed8d30cc28a5f108eb94b1ba88ac4f9c22",
                ) =>
        {
            bitcoinconsensus::VERIFY_NONE
        }
        Network::Bitcoin
            if hash
                == parse_hash(
                    "0000000000000000000f14c35b2d841e986ab5441de8c585d5ffe55ea1e395ad",
                ) =>
        {
            bitcoinconsensus::VERIFY_P2SH | bitcoinconsensus::VERIFY_WITNESS
        }
        Network::Testnet
            if hash
                == parse_hash(
                    "00000000dd30457c001f4095d208cc1296b0eed002427aa599874af7a432b105",
                ) =>
        {
            bitcoinconsensus::VERIFY_NONE
        }
        _ => return None,
    };
    Some(exception)
}

pub(crate) fn is_bip30_exception(network: Network, height: u32, hash: BlockHash) -> bool {
    network == Network::Bitcoin
        && ((height == 91_842
            && hash
                == parse_hash("00000000000a4d0a398161ffc163c503763b1f4360639393e0e4c8e300e0caec"))
            || (height == 91_880
                && hash
                    == parse_hash(
                        "00000000000743f190a18c5577a3c2d2a1f610ae9601ac046a38084ccb7cd721",
                    )))
}

fn bip30_enforced(
    network: Network,
    height: u32,
    hash: BlockHash,
    bip34_anchor_matches: bool,
) -> bool {
    if is_bip30_exception(network, height, hash) {
        return false;
    }
    if height >= BIP34_IMPLIES_BIP30_LIMIT {
        return true;
    }
    let above_bip34 =
        bip34_anchor(network).is_some_and(|(anchor_height, _)| height > anchor_height);
    !(above_bip34 && bip34_anchor_matches)
}

fn bip34_anchor(network: Network) -> Option<(u32, BlockHash)> {
    let (height, hash) = match network {
        Network::Bitcoin => (
            227_931,
            "000000000000024b89b42a942fe0d9fea3bb44ab7bd1b19115dd6a759c0808b8",
        ),
        Network::Testnet => (
            21_111,
            "0000000023b3a96d3484e5abb3755c413e7d41500f8e2a5c3f0dd01299cd8ef8",
        ),
        Network::Testnet4 | Network::Signet | Network::Regtest => return None,
    };
    Some((height, parse_hash(hash)))
}

fn parse_hash(hash: &str) -> BlockHash {
    BlockHash::from_str(hash).expect("hard-coded Bitcoin Core block hash")
}

#[cfg(test)]
mod tests {
    use super::{TemplateVersionBits, template_version_bits};

    #[test]
    fn a_regtest_template_version_is_derived_rather_than_assumed() {
        let config = DeploymentConfig::for_network(Network::Regtest);
        let headers = HeaderDag::with_deployments(config.clone());

        let bits = template_version_bits(&headers, 1, &config).expect("matching network");

        assert_eq!(
            bits.version,
            i32::try_from(VERSION_BITS_TOP_BITS).unwrap(),
            "every configured deployment is long active, so no bit is signalled"
        );
        assert!(bits.deployments.is_empty());
        assert_eq!(bits.required_mask(), 0);
        assert!(
            bits.version >= config.minimum_block_version(1),
            "a template must never fall below the buried version floor"
        );
    }

    #[test]
    fn template_version_bits_refuses_a_mismatched_network() {
        let config = DeploymentConfig::for_network(Network::Regtest);
        let headers = HeaderDag::with_deployments(DeploymentConfig::for_network(Network::Signet));

        assert!(matches!(
            template_version_bits(&headers, 1, &config),
            Err(DeploymentConfigError::NetworkMismatch)
        ));
    }

    #[test]
    fn a_locked_in_deployment_is_reported_as_required() {
        // Constructed directly: no configured network currently has a
        // deployment in this state, but the template surface must report one
        // correctly if a future soft fork reaches it.
        let bits = TemplateVersionBits {
            version: i32::try_from(VERSION_BITS_TOP_BITS | (1 << TAPROOT_BIT)).unwrap(),
            deployments: vec![super::TemplateDeployment {
                name: "taproot",
                bit: TAPROOT_BIT,
                signalling: true,
                required: true,
            }],
        };
        assert_eq!(bits.required_mask(), 1 << TAPROOT_BIT);
    }

    use bitcoin::{
        TxMerkleNode,
        block::{Header, Version},
        hashes::Hash,
        hex::FromHex,
        pow::Target,
    };
    use proptest::prelude::*;

    use super::*;

    fn mine_regtest_header(headers: &mut HeaderDag, time: u32, version: i32) -> Header {
        let parent = headers.active_tip();
        let mut header = Header {
            version: Version::from_consensus(version),
            prev_blockhash: parent.hash,
            merkle_root: TxMerkleNode::all_zeros(),
            time,
            bits: Target::MAX_ATTAINABLE_REGTEST.to_compact_lossy(),
            nonce: 0,
        };
        while header.validate_pow(Target::MAX_ATTAINABLE_REGTEST).is_err() {
            header.nonce = header.nonce.checked_add(1).expect("regtest nonce space");
        }
        headers.insert_contextual(header, u32::MAX).unwrap();
        header
    }

    #[test]
    fn regtest_activates_default_core_rules_at_block_one() {
        let context = block_deployment_context(Network::Regtest, 1, BlockHash::all_zeros());
        assert!(context.bip34_active);
        assert!(context.csv_active);
        assert!(context.segwit_active);
        assert!(context.signet_challenge.is_none());
        assert_ne!(context.script_flags & bitcoinconsensus::VERIFY_P2SH, 0);
        assert_ne!(
            context.script_flags & bitcoinconsensus::VERIFY_CHECKSEQUENCEVERIFY,
            0
        );
        assert_ne!(context.script_flags & bitcoinconsensus::VERIFY_WITNESS, 0);
        assert_ne!(context.script_flags & bitcoinconsensus::VERIFY_TAPROOT, 0);
    }

    #[test]
    fn only_signet_selects_bip325_block_validation() {
        let hash = BlockHash::all_zeros();
        assert!(
            block_deployment_context(Network::Signet, 1, hash)
                .signet_challenge
                .is_some()
        );
        for network in [
            Network::Bitcoin,
            Network::Testnet,
            Network::Testnet4,
            Network::Regtest,
        ] {
            assert!(
                block_deployment_context(network, 1, hash)
                    .signet_challenge
                    .is_none()
            );
        }
    }

    #[test]
    fn custom_signet_derives_bip325_message_start_and_execution_identity() {
        let mut config = DeploymentConfig::for_network(Network::Signet);
        assert_eq!(config.message_start(), Network::Signet.magic());
        let default_id = config.consensus_id();
        let mut explicit_default = config.clone();
        explicit_default
            .set_signet_challenge(DEFAULT_SIGNET_CHALLENGE.to_vec())
            .unwrap();
        assert!(explicit_default.is_custom_signet());
        assert_eq!(explicit_default.message_start(), Network::Signet.magic());
        assert_ne!(explicit_default.consensus_id(), default_id);
        let challenge = Vec::from_hex(
            "512103ad5e0edad18cb1f0fc0d28a3d4f1f3e445640337489abb10404f2d1e086be43051ae",
        )
        .unwrap();
        config.set_signet_challenge(challenge.clone()).unwrap();
        assert!(config.is_custom_signet());
        assert_eq!(config.message_start().to_bytes(), [0x7e, 0xc6, 0x53, 0xa5]);
        assert_ne!(config.consensus_id(), default_id);
        assert_eq!(
            config.consensus_id()[0],
            NETWORK_BOUND_CUSTOM_SIGNET_CONFIG_ENCODING_VERSION
        );
        let context = block_deployment_context_with_config(&config, 1, BlockHash::all_zeros());
        assert_eq!(
            context.signet_challenge.as_deref(),
            Some(challenge.as_slice())
        );
    }

    #[test]
    fn custom_signet_parameters_are_network_scoped_and_allow_core_empty_script() {
        assert_eq!(
            DeploymentConfig::for_network(Network::Bitcoin).set_signet_challenge(vec![0x51]),
            Err(DeploymentConfigError::SignetOnly)
        );
        let mut config = DeploymentConfig::for_network(Network::Signet);
        config.set_signet_challenge(Vec::new()).unwrap();
        assert!(config.is_custom_signet());
    }

    #[test]
    fn execution_identity_distinguishes_networks_that_share_every_parameter() {
        // Testnet4 and default Signet agree on the Taproot version-bits
        // parameters, the buried activation heights, and the halving interval,
        // so the pre-network encoding gave them identical identities.
        let testnet4 = DeploymentConfig::for_network(Network::Testnet4);
        let signet = DeploymentConfig::for_network(Network::Signet);
        assert_eq!(testnet4.legacy_consensus_id(), signet.legacy_consensus_id());
        assert_ne!(testnet4.consensus_id(), signet.consensus_id());

        // Every network is distinct, and the superseded encoding is a strict
        // prefix of the current one so migration is unambiguous.
        let ids = [
            Network::Bitcoin,
            Network::Testnet,
            Network::Testnet4,
            Network::Signet,
            Network::Regtest,
        ]
        .map(|network| DeploymentConfig::for_network(network).consensus_id());
        for (index, id) in ids.iter().enumerate() {
            assert!(!ids[..index].contains(id), "duplicate identity at {index}");
        }
        for network in [Network::Bitcoin, Network::Regtest, Network::Signet] {
            let config = DeploymentConfig::for_network(network);
            let legacy = config.legacy_consensus_id();
            let current = config.consensus_id();
            assert_eq!(current.len(), legacy.len() + 1);
            assert_eq!(current[1..legacy.len()], legacy[1..]);
            assert_eq!(*current.last().expect("network tag"), network_tag(network));
        }
    }

    #[test]
    fn network_subsidy_halving_intervals_match_core() {
        let hash = BlockHash::all_zeros();
        let regtest_before = block_deployment_context(Network::Regtest, 149, hash);
        let regtest_after = block_deployment_context(Network::Regtest, 150, hash);
        let mainnet_early = block_deployment_context(Network::Bitcoin, 150, hash);
        let mainnet_after = block_deployment_context(Network::Bitcoin, 210_000, hash);
        assert_eq!(regtest_before.subsidy_sats, 50 * 100_000_000);
        assert_eq!(regtest_after.subsidy_sats, 25 * 100_000_000);
        assert_eq!(mainnet_early.subsidy_sats, 50 * 100_000_000);
        assert_eq!(mainnet_after.subsidy_sats, 25 * 100_000_000);
    }

    #[test]
    fn mainnet_csv_and_segwit_boundaries_match_pinned_core() {
        let before = block_deployment_context(Network::Bitcoin, 419_327, BlockHash::all_zeros());
        assert!(!before.csv_active);
        let csv = block_deployment_context(Network::Bitcoin, 419_328, BlockHash::all_zeros());
        assert!(csv.csv_active);
        assert!(!csv.segwit_active);
        assert_ne!(csv.script_flags & bitcoinconsensus::VERIFY_P2SH, 0);
        assert_ne!(csv.script_flags & bitcoinconsensus::VERIFY_WITNESS, 0);
        assert_ne!(csv.script_flags & bitcoinconsensus::VERIFY_TAPROOT, 0);
        assert_eq!(csv.script_flags & bitcoinconsensus::VERIFY_NULLDUMMY, 0);
        let segwit = block_deployment_context(Network::Bitcoin, 481_824, BlockHash::all_zeros());
        assert!(segwit.segwit_active);
        assert_ne!(segwit.script_flags & bitcoinconsensus::VERIFY_WITNESS, 0);
        assert_ne!(segwit.script_flags & bitcoinconsensus::VERIFY_NULLDUMMY, 0);
    }

    #[test]
    fn bip30_matches_core_anchor_optimization_exceptions_and_future_limit() {
        let ordinary = BlockHash::all_zeros();
        assert!(bip30_enforced(Network::Bitcoin, 227_931, ordinary, true));
        assert!(!bip30_enforced(Network::Bitcoin, 227_932, ordinary, true));
        assert!(bip30_enforced(Network::Bitcoin, 227_932, ordinary, false));
        assert!(!bip30_enforced(Network::Testnet, 21_112, ordinary, true));
        assert!(bip30_enforced(
            Network::Bitcoin,
            BIP34_IMPLIES_BIP30_LIMIT,
            ordinary,
            true
        ));
        assert!(bip30_enforced(Network::Regtest, 2, ordinary, true));
        assert!(!bip30_enforced(
            Network::Bitcoin,
            91_842,
            parse_hash("00000000000a4d0a398161ffc163c503763b1f4360639393e0e4c8e300e0caec"),
            false
        ));
        assert!(!bip30_enforced(
            Network::Bitcoin,
            91_880,
            parse_hash("00000000000743f190a18c5577a3c2d2a1f610ae9601ac046a38084ccb7cd721"),
            false
        ));

        let config = DeploymentConfig::for_network(Network::Bitcoin);
        let optimized =
            block_deployment_context_with_bip34_anchor(&config, 227_932, ordinary, true);
        assert!(!optimized.bip30_enforced);
        assert!(!optimized.bip30_overwrite);
        let exception = block_deployment_context_with_bip34_anchor(
            &config,
            91_842,
            parse_hash("00000000000a4d0a398161ffc163c503763b1f4360639393e0e4c8e300e0caec"),
            false,
        );
        assert!(!exception.bip30_enforced);
        assert!(exception.bip30_overwrite);
    }

    #[test]
    fn bip9_taproot_state_obeys_period_threshold_and_minimum_height() {
        let mut headers = HeaderDag::new(Network::Regtest);
        for height in 1..12_u32 {
            let signals = (4..=6).contains(&height);
            mine_regtest_header(
                &mut headers,
                TAPROOT_START_TIME + height,
                if signals {
                    Version::from_consensus(
                        i32::try_from(VERSION_BITS_TOP_BITS | (1 << TAPROOT_BIT))
                            .expect("version-bits value fits i32"),
                    )
                    .to_consensus()
                } else {
                    4
                },
            );
        }
        let params = VersionBitsParams {
            period: 4,
            threshold: 3,
            start_time: i64::from(TAPROOT_START_TIME),
            timeout: i64::from(TAPROOT_TIMEOUT),
            min_activation_height: 12,
        };
        assert_eq!(
            threshold_state(&headers, 4, params),
            ThresholdState::Started
        );
        assert_eq!(
            threshold_state(&headers, 8, params),
            ThresholdState::LockedIn
        );
        assert_eq!(
            threshold_state(&headers, 12, params),
            ThresholdState::Active
        );
        assert!(
            taproot_active(
                &headers,
                1,
                &DeploymentConfig::for_network(Network::Regtest),
            )
            .unwrap()
        );
    }

    #[test]
    fn bip9_matches_core_timeout_lockin_and_delayed_activation_boundaries() {
        let genesis_time = HeaderDag::new(Network::Regtest).active_tip().header.time;
        let start_and_timeout = i64::from(genesis_time + 2);
        let signal_version = i32::try_from(VERSION_BITS_TOP_BITS | (1 << TAPROOT_BIT)).unwrap();
        let params = VersionBitsParams {
            period: 4,
            threshold: 3,
            start_time: start_and_timeout,
            timeout: start_and_timeout,
            min_activation_height: 10,
        };

        // Core transitions DEFINED -> STARTED first when start and timeout
        // are reached together, then fails only at the following boundary.
        let mut failed = HeaderDag::new(Network::Regtest);
        for height in 1..8 {
            mine_regtest_header(&mut failed, genesis_time + height, 4);
        }
        assert_eq!(threshold_state(&failed, 4, params), ThresholdState::Started);
        assert_eq!(threshold_state(&failed, 7, params), ThresholdState::Started);
        assert_eq!(threshold_state(&failed, 8, params), ThresholdState::Failed);

        // Core checks the completed period's threshold before its timeout,
        // so a threshold reached at the timeout boundary still locks in.
        let mut locked = HeaderDag::new(Network::Regtest);
        for height in 1..12 {
            let version = if (4..=6).contains(&height) {
                signal_version
            } else {
                4
            };
            mine_regtest_header(&mut locked, genesis_time + height, version);
        }
        assert_eq!(threshold_state(&locked, 4, params), ThresholdState::Started);
        assert_eq!(
            threshold_state(&locked, 8, params),
            ThresholdState::LockedIn
        );
        assert_eq!(
            threshold_state(&locked, 10, params),
            ThresholdState::LockedIn
        );
        assert_eq!(threshold_state(&locked, 12, params), ThresholdState::Active);
    }

    #[test]
    fn bip9_counts_only_top_bits_signals_and_requires_the_exact_threshold() {
        let genesis_time = HeaderDag::new(Network::Regtest).active_tip().header.time;
        let signal_version = i32::try_from(VERSION_BITS_TOP_BITS | (1 << TAPROOT_BIT)).unwrap();
        let params = VersionBitsParams {
            period: 4,
            threshold: 3,
            start_time: i64::from(genesis_time + 2),
            timeout: i64::MAX,
            min_activation_height: 0,
        };

        let mut below = HeaderDag::new(Network::Regtest);
        for height in 1..8 {
            let version = match height {
                4 | 5 => signal_version,
                // The deployment bit without the version-bits top pattern is
                // not a signal in Core's Condition().
                6 => 1 << TAPROOT_BIT,
                _ => 4,
            };
            mine_regtest_header(&mut below, genesis_time + height, version);
        }
        assert_eq!(threshold_state(&below, 8, params), ThresholdState::Started);

        let mut exact = HeaderDag::new(Network::Regtest);
        for height in 1..8 {
            let version = if (4..=6).contains(&height) {
                signal_version
            } else {
                4
            };
            mine_regtest_header(&mut exact, genesis_time + height, version);
        }
        assert_eq!(threshold_state(&exact, 8, params), ThresholdState::LockedIn);
    }

    #[test]
    fn bip9_period_cache_matches_uncached_state_and_reuses_completed_work() {
        let genesis_time = HeaderDag::new(Network::Regtest).active_tip().header.time;
        let signal_version = i32::try_from(VERSION_BITS_TOP_BITS | (1 << TAPROOT_BIT)).unwrap();
        let params = VersionBitsParams {
            period: 4,
            threshold: 3,
            start_time: i64::from(genesis_time + 2),
            timeout: i64::MAX,
            min_activation_height: 12,
        };
        let mut headers = HeaderDag::new(Network::Regtest);
        for height in 1..32 {
            let version = if (4..=6).contains(&height) {
                signal_version
            } else {
                4
            };
            mine_regtest_header(&mut headers, genesis_time + height, version);
        }
        let cache = RwLock::new(HashMap::new());
        for height in 0..=32 {
            assert_eq!(
                threshold_state_cached(&headers, height, params, &cache),
                threshold_state(&headers, height, params),
                "candidate height {height}"
            );
        }
        assert_eq!(cache.read().unwrap().len(), 8);

        for height in (0..=32).rev() {
            assert_eq!(
                threshold_state_cached(&headers, height, params, &cache),
                threshold_state(&headers, height, params)
            );
        }
        assert_eq!(cache.read().unwrap().len(), 8);
    }

    #[test]
    fn bip9_period_cache_isolated_by_period_end_block_hash() {
        let genesis_time = HeaderDag::new(Network::Regtest).active_tip().header.time;
        let signal_version = i32::try_from(VERSION_BITS_TOP_BITS | (1 << TAPROOT_BIT)).unwrap();
        let params = VersionBitsParams {
            period: 4,
            threshold: 3,
            start_time: i64::from(genesis_time + 2),
            timeout: i64::MAX,
            min_activation_height: 0,
        };
        let cache = RwLock::new(HashMap::new());
        let mut signalling = HeaderDag::new(Network::Regtest);
        let mut silent = HeaderDag::new(Network::Regtest);
        for height in 1..8 {
            mine_regtest_header(
                &mut signalling,
                genesis_time + height,
                if (4..=6).contains(&height) {
                    signal_version
                } else {
                    4
                },
            );
            mine_regtest_header(&mut silent, genesis_time + height, 4);
        }

        assert_eq!(
            threshold_state_cached(&signalling, 8, params, &cache),
            ThresholdState::LockedIn
        );
        assert_eq!(
            threshold_state_cached(&silent, 8, params, &cache),
            ThresholdState::Started
        );
        assert_eq!(cache.read().unwrap().len(), 3);
    }

    #[test]
    fn parses_core_compatible_regtest_vbparams_and_special_states() {
        let headers = HeaderDag::new(Network::Regtest);
        let mut config = DeploymentConfig::for_network(Network::Regtest);
        assert_eq!(config.consensus_id().len(), 30);
        assert_eq!(
            config.consensus_id()[0],
            NETWORK_BOUND_CONFIG_ENCODING_VERSION
        );
        config.apply_vbparams("taproot:-2:0").unwrap();
        assert!(!taproot_active(&headers, 1, &config).unwrap());

        config
            .apply_vbparams("taproot:-1:9223372036854775807:-5")
            .unwrap();
        assert!(taproot_active(&headers, 1, &config).unwrap());
        assert_ne!(
            config.consensus_id(),
            DeploymentConfig::for_network(Network::Regtest).consensus_id()
        );
        assert_eq!(config.consensus_id().len(), 30);
    }

    #[test]
    fn core_compatible_buried_overrides_select_every_consensus_boundary() {
        let mut config = DeploymentConfig::for_network(Network::Regtest);
        for value in ["bip34@10", "dersig@11", "cltv@12", "csv@13", "segwit@14"] {
            config.apply_test_activation_height(value).unwrap();
        }
        let context =
            |height| block_deployment_context_with_config(&config, height, BlockHash::all_zeros());
        assert!(!context(9).bip34_active);
        assert!(context(10).bip34_active);
        assert_eq!(config.minimum_block_version(9), 1);
        assert_eq!(config.minimum_block_version(10), 2);
        assert_eq!(config.minimum_block_version(11), 3);
        assert_eq!(config.minimum_block_version(12), 4);
        assert_eq!(
            context(10).script_flags & bitcoinconsensus::VERIFY_DERSIG,
            0
        );
        assert_ne!(
            context(11).script_flags & bitcoinconsensus::VERIFY_DERSIG,
            0
        );
        assert_ne!(
            context(12).script_flags & bitcoinconsensus::VERIFY_CHECKLOCKTIMEVERIFY,
            0
        );
        assert!(!context(12).csv_active);
        assert!(context(13).csv_active);
        assert_ne!(
            context(13).script_flags & bitcoinconsensus::VERIFY_CHECKSEQUENCEVERIFY,
            0
        );
        assert!(!context(13).segwit_active);
        assert_ne!(
            context(13).script_flags & bitcoinconsensus::VERIFY_WITNESS,
            0
        );
        assert!(context(14).segwit_active);
        assert_ne!(
            context(14).script_flags & bitcoinconsensus::VERIFY_WITNESS,
            0
        );
        assert_eq!(config.consensus_id().len(), 50);
        assert_eq!(
            config.consensus_id()[0],
            NETWORK_BOUND_BURIED_CONFIG_ENCODING_VERSION
        );
        let original_id = config.consensus_id();
        config.apply_test_activation_height("bip34@11").unwrap();
        assert_ne!(config.consensus_id(), original_id);
    }

    #[test]
    fn buried_overrides_are_strict_regtest_only_and_last_value_wins() {
        let mut config = DeploymentConfig::for_network(Network::Regtest);
        config.apply_test_activation_height("bip34@10").unwrap();
        config.apply_test_activation_height("bip34@20").unwrap();
        assert!(
            !block_deployment_context_with_config(&config, 19, BlockHash::all_zeros()).bip34_active
        );
        assert_eq!(
            config.apply_test_activation_height("bip66@10"),
            Err(DeploymentConfigError::UnknownBuriedDeployment(
                "bip66".to_owned()
            ))
        );
        assert_eq!(
            config.apply_test_activation_height("csv"),
            Err(DeploymentConfigError::TestActivationMalformed)
        );
        assert_eq!(
            config.apply_test_activation_height("csv@2147483647"),
            Err(DeploymentConfigError::BuriedActivationHeight(
                "csv@2147483647".to_owned()
            ))
        );
        assert!(
            config
                .apply_test_activation_height("csv@2147483646")
                .is_ok()
        );
        assert_eq!(
            DeploymentConfig::for_network(Network::Bitcoin).apply_test_activation_height("csv@10"),
            Err(DeploymentConfigError::TestActivationRegtestOnly)
        );
    }

    #[test]
    fn configured_regtest_taproot_uses_core_period_and_threshold() {
        let mut headers = HeaderDag::new(Network::Regtest);
        for height in 1..432_u32 {
            let parent = headers.active_tip();
            let signals = (144..252).contains(&height);
            let mut header = Header {
                version: if signals {
                    Version::from_consensus(
                        i32::try_from(VERSION_BITS_TOP_BITS | (1 << TAPROOT_BIT))
                            .expect("version-bits value fits i32"),
                    )
                } else {
                    Version::from_consensus(4)
                },
                prev_blockhash: parent.hash,
                merkle_root: TxMerkleNode::all_zeros(),
                time: parent.header.time + 1,
                bits: Target::MAX_ATTAINABLE_REGTEST.to_compact_lossy(),
                nonce: 0,
            };
            while header.validate_pow(Target::MAX_ATTAINABLE_REGTEST).is_err() {
                header.nonce += 1;
            }
            headers.insert_contextual(header, u32::MAX).unwrap();
        }
        let mut config = DeploymentConfig::for_network(Network::Regtest);
        config
            .apply_vbparams("taproot:0:9223372036854775807:432")
            .unwrap();

        assert!(!taproot_active(&headers, 144, &config).unwrap());
        assert!(!taproot_active(&headers, 288, &config).unwrap());
        assert!(taproot_active(&headers, 432, &config).unwrap());

        let taproot = |block| deployment_info(&headers, block, &config)["taproot"].clone();
        assert_eq!(taproot(100)["bip9"]["status"], "defined");
        let started = taproot(251);
        assert_eq!(started["active"], false);
        assert_eq!(started["bip9"]["bit"], 2);
        assert_eq!(started["bip9"]["status"], "started");
        assert_eq!(started["bip9"]["since"], 144);
        assert_eq!(
            started["bip9"]["statistics"],
            json!({"period": 144, "elapsed": 108, "count": 108, "threshold": 108, "possible": true})
        );
        assert_eq!(started["bip9"]["signalling"], "#".repeat(108));
        // Core reports a fork active from the block before its first block.
        let locked = taproot(431);
        assert_eq!(locked["active"], true);
        assert_eq!(locked["height"], 432);
        assert_eq!(locked["bip9"]["status"], "locked_in");
        assert_eq!(locked["bip9"]["status_next"], "active");
        assert_eq!(locked["bip9"]["since"], 288);
        assert_eq!(
            locked["bip9"]["statistics"],
            json!({"period": 144, "elapsed": 144, "count": 0})
        );
    }

    #[test]
    fn rejects_invalid_or_non_regtest_vbparams() {
        let mut regtest = DeploymentConfig::for_network(Network::Regtest);
        assert_eq!(
            regtest.apply_vbparams("unknown:0:1"),
            Err(DeploymentConfigError::UnknownDeployment(
                "unknown".to_owned()
            ))
        );
        assert_eq!(
            regtest.apply_vbparams("taproot:invalid:1"),
            Err(DeploymentConfigError::StartTime("invalid".to_owned()))
        );
        assert_eq!(
            regtest.apply_vbparams("taproot:0:1:2:3"),
            Err(DeploymentConfigError::Malformed)
        );
        assert_eq!(
            DeploymentConfig::for_network(Network::Bitcoin).apply_vbparams("taproot:0:1"),
            Err(DeploymentConfigError::RegtestOnly)
        );
        assert_eq!(
            taproot_active(
                &HeaderDag::new(Network::Bitcoin),
                1,
                &DeploymentConfig::for_network(Network::Regtest),
            ),
            Err(DeploymentConfigError::NetworkMismatch)
        );
    }

    #[test]
    fn header_derived_block_context_rejects_another_network() {
        let headers = HeaderDag::new(Network::Testnet);
        assert_eq!(
            block_deployment_context_for_headers(
                &DeploymentConfig::for_network(Network::Bitcoin),
                &headers,
                1,
                BlockHash::all_zeros()
            ),
            Err(DeploymentConfigError::NetworkMismatch)
        );
    }

    proptest! {
        #[test]
        fn buried_height_parser_matches_core_signed_int_range(height in any::<u32>()) {
            let mut config = DeploymentConfig::for_network(Network::Regtest);
            let result = config.apply_test_activation_height(&format!("csv@{height}"));
            prop_assert_eq!(result.is_ok(), height < i32::MAX as u32);
        }

        #[test]
        fn rejected_buried_override_never_partially_mutates_config(
            value in proptest::string::string_regex("[ -~]{0,64}").unwrap()
        ) {
            let mut config = DeploymentConfig::for_network(Network::Regtest);
            let original = config.clone();
            if config.apply_test_activation_height(&value).is_err() {
                prop_assert_eq!(config, original);
            }
        }
    }
}
