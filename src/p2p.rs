//! Bitcoin P2P v1 framing delegated to rust-bitcoin.
//!
//! This module deliberately does not implement an ad-hoc wire format. The
//! payload and envelope are exactly rust-bitcoin's consensus serialization of
//! Bitcoin's `RawNetworkMessage`. BIP324 v2 transport is tracked as a gated
//! follow-up because it changes the encrypted session handshake, not messages.

use bitcoin::{
    BlockHash, Transaction,
    bip152::{BlockTransactions, BlockTransactionsRequest, HeaderAndShortIds, ShortId},
    consensus::{deserialize, encode::Error as EncodeError, serialize},
    hashes::{Hash, sha256d},
    p2p::{
        Address, Magic, ServiceFlags,
        address::{AddrV2, AddrV2Message},
        message::{MAX_INV_SIZE, NetworkMessage, RawNetworkMessage},
        message_blockdata::{GetHeadersMessage, Inventory},
        message_compact_blocks::{GetBlockTxn, SendCmpct},
        message_network::{Reject, VersionMessage},
    },
};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    net::{IpAddr, SocketAddr},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use thiserror::Error;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::TcpStream,
};

use crate::p2p_v2::{V2Transport, V2TransportError};

/// Bitcoin Core 26's maximum accepted v1 P2P payload size (4,000,000 bytes).
pub const MAX_PROTOCOL_MESSAGE_LEN: u32 = 4_000_000;
const V1_HEADER_LEN: usize = 24;
const MAX_HANDSHAKE_MESSAGES: usize = 8;
const MAX_RESPONSE_MESSAGES: usize = 32;
const MAX_PENDING_MESSAGE_BYTES: usize = MAX_PROTOCOL_MESSAGE_LEN as usize;
/// Maximum unsolicited transactions retained from one peer between admission passes.
pub const MAX_PENDING_TRANSACTIONS: usize = 64;
const MAX_PENDING_TRANSACTION_BYTES: usize = MAX_PROTOCOL_MESSAGE_LEN as usize;
const MAX_ANNOUNCED_TRANSACTIONS: usize = 64;
const MAX_ANNOUNCED_TRANSACTION_BYTES: usize = MAX_PROTOCOL_MESSAGE_LEN as usize;
/// Maximum transaction inventory references retained or requested from one peer at once.
pub const MAX_PENDING_TRANSACTION_INVENTORY: usize = 64;
const MAX_USER_AGENT_LEN: usize = 256;
const MAX_LOCATOR_HASHES: usize = 101;
const SENDHEADERS_VERSION: u32 = 70_012;
const FEEFILTER_VERSION: u32 = 70_013;
const SENDCMPCT_VERSION: u32 = 70_014;
const MEMPOOL_VERSION: u32 = 60_002;
const COMPACT_BLOCK_VERSION: u64 = 2;
const ADDRESS_RELAY_VERSION: u32 = 70_016;
/// Bitcoin Core's maximum `addr`/`addrv2` entries accepted in one message.
pub const MAX_ADDRESSES_PER_MESSAGE: usize = 1_000;
/// Maximum inventory entries accepted in `inv`, `getdata`, or `notfound`.
pub const MAX_INVENTORY_ENTRIES: usize = MAX_INV_SIZE;
/// Maximum headers permitted in one protocol `headers` response.
pub const MAX_HEADERS_PER_RESPONSE: usize = 2_000;
/// Maximum block bodies requested concurrently from one peer.
pub const MAX_BLOCKS_IN_FLIGHT: usize = 16;
/// Maximum aggregate responses accepted from pipelined bounded block requests.
pub const MAX_PIPELINED_BLOCKS_IN_FLIGHT: usize = 128;
/// Consensus-derived upper bound for transaction references in a compact block message.
pub const MAX_COMPACT_BLOCK_TRANSACTIONS: usize = 16_666;
const PROTOCOL_VERSION: u32 = 70_016;
const MIN_PEER_PROTOCOL_VERSION: u32 = 31_800;
const MAX_MONEY_SATS: i64 = 21_000_000 * 100_000_000;
static NEXT_SESSION_ID: AtomicU64 = AtomicU64::new(1);

fn next_session_id() -> u64 {
    // Rust 1.99 renamed this operation to `try_update`; retain `fetch_update`
    // while the crate's supported Rust 1.89 baseline does not provide the new
    // spelling. The pinned nightly fuzz job still treats every other warning
    // as an error.
    #[allow(deprecated)]
    NEXT_SESSION_ID
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
        .expect("process-local peer session ID space exhausted")
}

fn validate_user_agent(user_agent: &str) -> Result<(), P2pError> {
    if user_agent.len() > MAX_USER_AGENT_LEN {
        return Err(P2pError::OversizeUserAgent {
            length: user_agent.len(),
            limit: MAX_USER_AGENT_LEN,
        });
    }
    Ok(())
}

/// Async v1 P2P framing error.
#[derive(Debug, Error)]
pub enum P2pError {
    /// Underlying stream I/O failed.
    #[error("p2p io: {0}")]
    Io(#[from] std::io::Error),
    /// rust-bitcoin rejected the protocol frame/checksum.
    #[error("p2p message: {0}")]
    Message(#[from] EncodeError),
    /// A peer sent a frame for a different Bitcoin network.
    #[error("unexpected network magic")]
    WrongMagic,
    /// A peer announced a payload larger than the configured hard limit.
    #[error("p2p payload length {length} exceeds limit {limit}")]
    Oversize {
        /// Announced payload length.
        length: u32,
        /// Configured maximum length.
        limit: u32,
    },
    /// A peer sent a second version message during the initial handshake.
    #[error("duplicate version message during handshake")]
    DuplicateVersion,
    /// A peer sent `version` after the handshake had completed.
    #[error("version message received after handshake")]
    PostHandshakeVersion,
    /// A peer acknowledged the connection before identifying itself.
    #[error("verack received before version during handshake")]
    VerackBeforeVersion,
    /// The peer did not complete the handshake within the bounded message budget.
    #[error("peer did not complete handshake within {MAX_HANDSHAKE_MESSAGES} messages")]
    HandshakeIncomplete,
    /// A peer did not provide the requested response within the bounded message budget.
    #[error("peer did not provide headers within {MAX_RESPONSE_MESSAGES} messages")]
    HeadersResponseIncomplete,
    /// A peer did not provide an address response within the bounded message budget.
    #[error("peer did not provide addresses within {MAX_RESPONSE_MESSAGES} messages")]
    AddressResponseIncomplete,
    /// A peer exceeded the protocol maximum for one `headers` response.
    #[error("peer sent {count} headers; limit is {MAX_HEADERS_PER_RESPONSE}")]
    TooManyHeaders {
        /// Number of headers received from the peer.
        count: usize,
    },
    /// A peer did not provide a requested block within the bounded message budget.
    #[error("peer did not provide block {requested} within the bounded response budget")]
    BlockResponseIncomplete {
        /// Block requested by the caller.
        requested: BlockHash,
    },
    /// A peer supplied a block that was not part of the outstanding request.
    #[error("peer sent unexpected block {actual}; requested {expected}")]
    UnexpectedBlock {
        /// Block requested by the caller.
        expected: BlockHash,
        /// Block received from the peer.
        actual: BlockHash,
    },
    /// A peer explicitly reported that it does not have the requested block.
    #[error("peer does not have requested block {0}")]
    BlockNotFound(BlockHash),
    /// The peer predates the minimum protocol version accepted by Core 26.
    #[error("peer protocol version {actual} is below minimum {minimum}")]
    ObsoleteVersion {
        /// Version announced by the peer.
        actual: u32,
        /// Minimum compatible version.
        minimum: u32,
    },
    /// A local or remote version message contains an oversized user agent.
    #[error("peer user agent length {length} exceeds limit {limit}")]
    OversizeUserAgent {
        /// UTF-8 byte length of the user-agent string.
        length: usize,
        /// Maximum accepted byte length.
        limit: usize,
    },
    /// The outbound connection reached another instance of this node.
    #[error("peer version nonce matches local nonce")]
    SelfConnection,
    /// A block source lacks full-history and/or witness relay capability.
    #[error("peer services {offered} do not include required {required}")]
    MissingServices {
        /// Services required for full witness block IBD.
        required: ServiceFlags,
        /// Services announced by the peer.
        offered: ServiceFlags,
    },
    /// A caller attempted to exceed the per-peer in-flight block bound.
    #[error("requested {count} blocks at once; limit is {MAX_BLOCKS_IN_FLIGHT}")]
    TooManyBlockRequests {
        /// Requested inventory count.
        count: usize,
    },
    /// A caller attempted to pipeline too many bounded block requests.
    #[error("pipelined {count} block responses; limit is {MAX_PIPELINED_BLOCKS_IN_FLIGHT}")]
    TooManyPipelinedBlockRequests {
        /// Aggregate response count.
        count: usize,
    },
    /// A caller supplied a progress buffer that cannot hold the requested batch.
    #[error(
        "block response progress buffer has {actual} slots; requested batch requires {expected}"
    )]
    BlockResponseBufferLength {
        /// Number of requested block responses.
        expected: usize,
        /// Number of slots supplied by the caller.
        actual: usize,
    },
    /// A caller attempted to exceed the bounded transaction-inventory request.
    #[error("requested {count} transactions at once; limit is {MAX_PENDING_TRANSACTION_INVENTORY}")]
    TooManyTransactionRequests {
        /// Requested transaction inventory count.
        count: usize,
    },
    /// A local transaction request contains a non-transaction inventory type.
    #[error("transaction request contains non-transaction inventory {0:?}")]
    InvalidTransactionRequestInventory(Inventory),
    /// A local transaction request repeats one inventory entry.
    #[error("duplicate requested transaction inventory {0:?}")]
    DuplicateTransactionRequest(Inventory),
    /// The peer did not resolve every requested transaction within the response budget.
    #[error("peer left {remaining} requested transactions unresolved")]
    TransactionResponseIncomplete {
        /// Number of requested inventory entries neither returned nor reported missing.
        remaining: usize,
    },
    /// Transaction payloads returned for one request exceeded the aggregate memory budget.
    #[error("peer transaction responses require {bytes} bytes; limit is {limit}")]
    TransactionResponsesTooLarge {
        /// Aggregate authenticated transaction payload bytes observed.
        bytes: usize,
        /// Maximum aggregate transaction payload bytes accepted for one request.
        limit: usize,
    },
    /// A batch contains the same requested hash more than once.
    #[error("duplicate requested block {0}")]
    DuplicateBlockRequest(BlockHash),
    /// A peer sent a block outside the outstanding batch.
    #[error("peer sent unsolicited block {0}")]
    UnsolicitedBlock(BlockHash),
    /// A caller supplied more locator hashes than Bitcoin Core accepts.
    #[error("getheaders locator contains {count} hashes; limit is {MAX_LOCATOR_HASHES}")]
    TooManyLocatorHashes {
        /// Number of supplied locator hashes.
        count: usize,
    },
    /// A peer exceeded Bitcoin Core's address-message entry limit.
    #[error("peer sent {count} addresses; limit is {MAX_ADDRESSES_PER_MESSAGE}")]
    TooManyAddresses {
        /// Number of addresses received from the peer.
        count: usize,
    },
    /// A peer exceeded Bitcoin Core's inventory-vector entry limit.
    #[error("peer sent {count} entries in {command}; limit is {MAX_INVENTORY_ENTRIES}")]
    TooManyInventoryEntries {
        /// Wire command containing the oversized vector.
        command: &'static str,
        /// Number of inventory entries received.
        count: usize,
    },
    /// A peer sent an oversized locator in an unsolicited request.
    #[error("peer sent {count} locator hashes in {command}; limit is {MAX_LOCATOR_HASHES}")]
    TooManyRemoteLocatorHashes {
        /// Wire command containing the oversized locator.
        command: &'static str,
        /// Number of locator hashes received.
        count: usize,
    },
    /// A compact-block message referenced more transactions than any valid block can contain.
    #[error(
        "peer sent {count} transaction references in {command}; limit is {MAX_COMPACT_BLOCK_TRANSACTIONS}"
    )]
    TooManyCompactBlockTransactions {
        /// Wire command containing the oversized transaction vector.
        command: &'static str,
        /// Number of transaction references received.
        count: usize,
    },
    /// A peer supplied structurally impossible compact-block metadata.
    #[error("malformed compact block: {reason}")]
    MalformedCompactBlock {
        /// Objective BIP152 structural failure.
        reason: &'static str,
    },
    /// A peer supplied missing transactions for a block with no pending reconstruction.
    #[error("peer sent unexpected blocktxn for {0}")]
    UnexpectedBlockTransactions(BlockHash),
    /// A peer returned a different number of transactions than requested.
    #[error("peer sent {actual} blocktxn transactions; expected {expected}")]
    WrongBlockTransactionCount {
        /// Number of missing transactions requested.
        expected: usize,
        /// Number returned by the peer.
        actual: usize,
    },
    /// A matching pong did not arrive within the shared response-frame budget.
    #[error("peer did not provide the requested pong within {MAX_RESPONSE_MESSAGES} messages")]
    PongResponseIncomplete,
    /// Messages retained while waiting for a response exceeded the session memory budget.
    #[error("pending peer messages require {bytes} bytes; limit is {limit}")]
    PendingMessagesTooLarge {
        /// Aggregate encoded payload bytes that would have been retained.
        bytes: usize,
        /// Maximum aggregate encoded payload bytes.
        limit: usize,
    },
    /// A local caller attempted to relay a coinbase transaction.
    #[error("coinbase transactions cannot be relayed")]
    OutboundCoinbaseTransaction,
    /// A local caller attempted to relay a transaction above the standardness limit.
    #[error("transaction weight {weight} exceeds relay limit {limit}")]
    OutboundTransactionTooHeavy {
        /// Transaction weight in weight units.
        weight: u64,
        /// Maximum standard transaction weight in weight units.
        limit: u64,
    },
    /// An onion destination failed v3 structural or checksum validation.
    #[error("onion address is not a valid v3 service")]
    InvalidOnionAddress,
    /// The BIP324 v2 encrypted transport rejected the session.
    #[error("v2 transport: {0}")]
    V2Transport(#[from] V2TransportError),
}

impl P2pError {
    /// Returns whether the error proves that the remote peer violated a bounded wire rule.
    ///
    /// Timeouts, I/O failures, obsolete capabilities, unavailable blocks, and caller-side
    /// request mistakes are deliberately not classified as peer misbehavior.
    #[must_use]
    pub const fn is_protocol_violation(&self) -> bool {
        match self {
            Self::Io(_)
            | Self::InvalidOnionAddress
            | Self::Message(EncodeError::Io(_))
            | Self::HandshakeIncomplete
            | Self::HeadersResponseIncomplete
            | Self::AddressResponseIncomplete
            | Self::BlockResponseIncomplete { .. }
            | Self::BlockNotFound(_)
            | Self::ObsoleteVersion { .. }
            | Self::SelfConnection
            | Self::MissingServices { .. }
            | Self::TooManyBlockRequests { .. }
            | Self::TooManyPipelinedBlockRequests { .. }
            | Self::BlockResponseBufferLength { .. }
            | Self::TooManyTransactionRequests { .. }
            | Self::InvalidTransactionRequestInventory(_)
            | Self::DuplicateTransactionRequest(_)
            | Self::TransactionResponseIncomplete { .. }
            | Self::TransactionResponsesTooLarge { .. }
            | Self::DuplicateBlockRequest(_)
            | Self::TooManyLocatorHashes { .. }
            | Self::PongResponseIncomplete
            | Self::PendingMessagesTooLarge { .. }
            | Self::OutboundCoinbaseTransaction
            | Self::OutboundTransactionTooHeavy { .. } => false,
            Self::Message(_)
            | Self::WrongMagic
            | Self::Oversize { .. }
            | Self::DuplicateVersion
            | Self::PostHandshakeVersion
            | Self::VerackBeforeVersion
            | Self::TooManyHeaders { .. }
            | Self::UnexpectedBlock { .. }
            | Self::OversizeUserAgent { .. }
            | Self::UnsolicitedBlock(_)
            | Self::TooManyAddresses { .. }
            | Self::TooManyInventoryEntries { .. }
            | Self::TooManyRemoteLocatorHashes { .. }
            | Self::TooManyCompactBlockTransactions { .. }
            | Self::MalformedCompactBlock { .. }
            | Self::UnexpectedBlockTransactions(_)
            | Self::WrongBlockTransactionCount { .. } => true,
            Self::V2Transport(error) => error.is_protocol_violation(),
        }
    }
}

/// Length of a v3 onion service name including the `.onion` suffix.
const ONION_V3_NAME_LEN: usize = 62;
/// Length of the decoded v3 onion address: 32-byte key, 2-byte checksum, version.
const ONION_V3_DECODED_LEN: usize = 35;
/// Version byte every v3 onion address ends with.
const ONION_V3_VERSION: u8 = 3;

/// A v3 onion service reachable only through a SOCKS5 proxy.
///
/// The name is validated on construction — base32 alphabet, exact length,
/// version byte, and the address's own SHA3-256 checksum — so a malformed or
/// truncated name can never reach the proxy or a peer store.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct OnionAddress {
    name: String,
    port: u16,
}

impl OnionAddress {
    /// Parses a `<56-char-base32>.onion:PORT` destination.
    ///
    /// # Errors
    ///
    /// Returns an error when the name is not a checksum-valid v3 onion
    /// address or the port is absent, zero, or unparsable.
    pub fn parse(value: &str) -> Result<Self, P2pError> {
        let (name, port) = value
            .rsplit_once(':')
            .ok_or(P2pError::InvalidOnionAddress)?;
        let port = port
            .parse::<u16>()
            .ok()
            .filter(|port| *port != 0)
            .ok_or(P2pError::InvalidOnionAddress)?;
        Self::new(name, port)
    }

    /// Validates a v3 onion service name and pairs it with a port.
    ///
    /// # Errors
    ///
    /// Returns an error when the name fails any v3 structural or checksum
    /// rule, or when the port is zero.
    pub fn new(name: &str, port: u16) -> Result<Self, P2pError> {
        if port == 0 || name.len() != ONION_V3_NAME_LEN {
            return Err(P2pError::InvalidOnionAddress);
        }
        let name = name.to_ascii_lowercase();
        let Some(encoded) = name.strip_suffix(".onion") else {
            return Err(P2pError::InvalidOnionAddress);
        };
        let decoded = decode_base32(encoded).ok_or(P2pError::InvalidOnionAddress)?;
        if decoded.len() != ONION_V3_DECODED_LEN || decoded[34] != ONION_V3_VERSION {
            return Err(P2pError::InvalidOnionAddress);
        }
        if decoded[32..34] != onion_v3_checksum(&decoded[..32]) {
            return Err(P2pError::InvalidOnionAddress);
        }
        Ok(Self { name, port })
    }

    /// Builds the address of a v3 onion service from its public key.
    #[must_use]
    pub fn from_public_key(public_key: [u8; 32], port: u16) -> Self {
        let mut decoded = Vec::with_capacity(ONION_V3_DECODED_LEN);
        decoded.extend_from_slice(&public_key);
        decoded.extend_from_slice(&onion_v3_checksum(&public_key));
        decoded.push(ONION_V3_VERSION);
        Self {
            name: format!("{}.onion", encode_base32(&decoded)),
            port,
        }
    }

    /// Returns the validated `<name>.onion` service name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns the destination port.
    #[must_use]
    pub const fn port(&self) -> u16 {
        self.port
    }

    /// Returns the 32-byte service public key.
    #[must_use]
    pub fn public_key(&self) -> [u8; 32] {
        let decoded = decode_base32(
            self.name
                .strip_suffix(".onion")
                .expect("a validated onion name keeps its suffix"),
        )
        .expect("a validated onion name decodes");
        decoded[..32]
            .try_into()
            .expect("a validated onion address carries 32 key bytes")
    }
}

impl std::fmt::Display for OnionAddress {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}:{}", self.name, self.port)
    }
}

/// Computes a v3 onion address checksum over its public key.
fn onion_v3_checksum(public_key: &[u8]) -> [u8; 2] {
    use sha3::Digest;
    let mut hasher = sha3::Sha3_256::default();
    hasher.update(b".onion checksum");
    hasher.update(public_key);
    hasher.update([ONION_V3_VERSION]);
    let digest = hasher.finalize();
    [digest[0], digest[1]]
}

/// Decodes lowercase RFC 4648 base32 without padding.
pub(crate) fn decode_base32(input: &str) -> Option<Vec<u8>> {
    let mut output = Vec::with_capacity(input.len() * 5 / 8);
    let mut accumulator: u16 = 0;
    let mut bits = 0_u32;
    for byte in input.bytes() {
        let value = match byte {
            b'a'..=b'z' => byte - b'a',
            b'2'..=b'7' => byte - b'2' + 26,
            _ => return None,
        };
        accumulator = (accumulator << 5) | u16::from(value);
        bits += 5;
        if bits >= 8 {
            bits -= 8;
            output.push(u8::try_from((accumulator >> bits) & 0xff).expect("masked to one byte"));
        }
    }
    // Trailing bits must be zero padding, never discarded data.
    if bits >= 5 || accumulator & ((1 << bits) - 1) != 0 {
        return None;
    }
    Some(output)
}

/// Encodes bytes as lowercase RFC 4648 base32 without padding.
pub(crate) fn encode_base32(input: &[u8]) -> String {
    const ALPHABET: &[u8; 32] = b"abcdefghijklmnopqrstuvwxyz234567";
    let mut output = String::with_capacity(input.len().div_ceil(5) * 8);
    let mut accumulator: u16 = 0;
    let mut bits = 0_u32;
    for byte in input {
        accumulator = (accumulator << 8) | u16::from(*byte);
        bits += 8;
        while bits >= 5 {
            bits -= 5;
            let index = usize::from((accumulator >> bits) & 0x1f);
            output.push(char::from(ALPHABET[index]));
        }
    }
    if bits > 0 {
        let index = usize::from((accumulator << (5 - bits)) & 0x1f);
        output.push(char::from(ALPHABET[index]));
    }
    output
}

/// One proxied destination: a routable socket or an onion service name.
///
/// An onion destination is sent to the proxy as a SOCKS5 domain name, so the
/// proxy resolves it inside the anonymity network and the local host performs
/// no DNS lookup for it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ProxyTarget {
    /// A routable IPv4 or IPv6 destination encoded as an IP literal.
    Socket(SocketAddr),
    /// A v3 onion service encoded as a SOCKS5 domain name.
    Onion(OnionAddress),
    /// A DNS seed authority the proxy resolves on this node's behalf.
    ///
    /// The only target whose address this node never learns. It exists so a
    /// seed name can bootstrap a peer without any local resolver request; the
    /// proxy chooses the address, so nothing here may be treated as a known
    /// IP for grouping, reputation, or persistence.
    SeedName {
        /// Validated authority name.
        name: crate::seed_name::SeedName,
        /// Network P2P port to request.
        port: u16,
    },
}

impl ProxyTarget {
    /// Returns the destination port.
    #[must_use]
    pub const fn port(&self) -> u16 {
        match self {
            Self::Socket(socket) => socket.port(),
            Self::Onion(onion) => onion.port(),
            Self::SeedName { port, .. } => *port,
        }
    }
}

impl From<SocketAddr> for ProxyTarget {
    fn from(socket: SocketAddr) -> Self {
        Self::Socket(socket)
    }
}

impl From<OnionAddress> for ProxyTarget {
    fn from(onion: OnionAddress) -> Self {
        Self::Onion(onion)
    }
}

/// A v3 onion service learned from `addrv2`.
///
/// Onion peers are kept apart from routable addresses everywhere: they are
/// reachable only through a proxy, they carry no source group usable for
/// IP-range diversity, and mixing them into the routable pool would let one
/// pool's bounds displace the other's entries.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OnionPeerAddress {
    /// Validated v3 service name and port.
    pub onion: OnionAddress,
    /// Service flags advertised with the address.
    pub services: ServiceFlags,
    /// Peer-supplied last-seen Unix timestamp.
    pub last_seen: u32,
}

/// An I2P destination learned from `addrv2`.
///
/// Like onion services, I2P peers are kept apart from routable addresses:
/// they are reachable only through a SAM bridge and carry no source group
/// usable for IP-range diversity.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct I2pPeerAddress {
    /// Validated BIP155 destination.
    pub i2p: crate::i2p_sam::I2pAddress,
    /// Service flags advertised with the address.
    pub services: ServiceFlags,
    /// Peer-supplied last-seen Unix timestamp.
    pub last_seen: u32,
}

/// Returns whether an address lies in the CJDNS overlay range `fc00::/8`.
///
/// CJDNS addresses are derived from node public keys and always start with
/// the byte `0xfc`; they are reachable only through a local `cjdroute`
/// interface, never over the public internet. `fd00::/8`, the other half of
/// the RFC 4193 unique-local block, is not CJDNS and stays unroutable.
#[must_use]
pub const fn is_cjdns_address(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(_) => false,
        IpAddr::V6(v6) => v6.octets()[0] == 0xfc,
    }
}

/// Encodes one routable or CJDNS socket address for a BIP155 message.
///
/// `fc00::/8` must travel as the dedicated CJDNS network ID: encoding it as
/// plain IPv6 would teach peers an address they would misclassify as
/// globally routable.
#[must_use]
pub fn addrv2_for_ip(ip: IpAddr) -> AddrV2 {
    match ip {
        IpAddr::V4(address) => AddrV2::Ipv4(address),
        IpAddr::V6(address) if is_cjdns_address(ip) => AddrV2::Cjdns(address),
        IpAddr::V6(address) => AddrV2::Ipv6(address),
    }
}

/// A directly connectable IPv4 or IPv6 address learned from `addr`/`addrv2`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PeerAddress {
    /// Socket address advertised by the peer.
    pub socket: SocketAddr,
    /// Service flags associated with the advertised address.
    pub services: ServiceFlags,
    /// Peer-supplied last-seen Unix timestamp.
    pub last_seen: u32,
}

/// Bytes of whole messages received from all peers since the start.
pub(crate) static BYTES_RECEIVED: AtomicU64 = AtomicU64::new(0);
/// Bytes of whole messages sent to all peers since the start.
pub(crate) static BYTES_SENT: AtomicU64 = AtomicU64::new(0);

pub(crate) fn count_bytes(counter: &AtomicU64, bytes: usize) {
    counter.fetch_add(bytes as u64, Ordering::Relaxed);
}

/// Cumulative payload and response-wait measurements for completed block batches.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct BlockTransferStats {
    /// Checksum-verified block payload bytes returned in completed requested batches.
    pub payload_bytes: u64,
    /// Time spent awaiting those completed requested batches.
    pub response_time: Duration,
}

/// One locally validated transaction offered to hot-standby relay sessions.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransactionRelay {
    /// Full witness transaction.
    pub transaction: Transaction,
    /// Known transaction fee, or `None` for legacy durable wallet rebroadcast rows.
    pub fee_sats: Option<u64>,
    /// Sigop-adjusted policy vsize when known, otherwise ordinary transaction vsize.
    pub policy_vsize: usize,
}

/// Cloneable, read-only source for the node's current validated mempool.
///
/// The callback is evaluated for every BIP35 request so sessions never retain
/// a stale pool snapshot across confirmation, replacement, reorg, or eviction.
#[derive(Clone)]
pub struct MempoolRelaySource {
    snapshot: Arc<dyn Fn() -> Vec<TransactionRelay> + Send + Sync>,
}

impl MempoolRelaySource {
    /// Wraps a bounded snapshot callback shared by active and standby sessions.
    pub fn new<F>(snapshot: F) -> Self
    where
        F: Fn() -> Vec<TransactionRelay> + Send + Sync + 'static,
    {
        Self {
            snapshot: Arc::new(snapshot),
        }
    }

    fn snapshot(&self) -> Vec<TransactionRelay> {
        (self.snapshot)()
    }
}

struct CompactBlockReconstruction {
    header: bitcoin::block::Header,
    transactions: Vec<Option<Transaction>>,
    missing: Vec<usize>,
}

enum CompactBlockCompletion {
    Complete(bitcoin::Block),
    MerkleMismatch,
}

impl CompactBlockReconstruction {
    fn new(compact: HeaderAndShortIds, candidates: &[Transaction]) -> Result<Self, P2pError> {
        let transaction_count = compact
            .short_ids
            .len()
            .checked_add(compact.prefilled_txs.len())
            .ok_or(P2pError::MalformedCompactBlock {
                reason: "transaction count overflow",
            })?;
        if transaction_count == 0 || transaction_count > MAX_COMPACT_BLOCK_TRANSACTIONS {
            return Err(P2pError::MalformedCompactBlock {
                reason: "transaction count is outside consensus bounds",
            });
        }

        let mut transactions = vec![None; transaction_count];
        let mut last_prefilled: Option<usize> = None;
        for prefilled in compact.prefilled_txs {
            let differential = usize::from(prefilled.idx);
            let position = match last_prefilled {
                None => differential,
                Some(last) => last
                    .checked_add(1)
                    .and_then(|next| next.checked_add(differential))
                    .ok_or(P2pError::MalformedCompactBlock {
                        reason: "prefilled transaction index overflow",
                    })?,
            };
            if position >= transaction_count {
                return Err(P2pError::MalformedCompactBlock {
                    reason: "prefilled transaction index is out of range",
                });
            }
            transactions[position] = Some(prefilled.tx);
            last_prefilled = Some(position);
        }
        if !transactions
            .first()
            .and_then(Option::as_ref)
            .is_some_and(Transaction::is_coinbase)
        {
            return Err(P2pError::MalformedCompactBlock {
                reason: "coinbase transaction is not prefilled at index zero",
            });
        }

        let mut short_positions = HashMap::<ShortId, Vec<usize>>::new();
        let mut short_ids = compact.short_ids.into_iter();
        for (position, transaction) in transactions.iter().enumerate() {
            if transaction.is_none() {
                let short_id = short_ids.next().ok_or(P2pError::MalformedCompactBlock {
                    reason: "short transaction ID count is inconsistent",
                })?;
                short_positions.entry(short_id).or_default().push(position);
            }
        }
        if short_ids.next().is_some() {
            return Err(P2pError::MalformedCompactBlock {
                reason: "short transaction ID count is inconsistent",
            });
        }

        let keys = ShortId::calculate_siphash_keys(&compact.header, compact.nonce);
        let mut candidate_matches = HashMap::<ShortId, Option<Transaction>>::new();
        for candidate in candidates {
            let wtxid = candidate.compute_wtxid();
            let short_id = ShortId::with_siphash_keys(&wtxid.to_raw_hash(), keys);
            match candidate_matches.entry(short_id) {
                std::collections::hash_map::Entry::Vacant(entry) => {
                    entry.insert(Some(candidate.clone()));
                }
                std::collections::hash_map::Entry::Occupied(mut entry) => {
                    if entry
                        .get()
                        .as_ref()
                        .is_some_and(|existing| existing.compute_wtxid() != wtxid)
                    {
                        entry.insert(None);
                    }
                }
            }
        }
        for (short_id, positions) in short_positions {
            if positions.len() == 1 {
                if let Some(Some(candidate)) = candidate_matches.remove(&short_id) {
                    transactions[positions[0]] = Some(candidate);
                }
            }
        }
        let missing = transactions
            .iter()
            .enumerate()
            .filter_map(|(position, transaction)| transaction.is_none().then_some(position))
            .collect();
        Ok(Self {
            header: compact.header,
            transactions,
            missing,
        })
    }

    fn block_hash(&self) -> BlockHash {
        self.header.block_hash()
    }

    fn missing_request(&self) -> Option<GetBlockTxn> {
        (!self.missing.is_empty()).then(|| GetBlockTxn {
            txs_request: BlockTransactionsRequest {
                block_hash: self.block_hash(),
                indexes: self
                    .missing
                    .iter()
                    .map(|position| {
                        u64::try_from(*position).expect("compact block position fits u64")
                    })
                    .collect(),
            },
        })
    }

    fn complete(
        mut self,
        response: Option<BlockTransactions>,
    ) -> Result<CompactBlockCompletion, P2pError> {
        match (self.missing.is_empty(), response) {
            (true, None) => {}
            (false, Some(response)) => {
                if response.block_hash != self.block_hash() {
                    return Err(P2pError::UnexpectedBlockTransactions(response.block_hash));
                }
                if response.transactions.len() != self.missing.len() {
                    return Err(P2pError::WrongBlockTransactionCount {
                        expected: self.missing.len(),
                        actual: response.transactions.len(),
                    });
                }
                for (position, transaction) in self.missing.into_iter().zip(response.transactions) {
                    self.transactions[position] = Some(transaction);
                }
            }
            (true, Some(response)) => {
                return Err(P2pError::UnexpectedBlockTransactions(response.block_hash));
            }
            (false, None) => {
                return Err(P2pError::MalformedCompactBlock {
                    reason: "missing transactions were not supplied",
                });
            }
        }
        let block = bitcoin::Block {
            header: self.header,
            txdata: self
                .transactions
                .into_iter()
                .map(|transaction| transaction.expect("all compact block positions are complete"))
                .collect(),
        };
        if block.check_merkle_root() && block.check_witness_commitment() {
            Ok(CompactBlockCompletion::Complete(block))
        } else {
            Ok(CompactBlockCompletion::MerkleMismatch)
        }
    }
}

/// An established Bitcoin peer session.
///
/// The session owns its transport, so messages left after handshake remain in
/// order for header and block synchronisation.
pub struct PeerSession<S> {
    transport: PeerTransport<S>,
    local_id: u64,
    remote_version: VersionMessage,
    wtxid_relay: bool,
    fee_filter_sat_kvb: u64,
    compact_block_version: Option<u64>,
    requested_compact_blocks: bool,
    pending_messages: VecDeque<(NetworkMessage, usize)>,
    pending_message_bytes: usize,
    pending_transactions: VecDeque<(Transaction, usize)>,
    pending_transaction_bytes: usize,
    pending_transaction_inventory: VecDeque<Inventory>,
    announced_transactions: VecDeque<(Inventory, Transaction, usize)>,
    announced_transaction_index: HashMap<Inventory, usize>,
    announced_transaction_bytes: usize,
    mempool_relay_source: Option<MempoolRelaySource>,
    block_transfer_stats: BlockTransferStats,
    onion_addresses: Vec<OnionPeerAddress>,
    i2p_addresses: Vec<I2pPeerAddress>,
}

/// An accepted inbound Bitcoin peer after a bounded v1 handshake.
///
/// Unlike [`PeerSession`], this type does not contain outbound synchronization
/// state or implicitly answer application requests. The node's inbound service
/// owns request routing, upload accounting, and access to authenticated local
/// data, while this type keeps framing and negotiation rules shared.
pub struct InboundPeerSession<S> {
    transport: V1Transport<S>,
    local_id: u64,
    remote_version: VersionMessage,
    wtxid_relay: bool,
}

impl<S> InboundPeerSession<S> {
    /// Returns the peer's negotiated `version` message.
    #[must_use]
    pub const fn remote_version(&self) -> &VersionMessage {
        &self.remote_version
    }

    /// Returns this accepted session's process-local, peer-independent ID.
    #[must_use]
    pub const fn local_id(&self) -> u64 {
        self.local_id
    }

    /// Returns whether the peer negotiated BIP339 wtxid relay.
    #[must_use]
    pub const fn wtxid_relay(&self) -> bool {
        self.wtxid_relay
    }

    /// Returns whether the peer requested BIP155 address relay.
    #[must_use]
    pub const fn addrv2_relay(&self) -> bool {
        self.transport.peer_addrv2
    }
}

/// Exact resolution of one bounded transaction `getdata` batch.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransactionRequestOutcome {
    /// Number of distinct `tx` payloads matching at least one requested identifier.
    pub received_transactions: usize,
    /// Requested identifiers resolved by matching `tx` payloads.
    pub received: Vec<Inventory>,
    /// Requested identifiers explicitly resolved by `notfound`.
    pub not_found: Vec<Inventory>,
}

impl<S> PeerSession<S> {
    fn new(transport: PeerTransport<S>, remote_version: VersionMessage) -> Self {
        let wtxid_relay = transport.peer_wtxid_relay();
        Self {
            transport,
            local_id: next_session_id(),
            remote_version,
            wtxid_relay,
            fee_filter_sat_kvb: 0,
            compact_block_version: None,
            requested_compact_blocks: false,
            pending_messages: VecDeque::new(),
            pending_message_bytes: 0,
            pending_transactions: VecDeque::new(),
            pending_transaction_bytes: 0,
            pending_transaction_inventory: VecDeque::new(),
            announced_transactions: VecDeque::new(),
            announced_transaction_index: HashMap::with_capacity(MAX_ANNOUNCED_TRANSACTIONS * 2),
            announced_transaction_bytes: 0,
            mempool_relay_source: None,
            block_transfer_stats: BlockTransferStats::default(),
            onion_addresses: Vec::new(),
            i2p_addresses: Vec::new(),
        }
    }

    /// Returns the peer's negotiated `version` message.
    #[must_use]
    pub const fn remote_version(&self) -> &VersionMessage {
        &self.remote_version
    }

    /// Returns this established session's process-local, peer-independent ID.
    #[must_use]
    pub const fn local_id(&self) -> u64 {
        self.local_id
    }

    #[cfg(test)]
    pub(crate) fn into_test_transport(self) -> PeerTransport<S> {
        self.transport
    }

    /// Takes the v3 onion addresses observed in the last `addrv2` response.
    ///
    /// The routable and onion halves of one bounded response are returned
    /// separately because they enter different, independently bounded pools.
    pub fn take_onion_addresses(&mut self) -> Vec<OnionPeerAddress> {
        std::mem::take(&mut self.onion_addresses)
    }

    /// Takes the I2P destinations observed in the last `addrv2` response.
    pub fn take_i2p_addresses(&mut self) -> Vec<I2pPeerAddress> {
        std::mem::take(&mut self.i2p_addresses)
    }

    /// Returns cumulative measurements for fully received requested block batches.
    #[must_use]
    pub const fn block_transfer_stats(&self) -> BlockTransferStats {
        self.block_transfer_stats
    }

    /// Returns the negotiated inbound compact-block encoding, when supported.
    #[must_use]
    pub const fn compact_block_version(&self) -> Option<u64> {
        self.compact_block_version
    }

    /// Returns the most recent valid BIP133 filter received from this peer.
    #[must_use]
    pub const fn fee_filter_sat_kvb(&self) -> u64 {
        self.fee_filter_sat_kvb
    }

    /// Attaches the current validated mempool used to answer BIP35 requests.
    ///
    /// Header-only and one-shot transport users leave this unset and therefore
    /// do not answer `mempool` with transaction inventory.
    pub fn set_mempool_relay_source(&mut self, source: MempoolRelaySource) {
        self.mempool_relay_source = Some(source);
    }

    /// Drains unsolicited transactions captured while another bounded response was in flight.
    ///
    /// The queue preserves wire order, holds at most [`MAX_PENDING_TRANSACTIONS`],
    /// and is independently bounded by one maximum protocol payload. Overflow
    /// drops the oldest transaction; callers must still perform full local
    /// consensus and relay-policy admission.
    pub fn take_pending_transactions(&mut self) -> Vec<Transaction> {
        self.pending_transaction_bytes = 0;
        self.pending_transactions
            .drain(..)
            .map(|(transaction, _)| transaction)
            .collect()
    }

    /// Drains transaction announcements captured while another response was in flight.
    ///
    /// Only standard txid inventory and negotiated BIP339 wtxid inventory are
    /// retained. Entries are unique and ordered, with oldest-first pressure
    /// eviction at [`MAX_PENDING_TRANSACTION_INVENTORY`].
    pub fn take_pending_transaction_inventory(&mut self) -> Vec<Inventory> {
        self.pending_transaction_inventory.drain(..).collect()
    }

    /// Returns the underlying framed transport.
    #[must_use]
    pub fn into_transport(self) -> PeerTransport<S> {
        self.transport
    }

    /// Requires a full-history peer capable of serving witness block payloads.
    pub fn ensure_full_witness_block_relay(&self) -> Result<(), P2pError> {
        let required = ServiceFlags::NETWORK | ServiceFlags::WITNESS;
        if !self.remote_version.services.has(required) {
            return Err(P2pError::MissingServices {
                required,
                offered: self.remote_version.services,
            });
        }
        Ok(())
    }
}

/// Async, bounded Bitcoin P2P v1 message transport.
pub struct V1Transport<S> {
    stream: S,
    magic: Magic,
    max_payload_len: u32,
    peer_wtxid_relay: bool,
    peer_addrv2: bool,
}

impl<S> V1Transport<S> {
    /// Wraps an established stream with Bitcoin network and size constraints.
    #[must_use]
    pub const fn new(stream: S, magic: Magic) -> Self {
        Self {
            stream,
            magic,
            max_payload_len: MAX_PROTOCOL_MESSAGE_LEN,
            peer_wtxid_relay: false,
            peer_addrv2: false,
        }
    }

    /// Changes the maximum accepted payload length for this connection.
    #[must_use]
    pub const fn with_max_payload_len(mut self, max_payload_len: u32) -> Self {
        self.max_payload_len = max_payload_len;
        self
    }

    /// Returns the wrapped stream after the peer session ends.
    #[must_use]
    pub fn into_inner(self) -> S {
        self.stream
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> V1Transport<S> {
    /// Reads one complete, checksum-validated Bitcoin v1 message.
    ///
    /// # Errors
    ///
    /// Returns I/O, framing/checksum, network-magic, or message-size errors.
    pub async fn read_message(&mut self) -> Result<RawNetworkMessage, P2pError> {
        self.read_message_with_payload_len()
            .await
            .map(|(message, _)| message)
    }

    async fn read_message_with_payload_len(
        &mut self,
    ) -> Result<(RawNetworkMessage, usize), P2pError> {
        let mut header = [0_u8; V1_HEADER_LEN];
        self.stream.read_exact(&mut header).await?;
        if header[..4] != self.magic.to_bytes() {
            return Err(P2pError::WrongMagic);
        }
        let payload_len = u32::from_le_bytes(header[16..20].try_into().expect("fixed header"));
        if payload_len > self.max_payload_len {
            return Err(P2pError::Oversize {
                length: payload_len,
                limit: self.max_payload_len,
            });
        }
        let payload_len = usize::try_from(payload_len).expect("u32 fits usize");
        let mut message = Vec::with_capacity(V1_HEADER_LEN + payload_len);
        message.extend_from_slice(&header);
        message.resize(V1_HEADER_LEN + payload_len, 0);
        self.stream
            .read_exact(&mut message[V1_HEADER_LEN..])
            .await?;
        count_bytes(&BYTES_RECEIVED, message.len());
        Ok((decode_v1(&message)?, payload_len))
    }

    /// Writes one complete protocol-compatible Bitcoin v1 envelope.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the peer stream cannot accept the frame.
    pub async fn write_message(&mut self, payload: NetworkMessage) -> Result<(), P2pError> {
        let encoded = encode_v1(self.magic, payload);
        self.stream.write_all(&encoded).await?;
        self.stream.flush().await?;
        count_bytes(&BYTES_SENT, encoded.len());
        Ok(())
    }

    /// Performs the outbound `version`/`verack` handshake defined by the v1
    /// Bitcoin P2P protocol.
    ///
    /// The caller owns connection timeouts and the local `version` fields. The
    /// handshake is deliberately bounded so a peer cannot keep a session in
    /// its pre-authentication state by streaming unrelated messages. Pings
    /// received during negotiation are answered as required by the protocol.
    ///
    /// # Errors
    ///
    /// Returns an error for malformed transport frames, an invalid handshake
    /// ordering, or a peer that does not finish negotiation promptly.
    pub async fn handshake(&mut self, local: VersionMessage) -> Result<VersionMessage, P2pError> {
        negotiate_version_outbound(self, local).await
    }

    /// Performs the accepting side of the bounded v1 `version`/`verack`
    /// handshake.
    ///
    /// The remote must identify itself before acknowledging the connection.
    /// Modern feature messages are emitted before the local `verack`, matching
    /// the outbound negotiation order. Pings are answered but still consume
    /// the fixed pre-authentication message budget.
    ///
    /// # Errors
    ///
    /// Returns an error for malformed framing, obsolete or duplicate versions,
    /// a self-connection nonce, invalid ordering, or an incomplete handshake.
    pub async fn handshake_inbound(
        &mut self,
        local: VersionMessage,
    ) -> Result<VersionMessage, P2pError> {
        negotiate_version_inbound(self, local).await
    }
}

/// One negotiated peer channel: reads and writes application messages and
/// records the peer's in-band feature announcements. Implemented by both the
/// v1 and v2 transports so `version`/`verack` negotiation exists once.
trait MessageChannel {
    async fn read_app_message(&mut self) -> Result<NetworkMessage, P2pError>;
    async fn write_app_message(&mut self, message: NetworkMessage) -> Result<(), P2pError>;
    fn note_peer_wtxid_relay(&mut self);
    fn note_peer_addrv2(&mut self);
}

impl<S: AsyncRead + AsyncWrite + Unpin> MessageChannel for V1Transport<S> {
    async fn read_app_message(&mut self) -> Result<NetworkMessage, P2pError> {
        Ok(self.read_message().await?.into_payload())
    }

    async fn write_app_message(&mut self, message: NetworkMessage) -> Result<(), P2pError> {
        self.write_message(message).await
    }

    fn note_peer_wtxid_relay(&mut self) {
        self.peer_wtxid_relay = true;
    }

    fn note_peer_addrv2(&mut self) {
        self.peer_addrv2 = true;
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> MessageChannel for PeerTransport<S> {
    async fn read_app_message(&mut self) -> Result<NetworkMessage, P2pError> {
        self.read_message().await
    }

    async fn write_app_message(&mut self, message: NetworkMessage) -> Result<(), P2pError> {
        self.write_message(message).await
    }

    fn note_peer_wtxid_relay(&mut self) {
        match self {
            Self::V1(transport) => transport.peer_wtxid_relay = true,
            Self::V2 {
                peer_wtxid_relay, ..
            } => *peer_wtxid_relay = true,
        }
    }

    fn note_peer_addrv2(&mut self) {
        match self {
            Self::V1(transport) => transport.peer_addrv2 = true,
            Self::V2 { peer_addrv2, .. } => *peer_addrv2 = true,
        }
    }
}

/// Performs the initiating side of the bounded `version`/`verack` handshake
/// over an established channel; see [`V1Transport::handshake`] for the
/// contract.
async fn negotiate_version_outbound<C: MessageChannel>(
    channel: &mut C,
    local: VersionMessage,
) -> Result<VersionMessage, P2pError> {
    let local_protocol_version = local.version;
    channel
        .write_app_message(NetworkMessage::Version(local))
        .await?;

    let mut remote_version = None;
    let mut received_verack = false;
    for _ in 0..MAX_HANDSHAKE_MESSAGES {
        match channel.read_app_message().await? {
            NetworkMessage::Version(version) => {
                if version.version < MIN_PEER_PROTOCOL_VERSION {
                    return Err(P2pError::ObsoleteVersion {
                        actual: version.version,
                        minimum: MIN_PEER_PROTOCOL_VERSION,
                    });
                }
                validate_user_agent(&version.user_agent)?;
                let common_version = local_protocol_version.min(version.version);
                if remote_version.replace(version).is_some() {
                    return Err(P2pError::DuplicateVersion);
                }
                if common_version >= ADDRESS_RELAY_VERSION {
                    channel
                        .write_app_message(NetworkMessage::WtxidRelay)
                        .await?;
                    channel
                        .write_app_message(NetworkMessage::SendAddrV2)
                        .await?;
                }
                channel.write_app_message(NetworkMessage::Verack).await?;
            }
            NetworkMessage::Verack => {
                if remote_version.is_none() {
                    return Err(P2pError::VerackBeforeVersion);
                }
                received_verack = true;
            }
            NetworkMessage::WtxidRelay
                if remote_version
                    .as_ref()
                    .is_some_and(|version| version.version >= ADDRESS_RELAY_VERSION) =>
            {
                channel.note_peer_wtxid_relay();
            }
            NetworkMessage::SendAddrV2
                if remote_version
                    .as_ref()
                    .is_some_and(|version| version.version >= ADDRESS_RELAY_VERSION) =>
            {
                channel.note_peer_addrv2();
            }
            NetworkMessage::Ping(nonce) => {
                channel
                    .write_app_message(NetworkMessage::Pong(nonce))
                    .await?;
            }
            _ => {}
        }

        if received_verack {
            if let Some(version) = remote_version {
                return Ok(version);
            }
        }
    }
    Err(P2pError::HandshakeIncomplete)
}

/// Performs the accepting side of the bounded `version`/`verack` handshake
/// over an established channel; see [`V1Transport::handshake_inbound`] for
/// the contract.
async fn negotiate_version_inbound<C: MessageChannel>(
    channel: &mut C,
    local: VersionMessage,
) -> Result<VersionMessage, P2pError> {
    validate_user_agent(&local.user_agent)?;
    let local_protocol_version = local.version;
    let local_nonce = local.nonce;
    let mut remote_version = None;
    let mut received_verack = false;
    for _ in 0..MAX_HANDSHAKE_MESSAGES {
        match channel.read_app_message().await? {
            NetworkMessage::Version(version) => {
                if version.version < MIN_PEER_PROTOCOL_VERSION {
                    return Err(P2pError::ObsoleteVersion {
                        actual: version.version,
                        minimum: MIN_PEER_PROTOCOL_VERSION,
                    });
                }
                validate_user_agent(&version.user_agent)?;
                if version.nonce == local_nonce {
                    return Err(P2pError::SelfConnection);
                }
                let common_version = local_protocol_version.min(version.version);
                if remote_version.replace(version).is_some() {
                    return Err(P2pError::DuplicateVersion);
                }
                channel
                    .write_app_message(NetworkMessage::Version(local.clone()))
                    .await?;
                if common_version >= ADDRESS_RELAY_VERSION {
                    channel
                        .write_app_message(NetworkMessage::WtxidRelay)
                        .await?;
                    channel
                        .write_app_message(NetworkMessage::SendAddrV2)
                        .await?;
                }
                channel.write_app_message(NetworkMessage::Verack).await?;
            }
            NetworkMessage::Verack => {
                if remote_version.is_none() {
                    return Err(P2pError::VerackBeforeVersion);
                }
                received_verack = true;
            }
            NetworkMessage::WtxidRelay
                if remote_version
                    .as_ref()
                    .is_some_and(|version| version.version >= ADDRESS_RELAY_VERSION) =>
            {
                channel.note_peer_wtxid_relay();
            }
            NetworkMessage::SendAddrV2
                if remote_version
                    .as_ref()
                    .is_some_and(|version| version.version >= ADDRESS_RELAY_VERSION) =>
            {
                channel.note_peer_addrv2();
            }
            NetworkMessage::Ping(nonce) => {
                channel
                    .write_app_message(NetworkMessage::Pong(nonce))
                    .await?;
            }
            _ => {}
        }
        if received_verack {
            if let Some(version) = remote_version {
                return Ok(version);
            }
        }
    }
    Err(P2pError::HandshakeIncomplete)
}

/// One established outbound peer transport: v1 plaintext framing or the
/// BIP324 v2 encrypted record layer, with the in-band feature announcements
/// recorded uniformly.
pub enum PeerTransport<S> {
    /// Plaintext v1 message framing.
    V1(V1Transport<S>),
    /// BIP324 v2 encrypted framing.
    V2 {
        /// The encrypted record layer.
        transport: Box<V2Transport<S>>,
        /// The peer announced BIP339 `wtxidrelay`.
        peer_wtxid_relay: bool,
        /// The peer announced BIP155 `sendaddrv2`.
        peer_addrv2: bool,
    },
}

impl<S> PeerTransport<S> {
    /// Wraps a completed v2 record layer with cleared negotiation flags.
    #[must_use]
    pub fn from_v2(transport: V2Transport<S>) -> Self {
        Self::V2 {
            transport: Box::new(transport),
            peer_wtxid_relay: false,
            peer_addrv2: false,
        }
    }

    /// Returns whether the peer negotiated BIP339 wtxid relay.
    #[must_use]
    pub const fn peer_wtxid_relay(&self) -> bool {
        match self {
            Self::V1(transport) => transport.peer_wtxid_relay,
            Self::V2 {
                peer_wtxid_relay, ..
            } => *peer_wtxid_relay,
        }
    }

    /// Returns whether the peer requested BIP155 address relay.
    #[must_use]
    pub const fn peer_addrv2(&self) -> bool {
        match self {
            Self::V1(transport) => transport.peer_addrv2,
            Self::V2 { peer_addrv2, .. } => *peer_addrv2,
        }
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> PeerTransport<S> {
    /// Receives one checksum- or AEAD-validated application message.
    ///
    /// # Errors
    ///
    /// Returns I/O, framing, or protocol-limit errors from either transport.
    pub async fn read_message(&mut self) -> Result<NetworkMessage, P2pError> {
        self.read_message_with_payload_len()
            .await
            .map(|(message, _)| message)
    }

    /// Receives one application message together with its payload length.
    ///
    /// # Errors
    ///
    /// Returns I/O, framing, or protocol-limit errors from either transport.
    pub async fn read_message_with_payload_len(
        &mut self,
    ) -> Result<(NetworkMessage, usize), P2pError> {
        match self {
            Self::V1(transport) => transport
                .read_message_with_payload_len()
                .await
                .map(|(message, payload_len)| (message.into_payload(), payload_len)),
            Self::V2 { transport, .. } => Ok(transport.read_message_with_payload_len().await?),
        }
    }

    /// Sends one application message over the negotiated framing.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the peer stream cannot accept the message.
    pub async fn write_message(&mut self, message: NetworkMessage) -> Result<(), P2pError> {
        match self {
            Self::V1(transport) => transport.write_message(message).await,
            Self::V2 { transport, .. } => Ok(transport.write_message(message).await?),
        }
    }

    /// Performs the outbound `version`/`verack` handshake over this
    /// transport; see [`V1Transport::handshake`] for the contract.
    ///
    /// # Errors
    ///
    /// Returns transport, ordering, or negotiation-budget errors.
    pub async fn handshake(&mut self, local: VersionMessage) -> Result<VersionMessage, P2pError> {
        negotiate_version_outbound(self, local).await
    }

    /// Performs the accepting-side `version`/`verack` handshake over this
    /// transport; see [`V1Transport::handshake_inbound`] for the contract.
    ///
    /// # Errors
    ///
    /// Returns transport, ordering, or negotiation-budget errors.
    pub async fn handshake_inbound(
        &mut self,
        local: VersionMessage,
    ) -> Result<VersionMessage, P2pError> {
        negotiate_version_inbound(self, local).await
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> InboundPeerSession<S> {
    /// Receives one checksum-validated, protocol-bounded application message.
    ///
    /// # Errors
    ///
    /// Returns framing, protocol-limit, or post-handshake ordering errors.
    pub async fn receive_message(&mut self) -> Result<NetworkMessage, P2pError> {
        let message = self.transport.read_message().await?.into_payload();
        validate_post_handshake_message(&message)?;
        if matches!(message, NetworkMessage::Version(_)) {
            return Err(P2pError::PostHandshakeVersion);
        }
        Ok(message)
    }

    /// Sends one Bitcoin v1 application message.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the complete frame cannot be written.
    pub async fn send_message(&mut self, message: NetworkMessage) -> Result<(), P2pError> {
        self.transport.write_message(message).await
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> PeerSession<S> {
    fn validate_outbound_transaction(transaction: &Transaction) -> Result<(), P2pError> {
        if transaction.is_coinbase() {
            return Err(P2pError::OutboundCoinbaseTransaction);
        }
        let weight = transaction.weight().to_wu();
        let limit = u64::from(bitcoin::policy::MAX_STANDARD_TX_WEIGHT);
        if weight > limit {
            return Err(P2pError::OutboundTransactionTooHeavy { weight, limit });
        }
        Ok(())
    }

    /// Queues one transaction received by another bounded transport for the
    /// existing full admission path.
    ///
    /// This is used by the optional inbound listener so consensus, script,
    /// package, replacement, orphan, and persistence checks remain centralized
    /// in the active-node loop.
    pub fn queue_pending_transaction(&mut self, transaction: Transaction) -> Result<(), P2pError> {
        Self::validate_outbound_transaction(&transaction)?;
        let payload_len = serialize(&transaction).len();
        self.retain_pending_transaction(transaction, payload_len);
        Ok(())
    }

    fn transaction_inventory(&self, transaction: &Transaction) -> Inventory {
        if self.wtxid_relay {
            Inventory::WTx(transaction.compute_wtxid())
        } else {
            Inventory::Transaction(transaction.compute_txid())
        }
    }

    fn rebuild_announced_transaction_index(&mut self) {
        self.announced_transaction_index.clear();
        for (position, (inventory, _, _)) in self.announced_transactions.iter().enumerate() {
            self.announced_transaction_index
                .insert(*inventory, position);
            if let Inventory::Transaction(txid) = inventory {
                self.announced_transaction_index
                    .insert(Inventory::WitnessTransaction(*txid), position);
            }
        }
    }

    fn transaction_matches_inventory(transaction: &Transaction, inventory: Inventory) -> bool {
        match inventory {
            Inventory::WTx(wtxid) => transaction.compute_wtxid() == wtxid,
            Inventory::Transaction(txid) | Inventory::WitnessTransaction(txid) => {
                transaction.compute_txid() == txid
            }
            _ => false,
        }
    }

    fn retain_announced_transaction(
        &mut self,
        inventory: Inventory,
        transaction: Transaction,
        payload_len: usize,
    ) {
        if let Some(position) = self.announced_transaction_index.get(&inventory).copied() {
            let (_, _, removed_len) = self
                .announced_transactions
                .remove(position)
                .expect("located announcement remains in the relay cache");
            self.announced_transaction_bytes = self
                .announced_transaction_bytes
                .checked_sub(removed_len)
                .expect("queued transaction charge matches announced byte total");
        }
        while self.announced_transactions.len() >= MAX_ANNOUNCED_TRANSACTIONS
            || self.announced_transaction_bytes.saturating_add(payload_len)
                > MAX_ANNOUNCED_TRANSACTION_BYTES
        {
            let Some((_, _, removed_len)) = self.announced_transactions.pop_front() else {
                break;
            };
            self.announced_transaction_bytes = self
                .announced_transaction_bytes
                .checked_sub(removed_len)
                .expect("queued transaction charge matches announced byte total");
        }
        self.announced_transactions
            .push_back((inventory, transaction, payload_len));
        self.announced_transaction_bytes = self
            .announced_transaction_bytes
            .checked_add(payload_len)
            .expect("bounded announced transaction payload total fits usize");
        self.rebuild_announced_transaction_index();
    }

    async fn serve_mempool_request(&mut self) -> Result<(), P2pError> {
        if self.remote_version.version < MEMPOOL_VERSION {
            return Ok(());
        }
        let Some(source) = self.mempool_relay_source.clone() else {
            return Ok(());
        };
        let mut seen = HashSet::new();
        let mut retained_bytes = 0usize;
        let mut selected = Vec::new();
        for relay in source.snapshot() {
            if selected.len() == MAX_ANNOUNCED_TRANSACTIONS {
                break;
            }
            let transaction = relay.transaction;
            if Self::validate_outbound_transaction(&transaction).is_err() {
                continue;
            }
            let inventory = self.transaction_inventory(&transaction);
            if !seen.insert(inventory) {
                continue;
            }
            let vbytes = relay.policy_vsize.max(transaction.vsize());
            if relay
                .fee_sats
                .is_some_and(|fee_sats| fee_sats < fee_for_filter(self.fee_filter_sat_kvb, vbytes))
            {
                continue;
            }
            let payload_len = serialize(&transaction).len();
            let Some(next_bytes) = retained_bytes.checked_add(payload_len) else {
                break;
            };
            if next_bytes > MAX_ANNOUNCED_TRANSACTION_BYTES {
                break;
            }
            retained_bytes = next_bytes;
            selected.push((inventory, transaction, payload_len));
        }
        if selected.is_empty() {
            return Ok(());
        }
        let mut inventory = Vec::with_capacity(selected.len());
        for (entry, transaction, payload_len) in selected {
            self.retain_announced_transaction(entry, transaction, payload_len);
            inventory.push(entry);
        }
        self.transport
            .write_message(NetworkMessage::Inv(inventory))
            .await
    }

    fn retain_transaction_inventory(&mut self, entries: Vec<Inventory>) {
        for inventory in entries {
            let supported = matches!(inventory, Inventory::Transaction(_))
                || self.wtxid_relay && matches!(inventory, Inventory::WTx(_));
            if !supported || self.pending_transaction_inventory.contains(&inventory) {
                continue;
            }
            if self.pending_transaction_inventory.len() >= MAX_PENDING_TRANSACTION_INVENTORY {
                let _ = self.pending_transaction_inventory.pop_front();
            }
            self.pending_transaction_inventory.push_back(inventory);
        }
    }

    fn retain_pending_message(
        &mut self,
        message: NetworkMessage,
        payload_len: usize,
    ) -> Result<(), P2pError> {
        let pending = self.pending_message_bytes.checked_add(payload_len).ok_or(
            P2pError::PendingMessagesTooLarge {
                bytes: usize::MAX,
                limit: MAX_PENDING_MESSAGE_BYTES,
            },
        )?;
        if pending > MAX_PENDING_MESSAGE_BYTES {
            return Err(P2pError::PendingMessagesTooLarge {
                bytes: pending,
                limit: MAX_PENDING_MESSAGE_BYTES,
            });
        }
        self.pending_messages.push_back((message, payload_len));
        self.pending_message_bytes = pending;
        Ok(())
    }

    async fn serve_transaction_requests(
        &mut self,
        requests: Vec<Inventory>,
    ) -> Result<(), P2pError> {
        let mut served = HashSet::new();
        let mut transactions = Vec::new();
        let mut not_found = Vec::new();
        for request in requests {
            if !served.insert(request) {
                continue;
            }
            let transaction = self
                .announced_transaction_index
                .get(&request)
                .and_then(|position| self.announced_transactions.get(*position))
                .map(|(_, transaction, _)| transaction.clone());
            if let Some(transaction) = transaction {
                transactions.push(transaction);
            } else if request != Inventory::Error {
                not_found.push(request);
            }
        }
        for transaction in transactions {
            self.transport
                .write_message(NetworkMessage::Tx(transaction))
                .await?;
        }
        if !not_found.is_empty() {
            self.transport
                .write_message(NetworkMessage::NotFound(not_found))
                .await?;
        }
        Ok(())
    }

    fn retain_pending_transaction(&mut self, transaction: Transaction, payload_len: usize) {
        if payload_len > MAX_PENDING_TRANSACTION_BYTES {
            return;
        }
        while self.pending_transactions.len() >= MAX_PENDING_TRANSACTIONS
            || self.pending_transaction_bytes.saturating_add(payload_len)
                > MAX_PENDING_TRANSACTION_BYTES
        {
            let Some((_, removed_len)) = self.pending_transactions.pop_front() else {
                break;
            };
            self.pending_transaction_bytes = self
                .pending_transaction_bytes
                .checked_sub(removed_len)
                .expect("queued transaction charge matches pending byte total");
        }
        self.pending_transactions
            .push_back((transaction, payload_len));
        self.pending_transaction_bytes = self
            .pending_transaction_bytes
            .checked_add(payload_len)
            .expect("bounded transaction payload total fits usize");
    }

    async fn read_wire_response_message(
        &mut self,
    ) -> Result<Option<(NetworkMessage, usize)>, P2pError> {
        let (message, payload_len) = self.transport.read_message_with_payload_len().await?;
        validate_post_handshake_message(&message)?;
        if matches!(
            &message,
            NetworkMessage::SendCmpct(SendCmpct {
                version: COMPACT_BLOCK_VERSION,
                ..
            })
        ) {
            self.compact_block_version = Some(COMPACT_BLOCK_VERSION);
        }
        match message {
            NetworkMessage::FeeFilter(rate)
                if self.remote_version.version >= FEEFILTER_VERSION
                    && (0..=MAX_MONEY_SATS).contains(&rate) =>
            {
                self.fee_filter_sat_kvb =
                    u64::try_from(rate).expect("non-negative fee filter fits u64");
                Ok(None)
            }
            NetworkMessage::FeeFilter(_) => Ok(None),
            NetworkMessage::Ping(nonce) => {
                self.transport
                    .write_message(NetworkMessage::Pong(nonce))
                    .await?;
                Ok(None)
            }
            NetworkMessage::MemPool => {
                self.serve_mempool_request().await?;
                Ok(None)
            }
            NetworkMessage::GetData(requests) => {
                self.serve_transaction_requests(requests).await?;
                Ok(None)
            }
            NetworkMessage::Inv(entries) => {
                self.retain_transaction_inventory(entries);
                Ok(None)
            }
            NetworkMessage::Version(_) => Err(P2pError::PostHandshakeVersion),
            message => Ok(Some((message, payload_len))),
        }
    }

    async fn read_bounded_response_message_with_payload_len(
        &mut self,
    ) -> Result<Option<(NetworkMessage, usize)>, P2pError> {
        if let Some((message, payload_len)) = self.pending_messages.pop_front() {
            self.pending_message_bytes = self
                .pending_message_bytes
                .checked_sub(payload_len)
                .expect("queued payload charge matches pending byte total");
            return Ok(Some((message, payload_len)));
        }
        self.read_wire_response_message().await
    }

    async fn read_bounded_response_message(&mut self) -> Result<Option<NetworkMessage>, P2pError> {
        self.read_bounded_response_message_with_payload_len()
            .await
            .map(|message| message.map(|(message, _)| message))
    }

    /// Sends an application-level keepalive and waits for its matching pong.
    ///
    /// Stale pongs and unrelated messages consume the same fixed response
    /// budget used by header and block requests. Non-pong application messages
    /// are retained in wire order for the next response consumer. Concurrent
    /// inbound pings are answered without resetting that budget.
    pub async fn ping(&mut self, nonce: u64) -> Result<(), P2pError> {
        self.transport
            .write_message(NetworkMessage::Ping(nonce))
            .await?;
        for _ in 0..MAX_RESPONSE_MESSAGES {
            match self.read_wire_response_message().await? {
                Some((NetworkMessage::Pong(received), _)) if received == nonce => return Ok(()),
                Some((NetworkMessage::Pong(_), _)) | None => {}
                Some((message, payload_len)) => {
                    self.retain_pending_message(message, payload_len)?;
                }
            }
        }
        Err(P2pError::PongResponseIncomplete)
    }

    /// Requests header announcements instead of unsolicited block inventory.
    ///
    /// The node still validates and explicitly downloads every announced
    /// header/block; this preference only selects the lower-overhead
    /// headers-first announcement mode defined by BIP130.
    pub async fn prefer_headers_announcements(&mut self) -> Result<(), P2pError> {
        if self.remote_version.version < SENDHEADERS_VERSION {
            return Ok(());
        }
        self.transport
            .write_message(NetworkMessage::SendHeaders)
            .await
    }

    /// Announces support for witness-aware BIP152 decoding without requesting
    /// unsolicited high-bandwidth compact-block announcements.
    pub async fn negotiate_compact_block_relay(&mut self) -> Result<(), P2pError> {
        if self.remote_version.version < SENDCMPCT_VERSION {
            return Ok(());
        }
        self.transport
            .write_message(NetworkMessage::SendCmpct(SendCmpct {
                send_compact: false,
                version: COMPACT_BLOCK_VERSION,
            }))
            .await
    }

    /// Sends one standard-weight non-coinbase transaction to the connected peer.
    ///
    /// A successful write only proves delivery to this peer's socket. It does
    /// not imply mempool acceptance or wider network propagation.
    pub async fn broadcast_transaction(
        &mut self,
        transaction: &Transaction,
    ) -> Result<(), P2pError> {
        Self::validate_outbound_transaction(transaction)?;
        self.transport
            .write_message(NetworkMessage::Tx(transaction.clone()))
            .await
    }

    /// Announces one transaction and services a peer's optional `getdata` request.
    ///
    /// The announcement uses BIP339 wtxid inventory when both peers negotiated it,
    /// otherwise it uses legacy txid inventory while accepting a witness-aware
    /// `getdata` request. A bounded ping completes the exchange without treating a
    /// peer that already has the transaction as a failure. Repeated announcements
    /// of the same retained transaction are suppressed.
    pub async fn relay_transaction(
        &mut self,
        relay: &TransactionRelay,
        ping_nonce: u64,
    ) -> Result<(), P2pError> {
        let transaction = &relay.transaction;
        Self::validate_outbound_transaction(transaction)?;
        let inventory = self.transaction_inventory(transaction);
        let vbytes = relay.policy_vsize.max(transaction.vsize());
        let below_fee_filter = relay
            .fee_sats
            .is_some_and(|fee_sats| fee_sats < fee_for_filter(self.fee_filter_sat_kvb, vbytes));
        if !below_fee_filter && !self.announced_transaction_index.contains_key(&inventory) {
            let payload_len = serialize(transaction).len();
            self.retain_announced_transaction(inventory, transaction.clone(), payload_len);
            self.transport
                .write_message(NetworkMessage::Inv(vec![inventory]))
                .await?;
        }
        self.ping(ping_nonce).await
    }

    /// Requests and retains one bounded batch of announced transactions.
    ///
    /// Every requested entry must be unique transaction inventory. Matching
    /// `tx` responses enter the ordinary pending-transaction FIFO for later
    /// consensus and policy admission. `notfound` resolves missing entries;
    /// crossed application messages are retained in wire order. The total
    /// response budget permits one frame per requested transaction plus the
    /// ordinary unrelated-frame allowance.
    pub async fn request_announced_transactions(
        &mut self,
        inventory: &[Inventory],
    ) -> Result<usize, P2pError> {
        self.request_announced_transactions_detailed(inventory)
            .await
            .map(|outcome| outcome.received_transactions)
    }

    /// Requests transactions and reports the exact `tx`/`notfound` resolution.
    pub async fn request_announced_transactions_detailed(
        &mut self,
        inventory: &[Inventory],
    ) -> Result<TransactionRequestOutcome, P2pError> {
        if inventory.len() > MAX_PENDING_TRANSACTION_INVENTORY {
            return Err(P2pError::TooManyTransactionRequests {
                count: inventory.len(),
            });
        }
        let mut outstanding = HashSet::with_capacity(inventory.len());
        for entry in inventory {
            if !matches!(
                entry,
                Inventory::Transaction(_) | Inventory::WitnessTransaction(_) | Inventory::WTx(_)
            ) {
                return Err(P2pError::InvalidTransactionRequestInventory(*entry));
            }
            if !outstanding.insert(*entry) {
                return Err(P2pError::DuplicateTransactionRequest(*entry));
            }
        }
        if outstanding.is_empty() {
            return Ok(TransactionRequestOutcome {
                received_transactions: 0,
                received: Vec::new(),
                not_found: Vec::new(),
            });
        }
        self.transport
            .write_message(NetworkMessage::GetData(inventory.to_vec()))
            .await?;

        let mut received = 0_usize;
        let mut received_inventory = Vec::new();
        let mut not_found = Vec::new();
        let mut transaction_bytes = 0_usize;
        let response_budget = inventory.len().saturating_add(MAX_RESPONSE_MESSAGES);
        for _ in 0..response_budget {
            match self.read_wire_response_message().await? {
                Some((NetworkMessage::Tx(transaction), payload_len)) => {
                    transaction_bytes = transaction_bytes.checked_add(payload_len).ok_or(
                        P2pError::TransactionResponsesTooLarge {
                            bytes: usize::MAX,
                            limit: MAX_PENDING_TRANSACTION_BYTES,
                        },
                    )?;
                    if transaction_bytes > MAX_PENDING_TRANSACTION_BYTES {
                        return Err(P2pError::TransactionResponsesTooLarge {
                            bytes: transaction_bytes,
                            limit: MAX_PENDING_TRANSACTION_BYTES,
                        });
                    }
                    let matching = inventory
                        .iter()
                        .copied()
                        .filter(|entry| {
                            outstanding.contains(entry)
                                && Self::transaction_matches_inventory(&transaction, *entry)
                        })
                        .collect::<Vec<_>>();
                    if !matching.is_empty() {
                        received = received.saturating_add(1);
                        for entry in matching {
                            outstanding.remove(&entry);
                            received_inventory.push(entry);
                        }
                    }
                    self.retain_pending_transaction(transaction, payload_len);
                }
                Some((NetworkMessage::NotFound(entries), _)) => {
                    for entry in entries {
                        if outstanding.remove(&entry) {
                            not_found.push(entry);
                        }
                    }
                }
                Some((message, payload_len)) => {
                    self.retain_pending_message(message, payload_len)?;
                }
                None => {}
            }
            if outstanding.is_empty() {
                return Ok(TransactionRequestOutcome {
                    received_transactions: received,
                    received: received_inventory,
                    not_found,
                });
            }
        }
        Err(P2pError::TransactionResponseIncomplete {
            remaining: outstanding.len(),
        })
    }

    /// Reads the next application message, answering P2P keepalive pings.
    ///
    /// Non-keepalive messages are returned in wire order. A caller that needs
    /// a specific response should use the corresponding request/response
    /// method so messages unrelated to its request are handled deliberately.
    pub async fn read_message(&mut self) -> Result<NetworkMessage, P2pError> {
        loop {
            if let Some(message) = self.read_bounded_response_message().await? {
                return Ok(message);
            }
        }
    }

    /// Sends a standard `getheaders` request using a newest-to-oldest locator.
    ///
    /// A zero `stop_hash` requests the protocol maximum of 2,000 headers.
    /// Callers must read the subsequent `headers` response from the session's
    /// transport and validate every returned header before issuing another
    /// request.
    pub async fn request_headers(
        &mut self,
        locator_hashes: Vec<BlockHash>,
        stop_hash: BlockHash,
    ) -> Result<(), P2pError> {
        if locator_hashes.len() > MAX_LOCATOR_HASHES {
            return Err(P2pError::TooManyLocatorHashes {
                count: locator_hashes.len(),
            });
        }
        // The reply covers every announcement that came before the request. If
        // one were read in its place, each later round would lag behind.
        self.pending_messages.retain(|(message, payload_len)| {
            let announcement = matches!(message, NetworkMessage::Headers(_));
            if announcement {
                self.pending_message_bytes -= payload_len;
            }
            !announcement
        });
        let request = GetHeadersMessage {
            version: PROTOCOL_VERSION,
            locator_hashes,
            stop_hash,
        };
        self.transport
            .write_message(NetworkMessage::GetHeaders(request))
            .await
    }

    /// Requests a one-shot address sample from the connected peer.
    pub async fn request_addresses(&mut self) -> Result<(), P2pError> {
        self.transport.write_message(NetworkMessage::GetAddr).await
    }

    /// Announces one explicitly configured reachable local address.
    ///
    /// Callers must validate routability for the selected network and must not
    /// infer this value from a wildcard or ephemeral bind socket.
    pub async fn advertise_address(
        &mut self,
        address: SocketAddr,
        services: ServiceFlags,
        last_seen: u32,
    ) -> Result<(), P2pError> {
        if address.port() == 0 {
            return Ok(());
        }
        if self.transport.peer_addrv2() {
            return self
                .transport
                .write_message(NetworkMessage::AddrV2(vec![AddrV2Message {
                    time: last_seen,
                    services,
                    addr: addrv2_for_ip(address.ip()),
                    port: address.port(),
                }]))
                .await;
        }
        // A CJDNS address has no legacy `addr` encoding, so a peer that did
        // not negotiate BIP155 receives nothing rather than a misclassified
        // IPv6 entry.
        if is_cjdns_address(address.ip()) {
            return Ok(());
        }
        self.transport
            .write_message(NetworkMessage::Addr(vec![(
                last_seen,
                Address::new(&address, services),
            )]))
            .await
    }

    /// Announces one reachable v3 onion service to the peer.
    ///
    /// An onion address has no legacy `addr` encoding, so a peer that did
    /// not negotiate BIP155 receives nothing rather than a lossy
    /// substitute. Callers must only advertise a service they actually
    /// publish, because a peer will retain and gossip it.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the peer stream cannot accept the message.
    pub async fn advertise_onion_address(
        &mut self,
        onion: &OnionAddress,
        services: ServiceFlags,
        last_seen: u32,
    ) -> Result<(), P2pError> {
        if !self.transport.peer_addrv2() {
            return Ok(());
        }
        self.transport
            .write_message(NetworkMessage::AddrV2(vec![AddrV2Message {
                time: last_seen,
                services,
                addr: AddrV2::TorV3(onion.public_key()),
                port: onion.port(),
            }]))
            .await
    }

    /// Announces one reachable I2P destination to the peer.
    ///
    /// I2P has no `addr` encoding and no port, so a peer that did not
    /// negotiate BIP155 receives nothing and the announced port is zero.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the peer stream cannot accept the message.
    pub async fn advertise_i2p_address(
        &mut self,
        i2p: &crate::i2p_sam::I2pAddress,
        services: ServiceFlags,
        last_seen: u32,
    ) -> Result<(), P2pError> {
        if !self.transport.peer_addrv2() {
            return Ok(());
        }
        self.transport
            .write_message(NetworkMessage::AddrV2(vec![AddrV2Message {
                time: last_seen,
                services,
                addr: AddrV2::I2p(i2p.destination_hash()),
                port: 0,
            }]))
            .await
    }

    /// Receives one bounded legacy `addr` or BIP155 `addrv2` response.
    ///
    /// Unsupported address families and zero ports are ignored. Repeated IPv4
    /// or IPv6 socket addresses are returned once in their original order.
    pub async fn receive_addresses(&mut self) -> Result<Vec<PeerAddress>, P2pError> {
        for _ in 0..MAX_RESPONSE_MESSAGES {
            match self.read_bounded_response_message().await? {
                Some(NetworkMessage::Tx(transaction)) => {
                    let payload_len = serialize(&transaction).len();
                    self.retain_pending_transaction(transaction, payload_len);
                }
                Some(NetworkMessage::Addr(addresses)) => {
                    if addresses.len() > MAX_ADDRESSES_PER_MESSAGE {
                        return Err(P2pError::TooManyAddresses {
                            count: addresses.len(),
                        });
                    }
                    return Ok(deduplicate_addresses(addresses.into_iter().filter_map(
                        |(last_seen, address)| {
                            let socket = address.socket_addr().ok()?;
                            // The legacy encoding has no CJDNS network ID,
                            // so an `fc00::/8` entry here is a plain-IPv6
                            // misclassification and is dropped; the overlay
                            // is learned through `addrv2` only.
                            (socket.port() != 0 && !is_cjdns_address(socket.ip())).then_some(
                                PeerAddress {
                                    socket,
                                    services: address.services,
                                    last_seen,
                                },
                            )
                        },
                    )));
                }
                Some(NetworkMessage::AddrV2(addresses)) => {
                    if addresses.len() > MAX_ADDRESSES_PER_MESSAGE {
                        return Err(P2pError::TooManyAddresses {
                            count: addresses.len(),
                        });
                    }
                    let mut onions = Vec::new();
                    let mut i2p = Vec::new();
                    let routable = addresses
                        .into_iter()
                        .filter_map(|address: AddrV2Message| {
                            if let AddrV2::TorV3(public_key) = address.addr {
                                if address.port != 0 {
                                    onions.push(OnionPeerAddress {
                                        onion: OnionAddress::from_public_key(
                                            public_key,
                                            address.port,
                                        ),
                                        services: address.services,
                                        last_seen: address.time,
                                    });
                                }
                                return None;
                            }
                            if let AddrV2::I2p(destination) = address.addr {
                                // I2P peers carry no port; the destination
                                // alone identifies them.
                                i2p.push(I2pPeerAddress {
                                    i2p: crate::i2p_sam::I2pAddress::from_destination_hash(
                                        destination,
                                    ),
                                    services: address.services,
                                    last_seen: address.time,
                                });
                                return None;
                            }
                            if let AddrV2::Cjdns(overlay) = address.addr {
                                // A CJDNS entry outside `fc00::/8` is
                                // malformed and dropped: accepting it as
                                // IPv6 would launder an unroutable address
                                // into the routable pool. Whether this node
                                // can actually dial the overlay is the peer
                                // store's policy decision, not this parser's.
                                let socket = SocketAddr::new(IpAddr::V6(overlay), address.port);
                                return (address.port != 0 && is_cjdns_address(socket.ip()))
                                    .then_some(PeerAddress {
                                        socket,
                                        services: address.services,
                                        last_seen: address.time,
                                    });
                            }
                            let socket = address.socket_addr().ok()?;
                            (socket.port() != 0).then_some(PeerAddress {
                                socket,
                                services: address.services,
                                last_seen: address.time,
                            })
                        })
                        .collect::<Vec<_>>();
                    onions.sort_by(|left, right| left.onion.cmp(&right.onion));
                    onions.dedup_by(|left, right| left.onion == right.onion);
                    self.onion_addresses = onions;
                    i2p.sort_by(|left, right| left.i2p.cmp(&right.i2p));
                    i2p.dedup_by(|left, right| left.i2p == right.i2p);
                    self.i2p_addresses = i2p;
                    return Ok(deduplicate_addresses(routable.into_iter()));
                }
                _ => {}
            }
        }
        Err(P2pError::AddressResponseIncomplete)
    }

    /// Waits for a `headers` response, transparently answering keepalives.
    ///
    /// Peers commonly announce capabilities immediately after `verack`; those
    /// messages are safely skipped here because this method is used only by
    /// the sequential headers-first synchronizer. The result still requires
    /// contextual consensus validation before storage.
    pub async fn receive_headers(&mut self) -> Result<Vec<bitcoin::block::Header>, P2pError> {
        for _ in 0..MAX_RESPONSE_MESSAGES {
            match self.read_bounded_response_message().await? {
                Some(NetworkMessage::Tx(transaction)) => {
                    let payload_len = serialize(&transaction).len();
                    self.retain_pending_transaction(transaction, payload_len);
                }
                Some(NetworkMessage::Headers(headers)) => {
                    if headers.len() > MAX_HEADERS_PER_RESPONSE {
                        return Err(P2pError::TooManyHeaders {
                            count: headers.len(),
                        });
                    }
                    return Ok(headers);
                }
                _ => {}
            }
        }
        Err(P2pError::HeadersResponseIncomplete)
    }

    /// Requests witness-serialized blocks through standard `getdata` entries.
    pub async fn request_witness_blocks(&mut self, hashes: &[BlockHash]) -> Result<(), P2pError> {
        validate_block_request(hashes)?;
        self.requested_compact_blocks = false;
        let inventory = hashes
            .iter()
            .copied()
            .map(Inventory::WitnessBlock)
            .collect();
        self.transport
            .write_message(NetworkMessage::GetData(inventory))
            .await
    }

    /// Requests compact blocks after two-way BIP152 version-2 negotiation,
    /// falling back to full witness-block inventory for other peers.
    pub async fn request_blocks(&mut self, hashes: &[BlockHash]) -> Result<(), P2pError> {
        validate_block_request(hashes)?;
        let compact = self.compact_block_version == Some(COMPACT_BLOCK_VERSION);
        self.requested_compact_blocks = compact;
        let inventory = hashes
            .iter()
            .copied()
            .map(|hash| {
                if compact {
                    Inventory::CompactBlock(hash)
                } else {
                    Inventory::WitnessBlock(hash)
                }
            })
            .collect();
        self.transport
            .write_message(NetworkMessage::GetData(inventory))
            .await
    }

    /// Waits for a particular block requested with [`Self::request_witness_blocks`].
    ///
    /// The returned block has only passed wire checksum validation. Its header,
    /// merkle root, witness commitment, and every transaction still require
    /// contextual chainstate validation before it can be committed.
    pub async fn receive_requested_block(
        &mut self,
        expected: BlockHash,
    ) -> Result<bitcoin::Block, P2pError> {
        self.receive_requested_blocks(&[expected])
            .await?
            .pop()
            .ok_or(P2pError::BlockResponseIncomplete {
                requested: expected,
            })
    }

    /// Receives a bounded block batch and restores the caller's requested order.
    ///
    /// Peers may respond out of order, but may not inject or duplicate block
    /// payloads. The returned vector aligns exactly with `expected`.
    pub async fn receive_requested_blocks(
        &mut self,
        expected: &[BlockHash],
    ) -> Result<Vec<bitcoin::Block>, P2pError> {
        self.receive_requested_blocks_with_candidates(expected, &[])
            .await
    }

    /// Receives full or compact blocks, using witness transactions already
    /// known to the caller before requesting only the missing BIP152 indexes.
    #[allow(clippy::too_many_lines)]
    pub async fn receive_requested_blocks_with_candidates(
        &mut self,
        expected: &[BlockHash],
        candidates: &[Transaction],
    ) -> Result<Vec<bitcoin::Block>, P2pError> {
        validate_block_request(expected)?;
        let mut blocks = (0..expected.len()).map(|_| None).collect::<Vec<_>>();
        self.receive_block_responses_into_with_candidates(
            expected,
            candidates,
            MAX_RESPONSE_MESSAGES,
            &mut blocks,
        )
        .await?;
        Ok(blocks
            .into_iter()
            .map(|block| block.expect("every requested position was filled"))
            .collect())
    }

    /// Receives the aggregate response to several already-sent, individually
    /// bounded block requests.
    pub async fn receive_pipelined_blocks_with_candidates(
        &mut self,
        expected: &[BlockHash],
        candidates: &[Transaction],
    ) -> Result<Vec<bitcoin::Block>, P2pError> {
        let mut blocks = (0..expected.len()).map(|_| None).collect::<Vec<_>>();
        self.receive_pipelined_blocks_into_with_candidates(expected, candidates, &mut blocks)
            .await?;
        Ok(blocks
            .into_iter()
            .map(|block| block.expect("every requested position was filled"))
            .collect())
    }

    /// Receives a pipelined block batch into caller-owned progress slots.
    ///
    /// Each completed, checksum-verified response is placed in its requested
    /// position immediately. This lets a caller retain already received blocks
    /// if it abandons a slow peer by cancelling the future; the peer session
    /// itself must not be reused after such cancellation.
    pub async fn receive_pipelined_blocks_into_with_candidates(
        &mut self,
        expected: &[BlockHash],
        candidates: &[Transaction],
        blocks: &mut [Option<bitcoin::Block>],
    ) -> Result<(), P2pError> {
        if expected.len() > MAX_PIPELINED_BLOCKS_IN_FLIGHT {
            return Err(P2pError::TooManyPipelinedBlockRequests {
                count: expected.len(),
            });
        }
        if blocks.len() != expected.len() {
            return Err(P2pError::BlockResponseBufferLength {
                expected: expected.len(),
                actual: blocks.len(),
            });
        }
        debug_assert!(blocks.iter().all(Option::is_none));
        validate_unique_block_request(expected)?;
        let response_budget = expected
            .len()
            .saturating_mul(2)
            .saturating_add(MAX_RESPONSE_MESSAGES);
        self.receive_block_responses_into_with_candidates(
            expected,
            candidates,
            response_budget,
            blocks,
        )
        .await
    }

    #[allow(clippy::too_many_lines)]
    async fn receive_block_responses_into_with_candidates(
        &mut self,
        expected: &[BlockHash],
        candidates: &[Transaction],
        response_budget: usize,
        blocks: &mut [Option<bitcoin::Block>],
    ) -> Result<(), P2pError> {
        if expected.is_empty() {
            return Ok(());
        }
        let mut positions = HashMap::with_capacity(expected.len());
        for (position, hash) in expected.iter().copied().enumerate() {
            if positions.insert(hash, position).is_some() {
                return Err(P2pError::DuplicateBlockRequest(hash));
            }
        }
        let mut compact_blocks = HashMap::<BlockHash, CompactBlockReconstruction>::new();
        let mut full_block_fallbacks = HashSet::<BlockHash>::new();
        let response_started = Instant::now();
        let mut payload_bytes = 0_u64;
        for _ in 0..response_budget {
            match self
                .read_bounded_response_message_with_payload_len()
                .await?
            {
                Some((NetworkMessage::Block(block), payload_len)) => {
                    let actual = block.block_hash();
                    let Some(position) = positions.remove(&actual) else {
                        return Err(P2pError::UnsolicitedBlock(actual));
                    };
                    payload_bytes = payload_bytes.saturating_add(
                        u64::try_from(payload_len).expect("payload length fits u64"),
                    );
                    compact_blocks.remove(&actual);
                    full_block_fallbacks.remove(&actual);
                    blocks[position] = Some(block);
                }
                Some((NetworkMessage::CmpctBlock(message), payload_len)) => {
                    let actual = message.compact_block.header.block_hash();
                    if !self.requested_compact_blocks
                        || !positions.contains_key(&actual)
                        || compact_blocks.contains_key(&actual)
                        || full_block_fallbacks.contains(&actual)
                    {
                        return Err(P2pError::UnsolicitedBlock(actual));
                    }
                    payload_bytes = payload_bytes.saturating_add(
                        u64::try_from(payload_len).expect("payload length fits u64"),
                    );
                    let reconstruction =
                        CompactBlockReconstruction::new(message.compact_block, candidates)?;
                    if let Some(request) = reconstruction.missing_request() {
                        self.transport
                            .write_message(NetworkMessage::GetBlockTxn(request))
                            .await?;
                        compact_blocks.insert(actual, reconstruction);
                    } else {
                        match reconstruction.complete(None)? {
                            CompactBlockCompletion::Complete(block) => {
                                let position = positions
                                    .remove(&actual)
                                    .expect("requested compact block position exists");
                                blocks[position] = Some(block);
                            }
                            CompactBlockCompletion::MerkleMismatch => {
                                self.request_full_block_fallback(actual, &mut full_block_fallbacks)
                                    .await?;
                            }
                        }
                    }
                }
                Some((NetworkMessage::BlockTxn(message), payload_len)) => {
                    let actual = message.transactions.block_hash;
                    let reconstruction = compact_blocks
                        .remove(&actual)
                        .ok_or(P2pError::UnexpectedBlockTransactions(actual))?;
                    payload_bytes = payload_bytes.saturating_add(
                        u64::try_from(payload_len).expect("payload length fits u64"),
                    );
                    match reconstruction.complete(Some(message.transactions))? {
                        CompactBlockCompletion::Complete(block) => {
                            let position = positions
                                .remove(&actual)
                                .expect("compact reconstruction remains requested");
                            blocks[position] = Some(block);
                        }
                        CompactBlockCompletion::MerkleMismatch => {
                            self.request_full_block_fallback(actual, &mut full_block_fallbacks)
                                .await?;
                        }
                    }
                }
                Some((NetworkMessage::NotFound(inventory), _)) => {
                    if let Some(hash) = inventory.iter().find_map(|entry| match entry {
                        Inventory::Block(hash)
                        | Inventory::CompactBlock(hash)
                        | Inventory::WitnessBlock(hash)
                            if positions.contains_key(hash) =>
                        {
                            Some(*hash)
                        }
                        _ => None,
                    }) {
                        return Err(P2pError::BlockNotFound(hash));
                    }
                }
                Some((NetworkMessage::Tx(transaction), payload_len)) => {
                    self.retain_pending_transaction(transaction, payload_len);
                }
                _ => {}
            }
            if positions.is_empty() {
                self.block_transfer_stats.payload_bytes = self
                    .block_transfer_stats
                    .payload_bytes
                    .saturating_add(payload_bytes);
                self.block_transfer_stats.response_time = self
                    .block_transfer_stats
                    .response_time
                    .saturating_add(response_started.elapsed());
                return Ok(());
            }
        }
        Err(P2pError::BlockResponseIncomplete {
            requested: *positions
                .keys()
                .next()
                .expect("non-empty batch remains incomplete"),
        })
    }

    async fn request_full_block_fallback(
        &mut self,
        hash: BlockHash,
        fallbacks: &mut HashSet<BlockHash>,
    ) -> Result<(), P2pError> {
        if !fallbacks.insert(hash) {
            return Err(P2pError::UnsolicitedBlock(hash));
        }
        self.transport
            .write_message(NetworkMessage::GetData(vec![Inventory::WitnessBlock(hash)]))
            .await
    }
}

/// Enforces per-command vector bounds after a v1 handshake.
///
/// This check applies before routing any application message, including
/// unrelated frames received while waiting for a header, block, address, or
/// pong response.
pub fn validate_post_handshake_message(message: &NetworkMessage) -> Result<(), P2pError> {
    match message {
        NetworkMessage::Inv(entries) => validate_inventory_len("inv", entries.len()),
        NetworkMessage::GetData(entries) => validate_inventory_len("getdata", entries.len()),
        NetworkMessage::NotFound(entries) => validate_inventory_len("notfound", entries.len()),
        NetworkMessage::GetBlocks(request) if request.locator_hashes.len() > MAX_LOCATOR_HASHES => {
            Err(P2pError::TooManyRemoteLocatorHashes {
                command: "getblocks",
                count: request.locator_hashes.len(),
            })
        }
        NetworkMessage::GetHeaders(request)
            if request.locator_hashes.len() > MAX_LOCATOR_HASHES =>
        {
            Err(P2pError::TooManyRemoteLocatorHashes {
                command: "getheaders",
                count: request.locator_hashes.len(),
            })
        }
        NetworkMessage::Headers(headers) if headers.len() > MAX_HEADERS_PER_RESPONSE => {
            Err(P2pError::TooManyHeaders {
                count: headers.len(),
            })
        }
        NetworkMessage::Addr(addresses) if addresses.len() > MAX_ADDRESSES_PER_MESSAGE => {
            Err(P2pError::TooManyAddresses {
                count: addresses.len(),
            })
        }
        NetworkMessage::AddrV2(addresses) if addresses.len() > MAX_ADDRESSES_PER_MESSAGE => {
            Err(P2pError::TooManyAddresses {
                count: addresses.len(),
            })
        }
        NetworkMessage::CmpctBlock(block) => validate_compact_block_len(
            "cmpctblock",
            block.compact_block.short_ids.len(),
            block.compact_block.prefilled_txs.len(),
        ),
        NetworkMessage::GetBlockTxn(request) => {
            validate_compact_block_len("getblocktxn", request.txs_request.indexes.len(), 0)
        }
        NetworkMessage::BlockTxn(response) => {
            validate_compact_block_len("blocktxn", response.transactions.transactions.len(), 0)
        }
        _ => Ok(()),
    }
}

fn validate_compact_block_len(
    command: &'static str,
    primary: usize,
    secondary: usize,
) -> Result<(), P2pError> {
    let count = primary.saturating_add(secondary);
    if count > MAX_COMPACT_BLOCK_TRANSACTIONS {
        return Err(P2pError::TooManyCompactBlockTransactions { command, count });
    }
    Ok(())
}

fn fee_for_filter(rate_sat_kvb: u64, vbytes: usize) -> u64 {
    let fee = u64::try_from(
        u128::from(rate_sat_kvb).saturating_mul(u128::try_from(vbytes).unwrap_or(u128::MAX))
            / 1_000,
    )
    .unwrap_or(u64::MAX);
    if fee == 0 && rate_sat_kvb > 0 { 1 } else { fee }
}

fn validate_inventory_len(command: &'static str, count: usize) -> Result<(), P2pError> {
    if count > MAX_INVENTORY_ENTRIES {
        return Err(P2pError::TooManyInventoryEntries { command, count });
    }
    Ok(())
}

fn validate_block_request(hashes: &[BlockHash]) -> Result<(), P2pError> {
    if hashes.len() > MAX_BLOCKS_IN_FLIGHT {
        return Err(P2pError::TooManyBlockRequests {
            count: hashes.len(),
        });
    }
    validate_unique_block_request(hashes)
}

fn validate_unique_block_request(hashes: &[BlockHash]) -> Result<(), P2pError> {
    let mut unique = HashSet::with_capacity(hashes.len());
    for hash in hashes {
        if !unique.insert(*hash) {
            return Err(P2pError::DuplicateBlockRequest(*hash));
        }
    }
    Ok(())
}

fn deduplicate_addresses(addresses: impl Iterator<Item = PeerAddress>) -> Vec<PeerAddress> {
    let mut sockets = HashSet::new();
    addresses
        .filter(|address| sockets.insert(address.socket))
        .collect()
}

/// Opens a TCP connection and completes an outbound Bitcoin v1 handshake.
///
/// The caller supplies a process-unique nonce (normally from a CSPRNG) to
/// detect accidental self-connections. rBTC advertises no serving capability
/// until block serving and persistent chainstate are available.
///
/// # Errors
///
/// Returns an error when TCP setup, framing, or the peer handshake fails.
pub async fn connect_outbound(
    remote: SocketAddr,
    magic: Magic,
    nonce: u64,
    user_agent: String,
    start_height: i32,
) -> Result<PeerSession<TcpStream>, P2pError> {
    connect_outbound_with_transport(remote, magic, nonce, user_agent, start_height, false).await
}

/// Opens an outbound connection, optionally preferring the BIP324 v2
/// encrypted transport.
///
/// With `prefer_v2`, the v2 handshake runs first; when the peer closes the
/// connection before completing it, one fresh connection retries over v1,
/// exactly as BIP324 specifies. A v2 protocol violation is returned without
/// a retry.
///
/// # Errors
///
/// Returns I/O, transport, or negotiation errors from the selected path.
pub async fn connect_outbound_with_transport(
    remote: SocketAddr,
    magic: Magic,
    nonce: u64,
    user_agent: String,
    start_height: i32,
    prefer_v2: bool,
) -> Result<PeerSession<TcpStream>, P2pError> {
    validate_user_agent(&user_agent)?;
    if prefer_v2 {
        let stream = TcpStream::connect(remote).await?;
        if let Some(session) = try_outbound_v2(
            stream,
            remote,
            magic,
            nonce,
            user_agent.clone(),
            start_height,
        )
        .await?
        {
            return Ok(session);
        }
    }
    let stream = TcpStream::connect(remote).await?;
    complete_outbound_handshake(stream, remote, magic, nonce, user_agent, start_height).await
}

/// Attempts the v2 transport and version handshake on an established stream.
///
/// `Ok(None)` means the peer closed the connection before completing the v2
/// handshake, so the caller may retry once over v1 on a fresh connection.
/// Completes the outbound handshake on a stream someone else established.
///
/// This is the entry point for transports that hand back an already-open
/// stream — an I2P SAM `STREAM CONNECT`, for example — where there is no
/// socket to dial and no routable address to report. The local `version`
/// advertises an unspecified receiver address for the same reason it does
/// for an onion peer: the destination has no routable socket, and inventing
/// one would misdescribe the connection.
///
/// # Errors
///
/// Returns transport, ordering, or negotiation errors; a peer that closes a
/// v2 attempt yields [`P2pError::V2Transport`] rather than an automatic v1
/// retry, because the caller owns re-establishing this kind of stream.
pub async fn complete_outbound_handshake_on_stream(
    stream: TcpStream,
    magic: Magic,
    nonce: u64,
    user_agent: String,
    start_height: i32,
    prefer_v2: bool,
) -> Result<PeerSession<TcpStream>, P2pError> {
    validate_user_agent(&user_agent)?;
    let advertised = SocketAddr::new(IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED), 0);
    if prefer_v2 {
        if let Some(session) = try_outbound_v2(
            stream,
            advertised,
            magic,
            nonce,
            user_agent.clone(),
            start_height,
        )
        .await?
        {
            return Ok(session);
        }
        return Err(P2pError::V2Transport(V2TransportError::PeerRejectedV2));
    }
    complete_outbound_handshake(stream, advertised, magic, nonce, user_agent, start_height).await
}

async fn try_outbound_v2(
    stream: TcpStream,
    remote: SocketAddr,
    magic: Magic,
    nonce: u64,
    user_agent: String,
    start_height: i32,
) -> Result<Option<PeerSession<TcpStream>>, P2pError> {
    let local_address = stream.local_addr()?;
    match V2Transport::connect_outbound(stream, magic).await {
        Ok(v2) => {
            let mut transport = PeerTransport::from_v2(v2);
            let local_version =
                build_local_version(remote, local_address, nonce, user_agent, start_height);
            let remote_version = transport.handshake(local_version).await?;
            if remote_version.nonce == nonce {
                return Err(P2pError::SelfConnection);
            }
            Ok(Some(PeerSession::new(transport, remote_version)))
        }
        Err(V2TransportError::PeerRejectedV2) => Ok(None),
        Err(error) => Err(P2pError::V2Transport(error)),
    }
}

/// Opens an outbound connection through a no-authentication SOCKS5 proxy and
/// completes the ordinary Bitcoin v1 handshake.
///
/// The destination is encoded as an IP literal, so this operation performs no
/// local DNS lookup. Proxy authentication is deliberately unsupported: node
/// configuration and logs never need to retain proxy credentials.
pub async fn connect_outbound_via_socks5(
    proxy: SocketAddr,
    remote: SocketAddr,
    magic: Magic,
    nonce: u64,
    user_agent: String,
    start_height: i32,
) -> Result<PeerSession<TcpStream>, P2pError> {
    connect_outbound_via_socks5_with_transport(
        proxy,
        remote,
        magic,
        nonce,
        user_agent,
        start_height,
        false,
    )
    .await
}

/// Opens an outbound connection through a no-authentication SOCKS5 proxy,
/// optionally preferring the BIP324 v2 transport with the same one-shot v1
/// retry as [`connect_outbound_with_transport`]. The retry re-establishes
/// the proxied stream from scratch.
///
/// # Errors
///
/// Returns proxy, I/O, transport, or negotiation errors.
pub async fn connect_outbound_via_socks5_with_transport(
    proxy: SocketAddr,
    remote: SocketAddr,
    magic: Magic,
    nonce: u64,
    user_agent: String,
    start_height: i32,
    prefer_v2: bool,
) -> Result<PeerSession<TcpStream>, P2pError> {
    connect_proxied_target(
        proxy,
        &ProxyTarget::Socket(remote),
        magic,
        nonce,
        user_agent,
        start_height,
        prefer_v2,
    )
    .await
}

/// Opens an outbound connection to one proxied destination, which may be a
/// v3 onion service.
///
/// An onion destination is sent to the proxy as a SOCKS5 domain name, so the
/// name is resolved inside the anonymity network and this host performs no
/// DNS lookup for it. The `version` message then advertises an unspecified
/// receiver address, because a routable socket would defeat the
/// destination's anonymity.
///
/// # Errors
///
/// Returns proxy, I/O, transport, or negotiation errors.
pub async fn connect_proxied_target(
    proxy: SocketAddr,
    remote: &ProxyTarget,
    magic: Magic,
    nonce: u64,
    user_agent: String,
    start_height: i32,
    prefer_v2: bool,
) -> Result<PeerSession<TcpStream>, P2pError> {
    validate_user_agent(&user_agent)?;
    let advertised = proxy_version_address(remote);
    if prefer_v2 {
        let stream = open_socks5_stream(proxy, remote).await?;
        if let Some(session) = try_outbound_v2(
            stream,
            advertised,
            magic,
            nonce,
            user_agent.clone(),
            start_height,
        )
        .await?
        {
            return Ok(session);
        }
    }
    let stream = open_socks5_stream(proxy, remote).await?;
    complete_outbound_handshake(stream, advertised, magic, nonce, user_agent, start_height).await
}

/// Returns the destination address placed in the local `version` message.
///
/// An onion service has no routable socket, so its `version` receiver field
/// carries an unspecified address with the service port. Peers do not use
/// this field for routing.
fn proxy_version_address(remote: &ProxyTarget) -> SocketAddr {
    match remote {
        ProxyTarget::Socket(socket) => *socket,
        ProxyTarget::Onion(onion) => {
            SocketAddr::new(IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED), onion.port())
        }
        // The proxy chose this peer's address and does not report it, so there
        // is nothing truthful to advertise. Inventing one would put an address
        // this node never verified into a field peers may relay onward.
        ProxyTarget::SeedName { port, .. } => {
            SocketAddr::new(IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED), *port)
        }
    }
}

/// Establishes one TCP stream to `remote` through a no-authentication SOCKS5
/// proxy, encoding a routable destination as an IP literal and an onion
/// service as a domain name.
async fn open_socks5_stream(
    proxy: SocketAddr,
    remote: &ProxyTarget,
) -> Result<TcpStream, P2pError> {
    let mut stream = TcpStream::connect(proxy).await?;
    stream.write_all(&[5, 1, 0]).await?;
    let mut greeting = [0_u8; 2];
    stream.read_exact(&mut greeting).await?;
    if greeting != [5, 0] {
        return Err(P2pError::Io(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "SOCKS5 proxy rejected no-authentication method",
        )));
    }
    let mut request = Vec::with_capacity(22 + ONION_V3_NAME_LEN);
    request.extend_from_slice(&[5, 1, 0]);
    match remote {
        ProxyTarget::Onion(onion) => {
            request.push(3);
            request.push(
                u8::try_from(onion.name().len()).expect("a validated onion name is 62 bytes"),
            );
            request.extend_from_slice(onion.name().as_bytes());
        }
        ProxyTarget::SeedName { name, .. } => {
            let domain = name.to_socks5_domain();
            request.push(3);
            // `SeedName` is the only constructor and bounds the name to 255
            // bytes, which is exactly what this one-byte prefix can describe.
            request.push(
                u8::try_from(domain.len()).expect("a validated seed name fits the length prefix"),
            );
            request.extend_from_slice(&domain);
        }
        ProxyTarget::Socket(socket) => match socket.ip() {
            IpAddr::V4(ip) => {
                request.push(1);
                request.extend_from_slice(&ip.octets());
            }
            IpAddr::V6(ip) => {
                request.push(4);
                request.extend_from_slice(&ip.octets());
            }
        },
    }
    request.extend_from_slice(&remote.port().to_be_bytes());
    stream.write_all(&request).await?;
    let mut response = [0_u8; 4];
    stream.read_exact(&mut response).await?;
    if response[0] != 5 || response[1] != 0 || response[2] != 0 {
        return Err(P2pError::Io(std::io::Error::new(
            std::io::ErrorKind::ConnectionRefused,
            format!("SOCKS5 proxy connect failed with reply {}", response[1]),
        )));
    }
    let address_bytes = match response[3] {
        1 => 4,
        4 => 16,
        3 => {
            let mut length = [0_u8; 1];
            stream.read_exact(&mut length).await?;
            usize::from(length[0])
        }
        _ => {
            return Err(P2pError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "SOCKS5 proxy returned an invalid address type",
            )));
        }
    };
    let mut ignored = vec![0_u8; address_bytes + 2];
    stream.read_exact(&mut ignored).await?;
    Ok(stream)
}

/// Builds the local `version` message advertised on outbound connections.
fn build_local_version(
    remote: SocketAddr,
    local_address: SocketAddr,
    nonce: u64,
    user_agent: String,
    start_height: i32,
) -> VersionMessage {
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let timestamp = i64::try_from(timestamp).unwrap_or(i64::MAX);
    let mut local_version = VersionMessage::new(
        ServiceFlags::NONE,
        timestamp,
        Address::new(&remote, ServiceFlags::NONE),
        Address::new(&local_address, ServiceFlags::NONE),
        nonce,
        user_agent,
        start_height,
    );
    local_version.version = PROTOCOL_VERSION;
    local_version
}

async fn complete_outbound_handshake(
    stream: TcpStream,
    remote: SocketAddr,
    magic: Magic,
    nonce: u64,
    user_agent: String,
    start_height: i32,
) -> Result<PeerSession<TcpStream>, P2pError> {
    let local_address = stream.local_addr()?;
    let local_version = build_local_version(remote, local_address, nonce, user_agent, start_height);
    let mut transport = PeerTransport::V1(V1Transport::new(stream, magic));
    let remote_version = transport.handshake(local_version).await?;
    if remote_version.nonce == nonce {
        return Err(P2pError::SelfConnection);
    }
    Ok(PeerSession::new(transport, remote_version))
}

/// Accepts an established TCP stream and completes the inbound Bitcoin v1
/// handshake without granting it access to node state.
///
/// The caller owns accept/handshake timeouts, connection admission, and all
/// post-handshake upload/work budgets.
///
/// # Errors
///
/// Returns an error when framing or the bounded inbound handshake fails.
pub async fn accept_inbound(
    stream: TcpStream,
    magic: Magic,
    nonce: u64,
    user_agent: String,
    start_height: i32,
    services: ServiceFlags,
) -> Result<InboundPeerSession<TcpStream>, P2pError> {
    validate_user_agent(&user_agent)?;
    let remote = stream.peer_addr()?;
    let local = stream.local_addr()?;
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let timestamp = i64::try_from(timestamp).unwrap_or(i64::MAX);
    let mut local_version = VersionMessage::new(
        services,
        timestamp,
        Address::new(&remote, ServiceFlags::NONE),
        Address::new(&local, services),
        nonce,
        user_agent,
        start_height,
    );
    local_version.version = PROTOCOL_VERSION;
    let mut transport = V1Transport::new(stream, magic);
    let remote_version = transport.handshake_inbound(local_version).await?;
    Ok(InboundPeerSession {
        wtxid_relay: transport.peer_wtxid_relay,
        transport,
        local_id: next_session_id(),
        remote_version,
    })
}

/// Builds a protocol-compatible v1 P2P envelope.
#[must_use]
pub fn encode_v1(magic: Magic, payload: NetworkMessage) -> Vec<u8> {
    serialize(&RawNetworkMessage::new(magic, payload))
}

/// Parses and checks the magic, command, length, and checksum of a v1 P2P envelope.
pub fn decode_v1(bytes: &[u8]) -> Result<RawNetworkMessage, EncodeError> {
    match deserialize::<RawNetworkMessage>(bytes) {
        Ok(message) => {
            // Some envelope decoders consume the whole payload buffer without
            // checking that the inner message used it all. These messages have
            // exact encodings; version/reject/addrv2/unknown extension handling
            // deliberately stays on its existing compatibility path.
            if matches!(
                message.payload(),
                NetworkMessage::Verack
                    | NetworkMessage::Ping(_)
                    | NetworkMessage::Pong(_)
                    | NetworkMessage::Headers(_)
                    | NetworkMessage::Tx(_)
                    | NetworkMessage::Block(_)
                    | NetworkMessage::Inv(_)
                    | NetworkMessage::GetData(_)
                    | NetworkMessage::NotFound(_)
                    | NetworkMessage::FeeFilter(_)
                    | NetworkMessage::GetAddr
            ) && serialize(&message).len() != bytes.len()
            {
                return Err(EncodeError::ParseFailed("unconsumed message payload"));
            }
            Ok(message)
        }
        Err(error) => {
            // rust-bitcoin 0.32.102 rejects out-of-MoneyRange `feefilter`
            // payloads during decoding. Core 31's `ProcessMessage` instead
            // decodes the signed integer and ignores it unless MoneyRange
            // holds. Recover only an exact, checksum-valid eight-byte frame;
            // malformed lengths and checksums remain protocol violations.
            if let Some(message) = decode_out_of_range_feefilter(bytes) {
                return Ok(message);
            }
            // BIP61 permits `reject` messages about non-transaction commands
            // (notably `version`) to omit the trailing 32-byte object hash.
            // rust-bitcoin's legacy Reject type always expects that hash, so
            // recover this obsolete, informational message after independently
            // checking its envelope checksum.
            if bytes.len() >= V1_HEADER_LEN
                && &bytes[4..16] == b"reject\0\0\0\0\0\0"
                && reject_checksum_is_valid(bytes)
            {
                let magic = Magic::from_bytes(bytes[..4].try_into().expect("length checked"));
                let mut payload = bytes[V1_HEADER_LEN..].to_vec();
                payload.extend_from_slice(&[0_u8; 32]);
                if let Ok(reject) = deserialize::<Reject>(&payload) {
                    return Ok(RawNetworkMessage::new(
                        magic,
                        NetworkMessage::Reject(reject),
                    ));
                }
            }
            Err(error)
        }
    }
}

fn decode_out_of_range_feefilter(bytes: &[u8]) -> Option<RawNetworkMessage> {
    const FEEFILTER_FRAME_LEN: usize = V1_HEADER_LEN + size_of::<i64>();
    if bytes.len() != FEEFILTER_FRAME_LEN
        || &bytes[4..16] != b"feefilter\0\0\0"
        || u32::from_le_bytes(bytes[16..20].try_into().ok()?) != 8
    {
        return None;
    }
    let payload = &bytes[V1_HEADER_LEN..];
    let digest = sha256d::Hash::hash(payload).to_byte_array();
    if bytes[20..24] != digest[..4] {
        return None;
    }
    let rate = i64::from_le_bytes(payload.try_into().ok()?);
    if (0..=MAX_MONEY_SATS).contains(&rate) {
        return None;
    }
    let magic = Magic::from_bytes(bytes[..4].try_into().ok()?);
    Some(RawNetworkMessage::new(
        magic,
        NetworkMessage::FeeFilter(rate),
    ))
}

fn reject_checksum_is_valid(bytes: &[u8]) -> bool {
    let declared = u32::from_le_bytes(bytes[16..20].try_into().expect("length checked"));
    let Ok(declared) = usize::try_from(declared) else {
        return false;
    };
    if bytes.len() != V1_HEADER_LEN.saturating_add(declared) {
        return false;
    }
    let digest = sha256d::Hash::hash(&bytes[V1_HEADER_LEN..]).to_byte_array();
    bytes[20..24] == digest[..4]
}

#[cfg(test)]
mod tests {
    use super::*;
    use bitcoin::{
        Amount, Network,
        bip152::BlockTransactionsRequest,
        hashes::Hash,
        p2p::{
            Address, Magic, ServiceFlags,
            address::{AddrV2, AddrV2Message},
            message::NetworkMessage,
            message_compact_blocks::{BlockTxn, CmpctBlock, GetBlockTxn},
            message_network::VersionMessage,
        },
    };
    use proptest::prelude::*;
    use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
    use tokio::{
        io::{AsyncWriteExt, duplex},
        net::TcpListener,
    };

    fn version(nonce: u64) -> VersionMessage {
        let receiver: SocketAddr = "127.0.0.1:18444".parse().unwrap();
        let sender: SocketAddr = "0.0.0.0:0".parse().unwrap();
        VersionMessage::new(
            ServiceFlags::NONE,
            0,
            Address::new(&receiver, ServiceFlags::NONE),
            Address::new(&sender, ServiceFlags::NONE),
            nonce,
            "/rbtcd:test/".to_owned(),
            0,
        )
    }

    fn compact_test_block() -> bitcoin::Block {
        let mut block = bitcoin::blockdata::constants::genesis_block(Network::Regtest);
        let mut second = block.txdata[0].clone();
        second.output[0].value =
            Amount::from_sat(second.output[0].value.to_sat().checked_sub(1).unwrap());
        block.txdata.push(second);
        block.header.merkle_root = block.compute_merkle_root().unwrap();
        block
    }

    fn relay_test_transaction() -> Transaction {
        let mut transaction =
            bitcoin::blockdata::constants::genesis_block(Network::Regtest).txdata[0].clone();
        transaction.input[0].previous_output.vout = 0;
        transaction
    }

    fn relay_entry(transaction: Transaction) -> TransactionRelay {
        TransactionRelay {
            policy_vsize: transaction.vsize(),
            transaction,
            fee_sats: Some(10_000),
        }
    }

    #[test]
    fn v1_verack_roundtrip() {
        let message = encode_v1(Magic::BITCOIN, NetworkMessage::Verack);
        let decoded = decode_v1(&message).unwrap();
        assert_eq!(decoded.magic(), &Magic::BITCOIN);
        assert!(matches!(decoded.into_payload(), NetworkMessage::Verack));
    }

    #[test]
    fn upstream_checksum_valid_trailing_payload_is_rejected() {
        for payload in [
            NetworkMessage::Verack,
            NetworkMessage::Ping(7),
            NetworkMessage::Headers(vec![]),
        ] {
            let mut frame = encode_v1(Magic::REGTEST, payload);
            frame.push(0x42);
            let length = u32::try_from(frame.len() - V1_HEADER_LEN).unwrap();
            frame[16..20].copy_from_slice(&length.to_le_bytes());
            let digest = sha256d::Hash::hash(&frame[V1_HEADER_LEN..]).to_byte_array();
            frame[20..24].copy_from_slice(&digest[..4]);
            assert!(decode_v1(&frame).is_err());
        }
    }

    #[test]
    fn out_of_range_feefilter_is_ignored_without_weakening_frame_validation() {
        let message = encode_v1(
            Magic::REGTEST,
            NetworkMessage::FeeFilter(MAX_MONEY_SATS + 1),
        );
        assert!(matches!(
            decode_v1(&message).unwrap().into_payload(),
            NetworkMessage::FeeFilter(rate) if rate == MAX_MONEY_SATS + 1
        ));

        let mut bad_checksum = message.clone();
        bad_checksum[20] ^= 1;
        assert!(decode_v1(&bad_checksum).is_err());

        let mut bad_length = message;
        bad_length[16..20].copy_from_slice(&7_u32.to_le_bytes());
        assert!(decode_v1(&bad_length).is_err());
    }

    #[test]
    fn bip61_reject_without_object_hash_is_checksum_checked_and_ignored() {
        // btcd legitimately omits the object hash when rejecting `version`.
        // rust-bitcoin's Reject decoder requires it unconditionally.
        let payload = b"\x07version\x40\x21required services 0x1 not offered".to_vec();
        let checksum = sha256d::Hash::hash(&payload).to_byte_array();
        let mut message = Vec::with_capacity(V1_HEADER_LEN + payload.len());
        message.extend_from_slice(&Magic::REGTEST.to_bytes());
        message.extend_from_slice(b"reject\0\0\0\0\0\0");
        message.extend_from_slice(&u32::try_from(payload.len()).unwrap().to_le_bytes());
        message.extend_from_slice(&checksum[..4]);
        message.extend_from_slice(&payload);
        let decoded = decode_v1(&message).unwrap();
        assert_eq!(decoded.magic(), &Magic::REGTEST);
        assert!(matches!(
            decoded.into_payload(),
            NetworkMessage::Reject(reject)
                if reject.message == "version"
                    && reject.reason == "required services 0x1 not offered"
                    && reject.hash == sha256d::Hash::all_zeros()
        ));

        let mut corrupted = message;
        *corrupted.last_mut().unwrap() ^= 1;
        assert!(decode_v1(&corrupted).is_err());
    }

    #[test]
    fn local_session_ids_do_not_trust_or_reuse_remote_nonces() {
        let (first_stream, _) = duplex(64);
        let (second_stream, _) = duplex(64);
        let first = PeerSession::new(
            PeerTransport::V1(V1Transport::new(first_stream, Network::Regtest.magic())),
            version(42),
        );
        let second = PeerSession::new(
            PeerTransport::V1(V1Transport::new(second_stream, Network::Regtest.magic())),
            version(42),
        );

        assert_eq!(first.remote_version().nonce, second.remote_version().nonce);
        assert_ne!(first.local_id(), second.local_id());
    }

    #[test]
    fn compact_block_transaction_references_are_consensus_bounded() {
        let message = NetworkMessage::GetBlockTxn(GetBlockTxn {
            txs_request: BlockTransactionsRequest {
                block_hash: BlockHash::all_zeros(),
                indexes: vec![0; MAX_COMPACT_BLOCK_TRANSACTIONS + 1],
            },
        });
        assert!(matches!(
            validate_post_handshake_message(&message),
            Err(P2pError::TooManyCompactBlockTransactions {
                command: "getblocktxn",
                count,
            }) if count == MAX_COMPACT_BLOCK_TRANSACTIONS + 1
        ));
    }

    #[test]
    fn compact_block_reconstruction_matches_candidates_and_missing_transactions() {
        let block = compact_test_block();
        let compact = HeaderAndShortIds::from_block(&block, 42, 2, &[]).unwrap();
        let reconstruction = CompactBlockReconstruction::new(compact.clone(), &[]).unwrap();
        let request = reconstruction.missing_request().unwrap();
        assert_eq!(request.txs_request.indexes, vec![1]);
        let wrong_count = CompactBlockReconstruction::new(compact.clone(), &[]).unwrap();
        assert!(matches!(
            wrong_count.complete(Some(BlockTransactions {
                block_hash: block.block_hash(),
                transactions: Vec::new(),
            })),
            Err(P2pError::WrongBlockTransactionCount {
                expected: 1,
                actual: 0,
            })
        ));
        let completion = reconstruction
            .complete(Some(BlockTransactions {
                block_hash: block.block_hash(),
                transactions: vec![block.txdata[1].clone()],
            }))
            .unwrap();
        let CompactBlockCompletion::Complete(reconstructed) = completion else {
            panic!("expected complete block");
        };
        assert_eq!(reconstructed, block);

        let reconstruction = CompactBlockReconstruction::new(compact, &block.txdata[1..]).unwrap();
        assert!(reconstruction.missing_request().is_none());
        let CompactBlockCompletion::Complete(reconstructed) =
            reconstruction.complete(None).unwrap()
        else {
            panic!("expected candidate-complete block");
        };
        assert_eq!(reconstructed, block);
    }

    #[test]
    fn compact_block_reconstruction_rejects_bad_prefill_and_detects_short_id_collision() {
        let block = compact_test_block();
        let mut malformed = HeaderAndShortIds::from_block(&block, 43, 2, &[]).unwrap();
        malformed.prefilled_txs[0].idx = 1;
        assert!(matches!(
            CompactBlockReconstruction::new(malformed, &[]),
            Err(P2pError::MalformedCompactBlock { .. })
        ));

        let mut wrong = block.txdata[1].clone();
        wrong.output[0].value =
            Amount::from_sat(wrong.output[0].value.to_sat().checked_sub(1).unwrap());
        let mut compact = HeaderAndShortIds::from_block(&block, 44, 2, &[]).unwrap();
        let keys = ShortId::calculate_siphash_keys(&compact.header, compact.nonce);
        compact.short_ids[0] =
            ShortId::with_siphash_keys(&wrong.compute_wtxid().to_raw_hash(), keys);
        let reconstruction = CompactBlockReconstruction::new(compact, &[wrong]).unwrap();
        assert!(reconstruction.missing_request().is_none());
        assert!(matches!(
            reconstruction.complete(None).unwrap(),
            CompactBlockCompletion::MerkleMismatch
        ));
    }

    #[test]
    fn only_objective_remote_wire_failures_are_protocol_violations() {
        let hash = BlockHash::all_zeros();
        for error in [
            P2pError::WrongMagic,
            P2pError::Oversize {
                length: MAX_PROTOCOL_MESSAGE_LEN + 1,
                limit: MAX_PROTOCOL_MESSAGE_LEN,
            },
            P2pError::DuplicateVersion,
            P2pError::PostHandshakeVersion,
            P2pError::VerackBeforeVersion,
            P2pError::TooManyHeaders {
                count: MAX_HEADERS_PER_RESPONSE + 1,
            },
            P2pError::UnsolicitedBlock(hash),
            P2pError::TooManyAddresses {
                count: MAX_ADDRESSES_PER_MESSAGE + 1,
            },
            P2pError::TooManyInventoryEntries {
                command: "inv",
                count: MAX_INVENTORY_ENTRIES + 1,
            },
            P2pError::TooManyRemoteLocatorHashes {
                command: "getheaders",
                count: MAX_LOCATOR_HASHES + 1,
            },
            P2pError::TooManyCompactBlockTransactions {
                command: "getblocktxn",
                count: MAX_COMPACT_BLOCK_TRANSACTIONS + 1,
            },
            P2pError::MalformedCompactBlock {
                reason: "test failure",
            },
            P2pError::UnexpectedBlockTransactions(hash),
            P2pError::WrongBlockTransactionCount {
                expected: 1,
                actual: 2,
            },
        ] {
            assert!(error.is_protocol_violation(), "{error}");
        }

        for error in [
            P2pError::HandshakeIncomplete,
            P2pError::HeadersResponseIncomplete,
            P2pError::BlockNotFound(hash),
            P2pError::ObsoleteVersion {
                actual: MIN_PEER_PROTOCOL_VERSION - 1,
                minimum: MIN_PEER_PROTOCOL_VERSION,
            },
            P2pError::SelfConnection,
            P2pError::MissingServices {
                required: ServiceFlags::NETWORK | ServiceFlags::WITNESS,
                offered: ServiceFlags::NETWORK,
            },
            P2pError::TooManyBlockRequests {
                count: MAX_BLOCKS_IN_FLIGHT + 1,
            },
            P2pError::TooManyTransactionRequests {
                count: MAX_PENDING_TRANSACTION_INVENTORY + 1,
            },
            P2pError::InvalidTransactionRequestInventory(Inventory::Block(hash)),
            P2pError::DuplicateTransactionRequest(Inventory::Transaction(
                bitcoin::Txid::all_zeros(),
            )),
            P2pError::TransactionResponseIncomplete { remaining: 1 },
            P2pError::TransactionResponsesTooLarge {
                bytes: MAX_PENDING_TRANSACTION_BYTES + 1,
                limit: MAX_PENDING_TRANSACTION_BYTES,
            },
            P2pError::PongResponseIncomplete,
            P2pError::PendingMessagesTooLarge {
                bytes: MAX_PENDING_MESSAGE_BYTES + 1,
                limit: MAX_PENDING_MESSAGE_BYTES,
            },
            P2pError::OutboundCoinbaseTransaction,
            P2pError::OutboundTransactionTooHeavy {
                weight: u64::from(bitcoin::policy::MAX_STANDARD_TX_WEIGHT) + 1,
                limit: u64::from(bitcoin::policy::MAX_STANDARD_TX_WEIGHT),
            },
        ] {
            assert!(!error.is_protocol_violation(), "{error}");
        }
    }

    proptest! {
        #[test]
        fn v1_ping_envelope_roundtrips_every_nonce(nonce in any::<u64>()) {
            let message = encode_v1(Magic::BITCOIN, NetworkMessage::Ping(nonce));
            let decoded = decode_v1(&message).unwrap();
            prop_assert_eq!(decoded.magic(), &Magic::BITCOIN);
            prop_assert!(matches!(decoded.into_payload(), NetworkMessage::Ping(value) if value == nonce));
        }

        #[test]
        fn arbitrary_bounded_v1_input_never_panics(
            bytes in proptest::collection::vec(any::<u8>(), 0..=4096)
        ) {
            let _ = decode_v1(&bytes);
        }

        #[test]
        fn any_ping_payload_corruption_fails_checksum(
            nonce in any::<u64>(), payload_byte in 0_usize..8
        ) {
            let mut message = encode_v1(Magic::BITCOIN, NetworkMessage::Ping(nonce));
            message[V1_HEADER_LEN + payload_byte] ^= 1;
            prop_assert!(decode_v1(&message).is_err());
        }
    }

    #[tokio::test]
    async fn transport_rejects_announced_oversize_before_reading_payload() {
        let (mut writer, reader) = duplex(128);
        let mut header = encode_v1(Magic::BITCOIN, NetworkMessage::Verack);
        header[16..20].copy_from_slice(&(1025_u32).to_le_bytes());
        writer.write_all(&header[..V1_HEADER_LEN]).await.unwrap();
        drop(writer);

        let mut transport = V1Transport::new(reader, Magic::BITCOIN).with_max_payload_len(1024);
        assert!(matches!(
            transport.read_message().await,
            Err(P2pError::Oversize {
                length: 1025,
                limit: 1024
            })
        ));
    }

    #[tokio::test]
    async fn default_transport_matches_core_26_message_limit() {
        let (mut writer, reader) = duplex(128);
        let mut header = encode_v1(Magic::BITCOIN, NetworkMessage::Verack);
        header[16..20].copy_from_slice(&(MAX_PROTOCOL_MESSAGE_LEN + 1).to_le_bytes());
        writer.write_all(&header[..V1_HEADER_LEN]).await.unwrap();
        drop(writer);

        let mut transport = V1Transport::new(reader, Magic::BITCOIN);
        assert!(matches!(
            transport.read_message().await,
            Err(P2pError::Oversize {
                length,
                limit: MAX_PROTOCOL_MESSAGE_LEN
            }) if length == MAX_PROTOCOL_MESSAGE_LEN + 1
        ));
    }

    #[tokio::test]
    async fn transport_rejects_truncated_payload() {
        let (mut writer, reader) = duplex(128);
        let message = encode_v1(Magic::BITCOIN, NetworkMessage::Ping(42));
        writer
            .write_all(&message[..V1_HEADER_LEN + 3])
            .await
            .unwrap();
        drop(writer);

        let mut transport = V1Transport::new(reader, Magic::BITCOIN);
        assert!(matches!(
            transport.read_message().await,
            Err(P2pError::Io(_))
        ));
    }

    #[tokio::test]
    async fn transport_roundtrips_and_rejects_wrong_network() {
        let (left, right) = duplex(1024);
        let mut writer = V1Transport::new(left, Magic::BITCOIN);
        let mut reader = V1Transport::new(right, Magic::BITCOIN);
        writer.write_message(NetworkMessage::Verack).await.unwrap();
        assert!(matches!(
            reader.read_message().await.unwrap().into_payload(),
            NetworkMessage::Verack
        ));

        let (left, right) = duplex(1024);
        let mut writer = V1Transport::new(left, Magic::TESTNET3);
        let mut reader = V1Transport::new(right, Magic::BITCOIN);
        writer.write_message(NetworkMessage::Verack).await.unwrap();
        assert!(matches!(
            reader.read_message().await,
            Err(P2pError::WrongMagic)
        ));
    }

    #[tokio::test]
    async fn outbound_handshake_is_protocol_compatible() {
        let (client_stream, server_stream) = duplex(4096);
        let client = tokio::spawn(async move {
            let mut client = V1Transport::new(client_stream, Network::Regtest.magic());
            client.handshake(version(1)).await.unwrap()
        });
        let server = tokio::spawn(async move {
            let mut server = V1Transport::new(server_stream, Network::Regtest.magic());
            assert!(matches!(
                server.read_message().await.unwrap().into_payload(),
                NetworkMessage::Version(_)
            ));
            server
                .write_message(NetworkMessage::Version(version(2)))
                .await
                .unwrap();
            assert!(matches!(
                server.read_message().await.unwrap().into_payload(),
                NetworkMessage::Verack
            ));
            server.write_message(NetworkMessage::Verack).await.unwrap();
        });

        assert_eq!(client.await.unwrap().nonce, 2);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn inbound_handshake_is_bounded_and_negotiates_before_verack() {
        let (client_stream, server_stream) = duplex(16 * 1024);
        let mut inbound = V1Transport::new(server_stream, Network::Regtest.magic());
        let server = tokio::spawn(async move {
            let mut local = version(22);
            local.version = ADDRESS_RELAY_VERSION;
            let remote = inbound.handshake_inbound(local).await.unwrap();
            assert_eq!(remote.nonce, 11);
            assert!(inbound.peer_wtxid_relay);
        });
        let mut client = V1Transport::new(client_stream, Network::Regtest.magic());
        let mut remote = version(11);
        remote.version = ADDRESS_RELAY_VERSION;
        client
            .write_message(NetworkMessage::Version(remote))
            .await
            .unwrap();
        assert!(matches!(
            client.read_message().await.unwrap().into_payload(),
            NetworkMessage::Version(_)
        ));
        assert!(matches!(
            client.read_message().await.unwrap().into_payload(),
            NetworkMessage::WtxidRelay
        ));
        assert!(matches!(
            client.read_message().await.unwrap().into_payload(),
            NetworkMessage::SendAddrV2
        ));
        assert!(matches!(
            client.read_message().await.unwrap().into_payload(),
            NetworkMessage::Verack
        ));
        client
            .write_message(NetworkMessage::WtxidRelay)
            .await
            .unwrap();
        client.write_message(NetworkMessage::Verack).await.unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn inbound_handshake_rejects_self_connection_before_local_version() {
        let (client_stream, server_stream) = duplex(4096);
        let mut inbound = V1Transport::new(server_stream, Network::Regtest.magic());
        let server = tokio::spawn(async move {
            assert!(matches!(
                inbound.handshake_inbound(version(7)).await,
                Err(P2pError::SelfConnection)
            ));
        });
        let mut client = V1Transport::new(client_stream, Network::Regtest.magic());
        client
            .write_message(NetworkMessage::Version(version(7)))
            .await
            .unwrap();
        server.await.unwrap();
        let result = tokio::time::timeout(Duration::from_millis(20), client.read_message()).await;
        assert!(result.is_err() || matches!(result, Ok(Err(P2pError::Io(_)))));
    }

    #[tokio::test]
    async fn modern_handshake_negotiates_wtxid_and_addrv2_before_verack() {
        let (client_stream, server_stream) = duplex(4096);
        let client = tokio::spawn(async move {
            let mut local = version(1);
            local.version = ADDRESS_RELAY_VERSION;
            let mut client = V1Transport::new(client_stream, Network::Regtest.magic());
            client.handshake(local).await.unwrap()
        });
        let server = tokio::spawn(async move {
            let mut server = V1Transport::new(server_stream, Network::Regtest.magic());
            server.read_message().await.unwrap();
            let mut remote = version(2);
            remote.version = ADDRESS_RELAY_VERSION;
            server
                .write_message(NetworkMessage::Version(remote))
                .await
                .unwrap();
            assert!(matches!(
                server.read_message().await.unwrap().into_payload(),
                NetworkMessage::WtxidRelay
            ));
            assert!(matches!(
                server.read_message().await.unwrap().into_payload(),
                NetworkMessage::SendAddrV2
            ));
            assert!(matches!(
                server.read_message().await.unwrap().into_payload(),
                NetworkMessage::Verack
            ));
            server.write_message(NetworkMessage::Verack).await.unwrap();
        });

        assert_eq!(client.await.unwrap().nonce, 2);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn addrv2_request_filters_unsupported_zero_port_and_duplicates() {
        let (client_stream, server_stream) = duplex(16 * 1024);
        let expected: SocketAddr = "1.2.3.4:8333".parse().unwrap();
        let client = tokio::spawn(async move {
            let mut session = PeerSession::new(
                PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
                version(1),
            );
            session.request_addresses().await.unwrap();
            session.receive_addresses().await.unwrap()
        });
        let server = tokio::spawn(async move {
            let mut transport = V1Transport::new(server_stream, Network::Regtest.magic());
            assert!(matches!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::GetAddr
            ));
            let full_services = ServiceFlags::NETWORK | ServiceFlags::WITNESS;
            transport
                .write_message(NetworkMessage::AddrV2(vec![
                    AddrV2Message {
                        time: 100,
                        services: full_services,
                        addr: AddrV2::Ipv4(Ipv4Addr::new(1, 2, 3, 4)),
                        port: 8333,
                    },
                    AddrV2Message {
                        time: 101,
                        services: full_services,
                        addr: AddrV2::Ipv4(Ipv4Addr::new(1, 2, 3, 4)),
                        port: 8333,
                    },
                    AddrV2Message {
                        time: 102,
                        services: full_services,
                        addr: AddrV2::Ipv4(Ipv4Addr::LOCALHOST),
                        port: 0,
                    },
                    AddrV2Message {
                        time: 103,
                        services: full_services,
                        addr: AddrV2::TorV3([7; 32]),
                        port: 8333,
                    },
                ]))
                .await
                .unwrap();
        });
        assert_eq!(
            client.await.unwrap(),
            vec![PeerAddress {
                socket: expected,
                services: ServiceFlags::NETWORK | ServiceFlags::WITNESS,
                last_seen: 100,
            }]
        );
        server.await.unwrap();
    }

    #[tokio::test]
    async fn addrv2_learns_cjdns_entries_and_refuses_their_impostors() {
        let (client_stream, server_stream) = duplex(16 * 1024);
        let overlay: Ipv6Addr = "fc32:17ea:e415:c3bf:9808:149d:b5a2:c9aa".parse().unwrap();
        let client = tokio::spawn(async move {
            let mut session = PeerSession::new(
                PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
                version(1),
            );
            session.request_addresses().await.unwrap();
            session.receive_addresses().await.unwrap()
        });
        let server = tokio::spawn(async move {
            let mut transport = V1Transport::new(server_stream, Network::Regtest.magic());
            assert!(matches!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::GetAddr
            ));
            let full_services = ServiceFlags::NETWORK | ServiceFlags::WITNESS;
            transport
                .write_message(NetworkMessage::AddrV2(vec![
                    AddrV2Message {
                        time: 100,
                        services: full_services,
                        addr: AddrV2::Cjdns(overlay),
                        port: 8333,
                    },
                    AddrV2Message {
                        time: 102,
                        services: full_services,
                        addr: AddrV2::Cjdns(overlay),
                        port: 0,
                    },
                ]))
                .await
                .unwrap();
        });
        assert_eq!(
            client.await.unwrap(),
            vec![PeerAddress {
                socket: SocketAddr::new(IpAddr::V6(overlay), 8333),
                services: ServiceFlags::NETWORK | ServiceFlags::WITNESS,
                last_seen: 100,
            }]
        );
        server.await.unwrap();

        // A CJDNS network ID carrying an address outside fc00::/8 fails
        // consensus decoding, so the whole message is a protocol error
        // rather than a laundered IPv6 entry. The in-process guard in
        // `receive_addresses` covers the same invariant for any payload
        // constructed without that decoder.
        let (client_stream, server_stream) = duplex(16 * 1024);
        let client = tokio::spawn(async move {
            let mut session = PeerSession::new(
                PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
                version(1),
            );
            session.request_addresses().await.unwrap();
            session.receive_addresses().await
        });
        let server = tokio::spawn(async move {
            let mut transport = V1Transport::new(server_stream, Network::Regtest.magic());
            assert!(matches!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::GetAddr
            ));
            transport
                .write_message(NetworkMessage::AddrV2(vec![AddrV2Message {
                    time: 101,
                    services: ServiceFlags::NETWORK | ServiceFlags::WITNESS,
                    addr: AddrV2::Cjdns("fd00::1".parse().unwrap()),
                    port: 8333,
                }]))
                .await
                .unwrap();
        });
        assert!(
            client.await.unwrap().is_err(),
            "an impostor CJDNS entry is a decode failure, not an address"
        );
        server.await.unwrap();
    }

    #[tokio::test]
    async fn a_legacy_addr_entry_in_the_overlay_range_is_dropped() {
        let (client_stream, server_stream) = duplex(16 * 1024);
        let client = tokio::spawn(async move {
            let mut session = PeerSession::new(
                PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
                version(1),
            );
            session.request_addresses().await.unwrap();
            session.receive_addresses().await.unwrap()
        });
        let server = tokio::spawn(async move {
            let mut transport = V1Transport::new(server_stream, Network::Regtest.magic());
            assert!(matches!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::GetAddr
            ));
            let full_services = ServiceFlags::NETWORK | ServiceFlags::WITNESS;
            let overlay: SocketAddr = "[fc32:17ea:e415:c3bf::1]:8333".parse().unwrap();
            let routable: SocketAddr = "[2001:4860:4860::8888]:8333".parse().unwrap();
            transport
                .write_message(NetworkMessage::Addr(vec![
                    (100, Address::new(&overlay, full_services)),
                    (101, Address::new(&routable, full_services)),
                ]))
                .await
                .unwrap();
        });
        let learned = client.await.unwrap();
        assert_eq!(learned.len(), 1, "the legacy encoding cannot carry CJDNS");
        assert_eq!(
            learned[0].socket,
            "[2001:4860:4860::8888]:8333".parse().unwrap()
        );
        server.await.unwrap();
    }

    #[tokio::test]
    async fn a_cjdns_advertisement_is_bip155_only() {
        let overlay: SocketAddr = "[fc32:17ea:e415:c3bf::1]:8333".parse().unwrap();
        assert_eq!(
            addrv2_for_ip(overlay.ip()),
            AddrV2::Cjdns("fc32:17ea:e415:c3bf::1".parse().unwrap())
        );
        assert_eq!(
            addrv2_for_ip("2001:4860:4860::8888".parse().unwrap()),
            AddrV2::Ipv6("2001:4860:4860::8888".parse().unwrap()),
            "non-overlay IPv6 keeps its own network ID"
        );

        // A peer that never negotiated BIP155 receives nothing for an
        // overlay address rather than a misclassified IPv6 entry.
        let (client_stream, server_stream) = duplex(16 * 1024);
        let mut session = PeerSession::new(
            PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
            version(1),
        );
        session
            .advertise_address(overlay, ServiceFlags::NETWORK | ServiceFlags::WITNESS, 100)
            .await
            .unwrap();
        drop(session);
        let mut transport = V1Transport::new(server_stream, Network::Regtest.magic());
        assert!(
            transport.read_message().await.is_err(),
            "the channel closes without an addr message having been written"
        );
    }

    #[tokio::test]
    async fn legacy_address_response_converts_ipv4_and_ipv6() {
        let (client_stream, server_stream) = duplex(16 * 1024);
        let ipv4: SocketAddr = "8.8.8.8:8333".parse().unwrap();
        let ipv6: SocketAddr = "[2001:4860:4860::8888]:8333".parse().unwrap();
        let client = tokio::spawn(async move {
            let mut session = PeerSession::new(
                PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
                version(1),
            );
            session.receive_addresses().await.unwrap()
        });
        let server = tokio::spawn(async move {
            let mut transport = V1Transport::new(server_stream, Network::Regtest.magic());
            transport
                .write_message(NetworkMessage::Addr(vec![
                    (200, Address::new(&ipv4, ServiceFlags::NETWORK)),
                    (201, Address::new(&ipv6, ServiceFlags::NETWORK_LIMITED)),
                ]))
                .await
                .unwrap();
        });
        assert_eq!(
            client.await.unwrap(),
            vec![
                PeerAddress {
                    socket: ipv4,
                    services: ServiceFlags::NETWORK,
                    last_seen: 200,
                },
                PeerAddress {
                    socket: ipv6,
                    services: ServiceFlags::NETWORK_LIMITED,
                    last_seen: 201,
                },
            ]
        );
        server.await.unwrap();
    }

    #[tokio::test]
    async fn address_response_rejects_more_than_core_limit() {
        let (client_stream, server_stream) = duplex(128 * 1024);
        let client = tokio::spawn(async move {
            let mut session = PeerSession::new(
                PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
                version(1),
            );
            session.receive_addresses().await
        });
        let server = tokio::spawn(async move {
            let mut transport = V1Transport::new(server_stream, Network::Regtest.magic());
            let address: SocketAddr = "1.2.3.4:8333".parse().unwrap();
            transport
                .write_message(NetworkMessage::Addr(vec![
                    (
                        100,
                        Address::new(&address, ServiceFlags::NETWORK)
                    );
                    MAX_ADDRESSES_PER_MESSAGE + 1
                ]))
                .await
                .unwrap();
        });
        assert!(matches!(
            client.await.unwrap(),
            Err(P2pError::TooManyAddresses { count })
                if count == MAX_ADDRESSES_PER_MESSAGE + 1
        ));
        server.await.unwrap();
    }

    #[test]
    fn full_block_ibd_requires_network_and_witness_services() {
        let (stream, _) = duplex(64);
        let session = PeerSession::new(
            PeerTransport::V1(V1Transport::new(stream, Network::Regtest.magic())),
            version(1),
        );
        assert!(matches!(
            session.ensure_full_witness_block_relay(),
            Err(P2pError::MissingServices { .. })
        ));

        let (stream, _) = duplex(64);
        let mut remote = version(2);
        remote.services = ServiceFlags::NETWORK | ServiceFlags::WITNESS;
        let session = PeerSession::new(
            PeerTransport::V1(V1Transport::new(stream, Network::Regtest.magic())),
            remote,
        );
        session.ensure_full_witness_block_relay().unwrap();
    }

    #[tokio::test]
    async fn block_batch_restores_request_order_from_out_of_order_peer() {
        let (client_stream, server_stream) = duplex(16 * 1024);
        let first = bitcoin::blockdata::constants::genesis_block(Network::Regtest);
        let second = bitcoin::blockdata::constants::genesis_block(Network::Bitcoin);
        let expected = [first.block_hash(), second.block_hash()];
        let expected_payload_bytes =
            u64::try_from(serialize(&first).len() + serialize(&second).len()).unwrap();
        let client = tokio::spawn(async move {
            let mut session = PeerSession::new(
                PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
                version(1),
            );
            session.request_witness_blocks(&expected).await.unwrap();
            let blocks = session.receive_requested_blocks(&expected).await.unwrap();
            (blocks, session.block_transfer_stats())
        });
        let server = tokio::spawn(async move {
            let mut transport = V1Transport::new(server_stream, Network::Regtest.magic());
            assert!(matches!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::GetData(inventory) if inventory.len() == 2
            ));
            transport
                .write_message(NetworkMessage::Block(second))
                .await
                .unwrap();
            transport
                .write_message(NetworkMessage::Block(first))
                .await
                .unwrap();
        });
        let (blocks, stats) = client.await.unwrap();
        assert_eq!(blocks[0].block_hash(), expected[0]);
        assert_eq!(blocks[1].block_hash(), expected[1]);
        assert_eq!(stats.payload_bytes, expected_payload_bytes);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn pipelined_block_batches_share_one_ordered_response_window() {
        let (client_stream, server_stream) = duplex(256 * 1024);
        let blocks = (0..17_u32)
            .map(|nonce| {
                let mut block = bitcoin::blockdata::constants::genesis_block(Network::Regtest);
                block.header.nonce = nonce;
                block
            })
            .collect::<Vec<_>>();
        let expected = blocks
            .iter()
            .map(bitcoin::Block::block_hash)
            .collect::<Vec<_>>();
        let client_expected = expected.clone();
        let client = tokio::spawn(async move {
            let mut session = PeerSession::new(
                PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
                version(1),
            );
            for request in client_expected.chunks(MAX_BLOCKS_IN_FLIGHT) {
                session.request_witness_blocks(request).await.unwrap();
            }
            session
                .receive_pipelined_blocks_with_candidates(&client_expected, &[])
                .await
                .unwrap()
        });
        let server = tokio::spawn(async move {
            let mut transport = V1Transport::new(server_stream, Network::Regtest.magic());
            for expected_len in [MAX_BLOCKS_IN_FLIGHT, 1] {
                assert!(matches!(
                    transport.read_message().await.unwrap().into_payload(),
                    NetworkMessage::GetData(inventory) if inventory.len() == expected_len
                ));
            }
            for block in blocks.into_iter().rev() {
                transport
                    .write_message(NetworkMessage::Block(block))
                    .await
                    .unwrap();
            }
        });
        let received = client.await.unwrap();
        assert_eq!(
            received
                .iter()
                .map(bitcoin::Block::block_hash)
                .collect::<Vec<_>>(),
            expected
        );
        server.await.unwrap();
    }

    #[tokio::test]
    async fn negotiated_compact_block_requests_only_missing_transactions() {
        let (client_stream, server_stream) = duplex(32 * 1024);
        let block = compact_test_block();
        let block_hash = block.block_hash();
        let compact = CmpctBlock {
            compact_block: HeaderAndShortIds::from_block(&block, 50, 2, &[]).unwrap(),
        };
        let response = BlockTxn {
            transactions: BlockTransactions {
                block_hash,
                transactions: vec![block.txdata[1].clone()],
            },
        };
        let expected_payload_bytes =
            u64::try_from(serialize(&compact).len() + serialize(&response).len()).unwrap();
        let expected_block = block.clone();
        let client = tokio::spawn(async move {
            let mut remote = version(1);
            remote.version = SENDCMPCT_VERSION;
            let mut session = PeerSession::new(
                PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
                remote,
            );
            session.negotiate_compact_block_relay().await.unwrap();
            assert!(matches!(
                session.read_message().await.unwrap(),
                NetworkMessage::SendCmpct(SendCmpct {
                    version: COMPACT_BLOCK_VERSION,
                    ..
                })
            ));
            assert_eq!(session.compact_block_version(), Some(COMPACT_BLOCK_VERSION));
            session.request_blocks(&[block_hash]).await.unwrap();
            let received = session.receive_requested_block(block_hash).await.unwrap();
            (received, session.block_transfer_stats())
        });
        let server = tokio::spawn(async move {
            let mut transport = V1Transport::new(server_stream, Network::Regtest.magic());
            assert!(matches!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::SendCmpct(_)
            ));
            transport
                .write_message(NetworkMessage::SendCmpct(SendCmpct {
                    send_compact: false,
                    version: COMPACT_BLOCK_VERSION,
                }))
                .await
                .unwrap();
            assert!(matches!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::GetData(inventory)
                    if inventory == vec![Inventory::CompactBlock(block_hash)]
            ));
            transport
                .write_message(NetworkMessage::CmpctBlock(compact))
                .await
                .unwrap();
            let NetworkMessage::GetBlockTxn(request) =
                transport.read_message().await.unwrap().into_payload()
            else {
                panic!("expected getblocktxn");
            };
            assert_eq!(request.txs_request.block_hash, block_hash);
            assert_eq!(request.txs_request.indexes, vec![1]);
            transport
                .write_message(NetworkMessage::BlockTxn(response))
                .await
                .unwrap();
        });
        let (received, stats) = client.await.unwrap();
        assert_eq!(received, expected_block);
        assert_eq!(stats.payload_bytes, expected_payload_bytes);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn compact_block_candidate_mismatch_falls_back_to_full_witness_block() {
        let (client_stream, server_stream) = duplex(32 * 1024);
        let block = compact_test_block();
        let block_hash = block.block_hash();
        let mut wrong = block.txdata[1].clone();
        wrong.output[0].value = Amount::from_sat(wrong.output[0].value.to_sat() - 1);
        let mut compact = HeaderAndShortIds::from_block(&block, 51, 2, &[]).unwrap();
        let keys = ShortId::calculate_siphash_keys(&compact.header, compact.nonce);
        compact.short_ids[0] =
            ShortId::with_siphash_keys(&wrong.compute_wtxid().to_raw_hash(), keys);
        let compact = CmpctBlock {
            compact_block: compact,
        };
        let expected_block = block.clone();
        let client = tokio::spawn(async move {
            let mut session = PeerSession::new(
                PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
                version(1),
            );
            session.compact_block_version = Some(COMPACT_BLOCK_VERSION);
            session.request_blocks(&[block_hash]).await.unwrap();
            session
                .receive_requested_blocks_with_candidates(&[block_hash], &[wrong])
                .await
                .unwrap()
                .remove(0)
        });
        let server = tokio::spawn(async move {
            let mut transport = V1Transport::new(server_stream, Network::Regtest.magic());
            assert!(matches!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::GetData(inventory)
                    if inventory == vec![Inventory::CompactBlock(block_hash)]
            ));
            transport
                .write_message(NetworkMessage::CmpctBlock(compact))
                .await
                .unwrap();
            assert!(matches!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::GetData(inventory)
                    if inventory == vec![Inventory::WitnessBlock(block_hash)]
            ));
            transport
                .write_message(NetworkMessage::Block(block))
                .await
                .unwrap();
        });
        assert_eq!(client.await.unwrap(), expected_block);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn compact_response_is_rejected_for_a_full_witness_request() {
        let (client_stream, server_stream) = duplex(16 * 1024);
        let block = compact_test_block();
        let block_hash = block.block_hash();
        let client = tokio::spawn(async move {
            let mut session = PeerSession::new(
                PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
                version(1),
            );
            session.request_witness_blocks(&[block_hash]).await.unwrap();
            session.receive_requested_blocks(&[block_hash]).await
        });
        let server = tokio::spawn(async move {
            let mut transport = V1Transport::new(server_stream, Network::Regtest.magic());
            assert!(matches!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::GetData(inventory)
                    if inventory == vec![Inventory::WitnessBlock(block_hash)]
            ));
            transport
                .write_message(NetworkMessage::CmpctBlock(CmpctBlock {
                    compact_block: HeaderAndShortIds::from_block(&block, 52, 2, &[]).unwrap(),
                }))
                .await
                .unwrap();
        });
        assert!(matches!(
            client.await.unwrap(),
            Err(P2pError::UnsolicitedBlock(actual)) if actual == block_hash
        ));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn block_request_rejects_oversize_and_duplicates_before_writing() {
        let (client_stream, _) = duplex(64);
        let mut session = PeerSession::new(
            PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
            version(1),
        );
        let hash = bitcoin::blockdata::constants::genesis_block(Network::Regtest).block_hash();
        assert!(matches!(
            session
                .request_witness_blocks(&[hash; MAX_BLOCKS_IN_FLIGHT + 1])
                .await,
            Err(P2pError::TooManyBlockRequests { .. })
        ));
        assert!(matches!(
            session.request_witness_blocks(&[hash, hash]).await,
            Err(P2pError::DuplicateBlockRequest(duplicate)) if duplicate == hash
        ));
    }

    #[tokio::test]
    async fn block_batch_rejects_unsolicited_and_notfound_responses() {
        let expected = bitcoin::blockdata::constants::genesis_block(Network::Regtest);
        let unsolicited = bitcoin::blockdata::constants::genesis_block(Network::Bitcoin);
        let expected_hash = expected.block_hash();
        let unsolicited_hash = unsolicited.block_hash();
        let (client_stream, server_stream) = duplex(16 * 1024);
        let client = tokio::spawn(async move {
            let mut session = PeerSession::new(
                PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
                version(1),
            );
            let result = session.receive_requested_blocks(&[expected_hash]).await;
            (result, session.block_transfer_stats())
        });
        let server = tokio::spawn(async move {
            let mut transport = V1Transport::new(server_stream, Network::Regtest.magic());
            transport
                .write_message(NetworkMessage::Block(unsolicited))
                .await
                .unwrap();
        });
        let (result, stats) = client.await.unwrap();
        assert!(matches!(
            result,
            Err(P2pError::UnsolicitedBlock(actual)) if actual == unsolicited_hash
        ));
        assert_eq!(stats, BlockTransferStats::default());
        server.await.unwrap();

        let (client_stream, server_stream) = duplex(4096);
        let client = tokio::spawn(async move {
            let mut session = PeerSession::new(
                PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
                version(1),
            );
            let result = session.receive_requested_blocks(&[expected_hash]).await;
            (result, session.block_transfer_stats())
        });
        let server = tokio::spawn(async move {
            let mut transport = V1Transport::new(server_stream, Network::Regtest.magic());
            transport
                .write_message(NetworkMessage::NotFound(vec![Inventory::WitnessBlock(
                    expected_hash,
                )]))
                .await
                .unwrap();
        });
        let (result, stats) = client.await.unwrap();
        assert!(matches!(
            result,
            Err(P2pError::BlockNotFound(actual)) if actual == expected_hash
        ));
        assert_eq!(stats, BlockTransferStats::default());
        server.await.unwrap();
    }

    #[tokio::test]
    async fn block_wait_retains_unsolicited_transactions_for_admission() {
        let expected = bitcoin::blockdata::constants::genesis_block(Network::Regtest);
        let expected_hash = expected.block_hash();
        let transaction =
            bitcoin::blockdata::constants::genesis_block(Network::Bitcoin).txdata[0].clone();
        let retained = transaction.clone();
        let (client_stream, server_stream) = duplex(32 * 1024);
        let client = tokio::spawn(async move {
            let mut session = PeerSession::new(
                PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
                version(1),
            );
            let block = session
                .receive_requested_block(expected_hash)
                .await
                .unwrap();
            (block, session.take_pending_transactions())
        });
        let server = tokio::spawn(async move {
            let mut transport = V1Transport::new(server_stream, Network::Regtest.magic());
            transport
                .write_message(NetworkMessage::Tx(transaction))
                .await
                .unwrap();
            transport
                .write_message(NetworkMessage::Block(expected))
                .await
                .unwrap();
        });

        let (block, transactions) = client.await.unwrap();
        assert_eq!(block.block_hash(), expected_hash);
        assert_eq!(transactions, vec![retained]);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn header_response_rejects_more_than_protocol_maximum() {
        let (client_stream, server_stream) = duplex(512 * 1024);
        let client = tokio::spawn(async move {
            let mut session = PeerSession::new(
                PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
                version(1),
            );
            session.receive_headers().await
        });
        let server = tokio::spawn(async move {
            let mut transport = V1Transport::new(server_stream, Network::Regtest.magic());
            let header = bitcoin::blockdata::constants::genesis_block(Network::Regtest).header;
            transport
                .write_message(NetworkMessage::Headers(vec![
                    header;
                    MAX_HEADERS_PER_RESPONSE + 1
                ]))
                .await
                .unwrap();
        });
        assert!(matches!(
            client.await.unwrap(),
            Err(P2pError::TooManyHeaders { count }) if count == MAX_HEADERS_PER_RESPONSE + 1
        ));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn header_wait_retains_unsolicited_transactions_for_admission() {
        let (client_stream, server_stream) = duplex(16 * 1024);
        let transaction =
            bitcoin::blockdata::constants::genesis_block(Network::Regtest).txdata[0].clone();
        let expected = transaction.clone();
        let client = tokio::spawn(async move {
            let mut session = PeerSession::new(
                PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
                version(1),
            );
            let headers = session.receive_headers().await.unwrap();
            (headers, session.take_pending_transactions())
        });
        let server = tokio::spawn(async move {
            let mut transport = V1Transport::new(server_stream, Network::Regtest.magic());
            transport
                .write_message(NetworkMessage::Tx(transaction))
                .await
                .unwrap();
            transport
                .write_message(NetworkMessage::Headers(Vec::new()))
                .await
                .unwrap();
        });

        let (headers, transactions) = client.await.unwrap();
        assert!(headers.is_empty());
        assert_eq!(transactions, vec![expected]);
        server.await.unwrap();
    }

    #[test]
    fn pending_transaction_queue_drops_oldest_and_rejects_oversized_entries() {
        let (stream, _peer) = duplex(64);
        let mut session = PeerSession::new(
            PeerTransport::V1(V1Transport::new(stream, Network::Regtest.magic())),
            version(1),
        );
        let template =
            bitcoin::blockdata::constants::genesis_block(Network::Regtest).txdata[0].clone();
        session.retain_pending_transaction(
            template.clone(),
            MAX_PENDING_TRANSACTION_BYTES.saturating_add(1),
        );
        assert!(session.take_pending_transactions().is_empty());

        let values = (0..MAX_PENDING_TRANSACTIONS + 2)
            .map(|offset| template.output[0].value.to_sat() - u64::try_from(offset).unwrap())
            .collect::<Vec<_>>();
        for value in &values {
            let mut transaction = template.clone();
            transaction.output[0].value = Amount::from_sat(*value);
            let payload_len = serialize(&transaction).len();
            session.retain_pending_transaction(transaction, payload_len);
        }

        let retained = session.take_pending_transactions();
        assert_eq!(retained.len(), MAX_PENDING_TRANSACTIONS);
        assert_eq!(retained[0].output[0].value.to_sat(), values[2]);
        assert_eq!(
            retained.last().unwrap().output[0].value.to_sat(),
            *values.last().unwrap()
        );
        assert_eq!(session.pending_transaction_bytes, 0);
    }

    #[tokio::test]
    async fn keepalive_pings_consume_the_bounded_response_budget() {
        let (client_stream, server_stream) = duplex(16 * 1024);
        let client = tokio::spawn(async move {
            let mut session = PeerSession::new(
                PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
                version(1),
            );
            session.receive_headers().await
        });
        let server = tokio::spawn(async move {
            let mut transport = V1Transport::new(server_stream, Network::Regtest.magic());
            for nonce in 0..u64::try_from(MAX_RESPONSE_MESSAGES).unwrap() {
                transport
                    .write_message(NetworkMessage::Ping(nonce))
                    .await
                    .unwrap();
                assert!(matches!(
                    transport.read_message().await.unwrap().into_payload(),
                    NetworkMessage::Pong(received) if received == nonce
                ));
            }
        });

        assert!(matches!(
            client.await.unwrap(),
            Err(P2pError::HeadersResponseIncomplete)
        ));
        server.await.unwrap();
    }

    #[test]
    fn all_post_handshake_vector_commands_enforce_protocol_limits() {
        let hash = BlockHash::all_zeros();
        for (message, command) in [
            (
                NetworkMessage::Inv(vec![Inventory::Block(hash); MAX_INVENTORY_ENTRIES + 1]),
                "inv",
            ),
            (
                NetworkMessage::GetData(vec![Inventory::Block(hash); MAX_INVENTORY_ENTRIES + 1]),
                "getdata",
            ),
            (
                NetworkMessage::NotFound(vec![Inventory::Block(hash); MAX_INVENTORY_ENTRIES + 1]),
                "notfound",
            ),
        ] {
            assert!(matches!(
                validate_post_handshake_message(&message),
                Err(P2pError::TooManyInventoryEntries {
                    command: actual,
                    count
                }) if actual == command && count == MAX_INVENTORY_ENTRIES + 1
            ));
        }

        for message in [
            NetworkMessage::GetHeaders(GetHeadersMessage {
                version: PROTOCOL_VERSION,
                locator_hashes: vec![hash; MAX_LOCATOR_HASHES + 1],
                stop_hash: hash,
            }),
            NetworkMessage::GetBlocks(bitcoin::p2p::message_blockdata::GetBlocksMessage::new(
                vec![hash; MAX_LOCATOR_HASHES + 1],
                hash,
            )),
        ] {
            assert!(matches!(
                validate_post_handshake_message(&message),
                Err(P2pError::TooManyRemoteLocatorHashes { count, .. })
                    if count == MAX_LOCATOR_HASHES + 1
            ));
        }
    }

    #[tokio::test]
    async fn active_ping_matches_nonce_and_answers_crossed_keepalive() {
        let (client_stream, server_stream) = duplex(16 * 1024);
        let client = tokio::spawn(async move {
            let mut session = PeerSession::new(
                PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
                version(1),
            );
            session.ping(42).await
        });
        let server = tokio::spawn(async move {
            let mut transport = V1Transport::new(server_stream, Network::Regtest.magic());
            assert!(matches!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::Ping(42)
            ));
            transport
                .write_message(NetworkMessage::Pong(41))
                .await
                .unwrap();
            transport
                .write_message(NetworkMessage::Ping(7))
                .await
                .unwrap();
            assert!(matches!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::Pong(7)
            ));
            transport
                .write_message(NetworkMessage::Pong(42))
                .await
                .unwrap();
        });

        client.await.unwrap().unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn active_ping_preserves_a_headers_announcement() {
        let expected = bitcoin::blockdata::constants::genesis_block(Network::Regtest).header;
        let (client_stream, server_stream) = duplex(16 * 1024);
        let client = tokio::spawn(async move {
            let mut session = PeerSession::new(
                PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
                version(1),
            );
            session.ping(42).await.unwrap();
            let headers = session.receive_headers().await.unwrap();
            (headers, session.pending_message_bytes)
        });
        let server = tokio::spawn(async move {
            let mut transport = V1Transport::new(server_stream, Network::Regtest.magic());
            assert!(matches!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::Ping(42)
            ));
            transport
                .write_message(NetworkMessage::Headers(vec![expected]))
                .await
                .unwrap();
            transport
                .write_message(NetworkMessage::Pong(42))
                .await
                .unwrap();
        });

        assert_eq!(client.await.unwrap(), (vec![expected], 0));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn a_headers_request_replaces_the_announcements_before_it() {
        let first = bitcoin::blockdata::constants::genesis_block(Network::Regtest).header;
        let second = bitcoin::block::Header { nonce: 7, ..first };
        let (client_stream, server_stream) = duplex(16 * 1024);
        let client = tokio::spawn(async move {
            let mut session = PeerSession::new(
                PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
                version(1),
            );
            session.ping(42).await.unwrap();
            let hash = BlockHash::all_zeros();
            session.request_headers(vec![hash], hash).await.unwrap();
            let kept = session.pending_messages.clone();
            assert_eq!(kept, [(NetworkMessage::Addr(Vec::new()), 1)]);
            assert_eq!(session.pending_message_bytes, 1);
            session.receive_headers().await.unwrap()
        });
        let server = tokio::spawn(async move {
            let mut transport = V1Transport::new(server_stream, Network::Regtest.magic());
            for message in [
                NetworkMessage::Headers(vec![first]),
                NetworkMessage::Addr(Vec::new()),
                NetworkMessage::Headers(vec![second]),
                NetworkMessage::Pong(42),
            ] {
                transport.write_message(message).await.unwrap();
            }
            for _ in ["ping", "getheaders"] {
                transport.read_message().await.unwrap();
            }
            let reply = NetworkMessage::Headers(vec![first, second]);
            transport.write_message(reply).await.unwrap();
        });

        assert_eq!(client.await.unwrap(), [first, second]);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn active_ping_caps_retained_payload_bytes() {
        let (client_stream, server_stream) = duplex(5 * 1024 * 1024);
        let client = tokio::spawn(async move {
            let mut session = PeerSession::new(
                PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
                version(1),
            );
            session.ping(42).await
        });
        let server = tokio::spawn(async move {
            let mut transport = V1Transport::new(server_stream, Network::Regtest.magic());
            assert!(matches!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::Ping(42)
            ));
            for _ in 0..2 {
                transport
                    .write_message(NetworkMessage::Alert(vec![0; 2_100_000]))
                    .await
                    .unwrap();
            }
        });

        assert!(matches!(
            client.await.unwrap(),
            Err(P2pError::PendingMessagesTooLarge { bytes, limit })
                if bytes > limit && limit == MAX_PENDING_MESSAGE_BYTES
        ));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn active_ping_has_a_total_frame_budget() {
        let (client_stream, server_stream) = duplex(16 * 1024);
        let client = tokio::spawn(async move {
            let mut session = PeerSession::new(
                PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
                version(1),
            );
            session.ping(42).await
        });
        let server = tokio::spawn(async move {
            let mut transport = V1Transport::new(server_stream, Network::Regtest.magic());
            assert!(matches!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::Ping(42)
            ));
            for nonce in 0..u64::try_from(MAX_RESPONSE_MESSAGES).unwrap() {
                transport
                    .write_message(NetworkMessage::Pong(nonce))
                    .await
                    .unwrap();
            }
        });

        assert!(matches!(
            client.await.unwrap(),
            Err(P2pError::PongResponseIncomplete)
        ));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn headers_first_announcement_preference_uses_bip130_message() {
        let (client_stream, server_stream) = duplex(1024);
        let client = tokio::spawn(async move {
            let mut remote = version(1);
            remote.version = SENDHEADERS_VERSION;
            let mut session = PeerSession::new(
                PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
                remote,
            );
            session.prefer_headers_announcements().await
        });
        let server = tokio::spawn(async move {
            let mut transport = V1Transport::new(server_stream, Network::Regtest.magic());
            assert!(matches!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::SendHeaders
            ));
        });

        client.await.unwrap().unwrap();
        server.await.unwrap();

        let (client_stream, mut server_stream) = duplex(1024);
        let mut remote = version(1);
        remote.version = SENDHEADERS_VERSION - 1;
        let mut session = PeerSession::new(
            PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
            remote,
        );
        session.prefer_headers_announcements().await.unwrap();
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_millis(10),
                server_stream.read_u8()
            )
            .await
            .is_err()
        );
    }

    #[tokio::test]
    async fn compact_block_negotiation_uses_witness_version_without_high_bandwidth() {
        let (client_stream, server_stream) = duplex(1024);
        let client = tokio::spawn(async move {
            let mut remote = version(1);
            remote.version = SENDCMPCT_VERSION;
            let mut session = PeerSession::new(
                PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
                remote,
            );
            session.negotiate_compact_block_relay().await
        });
        let server = tokio::spawn(async move {
            let mut transport = V1Transport::new(server_stream, Network::Regtest.magic());
            let NetworkMessage::SendCmpct(preference) =
                transport.read_message().await.unwrap().into_payload()
            else {
                panic!("expected sendcmpct");
            };
            assert!(!preference.send_compact);
            assert_eq!(preference.version, COMPACT_BLOCK_VERSION);
        });

        client.await.unwrap().unwrap();
        server.await.unwrap();

        let (client_stream, mut server_stream) = duplex(1024);
        let mut remote = version(1);
        remote.version = SENDCMPCT_VERSION - 1;
        let mut session = PeerSession::new(
            PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
            remote,
        );
        session.negotiate_compact_block_relay().await.unwrap();
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_millis(10),
                server_stream.read_u8()
            )
            .await
            .is_err()
        );
    }

    #[tokio::test]
    async fn explicit_local_address_advertisement_preserves_services() {
        let (client_stream, server_stream) = duplex(16 * 1024);
        let client = tokio::spawn(async move {
            let mut session = PeerSession::new(
                PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
                version(1),
            );
            session
                .advertise_address(
                    "1.2.3.4:8333".parse().unwrap(),
                    ServiceFlags::NETWORK_LIMITED | ServiceFlags::WITNESS,
                    123,
                )
                .await
        });
        let server = tokio::spawn(async move {
            let mut transport = V1Transport::new(server_stream, Network::Regtest.magic());
            let NetworkMessage::Addr(addresses) =
                transport.read_message().await.unwrap().into_payload()
            else {
                panic!("expected addr");
            };
            assert_eq!(addresses.len(), 1);
            assert_eq!(addresses[0].0, 123);
            assert_eq!(
                addresses[0].1.socket_addr().unwrap(),
                "1.2.3.4:8333".parse().unwrap()
            );
            assert!(
                addresses[0]
                    .1
                    .services
                    .has(ServiceFlags::NETWORK_LIMITED | ServiceFlags::WITNESS)
            );
        });
        client.await.unwrap().unwrap();
        server.await.unwrap();

        let (client_stream, server_stream) = duplex(16 * 1024);
        let client = tokio::spawn(async move {
            let mut session = PeerSession::new(
                PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
                version(1),
            );
            session.transport.note_peer_addrv2();
            session
                .advertise_address(
                    "[2001:4860:4860::8888]:8333".parse().unwrap(),
                    ServiceFlags::NETWORK_LIMITED,
                    124,
                )
                .await
        });
        let server = tokio::spawn(async move {
            let mut transport = V1Transport::new(server_stream, Network::Regtest.magic());
            let NetworkMessage::AddrV2(addresses) =
                transport.read_message().await.unwrap().into_payload()
            else {
                panic!("expected addrv2");
            };
            assert_eq!(addresses.len(), 1);
            assert_eq!(addresses[0].time, 124);
            assert_eq!(addresses[0].port, 8333);
            assert_eq!(
                addresses[0].addr,
                AddrV2::Ipv6("2001:4860:4860::8888".parse().unwrap())
            );
            assert!(addresses[0].services.has(ServiceFlags::NETWORK_LIMITED));
        });
        client.await.unwrap().unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn transaction_broadcast_is_bounded_and_uses_tx_message() {
        let coinbase =
            bitcoin::blockdata::constants::genesis_block(Network::Regtest).txdata[0].clone();
        let mut transaction = coinbase.clone();
        transaction.input[0].previous_output.vout = 0;

        let (client_stream, server_stream) = duplex(1024 * 1024);
        let expected = transaction.clone();
        let client = tokio::spawn(async move {
            let mut session = PeerSession::new(
                PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
                version(1),
            );
            session.broadcast_transaction(&transaction).await
        });
        let server = tokio::spawn(async move {
            let mut transport = V1Transport::new(server_stream, Network::Regtest.magic());
            assert_eq!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::Tx(expected)
            );
        });
        client.await.unwrap().unwrap();
        server.await.unwrap();

        let (client_stream, mut server_stream) = duplex(64);
        let mut session = PeerSession::new(
            PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
            version(1),
        );
        assert!(matches!(
            session.broadcast_transaction(&coinbase).await,
            Err(P2pError::OutboundCoinbaseTransaction)
        ));

        let mut oversized = coinbase;
        oversized.input[0].previous_output.vout = 0;
        oversized.input[0].script_sig = bitcoin::ScriptBuf::from_bytes(vec![0; 100_001]);
        assert!(matches!(
            session.broadcast_transaction(&oversized).await,
            Err(P2pError::OutboundTransactionTooHeavy { .. })
        ));
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_millis(10),
                server_stream.read_u8()
            )
            .await
            .is_err()
        );
    }

    #[tokio::test]
    async fn legacy_transaction_relay_announces_txid_and_serves_witness_request() {
        let transaction = relay_test_transaction();
        let txid = transaction.compute_txid();
        let relay = relay_entry(transaction.clone());
        let (client_stream, server_stream) = duplex(1024 * 1024);
        let expected = transaction.clone();
        let client = tokio::spawn(async move {
            let mut session = PeerSession::new(
                PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
                version(1),
            );
            session.relay_transaction(&relay, 41).await
        });
        let server = tokio::spawn(async move {
            let mut transport = V1Transport::new(server_stream, Network::Regtest.magic());
            assert_eq!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::Inv(vec![Inventory::Transaction(txid)])
            );
            assert_eq!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::Ping(41)
            );
            transport
                .write_message(NetworkMessage::GetData(vec![
                    Inventory::WitnessTransaction(txid),
                ]))
                .await
                .unwrap();
            assert_eq!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::Tx(expected)
            );
            transport
                .write_message(NetworkMessage::Pong(41))
                .await
                .unwrap();
        });

        client.await.unwrap().unwrap();
        server.await.unwrap();
    }

    #[test]
    fn announced_transaction_index_tracks_aliases_replacement_and_fifo_eviction() {
        let (client_stream, _server_stream) = duplex(64);
        let mut session = PeerSession::new(
            PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
            version(1),
        );
        let mut retained = Vec::new();
        for index in 0..=MAX_ANNOUNCED_TRANSACTIONS {
            let mut transaction = relay_test_transaction();
            transaction.output[0].value = Amount::from_sat(
                transaction.output[0]
                    .value
                    .to_sat()
                    .saturating_sub(u64::try_from(index).unwrap()),
            );
            let inventory = Inventory::Transaction(transaction.compute_txid());
            let payload_len = serialize(&transaction).len();
            session.retain_announced_transaction(inventory, transaction.clone(), payload_len);
            retained.push((inventory, transaction, payload_len));
        }

        assert_eq!(
            session.announced_transactions.len(),
            MAX_ANNOUNCED_TRANSACTIONS
        );
        assert!(
            !session
                .announced_transaction_index
                .contains_key(&retained[0].0)
        );
        let (last_inventory, last_transaction, last_payload_len) =
            retained.last().cloned().unwrap();
        let Inventory::Transaction(last_txid) = last_inventory else {
            panic!("fixture uses legacy transaction inventory");
        };
        assert!(
            session
                .announced_transaction_index
                .contains_key(&Inventory::Transaction(last_txid))
        );
        assert!(
            session
                .announced_transaction_index
                .contains_key(&Inventory::WitnessTransaction(last_txid))
        );
        assert_eq!(
            session.announced_transaction_index.len(),
            MAX_ANNOUNCED_TRANSACTIONS * 2
        );

        let bytes_before = session.announced_transaction_bytes;
        session.retain_announced_transaction(last_inventory, last_transaction, last_payload_len);
        assert_eq!(
            session.announced_transactions.len(),
            MAX_ANNOUNCED_TRANSACTIONS
        );
        assert_eq!(session.announced_transaction_bytes, bytes_before);
        assert_eq!(
            session.announced_transaction_index.len(),
            MAX_ANNOUNCED_TRANSACTIONS * 2
        );
    }

    #[tokio::test]
    async fn wtxid_relay_services_getdata_and_preserves_crossed_messages() {
        let transaction = relay_test_transaction();
        let relay = relay_entry(transaction.clone());
        let inventory = Inventory::WTx(transaction.compute_wtxid());
        let unknown = Inventory::Transaction(bitcoin::Txid::from_byte_array([9; 32]));
        let expected = transaction.clone();
        let (client_stream, server_stream) = duplex(1024 * 1024);
        let client = tokio::spawn(async move {
            let mut transport = V1Transport::new(client_stream, Network::Regtest.magic());
            transport.peer_wtxid_relay = true;
            let mut session = PeerSession::new(PeerTransport::V1(transport), version(1));
            session.relay_transaction(&relay, 42).await.unwrap();
            session.read_message().await.unwrap()
        });
        let server = tokio::spawn(async move {
            let mut transport = V1Transport::new(server_stream, Network::Regtest.magic());
            assert_eq!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::Inv(vec![inventory])
            );
            assert_eq!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::Ping(42)
            );
            transport
                .write_message(NetworkMessage::Headers(Vec::new()))
                .await
                .unwrap();
            transport
                .write_message(NetworkMessage::GetData(vec![inventory, unknown]))
                .await
                .unwrap();
            assert_eq!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::Tx(expected)
            );
            assert_eq!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::NotFound(vec![unknown])
            );
            transport
                .write_message(NetworkMessage::Pong(42))
                .await
                .unwrap();
        });

        assert_eq!(client.await.unwrap(), NetworkMessage::Headers(Vec::new()));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn uninterested_peer_completes_relay_and_duplicate_inv_is_suppressed() {
        let transaction = relay_test_transaction();
        let relay = relay_entry(transaction.clone());
        let inventory = Inventory::Transaction(transaction.compute_txid());
        let (client_stream, server_stream) = duplex(1024 * 1024);
        let client = tokio::spawn(async move {
            let mut session = PeerSession::new(
                PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
                version(1),
            );
            session.relay_transaction(&relay, 43).await.unwrap();
            session.relay_transaction(&relay, 44).await
        });
        let server = tokio::spawn(async move {
            let mut transport = V1Transport::new(server_stream, Network::Regtest.magic());
            assert_eq!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::Inv(vec![inventory])
            );
            assert_eq!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::Ping(43)
            );
            transport
                .write_message(NetworkMessage::Pong(43))
                .await
                .unwrap();
            assert_eq!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::Ping(44)
            );
            transport
                .write_message(NetworkMessage::Pong(44))
                .await
                .unwrap();
        });

        client.await.unwrap().unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn bip133_filter_tracks_valid_updates_and_skips_low_fee_inventory() {
        let transaction = relay_test_transaction();
        let inventory = Inventory::Transaction(transaction.compute_txid());
        let relay = TransactionRelay {
            fee_sats: Some(u64::try_from(transaction.vsize()).unwrap()),
            policy_vsize: transaction.vsize(),
            transaction,
        };
        let mut unknown_fee_transaction = relay_test_transaction();
        unknown_fee_transaction.output[0].value = Amount::from_sat(
            unknown_fee_transaction.output[0]
                .value
                .to_sat()
                .saturating_sub(1),
        );
        let unknown_fee_inventory = Inventory::Transaction(unknown_fee_transaction.compute_txid());
        let unknown_fee_relay = TransactionRelay {
            policy_vsize: unknown_fee_transaction.vsize(),
            transaction: unknown_fee_transaction,
            fee_sats: None,
        };
        let (client_stream, server_stream) = duplex(1024 * 1024);
        let client = tokio::spawn(async move {
            let mut remote = version(1);
            remote.version = FEEFILTER_VERSION;
            let mut session = PeerSession::new(
                PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
                remote,
            );
            session.ping(60).await.unwrap();
            assert_eq!(session.fee_filter_sat_kvb(), 2_000);

            session.relay_transaction(&relay, 61).await.unwrap();
            assert_eq!(session.fee_filter_sat_kvb(), 1_000);
            session.relay_transaction(&relay, 62).await.unwrap();
            session
                .relay_transaction(&unknown_fee_relay, 63)
                .await
                .unwrap();
        });
        let server = tokio::spawn(async move {
            let mut transport = V1Transport::new(server_stream, Network::Regtest.magic());
            assert_eq!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::Ping(60)
            );
            transport
                .write_message(NetworkMessage::FeeFilter(2_000))
                .await
                .unwrap();
            transport
                .write_message(NetworkMessage::Pong(60))
                .await
                .unwrap();

            assert_eq!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::Ping(61)
            );
            transport
                .write_message(NetworkMessage::FeeFilter(-1))
                .await
                .unwrap();
            transport
                .write_message(NetworkMessage::FeeFilter(MAX_MONEY_SATS + 1))
                .await
                .unwrap();
            transport
                .write_message(NetworkMessage::FeeFilter(1_000))
                .await
                .unwrap();
            transport
                .write_message(NetworkMessage::Pong(61))
                .await
                .unwrap();

            assert_eq!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::Inv(vec![inventory])
            );
            assert_eq!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::Ping(62)
            );
            transport
                .write_message(NetworkMessage::Pong(62))
                .await
                .unwrap();
            assert_eq!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::Inv(vec![unknown_fee_inventory])
            );
            assert_eq!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::Ping(63)
            );
            transport
                .write_message(NetworkMessage::Pong(63))
                .await
                .unwrap();
        });

        client.await.unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn bip35_mempool_applies_feefilter_and_bip339_then_serves_getdata() {
        let low_fee_transaction = relay_test_transaction();
        let mut high_fee_transaction = low_fee_transaction.clone();
        high_fee_transaction.output[0].value = Amount::from_sat(
            high_fee_transaction.output[0]
                .value
                .to_sat()
                .saturating_sub(1),
        );
        let low_fee_inventory = Inventory::WTx(low_fee_transaction.compute_wtxid());
        let high_fee_inventory = Inventory::WTx(high_fee_transaction.compute_wtxid());
        let expected = high_fee_transaction.clone();
        let low_fee_relay = TransactionRelay {
            fee_sats: Some(u64::try_from(low_fee_transaction.vsize()).unwrap()),
            policy_vsize: low_fee_transaction.vsize(),
            transaction: low_fee_transaction,
        };
        let high_fee_relay = relay_entry(high_fee_transaction);
        let source =
            MempoolRelaySource::new(move || vec![low_fee_relay.clone(), high_fee_relay.clone()]);
        let (client_stream, server_stream) = duplex(1024 * 1024);
        let client = tokio::spawn(async move {
            let mut transport = V1Transport::new(client_stream, Network::Regtest.magic());
            transport.peer_wtxid_relay = true;
            let mut remote = version(1);
            remote.version = PROTOCOL_VERSION;
            let mut session = PeerSession::new(PeerTransport::V1(transport), remote);
            session.set_mempool_relay_source(source);
            session.ping(70).await
        });
        let server = tokio::spawn(async move {
            let mut transport = V1Transport::new(server_stream, Network::Regtest.magic());
            assert_eq!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::Ping(70)
            );
            transport
                .write_message(NetworkMessage::FeeFilter(2_000))
                .await
                .unwrap();
            transport
                .write_message(NetworkMessage::MemPool)
                .await
                .unwrap();
            assert_eq!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::Inv(vec![high_fee_inventory])
            );
            transport
                .write_message(NetworkMessage::GetData(vec![
                    high_fee_inventory,
                    low_fee_inventory,
                ]))
                .await
                .unwrap();
            assert_eq!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::Tx(expected)
            );
            assert_eq!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::NotFound(vec![low_fee_inventory])
            );
            transport
                .write_message(NetworkMessage::Pong(70))
                .await
                .unwrap();
        });

        client.await.unwrap().unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn bip35_mempool_uses_a_fresh_bounded_snapshot_for_each_request() {
        let first = relay_test_transaction();
        let mut second = first.clone();
        second.output[0].value =
            Amount::from_sat(second.output[0].value.to_sat().saturating_sub(2));
        let first_inventory = Inventory::Transaction(first.compute_txid());
        let second_inventory = Inventory::Transaction(second.compute_txid());
        let snapshot = Arc::new(std::sync::Mutex::new(vec![relay_entry(first)]));
        let source_snapshot = Arc::clone(&snapshot);
        let source = MempoolRelaySource::new(move || {
            source_snapshot
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone()
        });
        let server_snapshot = Arc::clone(&snapshot);
        let expected = second.clone();
        let (client_stream, server_stream) = duplex(1024 * 1024);
        let client = tokio::spawn(async move {
            let mut remote = version(1);
            remote.version = PROTOCOL_VERSION;
            let mut session = PeerSession::new(
                PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
                remote,
            );
            session.set_mempool_relay_source(source);
            session.ping(71).await
        });
        let server = tokio::spawn(async move {
            let mut transport = V1Transport::new(server_stream, Network::Regtest.magic());
            assert_eq!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::Ping(71)
            );
            transport
                .write_message(NetworkMessage::MemPool)
                .await
                .unwrap();
            assert_eq!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::Inv(vec![first_inventory])
            );
            *server_snapshot
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = vec![relay_entry(second)];
            transport
                .write_message(NetworkMessage::MemPool)
                .await
                .unwrap();
            assert_eq!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::Inv(vec![second_inventory])
            );
            transport
                .write_message(NetworkMessage::GetData(vec![second_inventory]))
                .await
                .unwrap();
            assert_eq!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::Tx(expected)
            );
            transport
                .write_message(NetworkMessage::Pong(71))
                .await
                .unwrap();
        });

        client.await.unwrap().unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn bip35_mempool_inventory_is_hard_bounded() {
        let entries = (0..=MAX_ANNOUNCED_TRANSACTIONS)
            .map(|index| {
                let mut transaction = relay_test_transaction();
                transaction.output[0].value = Amount::from_sat(
                    transaction.output[0]
                        .value
                        .to_sat()
                        .saturating_sub(u64::try_from(index).unwrap()),
                );
                relay_entry(transaction)
            })
            .collect::<Vec<_>>();
        let source = MempoolRelaySource::new(move || entries.clone());
        let (client_stream, server_stream) = duplex(1024 * 1024);
        let client = tokio::spawn(async move {
            let mut remote = version(1);
            remote.version = PROTOCOL_VERSION;
            let mut session = PeerSession::new(
                PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
                remote,
            );
            session.set_mempool_relay_source(source);
            session.ping(72).await
        });
        let server = tokio::spawn(async move {
            let mut transport = V1Transport::new(server_stream, Network::Regtest.magic());
            assert_eq!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::Ping(72)
            );
            transport
                .write_message(NetworkMessage::MemPool)
                .await
                .unwrap();
            let NetworkMessage::Inv(inventory) =
                transport.read_message().await.unwrap().into_payload()
            else {
                panic!("expected mempool inventory");
            };
            assert_eq!(inventory.len(), MAX_ANNOUNCED_TRANSACTIONS);
            transport
                .write_message(NetworkMessage::Pong(72))
                .await
                .unwrap();
        });

        client.await.unwrap().unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn pre_bip35_peer_cannot_trigger_mempool_inventory() {
        let source = MempoolRelaySource::new(|| vec![relay_entry(relay_test_transaction())]);
        let (client_stream, server_stream) = duplex(1024 * 1024);
        let client = tokio::spawn(async move {
            let mut remote = version(1);
            remote.version = MEMPOOL_VERSION - 1;
            let mut session = PeerSession::new(
                PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
                remote,
            );
            session.set_mempool_relay_source(source);
            session.ping(73).await
        });
        let server = tokio::spawn(async move {
            let mut transport = V1Transport::new(server_stream, Network::Regtest.magic());
            assert_eq!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::Ping(73)
            );
            transport
                .write_message(NetworkMessage::MemPool)
                .await
                .unwrap();
            transport
                .write_message(NetworkMessage::Pong(73))
                .await
                .unwrap();
            assert!(!matches!(
                tokio::time::timeout(
                    std::time::Duration::from_millis(10),
                    transport.read_message()
                )
                .await,
                Ok(Ok(_))
            ));
        });

        client.await.unwrap().unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn bip35_empty_or_unattached_mempool_is_silent() {
        for source in [
            None,
            Some(MempoolRelaySource::new(Vec::<TransactionRelay>::new)),
        ] {
            let (client_stream, server_stream) = duplex(1024 * 1024);
            let client = tokio::spawn(async move {
                let mut remote = version(1);
                remote.version = PROTOCOL_VERSION;
                let mut session = PeerSession::new(
                    PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
                    remote,
                );
                if let Some(source) = source {
                    session.set_mempool_relay_source(source);
                }
                session.ping(74).await
            });
            let server = tokio::spawn(async move {
                let mut transport = V1Transport::new(server_stream, Network::Regtest.magic());
                assert_eq!(
                    transport.read_message().await.unwrap().into_payload(),
                    NetworkMessage::Ping(74)
                );
                transport
                    .write_message(NetworkMessage::MemPool)
                    .await
                    .unwrap();
                transport
                    .write_message(NetworkMessage::Pong(74))
                    .await
                    .unwrap();
                assert!(!matches!(
                    tokio::time::timeout(
                        std::time::Duration::from_millis(10),
                        transport.read_message()
                    )
                    .await,
                    Ok(Ok(_))
                ));
            });

            client.await.unwrap().unwrap();
            server.await.unwrap();
        }
    }

    #[tokio::test]
    async fn transaction_relay_rejects_oversized_getdata_before_serving() {
        let transaction = relay_test_transaction();
        let relay = relay_entry(transaction.clone());
        let inventory = Inventory::Transaction(transaction.compute_txid());
        let (client_stream, server_stream) = duplex(4 * 1024 * 1024);
        let client = tokio::spawn(async move {
            let mut session = PeerSession::new(
                PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
                version(1),
            );
            session.relay_transaction(&relay, 45).await
        });
        let server = tokio::spawn(async move {
            let mut transport = V1Transport::new(server_stream, Network::Regtest.magic());
            assert!(matches!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::Inv(_)
            ));
            assert_eq!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::Ping(45)
            );
            transport
                .write_message(NetworkMessage::GetData(vec![
                    inventory;
                    MAX_INVENTORY_ENTRIES + 1
                ]))
                .await
                .unwrap();
        });

        assert!(matches!(
            client.await.unwrap(),
            Err(P2pError::TooManyInventoryEntries {
                command: "getdata",
                count
            }) if count == MAX_INVENTORY_ENTRIES + 1
        ));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn announced_transactions_are_requested_and_crossed_frames_are_preserved() {
        let transaction = relay_test_transaction();
        let requested = Inventory::WTx(transaction.compute_wtxid());
        let missing = Inventory::WTx(bitcoin::Wtxid::from_byte_array([8; 32]));
        let expected = transaction.clone();
        let (client_stream, server_stream) = duplex(1024 * 1024);
        let client = tokio::spawn(async move {
            let mut transport = V1Transport::new(client_stream, Network::Regtest.magic());
            transport.peer_wtxid_relay = true;
            let mut session = PeerSession::new(PeerTransport::V1(transport), version(1));
            session.ping(51).await.unwrap();
            assert_eq!(
                session.take_pending_transaction_inventory(),
                vec![requested, missing]
            );
            let outcome = session
                .request_announced_transactions_detailed(&[requested, missing])
                .await
                .unwrap();
            (
                outcome,
                session.take_pending_transactions(),
                session.read_message().await.unwrap(),
            )
        });
        let server = tokio::spawn(async move {
            let mut transport = V1Transport::new(server_stream, Network::Regtest.magic());
            assert_eq!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::Ping(51)
            );
            transport
                .write_message(NetworkMessage::Inv(vec![requested, missing]))
                .await
                .unwrap();
            transport
                .write_message(NetworkMessage::Pong(51))
                .await
                .unwrap();
            assert_eq!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::GetData(vec![requested, missing])
            );
            transport
                .write_message(NetworkMessage::Headers(Vec::new()))
                .await
                .unwrap();
            transport
                .write_message(NetworkMessage::NotFound(vec![missing]))
                .await
                .unwrap();
            transport
                .write_message(NetworkMessage::Tx(expected))
                .await
                .unwrap();
        });

        let (outcome, transactions, crossed) = client.await.unwrap();
        assert_eq!(
            outcome,
            TransactionRequestOutcome {
                received_transactions: 1,
                received: vec![requested],
                not_found: vec![missing],
            }
        );
        assert_eq!(transactions, vec![transaction]);
        assert_eq!(crossed, NetworkMessage::Headers(Vec::new()));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn transaction_inventory_capture_is_negotiated_unique_and_bounded() {
        let (stream, _) = duplex(64);
        let mut session = PeerSession::new(
            PeerTransport::V1(V1Transport::new(stream, Network::Regtest.magic())),
            version(1),
        );
        let legacy = Inventory::Transaction(bitcoin::Txid::from_byte_array([1; 32]));
        let wtxid = Inventory::WTx(bitcoin::Wtxid::from_byte_array([2; 32]));
        session.retain_transaction_inventory(vec![legacy, legacy, wtxid]);
        assert_eq!(session.take_pending_transaction_inventory(), vec![legacy]);

        session.wtxid_relay = true;
        let entries = (0..=MAX_PENDING_TRANSACTION_INVENTORY)
            .map(|index| {
                let byte = u8::try_from(index).unwrap();
                Inventory::WTx(bitcoin::Wtxid::from_byte_array([byte; 32]))
            })
            .collect::<Vec<_>>();
        session.retain_transaction_inventory(entries.clone());
        assert_eq!(
            session.take_pending_transaction_inventory(),
            entries[1..].to_vec()
        );
    }

    #[tokio::test]
    async fn invalid_transaction_requests_fail_before_writing() {
        let (client_stream, mut server_stream) = duplex(64);
        let mut session = PeerSession::new(
            PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
            version(1),
        );
        let txid = bitcoin::Txid::from_byte_array([3; 32]);
        assert!(matches!(
            session
                .request_announced_transactions(&[
                    Inventory::Transaction(txid),
                    Inventory::Transaction(txid),
                ])
                .await,
            Err(P2pError::DuplicateTransactionRequest(_))
        ));
        assert!(matches!(
            session
                .request_announced_transactions(&[Inventory::Block(BlockHash::all_zeros())])
                .await,
            Err(P2pError::InvalidTransactionRequestInventory(_))
        ));
        assert!(matches!(
            session
                .request_announced_transactions(&vec![
                    Inventory::Transaction(txid);
                    MAX_PENDING_TRANSACTION_INVENTORY + 1
                ])
                .await,
            Err(P2pError::TooManyTransactionRequests { count })
                if count == MAX_PENDING_TRANSACTION_INVENTORY + 1
        ));
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_millis(10),
                server_stream.read_u8()
            )
            .await
            .is_err()
        );
    }

    #[tokio::test]
    async fn transaction_download_caps_aggregate_payload_bytes() {
        let mut first = relay_test_transaction();
        first.input[0].script_sig = bitcoin::ScriptBuf::from_bytes(vec![0; 2_100_000]);
        let mut second = first.clone();
        second.input[0].previous_output.vout = 1;
        let inventory = vec![
            Inventory::Transaction(first.compute_txid()),
            Inventory::Transaction(second.compute_txid()),
        ];
        let expected_inventory = inventory.clone();
        let (client_stream, server_stream) = duplex(10 * 1024 * 1024);
        let client = tokio::spawn(async move {
            let mut session = PeerSession::new(
                PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
                version(1),
            );
            session.request_announced_transactions(&inventory).await
        });
        let server = tokio::spawn(async move {
            let mut transport = V1Transport::new(server_stream, Network::Regtest.magic());
            assert_eq!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::GetData(expected_inventory)
            );
            transport
                .write_message(NetworkMessage::Tx(first))
                .await
                .unwrap();
            transport
                .write_message(NetworkMessage::Tx(second))
                .await
                .unwrap();
        });

        assert!(matches!(
            client.await.unwrap(),
            Err(P2pError::TransactionResponsesTooLarge { bytes, limit })
                if bytes > limit && limit == MAX_PENDING_TRANSACTION_BYTES
        ));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn block_wait_uses_the_same_total_frame_budget() {
        let expected = bitcoin::blockdata::constants::genesis_block(Network::Regtest).block_hash();
        let (client_stream, server_stream) = duplex(16 * 1024);
        let client = tokio::spawn(async move {
            let mut session = PeerSession::new(
                PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
                version(1),
            );
            session.receive_requested_block(expected).await
        });
        let server = tokio::spawn(async move {
            let mut transport = V1Transport::new(server_stream, Network::Regtest.magic());
            for nonce in 0..u64::try_from(MAX_RESPONSE_MESSAGES).unwrap() {
                transport
                    .write_message(NetworkMessage::Ping(nonce))
                    .await
                    .unwrap();
                assert!(matches!(
                    transport.read_message().await.unwrap().into_payload(),
                    NetworkMessage::Pong(received) if received == nonce
                ));
            }
        });

        assert!(matches!(
            client.await.unwrap(),
            Err(P2pError::BlockResponseIncomplete { requested }) if requested == expected
        ));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn response_rejects_version_after_handshake() {
        let (client_stream, server_stream) = duplex(4096);
        let client = tokio::spawn(async move {
            let mut session = PeerSession::new(
                PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
                version(1),
            );
            session.receive_headers().await
        });
        let server = tokio::spawn(async move {
            let mut transport = V1Transport::new(server_stream, Network::Regtest.magic());
            transport
                .write_message(NetworkMessage::Version(version(2)))
                .await
                .unwrap();
        });

        assert!(matches!(
            client.await.unwrap(),
            Err(P2pError::PostHandshakeVersion)
        ));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn handshake_rejects_obsolete_protocol_versions() {
        let (client_stream, server_stream) = duplex(4096);
        let client = tokio::spawn(async move {
            let mut client = V1Transport::new(client_stream, Network::Regtest.magic());
            client.handshake(version(1)).await
        });
        let server = tokio::spawn(async move {
            let mut server = V1Transport::new(server_stream, Network::Regtest.magic());
            server.read_message().await.unwrap();
            let mut obsolete = version(2);
            obsolete.version = MIN_PEER_PROTOCOL_VERSION - 1;
            server
                .write_message(NetworkMessage::Version(obsolete))
                .await
                .unwrap();
        });
        assert!(matches!(
            client.await.unwrap(),
            Err(P2pError::ObsoleteVersion { .. })
        ));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn handshake_rejects_oversized_remote_and_local_user_agents() {
        validate_user_agent(&"x".repeat(MAX_USER_AGENT_LEN)).unwrap();

        let (client_stream, server_stream) = duplex(4096);
        let client = tokio::spawn(async move {
            let mut client = V1Transport::new(client_stream, Network::Regtest.magic());
            client.handshake(version(1)).await
        });
        let server = tokio::spawn(async move {
            let mut server = V1Transport::new(server_stream, Network::Regtest.magic());
            server.read_message().await.unwrap();
            let mut oversized = version(2);
            oversized.user_agent = "x".repeat(MAX_USER_AGENT_LEN + 1);
            server
                .write_message(NetworkMessage::Version(oversized))
                .await
                .unwrap();
        });
        assert!(matches!(
            client.await.unwrap(),
            Err(P2pError::OversizeUserAgent {
                length,
                limit: MAX_USER_AGENT_LEN
            }) if length == MAX_USER_AGENT_LEN + 1
        ));
        server.await.unwrap();

        let result = connect_outbound(
            "127.0.0.1:1".parse().unwrap(),
            Network::Regtest.magic(),
            3,
            "x".repeat(MAX_USER_AGENT_LEN + 1),
            0,
        )
        .await;
        assert!(matches!(
            result,
            Err(P2pError::OversizeUserAgent {
                length,
                limit: MAX_USER_AGENT_LEN
            }) if length == MAX_USER_AGENT_LEN + 1
        ));
    }

    #[tokio::test]
    async fn getheaders_rejects_oversized_locator_before_writing() {
        let (client_stream, _) = duplex(64);
        let mut session = PeerSession::new(
            PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
            version(1),
        );
        let result = session
            .request_headers(
                vec![BlockHash::all_zeros(); MAX_LOCATOR_HASHES + 1],
                BlockHash::all_zeros(),
            )
            .await;
        assert!(matches!(
            result,
            Err(P2pError::TooManyLocatorHashes { count }) if count == MAX_LOCATOR_HASHES + 1
        ));
    }

    #[tokio::test]
    async fn tcp_session_handshakes_then_requests_headers() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let remote = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let block = bitcoin::blockdata::constants::genesis_block(Network::Regtest);
            let block_hash = block.block_hash();
            let (stream, _) = listener.accept().await.unwrap();
            let mut server = V1Transport::new(stream, Network::Regtest.magic());
            assert!(matches!(
                server.read_message().await.unwrap().into_payload(),
                NetworkMessage::Version(_)
            ));
            server
                .write_message(NetworkMessage::Version(version(4)))
                .await
                .unwrap();
            assert!(matches!(
                server.read_message().await.unwrap().into_payload(),
                NetworkMessage::Verack
            ));
            server.write_message(NetworkMessage::Verack).await.unwrap();
            match server.read_message().await.unwrap().into_payload() {
                NetworkMessage::GetHeaders(request) => {
                    assert_eq!(request.version, PROTOCOL_VERSION);
                    assert_eq!(request.locator_hashes, vec![BlockHash::all_zeros()]);
                    assert_eq!(request.stop_hash, BlockHash::all_zeros());
                    server
                        .write_message(NetworkMessage::SendHeaders)
                        .await
                        .unwrap();
                    server
                        .write_message(NetworkMessage::Ping(42))
                        .await
                        .unwrap();
                    assert!(matches!(
                        server.read_message().await.unwrap().into_payload(),
                        NetworkMessage::Pong(42)
                    ));
                    server
                        .write_message(NetworkMessage::Headers(Vec::new()))
                        .await
                        .unwrap();
                }
                message => panic!("expected getheaders, got {message:?}"),
            }
            match server.read_message().await.unwrap().into_payload() {
                NetworkMessage::GetData(inventory) => {
                    assert_eq!(inventory, vec![Inventory::WitnessBlock(block_hash)]);
                }
                message => panic!("expected getdata, got {message:?}"),
            }
            server
                .write_message(NetworkMessage::Block(block))
                .await
                .unwrap();
        });

        let mut client = connect_outbound(
            remote,
            Network::Regtest.magic(),
            3,
            "/rbtcd:test/".to_owned(),
            0,
        )
        .await
        .unwrap();
        assert_eq!(client.remote_version().nonce, 4);
        client
            .request_headers(vec![BlockHash::all_zeros()], BlockHash::all_zeros())
            .await
            .unwrap();
        assert!(client.receive_headers().await.unwrap().is_empty());
        let block_hash =
            bitcoin::blockdata::constants::genesis_block(Network::Regtest).block_hash();
        client.request_witness_blocks(&[block_hash]).await.unwrap();
        assert_eq!(
            client
                .receive_requested_block(block_hash)
                .await
                .unwrap()
                .block_hash(),
            block_hash
        );
        server.await.unwrap();
    }

    #[tokio::test]
    async fn socks5_connection_uses_ip_literal_and_completes_handshake() {
        let target_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target = target_listener.local_addr().unwrap();
        let target_server = tokio::spawn(async move {
            let (stream, _) = target_listener.accept().await.unwrap();
            let mut transport = V1Transport::new(stream, Network::Regtest.magic());
            assert!(matches!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::Version(_)
            ));
            transport
                .write_message(NetworkMessage::Version(version(77)))
                .await
                .unwrap();
            assert!(matches!(
                transport.read_message().await.unwrap().into_payload(),
                NetworkMessage::Verack
            ));
            transport
                .write_message(NetworkMessage::Verack)
                .await
                .unwrap();
        });

        let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy = proxy_listener.local_addr().unwrap();
        let proxy_server = tokio::spawn(async move {
            let (mut client, _) = proxy_listener.accept().await.unwrap();
            let mut greeting = [0_u8; 3];
            client.read_exact(&mut greeting).await.unwrap();
            assert_eq!(greeting, [5, 1, 0]);
            client.write_all(&[5, 0]).await.unwrap();
            let mut request = [0_u8; 10];
            client.read_exact(&mut request).await.unwrap();
            assert_eq!(&request[..4], &[5, 1, 0, 1]);
            assert_eq!(
                &request[4..8],
                &target
                    .ip()
                    .to_string()
                    .parse::<std::net::Ipv4Addr>()
                    .unwrap()
                    .octets()
            );
            assert_eq!(u16::from_be_bytes([request[8], request[9]]), target.port());
            let mut upstream = TcpStream::connect(target).await.unwrap();
            client
                .write_all(&[5, 0, 0, 1, 0, 0, 0, 0, 0, 0])
                .await
                .unwrap();
            tokio::io::copy_bidirectional(&mut client, &mut upstream)
                .await
                .unwrap();
        });

        let client = connect_outbound_via_socks5(
            proxy,
            target,
            Network::Regtest.magic(),
            76,
            "/rbtcd:socks-test/".to_owned(),
            0,
        )
        .await
        .unwrap();
        assert_eq!(client.remote_version().nonce, 77);
        drop(client);
        target_server.await.unwrap();
        proxy_server.await.unwrap();
    }

    #[tokio::test]
    async fn addrv2_onion_entries_are_retained_apart_from_routable_addresses() {
        let (client_stream, server_stream) = duplex(1 << 16);
        let mut session = PeerSession::new(
            PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
            version(1),
        );
        let full_services = ServiceFlags::NETWORK | ServiceFlags::WITNESS;
        let server = tokio::spawn(async move {
            let mut peer = V1Transport::new(server_stream, Network::Regtest.magic());
            assert!(matches!(
                peer.read_message().await.unwrap().into_payload(),
                NetworkMessage::GetAddr
            ));
            peer.write_message(NetworkMessage::AddrV2(vec![
                AddrV2Message {
                    time: 100,
                    services: full_services,
                    addr: AddrV2::Ipv4(Ipv4Addr::new(1, 2, 3, 4)),
                    port: 18_444,
                },
                AddrV2Message {
                    time: 101,
                    services: full_services,
                    addr: AddrV2::TorV3([0x11; 32]),
                    port: 8333,
                },
                // A duplicate onion service is folded into one entry.
                AddrV2Message {
                    time: 102,
                    services: full_services,
                    addr: AddrV2::TorV3([0x11; 32]),
                    port: 8333,
                },
                // A zero port is refused on both address families.
                AddrV2Message {
                    time: 103,
                    services: full_services,
                    addr: AddrV2::TorV3([0x22; 32]),
                    port: 0,
                },
            ]))
            .await
            .unwrap();
        });
        session.request_addresses().await.unwrap();
        let routable = session.receive_addresses().await.unwrap();
        assert_eq!(routable.len(), 1, "onion entries leave the routable list");
        assert_eq!(routable[0].socket.port(), 18_444);

        let onions = session.take_onion_addresses();
        assert_eq!(onions.len(), 1, "duplicates and zero ports are dropped");
        assert_eq!(
            onions[0].onion,
            OnionAddress::from_public_key([0x11; 32], 8333)
        );
        assert_eq!(onions[0].services, full_services);
        assert_eq!(onions[0].last_seen, 101);
        assert!(
            session.take_onion_addresses().is_empty(),
            "taking the batch clears it"
        );
        server.await.unwrap();
    }

    #[tokio::test]
    async fn onion_advertisement_requires_addrv2_negotiation() {
        let onion = OnionAddress::from_public_key([0x66; 32], 8333);
        let services = ServiceFlags::NETWORK | ServiceFlags::WITNESS;

        // A peer that negotiated BIP155 receives the TorV3 entry.
        let (client_stream, server_stream) = duplex(1 << 16);
        let mut transport = V1Transport::new(client_stream, Network::Regtest.magic());
        transport.peer_addrv2 = true;
        let mut session = PeerSession::new(PeerTransport::V1(transport), version(1));
        session
            .advertise_onion_address(&onion, services, 1_800_000_000)
            .await
            .unwrap();
        let mut peer = V1Transport::new(server_stream, Network::Regtest.magic());
        let NetworkMessage::AddrV2(announced) = peer.read_message().await.unwrap().into_payload()
        else {
            panic!("an addrv2 peer must receive an addrv2 announcement");
        };
        assert_eq!(announced.len(), 1);
        assert_eq!(announced[0].addr, AddrV2::TorV3(onion.public_key()));
        assert_eq!(announced[0].port, 8333);
        assert_eq!(announced[0].services, services);
        assert_eq!(announced[0].time, 1_800_000_000);

        // A legacy peer receives nothing, because an onion address has no
        // `addr` encoding and must never be replaced by a substitute.
        let (client_stream, server_stream) = duplex(1 << 16);
        let mut legacy = PeerSession::new(
            PeerTransport::V1(V1Transport::new(client_stream, Network::Regtest.magic())),
            version(2),
        );
        legacy
            .advertise_onion_address(&onion, services, 1_800_000_000)
            .await
            .unwrap();
        legacy
            .broadcast_transaction(&compact_test_block().txdata[0])
            .await
            .expect_err("a coinbase is refused, proving nothing preceded it");
        let mut peer = V1Transport::new(server_stream, Network::Regtest.magic());
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(200), peer.read_message())
                .await
                .is_err(),
            "a legacy peer must receive no onion announcement"
        );
    }

    #[test]
    fn onion_addresses_round_trip_and_reject_malformed_names() {
        // Torproject's published v3 service, a real checksum-valid address.
        let known = "2gzyxa5ihm7nsggfxnu52rck2vv4rvmdlkiu3zzui5du4xyclen53wid.onion";
        let address = OnionAddress::parse(&format!("{known}:8333")).expect("valid v3 address");
        assert_eq!(address.name(), known);
        assert_eq!(address.port(), 8333);
        assert_eq!(address.to_string(), format!("{known}:8333"));
        assert_eq!(
            OnionAddress::from_public_key(address.public_key(), 8333),
            address,
            "an address rebuilt from its key is identical"
        );
        assert_eq!(
            OnionAddress::new(&known.to_ascii_uppercase(), 8333).expect("case is normalized"),
            address
        );

        let mut wrong_checksum = known.as_bytes().to_vec();
        wrong_checksum[54] = if wrong_checksum[54] == b'a' {
            b'b'
        } else {
            b'a'
        };
        let wrong_checksum = String::from_utf8(wrong_checksum).expect("ascii");
        for invalid in [
            wrong_checksum.as_str(),
            "short.onion",
            "2gzyxa5ihm7nsggfxnu52rck2vv4rvmdlkiu3zzui5du4xyclen53wid.example",
            "2gzyxa5ihm7nsggfxnu52rck2vv4rvmdlkiu3zzui5du4xyclen53w1d.onion",
        ] {
            assert!(
                matches!(
                    OnionAddress::new(invalid, 8333),
                    Err(P2pError::InvalidOnionAddress)
                ),
                "{invalid} must be refused"
            );
        }
        assert!(matches!(
            OnionAddress::new(known, 0),
            Err(P2pError::InvalidOnionAddress)
        ));
        assert!(
            matches!(
                OnionAddress::parse(known),
                Err(P2pError::InvalidOnionAddress)
            ),
            "a destination without a port is refused"
        );
        assert!(
            !P2pError::InvalidOnionAddress.is_protocol_violation(),
            "a local address mistake never discourages a peer"
        );
    }

    #[tokio::test]
    async fn socks5_sends_a_seed_authority_as_a_domain_name_the_proxy_resolves() {
        let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_address = proxy_listener.local_addr().unwrap();
        let proxy = tokio::spawn(async move {
            let (mut stream, _) = proxy_listener.accept().await.unwrap();
            let mut greeting = [0_u8; 3];
            stream.read_exact(&mut greeting).await.unwrap();
            assert_eq!(greeting, [5, 1, 0]);
            stream.write_all(&[5, 0]).await.unwrap();
            let mut header = [0_u8; 4];
            stream.read_exact(&mut header).await.unwrap();
            assert_eq!(header[..3], [5, 1, 0]);
            assert_eq!(
                header[3], 3,
                "a seed authority must reach the proxy as a name, not as an address this node resolved"
            );
            let mut length = [0_u8; 1];
            stream.read_exact(&mut length).await.unwrap();
            let mut name = vec![0_u8; usize::from(length[0])];
            stream.read_exact(&mut name).await.unwrap();
            let mut port = [0_u8; 2];
            stream.read_exact(&mut port).await.unwrap();
            stream
                .write_all(&[5, 0, 0, 1, 0, 0, 0, 0, 0, 0])
                .await
                .unwrap();
            (String::from_utf8(name).unwrap(), u16::from_be_bytes(port))
        });

        let target = ProxyTarget::SeedName {
            name: crate::seed_name::SeedName::parse("SEED.Bitcoin.Sipa.BE.").unwrap(),
            port: 8333,
        };
        let stream = open_socks5_stream(proxy_address, &target).await.unwrap();
        drop(stream);
        let (name, port) = proxy.await.unwrap();
        assert_eq!(
            name, "seed.bitcoin.sipa.be",
            "the normalised form is what goes on the wire, so one authority is one name"
        );
        assert_eq!(port, 8333);
    }

    #[test]
    fn a_seed_name_target_advertises_no_address_it_did_not_learn() {
        // The proxy chose the peer and does not report which address it picked,
        // so the version receiver field must stay unspecified. Inventing one
        // would put an unverified address into a field peers may relay onward.
        let target = ProxyTarget::SeedName {
            name: crate::seed_name::SeedName::parse("seed.example.com").unwrap(),
            port: 8333,
        };
        let advertised = proxy_version_address(&target);
        assert!(advertised.ip().is_unspecified());
        assert_eq!(advertised.port(), 8333);
        assert_eq!(target.port(), 8333);
    }

    #[tokio::test]
    async fn socks5_sends_an_onion_destination_as_a_domain_name() {
        let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_address = proxy_listener.local_addr().unwrap();
        let proxy = tokio::spawn(async move {
            let (mut stream, _) = proxy_listener.accept().await.unwrap();
            let mut greeting = [0_u8; 3];
            stream.read_exact(&mut greeting).await.unwrap();
            assert_eq!(greeting, [5, 1, 0]);
            stream.write_all(&[5, 0]).await.unwrap();
            let mut header = [0_u8; 4];
            stream.read_exact(&mut header).await.unwrap();
            assert_eq!(header[..3], [5, 1, 0]);
            assert_eq!(header[3], 3, "an onion destination uses the domain form");
            let mut length = [0_u8; 1];
            stream.read_exact(&mut length).await.unwrap();
            let mut name = vec![0_u8; usize::from(length[0])];
            stream.read_exact(&mut name).await.unwrap();
            let mut port = [0_u8; 2];
            stream.read_exact(&mut port).await.unwrap();
            stream
                .write_all(&[5, 0, 0, 1, 0, 0, 0, 0, 0, 0])
                .await
                .unwrap();
            (String::from_utf8(name).unwrap(), u16::from_be_bytes(port))
        });
        let onion = OnionAddress::parse(
            "2gzyxa5ihm7nsggfxnu52rck2vv4rvmdlkiu3zzui5du4xyclen53wid.onion:8333",
        )
        .expect("valid v3 address");
        let stream = open_socks5_stream(proxy_address, &onion.clone().into())
            .await
            .expect("the proxy accepts the onion destination");
        drop(stream);
        let (name, port) = proxy.await.unwrap();
        assert_eq!(name, onion.name());
        assert_eq!(port, 8333);
    }

    #[tokio::test]
    async fn outbound_prefers_v2_and_negotiates_through_the_encrypted_channel() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let magic = Network::Regtest.magic();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let accepted = crate::p2p_v2::V2Transport::accept_inbound(stream, magic)
                .await
                .unwrap();
            let crate::p2p_v2::V2Accepted::V2(v2) = accepted else {
                panic!("the initiator must open with v2");
            };
            let mut transport = PeerTransport::from_v2(*v2);
            let mut local = version(9);
            local.version = PROTOCOL_VERSION;
            let remote = transport.handshake_inbound(local).await.unwrap();
            (transport, remote)
        });
        let session = connect_outbound_with_transport(
            address,
            magic,
            7,
            "/rbtcd:client-test/".to_owned(),
            0,
            true,
        )
        .await
        .unwrap();
        assert!(session.wtxid_relay, "wtxidrelay negotiates through v2");
        let (mut server_transport, remote_version) = server.await.unwrap();
        assert_eq!(remote_version.nonce, 7);
        assert!(server_transport.peer_wtxid_relay());
        let mut client_transport = session.into_test_transport();
        assert!(
            matches!(client_transport, PeerTransport::V2 { .. }),
            "the negotiated session must run on the v2 transport"
        );
        client_transport
            .write_message(NetworkMessage::Ping(41))
            .await
            .unwrap();
        assert!(matches!(
            server_transport.read_message().await,
            Ok(NetworkMessage::Ping(41))
        ));
        server_transport
            .write_message(NetworkMessage::Pong(41))
            .await
            .unwrap();
        assert!(matches!(
            client_transport.read_message().await,
            Ok(NetworkMessage::Pong(41))
        ));
    }

    #[tokio::test]
    async fn onion_v2_fallback_reconnects_through_the_same_proxy_and_target() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_address = listener.local_addr().unwrap();
        let onion = OnionAddress::parse(
            "2gzyxa5ihm7nsggfxnu52rck2vv4rvmdlkiu3zzui5du4xyclen53wid.onion:8333",
        )
        .unwrap();
        let expected = onion.clone();
        let magic = Network::Regtest.magic();
        let proxy = tokio::spawn(async move {
            for attempt in 0..2 {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut greeting = [0; 3];
                stream.read_exact(&mut greeting).await.unwrap();
                assert_eq!(greeting, [5, 1, 0]);
                stream.write_all(&[5, 0]).await.unwrap();
                let mut header = [0; 5];
                stream.read_exact(&mut header).await.unwrap();
                assert_eq!(&header[..4], &[5, 1, 0, 3]);
                let mut name = vec![0; usize::from(header[4])];
                stream.read_exact(&mut name).await.unwrap();
                let mut port = [0; 2];
                stream.read_exact(&mut port).await.unwrap();
                assert_eq!(name, expected.name().as_bytes());
                assert_eq!(u16::from_be_bytes(port), expected.port());
                stream
                    .write_all(&[5, 0, 0, 1, 0, 0, 0, 0, 0, 0])
                    .await
                    .unwrap();
                if attempt == 0 {
                    let mut opening = [0; 64];
                    stream.read_exact(&mut opening).await.unwrap();
                    // Close the v2 attempt with any remaining garbage unread.
                    drop(stream);
                } else {
                    let mut transport = V1Transport::new(stream, magic);
                    let mut local = version(9);
                    local.version = PROTOCOL_VERSION;
                    let remote = transport.handshake_inbound(local).await.unwrap();
                    assert!(remote.receiver.socket_addr().unwrap().ip().is_unspecified());
                    return remote;
                }
            }
            unreachable!("second proxy connection completes v1");
        });
        let session = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            connect_proxied_target(
                proxy_address,
                &onion.into(),
                magic,
                7,
                "/rbtcd:proxy-fallback-test/".to_owned(),
                0,
                true,
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(matches!(
            session.into_test_transport(),
            PeerTransport::V1(_)
        ));
        assert_eq!(proxy.await.unwrap().nonce, 7);
    }

    #[tokio::test]
    async fn outbound_falls_back_to_v1_when_the_peer_closes_the_v2_attempt() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let magic = Network::Regtest.magic();
        let server = tokio::spawn(async move {
            // A v1-only peer reads the unrecognized v2 opening and closes.
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut sink = [0u8; 4096];
            let _ = stream.read(&mut sink).await;
            drop(stream);
            // The fallback reconnect completes an ordinary v1 handshake.
            let (stream, _) = listener.accept().await.unwrap();
            let mut transport = V1Transport::new(stream, magic);
            let mut local = version(9);
            local.version = PROTOCOL_VERSION;
            transport.handshake_inbound(local).await.unwrap()
        });
        let session = connect_outbound_with_transport(
            address,
            magic,
            7,
            "/rbtcd:client-test/".to_owned(),
            0,
            true,
        )
        .await
        .unwrap();
        assert!(session.wtxid_relay, "wtxidrelay negotiates over v1");
        let remote_version = server.await.unwrap();
        assert_eq!(remote_version.nonce, 7);
        assert!(
            matches!(session.into_test_transport(), PeerTransport::V1(_)),
            "the fallback session must run on the v1 transport"
        );
    }
}
