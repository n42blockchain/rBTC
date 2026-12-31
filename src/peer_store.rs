//! Bounded, network-bound persistence for peer addresses learned over P2P.

use std::{
    collections::{HashMap, HashSet},
    net::IpAddr,
    path::Path,
    str::FromStr,
    sync::{Arc, Mutex},
};

use bitcoin::{
    Network,
    hashes::{Hash, HashEngine, sha256},
    p2p::ServiceFlags,
};
use redb::{Database, ReadableTable, TableDefinition};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::asmap::Asmap;
use crate::i2p_sam::I2pAddress;
use crate::p2p::{I2pPeerAddress, OnionAddress, OnionPeerAddress, PeerAddress};

const META: TableDefinition<&str, &[u8]> = TableDefinition::new("peer_metadata");
const PEERS: TableDefinition<&str, &[u8]> = TableDefinition::new("peer_addresses");
const PENALTIES: TableDefinition<&str, &[u8]> = TableDefinition::new("peer_penalties");
/// v3 onion services are kept in their own address book: they are reachable
/// only through a proxy and carry no IP source group, so they must not share
/// the routable pool's bounds or diversity rules.
const ONION_PEERS: TableDefinition<&str, &[u8]> = TableDefinition::new("peer_onion_addresses");
/// I2P destinations share the onion book's rationale: proxy-only reach and
/// no IP source group, so they get their own table and bounds.
const I2P_PEERS: TableDefinition<&str, &[u8]> = TableDefinition::new("peer_i2p_addresses");
const GENESIS_KEY: &str = "genesis";
const BUCKET_KEY: &str = "bucket_key";
const TRIED_COLLISIONS_KEY: &str = "tried_collisions";
const BUCKET_KEY_LEN: usize = 32;
const MAX_STORED_PEERS: usize = 4_096;
const MAX_PEERS_PER_SOURCE_GROUP: usize = 64;
const NEW_BUCKET_COUNT: u16 = 1_024;
const TRIED_BUCKET_COUNT: u16 = 256;
const BUCKET_CAPACITY: usize = 64;
const NEW_BUCKETS_PER_SOURCE_GROUP: u64 = 64;
const TRIED_BUCKETS_PER_ADDRESS_GROUP: u64 = 8;
const MAX_NEW_REFERENCES: usize = 8;
const ADDRESS_HORIZON_SECS: u32 = 30 * 24 * 60 * 60;
const ADDRESS_TIME_PENALTY_SECS: u32 = 2 * 60 * 60;
const BAD_TIMESTAMP_REPLACEMENT_AGE_SECS: u32 = 5 * 24 * 60 * 60;
const MAX_FUTURE_SECS: u32 = 10 * 60;
const MIN_REASONABLE_TIMESTAMP: u32 = 100_000_000;
const INITIAL_RETRY_BACKOFF_SECS: u32 = 60;
const MAX_RETRY_BACKOFF_SECS: u32 = 6 * 60 * 60;
const INITIAL_PROTOCOL_COOLDOWN_SECS: u32 = 60 * 60;
const MAX_PROTOCOL_COOLDOWN_SECS: u32 = 24 * 60 * 60;
const PROTOCOL_VIOLATION_DECAY_SECS: u32 = 7 * 24 * 60 * 60;
const MAX_STORED_PENALTIES: usize = 1_024;
/// Independent retention ceiling for the onion address book.
const MAX_STORED_ONION_PEERS: usize = 1_024;
/// Family marker for onion records, which have no IP range to diversify over.
const ONION_SOURCE_GROUP_FAMILY: &str = "onion";
/// Complete source-group value stored on every onion record.
const ONION_SOURCE_GROUP: &str = "onion:0:0";
/// Independent retention ceiling for the I2P address book.
const MAX_STORED_I2P_PEERS: usize = 1_024;
/// Family marker for I2P records.
const I2P_SOURCE_GROUP_FAMILY: &str = "i2p";
/// Complete source-group value stored on every I2P record.
const I2P_SOURCE_GROUP: &str = "i2p:0:0";
/// Family marker for CJDNS overlay addresses.
const CJDNS_SOURCE_GROUP_FAMILY: &str = "cjdns";
/// Complete source-group value for every CJDNS record.
///
/// One marker group for the whole overlay: CJDNS addresses are derived from
/// node public keys, so their bit patterns carry no prefix or ASN structure
/// to diversify over, and generating fresh ones is free. Sharing one group
/// gives the entire overlay one group's quota and one address-group's tried
/// slots, exactly as the onion and I2P books are bounded.
const CJDNS_SOURCE_GROUP: &str = "cjdns:0:0";
/// Family marker for ASN-derived groups when an asmap is configured.
///
/// One family for IPv4 and IPv6: the group is the autonomous system, and an
/// operator announcing both address families is still one operator, exactly
/// as Core buckets them.
const ASN_SOURCE_GROUP_FAMILY: &str = "as";
/// Family marker for addresses learned through a name-proxy bootstrap.
const SEED_NAME_SOURCE_GROUP_FAMILY: &str = "seed-name";
/// Complete source-group value for every address a name proxy's peer taught.
///
/// One value for all of them: the proxy chose each peer and reported no
/// address, so this node knows of no range to diversify across and must not
/// imply one by splitting them into separate groups.
const SEED_NAME_SOURCE_GROUP: &str = "seed-name:0:0";
const MAX_STORED_PEER_BYTES: usize = 1_024;
const MAX_STORED_PENALTY_BYTES: usize = 256;
const MAX_RECORDED_HANDSHAKE_MILLIS: u32 = 60_000;
const MAX_RECORDED_BLOCK_THROUGHPUT_BPS: u32 = 1_000_000_000;
const MAX_TRIED_COLLISIONS: usize = 10;
const MAX_STORED_TRIED_COLLISIONS_BYTES: usize = 8 * 1024;
const TERRIBLE_RECENT_ATTEMPT_SECS: u32 = 60;
const TERRIBLE_UNPROVEN_FAILURES: u8 = 3;
const TERRIBLE_PROVEN_FAILURES: u8 = 10;
const TERRIBLE_PROVEN_SUCCESS_HORIZON_SECS: u32 = 7 * 24 * 60 * 60;

type PeerPriority = (
    u8,
    u8,
    std::cmp::Reverse<u32>,
    std::cmp::Reverse<u32>,
    u8,
    u32,
    std::cmp::Reverse<u32>,
    std::cmp::Reverse<u32>,
    std::cmp::Reverse<u32>,
);
type PeerBucket = (bool, u16);
type PrioritizedPeer = (PeerPriority, PeerBucket, std::net::SocketAddr);

/// Peer-address persistence failures.
#[derive(Debug, Error)]
pub enum PeerStoreError {
    /// Database open/create failed.
    #[error("peer database: {0}")]
    Database(#[from] redb::DatabaseError),
    /// Transaction creation failed.
    #[error("peer transaction: {0}")]
    Transaction(#[from] redb::TransactionError),
    /// Table access failed.
    #[error("peer table: {0}")]
    Table(#[from] redb::TableError),
    /// Key/value access failed.
    #[error("peer storage: {0}")]
    Storage(#[from] redb::StorageError),
    /// Transaction commit failed.
    #[error("peer commit: {0}")]
    Commit(#[from] redb::CommitError),
    /// Stored JSON could not be decoded.
    #[error("peer encoding: {0}")]
    Encoding(#[from] serde_json::Error),
    /// The database was created for another Bitcoin network.
    #[error("peer database belongs to another Bitcoin network")]
    NetworkMismatch,
    /// Persisted data violates the store format.
    #[error("malformed peer store: {0}")]
    Malformed(&'static str),
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct StoredPeer {
    services: u64,
    last_seen: u32,
    source_group: String,
    #[serde(default)]
    last_attempt: u32,
    #[serde(default)]
    last_success: u32,
    #[serde(default)]
    consecutive_failures: u8,
    #[serde(default)]
    last_session_success: u32,
    #[serde(default)]
    successful_sessions: u32,
    #[serde(default)]
    handshake_millis: u32,
    #[serde(default)]
    block_throughput_bps: u32,
    #[serde(default)]
    in_new_table: bool,
    #[serde(default)]
    new_source_groups: Vec<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct StoredPenalty {
    violations: u8,
    last_violation: u32,
    discouraged_until: u32,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct StoredTriedCollision {
    challenger: String,
    incumbent: String,
    created_at: u32,
}

/// One stored peer address, as the network RPCs show it.
pub(crate) struct KnownPeer {
    pub(crate) network: &'static str,
    pub(crate) host: String,
    pub(crate) port: u16,
    pub(crate) services: u64,
    pub(crate) last_seen: u32,
    /// Whether a connection to it has ever succeeded.
    pub(crate) tried: bool,
    /// Whether it is fresh and has no cooldown.
    pub(crate) usable: bool,
}

/// One successful new-table peer waiting for its tried-bucket incumbent to be probed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TriedCollision {
    /// Successful challenger retained in the new table until resolution.
    pub challenger: std::net::SocketAddr,
    /// Existing tried peer that must be checked before replacement.
    pub incumbent: std::net::SocketAddr,
    /// Unix time when the collision was queued.
    pub created_at: u32,
}

/// Result counters for one learned-address batch.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct PeerInsertStats {
    /// New or newer records accepted before capacity eviction.
    pub accepted: usize,
    /// Records rejected by service, address, freshness, or source limits.
    pub rejected: usize,
}

/// Bucket-placement identity: the persistent hash key plus the optional
/// ASN map that widens address groups from IP prefixes to autonomous
/// systems.
struct BucketKeys {
    hash_key: [u8; BUCKET_KEY_LEN],
    asmap: Option<Arc<Asmap>>,
}

impl BucketKeys {
    /// Derives the diversity group for one routable address.
    ///
    /// With an asmap configured and the address inside a known autonomous
    /// system, the group is that ASN, shared across IPv4 and IPv6. Outside
    /// the map, or without one, the group falls back to the IP-prefix
    /// derivation, so a lookup miss keeps unrelated prefixes in separate
    /// groups instead of collapsing them into one "unknown" group.
    fn address_group(&self, ip: IpAddr) -> String {
        // The overlay marker outranks every other derivation: a CJDNS
        // address is key-derived, so neither its bit prefix nor an asmap
        // lookup says anything true about who operates it.
        if crate::p2p::is_cjdns_address(ip) {
            return CJDNS_SOURCE_GROUP.to_owned();
        }
        if let Some(map) = &self.asmap {
            let asn = map.map_asn(ip);
            if asn != 0 {
                return format!("{ASN_SOURCE_GROUP_FAMILY}:{asn}:0");
            }
        }
        source_group(ip)
    }
}

/// Redb-backed bounded peer-address pool.
pub struct RedbPeerStore {
    db: Database,
    network: Network,
    cjdns_reachable: bool,
    buckets: BucketKeys,
    write_guard: Mutex<()>,
}

impl RedbPeerStore {
    /// Opens or creates a peer database bound to `network`, deriving
    /// address-diversity groups from IP prefixes only and refusing CJDNS
    /// overlay addresses.
    pub fn open(path: impl AsRef<Path>, network: Network) -> Result<Self, PeerStoreError> {
        Self::open_with_policy(path, network, None, false)
    }

    /// Opens or creates a peer database bound to `network` under an
    /// explicit network policy: `asmap` widens address-diversity groups to
    /// announcing autonomous systems where it knows them, and
    /// `cjdns_reachable` admits `fc00::/8` overlay addresses under one
    /// shared marker group.
    ///
    /// Policy affects acceptance, bucket placement, and quotas only from
    /// this process on; records persisted under another policy keep their
    /// stored source groups, which remain valid, so changing either input
    /// never invalidates the store. CJDNS records persisted while the
    /// overlay was reachable are pruned on the first mutation after it
    /// stops being so, exactly as any other no-longer-acceptable address.
    pub fn open_with_policy(
        path: impl AsRef<Path>,
        network: Network,
        asmap: Option<Arc<Asmap>>,
        cjdns_reachable: bool,
    ) -> Result<Self, PeerStoreError> {
        let genesis = bitcoin::blockdata::constants::genesis_block(network)
            .block_hash()
            .to_byte_array();
        let db = Database::create(path)?;
        let transaction = db.begin_write()?;
        let bucket_key = {
            let mut meta = transaction.open_table(META)?;
            if let Some(stored) = meta.get(GENESIS_KEY)? {
                if stored.value() != genesis {
                    return Err(PeerStoreError::NetworkMismatch);
                }
            } else {
                meta.insert(GENESIS_KEY, genesis.as_slice())?;
            }
            let bucket_key = if let Some(stored) = meta.get(BUCKET_KEY)? {
                stored
                    .value()
                    .try_into()
                    .map_err(|_| PeerStoreError::Malformed("peer bucket key"))?
            } else {
                let bucket_key = rand::random::<[u8; BUCKET_KEY_LEN]>();
                meta.insert(BUCKET_KEY, bucket_key.as_slice())?;
                bucket_key
            };
            let _peers = transaction.open_table(PEERS)?;
            let _penalties = transaction.open_table(PENALTIES)?;
            let _onion = transaction.open_table(ONION_PEERS)?;
            let _i2p = transaction.open_table(I2P_PEERS)?;
            bucket_key
        };
        transaction.commit()?;
        Ok(Self {
            db,
            network,
            cjdns_reachable,
            buckets: BucketKeys {
                hash_key: bucket_key,
                asmap,
            },
            write_guard: Mutex::new(()),
        })
    }

    /// Returns whether `address` is eligible for this store under its
    /// network policy.
    fn acceptable(&self, address: std::net::SocketAddr) -> bool {
        is_acceptable_peer_address_with_cjdns(address, self.network, self.cjdns_reachable)
    }

    /// Atomically filters and stores one peer-sourced address batch.
    pub fn insert_discovered(
        &self,
        source: std::net::SocketAddr,
        addresses: &[PeerAddress],
        now: u32,
    ) -> Result<PeerInsertStats, PeerStoreError> {
        self.insert_discovered_in_group(&self.buckets.address_group(source.ip()), addresses, now)
    }

    /// Stores addresses learned from a peer a name proxy selected.
    ///
    /// The proxy chose the peer and never reported its address, so there is no
    /// IP range to diversify over and no honest per-source group to assign.
    /// Every such batch shares one marker group, exactly as onion and I2P
    /// records do. Sharing it is the conservative choice: one group carries
    /// one group's quota however many authorities were contacted, so this path
    /// can never claim more of the new table than an ordinary source.
    pub fn insert_discovered_from_seed_name(
        &self,
        addresses: &[PeerAddress],
        now: u32,
    ) -> Result<PeerInsertStats, PeerStoreError> {
        self.insert_discovered_in_group(SEED_NAME_SOURCE_GROUP, addresses, now)
    }

    #[allow(clippy::too_many_lines)]
    fn insert_discovered_in_group(
        &self,
        group: &str,
        addresses: &[PeerAddress],
        now: u32,
    ) -> Result<PeerInsertStats, PeerStoreError> {
        let _guard = self.write_guard.lock().expect("peer lock not poisoned");
        let mut records = self.load_records()?;
        let required = ServiceFlags::NETWORK | ServiceFlags::WITNESS;
        records.retain(|address, record| {
            std::net::SocketAddr::from_str(address).is_ok_and(|socket| {
                ServiceFlags::from(record.services).has(required)
                    && self.acceptable(socket)
                    && !is_terrible(record, now)
            })
        });
        let mut group_count = records
            .values()
            .filter(|record| !record_is_tried(record) && record.source_group == group)
            .count();
        let mut incoming = addresses.to_vec();
        incoming.sort_unstable_by_key(|address| std::cmp::Reverse(address.last_seen));
        let mut stats = PeerInsertStats::default();

        for address in incoming {
            let key = address.socket.to_string();
            let existing = records.get(&key);
            if !address.services.has(required) || !self.acceptable(address.socket) {
                stats.rejected += 1;
                continue;
            }
            let last_seen = normalize_last_seen(address.last_seen, now);
            if now.saturating_sub(last_seen) > ADDRESS_HORIZON_SECS {
                stats.rejected += 1;
                continue;
            }
            if existing.is_none() && group_count >= MAX_PEERS_PER_SOURCE_GROUP {
                stats.rejected += 1;
                continue;
            }
            if let Some(existing) = existing.filter(|record| record.last_seen >= last_seen) {
                let mut updated = existing.clone();
                let before = updated.new_source_groups.len();
                maybe_add_new_reference(
                    &updated.source_group,
                    !record_is_tried(&updated),
                    group,
                    &mut updated.new_source_groups,
                );
                if updated.new_source_groups.len() == before {
                    stats.rejected += 1;
                } else {
                    records.insert(key, updated);
                    stats.accepted += 1;
                }
                continue;
            }
            if existing.is_none() {
                group_count += 1;
            }
            let (
                source_group,
                last_attempt,
                last_success,
                consecutive_failures,
                last_session_success,
                successful_sessions,
                handshake_millis,
                block_throughput_bps,
                in_new_table,
                mut new_source_groups,
            ) = existing.map_or_else(
                || (group.to_owned(), 0, 0, 0, 0, 0, 0, 0, false, Vec::new()),
                |record| {
                    (
                        record.source_group.clone(),
                        record.last_attempt,
                        record.last_success,
                        record.consecutive_failures,
                        record.last_session_success,
                        record.successful_sessions,
                        record.handshake_millis,
                        record.block_throughput_bps,
                        record.in_new_table,
                        record.new_source_groups.clone(),
                    )
                },
            );
            maybe_add_new_reference(
                &source_group,
                last_success == 0 || in_new_table,
                group,
                &mut new_source_groups,
            );
            records.insert(
                key,
                StoredPeer {
                    services: address.services.to_u64(),
                    last_seen,
                    source_group,
                    last_attempt,
                    last_success,
                    consecutive_failures,
                    last_session_success,
                    successful_sessions,
                    handshake_millis,
                    block_throughput_bps,
                    in_new_table,
                    new_source_groups,
                },
            );
            stats.accepted += 1;
        }

        let ordered = retain_bucketed(records, MAX_STORED_PEERS, &self.buckets);
        self.replace_all(&ordered)?;
        Ok(stats)
    }

    /// Persists a peer whose advertised services were verified by a successful handshake.
    ///
    /// Unlike learned addresses, a verified peer is immediately marked successful so a
    /// restart can use it without inheriting a stale retry delay.
    pub fn insert_verified(
        &self,
        address: std::net::SocketAddr,
        services: ServiceFlags,
        now: u32,
    ) -> Result<bool, PeerStoreError> {
        let required = ServiceFlags::NETWORK | ServiceFlags::WITNESS;
        if !services.has(required) || !self.acceptable(address) {
            return Ok(false);
        }
        let _guard = self.write_guard.lock().expect("peer lock not poisoned");
        let mut records = self.load_records()?;
        records.retain(|stored_address, record| {
            std::net::SocketAddr::from_str(stored_address).is_ok_and(|socket| {
                ServiceFlags::from(record.services).has(required)
                    && self.acceptable(socket)
                    && !is_terrible(record, now)
            })
        });
        let key = address.to_string();
        let existing = records.remove(&key);
        let already_tried = existing.as_ref().is_some_and(record_is_tried);
        let mut record = existing.unwrap_or_else(|| StoredPeer {
            services: services.to_u64(),
            last_seen: normalize_last_seen(now, now),
            source_group: self.buckets.address_group(address.ip()),
            last_attempt: 0,
            last_success: 0,
            consecutive_failures: 0,
            last_session_success: 0,
            successful_sessions: 0,
            handshake_millis: 0,
            block_throughput_bps: 0,
            in_new_table: false,
            new_source_groups: Vec::new(),
        });
        record.services = services.to_u64();
        record.last_seen = normalize_last_seen(now, now).max(record.last_seen);
        record.last_success = now;
        record.consecutive_failures = 0;
        let mut collisions = self.load_tried_collisions()?;
        collisions.retain(|collision| collision.challenger != key);
        if already_tried {
            record.in_new_table = false;
            record.new_source_groups.clear();
        } else {
            let position = tried_position(&self.buckets, address);
            let incumbent = records
                .iter()
                .filter_map(|(stored_address, stored)| {
                    let socket = std::net::SocketAddr::from_str(stored_address).ok()?;
                    (record_is_tried(stored) && tried_position(&self.buckets, socket) == position)
                        .then_some((peer_priority(stored), stored_address))
                })
                .min_by(|left, right| left.0.cmp(&right.0).then_with(|| left.1.cmp(right.1)));
            if let Some((_, incumbent)) = incumbent {
                record.in_new_table = true;
                collisions.push(StoredTriedCollision {
                    challenger: key.clone(),
                    incumbent: incumbent.clone(),
                    created_at: now,
                });
                collisions.sort_unstable_by(|left, right| {
                    left.created_at
                        .cmp(&right.created_at)
                        .then_with(|| left.challenger.cmp(&right.challenger))
                });
                if collisions.len() > MAX_TRIED_COLLISIONS {
                    collisions.drain(..collisions.len() - MAX_TRIED_COLLISIONS);
                }
            } else {
                record.in_new_table = false;
                record.new_source_groups.clear();
            }
        }
        records.insert(key.clone(), record);
        let ordered = retain_bucketed(records, MAX_STORED_PEERS, &self.buckets);
        let retained = ordered.iter().any(|(stored, _)| stored == &key);
        let retained_records = ordered.iter().cloned().collect::<HashMap<_, _>>();
        let collisions = sanitize_tried_collisions(collisions, &retained_records, &self.buckets);
        self.replace_all_and_collisions(&ordered, &collisions)?;
        Ok(retained)
    }

    /// Atomically filters and stores one peer-sourced onion address batch.
    ///
    /// Entries must advertise full history and witness service, exactly like
    /// routable candidates. The book is pruned of terrible entries first and
    /// truncated to its own ceiling afterwards, so a flood of onion addresses
    /// can neither grow unboundedly nor displace routable peers.
    pub fn insert_discovered_onion(
        &self,
        addresses: &[OnionPeerAddress],
        now: u32,
    ) -> Result<usize, PeerStoreError> {
        let _guard = self.write_guard.lock().expect("peer lock not poisoned");
        let required = ServiceFlags::NETWORK | ServiceFlags::WITNESS;
        let mut records = self.load_onion_records()?;
        records.retain(|_, record| {
            ServiceFlags::from(record.services).has(required) && !is_terrible(record, now)
        });
        let mut inserted = 0;
        for address in addresses {
            if !address.services.has(required)
                || address.last_seen == 0
                || address.last_seen > now.saturating_add(MAX_FUTURE_SECS)
            {
                continue;
            }
            let key = address.onion.to_string();
            if let Some(record) = records.get_mut(&key) {
                record.last_seen = record.last_seen.max(address.last_seen);
                record.services = address.services.to_u64();
            } else {
                records.insert(
                    key,
                    StoredPeer {
                        services: address.services.to_u64(),
                        last_seen: address.last_seen,
                        // Onion services have no IP range to diversify
                        // across, so the group is a constant marker.
                        source_group: ONION_SOURCE_GROUP.to_owned(),
                        ..StoredPeer::default()
                    },
                );
                inserted += 1;
            }
        }
        let mut ordered = records.into_iter().collect::<Vec<_>>();
        ordered.sort_unstable_by(|(left_key, left), (right_key, right)| {
            peer_priority(left)
                .cmp(&peer_priority(right))
                .then_with(|| left_key.cmp(right_key))
        });
        ordered.truncate(MAX_STORED_ONION_PEERS);
        self.replace_onion_records(&ordered)?;
        Ok(inserted)
    }

    /// Returns fresh onion candidates in the same reputation order routable
    /// peers use, skipping discouraged and retry-delayed entries.
    pub fn onion_candidates(
        &self,
        now: u32,
        limit: usize,
    ) -> Result<Vec<OnionAddress>, PeerStoreError> {
        let required = ServiceFlags::NETWORK | ServiceFlags::WITNESS;
        let penalties = self.load_penalties()?;
        let mut candidates = self
            .load_onion_records()?
            .into_iter()
            .filter(|(key, record)| {
                ServiceFlags::from(record.services).has(required)
                    && !is_terrible(record, now)
                    && retry_ready(record, now)
                    && penalties
                        .get(key)
                        .is_none_or(|penalty| penalty.discouraged_until <= now)
            })
            .filter_map(|(key, record)| {
                OnionAddress::parse(&key)
                    .ok()
                    .map(|onion| (peer_priority(&record), onion))
            })
            .collect::<Vec<_>>();
        candidates.sort_unstable_by(|(left, left_onion), (right, right_onion)| {
            left.cmp(right).then_with(|| left_onion.cmp(right_onion))
        });
        candidates.truncate(limit);
        Ok(candidates.into_iter().map(|(_, onion)| onion).collect())
    }

    /// Records one attempted onion connection so retry backoff applies.
    pub fn record_onion_attempt(
        &self,
        address: &OnionAddress,
        now: u32,
    ) -> Result<bool, PeerStoreError> {
        self.update_onion(address, |record| {
            record.last_attempt = now;
            record.consecutive_failures = record.consecutive_failures.saturating_add(1);
        })
    }

    /// Records one completed onion handshake, clearing accumulated failures.
    pub fn record_onion_success(
        &self,
        address: &OnionAddress,
        now: u32,
    ) -> Result<bool, PeerStoreError> {
        self.update_onion(address, |record| {
            record.last_success = now;
            record.consecutive_failures = 0;
        })
    }

    fn update_onion(
        &self,
        address: &OnionAddress,
        update: impl FnOnce(&mut StoredPeer),
    ) -> Result<bool, PeerStoreError> {
        let _guard = self.write_guard.lock().expect("peer lock not poisoned");
        let mut records = self.load_onion_records()?;
        let Some(record) = records.get_mut(&address.to_string()) else {
            return Ok(false);
        };
        update(record);
        let ordered = records.into_iter().collect::<Vec<_>>();
        self.replace_onion_records(&ordered)?;
        Ok(true)
    }

    fn load_onion_records(&self) -> Result<HashMap<String, StoredPeer>, PeerStoreError> {
        let transaction = self.db.begin_read()?;
        let table = transaction.open_table(ONION_PEERS)?;
        let mut records = HashMap::new();
        for row in table.iter()? {
            let (key, value) = row?;
            let key = key.value().to_owned();
            if OnionAddress::parse(&key).is_err() {
                return Err(PeerStoreError::Malformed("onion address key"));
            }
            records.insert(key, decode_stored_peer(value.value())?);
        }
        Ok(records)
    }

    fn replace_onion_records(
        &self,
        records: &[(String, StoredPeer)],
    ) -> Result<(), PeerStoreError> {
        let transaction = self.db.begin_write()?;
        {
            let mut table = transaction.open_table(ONION_PEERS)?;
            let keys = table
                .iter()?
                .map(|row| row.map(|(key, _)| key.value().to_owned()))
                .collect::<Result<Vec<_>, _>>()?;
            for key in keys {
                table.remove(key.as_str())?;
            }
            for (key, record) in records {
                let encoded = serde_json::to_vec(record)?;
                table.insert(key.as_str(), encoded.as_slice())?;
            }
        }
        transaction.commit()?;
        Ok(())
    }

    /// Atomically filters and stores one peer-sourced I2P address batch.
    ///
    /// The bounds, service requirement, and hygiene match the onion book, so
    /// neither anonymity network can displace the other or the routable pool.
    pub fn insert_discovered_i2p(
        &self,
        addresses: &[I2pPeerAddress],
        now: u32,
    ) -> Result<usize, PeerStoreError> {
        let _guard = self.write_guard.lock().expect("peer lock not poisoned");
        let required = ServiceFlags::NETWORK | ServiceFlags::WITNESS;
        let mut records = self.load_i2p_records()?;
        records.retain(|_, record| {
            ServiceFlags::from(record.services).has(required) && !is_terrible(record, now)
        });
        let mut inserted = 0;
        for address in addresses {
            if !address.services.has(required)
                || address.last_seen == 0
                || address.last_seen > now.saturating_add(MAX_FUTURE_SECS)
            {
                continue;
            }
            let key = address.i2p.to_string();
            if let Some(record) = records.get_mut(&key) {
                record.last_seen = record.last_seen.max(address.last_seen);
                record.services = address.services.to_u64();
            } else {
                records.insert(
                    key,
                    StoredPeer {
                        services: address.services.to_u64(),
                        last_seen: address.last_seen,
                        source_group: I2P_SOURCE_GROUP.to_owned(),
                        ..StoredPeer::default()
                    },
                );
                inserted += 1;
            }
        }
        let mut ordered = records.into_iter().collect::<Vec<_>>();
        ordered.sort_unstable_by(|(left_key, left), (right_key, right)| {
            peer_priority(left)
                .cmp(&peer_priority(right))
                .then_with(|| left_key.cmp(right_key))
        });
        ordered.truncate(MAX_STORED_I2P_PEERS);
        self.replace_i2p_records(&ordered)?;
        Ok(inserted)
    }

    /// Returns fresh I2P candidates in reputation order.
    pub fn i2p_candidates(
        &self,
        now: u32,
        limit: usize,
    ) -> Result<Vec<I2pAddress>, PeerStoreError> {
        let required = ServiceFlags::NETWORK | ServiceFlags::WITNESS;
        let penalties = self.load_penalties()?;
        let mut candidates = self
            .load_i2p_records()?
            .into_iter()
            .filter(|(key, record)| {
                ServiceFlags::from(record.services).has(required)
                    && !is_terrible(record, now)
                    && retry_ready(record, now)
                    && penalties
                        .get(key)
                        .is_none_or(|penalty| penalty.discouraged_until <= now)
            })
            .filter_map(|(key, record)| {
                I2pAddress::new(&key)
                    .ok()
                    .map(|i2p| (peer_priority(&record), i2p))
            })
            .collect::<Vec<_>>();
        candidates.sort_unstable_by(|(left, left_i2p), (right, right_i2p)| {
            left.cmp(right).then_with(|| left_i2p.cmp(right_i2p))
        });
        candidates.truncate(limit);
        Ok(candidates.into_iter().map(|(_, i2p)| i2p).collect())
    }

    /// Records one attempted I2P connection so retry backoff applies.
    pub fn record_i2p_attempt(
        &self,
        address: &I2pAddress,
        now: u32,
    ) -> Result<bool, PeerStoreError> {
        self.update_i2p(address, |record| {
            record.last_attempt = now;
            record.consecutive_failures = record.consecutive_failures.saturating_add(1);
        })
    }

    /// Records one completed I2P handshake, clearing accumulated failures.
    pub fn record_i2p_success(
        &self,
        address: &I2pAddress,
        now: u32,
    ) -> Result<bool, PeerStoreError> {
        self.update_i2p(address, |record| {
            record.last_success = now;
            record.consecutive_failures = 0;
        })
    }

    fn update_i2p(
        &self,
        address: &I2pAddress,
        update: impl FnOnce(&mut StoredPeer),
    ) -> Result<bool, PeerStoreError> {
        let _guard = self.write_guard.lock().expect("peer lock not poisoned");
        let mut records = self.load_i2p_records()?;
        let Some(record) = records.get_mut(&address.to_string()) else {
            return Ok(false);
        };
        update(record);
        let ordered = records.into_iter().collect::<Vec<_>>();
        self.replace_i2p_records(&ordered)?;
        Ok(true)
    }

    fn load_i2p_records(&self) -> Result<HashMap<String, StoredPeer>, PeerStoreError> {
        let transaction = self.db.begin_read()?;
        let table = transaction.open_table(I2P_PEERS)?;
        let mut records = HashMap::new();
        for row in table.iter()? {
            let (key, value) = row?;
            let key = key.value().to_owned();
            if I2pAddress::new(&key).is_err() {
                return Err(PeerStoreError::Malformed("i2p address key"));
            }
            records.insert(key, decode_stored_peer(value.value())?);
        }
        Ok(records)
    }

    fn replace_i2p_records(&self, records: &[(String, StoredPeer)]) -> Result<(), PeerStoreError> {
        let transaction = self.db.begin_write()?;
        {
            let mut table = transaction.open_table(I2P_PEERS)?;
            let keys = table
                .iter()?
                .map(|row| row.map(|(key, _)| key.value().to_owned()))
                .collect::<Result<Vec<_>, _>>()?;
            for key in keys {
                table.remove(key.as_str())?;
            }
            for (key, record) in records {
                let encoded = serde_json::to_vec(record)?;
                table.insert(key.as_str(), encoded.as_slice())?;
            }
        }
        transaction.commit()?;
        Ok(())
    }

    /// Returns fresh full-history+witness candidates, newest first.
    pub fn candidates(
        &self,
        now: u32,
        limit: usize,
    ) -> Result<Vec<std::net::SocketAddr>, PeerStoreError> {
        let required = ServiceFlags::NETWORK | ServiceFlags::WITNESS;
        let penalties = self.load_penalties()?;
        let mut candidates = self
            .load_records()?
            .into_iter()
            .filter_map(|(address, record)| {
                let socket = std::net::SocketAddr::from_str(&address).ok()?;
                let services = ServiceFlags::from(record.services);
                (services.has(required)
                    && self.acceptable(socket)
                    && !is_terrible(&record, now)
                    && retry_ready(&record, now))
                .then_some((record, socket))
                .filter(|_| {
                    penalties
                        .get(&address)
                        .is_none_or(|penalty| penalty.discouraged_until <= now)
                })
                .map(|(record, socket)| {
                    (
                        peer_priority(&record),
                        peer_bucket(&self.buckets, socket, &record),
                        socket,
                    )
                })
            })
            .collect::<Vec<_>>();
        candidates.sort_unstable_by(|left, right| {
            left.0.cmp(&right.0).then_with(|| left.2.cmp(&right.2))
        });
        Ok(diversify_candidates(
            &self.buckets,
            candidates,
            limit.min(MAX_STORED_PEERS),
        ))
    }

    /// Atomically removes Core-style terrible entries and stale collision references.
    ///
    /// A just-attempted peer is protected for one minute. Otherwise, impossible
    /// future timestamps, zero/over-30-day-old address times, three failures without
    /// any success, or ten failures after seven days without success are removed.
    pub fn prune_terrible(&self, now: u32) -> Result<usize, PeerStoreError> {
        let _guard = self.write_guard.lock().expect("peer lock not poisoned");
        let mut records = self.load_records()?;
        let before = records.len();
        records.retain(|_, record| !is_terrible(record, now));
        let removed = before.saturating_sub(records.len());
        if removed > 0 {
            let ordered = retain_bucketed(records, MAX_STORED_PEERS, &self.buckets);
            self.replace_all(&ordered)?;
        }
        Ok(removed)
    }

    /// Returns the bounded tried-collision queue in oldest-first probe order.
    pub fn tried_collisions(&self) -> Result<Vec<TriedCollision>, PeerStoreError> {
        let records = self.load_records()?;
        Ok(
            sanitize_tried_collisions(self.load_tried_collisions()?, &records, &self.buckets)
                .into_iter()
                .map(|collision| TriedCollision {
                    challenger: collision
                        .challenger
                        .parse()
                        .expect("stored collision challenger was validated"),
                    incumbent: collision
                        .incumbent
                        .parse()
                        .expect("stored collision incumbent was validated"),
                    created_at: collision.created_at,
                })
                .collect(),
        )
    }

    /// Resolves every queued collision for one incumbent after an outbound probe.
    ///
    /// A live incumbent remains tried and all challengers remain in new. When
    /// the incumbent cannot complete a handshake, the strongest queued
    /// challenger is promoted and the incumbent is demoted to new.
    pub fn resolve_tried_collision_probe(
        &self,
        incumbent: std::net::SocketAddr,
        alive: bool,
        now: u32,
    ) -> Result<bool, PeerStoreError> {
        let _guard = self.write_guard.lock().expect("peer lock not poisoned");
        let mut records = self.load_records()?;
        let incumbent_key = incumbent.to_string();
        let collisions =
            sanitize_tried_collisions(self.load_tried_collisions()?, &records, &self.buckets);
        let (matching, remaining): (Vec<_>, Vec<_>) = collisions
            .into_iter()
            .partition(|collision| collision.incumbent == incumbent_key);
        if matching.is_empty() {
            return Ok(false);
        }

        if alive {
            if let Some(record) = records.get_mut(&incumbent_key) {
                record.last_success = now;
                record.consecutive_failures = 0;
                record.in_new_table = false;
                record.new_source_groups.clear();
            }
        } else {
            let winner = matching
                .iter()
                .filter_map(|collision| {
                    records
                        .get(&collision.challenger)
                        .map(|record| (peer_priority(record), collision.challenger.as_str()))
                })
                .min_by(|left, right| left.0.cmp(&right.0).then_with(|| left.1.cmp(right.1)))
                .map(|(_, challenger)| challenger.to_owned());
            if let Some(record) = records.get_mut(&incumbent_key) {
                record.in_new_table = true;
            }
            if let Some(winner) = winner {
                if let Some(record) = records.get_mut(&winner) {
                    record.in_new_table = false;
                    record.new_source_groups.clear();
                }
            }
        }
        let ordered = retain_bucketed(records, MAX_STORED_PEERS, &self.buckets);
        let retained = ordered.iter().cloned().collect::<HashMap<_, _>>();
        let remaining = sanitize_tried_collisions(remaining, &retained, &self.buckets);
        self.replace_all_and_collisions(&ordered, &remaining)?;
        Ok(true)
    }

    /// Durably records a connection attempt before network I/O starts.
    ///
    /// The failure count is incremented up front so a process crash cannot
    /// cause the same learned address to be retried immediately on restart.
    pub fn record_attempt(
        &self,
        address: std::net::SocketAddr,
        now: u32,
    ) -> Result<bool, PeerStoreError> {
        self.update_existing(address, |record| {
            record.last_attempt = now;
            record.consecutive_failures = record.consecutive_failures.saturating_add(1);
        })
    }

    /// Records a successful full-history+witness handshake and clears backoff.
    pub fn record_success(
        &self,
        address: std::net::SocketAddr,
        now: u32,
    ) -> Result<bool, PeerStoreError> {
        self.update_existing(address, |record| {
            record.last_success = now;
            record.consecutive_failures = 0;
            record.new_source_groups.clear();
        })
    }

    /// Records the most recent successful outbound handshake latency.
    ///
    /// Zero remains reserved for legacy/unknown records, and extreme values
    /// are capped so a clock anomaly cannot dominate candidate scoring.
    pub fn record_handshake_latency(
        &self,
        address: std::net::SocketAddr,
        millis: u32,
    ) -> Result<bool, PeerStoreError> {
        let millis = millis.clamp(1, MAX_RECORDED_HANDSHAKE_MILLIS);
        self.update_existing(address, |record| {
            record.handshake_millis = millis;
        })
    }

    /// Records completed requested-block payload throughput for candidate scoring.
    pub fn record_block_throughput(
        &self,
        address: std::net::SocketAddr,
        bytes_per_second: u32,
    ) -> Result<bool, PeerStoreError> {
        let bytes_per_second = bytes_per_second.clamp(1, MAX_RECORDED_BLOCK_THROUGHPUT_BPS);
        self.update_existing(address, |record| {
            record.block_throughput_bps = bytes_per_second;
        })
    }

    /// Records a completed synchronization session and forgives prior protocol violations.
    pub fn record_session_success(
        &self,
        address: std::net::SocketAddr,
        now: u32,
    ) -> Result<bool, PeerStoreError> {
        let updated = self.update_existing(address, |record| {
            record.last_success = now;
            record.consecutive_failures = 0;
            record.last_session_success = now;
            record.successful_sessions = record.successful_sessions.saturating_add(1);
        })?;
        self.clear_penalty(address)?;
        Ok(updated)
    }

    /// Durably discourages a non-manual peer after an objective wire-protocol violation.
    ///
    /// Repeated violations double the cooldown from one hour up to one day. The violation
    /// count decays after seven quiet days, and the table is bounded independently from addrman.
    pub fn record_protocol_violation(
        &self,
        address: std::net::SocketAddr,
        now: u32,
    ) -> Result<u32, PeerStoreError> {
        let _guard = self.write_guard.lock().expect("peer lock not poisoned");
        let mut penalties = self.load_penalties()?;
        penalties.retain(|_, penalty| {
            now.saturating_sub(penalty.last_violation) <= PROTOCOL_VIOLATION_DECAY_SECS
        });
        let key = address.to_string();
        let violations = penalties
            .get(&key)
            .map_or(1, |penalty| penalty.violations.saturating_add(1));
        let exponent = u32::from(violations.saturating_sub(1)).min(5);
        let cooldown = INITIAL_PROTOCOL_COOLDOWN_SECS
            .saturating_mul(1_u32 << exponent)
            .min(MAX_PROTOCOL_COOLDOWN_SECS);
        let discouraged_until = now.saturating_add(cooldown);
        penalties.insert(
            key,
            StoredPenalty {
                violations,
                last_violation: now,
                discouraged_until,
            },
        );
        let mut penalties = penalties.into_iter().collect::<Vec<_>>();
        penalties.sort_unstable_by_key(|(_, penalty)| {
            (
                std::cmp::Reverse(penalty.discouraged_until),
                std::cmp::Reverse(penalty.last_violation),
            )
        });
        penalties.truncate(MAX_STORED_PENALTIES);
        self.replace_penalties(&penalties)?;
        Ok(discouraged_until)
    }

    /// Discourages one address until `until` on explicit operator request.
    ///
    /// Unlike [`RedbPeerStore::record_protocol_violation`], this does not
    /// escalate: the caller owns the deadline, bounded by the same one-day
    /// ceiling the automatic cooldown uses, and an existing longer cooldown
    /// is never shortened. The stored record requires at least one recorded
    /// violation, so a manual cooldown on an otherwise clean address occupies
    /// the first escalation step; [`RedbPeerStore::clear_discouragement`]
    /// discards it again.
    pub fn discourage_until(
        &self,
        address: std::net::SocketAddr,
        now: u32,
        until: u32,
    ) -> Result<u32, PeerStoreError> {
        let _guard = self.write_guard.lock().expect("peer lock not poisoned");
        let until = until.min(now.saturating_add(MAX_PROTOCOL_COOLDOWN_SECS));
        let mut penalties = self.load_penalties()?;
        let key = address.to_string();
        let existing = penalties.get(&key);
        let discouraged_until =
            existing.map_or(until, |penalty| penalty.discouraged_until.max(until));
        let violations = existing.map_or(1, |penalty| penalty.violations);
        let last_violation = existing.map_or(now, |penalty| penalty.last_violation);
        penalties.insert(
            key,
            StoredPenalty {
                violations,
                last_violation,
                discouraged_until,
            },
        );
        let mut penalties = penalties.into_iter().collect::<Vec<_>>();
        penalties.sort_unstable_by_key(|(_, penalty)| {
            (
                std::cmp::Reverse(penalty.discouraged_until),
                std::cmp::Reverse(penalty.last_violation),
            )
        });
        penalties.truncate(MAX_STORED_PENALTIES);
        self.replace_penalties(&penalties)?;
        Ok(discouraged_until)
    }

    /// Clears any cooldown for one address on explicit operator request.
    ///
    /// Returns whether a record existed. The address becomes an ordinary
    /// candidate again; its accumulated violation count is discarded with it,
    /// so a later violation restarts escalation from the initial cooldown.
    pub fn clear_discouragement(
        &self,
        address: std::net::SocketAddr,
    ) -> Result<bool, PeerStoreError> {
        let _guard = self.write_guard.lock().expect("peer lock not poisoned");
        let mut penalties = self.load_penalties()?;
        if penalties.remove(&address.to_string()).is_none() {
            return Ok(false);
        }
        let penalties = penalties.into_iter().collect::<Vec<_>>();
        self.replace_penalties(&penalties)?;
        Ok(true)
    }

    /// Removes every address cooldown.
    pub(crate) fn clear_discouragements(&self) -> Result<(), PeerStoreError> {
        let _guard = self.write_guard.lock().expect("peer lock not poisoned");
        self.replace_penalties(&[])
    }

    /// Lists every stored peer address of every network.
    pub(crate) fn known_peers(&self, now: u32) -> Result<Vec<KnownPeer>, PeerStoreError> {
        let penalties = self.load_penalties()?;
        let mut peers = Vec::new();
        for (network, records) in [
            (None, self.load_records()?),
            (Some("onion"), self.load_onion_records()?),
            (Some("i2p"), self.load_i2p_records()?),
        ] {
            for (key, record) in records {
                let (network, host, port) = if let Some(network) = network {
                    // I2P destinations have no port; Core shows zero.
                    let (host, port) = key.rsplit_once(':').unwrap_or((&key, "0"));
                    let port = port.parse();
                    let port = port.map_err(|_| PeerStoreError::Malformed("peer port"))?;
                    (network, host.to_owned(), port)
                } else {
                    let socket = std::net::SocketAddr::from_str(&key)
                        .map_err(|_| PeerStoreError::Malformed("peer address key"))?;
                    let network = match socket.ip() {
                        ip if crate::p2p::is_cjdns_address(ip) => "cjdns",
                        ip if ip.is_ipv4() => "ipv4",
                        _ => "ipv6",
                    };
                    (network, socket.ip().to_string(), socket.port())
                };
                let penalty = penalties.get(&key);
                peers.push(KnownPeer {
                    network,
                    host,
                    port,
                    services: record.services,
                    last_seen: record.last_seen,
                    tried: record.last_success != 0,
                    usable: !is_terrible(&record, now)
                        && penalty.is_none_or(|penalty| penalty.discouraged_until <= now),
                });
            }
        }
        Ok(peers)
    }

    /// Seeds one operator-supplied routable address as an untried dial
    /// candidate, returning whether it was retained.
    ///
    /// This enters the new table exactly like a peer-learned address, so it
    /// is subject to the same acceptability, source-group quota, and bucket
    /// bounds — an operator cannot use it to exceed the pool's limits. It
    /// does not claim a handshake that never happened; the address is tried
    /// on the ordinary schedule. The backing store for the `addnode add`
    /// operator RPC.
    pub fn insert_manual(
        &self,
        address: std::net::SocketAddr,
        now: u32,
    ) -> Result<bool, PeerStoreError> {
        let services = ServiceFlags::NETWORK | ServiceFlags::WITNESS;
        if !self.acceptable(address) {
            return Ok(false);
        }
        let stats = self.insert_discovered(
            address,
            &[PeerAddress {
                socket: address,
                services,
                last_seen: now,
            }],
            now,
        )?;
        Ok(stats.accepted > 0)
    }

    /// Removes one routable address from the candidate pool, returning
    /// whether a record existed. The backing store for `addnode remove`.
    ///
    /// It clears only the stored candidate; it does not ban the address, so
    /// the node may learn it again from a peer. To keep an address from
    /// being dialed, use the cooldown surface (`setban`) instead.
    pub fn forget_peer(&self, address: std::net::SocketAddr) -> Result<bool, PeerStoreError> {
        let _guard = self.write_guard.lock().expect("peer lock not poisoned");
        let mut records = self.load_records()?;
        if records.remove(&address.to_string()).is_none() {
            return Ok(false);
        }
        let records = records.into_iter().collect::<Vec<_>>();
        self.replace_all(&records)?;
        Ok(true)
    }

    /// Returns every stored cooldown with its deadline, newest deadline first.
    pub fn discouragements(
        &self,
        now: u32,
    ) -> Result<Vec<(std::net::SocketAddr, u32)>, PeerStoreError> {
        let mut active = self
            .load_penalties()?
            .into_iter()
            .filter_map(|(address, penalty)| {
                (penalty.discouraged_until > now)
                    .then(|| {
                        std::net::SocketAddr::from_str(&address)
                            .ok()
                            .map(|address| (address, penalty.discouraged_until))
                    })
                    .flatten()
            })
            .collect::<Vec<_>>();
        active.sort_unstable_by_key(|(address, until)| {
            (std::cmp::Reverse(*until), address.to_string())
        });
        Ok(active)
    }

    /// Returns all addresses whose objective protocol cooldown is still active.
    pub fn discouraged_addresses(
        &self,
        now: u32,
    ) -> Result<Vec<std::net::SocketAddr>, PeerStoreError> {
        Ok(self
            .load_penalties()?
            .into_iter()
            .filter_map(|(address, penalty)| {
                (penalty.discouraged_until > now)
                    .then(|| std::net::SocketAddr::from_str(&address).ok())
                    .flatten()
            })
            .collect())
    }

    /// Returns whether the address is under an active protocol-violation cooldown.
    pub fn is_discouraged(
        &self,
        address: std::net::SocketAddr,
        now: u32,
    ) -> Result<bool, PeerStoreError> {
        Ok(self
            .load_penalties()?
            .get(&address.to_string())
            .is_some_and(|penalty| penalty.discouraged_until > now))
    }

    /// Returns the number of persisted records.
    pub fn len(&self) -> Result<usize, PeerStoreError> {
        Ok(self.load_records()?.len())
    }

    /// Returns whether the store contains no peer records.
    pub fn is_empty(&self) -> Result<bool, PeerStoreError> {
        Ok(self.len()? == 0)
    }

    fn update_existing(
        &self,
        address: std::net::SocketAddr,
        update: impl FnOnce(&mut StoredPeer),
    ) -> Result<bool, PeerStoreError> {
        let _guard = self.write_guard.lock().expect("peer lock not poisoned");
        let mut records = self.load_records()?;
        let key = address.to_string();
        let Some(record) = records.get_mut(&key) else {
            return Ok(false);
        };
        update(record);
        let records = retain_bucketed(records, MAX_STORED_PEERS, &self.buckets);
        self.replace_all(&records)?;
        Ok(records.iter().any(|(stored, _)| stored == &key))
    }

    fn load_records(&self) -> Result<HashMap<String, StoredPeer>, PeerStoreError> {
        let transaction = self.db.begin_read()?;
        let table = transaction.open_table(PEERS)?;
        let mut records = HashMap::new();
        for row in table.iter()? {
            let (key, value) = row?;
            let key = key.value().to_owned();
            if std::net::SocketAddr::from_str(&key).is_err() {
                return Err(PeerStoreError::Malformed("peer address key"));
            }
            records.insert(key, decode_stored_peer(value.value())?);
        }
        Ok(records)
    }

    fn load_tried_collisions(&self) -> Result<Vec<StoredTriedCollision>, PeerStoreError> {
        let transaction = self.db.begin_read()?;
        let table = transaction.open_table(META)?;
        let Some(encoded) = table.get(TRIED_COLLISIONS_KEY)? else {
            return Ok(Vec::new());
        };
        decode_stored_tried_collisions(encoded.value())
    }

    fn load_penalties(&self) -> Result<HashMap<String, StoredPenalty>, PeerStoreError> {
        let transaction = self.db.begin_read()?;
        let table = transaction.open_table(PENALTIES)?;
        let mut penalties = HashMap::new();
        for row in table.iter()? {
            let (key, value) = row?;
            let key = key.value().to_owned();
            if std::net::SocketAddr::from_str(&key).is_err() {
                return Err(PeerStoreError::Malformed("peer penalty address key"));
            }
            penalties.insert(key, decode_stored_penalty(value.value())?);
        }
        Ok(penalties)
    }

    fn clear_penalty(&self, address: std::net::SocketAddr) -> Result<(), PeerStoreError> {
        let _guard = self.write_guard.lock().expect("peer lock not poisoned");
        let transaction = self.db.begin_write()?;
        {
            let mut table = transaction.open_table(PENALTIES)?;
            table.remove(address.to_string().as_str())?;
        }
        transaction.commit()?;
        Ok(())
    }

    fn replace_all(&self, records: &[(String, StoredPeer)]) -> Result<(), PeerStoreError> {
        let records_by_key = records.iter().cloned().collect::<HashMap<_, _>>();
        let collisions = sanitize_tried_collisions(
            self.load_tried_collisions()?,
            &records_by_key,
            &self.buckets,
        );
        self.replace_all_and_collisions(records, &collisions)
    }

    fn replace_all_and_collisions(
        &self,
        records: &[(String, StoredPeer)],
        collisions: &[StoredTriedCollision],
    ) -> Result<(), PeerStoreError> {
        let transaction = self.db.begin_write()?;
        {
            let mut table = transaction.open_table(PEERS)?;
            let keys = table
                .iter()?
                .map(|row| row.map(|(key, _)| key.value().to_owned()))
                .collect::<Result<Vec<_>, _>>()?;
            for key in keys {
                table.remove(key.as_str())?;
            }
            for (key, record) in records {
                let encoded = serde_json::to_vec(record)?;
                table.insert(key.as_str(), encoded.as_slice())?;
            }
            let encoded = serde_json::to_vec(collisions)?;
            if encoded.len() > MAX_STORED_TRIED_COLLISIONS_BYTES {
                return Err(PeerStoreError::Malformed(
                    "tried collision metadata exceeds size limit",
                ));
            }
            let mut meta = transaction.open_table(META)?;
            meta.insert(TRIED_COLLISIONS_KEY, encoded.as_slice())?;
        }
        transaction.commit()?;
        Ok(())
    }

    fn replace_penalties(
        &self,
        penalties: &[(String, StoredPenalty)],
    ) -> Result<(), PeerStoreError> {
        let transaction = self.db.begin_write()?;
        {
            let mut table = transaction.open_table(PENALTIES)?;
            let keys = table
                .iter()?
                .map(|row| row.map(|(key, _)| key.value().to_owned()))
                .collect::<Result<Vec<_>, _>>()?;
            for key in keys {
                table.remove(key.as_str())?;
            }
            for (key, penalty) in penalties {
                let encoded = serde_json::to_vec(penalty)?;
                table.insert(key.as_str(), encoded.as_slice())?;
            }
        }
        transaction.commit()?;
        Ok(())
    }
}

fn decode_stored_peer(input: &[u8]) -> Result<StoredPeer, PeerStoreError> {
    if input.len() > MAX_STORED_PEER_BYTES {
        return Err(PeerStoreError::Malformed("peer record exceeds size limit"));
    }
    let record: StoredPeer = serde_json::from_slice(input)?;
    if !valid_source_group(&record.source_group) {
        return Err(PeerStoreError::Malformed("peer source group"));
    }
    if (record.last_session_success == 0) != (record.successful_sessions == 0)
        || record.last_session_success > record.last_success
    {
        return Err(PeerStoreError::Malformed("peer session success history"));
    }
    if record.handshake_millis > MAX_RECORDED_HANDSHAKE_MILLIS {
        return Err(PeerStoreError::Malformed("peer handshake latency"));
    }
    if record.block_throughput_bps > MAX_RECORDED_BLOCK_THROUGHPUT_BPS {
        return Err(PeerStoreError::Malformed("peer block throughput"));
    }
    if record.in_new_table && record.last_success == 0 {
        return Err(PeerStoreError::Malformed("peer table membership"));
    }
    let mut references = HashSet::new();
    if record.new_source_groups.len() >= MAX_NEW_REFERENCES
        || record.new_source_groups.iter().any(|group| {
            group == &record.source_group || !valid_source_group(group) || !references.insert(group)
        })
        || (record_is_tried(&record) && !record.new_source_groups.is_empty())
    {
        return Err(PeerStoreError::Malformed("peer new-table references"));
    }
    Ok(record)
}

fn decode_stored_penalty(input: &[u8]) -> Result<StoredPenalty, PeerStoreError> {
    if input.len() > MAX_STORED_PENALTY_BYTES {
        return Err(PeerStoreError::Malformed(
            "peer penalty record exceeds size limit",
        ));
    }
    let penalty: StoredPenalty = serde_json::from_slice(input)?;
    if penalty.violations == 0 || penalty.discouraged_until < penalty.last_violation {
        return Err(PeerStoreError::Malformed("peer penalty values"));
    }
    Ok(penalty)
}

fn decode_stored_tried_collisions(
    input: &[u8],
) -> Result<Vec<StoredTriedCollision>, PeerStoreError> {
    if input.len() > MAX_STORED_TRIED_COLLISIONS_BYTES {
        return Err(PeerStoreError::Malformed(
            "tried collision metadata exceeds size limit",
        ));
    }
    let collisions: Vec<StoredTriedCollision> = serde_json::from_slice(input)?;
    if collisions.len() > MAX_TRIED_COLLISIONS {
        return Err(PeerStoreError::Malformed("too many tried collisions"));
    }
    let mut challengers = std::collections::HashSet::new();
    for collision in &collisions {
        if collision.created_at == 0
            || collision.challenger == collision.incumbent
            || std::net::SocketAddr::from_str(&collision.challenger).is_err()
            || std::net::SocketAddr::from_str(&collision.incumbent).is_err()
            || !challengers.insert(collision.challenger.as_str())
        {
            return Err(PeerStoreError::Malformed("tried collision metadata"));
        }
    }
    Ok(collisions)
}

/// Validates one untrusted persisted peer-address JSON value.
pub fn validate_stored_peer_record(input: &[u8]) -> Result<(), PeerStoreError> {
    decode_stored_peer(input).map(drop)
}

/// Validates one untrusted persisted protocol-penalty JSON value.
pub fn validate_stored_peer_penalty(input: &[u8]) -> Result<(), PeerStoreError> {
    decode_stored_penalty(input).map(drop)
}

/// Validates untrusted persisted tried-collision queue JSON.
pub fn validate_stored_tried_collisions(input: &[u8]) -> Result<(), PeerStoreError> {
    decode_stored_tried_collisions(input).map(drop)
}

fn valid_source_group(group: &str) -> bool {
    let mut parts = group.split(':');
    let Some(family) = parts.next() else {
        return false;
    };
    let Some(first) = parts.next() else {
        return false;
    };
    let Some(second) = parts.next() else {
        return false;
    };
    if parts.next().is_some() {
        return false;
    }
    match family {
        "v4" => {
            first
                .parse::<u8>()
                .is_ok_and(|value| value.to_string() == first)
                && second
                    .parse::<u8>()
                    .is_ok_and(|value| value.to_string() == second)
        }
        "v6" => {
            u16::from_str_radix(first, 16).is_ok_and(|value| format!("{value:x}") == first)
                && u16::from_str_radix(second, 16).is_ok_and(|value| format!("{value:x}") == second)
        }
        // ASN groups exist only when an asmap derivation produced them, but
        // records persisted under one map stay valid after the map is
        // replaced or removed, so the family is always accepted. ASN 0 is
        // reserved (RFC 7607) and doubles as the derivation's "unknown", so
        // it can never be a group.
        ASN_SOURCE_GROUP_FAMILY => {
            first
                .parse::<u32>()
                .is_ok_and(|value| value != 0 && value.to_string() == first)
                && second == "0"
        }
        // The onion address book shares this record type but has no IP
        // range to diversify across, so its entries carry one fixed marker
        // group. `source_group` never produces it for a routable address.
        // A name-proxy bootstrap carries one for the opposite reason: the
        // record is a routable address, but the peer that taught it had none
        // this node could see.
        ONION_SOURCE_GROUP_FAMILY
        | I2P_SOURCE_GROUP_FAMILY
        | SEED_NAME_SOURCE_GROUP_FAMILY
        | CJDNS_SOURCE_GROUP_FAMILY => first == "0" && second == "0",
        _ => false,
    }
}

fn normalize_last_seen(last_seen: u32, now: u32) -> u32 {
    let plausible =
        last_seen > MIN_REASONABLE_TIMESTAMP && last_seen <= now.saturating_add(MAX_FUTURE_SECS);
    let normalized = if plausible {
        last_seen
    } else {
        now.saturating_sub(BAD_TIMESTAMP_REPLACEMENT_AGE_SECS)
    };
    normalized.saturating_sub(ADDRESS_TIME_PENALTY_SECS)
}

fn is_terrible(record: &StoredPeer, now: u32) -> bool {
    if record.last_attempt != 0
        && record.last_attempt >= now.saturating_sub(TERRIBLE_RECENT_ATTEMPT_SECS)
    {
        return false;
    }
    if record.last_seen > now.saturating_add(MAX_FUTURE_SECS)
        || record.last_seen == 0
        || now.saturating_sub(record.last_seen) > ADDRESS_HORIZON_SECS
    {
        return true;
    }
    if record.last_success == 0 {
        return record.consecutive_failures >= TERRIBLE_UNPROVEN_FAILURES;
    }
    now.saturating_sub(record.last_success) > TERRIBLE_PROVEN_SUCCESS_HORIZON_SECS
        && record.consecutive_failures >= TERRIBLE_PROVEN_FAILURES
}

fn retry_ready(record: &StoredPeer, now: u32) -> bool {
    if record.consecutive_failures == 0 {
        return true;
    }
    let exponent = u32::from(record.consecutive_failures.saturating_sub(1)).min(9);
    let delay = INITIAL_RETRY_BACKOFF_SECS
        .saturating_mul(1_u32 << exponent)
        .min(MAX_RETRY_BACKOFF_SECS);
    now.saturating_sub(record.last_attempt) >= delay
}

fn peer_priority(record: &StoredPeer) -> PeerPriority {
    (
        record.consecutive_failures,
        u8::from(record.last_session_success == 0),
        std::cmp::Reverse(record.last_session_success),
        std::cmp::Reverse(record.successful_sessions),
        u8::from(record.handshake_millis == 0),
        record.handshake_millis,
        std::cmp::Reverse(record.block_throughput_bps),
        std::cmp::Reverse(record.last_success),
        std::cmp::Reverse(record.last_seen),
    )
}

fn bucket_hash(key: &[u8; BUCKET_KEY_LEN], domain: &[u8], components: &[&[u8]]) -> u64 {
    let mut engine = sha256::Hash::engine();
    engine.input(key);
    engine.input(
        &u64::try_from(domain.len())
            .expect("bucket domain length fits u64")
            .to_le_bytes(),
    );
    engine.input(domain);
    for component in components {
        engine.input(
            &u64::try_from(component.len())
                .expect("bucket component length fits u64")
                .to_le_bytes(),
        );
        engine.input(component);
    }
    let digest = sha256::Hash::from_engine(engine).to_byte_array();
    u64::from_le_bytes(digest[..8].try_into().expect("SHA-256 prefix is fixed"))
}

fn address_bucket_key(address: std::net::SocketAddr) -> Vec<u8> {
    let mut encoded = Vec::with_capacity(19);
    match address.ip() {
        IpAddr::V4(ip) => {
            encoded.push(4);
            encoded.extend_from_slice(&ip.octets());
        }
        IpAddr::V6(ip) => {
            encoded.push(6);
            encoded.extend_from_slice(&ip.octets());
        }
    }
    encoded.extend_from_slice(&address.port().to_be_bytes());
    encoded
}

fn new_bucket(keys: &BucketKeys, address: std::net::SocketAddr, learned_from: &str) -> u16 {
    let address_group = keys.address_group(address.ip());
    let selector = bucket_hash(
        &keys.hash_key,
        b"new-source",
        &[learned_from.as_bytes(), address_group.as_bytes()],
    ) % NEW_BUCKETS_PER_SOURCE_GROUP;
    let selector = selector.to_le_bytes();
    u16::try_from(
        bucket_hash(
            &keys.hash_key,
            b"new-bucket",
            &[learned_from.as_bytes(), &selector],
        ) % u64::from(NEW_BUCKET_COUNT),
    )
    .expect("new bucket index fits u16")
}

fn new_buckets(keys: &BucketKeys, address: std::net::SocketAddr, record: &StoredPeer) -> Vec<u16> {
    std::iter::once(record.source_group.as_str())
        .chain(record.new_source_groups.iter().map(String::as_str))
        .map(|source| new_bucket(keys, address, source))
        .collect::<HashSet<_>>()
        .into_iter()
        .collect()
}

fn accept_new_reference(reference_count: usize) -> bool {
    accept_new_reference_roll(reference_count, rand::random())
}

fn maybe_add_new_reference(
    primary: &str,
    remains_new: bool,
    candidate: &str,
    references: &mut Vec<String>,
) {
    if remains_new
        && candidate != primary
        && !references.iter().any(|group| group == candidate)
        && 1 + references.len() < MAX_NEW_REFERENCES
        && accept_new_reference(1 + references.len())
    {
        references.push(candidate.to_owned());
    }
}

fn accept_new_reference_roll(reference_count: usize, roll: u64) -> bool {
    let denominator = 1_u64 << reference_count.min(MAX_NEW_REFERENCES);
    roll % denominator == 0
}

fn tried_bucket(keys: &BucketKeys, address: std::net::SocketAddr) -> u16 {
    let address_key = address_bucket_key(address);
    let address_group = keys.address_group(address.ip());
    let selector = bucket_hash(&keys.hash_key, b"tried-address", &[&address_key])
        % TRIED_BUCKETS_PER_ADDRESS_GROUP;
    let selector = selector.to_le_bytes();
    u16::try_from(
        bucket_hash(
            &keys.hash_key,
            b"tried-bucket",
            &[address_group.as_bytes(), &selector],
        ) % u64::from(TRIED_BUCKET_COUNT),
    )
    .expect("tried bucket index fits u16")
}

fn tried_position(keys: &BucketKeys, address: std::net::SocketAddr) -> (u16, u8) {
    let bucket = tried_bucket(keys, address);
    let address_key = address_bucket_key(address);
    let slot = bucket_hash(
        &keys.hash_key,
        b"tried-slot",
        &[&bucket.to_le_bytes(), &address_key],
    ) % u64::try_from(BUCKET_CAPACITY).expect("bucket capacity fits u64");
    (
        bucket,
        u8::try_from(slot).expect("tried slot index fits u8"),
    )
}

fn peer_bucket(
    keys: &BucketKeys,
    address: std::net::SocketAddr,
    record: &StoredPeer,
) -> PeerBucket {
    if record_is_tried(record) {
        (true, tried_bucket(keys, address))
    } else {
        (false, new_bucket(keys, address, &record.source_group))
    }
}

fn record_is_tried(record: &StoredPeer) -> bool {
    record.last_success != 0 && !record.in_new_table
}

fn sanitize_tried_collisions(
    collisions: Vec<StoredTriedCollision>,
    records: &HashMap<String, StoredPeer>,
    keys: &BucketKeys,
) -> Vec<StoredTriedCollision> {
    collisions
        .into_iter()
        .filter(|collision| {
            let Some(challenger) = records.get(&collision.challenger) else {
                return false;
            };
            let Some(incumbent) = records.get(&collision.incumbent) else {
                return false;
            };
            let Ok(challenger_address) = std::net::SocketAddr::from_str(&collision.challenger)
            else {
                return false;
            };
            let Ok(incumbent_address) = std::net::SocketAddr::from_str(&collision.incumbent) else {
                return false;
            };
            !record_is_tried(challenger)
                && record_is_tried(incumbent)
                && tried_position(keys, challenger_address)
                    == tried_position(keys, incumbent_address)
        })
        .collect()
}

fn retain_bucketed(
    records: HashMap<String, StoredPeer>,
    limit: usize,
    keys: &BucketKeys,
) -> Vec<(String, StoredPeer)> {
    let mut ordered = records.into_iter().collect::<Vec<_>>();
    ordered.sort_unstable_by(|(left_address, left), (right_address, right)| {
        peer_priority(left)
            .cmp(&peer_priority(right))
            .then_with(|| left_address.cmp(right_address))
    });
    let mut new_bucket_counts = HashMap::new();
    let mut tried_positions = HashSet::new();
    let mut retained = Vec::with_capacity(limit.min(ordered.len()));
    for (address, record) in ordered {
        let socket = std::net::SocketAddr::from_str(&address)
            .expect("stored peer address was validated before retention");
        if record_is_tried(&record) {
            if !tried_positions.insert(tried_position(keys, socket)) {
                continue;
            }
        } else {
            let available = new_buckets(keys, socket, &record)
                .into_iter()
                .filter(|bucket| {
                    new_bucket_counts.get(bucket).copied().unwrap_or(0) < BUCKET_CAPACITY
                })
                .collect::<Vec<_>>();
            if available.is_empty() {
                continue;
            }
            for bucket in available {
                *new_bucket_counts.entry(bucket).or_insert(0_usize) += 1;
            }
        }
        retained.push((address, record));
        if retained.len() == limit {
            break;
        }
    }
    retained
}

fn diversify_candidates(
    keys: &BucketKeys,
    ordered: Vec<PrioritizedPeer>,
    limit: usize,
) -> Vec<std::net::SocketAddr> {
    let mut group_indexes = HashMap::new();
    let mut groups: Vec<Vec<(PeerBucket, std::net::SocketAddr)>> = Vec::new();
    for (_, bucket, address) in ordered {
        let group = keys.address_group(address.ip());
        let index = *group_indexes.entry(group).or_insert_with(|| {
            groups.push(Vec::new());
            groups.len() - 1
        });
        groups[index].push((bucket, address));
    }
    let groups = groups
        .into_iter()
        .map(diversify_peer_buckets)
        .collect::<Vec<_>>();

    let mut selected = Vec::with_capacity(limit);
    let mut offset = 0;
    while selected.len() < limit {
        let before = selected.len();
        for group in &groups {
            if let Some(address) = group.get(offset) {
                selected.push(*address);
                if selected.len() == limit {
                    break;
                }
            }
        }
        if selected.len() == before {
            break;
        }
        offset += 1;
    }
    selected
}

fn diversify_peer_buckets(
    ordered: Vec<(PeerBucket, std::net::SocketAddr)>,
) -> Vec<std::net::SocketAddr> {
    let mut bucket_indexes = HashMap::new();
    let mut buckets: Vec<Vec<std::net::SocketAddr>> = Vec::new();
    for (bucket, address) in ordered {
        let index = *bucket_indexes.entry(bucket).or_insert_with(|| {
            buckets.push(Vec::new());
            buckets.len() - 1
        });
        buckets[index].push(address);
    }
    let mut selected = Vec::with_capacity(buckets.iter().map(Vec::len).sum());
    let mut offset = 0;
    loop {
        let before = selected.len();
        for bucket in &buckets {
            if let Some(address) = bucket.get(offset) {
                selected.push(*address);
            }
        }
        if selected.len() == before {
            break;
        }
        offset += 1;
    }
    selected
}

fn source_group(ip: IpAddr) -> String {
    match ip {
        IpAddr::V4(ip) => {
            let octets = ip.octets();
            format!("v4:{}:{}", octets[0], octets[1])
        }
        IpAddr::V6(ip) => {
            let segments = ip.segments();
            format!("v6:{:x}:{:x}", segments[0], segments[1])
        }
    }
}

fn acceptable_ip(ip: IpAddr, network: Network, cjdns_reachable: bool) -> bool {
    if network == Network::Regtest {
        return !ip.is_unspecified() && !ip.is_multicast();
    }
    match ip {
        IpAddr::V4(ip) => {
            let [a, b, c, _] = ip.octets();
            !(a == 0
                || a == 10
                || a == 127
                || (a == 100 && (64..=127).contains(&b))
                || (a == 169 && b == 254)
                || (a == 172 && (16..=31).contains(&b))
                || (a == 192 && b == 0)
                || (a == 192 && b == 168)
                || (a == 198 && (b == 18 || b == 19))
                || (a == 198 && b == 51 && c == 100)
                || (a == 203 && b == 0 && c == 113)
                || a >= 224)
        }
        IpAddr::V6(ip) => {
            if let Some(mapped) = ip.to_ipv4_mapped() {
                return acceptable_ip(IpAddr::V4(mapped), network, cjdns_reachable);
            }
            let segments = ip.segments();
            // Within the RFC 4193 unique-local block, `fc00::/8` is the
            // CJDNS overlay and becomes eligible exactly when a local
            // `cjdroute` interface is declared reachable; `fd00::/8` stays
            // unroutable unconditionally.
            let unique_local_excluded = if crate::p2p::is_cjdns_address(IpAddr::V6(ip)) {
                !cjdns_reachable
            } else {
                segments[0] & 0xfe00 == 0xfc00
            };
            !(ip.is_unspecified()
                || ip.is_loopback()
                || ip.is_multicast()
                || unique_local_excluded
                || segments[0] & 0xffc0 == 0xfe80
                || (segments[0] == 0x2001 && segments[1] == 0x0db8)
                || (segments[0] == 0x2001 && matches!(segments[1] & 0xfff0, 0x0010 | 0x0020)))
        }
    }
}

/// Returns whether a resolved socket is eligible for outbound use on `network`.
///
/// Public networks exclude local, private, documentation, transition, multicast, and other
/// reserved ranges, including the whole `fc00::/7` unique-local block. Regtest deliberately
/// permits local addresses for isolated test networks.
pub fn is_acceptable_peer_address(address: std::net::SocketAddr, network: Network) -> bool {
    is_acceptable_peer_address_with_cjdns(address, network, false)
}

/// Returns whether a resolved socket is eligible for outbound use on `network`,
/// admitting `fc00::/8` CJDNS overlay addresses when `cjdns_reachable`.
pub fn is_acceptable_peer_address_with_cjdns(
    address: std::net::SocketAddr,
    network: Network,
    cjdns_reachable: bool,
) -> bool {
    address.port() != 0 && acceptable_ip(address.ip(), network, cjdns_reachable)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn learned(socket: &str, services: ServiceFlags, last_seen: u32) -> PeerAddress {
        PeerAddress {
            socket: socket.parse().unwrap(),
            services,
            last_seen,
        }
    }

    fn plain_keys(hash_key: [u8; BUCKET_KEY_LEN]) -> BucketKeys {
        BucketKeys {
            hash_key,
            asmap: None,
        }
    }

    fn tried_collision_pairs(
        keys: &BucketKeys,
        count: usize,
    ) -> Vec<(std::net::SocketAddr, std::net::SocketAddr)> {
        let mut incumbents = HashMap::new();
        let mut used_positions = HashSet::new();
        let mut pairs = Vec::new();
        for third in 0_u8..=u8::MAX {
            for fourth in 1_u8..=u8::MAX {
                let address = format!("1.1.{third}.{fourth}:8333").parse().unwrap();
                let position = tried_position(keys, address);
                if used_positions.contains(&position) {
                    continue;
                }
                if let Some(incumbent) = incumbents.remove(&position) {
                    used_positions.insert(position);
                    pairs.push((incumbent, address));
                    if pairs.len() == count {
                        return pairs;
                    }
                } else {
                    incumbents.insert(position, address);
                }
            }
        }
        panic!("test address space should produce enough tried-slot collisions");
    }

    #[test]
    fn persists_network_bound_fresh_full_service_candidates() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("peers.redb");
        let now: u32 = 1_800_000_000;
        let services = ServiceFlags::NETWORK | ServiceFlags::WITNESS;
        let store = RedbPeerStore::open(&path, Network::Signet).unwrap();
        let stats = store
            .insert_discovered(
                "8.8.4.4:38333".parse().unwrap(),
                &[
                    learned("1.1.1.1:38333", services, now),
                    learned("10.0.0.1:38333", services, now),
                    learned("9.9.9.9:38333", ServiceFlags::NETWORK, now),
                ],
                now,
            )
            .unwrap();
        assert_eq!(
            stats,
            PeerInsertStats {
                accepted: 1,
                rejected: 2
            }
        );
        drop(store);

        let reopened = RedbPeerStore::open(&path, Network::Signet).unwrap();
        assert_eq!(
            reopened.candidates(now, 16).unwrap(),
            vec!["1.1.1.1:38333".parse().unwrap()]
        );
        drop(reopened);
        assert!(matches!(
            RedbPeerStore::open(path, Network::Bitcoin),
            Err(PeerStoreError::NetworkMismatch)
        ));
    }

    #[test]
    fn bucket_key_migrates_legacy_metadata_persists_and_rejects_corruption() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("legacy.redb");
        let genesis = bitcoin::blockdata::constants::genesis_block(Network::Signet)
            .block_hash()
            .to_byte_array();
        let database = Database::create(&path).unwrap();
        let transaction = database.begin_write().unwrap();
        {
            let mut meta = transaction.open_table(META).unwrap();
            meta.insert(GENESIS_KEY, genesis.as_slice()).unwrap();
            let _peers = transaction.open_table(PEERS).unwrap();
            let _penalties = transaction.open_table(PENALTIES).unwrap();
        }
        transaction.commit().unwrap();
        drop(database);

        let store = RedbPeerStore::open(&path, Network::Signet).unwrap();
        let key = store.buckets.hash_key;
        let address = "1.2.3.4:38333".parse().unwrap();
        let new = new_bucket(&store.buckets, address, "v4:8:8");
        let tried = tried_bucket(&store.buckets, address);
        drop(store);

        let reopened = RedbPeerStore::open(&path, Network::Signet).unwrap();
        assert_eq!(reopened.buckets.hash_key, key);
        assert_eq!(new_bucket(&reopened.buckets, address, "v4:8:8"), new);
        assert_eq!(tried_bucket(&reopened.buckets, address), tried);
        let transaction = reopened.db.begin_write().unwrap();
        {
            let mut meta = transaction.open_table(META).unwrap();
            meta.insert(BUCKET_KEY, &[1_u8, 2, 3][..]).unwrap();
        }
        transaction.commit().unwrap();
        drop(reopened);
        assert!(matches!(
            RedbPeerStore::open(path, Network::Signet),
            Err(PeerStoreError::Malformed("peer bucket key"))
        ));
    }

    #[test]
    fn verified_peers_are_immediately_persisted_and_service_filtered() {
        let directory = TempDir::new().unwrap();
        let now = 1_800_000_000;
        let address = "127.0.0.1:18444".parse().unwrap();
        let store =
            RedbPeerStore::open(directory.path().join("peers.redb"), Network::Regtest).unwrap();
        assert!(
            !store
                .insert_verified(address, ServiceFlags::NETWORK, now)
                .unwrap()
        );
        assert!(store.is_empty().unwrap());
        assert!(
            store
                .insert_verified(address, ServiceFlags::NETWORK | ServiceFlags::WITNESS, now,)
                .unwrap()
        );
        assert_eq!(store.candidates(now, 16).unwrap(), vec![address]);

        let public =
            RedbPeerStore::open(directory.path().join("public.redb"), Network::Bitcoin).unwrap();
        assert!(
            !public
                .insert_verified(
                    "10.0.0.1:8333".parse().unwrap(),
                    ServiceFlags::NETWORK | ServiceFlags::WITNESS,
                    now,
                )
                .unwrap()
        );
        assert!(public.is_empty().unwrap());
    }

    #[test]
    fn normalizes_bad_times_rejects_stale_and_caps_each_source_group() {
        let directory = TempDir::new().unwrap();
        let store =
            RedbPeerStore::open(directory.path().join("peers.redb"), Network::Regtest).unwrap();
        let now = 1_800_000_000;
        let services = ServiceFlags::NETWORK | ServiceFlags::WITNESS;
        let mut addresses = (1_u16..=70)
            .map(|port| learned(&format!("127.0.0.1:{}", 20_000 + port), services, now))
            .collect::<Vec<_>>();
        addresses.push(learned(
            "127.0.0.1:30000",
            services,
            now - ADDRESS_HORIZON_SECS - 1,
        ));
        addresses.push(learned("127.0.0.1:30001", services, 0));
        let stats = store
            .insert_discovered("127.0.0.2:18444".parse().unwrap(), &addresses, now)
            .unwrap();
        assert_eq!(stats.accepted, MAX_PEERS_PER_SOURCE_GROUP);
        assert_eq!(store.len().unwrap(), MAX_PEERS_PER_SOURCE_GROUP);
        assert_eq!(
            store.candidates(now, 100).unwrap().len(),
            MAX_PEERS_PER_SOURCE_GROUP
        );
        let promoted = store.candidates(now, 1).unwrap()[0];
        assert!(
            store
                .record_success(promoted, now.saturating_add(1))
                .unwrap()
        );
        let stats = store
            .insert_discovered(
                "127.0.0.2:18444".parse().unwrap(),
                &[learned("127.0.0.1:41000", services, now.saturating_add(2))],
                now.saturating_add(2),
            )
            .unwrap();
        assert_eq!(stats.accepted, 1);
        assert_eq!(store.len().unwrap(), MAX_PEERS_PER_SOURCE_GROUP + 1);
        assert!(
            store
                .insert_verified(
                    "127.0.0.1:40000".parse().unwrap(),
                    services,
                    now.saturating_add(1),
                )
                .unwrap()
        );
        assert_eq!(store.len().unwrap(), MAX_PEERS_PER_SOURCE_GROUP + 2);
        store
            .insert_discovered(
                "127.0.0.2:18444".parse().unwrap(),
                &[],
                now + ADDRESS_HORIZON_SECS,
            )
            .unwrap();
        assert!(store.is_empty().unwrap());
    }

    #[test]
    fn rejects_reserved_ipv6_and_private_ipv4_mapped_addresses() {
        for address in [
            "2001:10::1".parse().unwrap(),
            "2001:20::1".parse().unwrap(),
            "::ffff:10.0.0.1".parse().unwrap(),
        ] {
            assert!(!acceptable_ip(IpAddr::V6(address), Network::Bitcoin, false));
        }
        assert!(acceptable_ip(
            IpAddr::V6("::ffff:1.1.1.1".parse().unwrap()),
            Network::Bitcoin,
            false
        ));
    }

    #[test]
    fn cjdns_acceptability_is_a_policy_decision_and_fd00_never_qualifies() {
        let cjdns: IpAddr = "fc32:17ea:e415:c3bf:9808:149d:b5a2:c9aa".parse().unwrap();
        let unique_local: IpAddr = "fd00::1".parse().unwrap();
        assert!(!acceptable_ip(cjdns, Network::Bitcoin, false));
        assert!(acceptable_ip(cjdns, Network::Bitcoin, true));
        assert!(!acceptable_ip(unique_local, Network::Bitcoin, false));
        assert!(
            !acceptable_ip(unique_local, Network::Bitcoin, true),
            "fd00::/8 is not CJDNS and stays unroutable under every policy"
        );
        assert!(!is_acceptable_peer_address(
            "[fc32:17ea:e415:c3bf:9808:149d:b5a2:c9aa]:8333"
                .parse()
                .unwrap(),
            Network::Bitcoin
        ));
    }

    #[test]
    fn terrible_entry_boundaries_match_core_style_rules() {
        let now = 1_800_000_000;
        let mut record = StoredPeer {
            services: (ServiceFlags::NETWORK | ServiceFlags::WITNESS).to_u64(),
            last_seen: now,
            source_group: "v4:127:0".to_owned(),
            last_attempt: 0,
            last_success: 0,
            consecutive_failures: 0,
            last_session_success: 0,
            successful_sessions: 0,
            handshake_millis: 0,
            block_throughput_bps: 0,
            in_new_table: false,
            new_source_groups: Vec::new(),
        };
        assert!(!is_terrible(&record, now));
        record.last_seen = now.saturating_add(MAX_FUTURE_SECS);
        assert!(!is_terrible(&record, now));
        record.last_seen = now.saturating_add(MAX_FUTURE_SECS + 1);
        assert!(is_terrible(&record, now));
        record.last_seen = now.saturating_sub(ADDRESS_HORIZON_SECS);
        assert!(!is_terrible(&record, now));
        record.last_seen = now.saturating_sub(ADDRESS_HORIZON_SECS + 1);
        assert!(is_terrible(&record, now));
        record.last_seen = 0;
        assert!(is_terrible(&record, now));

        record.last_seen = now;
        record.consecutive_failures = TERRIBLE_UNPROVEN_FAILURES - 1;
        assert!(!is_terrible(&record, now));
        record.consecutive_failures = TERRIBLE_UNPROVEN_FAILURES;
        assert!(is_terrible(&record, now));
        record.last_attempt = now.saturating_sub(TERRIBLE_RECENT_ATTEMPT_SECS);
        assert!(!is_terrible(&record, now));
        record.last_attempt = record.last_attempt.saturating_sub(1);
        assert!(is_terrible(&record, now));

        record.consecutive_failures = TERRIBLE_PROVEN_FAILURES;
        record.last_success = now.saturating_sub(TERRIBLE_PROVEN_SUCCESS_HORIZON_SECS);
        assert!(!is_terrible(&record, now));
        record.last_success = record.last_success.saturating_sub(1);
        assert!(is_terrible(&record, now));
        record.consecutive_failures = TERRIBLE_PROVEN_FAILURES - 1;
        assert!(!is_terrible(&record, now));
    }

    #[test]
    fn terrible_entries_are_physically_pruned_and_recent_attempts_are_protected() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("peers.redb");
        let now = 1_800_000_000;
        let services = ServiceFlags::NETWORK | ServiceFlags::WITNESS;
        let unproven = "127.0.0.1:18441".parse().unwrap();
        let proven = "127.0.0.1:18442".parse().unwrap();
        let recent = "127.0.0.1:18443".parse().unwrap();
        let store = RedbPeerStore::open(&path, Network::Regtest).unwrap();
        store
            .insert_discovered(
                "127.0.0.2:18444".parse().unwrap(),
                &[
                    learned("127.0.0.1:18441", services, now),
                    learned("127.0.0.1:18443", services, now),
                ],
                now,
            )
            .unwrap();
        assert!(store.insert_verified(proven, services, now).unwrap());
        for attempt in [now, now + 60, now + 180] {
            assert!(store.record_attempt(unproven, attempt).unwrap());
        }
        let proven_attempt_base = now + TERRIBLE_PROVEN_SUCCESS_HORIZON_SECS + 1;
        for offset in 0..TERRIBLE_PROVEN_FAILURES {
            assert!(
                store
                    .record_attempt(proven, proven_attempt_base + u32::from(offset))
                    .unwrap()
            );
        }
        let prune_now = proven_attempt_base + u32::from(TERRIBLE_PROVEN_FAILURES) + 2 * 60 * 60;
        for attempt in [prune_now - 120, prune_now - 60, prune_now] {
            assert!(store.record_attempt(recent, attempt).unwrap());
        }

        assert_eq!(store.prune_terrible(prune_now).unwrap(), 2);
        assert_eq!(store.len().unwrap(), 1);
        drop(store);

        let reopened = RedbPeerStore::open(&path, Network::Regtest).unwrap();
        assert_eq!(reopened.len().unwrap(), 1);
        assert_eq!(
            reopened
                .prune_terrible(prune_now + TERRIBLE_RECENT_ATTEMPT_SECS + 1)
                .unwrap(),
            1
        );
        assert!(reopened.is_empty().unwrap());
    }

    #[test]
    fn persists_exponential_retry_backoff_and_resets_it_after_success() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("peers.redb");
        let now = 1_800_000_000;
        let address = "127.0.0.1:18444".parse().unwrap();
        let services = ServiceFlags::NETWORK | ServiceFlags::WITNESS;
        let store = RedbPeerStore::open(&path, Network::Regtest).unwrap();
        store
            .insert_discovered(
                "127.0.0.2:18444".parse().unwrap(),
                &[learned("127.0.0.1:18444", services, now)],
                now,
            )
            .unwrap();

        assert!(store.record_attempt(address, now).unwrap());
        assert!(store.candidates(now + 59, 16).unwrap().is_empty());
        assert_eq!(store.candidates(now + 60, 16).unwrap(), vec![address]);
        assert!(store.record_attempt(address, now + 60).unwrap());
        store
            .insert_discovered(
                "127.1.0.2:18444".parse().unwrap(),
                &[learned("127.0.0.1:18444", services, now + 61)],
                now + 61,
            )
            .unwrap();
        assert_eq!(
            store.load_records().unwrap()[&address.to_string()].source_group,
            "v4:127:0"
        );
        assert!(store.candidates(now + 179, 16).unwrap().is_empty());
        drop(store);

        let reopened = RedbPeerStore::open(path, Network::Regtest).unwrap();
        assert_eq!(reopened.candidates(now + 180, 16).unwrap(), vec![address]);
        assert!(reopened.record_success(address, now + 61).unwrap());
        assert_eq!(reopened.candidates(now + 61, 16).unwrap(), vec![address]);
        let unproven = "127.0.0.3:18444".parse().unwrap();
        reopened
            .insert_discovered(
                "127.0.0.2:18444".parse().unwrap(),
                &[learned("127.0.0.3:18444", services, now + 62)],
                now + 62,
            )
            .unwrap();
        assert_eq!(
            reopened.candidates(now + 62, 16).unwrap(),
            vec![address, unproven]
        );
        assert!(
            !reopened
                .record_attempt("127.0.0.9:18444".parse().unwrap(), now)
                .unwrap()
        );

        let maximally_failed = StoredPeer {
            services: services.to_u64(),
            last_seen: now,
            source_group: "v4:127:0".to_owned(),
            last_attempt: now,
            last_success: 0,
            consecutive_failures: u8::MAX,
            last_session_success: 0,
            successful_sessions: 0,
            handshake_millis: 0,
            block_throughput_bps: 0,
            in_new_table: false,
            new_source_groups: Vec::new(),
        };
        assert!(!retry_ready(
            &maximally_failed,
            now + MAX_RETRY_BACKOFF_SECS - 1
        ));
        assert!(retry_ready(&maximally_failed, now + MAX_RETRY_BACKOFF_SECS));
    }

    #[test]
    fn protocol_discouragement_persists_expires_escalates_and_clears_on_success() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("peers.redb");
        let now: u32 = 1_800_000_000;
        let address = "127.0.0.1:18444".parse().unwrap();
        let services = ServiceFlags::NETWORK | ServiceFlags::WITNESS;
        let store = RedbPeerStore::open(&path, Network::Regtest).unwrap();
        store
            .insert_verified(address, services, now.saturating_sub(1))
            .unwrap();

        let first_until = store.record_protocol_violation(address, now).unwrap();
        assert_eq!(first_until, now + INITIAL_PROTOCOL_COOLDOWN_SECS);
        assert!(store.is_discouraged(address, now).unwrap());
        assert!(store.candidates(now, 16).unwrap().is_empty());
        drop(store);

        let reopened = RedbPeerStore::open(&path, Network::Regtest).unwrap();
        assert!(reopened.is_discouraged(address, now + 1).unwrap());
        assert_eq!(
            reopened
                .candidates(now + INITIAL_PROTOCOL_COOLDOWN_SECS, 16)
                .unwrap(),
            vec![address]
        );
        let second_at = now + INITIAL_PROTOCOL_COOLDOWN_SECS;
        let second_until = reopened
            .record_protocol_violation(address, second_at)
            .unwrap();
        assert_eq!(second_until, second_at + 2 * INITIAL_PROTOCOL_COOLDOWN_SECS);
        assert!(
            reopened
                .discouraged_addresses(second_at)
                .unwrap()
                .contains(&address)
        );

        let after_decay = second_at + PROTOCOL_VIOLATION_DECAY_SECS + 1;
        assert_eq!(
            reopened
                .record_protocol_violation(address, after_decay)
                .unwrap(),
            after_decay + INITIAL_PROTOCOL_COOLDOWN_SECS
        );
        assert_eq!(
            reopened.load_penalties().unwrap()[&address.to_string()].violations,
            1
        );
        reopened
            .insert_verified(address, services, after_decay + 1)
            .unwrap();
        assert!(reopened.is_discouraged(address, after_decay + 1).unwrap());
        reopened
            .record_session_success(address, after_decay + 1)
            .unwrap();
        assert!(!reopened.is_discouraged(address, after_decay + 1).unwrap());
        assert!(reopened.load_penalties().unwrap().is_empty());
        let records = reopened.load_records().unwrap();
        let record = &records[&address.to_string()];
        assert_eq!(record.last_session_success, after_decay + 1);
        assert_eq!(record.successful_sessions, 1);
    }

    #[test]
    fn candidate_selection_round_robins_target_network_groups() {
        let directory = TempDir::new().unwrap();
        let store =
            RedbPeerStore::open(directory.path().join("peers.redb"), Network::Signet).unwrap();
        let now = 1_800_000_000;
        let services = ServiceFlags::NETWORK | ServiceFlags::WITNESS;
        store
            .insert_discovered(
                "8.8.8.8:38333".parse().unwrap(),
                &[
                    learned("1.1.1.1:38333", services, now),
                    learned("1.1.2.1:38333", services, now - 1),
                    learned("1.1.3.1:38333", services, now - 2),
                    learned("2.2.2.2:38333", services, now - 3),
                    learned("3.3.3.3:38333", services, now - 4),
                ],
                now,
            )
            .unwrap();

        let selected = store.candidates(now, 3).unwrap();
        assert_eq!(selected[0], "1.1.1.1:38333".parse().unwrap());
        assert!(selected.contains(&"2.2.2.2:38333".parse().unwrap()));
        assert!(selected.contains(&"3.3.3.3:38333".parse().unwrap()));
        assert_eq!(
            selected
                .iter()
                .map(|address| source_group(address.ip()))
                .collect::<std::collections::HashSet<_>>()
                .len(),
            3
        );
    }

    #[test]
    fn completed_session_reputation_persists_and_outranks_newer_handshakes() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("peers.redb");
        let store = RedbPeerStore::open(&path, Network::Signet).unwrap();
        let now: u32 = 1_800_000_000;
        let services = ServiceFlags::NETWORK | ServiceFlags::WITNESS;
        let proven = "1.1.1.1:38333".parse().unwrap();
        let handshake_only = "2.2.2.2:38333".parse().unwrap();
        store
            .insert_verified(proven, services, now.saturating_sub(100))
            .unwrap();
        store
            .record_session_success(proven, now.saturating_sub(90))
            .unwrap();
        store
            .insert_verified(handshake_only, services, now)
            .unwrap();
        assert_eq!(
            store.candidates(now, 2).unwrap(),
            vec![proven, handshake_only]
        );
        store.record_session_success(proven, now + 1).unwrap();
        drop(store);

        let reopened = RedbPeerStore::open(path, Network::Signet).unwrap();
        assert_eq!(
            reopened.candidates(now + 1, 2).unwrap(),
            vec![proven, handshake_only]
        );
        let records = reopened.load_records().unwrap();
        let record = &records[&proven.to_string()];
        assert_eq!(record.last_session_success, now + 1);
        assert_eq!(record.successful_sessions, 2);
    }

    #[test]
    fn measured_handshake_latency_is_bounded_persisted_and_ranks_unknown_last() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("peers.redb");
        let store = RedbPeerStore::open(&path, Network::Signet).unwrap();
        let now = 1_800_000_000;
        let services = ServiceFlags::NETWORK | ServiceFlags::WITNESS;
        let fast = "1.1.1.1:38333".parse().unwrap();
        let slow = "2.2.2.2:38333".parse().unwrap();
        let unknown = "3.3.3.3:38333".parse().unwrap();
        for address in [fast, slow, unknown] {
            store.insert_verified(address, services, now).unwrap();
        }
        store.record_handshake_latency(fast, 0).unwrap();
        store.record_handshake_latency(slow, u32::MAX).unwrap();
        assert_eq!(store.candidates(now, 3).unwrap(), vec![fast, slow, unknown]);
        drop(store);

        let reopened = RedbPeerStore::open(path, Network::Signet).unwrap();
        let records = reopened.load_records().unwrap();
        assert_eq!(records[&fast.to_string()].handshake_millis, 1);
        assert_eq!(
            records[&slow.to_string()].handshake_millis,
            MAX_RECORDED_HANDSHAKE_MILLIS
        );
        assert_eq!(records[&unknown.to_string()].handshake_millis, 0);
        assert_eq!(
            reopened.candidates(now, 3).unwrap(),
            vec![fast, slow, unknown]
        );
    }

    #[test]
    fn measured_block_throughput_is_bounded_persisted_and_ranks_higher_first() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("peers.redb");
        let store = RedbPeerStore::open(&path, Network::Signet).unwrap();
        let now = 1_800_000_000;
        let services = ServiceFlags::NETWORK | ServiceFlags::WITNESS;
        let fast = "4.4.4.4:38333".parse().unwrap();
        let slow = "5.5.5.5:38333".parse().unwrap();
        let unknown = "6.6.6.6:38333".parse().unwrap();
        for address in [fast, slow, unknown] {
            store.insert_verified(address, services, now).unwrap();
            store.record_handshake_latency(address, 10).unwrap();
        }
        store.record_block_throughput(fast, u32::MAX).unwrap();
        store.record_block_throughput(slow, 0).unwrap();
        assert_eq!(store.candidates(now, 3).unwrap(), vec![fast, slow, unknown]);
        drop(store);

        let reopened = RedbPeerStore::open(path, Network::Signet).unwrap();
        let records = reopened.load_records().unwrap();
        assert_eq!(
            records[&fast.to_string()].block_throughput_bps,
            MAX_RECORDED_BLOCK_THROUGHPUT_BPS
        );
        assert_eq!(records[&slow.to_string()].block_throughput_bps, 1);
        assert_eq!(records[&unknown.to_string()].block_throughput_bps, 0);
        assert_eq!(
            reopened.candidates(now, 3).unwrap(),
            vec![fast, slow, unknown]
        );
    }

    #[test]
    fn loads_records_written_before_attempt_history_fields_existed() {
        let directory = TempDir::new().unwrap();
        let store =
            RedbPeerStore::open(directory.path().join("peers.redb"), Network::Regtest).unwrap();
        let now = 1_800_000_000;
        let address = "127.0.0.1:18444";
        let services = (ServiceFlags::NETWORK | ServiceFlags::WITNESS).to_u64();
        let legacy = serde_json::to_vec(&serde_json::json!({
            "services": services,
            "last_seen": now,
            "source_group": "v4:127:0",
            "last_success": now - 1
        }))
        .unwrap();
        let transaction = store.db.begin_write().unwrap();
        {
            let mut table = transaction.open_table(PEERS).unwrap();
            table.insert(address, legacy.as_slice()).unwrap();
        }
        transaction.commit().unwrap();

        let socket = address.parse().unwrap();
        assert_eq!(store.candidates(now, 16).unwrap(), vec![socket]);
        assert!(record_is_tried(&store.load_records().unwrap()[address]));
        assert!(store.record_attempt(socket, now).unwrap());
        assert!(store.candidates(now, 16).unwrap().is_empty());
    }

    #[test]
    fn persisted_record_parsers_are_strict_bounded_and_semantic() {
        let services = (ServiceFlags::NETWORK | ServiceFlags::WITNESS).to_u64();
        let valid_peer = serde_json::to_vec(&serde_json::json!({
            "services": services,
            "last_seen": 1_800_000_000_u32,
            "source_group": "v4:127:0",
            "last_attempt": 0,
            "last_success": 0,
            "consecutive_failures": 0
        }))
        .unwrap();
        validate_stored_peer_record(&valid_peer).unwrap();
        validate_stored_peer_penalty(
            br#"{"violations":1,"last_violation":1800000000,"discouraged_until":1800003600}"#,
        )
        .unwrap();
        validate_stored_tried_collisions(
            br#"[{"challenger":"1.1.1.1:8333","incumbent":"2.2.2.2:8333","created_at":1800000000}]"#,
        )
        .unwrap();

        for invalid in [
            br#"{"services":9,"last_seen":1,"source_group":"v4:01:2"}"#.as_slice(),
            br#"{"services":9,"last_seen":1,"source_group":"v4:1:2","extra":true}"#,
            br#"{"services":9,"last_seen":1,"source_group":"other:1:2"}"#,
            br#"{"services":9,"last_seen":1,"source_group":"v4:1:2","last_success":1,"last_session_success":1,"successful_sessions":0}"#,
            br#"{"services":9,"last_seen":1,"source_group":"v4:1:2","last_success":1,"last_session_success":2,"successful_sessions":1}"#,
            br#"{"services":9,"last_seen":1,"source_group":"v4:1:2","handshake_millis":60001}"#,
            br#"{"services":9,"last_seen":1,"source_group":"v4:1:2","block_throughput_bps":1000000001}"#,
        ] {
            assert!(validate_stored_peer_record(invalid).is_err());
        }
        for invalid in [
            br#"{"violations":0,"last_violation":1,"discouraged_until":2}"#.as_slice(),
            br#"{"violations":1,"last_violation":2,"discouraged_until":1}"#,
            br#"{"violations":1,"last_violation":1,"discouraged_until":2,"extra":true}"#,
        ] {
            assert!(validate_stored_peer_penalty(invalid).is_err());
        }
        assert!(validate_stored_peer_record(&vec![b' '; MAX_STORED_PEER_BYTES + 1]).is_err());
        assert!(validate_stored_peer_penalty(&vec![b' '; MAX_STORED_PENALTY_BYTES + 1]).is_err());
        for invalid in [
            br#"[{"challenger":"1.1.1.1:8333","incumbent":"1.1.1.1:8333","created_at":1}]"#
                .as_slice(),
            br#"[{"challenger":"bad","incumbent":"2.2.2.2:8333","created_at":1}]"#,
            br#"[{"challenger":"1.1.1.1:8333","incumbent":"2.2.2.2:8333","created_at":0}]"#,
        ] {
            assert!(validate_stored_tried_collisions(invalid).is_err());
        }
    }

    #[test]
    fn malformed_persisted_records_fail_without_rewriting_the_store() {
        let directory = TempDir::new().unwrap();
        let store =
            RedbPeerStore::open(directory.path().join("peers.redb"), Network::Regtest).unwrap();
        let address = "127.0.0.1:18444";
        let malformed =
            br#"{"services":9,"last_seen":1800000000,"source_group":"v4:127:0","unknown":1}"#;
        let transaction = store.db.begin_write().unwrap();
        {
            let mut table = transaction.open_table(PEERS).unwrap();
            table.insert(address, malformed.as_slice()).unwrap();
        }
        transaction.commit().unwrap();

        assert!(matches!(
            store.candidates(1_800_000_000, 16),
            Err(PeerStoreError::Encoding(_))
        ));
        let transaction = store.db.begin_read().unwrap();
        let table = transaction.open_table(PEERS).unwrap();
        assert_eq!(table.get(address).unwrap().unwrap().value(), malformed);
    }

    #[test]
    fn capacity_retains_successful_and_unfailed_peers_before_failed_ones() {
        let record = |last_seen, last_success, consecutive_failures| StoredPeer {
            services: (ServiceFlags::NETWORK | ServiceFlags::WITNESS).to_u64(),
            last_seen,
            source_group: "v4:1:1".to_owned(),
            last_attempt: 0,
            last_success,
            consecutive_failures,
            last_session_success: 0,
            successful_sessions: 0,
            handshake_millis: 0,
            block_throughput_bps: 0,
            in_new_table: false,
            new_source_groups: Vec::new(),
        };
        let records = HashMap::from([
            ("1.1.1.1:8333".to_owned(), record(100, 90, 0)),
            ("2.2.2.2:8333".to_owned(), record(110, 0, 0)),
            ("3.3.3.3:8333".to_owned(), record(120, 100, 1)),
        ]);

        let retained = retain_bucketed(records, 2, &plain_keys([7; BUCKET_KEY_LEN]))
            .into_iter()
            .map(|(address, _)| address)
            .collect::<Vec<_>>();
        assert_eq!(retained, vec!["1.1.1.1:8333", "2.2.2.2:8333"]);
    }

    #[test]
    fn tried_collision_waits_for_persisted_incumbent_probe_before_promotion() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("peers.redb");
        let now = 1_800_000_000;
        let services = ServiceFlags::NETWORK | ServiceFlags::WITNESS;
        let store = RedbPeerStore::open(&path, Network::Regtest).unwrap();
        let (incumbent, challenger) = tried_collision_pairs(&store.buckets, 1)[0];
        assert!(store.insert_verified(incumbent, services, now).unwrap());
        assert!(
            store
                .insert_verified(challenger, services, now + 1)
                .unwrap()
        );
        let collisions = store.tried_collisions().unwrap();
        assert_eq!(collisions.len(), 1);
        assert_eq!(collisions[0].challenger, challenger);
        assert_eq!(collisions[0].incumbent, incumbent);
        let records = store.load_records().unwrap();
        assert!(!record_is_tried(&records[&challenger.to_string()]));
        assert!(record_is_tried(&records[&incumbent.to_string()]));
        drop(store);

        let reopened = RedbPeerStore::open(&path, Network::Regtest).unwrap();
        assert_eq!(reopened.tried_collisions().unwrap(), collisions);
        assert!(
            reopened
                .resolve_tried_collision_probe(incumbent, true, now + 2)
                .unwrap()
        );
        assert!(reopened.tried_collisions().unwrap().is_empty());
        let records = reopened.load_records().unwrap();
        assert!(record_is_tried(&records[&incumbent.to_string()]));
        assert!(!record_is_tried(&records[&challenger.to_string()]));

        assert!(
            reopened
                .insert_verified(challenger, services, now + 3)
                .unwrap()
        );
        let second_incumbent = reopened.tried_collisions().unwrap()[0].incumbent;
        assert!(
            reopened
                .resolve_tried_collision_probe(second_incumbent, false, now + 4)
                .unwrap()
        );
        assert!(reopened.tried_collisions().unwrap().is_empty());
        let records = reopened.load_records().unwrap();
        assert!(!record_is_tried(&records[&second_incumbent.to_string()]));
        assert!(record_is_tried(&records[&challenger.to_string()]));
        let tried_at_position = records
            .iter()
            .filter(|(address, record)| {
                record_is_tried(record)
                    && std::net::SocketAddr::from_str(address).is_ok_and(|address| {
                        tried_position(&reopened.buckets, address)
                            == tried_position(&reopened.buckets, challenger)
                    })
            })
            .count();
        assert_eq!(tried_at_position, 1);
    }

    #[test]
    fn tried_collision_queue_is_bounded_and_metadata_is_strict() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("peers.redb");
        let now = 1_800_000_000;
        let services = ServiceFlags::NETWORK | ServiceFlags::WITNESS;
        let store = RedbPeerStore::open(&path, Network::Regtest).unwrap();
        let pairs = tried_collision_pairs(&store.buckets, MAX_TRIED_COLLISIONS + 1);
        for (incumbent, _) in &pairs {
            store.insert_verified(*incumbent, services, now).unwrap();
        }
        for (offset, (_, challenger)) in pairs.iter().enumerate() {
            store
                .insert_verified(
                    *challenger,
                    services,
                    now + 1 + u32::try_from(offset).unwrap(),
                )
                .unwrap();
        }
        let collisions = store.tried_collisions().unwrap();
        assert_eq!(collisions.len(), MAX_TRIED_COLLISIONS);
        assert!(
            !collisions
                .iter()
                .any(|collision| collision.challenger == pairs[0].1)
        );

        let transaction = store.db.begin_write().unwrap();
        {
            let mut meta = transaction.open_table(META).unwrap();
            meta.insert(TRIED_COLLISIONS_KEY, b"[{}]".as_slice())
                .unwrap();
        }
        transaction.commit().unwrap();
        assert!(matches!(
            store.tried_collisions(),
            Err(PeerStoreError::Encoding(_))
        ));
    }

    #[test]
    fn keyed_new_capacity_and_exact_tried_slots_are_independent() {
        let keys = plain_keys([11; BUCKET_KEY_LEN]);
        let services = (ServiceFlags::NETWORK | ServiceFlags::WITNESS).to_u64();
        let make_record = |last_success| StoredPeer {
            services,
            last_seen: 1_800_000_000,
            source_group: "v4:8:8".to_owned(),
            last_attempt: 0,
            last_success,
            consecutive_failures: 0,
            last_session_success: 0,
            successful_sessions: 0,
            handshake_millis: 0,
            block_throughput_bps: 0,
            in_new_table: false,
            new_source_groups: Vec::new(),
        };

        let (incumbent, challenger) = tried_collision_pairs(&keys, 1)[0];
        assert_eq!(
            tried_position(&keys, incumbent),
            tried_position(&keys, challenger)
        );
        let tried_records = [incumbent, challenger]
            .into_iter()
            .map(|address| (address.to_string(), make_record(1_799_999_999)))
            .collect();
        assert_eq!(
            retain_bucketed(tried_records, MAX_STORED_PEERS, &keys).len(),
            1
        );

        let mut new_by_bucket: HashMap<u16, Vec<std::net::SocketAddr>> = HashMap::new();
        for third in 0_u8..=u8::MAX {
            for fourth in 1_u8..=u8::MAX {
                let address = format!("2.2.{third}.{fourth}:8333").parse().unwrap();
                let bucket = new_bucket(&keys, address, "v4:8:8");
                let addresses = new_by_bucket.entry(bucket).or_default();
                addresses.push(address);
                if addresses.len() > BUCKET_CAPACITY {
                    break;
                }
            }
            if new_by_bucket
                .values()
                .any(|addresses| addresses.len() > BUCKET_CAPACITY)
            {
                break;
            }
        }
        let new = new_by_bucket
            .into_values()
            .find(|addresses| addresses.len() > BUCKET_CAPACITY)
            .unwrap();
        let new_records = new
            .into_iter()
            .map(|address| (address.to_string(), make_record(0)))
            .collect();
        assert_eq!(
            retain_bucketed(new_records, MAX_STORED_PEERS, &keys).len(),
            BUCKET_CAPACITY
        );
    }

    #[test]
    fn new_table_references_are_stochastic_bounded_and_backward_compatible() {
        let keys = plain_keys([12; BUCKET_KEY_LEN]);
        let address = "2.2.2.2:8333".parse().unwrap();
        let mut record = StoredPeer {
            services: (ServiceFlags::NETWORK | ServiceFlags::WITNESS).to_u64(),
            last_seen: 1_800_000_000,
            source_group: "v4:8:8".to_owned(),
            last_attempt: 0,
            last_success: 0,
            consecutive_failures: 0,
            last_session_success: 0,
            successful_sessions: 0,
            handshake_millis: 0,
            block_throughput_bps: 0,
            in_new_table: false,
            new_source_groups: Vec::new(),
        };
        let mut buckets = HashSet::from([new_bucket(&keys, address, &record.source_group)]);
        for first in 9_u8..=u8::MAX {
            let group = format!("v4:{first}:1");
            let bucket = new_bucket(&keys, address, &group);
            if buckets.insert(bucket) {
                record.new_source_groups.push(group);
                if record.new_source_groups.len() == 2 {
                    break;
                }
            }
        }
        assert_eq!(new_buckets(&keys, address, &record).len(), 3);
        assert!(accept_new_reference_roll(1, 0));
        assert!(!accept_new_reference_roll(1, 1));
        assert!(accept_new_reference_roll(3, 8));
        assert!(!accept_new_reference_roll(3, 7));
        decode_stored_peer(&serde_json::to_vec(&record).unwrap()).unwrap();

        let mut tried_with_references = record.clone();
        tried_with_references.last_success = 1;
        assert!(matches!(
            decode_stored_peer(&serde_json::to_vec(&tried_with_references).unwrap()),
            Err(PeerStoreError::Malformed("peer new-table references"))
        ));
        record.new_source_groups = (0_u8..u8::try_from(MAX_NEW_REFERENCES).unwrap())
            .map(|value| format!("v4:9:{value}"))
            .collect();
        assert!(matches!(
            decode_stored_peer(&serde_json::to_vec(&record).unwrap()),
            Err(PeerStoreError::Malformed("peer new-table references"))
        ));

        validate_stored_peer_record(
            br#"{"services":9,"last_seen":1800000000,"source_group":"v4:8:8"}"#,
        )
        .unwrap();
    }

    #[test]
    fn asn_groups_unite_address_families_and_fall_back_outside_the_map() {
        let map = Asmap::from_bytes(crate::asmap::test_encoder::encode(&[
            crate::asmap::test_encoder::v4_prefix16(8, 8, 15169),
            crate::asmap::test_encoder::v6_prefix32(0x2001, 0x4860, 15169),
        ]))
        .unwrap();
        let keys = BucketKeys {
            hash_key: [1; BUCKET_KEY_LEN],
            asmap: Some(Arc::new(map)),
        };
        assert_eq!(keys.address_group("8.8.8.8".parse().unwrap()), "as:15169:0");
        assert_eq!(
            keys.address_group("2001:4860:4860::8888".parse().unwrap()),
            "as:15169:0",
            "one operator's v4 and v6 space is one diversity group"
        );
        assert_eq!(
            keys.address_group("9.9.9.9".parse().unwrap()),
            "v4:9:9",
            "an address outside the map keeps its prefix group"
        );
        assert!(valid_source_group("as:15169:0"));
        assert!(
            !valid_source_group("as:0:0"),
            "reserved AS0 is never a group"
        );
        assert!(!valid_source_group("as:15169:1"));
        assert!(!valid_source_group("as:015169:0"));
    }

    #[test]
    fn a_single_asn_flood_is_capped_by_one_group_quota() {
        let directory = TempDir::new().unwrap();
        let now: u32 = 1_800_000_000;
        let services = ServiceFlags::NETWORK | ServiceFlags::WITNESS;
        // One autonomous system announcing 32 distinct /16 prefixes: the
        // shape of an eclipse attempt whose addresses look diverse to a
        // prefix-derived grouping.
        let entries = (0_u8..32)
            .map(|offset| crate::asmap::test_encoder::v4_prefix16(20 + offset, 20, 64500))
            .collect::<Vec<_>>();
        let map =
            Arc::new(Asmap::from_bytes(crate::asmap::test_encoder::encode(&entries)).unwrap());
        let grouped_by_asn = RedbPeerStore::open_with_policy(
            directory.path().join("asn.redb"),
            Network::Signet,
            Some(map),
            false,
        )
        .unwrap();
        let grouped_by_prefix =
            RedbPeerStore::open(directory.path().join("prefix.redb"), Network::Signet).unwrap();

        let mut accepted_by_asn = 0;
        let mut accepted_by_prefix = 0;
        for prefix in 0_u8..32 {
            let source = format!("{}.20.1.1:8333", 20 + prefix).parse().unwrap();
            let addresses = (0_u8..8)
                .map(|host| {
                    learned(
                        &format!("{}.20.2.{}:8333", 20 + prefix, host + 1),
                        services,
                        now,
                    )
                })
                .collect::<Vec<_>>();
            accepted_by_asn += grouped_by_asn
                .insert_discovered(source, &addresses, now)
                .unwrap()
                .accepted;
            accepted_by_prefix += grouped_by_prefix
                .insert_discovered(source, &addresses, now)
                .unwrap()
                .accepted;
        }
        assert_eq!(
            accepted_by_prefix, 256,
            "prefix grouping grants every /16 its own quota"
        );
        assert_eq!(
            accepted_by_asn, MAX_PEERS_PER_SOURCE_GROUP,
            "ASN grouping caps the whole autonomous system at one group quota"
        );
        let records = grouped_by_asn.load_records().unwrap();
        assert!(
            records
                .values()
                .all(|record| record.source_group == "as:64500:0"),
            "every flood record was learned under the attacker's one ASN group"
        );
    }

    #[test]
    fn the_embedded_map_groups_a_real_source_by_its_asn() {
        let directory = TempDir::new().unwrap();
        let now: u32 = 1_800_000_000;
        let services = ServiceFlags::NETWORK | ServiceFlags::WITNESS;
        let store = RedbPeerStore::open_with_policy(
            directory.path().join("peers.redb"),
            Network::Signet,
            Some(Asmap::embedded().unwrap()),
            false,
        )
        .unwrap();
        store
            .insert_discovered(
                "8.8.4.4:8333".parse().unwrap(),
                &[learned("1.0.0.1:8333", services, now)],
                now,
            )
            .unwrap();
        let records = store.load_records().unwrap();
        assert_eq!(
            records["1.0.0.1:8333"].source_group, "as:15169:0",
            "a real-world source address is grouped by its announcing ASN"
        );
    }

    #[test]
    fn cjdns_records_are_policy_gated_and_share_one_marker_group() {
        let directory = TempDir::new().unwrap();
        let now: u32 = 1_800_000_000;
        let services = ServiceFlags::NETWORK | ServiceFlags::WITNESS;
        let source: std::net::SocketAddr = "8.8.4.4:8333".parse().unwrap();
        let overlay = |tail: u8| {
            learned(
                &format!("[fc32:17ea:e415:c3bf::{tail:x}]:8333"),
                services,
                now,
            )
        };

        // Default policy: the overlay is unreachable and nothing enters.
        let closed =
            RedbPeerStore::open(directory.path().join("closed.redb"), Network::Signet).unwrap();
        let stats = closed
            .insert_discovered(source, &[overlay(1), overlay(2)], now)
            .unwrap();
        assert_eq!(stats.accepted, 0);
        assert_eq!(stats.rejected, 2);
        assert!(
            !closed
                .insert_verified(
                    "[fc32:17ea:e415:c3bf::1]:8333".parse().unwrap(),
                    services,
                    now
                )
                .unwrap(),
            "a verified handshake does not override the reachability policy"
        );
        assert!(closed.candidates(now, 16).unwrap().is_empty());

        // Reachable policy: accepted, and the whole overlay is one group.
        let open = RedbPeerStore::open_with_policy(
            directory.path().join("open.redb"),
            Network::Signet,
            None,
            true,
        )
        .unwrap();
        assert_eq!(
            open.buckets
                .address_group("fc32:17ea:e415:c3bf::1".parse().unwrap()),
            CJDNS_SOURCE_GROUP
        );
        let stats = open
            .insert_discovered(source, &[overlay(1), overlay(2)], now)
            .unwrap();
        assert_eq!(stats.accepted, 2);
        let stats = open
            .insert_discovered(
                "[fc32:17ea:e415:c3bf::9]:8333".parse().unwrap(),
                &[learned("2.2.2.2:8333", services, now)],
                now,
            )
            .unwrap();
        assert_eq!(stats.accepted, 1);
        assert_eq!(
            open.load_records().unwrap()["2.2.2.2:8333"].source_group,
            CJDNS_SOURCE_GROUP,
            "an overlay source teaches under the shared marker group"
        );
        assert!(
            open.candidates(now, 16)
                .unwrap()
                .iter()
                .any(|address| crate::p2p::is_cjdns_address(address.ip())),
            "stored overlay peers become dial candidates under the policy"
        );
        assert!(valid_source_group(CJDNS_SOURCE_GROUP));
    }

    #[test]
    fn an_overlay_flood_from_many_fabricated_sources_shares_one_quota() {
        // Overlay addresses are key-derived and free to fabricate, so a
        // flood arrives from many "distinct" sources. Every one of them
        // shares the single overlay marker group, so the whole flood gets
        // one group's quota.
        let directory = TempDir::new().unwrap();
        let now: u32 = 1_800_000_000;
        let services = ServiceFlags::NETWORK | ServiceFlags::WITNESS;
        let store = RedbPeerStore::open_with_policy(
            directory.path().join("peers.redb"),
            Network::Signet,
            None,
            true,
        )
        .unwrap();
        let mut accepted = 0;
        for source in 0_u8..8 {
            let addresses = (0_u8..16)
                .map(|host| {
                    learned(
                        &format!("[fc32:17ea:e415:{source:x}::{:x}]:8333", host + 1),
                        services,
                        now,
                    )
                })
                .collect::<Vec<_>>();
            accepted += store
                .insert_discovered(
                    format!("[fc32:17ea:ffff::{:x}]:8333", source + 1)
                        .parse()
                        .unwrap(),
                    &addresses,
                    now,
                )
                .unwrap()
                .accepted;
        }
        assert_eq!(
            accepted, MAX_PEERS_PER_SOURCE_GROUP,
            "128 fabricated overlay candidates collapse into one group quota"
        );
    }

    #[test]
    fn a_name_proxy_bootstrap_learns_under_one_shared_source_group() {
        let directory = TempDir::new().unwrap();
        let store =
            RedbPeerStore::open(directory.path().join("peers.redb"), Network::Regtest).unwrap();
        let now = 1_800_000_000;
        let services = ServiceFlags::NETWORK | ServiceFlags::WITNESS;

        let first = learned("127.0.0.1:18444", services, now);
        let stats = store
            .insert_discovered_from_seed_name(std::slice::from_ref(&first), now)
            .unwrap();
        assert_eq!(stats.accepted, 1);
        let record = store.load_records().unwrap()[&first.socket.to_string()].clone();
        assert_eq!(
            record.source_group, SEED_NAME_SOURCE_GROUP,
            "the peer had no address this node saw, so the group is the marker, not a guess"
        );
        assert!(
            valid_source_group(&record.source_group),
            "the marker must survive the record validator on reload"
        );

        // Contacting more authorities must not widen the quota. Every batch
        // lands in the same group, so this path can claim one group's share of
        // the new table however many authorities the wave reached.
        let mut accepted = stats.accepted;
        for index in 0..MAX_PEERS_PER_SOURCE_GROUP + 20 {
            let address = learned(
                &format!("127.{}.{}.2:18444", index / 256, index % 256),
                services,
                now,
            );
            accepted += store
                .insert_discovered_from_seed_name(std::slice::from_ref(&address), now)
                .unwrap()
                .accepted;
        }
        assert_eq!(
            accepted, MAX_PEERS_PER_SOURCE_GROUP,
            "one marker group carries one group's quota"
        );
    }

    #[test]
    fn repeated_independent_sources_persist_additional_new_references() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("peers.redb");
        let store = RedbPeerStore::open(&path, Network::Regtest).unwrap();
        let now = 1_800_000_000;
        let services = ServiceFlags::NETWORK | ServiceFlags::WITNESS;
        let address = learned("127.0.0.1:18444", services, now);
        store
            .insert_discovered(
                "127.1.0.1:18444".parse().unwrap(),
                std::slice::from_ref(&address),
                now,
            )
            .unwrap();
        for source in ["127.2.0.1:18444", "127.3.0.1:18444"] {
            for _ in 0..1_000 {
                store
                    .insert_discovered(source.parse().unwrap(), std::slice::from_ref(&address), now)
                    .unwrap();
                if store.load_records().unwrap()[&address.socket.to_string()]
                    .new_source_groups
                    .contains(&source_group(
                        source.parse::<std::net::SocketAddr>().unwrap().ip(),
                    ))
                {
                    break;
                }
            }
        }
        let record = &store.load_records().unwrap()[&address.socket.to_string()];
        assert_eq!(record.new_source_groups.len(), 2);
        drop(store);
        let reopened = RedbPeerStore::open(path, Network::Regtest).unwrap();
        assert_eq!(
            reopened.load_records().unwrap()[&address.socket.to_string()]
                .new_source_groups
                .len(),
            2
        );
    }

    #[test]
    fn candidate_bucket_diversification_round_robins_equal_target_groups() {
        let first = "1.1.1.1:8333".parse().unwrap();
        let second = "1.1.2.2:8333".parse().unwrap();
        let other_bucket = "1.1.3.3:8333".parse().unwrap();
        assert_eq!(
            diversify_peer_buckets(vec![
                ((false, 1), first),
                ((false, 1), second),
                ((false, 2), other_bucket),
            ]),
            vec![first, other_bucket, second]
        );
    }

    fn onion(name: &str, port: u16, services: ServiceFlags, last_seen: u32) -> OnionPeerAddress {
        OnionPeerAddress {
            onion: OnionAddress::new(name, port).expect("valid v3 address"),
            services,
            last_seen,
        }
    }

    /// Two distinct checksum-valid v3 service names.
    fn onion_names() -> [String; 2] {
        [
            OnionAddress::from_public_key([0x11; 32], 8333)
                .name()
                .to_owned(),
            OnionAddress::from_public_key([0x22; 32], 8333)
                .name()
                .to_owned(),
        ]
    }

    #[test]
    fn onion_addresses_persist_in_their_own_bounded_address_book() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("peers.redb");
        let store = RedbPeerStore::open(&path, Network::Regtest).unwrap();
        let now = 1_800_000_000;
        let services = ServiceFlags::NETWORK | ServiceFlags::WITNESS;
        let [first, second] = onion_names();

        assert_eq!(
            store
                .insert_discovered_onion(
                    &[
                        onion(&first, 8333, services, now - 10),
                        onion(&second, 8333, services, now - 20),
                        // Refused: no full-history or witness service.
                        onion(&first, 8334, ServiceFlags::NONE, now - 10),
                        // Refused: an implausible future timestamp.
                        onion(&second, 8335, services, now + 3_600),
                    ],
                    now,
                )
                .unwrap(),
            2,
            "only serviceable, plausibly timed addresses are stored"
        );
        let candidates = store.onion_candidates(now, 10).unwrap();
        assert_eq!(candidates.len(), 2);
        assert!(
            candidates.iter().all(|candidate| candidate.port() == 8333),
            "refused ports never enter the book"
        );

        // A repeated address updates rather than duplicates.
        assert_eq!(
            store
                .insert_discovered_onion(&[onion(&first, 8333, services, now)], now)
                .unwrap(),
            0
        );
        assert_eq!(store.onion_candidates(now, 10).unwrap().len(), 2);

        // The routable pool is untouched by onion traffic.
        assert!(store.candidates(now, 10).unwrap().is_empty());

        let target = OnionAddress::new(&first, 8333).unwrap();
        assert!(store.record_onion_attempt(&target, now).unwrap());
        assert!(
            !store.onion_candidates(now, 10).unwrap().contains(&target),
            "a just-attempted candidate waits for its retry delay"
        );
        assert!(store.record_onion_success(&target, now).unwrap());
        assert!(
            store.onion_candidates(now, 10).unwrap().contains(&target),
            "a successful handshake clears the backoff"
        );
        assert!(
            !store
                .record_onion_attempt(&OnionAddress::from_public_key([0x33; 32], 8333), now)
                .unwrap(),
            "recording against an absent address reports no change"
        );

        drop(store);
        let reopened = RedbPeerStore::open(path, Network::Regtest).unwrap();
        assert_eq!(
            reopened.onion_candidates(now, 10).unwrap().len(),
            2,
            "the onion book survives reopen"
        );
    }

    #[test]
    fn onion_address_book_is_truncated_to_its_own_ceiling() {
        let directory = TempDir::new().unwrap();
        let store =
            RedbPeerStore::open(directory.path().join("peers.redb"), Network::Regtest).unwrap();
        let now = 1_800_000_000;
        let services = ServiceFlags::NETWORK | ServiceFlags::WITNESS;
        let flood = (0..u16::try_from(MAX_STORED_ONION_PEERS + 64).unwrap())
            .map(|index| {
                let mut key = [0_u8; 32];
                key[..2].copy_from_slice(&index.to_le_bytes());
                OnionPeerAddress {
                    onion: OnionAddress::from_public_key(key, 8333),
                    services,
                    last_seen: now - 1,
                }
            })
            .collect::<Vec<_>>();
        store.insert_discovered_onion(&flood, now).unwrap();
        assert_eq!(
            store
                .onion_candidates(now, MAX_STORED_ONION_PEERS * 2)
                .unwrap()
                .len(),
            MAX_STORED_ONION_PEERS,
            "a flood cannot grow the book past its ceiling"
        );
    }

    #[test]
    fn i2p_destinations_persist_in_their_own_bounded_address_book() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("peers.redb");
        let store = RedbPeerStore::open(&path, Network::Regtest).unwrap();
        let now = 1_800_000_000;
        let services = ServiceFlags::NETWORK | ServiceFlags::WITNESS;
        let first = I2pAddress::from_destination_hash([0x11; 32]);
        let second = I2pAddress::from_destination_hash([0x22; 32]);
        let entry = |i2p: &I2pAddress, services, last_seen| I2pPeerAddress {
            i2p: i2p.clone(),
            services,
            last_seen,
        };

        assert_eq!(
            store
                .insert_discovered_i2p(
                    &[
                        entry(&first, services, now - 10),
                        entry(&second, services, now - 20),
                        entry(&first, ServiceFlags::NONE, now - 10),
                    ],
                    now,
                )
                .unwrap(),
            2,
            "only serviceable destinations are stored"
        );
        assert_eq!(store.i2p_candidates(now, 10).unwrap().len(), 2);

        // The three books stay independent of each other.
        assert!(store.candidates(now, 10).unwrap().is_empty());
        assert!(store.onion_candidates(now, 10).unwrap().is_empty());

        assert!(store.record_i2p_attempt(&first, now).unwrap());
        assert!(
            !store.i2p_candidates(now, 10).unwrap().contains(&first),
            "a recorded attempt applies the retry backoff"
        );
        assert!(store.record_i2p_success(&first, now).unwrap());
        assert!(store.i2p_candidates(now, 10).unwrap().contains(&first));
        assert!(
            !store
                .record_i2p_attempt(&I2pAddress::from_destination_hash([0x33; 32]), now)
                .unwrap()
        );

        drop(store);
        let reopened = RedbPeerStore::open(path, Network::Regtest).unwrap();
        assert_eq!(
            reopened.i2p_candidates(now, 10).unwrap().len(),
            2,
            "the I2P book survives reopen"
        );
    }
}
