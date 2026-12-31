use super::*;

fn execute(
    store: &RedbChainStore,
    headers: &HeaderDag,
    block: &Block,
    height: u32,
) -> AppliedBlock {
    let deployments = block_deployment_context_for_headers(
        &DeploymentConfig::for_network(Network::Regtest),
        headers,
        height,
        block.block_hash(),
    )
    .unwrap();
    crate::block_execution::connect_active_block(
        store,
        headers,
        block,
        u64::from(block.header.time),
        DEFAULT_HOT_WINDOW_SECS,
        &deployments,
    )
    .unwrap()
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn indexes_rewind_stale_forks_and_backfill_from_local_or_peer_blocks() {
    for local in [true, false] {
        let directory = TempDir::new().unwrap();
        let genesis = bitcoin::blockdata::constants::genesis_block(Network::Regtest);
        let mut headers = HeaderDag::new(Network::Regtest);
        let chainstate =
            RedbChainStore::open(directory.path().join("chainstate.redb"), Network::Regtest)
                .unwrap();
        let explorer =
            RedbExplorerIndex::open(directory.path().join("explorer.redb"), Network::Regtest)
                .unwrap();
        let indexes = AuxiliaryIndexes::open(
            directory.path(),
            Network::Regtest,
            NodeIndexConfig {
                transaction: true,
                spent_output: true,
                basic_filter: true,
            },
        )
        .unwrap();
        let first = regtest_block_at_height(genesis.block_hash(), genesis.header.time + 1, 1);
        let stale = regtest_block_at_height(first.block_hash(), genesis.header.time + 2, 2);
        for (height, block) in [(1, &first), (2, &stale)] {
            headers.insert(block.header).unwrap();
            let applied = execute(&chainstate, &headers, block, height);
            explorer.connect(height, block, &applied).unwrap();
            for (_, index) in indexes.enabled() {
                index
                    .connect_block(height, block, &applied.transaction_undos)
                    .unwrap();
            }
        }
        disconnect_execution_tip(
            &chainstate,
            &headers,
            u64::from(genesis.header.time + 3),
            DEFAULT_HOT_WINDOW_SECS,
        )
        .unwrap();
        let replacement = regtest_block_at_height(first.block_hash(), genesis.header.time + 10, 2);
        let third = regtest_block_at_height(replacement.block_hash(), genesis.header.time + 11, 3);
        headers.insert(replacement.header).unwrap();
        headers.insert(third.header).unwrap();
        execute(&chainstate, &headers, &replacement, 2);
        execute(&chainstate, &headers, &third, 3);
        let ledger =
            PrunedBlockLedger::open(directory.path().join("blocks"), LedgerRetention::default())
                .unwrap();
        if local {
            ledger
                .append(
                    1,
                    &[
                        serialize(&first),
                        serialize(&replacement),
                        serialize(&third),
                    ],
                )
                .unwrap();
        }
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let remote = listener.local_addr().unwrap();
        let backfill = vec![replacement.clone(), third.clone()];
        let (done, finished) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut peer, _) = accept_peer(listener, peer_version(9_011)).await;
            if !local {
                // Explorer and each of the three independent optional indexes must fetch history.
                for _ in 0..4 {
                    let NetworkMessage::GetData(request) =
                        peer.read_message().await.unwrap().into_payload()
                    else {
                        panic!("expected backfill request");
                    };
                    assert_eq!(request.len(), 2);
                    for block in &backfill {
                        peer.write_message(NetworkMessage::Block(block.clone()))
                            .await
                            .unwrap();
                    }
                }
            }
            finished.await.unwrap();
        });
        let mut session = connect_outbound(
            remote,
            Network::Regtest.magic(),
            9_012,
            "/rbtc:index-test/".to_owned(),
            0,
        )
        .await
        .unwrap();
        let deployments = DeploymentConfig::for_network(Network::Regtest);
        timeout(Duration::from_secs(20), async {
            reconcile_explorer(
                &mut session,
                &deployments,
                &headers,
                &chainstate,
                &ledger,
                &explorer,
                None,
                &[],
            )
            .await
            .unwrap();
            reconcile_auxiliary_indexes(
                &mut session,
                &deployments,
                &headers,
                &chainstate,
                &ledger,
                &indexes,
                &[],
            )
            .await
            .unwrap();
        })
        .await
        .unwrap();
        let tip = chainstate.execution_tip().unwrap();
        assert_eq!(explorer.tip().unwrap(), tip);
        for (_, index) in indexes.enabled() {
            assert_eq!(index.tip().unwrap(), tip);
        }
        let transaction_index = indexes.transaction.as_ref().unwrap();
        // Coinbase txids are height-based, so assert the containing block changed with the fork.
        assert_eq!(
            transaction_index
                .transaction(replacement.txdata[0].compute_txid())
                .unwrap()
                .unwrap()
                .block_hash,
            replacement.block_hash()
        );
        let filter = indexes.basic_filter.as_ref().unwrap();
        assert!(
            filter
                .basic_filter_by_hash(stale.block_hash())
                .unwrap()
                .is_none()
        );
        assert_eq!(
            filter.basic_filter(3).unwrap(),
            filter.basic_filter_by_hash(third.block_hash()).unwrap()
        );
        assert!(filter.basic_filter(3).unwrap().is_some());
        // Reconciliation is idempotent and makes no further peer requests.
        reconcile_explorer(
            &mut session,
            &deployments,
            &headers,
            &chainstate,
            &ledger,
            &explorer,
            None,
            &[],
        )
        .await
        .unwrap();
        reconcile_auxiliary_indexes(
            &mut session,
            &deployments,
            &headers,
            &chainstate,
            &ledger,
            &indexes,
            &[],
        )
        .await
        .unwrap();
        done.send(()).unwrap();
        server.await.unwrap();
        drop(explorer);
        drop(indexes);
        drop(chainstate);
        let mut options = peer_retry_test_options(true, Arc::new(RuntimeControl::default()));
        options.data_dir = Some(directory.path().to_owned());
        report_utxo_activity(&options).unwrap();
        retier_utxos(&options, 0).unwrap();
        let reopened =
            RedbChainStore::open(directory.path().join("chainstate.redb"), Network::Regtest)
                .unwrap();
        assert_eq!(reopened.execution_tip().unwrap(), tip);
        let population = scan_utxo_population(&reopened, 3).unwrap();
        assert_eq!(population.total_count, 3);
        assert!(scan_utxo_population(&reopened, 2).is_err());
    }
}

/// The node reconciles its indexes right after it has rewound a stale branch,
/// so they are then ahead of the executed tip.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn an_index_ahead_of_execution_rewinds_after_a_reorganization() {
    let genesis = bitcoin::blockdata::constants::genesis_block(Network::Regtest);
    let time = genesis.header.time;
    let branch = |parent: BlockHash, first: u32, last: u32, offset: u32| {
        let mut parent = parent;
        (first..=last)
            .map(|height| {
                let block = regtest_block_at_height(parent, time + offset + height, height);
                parent = block.block_hash();
                block
            })
            .collect::<Vec<_>>()
    };
    let deployments = DeploymentConfig::for_network(Network::Regtest);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let remote = listener.local_addr().unwrap();
    let (peer, session) = tokio::join!(
        accept_peer(listener, peer_version(1)),
        connect_outbound(
            remote,
            Network::Regtest.magic(),
            2,
            "/rbtc:reorg/".to_owned(),
            0
        ),
    );
    let mut session = session.unwrap();
    let mut failures = Vec::new();
    let names = ["explorer", "transaction", "spent output", "basic filter"];
    // Stale blocks, new blocks executed before the indexes look, and whether
    // the node restarts with an index half way through its rewind. The explorer
    // also starts from a UTXO baseline that the reorganization takes away.
    for (depth, executed, restart, baseline) in [
        (1, 0, false, None),
        (3, 0, false, None),
        (3, 1, false, None),
        (3, 1, true, None),
        (1, 0, false, Some(4)),
        (3, 1, false, Some(3)),
        (3, 1, true, Some(3)),
    ] {
        for (only, name) in names.into_iter().enumerate() {
            let directory = TempDir::new().unwrap();
            let path = directory.path();
            let open = || {
                let config = NodeIndexConfig {
                    transaction: only == 1,
                    spent_output: only == 2,
                    basic_filter: only == 3,
                };
                (
                    RedbChainStore::open(path.join("chainstate.redb"), Network::Regtest).unwrap(),
                    (only == 0).then(|| {
                        RedbExplorerIndex::open(path.join("explorer.redb"), Network::Regtest)
                            .unwrap()
                    }),
                    AuxiliaryIndexes::open(path, Network::Regtest, config).unwrap(),
                    PrunedBlockLedger::open(path.join("blocks"), LedgerRetention::default())
                        .unwrap(),
                )
            };
            let mut stores = open();
            let mut headers = HeaderDag::new(Network::Regtest);
            let old = branch(genesis.block_hash(), 1, 4, 0);
            for (height, block) in (1..).zip(&old) {
                headers.insert(block.header).unwrap();
                let applied = execute(&stores.0, &headers, block, height);
                if let Some(explorer) = &stores.1 {
                    if baseline == Some(height) {
                        let tip = stores.0.execution_tip().unwrap();
                        explorer
                            .replace_with_chainstate_baseline(tip, &stores.0)
                            .unwrap();
                    } else {
                        explorer.connect(height, block, &applied).unwrap();
                    }
                }
                for (_, index) in stores.2.enabled() {
                    index
                        .connect_block(height, block, &applied.transaction_undos)
                        .unwrap();
                }
            }
            let fork = 4 - depth;
            let parent = old[fork as usize - 1].block_hash();
            let new = branch(parent, fork + 1, 5, 100);
            for block in &new {
                headers.insert(block.header).unwrap();
            }
            for _ in 0..depth {
                disconnect_execution_tip(
                    &stores.0,
                    &headers,
                    u64::from(time) + 200,
                    DEFAULT_HOT_WINDOW_SECS,
                )
                .unwrap();
            }
            let common = old[..fork as usize].iter().map(serialize);
            stores.3.append(1, &common.collect::<Vec<_>>()).unwrap();
            if restart {
                if let Some(explorer) = &stores.1 {
                    explorer.disconnect_tip().unwrap();
                }
                for (_, index) in stores.2.enabled() {
                    index.disconnect_tip().unwrap();
                }
            }
            for (height, block) in (fork + 1..).zip(&new) {
                if height > fork + executed {
                    if restart {
                        drop(stores);
                        stores = open();
                    }
                    let (chainstate, explorer, indexes, ledger) = &stores;
                    let mut result = Ok(());
                    if let Some(explorer) = explorer {
                        result = reconcile_explorer(
                            &mut session,
                            &deployments,
                            &headers,
                            chainstate,
                            ledger,
                            explorer,
                            None,
                            &[],
                        )
                        .await;
                    }
                    let result = match result {
                        Ok(()) => {
                            reconcile_auxiliary_indexes(
                                &mut session,
                                &deployments,
                                &headers,
                                chainstate,
                                ledger,
                                indexes,
                                &[],
                            )
                            .await
                        }
                        error => error,
                    };
                    if let Err(error) = result {
                        failures.push(format!(
                            "{name} {depth} {executed} {restart} {baseline:?}: {error}"
                        ));
                        break;
                    }
                    let tip = chainstate.execution_tip().unwrap();
                    assert_eq!(tip.height, height - 1);
                    if let Some(explorer) = explorer {
                        assert_eq!(explorer.tip().unwrap(), tip);
                        let rebased = explorer.baseline().unwrap().map(|tip| tip.height);
                        assert_eq!(rebased, baseline.map(|_| fork + executed));
                    }
                    for (_, index) in indexes.enabled() {
                        assert_eq!(index.tip().unwrap(), tip);
                    }
                }
                execute(&stores.0, &headers, block, height);
                stores.3.append(height, &[serialize(block)]).unwrap();
            }
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
    drop(peer);
}
