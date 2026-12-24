use crate::{
    controller::{
        registry::Registry,
        resources::{
            operations::{ResourceCordon, ResourceLabel},
            operations_helper::ResourceSpecsLocked,
        },
    },
    CliArgs, TEST_CLUSTER,
};
use agents::errors::SvcError;
use clap::Parser;
use deployer_cluster::{Cluster, ClusterBuilder};
use grpc::operations::{registration::traits::RegistrationOperations, Pagination};
use std::time::Duration;
use stor_port::{
    pstor::{etcd::Etcd, Error, ObjectKey, StorableObject, Store, StoreKv, StoreObj},
    types::v0::{
        store::{
            app_node::AppNodeSpec,
            node::{NodeLabels, NodeSpec},
            SpecStatus,
        },
        transport::{
            Deregister, DeregisterAppNode, DestroyNode, NexusVersion, NodeFeatures, NodeState,
            Register, RegisterAppNode,
        },
    },
};
use tokio::time::{sleep, timeout};

const ETCD_ENDPOINT: &str = "127.0.0.1:2379";

// Tuple fields drop in order, so the cluster releases its ports before the lock.
type LockedCluster = (Cluster, tokio::sync::MutexGuard<'static, ()>);

pub(crate) async fn start_etcd() -> (LockedCluster, Registry, Etcd) {
    let serial = TEST_CLUSTER.lock().await;
    let cluster = ClusterBuilder::builder()
        .with_build_all(false)
        .with_agents(vec![])
        .with_io_engines(0)
        .with_rest(false)
        .with_jaeger(false)
        .build()
        .await
        .unwrap();
    let mut observer = Etcd::new(ETCD_ENDPOINT).await.unwrap();
    timeout(Duration::from_secs(10), async {
        while !observer.online().await {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("etcd must serve RPCs before starting the test");

    let args = CliArgs::parse_from(["core", "--store", ETCD_ENDPOINT, "--no-volume-health"]);
    let registry = crate::new_registry(args, Default::default()).await.unwrap();
    ((cluster, serial), registry, observer)
}

fn app_node(id: &str, port: u16) -> AppNodeSpec {
    AppNodeSpec::new(id.into(), ([127, 0, 0, 1], port).into(), None, None)
}

/// Let the first store operation complete, then take the slot before the next CAS.
/// The independent client can deterministically change the revision in that gap.
async fn after_first_store_op<'a, F: std::future::Future>(
    registry: &'a Registry,
    mut op: std::pin::Pin<&mut F>,
) -> tokio::sync::MutexGuard<'a, Etcd> {
    assert!(futures::poll!(&mut op).is_pending());
    let lock = registry.store().lock();
    tokio::pin!(lock);
    assert!(futures::poll!(&mut lock).is_pending());
    tokio::select! {
        guard = &mut lock => guard,
        _ = op => panic!("operation finished before the conditional write"),
    }
}

/// Stop polling after sending the CAS and drop its future once etcd confirms the write.
async fn lose_reply<T: StorableObject + PartialEq>(
    observer: &mut Etcd,
    expected: &T,
    write: impl std::future::Future,
) {
    tokio::pin!(write);
    assert!(futures::poll!(&mut write).is_pending());
    timeout(Duration::from_secs(5), async {
        loop {
            match observer.get_obj::<T>(&expected.key()).await {
                Ok((stored, _)) if stored == *expected => break,
                Ok(_) | Err(Error::MissingEntry { .. }) => {}
                Err(error) => panic!("{error}"),
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

async fn assert_stored<T: StorableObject + PartialEq + std::fmt::Debug>(
    observer: &mut Etcd,
    expected: &T,
) -> i64 {
    let (stored, revision) = observer.get_obj::<T>(&expected.key()).await.unwrap();
    assert_eq!(&stored, expected);
    revision
}

#[tokio::test]
async fn app_node_registration_waiting_on_delete_recreates_the_entry() {
    let (_cluster, registry, mut observer) = start_etcd().await;
    let node = app_node("re-register", 50052);
    let request = RegisterAppNode::new(node.id.clone(), node.endpoint, None, None);
    registry.register_app_node(&request).await.unwrap();

    // The same heartbeat must not see the old entry and skip its write during deletion.
    let remove = DeregisterAppNode::new(node.id.clone());
    let held = registry.store().lock().await;
    let delete = registry.deregister_app_node(&remove);
    let register = registry.register_app_node(&request);
    let duplicate = registry.deregister_app_node(&remove);
    tokio::pin!(delete, register, duplicate);
    assert!(futures::poll!(&mut delete).is_pending());
    assert!(futures::poll!(&mut register).is_pending());
    assert!(futures::poll!(&mut duplicate).is_pending());
    drop(held);
    delete.await.unwrap();
    register.await.unwrap();
    // A waiter on the deleted instance must not remove the replacement.
    duplicate.await.unwrap();
    assert_eq!(registry.specs().app_node_spec(&node.id).unwrap(), node);
    assert_stored(&mut observer, &node).await;
}

#[tokio::test]
async fn app_node_delete_waiting_on_registration_preserves_the_replacement() {
    let (_cluster, registry, mut observer) = start_etcd().await;
    let original = app_node("replace", 50052);
    let mut request = RegisterAppNode::new(original.id.clone(), original.endpoint, None, None);
    registry.register_app_node(&request).await.unwrap();

    let replacement = app_node("replace", 50053);
    request.endpoint = replacement.endpoint;
    let remove = DeregisterAppNode::new(original.id.clone());
    let held = registry.store().lock().await;
    let register = registry.register_app_node(&request);
    let delete = registry.deregister_app_node(&remove);
    tokio::pin!(register, delete);
    assert!(futures::poll!(&mut register).is_pending());
    assert!(futures::poll!(&mut delete).is_pending());
    drop(held);
    register.await.unwrap();
    let revision = assert_stored(&mut observer, &replacement).await;
    delete.await.unwrap();
    assert_eq!(
        registry.specs().app_node_spec(&original.id).unwrap(),
        replacement
    );

    // The stale delete must leave the confirmed heartbeat on the fast path.
    registry.register_app_node(&request).await.unwrap();
    assert_eq!(assert_stored(&mut observer, &replacement).await, revision);
}

#[tokio::test]
async fn app_node_update_and_delete_queued_during_create_preserve_the_update() {
    let (_cluster, registry, mut observer) = start_etcd().await;
    let original = app_node("queued", 50052);
    let replacement = app_node("queued", 50053);
    let first = RegisterAppNode::new(original.id.clone(), original.endpoint, None, None);
    let second = RegisterAppNode::new(replacement.id.clone(), replacement.endpoint, None, None);
    let remove = DeregisterAppNode::new(original.id);

    let create = registry.register_app_node(&first);
    let update = registry.register_app_node(&second);
    let delete = registry.deregister_app_node(&remove);
    tokio::pin!(create, update, delete);
    assert!(futures::poll!(&mut create).is_pending());
    assert!(futures::poll!(&mut update).is_pending());
    assert!(futures::poll!(&mut delete).is_pending());
    create.await.unwrap();
    update.await.unwrap();
    delete.await.unwrap();
    assert_stored(&mut observer, &replacement).await;
    assert_eq!(
        registry.specs().app_node_spec(&replacement.id).unwrap(),
        replacement
    );
}

#[tokio::test]
async fn app_node_recovery_does_not_retarget_a_waiting_delete() {
    let (_cluster, registry, mut observer) = start_etcd().await;
    let original = app_node("lost-create", 50052);
    let request = RegisterAppNode::new(original.id.clone(), original.endpoint, None, None);
    lose_reply(
        &mut observer,
        &original,
        registry.register_app_node(&request),
    )
    .await;

    let replacement = app_node("lost-create", 50053);
    let request = RegisterAppNode::new(replacement.id.clone(), replacement.endpoint, None, None);
    let remove = DeregisterAppNode::new(original.id);
    let register = registry.register_app_node(&request);
    let delete = registry.deregister_app_node(&remove);
    tokio::pin!(register, delete);
    let held = after_first_store_op(&registry, register.as_mut()).await;
    assert!(futures::poll!(&mut delete).is_pending());
    drop(held);
    register.await.unwrap();
    delete.await.unwrap();
    assert_eq!(
        registry.specs().app_node_spec(&replacement.id).unwrap(),
        replacement
    );
    assert_stored(&mut observer, &replacement).await;
}

#[tokio::test]
async fn cancelled_app_node_update_does_not_suppress_the_next_heartbeat() {
    let (_cluster, registry, mut observer) = start_etcd().await;
    let original = app_node("lost-reply", 50052);
    let request = RegisterAppNode::new(original.id.clone(), original.endpoint, None, None);
    registry.register_app_node(&request).await.unwrap();
    let updated = app_node("lost-reply", 50053);
    let change = RegisterAppNode {
        endpoint: updated.endpoint,
        ..request.clone()
    };
    lose_reply(&mut observer, &updated, registry.register_app_node(&change)).await;
    assert_eq!(registry.specs().app_node_specs(), vec![original.clone()]);
    registry.register_app_node(&request).await.unwrap();
    let rev = assert_stored(&mut observer, &original).await;
    registry.register_app_node(&request).await.unwrap();
    assert_eq!(assert_stored(&mut observer, &original).await, rev);
}

#[tokio::test]
async fn app_node_registration_replaces_labels() {
    let (_cluster, registry, mut observer) = start_etcd().await;
    let mut node = app_node("labels", 50052);
    let mut req = RegisterAppNode::new(node.id.clone(), node.endpoint, None, None);
    registry.register_app_node(&req).await.unwrap();
    for labels in [Some([("ana".into(), "true".into())].into()), None] {
        node.labels = labels;
        req.labels = node.labels.clone();
        registry.register_app_node(&req).await.unwrap();
        assert_stored(&mut observer, &node).await;
        assert_eq!(registry.specs().app_node_spec(&node.id).unwrap(), node);
    }
}

pub(crate) fn io_engine() -> Register {
    Register {
        id: "io-engine-1".into(),
        grpc_endpoint: ([127, 0, 0, 1], 10124).into(),
        api_versions: None,
        instance_uuid: None,
        node_nqn: None,
        features: None,
        bugfixes: None,
        version: None,
        transport_caps: None,
        nvmf_target: None,
    }
}

#[tokio::test]
async fn deregistration_queued_during_a_first_create_still_applies() {
    let (_cluster, registry, mut observer) = start_etcd().await;
    let app = app_node("first-create", 50052);
    let register = RegisterAppNode::new(app.id.clone(), app.endpoint, None, None);
    let delete = DeregisterAppNode::new(app.id.clone());
    let create = registry.register_app_node(&register);
    let remove = registry.deregister_app_node(&delete);
    tokio::pin!(create, remove);
    assert!(futures::poll!(&mut create).is_pending());
    assert!(futures::poll!(&mut remove).is_pending());
    create.await.unwrap();
    remove.await.unwrap();
    assert!(matches!(
        observer.get_obj::<AppNodeSpec>(&app.key()).await,
        Err(Error::MissingEntry { .. })
    ));

    let specs = registry.specs();
    let node = io_engine();
    let shutdown = Deregister {
        id: node.id.clone(),
    };
    let register = specs.register_node(&registry, &node);
    let stop = specs.deregister_node(&registry, &shutdown);
    tokio::pin!(register, stop);
    assert!(futures::poll!(&mut register).is_pending());
    assert!(futures::poll!(&mut stop).is_pending());
    register.await.unwrap();
    stop.await.unwrap();
    let mut expected = NodeSpec::from(&node);
    expected.set_shutdown(true);
    assert_stored(&mut observer, &expected).await;
}

#[tokio::test]
async fn rejected_registration_and_shutdown_leave_the_online_node_untouched() {
    let (_cluster, registry, mut observer) = start_etcd().await;
    let timeout = Duration::from_secs(1);
    let service =
        crate::node::service::Service::new(registry.clone(), timeout, timeout, timeout, true).await;
    let mut node = io_engine();
    let specs = registry.specs();
    specs.register_node(&registry, &node).await.unwrap();
    let online = NodeState::from(&node);
    let wrapper = crate::node::wrapper::NodeWrapper::new_stub(&online);
    registry
        .nodes()
        .write()
        .await
        .insert(node.id.clone(), tokio::sync::RwLock::new(wrapper).into());

    let original = specs.node(&node.id).unwrap();
    let mut newer = original.clone();
    newer.cordon("maintenance".into());
    observer.put_obj(&newer).await.unwrap();
    node.grpc_endpoint.set_port(10125);
    assert!(service.register(&node).await.is_err());
    assert_eq!(registry.node_state(&node.id).await.unwrap(), online);
    let shutdown = Deregister {
        id: node.id.clone(),
    };
    assert!(service.deregister(&shutdown).await.is_err());
    assert_eq!(registry.node_state(&node.id).await.unwrap(), online);
    assert_eq!(specs.node(&node.id).unwrap(), original);
    assert_stored(&mut observer, &newer).await;
}

#[tokio::test]
async fn registration_after_key_removal_starts_a_fresh_node() {
    let (_cluster, registry, mut observer) = start_etcd().await;
    let specs = registry.specs();
    let mut node = io_engine();
    specs.register_node(&registry, &node).await.unwrap();
    let mut expected = specs.node(&node.id).unwrap();
    let old = specs.node_rsc(&node.id).unwrap();
    {
        let mut cached = old.lock();
        cached.cordon("maintenance".into());
        cached.set_drain("drain".into());
        cached.status = SpecStatus::Purging;
    }
    observer.delete_kv(&expected.key().key()).await.unwrap();
    node.grpc_endpoint.set_port(10125);
    expected.set_endpoint(node.grpc_endpoint);
    assert!(specs.register_node(&registry, &node).await.is_err());

    let held = registry.store().lock().await;
    let retry = specs.register_node(&registry, &node);
    let waiting = registry.guarded_node(&node.id);
    tokio::pin!(retry, waiting);
    assert!(futures::poll!(&mut retry).is_pending());
    assert!(futures::poll!(&mut waiting).is_pending());
    drop(held);
    retry.await.unwrap();
    assert_eq!(specs.node(&node.id).unwrap(), expected);
    assert_stored(&mut observer, &expected).await;
    assert!(matches!(waiting.await, Err(SvcError::NodeNotFound { .. })));
}

#[tokio::test]
async fn lost_first_registration_is_recovered_without_a_heartbeat() {
    let (_cluster, registry, mut observer) = start_etcd().await;
    let specs = registry.specs();
    let node = io_engine();
    let mut expected = NodeSpec::from(&node);
    lose_reply(
        &mut observer,
        &expected,
        specs.register_node(&registry, &node),
    )
    .await;
    let revision = assert_stored(&mut observer, &expected).await;
    assert!(specs.node(&node.id).is_err());
    assert!(specs.nodes().is_empty());
    assert!(matches!(
        registry.guarded_node(&node.id).await,
        Err(SvcError::NodeNotFound { .. })
    ));
    assert!(!specs.reconcile_dirty_nodes(&registry).await);
    assert_eq!(specs.node(&node.id).unwrap(), expected);
    assert_eq!(assert_stored(&mut observer, &expected).await, revision);
    let shutdown = Deregister { id: node.id };
    specs.deregister_node(&registry, &shutdown).await.unwrap();
    expected.set_shutdown(true);
    assert_stored(&mut observer, &expected).await;
}

#[tokio::test]
async fn recovering_a_conflicting_create_does_not_retarget_a_waiting_shutdown() {
    let (_cluster, registry, mut observer) = start_etcd().await;
    let specs = registry.specs();
    let node = io_engine();
    let mut winner = NodeSpec::from(&node);
    winner.set_endpoint(([127, 0, 0, 1], 10125).into());
    observer.put_obj(&winner).await.unwrap();
    assert!(specs.register_node(&registry, &node).await.is_err());

    let held = registry.store().lock().await;
    let shutdown = Deregister { id: node.id };
    let recovery = specs.reconcile_dirty_nodes(&registry);
    let waiting = specs.deregister_node(&registry, &shutdown);
    tokio::pin!(recovery, waiting);
    assert!(futures::poll!(&mut recovery).is_pending());
    assert!(futures::poll!(&mut waiting).is_pending());
    drop(held);
    assert!(!recovery.await);
    assert!(matches!(waiting.await, Err(SvcError::NodeNotFound { .. })));
    assert_eq!(specs.node(winner.id()).unwrap(), winner);
    assert_stored(&mut observer, &winner).await;
}

#[tokio::test]
async fn recovery_of_a_recreated_node_rejects_a_queued_shutdown() {
    let (_cluster, registry, mut observer) = start_etcd().await;
    let specs = registry.specs();
    let node = io_engine();
    specs.register_node(&registry, &node).await.unwrap();
    specs.on_pool_create(&node.id);

    let shutdown = Deregister {
        id: node.id.clone(),
    };
    let held = registry.store().lock().await;
    // Cancel an unconfirmed write, then queue a shutdown behind its recovery.
    {
        let write = specs.deregister_node(&registry, &shutdown);
        tokio::pin!(write);
        assert!(futures::poll!(&mut write).is_pending());
    }
    let recovery = registry.guarded_node(&node.id);
    let waiting = specs.deregister_node(&registry, &shutdown);
    tokio::pin!(recovery, waiting);
    assert!(futures::poll!(&mut recovery).is_pending());
    assert!(futures::poll!(&mut waiting).is_pending());

    // Even an identical replacement may already have been updated before recovery reads it.
    let replacement = NodeSpec::from(&node);
    observer.delete_kv(&replacement.key().key()).await.unwrap();
    let created = observer.put_obj_cas(&replacement, 0).await.unwrap();
    let revision = observer.put_obj_cas(&replacement, created).await.unwrap();
    drop(held);

    assert!(matches!(recovery.await, Err(SvcError::NodeNotFound { .. })));
    assert!(matches!(waiting.await, Err(SvcError::NodeNotFound { .. })));
    assert_eq!(assert_stored(&mut observer, &replacement).await, revision);
    assert_eq!(specs.node(&node.id).unwrap(), replacement);
}

#[tokio::test]
async fn heartbeat_recovery_does_not_retarget_a_waiting_shutdown() {
    let (_cluster, registry, mut observer) = start_etcd().await;
    let specs = registry.specs();
    let node = io_engine();
    let mut heartbeat = node.clone();
    heartbeat.grpc_endpoint.set_port(10125);
    let winner = NodeSpec::from(&heartbeat);
    observer.put_obj(&winner).await.unwrap();
    assert!(specs.register_node(&registry, &node).await.is_err());

    let shutdown = Deregister { id: node.id };
    let recovery = specs.register_node(&registry, &heartbeat);
    let waiting = specs.deregister_node(&registry, &shutdown);
    tokio::pin!(recovery, waiting);
    let held = after_first_store_op(&registry, recovery.as_mut()).await;
    assert!(futures::poll!(&mut waiting).is_pending());
    drop(held);
    recovery.await.unwrap();
    assert!(matches!(waiting.await, Err(SvcError::NodeNotFound { .. })));
    assert_eq!(specs.node(winner.id()).unwrap(), winner);
    assert_stored(&mut observer, &winner).await;
}

#[tokio::test]
async fn cordon_preserves_shutdown_after_a_lost_reply() {
    let (_cluster, registry, mut observer) = start_etcd().await;
    let specs = registry.specs();
    let node = io_engine();
    specs.register_node(&registry, &node).await.unwrap();
    let mut shutdown = specs.node(&node.id).unwrap();
    shutdown.set_shutdown(true);
    let req = Deregister {
        id: node.id.clone(),
    };
    lose_reply(
        &mut observer,
        &shutdown,
        specs.deregister_node(&registry, &req),
    )
    .await;
    assert!(!specs.node(&node.id).unwrap().is_shutdown());
    specs.on_pool_create(&node.id);

    let mut guard = registry.guarded_node(&node.id).await.unwrap();
    assert!(guard.as_ref().is_shutdown());
    assert_eq!(guard.as_ref().metadata.runtime.pool_count, 1);
    guard.cordon(&registry, "maintenance".into()).await.unwrap();
    let (stored, _) = observer.get_obj::<NodeSpec>(&shutdown.key()).await.unwrap();
    assert!(stored.cordoned());
    assert!(stored.is_shutdown());
}

#[tokio::test]
async fn registration_committing_during_recovery_requires_a_fresh_read() {
    let (_cluster, registry, mut observer) = start_etcd().await;
    let specs = registry.specs();
    let mut node = io_engine();
    specs.register_node(&registry, &node).await.unwrap();
    let key = specs.node(&node.id).unwrap().key();
    let (mut upgraded, revision) = observer.get_obj::<NodeSpec>(&key).await.unwrap();
    node.features = Some(NodeFeatures {
        nexus_label_version: NexusVersion::V2,
        ..Default::default()
    });
    upgraded.set_features(node.features.clone());
    {
        // Cancel before the CAS, then simulate its delayed commit during recovery.
        let _held = registry.store().lock().await;
        let write = specs.register_node(&registry, &node);
        tokio::pin!(write);
        assert!(futures::poll!(&mut write).is_pending());
    }
    let recover = registry.guarded_node(&node.id);
    tokio::pin!(recover);
    let held = after_first_store_op(&registry, recover.as_mut()).await;
    observer.put_obj_cas(&upgraded, revision).await.unwrap();
    drop(held);
    assert!(matches!(recover.await, Err(SvcError::StoreDirty { .. })));
    assert_eq!(registry.config().volume_version(), NexusVersion::V1);

    let guard = registry.guarded_node(&node.id).await.unwrap();
    assert_eq!(guard.as_ref(), &upgraded);
    assert_eq!(registry.config().volume_version(), NexusVersion::V2);
}

#[tokio::test]
async fn node_registration_and_shutdown_wait_for_dirty_cordon_recovery() {
    let (_cluster, registry, mut observer) = start_etcd().await;
    let specs = registry.specs();
    let mut node = io_engine();
    specs.register_node(&registry, &node).await.unwrap();

    // Force the cordon write to time out, leaving it for the dirty spec reconciler.
    {
        let mut guard = registry.guarded_node(&node.id).await.unwrap();
        let _held = registry.store().lock().await;
        assert!(matches!(
            guard.cordon(&registry, "maintenance".into()).await,
            Err(SvcError::Store {
                source: Error::Timeout { .. }
            })
        ));
    }

    node.grpc_endpoint.set_port(10125);
    let shutdown = Deregister {
        id: node.id.clone(),
    };
    assert!(matches!(
        specs.register_node(&registry, &node).await,
        Err(SvcError::StoreDirty { .. })
    ));
    assert!(matches!(
        specs.deregister_node(&registry, &shutdown).await,
        Err(SvcError::StoreDirty { .. })
    ));

    assert!(!specs.reconcile_dirty_nodes(&registry).await);
    assert!(specs.register_node(&registry, &node).await.unwrap());
    specs.deregister_node(&registry, &shutdown).await.unwrap();
    let cached = specs.node(&node.id).unwrap();
    assert!(cached.cordoned());
    assert!(cached.is_shutdown());
    assert_eq!(cached.endpoint(), node.grpc_endpoint);
    assert_eq!(
        observer.get_obj::<NodeSpec>(&cached.key()).await.unwrap().0,
        cached
    );
}

#[tokio::test]
async fn node_shutdown_waits_for_registration_and_preserves_runtime_counts() {
    let (_cluster, registry, mut observer) = start_etcd().await;
    let specs = registry.specs();
    let mut node = io_engine();
    specs.register_node(&registry, &node).await.unwrap();
    node.grpc_endpoint.set_port(10125);
    let remove = Deregister {
        id: node.id.clone(),
    };
    let held = registry.store().lock().await;
    let register = specs.register_node(&registry, &node);
    let shutdown = specs.deregister_node(&registry, &remove);
    tokio::pin!(register, shutdown);
    assert!(futures::poll!(&mut register).is_pending());
    specs.on_pool_create(&node.id);
    assert!(futures::poll!(&mut shutdown).is_pending());
    drop(held);
    // Poll the later operation first. It cannot persist a shutdown before registration.
    assert!(timeout(Duration::from_millis(250), &mut shutdown)
        .await
        .is_err());
    register.await.unwrap();
    shutdown.await.unwrap();

    let cached = specs.node(&node.id).unwrap();
    assert!(cached.is_shutdown());
    assert_eq!(cached.metadata.runtime.pool_count, 1);
    let (stored, _) = observer.get_obj::<NodeSpec>(&cached.key()).await.unwrap();
    assert!(stored.is_shutdown());
    assert_eq!(stored.endpoint(), node.grpc_endpoint);
}

#[tokio::test]
async fn node_operation_waiting_on_a_purged_spec_cannot_write_its_replacement() {
    let (_cluster, registry, mut observer) = start_etcd().await;
    let specs = registry.specs();
    let node = io_engine();
    specs.register_node(&registry, &node).await.unwrap();
    let purge = registry.guarded_node(&node.id).await.unwrap();
    let waiting = registry.guarded_node(&node.id);
    tokio::pin!(waiting);
    assert!(futures::poll!(&mut waiting).is_pending());
    observer
        .delete_kv(&purge.as_ref().key().key())
        .await
        .unwrap();
    specs.remove_node(&node.id);
    specs.register_node(&registry, &node).await.unwrap();
    drop(purge);
    assert!(matches!(waiting.await, Err(SvcError::NodeNotFound { .. })));
}

#[tokio::test]
async fn failed_create_is_private_and_next_registration_recovers() {
    let (_cluster, registry, mut observer) = start_etcd().await;
    let original = app_node("create-race", 50052);
    observer.put_obj(&original).await.unwrap();
    let desired = app_node("create-race", 50053);
    let req = RegisterAppNode::new(desired.id.clone(), desired.endpoint, None, None);
    assert!(matches!(
        registry.register_app_node(&req).await,
        Err(SvcError::Store {
            source: Error::Put { .. }
        })
    ));
    assert!(registry.specs().app_node_spec(&desired.id).is_none());
    assert_stored(&mut observer, &original).await;

    // An unconfirmed registration must not consume a slot or create a phantom next page.
    let visible = app_node("visible", 50054);
    let register = RegisterAppNode::new(visible.id.clone(), visible.endpoint, None, None);
    registry.register_app_node(&register).await.unwrap();
    let specs = registry.specs();
    assert_eq!(specs.app_node_specs(), vec![visible.clone()]);
    let page = specs.paginated_app_node_specs(&Pagination::new(1, 0));
    assert!(page.last());
    assert_eq!(page.result(), vec![visible]);

    registry.register_app_node(&req).await.unwrap();
    assert_stored(&mut observer, &desired).await;
    assert_eq!(
        registry.specs().app_node_spec(&desired.id).unwrap(),
        desired
    );
}

#[tokio::test]
async fn stale_delete_cannot_remove_a_replacement() {
    let (_cluster, registry, mut observer) = start_etcd().await;
    let old = app_node("delete-race", 50052);
    let req = RegisterAppNode::new(old.id.clone(), old.endpoint, None, None);
    registry.register_app_node(&req).await.unwrap();
    let remove = DeregisterAppNode::new(old.id.clone());
    // Deleting and recreating the exact same value still changes the generation.
    observer.delete_kv(&old.key().key()).await.unwrap();
    observer.put_obj(&old).await.unwrap();
    let replaced = assert_stored(&mut observer, &old).await;
    for _ in 0..2 {
        assert!(matches!(
            registry.deregister_app_node(&remove).await,
            Err(SvcError::Store {
                source: Error::Delete { .. }
            })
        ));
        assert_eq!(assert_stored(&mut observer, &old).await, replaced);
    }
    assert_eq!(registry.specs().app_node_spec(&old.id).unwrap(), old);
}

#[tokio::test]
async fn label_after_registration_conflict_preserves_cordon_before_the_next_heartbeat() {
    let (_cluster, registry, mut observer) = start_etcd().await;
    let specs = registry.specs();
    let mut node = io_engine();
    specs.register_node(&registry, &node).await.unwrap();
    let mut stored = specs.node(&node.id).unwrap();
    let original = stored.endpoint();
    node.grpc_endpoint.set_port(10125);
    stored.cordon("test-cordon".into());
    observer.put_obj(&stored).await.unwrap();
    assert!(matches!(
        specs.register_node(&registry, &node).await,
        Err(SvcError::Store {
            source: Error::Put { .. }
        })
    ));
    assert_eq!(specs.node(&node.id).unwrap().endpoint(), original);
    assert_stored(&mut observer, &stored).await;

    // A management request can arrive before the next heartbeat repairs the cache.
    let labels = NodeLabels::from([("rack".into(), "west".into())]);
    {
        let mut guard = registry.guarded_node(&node.id).await.unwrap();
        guard.label(&registry, labels.clone(), false).await.unwrap();
    }
    let (labelled, _) = observer.get_obj::<NodeSpec>(&stored.key()).await.unwrap();
    assert!(labelled.has_cordon_label("test-cordon"));
    assert_eq!(labelled.labels(), &labels);
    assert_eq!(labelled.endpoint(), original);
    assert_eq!(specs.node(&node.id).unwrap(), labelled);

    assert!(specs.register_node(&registry, &node).await.unwrap());
    let cached = specs.node(&node.id).unwrap();
    assert!(cached.cordoned());
    assert_eq!(cached.labels(), &labels);
    assert_eq!(cached.endpoint(), node.grpc_endpoint);
    let rev = assert_stored(&mut observer, &cached).await;
    assert!(!specs.register_node(&registry, &node).await.unwrap());
    assert_eq!(assert_stored(&mut observer, &cached).await, rev);
}

#[tokio::test]
async fn stale_cordon_cannot_overwrite_a_newer_registration_even_during_reconciliation() {
    let (_cluster, registry, mut observer) = start_etcd().await;
    let specs = registry.specs();
    let node = io_engine();
    specs.register_node(&registry, &node).await.unwrap();
    let mut guard = registry.guarded_node(&node.id).await.unwrap();
    let key = guard.as_ref().key();
    let (mut newer, revision) = observer.get_obj::<NodeSpec>(&key).await.unwrap();
    newer.set_endpoint(([127, 0, 0, 1], 10125).into());
    newer.set_features(Some(NodeFeatures {
        nexus_label_version: NexusVersion::V2,
        ..Default::default()
    }));
    observer.put_obj_cas(&newer, revision).await.unwrap();

    assert!(matches!(
        guard.cordon(&registry, "maintenance".into()).await,
        Err(SvcError::Store {
            source: Error::Put { .. }
        })
    ));
    drop(guard);
    assert_eq!(observer.get_obj::<NodeSpec>(&key).await.unwrap().0, newer);
    assert!(!specs.reconcile_dirty_nodes(&registry).await);
    assert_eq!(observer.get_obj::<NodeSpec>(&key).await.unwrap().0, newer);
    assert_eq!(specs.node(&node.id).unwrap(), newer);
    assert_eq!(registry.config().volume_version(), NexusVersion::V2);

    let mut guard = registry.guarded_node(&node.id).await.unwrap();
    guard.cordon(&registry, "maintenance".into()).await.unwrap();
    let (stored, _) = observer.get_obj::<NodeSpec>(&key).await.unwrap();
    assert!(stored.has_cordon_label("maintenance"));
    assert_eq!(stored.endpoint(), newer.endpoint());
}

#[tokio::test]
async fn startup_retains_each_nodes_revision_for_deregistration() {
    let (_cluster, registry, mut observer) = start_etcd().await;
    let node = io_engine();
    registry
        .specs()
        .register_node(&registry, &node)
        .await
        .unwrap();
    let app = app_node("restart", 50052);
    observer.put_obj(&app).await.unwrap();
    let loaded = ResourceSpecsLocked::new();
    loaded.init(&mut observer, false, 3).await.unwrap();
    let remove = Deregister {
        id: node.id.clone(),
    };
    loaded.deregister_node(&registry, &remove).await.unwrap();
    let key = loaded.node(&node.id).unwrap().key();
    assert!(observer
        .get_obj::<NodeSpec>(&key)
        .await
        .unwrap()
        .0
        .is_shutdown());
    loaded
        .deregister_app_node(&registry, &DeregisterAppNode::new(app.id.clone()))
        .await
        .unwrap();
    assert!(matches!(
        observer.get_obj::<AppNodeSpec>(&app.key()).await,
        Err(Error::MissingEntry { .. })
    ));

    // Restore the original value with a new revision. The old cache must still conflict.
    let original = registry.specs().node(&node.id).unwrap();
    observer.put_obj(&original).await.unwrap();
    for _ in 0..2 {
        assert!(matches!(
            registry.specs().deregister_node(&registry, &remove).await,
            Err(SvcError::Store {
                source: Error::Put { .. }
            })
        ));
        assert_eq!(
            observer.get_obj::<NodeSpec>(&key).await.unwrap().0,
            original
        );
    }
}

#[tokio::test]
async fn purge_conflicts_do_not_publish_intent_or_delete_a_replacement() {
    let (_cluster, registry, mut observer) = start_etcd().await;
    let specs = registry.specs();
    let node = io_engine();
    specs.register_node(&registry, &node).await.unwrap();
    let request = DestroyNode::purge(node.id.clone());
    let mut guard = registry.guarded_node(&node.id).await.unwrap();
    let cordoned = guard.cordon(&registry, "maintenance".into()).await.unwrap();
    observer.put_obj(&cordoned).await.unwrap();
    assert!(matches!(
        guard.purge_node(&registry, &request).await,
        Err(SvcError::Store {
            source: Error::Put { .. }
        })
    ));
    drop(guard);
    assert_eq!(specs.node(&node.id).unwrap(), cordoned);

    {
        let mut guard = registry.guarded_node(&node.id).await.unwrap();
        let purge = guard.purge_node(&registry, &request);
        tokio::pin!(purge);
        let held = after_first_store_op(&registry, purge.as_mut()).await;
        assert!(observer
            .get_obj::<NodeSpec>(&cordoned.key())
            .await
            .unwrap()
            .0
            .status
            .purging());
        observer.put_obj(&cordoned).await.unwrap();
        drop(held);
        assert!(matches!(
            purge.await,
            Err(SvcError::Store {
                source: Error::Delete { .. }
            })
        ));
    }
    assert!(!specs.reconcile_dirty_nodes(&registry).await);
    assert_eq!(specs.node(&node.id).unwrap(), cordoned);
    assert_eq!(
        observer
            .get_obj::<NodeSpec>(&cordoned.key())
            .await
            .unwrap()
            .0,
        cordoned
    );
}
