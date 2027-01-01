#![cfg(test)]

mod affinity_group;
mod capacity;
mod capacity_limit;
mod format_options;
mod garbage_collection;
mod helpers;
mod hotspare;
mod offline_rebuild;
mod resize;
mod rox;
mod rwx;
mod snapshot;
mod snapshot_clone;
mod switchover;

use deployer_cluster::{Cluster, ClusterBuilder};
use grpc::operations::{
    nexus::traits::NexusOperations, node::traits::NodeOperations,
    replica::traits::ReplicaOperations, volume::traits::VolumeOperations,
};
use std::{
    collections::HashMap,
    convert::{TryFrom, TryInto},
    str::FromStr,
    time::Duration,
};
use stor_port::{
    pstor::{etcd::Etcd, StoreObj},
    transport_api::{v0::Replicas, ReplyError, ReplyErrorKind, ResourceKind},
    types::v0::{
        openapi::{models, models::NodeStatus},
        store::nexus_persistence::{NexusInfo, NexusInfoKey},
        transport::{
            self, Child, ChildState, CreateVolume, DestroyVolume, Filter, GetNexuses, GetReplicas,
            GetVolumes, Nexus, NodeId, PublishVolume, SetVolumeReplica, ShareVolume, Topology,
            UnpublishVolume, UnshareVolume, Volume, VolumeAccessMode, VolumeHealth, VolumeId,
            VolumeShareProtocol, VolumeState, VolumeStatus,
        },
    },
};
use tokio::time::sleep;

#[tokio::test]
async fn volume() {
    let cluster = ClusterBuilder::builder()
        .with_rest(true)
        .with_io_engines(3)
        .with_tmpfs_pool(100 * 1024 * 1024)
        .with_cache_period("1s")
        .with_options(|o| {
            o.with_isolated_io_engine(true)
                .no_deprecated_access_mode(true)
        })
        // don't let the reconcile interfere with the tests
        .with_reconcile_period(Duration::from_secs(1000), Duration::from_secs(1000))
        .build()
        .await
        .unwrap();

    let node_client = cluster.grpc_client().node();
    let nodes = node_client.get(Filter::None, false, None).await.unwrap();
    tracing::info!("Nodes: {:?}", nodes);

    test_volume(&cluster).await;
}

#[tracing::instrument(skip(cluster))]
async fn test_volume(cluster: &Cluster) {
    smoke_test(cluster).await;
    volume_size_test(cluster).await;
    publishing_test(cluster).await;
    replica_count_test(cluster).await;
    nexus_persistence_test(cluster).await;
}

async fn volume_size_test(cluster: &Cluster) {
    let volume_client = cluster.grpc_client().volume();
    let create_volume = CreateVolume {
        uuid: VolumeId::try_from("359b7e1a-b724-443b-98b4-e6d97fabbb40").unwrap(),
        size: 10 * 1024 * 1024 + 512,
        replicas: 2,
        ..Default::default()
    };

    let volume = volume_client.create(&create_volume, None).await.unwrap();
    let volumes = volume_client
        .get(GetVolumes::default().filter, false, None, None)
        .await
        .unwrap()
        .entries;
    tracing::info!("Volumes: {volumes:?}");

    assert_eq!(Some(&volume), volumes.first());

    let volume = volume_client
        .publish(
            &PublishVolume {
                uuid: volume.spec().uuid.clone(),
                target_node: None,
                share: None,
                publish_context: HashMap::new(),
                frontend_nodes: vec![],
                access_mode: VolumeAccessMode::SingleNodeWriter,
            },
            None,
        )
        .await
        .unwrap();

    tracing::info!("volume: {volume:?}");

    let usage = volume.state().usage.unwrap_or_default();
    // The volume size is 10MiB, but the allocated size is 20MiB because of the metadata overhead.
    assert_eq!(usage.capacity(), 20 * 1024 * 1024);
    for (_, replica) in volume.state().replica_topology {
        let usage = replica.usage().unwrap();
        assert_eq!(usage.capacity(), 20 * 1024 * 1024);
    }

    // Here the bdev size now matches the volume size (as long as aligned 1 MiB)
    assert_eq!(
        volume.state().target.unwrap().bdev_size,
        Some(11 * 1024 * 1024)
    );
    assert_eq!(volume.spec().size, 11 * 1024 * 1024);
    assert_eq!(
        volume.spec().metadata.requested_size(),
        Some(10 * 1024 * 1024 + 512)
    );

    volume_client
        .destroy(
            &DestroyVolume {
                uuid: volume.spec().uuid,
            },
            None,
        )
        .await
        .expect("Should be able to destroy the volume");
}

const RECONCILE_TIMEOUT_SECS: u64 = 7;

/// Either fault the local replica, the remote, or set the nexus as having an unclean shutdown
#[derive(Debug)]
enum FaultTest {
    Local,
    Remote,
    Unclean,
}

#[tracing::instrument(skip(cluster))]
async fn nexus_persistence_test(cluster: &Cluster) {
    for (local, remote) in &[
        (cluster.node(0), cluster.node(1)),
        (cluster.node(1), cluster.node(0)),
    ] {
        for test in [FaultTest::Local, FaultTest::Remote, FaultTest::Unclean] {
            nexus_persistence_test_iteration(local, remote, test, cluster).await;
        }
    }
}
async fn nexus_persistence_test_iteration(
    local: &NodeId,
    remote: &NodeId,
    fault: FaultTest,
    cluster: &Cluster,
) {
    let replica_client = cluster.grpc_client().replica();
    let volume_client = cluster.grpc_client().volume();
    let nexus_client = cluster.grpc_client().nexus();
    tracing::debug!("arguments ({:?}, {:?}, {:?})", local, remote, fault);
    let allowed_nodes = vec![local.to_string(), remote.to_string()];
    let preferred_nodes: Vec<String> = vec![];
    let volume_uuid: VolumeId = "6e3cf927-80c2-47a8-adf0-95c486bdd7b7".try_into().unwrap();
    let volume = volume_client
        .create(
            &CreateVolume {
                uuid: volume_uuid.clone(),
                size: 5242880,
                replicas: 2,
                topology: Some(Topology::from(models::Topology::new_all(
                    Some(models::NodeTopology::explicit(
                        models::ExplicitNodeTopology::new(allowed_nodes, preferred_nodes),
                    )),
                    None,
                ))),
                ..Default::default()
            },
            None,
        )
        .await
        .unwrap();
    tracing::info!("Volume: {:?}", volume);

    let volume = volume_client
        .publish(
            &PublishVolume {
                uuid: volume.spec().uuid.clone(),
                // publish it on the remote first, to complicate things
                target_node: Some(remote.clone()),
                // Publish shared over Nvmf so io-engine records `shared: Some(true)`
                // on the nexus. Destroy on unpublish preserves the last-persisted
                // shared value, so the fault mutations below run against a shared
                // nexus — matching the "trust one child" scenario the assertions
                // encode. Under `clean_state()`, an unshared nexus would count as
                // clean and the "trust one" path would be unreachable.
                share: Some(VolumeShareProtocol::Nvmf),
                publish_context: HashMap::new(),
                // SingleNodeWriter + Nvmf share requires at least one frontend
                // node when the cluster runs with `no_deprecated_access_mode(true)`.
                frontend_nodes: vec!["a".into()],
                access_mode: VolumeAccessMode::SingleNodeWriter,
            },
            None,
        )
        .await
        .unwrap();

    let volume_state = volume.state();
    let nexus = volume_state.target.unwrap().clone();
    tracing::info!("Nexus: {:?}", nexus);
    let nexus_uuid = nexus.uuid.clone();

    volume_client
        .unpublish(
            &UnpublishVolume::new(&volume_state.uuid, false, vec![]),
            None,
        )
        .await
        .unwrap();

    let mut store = Etcd::new(&cluster.etcd_endpoint())
        .await
        .expect("Failed to connect to etcd.");
    let (mut nexus_info, _mod_rev): (NexusInfo, i64) = store
        .get_obj(&NexusInfoKey::new(&Some(volume_uuid.clone()), &nexus_uuid))
        .await
        .unwrap();
    nexus_info.uuid = nexus_uuid.clone();
    nexus_info.volume_uuid = Some(volume_uuid.clone());
    tracing::info!("NexusInfo: {:?}", nexus_info);

    let replicas = replica_client
        .get(Filter::Volume(volume_state.uuid.clone()), None)
        .await
        .unwrap();

    let node_child = |node: &NodeId, nexus: &Nexus, replicas: Replicas| {
        let replica = replicas.into_inner().into_iter().find(|r| &r.node == node);
        nexus
            .children
            .iter()
            .find(|c| Some(c.uri.as_str()) == replica.as_ref().map(|r| r.uri.as_str()))
            .cloned()
            .unwrap()
    };

    let mark_child_unhealthy = |c: &Child, ni: &mut NexusInfo| {
        let uri = url::Url::from_str(c.uri.as_str()).unwrap();
        let uuid = uri.query_pairs().find(|(q, _)| q == "uuid").unwrap().1;
        let child_info = ni.children.iter_mut().find(|c| c.uuid.as_str() == uuid);
        child_info.unwrap().healthy = false;
    };
    match fault {
        FaultTest::Local => {
            let local_child = node_child(local, &nexus, replicas);
            mark_child_unhealthy(&local_child, &mut nexus_info);
        }
        FaultTest::Remote => {
            let remote_child = node_child(remote, &nexus, replicas);
            mark_child_unhealthy(&remote_child, &mut nexus_info);
        }
        FaultTest::Unclean => {
            nexus_info.clean_shutdown = false;
        }
    }
    store.put_obj(&nexus_info).await.unwrap();
    let (mut nexus_info, _mod_rev): (NexusInfo, i64) = store
        .get_obj(&NexusInfoKey::new(&Some(volume_uuid.clone()), &nexus_uuid))
        .await
        .unwrap();
    nexus_info.uuid = nexus_uuid.clone();
    nexus_info.volume_uuid = Some(volume_uuid.clone());
    tracing::info!("NexusInfo: {:?}", nexus_info);

    let volume = volume_client
        .publish(
            &PublishVolume {
                uuid: volume_state.uuid.clone(),
                target_node: Some(local.clone()),
                share: None,
                publish_context: HashMap::new(),
                frontend_nodes: vec![],
                access_mode: VolumeAccessMode::SingleNodeWriter,
            },
            None,
        )
        .await
        .unwrap();
    tracing::info!("Volume: {:?}", volume);

    let volume_state = volume.state();
    let nexus = volume_state.target.unwrap().clone();
    tracing::info!("Nexus: {:?}", nexus);
    assert_eq!(nexus.children.len(), 1);

    let replicas = replica_client
        .get(Filter::Volume(volume_state.uuid.clone()), None)
        .await
        .unwrap();

    let child = nexus.children.first().unwrap();
    match fault {
        FaultTest::Local => {
            let remote_child = node_child(remote, &nexus, replicas);
            assert_eq!(child.uri, remote_child.uri);
        }
        FaultTest::Remote => {
            let local_child = node_child(local, &nexus, replicas);
            assert_eq!(child.uri, local_child.uri);
        }
        FaultTest::Unclean => {
            // if the shutdown is not clean, then we prefer the local replica
            let local_child = node_child(local, &nexus, replicas);
            assert_eq!(child.uri, local_child.uri);
        }
    }

    volume_client
        .destroy(
            &DestroyVolume {
                uuid: volume_state.uuid,
            },
            None,
        )
        .await
        .expect("Should be able to destroy the volume");

    assert!(volume_client
        .get(GetVolumes::default().filter, false, None, None)
        .await
        .unwrap()
        .entries
        .is_empty());
    assert!(nexus_client
        .get(GetNexuses::default().filter, None)
        .await
        .unwrap()
        .0
        .is_empty());
    assert!(replica_client
        .get(GetReplicas::default().filter, None)
        .await
        .unwrap()
        .0
        .is_empty());
}

#[tracing::instrument(skip(cluster))]
async fn publishing_test(cluster: &Cluster) {
    let replica_client = cluster.grpc_client().replica();
    let volume_client = cluster.grpc_client().volume();
    let nexus_client = cluster.grpc_client().nexus();
    let volume = volume_client
        .create(
            &CreateVolume {
                uuid: VolumeId::try_from("359b7e1a-b724-443b-98b4-e6d97fabbb40").unwrap(),
                size: 5242880,
                replicas: 2,
                ..Default::default()
            },
            None,
        )
        .await
        .unwrap();
    let volumes = volume_client
        .get(GetVolumes::default().filter, false, None, None)
        .await
        .unwrap()
        .entries;
    tracing::info!("Volumes: {:?}", volumes);
    assert_eq!(Some(&volume), volumes.first());

    let nodes = |v: &Volume| -> Option<usize> {
        match v.spec_ref().target_cfg() {
            None => Some(0),
            Some(x) => {
                let len = x.frontend().nodes_info().len();
                if len == 0 {
                    None
                } else {
                    Some(len)
                }
            }
        }
    };

    let error = volume_client
        .publish(
            &PublishVolume {
                uuid: volume.spec().uuid.clone(),
                target_node: None,
                share: Some(VolumeShareProtocol::Nvmf),
                publish_context: HashMap::new(),
                frontend_nodes: vec!["a".into(), "b".into()],
                access_mode: VolumeAccessMode::SingleNodeWriter,
            },
            None,
        )
        .await
        .expect_err("Can't publish multi nodes in single mode");
    assert!(matches!(
        error,
        ReplyError {
            kind: ReplyErrorKind::FrontendLimitExceeded,
            resource: ResourceKind::Volume,
            ..
        },
    ));

    let volume = volume_client
        .publish(
            &PublishVolume {
                uuid: volume.spec().uuid.clone(),
                target_node: None,
                share: Some(VolumeShareProtocol::Nvmf),
                publish_context: HashMap::new(),
                frontend_nodes: vec!["a".into()],
                access_mode: VolumeAccessMode::SingleNodeWriter,
            },
            None,
        )
        .await
        .expect("Should be able to publish a newly created volume");

    let error = volume_client
        .publish(
            &PublishVolume {
                uuid: volume.spec().uuid.clone(),
                target_node: None,
                share: Some(VolumeShareProtocol::Nvmf),
                publish_context: HashMap::new(),
                frontend_nodes: vec![],
                access_mode: VolumeAccessMode::MultiNodeMultiWriter,
            },
            None,
        )
        .await
        .expect_err("Can't republish for all");
    assert!(matches!(
        error,
        ReplyError {
            kind: ReplyErrorKind::Internal,
            ..
        },
    ));

    let error = volume_client
        .publish(
            &PublishVolume {
                uuid: volume.spec().uuid.clone(),
                target_node: None,
                share: Some(VolumeShareProtocol::Nvmf),
                publish_context: HashMap::new(),
                frontend_nodes: vec!["a".into()],
                access_mode: VolumeAccessMode::SingleNodeWriter,
            },
            None,
        )
        .await
        .expect_err("Already published for a");
    assert!(matches!(
        error,
        ReplyError {
            kind: ReplyErrorKind::AlreadyPublished,
            resource: ResourceKind::Volume,
            ..
        },
    ));

    let error = volume_client
        .publish(
            &PublishVolume {
                uuid: volume.spec().uuid.clone(),
                target_node: None,
                share: Some(VolumeShareProtocol::Nvmf),
                publish_context: HashMap::from([("".into(), "".into())]),
                frontend_nodes: vec!["a".into()],
                access_mode: VolumeAccessMode::SingleNodeWriter,
            },
            None,
        )
        .await
        .expect_err("Publish context differs!");
    assert!(matches!(
        error,
        ReplyError {
            kind: ReplyErrorKind::PublishedCtxDiffer,
            resource: ResourceKind::Volume,
            ..
        },
    ));

    let error = volume_client
        .publish(
            &PublishVolume {
                uuid: volume.spec().uuid.clone(),
                target_node: None,
                share: Some(VolumeShareProtocol::Nvmf),
                publish_context: HashMap::new(),
                frontend_nodes: vec!["b".into()],
                access_mode: VolumeAccessMode::SingleNodeWriter,
            },
            None,
        )
        .await
        .expect_err("Can't add frontend nodes in single mode");
    assert!(matches!(
        error,
        ReplyError {
            kind: ReplyErrorKind::FrontendLimitExceeded,
            resource: ResourceKind::Volume,
            ..
        },
    ));

    let volume = volume_client
        .publish(
            &PublishVolume {
                uuid: volume.spec().uuid.clone(),
                target_node: None,
                share: Some(VolumeShareProtocol::Nvmf),
                publish_context: HashMap::new(),
                frontend_nodes: vec!["b".into()],
                access_mode: VolumeAccessMode::MultiNodeMultiWriter,
            },
            None,
        )
        .await
        .expect("Should be able to publish for a new frontend node");

    let volume = volume_client
        .unpublish(
            &UnpublishVolume::new(volume.uuid(), false, vec!["a".into(), "b".into()]),
            None,
        )
        .await
        .unwrap();

    let volume = volume_client
        .publish(
            &PublishVolume {
                uuid: volume.spec().uuid.clone(),
                target_node: None,
                share: Some(VolumeShareProtocol::Nvmf),
                publish_context: HashMap::new(),
                frontend_nodes: vec!["a".into(), "b".into()],
                access_mode: VolumeAccessMode::MultiNodeMultiWriter,
            },
            None,
        )
        .await
        .expect("Should be able to publish a newly created volume");

    let volume = volume_client
        .unpublish(
            &UnpublishVolume::new(volume.uuid(), false, vec!["a".into(), "c".into()]),
            None,
        )
        .await
        .unwrap();
    assert_eq!(nodes(&volume), Some(1));
    let error = volume_client
        .unpublish(
            &UnpublishVolume::new(volume.uuid(), false, vec!["a".into()]),
            None,
        )
        .await
        .expect_err("node allowed to remove");
    tracing::error!("error: {:?}", error);
    assert!(matches!(
        error,
        ReplyError {
            kind: ReplyErrorKind::PermissionDenied,
            resource: ResourceKind::Volume,
            ..
        },
    ));
    let volume = volume_client
        .unpublish(
            &UnpublishVolume::new(volume.uuid(), false, vec!["b".into(), "c".into()]),
            None,
        )
        .await
        .unwrap();
    assert_eq!(nodes(&volume), Some(0));

    let volume = volume_client
        .publish(
            &PublishVolume {
                uuid: volume.spec().uuid.clone(),
                target_node: None,
                share: None,
                publish_context: HashMap::new(),
                frontend_nodes: vec![],
                access_mode: VolumeAccessMode::SingleNodeWriter,
            },
            None,
        )
        .await
        .expect("Should be able to publish a newly created volume");
    assert_eq!(nodes(&volume), None);
    let volume = volume_client
        .unpublish(
            &UnpublishVolume::new(volume.uuid(), false, vec!["b".into(), "c".into()]),
            None,
        )
        .await
        .unwrap();
    assert_eq!(nodes(&volume), Some(0));

    let volume = volume_client
        .publish(
            &PublishVolume {
                uuid: volume.spec().uuid.clone(),
                target_node: None,
                share: None,
                publish_context: HashMap::new(),
                frontend_nodes: vec!["a".into()],
                access_mode: VolumeAccessMode::SingleNodeWriter,
            },
            None,
        )
        .await
        .expect("Should be able to publish a newly created volume");
    let volume = volume_client
        .unpublish(&UnpublishVolume::new(volume.uuid(), false, vec![]), None)
        .await
        .unwrap();
    assert_eq!(nodes(&volume), Some(0));

    let volume = volume_client
        .publish(
            &PublishVolume {
                uuid: volume.spec().uuid.clone(),
                target_node: None,
                share: None,
                publish_context: HashMap::new(),
                frontend_nodes: vec![],
                access_mode: VolumeAccessMode::SingleNodeWriter,
            },
            None,
        )
        .await
        .expect("Should be able to publish a newly created volume");

    let volume_state = volume.state();

    tracing::info!(
        "Published on: {}",
        volume_state.target.clone().unwrap().node
    );

    let share = volume_client
        .share(
            &ShareVolume {
                uuid: volume_state.uuid.clone(),
                protocol: Default::default(),
                frontend_hosts: vec![],
            },
            None,
        )
        .await
        .unwrap();

    tracing::info!("Share: {}", share);

    volume_client
        .share(
            &ShareVolume {
                uuid: volume_state.uuid.clone(),
                protocol: Default::default(),
                frontend_hosts: vec![],
            },
            None,
        )
        .await
        .expect_err("Can't share a shared volume");

    volume_client
        .unshare(
            &UnshareVolume {
                uuid: volume_state.uuid.clone(),
            },
            None,
        )
        .await
        .expect("Should be able to unshare a shared volume");

    volume_client
        .unshare(
            &UnshareVolume {
                uuid: volume_state.uuid.clone(),
            },
            None,
        )
        .await
        .expect_err("Can't unshare an unshared volume");

    volume_client
        .publish(
            &PublishVolume {
                uuid: volume_state.uuid.clone(),
                target_node: None,
                share: None,
                publish_context: HashMap::new(),
                frontend_nodes: vec![],
                access_mode: VolumeAccessMode::SingleNodeWriter,
            },
            None,
        )
        .await
        .expect_err("The Volume cannot be published again because it's already published");

    volume_client
        .unpublish(
            &UnpublishVolume::new(&volume_state.uuid, false, vec![]),
            None,
        )
        .await
        .unwrap();

    let error = volume_client
        .publish(
            &PublishVolume {
                uuid: volume_state.uuid.clone(),
                target_node: Some(cluster.node(0)),
                share: Some(VolumeShareProtocol::Nvmf),
                publish_context: HashMap::new(),
                frontend_nodes: vec![],
                access_mode: VolumeAccessMode::SingleNodeWriter,
            },
            None,
        )
        .await
        .expect_err("Need Multi Node Writer");
    assert!(matches!(
        error,
        ReplyError {
            kind: ReplyErrorKind::FrontendLimitExceeded,
            resource: ResourceKind::Volume,
            ..
        },
    ));

    let volume = volume_client
        .publish(
            &PublishVolume {
                uuid: volume_state.uuid.clone(),
                target_node: Some(cluster.node(0)),
                share: Some(VolumeShareProtocol::Nvmf),
                publish_context: HashMap::new(),
                frontend_nodes: vec![],
                access_mode: VolumeAccessMode::MultiNodeMultiWriter,
            },
            None,
        )
        .await
        .expect("The volume is unpublished so we should be able to publish again");

    tracing::info!("{:#?}", volume);

    let volume_state = volume.state();
    let nx = volume_state.target.unwrap();
    tracing::info!("Published on '{}' with share '{}'", nx.node, nx.device_uri);

    let volumes = volume_client
        .get(Filter::Volume(volume_state.uuid.clone()), false, None, None)
        .await
        .unwrap();

    let first_volume_state = volumes.entries.first().unwrap().state();
    assert_eq!(
        first_volume_state.target_protocol(),
        Some(VolumeShareProtocol::Nvmf)
    );
    assert_eq!(
        first_volume_state.target_node(),
        Some(Some(cluster.node(0)))
    );

    volume_client
        .publish(
            &PublishVolume {
                uuid: volume_state.uuid.clone(),
                target_node: None,
                share: Some(VolumeShareProtocol::Iscsi),
                publish_context: HashMap::new(),
                frontend_nodes: vec![],
                access_mode: VolumeAccessMode::SingleNodeWriter,
            },
            None,
        )
        .await
        .expect_err("The volume publish should fail with Invalid protocol error");

    volume_client
        .publish(
            &PublishVolume {
                uuid: volume_state.uuid.clone(),
                target_node: None,
                share: Some(VolumeShareProtocol::Nvmf),
                publish_context: HashMap::new(),
                frontend_nodes: vec![],
                access_mode: VolumeAccessMode::SingleNodeWriter,
            },
            None,
        )
        .await
        .expect_err("The volume is already published");

    volume_client
        .unpublish(
            &UnpublishVolume::new(&volume_state.uuid, false, vec![]),
            None,
        )
        .await
        .unwrap();

    let volume = volume_client
        .publish(
            &PublishVolume {
                uuid: volume_state.uuid.clone(),
                target_node: Some(cluster.node(1)),
                share: None,
                publish_context: HashMap::new(),
                frontend_nodes: vec![],
                access_mode: VolumeAccessMode::SingleNodeWriter,
            },
            None,
        )
        .await
        .expect("The volume is unpublished so we should be able to publish again");

    let volume_state = volume.state();
    tracing::info!(
        "Published on: {}",
        volume_state.target.clone().unwrap().node
    );

    let volumes = volume_client
        .get(Filter::Volume(volume_state.uuid.clone()), false, None, None)
        .await
        .unwrap();

    let first_volume_state = volumes.entries.first().unwrap().state();
    assert_eq!(
        first_volume_state.target_protocol(),
        None,
        "Was published but not shared"
    );
    assert_eq!(
        first_volume_state.target_node(),
        Some(Some(cluster.node(1)))
    );

    let target_node = first_volume_state.target_node().flatten().unwrap();
    cluster.composer().kill(target_node.as_str()).await.unwrap();

    volume_client
        .unpublish(
            &UnpublishVolume::new(&volume_state.uuid, false, vec![]),
            None,
        )
        .await
        .expect_err("The node is not online...");

    volume_client
        .unpublish(
            &UnpublishVolume::new(&volume_state.uuid, true, vec![]),
            None,
        )
        .await
        .expect("With force comes great responsibility...");

    cluster
        .composer()
        .start(target_node.as_str())
        .await
        .unwrap();
    wait_for_node_online(cluster, &target_node).await;
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;

    volume_client
        .destroy(
            &DestroyVolume {
                uuid: volume_state.uuid,
            },
            None,
        )
        .await
        .expect("Should be able to destroy the volume");

    assert!(volume_client
        .get(GetVolumes::default().filter, false, None, None)
        .await
        .unwrap()
        .entries
        .is_empty());
    assert!(nexus_client
        .get(GetNexuses::default().filter, None)
        .await
        .unwrap()
        .0
        .is_empty());
    assert!(replica_client
        .get(GetReplicas::default().filter, None)
        .await
        .unwrap()
        .0
        .is_empty());
}

async fn get_volume(volume: &VolumeState, client: &dyn VolumeOperations) -> Volume {
    let request = client
        .get(Filter::Volume(volume.uuid.clone()), false, None, None)
        .await
        .unwrap();
    request.entries.first().cloned().unwrap()
}

async fn wait_for_node_online(cluster: &Cluster, node: &NodeId) {
    let client = cluster.rest_v00();

    let start = std::time::Instant::now();
    let timeout = std::time::Duration::from_secs(5);
    loop {
        if let Ok(node) = client.nodes_api().get_node(node.as_str()).await {
            let status = node.state.map(|n| n.status).unwrap_or(NodeStatus::Unknown);
            if status == NodeStatus::Online {
                return;
            }
        }

        if std::time::Instant::now() > (start + timeout) {
            panic!("Timeout waiting for the node to become online");
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

async fn wait_for_volume_online(
    volume: &VolumeState,
    client: &dyn VolumeOperations,
) -> Result<VolumeState, ()> {
    let mut volume = get_volume(volume, client).await;
    let mut volume_state = volume.state();
    let mut tries = 0;
    while volume_state.status != VolumeStatus::Online && tries < 20 {
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        volume = get_volume(&volume_state, client).await;
        volume_state = volume.state();
        tries += 1;
    }
    if volume_state.status == VolumeStatus::Online {
        Ok(volume_state)
    } else {
        Err(())
    }
}

async fn replica_count_test(cluster: &Cluster) {
    let replica_client = cluster.grpc_client().replica();
    let volume_client = cluster.grpc_client().volume();
    let nexus_client = cluster.grpc_client().nexus();
    let volume = volume_client
        .create(
            &CreateVolume {
                uuid: VolumeId::try_from("359b7e1a-b724-443b-98b4-e6d97fabbb40").unwrap(),
                size: 5242880,
                replicas: 2,
                ..Default::default()
            },
            None,
        )
        .await
        .unwrap();

    let volumes = volume_client
        .get(GetVolumes::default().filter, false, None, None)
        .await
        .unwrap()
        .entries;
    tracing::info!("Volumes: {:?}", volumes);
    assert_eq!(Some(&volume), volumes.first());

    let volume = volume_client
        .publish(
            &PublishVolume {
                uuid: volume.spec().uuid.clone(),
                ..Default::default()
            },
            None,
        )
        .await
        .unwrap();

    let volume = volume_client
        .set_replica(
            &SetVolumeReplica {
                uuid: volume.spec().uuid.clone(),
                replicas: 3,
            },
            None,
        )
        .await
        .expect("Should have enough nodes/pools to increase replica count");
    tracing::info!("Volume: {:?}", volume);

    let volume_state = volume.state();
    let error = volume_client
        .set_replica(
            &SetVolumeReplica {
                uuid: volume_state.uuid.clone(),
                replicas: 4,
            },
            None,
        )
        .await
        .expect_err("The volume is degraded (rebuild in progress)");
    tracing::error!("error: {:?}", error);
    assert!(matches!(
        error,
        ReplyError {
            kind: ReplyErrorKind::ReplicaIncrease,
            resource: ResourceKind::Volume,
            ..
        },
    ));

    let volume = wait_for_volume_online(&volume_state, &volume_client)
        .await
        .unwrap();

    let error = volume_client
        .set_replica(
            &SetVolumeReplica {
                uuid: volume.uuid.clone(),
                replicas: 4,
            },
            None,
        )
        .await
        .expect_err("Not enough pools available");
    tracing::error!("error: {:?}", error);

    assert!(matches!(
        error,
        ReplyError {
            kind: ReplyErrorKind::ResourceExhausted,
            resource: ResourceKind::Pool,
            ..
        },
    ));

    let volume = volume_client
        .set_replica(
            &SetVolumeReplica {
                uuid: volume.uuid.clone(),
                replicas: 2,
            },
            None,
        )
        .await
        .expect("Should be able to bring the replica count back down");
    tracing::info!("Volume: {:?}", volume);

    let volume_state = volume.state();
    let volume = volume_client
        .set_replica(
            &SetVolumeReplica {
                uuid: volume_state.uuid.clone(),
                replicas: 1,
            },
            None,
        )
        .await
        .expect("Should be able to bring the replica to 1");
    tracing::info!("Volume: {:?}", volume);

    let volume_state = volume.state();
    assert_eq!(volume_state.status, VolumeStatus::Online);
    assert!(!volume_state
        .target
        .iter()
        .any(|n| n.children.iter().any(|c| c.state != ChildState::Online)));

    let error = volume_client
        .set_replica(
            &SetVolumeReplica {
                uuid: volume_state.uuid.clone(),
                replicas: 0,
            },
            None,
        )
        .await
        .expect_err("Can't bring the replica count down to 0");
    tracing::error!("error: {:?}", error);

    assert!(matches!(
        error,
        ReplyError {
            kind: ReplyErrorKind::FailedPrecondition,
            resource: ResourceKind::Volume,
            ..
        },
    ));

    let volume = volume_client
        .set_replica(
            &SetVolumeReplica {
                uuid: volume_state.uuid.clone(),
                replicas: 2,
            },
            None,
        )
        .await
        .expect("Should be able to bring the replica count back to 2");
    tracing::info!("Volume: {:?}", volume);

    let volume_state = volume.state();
    volume_client
        .unpublish(
            &UnpublishVolume::new(&volume_state.uuid, false, vec![]),
            None,
        )
        .await
        .unwrap();

    let volume = volume_client
        .set_replica(
            &SetVolumeReplica {
                uuid: volume_state.uuid.clone(),
                replicas: 3,
            },
            None,
        )
        .await
        .expect("Should be able to bring the replica count back to 3");
    tracing::info!("Volume: {:?}", volume);

    volume_client
        .destroy(
            &DestroyVolume {
                uuid: volume.spec().uuid,
            },
            None,
        )
        .await
        .expect("Should be able to destroy the volume");

    assert!(volume_client
        .get(GetVolumes::default().filter, false, None, None)
        .await
        .unwrap()
        .entries
        .is_empty());
    assert!(nexus_client
        .get(GetNexuses::default().filter, None)
        .await
        .unwrap()
        .0
        .is_empty());
    assert!(replica_client
        .get(GetReplicas::default().filter, None)
        .await
        .unwrap()
        .0
        .is_empty());
}

async fn smoke_test(cluster: &Cluster) {
    let replica_client = cluster.grpc_client().replica();
    let volume_client = cluster.grpc_client().volume();
    let nexus_client = cluster.grpc_client().nexus();
    let create_volume = CreateVolume {
        uuid: VolumeId::try_from("359b7e1a-b724-443b-98b4-e6d97fabbb40").unwrap(),
        size: 5242880,
        replicas: 2,
        ..Default::default()
    };

    let volume = volume_client.create(&create_volume, None).await.unwrap();
    let volumes = volume_client
        .get(GetVolumes::default().filter, false, None, None)
        .await
        .unwrap()
        .entries;
    tracing::info!("Volumes: {:?}", volumes);

    assert_eq!(Some(&volume), volumes.first());

    volume_client
        .destroy(
            &DestroyVolume {
                uuid: volume.spec().uuid,
            },
            None,
        )
        .await
        .expect("Should be able to destroy the volume");

    assert!(volume_client
        .get(GetVolumes::default().filter, false, None, None)
        .await
        .unwrap()
        .entries
        .is_empty());
    assert!(nexus_client
        .get(GetNexuses::default().filter, None)
        .await
        .unwrap()
        .0
        .is_empty());
    assert!(replica_client
        .get(GetReplicas::default().filter, None)
        .await
        .unwrap()
        .0
        .is_empty());
}

const VOLUME_1: &str = "359b7e1a-b724-443b-98b4-e6d97fabbb40";
const VOLUME_2: &str = "359b7e1a-b724-443b-98b4-e6d97fabbb41";

#[tokio::test]
async fn volume_publish_target_decoupled() {
    let cluster = ClusterBuilder::builder()
        .with_rest(true)
        .with_io_engines(2)
        .with_pools(2)
        .with_cache_period("1s")
        .with_node_deadline("1s")
        .build()
        .await
        .unwrap();

    // Create the volumes
    let volume_client = cluster.grpc_client().volume();
    let _ = volume_client
        .create(
            &CreateVolume {
                uuid: VolumeId::try_from(VOLUME_1).unwrap(),
                size: 5242880,
                replicas: 2,
                ..Default::default()
            },
            None,
        )
        .await
        .unwrap();

    let _ = volume_client
        .create(
            &CreateVolume {
                uuid: VolumeId::try_from(VOLUME_2).unwrap(),
                size: 5242880,
                replicas: 2,
                ..Default::default()
            },
            None,
        )
        .await
        .unwrap();

    publish_unpublish(&cluster).await;
    target_distribution(&cluster).await;
    offline_node(&cluster).await;
}

// Given: 2 Nodes, 2 Pools, 2 Volumes with 2 replicas each.
// Scenario: Volume publish calls made without specifying any node,
// the publish calls should succeed, and so should the volume unpublish calls.
async fn publish_unpublish(cluster: &Cluster) {
    let volume_client = cluster.grpc_client().volume();

    // Publish the volume1 without specifying any target node
    let _ = volume_client
        .publish(
            &PublishVolume {
                uuid: VolumeId::try_from(VOLUME_1).unwrap(),
                target_node: None,
                ..Default::default()
            },
            None,
        )
        .await
        .expect("Should not fail");

    // Publish the volume2 without specifying any target node
    let _ = volume_client
        .publish(
            &PublishVolume {
                uuid: VolumeId::try_from(VOLUME_2).unwrap(),
                target_node: None,
                ..Default::default()
            },
            None,
        )
        .await
        .expect("Should not fail");

    // Unpublish the volume2
    let _ = volume_client
        .unpublish(
            &UnpublishVolume::new(&VolumeId::try_from(VOLUME_2).unwrap(), false, vec![]),
            None,
        )
        .await
        .expect("Should not fail");

    // Unpublish the volume1
    let _ = volume_client
        .unpublish(
            &UnpublishVolume::new(&VolumeId::try_from(VOLUME_1).unwrap(), false, vec![]),
            None,
        )
        .await
        .expect("Should not fail");
}

// Given: 2 Nodes, 2 Pools, 2 Volumes with 2 replicas each, 1 Volume published on some node.
// Scenario: When the second volume is to be published it should not choose the same node
// to ensure equal distribution of targets.
async fn target_distribution(cluster: &Cluster) {
    let volume_client = cluster.grpc_client().volume();
    // Publish volume1
    let pub_vol1 = volume_client
        .publish(
            &PublishVolume {
                uuid: VolumeId::try_from(VOLUME_1).unwrap(),
                target_node: None,
                ..Default::default()
            },
            None,
        )
        .await
        .expect("Should not fail");

    // Publish volume2
    let pub_vol2 = volume_client
        .publish(
            &PublishVolume {
                uuid: VolumeId::try_from(VOLUME_2).unwrap(),
                target_node: None,
                ..Default::default()
            },
            None,
        )
        .await
        .expect("Should not fail");

    // Both volume's target node should be different
    assert_ne!(
        pub_vol1.state().target.unwrap().node,
        pub_vol2.state().target.unwrap().node
    );

    // Cleanup
    let _ = volume_client
        .unpublish(
            &UnpublishVolume::new(&VolumeId::try_from(VOLUME_1).unwrap(), false, vec![]),
            None,
        )
        .await
        .expect("The volume should be unpublished");
    let _ = volume_client
        .unpublish(
            &UnpublishVolume::new(&VolumeId::try_from(VOLUME_2).unwrap(), false, vec![]),
            None,
        )
        .await
        .expect("The volume should be unpublished");
}

// Given: 2 Nodes, 2 Pools, 2 Volumes with 2 replicas each, 1 Volume published on some node.
// Scenario 1: The node2 is killed, when the second volume is to be published it should choose
// the same node for publish as there is no other node.
// Scenario 2: The node1 and node2 both killed, when the second volume is to be published it should
// fail with ResourceExhausted error.
async fn offline_node(cluster: &Cluster) {
    let volume_client = cluster.grpc_client().volume();

    // Publish volume1
    let pub_vol1 = volume_client
        .publish(
            &PublishVolume {
                uuid: VolumeId::try_from(VOLUME_1).unwrap(),
                target_node: None,
                ..Default::default()
            },
            None,
        )
        .await
        .expect("Should not fail");

    // determine in which node the volume1 was published
    let kill_node = if pub_vol1.state().target.unwrap().node == cluster.node(0) {
        cluster.node(1).to_string()
    } else {
        cluster.node(0).to_string()
    };

    // Note the replica of volume2 on the node which is about to go offline.
    let volume2_id: uuid::Uuid = VOLUME_2.parse().unwrap();
    let specs = cluster.rest_v00().specs_api().get_specs().await.unwrap();
    let replica_id = specs
        .replicas
        .iter()
        .find(|r| {
            r.owners.volume == Some(volume2_id)
                && specs
                    .pools
                    .iter()
                    .any(|p| p.id == r.pool && p.node == kill_node)
        })
        .expect("volume2 should have a replica on the node to be killed")
        .uuid;

    // kill the node where the volume was published
    cluster
        .composer()
        .stop(kill_node.as_str())
        .await
        .unwrap_or_else(|_| panic!("The {kill_node} container should stop"));
    cluster
        .wait_node_status(&NodeId::from(&kill_node), transport::NodeStatus::Offline)
        .await
        .unwrap();

    // Publish volume2
    let pub_vol2 = volume_client
        .publish(
            &PublishVolume {
                uuid: VolumeId::try_from(VOLUME_2).unwrap(),
                target_node: None,
                ..Default::default()
            },
            None,
        )
        .await
        .expect("Should not fail");

    // Both volume's target node should be same
    assert_eq!(
        pub_vol1.state().target.unwrap().node,
        pub_vol2.state().target.unwrap().node
    );

    // Scale down volume2 while one of its replica nodes is offline, it should not fail
    let scaled = volume_client
        .set_replica(
            &SetVolumeReplica {
                uuid: VolumeId::try_from(VOLUME_2).unwrap(),
                replicas: 1,
            },
            None,
        )
        .await
        .expect("Scale down should not fail because of the offline replica node");
    assert_eq!(scaled.spec().num_replicas, 1);

    // The replica on the offline node can't be destroyed right away, so it must be disowned from
    // the volume, allowing the reconciler to destroy it later.
    let specs = cluster.rest_v00().specs_api().get_specs().await.unwrap();
    let replica_spec = specs
        .replicas
        .into_iter()
        .find(|r| r.uuid == replica_id)
        .expect("the replica spec should still exist");
    assert!(
        replica_spec.owners.volume.is_none(),
        "replica should be disowned: {replica_spec:#?}"
    );

    // Bring back the node to unpublish the volume2
    cluster
        .composer()
        .start(kill_node.as_str())
        .await
        .unwrap_or_else(|_| panic!("The {kill_node} container should be starting"));
    cluster
        .wait_node_status(&NodeId::from(kill_node), transport::NodeStatus::Online)
        .await
        .unwrap();

    // Unpublish volume2
    let _ = volume_client
        .unpublish(
            &UnpublishVolume::new(&VolumeId::try_from(VOLUME_2).unwrap(), false, vec![]),
            None,
        )
        .await
        .expect("The volume should be unpublished");

    // Now stop both the nodes
    cluster
        .composer()
        .kill("io-engine-1")
        .await
        .expect("The io-engine-1 container should stop");
    cluster
        .composer()
        .kill("io-engine-2")
        .await
        .expect("The io-engine-2 container should stop");
    sleep(Duration::from_secs(2)).await;

    // Publish volume2
    match volume_client
        .publish(
            &PublishVolume {
                uuid: VolumeId::try_from(VOLUME_2).unwrap(),
                target_node: None,
                ..Default::default()
            },
            None,
        )
        .await
    {
        Ok(_) => {
            panic!("We should have failed to publish as there are no suitable nodes")
        }
        Err(err) => {
            assert_eq!(err.kind, ReplyErrorKind::ResourceExhausted)
        }
    }
}

#[tokio::test]
async fn health() {
    let cluster = ClusterBuilder::builder()
        .with_rest(true)
        .with_io_engines(3)
        .with_tmpfs_pool(100 * 1024 * 1024)
        .with_cache_period("150ms")
        .with_reconcile_period(Duration::from_secs(100), Duration::from_secs(100))
        .build()
        .await
        .unwrap();

    let volume_client = cluster.grpc_client().volume();
    let volume = volume_client
        .create(
            &CreateVolume {
                uuid: "1e3cf927-80c2-47a8-adf0-95c486bdd7b7".try_into().unwrap(),
                size: 5242880,
                replicas: 3,
                ..Default::default()
            },
            None,
        )
        .await
        .unwrap();

    let volume = volume_client
        .publish(
            &PublishVolume::new(
                volume.spec().uuid.clone(),
                Some(cluster.node(0)),
                // Publish shared over Nvmf. Under the `clean_state()` rule an
                // unshared nexus is considered clean (no possible in-flight I/O)
                // and its children are all trusted, which would make the initial
                // "one clean replica" assertion below unreachable.
                Some(VolumeShareProtocol::Nvmf),
                HashMap::new(),
                vec!["a".into()],
                VolumeAccessMode::SingleNodeWriter,
            ),
            None,
        )
        .await
        .unwrap();

    cluster.composer().kill(&cluster.node(2)).await.unwrap();

    wait_for_health(
        &volume.state(),
        &volume_client,
        Duration::from_secs(2),
        |h| {
            h.healthy_replicas == 2
                && !h.clean_shutdown
                && h.online_clean_replicas == 1
                && h.clean_replicas == 1
                && h.live_healthy_replicas == 2
                && h.online_healthy_replicas == 2
        },
    )
    .await
    .unwrap();

    let volume = volume_client
        .unpublish(
            &UnpublishVolume::new(&volume.spec().uuid, false, vec![]),
            None,
        )
        .await
        .unwrap();

    wait_for_health(
        &volume.state(),
        &volume_client,
        Duration::from_secs(2),
        |h| {
            h.healthy_replicas == 2
                && h.clean_shutdown
                && h.online_clean_replicas == 2
                && h.clean_replicas == 2
                && h.live_healthy_replicas == 0
                && h.online_healthy_replicas == 2
        },
    )
    .await
    .unwrap();

    cluster.composer().stop(&cluster.node(1)).await.unwrap();

    wait_for_health(
        &volume.state(),
        &volume_client,
        Duration::from_secs(2),
        |h| {
            h.healthy_replicas == 2
                && h.clean_shutdown
                && h.online_clean_replicas == 1
                && h.clean_replicas == 2
                && h.live_healthy_replicas == 0
                && h.online_healthy_replicas == 1
        },
    )
    .await
    .unwrap();

    cluster.composer().stop(&cluster.node(0)).await.unwrap();

    wait_for_health(
        &volume.state(),
        &volume_client,
        Duration::from_secs(2),
        |h| {
            h.healthy_replicas == 2
                && h.clean_shutdown
                && h.online_clean_replicas == 0
                && h.clean_replicas == 2
                && h.live_healthy_replicas == 0
                && h.online_healthy_replicas == 0
        },
    )
    .await
    .unwrap();

    cluster.composer().start(&cluster.node(1)).await.unwrap();
    cluster
        .wait_node_status(cluster.node(1), transport::NodeStatus::Online)
        .await
        .unwrap();
    cluster.wait_pool_online(cluster.pool(1, 0)).await.unwrap();

    let volume = volume_client
        .publish(
            &PublishVolume::new(
                volume.spec().uuid.clone(),
                Some(cluster.node(1)),
                // Match the earlier publish: shared over Nvmf keeps the health
                // assertions below on the "trust one child" branch. The
                // unshared/`clean_state() == true` path is exercised further
                // down in this same test.
                Some(VolumeShareProtocol::Nvmf),
                HashMap::new(),
                vec!["a".into()],
                VolumeAccessMode::SingleNodeWriter,
            ),
            None,
        )
        .await
        .unwrap();

    wait_for_health(
        &volume.state(),
        &volume_client,
        Duration::from_secs(2),
        |h| {
            h.healthy_replicas == 1
                && !h.clean_shutdown
                && h.online_clean_replicas == 1
                && h.clean_replicas == 1
                && h.live_healthy_replicas == 1
                && h.online_healthy_replicas == 1
        },
    )
    .await
    .unwrap();

    cluster.composer().start(&cluster.node(2)).await.unwrap();
    wait_for_health(
        &volume.state(),
        &volume_client,
        Duration::from_secs(3),
        |h| {
            h.healthy_replicas == 2
                && !h.clean_shutdown
                && h.online_clean_replicas == 1
                && h.clean_replicas == 1
                && h.live_healthy_replicas == 2
                && h.online_healthy_replicas == 2
        },
    )
    .await
    .unwrap();

    // a stop is a clean shutdown and should be so marked in the health info!
    cluster.composer().stop(&cluster.node(1)).await.unwrap();
    cluster
        .wait_node_status(cluster.node(1), transport::NodeStatus::Offline)
        .await
        .unwrap();

    wait_for_health(
        &volume.state(),
        &volume_client,
        Duration::from_secs(2),
        |h| {
            h.healthy_replicas == 2
                && h.clean_shutdown
                && h.online_clean_replicas == 1
                && h.clean_replicas == 2
                && h.live_healthy_replicas == 0
                && h.online_healthy_replicas == 1
        },
    )
    .await
    .unwrap();

    let volume = volume_client
        .unpublish(
            &UnpublishVolume::new(&volume.spec().uuid, true, vec![]),
            None,
        )
        .await
        .unwrap();

    // "Trust all when unshared" branch of `NexusInfo::clean_state()`: with no
    // share, no front-end I/O can be in flight, so all healthy replicas are
    // safe as rebuild sources even if `clean_shutdown` is false.
    // Bring the two stopped nodes back so we have a live target to publish on,
    // then republish the same volume without a share protocol.
    cluster.composer().start(&cluster.node(1)).await.unwrap();
    cluster
        .wait_node_status(cluster.node(1), transport::NodeStatus::Online)
        .await
        .unwrap();
    cluster.wait_pool_online(cluster.pool(1, 0)).await.unwrap();

    let volume = volume_client
        .publish(
            &PublishVolume::new(
                volume.spec().uuid.clone(),
                Some(cluster.node(1)),
                None,
                HashMap::new(),
                vec![],
                VolumeAccessMode::SingleNodeWriter,
            ),
            None,
        )
        .await
        .unwrap();
    cluster.composer().kill(&cluster.node(1)).await.unwrap();

    wait_for_health(
        &volume.state(),
        &volume_client,
        Duration::from_secs(2),
        |h| {
            h.healthy_replicas == 2
                && !h.clean_shutdown
                && h.all_healthy_replicas_clean
                && h.clean_replicas == h.healthy_replicas
                && h.online_clean_replicas == h.online_healthy_replicas
                && h.live_healthy_replicas == 0
                && h.online_healthy_replicas == 1
        },
    )
    .await
    .unwrap();
}

async fn wait_for_health<F: FnMut(&VolumeHealth) -> bool>(
    volume: &VolumeState,
    client: &dyn VolumeOperations,
    timeout: std::time::Duration,
    mut cb: F,
) -> Result<VolumeState, Option<VolumeHealth>> {
    let now = std::time::Instant::now();
    let mut health = None;
    while now.elapsed() < timeout {
        let volume = get_volume(volume, client).await;
        health = volume.state().health;
        if let Some(health) = &health {
            if cb(health) {
                return Ok(volume.state());
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Err(health)
}
