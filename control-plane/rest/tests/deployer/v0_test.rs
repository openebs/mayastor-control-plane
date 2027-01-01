use stor_port::types::v0::{
    openapi::{apis, models},
    transport::WatchResourceId,
};

use rest_client::{versions::v0::RestJsonErrorKind, RestClient};

use deployer_cluster::{Cluster, ClusterBuilder};
use models::PublishVolumeBody;
use rest_client::versions::v0::models::ReplicaKind;
use std::{
    collections::HashMap,
    convert::{TryFrom, TryInto},
    str::FromStr,
    time::Duration,
};
use stor_port::types::v0::{
    openapi::{
        client::direct::ApiClient,
        clients::tower::{Error, ResponseError},
    },
    transport::{HostNqn, NexusId, NodeId, ReplicaId, VolumeId},
};
use tracing::info;

// Returns the path to the JWK file.
fn jwk_file() -> String {
    let jwk_file = std::env::current_dir()
        .unwrap()
        .join("authentication")
        .join("jwk");
    jwk_file.to_str().unwrap().into()
}

// Setup the infrastructure ready for the tests.
async fn test_setup(auth: &bool) -> Cluster {
    test_setup_(auth, false).await
}

// Setup the infrastructure ready for the tests.
async fn test_setup_(auth: &bool, http_restrict: bool) -> Cluster {
    let rest_jwk = match auth {
        true => Some(jwk_file()),
        false => None,
    };

    ClusterBuilder::builder()
        .with_rest_auth(true, rest_jwk)
        .with_http_restrict(http_restrict)
        .with_options(|o| o.with_jaeger(true))
        .with_agents(vec!["core", "jsongrpc"])
        .with_io_engines(2)
        .with_cache_period("1s")
        .with_reconcile_period(Duration::from_secs(1), Duration::from_secs(1))
        .build()
        .await
        .unwrap()
}

// The url of the cluster's https REST server.
fn https_url(cluster: &Cluster) -> String {
    format!("https://{}:8080", cluster.composer().container_ip("rest"))
}

// The address of the cluster's http REST server.
fn http_addr(cluster: &Cluster) -> String {
    format!("{}:8081", cluster.composer().container_ip("rest"))
}

// Return a bearer token to be sent with REST requests.
fn bearer_token() -> String {
    let token_file = std::env::current_dir()
        .expect("Failed to get current directory")
        .join("authentication")
        .join("token");
    std::fs::read_to_string(token_file).expect("Failed to get bearer token")
}

#[tokio::test]
async fn client() {
    // Run the client test both with and without authentication.
    for auth in &[false, true] {
        {
            let cluster = test_setup_(auth, true).await;
            client_test(&cluster, auth).await;
        }
        // Seems that with otlp we can't simply reinstall a new tracer if running on the same
        // thread. todo: handle this within Cluster build.
        // https://github.com/open-telemetry/opentelemetry-rust/issues/868
        let _ = tokio::time::timeout(
            Duration::from_secs(1),
            tokio::task::spawn_blocking(utils::tracing_telemetry::flush_traces),
        )
        .await
        .expect("Failed to wait for flush");
    }
}

async fn client_test(cluster: &Cluster, auth: &bool) {
    let test = cluster.composer();
    let client = RestClient::new(
        &https_url(cluster),
        true,
        match auth {
            true => Some(bearer_token()),
            false => None,
        },
    )
    .unwrap()
    .v00();

    let nodes = client.nodes_api().get_nodes(None).await.unwrap();
    info!("Nodes: {:#?}", nodes);
    assert_eq!(nodes.len(), 2);
    let io_engine1 = cluster.node(0);
    let io_engine2 = cluster.node(1);

    let listed_node = client.nodes_api().get_node(io_engine1.as_str()).await;
    let listed_node = listed_node.unwrap();
    let version = listed_node.spec.as_ref().unwrap().version.clone();
    let features = listed_node.spec.as_ref().unwrap().features.clone();
    // The io-engine is started with TLS enabled, so it must advertise the capability.
    assert_eq!(features.as_ref().and_then(|f| f.grpc_tls), Some(true));
    let transport_caps = listed_node.spec.as_ref().unwrap().transport_caps.clone();
    let nvmf_target = listed_node.spec.as_ref().unwrap().nvmf_target.clone();

    let pools = client
        .pools_api()
        .get_node_pools(&io_engine1)
        .await
        .unwrap();
    let mut node = models::Node {
        id: io_engine1.to_string(),
        spec: Some(models::NodeSpec {
            id: io_engine1.to_string(),
            grpc_endpoint: format!(
                "{}:10124",
                cluster.composer().container_ip(cluster.node(0).as_str())
            ),
            labels: None,
            cordondrainstate: None,
            node_nqn: Some(HostNqn::from_nodename(&io_engine1.to_string()).to_string()),
            version: version.clone(),
            shutdown: Some(false),
            features: features.clone(),
            transport_caps: transport_caps.clone(),
            nvmf_target: nvmf_target.clone(),
        }),
        state: Some(models::NodeState {
            id: io_engine1.to_string(),
            grpc_endpoint: format!(
                "{}:10124",
                cluster.composer().container_ip(cluster.node(0).as_str())
            ),
            status: models::NodeStatus::Online,
            node_nqn: Some(HostNqn::from_nodename(&io_engine1.to_string()).to_string()),
            version,
        }),
        status: Some(models::NodeStatus::Online),
        meta: Some(models::NodeMeta {
            tallies: models::NodeRscTallies {
                pool_count: pools.len() as u64,
                ..Default::default()
            },
        }),
    };
    assert_eq!(listed_node, node);

    let pool = client
        .pools_api()
        .put_node_pool(
            io_engine1.as_str(),
            "pooloop",
            models::CreatePoolBody::new(vec![
                "malloc:///malloc0?blk_size=512&size_mb=100&uuid=b940f4f2-d45d-4404-8167-3b0366f9e2b0",
            ]),
        )
        .await
        .unwrap();

    info!("Pools: {:#?}", pool);

    let error_info = pool.state.clone().unwrap().error_info;
    assert_eq!(
        pool,
        models::Pool::new_all(
            "pooloop",
            models::PoolSpec::new_all(vec!["malloc:///malloc0?blk_size=512&size_mb=100&uuid=b940f4f2-d45d-4404-8167-3b0366f9e2b0"], "pooloop", None, &io_engine1, models::SpecStatus::Created, None, None, 4194304, None),
            models::PoolState::new_all(100663296u64, vec!["malloc:///malloc0?blk_size=512&size_mb=100&uuid=b940f4f2-d45d-4404-8167-3b0366f9e2b0"], "pooloop", &io_engine1, models::PoolStatus::Online, 0u64, 0, false, 4194304u64, 104857600u64 , Some(137271181312), error_info, Some(0), Some(0)),
            pool.diag.clone(),
            pool.meta.clone(),
        )
    );

    assert_eq!(
        Some(&pool),
        client.pools_api().get_pools(None).await.unwrap().first()
    );

    let pool = client
        .pools_api()
        .put_node_pool(
            io_engine2.as_str(),
            "pooloop2",
            models::CreatePoolBody::new(vec![
                "malloc:///malloc0?blk_size=512&size_mb=100&uuid=b940f4f2-d45d-4404-8167-3b0366f9e2b1",
            ]),
        )
        .await
        .unwrap();

    info!("Pools: {:#?}", pool);

    pool_smart_test(&client, &io_engine1, &io_engine2).await;

    let _ = client.replicas_api().get_replicas().await.unwrap();
    let replica = client
        .replicas_api()
        .put_node_pool_replica(
            &pool.spec.as_ref().unwrap().node,
            &pool.id,
            &ReplicaId::try_from("e6e7d39d-e343-42f7-936a-1ab05f1839db").unwrap(),
            /* actual size will be a multiple of 4MB so just
             * create it like so */
            models::CreateReplicaBody::new_all(
                models::ReplicaShareProtocol::Nvmf,
                None::<Vec<String>>,
                12582912u64,
                false,
                false,
            ),
        )
        .await
        .unwrap();
    info!("Replica: {:#?}", replica);

    let uri = replica.uri.clone();
    assert_eq!(
        replica,
        models::Replica {
            node: pool.spec.clone().unwrap().node,
            pool: pool.id.clone(),
            uuid: FromStr::from_str("e6e7d39d-e343-42f7-936a-1ab05f1839db").unwrap(),
            thin: false,
            size: 12582912,
            space: replica.space.clone(),
            share: models::Protocol::Nvmf,
            uri,
            state: models::ReplicaState::Online,
            pool_uuid: replica.pool_uuid,
            allowed_hosts: None,
            kind: ReplicaKind::Regular,
            encrypted: Some(false),
        }
    );
    assert_eq!(
        Some(&replica),
        client.replicas_api().get_replicas().await.unwrap().first()
    );
    client
        .replicas_api()
        .del_node_pool_replica(&replica.node, &replica.pool, &replica.uuid)
        .await
        .unwrap();

    let replicas = client.replicas_api().get_replicas().await.unwrap();
    assert!(replicas.is_empty());

    let nexuses = client.nexuses_api().get_nexuses().await.unwrap();
    assert_eq!(nexuses.len(), 0);
    let nexus = client
        .nexuses_api()
        .put_node_nexus(
            io_engine1.as_str(),
            &NexusId::try_from("e6e7d39d-e343-42f7-936a-1ab05f1839db").unwrap(),
            models::CreateNexusBody::new(
                vec!["malloc:///malloc1?blk_size=512&size_mb=100&uuid=b940f4f2-d45d-4404-8167-3b0366f9e2b0"],
                12582912u64
            ),
        )
        .await
        .unwrap();
    info!("Nexus: {:#?}", nexus);

    assert_eq!(
        nexus,
        models::Nexus {
            node: io_engine1.to_string(),
            uuid: NexusId::try_from("e6e7d39d-e343-42f7-936a-1ab05f1839db").unwrap().into(),
            size: 12582912,
            state: models::NexusState::Online,
            children: vec![models::Child {
                uri: "malloc:///malloc1?blk_size=512&size_mb=100&uuid=b940f4f2-d45d-4404-8167-3b0366f9e2b0".into(),
                state: models::ChildState::Online,
                rebuild_progress: None,
                state_reason: None
            }],
            device_uri: "".to_string(),
            rebuilds: 0,
            protocol: models::Protocol::None,
            label_version: nexus.label_version,
        }
    );

    let child = client
        .children_api()
        .put_node_nexus_child(
            &nexus.node,
            &nexus.uuid,
            "malloc:///malloc2?blk_size=512&size_mb=100&uuid=b940f4f2-d45d-4404-8167-3b0366f9e2b1",
        )
        .await
        .unwrap();

    let children = client
        .children_api()
        .get_nexus_children(&nexus.uuid)
        .await
        .unwrap();
    let child_updated = children.iter().find(|c| c.uri == child.uri);

    // It's possible that the rebuild progress will change between putting a child and getting the
    // list of children so don't bother comparing the states
    assert!(child.rebuild_progress.is_some());
    assert!(child_updated.is_some());
    assert!(
        child_updated.unwrap().rebuild_progress.is_some()
            || child_updated.unwrap().state == models::ChildState::Online
    );

    client
        .nexuses_api()
        .del_node_nexus(&nexus.node, &nexus.uuid)
        .await
        .unwrap();
    let nexuses = client.nexuses_api().get_nexuses().await.unwrap();
    assert!(nexuses.is_empty());
    let volume_uuid: VolumeId = "058a95e5-cee6-4e81-b682-fe864ca99b9c".try_into().unwrap();

    let volume = client
        .volumes_api()
        .put_volume(
            &volume_uuid,
            models::CreateVolumeBody::new(
                models::VolumePolicy::default(),
                1,
                12582912u64,
                false,
                false,
            ),
        )
        .await
        .unwrap();

    tracing::info!("Volume: {:#?}", volume);
    assert_eq!(
        volume,
        client.volumes_api().get_volume(&volume_uuid).await.unwrap()
    );

    let volume = client
        .volumes_api()
        .put_volume_target(
            &volume.state.uuid,
            PublishVolumeBody::new_all(
                HashMap::new(),
                None,
                io_engine1.to_string(),
                models::VolumeShareProtocol::Nvmf,
                None,
                cluster.csi_node(0),
                None,
            ),
        )
        .await
        .unwrap();
    let volume_state = volume.state;
    let nexus = volume_state.target.unwrap();
    tracing::info!("Published on '{}'", nexus.node);

    let volume = client
        .volumes_api()
        .put_volume_replica_count(&volume_state.uuid, 2)
        .await
        .expect("We have 2 nodes with a pool each");
    tracing::info!("Volume: {:#?}", volume);
    let volume_state = volume.state;
    let nexus = volume_state.target.unwrap();
    assert_eq!(nexus.children.len(), 2);

    let volume = client
        .volumes_api()
        .put_volume_replica_count(&volume_state.uuid, 1)
        .await
        .expect("Should be able to reduce back to 1");
    tracing::info!("Volume: {:#?}", volume);
    let volume_state = volume.state;
    let nexus = volume_state.target.unwrap();
    assert_eq!(nexus.children.len(), 1);

    let volume = client
        .volumes_api()
        .del_volume_target(&volume_state.uuid, None, Some(cluster.csi_node(0).as_str()))
        .await
        .unwrap();
    tracing::info!("Volume: {:#?}", volume);
    let volume_state = volume.state;
    assert!(volume_state.target.is_none());

    let volume_uuid = volume_state.uuid;

    let _watch_volume = WatchResourceId::Volume(volume_uuid.into());
    let callback = url::Url::parse("http://lala/test").unwrap();

    let watches = client
        .watches_api()
        .get_watch_volume(&volume_uuid)
        .await
        .unwrap();
    assert!(watches.is_empty());

    client
        .watches_api()
        .put_watch_volume(&volume_uuid, callback.as_ref())
        .await
        .expect_err("volume does not exist in the store");

    client
        .watches_api()
        .del_watch_volume(&volume_uuid, callback.as_ref())
        .await
        .expect_err("Does not exist");

    let watches = client
        .watches_api()
        .get_watch_volume(&volume_uuid)
        .await
        .unwrap();
    assert!(watches.is_empty());

    client.volumes_api().del_volume(&volume_uuid).await.unwrap();

    let volumes = client
        .volumes_api()
        .get_volumes(0, None, None)
        .await
        .unwrap();
    assert!(volumes.entries.is_empty());

    client
        .pools_api()
        .del_node_pool(&pool.spec.as_ref().unwrap().node, &pool.id, None)
        .await
        .unwrap();
    let pools = client
        .pools_api()
        .get_node_pools(&pool.spec.as_ref().unwrap().node)
        .await
        .unwrap();
    assert!(pools.is_empty());

    client
        .json_grpc_api()
        .put_node_jsongrpc(
            io_engine1.as_str(),
            "rpc_get_methods",
            serde_json::json!({}),
        )
        .await
        .expect("Failed to call JSON gRPC method");

    client
        .block_devices_api()
        .get_node_block_devices(io_engine1.as_str(), Some(false))
        .await
        .expect("Failed to get block devices");

    test.stop("io-engine-1").await.unwrap();
    wait_until_node_not_online(&client, &io_engine1, Duration::from_secs(1)).await;
    node.state.as_mut().unwrap().status = models::NodeStatus::Offline;
    node.status = Some(models::NodeStatus::Offline);
    if let Some(ref mut spec) = node.spec {
        spec.shutdown = Some(true);
    }

    let pools = client
        .pools_api()
        .get_node_pools(&io_engine1)
        .await
        .unwrap();
    node.meta = Some(models::NodeMeta {
        tallies: models::NodeRscTallies {
            pool_count: pools.len() as u64,
            ..Default::default()
        },
    });
    assert_eq!(
        client
            .nodes_api()
            .get_node(io_engine1.as_str())
            .await
            .unwrap(),
        node
    );

    let http_client = RestClient::new(
        &format!("http://{}", http_addr(cluster)),
        true,
        match auth {
            true => Some(bearer_token()),
            false => None,
        },
    )
    .unwrap()
    .v00();

    // HTTP is restricted to the liveness/ready probes
    let nodes = http_client.nodes_api().get_nodes(None).await.unwrap_err();
    assert!(nodes.status() == Some(apis::StatusCode::MISDIRECTED_REQUEST));

    // The liveness probe is served over plain HTTP.
    let live_status = http_probe_status(&http_addr(cluster), "/live").await;
    assert!(
        live_status.starts_with("HTTP/1.1 200"),
        "unexpected liveness probe status line: {}",
        live_status
    );
}

/// Exercises the pool SMART routes: node, node+pool and pool filters, plus missing resources.
/// The test pools are malloc backed so SMART cannot be read; this checks routing, filtering
/// and the unsupported/error response shape.
async fn pool_smart_test(client: &ApiClient, node1: &NodeId, node2: &NodeId) {
    let is_not_found = |error: Error<models::RestJsonError>| {
        matches!(
            error,
            Error::Response(ResponseError::Expected(r)) if r.status() == apis::StatusCode::NOT_FOUND
        )
    };
    let assert_unsupported = |smart: &models::PoolSmart, pool: &models::Pool| {
        assert_eq!(smart.name, pool.id);
        assert_eq!(smart.node, pool.spec.as_ref().unwrap().node);
        assert!(smart.pool_uuid.is_some());
        let disks = &pool.spec.as_ref().unwrap().disks;
        assert_eq!(smart.disks.len(), disks.len());
        for (disk, uri) in smart.disks.iter().zip(disks) {
            assert_eq!(&disk.disk_uri, uri);
            assert!(!disk.supported);
            assert!(disk.smart.is_none());
            assert!(disk.error.is_some());
        }
    };

    let pools = client.pools_api().get_pools(None).await.unwrap();
    let pool1 = pools.iter().find(|p| p.id == "pooloop").unwrap();
    let pool2 = pools.iter().find(|p| p.id == "pooloop2").unwrap();

    // Node filter: only the pools of the requested node are returned.
    let node_pools = client
        .pools_api()
        .get_node_pools_smart(node1.as_str())
        .await
        .unwrap();
    assert_eq!(node_pools.len(), 1);
    assert_unsupported(&node_pools[0], pool1);
    let node_pools = client
        .pools_api()
        .get_node_pools_smart(node2.as_str())
        .await
        .unwrap();
    assert_eq!(node_pools.len(), 1);
    assert_unsupported(&node_pools[0], pool2);

    // NodePool filter.
    let smart = client
        .pools_api()
        .get_node_pool_smart(node1.as_str(), &pool1.id)
        .await
        .unwrap();
    assert_unsupported(&smart, pool1);

    // Pool filter.
    let smart = client.pools_api().get_pool_smart(&pool2.id).await.unwrap();
    assert_unsupported(&smart, pool2);

    // Missing resources.
    let error = client
        .pools_api()
        .get_pool_smart("missing-pool")
        .await
        .expect_err("pool does not exist");
    assert!(is_not_found(error));
    let error = client
        .pools_api()
        .get_node_pool_smart(node1.as_str(), "missing-pool")
        .await
        .expect_err("pool does not exist");
    assert!(is_not_found(error));
    // The pool exists, but on another node.
    let error = client
        .pools_api()
        .get_node_pool_smart(node2.as_str(), &pool1.id)
        .await
        .expect_err("pool is not on this node");
    assert!(is_not_found(error));
    let error = client
        .pools_api()
        .get_node_pools_smart("missing-node")
        .await
        .expect_err("node does not exist");
    assert!(is_not_found(error));
}

/// Issue a raw HTTP/1.1 GET request and return the response status line.
async fn http_probe_status(addr: &str, path: &str) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let mut stream = tokio::net::TcpStream::connect(addr)
        .await
        .expect("Failed to connect to the HTTP probes port");
    let request = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    stream
        .write_all(request.as_bytes())
        .await
        .expect("Failed to send the HTTP probe request");

    let mut response = Vec::new();
    stream
        .read_to_end(&mut response)
        .await
        .expect("Failed to read the HTTP probe response");
    let response = String::from_utf8_lossy(&response);
    response.lines().next().unwrap_or_default().to_string()
}

async fn wait_until_node_not_online(client: &ApiClient, node: &NodeId, timeout: Duration) {
    let start = std::time::Instant::now();
    loop {
        let node = client.nodes_api().get_node(node.as_str()).await.unwrap();

        match node.state {
            Some(state) if state.status == models::NodeStatus::Online => {
                if std::time::Instant::now() > (start + timeout) {
                    let message = format!(
                        "Timeout waiting for the node not to have state: '{:#?}'. Actual: '{:#?}'",
                        models::NodeStatus::Online,
                        state.status
                    );
                    tracing::error!(%message);
                    panic!("{}", message);
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            _ => break,
        };
    }
}

#[tokio::test]
async fn client_invalid_token() {
    let cluster = test_setup(&true).await;

    // Use an invalid token to make requests.
    let mut token = bearer_token();
    token.push_str("invalid");

    let client = RestClient::new(&https_url(&cluster), true, Some(token))
        .unwrap()
        .v00();

    let error = client
        .nodes_api()
        .get_nodes(None)
        .await
        .expect_err("Request should fail with invalid token");

    let unauthorized = match error {
        Error::Response(ResponseError::Expected(r)) => r.status() == apis::StatusCode::UNAUTHORIZED,
        _ => false,
    };
    assert!(unauthorized);
}

#[tokio::test]
async fn unpublish_from_nonfrontend_node() {
    let cluster = test_setup(&true).await;
    let client = RestClient::new(&https_url(&cluster), true, Some(bearer_token()))
        .unwrap()
        .v00();

    let nodes = client.nodes_api().get_nodes(None).await.unwrap();
    assert_eq!(nodes.len(), 2);
    let io_engine1 = cluster.node(0);
    let _ = client.pools_api().get_pools(None).await.unwrap();
    let pool = client
        .pools_api()
        .put_node_pool(
            io_engine1.as_str(),
            "pooloop",
            models::CreatePoolBody::new(vec![
                "malloc:///malloc0?blk_size=512&size_mb=100&uuid=b940f4f2-d45d-4404-8167-3b0366f9e2b0",
            ]),
        )
        .await
        .unwrap();
    // pool created
    assert_eq!(
        Some(&pool),
        client.pools_api().get_pools(None).await.unwrap().first()
    );

    let volume_uuid: VolumeId = "058a95e5-cee6-4e81-b682-fe864ca99b9c".try_into().unwrap();
    let volume = client
        .volumes_api()
        .put_volume(
            &volume_uuid,
            models::CreateVolumeBody::new(
                models::VolumePolicy::default(),
                1,
                12582912u64,
                false,
                false,
            ),
        )
        .await
        .unwrap();

    tracing::info!("Volume: {:#?}", volume);

    assert_eq!(
        volume,
        client.volumes_api().get_volume(&volume_uuid).await.unwrap()
    );

    let volume = client
        .volumes_api()
        .put_volume_target(
            &volume.state.uuid,
            PublishVolumeBody::new_all(
                HashMap::new(),
                None,
                io_engine1.to_string(),
                models::VolumeShareProtocol::Nvmf,
                None,
                cluster.csi_node(0),
                None,
            ),
        )
        .await
        .unwrap();
    let volume_state = volume.state;
    let nexus = volume_state.target.unwrap();
    tracing::info!("Published on '{}'", nexus.node);

    let volume = client
        .volumes_api()
        .del_volume_target(&volume.spec.uuid, None, Some(cluster.csi_node(1).as_str()))
        .await
        .expect_err("delete target should fail");

    let unpub_err = volume.error_body().unwrap();
    tracing::info!("{:?}", unpub_err);
    assert!(unpub_err.kind == RestJsonErrorKind::PermissionDenied);
    assert!(unpub_err
        .message
        .contains("SvcError :: FrontendNodeNotAllowed"));

    let vol = client.volumes_api().get_volume(&volume_uuid).await.unwrap();
    assert!(!vol.state.target.unwrap().device_uri.is_empty());
}
