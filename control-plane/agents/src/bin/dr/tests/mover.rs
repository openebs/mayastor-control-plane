use deployer_cluster::{Cluster, ClusterBuilder};
use futures::StreamExt;
use grpc::{
    dr_mover::{JobState, Relationship, UploadRequest},
    operations::dr_mover::{
        client::MoverClient,
        registry::MoverRegistryClient,
        traits::{MoverOperations, MoverRegistryOperations},
    },
};
use std::net::SocketAddr;
use stor_port::transport_api::ReplyErrorKind;
use utils::DEFAULT_DR_MOVER_PORT;

/// Every node has a mover at an address of its own, registered with agent-dr, over the auto-TLS
/// the cluster serves its gRPC with. It outlives a restart of the io-engine beside it, and
/// deregisters when it stops.
#[tokio::test]
async fn a_mover_is_beside_every_engine() {
    let cluster = ClusterBuilder::builder()
        .with_io_engines(2)
        .with_dr(true)
        .build()
        .await
        .unwrap();
    let registry = registry(&cluster).await;

    for (node, mover) in [("io-engine-1", "dr-mover-1"), ("io-engine-2", "dr-mover-2")] {
        let registered = registry.get(&node.into(), None).await.unwrap();
        assert_eq!(registered.endpoint, endpoint(&cluster, mover), "{node}");
        assert_answers(&cluster, mover).await;
    }

    cluster.restart_node_wait(0).await.unwrap();
    assert_answers(&cluster, "dr-mover-1").await;

    cluster.composer().stop("dr-mover-2").await.unwrap();
    let error = registry.get(&"io-engine-2".into(), None).await.unwrap_err();
    assert_eq!(error.kind, ReplyErrorKind::Unavailable, "{error:?}");
}

/// agent-dr's registry of movers.
async fn registry(cluster: &Cluster) -> MoverRegistryClient {
    let ip = cluster.composer().container_ip("agent-dr");
    let uri = format!("https://{ip}:11700").parse().unwrap();
    MoverRegistryClient::new(uri, None).await
}

/// Where the mover `name` serves its jobs.
fn endpoint(cluster: &Cluster, name: &str) -> SocketAddr {
    let ip = cluster.composer().container_ip(name).parse().unwrap();
    SocketAddr::new(ip, DEFAULT_DR_MOVER_PORT)
}

/// The mover `name` takes a job and follows it to its end, with its own verdict: it has no
/// job it can run yet.
async fn assert_answers(cluster: &Cluster, name: &str) {
    let uri = format!("https://{}", endpoint(cluster, name))
        .parse()
        .unwrap();
    let mover = MoverClient::new(uri, None).unwrap();
    let upload = UploadRequest {
        relationship: Some(Relationship {
            prefix: None,
            dr: "dr-1".to_string(),
        }),
        seq: 1,
        snapshot: "snapshot".to_string(),
        ..Default::default()
    };
    let job = mover.start_upload(upload).await.unwrap();
    let watch = mover.watch_job(job.id.unwrap()).await.unwrap();
    let ended = watch.collect::<Vec<_>>().await.pop().unwrap().unwrap();
    assert_eq!(ended.state(), JobState::Failed, "{name}: {ended:?}");
    let error = ended.error.unwrap();
    assert_eq!(
        ReplyErrorKind::from(error.kind()),
        ReplyErrorKind::Unimplemented,
        "{name}: {error:?}"
    );
}
