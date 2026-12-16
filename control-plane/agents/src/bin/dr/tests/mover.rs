use deployer_cluster::ClusterBuilder;
use grpc::dr_mover::UploadRequest;
use grpc::operations::{
    dr_mover::{client::MoverClient, traits::MoverOperations},
    node::traits::NodeOperations,
};
use stor_port::{transport_api::ReplyErrorKind, types::v0::transport::Filter};
use utils::DEFAULT_DR_MOVER_PORT;

/// Every node's mover is where agent-dr looks for it: at the address core holds for the
/// node's io-engine, on the mover port, over the auto-TLS the cluster serves its gRPC with.
#[tokio::test]
async fn a_mover_is_beside_every_engine() {
    let cluster = ClusterBuilder::builder()
        .with_io_engines(2)
        .with_dr(true)
        .build()
        .await
        .unwrap();

    let nodes = cluster
        .grpc_client()
        .node()
        .get(Filter::None, false, None)
        .await
        .unwrap()
        .into_inner();
    assert_eq!(nodes.len(), 2);
    for node in nodes {
        let engine = node.state().expect("an online node").grpc_endpoint;
        let uri = format!("https://{}:{DEFAULT_DR_MOVER_PORT}", engine.ip())
            .parse()
            .unwrap();
        let mover = MoverClient::new(uri, None).unwrap();
        // The mover answers, and with its own verdict: it has no job it can run yet.
        let error = mover.upload(UploadRequest::default()).await.unwrap_err();
        assert_eq!(
            error.kind,
            ReplyErrorKind::Unimplemented,
            "{}: {error:?}",
            node.id()
        );
    }
}
