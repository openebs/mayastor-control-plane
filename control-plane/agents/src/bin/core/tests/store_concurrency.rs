use crate::{controller::registry::Registry, CliArgs};
use clap::{CommandFactory, FromArgMatches};
use deployer_cluster::{Cluster, ClusterBuilder};
use std::time::Duration;
use stor_port::{
    pstor::{
        etcd::Etcd, key_prefix_obj, ApiVersion, Error, StorableObject, StorableObjectType, Store,
        StoreObj,
    },
    types::v0::store::app_node::AppNodeSpec,
};
use tokio::{
    sync::Mutex,
    time::{sleep, timeout},
};

const ETCD_ENDPOINT: &str = "127.0.0.1:2379";
static TEST_CLUSTER: Mutex<()> = Mutex::const_new(());

async fn start_etcd(options: &[&str]) -> (Cluster, Registry, Etcd) {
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

    let argv = ["core", "--store", ETCD_ENDPOINT, "--no-volume-health"]
        .into_iter()
        .chain(options.iter().copied());
    // Exercise the CLI default even when MAX_CONCURRENT_STORE_OPS is set.
    let matches = CliArgs::command()
        .mut_arg("max_concurrent_store_ops", |arg| arg.env(None))
        .try_get_matches_from(argv)
        .unwrap();
    let args = CliArgs::from_arg_matches(&matches).unwrap();
    let registry = crate::new_registry(args, Default::default()).await.unwrap();
    (cluster, registry, observer)
}

fn app_node(id: &str) -> AppNodeSpec {
    AppNodeSpec::new(id.into(), ([127, 0, 0, 1], 50052).into(), None, None)
}

/// Observe commits through a separate client while the registry futures remain unpolled.
async fn wait_for_writes(observer: &mut Etcd, nodes: &[AppNodeSpec]) {
    timeout(Duration::from_secs(5), async {
        for expected in nodes {
            loop {
                match observer.get_obj::<AppNodeSpec>(&expected.key()).await {
                    Ok((actual, _)) if &actual == expected => break,
                    Ok(_) | Err(Error::MissingEntry { .. }) => {
                        sleep(Duration::from_millis(20)).await
                    }
                    Err(error) => panic!("failed to observe a store write: {error}"),
                }
            }
        }
    })
    .await
    .expect("all writes must reach etcd before their replies are polled");
}

#[tokio::test]
async fn default_serializes_store_operations() {
    check_store_limit(&[], 1).await;
}

#[tokio::test]
async fn configured_limit_allows_concurrent_store_operations() {
    check_store_limit(&["--max-concurrent-store-ops", "3"], 3).await;
}

async fn check_store_limit(options: &[&str], limit: usize) {
    let _serial = TEST_CLUSTER.lock().await;
    let (_cluster, registry, mut observer) = start_etcd(options).await;
    let nodes: Vec<_> = (0..limit)
        .map(|i| app_node(&format!("in-flight-{i}")))
        .collect();

    // Submit each RPC once, then leave its reply unpolled to hold the slot.
    let mut writes: Vec<_> = nodes
        .iter()
        .map(|n| Box::pin(registry.store_obj(n)))
        .collect();
    for write in &mut writes {
        assert!(futures::poll!(write).is_pending());
    }
    wait_for_writes(&mut observer, &nodes).await;

    let extra = app_node("queued");
    let queued = registry.store_obj(&extra);
    tokio::pin!(queued);
    assert!(timeout(Duration::from_millis(250), &mut queued)
        .await
        .is_err());
    assert!(matches!(
        observer.get_obj::<AppNodeSpec>(&extra.key()).await,
        Err(Error::MissingEntry { .. })
    ));

    drop(writes.pop());
    timeout(Duration::from_secs(5), queued)
        .await
        .expect("cancelling one write must admit the queued write")
        .unwrap();
}

#[tokio::test]
async fn prefix_delete_waits_for_in_flight_writes() {
    let _serial = TEST_CLUSTER.lock().await;
    // A free slot makes sure the limit alone cannot block the delete.
    let (_cluster, registry, mut observer) = start_etcd(&["--max-concurrent-store-ops", "3"]).await;
    let nodes = [app_node("a"), app_node("b")];
    let writes =
        async { tokio::try_join!(registry.store_obj(&nodes[0]), registry.store_obj(&nodes[1])) };
    tokio::pin!(writes);
    assert!(futures::poll!(&mut writes).is_pending());
    wait_for_writes(&mut observer, &nodes).await;

    let prefix = key_prefix_obj(StorableObjectType::AppNodeSpec, ApiVersion::V0);
    let delete = registry.delete_kv_prefix(&prefix);
    tokio::pin!(delete);
    assert!(timeout(Duration::from_millis(250), &mut delete)
        .await
        .is_err());
    writes.await.unwrap();
    delete.await.unwrap();
    for node in &nodes {
        assert!(matches!(
            observer.get_obj::<AppNodeSpec>(&node.key()).await,
            Err(Error::MissingEntry { .. })
        ));
    }
}
