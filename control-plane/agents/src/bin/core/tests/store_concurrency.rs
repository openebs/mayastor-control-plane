use crate::{controller::registry::Registry, CliArgs};
use agents::errors::SvcError;
use clap::Parser;
use deployer_cluster::{Cluster, ClusterBuilder};
use std::{future::Future, sync::Arc, time::Duration};
use stor_port::{
    pstor::{
        etcd::Etcd, key_prefix_obj, ApiVersion, Error, ObjectKey, StorableObject,
        StorableObjectType, Store, StoreObj,
    },
    types::v0::store::app_node::AppNodeSpec,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Mutex,
    time::{sleep, timeout},
};

const ETCD_ENDPOINT: &str = "127.0.0.1:2379";
static TEST_CLUSTER: Mutex<()> = Mutex::const_new(());

async fn start_etcd() -> (Cluster, Etcd) {
    let cluster = ClusterBuilder::builder()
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
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("etcd must serve RPCs before starting the test");
    (cluster, observer)
}

async fn registry(endpoint: &str) -> Registry {
    let args = CliArgs::parse_from([
        "core",
        "--store",
        endpoint,
        "--store-timeout",
        "30s",
        "--no-volume-health",
    ]);
    crate::new_registry(args, Default::default()).await.unwrap()
}

fn app_node(id: &str, port: u16) -> AppNodeSpec {
    AppNodeSpec::new(id.into(), ([127, 0, 0, 1], port).into(), None, None)
}

fn app_node_prefix() -> String {
    key_prefix_obj(StorableObjectType::AppNodeSpec, ApiVersion::V0)
}

#[tokio::test]
async fn distinct_keys_commit_before_either_write_is_acknowledged() {
    let _serial = TEST_CLUSTER.lock().await;
    let (_cluster, mut observer) = start_etcd().await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = listener.local_addr().unwrap().to_string();
    let replies = Arc::new(Mutex::new(()));
    let gate = replies.clone();
    let relay = tokio::spawn(async move {
        let (mut client, _) = listener.accept().await.unwrap();
        let mut server = TcpStream::connect(ETCD_ENDPOINT).await.unwrap();
        let (mut requests, mut to_core) = client.split();
        let (mut responses, mut to_etcd) = server.split();
        tokio::select! {
            result = tokio::io::copy(&mut requests, &mut to_etcd) => { result.unwrap(); }
            _ = async {
                let mut buf = [0; 8192];
                loop {
                    let n = responses.read(&mut buf).await.unwrap();
                    if n == 0 {
                        break;
                    }
                    let _open = gate.lock().await;
                    to_core.write_all(&buf[..n]).await.unwrap();
                }
            } => {}
        }
    });
    let registry = registry(&endpoint).await;
    let a = app_node("concurrent-a", 50052);
    let b = app_node("concurrent-b", 50052);
    let held = replies.lock().await;
    let writes = async { tokio::try_join!(registry.store_obj(&a), registry.store_obj(&b)) };
    tokio::pin!(writes);

    // The observer bypasses the relay. With the old registry mutex, only one key can appear.
    let observe = async {
        for expected in [&a, &b] {
            loop {
                match observer.get_obj::<AppNodeSpec>(&expected.key()).await {
                    Ok((actual, _)) => {
                        assert_eq!(&actual, expected);
                        break;
                    }
                    Err(Error::MissingEntry { .. }) => sleep(Duration::from_millis(20)).await,
                    Err(error) => panic!("failed to observe a store write: {error}"),
                }
            }
        }
    };
    tokio::select! {
        result = &mut writes => panic!("writes returned while etcd replies were held: {result:?}"),
        result = timeout(Duration::from_secs(5), observe) => {
            result.expect("both keys must reach etcd before either reply is released");
        }
    }
    // Both puts are still in flight. Cancelling a conflicting delete while it waits must
    // leave the keys intact, including when a single prefix covers both of them.
    let key = a.key().key();
    let prefix = app_node_prefix();
    let deletes =
        async { tokio::try_join!(registry.delete_kv(&key), registry.delete_kv_prefix(&prefix)) };
    timeout(Duration::from_secs(1), deletes)
        .await
        .expect_err("conflicting deletes must wait for the point writes");
    drop(held);
    writes.await.unwrap();
    for expected in [&a, &b] {
        assert_eq!(
            observer
                .get_obj::<AppNodeSpec>(&expected.key())
                .await
                .unwrap()
                .0,
            *expected
        );
    }
    relay.abort();
}

/// Queue all three operations, then give the last waiter the first opportunity to run.
async fn run_queued(
    registry: &Registry,
    first: impl Future<Output = Result<(), SvcError>>,
    second: impl Future<Output = Result<(), SvcError>>,
    third: impl Future<Output = Result<(), SvcError>>,
) {
    let held = registry.store().lock().await;
    tokio::pin!(first, second, third);
    assert!(futures::poll!(&mut first).is_pending());
    assert!(futures::poll!(&mut second).is_pending());
    assert!(futures::poll!(&mut third).is_pending());
    drop(held);
    first.await.unwrap();
    assert!(futures::poll!(&mut third).is_pending());
    tokio::try_join!(second, third).unwrap();
}

#[tokio::test]
async fn queued_writes_to_one_key_keep_arrival_order_after_prefix_delete() {
    let _serial = TEST_CLUSTER.lock().await;
    let (_cluster, mut observer) = start_etcd().await;
    let registry = registry(ETCD_ENDPOINT).await;
    let first = app_node("queued-node", 50052);
    let last = app_node("queued-node", 50053);
    let prefix = app_node_prefix();
    run_queued(
        &registry,
        registry.delete_kv_prefix(&prefix),
        registry.store_obj(&first),
        registry.store_obj(&last),
    )
    .await;
    let (stored, _) = observer.get_obj::<AppNodeSpec>(&last.key()).await.unwrap();
    assert_eq!(stored, last);
}

#[tokio::test]
async fn queued_prefix_delete_follows_both_writes_to_one_key() {
    let _serial = TEST_CLUSTER.lock().await;
    let (_cluster, mut observer) = start_etcd().await;
    let registry = registry(ETCD_ENDPOINT).await;
    let node = app_node("queued-node", 50052);
    let prefix = app_node_prefix();
    run_queued(
        &registry,
        registry.store_obj(&node),
        registry.store_obj(&node),
        registry.delete_kv_prefix(&prefix),
    )
    .await;
    assert!(matches!(
        observer.get_obj::<AppNodeSpec>(&node.key()).await,
        Err(Error::MissingEntry { .. })
    ));
}
