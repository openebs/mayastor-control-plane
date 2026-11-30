use crate::CliArgs;
use clap::Parser;
use deployer_cluster::ClusterBuilder;
use std::{sync::Arc, time::Duration};
use stor_port::{
    pstor::{etcd::Etcd, Error, ObjectKey, StorableObject, Store, StoreObj},
    types::v0::store::app_node::AppNodeSpec,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Mutex,
    time::{sleep, timeout},
};

#[tokio::test]
async fn distinct_keys_commit_before_either_write_is_acknowledged() {
    let _cluster = ClusterBuilder::builder()
        .with_agents(vec![])
        .with_io_engines(0)
        .with_rest(false)
        .with_jaeger(false)
        .build()
        .await
        .unwrap();
    let backend = "127.0.0.1:2379";
    let mut observer = Etcd::new(backend).await.unwrap();
    timeout(Duration::from_secs(10), async {
        while !observer.online().await {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("etcd must serve RPCs before opening the relay connection");
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = listener.local_addr().unwrap().to_string();
    let replies = Arc::new(Mutex::new(()));
    let gate = replies.clone();
    let relay = tokio::spawn(async move {
        let (mut client, _) = listener.accept().await.unwrap();
        let mut server = TcpStream::connect(backend).await.unwrap();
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
    let args = CliArgs::parse_from([
        "core",
        "--store",
        &endpoint,
        "--store-timeout",
        "30s",
        "--no-volume-health",
    ]);
    let registry = crate::new_registry(args, Default::default()).await.unwrap();
    let node =
        |id: &str| AppNodeSpec::new(id.into(), "127.0.0.1:50052".parse().unwrap(), None, None);
    let a = node("concurrent-a");
    let b = node("concurrent-b");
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
    let prefix = key.strip_suffix("concurrent-a").unwrap();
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
