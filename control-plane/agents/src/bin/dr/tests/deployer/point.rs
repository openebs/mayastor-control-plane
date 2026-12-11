use deployer_cluster::{Cluster, ClusterBuilder};
use dr_store::{
    ChunkRef, DrPit, DrPitFull, HashAlgorithm, Layout, ListForm, PitId, Points, Prefix, Role, Side,
    Sides,
};
use grpc::operations::dr::{client::DrClient, traits::DrOperations};
use std::time::Duration;
use stor_port::{
    transport_api::ReplyErrorKind,
    types::v0::{
        openapi::models,
        transport::{DrPolicy, DrRole, EnableDrVolume, GetDrPoint, ListDrPoints, VolumeId},
    },
};

/// The volume this cluster is the source of.
const SOURCE: &str = "8c1f2a3b-5d4e-4f60-9a7b-1c2d3e4f5a6b";
/// The volume this cluster is the destination of.
const DESTINATION: &str = "1a2b3c4d-5e6f-4a7b-8c9d-0e1f2a3b4c5d";
/// The peer's uid, for the side the test writes as the peer would.
const PEER_UID: &str = "0f9e8d7c-6b5a-4f3e-9d2c-1b0a9f8e7d6c";

async fn dr_client(cluster: &Cluster) -> DrClient {
    let ip = cluster.composer().container_ip("agent-dr");
    let uri = format!("https://{ip}:11700")
        .parse()
        .expect("a well-formed uri");
    DrClient::new(uri, None).await
}

fn id(uuid: &str) -> VolumeId {
    VolumeId::try_from(uuid).expect("a uuid")
}

fn enable(volume: &str, role: DrRole) -> EnableDrVolume {
    EnableDrVolume {
        volume: id(volume),
        pair: "dr-west".into(),
        role,
        policy: DrPolicy {
            auto_resync: false,
            schedule: Duration::from_secs(15 * 60),
            ttl: Duration::from_secs(24 * 60 * 60),
            max_lag: None,
        },
    }
}

async fn create_volume(cluster: &Cluster, uuid: &str) {
    cluster
        .rest_v00()
        .volumes_api()
        .put_volume(
            &uuid.parse().unwrap(),
            models::CreateVolumeBody::new(
                models::VolumePolicy::new(true),
                1,
                10 * 1024 * 1024u64,
                true,
                false,
            ),
        )
        .await
        .expect("a volume");
}

/// Commit point `seq` under `side`, as the source's cycle will: a point with one changed
/// chunk, and the side's head moved to it.
async fn commit(bucket: &dr_store::Store, layout: &Layout, side: &Side, dr: &str, seq: u64) {
    let mut point = DrPit::new(
        PitId {
            writer: side.cluster.clone(),
            seq,
        },
        dr.parse().unwrap(),
        0,
        10 << 20,
        1 << 20,
        "a1b2c3d4-0000-4000-8000-000000000002".parse().unwrap(),
        "a1b2c3d4-0000-4000-8000-000000000003".parse().unwrap(),
    );
    point.allocated = 1 << 20;
    point.changed = vec![ChunkRef {
        offset: seq << 20,
        checksum: dr_store::Checksum::from([seq as u8; 32]),
    }];
    let hash = HashAlgorithm::Blake3;
    let full = DrPitFull::default();
    bucket
        .put_point(layout, side, &point, &full, hash, ListForm::Packed)
        .await
        .unwrap();
    let mut state = bucket.state(layout, side).await.unwrap().unwrap();
    state.head = Some(seq);
    bucket.put_state(layout, side, &state).await.unwrap();
}

/// The points a volume replicates: the source's, on either end, committed ones only.
#[tokio::test]
async fn dr_points() {
    let cluster = ClusterBuilder::builder()
        .with_io_engines(1)
        .with_pool(0, "malloc:///p1?size_mb=100")
        .with_dr(true)
        .build()
        .await
        .unwrap();
    let dr = dr_client(&cluster).await;
    let pair = dr
        .create_pair(&cluster.dr_pair("dr-west", "east", "west"), None)
        .await
        .unwrap();
    create_volume(&cluster, SOURCE).await;
    create_volume(&cluster, DESTINATION).await;
    let bucket = super::bucket(&cluster);

    // On the source the points are this side's, and there are none until it commits.
    dr.enable_volume(&enable(SOURCE, DrRole::Source), None)
        .await
        .unwrap();
    let list = ListDrPoints { volume: id(SOURCE) };
    let points = dr.points(&list, None).await.unwrap();
    assert!(points.entries.is_empty(), "{points:?}");

    let layout = Prefix::new("").relationship(SOURCE);
    let east = Side::new("east", pair.cluster_uid.as_str());
    commit(&bucket, &layout, &east, SOURCE, 1).await;
    commit(&bucket, &layout, &east, SOURCE, 2).await;
    // A cycle in progress has written under its sequence, its point included, and has not
    // moved its head: not committed yet.
    bucket
        .put_point(
            &layout,
            &east,
            &DrPit::new(
                PitId {
                    writer: "east".into(),
                    seq: 3,
                },
                SOURCE.parse().unwrap(),
                0,
                10 << 20,
                1 << 20,
                SOURCE.parse().unwrap(),
                SOURCE.parse().unwrap(),
            ),
            &DrPitFull::default(),
            HashAlgorithm::Blake3,
            ListForm::Packed,
        )
        .await
        .unwrap();

    // Listed up to the head, oldest first.
    let points = dr.points(&list, None).await.unwrap();
    let listed: Vec<_> = points
        .entries
        .iter()
        .map(|id| (id.writer.as_str(), id.seq))
        .collect();
    assert_eq!(listed, vec![("east", 1), ("east", 2)]);

    // A point's header, with its chunk list as a count.
    let point = dr
        .point(
            &GetDrPoint {
                volume: id(SOURCE),
                seq: 2,
            },
            None,
        )
        .await
        .unwrap();
    assert_eq!((point.id.writer.as_str(), point.id.seq), ("east", 2));
    assert_eq!(point.volume_size, 10 << 20);
    assert_eq!(point.chunk_size, 1 << 20);
    assert_eq!((point.changed, point.carried), (1, 0));
    // One that is not there is not found, rather than an empty point - and neither is the
    // one past the head, so a read never answers for a point the list does not name.
    for seq in [9, 3] {
        let error = dr
            .point(
                &GetDrPoint {
                    volume: id(SOURCE),
                    seq,
                },
                None,
            )
            .await
            .unwrap_err();
        assert_eq!(error.kind, ReplyErrorKind::NotFound, "{seq}");
    }

    // Rest answers the same.
    let rest = cluster.rest_v00();
    let api = rest.disaster_recovery_api();
    let rested = api.get_dr_points(&SOURCE.parse().unwrap()).await.unwrap();
    assert_eq!(
        rested,
        vec![
            models::DrPitId::new_all("east", 1u64),
            models::DrPitId::new_all("east", 2u64)
        ]
    );
    let rested = api.get_dr_point(&SOURCE.parse().unwrap(), 1).await.unwrap();
    assert_eq!(rested.id, models::DrPitId::new_all("east", 1u64));
    assert_eq!(rested.changed, 1);

    // On the destination they are the peer's, and there are none until it joins.
    dr.enable_volume(&enable(DESTINATION, DrRole::Destination), None)
        .await
        .unwrap();
    let list = ListDrPoints {
        volume: id(DESTINATION),
    };
    assert!(dr.points(&list, None).await.unwrap().entries.is_empty());

    // The peer joins as the source of the relationship, and commits.
    let layout = Prefix::new("").relationship(DESTINATION);
    let ours = Side::new("east", pair.cluster_uid.as_str());
    let mut cfg = bucket.cfg(&layout, &ours).await.unwrap().unwrap();
    cfg.cluster = "west".into();
    cfg.uid = PEER_UID.into();
    cfg.peer = "east".into();
    cfg.role = Role::Source;
    bucket.put_cfg(&layout, &cfg).await.unwrap();
    let west = cfg.side();
    let mut state = bucket.state(&layout, &ours).await.unwrap().unwrap();
    state.cluster = "west".into();
    state.role = Role::Source;
    bucket.put_state(&layout, &west, &state).await.unwrap();
    commit(&bucket, &layout, &west, DESTINATION, 1).await;

    let points = dr.points(&list, None).await.unwrap();
    let listed: Vec<_> = points
        .entries
        .iter()
        .map(|id| (id.writer.as_str(), id.seq))
        .collect();
    assert_eq!(listed, vec![("west", 1)]);
    let point = dr
        .point(
            &GetDrPoint {
                volume: id(DESTINATION),
                seq: 1,
            },
            None,
        )
        .await
        .unwrap();
    assert_eq!(point.id.writer.as_str(), "west");
}
