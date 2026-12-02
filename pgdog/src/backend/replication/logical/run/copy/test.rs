use std::collections::BTreeSet;

use super::*;
use crate::backend::databases::databases;
use crate::config::load_test_sharded;

fn cluster() -> Cluster {
    load_test_sharded();
    databases()
        .cluster(("pgdog", Some("pgdog")))
        .expect("sharded test database is configured")
}

fn marker(run: ReshardingId, oid: u32, name: &str) -> CopyMarker {
    CopyMarker {
        run,
        part: PartKey {
            id: PartId {
                source_shard: 0,
                oid: Oid(oid),
            },
            schema: "public".into(),
            name: name.into(),
        },
        lsn: Lsn::from_u64(0x1_0000_0028),
    }
}

async fn shard(dest: &Cluster, number: usize) -> Server {
    connect_primary(&dest.shards()[number]).await.unwrap()
}

pub(crate) async fn rollback_copy_transactions(dest: &Cluster) {
    for (number, shard) in dest.shards().iter().enumerate() {
        let mut server = connect_primary(shard).await.unwrap();
        let gids = server
            .fetch_all::<String>(PreparedTransactions::request(GID_PREFIX))
            .await
            .unwrap();
        for gid in gids {
            finish_prepared(&mut server, &gid, number, false)
                .await
                .unwrap();
        }
    }
}

async fn prepare(dest: &Cluster, marker: &CopyMarker) {
    for number in 0..dest.shards().len() {
        let mut server = shard(dest, number).await;
        server.execute_checked("BEGIN").await.unwrap();
        server.execute_checked(marker.insert()).await.unwrap();
        server
            .execute_checked(format!(
                "PREPARE TRANSACTION {}",
                quote_literal(&marker.gid(number))
            ))
            .await
            .unwrap();
    }
}

async fn prepared(dest: &Cluster, run: ReshardingId) -> BTreeSet<String> {
    let mut gids = BTreeSet::new();
    for number in 0..dest.shards().len() {
        gids.extend(
            shard(dest, number)
                .await
                .fetch_all::<String>(PreparedTransactions::request(&run_prefix(run)))
                .await
                .unwrap(),
        );
    }
    gids
}

fn gids(dest: &Cluster, marker: &CopyMarker) -> BTreeSet<String> {
    (0..dest.shards().len())
        .map(|number| marker.gid(number))
        .collect()
}

#[test]
fn gid_parses_back() {
    let marker = marker(ReshardingId::generate(), 16384, "users");
    let prefix = run_prefix(marker.run);
    let gid = marker.gid(12);

    assert_eq!(gid, format!("{prefix}0_16384_12"));
    assert_eq!(parse_gid(&gid, &prefix), Some(marker.part.id));
    assert_eq!(parse_gid(&format!("{prefix}not_ours"), &prefix), None);
    assert_eq!(parse_gid(&format!("{gid}x"), &prefix), None);
    assert_eq!(parse_gid(&format!("{gid}_1"), &prefix), None);
    assert_eq!(parse_gid(&gid, &run_prefix(ReshardingId::generate())), None);
}

#[tokio::test]
async fn resolve_rolls_back_without_committed_marker() {
    let dest = cluster();
    rollback_copy_transactions(&dest).await;
    let run = ReshardingId::generate();
    let mut markers = CopyMarkers::connect(&dest, run).await.unwrap();
    let marker = marker(run, 1001, "copy_resolve_rollback");

    prepare(&dest, &marker).await;
    assert_eq!(prepared(&dest, run).await, gids(&dest, &marker));

    markers.resolve(None).await.unwrap();

    assert!(prepared(&dest, run).await.is_empty());
    assert!(markers.done(None).await.unwrap().is_empty());
}

#[tokio::test]
async fn resolve_commits_after_one_shard_committed() {
    let dest = cluster();
    rollback_copy_transactions(&dest).await;
    let run = ReshardingId::generate();
    let mut markers = CopyMarkers::connect(&dest, run).await.unwrap();
    let marker = marker(run, 1002, "copy_resolve_commit");

    prepare(&dest, &marker).await;
    shard(&dest, 0)
        .await
        .execute_checked(format!("COMMIT PREPARED {}", quote_literal(&marker.gid(0))))
        .await
        .unwrap();

    markers.resolve(None).await.unwrap();

    assert!(prepared(&dest, run).await.is_empty());
    let done = markers.done(None).await.unwrap();
    assert_eq!(done, HashMap::from([(marker.part.clone(), marker.lsn)]));

    markers.release().await.unwrap();
    assert!(markers.done(None).await.unwrap().is_empty());
}

#[tokio::test]
async fn resolve_keeps_other_parts_and_runs() {
    let dest = cluster();
    rollback_copy_transactions(&dest).await;
    let run = ReshardingId::generate();
    let other_run = ReshardingId::generate();
    let mut markers = CopyMarkers::connect(&dest, run).await.unwrap();
    let mut other_markers = CopyMarkers::connect(&dest, other_run).await.unwrap();
    let first = marker(run, 1003, "copy_resolve_first");
    let second = marker(run, 1004, "copy_resolve_second");
    let foreign = marker(other_run, 1003, "copy_resolve_first");

    for marker in [&first, &second, &foreign] {
        prepare(&dest, marker).await;
    }

    markers.resolve(Some(first.part.id)).await.unwrap();

    assert_eq!(prepared(&dest, run).await, gids(&dest, &second));
    assert_eq!(prepared(&dest, other_run).await, gids(&dest, &foreign));

    markers.release().await.unwrap();
    other_markers.release().await.unwrap();
    assert!(prepared(&dest, run).await.is_empty());
    assert!(prepared(&dest, other_run).await.is_empty());
}

#[tokio::test]
async fn marker_on_some_shards_is_lost() {
    let dest = cluster();
    rollback_copy_transactions(&dest).await;
    let run = ReshardingId::generate();
    let mut markers = CopyMarkers::connect(&dest, run).await.unwrap();
    let marker = marker(run, 1005, "copy_part_lost");

    shard(&dest, 0)
        .await
        .execute_checked(marker.insert())
        .await
        .unwrap();

    let err = markers.done(None).await.unwrap_err();
    let expected: Vec<usize> = (1..dest.shards().len()).collect();
    assert!(
        matches!(&err, Error::CopyPartLost { shards, .. } if *shards == expected),
        "{err}"
    );

    markers.release().await.unwrap();
    assert!(markers.done(None).await.unwrap().is_empty());
}

#[tokio::test]
async fn resolve_refuses_unknown_gid() {
    let dest = cluster();
    rollback_copy_transactions(&dest).await;
    let run = ReshardingId::generate();
    let mut markers = CopyMarkers::connect(&dest, run).await.unwrap();
    let gid = format!("{}not_ours", run_prefix(run));

    let mut server = shard(&dest, 0).await;
    server.execute_checked("BEGIN").await.unwrap();
    server
        .execute_checked(format!("PREPARE TRANSACTION {}", quote_literal(&gid)))
        .await
        .unwrap();

    let err = markers.resolve(None).await.unwrap_err();
    server
        .execute_checked(format!("ROLLBACK PREPARED {}", quote_literal(&gid)))
        .await
        .unwrap();

    assert!(
        matches!(&err, Error::UnexpectedPreparedTransaction { gid: name, .. } if *name == gid),
        "{err}"
    );
}
