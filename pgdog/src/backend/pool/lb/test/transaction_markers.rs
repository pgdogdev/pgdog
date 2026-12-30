use super::super::transaction_markers::TransactionMarkers;
use super::{Error, Lsn, SharedStr};

#[tokio::test]
async fn out_of_order_commits_keep_the_highest_lsn() -> Result<(), Error> {
    let markers = TransactionMarkers::default();
    let marker = SharedStr::from("user-42");
    let db = SharedStr::from("orders");

    assert_eq!(markers.marked(&marker, &db, 0), None);
    for lsn in [100, 200, 150] {
        markers
            .record_marker(marker.clone(), db.clone(), 0, Lsn::from_u64(lsn))
            .await?;
    }
    assert_eq!(markers.marked(&marker, &db, 0), Some(Lsn::from_u64(200)));
    Ok(())
}

#[tokio::test]
async fn maintenance_removes_only_markers_at_or_below_the_watermark() -> Result<(), Error> {
    let markers = TransactionMarkers::default();
    let db = SharedStr::from("orders");

    for (marker, lsn) in [("a", 99), ("b", 100), ("c", 101)] {
        markers
            .record_marker(marker.into(), db.clone(), 0, Lsn::from_u64(lsn))
            .await?;
    }
    markers.update_watermark(&db, 0, Lsn::from_u64(100));
    markers.run_maintenance();

    assert_eq!(markers.marked(&"a".into(), &db, 0), None);
    assert_eq!(markers.marked(&"b".into(), &db, 0), None);
    assert_eq!(
        markers.marked(&"c".into(), &db, 0),
        Some(Lsn::from_u64(101))
    );

    markers.update_watermark(&db, 0, Lsn::from_u64(101));
    markers.run_maintenance();
    assert_eq!(markers.marked(&"c".into(), &db, 0), None);

    // Once all markers are gone, the old watermark must no longer apply.
    let lsn = Lsn::from_u64(50);
    markers
        .record_marker("d".into(), db.clone(), 0, lsn)
        .await?;
    markers.run_maintenance();
    assert_eq!(markers.marked(&"d".into(), &db, 0), Some(lsn));
    Ok(())
}

#[tokio::test]
async fn markers_and_watermarks_are_scoped_to_database_and_shard() -> Result<(), Error> {
    let markers = TransactionMarkers::default();
    let marker = SharedStr::from("user-42");
    let orders = SharedStr::from("orders");
    let users = SharedStr::from("users");

    for (db, shard, lsn) in [(&orders, 0, 300), (&orders, 1, 200), (&users, 0, 100)] {
        markers
            .record_marker(marker.clone(), db.clone(), shard, Lsn::from_u64(lsn))
            .await?;
    }
    markers.update_watermark(&orders, 0, Lsn::from_u64(300));
    markers.run_maintenance();

    assert_eq!(markers.marked(&marker, &orders, 0), None);
    assert_eq!(
        markers.marked(&marker, &orders, 1),
        Some(Lsn::from_u64(200))
    );
    assert_eq!(markers.marked(&marker, &users, 0), Some(Lsn::from_u64(100)));
    Ok(())
}
