use super::*;

fn auto_pool(hosts: &[&str]) -> LoadBalancer {
    let configs: Vec<_> = hosts
        .iter()
        .map(|host| create_auto_test_pool_config(host, 5432))
        .collect();
    test_lb().configs(&configs).build()
}

#[test]
fn test_roles_detected_waits_for_all_replicas() {
    let lb = auto_pool(&["localhost", "127.0.0.1"]);
    assert!(lb.has_replicas(), "reads can start before role detection");
    assert!(!lb.roles_detected());
    assert!(!lb.redetect_roles());
    assert!(!lb.roles_detected());

    set_lsn_stats(&lb.targets[0], true, 100);
    assert!(!lb.redetect_roles());
    assert!(!lb.roles_detected(), "the other target could be a primary");

    set_lsn_stats(&lb.targets[1], true, 100);
    assert!(!lb.redetect_roles());
    assert!(lb.roles_detected());
    assert!(lb.clone().roles_detected(), "clones share detection state");
    assert!(lb.primary().is_none());

    set_lsn_stats(&lb.targets[1], false, 200);
    assert!(lb.redetect_roles());
    assert!(lb.roles_detected());
    assert_eq!(
        lb.primary().expect("elected primary").addr().host,
        "127.0.0.1"
    );

    set_lsn_stats(&lb.targets[1], true, 200);
    lb.redetect_roles();
    assert!(lb.roles_detected());
    assert!(lb.primary().is_none());
}

#[test]
fn test_roles_detected_when_primary_found_before_other_targets() {
    let lb = auto_pool(&["localhost", "127.0.0.1"]);
    set_lsn_stats(&lb.targets[0], false, 100);
    assert!(lb.redetect_roles());
    assert!(lb.roles_detected());
    assert!(lb.primary().is_some());
}

#[tokio::test]
async fn test_roles_detected_survives_reload_and_new_targets_remain_unknown() {
    let old = auto_pool(&["localhost", "127.0.0.1"]);
    set_lsn_stats(&old.targets[0], true, 100);
    set_lsn_stats(&old.targets[1], true, 100);
    old.redetect_roles();

    let same = auto_pool(&["127.0.0.1", "localhost"]);
    old.move_conns_to(&same).expect("transfer pools");
    assert!(
        same.roles_detected(),
        "known roles survive a reordered reload"
    );

    let expanded = auto_pool(&["localhost", "127.0.0.1", "new-replica"]);
    same.move_conns_to(&expanded)
        .expect("transfer existing pools");
    assert!(!expanded.roles_detected(), "new target needs detection");
    expanded.redetect_roles();
    assert!(!expanded.roles_detected());

    let reloaded = auto_pool(&["localhost", "127.0.0.1", "new-replica"]);
    expanded
        .move_conns_to(&reloaded)
        .expect("transfer unknown target too");
    assert!(
        !reloaded.roles_detected(),
        "copying a provisional replica does not resolve it"
    );

    let reduced = auto_pool(&["localhost", "127.0.0.1"]);
    reloaded
        .move_conns_to(&reduced)
        .expect("remove unknown target");
    assert!(reduced.roles_detected());

    set_lsn_stats(&reloaded.targets[2], true, 100);
    reloaded.redetect_roles();
    assert!(reloaded.roles_detected());
}

#[tokio::test]
async fn test_reload_seeds_elected_primary() {
    let old = auto_pool(&["localhost", "127.0.0.1"]);
    set_lsn_stats(&old.targets[0], true, 100);
    set_lsn_stats(&old.targets[1], false, 100);
    assert!(old.redetect_roles());

    let reloaded = auto_pool(&["127.0.0.1", "localhost"]);
    old.move_conns_to(&reloaded).expect("transfer pools");

    let elected = reloaded
        .elected_primary
        .borrow()
        .clone()
        .expect("reload keeps the elected primary");
    assert_eq!(elected.id(), reloaded.targets[0].pool.id());
    assert!(reloaded.is_current_automatic_primary(&elected));
}

#[tokio::test]
async fn test_revoked_primary_is_demoted_without_resolving_unknown_targets() {
    let old = auto_pool(&["localhost", "127.0.0.1"]);
    set_lsn_stats(&old.targets[0], false, 100);
    set_lsn_stats(&old.targets[1], true, 100);
    assert!(old.redetect_roles());

    let lb = auto_pool(&["localhost", "127.0.0.1", "new-replica"]);
    old.move_conns_to(&lb).expect("transfer pools");
    assert!(lb.elected_primary.borrow().is_some());
    assert!(!lb.roles_detected(), "new target needs detection");

    assert!(lb.targets[0].pool.revoke_writer_evidence());
    assert!(!lb.redetect_roles());
    assert!(lb.primary().is_none(), "revoked primary is demoted");
    assert!(lb.elected_primary.borrow().is_none());
    assert!(!lb.roles_detected(), "new target is still unknown");
    assert!(lb.has_unresolved_automatic_role());
}

#[tokio::test]
async fn test_automatic_primary_skips_invalidated_writer_until_shutdown() {
    let lb = auto_pool(&["localhost", "127.0.0.1"]);
    set_lsn_stats(&lb.targets[0], false, 100);
    set_lsn_stats(&lb.targets[1], true, 100);
    assert!(lb.redetect_roles());

    // Role detection hasn't run since, so the election still names this pool.
    lb.targets[0].pool.invalidate_lsn_stats();
    assert!(lb.elected_primary.borrow().is_some());

    let checkout = {
        let lb = lb.clone();
        tokio::spawn(async move { lb.get_primary(&LbRequest::default()).await })
    };
    yield_now().await;
    assert!(
        !checkout.is_finished(),
        "invalidated writer is not checked out"
    );

    lb.shutdown();
    assert!(matches!(
        checkout.await.expect("checkout task"),
        Err(Error::Offline)
    ));
}

#[test]
fn test_redetect_roles_prefers_highest_timeline_then_freshest_stats() {
    for (first_timeline, second_timeline, expected_primary) in [
        (1, 2, "127.0.0.1"),
        (2, 2, "localhost"),
        (0, 0, "localhost"),
    ] {
        let lb = auto_pool(&["localhost", "127.0.0.1"]);
        let now = SystemTime::now();
        for (target, timeline, age) in [
            (&lb.targets[0], first_timeline, Duration::ZERO),
            (&lb.targets[1], second_timeline, Duration::from_secs(10)),
        ] {
            set_lsn_stats(target, false, 100);
            let mut stats = target.pool.inner().lsn_stats.write();
            stats.timeline = timeline;
            stats.fetched = now - age;
        }

        assert!(lb.redetect_roles());
        assert_eq!(
            lb.primary().expect("elected primary").addr().host,
            expected_primary,
            "timelines: {first_timeline}, {second_timeline}"
        );
    }
}
