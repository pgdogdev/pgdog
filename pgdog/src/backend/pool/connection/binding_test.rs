#[cfg(test)]
mod tests {
    use std::time::Duration;

    use crate::{
        backend::{
            Error,
            pool::{Guard, Pool, PoolConfig, connection::binding::Binding},
            server::test::test_server,
        },
        frontend::{
            client::query_engine::{TwoPcPhase, two_pc::TwoPcTransaction},
            router::{
                Route,
                parser::{Shard, ShardWithPriority},
            },
        },
        state::State,
    };

    use super::super::DirectBinding;
    use super::super::multi_shard::MultiBinding;
    use tokio::time::{Instant, sleep, timeout};

    async fn create_multishard_binding() -> Binding {
        // Create multiple test servers and pools to simulate shards
        let server1 = Box::new(test_server().await);
        let server2 = Box::new(test_server().await);
        let server3 = Box::new(test_server().await);

        // Create pools for each server using their addresses
        let pool1 = Pool::new(&PoolConfig {
            address: server1.addr().clone(),
            config: crate::backend::pool::Config::default(),
        });

        let pool2 = Pool::new(&PoolConfig {
            address: server2.addr().clone(),
            config: crate::backend::pool::Config::default(),
        });

        let pool3 = Pool::new(&PoolConfig {
            address: server3.addr().clone(),
            config: crate::backend::pool::Config::default(),
        });

        let now = Instant::now();
        let guards = vec![
            crate::backend::pool::Guard::new(pool1, server1, now),
            crate::backend::pool::Guard::new(pool2, server2, now),
            crate::backend::pool::Guard::new(pool3, server3, now),
        ];

        let route = Route::write(ShardWithPriority::new_default_unset(Shard::All));

        let servers = MultiBinding::new(guards, vec![0, 1, 2], &route, None, false, None);

        let mut binding = Binding::MultiShard(servers);

        // Start transaction on all shards for two-phase commit tests
        let _result = binding
            .execute("BEGIN")
            .await
            .expect("BEGIN should succeed");

        binding
    }

    #[tokio::test]
    async fn test_two_pc_with_direct_binding_fails() {
        use crate::backend::server::test::test_server;

        // Create a Direct binding instead of MultiShard
        let server = Box::new(test_server().await);
        let pool = Pool::new(&PoolConfig {
            address: server.addr().clone(),
            config: crate::backend::pool::Config::default(),
        });

        let guard = crate::backend::pool::Guard::new(pool, server, Instant::now());
        let mut binding = Binding::Direct(DirectBinding::new(guard, 0, None, false, None));

        let result = binding
            .two_pc(TwoPcTransaction::new(), TwoPcPhase::Phase1, false)
            .await;

        // Should fail with TwoPcMultiShardOnly error
        assert!(result.is_err());
        if let Err(error) = result {
            // Check that it's the expected error type
            assert!(matches!(error, crate::backend::Error::TwoPcMultiShardOnly));
        }
    }

    #[tokio::test]
    async fn test_two_pc_with_admin_binding_fails() {
        use crate::admin::server::AdminServer;

        // Create an Admin binding
        let admin_server = AdminServer::default();
        let mut binding = Binding::Admin(admin_server);

        let result = binding
            .two_pc(TwoPcTransaction::new(), TwoPcPhase::Phase1, false)
            .await;

        // Should fail with TwoPcMultiShardOnly error
        assert!(result.is_err());
        if let Err(error) = result {
            assert!(matches!(error, crate::backend::Error::TwoPcMultiShardOnly));
        }
    }

    #[tokio::test]
    async fn test_two_pc_phase1_prepare() {
        let mut binding = create_multishard_binding().await;
        let transaction = TwoPcTransaction::new();

        // Test Phase1 - PREPARE TRANSACTION
        let result = binding.two_pc(transaction, TwoPcPhase::Phase1, false).await;

        // Should succeed
        if let Err(ref error) = result {
            eprintln!("Error in test_two_pc_phase1_prepare: {:?}", error);
        }
        assert!(result.is_ok());

        // Cleanup: Rollback the prepared transaction to avoid leaving dangling transactions
        let _cleanup = binding
            .two_pc(transaction, TwoPcPhase::Rollback, false)
            .await;
    }

    #[tokio::test]
    async fn test_two_pc_phase2_commit() {
        let mut binding = create_multishard_binding().await;
        let transaction = TwoPcTransaction::new();

        // First prepare the transaction
        binding
            .two_pc(transaction, TwoPcPhase::Phase1, false)
            .await
            .expect("Phase1 should succeed");

        // Then commit it
        let result = binding.two_pc(transaction, TwoPcPhase::Phase2, false).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_two_pc_rollback() {
        let mut binding = create_multishard_binding().await;
        let transaction = TwoPcTransaction::new();

        // First prepare the transaction
        binding
            .two_pc(transaction, TwoPcPhase::Phase1, false)
            .await
            .expect("Phase1 should succeed");

        // Then rollback
        let result = binding
            .two_pc(transaction, TwoPcPhase::Rollback, false)
            .await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_two_pc_commit_after_prepare_and_commit() {
        let mut binding = create_multishard_binding().await;
        let transaction = TwoPcTransaction::new();

        // First prepare the transaction
        binding
            .two_pc(transaction, TwoPcPhase::Phase1, false)
            .await
            .expect("Phase1 should succeed");

        // Then commit it
        binding
            .two_pc(transaction, TwoPcPhase::Phase2, true)
            .await
            .expect("Phase2 should succeed");

        let result = binding.two_pc(transaction, TwoPcPhase::Phase2, true).await;
        assert!(
            result.is_ok(),
            "Committing non-existent prepared transaction should be skipped"
        );
    }

    #[tokio::test]
    async fn test_two_pc_rollback_after_prepare_and_rollback() {
        let mut binding = create_multishard_binding().await;
        let transaction = TwoPcTransaction::new();

        // First prepare the transaction
        binding
            .two_pc(transaction, TwoPcPhase::Phase1, true)
            .await
            .expect("Phase1 should succeed");

        // Then rollback it
        binding
            .two_pc(transaction, TwoPcPhase::Rollback, true)
            .await
            .expect("Rollback should succeed");

        // Try to rollback again - should succeed because skip_missing is true for Rollback
        let result = binding
            .two_pc(transaction, TwoPcPhase::Rollback, true)
            .await;
        assert!(
            result.is_ok(),
            "Rolling back non-existent prepared transaction should be skipped"
        );

        // Cleanup: End the transaction
        let _cleanup = binding.execute("ROLLBACK").await;
    }

    #[tokio::test]
    async fn test_two_pc_transaction_lifecycle() {
        let mut binding = create_multishard_binding().await;
        let transaction = TwoPcTransaction::new();

        // 1. Prepare transaction
        let result = binding.two_pc(transaction, TwoPcPhase::Phase1, false).await;
        assert!(result.is_ok(), "Phase1 preparation should succeed");

        // 2. Try to prepare the same transaction again - PostgreSQL behavior may vary
        let _result = binding.two_pc(transaction, TwoPcPhase::Phase1, true).await;

        // 3. Commit the prepared transaction
        let result = binding.two_pc(transaction, TwoPcPhase::Phase2, true).await;
        assert!(result.is_ok(), "Phase2 commit should succeed");

        let result = binding.two_pc(transaction, TwoPcPhase::Phase2, true).await;
        assert!(
            result.is_ok(),
            "Committing non-existent transaction should be skipped"
        );
    }

    #[tokio::test]
    async fn test_two_pc_prepare_then_rollback() {
        let mut binding = create_multishard_binding().await;
        let transaction = TwoPcTransaction::new();

        // 1. Prepare transaction
        let result = binding.two_pc(transaction, TwoPcPhase::Phase1, false).await;
        assert!(result.is_ok(), "Phase1 preparation should succeed");

        // 2. Rollback the prepared transaction
        let result = binding
            .two_pc(transaction, TwoPcPhase::Rollback, true)
            .await;
        assert!(result.is_ok(), "Rollback should succeed");

        // 3. Try to commit after rollback
        let result = binding.two_pc(transaction, TwoPcPhase::Phase2, true).await;
        assert!(
            result.is_ok(),
            "Committing rolled back transaction should be skipped"
        );
    }

    #[tokio::test]
    async fn test_prepared_error_not_found() {
        let mut server = test_server().await;
        let err = server
            .execute("ROLLBACK PREPARED 'test'")
            .await
            .err()
            .unwrap();
        match err {
            crate::backend::Error::ExecutionError(err) => {
                assert_eq!(err.code, "42704");
                assert_eq!(
                    err.message,
                    r#"prepared transaction with identifier "test" does not exist"#
                );
            }

            _ => panic!("not an error"),
        };
    }

    async fn idle_in_transaction(shards: usize) -> (Vec<Pool>, Vec<Guard>) {
        let mut pools = Vec::with_capacity(shards);
        let mut guards = Vec::with_capacity(shards);

        for _ in 0..shards {
            let pool = Pool::new_test();
            pool.launch();
            let mut guard = pool.get_test().await.unwrap();
            guard.execute("BEGIN").await.unwrap();
            pools.push(pool);
            guards.push(guard);
        }

        (pools, guards)
    }

    async fn terminate_backend(pid: i32) {
        let mut killer = test_server().await;
        killer
            .execute(&format!("SELECT pg_terminate_backend({pid})"))
            .await
            .unwrap();
    }

    async fn assert_reads_fatal(binding: &mut Binding) {
        let result = timeout(Duration::from_secs(5), binding.read())
            .await
            .expect("binding must read the FATAL sent by a terminated backend");

        match result {
            Err(Error::ExecutionError(err)) => assert_eq!(err.code, "57P01"),
            other => panic!("expected FATAL 57P01, got {other:?}"),
        }
    }

    async fn assert_healthy_after_checkin(pools: &[Pool]) {
        timeout(Duration::from_secs(5), async {
            while pools.iter().any(|pool| pool.lock().checked_out() > 0) {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("servers must return to their pools");

        for pool in pools {
            assert!(
                pool.healthy(),
                "a backend terminated by Postgres must not mark the pool unhealthy"
            );
            let mut server = pool.get_test().await.unwrap();
            server
                .execute("SELECT 1")
                .await
                .expect("the pool must not give out the terminated backend");
            drop(server);
            pool.shutdown();
        }
    }

    #[tokio::test]
    async fn test_direct_binding_reads_fatal_from_terminated_idle_backend() {
        let (pools, mut guards) = idle_in_transaction(1).await;
        let guard = guards.pop().unwrap();
        let pid = guard.id().pid;
        let mut binding = Binding::Direct(DirectBinding::new(guard, 0, None, true, None));

        terminate_backend(pid).await;
        assert_reads_fatal(&mut binding).await;

        let Binding::Direct(direct) = &binding else {
            unreachable!("binding is direct");
        };
        assert_eq!(direct.stats().get_state(), State::ForceClose);

        drop(binding);
        assert_healthy_after_checkin(&pools).await;
    }

    #[tokio::test]
    async fn test_multishard_binding_reads_fatal_from_terminated_idle_backend() {
        let (pools, guards) = idle_in_transaction(2).await;
        let pid = guards[0].id().pid;
        let route = Route::read(ShardWithPriority::new_default_unset(Shard::All));
        let mut binding = Binding::MultiShard(MultiBinding::new(
            guards,
            vec![0, 1],
            &route,
            None,
            true,
            None,
        ));

        terminate_backend(pid).await;
        assert_reads_fatal(&mut binding).await;

        let Binding::MultiShard(servers) = &binding else {
            unreachable!("binding is multi-shard");
        };
        let states: Vec<_> = servers
            .iter()
            .map(|server| server.stats().get_state())
            .collect();
        assert_eq!(states, vec![State::ForceClose, State::IdleInTransaction]);

        drop(binding);
        assert_healthy_after_checkin(&pools).await;
    }
}
