use derive_more::Display;

use super::lb_spec::*;
use super::*;

const R: LbTargetSpec = LbTargetSpec::new("r", Role::Replica);
const B: LbTargetSpec = LbTargetSpec::new("b", Role::Replica).banned();

const CASES: &[Case] = &[
    Case {
        name: "replicas_3",
        request: READ,
        targets: &[R1, R2, R3],
        expected: served(&[R1, R2, R3]),
    },
    Case {
        name: "replicas_3_banned_1",
        request: READ,
        targets: &[R1.banned(), R2, R3],
        expected: served(&[R2, R3]),
    },
    Case {
        name: "replicas_16",
        request: READ,
        targets: &[R; 16],
        expected: served(&[R]),
    },
    Case {
        name: "replicas_16_banned_12",
        request: READ,
        targets: &[B, B, B, B, B, B, B, B, B, B, B, B, R, R, R, R],
        expected: served(&[R]),
    },
    Case {
        name: "replicas_16_banned_16",
        request: READ,
        targets: &[B; 16],
        expected: error(Error::AllReplicasDown),
    },
    Case {
        name: "label_3_match_1",
        request: WITH_LABEL,
        targets: &[R1.labeled(), R2, R3],
        expected: served(&[R1]),
    },
    Case {
        name: "label_3_match_1_banned",
        request: WITH_LABEL.with_config(LABEL_FALLBACK_ANY),
        targets: &[R1.labeled().banned(), R2, R3],
        expected: served(&[R1, R2, R3]),
    },
    Case {
        name: "lsn_3_reached_3",
        request: WITH_LSN,
        targets: &[R1, R2, R3],
        expected: served(&[R1, R2, R3]),
    },
    Case {
        name: "lsn_3_reached_1",
        request: WITH_LSN,
        targets: &[R1, R2.behind_lsn(), R3.behind_lsn()],
        expected: served(&[R1]),
    },
    Case {
        name: "lsn_3_reached_0_primary",
        request: WITH_LSN,
        targets: &[R1.behind_lsn(), R2.behind_lsn(), R3.behind_lsn(), P],
        expected: served(&[P]),
    },
];

#[derive(Debug)]
enum Expected {
    Served(&'static [LbTargetSpec]),
    Error(Error),
}

const fn served(targets: &'static [LbTargetSpec]) -> Expected {
    Expected::Served(targets)
}

const fn error(err: Error) -> Expected {
    Expected::Error(err)
}

#[derive(Display)]
#[display("{name}")]
struct Case {
    name: &'static str,
    request: LbRequestSpec,
    targets: &'static [LbTargetSpec],
    expected: Expected,
}

impl Case {
    fn load_balancer(&self) -> LoadBalancer {
        let targets: Vec<_> = self.targets.iter().map(target).collect();
        targets.iter().for_each(|target| target.pool.launch());
        LoadBalancer {
            checkout_timeout: targets[0].pool.config().checkout_timeout,
            targets,
            lb_strategy: LoadBalancingStrategy::RoundRobin,
            config: self.request.config,
            ..Default::default()
        }
    }

    fn name_of(&self, lb: &LoadBalancer, guard: &Guard) -> &'static str {
        let idx = lb
            .targets
            .iter()
            .position(|target| target.pool.id() == guard.pool.id())
            .expect("connection comes from a load balancer target");
        self.targets[idx].name
    }
}

async fn run(lb: &LoadBalancer, request: &LbRequest<'_>) -> Result<Guard, Error> {
    lb.get(request).await
}

#[cfg(feature = "bench")]
#[divan::bench(args = CASES, sample_count = 1000)]
#[inline(never)]
fn lb_get(bencher: divan::Bencher, case: &Case) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let _guard = rt.enter();

    let lb = case.load_balancer();
    let route = case.request.route();
    let request = LbRequest::new(
        Default::default(),
        &route,
        case.request.read_only,
        Instant::now(),
    );
    for _ in 0..lb.targets.len() {
        let _ = rt.block_on(run(&lb, &request));
    }

    bencher.bench_local(|| rt.block_on(run(&lb, &request)).map(drop));

    lb.shutdown();
}

#[tokio::test]
async fn test_bench_cases() {
    for case in CASES {
        let lb = case.load_balancer();
        let route = case.request.route();
        let request = LbRequest::new(
            Default::default(),
            &route,
            case.request.read_only,
            Instant::now(),
        );

        for _ in 0..lb.targets.len() {
            let result = run(&lb, &request).await;
            match (&case.expected, result) {
                (Expected::Served(targets), Ok(guard)) => {
                    let name = case.name_of(&lb, &guard);
                    assert!(
                        targets.iter().any(|target| target.name == name),
                        "{case}: {name} served the read"
                    );
                }
                (Expected::Error(expected), Err(err)) => assert_eq!(err, *expected, "{case}"),
                (expected, result) => {
                    panic!("{case}: expected {expected:?}, got {:?}", result.map(drop))
                }
            }
        }

        lb.shutdown();
    }
}
