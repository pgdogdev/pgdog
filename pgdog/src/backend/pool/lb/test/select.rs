use std::panic::Location;

use super::lb_spec::*;
use super::*;

use ReadWriteSplit::*;

const CASES: &[LocatedCase] = &[
    // Topology and bans.
    case(Case {
        name: "no targets",
        request: READ,
        targets: &[],
        expected: BySplit::all(error(Error::AllReplicasDown)),
    }),
    case(Case {
        name: "no targets",
        request: READ_ONLY,
        targets: &[],
        expected: BySplit::all(error(Error::AllReplicasDown)),
    }),
    case(Case {
        name: "primary only",
        request: READ,
        targets: &[P],
        expected: BySplit::all(candidates(&[P])),
    }),
    case(Case {
        name: "primary only",
        request: READ_ONLY,
        targets: &[P],
        expected: BySplit::all(candidates(&[P])),
    }),
    case(Case {
        name: "primary only, banned",
        request: READ,
        targets: &[P.banned()],
        expected: BySplit::all(candidates(&[P])),
    }),
    case(Case {
        name: "primary only, banned",
        request: READ_ONLY,
        targets: &[P.banned()],
        expected: BySplit::all(candidates(&[P])),
    }),
    case(Case {
        name: "one replica, no primary",
        request: READ,
        targets: &[R1],
        expected: BySplit::all(candidates(&[R1])),
    }),
    case(Case {
        name: "one replica, no primary",
        request: READ_ONLY,
        targets: &[R1],
        expected: BySplit::all(candidates(&[R1])),
    }),
    case(Case {
        name: "one replica banned, no primary",
        request: READ,
        targets: &[R1.banned()],
        expected: BySplit::all(candidates(&[R1])),
    }),
    case(Case {
        name: "one replica banned, no primary",
        request: READ_ONLY,
        targets: &[R1.banned()],
        expected: BySplit::all(candidates(&[R1])),
    }),
    case(Case {
        name: "two replicas, no primary",
        request: READ,
        targets: &[R1, R2],
        expected: BySplit::all(candidates(&[R1, R2])),
    }),
    case(Case {
        name: "two replicas, no primary",
        request: READ_ONLY,
        targets: &[R1, R2],
        expected: BySplit::all(candidates(&[R1, R2])),
    }),
    case(Case {
        name: "two replicas, one banned, no primary",
        request: READ,
        targets: &[R1.banned(), R2],
        expected: BySplit::all(candidates(&[R1, R2])),
    }),
    case(Case {
        name: "two replicas, one banned, no primary",
        request: READ_ONLY,
        targets: &[R1.banned(), R2],
        expected: BySplit::all(candidates(&[R1, R2])),
    }),
    case(Case {
        name: "two replicas, both banned, no primary",
        request: READ,
        targets: &[R1.banned(), R2.banned()],
        expected: BySplit::all(candidates(&[R1, R2])),
    }),
    case(Case {
        name: "two replicas, both banned, no primary",
        request: READ_ONLY,
        targets: &[R1.banned(), R2.banned()],
        expected: BySplit::all(candidates(&[R1, R2])),
    }),
    case(Case {
        name: "one replica and primary",
        request: READ,
        targets: &[R1, P],
        expected: BySplit {
            include_primary: candidates(&[R1, P]),
            include_primary_if_replica_lag: candidates(&[R1]),
            include_primary_if_replica_banned: candidates(&[R1]),
            exclude_primary: candidates(&[R1]),
            // TODO: this is strange, but this is handled in the get_internal's caller
            prefer_primary: candidates(&[R1]),
        },
    }),
    case(Case {
        name: "one replica and primary",
        request: READ_ONLY,
        targets: &[R1, P],
        expected: BySplit::all(candidates(&[R1])),
    }),
    case(Case {
        name: "one replica banned and primary",
        request: READ,
        targets: &[R1.banned(), P],
        expected: BySplit {
            include_primary: candidates(&[R1, P]),
            include_primary_if_replica_lag: candidates(&[R1, P]),
            include_primary_if_replica_banned: candidates(&[R1, P]),
            exclude_primary: candidates(&[R1]),
            prefer_primary: candidates(&[R1, P]),
        },
    }),
    case(Case {
        name: "one replica banned and primary",
        request: READ_ONLY,
        targets: &[R1.banned(), P],
        expected: BySplit {
            include_primary: candidates(&[R1, P]),
            include_primary_if_replica_lag: candidates(&[R1, P]),
            include_primary_if_replica_banned: candidates(&[R1, P]),
            exclude_primary: candidates(&[R1]),
            prefer_primary: candidates(&[R1, P]),
        },
    }),
    case(Case {
        name: "one replica and primary banned",
        request: READ,
        targets: &[R1, P.banned()],
        expected: BySplit {
            include_primary: candidates(&[R1, P]),
            include_primary_if_replica_lag: candidates(&[R1]),
            include_primary_if_replica_banned: candidates(&[R1]),
            exclude_primary: candidates(&[R1]),
            prefer_primary: candidates(&[R1]),
        },
    }),
    case(Case {
        name: "one replica and primary banned",
        request: READ_ONLY,
        targets: &[R1, P.banned()],
        expected: BySplit::all(candidates(&[R1])),
    }),
    case(Case {
        name: "one replica and primary, both banned",
        request: READ,
        targets: &[R1.banned(), P.banned()],
        expected: BySplit {
            include_primary: candidates(&[R1, P]),
            include_primary_if_replica_lag: candidates(&[R1, P]),
            include_primary_if_replica_banned: candidates(&[R1, P]),
            exclude_primary: candidates(&[R1]),
            prefer_primary: candidates(&[R1, P]),
        },
    }),
    case(Case {
        name: "one replica and primary, both banned",
        request: READ_ONLY,
        targets: &[R1.banned(), P.banned()],
        expected: BySplit {
            include_primary: candidates(&[R1, P]),
            include_primary_if_replica_lag: candidates(&[R1, P]),
            include_primary_if_replica_banned: candidates(&[R1, P]),
            exclude_primary: candidates(&[R1]),
            prefer_primary: candidates(&[R1, P]),
        },
    }),
    case(Case {
        name: "two replicas and primary",
        request: READ,
        targets: &[R1, R2, P],
        expected: BySplit {
            include_primary: candidates(&[R1, R2, P]),
            include_primary_if_replica_lag: candidates(&[R1, R2]),
            include_primary_if_replica_banned: candidates(&[R1, R2]),
            exclude_primary: candidates(&[R1, R2]),
            prefer_primary: candidates(&[R1, R2]),
        },
    }),
    case(Case {
        name: "two replicas and primary",
        request: READ_ONLY,
        targets: &[R1, R2, P],
        expected: BySplit::all(candidates(&[R1, R2])),
    }),
    // TODO: IncludePrimaryIfReplicaBanned adds the primary next to a working replica.
    // This probably should be configurable
    case(Case {
        name: "two replicas and primary, one replica banned",
        request: READ,
        targets: &[R1.banned(), R2, P],
        expected: BySplit {
            include_primary: candidates(&[R1, R2, P]),
            include_primary_if_replica_lag: candidates(&[R1, R2]),
            include_primary_if_replica_banned: candidates(&[R1, R2, P]),
            exclude_primary: candidates(&[R1, R2]),
            prefer_primary: candidates(&[R1, R2]),
        },
    }),
    case(Case {
        name: "two replicas and primary, one replica banned",
        request: READ_ONLY,
        targets: &[R1.banned(), R2, P],
        // TODO: replica banned, but READ_ONLY causes to ignore primary actually
        expected: BySplit::all(candidates(&[R1, R2])),
    }),
    case(Case {
        name: "two replicas and primary, both replicas banned",
        request: READ,
        targets: &[R1.banned(), R2.banned(), P],
        expected: BySplit {
            include_primary: candidates(&[R1, R2, P]),
            include_primary_if_replica_lag: candidates(&[R1, R2, P]),
            include_primary_if_replica_banned: candidates(&[R1, R2, P]),
            exclude_primary: candidates(&[R1, R2]),
            prefer_primary: candidates(&[R1, R2, P]),
        },
    }),
    case(Case {
        name: "two replicas and primary, both replicas banned",
        request: READ_ONLY,
        targets: &[R1.banned(), R2.banned(), P],
        expected: BySplit {
            include_primary: candidates(&[R1, R2, P]),
            // TODO: there is no proper distinction between ban and replica_lag for now
            include_primary_if_replica_lag: candidates(&[R1, R2, P]),
            include_primary_if_replica_banned: candidates(&[R1, R2, P]),
            exclude_primary: candidates(&[R1, R2]),
            prefer_primary: candidates(&[R1, R2, P]),
        },
    }),
    case(Case {
        name: "two replicas and primary, primary banned",
        request: READ,
        targets: &[R1, R2, P.banned()],
        expected: BySplit {
            include_primary: candidates(&[R1, R2, P]),
            include_primary_if_replica_lag: candidates(&[R1, R2]),
            include_primary_if_replica_banned: candidates(&[R1, R2]),
            exclude_primary: candidates(&[R1, R2]),
            prefer_primary: candidates(&[R1, R2]),
        },
    }),
    case(Case {
        name: "two replicas and primary, primary banned",
        request: READ_ONLY,
        targets: &[R1, R2, P.banned()],
        expected: BySplit::all(candidates(&[R1, R2])),
    }),
    case(Case {
        name: "two replicas and primary, everything banned",
        request: READ,
        targets: &[R1.banned(), R2.banned(), P.banned()],
        expected: BySplit {
            include_primary: candidates(&[R1, R2, P]),
            include_primary_if_replica_lag: candidates(&[R1, R2, P]),
            include_primary_if_replica_banned: candidates(&[R1, R2, P]),
            exclude_primary: candidates(&[R1, R2]),
            prefer_primary: candidates(&[R1, R2, P]),
        },
    }),
    case(Case {
        name: "two replicas and primary, everything banned",
        request: READ_ONLY,
        targets: &[R1.banned(), R2.banned(), P.banned()],
        expected: BySplit {
            include_primary: candidates(&[R1, R2, P]),
            include_primary_if_replica_lag: candidates(&[R1, R2, P]),
            include_primary_if_replica_banned: candidates(&[R1, R2, P]),
            exclude_primary: candidates(&[R1, R2]),
            prefer_primary: candidates(&[R1, R2, P]),
        },
    }),
    // LSN.
    case(Case {
        name: "no targets",
        request: WITH_LSN,
        targets: &[],
        expected: BySplit::all(error(Error::AllReplicasDown)),
    }),
    case(Case {
        name: "no targets",
        request: READ_ONLY_WITH_LSN.with_config(LSN_FALLBACK_ERROR),
        targets: &[],
        expected: BySplit::all(error(Error::AllReplicasDown)),
    }),
    case(Case {
        name: "primary only",
        request: WITH_LSN,
        targets: &[P],
        expected: BySplit::all(candidates(&[P])),
    }),
    case(Case {
        name: "primary only",
        request: READ_ONLY_WITH_LSN,
        targets: &[P],
        expected: BySplit::all(candidates(&[P])),
    }),
    case(Case {
        name: "one replica behind, no primary",
        request: WITH_LSN,
        targets: &[R1.behind_lsn()],
        expected: BySplit::all(error(Error::NoReplicaAtLsn)),
    }),
    case(Case {
        name: "one replica behind, no primary",
        request: READ_ONLY_WITH_LSN,
        targets: &[R1.behind_lsn()],
        expected: BySplit::all(error(Error::NoReplicaAtLsn)),
    }),
    case(Case {
        name: "two replicas, one behind, no primary",
        request: WITH_LSN,
        targets: &[R1.behind_lsn(), R2],
        expected: BySplit::all(candidates(&[R2])),
    }),
    case(Case {
        name: "two replicas, one behind, no primary",
        request: READ_ONLY_WITH_LSN,
        targets: &[R1.behind_lsn(), R2],
        expected: BySplit::all(candidates(&[R2])),
    }),
    case(Case {
        name: "two replicas, both behind, no primary",
        request: WITH_LSN,
        targets: &[R1.behind_lsn(), R2.behind_lsn()],
        expected: BySplit::all(error(Error::NoReplicaAtLsn)),
    }),
    case(Case {
        name: "two replicas, both behind, no primary",
        request: READ_ONLY_WITH_LSN,
        targets: &[R1.behind_lsn(), R2.behind_lsn()],
        expected: BySplit::all(error(Error::NoReplicaAtLsn)),
    }),
    case(Case {
        name: "one replica behind and primary",
        request: WITH_LSN,
        targets: &[R1.behind_lsn(), P],
        expected: BySplit::all(candidates(&[P])),
    }),
    case(Case {
        name: "one replica behind and primary",
        request: READ_ONLY_WITH_LSN,
        targets: &[R1.behind_lsn(), P],
        expected: BySplit::all(candidates(&[P])),
    }),
    case(Case {
        name: "one replica behind and primary banned",
        request: WITH_LSN,
        targets: &[R1.behind_lsn(), P.banned()],
        expected: BySplit::all(candidates(&[P])),
    }),
    case(Case {
        name: "one replica behind and primary banned",
        request: READ_ONLY_WITH_LSN,
        targets: &[R1.behind_lsn(), P.banned()],
        expected: BySplit::all(candidates(&[P])),
    }),
    case(Case {
        name: "two replicas and primary, one behind",
        request: WITH_LSN,
        targets: &[R1.behind_lsn(), R2, P],
        expected: BySplit {
            include_primary: candidates(&[R2, P]),
            // TODO: should include primary, right?
            include_primary_if_replica_lag: candidates(&[R2]),
            include_primary_if_replica_banned: candidates(&[R2]),
            exclude_primary: candidates(&[R2]),
            prefer_primary: candidates(&[R2]),
        },
    }),
    case(Case {
        name: "two replicas and primary, one behind",
        request: READ_ONLY_WITH_LSN,
        targets: &[R1.behind_lsn(), R2, P],
        // TODO: should include primary in some cases, right?
        expected: BySplit::all(candidates(&[R2])),
    }),
    case(Case {
        name: "two replicas and primary, both behind",
        request: WITH_LSN,
        targets: &[R1.behind_lsn(), R2.behind_lsn(), P],
        // TODO: ExcludePrimary reads from the primary when every replica is behind the LSN.
        expected: BySplit::all(candidates(&[P])),
    }),
    case(Case {
        name: "two replicas and primary, both behind",
        request: READ_ONLY_WITH_LSN,
        targets: &[R1.behind_lsn(), R2.behind_lsn(), P],
        // TODO: ExcludePrimary reads from the primary when every replica is behind the LSN.
        expected: BySplit::all(candidates(&[P])),
    }),
    case(Case {
        name: "two replicas and primary, both behind, primary banned",
        request: WITH_LSN,
        targets: &[R1.behind_lsn(), R2.behind_lsn(), P.banned()],
        expected: BySplit::all(candidates(&[P])),
    }),
    case(Case {
        name: "two replicas and primary, both behind, primary banned",
        request: READ_ONLY_WITH_LSN,
        targets: &[R1.behind_lsn(), R2.behind_lsn(), P.banned()],
        expected: BySplit::all(candidates(&[P])),
    }),
    case(Case {
        name: "two replicas and primary, one banned, one behind",
        request: WITH_LSN,
        targets: &[R1.banned(), R2.behind_lsn(), P],
        expected: BySplit {
            include_primary: candidates(&[R1, P]),
            include_primary_if_replica_lag: candidates(&[R1, P]),
            include_primary_if_replica_banned: candidates(&[R1, P]),
            exclude_primary: candidates(&[R1]),
            prefer_primary: candidates(&[R1, P]),
        },
    }),
    case(Case {
        name: "two replicas and primary, one banned, one behind",
        request: READ_ONLY_WITH_LSN,
        targets: &[R1.banned(), R2.behind_lsn(), P],
        expected: BySplit {
            include_primary: candidates(&[R1, P]),
            include_primary_if_replica_lag: candidates(&[R1, P]),
            include_primary_if_replica_banned: candidates(&[R1, P]),
            exclude_primary: candidates(&[R1]),
            prefer_primary: candidates(&[R1, P]),
        },
    }),
    case(Case {
        name: "two replicas and primary, one banned and behind, one caught up",
        request: WITH_LSN,
        targets: &[R1.banned().behind_lsn(), R2, P],
        expected: BySplit {
            include_primary: candidates(&[R2, P]),
            // TODO: one replica lagged, but we don't add primary
            include_primary_if_replica_lag: candidates(&[R2]),
            include_primary_if_replica_banned: candidates(&[R2]),
            exclude_primary: candidates(&[R2]),
            prefer_primary: candidates(&[R2]),
        },
    }),
    case(Case {
        name: "two replicas and primary, one banned and behind, one caught up",
        request: READ_ONLY_WITH_LSN,
        targets: &[R1.banned().behind_lsn(), R2, P],
        expected: BySplit::all(candidates(&[R2])),
    }),
    case(Case {
        name: "two replicas and primary, both banned and behind",
        request: WITH_LSN,
        targets: &[R1.banned().behind_lsn(), R2.banned().behind_lsn(), P],
        expected: BySplit::all(candidates(&[P])),
    }),
    case(Case {
        name: "two replicas and primary, both banned and behind",
        request: READ_ONLY_WITH_LSN,
        targets: &[R1.banned().behind_lsn(), R2.banned().behind_lsn(), P],
        expected: BySplit::all(candidates(&[P])),
    }),
    case(Case {
        name: "three replicas and primary: banned, behind, caught up",
        request: WITH_LSN,
        targets: &[R1.banned(), R2.behind_lsn(), R3, P],
        expected: BySplit {
            include_primary: candidates(&[R1, R3, P]),
            include_primary_if_replica_lag: candidates(&[R1, R3]),
            include_primary_if_replica_banned: candidates(&[R1, R3, P]),
            exclude_primary: candidates(&[R1, R3]),
            prefer_primary: candidates(&[R1, R3]),
        },
    }),
    case(Case {
        name: "three replicas and primary: banned, behind, caught up",
        request: READ_ONLY_WITH_LSN,
        targets: &[R1.banned(), R2.behind_lsn(), R3, P],
        expected: BySplit::all(candidates(&[R1, R3])),
    }),
    // Labels.
    case(Case {
        name: "no target labeled",
        request: WITH_LABEL,
        targets: &[R1, R2, P],
        expected: BySplit::all(error(Error::NoReplicaWithLabel)),
    }),
    case(Case {
        name: "no target labeled",
        request: READ_ONLY_WITH_LABEL,
        targets: &[R1, R2, P],
        expected: BySplit::all(error(Error::NoReplicaWithLabel)),
    }),
    case(Case {
        name: "no target labeled, no primary",
        request: WITH_LABEL,
        targets: &[R1, R2],
        expected: BySplit::all(error(Error::NoReplicaWithLabel)),
    }),
    case(Case {
        name: "no target labeled, no primary",
        request: READ_ONLY_WITH_LABEL,
        targets: &[R1, R2],
        expected: BySplit::all(error(Error::NoReplicaWithLabel)),
    }),
    // label_fallback = "any".
    case(Case {
        name: "no target labeled, fallback any",
        request: WITH_LABEL.with_config(LABEL_FALLBACK_ANY),
        targets: &[R1, R2, P],
        expected: BySplit {
            include_primary: candidates(&[R1, R2, P]),
            include_primary_if_replica_lag: candidates(&[R1, R2]),
            include_primary_if_replica_banned: candidates(&[R1, R2]),
            exclude_primary: candidates(&[R1, R2]),
            prefer_primary: candidates(&[R1, R2]),
        },
    }),
    case(Case {
        name: "no target labeled, fallback any",
        request: READ_ONLY_WITH_LABEL.with_config(LABEL_FALLBACK_ANY),
        targets: &[R1, R2, P],
        expected: BySplit::all(candidates(&[R1, R2])),
    }),
    case(Case {
        name: "label-required replica with other label, fallback any",
        request: READ_ONLY_WITH_LABEL.with_config(LABEL_FALLBACK_ANY),
        targets: &[R1.other_label().label_required(), R2, P],
        expected: BySplit::all(candidates(&[R1, R2])),
    }),
    case(Case {
        name: "one replica labeled, fallback any",
        request: WITH_LABEL.with_config(LABEL_FALLBACK_ANY),
        targets: &[R1.labeled(), R2, P],
        expected: BySplit::all(candidates(&[R1])),
    }),
    case(Case {
        name: "no target labeled, no primary, fallback any",
        request: READ_ONLY_WITH_LABEL.with_config(LABEL_FALLBACK_ANY),
        targets: &[R1, R2],
        expected: BySplit::all(candidates(&[R1, R2])),
    }),
    case(Case {
        name: "one replica labeled",
        request: WITH_LABEL,
        targets: &[R1.labeled(), R2, P],
        expected: BySplit::all(candidates(&[R1])),
    }),
    case(Case {
        name: "one replica labeled",
        request: READ_ONLY_WITH_LABEL,
        targets: &[R1.labeled(), R2, P],
        expected: BySplit::all(candidates(&[R1])),
    }),
    // TODO: Label requests use banned replicas, manual bans included.
    case(Case {
        name: "one replica labeled, banned",
        request: WITH_LABEL,
        targets: &[R1.labeled().banned(), R2, P],
        expected: BySplit::all(candidates(&[R1])),
    }),
    case(Case {
        name: "one replica labeled, banned",
        request: READ_ONLY_WITH_LABEL,
        targets: &[R1.labeled().banned(), R2, P],
        expected: BySplit::all(candidates(&[R1])),
    }),
    case(Case {
        name: "two replicas labeled, one banned",
        request: WITH_LABEL,
        targets: &[R1.labeled().banned(), R2.labeled(), P],
        expected: BySplit::all(candidates(&[R1, R2])),
    }),
    case(Case {
        name: "two replicas labeled, one banned",
        request: READ_ONLY_WITH_LABEL,
        targets: &[R1.labeled().banned(), R2.labeled(), P],
        expected: BySplit::all(candidates(&[R1, R2])),
    }),
    case(Case {
        name: "one replica and primary labeled",
        request: WITH_LABEL,
        targets: &[R1.labeled(), R2, P.labeled()],
        expected: BySplit {
            // TODO: should the split affect label selecting?
            include_primary: candidates(&[R1, P]),
            include_primary_if_replica_lag: candidates(&[R1]),
            include_primary_if_replica_banned: candidates(&[R1]),
            exclude_primary: candidates(&[R1]),
            prefer_primary: candidates(&[R1]),
        },
    }),
    case(Case {
        name: "one replica and primary labeled",
        request: READ_ONLY_WITH_LABEL,
        targets: &[R1.labeled(), R2, P.labeled()],
        expected: BySplit::all(candidates(&[R1])),
    }),
    // TODO: The banned replica stays a candidate next to a healthy labeled primary.
    // select doesn't check bans
    case(Case {
        name: "one replica and primary labeled, replica banned",
        request: WITH_LABEL,
        targets: &[R1.labeled().banned(), R2, P.labeled()],
        expected: BySplit {
            include_primary: candidates(&[R1, P]),
            include_primary_if_replica_lag: candidates(&[R1, P]),
            include_primary_if_replica_banned: candidates(&[R1, P]),
            exclude_primary: candidates(&[R1]),
            prefer_primary: candidates(&[R1, P]),
        },
    }),
    case(Case {
        name: "one replica and primary labeled, replica banned",
        request: READ_ONLY_WITH_LABEL,
        targets: &[R1.labeled().banned(), R2, P.labeled()],
        expected: BySplit {
            include_primary: candidates(&[R1, P]),
            include_primary_if_replica_lag: candidates(&[R1, P]),
            include_primary_if_replica_banned: candidates(&[R1, P]),
            exclude_primary: candidates(&[R1]),
            prefer_primary: candidates(&[R1, P]),
        },
    }),
    case(Case {
        name: "one replica and primary labeled, primary banned",
        request: WITH_LABEL,
        targets: &[R1.labeled(), R2, P.labeled().banned()],
        expected: BySplit {
            include_primary: candidates(&[R1, P]),
            include_primary_if_replica_lag: candidates(&[R1]),
            include_primary_if_replica_banned: candidates(&[R1]),
            exclude_primary: candidates(&[R1]),
            prefer_primary: candidates(&[R1]),
        },
    }),
    case(Case {
        name: "one replica and primary labeled, primary banned",
        request: READ_ONLY_WITH_LABEL,
        targets: &[R1.labeled(), R2, P.labeled().banned()],
        expected: BySplit::all(candidates(&[R1])),
    }),
    case(Case {
        name: "only primary labeled",
        request: WITH_LABEL,
        targets: &[R1, R2, P.labeled()],
        // TODO: ExcludePrimary reads from the primary when only the primary has the label.
        expected: BySplit::all(candidates(&[P])),
    }),
    case(Case {
        name: "only primary labeled",
        request: READ_ONLY_WITH_LABEL,
        targets: &[R1, R2, P.labeled()],
        expected: BySplit::all(candidates(&[P])),
    }),
    // TODO: A banned primary serves label requests when it is the only labeled target.
    case(Case {
        name: "only primary labeled, banned",
        request: WITH_LABEL,
        targets: &[R1, R2, P.labeled().banned()],
        expected: BySplit::all(candidates(&[P])),
    }),
    case(Case {
        name: "only primary labeled, banned",
        request: READ_ONLY_WITH_LABEL,
        targets: &[R1, R2, P.labeled().banned()],
        expected: BySplit::all(candidates(&[P])),
    }),
    case(Case {
        name: "primary only, labeled",
        request: WITH_LABEL,
        targets: &[P.labeled()],
        expected: BySplit::all(candidates(&[P])),
    }),
    case(Case {
        name: "primary only, labeled",
        request: READ_ONLY_WITH_LABEL,
        targets: &[P.labeled()],
        expected: BySplit::all(candidates(&[P])),
    }),
    case(Case {
        name: "one replica labeled, no primary",
        request: WITH_LABEL,
        targets: &[R1.labeled(), R2],
        expected: BySplit::all(candidates(&[R1])),
    }),
    case(Case {
        name: "one replica labeled, no primary",
        request: READ_ONLY_WITH_LABEL,
        targets: &[R1.labeled(), R2],
        expected: BySplit::all(candidates(&[R1])),
    }),
    case(Case {
        name: "label-required replica",
        request: WITH_LABEL,
        targets: &[R1.label_required(), R2, P],
        expected: BySplit::all(candidates(&[R1])),
    }),
    case(Case {
        name: "label-required replica",
        request: READ_ONLY_WITH_LABEL,
        targets: &[R1.label_required(), R2, P],
        expected: BySplit::all(candidates(&[R1])),
    }),
    case(Case {
        name: "label-required replica with other label",
        request: WITH_LABEL,
        targets: &[R1.other_label().label_required(), R2, P],
        expected: BySplit::all(error(Error::NoReplicaWithLabel)),
    }),
    case(Case {
        name: "label-required replica with other label",
        request: READ_ONLY_WITH_LABEL,
        targets: &[R1.other_label().label_required(), R2, P],
        expected: BySplit::all(error(Error::NoReplicaWithLabel)),
    }),
    case(Case {
        name: "label-required replica with other label, matching replica",
        request: WITH_LABEL,
        targets: &[R1.other_label().label_required(), R2.labeled(), P],
        expected: BySplit::all(candidates(&[R2])),
    }),
    case(Case {
        name: "replica with other label, matching replica",
        request: WITH_LABEL,
        targets: &[R1.other_label(), R2.labeled(), P],
        expected: BySplit::all(candidates(&[R2])),
    }),
    // Label requirements and resharding.
    case(Case {
        name: "label-required replica, request without label",
        request: READ,
        targets: &[R1.label_required(), R2, P],
        expected: BySplit {
            include_primary: candidates(&[R2, P]),
            include_primary_if_replica_lag: candidates(&[R2]),
            include_primary_if_replica_banned: candidates(&[R2]),
            exclude_primary: candidates(&[R2]),
            prefer_primary: candidates(&[R2]),
        },
    }),
    case(Case {
        name: "label-required replica, request without label",
        request: READ_ONLY,
        targets: &[R1.label_required(), R2, P],
        expected: BySplit::all(candidates(&[R2])),
    }),
    case(Case {
        name: "label-required replica with other label, request without label",
        request: READ,
        targets: &[R1.other_label().label_required(), R2, P],
        expected: BySplit {
            include_primary: candidates(&[R2, P]),
            include_primary_if_replica_lag: candidates(&[R2]),
            include_primary_if_replica_banned: candidates(&[R2]),
            exclude_primary: candidates(&[R2]),
            prefer_primary: candidates(&[R2]),
        },
    }),
    // TODO: ExcludePrimary reads from the primary when every replica is label-required.
    case(Case {
        name: "all replicas label-required, request without label",
        request: READ,
        targets: &[R1.label_required(), R2.label_required(), P],
        expected: BySplit::all(candidates(&[P])),
    }),
    case(Case {
        name: "all replicas label-required, request without label",
        request: READ_ONLY,
        targets: &[R1.label_required(), R2.label_required(), P],
        expected: BySplit::all(candidates(&[P])),
    }),
    case(Case {
        name: "all replicas label-required, no primary, request without label",
        request: READ,
        targets: &[R1.label_required(), R2.label_required()],
        expected: BySplit::all(error(Error::AllReplicasDown)),
    }),
    case(Case {
        name: "all replicas label-required, no primary, request without label",
        request: READ_ONLY,
        targets: &[R1.label_required(), R2.label_required()],
        expected: BySplit::all(error(Error::AllReplicasDown)),
    }),
    case(Case {
        name: "labeled replica, request without label",
        request: READ,
        targets: &[R1.labeled(), R2, P],
        expected: BySplit {
            include_primary: candidates(&[R1, R2, P]),
            include_primary_if_replica_lag: candidates(&[R1, R2]),
            include_primary_if_replica_banned: candidates(&[R1, R2]),
            exclude_primary: candidates(&[R1, R2]),
            prefer_primary: candidates(&[R1, R2]),
        },
    }),
    case(Case {
        name: "labeled replica, request without label",
        request: READ_ONLY,
        targets: &[R1.labeled(), R2, P],
        expected: BySplit::all(candidates(&[R1, R2])),
    }),
    case(Case {
        name: "resharding-only replica",
        request: READ,
        targets: &[R1.resharding_only(), R2, P],
        expected: BySplit {
            include_primary: candidates(&[R2, P]),
            include_primary_if_replica_lag: candidates(&[R2]),
            include_primary_if_replica_banned: candidates(&[R2]),
            exclude_primary: candidates(&[R2]),
            prefer_primary: candidates(&[R2]),
        },
    }),
    case(Case {
        name: "resharding-only replica",
        request: READ_ONLY,
        targets: &[R1.resharding_only(), R2, P],
        expected: BySplit::all(candidates(&[R2])),
    }),
    // TODO: ExcludePrimary reads from the primary when every replica is resharding-only.
    case(Case {
        name: "all replicas resharding-only",
        request: READ,
        targets: &[R1.resharding_only(), R2.resharding_only(), P],
        expected: BySplit::all(candidates(&[P])),
    }),
    case(Case {
        name: "all replicas resharding-only",
        request: READ_ONLY,
        targets: &[R1.resharding_only(), R2.resharding_only(), P],
        expected: BySplit::all(candidates(&[P])),
    }),
    case(Case {
        name: "all replicas resharding-only, no primary",
        request: READ,
        targets: &[R1.resharding_only(), R2.resharding_only()],
        expected: BySplit::all(error(Error::AllReplicasDown)),
    }),
    case(Case {
        name: "all replicas resharding-only, no primary",
        request: READ_ONLY,
        targets: &[R1.resharding_only(), R2.resharding_only()],
        expected: BySplit::all(error(Error::AllReplicasDown)),
    }),
    case(Case {
        name: "resharding-only replica, other replica banned",
        request: READ,
        targets: &[R1.resharding_only(), R2.banned(), P],
        expected: BySplit {
            include_primary: candidates(&[R2, P]),
            include_primary_if_replica_lag: candidates(&[R2, P]),
            include_primary_if_replica_banned: candidates(&[R2, P]),
            exclude_primary: candidates(&[R2]),
            prefer_primary: candidates(&[R2, P]),
        },
    }),
    case(Case {
        name: "resharding-only replica, other replica banned",
        request: READ_ONLY,
        targets: &[R1.resharding_only(), R2.banned(), P],
        expected: BySplit {
            include_primary: candidates(&[R2, P]),
            include_primary_if_replica_lag: candidates(&[R2, P]),
            include_primary_if_replica_banned: candidates(&[R2, P]),
            exclude_primary: candidates(&[R2]),
            prefer_primary: candidates(&[R2, P]),
        },
    }),
    // Bans, LSN and labels together.
    case(Case {
        name: "labeled: r1 banned, r2 behind",
        request: WITH_LSN_AND_LABEL,
        targets: &[R1.labeled().banned(), R2.labeled().behind_lsn(), R3, P],
        expected: BySplit::all(candidates(&[R1])),
    }),
    case(Case {
        name: "labeled: r1 banned, r2 behind",
        request: READ_ONLY_WITH_LSN_AND_LABEL,
        targets: &[R1.labeled().banned(), R2.labeled().behind_lsn(), R3, P],
        expected: BySplit::all(candidates(&[R1])),
    }),
    case(Case {
        name: "labeled: r1 banned and behind, r2 caught up",
        request: WITH_LSN_AND_LABEL,
        targets: &[R1.labeled().banned().behind_lsn(), R2.labeled(), R3, P],
        expected: BySplit::all(candidates(&[R2])),
    }),
    case(Case {
        name: "labeled: r1 banned and behind, r2 caught up",
        request: READ_ONLY_WITH_LSN_AND_LABEL,
        targets: &[R1.labeled().banned().behind_lsn(), R2.labeled(), R3, P],
        expected: BySplit::all(candidates(&[R2])),
    }),
    case(Case {
        name: "labeled: r1 banned and behind, nothing else labeled",
        request: WITH_LSN_AND_LABEL,
        targets: &[R1.labeled().banned().behind_lsn(), R2, P],
        expected: BySplit::all(error(Error::NoReplicaAtLsn)),
    }),
    case(Case {
        name: "labeled: r1 banned and behind, nothing else labeled",
        request: READ_ONLY_WITH_LSN_AND_LABEL,
        targets: &[R1.labeled().banned().behind_lsn(), R2, P],
        expected: BySplit::all(error(Error::NoReplicaAtLsn)),
    }),
    case(Case {
        name: "labeled: r1 behind, nothing else labeled",
        request: WITH_LSN_AND_LABEL,
        targets: &[R1.labeled().behind_lsn(), R2, P],
        expected: BySplit::all(error(Error::NoReplicaAtLsn)),
    }),
    case(Case {
        name: "labeled: r1 behind, nothing else labeled",
        request: READ_ONLY_WITH_LSN_AND_LABEL,
        targets: &[R1.labeled().behind_lsn(), R2, P],
        expected: BySplit::all(error(Error::NoReplicaAtLsn)),
    }),
    case(Case {
        name: "labeled: r1 banned, r2 behind, primary",
        request: WITH_LSN_AND_LABEL,
        targets: &[
            R1.labeled().banned(),
            R2.labeled().behind_lsn(),
            P.labeled(),
        ],
        expected: BySplit {
            include_primary: candidates(&[R1, P]),
            include_primary_if_replica_lag: candidates(&[R1, P]),
            include_primary_if_replica_banned: candidates(&[R1, P]),
            exclude_primary: candidates(&[R1]),
            prefer_primary: candidates(&[R1, P]),
        },
    }),
    case(Case {
        name: "labeled: r1 banned, r2 behind, primary",
        request: READ_ONLY_WITH_LSN_AND_LABEL,
        targets: &[
            R1.labeled().banned(),
            R2.labeled().behind_lsn(),
            P.labeled(),
        ],
        expected: BySplit {
            include_primary: candidates(&[R1, P]),
            include_primary_if_replica_lag: candidates(&[R1, P]),
            include_primary_if_replica_banned: candidates(&[R1, P]),
            exclude_primary: candidates(&[R1]),
            prefer_primary: candidates(&[R1, P]),
        },
    }),
    case(Case {
        name: "labeled: r1 and r2 behind, primary banned",
        request: WITH_LSN_AND_LABEL,
        targets: &[
            R1.labeled().behind_lsn(),
            R2.labeled().behind_lsn(),
            P.labeled().banned(),
        ],
        expected: BySplit::all(candidates(&[P])),
    }),
    case(Case {
        name: "labeled: r1 and r2 behind, primary banned",
        request: READ_ONLY_WITH_LSN_AND_LABEL,
        targets: &[
            R1.labeled().behind_lsn(),
            R2.labeled().behind_lsn(),
            P.labeled().banned(),
        ],
        expected: BySplit::all(candidates(&[P])),
    }),
    case(Case {
        name: "labeled: r1 and r2 behind, primary",
        request: WITH_LSN_AND_LABEL,
        targets: &[
            R1.labeled().behind_lsn(),
            R2.labeled().behind_lsn(),
            P.labeled(),
        ],
        expected: BySplit::all(candidates(&[P])),
    }),
    case(Case {
        name: "labeled: r1 and r2 behind, primary",
        request: READ_ONLY_WITH_LSN_AND_LABEL,
        targets: &[
            R1.labeled().behind_lsn(),
            R2.labeled().behind_lsn(),
            P.labeled(),
        ],
        expected: BySplit::all(candidates(&[P])),
    }),
    case(Case {
        name: "labeled: r1 banned, r2 behind, r3 caught up",
        request: WITH_LSN_AND_LABEL,
        targets: &[
            R1.labeled().banned(),
            R2.labeled().behind_lsn(),
            R3.labeled(),
            P,
        ],
        expected: BySplit::all(candidates(&[R1, R3])),
    }),
    case(Case {
        name: "labeled: r1 banned, r2 behind, r3 caught up",
        request: READ_ONLY_WITH_LSN_AND_LABEL,
        targets: &[
            R1.labeled().banned(),
            R2.labeled().behind_lsn(),
            R3.labeled(),
            P,
        ],
        expected: BySplit::all(candidates(&[R1, R3])),
    }),
    case(Case {
        name: "labeled: r1 behind, r2 banned, no primary",
        request: WITH_LSN_AND_LABEL,
        targets: &[R1.labeled().behind_lsn(), R2.labeled().banned()],
        expected: BySplit::all(candidates(&[R2])),
    }),
    case(Case {
        name: "labeled: r1 behind, r2 banned, no primary",
        request: READ_ONLY_WITH_LSN_AND_LABEL,
        targets: &[R1.labeled().behind_lsn(), R2.labeled().banned()],
        expected: BySplit::all(candidates(&[R2])),
    }),
    case(Case {
        name: "labeled: all replicas banned and behind, primary",
        request: WITH_LSN_AND_LABEL,
        targets: &[
            R1.labeled().banned().behind_lsn(),
            R2.labeled().banned().behind_lsn(),
            P.labeled(),
        ],
        expected: BySplit::all(candidates(&[P])),
    }),
    case(Case {
        name: "labeled: all replicas banned and behind, primary",
        request: READ_ONLY_WITH_LSN_AND_LABEL,
        targets: &[
            R1.labeled().banned().behind_lsn(),
            R2.labeled().banned().behind_lsn(),
            P.labeled(),
        ],
        expected: BySplit::all(candidates(&[P])),
    }),
    case(Case {
        name: "replica and primary, both behind",
        request: WITH_LSN,
        targets: &[R1.behind_lsn(), P.behind_lsn()],
        expected: BySplit::all(candidates(&[P])),
    }),
    // lsn_fallback = "error".
    case(Case {
        name: "primary only",
        request: WITH_LSN.with_config(LSN_FALLBACK_ERROR),
        targets: &[P],
        expected: BySplit::all(candidates(&[P])),
    }),
    case(Case {
        name: "two replicas, both behind, no primary",
        request: WITH_LSN.with_config(LSN_FALLBACK_ERROR),
        targets: &[R1.behind_lsn(), R2.behind_lsn()],
        expected: BySplit::all(error(Error::NoReplicaAtLsn)),
    }),
    case(Case {
        name: "two replicas and primary, one behind",
        request: WITH_LSN.with_config(LSN_FALLBACK_ERROR),
        targets: &[R1.behind_lsn(), R2, P],
        expected: BySplit {
            include_primary: candidates(&[R2, P]),
            include_primary_if_replica_lag: candidates(&[R2]),
            include_primary_if_replica_banned: candidates(&[R2]),
            exclude_primary: candidates(&[R2]),
            prefer_primary: candidates(&[R2]),
        },
    }),
    case(Case {
        name: "two replicas and primary, both behind",
        request: WITH_LSN.with_config(LSN_FALLBACK_ERROR),
        targets: &[R1.behind_lsn(), R2.behind_lsn(), P],
        expected: BySplit {
            include_primary: candidates(&[P]),
            include_primary_if_replica_lag: candidates(&[P]),
            include_primary_if_replica_banned: error(Error::NoReplicaAtLsn),
            exclude_primary: error(Error::NoReplicaAtLsn),
            prefer_primary: error(Error::NoReplicaAtLsn),
        },
    }),
    case(Case {
        name: "two replicas and primary, both behind",
        request: READ_ONLY_WITH_LSN.with_config(LSN_FALLBACK_ERROR),
        targets: &[R1.behind_lsn(), R2.behind_lsn(), P],
        expected: BySplit {
            include_primary: candidates(&[P]),
            include_primary_if_replica_lag: candidates(&[P]),
            include_primary_if_replica_banned: error(Error::NoReplicaAtLsn),
            exclude_primary: error(Error::NoReplicaAtLsn),
            prefer_primary: error(Error::NoReplicaAtLsn),
        },
    }),
    case(Case {
        name: "two replicas and primary, both banned and behind",
        request: WITH_LSN.with_config(LSN_FALLBACK_ERROR),
        targets: &[R1.banned().behind_lsn(), R2.banned().behind_lsn(), P],
        expected: BySplit {
            include_primary: candidates(&[P]),
            include_primary_if_replica_lag: candidates(&[P]),
            include_primary_if_replica_banned: error(Error::NoReplicaAtLsn),
            exclude_primary: error(Error::NoReplicaAtLsn),
            prefer_primary: error(Error::NoReplicaAtLsn),
        },
    }),
    case(Case {
        name: "labeled: r1 behind, nothing else labeled",
        request: WITH_LSN_AND_LABEL.with_config(LSN_FALLBACK_ERROR),
        targets: &[R1.labeled().behind_lsn(), R2, P],
        expected: BySplit::all(error(Error::NoReplicaAtLsn)),
    }),
    case(Case {
        name: "labeled: both replicas behind, labeled primary",
        request: WITH_LSN_AND_LABEL.with_config(LSN_FALLBACK_ERROR),
        targets: &[
            R1.labeled().behind_lsn(),
            R2.labeled().behind_lsn(),
            P.labeled(),
        ],
        expected: BySplit {
            include_primary: candidates(&[P]),
            include_primary_if_replica_lag: candidates(&[P]),
            include_primary_if_replica_banned: error(Error::NoReplicaAtLsn),
            exclude_primary: error(Error::NoReplicaAtLsn),
            prefer_primary: error(Error::NoReplicaAtLsn),
        },
    }),
    case(Case {
        name: "labeled: both replicas behind, labeled primary",
        request: READ_ONLY_WITH_LSN_AND_LABEL.with_config(LSN_FALLBACK_ERROR),
        targets: &[
            R1.labeled().behind_lsn(),
            R2.labeled().behind_lsn(),
            P.labeled(),
        ],
        expected: BySplit {
            include_primary: candidates(&[P]),
            include_primary_if_replica_lag: candidates(&[P]),
            include_primary_if_replica_banned: error(Error::NoReplicaAtLsn),
            exclude_primary: error(Error::NoReplicaAtLsn),
            prefer_primary: error(Error::NoReplicaAtLsn),
        },
    }),
    case(Case {
        name: "two replicas and primary, one banned at lsn, one behind",
        request: WITH_LSN.with_config(LSN_FALLBACK_ERROR),
        targets: &[R1.banned(), R2.behind_lsn(), P],
        expected: BySplit {
            include_primary: candidates(&[R1, P]),
            include_primary_if_replica_lag: candidates(&[R1, P]),
            include_primary_if_replica_banned: candidates(&[R1, P]),
            exclude_primary: candidates(&[R1]),
            prefer_primary: candidates(&[R1, P]),
        },
    }),
];

#[derive(Clone, Copy)]
enum Expected {
    Candidates(&'static [LbTargetSpec]),
    Error(Error),
}

#[derive(Debug, PartialEq)]
enum Outcome {
    Candidates(Vec<&'static str>),
    Error(Error),
}

impl Expected {
    fn outcome(&self) -> Outcome {
        match self {
            Self::Candidates(targets) => {
                Outcome::Candidates(sorted(targets.iter().map(|target| target.name).collect()))
            }
            Self::Error(err) => Outcome::Error(*err),
        }
    }
}

const fn candidates(targets: &'static [LbTargetSpec]) -> Expected {
    Expected::Candidates(targets)
}

const fn error(err: Error) -> Expected {
    Expected::Error(err)
}

struct BySplit {
    include_primary: Expected,
    include_primary_if_replica_lag: Expected,
    include_primary_if_replica_banned: Expected,
    exclude_primary: Expected,
    prefer_primary: Expected,
}

impl BySplit {
    /// Same result for every read/write split.
    const fn all(expected: Expected) -> Self {
        Self {
            include_primary: expected,
            include_primary_if_replica_lag: expected,
            include_primary_if_replica_banned: expected,
            exclude_primary: expected,
            prefer_primary: expected,
        }
    }

    #[allow(deprecated)]
    fn by_split(&self) -> [(ReadWriteSplit, &Expected); 5] {
        [
            (IncludePrimary, &self.include_primary),
            (
                IncludePrimaryIfReplicaLag,
                &self.include_primary_if_replica_lag,
            ),
            (
                IncludePrimaryIfReplicaBanned,
                &self.include_primary_if_replica_banned,
            ),
            (ExcludePrimary, &self.exclude_primary),
            (PreferPrimary, &self.prefer_primary),
        ]
    }
}

struct Case {
    name: &'static str,
    request: LbRequestSpec,
    targets: &'static [LbTargetSpec],
    expected: BySplit,
}

struct LocatedCase {
    case: Case,
    location: &'static Location<'static>,
}

#[track_caller]
const fn case(case: Case) -> LocatedCase {
    LocatedCase {
        case,
        location: Location::caller(),
    }
}

fn names(lb: &LoadBalancer, specs: &[LbTargetSpec], selected: &[&Target]) -> Vec<&'static str> {
    sorted(
        selected
            .iter()
            .map(|selected| {
                let idx = lb
                    .targets
                    .iter()
                    .position(|target| std::ptr::eq(target, *selected))
                    .expect("selected target belongs to the load balancer");
                specs[idx].name
            })
            .collect(),
    )
}

fn sorted(mut names: Vec<&'static str>) -> Vec<&'static str> {
    names.sort_unstable();
    names
}

#[tokio::test]
async fn test_select_cases() {
    let mut failures = 0;

    for LocatedCase { case, location } in CASES {
        let route = case.request.route();
        let request = LbRequest::new(
            Default::default(),
            &route,
            case.request.read_only,
            Instant::now(),
        );

        for (rw_split, expected) in case.expected.by_split() {
            let lb = LoadBalancer {
                targets: case.targets.iter().map(target).collect(),
                rw_split,
                config: case.request.config,
                ..Default::default()
            };

            let actual = match lb.select(&request).await {
                Ok(selected) => Outcome::Candidates(names(&lb, case.targets, &selected.candidates)),
                Err(err) => Outcome::Error(err),
            };
            let expected = expected.outcome();

            if actual != expected {
                failures += 1;
                eprintln!(
                    "{location}: {}, {rw_split}: expected {expected:?}, got {actual:?}",
                    case.name
                );
            }
        }
    }

    assert_eq!(failures, 0, "select cases failed");
}
