use std::panic::Location;

use super::*;

use ReadWriteSplit::*;

const R1: Spec = Spec::new("r1", Role::Replica);
const R2: Spec = Spec::new("r2", Role::Replica);
const R3: Spec = Spec::new("r3", Role::Replica);
const P: Spec = Spec::new("p", Role::Primary);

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
        expected: BySplit::all(candidates(&["p"])),
    }),
    case(Case {
        name: "primary only",
        request: READ_ONLY,
        targets: &[P],
        expected: BySplit::all(candidates(&["p"])),
    }),
    case(Case {
        name: "primary only, banned",
        request: READ,
        targets: &[P.banned()],
        expected: BySplit::all(candidates(&["p"])),
    }),
    case(Case {
        name: "primary only, banned",
        request: READ_ONLY,
        targets: &[P.banned()],
        expected: BySplit::all(candidates(&["p"])),
    }),
    case(Case {
        name: "one replica, no primary",
        request: READ,
        targets: &[R1],
        expected: BySplit::all(candidates(&["r1"])),
    }),
    case(Case {
        name: "one replica, no primary",
        request: READ_ONLY,
        targets: &[R1],
        expected: BySplit::all(candidates(&["r1"])),
    }),
    case(Case {
        name: "one replica banned, no primary",
        request: READ,
        targets: &[R1.banned()],
        expected: BySplit::all(candidates(&["r1"])),
    }),
    case(Case {
        name: "one replica banned, no primary",
        request: READ_ONLY,
        targets: &[R1.banned()],
        expected: BySplit::all(candidates(&["r1"])),
    }),
    case(Case {
        name: "two replicas, no primary",
        request: READ,
        targets: &[R1, R2],
        expected: BySplit::all(candidates(&["r1", "r2"])),
    }),
    case(Case {
        name: "two replicas, no primary",
        request: READ_ONLY,
        targets: &[R1, R2],
        expected: BySplit::all(candidates(&["r1", "r2"])),
    }),
    case(Case {
        name: "two replicas, one banned, no primary",
        request: READ,
        targets: &[R1.banned(), R2],
        expected: BySplit::all(candidates(&["r1", "r2"])),
    }),
    case(Case {
        name: "two replicas, one banned, no primary",
        request: READ_ONLY,
        targets: &[R1.banned(), R2],
        expected: BySplit::all(candidates(&["r1", "r2"])),
    }),
    case(Case {
        name: "two replicas, both banned, no primary",
        request: READ,
        targets: &[R1.banned(), R2.banned()],
        expected: BySplit::all(candidates(&["r1", "r2"])),
    }),
    case(Case {
        name: "two replicas, both banned, no primary",
        request: READ_ONLY,
        targets: &[R1.banned(), R2.banned()],
        expected: BySplit::all(candidates(&["r1", "r2"])),
    }),
    case(Case {
        name: "one replica and primary",
        request: READ,
        targets: &[R1, P],
        expected: BySplit {
            include_primary: candidates(&["r1", "p"]),
            include_primary_if_replica_lag: candidates(&["r1"]),
            include_primary_if_replica_banned: candidates(&["r1"]),
            exclude_primary: candidates(&["r1"]),
            // TODO: this is strange, but this is handled in the get_internal's caller
            prefer_primary: candidates(&["r1"]),
        },
    }),
    case(Case {
        name: "one replica and primary",
        request: READ_ONLY,
        targets: &[R1, P],
        expected: BySplit::all(candidates(&["r1"])),
    }),
    case(Case {
        name: "one replica banned and primary",
        request: READ,
        targets: &[R1.banned(), P],
        expected: BySplit {
            include_primary: candidates(&["r1", "p"]),
            include_primary_if_replica_lag: candidates(&["r1", "p"]),
            include_primary_if_replica_banned: candidates(&["r1", "p"]),
            exclude_primary: candidates(&["r1"]),
            prefer_primary: candidates(&["r1", "p"]),
        },
    }),
    case(Case {
        name: "one replica banned and primary",
        request: READ_ONLY,
        targets: &[R1.banned(), P],
        expected: BySplit {
            include_primary: candidates(&["r1", "p"]),
            include_primary_if_replica_lag: candidates(&["r1", "p"]),
            include_primary_if_replica_banned: candidates(&["r1", "p"]),
            exclude_primary: candidates(&["r1"]),
            prefer_primary: candidates(&["r1", "p"]),
        },
    }),
    case(Case {
        name: "one replica and primary banned",
        request: READ,
        targets: &[R1, P.banned()],
        expected: BySplit {
            include_primary: candidates(&["r1", "p"]),
            include_primary_if_replica_lag: candidates(&["r1"]),
            include_primary_if_replica_banned: candidates(&["r1"]),
            exclude_primary: candidates(&["r1"]),
            prefer_primary: candidates(&["r1"]),
        },
    }),
    case(Case {
        name: "one replica and primary banned",
        request: READ_ONLY,
        targets: &[R1, P.banned()],
        expected: BySplit::all(candidates(&["r1"])),
    }),
    case(Case {
        name: "one replica and primary, both banned",
        request: READ,
        targets: &[R1.banned(), P.banned()],
        expected: BySplit {
            include_primary: candidates(&["r1", "p"]),
            include_primary_if_replica_lag: candidates(&["r1", "p"]),
            include_primary_if_replica_banned: candidates(&["r1", "p"]),
            exclude_primary: candidates(&["r1"]),
            prefer_primary: candidates(&["r1", "p"]),
        },
    }),
    case(Case {
        name: "one replica and primary, both banned",
        request: READ_ONLY,
        targets: &[R1.banned(), P.banned()],
        expected: BySplit {
            include_primary: candidates(&["r1", "p"]),
            include_primary_if_replica_lag: candidates(&["r1", "p"]),
            include_primary_if_replica_banned: candidates(&["r1", "p"]),
            exclude_primary: candidates(&["r1"]),
            prefer_primary: candidates(&["r1", "p"]),
        },
    }),
    case(Case {
        name: "two replicas and primary",
        request: READ,
        targets: &[R1, R2, P],
        expected: BySplit {
            include_primary: candidates(&["r1", "r2", "p"]),
            include_primary_if_replica_lag: candidates(&["r1", "r2"]),
            include_primary_if_replica_banned: candidates(&["r1", "r2"]),
            exclude_primary: candidates(&["r1", "r2"]),
            prefer_primary: candidates(&["r1", "r2"]),
        },
    }),
    case(Case {
        name: "two replicas and primary",
        request: READ_ONLY,
        targets: &[R1, R2, P],
        expected: BySplit::all(candidates(&["r1", "r2"])),
    }),
    // TODO: IncludePrimaryIfReplicaBanned adds the primary next to a working replica.
    // This probably should be configurable
    case(Case {
        name: "two replicas and primary, one replica banned",
        request: READ,
        targets: &[R1.banned(), R2, P],
        expected: BySplit {
            include_primary: candidates(&["r1", "r2", "p"]),
            include_primary_if_replica_lag: candidates(&["r1", "r2"]),
            include_primary_if_replica_banned: candidates(&["r1", "r2", "p"]),
            exclude_primary: candidates(&["r1", "r2"]),
            prefer_primary: candidates(&["r1", "r2"]),
        },
    }),
    case(Case {
        name: "two replicas and primary, one replica banned",
        request: READ_ONLY,
        targets: &[R1.banned(), R2, P],
        // TODO: replica banned, but READ_ONLY causes to ignore primary actually
        expected: BySplit::all(candidates(&["r1", "r2"])),
    }),
    case(Case {
        name: "two replicas and primary, both replicas banned",
        request: READ,
        targets: &[R1.banned(), R2.banned(), P],
        expected: BySplit {
            include_primary: candidates(&["r1", "r2", "p"]),
            include_primary_if_replica_lag: candidates(&["r1", "r2", "p"]),
            include_primary_if_replica_banned: candidates(&["r1", "r2", "p"]),
            exclude_primary: candidates(&["r1", "r2"]),
            prefer_primary: candidates(&["r1", "r2", "p"]),
        },
    }),
    case(Case {
        name: "two replicas and primary, both replicas banned",
        request: READ_ONLY,
        targets: &[R1.banned(), R2.banned(), P],
        expected: BySplit {
            include_primary: candidates(&["r1", "r2", "p"]),
            // TODO: there is no proper distinction between ban and replica_lag for now
            include_primary_if_replica_lag: candidates(&["r1", "r2", "p"]),
            include_primary_if_replica_banned: candidates(&["r1", "r2", "p"]),
            exclude_primary: candidates(&["r1", "r2"]),
            prefer_primary: candidates(&["r1", "r2", "p"]),
        },
    }),
    case(Case {
        name: "two replicas and primary, primary banned",
        request: READ,
        targets: &[R1, R2, P.banned()],
        expected: BySplit {
            include_primary: candidates(&["r1", "r2", "p"]),
            include_primary_if_replica_lag: candidates(&["r1", "r2"]),
            include_primary_if_replica_banned: candidates(&["r1", "r2"]),
            exclude_primary: candidates(&["r1", "r2"]),
            prefer_primary: candidates(&["r1", "r2"]),
        },
    }),
    case(Case {
        name: "two replicas and primary, primary banned",
        request: READ_ONLY,
        targets: &[R1, R2, P.banned()],
        expected: BySplit::all(candidates(&["r1", "r2"])),
    }),
    case(Case {
        name: "two replicas and primary, everything banned",
        request: READ,
        targets: &[R1.banned(), R2.banned(), P.banned()],
        expected: BySplit {
            include_primary: candidates(&["r1", "r2", "p"]),
            include_primary_if_replica_lag: candidates(&["r1", "r2", "p"]),
            include_primary_if_replica_banned: candidates(&["r1", "r2", "p"]),
            exclude_primary: candidates(&["r1", "r2"]),
            prefer_primary: candidates(&["r1", "r2", "p"]),
        },
    }),
    case(Case {
        name: "two replicas and primary, everything banned",
        request: READ_ONLY,
        targets: &[R1.banned(), R2.banned(), P.banned()],
        expected: BySplit {
            include_primary: candidates(&["r1", "r2", "p"]),
            include_primary_if_replica_lag: candidates(&["r1", "r2", "p"]),
            include_primary_if_replica_banned: candidates(&["r1", "r2", "p"]),
            exclude_primary: candidates(&["r1", "r2"]),
            prefer_primary: candidates(&["r1", "r2", "p"]),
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
        expected: BySplit::all(candidates(&["p"])),
    }),
    case(Case {
        name: "primary only",
        request: READ_ONLY_WITH_LSN,
        targets: &[P],
        expected: BySplit::all(candidates(&["p"])),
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
        expected: BySplit::all(candidates(&["r2"])),
    }),
    case(Case {
        name: "two replicas, one behind, no primary",
        request: READ_ONLY_WITH_LSN,
        targets: &[R1.behind_lsn(), R2],
        expected: BySplit::all(candidates(&["r2"])),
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
        expected: BySplit::all(candidates(&["p"])),
    }),
    case(Case {
        name: "one replica behind and primary",
        request: READ_ONLY_WITH_LSN,
        targets: &[R1.behind_lsn(), P],
        expected: BySplit::all(candidates(&["p"])),
    }),
    case(Case {
        name: "one replica behind and primary banned",
        request: WITH_LSN,
        targets: &[R1.behind_lsn(), P.banned()],
        expected: BySplit::all(candidates(&["p"])),
    }),
    case(Case {
        name: "one replica behind and primary banned",
        request: READ_ONLY_WITH_LSN,
        targets: &[R1.behind_lsn(), P.banned()],
        expected: BySplit::all(candidates(&["p"])),
    }),
    case(Case {
        name: "two replicas and primary, one behind",
        request: WITH_LSN,
        targets: &[R1.behind_lsn(), R2, P],
        expected: BySplit {
            include_primary: candidates(&["r2", "p"]),
            // TODO: should include primary, right?
            include_primary_if_replica_lag: candidates(&["r2"]),
            include_primary_if_replica_banned: candidates(&["r2"]),
            exclude_primary: candidates(&["r2"]),
            prefer_primary: candidates(&["r2"]),
        },
    }),
    case(Case {
        name: "two replicas and primary, one behind",
        request: READ_ONLY_WITH_LSN,
        targets: &[R1.behind_lsn(), R2, P],
        // TODO: should include primary in some cases, right?
        expected: BySplit::all(candidates(&["r2"])),
    }),
    case(Case {
        name: "two replicas and primary, both behind",
        request: WITH_LSN,
        targets: &[R1.behind_lsn(), R2.behind_lsn(), P],
        // TODO: ExcludePrimary reads from the primary when every replica is behind the LSN.
        expected: BySplit::all(candidates(&["p"])),
    }),
    case(Case {
        name: "two replicas and primary, both behind",
        request: READ_ONLY_WITH_LSN,
        targets: &[R1.behind_lsn(), R2.behind_lsn(), P],
        // TODO: ExcludePrimary reads from the primary when every replica is behind the LSN.
        expected: BySplit::all(candidates(&["p"])),
    }),
    case(Case {
        name: "two replicas and primary, both behind, primary banned",
        request: WITH_LSN,
        targets: &[R1.behind_lsn(), R2.behind_lsn(), P.banned()],
        expected: BySplit::all(candidates(&["p"])),
    }),
    case(Case {
        name: "two replicas and primary, both behind, primary banned",
        request: READ_ONLY_WITH_LSN,
        targets: &[R1.behind_lsn(), R2.behind_lsn(), P.banned()],
        expected: BySplit::all(candidates(&["p"])),
    }),
    case(Case {
        name: "two replicas and primary, one banned, one behind",
        request: WITH_LSN,
        targets: &[R1.banned(), R2.behind_lsn(), P],
        expected: BySplit {
            include_primary: candidates(&["r1", "p"]),
            include_primary_if_replica_lag: candidates(&["r1", "p"]),
            include_primary_if_replica_banned: candidates(&["r1", "p"]),
            exclude_primary: candidates(&["r1"]),
            prefer_primary: candidates(&["r1", "p"]),
        },
    }),
    case(Case {
        name: "two replicas and primary, one banned, one behind",
        request: READ_ONLY_WITH_LSN,
        targets: &[R1.banned(), R2.behind_lsn(), P],
        expected: BySplit {
            include_primary: candidates(&["r1", "p"]),
            include_primary_if_replica_lag: candidates(&["r1", "p"]),
            include_primary_if_replica_banned: candidates(&["r1", "p"]),
            exclude_primary: candidates(&["r1"]),
            prefer_primary: candidates(&["r1", "p"]),
        },
    }),
    case(Case {
        name: "two replicas and primary, one banned and behind, one caught up",
        request: WITH_LSN,
        targets: &[R1.banned().behind_lsn(), R2, P],
        expected: BySplit {
            include_primary: candidates(&["r2", "p"]),
            // TODO: one replica lagged, but we don't add primary
            include_primary_if_replica_lag: candidates(&["r2"]),
            include_primary_if_replica_banned: candidates(&["r2"]),
            exclude_primary: candidates(&["r2"]),
            prefer_primary: candidates(&["r2"]),
        },
    }),
    case(Case {
        name: "two replicas and primary, one banned and behind, one caught up",
        request: READ_ONLY_WITH_LSN,
        targets: &[R1.banned().behind_lsn(), R2, P],
        expected: BySplit::all(candidates(&["r2"])),
    }),
    case(Case {
        name: "two replicas and primary, both banned and behind",
        request: WITH_LSN,
        targets: &[R1.banned().behind_lsn(), R2.banned().behind_lsn(), P],
        expected: BySplit::all(candidates(&["p"])),
    }),
    case(Case {
        name: "two replicas and primary, both banned and behind",
        request: READ_ONLY_WITH_LSN,
        targets: &[R1.banned().behind_lsn(), R2.banned().behind_lsn(), P],
        expected: BySplit::all(candidates(&["p"])),
    }),
    case(Case {
        name: "three replicas and primary: banned, behind, caught up",
        request: WITH_LSN,
        targets: &[R1.banned(), R2.behind_lsn(), R3, P],
        expected: BySplit {
            include_primary: candidates(&["r1", "r3", "p"]),
            include_primary_if_replica_lag: candidates(&["r1", "r3"]),
            include_primary_if_replica_banned: candidates(&["r1", "r3", "p"]),
            exclude_primary: candidates(&["r1", "r3"]),
            prefer_primary: candidates(&["r1", "r3"]),
        },
    }),
    case(Case {
        name: "three replicas and primary: banned, behind, caught up",
        request: READ_ONLY_WITH_LSN,
        targets: &[R1.banned(), R2.behind_lsn(), R3, P],
        expected: BySplit::all(candidates(&["r1", "r3"])),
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
            include_primary: candidates(&["r1", "r2", "p"]),
            include_primary_if_replica_lag: candidates(&["r1", "r2"]),
            include_primary_if_replica_banned: candidates(&["r1", "r2"]),
            exclude_primary: candidates(&["r1", "r2"]),
            prefer_primary: candidates(&["r1", "r2"]),
        },
    }),
    case(Case {
        name: "no target labeled, fallback any",
        request: READ_ONLY_WITH_LABEL.with_config(LABEL_FALLBACK_ANY),
        targets: &[R1, R2, P],
        expected: BySplit::all(candidates(&["r1", "r2"])),
    }),
    case(Case {
        name: "label-required replica with other label, fallback any",
        request: READ_ONLY_WITH_LABEL.with_config(LABEL_FALLBACK_ANY),
        targets: &[R1.other_label().label_required(), R2, P],
        expected: BySplit::all(candidates(&["r1", "r2"])),
    }),
    case(Case {
        name: "one replica labeled, fallback any",
        request: WITH_LABEL.with_config(LABEL_FALLBACK_ANY),
        targets: &[R1.labeled(), R2, P],
        expected: BySplit::all(candidates(&["r1"])),
    }),
    case(Case {
        name: "no target labeled, no primary, fallback any",
        request: READ_ONLY_WITH_LABEL.with_config(LABEL_FALLBACK_ANY),
        targets: &[R1, R2],
        expected: BySplit::all(candidates(&["r1", "r2"])),
    }),
    case(Case {
        name: "one replica labeled",
        request: WITH_LABEL,
        targets: &[R1.labeled(), R2, P],
        expected: BySplit::all(candidates(&["r1"])),
    }),
    case(Case {
        name: "one replica labeled",
        request: READ_ONLY_WITH_LABEL,
        targets: &[R1.labeled(), R2, P],
        expected: BySplit::all(candidates(&["r1"])),
    }),
    // TODO: Label requests use banned replicas, manual bans included.
    case(Case {
        name: "one replica labeled, banned",
        request: WITH_LABEL,
        targets: &[R1.labeled().banned(), R2, P],
        expected: BySplit::all(candidates(&["r1"])),
    }),
    case(Case {
        name: "one replica labeled, banned",
        request: READ_ONLY_WITH_LABEL,
        targets: &[R1.labeled().banned(), R2, P],
        expected: BySplit::all(candidates(&["r1"])),
    }),
    case(Case {
        name: "two replicas labeled, one banned",
        request: WITH_LABEL,
        targets: &[R1.labeled().banned(), R2.labeled(), P],
        expected: BySplit::all(candidates(&["r1", "r2"])),
    }),
    case(Case {
        name: "two replicas labeled, one banned",
        request: READ_ONLY_WITH_LABEL,
        targets: &[R1.labeled().banned(), R2.labeled(), P],
        expected: BySplit::all(candidates(&["r1", "r2"])),
    }),
    case(Case {
        name: "one replica and primary labeled",
        request: WITH_LABEL,
        targets: &[R1.labeled(), R2, P.labeled()],
        expected: BySplit {
            // TODO: should the split affect label selecting?
            include_primary: candidates(&["r1", "p"]),
            include_primary_if_replica_lag: candidates(&["r1"]),
            include_primary_if_replica_banned: candidates(&["r1"]),
            exclude_primary: candidates(&["r1"]),
            prefer_primary: candidates(&["r1"]),
        },
    }),
    case(Case {
        name: "one replica and primary labeled",
        request: READ_ONLY_WITH_LABEL,
        targets: &[R1.labeled(), R2, P.labeled()],
        expected: BySplit::all(candidates(&["r1"])),
    }),
    // TODO: The banned replica stays a candidate next to a healthy labeled primary.
    // select doesn't check bans
    case(Case {
        name: "one replica and primary labeled, replica banned",
        request: WITH_LABEL,
        targets: &[R1.labeled().banned(), R2, P.labeled()],
        expected: BySplit {
            include_primary: candidates(&["r1", "p"]),
            include_primary_if_replica_lag: candidates(&["r1", "p"]),
            include_primary_if_replica_banned: candidates(&["r1", "p"]),
            exclude_primary: candidates(&["r1"]),
            prefer_primary: candidates(&["r1", "p"]),
        },
    }),
    case(Case {
        name: "one replica and primary labeled, replica banned",
        request: READ_ONLY_WITH_LABEL,
        targets: &[R1.labeled().banned(), R2, P.labeled()],
        expected: BySplit {
            include_primary: candidates(&["r1", "p"]),
            include_primary_if_replica_lag: candidates(&["r1", "p"]),
            include_primary_if_replica_banned: candidates(&["r1", "p"]),
            exclude_primary: candidates(&["r1"]),
            prefer_primary: candidates(&["r1", "p"]),
        },
    }),
    case(Case {
        name: "one replica and primary labeled, primary banned",
        request: WITH_LABEL,
        targets: &[R1.labeled(), R2, P.labeled().banned()],
        expected: BySplit {
            include_primary: candidates(&["r1", "p"]),
            include_primary_if_replica_lag: candidates(&["r1"]),
            include_primary_if_replica_banned: candidates(&["r1"]),
            exclude_primary: candidates(&["r1"]),
            prefer_primary: candidates(&["r1"]),
        },
    }),
    case(Case {
        name: "one replica and primary labeled, primary banned",
        request: READ_ONLY_WITH_LABEL,
        targets: &[R1.labeled(), R2, P.labeled().banned()],
        expected: BySplit::all(candidates(&["r1"])),
    }),
    case(Case {
        name: "only primary labeled",
        request: WITH_LABEL,
        targets: &[R1, R2, P.labeled()],
        // TODO: ExcludePrimary reads from the primary when only the primary has the label.
        expected: BySplit::all(candidates(&["p"])),
    }),
    case(Case {
        name: "only primary labeled",
        request: READ_ONLY_WITH_LABEL,
        targets: &[R1, R2, P.labeled()],
        expected: BySplit::all(candidates(&["p"])),
    }),
    // TODO: A banned primary serves label requests when it is the only labeled target.
    case(Case {
        name: "only primary labeled, banned",
        request: WITH_LABEL,
        targets: &[R1, R2, P.labeled().banned()],
        expected: BySplit::all(candidates(&["p"])),
    }),
    case(Case {
        name: "only primary labeled, banned",
        request: READ_ONLY_WITH_LABEL,
        targets: &[R1, R2, P.labeled().banned()],
        expected: BySplit::all(candidates(&["p"])),
    }),
    case(Case {
        name: "primary only, labeled",
        request: WITH_LABEL,
        targets: &[P.labeled()],
        expected: BySplit::all(candidates(&["p"])),
    }),
    case(Case {
        name: "primary only, labeled",
        request: READ_ONLY_WITH_LABEL,
        targets: &[P.labeled()],
        expected: BySplit::all(candidates(&["p"])),
    }),
    case(Case {
        name: "one replica labeled, no primary",
        request: WITH_LABEL,
        targets: &[R1.labeled(), R2],
        expected: BySplit::all(candidates(&["r1"])),
    }),
    case(Case {
        name: "one replica labeled, no primary",
        request: READ_ONLY_WITH_LABEL,
        targets: &[R1.labeled(), R2],
        expected: BySplit::all(candidates(&["r1"])),
    }),
    case(Case {
        name: "label-required replica",
        request: WITH_LABEL,
        targets: &[R1.label_required(), R2, P],
        expected: BySplit::all(candidates(&["r1"])),
    }),
    case(Case {
        name: "label-required replica",
        request: READ_ONLY_WITH_LABEL,
        targets: &[R1.label_required(), R2, P],
        expected: BySplit::all(candidates(&["r1"])),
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
        expected: BySplit::all(candidates(&["r2"])),
    }),
    case(Case {
        name: "replica with other label, matching replica",
        request: WITH_LABEL,
        targets: &[R1.other_label(), R2.labeled(), P],
        expected: BySplit::all(candidates(&["r2"])),
    }),
    // Label requirements and resharding.
    case(Case {
        name: "label-required replica, request without label",
        request: READ,
        targets: &[R1.label_required(), R2, P],
        expected: BySplit {
            include_primary: candidates(&["r2", "p"]),
            include_primary_if_replica_lag: candidates(&["r2"]),
            include_primary_if_replica_banned: candidates(&["r2"]),
            exclude_primary: candidates(&["r2"]),
            prefer_primary: candidates(&["r2"]),
        },
    }),
    case(Case {
        name: "label-required replica, request without label",
        request: READ_ONLY,
        targets: &[R1.label_required(), R2, P],
        expected: BySplit::all(candidates(&["r2"])),
    }),
    case(Case {
        name: "label-required replica with other label, request without label",
        request: READ,
        targets: &[R1.other_label().label_required(), R2, P],
        expected: BySplit {
            include_primary: candidates(&["r2", "p"]),
            include_primary_if_replica_lag: candidates(&["r2"]),
            include_primary_if_replica_banned: candidates(&["r2"]),
            exclude_primary: candidates(&["r2"]),
            prefer_primary: candidates(&["r2"]),
        },
    }),
    // TODO: ExcludePrimary reads from the primary when every replica is label-required.
    case(Case {
        name: "all replicas label-required, request without label",
        request: READ,
        targets: &[R1.label_required(), R2.label_required(), P],
        expected: BySplit::all(candidates(&["p"])),
    }),
    case(Case {
        name: "all replicas label-required, request without label",
        request: READ_ONLY,
        targets: &[R1.label_required(), R2.label_required(), P],
        expected: BySplit::all(candidates(&["p"])),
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
            include_primary: candidates(&["r1", "r2", "p"]),
            include_primary_if_replica_lag: candidates(&["r1", "r2"]),
            include_primary_if_replica_banned: candidates(&["r1", "r2"]),
            exclude_primary: candidates(&["r1", "r2"]),
            prefer_primary: candidates(&["r1", "r2"]),
        },
    }),
    case(Case {
        name: "labeled replica, request without label",
        request: READ_ONLY,
        targets: &[R1.labeled(), R2, P],
        expected: BySplit::all(candidates(&["r1", "r2"])),
    }),
    case(Case {
        name: "resharding-only replica",
        request: READ,
        targets: &[R1.resharding_only(), R2, P],
        expected: BySplit {
            include_primary: candidates(&["r2", "p"]),
            include_primary_if_replica_lag: candidates(&["r2"]),
            include_primary_if_replica_banned: candidates(&["r2"]),
            exclude_primary: candidates(&["r2"]),
            prefer_primary: candidates(&["r2"]),
        },
    }),
    case(Case {
        name: "resharding-only replica",
        request: READ_ONLY,
        targets: &[R1.resharding_only(), R2, P],
        expected: BySplit::all(candidates(&["r2"])),
    }),
    // TODO: ExcludePrimary reads from the primary when every replica is resharding-only.
    case(Case {
        name: "all replicas resharding-only",
        request: READ,
        targets: &[R1.resharding_only(), R2.resharding_only(), P],
        expected: BySplit::all(candidates(&["p"])),
    }),
    case(Case {
        name: "all replicas resharding-only",
        request: READ_ONLY,
        targets: &[R1.resharding_only(), R2.resharding_only(), P],
        expected: BySplit::all(candidates(&["p"])),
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
            include_primary: candidates(&["r2", "p"]),
            include_primary_if_replica_lag: candidates(&["r2", "p"]),
            include_primary_if_replica_banned: candidates(&["r2", "p"]),
            exclude_primary: candidates(&["r2"]),
            prefer_primary: candidates(&["r2", "p"]),
        },
    }),
    case(Case {
        name: "resharding-only replica, other replica banned",
        request: READ_ONLY,
        targets: &[R1.resharding_only(), R2.banned(), P],
        expected: BySplit {
            include_primary: candidates(&["r2", "p"]),
            include_primary_if_replica_lag: candidates(&["r2", "p"]),
            include_primary_if_replica_banned: candidates(&["r2", "p"]),
            exclude_primary: candidates(&["r2"]),
            prefer_primary: candidates(&["r2", "p"]),
        },
    }),
    // Bans, LSN and labels together.
    case(Case {
        name: "labeled: r1 banned, r2 behind",
        request: WITH_LSN_AND_LABEL,
        targets: &[R1.labeled().banned(), R2.labeled().behind_lsn(), R3, P],
        expected: BySplit::all(candidates(&["r1"])),
    }),
    case(Case {
        name: "labeled: r1 banned, r2 behind",
        request: READ_ONLY_WITH_LSN_AND_LABEL,
        targets: &[R1.labeled().banned(), R2.labeled().behind_lsn(), R3, P],
        expected: BySplit::all(candidates(&["r1"])),
    }),
    case(Case {
        name: "labeled: r1 banned and behind, r2 caught up",
        request: WITH_LSN_AND_LABEL,
        targets: &[R1.labeled().banned().behind_lsn(), R2.labeled(), R3, P],
        expected: BySplit::all(candidates(&["r2"])),
    }),
    case(Case {
        name: "labeled: r1 banned and behind, r2 caught up",
        request: READ_ONLY_WITH_LSN_AND_LABEL,
        targets: &[R1.labeled().banned().behind_lsn(), R2.labeled(), R3, P],
        expected: BySplit::all(candidates(&["r2"])),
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
            include_primary: candidates(&["r1", "p"]),
            include_primary_if_replica_lag: candidates(&["r1", "p"]),
            include_primary_if_replica_banned: candidates(&["r1", "p"]),
            exclude_primary: candidates(&["r1"]),
            prefer_primary: candidates(&["r1", "p"]),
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
            include_primary: candidates(&["r1", "p"]),
            include_primary_if_replica_lag: candidates(&["r1", "p"]),
            include_primary_if_replica_banned: candidates(&["r1", "p"]),
            exclude_primary: candidates(&["r1"]),
            prefer_primary: candidates(&["r1", "p"]),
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
        expected: BySplit::all(candidates(&["p"])),
    }),
    case(Case {
        name: "labeled: r1 and r2 behind, primary banned",
        request: READ_ONLY_WITH_LSN_AND_LABEL,
        targets: &[
            R1.labeled().behind_lsn(),
            R2.labeled().behind_lsn(),
            P.labeled().banned(),
        ],
        expected: BySplit::all(candidates(&["p"])),
    }),
    case(Case {
        name: "labeled: r1 and r2 behind, primary",
        request: WITH_LSN_AND_LABEL,
        targets: &[
            R1.labeled().behind_lsn(),
            R2.labeled().behind_lsn(),
            P.labeled(),
        ],
        expected: BySplit::all(candidates(&["p"])),
    }),
    case(Case {
        name: "labeled: r1 and r2 behind, primary",
        request: READ_ONLY_WITH_LSN_AND_LABEL,
        targets: &[
            R1.labeled().behind_lsn(),
            R2.labeled().behind_lsn(),
            P.labeled(),
        ],
        expected: BySplit::all(candidates(&["p"])),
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
        expected: BySplit::all(candidates(&["r1", "r3"])),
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
        expected: BySplit::all(candidates(&["r1", "r3"])),
    }),
    case(Case {
        name: "labeled: r1 behind, r2 banned, no primary",
        request: WITH_LSN_AND_LABEL,
        targets: &[R1.labeled().behind_lsn(), R2.labeled().banned()],
        expected: BySplit::all(candidates(&["r2"])),
    }),
    case(Case {
        name: "labeled: r1 behind, r2 banned, no primary",
        request: READ_ONLY_WITH_LSN_AND_LABEL,
        targets: &[R1.labeled().behind_lsn(), R2.labeled().banned()],
        expected: BySplit::all(candidates(&["r2"])),
    }),
    case(Case {
        name: "labeled: all replicas banned and behind, primary",
        request: WITH_LSN_AND_LABEL,
        targets: &[
            R1.labeled().banned().behind_lsn(),
            R2.labeled().banned().behind_lsn(),
            P.labeled(),
        ],
        expected: BySplit::all(candidates(&["p"])),
    }),
    case(Case {
        name: "labeled: all replicas banned and behind, primary",
        request: READ_ONLY_WITH_LSN_AND_LABEL,
        targets: &[
            R1.labeled().banned().behind_lsn(),
            R2.labeled().banned().behind_lsn(),
            P.labeled(),
        ],
        expected: BySplit::all(candidates(&["p"])),
    }),
    case(Case {
        name: "replica and primary, both behind",
        request: WITH_LSN,
        targets: &[R1.behind_lsn(), P.behind_lsn()],
        expected: BySplit::all(candidates(&["p"])),
    }),
    // lsn_fallback = "error".
    case(Case {
        name: "primary only",
        request: WITH_LSN.with_config(LSN_FALLBACK_ERROR),
        targets: &[P],
        expected: BySplit::all(candidates(&["p"])),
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
            include_primary: candidates(&["r2", "p"]),
            include_primary_if_replica_lag: candidates(&["r2"]),
            include_primary_if_replica_banned: candidates(&["r2"]),
            exclude_primary: candidates(&["r2"]),
            prefer_primary: candidates(&["r2"]),
        },
    }),
    case(Case {
        name: "two replicas and primary, both behind",
        request: WITH_LSN.with_config(LSN_FALLBACK_ERROR),
        targets: &[R1.behind_lsn(), R2.behind_lsn(), P],
        expected: BySplit {
            include_primary: candidates(&["p"]),
            include_primary_if_replica_lag: candidates(&["p"]),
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
            include_primary: candidates(&["p"]),
            include_primary_if_replica_lag: candidates(&["p"]),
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
            include_primary: candidates(&["p"]),
            include_primary_if_replica_lag: candidates(&["p"]),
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
            include_primary: candidates(&["p"]),
            include_primary_if_replica_lag: candidates(&["p"]),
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
            include_primary: candidates(&["p"]),
            include_primary_if_replica_lag: candidates(&["p"]),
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
            include_primary: candidates(&["r1", "p"]),
            include_primary_if_replica_lag: candidates(&["r1", "p"]),
            include_primary_if_replica_banned: candidates(&["r1", "p"]),
            exclude_primary: candidates(&["r1"]),
            prefer_primary: candidates(&["r1", "p"]),
        },
    }),
];

#[derive(Clone, Copy)]
struct Spec {
    name: &'static str,
    role: Role,
    banned: bool,
    behind_lsn: bool,
    label: Option<&'static str>,
    label_required: bool,
    resharding_only: bool,
}

impl Spec {
    const fn new(name: &'static str, role: Role) -> Self {
        Self {
            name,
            role,
            banned: false,
            behind_lsn: false,
            label: None,
            label_required: false,
            resharding_only: false,
        }
    }

    const fn banned(self) -> Self {
        Self {
            banned: true,
            ..self
        }
    }

    const fn behind_lsn(self) -> Self {
        Self {
            behind_lsn: true,
            ..self
        }
    }

    const fn labeled(self) -> Self {
        Self {
            label: Some(LABEL),
            ..self
        }
    }

    const fn other_label(self) -> Self {
        Self {
            label: Some(OTHER_LABEL),
            ..self
        }
    }

    /// Requires a label; uses the request's label unless one is already set.
    const fn label_required(self) -> Self {
        Self {
            label: match self.label {
                None => Some(LABEL),
                label => label,
            },
            label_required: true,
            ..self
        }
    }

    const fn resharding_only(self) -> Self {
        Self {
            resharding_only: true,
            ..self
        }
    }
}

const LABEL: &str = "reporting";
const OTHER_LABEL: &str = "analytics";
const REQUEST_LSN: u64 = 200;

const LSN_WAIT_DISABLED: LsnWait = LsnWait {
    enabled: None,
    timeout: None,
    interval: None,
};

const LSN_FALLBACK_ERROR: LoadBalancerConfig = LoadBalancerConfig {
    lsn_fallback: Some(LsnFallback::Error),
    ..READ.config
};

const LABEL_FALLBACK_ANY: LoadBalancerConfig = LoadBalancerConfig {
    label_fallback: Some(LabelFallback::Any),
    ..READ.config
};

#[derive(Clone, Copy)]
struct Request {
    read_only: bool,
    lsn: bool,
    label: bool,
    config: LoadBalancerConfig,
}

impl Request {
    const fn with_config(self, config: LoadBalancerConfig) -> Self {
        Self { config, ..self }
    }
}

const READ: Request = Request {
    read_only: false,
    lsn: false,
    label: false,
    config: LoadBalancerConfig {
        lsn_fallback: None,
        label_fallback: None,
        lsn_wait: LSN_WAIT_DISABLED,
    },
};
const READ_ONLY: Request = Request {
    read_only: true,
    ..READ
};
const WITH_LSN: Request = Request { lsn: true, ..READ };
const READ_ONLY_WITH_LSN: Request = Request {
    lsn: true,
    ..READ_ONLY
};
const WITH_LABEL: Request = Request {
    label: true,
    ..READ
};
const READ_ONLY_WITH_LABEL: Request = Request {
    label: true,
    ..READ_ONLY
};
const WITH_LSN_AND_LABEL: Request = Request {
    lsn: true,
    label: true,
    ..READ
};
const READ_ONLY_WITH_LSN_AND_LABEL: Request = Request {
    lsn: true,
    label: true,
    ..READ_ONLY
};

#[derive(Clone, Copy)]
enum Expected {
    Candidates(&'static [&'static str]),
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
            Self::Candidates(names) => Outcome::Candidates(sorted(names.to_vec())),
            Self::Error(err) => Outcome::Error(*err),
        }
    }
}

const fn candidates(names: &'static [&'static str]) -> Expected {
    Expected::Candidates(names)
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
    request: Request,
    targets: &'static [Spec],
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

fn target(spec: &Spec) -> Target {
    let mut config = create_test_pool_config("127.0.0.1", 5432);
    config.address.configured_role = spec.role;
    if let Some(label) = spec.label {
        config.address.labels = vec![label.into()];
    }
    config.address.label_required = spec.label_required;
    config.config.resharding_only = spec.resharding_only;

    let target = Target::new(Pool::new(&config), spec.role);
    let lsn = if spec.behind_lsn {
        REQUEST_LSN - 1
    } else {
        REQUEST_LSN
    };
    set_lsn_stats(&target, spec.role == Role::Replica, lsn);
    if spec.banned {
        target.ban.ban(Error::ServerError, Duration::MAX);
    }
    target
}

fn names(lb: &LoadBalancer, specs: &[Spec], selected: &[&Target]) -> Vec<&'static str> {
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
        let mut route = Route::read(ShardWithPriority::default());

        if case.request.lsn {
            route.lsn = Some(REQUEST_LSN);
        }
        if case.request.label {
            route.label = Some(LABEL.into());
        }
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
