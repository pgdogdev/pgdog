Use primary for reads:

| Read/write split                              | `read_only = false`, eligible replica | `read_only = false`, no eligible replica | `read_only = true`, eligible replica | `read_only = true`, no eligible replica |
| --------------------------------------------- | ------------------------------------- | ---------------------------------------- | ------------------------------------ | --------------------------------------- |
| `IncludePrimary`                              | Yes                                   | Yes                                      | No                                   | Yes                                     |
| `IncludePrimaryIfReplicaLag` (deprecated)     | No                                    | Yes                                      | No                                   | Yes                                     |
| `IncludePrimaryIfReplicaBanned`               | Conditional                           | Conditional                              | No                                   | Conditional                             |
| `ExcludePrimary`                              | No                                    | Filtered                                 | No                                   | Filtered                                |
| `PreferPrimary`                               | No                                    | Yes                                      | No                                   | Yes                                     |

**Conditional** means at least one remaining replica is banned or exactly one candidate remains (assumed primary). A banned primary does not count.

**Filtered** means no replica remains after the resharding-only, label and LSN filters. Banned replicas still count, so `ExcludePrimary` returns `AllReplicasDown` when every replica is banned.

**Strict LSN** (`strict_lsn = true`): the LSN filter removed every replica and `lsn_fallback` is `error`. The table does not apply. Only `IncludePrimary` with `read_only = false` uses the primary, because it reads from the primary anyway. In every other case the primary is removed, and the read fails with `NoReplicaAtLsn`.

**Label primary** (`label_primary = true`): no replica has the requested label and `label_fallback` is `primary`. The table does not apply. The primary always stays, for every read/write split and `read_only` value.
