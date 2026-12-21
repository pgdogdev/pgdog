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

**LSN fallback**: the LSN filter removed every replica and a primary remains. With `lsn_fallback = "primary"` (`force_primary = true`), the primary serves and the table does not apply. With `lsn_fallback = "error"`, `IncludePrimary` and the deprecated `IncludePrimaryIfReplicaLag` use the table, because they read from the primary when replicas are unavailable or lag. Every other split fails with `NoReplicaAtLsn`. If no candidate remains after the LSN filter, the read fails with `NoReplicaAtLsn`.
