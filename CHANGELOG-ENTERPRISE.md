# Changelog EE

This file contains the list of changes made to the Enterprise edition of PgDog. Since it's being developed in a private repository, this seemed like
the most optimal way to share those changes.

### v2026-12-17

**OS version**: [v0.1.69](CHANGELOG.md#v0169)

| Application   | Docker image                                            |
| ------------- | ------------------------------------------------------- |
| PgDog         | `ghcr.io/pgdogdev/pgdog-enterprise:v2026-12-17`         |
| Control plane | `ghcr.io/pgdogdev/pgdog-enterprise/control:v2026-12-17` |

#### Features

- **Experimental** Support basic query auditing, logging all query executions to a local JSON file. Docs: https://docs.pgdog.dev/enterprise_edition/audits/
- Add PgDog-side global sequence cache, speeding up global ID generation considerably
- **Experimental** Support for AWS RDS Blue/Green failover (documentation to follow soon)

### v2026-12-10

**OS version**: [v0.1.68](CHANGELOG.md#v0168)

| Application   | Docker image                                            |
| ------------- | ------------------------------------------------------- |
| PgDog         | `ghcr.io/pgdogdev/pgdog-enterprise:v2026-12-10`         |
| Control plane | `ghcr.io/pgdogdev/pgdog-enterprise/control:v2026-12-10` |

#### Features

- Autodiscovery can now configure database-specific settings (e.g., pool size, load balancing weight, etc.), using glob pattern matching on the database name in RDS
- PgDog will automatically reload TLS certificates if they change on disk, e.g., updated by a Kube operator

#### Bug fixes

- Control plane will stop polling RDS API if it receives a permission denied error. This removes noise from the error log.

### v2026-12-03

**OS version**: [v0.1.67](CHANGELOG.md#v0167)

| Application   | Docker image                                            |
| ------------- | ------------------------------------------------------- |
| PgDog         | `ghcr.io/pgdogdev/pgdog-enterprise:v2026-12-03`         |
| Control plane | `ghcr.io/pgdogdev/pgdog-enterprise/control:v2026-12-03` |

#### Features

- Added 2pc WAL storage metrics to the control plane
- Added support for globally distributed sequence functions `pgdog.setval` and `pgdog.curval` (same behavior as Postgres's `setval` and `curval` for regular sequences)
- Docker images are now correctly signed with the Enterprise license instead of AGPL
- Allow to specify which namespaces the control plane has read access to; this makes it work under stricter RBAC rules.
- Control plane will detect PgDog deployments that store its config in a `Secret` instead of the `ConfigMap` (using same `pgdog.toml` key)

#### Bug fixes

- Metrics tooltip correctly renders in light theme mode
- Control plane now supports configuration files from previous versions, simplifying upgrades

#### Roadmap

- [WIP] Crash safety for resharding: control plane integration
- [WIP] Started work on a PgDog Kubernetes operator to simplify Enterprise deployments

### v2026-11-19

**OS version**: [v0.1.66](CHANGELOG.md#v0166)

| Application   | Docker image                                            |
| ------------- | ------------------------------------------------------- |
| PgDog         | `ghcr.io/pgdogdev/pgdog-enterprise:v2026-11-19`         |
| Control plane | `ghcr.io/pgdogdev/pgdog-enterprise/control:v2026-11-19` |

#### Features

- IAP authentication (JWT) for the control plane (in production on GCP)
- QoS comment now supports custom regex to detect `unit`
- Control plane metrics can now be filtered by user, database, and role
- Added `host`, `port`, and `workers` (CPU threads) configs to `control.toml`
- QoS page in the control plane UI now supports pagination to render thousands of unit graphs
- Log warning if control plane authentication is disabled

#### Bug fixes

- Command queue would use a lot of memory during query cancellation request bursts
- Control plane memory allocator will now return unused memory back to the operating system
- Control plane logging improvements (it was too verbose by default)
- Resharding cutover would incorrectly wait for stale instances, blocking cutover if a PgDog process has recently rebooted

### v2026-11-12

**OS version**: [v0.1.65](CHANGELOG.md#v0165)

| Application   | Docker image                                            |
| ------------- | ------------------------------------------------------- |
| PgDog         | `ghcr.io/pgdogdev/pgdog-enterprise:v2026-11-12`         |
| Control plane | `ghcr.io/pgdogdev/pgdog-enterprise/control:v2026-11-12` |

#### Features

- Add MCP server with tools to fetch instance status, metrics, logs and configuration
- Add support for starting resharding from the control plane UI
- Add support for cutting over traffic during resharding from the control plane UI

#### Bug fixes

- Make Aurora autodiscovery ignore instances from other regions (other region than specified in the seed `[[databases]]` entries). It wasn't possible to construct correct URLs since regions use hashes and not names, so it would previously create unroutable database entries in the config.

### v2026-11-05

**OS version**: [v0.1.64](CHANGELOG.md#v0164)

| Application   | Docker image                                            |
| ------------- | ------------------------------------------------------- |
| PgDog         | `ghcr.io/pgdogdev/pgdog-enterprise:v2026-11-05`         |
| Control plane | `ghcr.io/pgdogdev/pgdog-enterprise/control:v2026-11-05` |

#### Security

- The control plane UI would show passwords for users, which could trigger security scanners. We redact all passwords now, just to be extra safe.

#### Features

- **Breaking** Removed Redis backups. Use latest `helm-ee` chart version when upgrading (v0.4.0). Redis backups were not very useful and could cause intermittent timeout errors in the logs when storing too many metrics.
- Maintenance mode can now be persisted in the Raft log, making it durable between control plane & PgDog restarts. This guarantees that PgDog does not allow traffic on the database if one of its pods is restarted by Kube. To use, enable Raft in the control plane and set:

```toml
# pgdog.toml
[control]
endpoint = "..."
token = "..."
required = true
```

### v2026-11-02

**OS version**: [v0.1.63](CHANGELOG.md#v0163)

| Application   | Docker image                                            |
| ------------- | ------------------------------------------------------- |
| PgDog         | `ghcr.io/pgdogdev/pgdog-enterprise:v2026-11-02`         |
| Control plane | `ghcr.io/pgdogdev/pgdog-enterprise/control:v2026-11-02` |

#### Features

- Enterprise Docker images now use open source base images
- Unify the resharding UI and add missing replication and resharding tasks
- Use PGO (profile-guided optimization) for Docker images, which improves performance by 6% on x86 and 17% on ARM

#### Bug fixes

- Autodiscovery would not detect hostname changes during AWS RDS blue/green failover
- Increase default Redis timeout on the control plane and make it configurable

### v2026-10-16

**OS version**: [v0.1.62](CHANGELOG.md#v0162)

| Application   | Docker image                                            |
| ------------- | ------------------------------------------------------- |
| PgDog         | `ghcr.io/pgdogdev/pgdog-enterprise:v2026-10-16`         |
| Control plane | `ghcr.io/pgdogdev/pgdog-enterprise/control:v2026-10-16` |

#### Features

- **Experimental** QoS write backoff: make clients sleep for a configurable amount of time before starting a transaction on the primary. This allows to reduce the write load on the database, allowing the vacuum to catch up.

#### Bug fixes

- Deployments with many RDS databases would hit RDS API limits. Control plane can now accept a list of tags which would cause it to only fetch data from those databases instead.

### v2026-10-09

**OS version**: [v0.1.61](CHANGELOG.md#v0161)

| Application   | Docker image                                            |
| ------------- | ------------------------------------------------------- |
| PgDog         | `ghcr.io/pgdogdev/pgdog-enterprise:v2026-10-09`         |
| Control plane | `ghcr.io/pgdogdev/pgdog-enterprise/control:v2026-10-09` |

#### Features

- Show the current value of all globally distributed sequences in the control plane
- Allow to supply the control plane authentication token via environment variable (`helm-ee` chart supports this, too)
- Show replication state during resharding in the control plane

#### Bug fixes

- Pool autoscaling would reload the configuration unnecessarily when pool sizes didn't change
- PgDog better handles shutdown during resharding by sending final updates to the control plane
- Better preserve resharding tasks state across PgDog restarts so the information in control plane information isn't lost
- Autodiscovery would use delayed interval, causing `check_interval` to be larger than configured

### v2026-09-17

**OS version**: [v0.1.59](CHANGELOG.md#v0159)

| Application   | Docker image                                            |
| ------------- | ------------------------------------------------------- |
| PgDog         | `ghcr.io/pgdogdev/pgdog-enterprise:v2026-09-17`         |
| Control plane | `ghcr.io/pgdogdev/pgdog-enterprise/control:v2026-09-17` |

#### Features

- Support query cancellation in multi-node PgDog deployments by broadcasting the cancel query request to all pods in the deployment
- Add read-only mode to control plane UI to prevent operators from making accidental changes
- Add staging banner to the control plane UI, to let operators know they are _not_ using the production deployment of the control plane
- Show `COPY_DATA` (resharding) tasks in the control plane UI
- Add checkout timeout metric graph and Incident.io alert trigger

#### Bug fixes

- Autodiscovery with `replicas_only = true` would deadlock the pool due to a regression in load balancer target selection. Introduced in `v0.1.53` and fixed in `v0.1.59`.
- **Experimental** Raft snapshot storage moved to the database on disk, reducing snapshot size 100x. The database now only occupies a few KB on disk.
- **Experimental** Control plane nodes using Raft would restart upon leadership changes, causing unnecessary downtime. Fixed by rebooting the internal jobs instead, keeping all containers alive.
- Query plans did not work correctly with the open source rewrite engine (in sharded deployments), planning the query the client sent, not the one executed by PgDog
- Query plans would attempt to plan DDL, causing noise in the error log

### v2026-09-10

**OS version**: [v0.1.58](CHANGELOG.md#v0158)

| Application   | Docker image                                            |
| ------------- | ------------------------------------------------------- |
| PgDog         | `ghcr.io/pgdogdev/pgdog-enterprise:v2026-09-10`         |
| Control plane | `ghcr.io/pgdogdev/pgdog-enterprise/control:v2026-09-10` |

#### Features

- **Experimental** Globally-distributed monotonic integer sequences, powered by Raft. You can use them by calling `pgdog.nextval('any_sequence_name')`. PgDog automatically injects this into omnisharded `INSERT`s to make sure the primary key is the same on all shards (set `primary_key = "rewrite_omni_global"` in `pgdog.toml`)
- **Breaking** Replaced Kubernetes lease-based [high availability](https://docs.pgdog.dev/enterprise_edition/control_plane/ha/) implementation with Raft. The leader is elected on startup, and followers are configured as reverse proxies, forwarding requests to the leader. This works well with a Kubernetes `Service`, since all pods report healthy but only one is actually serving requests. This also removes the dependency on Kubernetes for control plane HA.

#### Bug fixes

- Autodiscovery would drop and re-create connections when a replica was added/removed. This was caused by a bad connection pool compatibility check and fixed in the open source edition ([v0.1.58](CHANGELOG.md#v0.1.58)).

### v2026-09-03

**OS version**: [v0.1.57](CHANGELOG.md#v0157)

| Application   | Docker image                                            |
| ------------- | ------------------------------------------------------- |
| PgDog         | `ghcr.io/pgdogdev/pgdog-enterprise:v2026-09-03`         |
| Control plane | `ghcr.io/pgdogdev/pgdog-enterprise/control:v2026-09-03` |

#### Features

- Added a UI in the control plane to monitor resharding of databases. It tracks the resharding tasks in real-time, with progress reports and ETA.
- Query plans are now sent asynchronously to the control plane, as they are captured by PgDog. This makes them available quicker in the control plane UI, and uses less network bandwidth. Corresponding settings were added to the control plane Helm chart `v0.2.18`.
- Slow query indicator in the control plane is now configurable via the `slow_queries_threshold` [setting](https://github.com/pgdogdev/helm-ee/#state-store) instead of relying on the presence of a query plan.
- Added the ability to trigger alerts on slow queries as detected by `slow_queries_threshold`. Requires the `slow_queries` setting to be [enabled](https://github.com/pgdogdev/helm-ee/#alerting).

#### Bug fixes

- Query blocking command in the admin database now uses correctly normalized SQL; it would previously lowercase the query first, potentially causing mismatching
- PgDog would reload its config when a node would join the cluster, irrespective if connection pool autoscaling was enabled. This would cause connection pools to drop connections due to incompatible configuration changes between the new and old pools. This required the control plane to be enabled.
