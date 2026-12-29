# Resumable resharding — design

This document describes the design for stoppable and resumable resharding. Stages 1 to 5a are implemented. The later stages are planned. For the current pipeline see [RESHARDING.md](./RESHARDING.md).

The Overview gives a short picture of the design. Part 1 gives the plan. Part 2 gives the design that all stages share. Part 3 gives one section per implementation stage. Each stage describes the approach and the result, not the code changes.

"State" in this document means the data that pgdog saves for resume.

|Stage|Status|
|---|---|
|1. State foundation and pause|Implemented.|
|2. Replication resume|Implemented.|
|3. Copy and table sync resume|Implemented.|
|4. Schema phase resume|Implemented.|
|5a. Cutover recovery (open source)|Implemented.|
|5b. Fleet cutover (enterprise)|Planned.|
|6. Reverse replication resume|Planned. Open issues.|
|7. Operations|Planned.|

# Overview

This section gives a short picture of the design: the parts, how they connect, the run states, and the main tradeoffs. Stages 1 to 5a are implemented. Part 2 and Part 3 give the details. The table copy is described in Stage 3.

## How it works

Every resharding run (RESHARD, COPY_DATA, REPLICATE) writes one row to the table `pgdog.resharding` on destination shard 0. The row holds the facts that Postgres does not store: the command and its options, the slot name, the stage, a snapshot of the sharding config, and the owner task. Postgres already stores the slots, the origins and the replication progress, so the row does not copy them.

The run owns its row through a session advisory lock on the run key (source, destination, publication). The lock lives on a dedicated state connection. All state reads and writes use this connection. A held lock means that the run is running. A row with a free lock means that the run is paused or crashed.

The copy (Stage 3) adds the table `pgdog.resharding_copy` on every destination shard. Each copied part writes its marker row to this table in the same 2PC transaction as its rows, so the destination itself records which parts are done.

The option `cleanup_on_cancel` decides what a stop does. With `true` (the default), a stop drops the slots that the run created and all its origins, and deletes the row, as before. With `false`, a stop at any stage keeps the slots, the origins and the row, so the run can resume later or the operator can abort it. A resumed run always keeps them. Only the run end and abort drop them.

## Parts and relations

```mermaid
flowchart LR
    subgraph pgdog
        CMD["Admin commands<br/>RESHARD, COPY_DATA, REPLICATE<br/>WITH (cleanup_on_cancel, abort)"]
        CLI["CLI data-sync"]
        TASKS["Root tasks<br/>ReshardTask (RESHARD, COPY_DATA, CLI),<br/>ReplicationTask (REPLICATE),<br/>AbortReshardingTask (WITH abort)"]
        COPY["Table copy<br/>one part = one table<br/>from one source shard"]
        STATE["ReshardingState<br/>slots, origins, current run"]
        STORE["ReshardingStore<br/>state connection, lock,<br/>reconnect, heartbeat"]
        SHOW["SHOW RESHARDING<br/>run scan"]
    end
    subgraph source["Source cluster"]
        SLOTS[("Replication slots")]
        DATA[("Source tables")]
    end
    subgraph dest["Destination cluster"]
        TABLE[("Shard 0:<br/>pgdog.resharding<br/>+ advisory lock")]
        ORIGINS[("Replication origins")]
        SHARD[("Every destination shard<br/>one 2PC transaction per part:<br/>copied rows of the table<br/>+ pgdog.resharding_copy: marker row<br/>(table, source shard, copy LSN)")]
    end
    CP["Control plane (EE)"]

    CMD --> TASKS
    CLI --> TASKS
    TASKS --> STATE
    TASKS --> COPY
    STATE --> STORE
    STORE -- "row writes, lock, heartbeat" --> TABLE
    STATE -- "create, keep, drop" --> SLOTS
    STATE -- "create, keep, drop" --> ORIGINS
    DATA -- "snapshot at copy LSN" --> COPY
    COPY -- "PREPARE on all shards,<br/>then COMMIT PREPARED" --> SHARD
    SHOW -- "read rows, check locks" --> TABLE
    TASKS -- "task updates" --> CP
```

| Part | Role |
|---|---|
| Admin commands and CLI | Start a run, choose `cleanup_on_cancel`, or abort a stopped run with `WITH (abort)`. |
| Root tasks | `ReshardTask` and `ReplicationTask` start the run and decide on cleanup when they end. Subtasks (copy, schema sync) share the same run state. `AbortReshardingTask` cleans up a stopped run. |
| Table copy | Copies each part from its own source snapshot. In Stage 3, commits each part with 2PC on all destination shards, together with its marker row. |
| `ReshardingState` | Shared by all tasks of one run. Holds the slots, the origins and the current run. Decides what a stop keeps or drops. |
| `ReshardingStore` | Owns the state connection and the lock. Reconnects and takes the lock again after a lost connection. Runs the heartbeat while the run lives. |
| `pgdog.resharding` | One row for each unfinished run, on destination shard 0. |
| `pgdog.resharding_copy` (Stage 3) | One table on each destination shard, with one marker row for each copied part (table, source shard, copy LSN). Every part writes its marker on every destination shard, so all shards hold the same rows. The marker is written in the same transaction as the part's rows, so it commits or rolls back with them. |
| `SHOW RESHARDING` | Reads the rows of every configured database and shows each run as running or paused, from the lock state. A paused run in the reverse phase, with its row under the destination name, shows as `config not swapped`. |
| Control plane | Gets the task definitions and status, as for other tasks. It is not the store of the state. |

## Run states

```mermaid
stateDiagram-v2
    [*] --> Initializing: start, row inserted, lock held
    Initializing --> Running: slots created (stage copy_tables or replication)
    Initializing --> [*]: stop with cleanup_on_cancel true, objects dropped, row deleted
    Initializing --> Paused: stop with cleanup_on_cancel false, lock released
    Running --> Running: cutover, row kept at reverse_replication
    Running --> [*]: run ends, or STOP_TASK in the reverse phase, row deleted
    Running --> [*]: stop with cleanup_on_cancel true, row deleted
    Running --> Paused: stop with cleanup_on_cancel false, lock released
    Running --> Paused: pgdog crash, Postgres frees the lock
    Paused --> [*]: WITH (abort), objects dropped, row deleted
    Paused --> Running: WITH (resume), slots and origins loaded
    Paused --> Initializing: WITH (resume) at initializing, pre-data again, missing slots created
```

A crash in `initializing` also leaves a paused row. A resume runs pre-data again, reuses the slots with the run's name and creates the missing ones. Abort drops every slot with the run's name.

## Pros and cons

**Pros**

- Works in open source, enterprise and the CLI. Needs only the destination database.
- Postgres frees the lock when the owner session ends. No lease logic in pgdog.
- Any pgdog instance can see a stopped run and abort it, so slots never leak.
- Copy parts are all or nothing on every shard, so resume never copies a done part again and never truncates.

**Cons**

- Adds pgdog tables to the user's destination shards.
- The lock gives no fencing: between a lost connection and the relock, another instance can take the lock.
- A paused run keeps its slots, and the slots hold source WAL until resume or abort.
- Every table copy needs 2PC on the destination, also with `cleanup_on_cancel true`. `max_prepared_transactions` on each destination shard must be at least the number of parallel table copies. The Postgres default of 0 refuses every copy.

# Part 1. Plan

## Goal

Today a run lives only in pgdog memory. A stop or an error drops the slots and origins. A crash loses all progress.

The goal: a run that can stop, resume and survive a crash, in every phase.

## Selected inputs

|Topic|Selected input|
|---|---|
|State store|The Postgres table `pgdog.resharding` on destination shard 0 (SM1). The control plane Raft (SM2) was rejected. See "Storage mode".|
|Stored data|Only facts that Postgres does not store. Slots, origins and replication progress come from the catalogs.|
|Stop mode|The option `cleanup_on_cancel`, default `true`, keeps today's behavior. With `cleanup_on_cancel false`, the run is resumable. A resumable run never drops its slots on stop, error or crash. `WITH (abort)` cleans up.|
|Resume trigger|Manual command only. There is no startup scan. `SHOW RESHARDING` reports unfinished runs, and a new resharding logs the other runs on its destination.|
|Copy unit|The table part: one source publication table from one source shard. Each part commits with 2PC on all destination shards, so a part is all or nothing. pgdog never truncates destination tables.|
|Copy mark|A marker row on each destination shard, written inside the copy transaction (shard marker). See Stage 3.|
|2PC owner|The resumable copy runs `PREPARE TRANSACTION` and `COMMIT PREPARED` itself. The existing 2PC `Manager` and its WAL are not used for resumable runs. The resume rules are the only recovery.|

**Note: 2PC is the only reliable way to copy a part. Without 2PC, a failure between shard commits leaves the part on some shards only, and a destination crash shortly after a commit can lose the part with no error. With 2PC, a part is all or nothing and durable on every shard.**

## Stages

Each stage is usable alone. A phase that is not resumable yet refuses resume. The operator can abort.

```mermaid
flowchart LR
  S1[Stage 1: State foundation and pause] --> S2[Stage 2: Replication resume]
  S2 --> S3[Stage 3: Copy and table sync resume]
  S3 --> S4[Stage 4: Schema phase resume]
  S2 --> S5a[Stage 5a: Cutover recovery, open source]
  S5a --> S5b[Stage 5b: Fleet cutover, enterprise]
  S5a --> S6[Stage 6: Reverse replication resume]
  S4 --> S7[Stage 7: Operations]
  S6 --> S7
```

|Phase|S1|S2|S3|S4|S5a|S5b|S6|
|---|---|---|---|---|---|---|---|
|Pre-data schema|no|no|yes|yes|yes|yes|yes|
|Slot creation|no|yes|yes|yes|yes|yes|yes|
|Copy|no|no|yes|yes|yes|yes|yes|
|Post-data schema|no|no|partly|yes|yes|yes|yes|
|Table sync|no|no|yes|yes|yes|yes|yes|
|Forward replication|no|REPLICATE only|yes|yes|yes|yes|yes|
|Cutover|no|no|no|no|one instance|fleet|fleet|
|Reverse replication|no|no|no|no|no|no|yes|

Integration tests are new scripts in the resharding integration suite. pgbench writes during each scenario.

# Part 2. Shared design

## Pipeline today

Phase order: pre-data schema, slot creation, copy, post-data schema, table sync, replication, cutover schema, validation, cutover, reverse replication. Stage flags (skip schema sync, replicate only, sync only, auto cutover) remove phases.

Facts that drive the design:

- The slot name is a user value or a random name. The random name is not stored.
- One permanent slot per source shard exists before the first table copy. It holds WAL for every later table snapshot.
- One origin exists per (slot, destination shard). Its name comes from the slot name and the shard. Today origins are dropped and created again, which loses apply progress.
- Each table part is copied from its own snapshot. Its copy LSN is the first skip watermark for replication.
- Sharded tables replay with a plain insert. Without origins and watermarks, a replay gives duplicate key errors.
- Every stop or error runs a cleanup that drops slots and origins.
- The cutover drops the forward slots before the config swap. The swap is in memory only.
- Before Stage 3, each part copy ran in one transaction per destination shard. A failure before the commit rolled back every shard. Without 2PC, a failure between shard commits left the part on some shards only.
- Copy connections use `synchronous_commit = off`. Before Stage 3, a destination crash shortly after a copy commit could lose the copy with no error.
- Before Stage 3, the copy committed through the 2PC `Manager` when the cluster enabled 2PC. The `Manager` keeps its own WAL and runs its own recovery at startup. Its transaction names carry the instance id, not the run. Stage 3 replaces this path, see "Table copy".

## Stored data

Rule: store a fact only when Postgres does not store it and resume needs it.

|Stored|Why resume needs it|Stage|
|---|---|---|
|Source and destination names, publication|Run key. One unfinished run per key.|1|
|Command with its options, format version|Rebuild the run. Refuse a newer format.|1|
|Slot name|Find the slots and origins. A generated name is lost on crash.|1|
|Stage: `initializing`, `copy_tables`, `replication`. Stage 5a adds `cutover` and `reverse_replication`.|Tells which slots and origins the row describes, whether the copy is finished, and whether the config swap is done.|1, 5a|
|Config snapshot: shard counts and sharding rules of both clusters|Detect a config change before resume|1|
|Copy progress per table part: copy LSN and completion|Skip complete parts. Resolve prepared transactions. Give watermarks to table sync and replication.|3|

|Not stored|Source of truth|
|---|---|
|Slots, origins, replication progress|`pg_replication_slots`, `pg_replication_origin`, confirmed flush, origin progress|
|Synced LSN per table|Not needed. After table sync, slots and origins cover every table.|
|Run status|Row exists: unfinished. Lock held: running. Lock free: paused. Completed and aborted runs delete the row. The row stays through the cutover and the reverse phase.|
|Owner and heartbeat|The advisory lock. All writes use its connection. The lock does not fence a lost owner, see Ownership.|
|Endpoints|Stage 5a finds the swap state from the location of the row and its stage.|
|Publication list, shard counts|Resume compares them with the copy progress and the slot and origin counts.|
|Validation progress|Validation can run again safely.|
|Attempts, row counts, errors|Logs|

## Storage mode

Selected: SM1, a table in the `pgdog` schema on destination shard 0. It works in open source, enterprise and the CLI.

### Rejected: control plane Raft (SM2)

SM2 keeps the state in the Raft state machine of the enterprise control plane. A variant (SM3) uses SM1 in open source and SM2 in enterprise behind one interface.

SM2 needs Raft enabled in the control plane. Raft is off by default, and without it nothing is durable. Control plane features are stubs in open source, like `pgdog.nextval`. So SM2 makes resumable resharding enterprise only.

|Point|SM1|SM2|
|---|---|---|
|Editions|Open source, enterprise, CLI|Enterprise with Raft enabled|
|Writes to user databases|One state table on destination shard 0|None for the state. Shard markers stay on the destination.|
|Ownership|Advisory lock. Freed when the owner session ends. After a host or network failure, TCP keepalive ends the session in about 2 minutes.|Lease. Takeover after the lease expires.|
|Availability|Depends only on the destination|Also depends on the control plane quorum|
|Swap detection|Location of the state table|Needs stored endpoints|
|Copy commit with a state mark|One local row write between prepare and commit|One Raft commit between prepare and commit. Blocks while the control plane is down.|
|Copy commit with a shard marker|No state write|No state write|

Both modes rely on 2PC for copy durability. The shard marker of Stage 3 detects a part that a destination failover lost.

Why SM2 was rejected:

- Effort. The control plane Raft stores only sequences and maintenance mode today, with unconditional writes. SM2 needs new events, new Raft tables, a storage format upgrade, compare-and-set, a lease, fenced writes, a new control plane API and a pgdog client that renews the lease. SM1 needs one table and an advisory lock.
- Upgrade order. All control plane nodes must upgrade before pgdog uses the new state.
- Maintenance. Resharding and replication are open source. SM1 is still needed there, so SM2 means two backends with different ownership rules, two test sets, and changes in two codebases that must stay consistent.
- Availability. A control plane outage or a lost quorum pauses every resumable run, also when the databases are healthy.
- Takeover. After an owner crash, takeover waits one lease period. SM1 detects the crash at once.
- Fencing. The lease protects only the Raft state. A stale owner can still change Postgres until it stops itself.
- Maturity. Raft in the control plane is marked "Experimental".
- Copy commit. With a state mark, each part commit waits for a Raft write between prepare and commit. A control plane outage then leaves prepared transactions that hold locks on the destination.
- Config. The control plane does not store the pgdog config today. The durable swap of Stage 5b is also new work.

Where SM2 would be better, and why it matters little:

|SM2 benefit|Why it matters little|
|---|---|
|No state table in user databases: no DDL, no dump exclusion.|pgdog already installs a `pgdog` schema on the shards. Shard markers stay on the destination in both modes.|
|A record of the run survives the loss of the destination.|No restore is possible. The copied data, origins and reverse slots are on the destination. The run must start again in both modes.|
|Maintenance mode already persists in Raft. After a crash, resume knows the real traffic state.|This works today without SM2. Resume can read it with no new storage.|
|One shared view of the run for all pgdog instances and the UI.|pgdog already pushes task updates to the control plane.|
|A lease survives short network breaks. The advisory lock ends on a short break.|The run pauses and can resume. No data is at risk.|

SM2 can be revisited if resumable resharding becomes an enterprise-only feature, or if the control plane gets a general state API for other features.

## State table (SM1)

```mermaid
erDiagram
  RESHARDING ||--o{ RESHARDING_COPY : "one per destination shard"
  RESHARDING {
    uuid id PK
    text source_db UK
    text destination_db UK
    text publication UK
    jsonb command
    text slot_name
    text stage
    jsonb config
    text instance_id
    uuid run_id
    bigint task_id
    int format_version
    timestamp started_at "UTC"
    timestamp resumed_at "UTC, null until a resume"
  }
  RESHARDING_COPY {
    uuid resharding_id PK
    int source_shard PK
    oid source_table_oid PK
    text table_schema
    text table_name
    pg_lsn copy_lsn
  }
```

Stage 3 records which table parts are copied in the table `pgdog.resharding_copy` (`RESHARDING_COPY`), one on each destination shard. Each shard inserts its marker inside its own copy transaction, so the marker commits or rolls back with the copied rows. It has no FK, because it lives on other databases than `RESHARDING`. It refers to the run by `resharding_id`. A marker from an earlier run with the same key has another id, so a new run never reads it as its own.

The primary key of `RESHARDING` is `id`, a UUID v7 that pgdog generates when it creates the row. A resume keeps the id. The key (source, destination, publication) is `UNIQUE`: lookup and the advisory lock use it, and it allows one unfinished run per key. Stage updates, resume and delete find the row by `id` only. A stale owner thus cannot change the row of a newer run with the same key. The owner columns (`instance_id`, `run_id`, `task_id`) name the root task of the attempt that wrote the row.

`RESHARDING` is the table `pgdog.resharding`. It has one row per unfinished resharding, on destination shard 0. The row describes the resharding and every object it keeps.

Stage values: `initializing`, `copy_tables`, `replication`, `cutover`, `reverse_replication`. The row is inserted when the run starts, with `initializing`. The copy path writes `copy_tables` after all forward slots exist. Replication writes `replication` after all forward slots and origins exist. While the stage is `initializing`, a stop or an error follows `cleanup_on_cancel` as at every other stage. A resume at `initializing` loads no slots: it runs pre-data again, reuses the slots that exist and creates the missing ones. A resume at a later stage never creates a slot: a missing slot is an error. Stage 5a adds `cutover` and `reverse_replication`, and keeps the row through the cutover.

All slots use the stored name: one forward slot per source shard. The reverse slots add the suffix `_rev` to it, see Stage 5a. Each slot has one origin on each shard of the other side. Each table part is its own redo unit.

The state store holds only `RESHARDING`.

The state store creates its tables at run start with idempotent DDL. The existing `pgdog` schema setup does not run for every resharding run, so it is not enough.

### Format changes

Two layers change separately: the table shape and the meaning of a row.

Table shape. The DDL file runs at every state store open, under a transaction advisory lock. Changes are appended to it as idempotent statements. The roles of the source and the destination need CREATE on the database, also when the schema and the table exist.

- Add columns only, and always with a default. Older pgdog versions name their columns, so they ignore new columns, and their inserts still work.
- Never drop, rename or retype a column. Stop using it instead.
- The primary key never changes. A key change needs a new table and a format version bump.

Row meaning. Each row stores the format version of the pgdog that wrote it.

|Change|Version bump|Rule|
|---|---|---|
|New option in the command or a new field in the config snapshot JSON|No|The field has a serde default. Older versions ignore a new command option. A new config field makes an older version report the config as changed, see the config snapshot rules.|
|New column with a default|No|See the table shape rules.|
|New stage value|No|An older pgdog cannot parse the stage. It refuses the row, and does not resume or abort it.|
|Field with a new meaning|Yes|An older pgdog refuses the row. It does not resume or abort a resharding it cannot read.|
|A newer pgdog reads an older row|No|The row parser fills the defaults of the newer format.|

`SHOW RESHARDING` and the check at resharding start read the key columns first. A row that this version cannot read still shows its key, with the reason. It does not hide the other rows.

## Ownership

The owner holds a session advisory lock on the run key (source, destination, publication). It uses a dedicated state connection. Postgres frees the lock when the owner session ends. After a host or network failure, TCP keepalive on the state session ends it in about 2 minutes, with the `[resharding] tcp` defaults.

All state reads and writes use this connection. When a query on it fails and leaves the connection unusable, the store drops the connection, waits `[resharding] retry_delay` (default 1 s), opens a new one, takes the lock again and runs the query again. It repeats this up to `[resharding] retry_max_attempts` times (default 10, `0` retries forever). A SQL error on a usable connection goes to the caller with no reconnect, so the lock stays. A lock held by another session also goes to the caller at once. A dropped connection sends `Terminate` when its socket still works, so the old backend ends and frees the lock before the relock waits out `lock_timeout`. Only when the network fails in one direction can the old backend keep the lock until its keepalive ends it; then the relock fails with `ReshardingLocked`, the run stops, and the operator resumes it. When the attempts run out, the query returns the last error, and its caller handles it as before. When a run starts, its store also starts a heartbeat: a query every `[resharding] state_heartbeat_interval` (default 5 s) through the same path, so a lost lock is taken back even when the run writes nothing. The heartbeat ends when the store drops. It stops the run's root task only when another session holds the lock. While the state connection cannot be restored, for example while destination shard 0 is down, it logs a warning and tries again at the next interval. Stopping would not help: no other session can take the lock while its shard is down, and replication has its own retry budget. A connection that hangs without an error ends at the socket on both sides. `[resharding] tcp` sets the TCP settings of all resharding connections, in place of `[tcp]`. The state connection also sets them on its Postgres session as `tcp_keepalives_*` and `tcp_user_timeout`. The default is keep-alive after 60 s idle, every 15 s, 4 probes, and a user timeout of 2 minutes, so a hung connection ends in about 2 minutes. `TCP_USER_TIMEOUT` and the keep-alive count work only on Linux. The lock gives no fencing: between the loss and the relock, the old owner can still apply changes, while another instance can take the free lock, for example to abort. A lease survives short network breaks, but it needs owner and expiry columns.

## Resumable run state

No new layer wraps the tasks. The resumable state lives in the shared run state that every resharding task already receives. Each task reads its own part of it.

```mermaid
flowchart LR
  OP[Operator] --> CMD[Start command with cleanup_on_cancel false or WITH resume]
  CMD --> V[Resume validator]
  CMD --> RS[Shared resharding state: clusters, slots, origins, state store, lock]
  RS --- ST[(State table)]
  RS --> PH[Phase tasks]
  PH --> S[(Source: slots)]
  PH --> D[(Destination: tables, origins, reverse slots)]
```

|Job|Where it happens|
|---|---|
|Take the lock, check the key, insert the row|The first step of the reshard or replication task takes the lock and refuses a key with a row. Then it inserts the row with stage `initializing`. The start command replies with the task id first, so a duplicate key fails the task with `ReshardingExists`, visible in `SHOW TASKS`. The task puts the resumable state into the shared run state.|
|Hold the lock and the state connection|The shared run state. The lock lives until the run ends or pauses, not until the last copy of the state is dropped.|
|Skip finished phases|A resume runs every phase again. Each phase skips its finished work: schema sync skips existing objects (Stage 4), the copy skips done parts (Stage 3). The stage never skips a phase.|
|Adopt slots, keep origins|Before it takes the row, the resume loads the stored slots and their origins into the shared run state. Replication then finds them and creates nothing.|
|Stop, error or lock loss → pause|The existing cleanup paths check the resumable state (Stage 1).|
|Validation|The command checks the row, the command kind, the slot and the lock before it registers the task, so errors return at once. The task then validates again under the lock: the full command, the slot, the config snapshot, the stage, every slot and every origin.|
|"Resumed" marker in the UI|The task definitions `reshard` and `replication` carry `resumed`: the run id that the task continues. It is empty for a new run.|

Standalone COPY_DATA and REPLICATE runs get the same behavior, because they receive the same shared run state.

```mermaid
stateDiagram-v2
  [*] --> running: start with cleanup_on_cancel false
  running --> paused: STOP_TASK, error, crash, lock lost
  paused --> running: start command WITH (resume)
  running --> [*]: done or WITH (abort), row deleted
  paused --> [*]: WITH (abort), row deleted
```

```mermaid
flowchart TD
  A[Start or resume] --> B{Row exists?}
  B -- no --> B1[Fresh run: row insert, pre-data, slots] --> C
  B -- yes --> G{Stage}
  C[copy_tables: copy, post-data, table sync] --> G1
  G -- initializing --> B2[Pre-data again, missing slots created] --> C
  G -- copy_tables --> C
  G -- replication --> G1[S2: forward replication] --> H[Cutover in one go]
  H --> R[Reverse replication, not recorded]
```

For each side effect, the state records what resume needs before the effect, or the effect proves its own progress. Resume completes or undoes each half-done effect.

## Commands

|Command|Behavior|Stage|
|---|---|---|
|RESHARD, COPY_DATA, REPLICATE `WITH (cleanup_on_cancel false)`. CLI `data-sync --cleanup-on-cancel false`.|Starts a resumable run. The reply does not change. The task fails if the key (source, destination, publication) has an unfinished resharding. Each other publication on the same pair has its own resharding.|1|
|STOP_TASK|Pauses. Slots and origins stay. Traffic resumes if it was stopped.|1|
|RESHARD, COPY_DATA, REPLICATE `WITH (abort)`. CLI `data-sync --abort`.|The key is (source, destination, publication). The command kind must match the stored row: RESHARD and COPY_DATA are one kind, REPLICATE is another. The options of the command are not compared. The slot must match when it is given. The config snapshot is not checked. Abort cleans up a paused or crashed run at every stage, also after the cutover. It finds the row on shard 0 of the source or the destination. If the run holds the lock, abort refuses with an error and the run continues. Stop the run first with `STOP_TASK` on the instance that owns it. The abort runs as a registered task, `abort <command> <source> -> <destination>` in `SHOW TASKS`. It drops every slot with the run's name and every origin of the run, in both directions and on both clusters, then deletes the row. Destination data stays. Admin returns the task id. The CLI waits for the task.|1|
|`SHOW TASKS`|Existing command. No change.|1|
|`SHOW RESHARDING`|New command. It lists every unfinished resharding from the state tables. Columns: `source`, `destination`, `command`, `publication`, `stage`, `state`, `instance`, `task_id`, `replication_slot`, `started_at`, `resumed_at`. Stage 7 adds slot WAL status and retained bytes.|1|
|RESHARD, COPY_DATA, REPLICATE `WITH (resume)`. CLI `data-sync --resume`.|Continues the paused or crashed resharding with the same key (source, destination, publication). The command kind and the slot must match the stored row. Without a slot argument, the stored slot is used. A running run refuses with the lock owner. The task then checks the full command and the config snapshot. `resume` together with `abort` or `cleanup_on_cancel` is refused. The reply does not change. COPY_DATA replies with the stored slot.|2|
|CUTOVER|No new syntax. Stage 5a changes the cutover order.|5a|

Abort, resume and the start check search shard 0 of both clusters. After a cutover, the row is on the cluster that the source name points to.

## Known limits

- Sharding changes during a pause are detected through the config snapshot. DDL changes are not detected.
- A run with the default `cleanup_on_cancel true` that crashed keeps its row, slots and origins, and it can resume. A run with `cleanup_on_cancel true` that stopped normally deleted its row and cannot resume.
- A stop in post-data schema sync can leave an INVALID index after a crashed concurrent index build. Postgres does not stop such a build when pgdog stops: the build continues until it ends. A resume runs post-data again. For each index, it first cancels a build of that index that `pg_stat_progress_create_index` shows, with `pg_cancel_backend`. The pgdog role must own that build or have `pg_signal_backend`. Then the resume drops and builds again only the INVALID indexes of normal tables and partitions, and keeps every valid index. The index of a partitioned parent is never dropped. The rerun attaches its missing children, and the index then becomes valid.
- If the state connection loses the lock while pgdog still runs, and another instance takes the lock, both can act on the same copy transactions.
- A prepared copy transaction holds its locks on the destination until the next retry of its part, the resume, the abort or the run end. While pgdog runs, no background task finishes it.
- Slot creation on a source can wait for a prepared copy transaction when the source and the destination are on one Postgres server.
- Each destination shard must be its own database. Two destination shards in one database are not supported.
- A copied table that was dropped and created again, or renamed, during a pause refuses the resume, because the part key holds the source table OID and the name. To resume after a rename, rename the table back.
- Each resharding needs its own slot name. Two reshardings with the same explicit slot name on one source share the slots: one run can consume changes the other needs, and abort or cleanup of one drops the slots of the other. Their origins also share names on a destination server, so they share apply progress. Generated slot names never collide.
- `data-sync --abort` always aborts a RESHARD row. Abort a REPLICATE run with the admin command `REPLICATE ... WITH (abort)`.
- Abort builds the slot and origin names from the current shard counts. If the shard count changed during a pause, drop the remaining slots and origins by hand.
- A failed drop of the old-direction slots or origins after the cutover does not stop the cutover. The remaining slots keep WAL until the operator drops them by hand, until the next cutover of the run, or until abort.
- A new run after `WITH (abort)` is refused while a destination table holds copied rows. Truncate or drop the copied destination tables first.
- If the release of the table copy fails at the run end, markers and prepared transactions stay, and so does the row. Abort finishes the cleanup.
- A stop with `cleanup_on_cancel true`, an abort and a resume connect to every destination shard, also for REPLICATE runs. One unreachable destination shard makes them fail. A failed cleanup keeps the slots, the origins and the row.
- The check for rows before a copy reads each source child partition by its name on the destination. A destination with another partition layout is refused.
- The reverse phase after a cutover is not resumable. A stop or an error in the reverse phase drops the reverse slots and origins and deletes the row, also with `cleanup_on_cancel false`. To replicate in the reverse direction again, start REPLICATE. Stage 6 plans to change this.

# Part 3. Stages

## Stage 1. State foundation and pause

Goal: a resumable run never leaks slots or origins. The operator can see and abort it. No resume yet.

In this stage, "resumable run" means a run with `cleanup_on_cancel false`. "Cancel" covers every way a run stops before it ends: `STOP_TASK`, an error, a shutdown, a crash and a lock held by another session.

### Approach

1. Parse `cleanup_on_cancel`. The default is `true`. The flag decides only what happens on stop or error. Every run is recorded.
2. Open a dedicated state connection to destination shard 0. Create `pgdog.resharding` with idempotent DDL. Take the session advisory lock on the key (source, destination, publication) with `pg_advisory_lock`. The connection's `lock_timeout` is `[resharding] state_heartbeat_interval` (default 5 s), so a run waits that long for an old session to end, then fails. Fail if the key has a row.
3. Probe the slots before the run creates them. If all slots exist, the run reuses them, and a live run keeps them on stop. If only some slots exist, refuse.
4. Capture the config snapshot: the shard counts and sharding rules of both clusters.
5. Insert the row right after the key check: command with its options, publication, slot name, stage `initializing`, config snapshot, owner task (instance id, run id, task id), format version, start time. A stop or error in `initializing` follows `cleanup_on_cancel` as in step 8. After a crash in `initializing`, the row stays. A resume then runs pre-data again and creates the missing slots, and abort drops every slot with the run's name.
6. Write `copy_tables` when the copy path has created all forward slots. Write `replication` when replication has all forward slots and origins.
7. Every `[resharding] state_heartbeat_interval` (default 5 s) the store runs a heartbeat query on its state connection. A state query that leaves the connection unusable reconnects, takes the lock again and runs again, up to `[resharding] retry_max_attempts` times with `retry_delay` between attempts. A hung connection ends at the socket in about 2 minutes. The run stops only if another session holds the lock. A heartbeat that cannot reconnect logs a warning and tries again at the next interval.
8. On stop, error, shutdown or lock loss, with `cleanup_on_cancel false`: stop tasks, keep slots and origins, release the lock. With `true`: drop the slots that the run created and all its origins, then delete the row and release the lock. A broken state connection reconnects as in step 7. If the drop fails, or another instance holds the lock, the row stays, so abort can finish the cleanup. After a crash, Postgres frees the lock and the row stays.
9. The cutover keeps the row and the lock. Stage 5a describes its steps, its failures and the reverse phase.
10. At the end of a run with no cutover, delete the row.

Before the cutover, every automatic cleanup path skips runs with `cleanup_on_cancel false`. For them, only abort and the normal run end drop objects.

Abort runs as the registered task `AbortReshardingTask`. Admin and CLI use the same task. `SHOW TASKS` lists it, and `STOP_TASK` can stop it. The command finds the row by its key (source, destination, publication). Before the task starts, the command checks the row: the command kind, the slot when it is given, and the lock. A mismatch, or a lock that a running run holds, is an error at once. Abort never stops a run, on this instance or on another one. The task takes the lock, so a run that starts again between the check and the task makes the task fail with the same error. Then the task drops every slot with the run's name, all its origins and the row. This includes slots that existed before the run: after abort, nothing can be continued. Each phase skips missing objects, so a failed abort can run again. Abort does not check the config snapshot.

The config snapshot holds the shard counts and the `sharded_tables`, `sharded_mappings`, `omnisharded_tables` and `sharded_schemas` entries of both databases, as the serde JSON of the config structs. The compare reads the stored entries with the current config structs, and a field that a stored entry lacks reads as its default. So an upgrade that adds a config field does not report a change. Config fields are never removed or renamed between versions. A downgrade is different: `sharded_tables` and `sharded_mappings` refuse unknown fields, so an older pgdog reports a newer field as a change and refuses the resume. This is intended, because the older pgdog cannot apply that field. Resume is supported only between close pgdog versions. Every field is critical. Shard hosts are not stored: a failover or a DNS change keeps the same databases. The stored slots and origins prove that the databases are the same. Stage 1 stores the snapshot only. Stage 2 compares it with the live config and refuses a resume on a mismatch.

`SHOW RESHARDING` reads the state table on shard 0 of each configured database at query time. A held lock in `pg_locks` means `running`, no lock means `paused`. The scan never takes the lock. `instance` is the instance that started or last resumed the run. `task_id` is its root task while the run is running, so `STOP_TASK` on that instance stops it. It is null while the run is paused, because task ids are valid only in the process that created them. When a resharding starts, it checks its own key (an existing row refuses a fresh start; a resume checks the command, slot and config). It then reads the rest of its destination's state table: a running row is logged as in progress, a paused row gets a warning as an unfinished resharding.

Exclude the state table from the schema dump. A later run can use this destination as its source.

### Interface changes

- RESHARD, COPY_DATA and REPLICATE accept the option `cleanup_on_cancel <bool>`, default `true`. `WITH (cleanup_on_cancel false)` starts a resumable run. A bare `cleanup_on_cancel` means `true`. Accepted values: `true`, `false`, `on`, `off`.
- RESHARD and REPLICATE now accept `WITH (...)` options, as COPY_DATA does. The replies do not change.
- RESHARD, COPY_DATA and REPLICATE accept `WITH (abort)`. It aborts the unfinished resharding with the key (source, destination, publication) of the command, before the cutover. The reply is one column `task_id`, the abort task. `abort` together with `cleanup_on_cancel` is refused. COPY_DATA refuses `abort` with `tables_only`.
- CLI `data-sync --cleanup-on-cancel <true|false>` (default `true`) and `data-sync --abort`. `--abort` conflicts with `--cleanup-on-cancel`, `--replicate-only`, `--tables-only`, `--sync-only` and `--skip-schema-sync`.
- `SHOW TASKS` does not change for reshard and replication tasks. The abort task shows as `abort <command> <source> -> <destination>`.
- New `SHOW RESHARDING`. Columns: `source`, `destination`, `command`, `publication`, `stage`, `state`, `instance`, `task_id`, `replication_slot`, `started_at`, `resumed_at`. `task_id` is null while the run is paused. `resumed_at` is null until the first resume. A row that this version cannot read shows its key and `unsupported: <error>` in `state`. A state table that cannot be read shows `error: <error>` in `state`, the database names that share it in `destination`, and null in the other columns.
- No startup scan. `SHOW RESHARDING` lists each unfinished resharding. A new resharding logs each other unfinished resharding on its destination.
- Control plane: a new field `cleanup_on_cancel` on the reshard and replication definitions. A missing field reads as `true`. A new definition kind `abort_resharding`. The abort task reports the generic task status. All changes are additive.
- New table `pgdog.resharding` on destination shard 0. `pg_dump` in schema sync excludes it.
- The state connection uses `application_name` `pgdog_resharding:<instance_id>`. It holds the advisory lock `(hashtext('pgdog.resharding'), hashtext('<source>/<destination>/<publication>'))`. The first half is the namespace of all resharding locks.
- Before the cutover, STOP_TASK on a resumable run pauses it and keeps its slots and origins. STOP_TASK on a run with `cleanup_on_cancel true` drops its slots and origins as today, then deletes its row. After the cutover, STOP_TASK drops the reverse slots and origins for every run.
- Every run, also with the default `cleanup_on_cancel true`, writes a row and takes the lock. A second run with the same key is refused while the first one runs or has a row.

### Tests

|#|Scenario|Expected result|
|---|---|---|
|1|COPY_DATA `WITH (cleanup_on_cancel false)`. STOP_TASK during replication.|Paused in `SHOW RESHARDING`, also after a restart. Forward slots and origins still exist.|
|2|`WITH (abort)` after 1.|Row gone. All slots with the run's name and all its origins gone, also slots that existed before the run.|
|3|REPLICATE with the default `cleanup_on_cancel true`. STOP_TASK.|A row while it runs. On stop, today's cleanup, then the row is deleted.|

Unit tests on a real Postgres: lock conflict with the owner name, writes reconnect and take the lock again after the lock connection is lost, the relock waits for the lock holder, writes with an old row id, writes after a failed relock. Unit tests for the config validator. An integration test proves that a stop during reverse replication drops the reverse slots and origins, deletes the row and releases the lock.

Result: a stopped run shows paused with its slots, and abort drops every slot and origin of the run.

## Stage 2. Replication resume

Goal: a resumable REPLICATE run survives stop and crash. It continues from slot confirmed flush with no duplicate apply.

### Approach

What exists when a start command with `WITH (resume)` runs:

|Source|Data|
|---|---|
|State table|Command with its options, publication, slot name, stage, config snapshot, format version|
|Source catalog, per source shard|The slot, its confirmed flush position and its WAL status|
|Destination catalog, per destination shard|The origin and its progress: the last source commit applied on that shard|
|Config|The source and destination clusters and their shard counts|

Nothing from the old process survives: no task tree, no in-memory state, no open streams.

How resume rebuilds the run:

1. The command builds the run state in resume mode. Before it registers the task, it reads the row and checks the command kind, the slot and the lock. A held lock refuses with the lock owner. Without a slot argument, the run takes the stored slot.
2. The command takes the lock and reads the row again. It validates the full command, the slot, the config snapshot and the stage.
3. It loads the slots and the origins in parallel. Every slot must exist and still have its WAL. At stage `replication`, every origin must exist. The resume never resets origin progress. At `copy_tables`, the resume loads the slots only, see Stage 3. At `initializing`, it loads nothing: the run starts again under the same row, runs pre-data again, reuses the slots that exist and creates the missing ones. A resume at a later stage never creates a slot.
4. Only after these checks, the command writes the new owner and `resumed_at`. A failed check leaves the row unchanged and releases the lock.
5. The loaded slots and origins go into the shared run state. Replication finds them and skips creation. A resumed run is always resumable: a stop or an error keeps its slots, origins and row.
6. A REPLICATE run has no copy, so its table watermarks start at zero. A replicate-only RESHARD run runs its pre-data and post-data schema sync again. Both skip existing objects.

How replication continues without duplicates:

- Each stream starts from its slot. Postgres starts at the slot's confirmed flush position. pgdog moves that position only after every destination shard has made the change durable, so no change after it is lost.
- Postgres can send again the changes between the confirmed flush position and the last change applied on a shard. Each destination shard skips every transaction at or below its origin progress.
- Each shard updates its origin in the same transaction as the applied changes. Origin progress and data therefore always agree on each shard.
- Changes for a table at or below its copy LSN are skipped, because the copy already has them.

At `initializing`, a resume creates the missing slots, because the run has not used them yet. The stage `replication` is written only after all forward slots and origins exist. So a missing slot or origin at a later stage means that someone dropped it, and the run cannot continue safely.

### Interface changes

- RESHARD, COPY_DATA and REPLICATE accept `WITH (resume)`. No new command. `resume` together with `abort` or `cleanup_on_cancel` is refused.
- CLI `data-sync --resume`. It conflicts with `--abort` and `--cleanup-on-cancel`. Without `--replication-slot`, the stored slot is used.
- Origins of resumable runs keep their progress across restarts.
- The task definitions `reshard` and `replication` get the fields `run`, the id of the run, and `resume`, which is true when the task continues a stored run. pgdog opens the run before the task starts, so every task, also the first one, sends the run id. A missing `run` reads as empty, and a missing `resume` reads as false.
- New errors: `replication slot "…" lost its WAL and cannot be used`, and `resharding … copied tables, and a copy cannot resume yet; abort it with WITH (abort) and start again`. Stage 3 removes the second error.

### Rules

- Slot: must exist. Refuse if it is missing or its WAL is lost (`wal_status = lost`). Abort still drops a slot that lost its WAL.
- Origin: must exist. Refuse if it is missing. A new empty origin has no progress, so a replay could apply changes twice or lose them. Never reset the progress of an existing origin.
- Validator: the lock is free, the format version is known, the config snapshot has no critical mismatch, shard counts match, the stage is `copy_tables` or `replication`, all slots exist. At `replication`, all origins also exist. On failure, only abort is possible.

A RESHARD run that copied data needs copy LSNs as watermarks. Stage 3 stores them. Before Stage 3, only REPLICATE runs and replicate-only RESHARD runs resumed.

### Tests

|#|Scenario|Expected result|
|---|---|---|
|4|SIGTERM and SIGKILL of a replicate-only `data-sync`. Resume.|Paused before resume. No duplicate keys. Data check passes. Covered by `integration/replication/resume/run.sh`.|
|5|Resume of a running run.|Refused with the lock holder. Covered by the Rust test `admin::resharding::resume`.|
|6|Resume after a destination row was deleted during the pause.|The deleted row does not come back, so no change is applied twice. Covered by `admin::resharding::resume`.|

Unit tests on a real Postgres: a resume loads the stored slots and all origins before replication, and keeps origin progress. A missing slot or origin refuses the resume and leaves the row unchanged. A check without a slot takes the stored slot.

Result: forward replication resumes after stop or crash with no duplicates.

### Open questions

- Synced LSNs: we assume they are not needed after table sync. If a test shows duplicates, store a synced LSN per part.

#### Task state across attempts

The exact behavior is not decided yet.

Facts:

- The pgdog task registry is in memory. Task ids start again after a restart.
- The control plane keeps task updates in memory, per token, instance and process run.
- After a crash, the old task sends no final update. The UI can show it as running.
- A resumed run starts a new task tree with new ids and new progress counters.
- A run can be resumed by another pgdog instance, or by an instance with another token. The control plane does not show tasks across tokens.

Needs:

- Link all attempts of one run. The link must not depend on the instance, the token or the task id. The run `id` in the state table is this link: every attempt of the run keeps it.
- Show that a task is resumed, and which attempt it continues.
- End the old attempt in the UI (for example "interrupted") when the run is resumed or aborted.
- Show done parts as done, not as zero progress.
- Decide whether progress counters are restored. Restored counters need more stored data.

## Stage 3. Copy and table sync resume

Goal: COPY_DATA and RESHARD survive a stop or crash during copy and table sync. Complete parts are not copied again. pgdog never truncates destination tables.

### Interface changes

- No new commands.
- The copy always uses 2PC, on every destination, also with one destination shard, when client 2PC is off, and with `cleanup_on_cancel true`. Each parallel table copy holds one prepared transaction on every destination shard. A copy start refuses a destination shard if `max_prepared_transactions` is less than the number of parallel copies: the sum, over the source shards, of the resharding replicas × `resharding_parallel_copies`. The Postgres default of 0 refuses every copy. The check leaves no room for client 2PC or for a second run on the same destination server.
- The copy runs `PREPARE TRANSACTION` and `COMMIT PREPARED` itself. It does not use the 2PC `Manager` or its WAL. The transaction name is `__pgdog_rsh_<run>_<source shard>_<source table oid>_<destination shard>`. These transactions are not in `SHOW TRANSACTIONS`.
- Copy progress is stored in the table `pgdog.resharding_copy` on each destination shard (shard marker).
- Every run kind creates `pgdog.resharding_copy` on every destination shard when it touches copy state: the copy, a resume, an abort, a cleanup after `initializing` and the run end. This includes REPLICATE runs that copy nothing. The destination role needs CREATE on every destination shard, and every destination shard must be reachable for these steps.
- A start command with `WITH (resume)` accepts runs stopped in pre-data schema sync, copy, post-data schema sync, table sync and replication, for all commands. A run at `initializing` runs pre-data again and creates its missing slots.
- `WITH (abort)` also finishes the prepared transactions of the run and deletes its markers.
- A fresh copy into a destination table that has rows is refused before any data moves. Abort keeps the copied rows and deletes the markers, so a new run after an abort is refused until the operator truncates or drops the copied destination tables.
- New errors: `max_prepared_transactions` below the number of parallel copies on a destination shard; a part lost on some shards; destination tables with rows that the run did not copy; a prepared transaction with the run prefix that pgdog did not create.
- Removed errors: `resharding … copied tables, and a copy cannot resume yet`; the wait for the 2PC `Manager` cleanup after a failed copy commit.
- `[resharding] two_pc_cleanup_timeout` is no longer used by the copy.

### Table copy

The copy splits the work into parts. A part is one publication table from one source shard. Each part is all or nothing on every destination shard, and records its own completion on the destination, so a resume knows which parts are done without any write to the state row.

```mermaid
sequenceDiagram
    participant Src as Source shard N
    participant P as pgdog copy
    participant D0 as Destination shard 0
    participant D1 as Destination shard 1

    P->>Src: temporary slot, snapshot at copy LSN
    P->>D0: BEGIN
    P->>D1: BEGIN
    Src-->>P: COPY rows of the table
    P->>D0: rows routed to shard 0
    P->>D1: rows routed to shard 1
    P->>D0: insert marker (source shard N, source table OID, name, copy LSN)
    P->>D1: insert marker (source shard N, source table OID, name, copy LSN)
    P->>D0: PREPARE TRANSACTION
    P->>D1: PREPARE TRANSACTION
    Note over P,D1: all shards prepared: commit decision made
    P->>D0: COMMIT PREPARED
    P->>D1: COMMIT PREPARED
    Note over D0,D1: part done: rows and marker durable on every shard
```

Every destination shard gets the transaction and the marker, also when it gets no rows. The marker commits or rolls back with the rows. A committed marker on any shard proves that all shards prepared, because the first commit starts only after all prepares.

If a `PREPARE TRANSACTION` fails, the copy drops its connections and runs the resolver below for this part, on new connections. No shard has a committed marker, so the resolver rolls back the shards that prepared, and the part retries. If a `COMMIT PREPARED` fails, every shard prepared, so the decision is commit. The copy drops its connections and runs `COMMIT PREPARED` for this part on every shard, on new connections. SQLSTATE `42704` (already finished) is ignored. While SQLSTATE `55000` (transaction busy) is returned, the copy waits and tries again, for up to 60 seconds. The copy then reads the markers. If every shard has the marker, the part is done. If no shard has it, the part retries. If a marker is on some shards only, the copy fails with `CopiedTableLost`. This error does not retry, so the run stops.

The resolver finishes the prepared transactions of the run. It finds them by the name prefix `__pgdog_rsh_<run>_` in `pg_prepared_xacts` of the current database on each destination shard:

```mermaid
flowchart TD
    PREPARED["Prepared transaction of the run<br/>for part P on shard S"] --> MARK{"Committed marker of P<br/>on any shard?"}
    MARK -- yes --> COMMIT["COMMIT PREPARED"]
    MARK -- no --> ROLL["ROLLBACK PREPARED"]
```

A name with the run prefix that does not parse as `<source shard>_<source table oid>_<shard>` gets a warning and is skipped, because pgdog did not create it. SQLSTATE `42704` (already finished) is ignored. On SQLSTATE `55000` (transaction busy), the resolver waits and tries again, for up to 60 seconds.

After the resolver, the copy reads the markers and gives each part one status:

|Status|Facts|Action|
|---|---|---|
|Done|A marker on every destination shard, with one copy LSN|Skip. Use its copy LSN as the watermark.|
|Not done|No marker|Copy the part.|
|Lost|Markers on some shards only, or different copy LSNs|A failover lost data. Refuse.|

A part copied again gets a later copy LSN. The forward slot was created before every copy, so replication still covers every change after each part's copy LSN.

### Marking a part complete

|Data|Where|Written when|
|---|---|---|
|Part key: source shard, source table OID|Shard marker row (`source_shard`, `source_table_oid`)|With the commit decision|
|Table schema and name|Same row|Same time. Only for messages and for the match with the publication.|
|Copy LSN|Same row|Same time. It is the watermark for table sync and replication.|
|Commit decision|A committed marker on any shard|After all shards prepare, before the first commit|
|Prepared transactions|`pg_prepared_xacts` on each destination shard. The name holds the run, the part and the destination shard.|By Postgres, at `PREPARE TRANSACTION`|

Nothing else is stored per part. Row counts and attempts are in the logs only.

The database key of a marker is (run, source shard, source table OID). The match with the publication also compares the schema and the table name. Physical replicas of a source shard have the same OIDs, so a copy from a replica gives the same key. A table that was dropped and created again gets a new OID. Its old marker then matches no publication table, and the copy logs a warning and ignores the marker. The table itself is pending again, so the check in step 6 refuses it while the destination table still has rows. A renamed table keeps its OID and gets a new name. The copy refuses the resume with `CopiedTablesRenamed`, because a new copy would hit the primary key of the old marker. The transaction name holds the run UUID and numbers only, so it needs no escaping.

A part is one (source publication table, source shard). Child partitions of a partitioned table are separate parts, each with its own copy LSN, also when they map to one destination parent. The copy writes the rows of a child partition through the destination parent. The check for rows in step 6 reads the destination table with the name of the source child partition. So the destination must have the same partition layout as the source. Otherwise the check fails with an undefined table error.

Postgres flushes `PREPARE TRANSACTION` and `COMMIT PREPARED` to disk, also with `synchronous_commit = off`. So a committed part is complete and durable on every shard.

|Failure|Destination|Action|
|---|---|---|
|F1: crash before all shards prepare|No shard committed|Roll back prepared transactions. Copy again.|
|F2: crash after all shards prepare, before the first commit|No shard committed|No marker: roll back, copy again.|
|F3: crash during `COMMIT PREPARED`|Some shards committed|Markers on some shards: commit the remaining shards.|
|F4: connection lost during `COMMIT PREPARED`|Unknown on one shard|While pgdog runs: commit every shard on new connections. After a crash: resolved as F2 or F3.|
|F5: failover to an async standby after commit|Part can be missing on one shard|Markers missing on that shard. Refuse.|

Without truncate, a part that a failover lost cannot be copied again, because its rows on other shards stay. Resume can only detect the loss and refuse. The operator then aborts the run, truncates or drops the copied destination tables, and starts a new run.

The table list of the publication and `pg_dump` in schema sync exclude `pgdog.resharding_copy`, as they exclude `pgdog.resharding`. A later run can use this destination as its source.

### Approach

The copy runs these steps in order. Every check that can refuse the run comes before slot creation, so a refused fresh run creates nothing.

1. Load the publication tables. Check the replica identity.
2. Create `pgdog.resharding_copy` on every destination shard. Check that `max_prepared_transactions` on every destination shard is at least the number of parallel copies.
3. Run the resolver for all parts of the run. It runs before slot creation, because a new logical slot waits for running transactions, and a prepared transaction counts as running when the source and the destination are on one server.
4. Read the markers and give each part its status. Refuse lost parts.
5. Warn about each copied part that is no longer in the publication. Its rows stay on the destination, and replication no longer sends its changes. A table that is in the publication and has no done part is copied now, also at stage `replication`: for example a table added during a pause gets its own copy LSN as its watermark. Replication checks the copy too: when it starts in a run that copies data, it fails with `ReplicationWithoutCopy` if a table has no copy LSN. Such a table joined the publication after the copy listed its tables, and logical decoding does not send its earlier rows. No stream wrote to the table, so a resume copies it. With `cleanup_on_cancel` true, the failure removes the run, as every other failure does. DDL is not replicated: the pre-data rerun creates the table, or with `skip_schema_sync` the operator does.
6. Refuse if a destination table has rows and no done part from any source shard. pgdog never truncates. This check also runs on fresh runs.
7. Create the forward slots only if the run has none. A resumed run already has its slots.
8. Write the stage `copy_tables`. Copy only the parts that are not done.
9. Give the copy LSN of every part, done or copied now, to table sync and replication.

A failed part copy retries. Each retry first runs the resolver for its part and reads its marker. If the marker exists, an earlier attempt committed, and the retry ends with that copy LSN.

A resume runs the whole pipeline again:

- The resume runs the resolver for all parts of the run before any task starts. A prepared copy transaction holds locks on its destination table, and pre-data schema sync waits for these locks.
- Pre-data schema sync runs again and skips existing objects.
- The copy follows the steps above, so it skips done parts.
- Post-data schema sync, table sync and replication run again. Table sync reaches its targets at once if it already finished.
- At `copy_tables`, the resume loads the slots only. The origins do not exist yet or have no progress, so replication creates them again. At `replication`, the resume loads the slots and the origins, as in Stage 2.

The copy and the run end:

- A stop or a crash leaves the prepared transactions and the markers on the destination. The next retry, resume, abort or cleanup resolves them.
- Abort, and a cleanup on stop with `cleanup_on_cancel true`, resolve the prepared transactions of the run and delete its markers first. On an error, they keep the slots, origins and row, so that a later abort can finish.
- `ReshardingController::close` ends a run on success, at the end of COPY_DATA, RESHARD and REPLICATE. It releases the copy first, then drops the slots and origins, then deletes the row. A failure keeps the row, so a later abort can finish. A RESHARD run without replication (`--sync-only`) ends with `close_keeping_slots`, so a later run replicates from its slots.

### Tests

|#|Scenario|Expected result|
|---|---|---|
|6|STOP_TASK during copy. Resume.|Complete parts not copied again. No truncate. Data check passes. Covered by `integration/copy_data/resume/run.sh`.|
|7|SIGKILL during copy. Resume.|As 6. No prepared transactions remain. Covered by `integration/copy_data/resume/run.sh`.|
|8|Pause during copy. Drop a copied table. Resume.|A warning names the copied part. The other parts are copied or skipped as usual. Covered by the Rust test `tests::copy_data::copy_ignores_a_copied_part_outside_the_publication`.|
|13|pgdog stops after all shards prepare, before the first `COMMIT PREPARED`. Resume.|Rolled back and copied again. Covered by the Rust test `run::copy::test::resolve_rolls_back_without_committed_marker`.|
|14|pgdog stops after shard 0 commits, before shard 1. Resume.|Shard 1 committed. Part not copied again. Covered by `run::copy::test::resolve_commits_after_one_shard_committed`.|
|15|Kill a destination Postgres right after a part commits. Restart it. Resume.|The part is still there. Not covered by an automatic test.|
|16|The link to one destination shard breaks during `PREPARE TRANSACTION` or `COMMIT PREPARED`, while pgdog runs.|The prepared shards roll back and the part retries, or the failed shards commit on new connections. Each shard holds its rows once, and no prepared transaction stays. Covered by `integration/copy_data/commit_sync`.|
|17|One COPY_DATA run is stopped and resumed at `initializing`, in the copy and in the replication, with SIGKILL and STOP_TASK, while pgbench writes. Then cutover.|Every resume continues the run. A resume is refused before the run, while it runs and after the cutover. All data is on the destination. Covered by `integration/resharding/resume.sh`.|

Rust tests on a real Postgres also cover: a lost part; a prepared transaction with the run prefix that pgdog did not create; a PREPARE failure that rolls back the prepared shards; a retry that finds the commit of an earlier attempt; a copy that skips done parts; a fresh copy into a non-empty table; a copied part that left the publication; the release of markers and prepared transactions by abort, cleanup and run end; and a resume at `copy_tables` with slots and without origins.

Result: a copy crash never copies complete parts again, never truncates, leaves no prepared transactions after the resume, and RESHARD runs resume in copy, table sync and replication.

## Stage 4. Schema phase resume

Goal: RESHARD with schema sync resumes in every forward phase.

### Approach

A resume runs pre-data, post-data and post-data validation again. The stage never skips them: it records only the run objects (slots, origins).

- A statement whose object exists fails with `42P07`, `42710`, `42723`, `42809` or `42P16` and is skipped. Views, functions, aggregates and plain triggers use `CREATE OR REPLACE`.
- Pre-data ignores errors. Post-data fails on other errors, except in replicate-only runs.
- Post-data adds a foreign key on a normal table as `NOT VALID`. A foreign key on a partitioned table is added in full, and its errors are ignored.
- Each index of a normal table or partition: cancel its running build, drop it if INVALID, build it with `CREATE INDEX CONCURRENTLY IF NOT EXISTS`. The `ON ONLY` index of a partitioned parent is never dropped.
- Schema sync connections set `client_connection_check_interval` to `10s`, so Postgres stops an orphan build soon after pgdog stops.
- Validation runs `VALIDATE CONSTRAINT` again at its `[resharding] post_data_validation` stage. At `after_cutover` it is not resumable.
- A table that joined the publication during a pause gets created, copied and indexed by the rerun. A skip by stage would lose it.

### Interface changes

None. A start command with `WITH (resume)` accepts runs stopped in schema phases.

### Tests

|#|Scenario|Expected result|
|---|---|---|
|9|SIGKILL during a concurrent index build. Resume.|No INVALID index stays. All index definitions match the source. Covered by `integration/schema_sync/resume.sh` and the Rust test `tests::schema_sync::post_data_rerun_rebuilds_only_invalid_indexes`.|

Result: every forward phase of RESHARD is resumable.

### Open questions

None.

## Stage 5a. Cutover recovery (open source)

Goal: a stop, an error or a crash at any cutover step does not lose the run, and never sends writes to two clusters. This stage covers one pgdog instance. Stage 5b covers a fleet. This stage does not resume reverse replication. Stage 6 adds that.

### Before this stage

- The cutover first ran `close_run`. It cleaned up the copy, dropped the forward slots and origins, deleted the row and released the lock. Then it created the reverse slots, swapped the config in memory and resumed traffic.
- A stop or an error after `close_run` lost the run. The row and the forward slots were gone, so `WITH (resume)` and `WITH (abort)` failed with `NoResharding`.
- The swap is in memory only. A restart reads the config files. If the operator did not change them, traffic goes to the old source, which does not have the writes made after the cutover.

### Stage values

Two new values. The format version does not change. An older pgdog cannot parse a row with these stages, and refuses it.

|Stage|Written|Meaning|
|---|---|---|
|`cutover`|Before traffic stops|Traffic can be stopped. The objects of the other direction can exist. The objects of the current direction still exist.|
|`reverse_replication`|After the swap, before traffic resumes|The swap is done. Clients can write to the new cluster. The run replicates in the reverse direction.|

A stage write can move the stage back. pgdog logs every change as `stage <old> -> <new>`. Four paths move it back: a catch-up timeout and a resume move `cutover` back to `replication`, a forward cutover that fails after the swap writes `cutover` again, and the commit of a rollback cutover moves `reverse_replication` back to `replication`. A resume after the copy does not write `copy_tables` again.

The reverse slots are named `<slot>_rev_<shard>`. Their origins are named `__pgdog_origin_<slot>_rev_<slot shard>_<origin shard>`: the first number is the shard that holds the slot, the second is the shard that holds the origin. The names never clash with the forward objects, so both sets can exist on one Postgres instance. Postgres cuts a slot name after 63 bytes, which can remove the shard number. So a new run refuses a slot name that is too long for the suffixes: at most 57 bytes with up to 10 shards.

### Cutover order

```mermaid
sequenceDiagram
  participant C as pgdog
  participant R as Row
  participant S as Source
  participant D as Destination
  C->>R: stage cutover
  C->>S: stop traffic, cancel queries, catch up
  C->>D: drop leftover reverse slots, create reverse slots
  C->>S: create reverse origins
  C->>C: swap the config in memory
  C->>R: stage reverse_replication (commit point)
  C->>C: resume traffic, log the config change
  C->>S: drop forward slots
  C->>D: drop forward origins
```

The write of `reverse_replication` is the commit point. Clients write to the new cluster only after it.

- Before the commit point, every failure rolls back: swap back if the swap ran, then resume traffic on the source. Traffic does not wait for the cleanup. If the commit write of a forward cutover ran, pgdog writes `cutover` again, because the result of the commit can be unknown. Then the run ends as `cleanup_on_cancel` says. A clean-up drops the objects of both directions, and keeps the row if a drop fails, so abort can finish. A pause drops only the new objects and stays at `cutover`; a resume drops what stays. A catch-up timeout continues forward replication.
- The commit after the swap and the swap back each have a time limit of one third of the cancel timeout of the root task. A stop inside this window does not reach the hard abort.
- If the swap back fails, traffic stays stopped. pgdog logs both errors and tells the operator to restart pgdog with the config files. The run ends as after any other failure. If the row still exists, resume or abort the run.
- After the commit point, no step goes back. A failed drop of the old-direction objects only logs a warning with their names. Abort removes what stays.
- A rollback cutover runs the same order in the other direction. It does not write `cutover`, because the run is already past that stage. Its commit writes `replication`.

### Finding the row

The row never moves. It stays on shard 0 of the new cluster. Before the swap, the new cluster is the destination. After the swap, it is the source. A rollback cutover makes it the destination again.

Resume, abort and the start check first read the row on shard 0 of both clusters without the lock. They refuse at once when another session holds the lock of the row. Resume and abort also refuse at once when the row does not match the command or the slot. Then they take the lock on both clusters at the same time and read the row again. They keep the lock only where the row is. The location and the stage decide a resume:

|Row found on|Stage|Meaning|Resume|
|---|---|---|---|
|Destination|Up to `replication`|Forward run|Continues.|
|Destination|`cutover`|Stop or crash before the commit point|Drops the reverse objects, writes `replication` and continues forward replication.|
|Destination|`reverse_replication`|The swap is done, but the live config is not swapped, for example after a restart with old config files. Or the cutover failed, and pgdog could not write `cutover` again. The row is the same in both cases|Refused with `the config is not swapped`. The log shows the run, instance, task and slot, and links to the cutover documentation. Stop client traffic before any other step, then see "Restart with old files" below.|
|Source|`cutover` or `reverse_replication`|Reverse phase|Refused with `the reverse phase cannot resume`, until Stage 6. Abort works.|
|Source|Up to `copy_tables` or `replication`|The live config does not match the run|Refused with `the record is on the source before the cutover`.|
|Both|Any|Not possible in normal flow|Refused. The log prints both addresses. Delete the stale row by hand.|

- When the source and the destination are one cluster, pgdog reads only the destination.
- The lookup opens the state store on both clusters, which runs the DDL and takes the lock. So a source or destination role without CREATE fails the command at its first step, before the run creates a slot.
- A new run looks for a row on both clusters before it opens its own store, and refuses if a row with the same key exists. So a new run cannot start during the reverse phase.
- `SHOW RESHARDING` reads shard 0 of every database. A paused run at `reverse_replication`, found in a database with the destination name of the run and not the source name, shows the state `config not swapped`.

### Reverse phase

- The row stays at `reverse_replication`, and the run holds the lock.
- STOP_TASK ends the migration: drop the reverse slots and origins, clean up the copy, then delete the row and release the lock. A failed drop keeps the row, so abort can finish.
- An error also ends the run in the same way, for every value of `cleanup_on_cancel`. Stage 6 changes this.
- A crash keeps the row at `reverse_replication`, with the reverse objects and any forward objects that the cutover did not drop. Abort removes them.

### Abort

Abort works at every stage. It does not depend on the direction. It cleans up the copy, drops every slot and origin of the run in both directions on both clusters, then deletes the row. A missing object is not an error. Abort does not change the config or move traffic. Destination data stays.

### Config after the cutover

pgdog does not write the config files, in open source and in enterprise. After the commit point, pgdog logs a warning with a link to the [cutover documentation](https://docs.pgdog.dev/features/sharding/resharding/cutover/). The operator must update `pgdog.toml` and `users.toml` of every instance before the next restart or `RELOAD`. First set `database_name` in the `[[databases]]` entries that have none. Then swap the source and destination names in each of these fields:

|File|Entries|Field|
|---|---|---|
|`pgdog.toml`|`[[databases]]`|`name`|
|`pgdog.toml`|`[[sharded_tables]]`, `[[sharded_mappings]]`, `[[omnisharded_tables]]`|`database`|
|`pgdog.toml`|`[[mirroring]]`|`source_db` and `destination_db`|
|`users.toml`|`[[users]]`|`database`|

After a rollback, the files from before the cutover are correct.

- While the row exists, a restart with old files does not lose the run. Resume refuses with a link to the cutover documentation, and `SHOW RESHARDING` shows `config not swapped`. The row does not protect the traffic: after such a restart, traffic goes to the old source. A later swap does not move these writes to the new cluster.
- After STOP_TASK ends the migration, no row exists. A restart with old files sends traffic to the old source.
- A normal shutdown (SIGTERM) in the reverse phase has the same effect as STOP_TASK: it drops the reverse objects and deletes the row. If the files are old, the next start sends traffic to the old source, and `SHOW RESHARDING` shows nothing. Changes that reverse replication did not apply before the stop exist only on the new cluster. pgdog logs the warning about the config files only at the cutover, not at the stop. Stage 6 keeps the run on a shutdown.
- Open source has no fleet coordination. A cutover with several pgdog instances needs Stage 5b.

#### Restart with old files

After a restart or a `RELOAD` with old files, traffic goes to the old source. Its new writes are not on the new cluster. A resume cannot fix this. If the row is at `reverse_replication` and the state is `config not swapped`:

1. Stop client traffic to both databases.
2. Find the result of the cutover in the pgdog log from before the restart. `the running config changed` means that it completed. `cutover failed` means that it did not.
3. If the cutover completed, copy the writes that the old source took after the restart to the new cluster by hand. Then update the files, restart pgdog and start client traffic.
4. If the cutover failed, do not change the files. The old source has all the writes, so start client traffic.
5. In both cases, abort the run to drop its slots, origins and row.

### Interface changes

- New stage values `cutover` and `reverse_replication`. The format version stays 1.
- `SHOW RESHARDING` shows the new stages, and the state `config not swapped`.
- `WITH (abort)` works after the cutover and on both clusters.
- New errors: `resharding … cannot resume at stage …: <reason>`, and `resharding … has a record on both clusters; delete the stale record by hand`.
- The reverse slots and origins have the new names `<slot>_rev_<shard>`.
- A slot name that is too long for the suffixes is refused when the run starts.
- A log line with the config change after each cutover.
- CUTOVER: no new syntax.

### Tests

The integration scripts `resume.sh` and `cutover.sh` cover these scenarios:

|#|Scenario|Expected result|
|---|---|---|
|10|SIGKILL, SIGTERM or STOP_TASK at the `cutover` stage. Restart. Resume.|The forward slots stay. `SHOW RESHARDING` shows paused. Resume writes `replication`, and no reverse slots stay.|
|11|The cutover succeeds.|One row at `reverse_replication`. The lock is held. `SHOW RESHARDING` shows running. A resume and a new run are refused.|
|12|Restart with old files after the cutover. Resume.|Resume refuses with `the config is not swapped`. `SHOW RESHARDING` shows `config not swapped`.|
|13|Abort after the cutover.|No row, slots or origins of the run stay on any of the four Postgres ports.|
|14|STOP_TASK in the reverse phase.|Reverse objects dropped. Row deleted. Lock free.|

Result: no cutover failure loses the run, and clients never write to the new cluster before the commit point.

### Open questions

- A crash in a rollback cutover after the swap back is durable (Stage 5b) and before the `replication` write leaves the row at `reverse_replication` on the destination side. Resume reads this as "config not swapped" and refuses. Decide whether this case needs its own mark.

## Stage 5b. Fleet cutover (enterprise)

Goal: every pgdog instance of a deployment switches at the same time. An instance that restarts, joins or reconnects after the cutover serves only the swapped config.

### Today

The enterprise hooks already coordinate the fleet:

|Hook|Control plane action|Waits for peer acks|
|---|---|---|
|`stop_traffic`|Stores the desired maintenance (in Raft when Raft is on). Sends `MaintenanceOn` to every other instance.|Yes|
|`cancel_queries`|Sends `CancelQueries`.|Yes|
|`sync_config`|Sends the full config of the cutover instance as `UpdateCutoverConfig`. Stores nothing.|Yes|
|`resume_traffic`|Clears the desired maintenance. Sends `MaintenanceOff`.|No|

A peer applies `UpdateCutoverConfig` in memory only. At startup, with `control.required`, an instance starts paused and waits for the desired maintenance from the control plane. Raft is off by default.

Gaps:

- A failed `sync_config` leaves some peers on the new config and some on the old one. The cutover instance resumes only local traffic. The peers stay paused.
- A peer that restarts or scales up reads its files and sends traffic to the old source.
- A running instance that reloads its config reads its files and sends traffic to the old source. This needs no operator: with pool size scaling on, a change of the process count from the control plane (`SetProcesses`) calls `reload`. So a scale-up after the cutover can undo the swap on every running instance.
- A peer that connects during the dispatch never gets the config.
- `sync_config` sends the full config of one instance, so it overwrites settings that differ between instances. Not verified by a test.
- Without Raft, a control plane restart loses the desired maintenance.

### Approach

1. **Desired swap record.** The control plane stores one record per cutover: the run id, a generation and the database entries of both names after the swap. An instance applies it by replacing those entries in its own config. The apply is idempotent. `sync_config` sends this record, not the full config.
2. **Commit before dispatch.** In the Stage 5a order, the swap step becomes: commit the record through Raft, dispatch it to the peers, apply it locally. The Raft commit is the swap that the row location checks. A peer that does not ack stays paused. It never goes back to the old config.
3. **Startup and reload gate.** The maintenance check returns the desired swap records with the desired maintenance. An instance applies them before it leaves maintenance at startup or reconnect. It also applies them to the config that every reload reads, before the config goes live. Fleet cutover needs `control.required = true`.
4. **Crash after the commit.** The cutover instance restarts, applies the record and finds the row on the source side at `cutover`. Resume writes `reverse_replication` and releases the maintenance.
5. **Maintenance release.** A resume at `cutover` releases the desired maintenance, because this run set it.
6. **End of the record.** Each instance already reports its on-disk config to the control plane. When every instance reports files that match the record, the control plane deletes the record. For managed Helm releases, the control plane can update the values.
7. **Raft required.** A fleet cutover refuses to start when Raft is off.

### Interface changes

- Protocol: a desired swap record in the control plane state, a new command to apply it, and the records in the maintenance check response. All changes are additive.
- `sync_config` sends the record.
- Fleet cutover requires `control.required = true` and Raft. Otherwise the cutover refuses.

### Tests

|#|Scenario|Expected result|
|---|---|---|
|16|A peer is down during the dispatch, then starts.|The peer serves the swapped config before it takes traffic.|
|17|Kill the cutover instance after the Raft commit, before the stage write. Restart. Resume.|Row found on the source side. Stage `reverse_replication`. Fleet traffic resumes on the new cluster.|
|18|Restart the control plane leader during the cutover.|The record survives. Peers converge to one config.|
|19|Restart a peer after the files match the record.|The record is gone. The peer reads the swapped config from its files.|
|20|Change the process count after the cutover, with pool size scaling on and old files.|Every running instance reloads and still serves the swapped config.|

Result: no instance serves the old source after the commit point.

### Open questions

- Raft off: refuse (planned), or allow with explicit consent.
- Startup gate scope: pause the whole instance, or refuse only the two swapped databases.
- Helm values: update them at the cutover, or only clear the record when the files match.

## Stage 6. Reverse replication resume

Goal: reverse replication after a cutover follows the same rules as the forward phases. A stop, an error or a crash keeps the reverse slots and their origins, and a resume continues reverse replication from the slot confirmed flush with no duplicate apply. A user asked for this.

### Today

- The replication task runs forward replication, cuts over, then runs reverse replication. Each cutover flips the direction. A cutover in the reverse direction is a rollback.
- The cutover keeps the row and the lock. The row stays at `reverse_replication`.
- STOP_TASK in the reverse phase ends the rollback window: the task reports the migration as complete and drops all reverse slots and origins. A normal shutdown does the same, because both cancel the task in the same way.
- An error in the reverse phase also drops all reverse slots and origins, then deletes the row. A cutover always creates new reverse slots, so none of them existed before the run.
- A crash leaves the row, the reverse slots and the origins. Abort drops them.

### Rules

- Every reverse slot belongs to the run. The reverse phase never keeps a slot because it existed before.
- A stop or an error follows `cleanup_on_cancel`, as in the forward phases. A resumed run always keeps its objects. Only the end of the rollback window and abort drop them.
- A shutdown never ends the rollback window. It keeps the row and the reverse objects, so `SHOW RESHARDING` shows `config not swapped` after a restart with old files.

### Unresolved issues

- Snapshot and resume of the row at `reverse_replication`: Stage 5a keeps the row through the cutover and finds it on both sides. Stage 6 adds the resume of this row.
- Config snapshot: the stored snapshot is from before the swap. A resume after the swap must compare it with the swapped config, or store a new snapshot at the cutover.
- End of the rollback window: STOP_TASK cannot both pause the run and end the migration. A resumable reverse phase needs an explicit command that ends the rollback window and drops the reverse objects.
- Resume command: which command and key resume the reverse phase, and how a resume at a rollback cutover continues.
- Reverse origins: the resume must load them, and a missing origin refuses the resume, as in Stage 2.
- Slot ownership flag: if every forward and reverse run keeps its objects on stop, the slot `existing` flag and `ReplicationObjects::owned` lose their last reader. Decide whether the non-resumable mode (`cleanup_on_cancel true`) stays.
- Leftover forward objects: a crash after the commit point can leave forward slots and origins. The reverse resume must drop them.

### Tests

To define when the unresolved issues are decided. At minimum: a stop, an error and a crash in reverse replication, then a resume, give no lost or duplicate changes on the old source.

## Stage 7. Operations

### Interface changes

- Slot WAL status and retained bytes in `SHOW RESHARDING`. A paused run keeps its slot, and the slot holds WAL.

Tests: second-instance resume for every stage.

Result: all scenarios of Stages 1 to 6 pass.

### Open questions

None.
