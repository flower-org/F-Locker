# Database schema

The MySQL-backed engine uses three tables: `lock`, `resource`, and `parenthood`.  
A `resource` may be locked (hold a reference to a `lock` via `lock_id`), and the `parenthood` table stores the parent → child edges of the resource graph.

```mermaid
erDiagram
    lock {
        BIGINT lock_id PK
        TIMESTAMP created_at
    }
    resource {
        BIGINT resource_id PK
        BIGINT lock_id FK
        BIGINT hierarchy_version
        BIGINT ownership_generation
        BIGINT fence_count
    }
    parenthood {
        BIGINT parent_resource_id PK, FK
        BIGINT child_resource_id PK, FK
    }

    lock ||--o{ resource : "locks"
    resource ||--o{ parenthood : "is parent of"
    resource ||--o{ parenthood : "is child of"
```

Table names default to `lock`, `resource` and `parenthood`; `FLockerTables` configures them, e.g.
`FLockerTables.withPrefix("flows_")`, and `FLockerTables.createStatements()` gives the `CREATE TABLE` statements,
from [`flocker-schema.sql`](FLockerMySql/src/main/resources/com/flocker/mysql/flocker-schema.sql). Both
`parenthood` columns reference `resource`, and `resource` also has `hierarchy_version`, `ownership_generation` and
`fence_count` columns, described below.

A query of your own can join your rows with who holds them, without naming these columns:
`FLockerTables.resourceJoin("r")` gives the table, its columns and the conditions "unlocked" and "locked by". Use it
for reading only, and take, check and give up locks through `MySqlFLockerEngine`.

# The hierarchy

Resources form a DAG: a resource may have several parents.

- **Edges are set only when a resource is created.** `createResource(tx, id, parentIds)` creates a resource under
  parents that already exist; edges can't be added or moved afterwards. So there are no cycles.
- **Only leaves are deleted.** All the delete methods refuse a resource that still has children, so a parent is
  never deleted from under its children:
  - `deleteResource(tx, id, lockId, ownershipGeneration)` deletes a resource its owner holds: in that period of
    ownership (see [Ownership and fencing](#ownership-and-fencing)). A stale owner can't delete a resource released
    since, even if the same lock took it again.
  - `deleteStandalone(tx, id, lockId, ownershipGeneration)` does the same in one `DELETE`, for a resource without
    parents and children. The caller guarantees that there are none: if there are, the foreign keys refuse it, with
    the database's error 1451. A missing resource is an `OwnershipLostException` too.
  - `deleteResource(tx, id, lockId)` deletes a resource held by that lock, whatever its generation: e.g. a cleanup
    of what a lock holds.
  - `deleteUnlockedResource(tx, id)` deletes an unlocked resource.
- **Every descendant of a locked resource holds the same lock:**
  - `lockResource` locks a resource with all its descendants, and only if none of them is locked.
  - A new resource takes its parents' lock: the one lock among them, or none if all are unlocked. Parents held by
    different locks are refused.

    | Parents' locks | Child's lock |
    |---|---|
    | none, none | none |
    | A, A | A |
    | A, none | A |
    | A, B | refused |
  - `unlockResource` refuses if a resource it would unlock has a locked parent that it wouldn't, including another
    parent of a shared descendant: unlock from the topmost locked resource, or use `unlockAll`.

  A resource can still be locked on its own, while its ancestors are unlocked.
- **`tryLockLeaf(tx, id, lockId)` is a cheaper `lockResource` for a resource without children:** one conditional
  `UPDATE` takes the resource if it's unlocked. It returns the new ownership generation, or empty if the resource is
  locked or doesn't exist. The lock isn't read first: if it's missing, the foreign key refuses the `UPDATE`, a
  `LockNotFoundException`. So foreign key checks must be on, and an empty result doesn't say that the lock exists.
  The caller guarantees that there are no children: it isn't
  checked, and locking a parent so would leave its descendants without its lock.
- **`createLockedLeaf(tx, id, lockId)` creates a resource without parents already locked,** at generation 1, as
  `createResource` then `lockResource` would leave it: in one `INSERT`, which finds a missing lock the same way. It returns the
  generation, or empty if the id is taken. So a resource needn't exist before its first owner, and several may
  compete to create it: on one server, the second `INSERT` waits for the first's transaction, then finds the id taken,
  or takes it if the first rolled back. After an empty result, the caller's transaction can go on, but keeps a shared
  lock on the resource until it ends. The caller must know that the resource never existed: creating a deleted one
  again starts its generations over (see below).

# Ownership and fencing

Each resource has an ownership generation, incremented whenever it's locked or unlocked. A lock id and generation,
as `lockResource` returns them in its `MySqlFResource`s, identify one period of ownership: once the resource is
unlocked, even if the same lock takes it again, they no longer match.

The owner fences each transaction that writes on the strength of owning the resource, e.g. saving a Flow:

```java
GuardedTransactions.run(pool, tx -> engine.fence(tx, resourceId, lockId, ownershipGeneration)
        .flatMap(ignored -> tx.preparedQuery("UPDATE my_table ...").execute()));
```

`GuardedTransactions`, from flower-mysql-transactions, guards the transaction against a rollback the database
doesn't report: on Galera, a conflict reported to a prepared statement's close is lost, later statements commit on
their own, and the COMMIT succeeds with nothing to commit. F-Locker's own transactions use it too.

- `fence` fails with an `OwnershipLostException`, before writing anything, if the resource was unlocked since, or
  taken by another lock, or deleted.
- Otherwise it increments the resource's `fence_count`, so the transaction writes the resource's row. The
  guarantee holds at commit: the transaction commits only if the ownership still holds. On one server, the fenced
  row stays locked until the transaction ends, so a release waits for it. On Galera, another member can release the
  resource while the transaction is open, as row locks don't reach it, but the release writes the same row, so
  whichever of the two commits second fails, with error 1213.
- `deleteResource(tx, id, lockId, ownershipGeneration)` and `deleteStandalone` check the same, for an owner deleting
  what it owns.
- A resource's descendants are fenced separately, with their own generations. A resource created under a locked
  parent starts at generation 0, in the parent's lock.
- Don't reuse a deleted resource's id while a token for it may still be in use: its generation would start again
  from 0.

A token, and anything a fenced transaction did, is only real once its transaction commits:

- Don't publish a token before the acquisition that returned it commits.
- Discard the tokens of an acquisition that rolled back: a later acquisition may return the same generation.
- Don't act on a fenced transaction's writes before it commits: on Galera, it may still fail at commit.
- If a commit's outcome is unknown, e.g. the connection was lost, find out what was committed before acting or
  retrying.

# Concurrency

Every read is a locking read, so it sees the latest committed rows, even in a transaction whose snapshot is older,
and they stay as read until the transaction ends: `FOR UPDATE` for rows an operation may write, `LOCK IN SHARE MODE`
otherwise, including `getResource`. A subtree is read top-down, one level at a time: each level's resource rows are
locked before their child edges are read. Creating or deleting a resource locks its parents' rows `FOR UPDATE`. So
on one server, a hierarchy change and an operation on a subtree including its parents take turns, and whichever
runs second sees the other's commit.

## Galera

Galera certification is write-set based, keyed by primary key, and row locks don't reach other members: two
transactions on different members both pass their checks, as neither sees the other, and both reach commit. There,
certification lets only one of them commit if their write sets share a row. So every operation writes the rows its
decision rests on:

- `lockResource` and `unlockResource` write every resource they lock or unlock, i.e. the whole subtree, not just
  its root. If they only wrote the root, Galera would stop catching conflicts on descendants. `tryLockLeaf`
  writes the one resource it locks. `createLockedLeaf` inserts its row: of two members creating one resource,
  only one commits, as both write the same key.
- `createResource` and the delete methods increment the parents' `hierarchy_version` (`deleteStandalone` has no
  parents to increment), so that a hierarchy change
  conflicts with a concurrent lock or unlock of the parents, and with another change under the same parent.
- `fence` increments the resource's `fence_count`, so that the owner's transaction conflicts with a concurrent
  unlock or transfer. An `UPDATE` that changes nothing wouldn't do: InnoDB leaves an unchanged row out of the write
  set.

The loser gets error 1213 (`ER_LOCK_DEADLOCK`), not a `LockConflictException`, and its transaction is rolled back.
A retry re-reads and sees the winner's commit. Replication lag only makes the loser waste work: it may pass its
checks against stale rows, but it can't commit.

Deadlocks between operations on one server also fail with 1213: subtrees in a DAG aren't always locked in the same
order, and unlocking reads parents after their children. Retry them the same way.

# Locking in the caller's transaction

Each `FLockerEngine` method runs in a transaction of its own, from the pool, as do `MySqlFLockerEngine`'s
`createResource`, `deleteResource` and `deleteUnlockedResource`. Each also has an overload taking a `SqlConnection`,
which runs in the caller's transaction instead, so that locking commits or rolls back together with the caller's
own writes:

```java
pool.withTransaction(tx -> engine.createLock(tx)
        .flatMap(lockId -> engine.lockResource(tx, resourceId, lockId)
                .flatMap(locked -> tx.preparedQuery("UPDATE my_table ...").execute())));
```

- The overloads never begin, commit or roll back, and don't retry.
- Refusals happen before anything is written, and leave the transaction as it was, so the caller may carry on:
  `LockConflictException`, `HierarchyConflictException`, `NotLockedException`, `OwnershipLostException`, a
  `NoSuchElementException` for a missing resource or lock (`ResourceNotFoundException`, `LockNotFoundException`),
  and an `IllegalStateException` for creating an existing resource. Any other failure may follow writes: roll the
  transaction back. `lockResource` checks the lock before the resource.
- The connection must be in a transaction begun through Vert.x (`SqlConnection.begin()` or
  `Pool.withTransaction`); otherwise the overload fails with an `IllegalStateException`, since row locks would be
  released at once. A transaction begun with a plain `START TRANSACTION` statement isn't recognised.
- A lock can only be deleted once it holds no resources: e.g. `unlockAll(tx, lockId)`, then
  `deleteLock(tx, lockId)`, in one transaction.

# Connections

The caller builds the pool. Turn on the driver's prepared statement cache, which is off by default
(`MySQLConnectOptions.setCachePreparedStatements(true)`): each statement then costs one round trip instead of two, once
its connection has prepared it. See [flower-persistence-mysql's
README](../flower-persistence-mysql/README.md#connections) for its limits, and for the driver it needs on Galera.

# Tests

`MySqlFLockerEngineIT` runs against a real MySQL or MariaDB database only when `FLOCKER_MYSQL_HOST` is set. It
drops and recreates its tables, F-Locker's with the prefix `flocker_it_`, so use a scratch database:

```shell
FLOCKER_MYSQL_HOST=127.0.0.1 FLOCKER_MYSQL_DATABASE=flocker_test FLOCKER_MYSQL_USER=flocker \
FLOCKER_MYSQL_PASSWORD=... gradle :FLockerMySql:test
```

`FLOCKER_MYSQL_PORT` defaults to 3306. The user needs all privileges on the scratch database, and the global
`PROCESS` privilege: the race tests read `information_schema.INNODB_TRX` to see a competing statement waiting for a
lock.

The Galera tests also need `FLOCKER_GALERA_HOST_2`, and `FLOCKER_GALERA_PORT_2` if its port differs: a second
member of the same cluster as `FLOCKER_MYSQL_HOST`. Without it, they're skipped.

The tests run with the prepared statement cache on; `FLOWER_IT_CACHE_STATEMENTS=0` turns it off.
