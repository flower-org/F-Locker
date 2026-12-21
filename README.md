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
`parenthood` columns reference `resource`, and `resource` also has a `hierarchy_version` column, described below.

# The hierarchy

Resources form a DAG: a resource may have several parents.

- **Edges are set only when a resource is created.** `createResource(tx, id, parentIds)` creates a resource under
  parents that already exist; edges can't be added or moved afterwards. So there are no cycles.
- **Only leaves are deleted.** `deleteResource(tx, id, lockId)` deletes a resource held by exactly that lock, and
  `deleteUnlockedResource(tx, id)` an unlocked one; both refuse a resource that still has children. So a parent is
  never deleted from under its children, and a stale owner can't delete a resource released since.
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
  its root. If they only wrote the root, Galera would stop catching conflicts on descendants.
- `createResource` and the delete methods increment the parents' `hierarchy_version`, so that a hierarchy change
  conflicts with a concurrent lock or unlock of the parents, and with another change under the same parent.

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
  `LockConflictException`, `HierarchyConflictException`, `NotLockedException`, a `NoSuchElementException` for a
  missing resource or lock, and an `IllegalStateException` for creating an existing resource. Any other failure may
  follow writes: roll the transaction back.
- The connection must be in a transaction begun through Vert.x (`SqlConnection.begin()` or
  `Pool.withTransaction`); otherwise the overload fails with an `IllegalStateException`, since row locks would be
  released at once. A transaction begun with a plain `START TRANSACTION` statement isn't recognised.
- A lock can only be deleted once it holds no resources: e.g. `unlockAll(tx, lockId)`, then
  `deleteLock(tx, lockId)`, in one transaction.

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
