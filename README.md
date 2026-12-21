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
    }
    parenthood {
        BIGINT parent_resource_id PK
        BIGINT child_resource_id PK
    }

    lock ||--o{ resource : "locks"
    resource ||--o{ parenthood : "is parent of"
    resource ||--o{ parenthood : "is child of"
```

Descendants are resolved recursively at query time, as follows:
```SQL
WITH RECURSIVE descendants AS (
        SELECT child_resource_id FROM parenthood WHERE parent_resource_id = ?
        UNION
        SELECT p.child_resource_id FROM parenthood p
        JOIN descendants d ON p.parent_resource_id = d.child_resource_id
) SELECT child_resource_id FROM descendants
```
The `UNION` (not `UNION ALL`) deduplicates already-visited nodes, so cyclic `parenthood` graphs terminate naturally instead of recursing forever; `cte_max_recursion_depth` (default 1000) is an additional hard safety cap that fails the query fast rather than looping.

# How it works with Galera multi-master

Galera certification is write-set based, keyed by primary key — and lockResource writes to every row it's protecting (`UPDATE resource SET lock_id=… WHERE resource_id IN (entire subtree)`). So the rows we need mutual exclusion on are exactly the rows in our write-set. That's what makes it safe cross-node.

Walking it through:
- Intra-node: `SELECT … FOR UPDATE` serializes transactions on the same node.
- Inter-node: two transactions locking overlapping subtrees both pass the checks on local nodes (`FOR UPDATE` and reads are node-local, so neither sees the other). But at commit, both broadcast write-sets, and those write-sets share rows (the overlap). Certification lets exactly one into the global order; the other fails certification and is rolled back. No double-lock possible — because for both to commit, their write-sets would have to be disjoint, which for overlapping subtrees they aren't. So the correctness in this case comes from write-set overlap.

Every resource that must be mutually excluded has to be in the transaction's write-set. We satisfy this by updating lock_id on the full subtree, not just the root.
If someone ever "optimized" lockResource to only UPDATE the root row and leave descendants' lock_id untouched (tracking the lock elsewhere), Galera would stop catching descendant-level conflicts, because those rows would no longer be in the write-set. The current design is safe precisely because it writes all of them.

Note:
1. The loser gets a deadlock/certification error (1213), not a `LockConflictException`. The outcome is correct (one winner), but across nodes the losing transaction surfaces as a generic rollback rather than the clean domain exception. A retry then re-reads, sees the rows locked, and returns a proper `LockConflictException`. So you likely want deadlock-retry handling around these calls for multi-writer PXC.
2. Replication lag affects efficiency, not correctness. If node B hasn't yet applied node A's just-committed lock, B's `FOR UPDATE` check passes, B does the work, then B loses certification at commit. Wasted effort, but never an incorrect double-lock.

Bottomline:
PXC 9.7 multi-writer is safe for this scheme, given:
- a. you keep updating the whole subtree and  
- b. you add deadlock/certification retry on the caller side.
# Locking in the caller's transaction

Each `FLockerEngine` method runs in a transaction of its own, from the pool. `MySqlFLockerEngine` also has an
overload of each taking a `SqlConnection`, which runs in the caller's transaction instead, so that locking commits
or rolls back together with the caller's own writes:

```java
pool.withTransaction(tx -> engine.createLock(tx)
        .flatMap(lockId -> engine.lockResource(tx, resourceId, lockId)
                .flatMap(locked -> tx.preparedQuery("UPDATE my_table ...").execute())));
```

- The overloads never begin, commit or roll back. `lockResource` checks the whole subtree before writing: its
  `LockConflictException`, and its `NoSuchElementException` for a missing resource, leave the transaction as it
  was, so the caller may carry on. Any other failure may follow writes: roll the transaction back.
- **The resource hierarchy must not change while it's being locked.** Descendants are read from `parenthood`
  without locking it, so an edge another transaction commits after the caller's snapshot, e.g. under
  `REPEATABLE READ`, isn't seen, and the resource it adds is left unlocked. Change the hierarchy only while nothing
  locks the subtrees concerned.
- The connection must be in a transaction begun through Vert.x (`SqlConnection.begin()` or
  `Pool.withTransaction`); otherwise the overload fails with an `IllegalStateException`, since `FOR UPDATE` locks
  would be released at once. A transaction begun with a plain `START TRANSACTION` statement isn't recognised.
- A lock can only be deleted once it holds no resources: e.g. `unlockAll(tx, lockId)`, then
  `deleteLock(tx, lockId)`, in one transaction.

# Tests

`MySqlFLockerEngineIT` runs against a real MySQL or MariaDB database only when `FLOCKER_MYSQL_HOST` is set. It
drops and recreates F-Locker's tables, so use a scratch database:

```shell
FLOCKER_MYSQL_HOST=127.0.0.1 FLOCKER_MYSQL_DATABASE=flocker_test FLOCKER_MYSQL_USER=flocker \
FLOCKER_MYSQL_PASSWORD=... gradle :FLockerMySql:test
```

`FLOCKER_MYSQL_PORT` defaults to 3306. The user needs all privileges on the scratch database, and the global
`PROCESS` privilege: the concurrency test reads `information_schema.INNODB_TRX` to see the competing statement
waiting for a lock.
