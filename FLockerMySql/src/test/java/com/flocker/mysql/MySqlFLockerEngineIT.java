package com.flocker.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.flocker.core.FLock;
import com.flocker.core.FResource;
import com.flower.mysql.transactions.FaultProxy;
import com.flower.mysql.transactions.GuardedTransactions;
import com.flower.mysql.transactions.HiddenRollbackException;
import com.flower.mysql.transactions.RecordingObserver;
import com.flower.mysql.transactions.TestDatabases;
import com.flower.mysql.transactions.TransactionEvent;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.mysqlclient.MySQLConnectOptions;
import io.vertx.mysqlclient.MySQLException;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Transaction;
import io.vertx.sqlclient.Tuple;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Supplier;
import javax.annotation.Nullable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * {@link MySqlFLockerEngine} against a real MySQL or MariaDB database.
 *
 * <p>Runs only when {@code FLOCKER_MYSQL_HOST} is set; also reads {@code FLOCKER_MYSQL_PORT} (3306),
 * {@code FLOCKER_MYSQL_DATABASE}, {@code FLOCKER_MYSQL_USER} and {@code FLOCKER_MYSQL_PASSWORD} (all
 * {@code flocker} by default). It drops and recreates its tables, F-Locker's with the prefix {@code flocker_it_} and
 * a {@code flocker_it_marker} table, so use a scratch database. The race tests read
 * {@code information_schema.INNODB_TRX}, which needs the {@code PROCESS} privilege.
 *
 * <p>The Galera tests also need {@code FLOCKER_GALERA_HOST_2} (and {@code FLOCKER_GALERA_PORT_2}, by default the
 * first member's port): a second member of the same cluster as {@code FLOCKER_MYSQL_HOST}.
 *
 * <p>Each test starts with the hierarchy 1 &rarr; 2 &rarr; 3, and 4 on its own, all unlocked.
 */
public class MySqlFLockerEngineIT {
    private static final FLockerTables TABLES = FLockerTables.withPrefix("flocker_it_");
    private static final String LOCK = "`" + TABLES.lock() + "`";
    private static final String RESOURCE = "`" + TABLES.resource() + "`";
    private static final String PARENTHOOD = "`" + TABLES.parenthood() + "`";
    private static final String MARKER = "flocker_it_marker";

    @Nullable private static Vertx vertx;
    @Nullable private static MySQLConnectOptions options;
    private static Pool pool;
    private static MySqlFLockerEngine engine;

    @BeforeAll
    static void setUp() throws Exception {
        String host = System.getenv("FLOCKER_MYSQL_HOST");
        assumeTrue(host != null, "FLOCKER_MYSQL_HOST not set");
        vertx = Vertx.vertx();
        options = TestDatabases.cachingStatements(new MySQLConnectOptions()
                .setHost(host)
                .setPort(Integer.parseInt(env("FLOCKER_MYSQL_PORT", "3306")))
                .setDatabase(env("FLOCKER_MYSQL_DATABASE", "flocker"))
                .setUser(env("FLOCKER_MYSQL_USER", "flocker"))
                .setPassword(env("FLOCKER_MYSQL_PASSWORD", "flocker")));
        pool = TestDatabases.pool().with(new PoolOptions().setMaxSize(4)).connectingTo(options).using(vertx).build();
        engine = new MySqlFLockerEngine(pool, TABLES);
        for (String table : List.of(PARENTHOOD, RESOURCE, LOCK, MARKER)) {
            sql("DROP TABLE IF EXISTS " + table);
        }
        for (String statement : TABLES.createStatements()) {
            sql(statement);
        }
        sql("CREATE TABLE " + MARKER + " (id BIGINT NOT NULL PRIMARY KEY) ENGINE = InnoDB");
    }

    @AfterAll
    static void tearDown() throws Exception {
        if (pool != null) {
            await(pool.close());
        }
        if (vertx != null) {
            await(vertx.close());
        }
    }

    @BeforeEach
    void resetRows() throws Exception {
        sql("DELETE FROM " + PARENTHOOD);
        sql("DELETE FROM " + RESOURCE);
        sql("DELETE FROM " + LOCK);
        sql("DELETE FROM " + MARKER);
        engine.createResource(1L, List.of()).get();
        engine.createResource(2L, List.of(1L)).get();
        engine.createResource(3L, List.of(2L)).get();
        engine.createResource(4L, List.of()).get();
    }

    // ---- Locking ----

    /** The pool-based methods, each in a transaction of its own, delegating to the overloads. */
    @Test
    void poolMethodsLockAndUnlockASubtree() throws Exception {
        RecordingObserver observer = new RecordingObserver();
        MySqlFLockerEngine engine = new MySqlFLockerEngine(pool, TABLES, observer);
        long a = engine.createLock().get();
        long b = engine.createLock().get();

        List<FResource<Long>> locked = engine.lockResource(1L, a).get();
        assertEquals(List.of(1L, 2L, 3L), ids(locked));
        assertEquals(Map.of(1L, a, 2L, a, 3L, a), locks());
        assertEquals(a, lockOf(engine.getResource(3L).get()));
        assertEquals(List.of(1L), engine.getResource(2L).get().parentIds());
        assertEquals(List.of(2L, 3L), engine.getResource(1L).get().descendantIds());
        assertEquals(List.of(3L, 1L), ids(engine.getResources(List.of(3L, 1L)).get()));

        // A descendant is locked by a: b can't take it, or its ancestors
        assertConflict(engine.lockResource(2L, b), 2L, a);
        assertEquals(List.of(4L), ids(engine.lockResource(4L, b).get()));

        // Only what the given lock holds is unlocked; below a locked ancestor, nothing is
        engine.unlockResource(1L, b).get();
        assertEquals(Map.of(1L, a, 2L, a, 3L, a, 4L, b), locks());
        assertFailsWith(HierarchyConflictException.class, engine.unlockResource(2L, a));
        assertEquals(Map.of(1L, a, 2L, a, 3L, a, 4L, b), locks());
        assertEquals(List.of(1L, 2L, 3L), ids(engine.unlockResource(1L, a).get()));
        assertEquals(Map.of(4L, b), locks());

        // A descendant on its own, while its ancestors are unlocked
        engine.lockResource(2L, a).get();
        assertEquals(List.of(2L, 3L), ids(engine.unlockAll(a).get()));
        assertEquals(List.of(), ids(engine.unlockAll(a).get()));
        assertEquals(Map.of(4L, b), locks());

        engine.unlockAll(b).get();
        assertEquals(a, engine.deleteLock(a).get());
        assertEquals(List.of(b), lockIds());
        assertFailsWith(ResourceNotFoundException.class, engine.getResource(99L));
        assertFailsWith(ResourceNotFoundException.class, engine.lockResource(99L, b));
        // The lock is checked first, and its absence has a type of its own: a cleanup deleted it, say
        assertEquals(a, ((LockNotFoundException) assertFailsWith(LockNotFoundException.class,
                engine.lockResource(1L, a)).getCause()).lockId());
        assertEquals(Map.of(), locks());

        // Each pool method's transaction, reported once, with its label: committed, or rolled back when refused
        List<TransactionEvent> events = observer.events();
        for (TransactionEvent event : events) {
            assertEquals(TransactionEvent.ConnectionDisposition.RETURNED, event.connection(), event.toString());
        }
        assertEquals(MySqlFLockerEngine.OP_CREATE_LOCK, events.get(0).operation());
        assertEquals(TransactionEvent.Outcome.COMMITTED, events.get(0).outcome());
        List<TransactionEvent> refused = events.subList(events.size() - 3, events.size());
        assertEquals(
                List.of(MySqlFLockerEngine.OP_GET_RESOURCE, MySqlFLockerEngine.OP_LOCK_RESOURCE,
                        MySqlFLockerEngine.OP_LOCK_RESOURCE),
                refused.stream().map(TransactionEvent::operation).toList());
        for (TransactionEvent event : refused) {
            assertEquals(TransactionEvent.Outcome.ROLLED_BACK, event.outcome(), event.toString());
        }
    }

    /** Locks taken in the caller's transaction commit together with the caller's own writes. */
    /**
     * A pool method's transaction rolled back unseen right after it locks the subtree, as on Galera when a conflict
     * goes to a statement's close: without the guard, its COMMIT would succeed with nothing committed, and the caller
     * believe it holds the lock. The guard fails it, and nothing is locked.
     */
    @Test
    void aLockRolledBackUnseenFailsAndLocksNothing() throws Exception {
        long a = engine.createLock().get();
        MySQLConnectOptions direct = Objects.requireNonNull(options);
        try (FaultProxy proxy = new FaultProxy(direct.getHost(), direct.getPort())) {
            CompletableFuture<Void> applied =
                    proxy.arm(FaultProxy.Fault.HIDDEN_ROLLBACK, "SET lock_id = ?, ownership_generation");
            Pool proxied = TestDatabases.pool().with(new PoolOptions().setMaxSize(2))
                    .connectingTo(TestDatabases.proxied(direct, proxy)).using(Objects.requireNonNull(vertx)).build();
            try {
                MySqlFLockerEngine through = new MySqlFLockerEngine(proxied, TABLES);
                ExecutionException e = assertThrows(ExecutionException.class, () -> through.lockResource(1L, a).get());
                assertInstanceOf(HiddenRollbackException.class, e.getCause(), String.valueOf(e.getCause()));
                applied.get(30, TimeUnit.SECONDS);
                assertEquals(Map.of(), locks(), "nothing locked");
                // The pool's connections are clean: the next lock commits
                assertEquals(List.of(1L, 2L, 3L), ids(through.lockResource(1L, a).get()));
            } finally {
                proxied.close().toCompletionStage().toCompletableFuture().get(30, TimeUnit.SECONDS);
            }
        }
        assertEquals(Map.of(1L, a, 2L, a, 3L, a), locks());
    }

    @Test
    void locksCommitWithTheCallersTransaction() throws Exception {
        long lock = await(pool.withTransaction(tx -> engine.createLock(tx)
                .flatMap(id -> engine.lockResource(tx, 1L, id)
                        .flatMap(ignored -> tx.query("INSERT INTO " + MARKER + " VALUES (1)").execute())
                        .map(ignored -> id))));
        assertEquals(List.of(lock), lockIds());
        assertEquals(Map.of(1L, lock, 2L, lock, 3L, lock), locks());
        assertEquals(1L, count(MARKER));
    }

    /** Rolling the caller's transaction back undoes the lock and its locking, as F-Locker never commits it. */
    @Test
    void aRolledBackTransactionLeavesNothing() throws Exception {
        SqlConnection conn = await(pool.getConnection());
        try {
            Transaction tx = await(conn.begin());
            long lock = await(engine.createLock(conn));
            await(engine.lockResource(conn, 1L, lock));
            assertEquals(lock, lockOf(await(engine.getResource(conn, 3L))));
            await(tx.rollback());
        } finally {
            await(conn.close());
        }
        assertEquals(List.of(), lockIds());
        assertEquals(Map.of(), locks());
    }

    /**
     * A conflict fails the operation before it writes anything, and leaves the transaction to the caller, who may
     * carry on and commit.
     */
    @Test
    void aConflictWritesNothingAndLeavesTheTransactionUsable() throws Exception {
        long a = engine.createLock().get();
        engine.lockResource(3L, a).get();
        long b = engine.createLock().get();

        List<Long> locked = await(pool.withTransaction(tx -> engine.lockResource(tx, 1L, b)
                .<List<MySqlFResource>>transform(ar -> {
                    assertTrue(ar.failed());
                    LockConflictException conflict = assertInstanceOf(LockConflictException.class, ar.cause());
                    assertEquals(3L, conflict.resourceId());
                    assertEquals(a, conflict.heldByLockId());
                    return engine.lockResource(tx, 4L, b);
                })
                .map(MySqlFLockerEngineIT::ids)));
        assertEquals(List.of(4L), locked);
        // 1 and 2 weren't locked by the failed attempt
        assertEquals(Map.of(3L, a, 4L, b), locks());
    }

    // ---- Locking a leaf ----

    /** A leaf is locked if it's free, and its new generation returned: the token of {@code lockResource}'s. */
    @Test
    void aLeafIsLockedOnlyIfItsFree() throws Exception {
        long a = engine.createLock().get();
        long b = engine.createLock().get();
        assertEquals(OptionalLong.of(1), tryLockLeaf(4L, a));
        assertEquals(Map.of(4L, a), locks());

        // Held by another lock, or by the same one: empty, and nothing is written
        assertEquals(OptionalLong.empty(), tryLockLeaf(4L, b));
        assertEquals(OptionalLong.empty(), tryLockLeaf(4L, a));
        assertEquals(Map.of(4L, a), locks());
        assertEquals(1L, generations().get(4L));
        // Missing: the same
        assertEquals(OptionalLong.empty(), tryLockLeaf(99L, a));
        assertEquals(List.of(1L, 2L, 3L, 4L), resourceIds());

        // The generation returned is the one stored: it fences, and counts the unlock in between
        fenceAndMark(4L, a, 1L, 1);
        engine.unlockAll(a).get();
        assertEquals(OptionalLong.of(3), tryLockLeaf(4L, b));
        assertEquals(3L, generations().get(4L));
        assertOwnershipLost(4L, a, 1L);
        fenceAndMark(4L, b, 3L, 2);
    }

    /**
     * The lock is found missing only by locking a free resource with it. One that's held or missing is empty, as with
     * a lock that exists.
     */
    @Test
    void aLeafIsntLockedWithAMissingLock() throws Exception {
        long a = engine.createLock().get();
        engine.deleteLock(a).get();
        ExecutionException e = assertThrows(ExecutionException.class, () -> tryLockLeaf(4L, a));
        assertEquals(a, assertInstanceOf(LockNotFoundException.class, e.getCause()).lockId());
        assertEquals(1452, assertInstanceOf(MySQLException.class, e.getCause().getCause()).getErrorCode());
        assertEquals(Map.of(), locks());
        assertEquals(0L, generations().get(4L));

        long b = engine.createLock().get();
        assertEquals(OptionalLong.of(1), tryLockLeaf(4L, b));
        assertEquals(OptionalLong.empty(), tryLockLeaf(4L, a));
        assertEquals(OptionalLong.empty(), tryLockLeaf(99L, a));
        assertEquals(Map.of(4L, b), locks());
    }

    /** Losing a leaf leaves the transaction usable: the caller carries on, and commits. */
    @Test
    void aLostLeafLeavesTheTransactionUsable() throws Exception {
        long a = engine.createLock().get();
        long b = engine.createLock().get();
        assertEquals(OptionalLong.of(1), tryLockLeaf(3L, a));
        OptionalLong other = await(pool.withTransaction(tx -> engine.tryLockLeaf(tx, 3L, b)
                .flatMap(lost -> {
                    assertEquals(OptionalLong.empty(), lost);
                    return engine.tryLockLeaf(tx, 4L, b);
                })));
        assertEquals(OptionalLong.of(1), other);
        assertEquals(Map.of(3L, a, 4L, b), locks());
    }

    /** Rolled back, a leaf's lock leaves neither the lock nor the generation; the next one gets the same generation. */
    @Test
    void aRolledBackLeafLockLeavesNothing() throws Exception {
        long a = engine.createLock().get();
        SqlConnection conn = await(pool.getConnection());
        try {
            Transaction tx = await(conn.begin());
            assertEquals(OptionalLong.of(1), await(engine.tryLockLeaf(conn, 4L, a)));
            await(tx.rollback());
        } finally {
            await(conn.close());
        }
        assertEquals(Map.of(), locks());
        assertEquals(0L, generations().get(4L));
        assertEquals(OptionalLong.of(1), tryLockLeaf(4L, a));
    }

    /** A leaf's lock and {@code lockResource} exclude each other, over the hierarchy too. */
    @Test
    void aLeafLockAndASubtreeLockExcludeEachOther() throws Exception {
        long a = engine.createLock().get();
        long b = engine.createLock().get();
        assertEquals(OptionalLong.of(1), tryLockLeaf(3L, a));
        assertConflict(engine.lockResource(1L, b), 3L, a);
        assertEquals(Map.of(3L, a), locks());

        engine.unlockResource(3L, a).get();
        assertEquals(List.of(1L, 2L, 3L), ids(engine.lockResource(1L, b).get()));
        assertEquals(OptionalLong.empty(), tryLockLeaf(3L, a));
        assertEquals(Map.of(1L, b, 2L, b, 3L, b), locks());
    }

    /** Of many transactions competing for a leaf, each with a lock of its own, one gets it, and its generation. */
    @Test
    void oneOfManyCompetitorsLocksALeaf() throws Exception {
        int competitors = 8;
        List<Long> lockIds = new ArrayList<>();
        for (int i = 0; i < competitors; i++) {
            lockIds.add(engine.createLock().get());
        }
        Pool wide = TestDatabases.pool().with(new PoolOptions().setMaxSize(competitors))
                .connectingTo(Objects.requireNonNull(options)).using(Objects.requireNonNull(vertx)).build();
        try {
            for (int round = 0; round < 20; round++) {
                long expected = 2L * round + 1;
                List<Future<OptionalLong>> attempts = new ArrayList<>();
                for (long lock : lockIds) {
                    attempts.add(GuardedTransactions.run(wide, tx -> engine.tryLockLeaf(tx, 4L, lock)));
                }
                List<Long> winners = new ArrayList<>();
                for (int i = 0; i < competitors; i++) {
                    OptionalLong generation = await(attempts.get(i));
                    if (generation.isPresent()) {
                        assertEquals(expected, generation.getAsLong());
                        winners.add(lockIds.get(i));
                    }
                }
                assertEquals(1, winners.size(), "round " + round + ": " + winners);
                assertEquals(Map.of(4L, winners.get(0)), locks());
                assertEquals(expected, generations().get(4L));
                engine.unlockAll(winners.get(0)).get();
            }
        } finally {
            await(wide.close());
        }
    }

    /** A competing leaf lock waits for an uncommitted one: it loses if that commits. */
    @Test
    void aCompetingLeafLockWaitsThenLoses() throws Exception {
        long a = engine.createLock().get();
        long b = engine.createLock().get();
        CompletableFuture<OptionalLong> competing =
                competeWith(tx -> engine.tryLockLeaf(tx, 4L, a), () -> tryingLeaf(4L, b));
        assertEquals(OptionalLong.empty(), competing.get(30, TimeUnit.SECONDS));
        assertEquals(Map.of(4L, a), locks());
        assertEquals(1L, generations().get(4L));
    }

    /**
     * Deleting a lock races a leaf's locking with it. Deleted first, the lock isn't found. Locked first, the deletion
     * waits, and the foreign key then refuses it; a cleanup, unlocking everything first, waits for the leaf itself.
     */
    @Test
    void lockingALeafRacesDeletingItsLock() throws Exception {
        long a = engine.createLock().get();
        CompletableFuture<OptionalLong> locking =
                competeWith(tx -> engine.deleteLock(tx, a), () -> tryingLeaf(4L, a));
        assertFailsWith(LockNotFoundException.class, locking);
        assertEquals(Map.of(), locks());

        long b = engine.createLock().get();
        CompletableFuture<Long> deleting =
                competeWith(tx -> engine.tryLockLeaf(tx, 4L, b), () -> engine.deleteLock(b));
        ExecutionException held = assertFailsWith(MySQLException.class, deleting);
        assertEquals(1451, ((MySQLException) held.getCause()).getErrorCode());
        assertEquals(Map.of(4L, b), locks());

        await(pool.withTransaction(tx -> engine.unlockAll(tx, b).flatMap(ignored -> engine.deleteLock(tx, b))));
        assertEquals(Map.of(), locks());
        assertEquals(List.of(), lockIds());
    }

    // ---- Leaves created locked ----

    /** Created at generation 1, held, without parents; an id that's taken, held or not, is empty, and unchanged. */
    @Test
    void aLeafIsCreatedLockedOnlyIfItsIdIsFree() throws Exception {
        long a = engine.createLock().get();
        long b = engine.createLock().get();
        assertEquals(OptionalLong.of(1), createLockedLeaf(50L, a));
        assertEquals(a, locks().get(50L));
        assertEquals(1L, generations().get(50L));
        assertEquals(0, engine.getResource(50L).get().parentIds().size());
        fenceAndMark(50L, a, 1L, 1);

        assertEquals(OptionalLong.empty(), createLockedLeaf(50L, b));
        assertEquals(OptionalLong.empty(), createLockedLeaf(50L, a));
        assertEquals(OptionalLong.empty(), createLockedLeaf(4L, b));
        assertEquals(Map.of(50L, a), locks());

        // From then on it's like any leaf: released and locked again, its old token is fenced off
        engine.unlockAll(a).get();
        assertEquals(OptionalLong.empty(), createLockedLeaf(50L, b));
        assertEquals(OptionalLong.of(3), tryLockLeaf(50L, b));
        assertOwnershipLost(50L, a, 1L);
        fenceAndMark(50L, b, 3L, 2);
    }

    @Test
    void aLeafIsntCreatedWithAMissingLock() throws Exception {
        long a = engine.createLock().get();
        engine.deleteLock(a).get();
        assertInstanceOf(
                LockNotFoundException.class,
                assertThrows(ExecutionException.class, () -> createLockedLeaf(50L, a)).getCause());
        assertEquals(List.of(1L, 2L, 3L, 4L), resourceIds());
        // The id is taken as well: that's found first
        assertEquals(OptionalLong.empty(), createLockedLeaf(4L, a));
        assertEquals(Map.of(), locks());
    }

    /** Rolled back, it leaves nothing: the next one creates it, at generation 1 again. */
    @Test
    void aRolledBackLockedLeafLeavesNothing() throws Exception {
        long a = engine.createLock().get();
        long b = engine.createLock().get();
        SqlConnection conn = await(pool.getConnection());
        try {
            Transaction tx = await(conn.begin());
            assertEquals(OptionalLong.of(1), await(engine.createLockedLeaf(conn, 50L, a)));
            await(tx.rollback());
        } finally {
            await(conn.close());
        }
        assertEquals(List.of(1L, 2L, 3L, 4L), resourceIds());
        assertEquals(OptionalLong.of(1), createLockedLeaf(50L, b));
    }

    /** A competing create waits for an uncommitted one: it finds the id taken if that commits. */
    @Test
    void aCompetingLockedLeafWaitsThenLoses() throws Exception {
        long a = engine.createLock().get();
        long b = engine.createLock().get();
        CompletableFuture<OptionalLong> competing =
                competeWith(tx -> engine.createLockedLeaf(tx, 50L, a), () -> creatingLockedLeaf(50L, b));
        assertEquals(OptionalLong.empty(), competing.get(30, TimeUnit.SECONDS));
        assertEquals(Map.of(50L, a), locks());
    }

    /** A leaf's creation, locked, races deleting its lock, as locking an existing one does. */
    @Test
    void creatingALockedLeafRacesDeletingItsLock() throws Exception {
        long a = engine.createLock().get();
        assertFailsWith(
                LockNotFoundException.class,
                competeWith(tx -> engine.deleteLock(tx, a), () -> creatingLockedLeaf(50L, a)));
        assertEquals(List.of(1L, 2L, 3L, 4L), resourceIds());

        long b = engine.createLock().get();
        CompletableFuture<Long> deleting =
                competeWith(tx -> engine.createLockedLeaf(tx, 50L, b), () -> engine.deleteLock(b));
        ExecutionException held = assertFailsWith(MySQLException.class, deleting);
        assertEquals(1451, ((MySQLException) held.getCause()).getErrorCode());
        assertEquals(Map.of(50L, b), locks());
    }

    /**
     * Of many transactions creating the same leaves, each with a lock of its own, one gets each, and the others find
     * them taken; a rollback among them may deadlock the ones waiting, which then got nothing.
     */
    @Test
    void oneOfManyCompetitorsCreatesALeaf() throws Exception {
        int competitors = 8;
        List<Long> lockIds = new ArrayList<>();
        for (int i = 0; i < competitors; i++) {
            lockIds.add(engine.createLock().get());
        }
        Pool wide = TestDatabases.pool().with(new PoolOptions().setMaxSize(competitors))
                .connectingTo(Objects.requireNonNull(options)).using(Objects.requireNonNull(vertx)).build();
        try {
            for (long id = 100; id < 120; id++) {
                long leaf = id;
                List<Future<OptionalLong>> attempts = new ArrayList<>();
                for (long lock : lockIds) {
                    attempts.add(GuardedTransactions.run(wide, tx -> engine.createLockedLeaf(tx, leaf, lock)));
                }
                List<Long> winners = new ArrayList<>();
                for (int i = 0; i < competitors; i++) {
                    if (await(attempts.get(i)).isPresent()) {
                        winners.add(lockIds.get(i));
                    }
                }
                assertEquals(1, winners.size(), "leaf " + leaf + ": " + winners);
                assertEquals(winners.get(0), locks().get(leaf));
                assertEquals(1L, generations().get(leaf));
            }
        } finally {
            await(wide.close());
        }
    }

    private static CompletableFuture<OptionalLong> creatingLockedLeaf(long resourceId, long lockId) {
        return GuardedTransactions.run(pool, tx -> engine.createLockedLeaf(tx, resourceId, lockId))
                .toCompletionStage().toCompletableFuture();
    }

    private static OptionalLong createLockedLeaf(long resourceId, long lockId) throws Exception {
        return creatingLockedLeaf(resourceId, lockId).get(30, TimeUnit.SECONDS);
    }

    private static CompletableFuture<OptionalLong> tryingLeaf(long resourceId, long lockId) {
        return GuardedTransactions.run(pool, tx -> engine.tryLockLeaf(tx, resourceId, lockId))
                .toCompletionStage().toCompletableFuture();
    }

    private static OptionalLong tryLockLeaf(long resourceId, long lockId) throws Exception {
        return tryingLeaf(resourceId, lockId).get(30, TimeUnit.SECONDS);
    }

    /** Releasing everything a lock holds and deleting it, in one transaction: the order a cleanup needs. */
    @Test
    void unlockAllThenDeleteLockInOneTransaction() throws Exception {
        long lock = engine.createLock().get();
        engine.lockResource(1L, lock).get();

        // The foreign key from resource keeps a lock that still holds resources
        ExecutionException held = assertFailsWith(MySQLException.class, engine.deleteLock(lock));
        assertEquals(1451, ((MySQLException) held.getCause()).getErrorCode());

        await(pool.withTransaction(tx -> engine.unlockAll(tx, lock).flatMap(ignored -> engine.deleteLock(tx, lock))));
        assertEquals(List.of(), lockIds());
        assertEquals(Map.of(), locks());
    }

    /** Without a transaction, row locks would protect nothing: every overload refuses, and writes nothing. */
    @Test
    void overloadsRejectAConnectionWithoutATransaction() throws Exception {
        long lock = engine.createLock().get();
        SqlConnection conn = await(pool.getConnection());
        try {
            List<Function<SqlConnection, Future<?>>> calls = List.of(
                    c -> engine.getResource(c, 1L),
                    c -> engine.getResources(c, List.of(1L)),
                    c -> engine.lockResource(c, 1L, lock),
                    c -> engine.tryLockLeaf(c, 4L, lock),
                    c -> engine.createLockedLeaf(c, 5L, lock),
                    c -> engine.unlockResource(c, 1L, lock),
                    c -> engine.unlockAll(c, lock),
                    engine::createLock,
                    c -> engine.deleteLock(c, lock),
                    c -> engine.createResource(c, 5L, List.of(3L)),
                    c -> engine.deleteResource(c, 3L, lock),
                    c -> engine.deleteResource(c, 3L, lock, 0L),
                    c -> engine.deleteStandalone(c, 4L, lock, 0L),
                    c -> engine.deleteUnlockedResource(c, 3L),
                    c -> engine.fence(c, 1L, lock, 0L));
            for (Function<SqlConnection, Future<?>> call : calls) {
                assertFailsWith(
                        IllegalStateException.class, call.apply(conn).toCompletionStage().toCompletableFuture());
            }
        } finally {
            await(conn.close());
        }
        assertEquals(List.of(lock), lockIds());
        assertEquals(Map.of(), locks());
        assertEquals(List.of(1L, 2L, 3L, 4L), resourceIds());
    }

    // ---- The hierarchy ----

    /** A new resource takes the one lock among its parents; parents held by different locks are refused. */
    @Test
    void aChildTakesItsParentsLock() throws Exception {
        long a = engine.createLock().get();
        long b = engine.createLock().get();
        for (long root = 21; root <= 24; root++) {
            engine.createResource(root, List.of()).get();
        }
        engine.lockResource(21L, a).get();
        engine.lockResource(22L, a).get();
        engine.lockResource(23L, b).get();

        assertNull(lockOf(engine.createResource(31L, List.of(24L, 4L)).get()));
        assertEquals(a, lockOf(engine.createResource(32L, List.of(21L, 22L)).get()));
        assertEquals(a, lockOf(engine.createResource(33L, List.of(24L, 21L)).get()));
        assertEquals(List.of(21L, 24L), engine.getResource(33L).get().parentIds());

        // Refused before writing: the caller carries on
        long version21 = hierarchyVersion(21L);
        await(pool.withTransaction(tx -> engine.createResource(tx, 34L, List.of(21L, 23L))
                .<Void>transform(ar -> {
                    assertInstanceOf(HierarchyConflictException.class, ar.cause());
                    return tx.query("INSERT INTO " + MARKER + " VALUES (1)").execute().mapEmpty();
                })));
        assertEquals(1L, count(MARKER));
        assertFalse(resourceIds().contains(34L));
        assertEquals(version21, hierarchyVersion(21L));
        assertEquals(Map.of(21L, a, 22L, a, 23L, b, 32L, a, 33L, a), locks());
    }

    @Test
    void creationIsRefusedForBadParentsOrAnExistingResource() throws Exception {
        assertFailsWith(IllegalStateException.class, engine.createResource(1L, List.of()));
        assertFailsWith(IllegalStateException.class, engine.createResource(3L, List.of(1L)));
        assertEquals(99L, ((ResourceNotFoundException) assertFailsWith(ResourceNotFoundException.class,
                engine.createResource(5L, List.of(3L, 99L))).getCause()).resourceId());
        assertFailsWith(IllegalArgumentException.class, engine.createResource(5L, List.of(5L)));
        assertEquals(List.of(1L, 2L, 3L, 4L), resourceIds());
        assertEquals(List.of("1->2", "2->3"), edges());

        // The schema refuses a dangling edge too
        ExecutionException dangling = assertFailsWith(MySQLException.class, pool
                .query("INSERT INTO " + PARENTHOOD + " (parent_resource_id, child_resource_id) VALUES (3, 99)")
                .execute().toCompletionStage().toCompletableFuture());
        assertEquals(1452, ((MySQLException) dangling.getCause()).getErrorCode());
    }

    /** A descendant shared by two parents is locked, listed and unlocked once. */
    @Test
    void aDiamondLocksItsSharedDescendantOnce() throws Exception {
        long a = engine.createLock().get();
        long b = engine.createLock().get();
        engine.createResource(10L, List.of()).get();
        engine.createResource(11L, List.of(10L)).get();
        engine.createResource(12L, List.of(10L)).get();
        engine.createResource(13L, List.of(12L, 11L)).get();

        assertEquals(List.of(10L, 11L, 12L, 13L), ids(engine.lockResource(10L, a).get()));
        assertEquals(List.of(11L, 12L), engine.getResource(13L).get().parentIds());
        assertEquals(List.of(11L, 12L, 13L), engine.getResource(10L).get().descendantIds());
        assertFailsWith(HierarchyConflictException.class, engine.unlockResource(13L, a));
        assertEquals(List.of(10L, 11L, 12L, 13L), ids(engine.unlockResource(10L, a).get()));
        assertEquals(Map.of(), locks());

        // Through one parent, while the other is unlocked
        assertEquals(List.of(11L, 13L), ids(engine.lockResource(11L, a).get()));
        assertConflict(engine.lockResource(12L, b), 13L, a);
        engine.unlockResource(11L, a).get();
        assertEquals(Map.of(), locks());
    }

    /**
     * An unlock that would leave a locked resource with an unlocked descendant is refused before writing, whether
     * the locked parent is an ancestor of the resource unlocked, or another parent of one of its descendants.
     */
    @Test
    void anUnlockBelowALockedParentIsRefused() throws Exception {
        long a = engine.createLock().get();
        engine.createResource(11L, List.of()).get();
        engine.createResource(12L, List.of()).get();
        engine.lockResource(11L, a).get();
        engine.lockResource(12L, a).get();
        engine.createResource(13L, List.of(11L, 12L)).get();
        engine.lockResource(1L, a).get();
        Map<Long, Long> before = Map.of(1L, a, 2L, a, 3L, a, 11L, a, 12L, a, 13L, a);
        assertEquals(before, locks());

        await(pool.withTransaction(tx -> engine.unlockResource(tx, 2L, a)
                .<Void>transform(ar -> {
                    assertInstanceOf(HierarchyConflictException.class, ar.cause());
                    return engine.unlockResource(tx, 11L, a).transform(ar2 -> {
                        assertInstanceOf(HierarchyConflictException.class, ar2.cause());
                        return tx.query("INSERT INTO " + MARKER + " VALUES (1)").execute().mapEmpty();
                    });
                })));
        assertEquals(1L, count(MARKER));
        assertEquals(before, locks());

        // unlockAll releases everything a lock holds, keeping the rule
        engine.unlockAll(a).get();
        assertEquals(Map.of(), locks());
    }

    /** Only leaves are deleted, and only by their exact owner, or as unlocked. Parents' versions are bumped. */
    @Test
    void deletionNeedsALeafAndExactOwnership() throws Exception {
        long a = engine.createLock().get();
        long b = engine.createLock().get();
        engine.lockResource(1L, a).get();

        assertFailsWith(HierarchyConflictException.class, engine.deleteResource(2L, a));
        assertConflict(engine.deleteResource(3L, b), 3L, a);
        assertConflict(engine.deleteUnlockedResource(3L), 3L, a);
        assertEquals(List.of(1L, 2L, 3L, 4L), resourceIds());

        long version2 = hierarchyVersion(2L);
        engine.deleteResource(3L, a).get();
        assertEquals(List.of(1L, 2L, 4L), resourceIds());
        assertEquals(List.of("1->2"), edges());
        assertEquals(version2 + 1, hierarchyVersion(2L));
        assertEquals(List.of(), engine.getResource(2L).get().descendantIds());

        // A stale owner can't delete a resource released since
        engine.unlockAll(a).get();
        ExecutionException stale = assertFailsWith(NotLockedException.class, engine.deleteResource(2L, a));
        assertEquals(2L, ((NotLockedException) stale.getCause()).resourceId());
        long version1 = hierarchyVersion(1L);
        engine.deleteUnlockedResource(2L).get();
        assertEquals(version1 + 1, hierarchyVersion(1L));
        assertEquals(List.of(1L, 4L), resourceIds());
        assertEquals(List.of(), edges());
        assertFailsWith(NoSuchElementException.class, engine.deleteUnlockedResource(2L));
    }

    /** Rolling back undoes a creation or deletion, with its edges and its parents' versions. */
    @Test
    void rollbackUndoesCreationAndDeletion() throws Exception {
        long version2 = hierarchyVersion(2L);
        long version3 = hierarchyVersion(3L);
        List<Function<SqlConnection, Future<?>>> changes = List.of(
                c -> engine.createResource(c, 5L, List.of(3L)),
                c -> engine.deleteUnlockedResource(c, 3L));
        for (Function<SqlConnection, Future<?>> change : changes) {
            SqlConnection conn = await(pool.getConnection());
            try {
                Transaction tx = await(conn.begin());
                await(change.apply(conn));
                await(tx.rollback());
            } finally {
                await(conn.close());
            }
            assertEquals(List.of(1L, 2L, 3L, 4L), resourceIds());
            assertEquals(List.of("1->2", "2->3"), edges());
            assertEquals(version2, hierarchyVersion(2L));
            assertEquals(version3, hierarchyVersion(3L));
        }
    }

    // ---- Ownership and fencing ----

    /** Each lock or unlock starts a new period of ownership; a new resource starts at 0, in its parent's lock. */
    @Test
    void theOwnershipGenerationCountsLocksAndUnlocks() throws Exception {
        long a = engine.createLock().get();
        assertEquals(Map.of(1L, 0L, 2L, 0L, 3L, 0L, 4L, 0L), generations());
        engine.lockResource(2L, a).get();
        assertEquals(Map.of(1L, 0L, 2L, 1L, 3L, 1L, 4L, 0L), generations());
        assertEquals(1L, await(pool.withTransaction(tx -> engine.getResource(tx, 3L))).ownershipGeneration());

        MySqlFResource child = engine.createResource(5L, List.of(3L)).get();
        assertEquals(a, lockOf(child));
        assertEquals(0L, child.ownershipGeneration());

        engine.unlockResource(2L, a).get();
        engine.lockResource(1L, a).get();
        assertEquals(Map.of(1L, 1L, 2L, 3L, 3L, 3L, 4L, 0L, 5L, 2L), generations());
        List<Long> released = new ArrayList<>();
        for (MySqlFResource resource : await(pool.withTransaction(tx -> engine.unlockAll(tx, a)))) {
            released.add(resource.ownershipGeneration());
        }
        assertEquals(List.of(2L, 4L, 4L, 3L), released);
    }

    /**
     * A fence holds only for the lock and generation of the current period of ownership. A failed fence writes
     * nothing, and the caller may carry on.
     */
    @Test
    void aFenceHoldsOnlyForTheCurrentOwnership() throws Exception {
        long a = engine.createLock().get();
        long b = engine.createLock().get();
        long generation = generationOf(engine.lockResource(1L, a).get(), 1L);

        fenceAndMark(1L, a, generation, 1);
        assertEquals(1L, fenceCount(1L));
        assertEquals(1L, count(MARKER));

        assertOwnershipLost(1L, b, generation);
        assertOwnershipLost(1L, a, generation - 1);
        assertOwnershipLost(1L, a, generation + 1);
        assertOwnershipLost(99L, a, generation);
        assertEquals(1L, fenceCount(1L));
        // The caller carried on and committed after each
        assertEquals(5L, count(MARKER));

        // Released, then taken again by the same lock: the old period's token no longer holds
        engine.unlockAll(a).get();
        assertOwnershipLost(1L, a, generation);
        long next = generationOf(engine.lockResource(1L, a).get(), 1L);
        assertEquals(generation + 2, next);
        assertOwnershipLost(1L, a, generation);
        fenceAndMark(1L, a, next, 10);
        assertEquals(2L, fenceCount(1L));

        // Descendants are fenced with their own generations
        fenceAndMark(3L, a, generationOf(engine.getResources(List.of(3L)).get(), 3L), 11);
        assertEquals(1L, fenceCount(3L));
    }

    /**
     * An owner's delete holds only for its period of ownership: Codex's reproduction, where the lock-only delete let
     * a stale owner delete a resource its lock had released and taken again.
     */
    @Test
    void anOwnersDeleteHoldsOnlyForItsOwnership() throws Exception {
        long a = engine.createLock().get();
        long b = engine.createLock().get();
        long stale = generationOf(engine.lockResource(4L, a).get(), 4L);
        engine.unlockAll(a).get();
        assertFailsWith(OwnershipLostException.class, engine.deleteResource(4L, a, stale));
        long current = generationOf(engine.lockResource(4L, a).get(), 4L);
        assertEquals(stale + 2, current);

        ExecutionException lost = assertFailsWith(OwnershipLostException.class, engine.deleteResource(4L, a, stale));
        assertEquals(stale, ((OwnershipLostException) lost.getCause()).ownershipGeneration());
        assertFailsWith(OwnershipLostException.class, engine.deleteResource(4L, b, current));
        assertFailsWith(NoSuchElementException.class, engine.deleteResource(99L, a, current));
        assertEquals(List.of(1L, 2L, 3L, 4L), resourceIds());

        // Refused before writing: the caller carries on
        await(pool.withTransaction(tx -> engine.deleteResource(tx, 4L, a, stale)
                .<Void>transform(ar -> {
                    assertInstanceOf(OwnershipLostException.class, ar.cause());
                    return tx.query("INSERT INTO " + MARKER + " VALUES (1)").execute().mapEmpty();
                })));
        assertEquals(1L, count(MARKER));

        // The lock-only delete, for cleanups, doesn't tell the periods apart
        engine.lockResource(1L, a).get();
        assertFailsWith(HierarchyConflictException.class,
                engine.deleteResource(2L, a, generationOf(engine.getResources(List.of(2L)).get(), 2L)));
        engine.deleteResource(4L, a, current).get();
        engine.deleteResource(3L, a).get();
        assertEquals(List.of(1L, 2L), resourceIds());
    }

    /** One conditional DELETE: only in the owner's period of ownership, and undone with its transaction. */
    @Test
    void aStandaloneDeleteHoldsOnlyForItsOwnership() throws Exception {
        long a = engine.createLock().get();
        long b = engine.createLock().get();
        await(pool.withTransaction(tx -> engine.createResource(tx, 5L, List.of())));
        long stale = generationOf(engine.lockResource(5L, a).get(), 5L);
        engine.unlockAll(a).get();
        long current = generationOf(engine.lockResource(5L, a).get(), 5L);

        // Refused, with nothing written: the caller carries on
        await(pool.withTransaction(tx -> refusedStandalone(tx, 5L, a, stale)
                .flatMap(ignored -> refusedStandalone(tx, 5L, b, current))
                .flatMap(ignored -> refusedStandalone(tx, 99L, a, current))
                .flatMap(ignored -> tx.query("INSERT INTO " + MARKER + " VALUES (1)").execute())));
        assertEquals(1L, count(MARKER));
        assertEquals(List.of(1L, 2L, 3L, 4L, 5L), resourceIds());

        // Rolled back: the resource is as it was, and its token still good
        assertFailsWith(IllegalArgumentException.class, pool.withTransaction(
                        tx -> engine.deleteStandalone(tx, 5L, a, current)
                                .flatMap(ignored -> Future.failedFuture(new IllegalArgumentException("roll back"))))
                .toCompletionStage().toCompletableFuture());
        await(pool.withTransaction(tx -> engine.fence(tx, 5L, a, current)));

        await(pool.withTransaction(tx -> engine.deleteStandalone(tx, 5L, a, current)));
        assertEquals(List.of(1L, 2L, 3L, 4L), resourceIds());
    }

    private Future<Void> refusedStandalone(SqlConnection tx, long resourceId, long lockId, long generation) {
        return engine.deleteStandalone(tx, resourceId, lockId, generation).transform(ar -> {
            OwnershipLostException lost = assertInstanceOf(OwnershipLostException.class, ar.cause());
            assertEquals(resourceId, lost.resourceId());
            return Future.succeededFuture();
        });
    }

    /** A resource with an edge, to a child or to a parent: the foreign keys refuse, and it stays, with its edges. */
    @Test
    void aStandaloneDeleteOfAResourceWithAnEdgeIsRefused() throws Exception {
        long a = engine.createLock().get();
        await(pool.withTransaction(tx -> engine.createResource(tx, 5L, List.of())));
        await(pool.withTransaction(tx -> engine.createResource(tx, 6L, List.of(5L))));
        List<FResource<Long>> locked = engine.lockResource(5L, a).get();
        for (long resourceId : List.of(5L, 6L)) {
            ExecutionException refused = assertFailsWith(MySQLException.class, pool.withTransaction(
                            tx -> engine.deleteStandalone(tx, resourceId, a, generationOf(locked, resourceId)))
                    .toCompletionStage().toCompletableFuture());
            assertEquals(1451, ((MySQLException) refused.getCause()).getErrorCode());
        }
        assertEquals(List.of(1L, 2L, 3L, 4L, 5L, 6L), resourceIds());
        // The edge is still there: the generic delete refuses the parent
        assertFailsWith(HierarchyConflictException.class,
                engine.deleteResource(5L, a, generationOf(locked, 5L)));
    }

    /** A release waits for a fenced transaction to end; a fence after a release fails. */
    @Test
    void aFenceRacesARelease() throws Exception {
        long a = engine.createLock().get();
        long generation = generationOf(engine.lockResource(1L, a).get(), 1L);

        CompletableFuture<List<FResource<Long>>> releasing = competeWith(
                tx -> engine.fence(tx, 1L, a, generation)
                        .flatMap(ignored -> tx.query("INSERT INTO " + MARKER + " VALUES (1)").execute()),
                () -> engine.unlockAll(a));
        assertEquals(List.of(1L, 2L, 3L), ids(releasing.get(30, TimeUnit.SECONDS)));
        assertEquals(1L, count(MARKER));
        assertEquals(Map.of(), locks());

        long next = generationOf(engine.lockResource(1L, a).get(), 1L);
        CompletableFuture<Void> fencing = competeWith(
                tx -> engine.unlockAll(tx, a),
                () -> pool.<Void>withTransaction(tx -> engine.fence(tx, 1L, a, next)
                                .flatMap(ignored -> tx.query("INSERT INTO " + MARKER + " VALUES (2)").execute())
                                .<Void>mapEmpty())
                        .toCompletionStage().toCompletableFuture());
        assertFailsWith(OwnershipLostException.class, fencing);
        assertEquals(1L, count(MARKER));
    }

    // ---- Concurrency ----

    /**
     * A child created after the caller's snapshot is still locked with its ancestor: Codex's reproduction, which
     * left it unlocked while the subtree was read from the snapshot.
     */
    @Test
    void aStaleSnapshotStillLocksTheWholeSubtree() throws Exception {
        long lock = engine.createLock().get();
        SqlConnection conn = await(pool.getConnection());
        try {
            await(conn.query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ").execute());
            Transaction tx = await(conn.begin());
            await(conn.query("SELECT COUNT(*) FROM " + RESOURCE).execute());

            engine.createResource(5L, List.of(3L)).get();
            // The snapshot doesn't have it
            assertEquals(0L, await(conn.query("SELECT COUNT(*) FROM " + RESOURCE + " WHERE resource_id = 5")
                    .execute()).iterator().next().getLong(0));

            assertEquals(List.of(1L, 2L, 3L, 5L), ids(await(engine.lockResource(conn, 1L, lock))));
            assertEquals(List.of(2L, 3L, 5L), await(engine.getResource(conn, 1L)).descendantIds());
            await(tx.commit());
        } finally {
            await(conn.close());
        }
        assertEquals(Map.of(1L, lock, 2L, lock, 3L, lock, 5L, lock), locks());
    }

    /**
     * Creates of new ids don't block each other: Codex's deadlock, two creates of new ids in one gap of the primary
     * key, each waiting for the other's gap lock to insert. A create no longer reads the missing id with a locking
     * read, which took that gap lock under {@code REPEATABLE READ}: the second create, of an id above the first's and
     * one below it, completes while the first's transaction is still open.
     */
    @Test
    void createsOfNewIdsDontBlockEachOther() throws Exception {
        SqlConnection first = await(pool.getConnection());
        SqlConnection second = await(pool.getConnection());
        try {
            Transaction firstTx = repeatableRead(first);
            Transaction secondTx = repeatableRead(second);
            await(engine.createResource(first, 100L, List.of()));
            // The old create waited here, behind the first's gap lock, until the lock wait timeout
            engine.createResource(second, 101L, List.of()).toCompletionStage().toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            engine.createResource(second, 50L, List.of()).toCompletionStage().toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            await(firstTx.commit());
            await(secondTx.commit());
        } finally {
            await(first.close());
            await(second.close());
        }
        assertEquals(List.of(1L, 2L, 3L, 4L, 50L, 100L, 101L), resourceIds());
    }

    /**
     * An existing id is refused by the primary key, with an {@link IllegalStateException}: the failed INSERT writes
     * nothing, and the caller's transaction carries on. Also an id created by a transaction not yet committed: the
     * second create waits for it, then is refused.
     */
    @Test
    void anExistingIdIsRefusedAndTheCallerCarriesOn() throws Exception {
        await(pool.withTransaction(tx -> engine.createResource(tx, 1L, List.of())
                .<Void>transform(ar -> {
                    assertInstanceOf(IllegalStateException.class, ar.cause());
                    return tx.query("INSERT INTO " + MARKER + " VALUES (1)").execute().mapEmpty();
                })));
        assertEquals(1L, count(MARKER));
        assertEquals(List.of(1L, 2L, 3L, 4L), resourceIds());

        SqlConnection first = await(pool.getConnection());
        SqlConnection second = await(pool.getConnection());
        try {
            Transaction firstTx = repeatableRead(first);
            Transaction secondTx = repeatableRead(second);
            await(engine.createResource(first, 100L, List.of()));
            CompletableFuture<MySqlFResource> racing =
                    engine.createResource(second, 100L, List.of()).toCompletionStage().toCompletableFuture();
            Thread.sleep(300);
            assertFalse(racing.isDone(), "waits for the first create's transaction");
            await(firstTx.commit());
            assertFailsWith(IllegalStateException.class, racing);
            await(secondTx.commit());
        } finally {
            await(first.close());
            await(second.close());
        }
        assertEquals(List.of(1L, 2L, 3L, 4L, 100L), resourceIds());
    }

    /** Begins a {@code REPEATABLE READ} transaction on {@code conn}: the isolation that takes gap locks. */
    private static Transaction repeatableRead(SqlConnection conn) throws Exception {
        await(conn.query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ").execute());
        return await(conn.begin());
    }

    /** A competing lock waits for the caller's uncommitted one, then sees the conflict once it commits. */
    @Test
    void aCompetingLockWaitsForTheCallersTransaction() throws Exception {
        long a = engine.createLock().get();
        long b = engine.createLock().get();
        CompletableFuture<List<FResource<Long>>> competing =
                competeWith(tx -> engine.lockResource(tx, 2L, a), () -> engine.lockResource(1L, b));
        assertConflict(competing, 2L, a);
        assertEquals(Map.of(2L, a, 3L, a), locks());
    }

    /** Whichever of locking an ancestor and creating a child commits first, the child ends up locked. */
    @Test
    void creatingAChildRacesLockingItsAncestor() throws Exception {
        long a = engine.createLock().get();
        CompletableFuture<List<FResource<Long>>> locking =
                competeWith(tx -> engine.createResource(tx, 5L, List.of(3L)), () -> engine.lockResource(1L, a));
        assertEquals(List.of(1L, 2L, 3L, 5L), ids(locking.get(30, TimeUnit.SECONDS)));
        assertEquals(Map.of(1L, a, 2L, a, 3L, a, 5L, a), locks());

        engine.unlockAll(a).get();
        CompletableFuture<MySqlFResource> creating =
                competeWith(tx -> engine.lockResource(tx, 1L, a), () -> engine.createResource(6L, List.of(3L)));
        assertEquals(a, lockOf(creating.get(30, TimeUnit.SECONDS)));
        assertEquals(Map.of(1L, a, 2L, a, 3L, a, 5L, a, 6L, a), locks());
    }

    /** A parent's deletion sees a child created first; a child's creation sees its parent deleted first. */
    @Test
    void creatingAChildRacesDeletingItsParent() throws Exception {
        CompletableFuture<Void> deleting = competeWith(
                tx -> engine.createResource(tx, 5L, List.of(3L)), () -> engine.deleteUnlockedResource(3L));
        assertFailsWith(HierarchyConflictException.class, deleting);
        assertEquals(List.of(1L, 2L, 3L, 4L, 5L), resourceIds());

        engine.deleteUnlockedResource(5L).get();
        CompletableFuture<MySqlFResource> creating = competeWith(
                tx -> engine.deleteUnlockedResource(tx, 3L), () -> engine.createResource(5L, List.of(3L)));
        assertFailsWith(NoSuchElementException.class, creating);
        assertEquals(List.of(1L, 2L, 4L), resourceIds());
        assertEquals(List.of("1->2"), edges());
    }

    /** Whichever of unlocking and creating a child commits first, the child ends up unlocked. */
    @Test
    void creatingAChildRacesUnlockingItsParent() throws Exception {
        long a = engine.createLock().get();
        engine.lockResource(1L, a).get();
        CompletableFuture<List<FResource<Long>>> unlocking =
                competeWith(tx -> engine.createResource(tx, 5L, List.of(3L)), () -> engine.unlockAll(a));
        assertEquals(List.of(1L, 2L, 3L, 5L), ids(unlocking.get(30, TimeUnit.SECONDS)));
        assertEquals(Map.of(), locks());

        engine.lockResource(1L, a).get();
        CompletableFuture<MySqlFResource> creating =
                competeWith(tx -> engine.unlockAll(tx, a), () -> engine.createResource(6L, List.of(3L)));
        assertNull(lockOf(creating.get(30, TimeUnit.SECONDS)));
        assertEquals(Map.of(), locks());
    }

    // ---- Galera ----

    /**
     * On two Galera members: row locks don't reach the other member, so neither side waits, and both reach commit.
     * Creating a child and locking its ancestor both write the parent row, so the second to commit is rolled back
     * with error 1213, in both orders. Retried, it sees the first's commit.
     */
    @Test
    void onGaleraCreatingAChildConflictsWithLockingItsAncestor() throws Exception {
        String host2 = System.getenv("FLOCKER_GALERA_HOST_2");
        assumeTrue(host2 != null, "FLOCKER_GALERA_HOST_2 not set");
        Pool[] members = galeraMembers(host2);
        Pool member1 = members[0];
        Pool member2 = members[1];
        try {
            MySqlFLockerEngine on1 = new MySqlFLockerEngine(member1, TABLES);
            MySqlFLockerEngine on2 = new MySqlFLockerEngine(member2, TABLES);
            long a = on1.createLock().get();

            // The lock is open on member 1 while member 2 creates the child and commits
            SqlConnection conn = await(member1.getConnection());
            try {
                Transaction tx = await(conn.begin());
                assertEquals(List.of(1L, 2L, 3L), ids(await(on1.lockResource(conn, 1L, a))));
                assertNull(lockOf(on2.createResource(5L, List.of(3L)).get()));
                assertGaleraConflict(assertThrows(ExecutionException.class, () -> await(tx.commit())));
            } finally {
                await(conn.close());
            }
            assertEquals(List.of(1L, 2L, 3L, 5L), ids(on1.lockResource(1L, a).get()));
            assertSameOnBoth(member1, member2);

            // The creation is open on member 2 while member 1 unlocks, locks again and commits
            on1.unlockAll(a).get();
            conn = await(member2.getConnection());
            try {
                Transaction tx = await(conn.begin());
                assertNull(lockOf(await(on2.createResource(conn, 6L, List.of(3L)))));
                assertEquals(List.of(1L, 2L, 3L, 5L), ids(on1.lockResource(1L, a).get()));
                assertGaleraConflict(assertThrows(ExecutionException.class, () -> await(tx.commit())));
            } finally {
                await(conn.close());
            }
            assertEquals(a, lockOf(on2.createResource(6L, List.of(3L)).get()));
            assertSameOnBoth(member1, member2);
            assertEquals(Map.of(1L, a, 2L, a, 3L, a, 5L, a, 6L, a), locks(member2));
            assertCausalReads();
        } finally {
            await(member1.close());
            await(member2.close());
        }
    }

    /**
     * On two Galera members: a fenced transaction and a release, each on its own member, both reach commit, as row
     * locks don't reach the other member. Both write the resource's row, so the second to commit is rolled back with
     * error 1213, in both orders: a stale owner's writes never commit after its resource is released.
     */
    @Test
    void onGaleraAFenceConflictsWithARelease() throws Exception {
        String host2 = System.getenv("FLOCKER_GALERA_HOST_2");
        assumeTrue(host2 != null, "FLOCKER_GALERA_HOST_2 not set");
        Pool[] members = galeraMembers(host2);
        Pool member1 = members[0];
        Pool member2 = members[1];
        try {
            MySqlFLockerEngine on1 = new MySqlFLockerEngine(member1, TABLES);
            MySqlFLockerEngine on2 = new MySqlFLockerEngine(member2, TABLES);
            long a = on1.createLock().get();
            long generation = generationOf(on1.lockResource(1L, a).get(), 1L);

            // The owner's fenced transaction is open on member 1 while member 2 releases the resource
            SqlConnection conn = await(member1.getConnection());
            try {
                Transaction tx = await(conn.begin());
                await(on1.fence(conn, 1L, a, generation));
                await(conn.query("INSERT INTO " + MARKER + " VALUES (1)").execute());
                assertEquals(List.of(1L, 2L, 3L), ids(on2.unlockAll(a).get()));
                assertGaleraConflict(assertThrows(ExecutionException.class, () -> await(tx.commit())));
            } finally {
                await(conn.close());
            }
            assertEquals(0L, count(member1, MARKER));
            assertEquals(Map.of(), locks(member1));

            // The release is open on member 2 while the owner fences and commits on member 1
            long next = generationOf(on1.lockResource(1L, a).get(), 1L);
            conn = await(member2.getConnection());
            try {
                Transaction tx = await(conn.begin());
                assertEquals(List.of(1L, 2L, 3L), ids(await(on2.unlockAll(conn, a))));
                await(member1.withTransaction(owner -> on1.fence(owner, 1L, a, next)
                        .flatMap(ignored -> owner.query("INSERT INTO " + MARKER + " VALUES (2)").execute())));
                assertGaleraConflict(assertThrows(ExecutionException.class, () -> await(tx.commit())));
            } finally {
                await(conn.close());
            }
            assertEquals(1L, count(member2, MARKER));
            assertEquals(Map.of(1L, a, 2L, a, 3L, a), locks(member2));
            assertSameOnBoth(member1, member2);
            assertCausalReads();
        } finally {
            await(member1.close());
            await(member2.close());
        }
    }

    /**
     * On two Galera members: both lock the same leaf, each on its own member, where it's free, and both reach commit.
     * Both write its row, so the second to commit is rolled back with error 1213, whichever member it's on; retried,
     * it finds the leaf held.
     */
    @Test
    void onGaleraOnlyOneMembersLeafLockCommits() throws Exception {
        String host2 = System.getenv("FLOCKER_GALERA_HOST_2");
        assumeTrue(host2 != null, "FLOCKER_GALERA_HOST_2 not set");
        Pool[] members = galeraMembers(host2);
        try {
            for (int first = 0; first < 2; first++) {
                Pool winning = members[first];
                Pool losing = members[1 - first];
                long a = new MySqlFLockerEngine(winning, TABLES).createLock().get();
                long b = new MySqlFLockerEngine(losing, TABLES).createLock().get();
                long expected = 2L * first + 1;
                // The engine's transaction methods run on the connection given, whichever member it's to
                assertEquals(Map.of(), locks(winning));
                assertEquals(Map.of(), locks(losing));
                SqlConnection conn = await(losing.getConnection());
                try {
                    Transaction tx = await(conn.begin());
                    assertEquals(OptionalLong.of(expected), await(engine.tryLockLeaf(conn, 4L, b)));
                    assertEquals(OptionalLong.of(expected),
                            await(GuardedTransactions.run(winning, other -> engine.tryLockLeaf(other, 4L, a))));
                    assertGaleraConflict(assertThrows(ExecutionException.class, () -> await(tx.commit())));
                } finally {
                    await(conn.close());
                }
                assertEquals(Map.of(4L, a), locks(losing));
                assertEquals(OptionalLong.empty(),
                        await(GuardedTransactions.run(losing, retry -> engine.tryLockLeaf(retry, 4L, b))));
                new MySqlFLockerEngine(winning, TABLES).unlockAll(a).get();
            }
            assertSameOnBoth(members[0], members[1]);
            assertCausalReads();
        } finally {
            await(members[0].close());
            await(members[1].close());
        }
    }

    /**
     * Two members creating the same leaf, each locked with a lock of its own: both insert it, and the second to commit
     * is rolled back, as the key is the same.
     */
    @Test
    void ofTwoGaleraMembersCreatingALockedLeafOneDoes() throws Exception {
        String host2 = System.getenv("FLOCKER_GALERA_HOST_2");
        assumeTrue(host2 != null, "FLOCKER_GALERA_HOST_2 not set");
        Pool[] members = galeraMembers(host2);
        try {
            long a = new MySqlFLockerEngine(members[0], TABLES).createLock().get();
            long b = new MySqlFLockerEngine(members[1], TABLES).createLock().get();
            for (int round = 0; round < 2; round++) {
                Pool losing = members[round];
                Pool winning = members[1 - round];
                long leaf = 50L + round;
                assertEquals(locks(winning), locks(losing));
                SqlConnection conn = await(losing.getConnection());
                try {
                    Transaction tx = await(conn.begin());
                    assertEquals(OptionalLong.of(1), await(engine.createLockedLeaf(conn, leaf, b)));
                    assertEquals(OptionalLong.of(1),
                            await(GuardedTransactions.run(winning, other -> engine.createLockedLeaf(other, leaf, a))));
                    assertGaleraConflict(assertThrows(ExecutionException.class, () -> await(tx.commit())));
                } finally {
                    await(conn.close());
                }
                assertEquals(a, locks(losing).get(leaf));
                assertEquals(OptionalLong.empty(),
                        await(GuardedTransactions.run(losing, retry -> engine.createLockedLeaf(retry, leaf, b))));
            }
            assertSameOnBoth(members[0], members[1]);
            assertCausalReads();
        } finally {
            await(members[0].close());
            await(members[1].close());
        }
    }

    /** Pools on the two Galera members, with causal reads. */
    private static Pool[] galeraMembers(String host2) {
        MySQLConnectOptions first = options;
        if (first == null) {
            throw new IllegalStateException("not set up");
        }
        causalReadFailures.clear();
        return new Pool[] {
            causalPool(first),
            causalPool(new MySQLConnectOptions(first)
                    .setHost(host2)
                    .setPort(Integer.parseInt(env("FLOCKER_GALERA_PORT_2", String.valueOf(first.getPort())))))
        };
    }

    /** Failures to enable causal reads on a {@link #causalPool} connection; see {@link #assertCausalReads()}. */
    private static final List<Throwable> causalReadFailures = new CopyOnWriteArrayList<>();

    /** A pool on one Galera member whose reads wait for the writes committed on the others. */
    private static Pool causalPool(MySQLConnectOptions member) {
        Vertx v = vertx;
        if (v == null) {
            throw new IllegalStateException("not set up");
        }
        return TestDatabases.pool()
                .with(new PoolOptions().setMaxSize(4))
                .withConnectHandler(connection -> connection.query("SET SESSION wsrep_sync_wait = 1").execute()
                        .onComplete(ar -> {
                            if (ar.failed()) {
                                causalReadFailures.add(ar.cause());
                            }
                            // Hands the connection to the pool
                            connection.close();
                        }))
                .connectingTo(member)
                .using(v)
                .build();
    }

    private static void assertCausalReads() {
        if (!causalReadFailures.isEmpty()) {
            fail("causal reads couldn't be enabled: " + causalReadFailures);
        }
    }

    private static void assertSameOnBoth(Pool member1, Pool member2) throws Exception {
        assertEquals(locks(member1), locks(member2));
        assertEquals(edges(member1), edges(member2));
    }

    /** Error 1213: how Galera reports both a certification failure and a brute-force abort. */
    private static void assertGaleraConflict(Throwable error) {
        Throwable cause = error;
        while ((cause instanceof ExecutionException || cause instanceof CompletionException)
                && cause.getCause() != null) {
            cause = cause.getCause();
        }
        Throwable c = cause;
        assertTrue(c instanceof MySQLException
                        && ((MySQLException) c).getErrorCode() == MySqlFLockerEngine.ER_LOCK_DEADLOCK,
                () -> "not a Galera conflict: " + c);
    }

    // ---- helpers ----

    /**
     * Runs {@code holder} in a transaction, then starts {@code competitor}, waits until it's blocked on a row lock,
     * and commits the holder.
     *
     * @return the competitor, which now proceeds
     */
    private static <T> CompletableFuture<T> competeWith(
            Function<SqlConnection, Future<?>> holder, Supplier<CompletableFuture<T>> competitor) throws Exception {
        SqlConnection conn = await(pool.getConnection());
        try {
            Transaction tx = await(conn.begin());
            await(holder.apply(conn));
            CompletableFuture<T> competing = competitor.get();
            awaitLockWait();
            assertFalse(competing.isDone(), "the competitor should wait for the holder");
            await(tx.commit());
            return competing;
        } finally {
            await(conn.close());
        }
    }

    /**
     * Waits until a transaction is blocked on a row lock: so it has actually reached the lock. Reads
     * {@code information_schema.INNODB_TRX}, which needs the PROCESS privilege.
     */
    private static void awaitLockWait() throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (System.nanoTime() < deadline) {
            if (await(pool.query("SELECT COUNT(*) FROM information_schema.INNODB_TRX WHERE trx_state = 'LOCK WAIT'")
                    .execute()).iterator().next().getLong(0) > 0) {
                return;
            }
            // MariaDB can keep returning stale INNODB_TRX rows when polled too often
            Thread.sleep(200);
        }
        throw new AssertionError("no transaction waited on a lock");
    }

    private static void assertConflict(CompletableFuture<?> future, long resourceId, long heldBy) {
        ExecutionException e = assertFailsWith(LockConflictException.class, future);
        LockConflictException conflict = (LockConflictException) e.getCause();
        assertEquals(resourceId, conflict.resourceId());
        assertEquals(heldBy, conflict.heldByLockId());
    }

    private static ExecutionException assertFailsWith(Class<? extends Throwable> type, CompletableFuture<?> future) {
        try {
            future.get(30, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            assertInstanceOf(type, e.getCause());
            return e;
        } catch (Exception e) {
            throw new AssertionError("expected " + type.getSimpleName(), e);
        }
        throw new AssertionError("expected " + type.getSimpleName() + ", but it succeeded");
    }

    private static List<Long> ids(List<? extends FResource<Long>> resources) {
        List<Long> ids = new ArrayList<>();
        for (FResource<Long> resource : resources) {
            ids.add(resource.id());
        }
        return ids;
    }

    @Nullable
    private static Long lockOf(FResource<Long> resource) {
        FLock<?> lock = resource.lock();
        return lock == null ? null : (Long) lock.id();
    }

    /** Locked resources, by id, with the lock holding each. */
    private static Map<Long, Long> locks() throws Exception {
        return locks(pool);
    }

    private static Map<Long, Long> locks(Pool on) throws Exception {
        Map<Long, Long> locks = new TreeMap<>();
        for (Row row : await(on.query(
                "SELECT resource_id, lock_id FROM " + RESOURCE + " WHERE lock_id IS NOT NULL").execute())) {
            locks.put(row.getLong(0), row.getLong(1));
        }
        return locks;
    }

    private static List<Long> resourceIds() throws Exception {
        List<Long> ids = new ArrayList<>();
        for (Row row : await(pool.query("SELECT resource_id FROM " + RESOURCE + " ORDER BY resource_id").execute())) {
            ids.add(row.getLong(0));
        }
        return ids;
    }

    private static List<String> edges() throws Exception {
        return edges(pool);
    }

    private static List<String> edges(Pool on) throws Exception {
        List<String> edges = new ArrayList<>();
        for (Row row : await(on.query("SELECT parent_resource_id, child_resource_id FROM " + PARENTHOOD
                + " ORDER BY parent_resource_id, child_resource_id").execute())) {
            edges.add(row.getLong(0) + "->" + row.getLong(1));
        }
        return edges;
    }

    private void fenceAndMark(long resourceId, long lockId, long generation, int mark) throws Exception {
        await(pool.withTransaction(tx -> engine.fence(tx, resourceId, lockId, generation)
                .flatMap(ignored -> tx.query("INSERT INTO " + MARKER + " VALUES (" + mark + ")").execute())));
    }

    /** The fence fails, and the caller carries on and commits. */
    private static void assertOwnershipLost(long resourceId, long lockId, long generation) throws Exception {
        long marks = count(MARKER);
        await(pool.withTransaction(tx -> engine.fence(tx, resourceId, lockId, generation)
                .<Void>transform(ar -> {
                    OwnershipLostException lost = assertInstanceOf(OwnershipLostException.class, ar.cause());
                    assertEquals(resourceId, lost.resourceId());
                    assertEquals(generation, lost.ownershipGeneration());
                    return tx.query("INSERT INTO " + MARKER + " VALUES (" + (1000 + marks) + ")").execute()
                            .mapEmpty();
                })));
        assertEquals(marks + 1, count(MARKER));
    }

    private static long generationOf(List<? extends FResource<Long>> resources, long resourceId) {
        for (FResource<Long> resource : resources) {
            if (resource.id() == resourceId) {
                return ((MySqlFResource) resource).ownershipGeneration();
            }
        }
        throw new AssertionError("no resource " + resourceId + " in " + resources);
    }

    /** Every resource's ownership generation, by id. */
    private static Map<Long, Long> generations() throws Exception {
        Map<Long, Long> generations = new TreeMap<>();
        for (Row row : await(pool.query("SELECT resource_id, ownership_generation FROM " + RESOURCE).execute())) {
            generations.put(row.getLong(0), row.getLong(1));
        }
        return generations;
    }

    private static long fenceCount(long resourceId) throws Exception {
        return await(pool.preparedQuery("SELECT fence_count FROM " + RESOURCE + " WHERE resource_id = ?")
                .execute(Tuple.of(resourceId))).iterator().next().getLong(0);
    }

    private static long hierarchyVersion(long resourceId) throws Exception {
        return await(pool.preparedQuery("SELECT hierarchy_version FROM " + RESOURCE + " WHERE resource_id = ?")
                .execute(Tuple.of(resourceId))).iterator().next().getLong(0);
    }

    private static List<Long> lockIds() throws Exception {
        List<Long> ids = new ArrayList<>();
        for (Row row : await(pool.query("SELECT lock_id FROM " + LOCK + " ORDER BY lock_id").execute())) {
            ids.add(row.getLong(0));
        }
        return ids;
    }

    private static long count(String table) throws Exception {
        return count(pool, table);
    }

    private static long count(Pool on, String table) throws Exception {
        return await(on.query("SELECT COUNT(*) FROM " + table).execute()).iterator().next().getLong(0);
    }

    private static void sql(String statement) throws Exception {
        await(pool.query(statement).execute());
    }

    private static <T> T await(Future<T> future) throws Exception {
        return future.toCompletionStage().toCompletableFuture().get(30, TimeUnit.SECONDS);
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null ? fallback : value;
    }
}
