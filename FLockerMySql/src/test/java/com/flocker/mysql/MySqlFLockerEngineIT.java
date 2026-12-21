package com.flocker.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.flocker.core.FLock;
import com.flocker.core.FResource;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.mysqlclient.MySQLBuilder;
import io.vertx.mysqlclient.MySQLConnectOptions;
import io.vertx.mysqlclient.MySQLException;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Transaction;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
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
 * {@code flocker} by default). It drops and recreates F-Locker's tables ({@code lock}, {@code resource},
 * {@code parenthood}) and a {@code flocker_it_marker} table, so use a scratch database.
 *
 * <p>The resource tree used: 1 &rarr; 2 &rarr; 3, and 4 on its own.
 */
public class MySqlFLockerEngineIT {
    private static final String MARKER = "flocker_it_marker";

    private static Vertx vertx;
    private static Pool pool;
    private static MySqlFLockerEngine engine;

    @BeforeAll
    static void setUp() throws Exception {
        String host = System.getenv("FLOCKER_MYSQL_HOST");
        assumeTrue(host != null, "FLOCKER_MYSQL_HOST not set");
        vertx = Vertx.vertx();
        MySQLConnectOptions options = new MySQLConnectOptions()
                .setHost(host)
                .setPort(Integer.parseInt(env("FLOCKER_MYSQL_PORT", "3306")))
                .setDatabase(env("FLOCKER_MYSQL_DATABASE", "flocker"))
                .setUser(env("FLOCKER_MYSQL_USER", "flocker"))
                .setPassword(env("FLOCKER_MYSQL_PASSWORD", "flocker"));
        pool = MySQLBuilder.pool().with(new PoolOptions().setMaxSize(4)).connectingTo(options).using(vertx).build();
        engine = new MySqlFLockerEngine(pool);
        for (String table : List.of("parenthood", "resource", "`lock`", MARKER)) {
            sql("DROP TABLE IF EXISTS " + table);
        }
        for (String statement : schemaStatements()) {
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
        sql("DELETE FROM parenthood");
        sql("DELETE FROM resource");
        sql("DELETE FROM `lock`");
        sql("DELETE FROM " + MARKER);
        sql("INSERT INTO resource (resource_id) VALUES (1), (2), (3), (4)");
        sql("INSERT INTO parenthood (parent_resource_id, child_resource_id) VALUES (1, 2), (2, 3)");
    }

    /** The pool-based methods, each in a transaction of its own, delegating to the overloads. */
    @Test
    void poolMethodsLockAndUnlockASubtree() throws Exception {
        long a = engine.createLock().get();
        long b = engine.createLock().get();

        List<FResource<Long>> locked = engine.lockResource(1L, a).get();
        assertEquals(List.of(1L, 2L, 3L), ids(locked));
        assertEquals(Map.of(1L, a, 2L, a, 3L, a), locks());
        assertEquals(a, lockOf(engine.getResource(3L).get()));
        assertEquals(List.of(1L), engine.getResource(2L).get().parentIds());
        assertEquals(List.of(2L, 3L), engine.getResource(1L).get().descendantIds());

        // A descendant is locked by a: b can't take it, or its ancestors
        assertConflict(engine.lockResource(2L, b), 2L, a);
        assertEquals(List.of(4L), ids(engine.lockResource(4L, b).get()));

        // Only what the given lock holds is unlocked
        engine.unlockResource(1L, b).get();
        assertEquals(Map.of(1L, a, 2L, a, 3L, a, 4L, b), locks());
        engine.unlockResource(2L, a).get();
        assertEquals(Map.of(1L, a, 4L, b), locks());
        assertEquals(List.of(1L), ids(engine.unlockAll(a).get()));
        assertEquals(List.of(), ids(engine.unlockAll(a).get()));
        assertEquals(Map.of(4L, b), locks());

        engine.unlockAll(b).get();
        assertEquals(a, engine.deleteLock(a).get());
        assertEquals(List.of(b), lockIds());
        assertFailsWith(NoSuchElementException.class, engine.getResource(99L));
    }

    /** Locks taken in the caller's transaction commit together with the caller's own writes. */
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
                .<List<FResource<Long>>>transform(ar -> {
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

    /**
     * A descendant an edge names but that has no row fails the lock before it writes anything, like a conflict: the
     * caller may commit, and nothing is locked.
     */
    @Test
    void aMissingDescendantFailsBeforeWriting() throws Exception {
        sql("INSERT INTO parenthood (parent_resource_id, child_resource_id) VALUES (3, 99)");
        long lock = engine.createLock().get();

        await(pool.withTransaction(tx -> engine.lockResource(tx, 1L, lock)
                .<Void>transform(ar -> {
                    assertTrue(ar.failed());
                    assertInstanceOf(NoSuchElementException.class, ar.cause());
                    return Future.succeededFuture();
                })));
        assertEquals(Map.of(), locks());
        assertFailsWith(NoSuchElementException.class, engine.lockResource(1L, lock));
        assertEquals(Map.of(), locks());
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

    /** Without a transaction, FOR UPDATE would protect nothing: every overload refuses, and writes nothing. */
    @Test
    void overloadsRejectAConnectionWithoutATransaction() throws Exception {
        long lock = engine.createLock().get();
        SqlConnection conn = await(pool.getConnection());
        try {
            List<Function<SqlConnection, Future<?>>> calls = List.of(
                    c -> engine.getResource(c, 1L),
                    c -> engine.getResources(c, List.of(1L)),
                    c -> engine.lockResource(c, 1L, lock),
                    c -> engine.unlockResource(c, 1L, lock),
                    c -> engine.unlockAll(c, lock),
                    engine::createLock,
                    c -> engine.deleteLock(c, lock));
            for (Function<SqlConnection, Future<?>> call : calls) {
                assertFailsWith(IllegalStateException.class, call.apply(conn).toCompletionStage().toCompletableFuture());
            }
        } finally {
            await(conn.close());
        }
        assertEquals(List.of(lock), lockIds());
        assertEquals(Map.of(), locks());
    }

    /**
     * A competing lock waits for the caller's uncommitted one, on the resource rows it locked {@code FOR UPDATE},
     * then sees the conflict once it commits.
     */
    @Test
    void aCompetingLockWaitsForTheCallersTransaction() throws Exception {
        long a = engine.createLock().get();
        long b = engine.createLock().get();
        SqlConnection conn = await(pool.getConnection());
        try {
            Transaction tx = await(conn.begin());
            await(engine.lockResource(conn, 2L, a));

            CompletableFuture<List<FResource<Long>>> competing = engine.lockResource(1L, b);
            awaitLockWait("FOR UPDATE");
            assertFalse(competing.isDone(), "the competing lock should wait for the uncommitted one");

            await(tx.commit());
            assertConflict(competing, 2L, a);
        } finally {
            await(conn.close());
        }
        assertEquals(Map.of(2L, a, 3L, a), locks());
    }

    // ---- helpers ----

    /**
     * Waits until a transaction is blocked on a row lock, running a statement that contains {@code statement}: so
     * it has actually reached the lock. Reads {@code information_schema.INNODB_TRX}, which needs the PROCESS
     * privilege.
     */
    private static void awaitLockWait(String statement) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (System.nanoTime() < deadline) {
            for (Row row : await(pool.query(
                    "SELECT trx_query FROM information_schema.INNODB_TRX WHERE trx_state = 'LOCK WAIT'").execute())) {
                String query = row.getString(0);
                if (query != null && query.contains(statement)) {
                    return;
                }
            }
            // MariaDB can keep returning stale INNODB_TRX rows when polled too often
            Thread.sleep(200);
        }
        throw new AssertionError("no transaction waited on a lock running " + statement);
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

    private static List<Long> ids(List<FResource<Long>> resources) {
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
        Map<Long, Long> locks = new TreeMap<>();
        for (Row row : await(pool.query(
                "SELECT resource_id, lock_id FROM resource WHERE lock_id IS NOT NULL").execute())) {
            locks.put(row.getLong(0), row.getLong(1));
        }
        return locks;
    }

    private static List<Long> lockIds() throws Exception {
        List<Long> ids = new ArrayList<>();
        for (Row row : await(pool.query("SELECT lock_id FROM `lock` ORDER BY lock_id").execute())) {
            ids.add(row.getLong(0));
        }
        return ids;
    }

    private static long count(String table) throws Exception {
        for (Row row : await(pool.query("SELECT COUNT(*) FROM " + table).execute())) {
            return row.getLong(0);
        }
        throw new AssertionError("no count");
    }

    /** The statements of {@code schema.sql}, without comments. */
    private static List<String> schemaStatements() throws IOException {
        try (InputStream in = MySqlFLockerEngine.class.getClassLoader().getResourceAsStream("schema.sql")) {
            if (in == null) {
                throw new IllegalStateException("schema.sql not found");
            }
            StringBuilder sql = new StringBuilder();
            for (String line : new String(in.readAllBytes(), StandardCharsets.UTF_8).lines().toList()) {
                if (!line.trim().startsWith("--")) {
                    sql.append(line).append('\n');
                }
            }
            List<String> statements = new ArrayList<>();
            for (String statement : sql.toString().split(";", -1)) {
                if (!statement.isBlank()) {
                    statements.add(statement.trim());
                }
            }
            return statements;
        }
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
