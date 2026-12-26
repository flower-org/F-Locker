package com.flocker.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.vertx.core.Future;
import io.vertx.mysqlclient.MySQLClient;
import io.vertx.mysqlclient.MySQLException;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PreparedQuery;
import io.vertx.sqlclient.RowSet;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Transaction;
import io.vertx.sqlclient.Tuple;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.OptionalLong;
import javax.annotation.Nullable;
import org.junit.jupiter.api.Test;

/**
 * {@link MySqlFLockerEngine#tryLockLeaf}'s and {@link MySqlFLockerEngine#createLockedLeaf}'s statements, and what
 * they make of their replies, without a database: a
 * connection answering their two statements as told. What the database does with them is {@code
 * MySqlFLockerEngineIT}'s.
 */
class TryLockLeafTest {
    private static final String CHECK = "SELECT lock_id FROM `lock` WHERE lock_id = ? LOCK IN SHARE MODE [7]";
    private static final String UPDATE = "UPDATE `resource` SET lock_id = ?,"
            + " ownership_generation = LAST_INSERT_ID(ownership_generation + 1)"
            + " WHERE resource_id = ? AND lock_id IS NULL [7, 5]";

    private static final String INSERT =
            "INSERT INTO `resource` (resource_id, lock_id, ownership_generation) VALUES (?, ?, 1) [5, 7]";

    private final List<String> statements = new ArrayList<>();
    private boolean inTransaction = true;
    private int lockRows = 1;
    private int updated = 1;
    @Nullable private Long lastInsertId = 3L;
    @Nullable private Throwable insertFailure;

    @Test
    void aFreeLeafIsLockedInTwoStatements() {
        assertEquals(OptionalLong.of(3), tryLock().result());
        assertEquals(List.of(CHECK, UPDATE), statements);
    }

    /** Nothing is read after losing: neither who holds it, nor whether it exists. */
    @Test
    void aHeldOrMissingLeafIsEmptyNotAFailure() {
        updated = 0;
        lastInsertId = 0L;
        Future<OptionalLong> lost = tryLock();
        assertTrue(lost.succeeded(), String.valueOf(lost.cause()));
        assertEquals(OptionalLong.empty(), lost.result());
        assertEquals(List.of(CHECK, UPDATE), statements);
    }

    @Test
    void aMissingLockFailsBeforeAnythingIsWritten() {
        lockRows = 0;
        assertEquals(7L, assertInstanceOf(LockNotFoundException.class, tryLock().cause()).lockId());
        assertEquals(List.of(CHECK), statements);
    }

    /** Locked, but without a token to fence it with: a failure, so that the caller rolls it back. */
    @Test
    void aGenerationNotReportedFails() {
        lastInsertId = 0L;
        assertInstanceOf(IllegalStateException.class, tryLock().cause());
        lastInsertId = null;
        assertInstanceOf(IllegalStateException.class, tryLock().cause());
    }

    @Test
    void aConnectionWithoutATransactionIsRefused() {
        inTransaction = false;
        assertInstanceOf(IllegalStateException.class, tryLock().cause());
        assertEquals(List.of(), statements);
    }

    @Test
    void aNewLeafIsCreatedLockedInTwoStatements() {
        assertEquals(OptionalLong.of(1), createLocked().result());
        assertEquals(List.of(CHECK, INSERT), statements);
    }

    /** Taken: empty, whoever has it, and nothing is read to find out. */
    @Test
    void anExistingLeafIsEmptyNotAFailure() {
        insertFailure = new MySQLException("duplicate", MySqlFLockerEngine.ER_DUP_ENTRY, "23000");
        Future<OptionalLong> lost = createLocked();
        assertTrue(lost.succeeded(), String.valueOf(lost.cause()));
        assertEquals(OptionalLong.empty(), lost.result());
        assertEquals(List.of(CHECK, INSERT), statements);
    }

    /** Anything else rolls back: a deadlock among competitors isn't an answer. */
    @Test
    void anotherFailureOfTheInsertIsOne() {
        insertFailure = new MySQLException("deadlock", 1213, "40001");
        assertEquals(insertFailure, createLocked().cause());
    }

    @Test
    void aNewLeafNeedsItsLockAndATransaction() {
        lockRows = 0;
        assertInstanceOf(LockNotFoundException.class, createLocked().cause());
        assertEquals(List.of(CHECK), statements);
        inTransaction = false;
        assertInstanceOf(IllegalStateException.class, createLocked().cause());
        assertEquals(List.of(CHECK), statements);
    }

    private Future<OptionalLong> tryLock() {
        return engine().tryLockLeaf(connection(), 5L, 7L);
    }

    private Future<OptionalLong> createLocked() {
        return engine().createLockedLeaf(connection(), 5L, 7L);
    }

    /** Its pool is never used: the connection is the caller's. */
    private static MySqlFLockerEngine engine() {
        return new MySqlFLockerEngine(fake(Pool.class, TryLockLeafTest::unexpected));
    }

    private SqlConnection connection() {
        return fake(SqlConnection.class, (proxy, method, args) -> {
            switch (method.getName()) {
                case "transaction":
                    return inTransaction ? fake(Transaction.class, TryLockLeafTest::unexpected) : null;
                case "preparedQuery":
                    return query((String) args[0]);
                default:
                    return unexpected(proxy, method, args);
            }
        });
    }

    private Object query(String sql) {
        return fake(PreparedQuery.class, (proxy, method, args) -> {
            Tuple params = (Tuple) args[0];
            List<Object> values = new ArrayList<>();
            for (int i = 0; i < params.size(); i++) {
                values.add(params.getValue(i));
            }
            statements.add(sql + " " + values);
            if (sql.startsWith("INSERT") && insertFailure != null) {
                return Future.failedFuture(insertFailure);
            }
            return Future.succeededFuture(reply(sql.startsWith("SELECT")));
        });
    }

    private RowSet<?> reply(boolean select) {
        return fake(RowSet.class, (proxy, method, args) -> {
            switch (method.getName()) {
                case "size":
                    return select ? lockRows : 0;
                case "rowCount":
                    return select ? 0 : updated;
                case "property":
                    assertEquals(MySQLClient.LAST_INSERTED_ID, args[0]);
                    return lastInsertId;
                default:
                    return unexpected(proxy, method, args);
            }
        });
    }

    private static Object unexpected(Object proxy, Method method, Object[] args) {
        throw new UnsupportedOperationException(method.toString());
    }

    private static <T> T fake(Class<T> type, InvocationHandler handler) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, handler));
    }
}
