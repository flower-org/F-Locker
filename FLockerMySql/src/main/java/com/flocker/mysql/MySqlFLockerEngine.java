package com.flocker.mysql;

import com.flocker.core.FResource;
import com.flocker.core.FLock;
import com.flocker.core.FLockerEngine;

import io.vertx.core.Future;
import io.vertx.mysqlclient.MySQLClient;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Tuple;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;

/**
 * {@link FLockerEngine} implementation backed by MySQL through the asynchronous
 * Vert.x MySQL client.
 *
 * <p>The engine relies on three tables:
 * <ul>
 *   <li>{@code lock(lock_id BIGINT PK, created_at TIMESTAMP)}</li>
 *   <li>{@code resource(resource_id BIGINT PK, lock_id BIGINT NULL FK -> lock)}</li>
 *   <li>{@code parenthood(parent_resource_id BIGINT, child_resource_id BIGINT)} &ndash;
 *       the direct parent/child edges of the resource hierarchy; descendants are
 *       resolved recursively at query time.</li>
 * </ul>
 *
 * <p>Locking a resource sets {@code lock_id} on the resource and <em>all</em> of its
 * descendants (resolved recursively). The {@code lock} row must already exist (see
 * {@link #createLock()}); if the resource or any descendant is already locked, the
 * whole operation fails with a {@link LockConflictException} and no row is modified.
 *
 * <p>Every operation comes in two forms. The {@link FLockerEngine} methods each run in a transaction of their own,
 * from the pool. The overloads taking a {@link SqlConnection} run in the caller's transaction instead, so that
 * locking commits or rolls back together with the caller's own writes: they never begin, commit or roll back, and
 * leave the transaction to the caller. {@code lockResource} checks the whole subtree before writing anything: its
 * {@link LockConflictException}, and its {@link NoSuchElementException} for a missing resource, leave the
 * transaction as it was, so the caller may carry on. Any other failure may follow writes: roll the transaction back.
 *
 * <p><b>The resource hierarchy must not change while it's being locked.</b> A subtree's descendants are read from
 * {@code parenthood} without locking it: an edge committed by another transaction after the caller's snapshot was
 * taken, e.g. under {@code REPEATABLE READ}, isn't seen, and the resource it adds is left unlocked. Change the
 * hierarchy only while nothing locks the subtrees concerned. The connection must be in a
 * transaction begun through Vert.x ({@link SqlConnection#begin()}, or {@link Pool#withTransaction}): otherwise
 * the overload fails with an {@link IllegalStateException}, as {@code FOR UPDATE} locks would be released at once.
 */
public class MySqlFLockerEngine implements FLockerEngine<Long, Long> {

    private static final String COL_RESOURCE_ID = "resource_id";
    private static final String COL_LOCK_ID = "lock_id";
    private static final String COL_PARENT_RESOURCE_ID = "parent_resource_id";
    private static final String COL_CHILD_RESOURCE_ID = "child_resource_id";

    private static final String CREATE_LOCK =
            "INSERT INTO `lock` () VALUES ()";
    private static final String DELETE_LOCK =
            "DELETE FROM `lock` WHERE lock_id = ?";
    private static final String SELECT_RESOURCES_FOR_UPDATE =
            "SELECT resource_id, lock_id FROM resource WHERE resource_id IN (%s) FOR UPDATE";
    private static final String LOCK_RESOURCES =
            "UPDATE resource SET lock_id = ? WHERE resource_id IN (%s)";
    private static final String UNLOCK_RESOURCES =
            "UPDATE resource SET lock_id = NULL"
                    + " WHERE lock_id = ? AND resource_id IN (%s)";
    private static final String SELECT_RESOURCE_IDS_BY_LOCK =
            "SELECT resource_id FROM resource WHERE lock_id = ? FOR UPDATE";
    private static final String SELECT_RESOURCE =
            "SELECT resource_id, lock_id FROM resource WHERE resource_id = ?";
    private static final String SELECT_PARENT_IDS =
            "SELECT parent_resource_id FROM parenthood WHERE child_resource_id = ?";
    /** Recursively resolves every descendant of a resource from the parent/child edges. */
    private static final String SELECT_DESCENDANT_IDS =
            "WITH RECURSIVE descendants AS ("
                    + " SELECT child_resource_id FROM parenthood WHERE parent_resource_id = ?"
                    + " UNION"
                    + " SELECT p.child_resource_id FROM parenthood p"
                    + " JOIN descendants d ON p.parent_resource_id = d.child_resource_id"
                    + ") SELECT child_resource_id FROM descendants";

    private final Pool pool;

    public MySqlFLockerEngine(Pool pool) {
        this.pool = pool;
    }

    @Override
    public CompletableFuture<FResource<Long>> getResource(Long resourceId) {
        return inTransaction(tx -> getResource(tx, resourceId));
    }

    @Override
    public CompletableFuture<List<FResource<Long>>> getResources(List<Long> resourceIds) {
        return inTransaction(tx -> getResources(tx, resourceIds));
    }

    @Override
    public CompletableFuture<List<FResource<Long>>> lockResource(Long resourceId, Long lockId) {
        return inTransaction(tx -> lockResource(tx, resourceId, lockId));
    }

    @Override
    public CompletableFuture<List<FResource<Long>>> unlockResource(Long resourceId, Long lockId) {
        return inTransaction(tx -> unlockResource(tx, resourceId, lockId));
    }

    @Override
    public CompletableFuture<List<FResource<Long>>> unlockAll(Long lockId) {
        return inTransaction(tx -> unlockAll(tx, lockId));
    }

    @Override
    public CompletableFuture<Long> createLock() {
        return inTransaction(this::createLock);
    }

    @Override
    public CompletableFuture<Long> deleteLock(Long lockId) {
        return inTransaction(tx -> deleteLock(tx, lockId));
    }

    // ---- In the caller's transaction ----

    /** Reads a resource, with its direct parents and all its descendants, in {@code tx}. */
    public Future<FResource<Long>> getResource(SqlConnection tx, long resourceId) {
        return requireTransaction(tx).flatMap(ignored -> loadEntity(tx, resourceId));
    }

    /** Reads resources, in {@code tx}, in the order given. */
    public Future<List<FResource<Long>>> getResources(SqlConnection tx, List<Long> resourceIds) {
        return requireTransaction(tx).flatMap(ignored -> loadEntities(tx, resourceIds));
    }

    /**
     * Locks a resource and all its descendants with {@code lockId}, in {@code tx}. Fails with a
     * {@link LockConflictException} if any of them is already locked, or a {@link NoSuchElementException} if the
     * resource or a descendant doesn't exist; either way, before writing anything. Any other failure may follow
     * writes. The hierarchy must not change meanwhile: see the class documentation.
     *
     * @return the resource and its descendants, locked
     */
    public Future<List<FResource<Long>>> lockResource(SqlConnection tx, long resourceId, long lockId) {
        return requireTransaction(tx).flatMap(ignored -> descendantAndSelfIds(tx, resourceId)
                .flatMap(ids -> lockRowsForUpdate(tx, ids)
                        .flatMap(rows -> ensureLockable(rows, ids, resourceId))
                        .flatMap(ignored2 -> applyLock(tx, ids, lockId))
                        .flatMap(ignored2 -> loadEntities(tx, ids))));
    }

    /**
     * Unlocks a resource and those of its descendants that {@code lockId} holds, in {@code tx}; others are left as
     * they are.
     *
     * @return the resource and its descendants
     */
    public Future<List<FResource<Long>>> unlockResource(SqlConnection tx, long resourceId, long lockId) {
        return requireTransaction(tx).flatMap(ignored -> descendantAndSelfIds(tx, resourceId)
                .flatMap(ids -> clearLock(tx, ids, lockId)
                        .flatMap(ignored2 -> loadEntities(tx, ids))));
    }

    /**
     * Unlocks every resource {@code lockId} holds, in {@code tx}.
     *
     * @return the resources it held, now unlocked
     */
    public Future<List<FResource<Long>>> unlockAll(SqlConnection tx, long lockId) {
        return requireTransaction(tx).flatMap(ignored -> lockedResourceIds(tx, lockId).flatMap(ids -> {
            if (ids.isEmpty()) {
                return Future.succeededFuture(List.of());
            }
            return clearLock(tx, ids, lockId).flatMap(ignored2 -> loadEntities(tx, ids));
        }));
    }

    /**
     * Creates a lock, in {@code tx}: it exists for others once {@code tx} commits.
     *
     * @return its id
     */
    public Future<Long> createLock(SqlConnection tx) {
        return requireTransaction(tx).flatMap(ignored -> tx.preparedQuery(CREATE_LOCK)
                .execute()
                .map(rows -> rows.property(MySQLClient.LAST_INSERTED_ID)));
    }

    /**
     * Deletes a lock, in {@code tx}. It must hold no resources: unlock them first, e.g. with
     * {@link #unlockAll(SqlConnection, long)} in the same transaction, or the foreign key from {@code resource} fails
     * it.
     *
     * @return {@code lockId}
     */
    public Future<Long> deleteLock(SqlConnection tx, long lockId) {
        return requireTransaction(tx).flatMap(ignored -> tx.preparedQuery(DELETE_LOCK)
                .execute(Tuple.of(lockId))
                .map(ignored2 -> lockId));
    }

    private <T> CompletableFuture<T> inTransaction(Function<SqlConnection, Future<T>> work) {
        return pool.withTransaction(work).toCompletionStage().toCompletableFuture();
    }

    /**
     * Fails unless {@code tx} is in a transaction begun through Vert.x: without one, each statement commits on its
     * own, and {@code FOR UPDATE} locks don't protect anything.
     */
    private static Future<Void> requireTransaction(SqlConnection tx) {
        if (tx.transaction() == null) {
            return Future.failedFuture(new IllegalStateException(
                    "The connection isn't in a transaction: begin one with SqlConnection.begin() or "
                            + "Pool.withTransaction"));
        }
        return Future.succeededFuture();
    }

    /**
     * Returns the root resource id followed by <em>all</em> of its descendant ids.
     *
     * <p>Descendants are resolved recursively (children, their children, and so on)
     * by the {@link #SELECT_DESCENDANT_IDS} CTE over the {@code parenthood} edges.
     */
    private Future<List<Long>> descendantAndSelfIds(SqlConnection conn, long rootId) {
        return conn.preparedQuery(SELECT_DESCENDANT_IDS)
                .execute(Tuple.of(rootId))
                .map(rows -> {
                    List<Long> ids = new ArrayList<>();
                    ids.add(rootId);
                    for (Row row : rows) {
                        ids.add(row.getLong(COL_CHILD_RESOURCE_ID));
                    }
                    return ids;
                });
    }

    /**
     * Locks the given resource rows {@code FOR UPDATE} and returns their
     * {@code (resource_id, lock_id)} rows for lock-state inspection.
     */
    private Future<List<Row>> lockRowsForUpdate(SqlConnection conn, List<Long> ids) {
        return conn.preparedQuery(String.format(SELECT_RESOURCES_FOR_UPDATE, placeholders(ids.size())))
                .execute(idTuple(ids))
                .map(rows -> {
                    List<Row> list = new ArrayList<>();
                    for (Row row : rows) {
                        list.add(row);
                    }
                    return list;
                });
    }

    /**
     * Succeeds only if the whole subtree is lockable, checked before anything is written: fails with a
     * {@link NoSuchElementException} if the root resource, or a descendant an edge names, has no row, or with a
     * {@link LockConflictException} if any of them already holds a lock.
     */
    private Future<Void> ensureLockable(List<Row> rows, List<Long> ids, long rootId) {
        Set<Long> found = new HashSet<>();
        for (Row row : rows) {
            found.add(row.getLong(COL_RESOURCE_ID));
        }
        if (!found.contains(rootId)) {
            return Future.failedFuture(new NoSuchElementException("Resource not found: " + rootId));
        }
        for (Long id : ids) {
            if (!found.contains(id)) {
                return Future.failedFuture(new NoSuchElementException(
                        "Resource not found: " + id + ", a descendant of " + rootId));
            }
        }
        for (Row row : rows) {
            Long heldBy = row.getLong(COL_LOCK_ID);
            if (heldBy != null) {
                return Future.failedFuture(new LockConflictException(row.getLong(COL_RESOURCE_ID), heldBy));
            }
        }
        return Future.succeededFuture();
    }

    /** Sets {@code lock_id} on every given resource. */
    private Future<Void> applyLock(SqlConnection conn, List<Long> ids, long lockId) {
        Tuple params = Tuple.of(lockId);
        for (Long id : ids) {
            params.addValue(id);
        }
        return conn.preparedQuery(String.format(LOCK_RESOURCES, placeholders(ids.size())))
                .execute(params)
                .mapEmpty();
    }

    /** Clears {@code lock_id} on every given resource currently held by {@code lockId}. */
    private Future<Void> clearLock(SqlConnection conn, List<Long> ids, long lockId) {
        Tuple params = Tuple.of(lockId);
        for (Long id : ids) {
            params.addValue(id);
        }
        return conn.preparedQuery(String.format(UNLOCK_RESOURCES, placeholders(ids.size())))
                .execute(params)
                .mapEmpty();
    }

    /** Locks {@code FOR UPDATE} and returns the ids of every resource currently held by {@code lockId}. */
    private Future<List<Long>> lockedResourceIds(SqlConnection conn, long lockId) {
        return conn.preparedQuery(SELECT_RESOURCE_IDS_BY_LOCK)
                .execute(Tuple.of(lockId))
                .map(rows -> toLongList(rows, COL_RESOURCE_ID));
    }

    private Future<List<FResource<Long>>> loadEntities(SqlConnection conn, List<Long> entityIds) {
        List<Future<FResource<Long>>> futures = new ArrayList<>();
        for (Long id : entityIds) {
            futures.add(loadEntity(conn, id));
        }
        if (futures.isEmpty()) {
            return Future.succeededFuture(new ArrayList<>());
        }
        List<Future<?>> raw = new ArrayList<>(futures);
        return Future.all(raw).map(composite -> {
            List<FResource<Long>> result = new ArrayList<>();
            for (int i = 0; i < futures.size(); i++) {
                result.add(composite.resultAt(i));
            }
            return result;
        });
    }

    private Future<FResource<Long>> loadEntity(SqlConnection conn, long entityId) {
        return conn.preparedQuery(SELECT_RESOURCE)
                .execute(Tuple.of(entityId))
                .flatMap(rows -> {
                    Row row = firstRow(rows);
                    if (row == null) {
                        return Future.failedFuture(
                                new NoSuchElementException("Entity not found: " + entityId));
                    }
                    Long lockerId = row.getLong(COL_LOCK_ID);
                    FLock<Long> lock = (lockerId == null) ? null : new MySqlFLock(lockerId);

                    Future<List<Long>> parentsFuture = conn.preparedQuery(SELECT_PARENT_IDS)
                            .execute(Tuple.of(entityId))
                            .map(r -> toLongList(r, COL_PARENT_RESOURCE_ID));
                    Future<List<Long>> descendantsFuture = conn.preparedQuery(SELECT_DESCENDANT_IDS)
                            .execute(Tuple.of(entityId))
                            .map(r -> toLongList(r, COL_CHILD_RESOURCE_ID));

                    return Future.all(parentsFuture, descendantsFuture).map(composite -> {
                        List<Long> parents = composite.resultAt(0);
                        List<Long> descendants = composite.resultAt(1);
                        return new MySqlFResource(entityId, parents, descendants, lock);
                    });
                });
    }

    @Nullable
    private static Row firstRow(RowSet<Row> rows) {
        for (Row row : rows) {
            return row;
        }
        return null;
    }

    private static List<Long> toLongList(RowSet<Row> rows, String column) {
        List<Long> result = new ArrayList<>();
        for (Row row : rows) {
            result.add(row.getLong(column));
        }
        return result;
    }

    private static Tuple idTuple(List<Long> ids) {
        Tuple tuple = Tuple.tuple();
        for (Long id : ids) {
            tuple.addValue(id);
        }
        return tuple;
    }

    private static String placeholders(int count) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < count; i++) {
            if (i > 0) {
                sb.append(", ");
            }
            sb.append('?');
        }
        return sb.toString();
    }
}
