package com.flocker.mysql;

import com.flocker.core.FLock;
import com.flocker.core.FLockerEngine;
import com.flocker.core.FResource;
import com.flower.mysql.transactions.GuardedTransactions;
import com.flower.mysql.transactions.TransactionObserver;
import io.vertx.core.Future;
import io.vertx.mysqlclient.MySQLClient;
import io.vertx.mysqlclient.MySQLException;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Tuple;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import javax.annotation.Nullable;

/**
 * {@link FLockerEngine} implementation backed by MySQL or MariaDB, including Galera, through the asynchronous Vert.x
 * MySQL client. Its tables are named by {@link FLockerTables}; {@link FLockerTables#createStatements()} creates them:
 * <ul>
 *   <li>{@code lock(lock_id, created_at)}</li>
 *   <li>{@code resource(resource_id, lock_id, hierarchy_version)}</li>
 *   <li>{@code parenthood(parent_resource_id, child_resource_id)}: the direct edges of the resource hierarchy.</li>
 * </ul>
 *
 * <h2>The hierarchy</h2>
 *
 * <p>Resources form a DAG: a resource may have several parents. Edges are set only when a resource is created, by
 * {@link #createResource(SqlConnection, long, List)}, to parents that already exist, and removed only when it's
 * deleted, by {@link #deleteResource(SqlConnection, long, long, long)} and the like, which only delete leaves. So
 * there are no cycles, and a parent is never deleted from under its children.
 *
 * <p><b>Every descendant of a locked resource holds the same lock.</b> Each operation keeps this so:
 * <ul>
 *   <li>{@code lockResource} locks a resource with all its descendants, and only if none of them is locked.</li>
 *   <li>A new resource takes its parents' lock: the one lock among them, or none if all are unlocked. Parents held by
 *       different locks are refused with a {@link HierarchyConflictException}.</li>
 *   <li>{@code unlockResource} unlocks a resource with its descendants, and refuses with a
 *       {@link HierarchyConflictException} if any of them still has a locked parent outside what it unlocks: unlock
 *       from the topmost locked resource, or use {@code unlockAll}.</li>
 * </ul>
 * A resource can still be locked on its own, while its ancestors are unlocked. {@link #tryLockLeaf} locks one resource
 * without looking for descendants: only for resources the caller knows have none. {@link #createLockedLeaf} creates a
 * root locked already.
 *
 * <h2>Ownership and fencing</h2>
 *
 * <p>Each resource has an {@linkplain MySqlFResource#ownershipGeneration() ownership generation}, incremented
 * whenever it's locked or unlocked. A lock id and generation, as returned by {@code lockResource}, identify one
 * period of ownership: once the resource is unlocked, even if the same lock takes it again, they no longer match.
 * {@link #fence(SqlConnection, long, long, long)} checks them in the owner's transaction, and writes the resource's
 * row, so that the owner's transaction commits only if its ownership still holds at commit, on Galera too;
 * {@link #deleteResource(SqlConnection, long, long, long)} checks them before deleting, and {@link #deleteStandalone}
 * as it deletes. A resource created under a
 * locked parent starts at generation 0, and one created by {@link #createLockedLeaf} at 1, as if created unlocked and
 * then locked. Don't reuse a deleted resource's id while a token for it may still be in
 * use: its generation would start again from 0.
 *
 * <p>A token, and anything a fenced transaction did, is only real once its transaction commits:
 * <ul>
 *   <li>Don't publish a token before the acquisition that returned it commits.</li>
 *   <li>Discard the tokens of an acquisition that rolled back: a later acquisition may return the same generation.
 *   </li>
 *   <li>Don't act on a fenced transaction's writes before it commits: on Galera, it may still fail at commit.</li>
 *   <li>If a commit's outcome is unknown, e.g. the connection was lost, find out what was committed before acting
 *       or retrying.</li>
 * </ul>
 *
 * <h2>Transactions</h2>
 *
 * <p>Every operation comes in two forms. The {@link FLockerEngine} methods each run in a transaction of their own,
 * from the pool, guarded by {@link GuardedTransactions} against a rollback the database doesn't report: on Galera, a
 * conflict reported to a prepared statement's close is lost, and the COMMIT would succeed with nothing committed.
 * Then they fail with {@link com.flower.mysql.transactions.HiddenRollbackException}, and nothing of them committed;
 * a COMMIT that wasn't acknowledged fails with {@link com.flower.mysql.transactions.CommitOutcomeUnknownException}.
 * The overloads taking a {@link SqlConnection} run in the caller's transaction instead, so that
 * locking commits or rolls back together with the caller's own writes: they never begin, commit or roll back, and
 * leave the transaction to the caller. The connection must be in a transaction begun through Vert.x
 * ({@link GuardedTransactions#run}, {@link SqlConnection#begin()}, or {@link Pool#withTransaction}): otherwise they
 * fail with an {@link IllegalStateException}, as row locks would be released at once. Use {@link
 * GuardedTransactions#run} on Galera.
 *
 * <p>Refusals happen before anything is written, and leave the transaction as it was, so the caller may carry on: a
 * {@link LockConflictException}, {@link HierarchyConflictException}, {@link NotLockedException} or
 * {@link OwnershipLostException}, a
 * {@link NoSuchElementException} for a missing resource or lock ({@link ResourceNotFoundException},
 * {@link LockNotFoundException}), or an {@link IllegalStateException} for an
 * existing one. Any other failure may follow writes: roll the transaction back.
 *
 * <h2>Concurrency</h2>
 *
 * <p>Every read is a locking read, so it sees the latest committed rows even in a transaction whose snapshot is
 * older, and they stay as read until the transaction ends: {@code FOR UPDATE} for rows an operation may write,
 * {@code LOCK IN SHARE MODE} otherwise, including {@code getResource}. A subtree is read top-down, locking each
 * level's resource rows before reading their child edges; adding or removing a child locks its parents' rows
 * {@code FOR UPDATE}. So a hierarchy change and a subtree operation on one server take turns: whichever runs second
 * sees the other's commit.
 *
 * <p>Row locks don't reach other Galera members, so there conflicts come from writes instead: every operation
 * writes the rows its decision rests on. Locking and unlocking write each resource they change; adding or removing a
 * child also increments its parents' {@code hierarchy_version}; a fence increments the resource's
 * {@code fence_count}. Two such operations on the same rows from different
 * members can't both commit: certification rolls one back.
 *
 * <p>A deadlock, or on Galera a certification conflict, fails the transaction with MySQL error 1213
 * ({@code ER_LOCK_DEADLOCK}) and rolls it back. The pool methods don't retry: the caller retries, in a new
 * transaction.
 */
public class MySqlFLockerEngine implements FLockerEngine<Long, Long> {

    /** MySQL error code of a deadlock, or on Galera a certification conflict. */
    public static final int ER_LOCK_DEADLOCK = 1213;
    /** {@code ER_DUP_ENTRY}: a duplicate key. */
    static final int ER_DUP_ENTRY = 1062;
    /** {@code ER_NO_REFERENCED_ROW_2}: a foreign key's row is missing. */
    static final int ER_NO_REFERENCED_ROW = 1452;

    private static final String FOR_UPDATE = "FOR UPDATE";
    private static final String SHARED = "LOCK IN SHARE MODE";

    /*
     * The operation labels of the pool methods' transactions, as reported to a TransactionObserver: one per method.
     * The methods taking the caller's connection report nothing: the caller's transaction does.
     */
    public static final String OP_GET_RESOURCE = "flocker.getResource";
    public static final String OP_GET_RESOURCES = "flocker.getResources";
    public static final String OP_LOCK_RESOURCE = "flocker.lockResource";
    public static final String OP_UNLOCK_RESOURCE = "flocker.unlockResource";
    public static final String OP_UNLOCK_ALL = "flocker.unlockAll";
    public static final String OP_CREATE_LOCK = "flocker.createLock";
    public static final String OP_DELETE_LOCK = "flocker.deleteLock";
    public static final String OP_CREATE_RESOURCE = "flocker.createResource";
    public static final String OP_DELETE_RESOURCE = "flocker.deleteResource";
    public static final String OP_DELETE_UNLOCKED_RESOURCE = "flocker.deleteUnlockedResource";

    private final Pool pool;
    private final TransactionObserver observer;

    private final String createLock;
    private final String deleteLock;
    private final String selectLock;
    /** %1$s: placeholders; %2$s: lock mode. */
    private final String selectResources;
    /** %s: placeholders. */
    private final String selectChildEdges;
    /** %s: placeholders. */
    private final String selectParentEdges;
    private final String setLock;
    private final String setLeafLock;
    private final String clearLock;
    private final String fence;
    private final String selectHeld;
    private final String insertResource;
    private final String insertLockedResource;
    private final String insertEdge;
    private final String bumpHierarchy;
    private final String deleteParentEdges;
    private final String deleteResource;
    private final String deleteStandalone;

    public MySqlFLockerEngine(Pool pool) {
        this(pool, FLockerTables.DEFAULT);
    }

    public MySqlFLockerEngine(Pool pool, FLockerTables tables) {
        this(pool, tables, TransactionObserver.NONE);
    }

    /**
     * An engine reporting each of its pool methods' transactions to {@code observer}, labelled with the method's
     * {@code OP_} constant.
     */
    public MySqlFLockerEngine(Pool pool, FLockerTables tables, TransactionObserver observer) {
        this.pool = Objects.requireNonNull(pool, "pool");
        this.observer = Objects.requireNonNull(observer, "observer");
        createLock = tables.render("INSERT INTO {lock} () VALUES ()");
        deleteLock = tables.render("DELETE FROM {lock} WHERE lock_id = ?");
        selectLock = tables.render("SELECT lock_id FROM {lock} WHERE lock_id = ? " + SHARED);
        selectResources = tables.render("SELECT resource_id, lock_id, ownership_generation FROM {resource}"
                + " WHERE resource_id IN (%1$s) ORDER BY resource_id %2$s");
        selectChildEdges = tables.render("SELECT parent_resource_id, child_resource_id FROM {parenthood}"
                + " WHERE parent_resource_id IN (%s) ORDER BY parent_resource_id, child_resource_id " + SHARED);
        selectParentEdges = tables.render("SELECT parent_resource_id, child_resource_id FROM {parenthood}"
                + " WHERE child_resource_id IN (%s) ORDER BY child_resource_id, parent_resource_id " + SHARED);
        setLock = tables.render("UPDATE {resource} SET lock_id = ?, ownership_generation = ownership_generation + 1"
                + " WHERE resource_id IN (%s)");
        // LAST_INSERT_ID(expr) returns expr, and reports it in the statement's reply: the new generation, unread
        setLeafLock = tables.render("UPDATE {resource} SET lock_id = ?,"
                + " ownership_generation = LAST_INSERT_ID(ownership_generation + 1)"
                + " WHERE resource_id = ? AND lock_id IS NULL");
        clearLock = tables.render("UPDATE {resource} SET lock_id = NULL,"
                + " ownership_generation = ownership_generation + 1 WHERE lock_id = ? AND resource_id IN (%s)");
        fence = tables.render("UPDATE {resource} SET fence_count = fence_count + 1"
                + " WHERE resource_id = ? AND lock_id = ? AND ownership_generation = ?");
        selectHeld = tables.render(
                "SELECT resource_id FROM {resource} WHERE lock_id = ? ORDER BY resource_id " + FOR_UPDATE);
        insertResource = tables.render("INSERT INTO {resource} (resource_id, lock_id) VALUES (?, ?)");
        insertLockedResource = tables.render(
                "INSERT INTO {resource} (resource_id, lock_id, ownership_generation) VALUES (?, ?, 1)");
        insertEdge = tables.render("INSERT INTO {parenthood} (parent_resource_id, child_resource_id) VALUES (?, ?)");
        bumpHierarchy = tables.render(
                "UPDATE {resource} SET hierarchy_version = hierarchy_version + 1 WHERE resource_id IN (%s)");
        deleteParentEdges = tables.render("DELETE FROM {parenthood} WHERE child_resource_id = ?");
        deleteResource = tables.render("DELETE FROM {resource} WHERE resource_id = ?");
        deleteStandalone = tables.render(
                "DELETE FROM {resource} WHERE resource_id = ? AND lock_id = ? AND ownership_generation = ?");
    }

    // ---- Each in a transaction of its own ----

    @Override
    public CompletableFuture<FResource<Long>> getResource(Long resourceId) {
        return inTransaction(OP_GET_RESOURCE, tx -> getResource(tx, resourceId).map(resource -> resource));
    }

    @Override
    public CompletableFuture<List<FResource<Long>>> getResources(List<Long> resourceIds) {
        return inTransaction(OP_GET_RESOURCES, tx -> getResources(tx, resourceIds).map(MySqlFLockerEngine::widen));
    }

    @Override
    public CompletableFuture<List<FResource<Long>>> lockResource(Long resourceId, Long lockId) {
        return inTransaction(
                OP_LOCK_RESOURCE, tx -> lockResource(tx, resourceId, lockId).map(MySqlFLockerEngine::widen));
    }

    @Override
    public CompletableFuture<List<FResource<Long>>> unlockResource(Long resourceId, Long lockId) {
        return inTransaction(
                OP_UNLOCK_RESOURCE, tx -> unlockResource(tx, resourceId, lockId).map(MySqlFLockerEngine::widen));
    }

    @Override
    public CompletableFuture<List<FResource<Long>>> unlockAll(Long lockId) {
        return inTransaction(OP_UNLOCK_ALL, tx -> unlockAll(tx, lockId).map(MySqlFLockerEngine::widen));
    }

    @Override
    public CompletableFuture<Long> createLock() {
        return inTransaction(OP_CREATE_LOCK, this::createLock);
    }

    @Override
    public CompletableFuture<Long> deleteLock(Long lockId) {
        return inTransaction(OP_DELETE_LOCK, tx -> deleteLock(tx, lockId));
    }

    /** {@link #createResource(SqlConnection, long, List)}, in a transaction of its own. */
    public CompletableFuture<MySqlFResource> createResource(long resourceId, List<Long> parentIds) {
        return inTransaction(OP_CREATE_RESOURCE, tx -> createResource(tx, resourceId, parentIds));
    }

    /** {@link #deleteResource(SqlConnection, long, long, long)}, in a transaction of its own. */
    public CompletableFuture<Void> deleteResource(long resourceId, long lockId, long ownershipGeneration) {
        return inTransaction(OP_DELETE_RESOURCE, tx -> deleteResource(tx, resourceId, lockId, ownershipGeneration));
    }

    /** {@link #deleteResource(SqlConnection, long, long)}, in a transaction of its own. */
    public CompletableFuture<Void> deleteResource(long resourceId, long lockId) {
        return inTransaction(OP_DELETE_RESOURCE, tx -> deleteResource(tx, resourceId, lockId));
    }

    /** {@link #deleteUnlockedResource(SqlConnection, long)}, in a transaction of its own. */
    public CompletableFuture<Void> deleteUnlockedResource(long resourceId) {
        return inTransaction(OP_DELETE_UNLOCKED_RESOURCE, tx -> deleteUnlockedResource(tx, resourceId));
    }

    // ---- In the caller's transaction ----

    /**
     * Reads a resource, with its direct parents and all its descendants, in {@code tx}. Its rows stay share-locked
     * until {@code tx} ends.
     */
    public Future<MySqlFResource> getResource(SqlConnection tx, long resourceId) {
        return requireTransaction(tx)
                .flatMap(ignored -> load(tx, List.of(resourceId)))
                .map(resources -> resources.get(0));
    }

    /** Reads resources, in {@code tx}, in the order given. Their rows stay share-locked until {@code tx} ends. */
    public Future<List<MySqlFResource>> getResources(SqlConnection tx, List<Long> resourceIds) {
        return requireTransaction(tx).flatMap(ignored -> load(tx, resourceIds));
    }

    /**
     * Locks a resource and all its descendants with {@code lockId}, in {@code tx}. Fails, before writing anything,
     * with a {@link LockConflictException} if any of them is already locked, or a {@link NoSuchElementException} if
     * the resource or the lock doesn't exist.
     *
     * @return the resource and its descendants, locked
     */
    public Future<List<MySqlFResource>> lockResource(SqlConnection tx, long resourceId, long lockId) {
        return requireTransaction(tx)
                .flatMap(ignored -> requireLock(tx, lockId))
                .flatMap(ignored -> subtree(tx, List.of(resourceId), FOR_UPDATE))
                .flatMap(subtree -> {
                    for (long id : subtree.order) {
                        Long heldBy = subtree.lockOf.get(id);
                        if (heldBy != null) {
                            return Future.failedFuture(new LockConflictException(id, heldBy));
                        }
                    }
                    return execute(tx, setLock, subtree.order, lockId).flatMap(ignored -> load(tx, subtree.order));
                });
    }

    /**
     * Locks a resource that has no children with {@code lockId}, in {@code tx}, if it's unlocked: {@link
     * #lockResource(SqlConnection, long, long)} for a leaf, in one statement, a conditional {@code UPDATE}. Losing it
     * is an expected result, not a failure: empty, nothing written, and the caller may carry on.
     *
     * <p><b>The caller guarantees that the resource has no children</b>, e.g. as it never creates any: it isn't
     * checked. Locking a parent so would leave its descendants without its lock.
     *
     * <p>Of transactions competing for the resource on one server, one gets it: the {@code UPDATE} waits for a
     * competitor's to end, and then sees whether it committed. On Galera, competitors on different members may both
     * get it, and write the same row, so only one of them commits, as with {@code lockResource}.
     *
     * @return the resource's ownership generation, now that {@code lockId} holds it: with it, the token to fence
     *     with, once {@code tx} commits; or empty if a lock holds it, {@code lockId} included, or it doesn't exist.
     *     Which of these isn't told, as that takes another read. <b>Empty doesn't say that the lock exists</b>, which
     *     isn't checked then. If the resource is free and the lock doesn't exist, fails with a {@link
     *     LockNotFoundException}, with nothing written: the resource's foreign key refuses the lock, so foreign key
     *     checks must be on. The {@code UPDATE} also keeps the lock from being deleted until {@code tx} ends.
     */
    public Future<OptionalLong> tryLockLeaf(SqlConnection tx, long resourceId, long lockId) {
        return requireTransaction(tx)
                .flatMap(ignored -> tx.preparedQuery(setLeafLock).execute(Tuple.of(lockId, resourceId)))
                .recover(error -> Future.failedFuture(missingLock(error, lockId)))
                .flatMap(rows -> {
                    if (rows.rowCount() == 0) {
                        return Future.succeededFuture(OptionalLong.empty());
                    }
                    Long generation = rows.property(MySQLClient.LAST_INSERTED_ID);
                    // At least 1, having just been incremented. Without it there's no token: the caller rolls back
                    return generation != null && generation > 0
                            ? Future.succeededFuture(OptionalLong.of(generation))
                            : Future.failedFuture(new IllegalStateException("Resource " + resourceId
                                    + " was locked, but its ownership generation wasn't reported: " + generation));
                });
    }

    /**
     * Creates a resource without parents, locked with {@code lockId}, in {@code tx}, if its id is free: {@link
     * #createResource(SqlConnection, long, List)} and {@link #tryLockLeaf} in one {@code INSERT}. An id that's taken
     * is an expected result, not a failure: empty, nothing written, and the caller may carry on, though {@code tx}
     * then keeps a shared lock on the resource until it ends.
     *
     * <p>Of transactions competing to create the resource on one server, one does: the {@code INSERT} waits for a
     * competitor's to end, and finds the id taken if it committed. Nothing is read first, so new ids landing in the
     * same gap don't deadlock. If a competitor rolls back while several wait, all but one of them may fail with a
     * deadlock, error 1213. On Galera, competitors on different members may both create it, and insert the same key, so
     * only one of them commits.
     *
     * <p><b>It says nothing about the past:</b> an id is also free once its resource was deleted, and a token of
     * that one may still be in use, with the same generation. The caller must know, in {@code tx}, that the id was
     * never used, or roll back.
     *
     * @return the resource's ownership generation, 1; or empty if the resource exists, whoever holds it, and whether
     *     {@code lockId} exists or not. If the id is free and the lock doesn't exist, fails with a {@link
     *     LockNotFoundException}, with nothing written, as {@link #tryLockLeaf} does.
     */
    public Future<OptionalLong> createLockedLeaf(SqlConnection tx, long resourceId, long lockId) {
        return requireTransaction(tx)
                .flatMap(ignored -> tx.preparedQuery(insertLockedResource).execute(Tuple.of(resourceId, lockId)))
                .map(rows -> OptionalLong.of(1))
                .recover(error -> isDuplicate(error)
                        ? Future.succeededFuture(OptionalLong.empty())
                        : Future.failedFuture(missingLock(error, lockId)));
    }

    /**
     * Unlocks a resource and those of its descendants that {@code lockId} holds, in {@code tx}. Fails, before
     * writing anything, with a {@link HierarchyConflictException} if one of them has a locked parent that it
     * wouldn't unlock, or a {@link NoSuchElementException} if the resource doesn't exist. Resources held by another
     * lock are left as they are.
     *
     * @return the resource and its descendants
     */
    public Future<List<MySqlFResource>> unlockResource(SqlConnection tx, long resourceId, long lockId) {
        return requireTransaction(tx)
                .flatMap(ignored -> subtree(tx, List.of(resourceId), FOR_UPDATE))
                .flatMap(subtree -> {
                    List<Long> held = new ArrayList<>();
                    for (long id : subtree.order) {
                        if (Objects.equals(subtree.lockOf.get(id), lockId)) {
                            held.add(id);
                        }
                    }
                    if (held.isEmpty()) {
                        return load(tx, subtree.order);
                    }
                    return requireNoLockedParentOutside(tx, held)
                            .flatMap(ignored -> execute(tx, clearLock, held, lockId))
                            .flatMap(ignored -> load(tx, subtree.order));
                });
    }

    /**
     * Unlocks every resource {@code lockId} holds, in {@code tx}.
     *
     * @return the resources it held, now unlocked
     */
    public Future<List<MySqlFResource>> unlockAll(SqlConnection tx, long lockId) {
        return requireTransaction(tx)
                .flatMap(ignored -> tx.preparedQuery(selectHeld).execute(Tuple.of(lockId)))
                .flatMap(rows -> {
                    List<Long> held = new ArrayList<>();
                    for (Row row : rows) {
                        held.add(row.getLong(0));
                    }
                    if (held.isEmpty()) {
                        return Future.succeededFuture(List.of());
                    }
                    return execute(tx, clearLock, held, lockId).flatMap(ignored -> load(tx, held));
                });
    }

    /**
     * Creates a lock, in {@code tx}: it exists for others once {@code tx} commits.
     *
     * @return its id
     */
    public Future<Long> createLock(SqlConnection tx) {
        return requireTransaction(tx).flatMap(ignored -> tx.preparedQuery(createLock)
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
        return requireTransaction(tx).flatMap(ignored -> tx.preparedQuery(deleteLock)
                .execute(Tuple.of(lockId))
                .map(ignored2 -> lockId));
    }

    /**
     * Creates a resource as a child of {@code parentIds}, in {@code tx}; with none, it's a root. It takes its
     * parents' lock: the one lock among them, or none if all are unlocked. Fails, before writing anything, with a
     * {@link HierarchyConflictException} if they're held by different locks, a {@link NoSuchElementException} if a
     * parent doesn't exist, or an {@link IllegalStateException} if the resource already does.
     *
     * @return the new resource
     */
    public Future<MySqlFResource> createResource(SqlConnection tx, long resourceId, List<Long> parentIds) {
        List<Long> parents = new ArrayList<>(new TreeSet<>(parentIds));
        if (parents.contains(resourceId)) {
            return Future.failedFuture(new IllegalArgumentException(
                    "Resource " + resourceId + " can't be its own parent"));
        }
        return requireTransaction(tx)
                .flatMap(ignored -> lockRows(tx, parents, FOR_UPDATE))
                .flatMap(parentLocks -> {
                    Set<Long> locks = new TreeSet<>();
                    for (long parent : parents) {
                        if (!parentLocks.containsKey(parent)) {
                            return Future.failedFuture(new ResourceNotFoundException("Parent not found: " + parent, parent));
                        }
                        Long lock = parentLocks.get(parent);
                        if (lock != null) {
                            locks.add(lock);
                        }
                    }
                    if (locks.size() > 1) {
                        return Future.failedFuture(new HierarchyConflictException("Resource " + resourceId
                                + " can't be created: its parents " + parents + " are held by different locks "
                                + locks));
                    }
                    @Nullable Long inherited = locks.isEmpty() ? null : locks.iterator().next();
                    // Inserted without reading the id first: a locking read of a missing id takes a gap lock, and
                    // concurrent creates of new ids, landing in the same gap, deadlock on their inserts. The primary
                    // key refuses an existing id instead; the failed INSERT writes nothing.
                    return tx.preparedQuery(insertResource).execute(Tuple.of(resourceId, inherited))
                            .recover(error -> Future.failedFuture(isDuplicate(error)
                                    ? new IllegalStateException("Resource already exists: " + resourceId, error)
                                    : error))
                            .flatMap(ignored -> insertEdges(tx, parents, resourceId))
                            .flatMap(ignored -> bumpHierarchy(tx, parents))
                            .flatMap(ignored -> load(tx, List.of(resourceId)))
                            .map(created -> created.get(0));
                });
    }

    /**
     * Deletes a resource held by {@code lockId}, in the period of ownership {@code ownershipGeneration} identifies,
     * with its edges to its parents, in {@code tx}: what an owner deletes. Fails, before writing anything, with an
     * {@link OwnershipLostException} if the resource was unlocked since, even if the same lock took it again, or
     * taken by another lock, a {@link HierarchyConflictException} if it has children, or a
     * {@link NoSuchElementException} if it doesn't exist.
     */
    public Future<Void> deleteResource(SqlConnection tx, long resourceId, long lockId, long ownershipGeneration) {
        return delete(tx, resourceId, lockId, ownershipGeneration);
    }

    /**
     * Deletes a resource held by {@code lockId}, whatever its generation, with its edges to its parents, in
     * {@code tx}: e.g. a cleanup deleting what a lock holds. An owner deleting what it owns should use
     * {@link #deleteResource(SqlConnection, long, long, long)}, which also refuses a resource released and taken
     * again by the same lock since. Fails, before writing anything, with a {@link HierarchyConflictException} if it
     * has children, a {@link NotLockedException} if it's unlocked, a {@link LockConflictException} if another lock
     * holds it, or a {@link NoSuchElementException} if it doesn't exist. Use {@link #deleteUnlockedResource} for an
     * unlocked one.
     */
    public Future<Void> deleteResource(SqlConnection tx, long resourceId, long lockId) {
        return delete(tx, resourceId, lockId, null);
    }

    /**
     * Deletes an unlocked resource, with its edges to its parents, in {@code tx}. Fails, before writing anything,
     * with a {@link HierarchyConflictException} if it has children, a {@link LockConflictException} if it's locked,
     * or a {@link NoSuchElementException} if it doesn't exist.
     */
    public Future<Void> deleteUnlockedResource(SqlConnection tx, long resourceId) {
        return delete(tx, resourceId, null, null);
    }

    /**
     * {@link #deleteResource(SqlConnection, long, long, long)}, in one statement instead of five, for a resource
     * without parents and children: a {@code DELETE} of the resource if {@code lockId} still holds it, in the period
     * of ownership {@code ownershipGeneration} identifies. Fails, with nothing written, with an {@link
     * OwnershipLostException} if it doesn't: the resource was unlocked since, or taken by another lock, or doesn't
     * exist. Which of these isn't told, as that takes another read.
     *
     * <p><b>The caller guarantees that the resource has no parents and no children</b>, e.g. as it never creates any.
     * It isn't checked first, but the foreign keys of the edges refuse the {@code DELETE} of a resource that has one:
     * it then fails with the database's error 1451, a {@link MySQLException}, as it is. So foreign key checks must be
     * on.
     *
     * <p>Like a fence, the deletion holds at commit: on Galera, if another member releases the resource while
     * {@code tx} is open, whichever of the two commits second fails, with error 1213.
     */
    public Future<Void> deleteStandalone(
            SqlConnection tx, long resourceId, long lockId, long ownershipGeneration) {
        return requireTransaction(tx)
                .flatMap(ignored -> tx.preparedQuery(deleteStandalone)
                        .execute(Tuple.of(resourceId, lockId, ownershipGeneration)))
                .flatMap(rows -> rows.rowCount() == 1
                        ? Future.succeededFuture()
                        : Future.failedFuture(new OwnershipLostException(resourceId, lockId, ownershipGeneration)));
    }

    /**
     * Fences the owner's transaction {@code tx}: checks that {@code lockId} still holds the resource, in the period
     * of ownership {@code ownershipGeneration} identifies, as returned by {@code lockResource}, and increments the
     * resource's {@code fence_count}. Fails, before writing anything, with an {@link OwnershipLostException} if it
     * doesn't: the resource was unlocked since, or taken by another lock, or deleted.
     *
     * <p>The guarantee holds at commit: {@code tx} commits only if the ownership still holds. On one server, the
     * fenced row stays locked until {@code tx} ends, so a release waits for it. On Galera, another member can release
     * the resource while {@code tx} is open, as row locks don't reach it, but the release writes the same row, so
     * whichever of the two commits second fails, with error 1213. So don't act on {@code tx}'s writes before it
     * commits. A resource's descendants are fenced separately, with their own generations.
     */
    public Future<Void> fence(SqlConnection tx, long resourceId, long lockId, long ownershipGeneration) {
        return requireTransaction(tx)
                .flatMap(ignored -> tx.preparedQuery(fence).execute(Tuple.of(resourceId, lockId, ownershipGeneration)))
                .flatMap(rows -> rows.rowCount() == 1
                        ? Future.succeededFuture()
                        : Future.failedFuture(new OwnershipLostException(resourceId, lockId, ownershipGeneration)));
    }

    /** With a {@code generation}, {@code lockId} must hold the resource in that period of ownership. */
    private Future<Void> delete(
            SqlConnection tx, long resourceId, @Nullable Long lockId, @Nullable Long generation) {
        Map<Long, Long> generations = new HashMap<>();
        return requireTransaction(tx)
                // Parents first, then the resource: top-down, like every other operation
                .flatMap(ignored -> edges(tx, selectParentEdges, List.of(resourceId)))
                .flatMap(parentEdges -> {
                    List<Long> parents = new ArrayList<>(new TreeSet<>(parentsOf(parentEdges, resourceId)));
                    return lockRows(tx, parents, FOR_UPDATE)
                            .flatMap(ignored -> lockRows(tx, List.of(resourceId), FOR_UPDATE, generations))
                            .flatMap(rows -> {
                                if (!rows.containsKey(resourceId)) {
                                    return Future.failedFuture(
                                            new ResourceNotFoundException("Resource not found: " + resourceId, resourceId));
                                }
                                Long heldBy = rows.get(resourceId);
                                if (lockId != null && generation != null && (!lockId.equals(heldBy)
                                        || !generation.equals(generations.get(resourceId)))) {
                                    return Future.failedFuture(
                                            new OwnershipLostException(resourceId, lockId, generation));
                                }
                                if (lockId == null && heldBy != null) {
                                    return Future.failedFuture(new LockConflictException(resourceId, heldBy));
                                }
                                if (lockId != null && heldBy == null) {
                                    return Future.failedFuture(new NotLockedException(resourceId, lockId));
                                }
                                if (lockId != null && !lockId.equals(heldBy)) {
                                    return Future.failedFuture(new LockConflictException(resourceId, heldBy));
                                }
                                return edges(tx, selectChildEdges, List.of(resourceId));
                            })
                            .flatMap(childEdges -> {
                                if (!childEdges.isEmpty()) {
                                    return Future.failedFuture(new HierarchyConflictException("Resource "
                                            + resourceId + " can't be deleted: it has children"));
                                }
                                return tx.preparedQuery(deleteParentEdges).execute(Tuple.of(resourceId))
                                        .flatMap(ignored -> tx.preparedQuery(deleteResource)
                                                .execute(Tuple.of(resourceId)))
                                        .flatMap(ignored -> bumpHierarchy(tx, parents));
                            });
                });
    }

    // ---- Implementation ----

    private static List<FResource<Long>> widen(List<MySqlFResource> resources) {
        return new ArrayList<>(resources);
    }

    private <T> CompletableFuture<T> inTransaction(String operation, Function<SqlConnection, Future<T>> work) {
        return GuardedTransactions.run(pool, operation, observer, work).toCompletionStage().toCompletableFuture();
    }

    /**
     * Fails unless {@code tx} is in a transaction begun through Vert.x: without one, each statement commits on its
     * own, and row locks don't protect anything.
     */
    private static Future<Void> requireTransaction(SqlConnection tx) {
        if (tx.transaction() == null) {
            return Future.failedFuture(new IllegalStateException(
                    "The connection isn't in a transaction: begin one with GuardedTransactions.run, "
                            + "SqlConnection.begin() or Pool.withTransaction"));
        }
        return Future.succeededFuture();
    }

    /** Share-locks the lock's row, so it can't be deleted meanwhile, or fails if it doesn't exist. */
    private Future<Void> requireLock(SqlConnection tx, long lockId) {
        return tx.preparedQuery(selectLock).execute(Tuple.of(lockId)).flatMap(rows -> rows.size() == 0
                ? Future.failedFuture(new LockNotFoundException(lockId))
                : Future.succeededFuture());
    }

    /**
     * Fails with a {@link HierarchyConflictException} if a resource in {@code unlocking} has a locked parent outside
     * it: unlocking it would leave a locked resource with an unlocked descendant.
     */
    private Future<Void> requireNoLockedParentOutside(SqlConnection tx, List<Long> unlocking) {
        Set<Long> unlockingSet = new HashSet<>(unlocking);
        return edges(tx, selectParentEdges, unlocking).flatMap(edges -> {
            Set<Long> outside = new TreeSet<>();
            for (long[] edge : edges) {
                if (!unlockingSet.contains(edge[0])) {
                    outside.add(edge[0]);
                }
            }
            return lockRows(tx, outside, SHARED).flatMap(parentLocks -> {
                for (long[] edge : edges) {
                    Long parentLock = parentLocks.get(edge[0]);
                    if (outside.contains(edge[0]) && parentLock != null) {
                        return Future.failedFuture(new HierarchyConflictException("Resource " + edge[1]
                                + " can't be unlocked: its parent " + edge[0] + " is locked by " + parentLock
                                + ", and a locked resource's descendants must hold its lock"));
                    }
                }
                return Future.succeededFuture();
            });
        });
    }

    /**
     * Reads {@code roots} and all their descendants, top-down: each level's resource rows are locked in {@code mode}
     * before their child edges are read, so the latest committed hierarchy is seen, and it can't change until the
     * transaction ends. Fails with a {@link NoSuchElementException} if a resource doesn't exist.
     */
    private Future<Subtree> subtree(SqlConnection tx, List<Long> roots, String mode) {
        Subtree subtree = new Subtree();
        List<Long> level = new ArrayList<>();
        for (long root : roots) {
            if (subtree.visited.add(root)) {
                subtree.order.add(root);
                level.add(root);
            }
        }
        return nextLevel(tx, level, mode, subtree);
    }

    private Future<Subtree> nextLevel(SqlConnection tx, List<Long> level, String mode, Subtree subtree) {
        if (level.isEmpty()) {
            return Future.succeededFuture(subtree);
        }
        List<Long> sorted = new ArrayList<>(new TreeSet<>(level));
        return lockRows(tx, sorted, mode, subtree.generationOf).flatMap(locks -> {
            for (long id : sorted) {
                if (!locks.containsKey(id)) {
                    return Future.failedFuture(new ResourceNotFoundException("Resource not found: " + id, id));
                }
            }
            subtree.lockOf.putAll(locks);
            return edges(tx, selectChildEdges, sorted).flatMap(edges -> {
                List<Long> next = new ArrayList<>();
                for (long[] edge : edges) {
                    subtree.children.computeIfAbsent(edge[0], k -> new ArrayList<>()).add(edge[1]);
                    if (subtree.visited.add(edge[1])) {
                        next.add(edge[1]);
                    }
                }
                Set<Long> nextSorted = new TreeSet<>(next);
                subtree.order.addAll(nextSorted);
                return nextLevel(tx, new ArrayList<>(nextSorted), mode, subtree);
            });
        });
    }

    /**
     * Reads resources, with their parents and descendants, by locking reads, so that resources written by the same
     * transaction, or committed after its snapshot, are read as they are now.
     */
    private Future<List<MySqlFResource>> load(SqlConnection tx, List<Long> ids) {
        if (ids.isEmpty()) {
            return Future.succeededFuture(new ArrayList<>());
        }
        List<Long> distinct = new ArrayList<>(new LinkedHashSet<>(ids));
        return subtree(tx, distinct, SHARED).flatMap(subtree -> edges(tx, selectParentEdges, distinct)
                .map(parentEdges -> {
                    List<MySqlFResource> resources = new ArrayList<>();
                    for (long id : ids) {
                        Long lock = subtree.lockOf.get(id);
                        resources.add(new MySqlFResource(id, parentsOf(parentEdges, id),
                                subtree.descendantsOf(id), lock == null ? null : new MySqlFLock(lock),
                                subtree.generationOf.getOrDefault(id, 0L)));
                    }
                    return resources;
                }));
    }

    /** The resource's INSERT found its id taken: {@link MySQLException} 1062. */
    private static boolean isDuplicate(Throwable error) {
        return error instanceof MySQLException && ((MySQLException) error).getErrorCode() == ER_DUP_ENTRY;
    }

    /**
     * What a write of {@code lockId} into a resource failed with: a {@link LockNotFoundException} if its foreign key
     * refused it, {@link MySQLException} 1452. The table has no other foreign key, so it's the lock that's missing.
     */
    private static Throwable missingLock(Throwable error, long lockId) {
        return error instanceof MySQLException && ((MySQLException) error).getErrorCode() == ER_NO_REFERENCED_ROW
                ? new LockNotFoundException(lockId, error)
                : error;
    }

    /**
     * Locks the rows of {@code ids} in {@code mode}, in ascending order.
     *
     * @return the lock holding each resource that exists, or null if it's unlocked
     */
    private Future<Map<Long, Long>> lockRows(SqlConnection tx, Collection<Long> ids, String mode) {
        return lockRows(tx, ids, mode, new HashMap<>());
    }

    /** Also puts each resource's ownership generation into {@code generations}. */
    private Future<Map<Long, Long>> lockRows(
            SqlConnection tx, Collection<Long> ids, String mode, Map<Long, Long> generations) {
        if (ids.isEmpty()) {
            return Future.succeededFuture(new HashMap<>());
        }
        return tx.preparedQuery(String.format(selectResources, placeholders(ids.size()), mode))
                .execute(Tuple.from(new ArrayList<Object>(ids)))
                .map(rows -> {
                    Map<Long, Long> locks = new HashMap<>();
                    for (Row row : rows) {
                        locks.put(row.getLong(0), row.getLong(1));
                        generations.put(row.getLong(0), row.getLong(2));
                    }
                    return locks;
                });
    }

    /** Share-locks and reads edges, as {@code (parent, child)} pairs. */
    private Future<List<long[]>> edges(SqlConnection tx, String template, List<Long> ids) {
        return tx.preparedQuery(String.format(template, placeholders(ids.size())))
                .execute(Tuple.from(new ArrayList<Object>(ids)))
                .map(rows -> {
                    List<long[]> edges = new ArrayList<>();
                    for (Row row : rows) {
                        edges.add(new long[] {row.getLong(0), row.getLong(1)});
                    }
                    return edges;
                });
    }

    private Future<Void> insertEdges(SqlConnection tx, List<Long> parents, long child) {
        if (parents.isEmpty()) {
            return Future.succeededFuture();
        }
        List<Tuple> batch = new ArrayList<>();
        for (long parent : parents) {
            batch.add(Tuple.of(parent, child));
        }
        return tx.preparedQuery(insertEdge).executeBatch(batch).mapEmpty();
    }

    private Future<Void> bumpHierarchy(SqlConnection tx, List<Long> ids) {
        if (ids.isEmpty()) {
            return Future.succeededFuture();
        }
        return tx.preparedQuery(String.format(bumpHierarchy, placeholders(ids.size())))
                .execute(Tuple.from(new ArrayList<Object>(ids)))
                .mapEmpty();
    }

    /** Runs {@code template} with {@code first} followed by {@code ids} as its parameters. */
    private static Future<Void> execute(SqlConnection tx, String template, List<Long> ids, long first) {
        Tuple params = Tuple.of(first);
        for (Long id : ids) {
            params.addValue(id);
        }
        return tx.preparedQuery(String.format(template, placeholders(ids.size()))).execute(params).mapEmpty();
    }

    private static List<Long> parentsOf(List<long[]> parentEdges, long child) {
        List<Long> parents = new ArrayList<>();
        for (long[] edge : parentEdges) {
            if (edge[1] == child) {
                parents.add(edge[0]);
            }
        }
        return parents;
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

    /** Resources read top-down by {@link #subtree}. */
    private static final class Subtree {
        /** The roots, then their descendants, level by level, each level in ascending order; each resource once. */
        final List<Long> order = new ArrayList<>();
        final Set<Long> visited = new HashSet<>();
        /** The lock holding each resource read, or null. */
        final Map<Long, Long> lockOf = new HashMap<>();
        final Map<Long, Long> generationOf = new HashMap<>();
        final Map<Long, List<Long>> children = new HashMap<>();

        /** All descendants of {@code id}, level by level, each level in ascending order; each once. */
        List<Long> descendantsOf(long id) {
            List<Long> descendants = new ArrayList<>();
            Set<Long> seen = new HashSet<>();
            List<Long> level = List.of(id);
            while (!level.isEmpty()) {
                Set<Long> next = new TreeSet<>();
                for (long parent : level) {
                    for (long child : children.getOrDefault(parent, List.of())) {
                        if (seen.add(child)) {
                            next.add(child);
                        }
                    }
                }
                descendants.addAll(next);
                level = new ArrayList<>(next);
            }
            return descendants;
        }
    }
}
