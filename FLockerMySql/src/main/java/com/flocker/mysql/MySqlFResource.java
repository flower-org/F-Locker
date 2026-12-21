package com.flocker.mysql;

import com.flocker.core.FResource;
import com.flocker.core.FLock;

import javax.annotation.Nullable;
import java.util.Collections;
import java.util.List;

/**
 * Immutable {@link FResource} backed by a row of the {@code resource} table plus its
 * {@code parenthood} relations.
 *
 * <p>{@link #parentIds()} are the <em>direct</em> parent ids of this resource and
 * {@link #descendantIds()} are <em>all</em> of its descendant ids, resolved
 * recursively from the {@code parenthood} parent/child edges. {@link #ownershipGeneration()} identifies the current
 * period of ownership, for {@link MySqlFLockerEngine#fence}.
 */
public final class MySqlFResource implements FResource<Long> {
    private final long id;
    private final List<Long> parentIds;
    private final List<Long> descendantIds;
    @Nullable private final FLock<Long> lock;
    private final long ownershipGeneration;

    public MySqlFResource(
            long id,
            List<Long> parentIds,
            List<Long> descendantIds,
            @Nullable FLock<Long> lock,
            long ownershipGeneration) {
        this.id = id;
        this.parentIds = Collections.unmodifiableList(parentIds);
        this.descendantIds = Collections.unmodifiableList(descendantIds);
        this.lock = lock;
        this.ownershipGeneration = ownershipGeneration;
    }

    @Override
    public Long id() {
        return id;
    }

    @Override
    public List<Long> parentIds() {
        return parentIds;
    }

    @Override
    public List<Long> descendantIds() {
        return descendantIds;
    }

    @Override
    @Nullable
    public FLock<?> lock() {
        return lock;
    }

    /**
     * Incremented whenever the resource is locked or unlocked: with its lock, it identifies one period of ownership,
     * which {@link MySqlFLockerEngine#fence} checks.
     */
    public long ownershipGeneration() {
        return ownershipGeneration;
    }

    @Override
    public String toString() {
        return "MySqlFResource{id=" + id
                + ", parentIds=" + parentIds
                + ", descendantIds=" + descendantIds
                + ", lock=" + lock
                + ", ownershipGeneration=" + ownershipGeneration
                + '}';
    }
}
