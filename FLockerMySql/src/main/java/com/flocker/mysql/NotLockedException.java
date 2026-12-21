package com.flocker.mysql;

/**
 * Thrown when an operation requires a resource to be held by a lock, and it isn't held by any: e.g. deleting a
 * resource as its owner after it was released. A resource held by another lock gives a {@link LockConflictException}
 * instead. Thrown before anything is written.
 */
public class NotLockedException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    private final long resourceId;
    private final long lockId;

    public NotLockedException(long resourceId, long lockId) {
        super("Resource " + resourceId + " isn't locked, expected LockId " + lockId);
        this.resourceId = resourceId;
        this.lockId = lockId;
    }

    public long resourceId() {
        return resourceId;
    }

    public long lockId() {
        return lockId;
    }
}
