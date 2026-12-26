package com.flocker.mysql;

/**
 * Thrown by {@link MySqlFLockerEngine#fence}, {@link MySqlFLockerEngine#deleteStandalone}, and the {@code
 * deleteResource} that takes a generation, when a lock no longer holds a resource in the period of ownership its generation identifies: the resource was unlocked since,
 * or taken by another lock, or deleted. Thrown before anything is written.
 */
public class OwnershipLostException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    private final long resourceId;
    private final long lockId;
    private final long ownershipGeneration;

    public OwnershipLostException(long resourceId, long lockId, long ownershipGeneration) {
        super("Resource " + resourceId + " is no longer held by LockId " + lockId + " in ownership generation "
                + ownershipGeneration);
        this.resourceId = resourceId;
        this.lockId = lockId;
        this.ownershipGeneration = ownershipGeneration;
    }

    public long resourceId() {
        return resourceId;
    }

    public long lockId() {
        return lockId;
    }

    public long ownershipGeneration() {
        return ownershipGeneration;
    }
}
