package com.flocker.mysql;

import java.util.NoSuchElementException;

/**
 * Thrown when an operation needs a lock that doesn't exist, e.g. one deleted since by a cleanup of its owner. A
 * {@link NoSuchElementException}, as before it had a type of its own. Thrown before anything is written.
 */
public class LockNotFoundException extends NoSuchElementException {
    private static final long serialVersionUID = 1L;

    private final long lockId;

    public LockNotFoundException(long lockId) {
        super("Lock not found: " + lockId);
        this.lockId = lockId;
    }

    public long lockId() {
        return lockId;
    }
}
