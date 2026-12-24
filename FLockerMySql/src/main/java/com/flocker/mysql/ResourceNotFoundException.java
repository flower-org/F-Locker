package com.flocker.mysql;

import java.util.NoSuchElementException;

/**
 * Thrown when an operation needs a resource that doesn't exist: the resource itself, or a parent it names. A
 * {@link NoSuchElementException}, as before it had a type of its own. Thrown before anything is written.
 */
public class ResourceNotFoundException extends NoSuchElementException {
    private static final long serialVersionUID = 1L;

    private final long resourceId;

    public ResourceNotFoundException(String message, long resourceId) {
        super(message);
        this.resourceId = resourceId;
    }

    public long resourceId() {
        return resourceId;
    }
}
