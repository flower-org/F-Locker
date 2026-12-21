package com.flocker.mysql;

/**
 * Thrown when an operation would break the resource hierarchy's rules: a child under parents held by different
 * locks, an unlock that would leave a locked resource with an unlocked descendant, or deleting a resource that
 * still has children. Thrown before anything is written.
 */
public class HierarchyConflictException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public HierarchyConflictException(String message) {
        super(message);
    }
}
