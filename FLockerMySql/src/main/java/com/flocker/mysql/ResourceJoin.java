package com.flocker.mysql;

import java.util.Objects;
import java.util.regex.Pattern;

/**
 * The resource table in another module's query, under an alias: {@link FLockerTables#resourceJoin}. For one that joins
 * its own rows with who owns them, without knowing this table's columns:
 *
 * <pre>{@code
 * ResourceJoin r = tables.resourceJoin("r");
 * "SELECT o.id FROM orders o JOIN " + r.table() + " ON " + r.resourceId() + " = o.id WHERE " + r.isUnlocked()
 * }</pre>
 *
 * <p>For reading only. What it reads may have changed by the time it's used, so ownership is still taken, checked and
 * given up through {@link MySqlFLockerEngine}. Each method gives SQL text, the same every time.
 */
public final class ResourceJoin {
    private static final Pattern ALIAS = Pattern.compile("[A-Za-z_][A-Za-z0-9_]{0,63}");

    private final String table;
    private final String alias;

    ResourceJoin(String quotedTable, String alias) {
        Objects.requireNonNull(alias, "alias");
        if (!ALIAS.matcher(alias).matches()) {
            throw new IllegalArgumentException("invalid alias '" + alias
                    + "': expected letters, digits and _, not starting with a digit, at most 64 characters");
        }
        this.table = quotedTable + " " + alias;
        this.alias = alias;
    }

    /** The table and its alias, for {@code FROM} or {@code JOIN}. */
    public String table() {
        return table;
    }

    /** The column with the resource's id, a {@code BIGINT}, never {@code NULL} in the table. */
    public String resourceId() {
        return alias + ".resource_id";
    }

    /** The column with the ownership generation, a {@code BIGINT}: with the lock, the token to fence with. */
    public String ownershipGeneration() {
        return alias + ".ownership_generation";
    }

    /** The condition that no lock holds the resource. In a {@code LEFT JOIN}, also true without a resource. */
    public String isUnlocked() {
        return alias + ".lock_id IS NULL";
    }

    /** The condition that a lock holds the resource, with one parameter: the lock's id. */
    public String isLockedBy() {
        return alias + ".lock_id = ?";
    }
}
