package com.flocker.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.Test;

public class FLockerTablesTest {

    @Test
    void createStatementsUseTheConfiguredNames() {
        List<String> statements = FLockerTables.of("db.locks", "flows", "flow_edges").createStatements();
        assertEquals(3, statements.size());
        assertTrue(statements.get(0).startsWith("CREATE TABLE IF NOT EXISTS `db`.`locks` ("), statements.get(0));
        assertTrue(statements.get(1).startsWith("CREATE TABLE IF NOT EXISTS `flows` ("), statements.get(1));
        assertTrue(statements.get(1).contains("REFERENCES `db`.`locks` (lock_id)"), statements.get(1));
        assertTrue(statements.get(2).startsWith("CREATE TABLE IF NOT EXISTS `flow_edges` ("), statements.get(2));
        assertTrue(statements.get(2).contains("REFERENCES `flows` (resource_id)"), statements.get(2));
        for (String statement : statements) {
            assertTrue(!statement.contains("--") && !statement.contains(";"), statement);
        }
    }

    @Test
    void defaultAndPrefixedNames() {
        assertEquals(FLockerTables.of("lock", "resource", "parenthood"), FLockerTables.DEFAULT);
        FLockerTables prefixed = FLockerTables.withPrefix("flows_");
        assertEquals("flows_lock", prefixed.lock());
        assertEquals("flows_resource", prefixed.resource());
        assertEquals("flows_parenthood", prefixed.parenthood());
        assertEquals("SELECT * FROM `flows_resource` JOIN `flows_lock`",
                prefixed.render("SELECT * FROM {resource} JOIN {lock}"));
    }

    @Test
    void anotherModulesQueryCanJoinTheResourceTable() {
        ResourceJoin r = FLockerTables.of("lock", "db.flows", "parenthood").resourceJoin("r");
        assertEquals("`db`.`flows` r", r.table());
        assertEquals("r.resource_id", r.resourceId());
        assertEquals("r.ownership_generation", r.ownershipGeneration());
        assertEquals("r.lock_id IS NULL", r.isUnlocked());
        assertEquals("r.lock_id = ?", r.isLockedBy());
        // The columns it names are the table's
        String create = FLockerTables.DEFAULT.createStatements().get(1);
        for (String column : List.of("resource_id", "ownership_generation", "lock_id")) {
            assertTrue(create.contains("\n  " + column + " ") || create.contains("\n    " + column + " "), create);
        }
        for (String bad : List.of("", "1r", "r r", "r`", "r;", "x".repeat(65))) {
            assertThrows(IllegalArgumentException.class, () -> FLockerTables.DEFAULT.resourceJoin(bad), bad);
        }
    }

    /** Foreign key names generated from the resource and parenthood tables, e.g. {@code <table>_ibfk_1}, must fit. */
    @Test
    void referencingTableNamesLeaveRoomForForeignKeyNames() {
        String db = "d".repeat(64);
        String longest = "t".repeat(56);
        FLockerTables.of("l".repeat(64), longest, "p".repeat(56));
        FLockerTables.of(db + ".l", db + "." + longest, db + ".p");
        for (String tooLong : List.of("t".repeat(57), db + "." + "t".repeat(57))) {
            assertThrows(IllegalArgumentException.class, () -> FLockerTables.of("lock", tooLong, "parenthood"));
            assertThrows(IllegalArgumentException.class, () -> FLockerTables.of("lock", "resource", tooLong));
        }
        assertThrows(IllegalArgumentException.class, () -> FLockerTables.of("l".repeat(65), "resource", "parenthood"));

        // withPrefix: "parenthood" is the longest default name, 10 characters
        FLockerTables.withPrefix("x".repeat(46));
        assertThrows(IllegalArgumentException.class, () -> FLockerTables.withPrefix("x".repeat(47)));
    }

    @Test
    void invalidOrDuplicateNamesAreRefused() {
        for (String bad : List.of("", "a b", "x`y", "a.b.c", "a;DROP", "x".repeat(65))) {
            assertThrows(IllegalArgumentException.class, () -> FLockerTables.of(bad, "resource", "parenthood"));
        }
        IllegalArgumentException duplicate = assertThrows(IllegalArgumentException.class,
                () -> FLockerTables.of("lock", "Lock", "parenthood"));
        assertTrue(duplicate.getMessage().contains("distinct"), duplicate.getMessage());
    }
}
