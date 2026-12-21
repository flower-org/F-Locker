-- Schema for MySqlFLockerEngine, with the default table names. FLockerTables.createStatements() renders it with
-- the configured names.

-- `lock` is a MySQL reserved word, so table names are always backtick-quoted.
CREATE TABLE IF NOT EXISTS `lock` (
    lock_id    BIGINT    NOT NULL AUTO_INCREMENT,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (lock_id)
) ENGINE=InnoDB;

-- hierarchy_version is incremented whenever a child is added to or removed from the resource, so that on Galera a
-- hierarchy change and a concurrent lock or unlock of the parent write the same row, and certification lets only
-- one of them commit. ownership_generation is incremented whenever lock_id is set or cleared: with lock_id, it
-- identifies one period of ownership. fence_count is incremented by MySqlFLockerEngine.fence, in the owner's
-- transactions, so that they write the row too.
CREATE TABLE IF NOT EXISTS `resource` (
    resource_id       BIGINT NOT NULL,
    lock_id           BIGINT NULL,
    hierarchy_version BIGINT NOT NULL DEFAULT 0,
    ownership_generation BIGINT NOT NULL DEFAULT 0,
    fence_count       BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (resource_id),
    KEY idx_resource_lock (lock_id),
    FOREIGN KEY (lock_id) REFERENCES `lock` (lock_id)
) ENGINE=InnoDB;

-- One row per direct parent -> child edge. Edges are only added with their child, by createResource, and removed
-- with it, by deleteResource, so the hierarchy is a DAG.
CREATE TABLE IF NOT EXISTS `parenthood` (
    parent_resource_id BIGINT NOT NULL,
    child_resource_id  BIGINT NOT NULL,
    PRIMARY KEY (parent_resource_id, child_resource_id),
    KEY idx_parenthood_child (child_resource_id),
    FOREIGN KEY (parent_resource_id) REFERENCES `resource` (resource_id),
    FOREIGN KEY (child_resource_id) REFERENCES `resource` (resource_id)
) ENGINE=InnoDB;
