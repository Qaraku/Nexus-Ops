-- Initial schema for the isolated workload database.
CREATE TABLE app_records (
    id BIGINT UNSIGNED NOT NULL PRIMARY KEY,
    name VARCHAR(128) NOT NULL
) ENGINE=InnoDB;

INSERT INTO app_records (id, name) VALUES (1, 'demo');

CREATE TABLE migration_evidence (
    migration_name VARCHAR(128) NOT NULL PRIMARY KEY,
    applied_at DATETIME(6) NOT NULL,
    applied_by_attempt VARCHAR(128) NOT NULL
) ENGINE=InnoDB;
