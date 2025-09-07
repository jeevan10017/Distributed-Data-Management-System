-- PostgreSQL Schema for Server Node Data
START TRANSACTION;

-- Stores the latest term (timestamp) for a given shard to maintain consistency
CREATE TABLE IF NOT EXISTS TermT (
    shard_id TEXT PRIMARY KEY,
    term INTEGER NOT NULL DEFAULT 0
);

-- Stores the actual student data, partitioned by shard_id
CREATE TABLE IF NOT EXISTS StudT (
    stud_id INTEGER NOT NULL,
    stud_name TEXT NOT NULL,
    stud_marks INTEGER NOT NULL,
    shard_id TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    deleted_at INTEGER DEFAULT NULL,
    PRIMARY KEY (stud_id, created_at),
    FOREIGN KEY (shard_id) REFERENCES TermT (shard_id)
);

-- Index for efficient querying by shard
CREATE INDEX IF NOT EXISTS idx_studt_shard_id ON StudT (shard_id);

COMMIT TRANSACTION;