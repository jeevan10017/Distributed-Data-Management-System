-- PostgreSQL Schema for Load Balancer Metadata
START TRANSACTION;

-- Stores metadata about each shard, including its ID, size, and the lower bound of its key range.
CREATE TABLE IF NOT EXISTS ShardT (
    stud_id_low INTEGER PRIMARY KEY,
    shard_id TEXT NOT NULL UNIQUE,
    shard_size INTEGER NOT NULL,
    valid_at INTEGER NOT NULL DEFAULT 0 -- Timestamp for consistency
);

COMMIT TRANSACTION;