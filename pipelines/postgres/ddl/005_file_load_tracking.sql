-- Committed in the same database transaction as the corresponding raw rows.
CREATE TABLE IF NOT EXISTS raw.loaded_files (
    source_file TEXT PRIMARY KEY,
    sha256 TEXT NOT NULL,
    row_count INTEGER NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
