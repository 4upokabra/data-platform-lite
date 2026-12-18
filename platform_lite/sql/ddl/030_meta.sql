-- Watermarks of incremental loads: the newest updated_at already loaded.
CREATE TABLE IF NOT EXISTS meta.watermarks
(
    source     String,
    value      DateTime64(6, 'UTC'),  -- must not be coarser than the source column
    updated_at DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY source;

-- Every data quality check ever run: the "% of passed checks" panel reads this.
CREATE TABLE IF NOT EXISTS meta.quality_results
(
    run_id     String,
    dag_id     LowCardinality(String),
    table_name LowCardinality(String),
    check_name String,
    passed     Bool,
    observed   String,
    expected   String,
    checked_at DateTime DEFAULT now()
)
ENGINE = MergeTree
ORDER BY (checked_at, table_name);

-- One row per task run: rows moved and how long it took.
CREATE TABLE IF NOT EXISTS meta.task_runs
(
    run_id      String,
    dag_id      LowCardinality(String),
    task_id     LowCardinality(String),
    partition   String,
    rows        UInt64,
    duration_s  Float64,
    finished_at DateTime DEFAULT now()
)
ENGINE = MergeTree
ORDER BY (finished_at, dag_id);
