"""MERGE statement writing an interval from the staging table into the target table.

Templates: {target} and {staging} are the full table names; @from_date, @to_date,
@base, @quotes, @dag_run_id, @run_type, @source and @extracted_at are query
parameters.

Deletes are limited to the interval AND to the base / quote currencies the run
requested (@base, @quotes): a target row is only deleted if the API was asked for it
and didn't return it. Rows of other currencies are never touched, e.g. the history
of a currency removed from config.QUOTE_CURRENCIES is kept when the interval is
reloaded.

A single MERGE statement is atomic, and unlike a multi-statement transaction,
BigQuery retries it by itself when it conflicts with another update of the table.

It is an upsert on the key (date, base, quote), idempotent (re-running an interval
gives the same table):
  - new key: inserted
  - same key, different rate: updated, with the run's metadata
  - same key, same rate: left untouched (metadata unchanged)
  - key of the interval no longer returned by the API: deleted
Requirements: the key must be unique in staging (ensured with QUALIFY, otherwise the
MERGE fails because a target row may match only one source row) and in the target
(existing duplicates would not be cleaned up; the unique test on the dbt model
stg_exchange_rates catches them).

Why not replace the interval instead (MERGE ... ON FALSE: delete every target row of
the interval, insert every staging row)? It gives the same keys and rates, and costs
about the same (BigQuery bills bytes scanned, and DML rewrites whole storage files
either way), but:
  - every scheduled run reloads the last config.LOOKBACK_DAYS days: each row would be
    rewritten that many times, and the run metadata (_dag_run_id, _source, ...) would
    only tell which run last reloaded it. With the upsert it points to the run that
    set the current rate, i.e. where a value came from;
  - the DML statistics logged by the load task would be "all deleted, all inserted"
    on every run, hiding the actual revisions ("2 updated");
  - change tracking (CHANGES(), incremental dbt models, CDC) would see every reloaded
    row as changed.
It would only be worth it to clean up duplicates already in the target, which every
write going through this MERGE prevents.
"""

MERGE_SQL = """
MERGE `{target}` AS t
USING (
    SELECT date, base, quote, rate
    FROM `{staging}`
    WHERE date BETWEEN @from_date AND @to_date
    -- keep one row per key, otherwise the MERGE fails on duplicates
    QUALIFY ROW_NUMBER() OVER (PARTITION BY date, base, quote) = 1
) AS s
ON t.date = s.date AND t.base = s.base AND t.quote = s.quote
-- same key, different rate (or a row loaded before the metadata
-- columns existed): update it
WHEN MATCHED AND (t.rate != s.rate OR t._inserted_at IS NULL) THEN
    UPDATE SET
        rate = s.rate,
        _inserted_at = COALESCE(t._inserted_at, CURRENT_TIMESTAMP()),
        _updated_at = CURRENT_TIMESTAMP(),
        _dag_run_id = @dag_run_id,
        _run_type = @run_type,
        _load_from_date = @from_date,
        _load_to_date = @to_date,
        _source = @source,
        _extracted_at = @extracted_at
-- same key, same rate: no clause applies, the row is left untouched
-- new key: insert it
WHEN NOT MATCHED BY TARGET THEN
    INSERT (
        date, base, quote, rate,
        _inserted_at, _updated_at, _dag_run_id, _run_type,
        _load_from_date, _load_to_date, _source, _extracted_at
    )
    VALUES (
        s.date, s.base, s.quote, s.rate,
        CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP(), @dag_run_id, @run_type,
        @from_date, @to_date, @source, @extracted_at
    )
-- key of the interval no longer returned by the API: delete it (only for the
-- currencies this run requested, see the module docstring)
WHEN NOT MATCHED BY SOURCE
    AND t.date BETWEEN @from_date AND @to_date
    AND t.base = @base AND t.quote IN UNNEST(@quotes) THEN
    DELETE
"""
