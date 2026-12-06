"""MERGE statements writing an interval from the staging table into the target table.

Templates: {target} and {staging} are the full table names; @from_date, @to_date,
@dag_run_id, @run_type, @source and @extracted_at are query parameters.

A single MERGE statement is atomic, and unlike a multi-statement transaction,
BigQuery retries it by itself when it conflicts with another update of the table.

Two ways to write it (both idempotent: re-running an interval gives the same table).
MERGE_SQL at the bottom selects the one in use.

A) REPLACE_INTERVAL_SQL: ON FALSE never matches, so every target row of the interval
   is deleted and every staging row is inserted. The interval ends up exactly equal
   to the API response.
   Use it when:
   - the table is raw data that should mirror the source
   - rows can disappear from the source (they are removed here too)
   - you want re-runs to clean up earlier damage (e.g. duplicates)
   - staging may contain duplicate keys (no error, though they would be inserted as-is)
   _inserted_at / _updated_at are carried over from the previous version of each key
   (LEFT JOIN on the target), so they still mean "first seen" / "rate last changed".
   The run metadata (_dag_run_id, _source, ...) always points to the last run that
   wrote the row.
   Drawback: unchanged rows are rewritten too, so every row of the interval looks
   "new" to change tracking (CHANGES(), incremental dbt models).

B) UPSERT_SQL (IN USE): upsert on the key (date, base, quote): update the rate when
   it changed, insert new rows, leave unchanged rows untouched, delete rows of the
   interval missing from staging.
   Use it when:
   - the run metadata (_dag_run_id, _source, ...) should point to the run that last
     CHANGED the row, not the last one that reloaded it
   - downstream jobs read only changed rows (CHANGES(), incremental dbt models, CDC)
   Requirements: the key must be unique in staging (ensured with QUALIFY, otherwise
   the MERGE fails because a target row may match only one source row) and in the
   target (existing duplicates are not cleaned up, they are all matched and updated).
   It costs about the same as A: BigQuery bills bytes scanned and DML rewrites whole
   storage files, so skipping unchanged rows saves little.
"""

REPLACE_INTERVAL_SQL = """
MERGE `{target}` AS t
USING (
    SELECT
        stg.date, stg.base, stg.quote, stg.rate,
        -- carry over when the key first appeared (now if it is new)
        COALESCE(prev._inserted_at, CURRENT_TIMESTAMP()) AS _inserted_at,
        -- carry over when the rate last changed, unless it changes now
        IF(
            prev.rate = stg.rate,
            COALESCE(prev._updated_at, CURRENT_TIMESTAMP()),
            CURRENT_TIMESTAMP()
        ) AS _updated_at
    FROM `{staging}` AS stg
    LEFT JOIN (
        -- current version of each key (one per key, in case of duplicates)
        SELECT date, base, quote, rate, _inserted_at, _updated_at
        FROM `{target}`
        WHERE date BETWEEN @from_date AND @to_date
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY date, base, quote
            ORDER BY _inserted_at IS NULL, _inserted_at
        ) = 1
    ) AS prev
        ON prev.date = stg.date AND prev.base = stg.base AND prev.quote = stg.quote
    WHERE stg.date BETWEEN @from_date AND @to_date
) AS s
ON FALSE
WHEN NOT MATCHED BY SOURCE AND t.date BETWEEN @from_date AND @to_date THEN
    DELETE
WHEN NOT MATCHED BY TARGET THEN
    INSERT (
        date, base, quote, rate,
        _inserted_at, _updated_at, _dag_run_id, _run_type,
        _load_from_date, _load_to_date, _source, _extracted_at
    )
    VALUES (
        s.date, s.base, s.quote, s.rate,
        s._inserted_at, s._updated_at, @dag_run_id, @run_type,
        @from_date, @to_date, @source, @extracted_at
    )
"""

UPSERT_SQL = """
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
-- key of the interval no longer returned by the API: delete it
WHEN NOT MATCHED BY SOURCE AND t.date BETWEEN @from_date AND @to_date THEN
    DELETE
"""

# The statement in use: switch to REPLACE_INTERVAL_SQL to replace the interval instead
MERGE_SQL = UPSERT_SQL
