namespace PerformanceMonitor.Exporter;

/// <summary>Builds the SQL text the exporter runs against a store for each table it exports.</summary>
public static class SqlBuilder
{
    /// <summary>
    /// Quotes a raw identifier the way PostgreSQL expects for a double-quoted identifier:
    /// wrap in double quotes and double up any embedded double quote.
    /// </summary>
    public static string QuoteIdentifier(string identifier) => "\"" + identifier.Replace("\"", "\"\"") + "\"";

    /// <summary>
    /// The `@from` / `@to` parameters for a window read over `collection_time`. Store timestamp columns are naive UTC
    /// `timestamp`. A Kind=Utc DateTime makes Npgsql infer timestamptz and Postgres shifts the value by the session time
    /// zone, so the Kind is Unspecified here. The bounds pass through exactly.
    /// </summary>
    public static Npgsql.NpgsqlParameter[] WindowParameters(DateTime fromUtc, DateTime toUtc) =>
    [
        new Npgsql.NpgsqlParameter("from", NpgsqlTypes.NpgsqlDbType.Timestamp) { Value = DateTime.SpecifyKind(fromUtc, DateTimeKind.Unspecified) },
        new Npgsql.NpgsqlParameter("to", NpgsqlTypes.NpgsqlDbType.Timestamp) { Value = DateTime.SpecifyKind(toUtc, DateTimeKind.Unspecified) },
    ];

    /// <summary>
    /// The SELECT for a raw table: an explicit, ordinal-ordered column list (minus server_id) filtered on the export window.
    /// Every raw table's time column is collection_time.
    /// </summary>
    public static string BuildRawSelect(string table, IReadOnlyList<string> columns)
    {
        if (columns.Count == 0)
        {
            throw new ArgumentException($"Table '{table}' has no exportable columns (after dropping server_id).");
        }

        var columnList = string.Join(", ", columns.Select(QuoteIdentifier));
        return $"/* darling-export:raw.{table} */ SELECT {columnList} FROM collect.{QuoteIdentifier(table)} " +
               "WHERE collection_time >= @from AND collection_time < @to";
    }

    /// <summary>
    /// The information_schema query that discovers a raw table's exportable columns in ordinal order. server_id is excluded
    /// because it is local to one store and must never leave it.
    /// </summary>
    public const string RawColumnDiscoverySql =
        "/* darling-export:raw.column_discovery */ SELECT column_name FROM information_schema.columns " +
        "WHERE table_schema = 'collect' AND table_name = @table AND column_name <> 'server_id' " +
        "ORDER BY ordinal_position";

    /// <summary>
    /// query_stats rolled up to the hour. Rows with sample_interval_seconds = 0 are excluded: the collector writes that when it
    /// could not compute a delta (first sighting, counter reset, collection gap), and the delta columns are 0 then.
    ///
    /// Every row also carries the plan's DMV attributes as of the LAST counted sample of the hour (not an interval-0 one), ALL
    /// from ONE source row. Several rows share a collection_time in a group (the collector keys a row by sql_handle,
    /// statement offsets and plan_handle), so the row is picked by a total order: `collection_time`, `plan_handle`, `sql_handle`,
    /// `statement_start_offset`, `statement_end_offset`, NULL first. Here that is `array_agg(c ORDER BY ...)[1]` per column. In
    /// DuckDB it is one `arg_max` over a struct, because a per-column `arg_max` breaks ties column by column and skips a NULL.
    /// The `min_*`/`max_*` attributes are NOT `worker_time_min`/`worker_time_max` (per-sample deltas). They are DMV lifetime
    /// values since the plan was cached (`creation_time`). The handles are exported as the store's hex text.
    ///
    /// Kept only as a test oracle: <see cref="QueryStatsHourlyDuckDbSql"/> computes the same rollup in DuckDB over the shared
    /// query_stats read (<see cref="QueryStatsWindowCache"/>).
    /// </summary>
    public const string QueryStatsHourlySql = """
        /* darling-export:query_stats_hourly */
        SELECT server_name, database_name, query_hash, query_plan_hash, host_object_name, date_trunc('hour', collection_time) AS hour,
               sum(delta_execution_count)::bigint AS execution_count_sum,
               sum(delta_worker_time)::bigint AS worker_time_sum, min(delta_worker_time) AS worker_time_min, max(delta_worker_time) AS worker_time_max,
               sum(delta_elapsed_time)::bigint AS elapsed_time_sum, min(delta_elapsed_time) AS elapsed_time_min, max(delta_elapsed_time) AS elapsed_time_max,
               sum(delta_logical_reads)::bigint AS logical_reads_sum, sum(delta_logical_writes)::bigint AS logical_writes_sum,
               sum(delta_physical_reads)::bigint AS physical_reads_sum, sum(delta_rows)::bigint AS rows_sum, sum(delta_spills)::bigint AS spills_sum,
               sum(sample_interval_seconds)::bigint AS sample_interval_seconds_sum, count(*) AS sample_count,
               (array_agg(creation_time ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC, coalesce(statement_start_offset, -2147483648) DESC, coalesce(statement_end_offset, -2147483648) DESC))[1] AS creation_time,
               (array_agg(last_execution_time ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC, coalesce(statement_start_offset, -2147483648) DESC, coalesce(statement_end_offset, -2147483648) DESC))[1] AS last_execution_time,
               (array_agg(plan_generation_num ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC, coalesce(statement_start_offset, -2147483648) DESC, coalesce(statement_end_offset, -2147483648) DESC))[1] AS plan_generation_num,
               (array_agg(sql_handle ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC, coalesce(statement_start_offset, -2147483648) DESC, coalesce(statement_end_offset, -2147483648) DESC))[1] AS sql_handle,
               (array_agg(plan_handle ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC, coalesce(statement_start_offset, -2147483648) DESC, coalesce(statement_end_offset, -2147483648) DESC))[1] AS plan_handle,
               (array_agg(statement_start_offset ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC, coalesce(statement_start_offset, -2147483648) DESC, coalesce(statement_end_offset, -2147483648) DESC))[1] AS statement_start_offset,
               (array_agg(statement_end_offset ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC, coalesce(statement_start_offset, -2147483648) DESC, coalesce(statement_end_offset, -2147483648) DESC))[1] AS statement_end_offset,
               (array_agg(execution_count ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC, coalesce(statement_start_offset, -2147483648) DESC, coalesce(statement_end_offset, -2147483648) DESC))[1] AS execution_count,
               (array_agg(total_worker_time ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC, coalesce(statement_start_offset, -2147483648) DESC, coalesce(statement_end_offset, -2147483648) DESC))[1] AS total_worker_time,
               (array_agg(total_elapsed_time ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC, coalesce(statement_start_offset, -2147483648) DESC, coalesce(statement_end_offset, -2147483648) DESC))[1] AS total_elapsed_time,
               (array_agg(total_logical_reads ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC, coalesce(statement_start_offset, -2147483648) DESC, coalesce(statement_end_offset, -2147483648) DESC))[1] AS total_logical_reads,
               (array_agg(total_logical_writes ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC, coalesce(statement_start_offset, -2147483648) DESC, coalesce(statement_end_offset, -2147483648) DESC))[1] AS total_logical_writes,
               (array_agg(total_physical_reads ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC, coalesce(statement_start_offset, -2147483648) DESC, coalesce(statement_end_offset, -2147483648) DESC))[1] AS total_physical_reads,
               (array_agg(total_clr_time ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC, coalesce(statement_start_offset, -2147483648) DESC, coalesce(statement_end_offset, -2147483648) DESC))[1] AS total_clr_time,
               (array_agg(total_rows ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC, coalesce(statement_start_offset, -2147483648) DESC, coalesce(statement_end_offset, -2147483648) DESC))[1] AS total_rows,
               (array_agg(total_spills ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC, coalesce(statement_start_offset, -2147483648) DESC, coalesce(statement_end_offset, -2147483648) DESC))[1] AS total_spills,
               (array_agg(min_worker_time ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC, coalesce(statement_start_offset, -2147483648) DESC, coalesce(statement_end_offset, -2147483648) DESC))[1] AS min_worker_time,
               (array_agg(max_worker_time ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC, coalesce(statement_start_offset, -2147483648) DESC, coalesce(statement_end_offset, -2147483648) DESC))[1] AS max_worker_time,
               (array_agg(min_elapsed_time ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC, coalesce(statement_start_offset, -2147483648) DESC, coalesce(statement_end_offset, -2147483648) DESC))[1] AS min_elapsed_time,
               (array_agg(max_elapsed_time ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC, coalesce(statement_start_offset, -2147483648) DESC, coalesce(statement_end_offset, -2147483648) DESC))[1] AS max_elapsed_time,
               (array_agg(min_physical_reads ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC, coalesce(statement_start_offset, -2147483648) DESC, coalesce(statement_end_offset, -2147483648) DESC))[1] AS min_physical_reads,
               (array_agg(max_physical_reads ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC, coalesce(statement_start_offset, -2147483648) DESC, coalesce(statement_end_offset, -2147483648) DESC))[1] AS max_physical_reads,
               (array_agg(min_rows ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC, coalesce(statement_start_offset, -2147483648) DESC, coalesce(statement_end_offset, -2147483648) DESC))[1] AS min_rows,
               (array_agg(max_rows ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC, coalesce(statement_start_offset, -2147483648) DESC, coalesce(statement_end_offset, -2147483648) DESC))[1] AS max_rows,
               (array_agg(min_dop ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC, coalesce(statement_start_offset, -2147483648) DESC, coalesce(statement_end_offset, -2147483648) DESC))[1] AS min_dop,
               (array_agg(max_dop ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC, coalesce(statement_start_offset, -2147483648) DESC, coalesce(statement_end_offset, -2147483648) DESC))[1] AS max_dop,
               (array_agg(min_grant_kb ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC, coalesce(statement_start_offset, -2147483648) DESC, coalesce(statement_end_offset, -2147483648) DESC))[1] AS min_grant_kb,
               (array_agg(max_grant_kb ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC, coalesce(statement_start_offset, -2147483648) DESC, coalesce(statement_end_offset, -2147483648) DESC))[1] AS max_grant_kb,
               (array_agg(min_used_grant_kb ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC, coalesce(statement_start_offset, -2147483648) DESC, coalesce(statement_end_offset, -2147483648) DESC))[1] AS min_used_grant_kb,
               (array_agg(max_used_grant_kb ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC, coalesce(statement_start_offset, -2147483648) DESC, coalesce(statement_end_offset, -2147483648) DESC))[1] AS max_used_grant_kb,
               (array_agg(min_ideal_grant_kb ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC, coalesce(statement_start_offset, -2147483648) DESC, coalesce(statement_end_offset, -2147483648) DESC))[1] AS min_ideal_grant_kb,
               (array_agg(max_ideal_grant_kb ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC, coalesce(statement_start_offset, -2147483648) DESC, coalesce(statement_end_offset, -2147483648) DESC))[1] AS max_ideal_grant_kb,
               (array_agg(min_reserved_threads ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC, coalesce(statement_start_offset, -2147483648) DESC, coalesce(statement_end_offset, -2147483648) DESC))[1] AS min_reserved_threads,
               (array_agg(max_reserved_threads ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC, coalesce(statement_start_offset, -2147483648) DESC, coalesce(statement_end_offset, -2147483648) DESC))[1] AS max_reserved_threads,
               (array_agg(min_used_threads ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC, coalesce(statement_start_offset, -2147483648) DESC, coalesce(statement_end_offset, -2147483648) DESC))[1] AS min_used_threads,
               (array_agg(max_used_threads ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC, coalesce(statement_start_offset, -2147483648) DESC, coalesce(statement_end_offset, -2147483648) DESC))[1] AS max_used_threads,
               (array_agg(min_spills ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC, coalesce(statement_start_offset, -2147483648) DESC, coalesce(statement_end_offset, -2147483648) DESC))[1] AS min_spills,
               (array_agg(max_spills ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC, coalesce(statement_start_offset, -2147483648) DESC, coalesce(statement_end_offset, -2147483648) DESC))[1] AS max_spills,
               (array_agg(query_plan_xml_bytes ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC, coalesce(statement_start_offset, -2147483648) DESC, coalesce(statement_end_offset, -2147483648) DESC))[1] AS query_plan_xml_bytes
        FROM collect.query_stats
        WHERE collection_time >= @from AND collection_time < @to AND sample_interval_seconds IS DISTINCT FROM 0
        GROUP BY server_name, database_name, query_hash, query_plan_hash, host_object_name, date_trunc('hour', collection_time)
        """;

    /// <summary>
    /// The single store read shared by `query_stats_hourly`, `plan_shape` (origin query_stats) and `query_text` (origin
    /// query_stats): a plain projection of `collect.query_stats` over the export window, with no GROUP BY, sort or key
    /// derivation. Every rollup and key runs in DuckDB against the `query_stats_raw` table it loads (see
    /// <see cref="QueryStatsWindow"/>, <see cref="QueryStatsWindowCache"/>).
    /// </summary>
    public const string QueryStatsWindowSql = """
        /* darling-export:query_stats.window */
        SELECT server_name, database_name, query_hash, query_plan_hash, host_object_name, collection_time,
               sample_interval_seconds,
               delta_execution_count, delta_worker_time, delta_elapsed_time,
               delta_logical_reads, delta_logical_writes, delta_physical_reads,
               delta_rows, delta_spills,
               query_plan_digest, query_text_digest,
               creation_time, last_execution_time, plan_generation_num, sql_handle, plan_handle,
               statement_start_offset, statement_end_offset,
               execution_count, total_worker_time, total_elapsed_time, total_logical_reads, total_logical_writes,
               total_physical_reads, total_clr_time, total_rows, total_spills,
               min_worker_time, max_worker_time, min_elapsed_time, max_elapsed_time, min_physical_reads, max_physical_reads,
               min_rows, max_rows, min_dop, max_dop, min_grant_kb, max_grant_kb, min_used_grant_kb, max_used_grant_kb,
               min_ideal_grant_kb, max_ideal_grant_kb, min_reserved_threads, max_reserved_threads,
               min_used_threads, max_used_threads, min_spills, max_spills, query_plan_xml_bytes
        FROM collect.query_stats
        WHERE collection_time >= @from AND collection_time < @to
        """;

    /// <summary>
    /// <see cref="QueryStatsHourlySql"/>'s rollup, run in DuckDB over the loaded `query_stats_raw` table. The raw read already
    /// applied the window predicate, so this re-applies only the `sample_interval_seconds IS DISTINCT FROM 0` filter.
    /// `CAST(sum(...) AS BIGINT)` is an exact integer sum over bigint deltas and raises on overflow rather than wrapping.
    /// </summary>
    public const string QueryStatsHourlyDuckDbSql = """
        SELECT * EXCLUDE (last_row), last_row.*
        FROM (
            SELECT server_name, database_name, query_hash, query_plan_hash, host_object_name, date_trunc('hour', collection_time) AS hour,
                   CAST(sum(delta_execution_count) AS BIGINT) AS execution_count_sum,
                   CAST(sum(delta_worker_time) AS BIGINT) AS worker_time_sum, min(delta_worker_time) AS worker_time_min, max(delta_worker_time) AS worker_time_max,
                   CAST(sum(delta_elapsed_time) AS BIGINT) AS elapsed_time_sum, min(delta_elapsed_time) AS elapsed_time_min, max(delta_elapsed_time) AS elapsed_time_max,
                   CAST(sum(delta_logical_reads) AS BIGINT) AS logical_reads_sum, CAST(sum(delta_logical_writes) AS BIGINT) AS logical_writes_sum,
                   CAST(sum(delta_physical_reads) AS BIGINT) AS physical_reads_sum, CAST(sum(delta_rows) AS BIGINT) AS rows_sum, CAST(sum(delta_spills) AS BIGINT) AS spills_sum,
                   CAST(sum(sample_interval_seconds) AS BIGINT) AS sample_interval_seconds_sum, count(*) AS sample_count,
                   arg_max(struct_pack(creation_time := creation_time, last_execution_time := last_execution_time, plan_generation_num := plan_generation_num, sql_handle := sql_handle, plan_handle := plan_handle, statement_start_offset := statement_start_offset, statement_end_offset := statement_end_offset, execution_count := execution_count, total_worker_time := total_worker_time, total_elapsed_time := total_elapsed_time, total_logical_reads := total_logical_reads, total_logical_writes := total_logical_writes, total_physical_reads := total_physical_reads, total_clr_time := total_clr_time, total_rows := total_rows, total_spills := total_spills, min_worker_time := min_worker_time, max_worker_time := max_worker_time, min_elapsed_time := min_elapsed_time, max_elapsed_time := max_elapsed_time, min_physical_reads := min_physical_reads, max_physical_reads := max_physical_reads, min_rows := min_rows, max_rows := max_rows, min_dop := min_dop, max_dop := max_dop, min_grant_kb := min_grant_kb, max_grant_kb := max_grant_kb, min_used_grant_kb := min_used_grant_kb, max_used_grant_kb := max_used_grant_kb, min_ideal_grant_kb := min_ideal_grant_kb, max_ideal_grant_kb := max_ideal_grant_kb, min_reserved_threads := min_reserved_threads, max_reserved_threads := max_reserved_threads, min_used_threads := min_used_threads, max_used_threads := max_used_threads, min_spills := min_spills, max_spills := max_spills, query_plan_xml_bytes := query_plan_xml_bytes),
                           (collection_time, coalesce(plan_handle, ''), coalesce(sql_handle, ''), coalesce(statement_start_offset, -2147483648), coalesce(statement_end_offset, -2147483648))) AS last_row
            FROM query_stats_raw
            WHERE sample_interval_seconds IS DISTINCT FROM 0
            GROUP BY server_name, database_name, query_hash, query_plan_hash, host_object_name, date_trunc('hour', collection_time)
        )
        ORDER BY server_name, hour
        """;

    /// <summary>
    /// procedure_stats rolled up to the hour. The raw table has no rows column and no plan-hash column, so the rollup has
    /// neither. The sample_interval_seconds = 0 exclusion is the same as query_stats.
    /// </summary>
    public const string ProcedureStatsHourlySql = """
        /* darling-export:procedure_stats_hourly */
        SELECT server_name, database_name, schema_name, object_name, date_trunc('hour', collection_time) AS hour,
               sum(delta_execution_count)::bigint AS execution_count_sum,
               sum(delta_worker_time)::bigint AS worker_time_sum, min(delta_worker_time) AS worker_time_min, max(delta_worker_time) AS worker_time_max,
               sum(delta_elapsed_time)::bigint AS elapsed_time_sum, min(delta_elapsed_time) AS elapsed_time_min, max(delta_elapsed_time) AS elapsed_time_max,
               sum(delta_logical_reads)::bigint AS logical_reads_sum, sum(delta_logical_writes)::bigint AS logical_writes_sum,
               sum(delta_physical_reads)::bigint AS physical_reads_sum, sum(delta_spills)::bigint AS spills_sum,
               sum(sample_interval_seconds)::bigint AS sample_interval_seconds_sum, count(*) AS sample_count,
               (array_agg(object_type ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC))[1] AS object_type,
               (array_agg(cached_time ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC))[1] AS cached_time,
               (array_agg(module_modify_date ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC))[1] AS module_modify_date,
               (array_agg(sql_handle ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC))[1] AS sql_handle,
               (array_agg(plan_handle ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC))[1] AS plan_handle,
               (array_agg(last_execution_time ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC))[1] AS last_execution_time,
               (array_agg(execution_count ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC))[1] AS execution_count,
               (array_agg(total_worker_time ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC))[1] AS total_worker_time,
               (array_agg(total_elapsed_time ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC))[1] AS total_elapsed_time,
               (array_agg(total_logical_reads ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC))[1] AS total_logical_reads,
               (array_agg(total_physical_reads ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC))[1] AS total_physical_reads,
               (array_agg(total_logical_writes ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC))[1] AS total_logical_writes,
               (array_agg(total_spills ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC))[1] AS total_spills,
               (array_agg(min_worker_time ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC))[1] AS min_worker_time,
               (array_agg(max_worker_time ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC))[1] AS max_worker_time,
               (array_agg(min_elapsed_time ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC))[1] AS min_elapsed_time,
               (array_agg(max_elapsed_time ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC))[1] AS max_elapsed_time,
               (array_agg(min_logical_reads ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC))[1] AS min_logical_reads,
               (array_agg(max_logical_reads ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC))[1] AS max_logical_reads,
               (array_agg(min_physical_reads ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC))[1] AS min_physical_reads,
               (array_agg(max_physical_reads ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC))[1] AS max_physical_reads,
               (array_agg(min_logical_writes ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC))[1] AS min_logical_writes,
               (array_agg(max_logical_writes ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC))[1] AS max_logical_writes,
               (array_agg(min_spills ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC))[1] AS min_spills,
               (array_agg(max_spills ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC))[1] AS max_spills,
               (array_agg(query_plan_xml_bytes ORDER BY collection_time DESC, coalesce(plan_handle, ''::text) DESC, coalesce(sql_handle, ''::text) DESC))[1] AS query_plan_xml_bytes
        FROM collect.procedure_stats
        WHERE collection_time >= @from AND collection_time < @to AND sample_interval_seconds IS DISTINCT FROM 0
        GROUP BY server_name, database_name, schema_name, object_name, date_trunc('hour', collection_time)
        """;

    /// <summary>
    /// The single store read shared by `procedure_stats_hourly`, the procedure plan keys and the oversized-plan count: a plain
    /// projection of `collect.procedure_stats` over the export window, with no GROUP BY, sort or key derivation. The
    /// `(query_plan_xml IS NULL)` and `(query_plan_xml_bytes IS NOT NULL)` booleans never read the XML content: `IS NULL` on a
    /// TOASTed column checks the null bitmap and does not detoast. Every rollup, key and count runs in DuckDB against the
    /// `procedure_stats_raw` table it loads (see <see cref="ProcedureStatsWindow"/>, <see cref="ProcedureStatsWindowCache"/>).
    /// </summary>
    public const string ProcedureStatsWindowSql = """
        /* darling-export:procedure_stats.window */
        SELECT server_name, database_name, schema_name, object_name, object_type, collection_time,
               sample_interval_seconds,
               delta_execution_count, delta_worker_time, delta_elapsed_time,
               delta_logical_reads, delta_logical_writes, delta_physical_reads, delta_spills,
               query_plan_digest, plan_handle, cached_time,
               module_modify_date, sql_handle, last_execution_time, execution_count,
               total_worker_time, total_elapsed_time, total_logical_reads, total_physical_reads, total_logical_writes, total_spills,
               min_worker_time, max_worker_time, min_elapsed_time, max_elapsed_time,
               min_logical_reads, max_logical_reads, min_physical_reads, max_physical_reads,
               min_logical_writes, max_logical_writes, min_spills, max_spills, query_plan_xml_bytes,
               (query_plan_xml IS NULL)            AS plan_xml_is_null,
               (query_plan_xml_bytes IS NOT NULL)  AS has_plan_xml_bytes
        FROM collect.procedure_stats
        WHERE collection_time >= @from AND collection_time < @to
        """;

    /// <summary>
    /// <see cref="ProcedureStatsHourlySql"/>'s rollup, run in DuckDB over the loaded `procedure_stats_raw` table. The raw read
    /// already applied the window predicate, so this re-applies only the `sample_interval_seconds IS DISTINCT FROM 0` filter.
    /// `CAST(sum(...) AS BIGINT)` is an exact integer sum over bigint deltas and raises on overflow rather than wrapping.
    /// </summary>
    public const string ProcedureStatsHourlyDuckDbSql = """
        SELECT * EXCLUDE (last_row), last_row.*
        FROM (
            SELECT server_name, database_name, schema_name, object_name, date_trunc('hour', collection_time) AS hour,
                   CAST(sum(delta_execution_count) AS BIGINT) AS execution_count_sum,
                   CAST(sum(delta_worker_time) AS BIGINT) AS worker_time_sum, min(delta_worker_time) AS worker_time_min, max(delta_worker_time) AS worker_time_max,
                   CAST(sum(delta_elapsed_time) AS BIGINT) AS elapsed_time_sum, min(delta_elapsed_time) AS elapsed_time_min, max(delta_elapsed_time) AS elapsed_time_max,
                   CAST(sum(delta_logical_reads) AS BIGINT) AS logical_reads_sum, CAST(sum(delta_logical_writes) AS BIGINT) AS logical_writes_sum,
                   CAST(sum(delta_physical_reads) AS BIGINT) AS physical_reads_sum, CAST(sum(delta_spills) AS BIGINT) AS spills_sum,
                   CAST(sum(sample_interval_seconds) AS BIGINT) AS sample_interval_seconds_sum, count(*) AS sample_count,
                   arg_max(struct_pack(object_type := object_type, cached_time := cached_time, module_modify_date := module_modify_date, sql_handle := sql_handle, plan_handle := plan_handle, last_execution_time := last_execution_time, execution_count := execution_count, total_worker_time := total_worker_time, total_elapsed_time := total_elapsed_time, total_logical_reads := total_logical_reads, total_physical_reads := total_physical_reads, total_logical_writes := total_logical_writes, total_spills := total_spills, min_worker_time := min_worker_time, max_worker_time := max_worker_time, min_elapsed_time := min_elapsed_time, max_elapsed_time := max_elapsed_time, min_logical_reads := min_logical_reads, max_logical_reads := max_logical_reads, min_physical_reads := min_physical_reads, max_physical_reads := max_physical_reads, min_logical_writes := min_logical_writes, max_logical_writes := max_logical_writes, min_spills := min_spills, max_spills := max_spills, query_plan_xml_bytes := query_plan_xml_bytes),
                           (collection_time, coalesce(plan_handle, ''), coalesce(sql_handle, ''))) AS last_row
            FROM procedure_stats_raw
            WHERE sample_interval_seconds IS DISTINCT FROM 0
            GROUP BY server_name, database_name, schema_name, object_name, date_trunc('hour', collection_time)
        )
        ORDER BY server_name, hour
        """;

    /// <summary>
    /// <see cref="ProcedurePlanKeySql"/>'s key, run in DuckDB over `procedure_stats_raw`: one row per distinct (server, database,
    /// schema, object, type, digest) tuple with first/last collection_time, which <see cref="ProcedurePlanExporter"/> groups into
    /// (object, shape) keys. `query_plan_digest` is a plain GROUP BY column, so no BLOB min() or collation concern applies.
    /// ORDER BY the key columns keeps the output order deterministic for the caller's first-in-order-wins read of the object type.
    /// Each row also carries the plan identity (`plan_handle`, `cached_time`) of one raw row of its (object, digest) group: the
    /// latest collection_time, then the smallest plan_handle (NULLs last), then the latest cached_time. `plan_handle` is the
    /// text form the store holds (`0x...`).
    /// </summary>
    public const string ProcedurePlanKeyDuckDbSql = """
        SELECT server_name, database_name, schema_name, object_name, object_type, query_plan_digest,
               first_seen, last_seen, plan_handle, cached_time
        FROM (
            SELECT server_name, database_name, schema_name, object_name, object_type, query_plan_digest,
                   min(collection_time) OVER (PARTITION BY server_name, database_name, schema_name, object_name, object_type, query_plan_digest) AS first_seen,
                   max(collection_time) OVER (PARTITION BY server_name, database_name, schema_name, object_name, object_type, query_plan_digest) AS last_seen,
                   plan_handle, cached_time,
                   row_number() OVER (
                       PARTITION BY server_name, database_name, schema_name, object_name, object_type, query_plan_digest
                       ORDER BY collection_time DESC, plan_handle ASC NULLS LAST, cached_time DESC NULLS LAST) AS pick
            FROM procedure_stats_raw
            WHERE query_plan_digest IS NOT NULL
        )
        WHERE pick = 1
        ORDER BY server_name, database_name, schema_name, object_name, object_type, query_plan_digest
        """;

    /// <summary>
    /// <see cref="ProcedurePlanOversizedCountSql"/>'s count, run in DuckDB over `procedure_stats_raw`. `plan_xml_is_null` and
    /// `has_plan_xml_bytes` are the booleans <see cref="ProcedureStatsWindowSql"/> projects in place of the XML.
    /// </summary>
    public const string ProcedurePlanOversizedCountDuckDbSql = """
        SELECT count(*)
        FROM procedure_stats_raw
        WHERE query_plan_digest IS NULL AND plan_xml_is_null AND has_plan_xml_bytes
        """;

    /// <summary>
    /// The window's distinct (server_name, query_plan_hash) keys, with a deterministic example digest per key (min(), not sorted
    /// output) and the first/last collection_time seen. Rows with a NULL plan hash or NULL plan digest have no plan to attach and
    /// are excluded. Keyed by plan hash because showplan XML differs on every compile, so digests barely repeat within a plan hash.
    /// Runs in DuckDB over `query_stats_raw`, the <see cref="QueryStatsWindowSql"/> read shared with query_stats_hourly and
    /// query_text. `min(query_plan_digest)` over BLOB compares as unsigned bytes. ORDER BY the key columns keeps the output order
    /// deterministic for the caller's first-row-wins merge. Plan-fetch gate: `executions` = sum(delta_execution_count) and
    /// `cpu_us` = sum(delta_worker_time), in microseconds. The deltas are 0 when the collector could not compute one, so a plan's
    /// first sample adds nothing, which can only delay its fetch by one sample.
    /// </summary>
    public const string PlanShapeKeyDuckDbSql = """
        SELECT server_name, query_plan_hash, min(collection_time) AS first_seen, max(collection_time) AS last_seen,
               min(query_plan_digest) AS example_digest,
               CAST(sum(coalesce(delta_execution_count, 0)) AS BIGINT) AS executions,
               CAST(sum(coalesce(delta_worker_time, 0)) AS BIGINT) AS cpu_us
        FROM query_stats_raw
        WHERE query_plan_digest IS NOT NULL AND query_plan_hash IS NOT NULL
        GROUP BY server_name, query_plan_hash
        ORDER BY server_name, query_plan_hash
        """;

    /// <summary>
    /// The window's distinct (server_name, database_name, query_hash) keys, with a deterministic example text digest per key
    /// and the first/last collection_time seen. Rows with a NULL query_text_digest are excluded. Runs in DuckDB over
    /// `query_stats_raw` (<see cref="QueryStatsWindowSql"/>) because a store-side GROUP BY for this key spills a large amount of
    /// temp. `min(query_text_digest)` over BLOB compares as unsigned bytes (see <see cref="PlanShapeKeyDuckDbSql"/>). ORDER BY
    /// the key columns keeps the output order deterministic for the caller's first-row-wins merge.
    /// </summary>
    public const string QueryTextKeyDuckDbSql = """
        SELECT server_name, database_name, query_hash, min(collection_time) AS first_seen, max(collection_time) AS last_seen,
               min(query_text_digest) AS example_digest
        FROM query_stats_raw
        WHERE query_text_digest IS NOT NULL
        GROUP BY server_name, database_name, query_hash
        ORDER BY server_name, database_name, query_hash
        """;

    /// <summary>
    /// Query Store's distinct (server_id, server_name, database_name, query_plan_hash) plan keys for the window. The
    /// collection_time bound is widened 2 hours past --to like <see cref="QueryStoreStatsRawSql"/> (a late snapshot of an
    /// interval that started just before --to can carry a key the window needs), and interval_start_time_utc gives the true
    /// boundary. example_database_name/example_plan_id are the smallest (database_name, plan_id) pair for the key, and resolve
    /// resolve one example plan through query_store_plan_map. server_id is kept for the plan_map lookup and never reaches the
    /// output file.
    /// </summary>
    public const string QueryStorePlanShapeKeySql = """
        /* darling-export:query_store_plan_shape.key */
        SELECT server_id, server_name, query_plan_hash, min(interval_start_time_utc) AS first_seen, max(interval_start_time_utc) AS last_seen,
               (array_agg(database_name ORDER BY database_name, plan_id))[1] AS example_database_name,
               (array_agg(plan_id ORDER BY database_name, plan_id))[1] AS example_plan_id
        FROM collect.query_store_stats
        WHERE collection_time >= @from AND collection_time < @to_plus_2h
              AND interval_start_time_utc >= @from AND interval_start_time_utc < @to
              AND query_plan_hash IS NOT NULL
        GROUP BY server_id, server_name, query_plan_hash
        """;

    /// <summary>
    /// The plan-key query, run in DuckDB over the loaded <c>query_store_raw</c> table (the rows of <see
    /// cref="QueryStoreStatsRawSql"/>, before dedup). The raw read already applied the window predicate, so this re-applies only
    /// the key queries' NOT NULL filter. `first(... ORDER BY database_name ASC NULLS LAST, plan_id ASC NULLS LAST)` reproduces
    /// PostgreSQL's `(array_agg(x ORDER BY database_name, plan_id))[1]` (both default to NULLS LAST, and DuckDB's `first()` returns the first value including NULL).
    /// The store's collation is libc 'C', so PostgreSQL text order equals DuckDB byte order and no collation-rank join is needed.
    /// AssertCCollationAsync is a hard precondition of this query. ORDER BY the key columns keeps the output order deterministic
    /// for the caller's first-row-wins merge. Plan-fetch gate: the collector re-fetches each interval 1-3 times as counters
    /// grow, so only the latest snapshot per interval is complete. `rn = 1` marks it, with the same partition as
    /// <see cref="BuildQueryStoreDedupSql"/>, and `executions` = sum(execution_count) and `cpu_us` = sum(avg_cpu_time_us *
    /// execution_count) sum over those rows only. The product is summed as HUGEINT and clamped to BIGINT. The other columns
    /// aggregate over every snapshot.
    /// </summary>
    public const string QueryStorePlanShapeKeyDuckDbSql = """
        SELECT server_id, server_name, query_plan_hash,
               min(interval_start_time_utc) AS first_seen, max(interval_start_time_utc) AS last_seen,
               first(database_name ORDER BY database_name ASC NULLS LAST, plan_id ASC NULLS LAST) AS example_database_name,
               first(plan_id ORDER BY database_name ASC NULLS LAST, plan_id ASC NULLS LAST) AS example_plan_id,
               CAST(coalesce(sum(coalesce(execution_count, 0)) FILTER (WHERE rn = 1), 0) AS BIGINT) AS executions,
               CAST(least(coalesce(sum(CAST(coalesce(avg_cpu_time_us, 0) AS HUGEINT) * CAST(coalesce(execution_count, 0) AS HUGEINT)) FILTER (WHERE rn = 1), 0),
                          CAST(9223372036854775807 AS HUGEINT)) AS BIGINT) AS cpu_us
        FROM (
            SELECT *,
                   row_number() OVER (
                       PARTITION BY server_name, database_name, query_id, plan_id,
                                    runtime_stats_interval_id, execution_type_desc, replica_role
                       ORDER BY collection_time DESC
                   ) AS rn
            FROM query_store_raw
            WHERE query_plan_hash IS NOT NULL
        )
        GROUP BY server_id, server_name, query_plan_hash
        ORDER BY server_id, server_name, query_plan_hash
        """;

    /// <summary>
    /// Query Store's distinct (server_name, database_name, query_hash) text keys for the window, with the same window rule as
    /// <see cref="QueryStorePlanShapeKeySql"/>. example_query_id is the smallest query_id for the key, and resolves one
    /// example text through query_store_text.
    /// </summary>
    public const string QueryStoreTextKeySql = """
        /* darling-export:query_store_text.key */
        SELECT server_id, server_name, database_name, query_hash, min(interval_start_time_utc) AS first_seen, max(interval_start_time_utc) AS last_seen,
               (array_agg(query_id ORDER BY query_id))[1] AS example_query_id
        FROM collect.query_store_stats
        WHERE collection_time >= @from AND collection_time < @to_plus_2h
              AND interval_start_time_utc >= @from AND interval_start_time_utc < @to
              AND query_hash IS NOT NULL
        GROUP BY server_id, server_name, database_name, query_hash
        """;

    /// <summary>
    /// The text-key query, run in DuckDB over <c>query_store_raw</c> (see <see cref="QueryStorePlanShapeKeyDuckDbSql"/>).
    /// `(array_agg(query_id ORDER BY query_id))[1]` equals `min(query_id)` under NULLS LAST: the smallest non-NULL id, or NULL
    /// only when every id in the group is NULL.
    /// </summary>
    public const string QueryStoreTextKeyDuckDbSql = """
        SELECT server_id, server_name, database_name, query_hash,
               min(interval_start_time_utc) AS first_seen, max(interval_start_time_utc) AS last_seen,
               min(query_id) AS example_query_id
        FROM query_store_raw
        WHERE query_hash IS NOT NULL
        GROUP BY server_id, server_name, database_name, query_hash
        ORDER BY server_id, server_name, database_name, query_hash
        """;

    /// <summary>
    /// The window's distinct (server_name, database_name, schema_name, object_name, object_type, query_plan_digest) keys from
    /// procedure_stats, with first/last collection_time. Rows with a NULL digest have no plan to attach and are excluded.
    /// Inline query_plan_xml rows are ignored: every current row resolves through query_plan_digest.
    /// </summary>
    public const string ProcedurePlanKeySql = """
        /* darling-export:procedure_plan.key */
        SELECT server_name, database_name, schema_name, object_name, object_type, query_plan_digest,
               min(collection_time) AS first_seen, max(collection_time) AS last_seen
        FROM collect.procedure_stats
        WHERE collection_time >= @from AND collection_time < @to AND query_plan_digest IS NOT NULL
        GROUP BY 1, 2, 3, 4, 5, 6
        """;

    /// <summary>
    /// Counts procedure_stats rows in the window that carry a size but no plan content at all: over Darling's
    /// plan-capture size cap. Reported on the procedure_plan manifest entry as OversizedPlanRows.
    /// </summary>
    public const string ProcedurePlanOversizedCountSql = """
        /* darling-export:procedure_plan.oversized_count */
        SELECT count(*)
        FROM collect.procedure_stats
        WHERE collection_time >= @from AND collection_time < @to
              AND query_plan_digest IS NULL AND query_plan_xml IS NULL AND query_plan_xml_bytes IS NOT NULL
        """;

    /// <summary>
    /// The collation guard: before the Query Store keys are computed in DuckDB, assert that the store's default collation is
    /// C/POSIX and that `collect.query_store_stats.database_name` has no column-level override. Otherwise PostgreSQL text order
    /// may differ from DuckDB byte order and the key derivation would pick the wrong example row.
    /// </summary>
    public const string DatabaseCollationCheckSql = """
        /* darling-export:collation_check */
        SELECT d.datcollate,
               (SELECT c.collation_name FROM information_schema.columns c
                WHERE c.table_schema = 'collect' AND c.table_name = 'query_store_stats'
                      AND c.column_name = 'database_name')
        FROM pg_database d WHERE d.datname = current_database()
        """;

    /// <summary>
    /// Fetches plan content for a batch of digests from a store that keeps it in <c>collect.query_plan_dim</c> alone (before the
    /// routed plan content layout). Content is query_plan_xml if not NULL, else the gzip bytes in query_plan_gz (decompressed in C#).
    /// </summary>
    public const string PlanDimBatchSql =
        "/* darling-export:plan_shape.content */ SELECT digest, query_plan_xml, query_plan_gz FROM collect.query_plan_dim WHERE digest = ANY(@digests)";

    /// <summary>
    /// True when the store holds plan content in the routed layout: <c>collect.plan_content</c> exists and
    /// <c>collect.query_plan_dim_seen</c> carries its <c>content_day</c> column. Run once per connection, it picks
    /// <see cref="PlanDimRoutedBatchSql"/> over <see cref="PlanDimBatchSql"/>. The other columns say whether the current user can
    /// SELECT every column the routed read needs, so a routed store whose user lacks a grant is an error, never a reason to read
    /// the legacy table. The check is per column (#11571): <c>has_any_column_privilege</c> would pass a login missing one of them.
    /// Columns are looked up in pg_attribute by number, so a table that lacks one answers false rather than raising.
    /// </summary>
    public const string PlanContentRoutedProbeSql = """
        /* darling-export:plan_shape.routed_probe */
        SELECT to_regclass('collect.plan_content') IS NOT NULL
               AND EXISTS (SELECT 1 FROM pg_attribute a
                           WHERE a.attrelid = to_regclass('collect.query_plan_dim_seen')
                                 AND a.attname = 'content_day' AND NOT a.attisdropped) AS routed,
               coalesce((SELECT count(*) = 2 AND bool_and(has_column_privilege(a.attrelid, a.attnum, 'SELECT'))
                         FROM pg_attribute a
                         WHERE a.attrelid = to_regclass('collect.query_plan_dim_seen')
                               AND a.attname IN ('digest', 'content_day') AND NOT a.attisdropped), false) AS can_read_seen,
               coalesce((SELECT count(*) = 4 AND bool_and(has_column_privilege(a.attrelid, a.attnum, 'SELECT'))
                         FROM pg_attribute a
                         WHERE a.attrelid = to_regclass('collect.plan_content')
                               AND a.attname IN ('digest', 'day', 'query_plan_xml', 'query_plan_gz') AND NOT a.attisdropped), false) AS can_read_content
        """;

    /// <summary>
    /// The routed twin of <see cref="PlanDimBatchSql"/>: one row per digest that has content, read where the digest's stamp
    /// routes it. A stamp with a <c>content_day</c> probes the one day partition of <c>collect.plan_content</c> that holds that
    /// day, so a superseded copy in an older partition is never read. A stamp with a NULL <c>content_day</c> (or no stamp) reads
    /// its <c>collect.query_plan_dim</c> row. A digest whose content is gone returns no row. The stamp join stays a
    /// <c>LEFT JOIN</c> and the content probe is an inner <c>JOIN LATERAL</c>. The Exporter does not reference the store
    /// project, so the form is written here after <c>PayloadDimensions.RoutedPlanContentLateral</c> with its LEFT JOIN LATERAL
    /// made inner.
    /// </summary>
    public const string PlanDimRoutedBatchSql = """
        /* darling-export:plan_shape.content */
        SELECT u.digest, c.query_plan_xml, c.query_plan_gz
        FROM unnest(@digests) AS u(digest)
        LEFT JOIN collect.query_plan_dim_seen AS s ON s.digest = u.digest
        JOIN LATERAL
        (
            SELECT x.query_plan_xml, x.query_plan_gz
            FROM
            (
                SELECT pc.query_plan_xml, pc.query_plan_gz FROM collect.plan_content AS pc
                WHERE s.content_day IS NOT NULL AND pc.digest = s.digest AND pc.day = s.content_day
                UNION ALL
                SELECT d.query_plan_xml, d.query_plan_gz FROM collect.query_plan_dim AS d
                WHERE s.content_day IS NULL AND d.digest = u.digest
            ) AS x
            LIMIT 1
            OFFSET 0
        ) AS c ON true
        """;

    /// <summary>Fetches query text content for a batch of digests.</summary>
    public const string QueryTextDimBatchSql =
        "/* darling-export:query_text.content */ SELECT digest, query_text FROM collect.query_text_dim WHERE digest = ANY(@digests)";

    /// <summary>
    /// The raw Query Store window select, minus server_id/collection_id/query_text/query_plan_text (query_text and
    /// query_plan_text are always NULL here, and collection_id/server_id are local to one store). server_id IS kept because
    /// DuckDB needs it to look up plan_map/text rows by (server_id, database_name, plan_id / query_id), and the dedup step drops
    /// it from the Parquet output. Filtered on collection_time (widened 2 hours past --to to catch a late final snapshot) and on
    /// interval_start_time_utc, the true boundary: an interval belongs to the window it STARTED in.
    /// </summary>
    public const string QueryStoreStatsRawSql = """
        /* darling-export:query_store_stats.window */
        SELECT server_id, server_name, database_name, query_id, plan_id, execution_type_desc,
               first_execution_time, last_execution_time, module_name, query_hash, execution_count,
               avg_duration_us, min_duration_us, max_duration_us, avg_cpu_time_us, min_cpu_time_us, max_cpu_time_us,
               avg_logical_io_reads, min_logical_io_reads, max_logical_io_reads,
               avg_logical_io_writes, min_logical_io_writes, max_logical_io_writes,
               avg_physical_io_reads, min_physical_io_reads, max_physical_io_reads,
               avg_clr_time_us, min_clr_time_us, max_clr_time_us, min_dop, max_dop,
               avg_query_max_used_memory, min_query_max_used_memory, max_query_max_used_memory,
               avg_rowcount, min_rowcount, max_rowcount,
               avg_num_physical_io_reads, min_num_physical_io_reads, max_num_physical_io_reads,
               avg_log_bytes_used, min_log_bytes_used, max_log_bytes_used,
               avg_tempdb_space_used, min_tempdb_space_used, max_tempdb_space_used,
               plan_type, plan_forcing_type, is_forced_plan, force_failure_count, last_force_failure_reason,
               compatibility_level, query_plan_hash, replica_role, runtime_stats_interval_id,
               interval_start_time_utc, interval_end_time_utc, collection_time
        FROM collect.query_store_stats
        WHERE collection_time >= @from AND collection_time < @to_plus_2h
              AND interval_start_time_utc >= @from AND interval_start_time_utc < @to
        """;

    /// <summary>
    /// The Query Store window read from the deduplicated table `collect.query_store_interval_wide` (V145: one row per interval
    /// identity, the latest snapshot). It has the columns of <see cref="QueryStoreStatsRawSql"/> (`QueryStoreWindow.RawColumns`)
    /// except `server_name`, which the table does not carry: it is NULL here and DuckDB fills it from
    /// <see cref="QueryStoreWideNamesSql"/>. Selected by the partition key `first_execution_time`, which lies in
    /// `[interval_start, interval_start + 1 h)`, so whole-hour `@from`/`@to` select exactly the window's rows. There is no
    /// `interval_start_time_utc` filter: the loader validates it in DuckDB and falls back to the raw read when a row is outside
    /// the window. Run in <see cref="QueryStoreWideReadSetupSql"/>'s transaction so the planner uses a bitmap heap scan.
    /// </summary>
    public const string QueryStoreStatsWideSql = """
        /* darling-export:query_store_stats.wide */
        SELECT server_id, CAST(NULL AS text) AS server_name, database_name, query_id, plan_id, execution_type_desc,
               first_execution_time, last_execution_time, module_name, query_hash, execution_count,
               avg_duration_us, min_duration_us, max_duration_us, avg_cpu_time_us, min_cpu_time_us, max_cpu_time_us,
               avg_logical_io_reads, min_logical_io_reads, max_logical_io_reads,
               avg_logical_io_writes, min_logical_io_writes, max_logical_io_writes,
               avg_physical_io_reads, min_physical_io_reads, max_physical_io_reads,
               avg_clr_time_us, min_clr_time_us, max_clr_time_us, min_dop, max_dop,
               avg_query_max_used_memory, min_query_max_used_memory, max_query_max_used_memory,
               avg_rowcount, min_rowcount, max_rowcount,
               avg_num_physical_io_reads, min_num_physical_io_reads, max_num_physical_io_reads,
               avg_log_bytes_used, min_log_bytes_used, max_log_bytes_used,
               avg_tempdb_space_used, min_tempdb_space_used, max_tempdb_space_used,
               plan_type, plan_forcing_type, is_forced_plan, force_failure_count, last_force_failure_reason,
               compatibility_level, query_plan_hash, replica_role, runtime_stats_interval_id,
               interval_start_time_utc, interval_end_time_utc, collection_time
        FROM collect.query_store_interval_wide
        WHERE first_execution_time >= @from AND first_execution_time < @to
        """;

    /// <summary>
    /// First statement of the wide read's transaction (<see cref="QueryStoreStatsWideSql"/>): read-only, and no plain index scan.
    /// The planner underestimates the rows of an hour and picks an index scan (one random page per row), which a bitmap heap
    /// scan beats by a wide margin. `SET LOCAL` ends with the transaction.
    /// </summary>
    public const string QueryStoreWideReadSetupSql = """
        /* darling-export:query_store_stats.wide.setup */
        SET TRANSACTION READ ONLY;
        SET LOCAL enable_indexscan = off
        """;

    /// <summary>Wide-read gate, step 1: do the three tables exist. One row, one boolean.</summary>
    public const string QueryStoreWideTablesExistSql = """
        /* darling-export:query_store_stats.wide.gate_tables */
        SELECT to_regclass('collect.query_store_interval_wide') IS NOT NULL
               AND to_regclass('collect.query_store_interval_wide_coverage') IS NOT NULL
               AND to_regclass('collect.query_store_interval_wide_pending') IS NOT NULL
        """;

    /// <summary>Wide-read gate: one row per server Darling's table claims to cover.</summary>
    public const string QueryStoreWideCoverageSql = """
        /* darling-export:query_store_stats.wide.gate_coverage */
        SELECT server_id, filled_since, applied_through
        FROM collect.query_store_interval_wide_coverage
        """;

    /// <summary>
    /// Wide-read gate: servers with a failed batch. Empty in steady state; capped, and a result as long as the cap is
    /// treated as "pending" whoever the rows belong to.
    /// </summary>
    public const string QueryStoreWidePendingSql = """
        /* darling-export:query_store_stats.wide.gate_pending */
        SELECT server_id
        FROM collect.query_store_interval_wide_pending
        LIMIT 1000
        """;

    /// <summary>
    /// `server_name` for the wide rows' servers. The wide table does not carry it, so it comes from the raw table, which the
    /// export login can read: one index probe per server on `idx_query_store_stats_time (server_id, collection_time)` within the
    /// raw read's collection_time bounds. The monitored-server registry is not read. A NULL name (no raw row in the bounds)
    /// makes the loader fall back to raw as `server_unmapped`.
    /// </summary>
    public const string QueryStoreWideNamesSql = """
        /* darling-export:query_store_stats.wide.names */
        SELECT s.server_id,
               (SELECT q.server_name FROM collect.query_store_stats q
                WHERE q.server_id = s.server_id AND q.collection_time >= @from AND q.collection_time < @to_plus_2h
                LIMIT 1) AS server_name
        FROM unnest(@ids) AS s(server_id)
        """;

    /// <summary>First statement of the names transaction: read-only. Unlike the wide read, the index scan stays on.</summary>
    public const string QueryStoreWideNamesSetupSql = """
        /* darling-export:query_store_stats.wide.names.setup */
        SET TRANSACTION READ ONLY
        """;

    /// <summary>
    /// The DuckDB dedup query over the raw window loaded by <see cref="QueryStoreStatsRawSql"/>: the collector re-fetches each
    /// 60-minute Query Store interval 1-3 times as counters grow, so only the snapshot with the greatest collection_time per
    /// (server_name, database_name, query_id, plan_id, runtime_stats_interval_id, execution_type_desc, replica_role) is complete.
    /// snapshot_count is how many snapshots collapsed into the row. The caller drops server_id before writing, and
    /// collection_time is renamed last_collection_time.
    /// </summary>
    public static string BuildQueryStoreDedupSql(string rawTable) => $"""
        /* darling-export:query_store_stats.dedup */
        SELECT * EXCLUDE (rn, collection_time),
               collection_time AS last_collection_time,
               count(*) OVER (
                   PARTITION BY server_name, database_name, query_id, plan_id,
                                runtime_stats_interval_id, execution_type_desc, replica_role
               ) AS snapshot_count
        FROM (
            SELECT *,
                   row_number() OVER (
                       PARTITION BY server_name, database_name, query_id, plan_id,
                                    runtime_stats_interval_id, execution_type_desc, replica_role
                       ORDER BY collection_time DESC
                   ) AS rn
            FROM {QuoteDuckIdentifier(rawTable)}
        )
        QUALIFY rn = 1
        """;

    private static string QuoteDuckIdentifier(string identifier) => "\"" + identifier.Replace("\"", "\"\"") + "\"";

    /// <summary>
    /// Looks up plan_map rows for a batch of (server_id, database_name, plan_id) triples by binding three parallel arrays and
    /// joining them with unnest. DimensionTableExporter sizes the batches.
    /// </summary>
    public const string QueryStorePlanMapBatchSql = """
        /* darling-export:query_store_plan_map.content */
        SELECT m.server_id, m.database_name, m.plan_id, m.digest, m.plan_hash
        FROM collect.query_store_plan_map m
        JOIN unnest(@sids::int4[], @dbs::text[], @pids::int8[]) AS k(sid, db, pid)
          ON m.server_id = k.sid AND m.database_name = k.db AND m.plan_id = k.pid
        """;

    /// <summary>
    /// Looks up query_store_text rows for a batch of (server_id, database_name, query_id)
    /// triples, same batching approach as the plan map lookup above.
    /// </summary>
    public const string QueryStoreTextBatchSql = """
        /* darling-export:query_store_text.content */
        SELECT t.server_id, t.database_name, t.query_id, t.query_sql_text, t.query_hash
        FROM collect.query_store_text t
        JOIN unnest(@sids::int4[], @dbs::text[], @qids::int8[]) AS k(sid, db, qid)
          ON t.server_id = k.sid AND t.database_name = k.db AND t.query_id = k.qid
        """;

    /// <summary>
    /// Batch primary-key fetch of the Postgres store's `pg_statement_text` dimension: probes `(server_id, queryid)` in an
    /// `unnest(...)` join like <see cref="QueryStoreTextBatchSql"/> and carries the tag so pg_stat_statements deltas can name it.
    /// `server_id` is kept so the caller can map back to `server_name` in DuckDB and never lands in the Parquet output.
    /// </summary>
    public const string PgStatementTextBatchSql = """
        /* darling-export:opt.pg_statement_text */
        SELECT t.server_id, t.queryid, t.query_text, t.first_seen, t.last_seen, t.own_entries::text AS own_entries
        FROM collect.pg_statement_text t
        JOIN unnest(@sids::int4[], @qids::int8[]) AS k(sid, qid)
          ON t.server_id = k.sid AND t.queryid = k.qid
        """;

    /// <summary>Returns the store-side SQL text for a table name from <see cref="ExportOptions.AllTables"/>. Dimension tables are built by <see cref="DimensionTableExporter"/>, not this path. For plan_shape and query_text the store read is the shared query_stats window read, and the key is built in DuckDB afterward.</summary>
    public static string BuildSelect(string table, IReadOnlyList<string>? rawColumns) => table switch
    {
        HourlyTables.QueryStatsHourly => QueryStatsHourlySql,
        HourlyTables.ProcedureStatsHourly => ProcedureStatsHourlySql, // test oracle only; see ProcedureStatsHourlyDuckDbSql

        QueryStoreTables.QueryStoreStats => QueryStoreStatsRawSql,
        DimensionTables.PlanShape or DimensionTables.QueryText => QueryStatsWindowSql,
        DimensionTables.ProcedurePlan => ProcedurePlanKeySql,
        _ => BuildRawSelect(table, rawColumns ?? throw new ArgumentNullException(nameof(rawColumns), $"Raw table '{table}' needs a discovered column list.")),
    };

    /// <summary>The time column a table's rows are ordered by in the Parquet output, after source_store, server_name.</summary>
    public static string TimeColumn(string table) => table switch
    {
        HourlyTables.QueryStatsHourly or HourlyTables.ProcedureStatsHourly => "hour",
        QueryStoreTables.QueryStoreStats => "interval_start_time_utc",
        DimensionTables.PlanShape or DimensionTables.QueryText or DimensionTables.ProcedurePlan => "last_seen",
        _ => "collection_time",
    };

    /// <summary>
    /// The information_schema query that discovers an optional table's exportable columns: schema-aware (bound by
    /// <c>@schema</c>/<c>@table</c>, unlike <see cref="RawColumnDiscoverySql"/>), in ordinal order. It excludes server_id and
    /// collection_id (store-local ids that never leave the store), identity columns, and columns whose default starts with
    /// <c>nextval(</c> (a store-local sequence). Target-side ids such as query_id, plan_id and queryid stay: they belong to the
    /// monitored server, not the store.
    /// </summary>
    public const string OptionalColumnDiscoverySql =
        "/* darling-export:opt.column_discovery */ SELECT column_name, data_type, udt_name FROM information_schema.columns " +
        "WHERE table_schema = @schema AND table_name = @table " +
        "AND column_name NOT IN ('server_id', 'collection_id') " +
        "AND is_identity <> 'YES' " +
        "AND (column_default IS NULL OR column_default NOT LIKE 'nextval(%') " +
        "ORDER BY ordinal_position";

    /// <summary>
    /// The discovery read for a table whose identity or serial columns are real keys (<see
    /// cref="OptionalTable.KeepIdentityColumns"/>): <see cref="OptionalColumnDiscoverySql"/> without the identity and serial
    /// filters. <c>server_id</c> and <c>collection_id</c> are still left out.
    /// </summary>
    public const string OptionalColumnDiscoveryKeepingIdentitySql =
        "/* darling-export:opt.column_discovery */ SELECT column_name, data_type, udt_name FROM information_schema.columns " +
        "WHERE table_schema = @schema AND table_name = @table " +
        "AND column_name NOT IN ('server_id', 'collection_id') " +
        "ORDER BY ordinal_position";

    /// <summary>The column discovery read for <paramref name="table"/>: it keeps identity columns only when the entry asks for them.</summary>
    public static string OptionalColumnDiscoverySqlFor(OptionalTable table) =>
        table.KeepIdentityColumns ? OptionalColumnDiscoveryKeepingIdentitySql : OptionalColumnDiscoverySql;

    /// <summary>
    /// The SELECT for an optional table: an explicit, ordinal-ordered column list (from <see cref="OptionalColumnDiscoverySql"/>),
    /// tagged so pg_stat_statements deltas can name the table, against <c><see cref="OptionalTable.Schema"/>.&lt;table&gt;</c>.
    /// A window table is filtered on its time column. A snapshot table (<see cref="OptionalTableKind.Snapshot"/>, for example
    /// <c>servers</c>) has no WHERE and is read whole. Never emits ORDER BY, GROUP BY or DISTINCT.
    /// </summary>
    public static string BuildOptionalSelect(OptionalTable table, IReadOnlyList<string> columns)
    {
        return BuildOptionalSelect(table, columns.Select(c => new DiscoveredColumn(c, string.Empty, string.Empty)).ToList(), policy: null);
    }

    /// <summary>
    /// The SELECT for an optional table with a column policy applied as a store-side projection. A null
    /// <paramref name="policy"/> gives the same SQL as the overload above. <c>Drop</c> leaves the column out. <c>KeepWhen</c>
    /// wraps it in <c>CASE WHEN &lt;predicate&gt; THEN left("c", N) END AS "c"</c> (just the column when there is no
    /// TruncateChars). <c>KeepOnly</c> keeps the discovered columns that are on the list, in discovery order, and ignores a list
    /// column that was not discovered.
    /// </summary>
    public static string BuildOptionalSelect(OptionalTable table, IReadOnlyList<DiscoveredColumn> columns, TablePolicy? policy)
    {
        if (ColumnPolicies.IsDenied($"{table.Schema}.{table.Name}"))
        {
            throw new InvalidOperationException($"denied table: {table.Schema}.{table.Name}");
        }

        if (columns.Count == 0)
        {
            throw new ArgumentException($"Optional table '{table.Name}' has no exportable columns.");
        }

        var projected = columns;

        if (policy?.KeepOnly is { } keepOnly)
        {
            var keepSet = new HashSet<string>(keepOnly, StringComparer.Ordinal);
            projected = columns.Where(c => keepSet.Contains(c.Name)).ToList();
        }

        var rulesByColumn = policy?.Rules.ToDictionary(r => r.Column, StringComparer.Ordinal)
            ?? new Dictionary<string, ColumnRule>(StringComparer.Ordinal);

        var projections = new List<string>();

        // A table with server_id but no server_name: discovery leaves server_id out, so the read looks the name up by
        // primary key in collect.servers. The outer column is fully qualified so it cannot bind to the subquery's own
        // server_id. NULL when the table's server_id is NULL or the server is gone.
        if (table.ResolveServerName && !projected.Any(c => string.Equals(c.Name, "server_name", StringComparison.Ordinal)))
        {
            projections.Add(
                $"(SELECT s.server_name FROM collect.servers AS s WHERE s.server_id = {table.Schema}.{QuoteIdentifier(table.Name)}.server_id) AS server_name");
        }

        foreach (var column in projected)
        {
            if (!rulesByColumn.TryGetValue(column.Name, out var rule))
            {
                projections.Add(QuoteIdentifier(column.Name));
                continue;
            }

            if (rule.Action == ColumnAction.Drop)
            {
                // A key-only change column is still read: it is hashed into the change key and left out of the Parquet file.
                if (table.Change?.KeyOnly?.Contains(column.Name, StringComparer.Ordinal) == true)
                {
                    projections.Add(QuoteIdentifier(column.Name));
                }

                continue;
            }

            // ColumnAction.KeepWhen
            var quoted = QuoteIdentifier(column.Name);
            if (rule.TruncateChars is { } truncateChars)
            {
                projections.Add($"CASE WHEN {rule.PredicateSql} THEN left({quoted}, {truncateChars}) END AS {quoted}");
            }
            else
            {
                projections.Add(quoted);
            }
        }

        if (projections.Count == 0)
        {
            throw new ArgumentException($"Optional table '{table.Name}' has no exportable columns after policy.");
        }

        var columnList = string.Join(", ", projections);
        var sql = $"/* darling-export:opt.{table.Name} */ SELECT {columnList} FROM {table.Schema}.{QuoteIdentifier(table.Name)}";

        if (table.Kind == OptionalTableKind.Window)
        {
            if (string.IsNullOrEmpty(table.TimeColumn))
            {
                throw new ArgumentException($"Optional table '{table.Name}' is a window table but has no TimeColumn.");
            }

            // A timestamptz column is compared with the bounds read as UTC, whatever the session TimeZone is. The CAST is
            // a no-op for the timestamp parameter and keeps the bound a timestamp when a literal stands in for it.
            var from = table.TimeColumnHasTimeZone ? "CAST(@from AS timestamp) AT TIME ZONE 'UTC'" : "@from";
            var to = table.TimeColumnHasTimeZone ? "CAST(@to AS timestamp) AT TIME ZONE 'UTC'" : "@to";
            sql += $" WHERE {table.TimeColumn} >= {from} AND {table.TimeColumn} < {to}";
        }

        return sql;
    }
}

/// <summary>One column discovered by <see cref="SqlBuilder.OptionalColumnDiscoverySql"/>: name, data_type and udt_name from information_schema.columns.</summary>
public sealed record DiscoveredColumn(string Name, string DataType, string UdtName);

