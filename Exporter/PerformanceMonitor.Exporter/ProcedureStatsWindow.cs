using System.Data;
using DuckDB.NET.Data;
using Npgsql;
using NpgsqlTypes;

namespace PerformanceMonitor.Exporter;

/// <summary>
/// One export window's <c>collect.procedure_stats</c> rows in a DuckDB temp file, ONE store read shared by the hourly output, the
/// plan keys and the oversized-plan count. The <see cref="SqlBuilder"/> statements for those remain only as test oracles. Like
/// <see cref="QueryStatsWindow"/>, aggregation happens afterward. Only the plan columns' nullness is projected: <c>IS NULL</c>
/// reads the null bitmap without detoasting.
/// </summary>
public static class ProcedureStatsWindow
{
    /// <summary>Column names of the raw `collect.procedure_stats` select, in the same order <see cref="SqlBuilder.ProcedureStatsWindowSql"/> lists them.</summary>
    public static readonly string[] RawColumns =
    [
        "server_name", "database_name", "schema_name", "object_name", "object_type", "collection_time",
        "sample_interval_seconds",
        "delta_execution_count", "delta_worker_time", "delta_elapsed_time",
        "delta_logical_reads", "delta_logical_writes", "delta_physical_reads", "delta_spills",
        "query_plan_digest", "plan_handle", "cached_time",
        // DMV attributes, carried into procedure_stats_hourly as the value of the hour's last counted sample.
        "module_modify_date", "sql_handle", "last_execution_time", "execution_count", "total_worker_time",
        "total_elapsed_time", "total_logical_reads", "total_physical_reads", "total_logical_writes", "total_spills",
        "min_worker_time", "max_worker_time", "min_elapsed_time", "max_elapsed_time", "min_logical_reads",
        "max_logical_reads", "min_physical_reads", "max_physical_reads", "min_logical_writes", "max_logical_writes",
        "min_spills", "max_spills", "query_plan_xml_bytes",
        "plan_xml_is_null", "has_plan_xml_bytes",
    ];

    private static readonly Dictionary<string, string> RawColumnTypes = new()
    {
        ["server_name"] = "VARCHAR",
        ["database_name"] = "VARCHAR",
        ["schema_name"] = "VARCHAR",
        ["object_name"] = "VARCHAR",
        ["object_type"] = "VARCHAR",
        ["collection_time"] = "TIMESTAMP",
        ["sample_interval_seconds"] = "INTEGER",
        ["delta_execution_count"] = "BIGINT",
        ["delta_worker_time"] = "BIGINT",
        ["delta_elapsed_time"] = "BIGINT",
        ["delta_logical_reads"] = "BIGINT",
        ["delta_logical_writes"] = "BIGINT",
        ["delta_physical_reads"] = "BIGINT",
        ["delta_spills"] = "BIGINT",
        ["query_plan_digest"] = "BLOB",
        ["plan_handle"] = "VARCHAR",
        ["cached_time"] = "TIMESTAMP",
        ["module_modify_date"] = "TIMESTAMP",
        ["sql_handle"] = "VARCHAR",
        ["last_execution_time"] = "TIMESTAMP",
        ["execution_count"] = "BIGINT",
        ["total_worker_time"] = "BIGINT",
        ["total_elapsed_time"] = "BIGINT",
        ["total_logical_reads"] = "BIGINT",
        ["total_physical_reads"] = "BIGINT",
        ["total_logical_writes"] = "BIGINT",
        ["total_spills"] = "BIGINT",
        ["min_worker_time"] = "BIGINT",
        ["max_worker_time"] = "BIGINT",
        ["min_elapsed_time"] = "BIGINT",
        ["max_elapsed_time"] = "BIGINT",
        ["min_logical_reads"] = "BIGINT",
        ["max_logical_reads"] = "BIGINT",
        ["min_physical_reads"] = "BIGINT",
        ["max_physical_reads"] = "BIGINT",
        ["min_logical_writes"] = "BIGINT",
        ["max_logical_writes"] = "BIGINT",
        ["min_spills"] = "BIGINT",
        ["max_spills"] = "BIGINT",
        ["query_plan_xml_bytes"] = "BIGINT",
        ["plan_xml_is_null"] = "BOOLEAN",
        ["has_plan_xml_bytes"] = "BOOLEAN",
    };

    internal static string DuckDbTypeFor(string column) => RawColumnTypes[column];

    /// <summary>
    /// Streams the raw window into <c>procedure_stats_raw</c> in a new DuckDB temp file that the caller owns and deletes.
    /// No <see cref="QueryStoreWindow.AssertCCollationAsync"/>: nothing downstream does min/max/sort over text (the only case where
    /// PostgreSQL collation order could disagree with DuckDB byte order), just aggregates and equality GROUP BY.
    /// </summary>
    public static async Task<string> BuildRawWindowFileAsync(
        NpgsqlConnectionStringBuilder connectionStringBuilder, ExportOptions options, CancellationToken ct)
    {
        var tempDbPath = Path.Combine(Path.GetTempPath(), $"darling-export-psw-{Guid.NewGuid():N}.duckdb");

        // The chunk guard is now a run-level pre-flight in ExportRunner.RunChunkGuardPreflightAsync, run before this
        // or any other core table's read.
        await using var pgConnection = await StoreConnectionFactory.OpenAsync(connectionStringBuilder, ct).ConfigureAwait(false);

        await using var command = new NpgsqlCommand(SqlBuilder.ProcedureStatsWindowSql, pgConnection);
        command.Parameters.Add(new NpgsqlParameter("from", NpgsqlDbType.Timestamp)
        {
            Value = DateTime.SpecifyKind(options.FromUtc, DateTimeKind.Unspecified),
        });
        command.Parameters.Add(new NpgsqlParameter("to", NpgsqlDbType.Timestamp)
        {
            Value = DateTime.SpecifyKind(options.ToUtc, DateTimeKind.Unspecified),
        });

        await using var reader = await command.ExecuteReaderAsync(RawWindowAppender.Behavior, ct).ConfigureAwait(false);

        // An in-memory window database (see DuckDbSession.CreateWindowDatabase), opened by every consumer with this path.
        try
        {
            using var duckConnection = DuckDbSession.CreateWindowDatabase(tempDbPath, options.ToUtc - options.FromUtc);

            var columnDefs = string.Join(", ", RawColumns.Select(c => $"\"{c}\" {DuckDbTypeFor(c)}"));
            using (var createCommand = duckConnection.CreateCommand())
            {
                createCommand.CommandText = $"CREATE TABLE procedure_stats_raw ({columnDefs})";
                createCommand.ExecuteNonQuery();
            }

            await RawWindowAppender.AppendAllAsync(reader, duckConnection, "procedure_stats_raw",
                RawColumns.Select(DuckDbTypeFor).ToArray(), ct).ConfigureAwait(false);
        }
        catch
        {
            // The window is held in memory until deleted, and the cache only owns it once this returns.
            TryDeleteTempFile(tempDbPath);
            throw;
        }

        return tempDbPath;
    }

    public static void TryDeleteTempFile(string tempDbPath) => DuckDbSession.DeleteTempDatabase(tempDbPath);
}
