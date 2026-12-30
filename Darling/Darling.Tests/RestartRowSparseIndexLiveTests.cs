using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every test here reaches DARLING_TEST_PG only
   to CREATE and DROP its own database through ScratchPostgres, then works entirely inside it.

   #11955: a compressed batch of query_stats or procedure_stats with no restart row (sample_interval_seconds = 0) used to be decompressed whole to prove
   it, because the partial index that answers the restart rows names the column only in its predicate and TimescaleDB derives no per-batch entry from
   that. TimescaleSupport.ConvergeRestartRowSparseIndexAsync gives new compressed chunks a min/max entry on the column. Each test seeds two days: the
   older one has restart rows and is compressed before the setting, the newer one has none and is compressed after it. */
public sealed class RestartRowSparseIndexLiveTests
{
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB 2.27 or later) to run the live #11955 tests.";

    private const string QueryStatsSeed = @"
INSERT INTO collect.query_stats(collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, sql_handle, plan_handle,
    query_text, delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_logical_writes, delta_physical_reads, delta_rows,
    delta_spills, min_dop, max_dop, min_worker_time, max_worker_time, min_elapsed_time, max_elapsed_time, sample_interval_seconds)
SELECT $1 * 1000000 + s * 100000 + sl * 100 + h, $2::timestamp + sl * interval '5 minutes', s, 'srv' || s, 'Db' || (h % 3), '0xH' || lpad(h::text, 4, '0'), '0xP' || h,
       md5(random()::text), md5(random()::text), 'SELECT 1', 1 + (random() * 50)::int, (random() * 1000000)::bigint, (random() * 3000000)::bigint,
       (random() * 100000)::bigint, 0, 1, 10, 0, 1, 4, 10, 20, 30, 40,
       CASE WHEN $3 AND sl = 0 THEN 0 ELSE 300 END
FROM generate_series(1, 2) s, generate_series(0, 287) sl, generate_series(1, 40) h";

    private const string ProcedureStatsSeed = @"
INSERT INTO collect.procedure_stats(collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, object_type,
    execution_count, delta_execution_count, sample_interval_seconds)
SELECT $1 * 1000000 + s * 100000 + sl * 100 + h, $2::timestamp + sl * interval '5 minutes', s, 'srv' || s, 'Db' || (h % 3), 'dbo', 'usp_' || h, 'P',
       (random() * 100000)::bigint, 1 + (random() * 50)::int, CASE WHEN $3 AND sl = 0 THEN 0 ELSE 300 END
FROM generate_series(1, 2) s, generate_series(0, 287) sl, generate_series(1, 40) h";

    [Fact]
    public Task QueryStats_NewChunkSkipsBatchesWithNoRestartRow_AndTheRowsStayTheSame() =>
        RunAsync("query_stats", QueryStatsSeed, IntervalRollupRestartRows.QueryStatsRestartRowsSql);

    [Fact]
    public Task ProcedureStats_NewChunkSkipsBatchesWithNoRestartRow_AndTheRowsStayTheSame() =>
        RunAsync("procedure_stats", ProcedureStatsSeed, IntervalRollupRestartRows.ProcedureStatsRestartRowsSql);

    /// <summary>#14024: a store whose procedure_stats compresses by time gets the name order and keeps its sparse entries at the first pass, the second pass
    /// leaves the settings row alone, and the chunk compressed before it keeps its order and its rows.</summary>
    [Fact]
    public async Task ProcedureStatsInTimeOrder_GetsTheNameOrderOnce_AndTheOldChunkStaysReadable()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        Assert.SkipUnless(scratch.TimescaleEnabled, "TimescaleDB is not enabled on this cluster.");
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var version = await TimescaleSupport.ReadTimescaleVersionAsync(connection, null, ct);
        Assert.SkipWhen(version is null || version < TimescaleSupport.RestartRowSparseIndexMinVersion, "The sparse_index setting needs TimescaleDB 2.27 or later.");
        await ScratchPostgres.StopSchedulerAsync(connection, ct);
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        await ExecAsync(connection, "ALTER TABLE collect.procedure_stats SET (timescaledb.compress, timescaledb.compress_segmentby = 'server_id', "
            + $"timescaledb.compress_orderby = 'collection_time DESC', timescaledb.sparse_index = '{TimescaleSupport.ProcedureStatsSparseIndex}')", ct);
        await ExecAsync(connection, ProcedureStatsSeed, ct, 1L, DateTime.SpecifyKind(LiveClock.Now().Date.AddDays(-5), DateTimeKind.Unspecified), true);
        var chunk = (await ChunksAsync(connection, "procedure_stats", ct))[0].Qualified;
        await ExecAsync(connection, $"SELECT compress_chunk('{chunk}')", ct);
        const string rowHash = "SELECT count(*) || ':' || md5(string_agg(t::text, '|' ORDER BY t.collection_id)) FROM collect.procedure_stats AS t";
        var rows = await TextAsync(connection, rowHash, ct);
        var oldChunk = await TextAsync(connection, SettingsSql, ct, chunk);

        await TimescaleSupport.ApplyCompressionPolicyAsync(connection, null, ct);

        var settings = await TextAsync(connection, SettingsSql, ct, "collect.procedure_stats");
        Assert.Contains("{object_name,collection_time}", settings, StringComparison.Ordinal);
        Assert.Contains("minmax:\"sample_interval_seconds\"", await EntriesAsync(connection, "collect.procedure_stats", ct));
        Assert.Contains("bloom:\"database_name\"", await EntriesAsync(connection, "collect.procedure_stats", ct));

        await TimescaleSupport.ApplyCompressionPolicyAsync(connection, null, ct);

        Assert.Equal(settings, await TextAsync(connection, SettingsSql, ct, "collect.procedure_stats"));
        Assert.Contains("{collection_time}", oldChunk, StringComparison.Ordinal);
        Assert.Equal(oldChunk, await TextAsync(connection, SettingsSql, ct, chunk));
        Assert.Equal(rows, await TextAsync(connection, rowHash, ct));
    }

    /// <summary>#14120: a store that has the restart-row entry gets the bloom on query_text_digest at the next pass, once. The all-servers text search
    /// then skips the batches of a newly compressed chunk that hold none of its texts, and lists the same rows.</summary>
    [Fact]
    public async Task QueryStatsWithTheRestartRowEntry_GetsTheDigestBloomOnce_AndTheTextSearchSkipsBatches()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        Assert.SkipUnless(scratch.TimescaleEnabled, "TimescaleDB is not enabled on this cluster.");
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var version = await TimescaleSupport.ReadTimescaleVersionAsync(connection, null, ct);
        Assert.SkipWhen(version is null || version < TimescaleSupport.RestartRowSparseIndexMinVersion, "The sparse_index setting needs TimescaleDB 2.27 or later.");
        await ScratchPostgres.StopSchedulerAsync(connection, ct);
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        await ExecAsync(connection, "SELECT set_chunk_time_interval('collect.query_stats', interval '1 day')", ct);
        await ExecAsync(connection, "ALTER TABLE collect.query_stats SET (timescaledb.compress, timescaledb.compress_segmentby = 'server_id', "
            + "timescaledb.compress_orderby = 'query_hash, collection_time DESC', "
            + "timescaledb.sparse_index = 'minmax(sample_interval_seconds), bloom(query_hash, collection_time)')", ct);
        await ExecAsync(connection, "SET search_path = " + PgSchemaGenerator.SearchPath, ct);
        await ExecAsync(connection, "INSERT INTO collect.servers (server_id, server_name) VALUES (1, 'srv1'), (2, 'srv2')", ct);
        await ExecAsync(connection, "INSERT INTO collect.query_text_dim (digest, query_text, last_seen) SELECT sha256(('text ' || h)::bytea), 'SELECT ' || h, timezone('UTC', now()) FROM generate_series(1, 40) h", ct);

        var older = DateTime.SpecifyKind(LiveClock.Now().Date.AddDays(-3), DateTimeKind.Unspecified);
        var newer = older.AddDays(1);
        await ExecAsync(connection, QueryStatsSeed, ct, 1L, older, false);
        await ExecAsync(connection, QueryStatsSeed, ct, 2L, newer, false);
        await ExecAsync(connection, "UPDATE collect.query_stats SET query_text_digest = sha256(('text ' || right(query_hash, 4)::int)::bytea)", ct);
        var chunks = await ChunksAsync(connection, "query_stats", ct);
        Assert.Equal(2, chunks.Count);
        var wanted = new[] { "text 7", "text 23", "absent 1", "absent 2", "absent 3" };
        var rows = await SearchRowsAsync(connection, wanted, older, ct);
        Assert.Equal(4, rows.Count);

        await ExecAsync(connection, $"SELECT compress_chunk('{chunks[0].Qualified}')", ct);
        await TimescaleSupport.ApplyCompressionPolicyAsync(connection, null, ct);
        var settings = await TextAsync(connection, SettingsSql, ct, "collect.query_stats");
        await TimescaleSupport.ApplyCompressionPolicyAsync(connection, null, ct);
        Assert.Equal(settings, await TextAsync(connection, SettingsSql, ct, "collect.query_stats"));
        await ExecAsync(connection, $"SELECT compress_chunk('{chunks[1].Qualified}')", ct);
        await ExecAsync(connection, "ANALYZE collect.query_stats", ct);

        using var plan = await SearchPlanAsync(connection, new[] { "absent 1", "absent 2", "absent 3" }, older, ct);
        var olderScan = ScanOf(plan.RootElement[0].GetProperty("Plan"), chunks[0].Name);
        var newerScan = ScanOf(plan.RootElement[0].GetProperty("Plan"), chunks[1].Name);
        Assert.Equal(23040, olderScan.Removed);
        Assert.InRange(newerScan.Removed, 0, 23040 / 4);
        Assert.Equal(rows, await SearchRowsAsync(connection, wanted, older, ct));

        var entries = await EntriesAsync(connection, chunks[1].Qualified, ct);
        Assert.Contains("minmax:\"sample_interval_seconds\"", entries);
        Assert.Contains("bloom:[\"collection_time\", \"query_hash\"]", entries);
    }

    /// <summary>The all-servers text search's sample read over the two seeded days, by the digests of <paramref name="texts"/>.</summary>
    private static NpgsqlCommand SearchCommand(NpgsqlConnection connection, string prefix, string[] texts, DateTime from)
    {
        var command = new NpgsqlCommand(prefix + DarlingMcpFindQueriesByTextTools.PlanCacheAllServersProbeSql, connection) { CommandTimeout = 300 };
        command.Parameters.AddWithValue(texts.Select(t => System.Security.Cryptography.SHA256.HashData(System.Text.Encoding.UTF8.GetBytes(t))).ToArray());
        command.Parameters.AddWithValue(50);
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, from);
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, from.AddDays(2));
        command.Parameters.AddWithValue(Array.Empty<int>());
        command.Parameters.AddWithValue(Array.Empty<string>());
        command.Parameters.AddWithValue(Array.Empty<string>());
        return command;
    }

    private static async Task<List<string>> SearchRowsAsync(NpgsqlConnection connection, string[] texts, DateTime from, CancellationToken ct)
    {
        var rows = new List<string>();
        await using var command = SearchCommand(connection, "", texts, from);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add($"{reader.GetInt32(0)}|{reader.GetString(1)}|{reader.GetString(2)}|{reader.GetDateTime(3):O}|{reader.GetString(4)}");
        }

        return rows;
    }

    private static async Task<JsonDocument> SearchPlanAsync(NpgsqlConnection connection, string[] texts, DateTime from, CancellationToken ct)
    {
        await using var command = SearchCommand(connection, "EXPLAIN (ANALYZE, FORMAT JSON) ", texts, from);
        return JsonDocument.Parse((string)(await command.ExecuteScalarAsync(ct))!);
    }

    /// <summary>A relation's compression order, with the version of its settings row: any later ALTER writes a new one.</summary>
    private const string SettingsSql =
        "SELECT cs.orderby::text || ' xmin ' || cs.xmin::text || ' ctid ' || cs.ctid::text FROM _timescaledb_catalog.compression_settings AS cs WHERE cs.relid = $1::regclass";

    private static async Task<string> TextAsync(NpgsqlConnection connection, string sql, CancellationToken ct, params object[] parameters)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 300 };
        foreach (var parameter in parameters)
        {
            command.Parameters.AddWithValue(parameter);
        }

        return (string)(await command.ExecuteScalarAsync(ct))!;
    }

    private static async Task RunAsync(string table, string seed, string armSql)
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        Assert.SkipUnless(scratch.TimescaleEnabled, "TimescaleDB is not enabled on this cluster.");
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            var version = await TimescaleSupport.ReadTimescaleVersionAsync(connection, null, ct);
            Assert.SkipWhen(version is null || version < TimescaleSupport.RestartRowSparseIndexMinVersion, "The sparse_index setting needs TimescaleDB 2.27 or later.");
            await ScratchPostgres.StopSchedulerAsync(connection, ct);
            await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
            await ExecAsync(connection, $"SELECT set_chunk_time_interval('collect.{table}', interval '1 day')", ct);
            await ExecAsync(connection, TimescaleSupport.EnableCompressionSql("collect." + table), ct);

            /* The indexes the start path builds: TimescaleDB derives the entries a chunk carries by default from them, and the explicit list
               must name each of those again or the newer chunk loses it. */
            foreach (var statement in PgTableTuning.Statements.Where(s => s.StartsWith("CREATE INDEX", StringComparison.Ordinal) && s.Contains($"collect.{table} ", StringComparison.Ordinal)))
            {
                await ExecAsync(connection, statement, ct);
            }

            var older = DateTime.SpecifyKind(LiveClock.Now().Date.AddDays(-5), DateTimeKind.Unspecified);
            var newer = older.AddDays(1);
            await ExecAsync(connection, seed, ct, 1L, older, true);
            await ExecAsync(connection, seed, ct, 2L, newer, false);
            var chunks = await ChunksAsync(connection, table, ct);
            Assert.Equal(2, chunks.Count);

            /* The older day compresses under the settings the store has today. */
            await ExecAsync(connection, $"SELECT compress_chunk('{chunks[0].Qualified}')", ct);
            Assert.Equal(1, await TimescaleSupport.ConvergeRestartRowSparseIndexAsync(connection, null, ct));
            Assert.Equal(0, await TimescaleSupport.ConvergeRestartRowSparseIndexAsync(connection, null, ct));
            await ExecAsync(connection, $"SELECT compress_chunk('{chunks[1].Qualified}')", ct);
            await ExecAsync(connection, $"ANALYZE collect.{table}", ct);

            var olderEntries = await EntriesAsync(connection, chunks[0].Qualified, ct);
            var newerEntries = await EntriesAsync(connection, chunks[1].Qualified, ct);
            Assert.DoesNotContain(olderEntries, e => e.StartsWith("minmax:\"sample_interval_seconds\"", StringComparison.Ordinal));
            Assert.Contains("minmax:\"sample_interval_seconds\"", newerEntries);
            var lost = olderEntries.Except(newerEntries).ToList();
            Assert.True(lost.Count == 0, $"the newer chunk lost sparse entries the older one had: {string.Join(", ", lost)}. Older: {string.Join(", ", olderEntries)}. Newer: {string.Join(", ", newerEntries)}");

            /* The rows the restart read returns, compressed and then uncompressed. */
            var from = older;
            var to = newer.AddDays(1);
            var compressedRows = await RowsAsync(connection, armSql, from, to, ct);
            Assert.NotEmpty(compressedRows);
            var plan = await PlanAsync(connection, armSql, from, to, ct);
            var olderScan = ScanOf(plan.RootElement[0].GetProperty("Plan"), chunks[0].Name);
            var newerScan = ScanOf(plan.RootElement[0].GetProperty("Plan"), chunks[1].Name);
            Assert.True(olderScan.Removed > 0, $"the older chunk, with no entry, is decompressed and filtered (removed {olderScan.Removed})");
            Assert.Equal(0, newerScan.Removed);
            Assert.Equal(0, newerScan.Rows);

            await ExecAsync(connection, $"SELECT decompress_chunk('{chunks[0].Qualified}'), decompress_chunk('{chunks[1].Qualified}')", ct);
            Assert.Equal(await RowsAsync(connection, armSql, from, to, ct), compressedRows);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => { });
        }
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct, params object[] parameters)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 600 };
        foreach (var value in parameters)
        {
            command.Parameters.AddWithValue(value);
        }

        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<List<(string Qualified, string Name)>> ChunksAsync(NpgsqlConnection connection, string table, CancellationToken ct)
    {
        var chunks = new List<(string, string)>();
        await using var command = new NpgsqlCommand(
            "SELECT format('%I.%I', chunk_schema, chunk_name), chunk_name FROM timescaledb_information.chunks WHERE hypertable_schema = 'collect' AND hypertable_name = $1 ORDER BY range_start", connection);
        command.Parameters.AddWithValue(table);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            chunks.Add((reader.GetString(0), reader.GetString(1)));
        }

        return chunks;
    }

    /// <summary>The sparse entries a chunk was compressed with, as <c>type:column</c> (the pair bloom's column is an array).</summary>
    private static async Task<List<string>> EntriesAsync(NpgsqlConnection connection, string chunk, CancellationToken ct)
    {
        var entries = new List<string>();
        await using var command = new NpgsqlCommand(
            "SELECT (e->>'type') || ':' || (e->'column')::text FROM _timescaledb_catalog.compression_settings AS cs CROSS JOIN LATERAL jsonb_array_elements(cs.index) AS e WHERE cs.relid = $1::regclass ORDER BY 1", connection);
        command.Parameters.AddWithValue(chunk);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            entries.Add(reader.GetString(0));
        }

        return entries;
    }

    private static async Task<List<string>> RowsAsync(NpgsqlConnection connection, string sql, DateTime from, DateTime to, CancellationToken ct)
    {
        var rows = new List<string>();
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 300 };
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, from);
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, to);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(string.Join("|", Enumerable.Range(0, reader.FieldCount).Select(i => reader.IsDBNull(i) ? "<null>" : Convert.ToString(reader.GetValue(i), System.Globalization.CultureInfo.InvariantCulture))));
        }

        rows.Sort(StringComparer.Ordinal);
        return rows;
    }

    private static async Task<JsonDocument> PlanAsync(NpgsqlConnection connection, string sql, DateTime from, DateTime to, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("EXPLAIN (ANALYZE, FORMAT JSON) " + sql, connection) { CommandTimeout = 300 };
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, from);
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, to);
        return JsonDocument.Parse((string)(await command.ExecuteScalarAsync(ct))!);
    }

    /// <summary>The rows the chunk's columnar scan returned (rows times loops) and the rows its filter removed after decompressing.</summary>
    private static (double Rows, double Removed) ScanOf(JsonElement node, string chunk)
    {
        double rows = 0;
        double removed = 0;
        if (node.TryGetProperty("Relation Name", out var relation) && relation.GetString() == chunk
            && node.TryGetProperty("Custom Plan Provider", out var provider) && provider.GetString() == "ColumnarScan")
        {
            rows += node.GetProperty("Actual Rows").GetDouble() * node.GetProperty("Actual Loops").GetDouble();
            removed += node.TryGetProperty("Rows Removed by Filter", out var r) ? r.GetDouble() : 0;
        }

        if (node.TryGetProperty("Plans", out var children))
        {
            foreach (var child in children.EnumerateArray())
            {
                var (childRows, childRemoved) = ScanOf(child, chunk);
                rows += childRows;
                removed += childRemoved;
            }
        }

        return (rows, removed);
    }
}
