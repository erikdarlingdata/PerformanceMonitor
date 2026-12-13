/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11356: <c>ux_query_stats_host_hourly</c> is widened in place with the columns the query facts read of the hourly host rollup, so the read of the
/// rollup's middle hours is an Index Only Scan. The swap builds the wide copy beside the narrow index, drops the narrow one and renames, and a stop at
/// any step is finished or cleaned up by the next start. The planner's choice at a field's size is measured in the PR's lab and timing harness, not here: a
/// test store of tens of thousands of rows plans a sequential scan whatever the indexes, so the plan test turns the other scans off to ask the one
/// question the index answers, which is whether it covers the statement.
/// </summary>
/* #1776 own-store: every test mints its own scratch database through ScratchPostgres and works entirely inside it. */
public sealed class QueryStatsHostHourlyWideIndexLiveTests
{
    private const int ServerId = 11356;
    private const string Table = "collect.query_stats_host_hourly";
    private const string FinalName = "collect.ux_query_stats_host_hourly";
    private const string TemporaryName = "collect.ux_query_stats_host_hourly_wide";

    /// <summary>A whole hour that the seeded rollup ends before. Fixed, so the seeded hours do not move with the hour the test runs.</summary>
    internal static readonly DateTime Anchor = new(2026, 9, 15, 0, 0, 0, DateTimeKind.Unspecified);

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static NpgsqlParameter P(NpgsqlDbType type, object? value) => new() { NpgsqlDbType = type, Value = value ?? DBNull.Value };

    internal static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct, params NpgsqlParameter[] parameters)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 600 };
        command.Parameters.AddRange(parameters);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<T> ScalarAsync<T>(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        var value = await command.ExecuteScalarAsync(ct);
        return value is null or DBNull ? default! : (T)value;
    }

    internal static async Task<(ScratchPostgres Scratch, NpgsqlConnection Connection)> OpenAsync(CancellationToken ct)
    {
        var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await ExecAsync(connection, "SET search_path = " + PgSchemaGenerator.SearchPath, ct);
        return (scratch, connection);
    }

    /// <summary>
    /// The rollup rows of one server: <paramref name="hours"/> whole hours ending at <see cref="Anchor"/>, <paramref name="keys"/> keys each. A fourth of the keys
    /// have no host object, so the NULL half of <c>NULLS NOT DISTINCT</c> is in the data.
    /// </summary>
    internal static Task SeedRollupAsync(NpgsqlConnection connection, int hours, int keys, CancellationToken ct) =>
        ExecAsync(connection, @"
INSERT INTO collect.query_stats_host_hourly
    (server_id, bucket, database_name, query_hash, host_object_name, raw_rows, total_spills, max_dop, total_executions, total_cpu_us,
     total_elapsed_us, total_reads)
SELECT $1, $2::timestamp - make_interval(hours => h), 'db' || (k % 5), 'q' || lpad(k::text, 6, '0'),
       CASE WHEN k % 4 = 0 THEN NULL ELSE 'proc' || (k % 50) END,
       1 + (k % 3), (k * h) % 7, (k + h) % 9, k + h, (k + h) * 10,
       (k + h) * 25 + k, ((k * h) % 1000) + k
FROM generate_series(1, $3) AS h, generate_series(1, $4) AS k", ct,
            P(NpgsqlDbType.Integer, ServerId), P(NpgsqlDbType.Timestamp, Anchor), P(NpgsqlDbType.Integer, hours), P(NpgsqlDbType.Integer, keys));

    /// <summary>The window of the query facts read: 168 hours ending half an hour before <see cref="Anchor"/>, with the whole hours between as the rollup's middle.</summary>
    internal static readonly (DateTime Start, DateTime End, DateTime MidStart, DateTime MidEnd) Window =
        (Anchor.AddDays(-7).AddMinutes(30), Anchor.AddMinutes(-30), Anchor.AddDays(-7).AddHours(1), Anchor.AddHours(-1));

    internal static NpgsqlParameter[] WindowParameters() =>
    [
        P(NpgsqlDbType.Integer, ServerId), P(NpgsqlDbType.Timestamp, Window.Start), P(NpgsqlDbType.Timestamp, Window.End),
        P(NpgsqlDbType.Timestamp, Window.MidStart), P(NpgsqlDbType.Timestamp, Window.MidEnd),
    ];

    /// <summary>The plan of a query facts statement, run as the collector runs it: the fact read's planner setting, then the statement under EXPLAIN (ANALYZE, BUFFERS).</summary>
    internal static async Task<string> PlanAsync(NpgsqlConnection connection, string statement, bool onlyTheIndexScans, CancellationToken ct)
    {
        await using var transaction = await connection.BeginTransactionAsync(ct);
        if (onlyTheIndexScans)
        {
            await ExecAsync(connection, "SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = off", ct);
        }

        await ExecAsync(connection, PgFactCollector.FactReadParallelSettingsSql, ct);
        await using var command = new NpgsqlCommand("EXPLAIN (ANALYZE, BUFFERS) " + statement, connection, transaction) { CommandTimeout = 600 };
        command.Parameters.AddRange(WindowParameters());
        var lines = new List<string>();
        await using (var reader = await command.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                lines.Add(reader.GetString(0));
            }
        }

        await transaction.RollbackAsync(ct);
        return string.Join("\n", lines);
    }

    /// <summary>The statement's rows, each as one line of text, in the order the statement returns them.</summary>
    private static async Task<List<string>> RowsAsync(NpgsqlConnection connection, string statement, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(statement, connection) { CommandTimeout = 600 };
        command.Parameters.AddRange(WindowParameters());
        var rows = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(string.Join("|", Enumerable.Range(0, reader.FieldCount).Select(i => reader.IsDBNull(i) ? "NULL" : Convert.ToString(reader.GetValue(i), CultureInfo.InvariantCulture))));
        }

        return rows;
    }

    private sealed class ListLogger : ILogger
    {
        public List<string> Lines { get; } = [];

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            Lines.Add(logLevel + ": " + formatter(state, exception));
    }

    private static async Task<List<(string Name, bool Valid, string Definition, long Oid)>> UniqueIndexesAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(@"
SELECT c.relname, i.indisvalid, pg_get_indexdef(i.indexrelid), i.indexrelid::bigint
FROM pg_index AS i
JOIN pg_class AS c ON c.oid = i.indexrelid
WHERE i.indrelid = 'collect.query_stats_host_hourly'::regclass AND c.relname LIKE 'ux\_query\_stats\_host\_hourly%'
ORDER BY c.relname", connection);
        var rows = new List<(string, bool, string, long)>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add((reader.GetString(0), reader.GetBoolean(1), reader.GetString(2), reader.GetInt64(3)));
        }

        return rows;
    }

    private static async Task<long?> OidOfAsync(NpgsqlConnection connection, string name, CancellationToken ct) =>
        await ScalarAsync<long?>(connection, $"SELECT to_regclass('{name}')::oid::bigint", ct);

    /// <summary>One unique index under the old name, valid, with the planned INCLUDE list, still unique over NULLs, and the rollup's rows all there.</summary>
    private static async Task AssertWidenedAsync(NpgsqlConnection connection, long expectedRows, CancellationToken ct)
    {
        var indexes = await UniqueIndexesAsync(connection, ct);
        var only = Assert.Single(indexes);
        Assert.Equal("ux_query_stats_host_hourly", only.Name);
        Assert.True(only.Valid);
        Assert.Contains("INCLUDE (total_spills, max_dop, total_executions, total_cpu_us, total_elapsed_us, total_reads, raw_rows)", only.Definition, StringComparison.Ordinal);
        Assert.Contains("NULLS NOT DISTINCT", only.Definition, StringComparison.Ordinal);
        Assert.StartsWith("CREATE UNIQUE INDEX", only.Definition, StringComparison.Ordinal);
        Assert.Equal(expectedRows, await ScalarAsync<long>(connection, "SELECT count(*) FROM " + Table, ct));

        /* Still the unique key: a second NULL host object under the same key is a duplicate, and the wide index is the only one that says so. */
        var duplicate = await Assert.ThrowsAsync<PostgresException>(() => ExecAsync(connection, @"
INSERT INTO collect.query_stats_host_hourly (server_id, bucket, database_name, query_hash, host_object_name, raw_rows)
VALUES ($1, $2::timestamp - interval '1 hour', 'db4', 'q000004', NULL, 1)", ct,
            P(NpgsqlDbType.Integer, ServerId), P(NpgsqlDbType.Timestamp, Anchor)));
        Assert.Equal(PostgresErrorCodes.UniqueViolation, duplicate.SqlState);
        Assert.Equal(only.Oid, (await OidOfAsync(connection, FinalName, ct))!.Value);
    }

    /// <summary>
    /// The swap is finished or cleaned up from every state a stop can leave: the narrow index alone, an INVALID wide build beside it, both valid, the narrow one
    /// INVALID after an interrupted drop, the narrow one gone with the wide one under its temporary name, and the wide one renamed already. A store that ran the
    /// first widening, a valid index under the final name with the five-column INCLUDE list, is not finished either and is swapped for the planned list. Each state is
    /// staged by hand, the runner runs once, and the table ends with one valid index under the old name with the planned definition. A valid wide index is never
    /// rebuilt: its object survives into the final name. An INVALID one is rebuilt, and an index already finished is left alone.
    /// </summary>
    [Theory]
    [InlineData("narrow-only", false)]
    [InlineData("five-column-index-under-final-name", false)]
    [InlineData("invalid-wide-build", false)]
    [InlineData("both-valid", true)]
    [InlineData("narrow-invalid-after-interrupted-drop", true)]
    [InlineData("narrow-gone-wide-under-temporary-name", true)]
    [InlineData("already-renamed", true)]
    public async Task TheSwap_IsFinishedFromEveryStateAStopLeaves_WithOneValidIndexUnderTheOldName(string state, bool wideObjectSurvives)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the #11356 live test.");
        var ct = TestContext.Current.CancellationToken;
        var (scratch, c) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _c = c;

        /* The plain table: CREATE INDEX CONCURRENTLY is refused on a hypertable, and the runner skips such a table. */
        Assert.False(await QueryStoreBackgroundIndexes.IsHypertableAsync(c, "collect.query_stats_host_hourly", ct));
        await SeedRollupAsync(c, 12, 40, ct);
        var rows = await ScalarAsync<long>(c, "SELECT count(*) FROM " + Table, ct);
        var spec = QueryStoreBackgroundIndexes.HostHourlyUnique;

        switch (state)
        {
            case "narrow-only":
                break;
            case "five-column-index-under-final-name":
                /* The index an earlier build of this change left: valid, unique, NULLS NOT DISTINCT, under the final name, INCLUDE of five columns. */
                await ExecAsync(c, "DROP INDEX " + FinalName, ct);
                await ExecAsync(c, @"
CREATE UNIQUE INDEX ux_query_stats_host_hourly ON collect.query_stats_host_hourly (server_id, bucket, database_name, query_hash, host_object_name)
INCLUDE (total_spills, max_dop, total_executions, total_cpu_us, raw_rows) NULLS NOT DISTINCT", ct);
                break;
            case "invalid-wide-build":
                await ExecAsync(c, spec.PlainCreateSql, ct);
                await ExecAsync(c, $"UPDATE pg_index SET indisvalid = false WHERE indexrelid = '{TemporaryName}'::regclass", ct);
                break;
            case "both-valid":
                await ExecAsync(c, spec.PlainCreateSql, ct);
                break;
            case "narrow-invalid-after-interrupted-drop":
                await ExecAsync(c, spec.PlainCreateSql, ct);
                await ExecAsync(c, $"UPDATE pg_index SET indisvalid = false WHERE indexrelid = '{FinalName}'::regclass", ct);
                break;
            case "narrow-gone-wide-under-temporary-name":
                await ExecAsync(c, spec.PlainCreateSql, ct);
                await ExecAsync(c, spec.Swap!.DropOldSql, ct);
                break;
            case "already-renamed":
                await ExecAsync(c, spec.PlainCreateSql, ct);
                await ExecAsync(c, spec.Swap!.DropOldSql, ct);
                await ExecAsync(c, spec.Swap.RenameSql, ct);
                break;
            default:
                throw new InvalidOperationException(state);
        }

        var stagedWide = state == "already-renamed" ? await OidOfAsync(c, FinalName, ct) : await OidOfAsync(c, TemporaryName, ct);
        var logger = new ListLogger();
        await QueryStoreBackgroundIndexes.EnsureAsync(c, spec, logger, ct);

        await AssertWidenedAsync(c, rows, ct);
        var finalOid = (await OidOfAsync(c, FinalName, ct))!.Value;
        if (wideObjectSurvives)
        {
            Assert.Equal(stagedWide, finalOid);
        }
        else
        {
            Assert.NotEqual(stagedWide ?? 0, finalOid);
        }

        /* The service log records the swap's duration, and each step's, so a field upgrade shows what it cost. */
        if (state != "already-renamed")
        {
            Assert.Contains(logger.Lines, line => line.StartsWith("Information:", StringComparison.Ordinal) && line.Contains("swapped in", StringComparison.Ordinal));
            Assert.Contains(logger.Lines, line => line.Contains("old index dropped in", StringComparison.Ordinal));
            Assert.Contains(logger.Lines, line => line.Contains("renamed in", StringComparison.Ordinal));
        }
        else
        {
            Assert.DoesNotContain(logger.Lines, line => line.Contains("swap started", StringComparison.Ordinal));
        }

        /* A second start finds a finished index and does nothing. */
        var second = new ListLogger();
        await QueryStoreBackgroundIndexes.EnsureAsync(c, spec, second, ct);
        Assert.DoesNotContain(second.Lines, line => line.Contains("swap started", StringComparison.Ordinal));
        Assert.Equal(finalOid, (await OidOfAsync(c, FinalName, ct))!.Value);
    }

    /// <summary>Every analysis statement that reads the rollup's middle hours.</summary>
    private static readonly string[] AnalysisStatements =
    [
        PgFactCollector.QueryStatsHostHourlySql, PgFactCollector.QuerySpillsRankedHostHourlySql, PgFactCollector.BadActorHostHourlySql,
    ];

    private static readonly Regex HeapFetches = new(@"Heap Fetches: (\d+)", RegexOptions.CultureInvariant);

    /// <summary>
    /// The three analysis statements that read the rollup's middle hours (the query stats totals, the spill ranking and BAD_ACTOR, which also reads the elapsed
    /// time and the reads) read the rollup through the unique index alone once it is widened: an Index Only Scan with no heap fetch after a vacuum. On dev's
    /// narrow index each is an Index Scan that goes to the heap for each row, so this fails on dev. With a list that lacks the elapsed time and the reads,
    /// BAD_ACTOR stays an Index Scan, so those two columns are what this asserts for it.
    /// </summary>
    [Fact]
    public async Task TheQueryFactsStatement_ReadsTheRollupThroughTheUniqueIndexAlone_OnceItIsWidened()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the #11356 live test.");
        var ct = TestContext.Current.CancellationToken;
        var (scratch, c) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _c = c;
        await SeedRollupAsync(c, 24 * 20, 100, ct);
        await ExecAsync(c, "VACUUM (ANALYZE) " + Table, ct);

        foreach (var statement in AnalysisStatements)
        {
            /* Dev's index: the only index of the statement is the narrow one and it holds none of the value columns, so the heap is read for each row. */
            var narrow = await PlanAsync(c, statement, onlyTheIndexScans: true, ct);
            Assert.Contains("Index Scan using ux_query_stats_host_hourly on query_stats_host_hourly", narrow, StringComparison.Ordinal);

            /* The assertion names the rollup's own scan. The raw hours of each statement read v_query_stats, whose routed plan read
               probes the plan tables by their keys (an Index Only Scan on query_plan_dim), and those probes are not the rollup's. */
            Assert.DoesNotContain("Index Only Scan using ux_query_stats_host_hourly on query_stats_host_hourly", narrow, StringComparison.Ordinal);
        }

        await QueryStoreBackgroundIndexes.EnsureAsync(c, QueryStoreBackgroundIndexes.HostHourlyUnique, NullLogger.Instance, ct);
        await ExecAsync(c, "VACUUM (ANALYZE) " + Table, ct);

        foreach (var statement in AnalysisStatements)
        {
            var wide = await PlanAsync(c, statement, onlyTheIndexScans: true, ct);
            Assert.Contains("Index Only Scan using ux_query_stats_host_hourly on query_stats_host_hourly", wide, StringComparison.Ordinal);
            var fetches = HeapFetches.Matches(wide).Select(m => long.Parse(m.Groups[1].Value, CultureInfo.InvariantCulture)).ToList();
            Assert.NotEmpty(fetches);
            Assert.All(fetches, f => Assert.Equal(0L, f));
        }
    }

    /// <summary>The statements' rows are the same on the narrow index and on the widened one, for the totals, the spill ranking and BAD_ACTOR.</summary>
    [Fact]
    public async Task TheQueryFactsStatementsRows_AreTheSame_BeforeAndAfterTheSwap()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the #11356 live test.");
        var ct = TestContext.Current.CancellationToken;
        var (scratch, c) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _c = c;
        await SeedRollupAsync(c, 24 * 10, 80, ct);
        await ExecAsync(c, "VACUUM (ANALYZE) " + Table, ct);

        var before = new List<List<string>>();
        foreach (var statement in AnalysisStatements)
        {
            before.Add(await RowsAsync(c, statement, ct));
        }

        Assert.True(before[0].Count == 1 && !before[0][0].StartsWith("NULL", StringComparison.Ordinal), "the totals read found no rollup rows, so the comparison would prove nothing: " + string.Join(";", before[0]));
        Assert.True(before[1].Count >= 3, "the spill ranking read found too few rows to prove anything");
        Assert.True(before[2].Count == 5, "the BAD_ACTOR read found too few rows to prove anything");

        await QueryStoreBackgroundIndexes.EnsureAsync(c, QueryStoreBackgroundIndexes.HostHourlyUnique, NullLogger.Instance, ct);
        await ExecAsync(c, "VACUUM (ANALYZE) " + Table, ct);

        var after = new List<List<string>>();
        foreach (var statement in AnalysisStatements)
        {
            after.Add(await RowsAsync(c, statement, ct));
        }

        Assert.Equal(before[0], after[0]);
        Assert.Equal(before[1], after[1]);
        Assert.Equal(before[2], after[2]);
    }

    private static long _collectionId = 1;

    private static Task SeedRawAsync(NpgsqlConnection connection, DateTime at, string hash, string? hostObject, long executions, CancellationToken ct) =>
        ExecAsync(connection, @"
INSERT INTO collect.query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, host_object_name,
     delta_worker_time, delta_elapsed_time, delta_execution_count, delta_logical_reads, delta_spills, max_dop, sample_interval_seconds)
VALUES ($1, $2, $3, 'wide-11356', 'dbA', $4, $4, $5, 100, 100, $6, 0, 1, 2, 300)", ct,
            P(NpgsqlDbType.Bigint, Interlocked.Increment(ref _collectionId)), P(NpgsqlDbType.Timestamp, at), P(NpgsqlDbType.Integer, ServerId),
            P(NpgsqlDbType.Text, hash), P(NpgsqlDbType.Text, hostObject), P(NpgsqlDbType.Bigint, executions));

    /// <summary>
    /// Rolling back: an older build's V287 text runs <c>CREATE UNIQUE INDEX IF NOT EXISTS ux_query_stats_host_hourly</c> against a store that holds the widened index.
    /// It finds an index under the name and keeps it (the same object and the same definition), and the builder's delete and insert of an hour, with no
    /// <c>ON CONFLICT</c>, still work and still leave one row per key, the NULL host object included.
    /// </summary>
    [Fact]
    public async Task AnOlderBuildsCreateIfNotExists_KeepsTheWidenedIndex_AndTheBuildersDeleteAndInsertStillWork()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the #11356 live test.");
        var ct = TestContext.Current.CancellationToken;
        var (scratch, c) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _c = c;
        await QueryStoreBackgroundIndexes.EnsureAsync(c, QueryStoreBackgroundIndexes.HostHourlyUnique, NullLogger.Instance, ct);

        var widened = Assert.Single(await UniqueIndexesAsync(c, ct));
        Assert.Contains("INCLUDE (", widened.Definition, StringComparison.Ordinal);

        /* The older build's own statement, as V287 shipped it. */
        const string olderBuildsText = @"
CREATE UNIQUE INDEX IF NOT EXISTS ux_query_stats_host_hourly
ON collect.query_stats_host_hourly (server_id, bucket, database_name, query_hash, host_object_name)
NULLS NOT DISTINCT;";
        Assert.Contains(olderBuildsText.Trim(), QueryStatsHostHourly.CreateSql, StringComparison.Ordinal);
        await ExecAsync(c, olderBuildsText, ct);
        var kept = Assert.Single(await UniqueIndexesAsync(c, ct));
        Assert.Equal(widened, kept);

        /* The whole of V287's text, as an older build's ladder runs it, changes nothing either. */
        await ExecAsync(c, QueryStatsHostHourly.CreateSql, ct);
        Assert.Equal(widened, Assert.Single((await UniqueIndexesAsync(c, ct))));

        var hour = Anchor.AddHours(-5);
        await SeedRawAsync(c, hour.AddMinutes(10), "hA", "procA", 3, ct);
        await SeedRawAsync(c, hour.AddMinutes(20), "hA", "procA", 4, ct);
        await SeedRawAsync(c, hour.AddMinutes(30), "hB", null, 5, ct);

        for (var pass = 0; pass < 2; pass++)
        {
            await ExecAsync(c, QueryStatsHostHourly.DeleteHourSql, ct,
                P(NpgsqlDbType.Array | NpgsqlDbType.Integer, new[] { ServerId }), P(NpgsqlDbType.Timestamp, hour));
            await ExecAsync(c, QueryStatsHostHourly.BuildHourSql, ct,
                P(NpgsqlDbType.Array | NpgsqlDbType.Integer, new[] { ServerId }), P(NpgsqlDbType.Timestamp, hour));
            Assert.Equal(2L, await ScalarAsync<long>(c, $"SELECT count(*) FROM {Table} WHERE server_id = {ServerId}", ct));
            Assert.Equal(12L, await ScalarAsync<long>(c, $"SELECT sum(total_executions)::bigint FROM {Table} WHERE server_id = {ServerId}", ct));
        }

        Assert.Equal(widened, Assert.Single(await UniqueIndexesAsync(c, ct)));
    }
}
