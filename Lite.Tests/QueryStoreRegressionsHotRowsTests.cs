/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11245: the hot table keeps every snapshot of an open interval, one per collection. The regressions read takes the newest row of each
/// interval key and type from the hot table before its ranking window, as it takes the derived rows of the archive, so the window ranks one
/// row per key. The seed here holds only hot rows: several snapshots per key, an Aborted type, a key whose newest snapshot lies after the
/// window's end, and a NULL execution count tied with a counted one.
/// </summary>
public sealed class QueryStoreRegressionsHotRowsTests : IDisposable
{
    private const int ServerId = 7;
    private const int HoursBack = 24;
    private static readonly DateTime AsOf = new(2026, 11, 20, 12, 0, 0, DateTimeKind.Utc);

    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), "QsRegHot_" + Guid.NewGuid().ToString("N")[..8]);
    private DuckDbInitializer? _duckDb;
    private long _nextId = 1;

    public void Dispose()
    {
        _duckDb?.Dispose();
        try { if (Directory.Exists(_tempDir)) Directory.Delete(_tempDir, recursive: true); }
        catch { /* best-effort cleanup */ }
    }

    private static string Ts(DateTime t) => string.Create(CultureInfo.InvariantCulture, $"TIMESTAMP '{t:yyyy-MM-dd HH:mm:ss}'");

    private string Snap(long query, long interval, double ctHours, long? execs, string type, long cpuUs)
    {
        var first = AsOf.AddHours(-200 + interval);
        var collected = AsOf.AddHours(ctHours);
        return string.Create(CultureInfo.InvariantCulture,
            $"({_nextId++}, {Ts(collected)}, {ServerId}, 'S', 'Db1', {query}, {query * 10}, '{type}', {Ts(first)}, {Ts(collected.AddMinutes(-5))}, {Ts(first.AddHours(1))}, {interval}, " +
            $"'SELECT 1', '0xH{query}', {(execs is null ? "NULL" : execs.ToString())}, {cpuUs}, {cpuUs * 2}, 10, '0xP{query}', false, 0)");
    }

    private (List<string> Rows, int Keys) HotRows()
    {
        var rows = new List<string>();
        var keys = new HashSet<(long, long, string)>();
        void Add(long query, long interval, double ct, long? execs, string type, long cpu)
        {
            rows.Add(Snap(query, interval, ct, execs, type, cpu));
            keys.Add((query, interval, type));
        }

        for (long q = 1; q <= 8; q++)
        {
            /* The baseline interval, cheap, three snapshots that grow, then the recent interval, costly, four snapshots. */
            for (var s = 0; s < 3; s++) Add(q, 1, -100 + s * 0.25, 1000 + s * 1000, "Regular", 1000);
            for (var s = 0; s < 4; s++) Add(q, 2, -10 + s * 0.25, 2000 + s * 1000, "Regular", 40_000);
        }

        /* Timeouts: a baseline of none and enough recent runs, two snapshots. */
        Add(3, 3, -9, 6, "Aborted", 1000);
        Add(3, 3, -8.75, 12, "Aborted", 1000);

        /* A key the window's end cuts: its newest snapshot is after the end, so the one at or before the end is the newest the read may use. */
        Add(4, 4, -2, 3000, "Regular", 40_000);
        Add(4, 4, -1, 4000, "Regular", 40_000);
        Add(4, 4, 1, 9000, "Regular", 40_000);

        /* A NULL execution count tied on collection time with a counted row: the counted row is the newest. */
        Add(5, 5, -3, null, "Regular", 90_000);
        Add(5, 5, -3, 500, "Regular", 40_000);
        return (rows, keys.Count);
    }

    private async Task SeedAsync(IEnumerable<string> rows)
    {
        Directory.CreateDirectory(_tempDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "store.duckdb"));
        await _duckDb.InitializeFromTemplateAsync();
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        connection.Open();
        using var cmd = connection.CreateCommand();
        cmd.CommandText =
            "INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, " +
            "first_execution_time, last_execution_time, interval_end_time_utc, runtime_stats_interval_id, query_text, query_hash, execution_count, " +
            "avg_cpu_time_us, avg_duration_us, avg_logical_io_reads, query_plan_hash, is_forced_plan, force_failure_count) VALUES " + string.Join(", ", rows);
        cmd.ExecuteNonQuery();
    }

    private static string Describe(IEnumerable<QueryStoreRegressionRow> rows, bool hasBaseline, bool hasRecent)
    {
        var sb = new StringBuilder();
        sb.Append(CultureInfo.InvariantCulture, $"coverage {hasBaseline} {hasRecent}\n");
        foreach (var row in rows)
        {
            row.QueryTextSample = "";
            sb.Append(JsonSerializer.Serialize(row)).Append('\n');
        }

        return sb.ToString();
    }

    private DuckDBCommand Statement(DuckDBConnection connection, int maxRows)
    {
        var start = AsOf.AddHours(-HoursBack);
        var cmd = connection.CreateCommand();
        cmd.CommandText = LocalDataService.RegressionsSql("", 4, "", "168", "24", "FALSE", "CAST($5 AS INTEGER)");
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = start });
        cmd.Parameters.Add(new DuckDBParameter { Value = AsOf });
        cmd.Parameters.Add(new DuckDBParameter { Value = start.AddDays(-LocalDataService.BaselineLookbackDays) });
        cmd.Parameters.Add(new DuckDBParameter { Value = maxRows });
        return cmd;
    }

    /// <summary>The statement over the whole view, every snapshot row ranked, as the read ran before the hot rows were reduced.</summary>
    private string Expected(int maxRows)
    {
        using var readLock = _duckDb!.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        connection.Open();
        using var cmd = Statement(connection, maxRows);
        using var reader = cmd.ExecuteReader();
        var rows = new List<QueryStoreRegressionRow>();
        var hasBaseline = false;
        var hasRecent = false;
        while (reader.Read())
        {
            hasBaseline = reader.GetBoolean(40);
            hasRecent = reader.GetBoolean(41);
            if (!reader.IsDBNull(39)) rows.Add(LocalDataService.ReadRegressionRow(reader));
        }

        return Describe(rows, hasBaseline, hasRecent);
    }

    [Fact]
    public async Task TheRegressionsRead_OverManyHotSnapshotsPerKey_ReturnsWhatTheStatementOverEveryRowReturns()
    {
        await SeedAsync(HotRows().Rows);
        var expected = Expected(50);
        Assert.Contains("\"RegressionReason\":\"cost", expected, StringComparison.Ordinal);
        Assert.Contains("timeouts", expected, StringComparison.Ordinal);

        var baselineStart = AsOf.AddHours(-HoursBack).AddDays(-LocalDataService.BaselineLookbackDays);
        var (rows, hasBaseline, hasRecent) = await new LocalDataService(_duckDb!).GetQueryStoreRegressionsWithCoverageAsync(
            ServerId, HoursBack, 50, null, asOfUtc: AsOf, excludedDatabases: null, dataStartUtc: baselineStart);

        Assert.Equal(expected, Describe(rows, hasBaseline, hasRecent));
    }

    /// <summary>The ranking window of the read receives one row per interval key and type, not every snapshot of the hot table.</summary>
    [Fact]
    public async Task TheRegressionsRead_RanksOneHotRowPerKey_NotEverySnapshot()
    {
        var (hot, keys) = HotRows();
        await SeedAsync(hot);
        Assert.True(hot.Count >= keys * 2, "the seed must hold several snapshots per key");

        var start = AsOf.AddHours(-HoursBack);
        var baselineStart = start.AddDays(-LocalDataService.BaselineLookbackDays);
        var plan = await _duckDb!.PlanArchiveReadAsync("query_store_stats", "collection_time", baselineStart, TestContext.Current.CancellationToken);
        var profilePath = Path.Combine(_tempDir, "profile.json").Replace('\\', '/');
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        foreach (var statement in new[] { "PRAGMA enable_profiling = 'json'", $"PRAGMA profiling_output = '{profilePath}'" })
        {
            using var pragma = connection.CreateCommand();
            pragma.CommandText = statement;
            pragma.ExecuteNonQuery();
        }

        using var cmd = Statement(connection, 50);
        await QueryStoreReducedSource.RunAsync(
            connection, _duckDb, plan, ServerId, [new QueryStoreReducedSource.Window(baselineStart, AsOf)],
            async source =>
            {
                cmd.CommandText = source.Apply(cmd, cmd.CommandText);
                using var reader = await cmd.ExecuteReaderAsync(TestContext.Current.CancellationToken);
                while (await reader.ReadAsync(TestContext.Current.CancellationToken)) { }
                return 0;
            },
            TestContext.Current.CancellationToken, QueryStoreReducedSource.Kind.Regressions);

        var windowRows = new List<long>();
        using (var profile = JsonDocument.Parse(File.ReadAllText(profilePath)))
            CollectWindowRows(profile.RootElement, windowRows);

        Assert.NotEmpty(windowRows);

        /* The key whose newest snapshot lies after the window's end keeps its two earlier snapshots in the ranking's input: they are one key. */
        Assert.Equal(keys, windowRows.Max());
    }

    private static void CollectWindowRows(JsonElement node, List<long> into)
    {
        if (node.TryGetProperty("operator_type", out var type) && type.GetString() == "WINDOW" && node.TryGetProperty("operator_cardinality", out var rows))
            into.Add(rows.GetInt64());

        if (node.TryGetProperty("children", out var children))
            foreach (var child in children.EnumerateArray())
                CollectWindowRows(child, into);
    }
}
