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
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11245: the regressions statement takes each interval's newest snapshot with one arg_max aggregate where it used a ROW_NUMBER
/// window. The statement it replaced is <see cref="QueryStoreRegressionsPre11245Sql"/>, kept verbatim (delete both after the next
/// release, #10206). The two run over one seeded store with <see cref="StoreQueryDifferential"/>: every column of every row, in
/// order, NULLs and ties included. The seed holds the cases where a different rule for "newest" gives different rows: a later
/// snapshot with a smaller count, two snapshots at one instant, a NULL count, NULL keys (replica, interval id, first run time), an
/// interval that straddles the window start, a NULL last run time, and queries that tie on every ranking value.
/// </summary>
public sealed class QueryStoreRegressionsDedupeDifferentialTests : IDisposable
{
    private const int ServerId = 4242;

    private readonly string _dir = Path.Combine(Path.GetTempPath(), "LiteTests_11245_dedupe_" + Guid.NewGuid().ToString("N")[..8]);
    private readonly DateTime _now = DateTime.SpecifyKind(
        new DateTime(DateTime.UtcNow.Ticks - (DateTime.UtcNow.Ticks % TimeSpan.TicksPerSecond)), DateTimeKind.Unspecified);
    private DuckDbInitializer? _duckDb;
    private long _nextId = 1;

    public QueryStoreRegressionsDedupeDifferentialTests() => Directory.CreateDirectory(_dir);

    public void Dispose()
    {
        _duckDb?.Dispose();
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    private async Task<DuckDBConnection> SeedAsync()
    {
        _duckDb = new DuckDbInitializer(Path.Combine(_dir, "test.duckdb"));
        await _duckDb.InitializeFromTemplateAsync();
        var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);

        /* Each query has a baseline interval three days back (1000 runs at 2 ms CPU) and the recent rows below, which cost 3 ms per run. */
        for (var q = 1; q <= 20; q++)
            await InsertAsync(connection, _now.AddDays(-3).AddMinutes(10), "db_a", q, 1, "Regular", _now.AddDays(-3), _now.AddDays(-3).AddMinutes(5), 1000, 4000, 2000, 100 + q, "PRIMARY");

        /* q1: one recent snapshot, the plain case. */
        await Recent(connection, 1, _now.AddHours(-5), 2000, 6000, 3000);

        /* q2: the newest snapshot by time has a SMALLER count than an earlier one. Newest by time wins. */
        await Recent(connection, 2, _now.AddHours(-5), 3000, 6000, 3000);
        await Recent(connection, 2, _now.AddHours(-4), 1500, 9000, 3500);

        /* q3: two snapshots at one instant, different counts. The larger count wins. */
        await Recent(connection, 3, _now.AddHours(-4), 1800, 5000, 3000);
        await Recent(connection, 3, _now.AddHours(-4), 2200, 8000, 3100);

        /* q4: a NULL count at the newest instant (the row wins, and adds no runs). q5: a NULL count tied with a counted snapshot (the counted one wins). */
        await Recent(connection, 4, _now.AddHours(-6), 2000, 6000, 3000);
        await Recent(connection, 4, _now.AddHours(-5), null, 7000, 3000);
        await Recent(connection, 5, _now.AddHours(-5), null, 7000, 3200);
        await Recent(connection, 5, _now.AddHours(-5), 2500, 6500, 3300);

        /* q6: replica NULL and PRIMARY are two partitions of one interval, so the runs add up. */
        await Recent(connection, 6, _now.AddHours(-5), 2000, 6000, 3000, replica: null);
        await Recent(connection, 6, _now.AddHours(-5), 2000, 6000, 3000, replica: "PRIMARY");
        await Recent(connection, 6, _now.AddHours(-4), 2100, 6100, 3100, replica: "PRIMARY");

        /* q7: NULL interval id and NULL first run time on two snapshots (one partition, the later wins), beside a snapshot with a first run time (another). */
        await Recent(connection, 7, _now.AddHours(-5), 1000, 6000, 3000, interval: null, first: null);
        await Recent(connection, 7, _now.AddHours(-4), 2600, 7000, 3400, interval: null, first: null);
        await Recent(connection, 7, _now.AddHours(-4), 1200, 5000, 3000, interval: null, first: _now.AddHours(-4));

        /* q8: an interval with a snapshot before the window start and a later one inside it: it counts on the recent side only, with the later counts. */
        await InsertAsync(connection, _now.AddHours(-25), "db_a", 8, 1, "Regular", _now.AddHours(-26), _now.AddHours(-25), 900, 4000, 2000, 808, "PRIMARY");
        await InsertAsync(connection, _now.AddHours(-23), "db_a", 8, 1, "Regular", _now.AddHours(-26), _now.AddHours(-23), 2400, 7000, 3500, 808, "PRIMARY");

        /* q9: the newest snapshot has a NULL last run time, so neither side keeps the interval. */
        await Recent(connection, 9, _now.AddHours(-6), 2000, 6000, 3000);
        await InsertAsync(connection, _now.AddHours(-5), "db_a", 9, 1, "Regular", _now.AddHours(-6), null, 2200, 6500, 3100, 209, "PRIMARY");

        /* q10: timeouts and errors (Aborted and Exception), with a Regular row that does not regress. */
        await Recent(connection, 10, _now.AddHours(-5), 2000, 4000, 2000);
        await Recent(connection, 10, _now.AddHours(-5), 40, 9000, 4000, type: "Aborted", interval: 3010);
        await Recent(connection, 10, _now.AddHours(-4), 55, 9500, 4100, type: "Aborted", interval: 3010);
        await Recent(connection, 10, _now.AddHours(-4), 30, 9000, 4000, type: "Exception", interval: 3011);

        /* q11 and q12 in db_b, and q13 and q14 in db_a: identical figures, so the page orders them by database then query id. */
        foreach (var (db, q) in new[] { ("db_b", 12), ("db_b", 11), ("db_a", 14), ("db_a", 13) })
        {
            await InsertAsync(connection, _now.AddDays(-3).AddMinutes(10), db, q, 1, "Regular", _now.AddDays(-3), _now.AddDays(-3).AddMinutes(5), 1000, 4000, 2000, 100 + q, "PRIMARY");
            await Recent(connection, q, _now.AddHours(-5), 2000, 6000, 3000, db: db);
        }

        /* q15: a recent-only query, no baseline row. q16: a baseline-only one (never regresses). q17: a plan change, two plans, one slower. */
        await Recent(connection, 15, _now.AddHours(-3), 2500, 8000, 3000, db: "db_c");
        await Recent(connection, 17, _now.AddHours(-3), 1000, 4000, 2000, plan: 1);
        await Recent(connection, 17, _now.AddHours(-3), 1000, 9000, 4000, plan: 2);

        return connection;
    }

    private Task Recent(DuckDBConnection connection, int q, DateTime collected, long? count, long duration, long cpu,
        string db = "db_a", string type = "Regular", long? interval = -1, DateTime? first = null, string? replica = "PRIMARY", long plan = 1) =>
        InsertAsync(connection, collected, db, q, plan, type, first ?? _now.AddHours(-8), collected.AddMinutes(-1), count, duration, cpu, interval == -1 ? 200 + q : interval, replica);

    private async Task InsertAsync(DuckDBConnection connection, DateTime collected, string db, long query, long plan, string type,
        DateTime? first, DateTime? last, long? count, long duration, long cpu, long? interval, string? replica)
    {
        using var command = connection.CreateCommand();
        command.CommandText = @"
INSERT INTO query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, first_execution_time,
     last_execution_time, query_text, execution_count, avg_duration_us, avg_cpu_time_us, avg_logical_io_reads, runtime_stats_interval_id, replica_role)
VALUES ($1, $2, $3, 'Srv', $4, $5, $6, $7, $8, $9, 'SELECT 1', $10, $11, $12, 10, $13, $14)";
        foreach (var value in new object?[] { _nextId++, collected, ServerId, db, query, plan, type, first, last, count, duration, cpu, interval, replica })
            command.Parameters.Add(new DuckDBParameter { Value = value ?? DBNull.Value });
        await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    /// <summary>The statement over the hot table, as the read builds it for a window of <paramref name="hours"/> hours ending now.</summary>
    private (Func<string> Shipped, string Old, List<object?> Values) Statements(int hours, int cap, string? database)
    {
        var start = _now.AddHours(-hours);
        var baseline = start.AddDays(-LocalDataService.BaselineLookbackDays);
        var baseHours = (start - baseline).TotalHours.ToString("R", CultureInfo.InvariantCulture);
        var recentHours = (_now - start).TotalHours.ToString("R", CultureInfo.InvariantCulture);
        var dbClause = database is null ? "" : " AND database_name IN ($4)";
        var baselineIndex = database is null ? 4 : 5;
        var limit = "CAST($" + (baselineIndex + 1) + " AS INTEGER)";
        var values = new List<object?> { ServerId, start, _now };
        if (database is not null)
            values.Add(database);
        values.Add(baseline);
        values.Add(cap);

        string Swap(string sql) => LocalDataService.SwapArchiveView(sql, "query_store_stats", "query_store_stats");
        return (
            () => Swap(LocalDataService.RegressionsSql(dbClause, baselineIndex, "", baseHours, recentHours, "FALSE", limit)),
            Swap(QueryStoreRegressionsPre11245Sql.Build(dbClause, baselineIndex, "", baseHours, recentHours, "FALSE", limit)),
            values);
    }

    /// <summary>The window of the tool's default size and a short one, the tool's cap, a small cap that cuts the page, an uncapped read, and a database filter.</summary>
    [Theory]
    [InlineData(24, 31, null)]
    [InlineData(24, 3, null)]
    [InlineData(24, 10_000, null)]
    [InlineData(2, 31, null)]
    [InlineData(24, 31, "db_a")]
    [InlineData(168, 31, null)]
    public async Task TheStatement_ReturnsTheRowsOfTheOneItReplaced_NullsAndTiesIncluded(int hours, int cap, string? database)
    {
        using var connection = await SeedAsync();
        var (shipped, oldSql, values) = Statements(hours, cap, database);
        var rows = await StoreQueryDifferential.AssertSameRowsAsync(connection, oldSql, shipped(), values, cancellationToken: TestContext.Current.CancellationToken);

        /* A window that kept the answer empty would prove nothing: the 24 hour reads hold the cost, timeout and error rows. */
        if (hours == 24 && database is null && cap > 3)
            Assert.True(rows >= 12, "the seed must produce a page of regressions, got " + rows);
    }

    /// <summary>A server with no rows: the one all-NULL coverage row both statements leave.</summary>
    [Fact]
    public async Task TheStatement_OverAnEmptyServer_ReturnsTheSameCoverageRow()
    {
        using var connection = await SeedAsync();
        var (shipped, oldSql, values) = Statements(24, 31, null);
        values[0] = 999;
        var rows = await StoreQueryDifferential.AssertSameRowsAsync(connection, oldSql, shipped(), values, cancellationToken: TestContext.Current.CancellationToken);
        Assert.Equal(1, rows);
    }

    /// <summary>
    /// The seed has teeth: each rewrite below is a plausible wrong rule for "the newest snapshot of an interval", and the comparison fails on it.
    /// The newest by count first (q2 reports 3000 runs for 1500), and a NULL count that outranks a counted snapshot at the same instant (q5).
    /// </summary>
    [Theory]
    [InlineData("(collection_time, COALESCE(execution_count, -1))", "(COALESCE(execution_count, -1), collection_time)")]
    [InlineData("(collection_time, COALESCE(execution_count, -1))", "(collection_time, execution_count)")]
    [InlineData("(collection_time, COALESCE(execution_count, -1))", "collection_time")]
    public async Task AWrongNewestRule_ReturnsDifferentRows(string rule, string wrong)
    {
        using var connection = await SeedAsync();
        var (shipped, oldSql, values) = Statements(24, 10_000, null);
        var mutated = shipped().Replace(rule, wrong, StringComparison.Ordinal);
        Assert.NotEqual(shipped(), mutated);
        var (difference, _) = await StoreQueryDifferential.CompareAsync(connection, oldSql, mutated, values, cancellationToken: TestContext.Current.CancellationToken);
        Assert.NotNull(difference);
    }
}
