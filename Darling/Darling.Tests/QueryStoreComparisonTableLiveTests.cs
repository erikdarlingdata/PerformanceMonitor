/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11493: the Viewer's Query Store comparison read takes each window's newest-snapshot-per-interval from
/// <c>query_store_interval_wide</c> where the gate lets it, and from raw where it does not. The rows must be exactly the old statement's
/// (<see cref="QueryStoreComparisonReferenceSql"/>, a frozen copy of the statement before the text step moved behind the top-100 cut),
/// every column, text included, whichever source each window got. The seed holds hourly intervals of three snapshots each, the last one collected
/// after the interval's end.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. The test reaches DARLING_TEST_PG only to CREATE and DROP its own database
   through ScratchPostgres and works entirely inside it, so it cannot race live collection. */
public sealed class QueryStoreComparisonTableLiveTests
{
    internal const int ServerId = -11493;

    /// <summary>A current window ending twenty minutes into an hour, so the interval of that hour is open at the end.</summary>
    internal static readonly DateTime End = new(2026, 9, 20, 20, 20, 0, DateTimeKind.Unspecified);

    internal static readonly DateTime SeedFrom = new(2026, 9, 10, 0, 0, 0, DateTimeKind.Unspecified);
    internal static readonly DateTime SeedThrough = new(2026, 9, 21, 0, 0, 0, DateTimeKind.Unspecified);

    /* 70 statements in each of two databases put 140 groups in a period, so the top-100 cut falls among statements tied on the count (#11493). */
    private const int StatementsPerDatabase = 70;

    internal static readonly string[] Databases = ["dbA", "dbB"];

    internal sealed record Item(
        string Db, string Hash, string Text, long Exec, double Dur, double Cpu, double? Reads,
        long BExec, double BDur, double BCpu, double? BReads);

    internal static Item Of(QueryStatsComparisonItem i) => new(
        i.DatabaseName, i.QueryHash, i.QueryText, i.ExecutionCount, i.AvgDurationMs, i.AvgCpuMs, i.AvgReads,
        i.BaselineExecutionCount, i.BaselineAvgDurationMs, i.BaselineAvgCpuMs, i.BaselineAvgReads);

    internal static List<Item> Sorted(IEnumerable<QueryStatsComparisonItem> rows) =>
        rows.Select(Of).OrderBy(i => i.Db, StringComparer.Ordinal).ThenBy(i => i.Hash, StringComparer.Ordinal).ToList();

    /// <summary>
    /// #11559: the table read's statements carry <see cref="ViewerCommandDeadlines.CurrentInteractiveReadSeconds"/>, 15 s for an unscoped read,
    /// about thirty times what the read takes on a quiet machine. On a loaded CI leg (the seed that takes seconds took over a minute) a stall
    /// past 15 s made the read give up, swallow the timeout as <c>NpgsqlException: Exception while reading from stream</c> and fall to raw
    /// history, and the test then failed on the null. The product's deadline stays as it is. The test declares the widest fan-out the
    /// deadline family prices, the one existing way to give a read its longest interactive deadline, so a slow machine does not decide
    /// whether the table read ran. What the test asserts is the rows, not how fast the machine is.
    /// </summary>
    private static ViewerReadFanOut.Scope LoadedLegDeadline() => ViewerReadFanOut.Of(ViewerReadFanOut.MaxConcurrentReads);

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task TheTableRead_ReturnsExactlyTheOldStatementsRows_ForEveryPick_AndEverySourceMix(bool trustedIntervalLength)
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11493 live test.");
        var ct = TestContext.Current.CancellationToken;
        using var loadedLegDeadline = LoadedLegDeadline();

        await using var scratch = await SeededStore.CloneAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await ExecAsync(connection, "SET search_path = collect, config, public", ct);
        if (trustedIntervalLength)
        {
            /* One 60-minute capture per database every twelve hours across the seed: the trust test then gives a 60-minute span and the
               read's edge margin narrows to it. Without them the margin is the full one, and the rows must be the same. */
            await ExecAsync(connection, @"
INSERT INTO collect.query_store_health (config_id, capture_time, server_id, server_name, database_name, interval_length_minutes)
SELECT 114930 + row_number() OVER (), c, @server_id, 'srv', d, 60
FROM unnest(@dbs) AS dbs(d)
CROSS JOIN generate_series(@from::timestamp, @through::timestamp, interval '12 hours') AS caps(c)", ct,
                ("server_id", ServerId), ("dbs", Databases), ("from", SeedFrom), ("through", SeedThrough));
        }

        await ExecAsync(connection, "UPDATE collect.query_store_interval_wide_coverage SET filled_since = @since WHERE server_id = @server_id", ct,
            ("server_id", ServerId), ("since", SeedFrom.AddDays(-1)));

        await using var viewer = new ViewerDataService(scratch.ConnectionString);

        var picks = new (string Name, int Index, DateTime CurrentStart, DateTime CurrentEnd)[]
        {
            ("Yesterday", 1, End.AddHours(-24), End),
            ("Last week", 2, End.AddHours(-24), End),
            ("Same day last week", 3, End.AddHours(-24), End),
            ("a window ending on the hour", 1, End.AddHours(-24).AddMinutes(-20), End.AddMinutes(-20)),
        };

        foreach (var pick in picks)
        {
            var (from, to) = ViewerServerTab.ShiftComparisonRange(pick.Index, pick.CurrentStart, pick.CurrentEnd)!.Value;
            foreach (var databaseFilter in new string[]?[] { null, new[] { "dbB" } })
            {
                await AssertEqualToOldStatementAsync(
                    connection, viewer, pick.CurrentStart, pick.CurrentEnd, from, to, databaseFilter, expectTable: true, $"{pick.Name}, filter {(databaseFilter is null ? "none" : "dbB")}", ct);
            }
        }

        /* A baseline the store holds nothing for (the empty-baseline banner case): the gate says raw for it, the current window reads the table. */
        var emptyBaseline = await AssertEqualToOldStatementAsync(
            connection, viewer, End.AddHours(-24), End, End.AddDays(-60), End.AddDays(-59), null, expectTable: true, "an empty baseline", ct);
        Assert.All(emptyBaseline, i => Assert.Equal(0, i.BExec));
        Assert.NotEmpty(emptyBaseline);

        /* A query with rows in only one of the two periods: the seed's current-only and baseline-only statements are there, on each side. */
        var yesterday = ViewerServerTab.ShiftComparisonRange(1, End.AddHours(-24), End)!.Value;
        var oneSided = await AssertEqualToOldStatementAsync(
            connection, viewer, End.AddHours(-24), End, yesterday.From, yesterday.To, null, expectTable: true, "Yesterday, one-sided queries", ct);
        Assert.Contains(oneSided, i => i.Exec > 0 && i.BExec == 0);
        Assert.Contains(oneSided, i => i.Exec == 0 && i.BExec > 0);
        Assert.Contains(oneSided, i => i.Exec > 0 && i.BExec > 0);

        /* A baseline that starts before the table's coverage: the gate refuses it, the current window still reads the table, and the mix is the
           old statement's rows. */
        await ExecAsync(connection, "UPDATE collect.query_store_interval_wide_coverage SET filled_since = @since WHERE server_id = @server_id", ct,
            ("server_id", ServerId), ("since", End.AddHours(-30)));
        await AssertEqualToOldStatementAsync(
            connection, viewer, End.AddHours(-24), End, yesterday.From, yesterday.To, null, expectTable: true, "a baseline before the coverage", ct);

        /* Coverage that starts after both windows: the gate says raw for both, the table read steps aside and the read is the old statement. */
        await ExecAsync(connection, "UPDATE collect.query_store_interval_wide_coverage SET filled_since = @since WHERE server_id = @server_id", ct,
            ("server_id", ServerId), ("since", End.AddHours(1)));
        await AssertEqualToOldStatementAsync(
            connection, viewer, End.AddHours(-24), End, yesterday.From, yesterday.To, null, expectTable: false, "no coverage", ct);
    }

    /// <summary>
    /// The review fix for #11493: a baseline whose end raw has aged past. Last week's baseline is that on a store whose raw keeps four days,
    /// so the raw rows at or before the baseline's end are deleted here and the table keeps them all. The last interval's table row was collected
    /// after the baseline's end. The baseline's executions and averages
    /// must be the sums of the table's rows for every interval that starts in it, the last one included, and the current window's
    /// columns must be the ones the old statement gave with all of raw in place.
    /// </summary>
    [Fact]
    public async Task TheTableRead_KeepsTheBaselinesLastInterval_WhereRawHasAgedPastTheBaselinesEnd()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11493 live test.");
        var ct = TestContext.Current.CancellationToken;
        using var loadedLegDeadline = LoadedLegDeadline();

        await using var scratch = await SeededStore.CloneAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await ExecAsync(connection, "SET search_path = collect, config, public", ct);
        await ExecAsync(connection, @"
INSERT INTO collect.query_store_health (config_id, capture_time, server_id, server_name, database_name, interval_length_minutes)
SELECT 114930 + row_number() OVER (), c, @server_id, 'srv', d, 60
FROM unnest(@dbs) AS dbs(d)
CROSS JOIN generate_series(@from::timestamp, @through::timestamp, interval '12 hours') AS caps(c)", ct,
            ("server_id", ServerId), ("dbs", Databases), ("from", SeedFrom), ("through", SeedThrough));
        await ExecAsync(connection, "UPDATE collect.query_store_interval_wide_coverage SET filled_since = @since WHERE server_id = @server_id", ct,
            ("server_id", ServerId), ("since", SeedFrom.AddDays(-1)));
        await using var viewer = new ViewerDataService(scratch.ConnectionString);

        var currentStart = End.AddHours(-24);
        var (from, to) = ViewerServerTab.ShiftComparisonRange(2, currentStart, End)!.Value;

        var filters = new string[]?[] { null, new[] { "dbB" } };
        var withRaw = new Dictionary<string, List<QueryStatsComparisonItem>>();
        foreach (var filter in filters)
        {
            withRaw[FilterLabel(filter)] = await ReadReferenceAsync(connection, currentStart, End, from, to, filter, ct);
        }

        await ExecAsync(connection, "DELETE FROM collect.query_store_stats WHERE server_id = @server_id AND collection_time <= @end", ct,
            ("server_id", ServerId), ("end", to));

        foreach (var filter in filters)
        {
            var label = FilterLabel(filter);
            await using var tableConnection = new NpgsqlConnection(connection.ConnectionString);
            await tableConnection.OpenAsync(ct);
            await ExecAsync(tableConnection, "SET search_path = collect, config, public", ct);
            var viaTable = await viewer.TryGetQueryStoreComparisonFromTableAsync(tableConnection, ServerId, currentStart, End, from, to, filter, keyTestReady: false, ct);
            Assert.NotNull(viaTable);

            /* The baseline side: the table's own rows, every interval that starts in the baseline, the one collected after its end included. */
            var filterSql = filter is null ? "" : "AND database_name = ANY(@dbs)";
            var interval = await TableSumsAsync(connection, $"interval_start_time_utc >= @from AND interval_start_time_utc < @to {filterSql}", from, to, filter, ct);
            var closed = await TableSumsAsync(connection, $"interval_start_time_utc >= @from AND collection_time <= @to {filterSql}", from, to, filter, ct);
            Assert.Contains(interval, kv => kv.Value.Exec > closed.GetValueOrDefault(kv.Key).Exec);

            var matched = 0;
            foreach (var row in viaTable!)
            {
                var key = (row.DatabaseName, row.QueryHash);
                var expectedBaseline = interval.GetValueOrDefault(key);
                Assert.True(expectedBaseline.Exec == row.BaselineExecutionCount, $"{label}: baseline executions of {row.DatabaseName}/{row.QueryHash}: the table rows sum to {expectedBaseline.Exec}, the read gave {row.BaselineExecutionCount}");
                if (expectedBaseline.Exec > 0)
                {
                    Assert.Equal(expectedBaseline.AvgDurationMs, row.BaselineAvgDurationMs, 6);
                    matched++;
                }
            }

            Assert.True(matched > 50, $"{label}: only {matched} rows carry a baseline, so the check proves little");

            /* The current window reads as it did with all of raw in place. */
            var currentMatched = 0;
            foreach (var row in viaTable)
            {
                var old = withRaw[label].FirstOrDefault(o => o.DatabaseName == row.DatabaseName && o.QueryHash == row.QueryHash);
                if (old is null || old.ExecutionCount == 0)
                {
                    continue;
                }

                Assert.Equal(old.ExecutionCount, row.ExecutionCount);
                Assert.Equal(old.AvgDurationMs, row.AvgDurationMs, 6);
                Assert.Equal(old.AvgCpuMs, row.AvgCpuMs, 6);
                Assert.Equal(Convert.ToDouble(old.AvgReads), Convert.ToDouble(row.AvgReads), 6);
                currentMatched++;
            }

            Assert.True(currentMatched > 50, $"{label}: only {currentMatched} rows carry the current window");

            var endToEnd = await viewer.GetQueryStoreComparisonAsync(ServerId, currentStart, End, from, to, filter, ct);
            Assert.Equal(Sorted(viaTable), Sorted(endToEnd));
        }
    }

    private static string FilterLabel(string[]? filter) => filter is null ? "filter none" : "filter dbB";

    /// <summary>The table's rows read directly (the statement under test is not involved): executions and the execution-weighted average duration per database and hash.</summary>
    private static async Task<Dictionary<(string Db, string Hash), (long Exec, double AvgDurationMs)>> TableSumsAsync(
        NpgsqlConnection connection, string predicate, DateTime from, DateTime to, string[]? filter, CancellationToken ct)
    {
        var sums = new Dictionary<(string Db, string Hash), (long Exec, double AvgDurationMs)>();
        await using var command = new NpgsqlCommand($@"
SELECT database_name, query_hash, SUM(execution_count)::bigint,
       SUM(execution_count * avg_duration_us::double precision) / NULLIF(SUM(execution_count), 0) / 1000.0
FROM collect.query_store_interval_wide
WHERE server_id = @server_id AND execution_count > 0 AND {predicate}
GROUP BY database_name, query_hash", connection);
        command.Parameters.AddWithValue("server_id", ServerId);
        command.Parameters.AddWithValue("from", DateTime.SpecifyKind(from, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue("to", DateTime.SpecifyKind(to, DateTimeKind.Unspecified));
        if (filter is not null)
        {
            command.Parameters.AddWithValue("dbs", filter);
        }

        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            sums[(reader.GetString(0), reader.GetString(1))] = (reader.GetInt64(2), reader.GetDouble(3));
        }

        return sums;
    }

    internal static async Task<List<QueryStatsComparisonItem>> ReadReferenceAsync(
        NpgsqlConnection connection, DateTime currentStart, DateTime currentEnd, DateTime baselineStart, DateTime baselineEnd,
        string[]? databaseFilter, CancellationToken ct)
    {
        var oldRows = new List<QueryStatsComparisonItem>();
        await using var command = new NpgsqlCommand(QueryStoreComparisonReferenceSql.Sql, connection);
        /* #11559: the old statement scans raw, and a loaded CI leg stretches it toward Npgsql's default 30 s. */
        command.CommandTimeout = 120;
        ViewerDataService.AddComparisonParameters(command, ServerId, currentStart, currentEnd, baselineStart, baselineEnd);
        command.Parameters.Add(ViewerDataService.DatabaseFilterParameter(databaseFilter));
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            oldRows.Add(new QueryStatsComparisonItem
            {
                DatabaseName = reader.IsDBNull(0) ? "" : reader.GetString(0),
                QueryHash = reader.IsDBNull(1) ? "" : reader.GetString(1),
                QueryText = reader.IsDBNull(2) ? "" : reader.GetString(2),
                ExecutionCount = reader.IsDBNull(3) ? 0 : Convert.ToInt64(reader.GetValue(3)),
                AvgDurationMs = reader.IsDBNull(4) ? 0 : Convert.ToDouble(reader.GetValue(4)),
                AvgCpuMs = reader.IsDBNull(5) ? 0 : Convert.ToDouble(reader.GetValue(5)),
                AvgReads = reader.IsDBNull(6) ? 0 : Convert.ToDouble(reader.GetValue(6)),
                BaselineExecutionCount = reader.IsDBNull(7) ? 0 : Convert.ToInt64(reader.GetValue(7)),
                BaselineAvgDurationMs = reader.IsDBNull(8) ? 0 : Convert.ToDouble(reader.GetValue(8)),
                BaselineAvgCpuMs = reader.IsDBNull(9) ? 0 : Convert.ToDouble(reader.GetValue(9)),
                BaselineAvgReads = reader.IsDBNull(10) ? 0 : Convert.ToDouble(reader.GetValue(10)),
            });
        }

        return oldRows;
    }

    private static async Task<List<Item>> AssertEqualToOldStatementAsync(
        NpgsqlConnection connection, ViewerDataService viewer,
        DateTime currentStart, DateTime currentEnd, DateTime baselineStart, DateTime baselineEnd,
        string[]? databaseFilter, bool expectTable, string label, CancellationToken ct)
    {
        var oldRows = await ReadReferenceAsync(connection, currentStart, currentEnd, baselineStart, baselineEnd, databaseFilter, ct);

        var expected = Sorted(oldRows);
        Assert.True(expected.Count > 0, $"{label}: the old statement returned no rows, so the comparison would prove nothing");
        /* The text column is compared too, so the reference must hold both kinds of text for the comparison to prove the text step. */
        Assert.Contains(expected, i => i.Text.StartsWith("inline text of ", StringComparison.Ordinal));
        Assert.Contains(expected, i => i.Text.StartsWith("side text of ", StringComparison.Ordinal));

        await using var tableConnection = new NpgsqlConnection(connection.ConnectionString);
        await tableConnection.OpenAsync(ct);
        await ExecAsync(tableConnection, "SET search_path = collect, config, public", ct);
        var viaTable = await viewer.TryGetQueryStoreComparisonFromTableAsync(
            tableConnection, ServerId, currentStart, currentEnd, baselineStart, baselineEnd, databaseFilter, keyTestReady: false, ct);
        if (expectTable && viaTable is null)
        {
            /* #11559: the read gave up where the table was expected. Name why in the failure, so a CI failure shows its own cause. */
            Assert.Fail($"{label}: the table read returned null where the table was expected. Table read failure: [{viewer.LastComparisonTableReadFailure ?? "none"}]. {await DescribeFallbackAsync(tableConnection, currentStart, currentEnd, baselineStart, baselineEnd, ct)}");
        }

        Assert.Equal(expectTable, viaTable is not null);
        if (viaTable is not null)
        {
            Assert.Equal(expected, Sorted(viaTable));
        }

        /* The public read lands on the same rows whichever source it took. */
        var endToEnd = await viewer.GetQueryStoreComparisonAsync(ServerId, currentStart, currentEnd, baselineStart, baselineEnd, databaseFilter, ct);
        Assert.Equal(expected, Sorted(endToEnd));
        return expected;
    }

    /// <summary>
    /// #11559: why the table read may have returned null. The batches the interval table's apply recorded as pending (any pending batch
    /// makes the gate say raw for every window) with their failure text, the coverage row, and the gate's answer for each window (a window
    /// the gate sends to the table means the read's own statement failed instead).
    /// </summary>
    private static async Task<string> DescribeFallbackAsync(
        NpgsqlConnection connection, DateTime currentStart, DateTime currentEnd, DateTime baselineStart, DateTime baselineEnd, CancellationToken ct)
    {
        var parts = new List<string>();
        await using (var pending = new NpgsqlCommand(
            "SELECT count(*), string_agg(DISTINCT left(failure, 200), ' | ') FROM collect.query_store_interval_wide_pending WHERE server_id = @server_id", connection))
        {
            pending.Parameters.AddWithValue("server_id", ServerId);
            await using var reader = await pending.ExecuteReaderAsync(ct);
            await reader.ReadAsync(ct);
            parts.Add($"pending batches {reader.GetInt64(0)}, failure text [{(reader.IsDBNull(1) ? "" : reader.GetString(1))}]");
        }

        await using (var coverage = new NpgsqlCommand(
            "SELECT coalesce(filled_since::text, 'null'), coalesce(applied_through::text, 'null') FROM collect.query_store_interval_wide_coverage WHERE server_id = @server_id", connection))
        {
            coverage.Parameters.AddWithValue("server_id", ServerId);
            await using var reader = await coverage.ExecuteReaderAsync(ct);
            parts.Add(await reader.ReadAsync(ct) ? $"coverage filled_since {reader.GetString(0)}, applied_through {reader.GetString(1)}" : "no coverage row");
        }

        foreach (var (name, start, end) in new[] { ("current", currentStart, currentEnd), ("baseline", baselineStart, baselineEnd) })
        {
            var plan = await QueryStoreIntervalWide.ResolveReadAsync(
                connection, ServerId, start, end, end, QueryStoreIntervalWide.GridWideMinWindow, 30, null,
                QueryStoreIntervalWide.LegacyRows.Allow, ct, splitAtLiteralEnd: true);
            parts.Add($"{name} window gate: {(plan.UseTable ? "table" : plan.DecisionFailed ? "decision failed" : "raw")}");
        }

        return string.Join("; ", parts);
    }

    /// <summary>
    /// #13853: once the index over the rows without an interval start is built, the read has narrower bounds and returns the same rows: a late group, a left out database,
    /// an open interval and rows at the wide bounds. The rows written last show the bounds: two run hours outside their own interval, which Query Store does not store, and
    /// one of a server whose clock runs further ahead than <see cref="QueryStoreIntervalWide.FirstExecUpperSlack"/>, collected before the rollup's first hour.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task TheReadBoundedByTheIntervals_ReturnsTheRowsOfTheWideBounds(bool rollup)
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #13853 live test.");
        var ct = TestContext.Current.CancellationToken;
        using var loadedLegDeadline = LoadedLegDeadline();
        await using var scratch = await QueryStoreComparisonHourlyReadLiveTests.BuiltDays.CloneAsync(baseCs!, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using var connection = await postgres.OpenConnectionAsync(ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        var (lo, hi) = (End.AddMinutes(-20).AddHours(-24), End.AddMinutes(-20));
        Task WriteAsync(string database, long queryId, string hash, DateTime firstExecution, DateTime collectedAt, long executions, DateTime? intervalStart = null) =>
            QueryStoreComparisonHourlyReadLiveTests.WriteExtraAsync(
                postgres, collectedAt, QueryStoreComparisonHourlyReadLiveTests.ExtraRow(database, queryId, hash, firstExecution, collectedAt, executions, intervalStart), ct);
        await ExecAsync(connection, @"
INSERT INTO collect.query_store_health (config_id, capture_time, server_id, server_name, database_name, interval_length_minutes)
SELECT 138530 + row_number() OVER (), c, @server_id, 'srv', d, 60
FROM unnest(ARRAY['dbA', 'dbB', 'dbC']) AS dbs(d)
CROSS JOIN generate_series(@from::timestamp, @through::timestamp, interval '12 hours') AS caps(c)", ct,
            ("server_id", ServerId), ("from", SeedFrom), ("through", SeedThrough));

        await WriteAsync("dbA", 73001, "0xE3000001", lo.AddHours(-3), lo.AddMinutes(1), 1_100_000);
        await WriteAsync("dbA", 73002, "0xE3000002", hi.AddHours(11), hi.AddMinutes(-1), 1_200_000);
        await ExecAsync(connection, "UPDATE collect.query_store_interval_wide SET interval_start_time_utc = NULL, interval_end_time_utc = NULL WHERE server_id = @server_id AND query_id IN (73001, 73002)", ct, ("server_id", ServerId));
        await WriteAsync("dbA", 73003, "0xE3000003", lo, lo.AddMinutes(30), 1_300_000);
        await WriteAsync("dbA", 73004, "0xE3000004", hi.AddSeconds(-1), hi.AddMinutes(5), 1_400_000, intervalStart: hi.AddHours(-1));
        await WriteAsync("dbA", 73008, "0xE3000008", lo.AddHours(12), lo.AddMinutes(33), 1_450_000);
        await WriteAsync("dbC", 73005, "0xE3000005", hi.AddHours(-1), hi.AddMinutes(6), 1_500_000);
        if (!rollup)
        {
            await ExecAsync(connection, "DELETE FROM collect.query_store_compose_stamp_hours", ct);
        }

        await using (var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, ct))
        {
            var hour = TimeSpan.FromHours(1);
            foreach (var day in new[] { 0, -1 })
            {
                var plan = await ViewerDataService.ReadComparisonHourlyPlanAsync(
                    connection, transaction, ServerId, lo.AddDays(day), hi.AddDays(day), QueryStoreIntervalWide.EdgeMarginFor(hour), ct, useDailyTable: true, longestSpan: hour);
                Assert.Equal(rollup, plan?.SummaryHours.Contains(lo.AddDays(day).AddHours(1)) ?? false);
            }
        }

        var window = new PerformanceMonitor.Common.QueryStoreFinishedIntervals.Window(lo, hi, true)
        {
            LeftOut = ["dbC"],
            Late = [new(lo.AddHours(-1), hi.AddHours(-1), ["dbB"])],
        };
        async Task<List<Item>> ReadAsync()
        {
            var rows = (await viewer.GetFinishedQueryStoreComparisonAsync(ServerId, window, (from, to) => (from.AddDays(-1), to.AddDays(-1)), null, null, ct))
                .Select(Of).OrderBy(i => i.ToString(), StringComparer.Ordinal).ToList();
            Assert.Null(viewer.LastComparisonTableReadFailure);
            return rows;
        }

        var wide = await ReadAsync();
        foreach (var (hash, executions) in new[] { ("0xE3000001", 1_100_000L), ("0xE3000002", 1_200_000L), ("0xE3000003", 1_300_000L), ("0xE3000004", 1_400_000L), ("0xE3000008", 1_450_000L) })
        {
            Assert.Contains(wide, i => i.Hash == hash && i.Exec == executions);
        }

        Assert.DoesNotContain(wide, i => i.Db == "dbC");
        Assert.Contains(wide, i => i.Db == "dbB" && i.Exec > 0 && i.BExec > 0);

        await QueryStoreBackgroundIndexes.EnsureAsync(
            connection, QueryStoreBackgroundIndexes.WideNullStartFirstExec, Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance, ct);
        Assert.True(await QueryStoreBackgroundIndexes.IsBuiltAsync(connection, null, QueryStoreBackgroundIndexes.WideNullStartFirstExec, 30, ct));
        Assert.Equal(wide, await ReadAsync());

        await WriteAsync("dbA", 73006, "0xE3000006", lo.AddHours(-3), lo.AddMinutes(31), 1_600_000, intervalStart: lo);
        await WriteAsync("dbA", 73007, "0xE3000007", hi.AddHours(3), hi.AddMinutes(7), 1_700_000, intervalStart: hi.AddHours(-1));
        if (rollup)
        {
            await WriteAsync("dbA", 73009, "0xE3000009", lo.AddHours(14), lo.AddMinutes(32), 1_800_000);
        }

        Assert.Equal(wide, await ReadAsync());
    }

    /// <summary>#13522: a query tag cuts both windows before their first 100 are picked, in the daily table, the hourly rollup and the interval table alike.</summary>
    [Fact]
    public async Task AQueryTag_PicksItsFirst100AmongTheTagsOwnRows_FromEverySourceOfTheRead()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #13522 live test.");
        var ct = TestContext.Current.CancellationToken;
        using var loadedLegDeadline = LoadedLegDeadline();
        await using var scratch = await QueryStoreComparisonHourlyReadLiveTests.BuiltDays.CloneAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await ExecAsync(connection, "SET search_path = collect, config, public", ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);

        var current = (From: SeedFrom.AddDays(6).AddMinutes(380), To: End);
        var baseline = (From: SeedFrom.AddDays(2).AddMinutes(380), To: SeedFrom.AddDays(5).AddMinutes(1220));
        var margin = QueryStoreIntervalWide.PurgeEdgeMargin;
        List<Item> every;
        await using (var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, ct))
        {
            foreach (var (from, to) in new[] { current, baseline })
            {
                var plan = await ViewerDataService.ReadComparisonHourlyPlanAsync(connection, transaction, ServerId, from, to, margin, ct, useDailyTable: true, longestSpan: TimeSpan.FromHours(1));
                Assert.True(plan is { SummaryDays.Count: > 0, SummaryHours.Count: > 0, WideRanges.Count: > 0 });
            }

            /* The oracle: the interval-table read with no cut to speak of. */
            var uncut = ViewerDataService.QueryStoreComparisonTableSql(true, margin, true, margin).Replace("LIMIT 100", "LIMIT 100000", StringComparison.Ordinal);
            await using var command = new NpgsqlCommand(uncut, connection, transaction);
            ViewerDataService.AddComparisonParameters(command, ServerId, current.From, current.To, baseline.From, baseline.To);
            command.Parameters.Add(ViewerDataService.DatabaseFilterParameter(null));
            every = Sorted(await ViewerDataService.ReadComparisonRowsAsync(command, ct));
        }

        async Task<List<Item>> ReadAsync(string? tag) => Sorted(await viewer.GetQueryStoreComparisonAsync(
            ServerId, current.From, current.To, baseline.From, baseline.To, null, null, ct, tags: await viewer.ResolveQueryTagFilterAsync(tag, ct)));
        var all = await ReadAsync(null);
        var shown = all.Select(i => i.Hash).ToHashSet(StringComparer.Ordinal);
        var outside = every.First(i => i.Hash.Length > 0 && i.Exec > 0 && i.BExec > 0 && !shown.Contains(i.Hash)).Hash;
        var top = all.Where(i => i.Hash.Length > 0 && i.BExec > 0).MaxBy(i => i.Exec)!.Hash;
        await QueryTagReadsTierLiveTests.TagAsync(connection, ServerId, "hash", "CompareTag", [outside, top], ct);

        Assert.Equal(every.Where(i => i.Hash == outside || i.Hash == top), await ReadAsync("CompareTag"));
        var untagged = await ReadAsync(ViewerDataService.UntaggedChoice);
        Assert.True(untagged.Count >= 100, $"untagged answered {untagged.Count} rows");
        Assert.DoesNotContain(untagged, i => i.Hash == outside || i.Hash == top);
        Assert.Null(viewer.LastComparisonTableReadFailure);

        /* #13812: with the six most executed statements WAITFOR shells, the next ranked ones take their places in both windows.
           The store has a statement with a NULL database, and the text table takes none, so the six are named ones. */
        var shells = every.Where(i => i.Hash.Length > 0 && i.Db.Length > 0).OrderByDescending(i => i.Exec).Select(i => i.Hash).Distinct().Take(6).ToArray();
        await ExecAsync(connection, @"
INSERT INTO collect.query_store_text (server_id, database_name, query_id, query_sql_text, last_seen)
SELECT DISTINCT server_id, database_name, query_id, 'WaitFor Delay ''00:00:01''', now()
FROM collect.query_store_stats
WHERE server_id = @server_id AND query_hash = ANY(@hashes)
ON CONFLICT (server_id, database_name, query_id) DO UPDATE SET query_sql_text = EXCLUDED.query_sql_text", ct, ("server_id", ServerId), ("hashes", shells));
        var queries = every.Where(i => !shells.Contains(i.Hash)).ToList();
        IEnumerable<Item> First100(Func<Item, long> executions) => queries.Where(i => executions(i) > 0)
            .OrderByDescending(executions).ThenBy(i => i.Hash, StringComparer.Ordinal).ThenBy(i => i.Db, StringComparer.Ordinal).Take(100);
        /* A NULL and an empty hash read the same, so the counts tell the two rows apart. */
        static IEnumerable<string> Keys(IEnumerable<Item> items) => items.Select(i => $"{i.Db}|{i.Hash}|{i.Exec}|{i.BExec}").Order(StringComparer.Ordinal);
        Assert.Equal(Keys(First100(i => i.Exec).Union(First100(i => i.BExec))), Keys(await ReadAsync(null)));
        Assert.Null(viewer.LastComparisonTableReadFailure);
    }

    /// <summary>The store that <see cref="SeedAsync"/> fills, built once and cloned per test. The hourly read's tests build on it too.</summary>
    internal static readonly PreparedStore SeededStore = new(parent: null, async (_, connectionString, ct) =>
    {
        await using var postgres = NpgsqlDataSource.Create(connectionString);
        await SeedAsync(postgres, ct);
    });

    /// <summary>
    /// Hourly intervals from <see cref="SeedFrom"/> to <see cref="SeedThrough"/>, each with three snapshots of growing counts and averages
    /// (collected 10 and 35 minutes into the interval and 5 minutes into the next hour), two databases, and 70 statements per database.
    /// Statement 18 exists only in the 24 hours before <see cref="End"/> and statement 19 only in the 24 hours before that and in the day a week
    /// earlier, so each pick has statements in one period only.
    /// </summary>
    private static async Task SeedAsync(NpgsqlDataSource postgres, CancellationToken ct)
    {
        var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator());
        var context = new CollectorContext { ServerId = ServerId, ServerName = "srv", CollectionTime = DateTime.UtcNow, Deltas = new CollectorDeltaCalculator() };
        var server = new ServerRuntime
        {
            Config = new MonitoredServer { Name = "srv", Host = "srv" }, ConnectionString = "Server=srv",
            Target = new CollectorTargetInfo { SqlMajorVersion = 16 }, StorageName = "srv", ServerId = ServerId, EngineEdition = 3,
        };

        var currentFrom = End.AddHours(-24);
        var hours = (int)(SeedThrough - SeedFrom).TotalHours;
        for (var h = 0; h < hours; h++)
        {
            var start = SeedFrom.AddHours(h);
            for (var snap = 0; snap < 3; snap++)
            {
                var collectedAt = snap switch { 0 => start.AddMinutes(10), 1 => start.AddMinutes(35), _ => start.AddMinutes(65) };
                var list = new List<QueryStoreCollector.Row>();
                for (var d = 0; d < Databases.Length; d++)
                {
                    for (var q = 0; q < StatementsPerDatabase; q++)
                    {
                        var onlyCurrent = q == 18;
                        var onlyBaselines = q == 19;
                        if ((onlyCurrent && start < currentFrom)
                            || (onlyBaselines && !((start >= currentFrom.AddHours(-24) && start < currentFrom.AddHours(-1)) || (start >= End.AddDays(-8) && start < End.AddDays(-7)))))
                        {
                            continue;
                        }

                        var qid = d * 1000 + q + 1;
                        if (q != 18 && q != 19 && (qid * 7 + h * 13) % 10 >= 7)
                        {
                            continue;
                        }

                        list.Add(MemberRow(d, q, qid, h, start, collectedAt, snap));
                        if (q % 10 == 0)
                        {
                            /* A second query_id under the same hash, so MAX has two members' text to choose from (#2150). */
                            list.Add(MemberRow(d, q, qid + 500, h, start, collectedAt, snap));
                        }
                    }
                }

                await runner.WriteBackfillBatchAsync(QueryStoreCollector.Instance, list, server, collectedAt, context, ct);
            }
        }

        /* Text for every third query_id lives in the side table and wins over the inline text, so the statement's COALESCE is read both ways. */
        await using var connection = await postgres.OpenConnectionAsync(ct);
        await ExecAsync(connection, @"
INSERT INTO collect.query_store_text (server_id, database_name, query_id, query_sql_text, last_seen)
SELECT DISTINCT server_id, database_name, query_id, 'side text of ' || query_id, now()
FROM collect.query_store_stats
WHERE server_id = @server_id AND query_id % 3 = 0", ct, ("server_id", ServerId));

        /* #13160: an automatic ANALYZE that lands partway through this seed leaves statistics from before most of the rows, and the planner then picks a plan
           several times slower than the right one. */
        await ExecAsync(connection, "ANALYZE collect.query_store_stats", ct);
        await ExecAsync(connection, "ANALYZE collect.query_store_interval_wide", ct);
        await ExecAsync(connection, "ANALYZE collect.query_store_text", ct);
    }

    internal static QueryStoreCollector.Row MemberRow(int d, int q, int qid, int h, DateTime start, DateTime collectedAt, int snap) => new()
    {
        QueryText = "inline text of " + qid.ToString(System.Globalization.CultureInfo.InvariantCulture),
        DatabaseName = Databases[d], QueryId = qid, PlanId = qid * 10, ExecutionTypeDesc = "Regular",
        FirstExecutionTime = start, LastExecutionTime = collectedAt < start.AddHours(1) ? collectedAt : start.AddMinutes(59),
        QueryHash = "0x" + (d * 100 + q).ToString("X8", System.Globalization.CultureInfo.InvariantCulture),
        QueryPlanHash = "0x" + (qid * 10).ToString("X8", System.Globalization.CultureInfo.InvariantCulture),
        ExecutionCount = (snap + 1) * (1 + q % 5) * (1 + (h % 3)),
        AvgCpuTimeUs = 100 + q + snap * 10 + h % 7, AvgDurationUs = 300 + q * 2 + snap * 20, AvgLogicalIoReads = 50 + q + snap * 5,
        ReplicaRole = null, RuntimeStatsIntervalId = 1000 + h, IntervalStartTimeUtc = start, IntervalEndTimeUtc = start.AddHours(1),
    };

    internal static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct, params (string Name, object Value)[] parameters)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        foreach (var (name, value) in parameters)
        {
            command.Parameters.AddWithValue(name, value is DateTime t ? DateTime.SpecifyKind(t, DateTimeKind.Unspecified) : value);
        }

        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>
    /// #13342: a query that runs equally often in every interval shows no change, though the range ends inside an interval that has half its runs,
    /// and though the last collection of an interval came just before its end in the current window and just after it in the baseline.
    /// Last week is read once with its raw rows and once with the interval table alone. A database with one-day intervals beside it is left out.
    /// </summary>
    [Theory]
    [InlineData(60, false)]
    [InlineData(15, false)]
    [InlineData(60, true)]
    public async Task ASteadyQuery_ShowsNoChange_WhateverTheMinute(int intervalMinutes, bool dayLong)
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #13342 live test.");
        var ct = TestContext.Current.CancellationToken;
        using var loadedLegDeadline = LoadedLegDeadline();
        await using var scratch = await SteadyQueryStoreSeed.CreateAsync(baseCs!, intervalMinutes, ct, dayLong);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);

        async Task CheckAsync(string source, int pick)
        {
            foreach (var hours in SteadyQueryStoreSeed.Hours(intervalMinutes))
            {
                var label = $"{source}, pick {pick}, {hours} h";
                var end = SteadyQueryStoreSeed.PickedEnd;
                var window = await viewer.ResolveFinishedQueryStoreWindowAsync(SteadyQueryStoreSeed.ServerId, end.AddHours(-hours), end, null, ct);
                var (from, to) = ViewerServerTab.ShiftComparisonRange(pick, window.Start, window.End)!.Value;
                var row = Assert.Single(await viewer.GetFinishedQueryStoreComparisonAsync(
                    SteadyQueryStoreSeed.ServerId, window, (s, e) => ViewerServerTab.ShiftComparisonRange(pick, s, e)!.Value, null, null, ct));
                Assert.Equal(dayLong ? [SteadyQueryStoreSeed.DayLongDatabase] : [], window.LeftOut);
                var expected = SteadyQueryStoreSeed.Executions * hours * 60 / intervalMinutes;
                Assert.True(row.ExecutionCount == expected && row.BaselineExecutionCount == expected, $"{label}: {row.ExecutionCount} against {row.BaselineExecutionCount}, not {expected}");
                Assert.Equal(SteadyQueryStoreSeed.OpenStart(intervalMinutes), window.End);

                var banner = ViewerServerTab.FinishedBannerText(window, (from, to), t => t.ToString("HH:mm", System.Globalization.CultureInfo.InvariantCulture));
                Assert.Contains(window.End.ToString("HH:mm", System.Globalization.CultureInfo.InvariantCulture), banner, StringComparison.Ordinal);
            }
        }

        await CheckAsync("raw", 1);
        await CheckAsync("raw", 2);
        await SteadyQueryStoreSeed.DropRawOfLastWeekAsync(connection, ct);
        await CheckAsync("the baseline from the interval table", 2);

        async Task<PerformanceMonitor.Common.QueryStoreFinishedIntervals.Window> AfterRunAsync(DateTime end, DateTime? loggedAt, string status = "SUCCESS", int durationMs = 1000)
        {
            if (loggedAt is { } at)
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status) SELECT COALESCE(max(log_id), 0) + 1, $1, $2, 'query_store', $3, $4, $5 FROM collect.collection_log",
                    SteadyQueryStoreSeed.ServerId, SteadyQueryStoreSeed.ServerName, at, durationMs, status);
            }

            return await viewer.ResolveFinishedQueryStoreWindowAsync(SteadyQueryStoreSeed.ServerId, end.AddHours(-1), end, null, ct);
        }

        /* The newest rows are of a run that is not in the log: it is still going, and has not read every database. */
        var openStart = SteadyQueryStoreSeed.OpenStart(intervalMinutes);
        Assert.Equal(openStart.AddMinutes(-intervalMinutes), (await AfterRunAsync(SteadyQueryStoreSeed.PickedEnd, openStart.AddMinutes(-10))).End);

        /* Ten hours later with no new row: a stopped collector has no window. A good run shows what had finished when it began. */
        var later = SteadyQueryStoreSeed.PickedEnd.AddHours(10);
        Task<PerformanceMonitor.Common.QueryStoreFinishedIntervals.Window> LaterAsync(DateTime? loggedAt = null, string status = "SUCCESS", int durationMs = 1000) =>
            AfterRunAsync(later, loggedAt, status, durationMs);

        Assert.False((await LaterAsync()).HasInterval);
        Assert.False((await LaterAsync(later.AddMinutes(-2), "ERROR")).HasInterval);
        var border = later.AddMinutes(-(later.Minute % intervalMinutes));
        var running = await LaterAsync(border.AddMinutes(1), durationMs: 120_000);
        Assert.Equal((border.AddMinutes(-intervalMinutes), true), (running.End, running.HasInterval));
        Assert.Equal(border, (await LaterAsync(later.AddMinutes(-2))).End);
    }

    /// <summary>
    /// #13437: a steady query shows no change when the newest run failed to read its database halfway through an interval, picked alone or among all, and its
    /// executions per hour are compared over the intervals that count when collection began inside the baseline.
    /// </summary>
    [Fact]
    public async Task ASteadyQuery_ShowsNoChange_AfterAFailedRead_AndWhenCollectionBeganInTheBaseline()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #13437 live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await SteadyQueryStoreSeed.CreateAsync(baseCs!, 60, ct, dayLong: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        var end = SteadyQueryStoreSeed.PickedEnd;

        async Task<(QueryStatsComparisonItem Row, DateTime? CountedFrom, DateTime BaselineFrom, DateTime BaselineTo)> CompareAsync(IReadOnlyList<string>? databases)
        {
            var window = await viewer.ResolveFinishedQueryStoreWindowAsync(SteadyQueryStoreSeed.ServerId, end.AddHours(-4), end, 1, databases, ct);
            Task<DateTime?>? started = null;
            var row = Assert.Single(await viewer.GetFinishedQueryStoreComparisonAsync(
                SteadyQueryStoreSeed.ServerId, window, (s, e) => (s.AddDays(-1), e.AddDays(-1)), databases, null, ct, read => started = read));
            return (row, started is null ? null : await started, window.Start.AddDays(-1), window.End.AddDays(-1));
        }

        /* The run at 14:03 the day before is the first. It stored the interval that began at 13:00, the second of the baseline. */
        await SteadyQueryStoreSeed.BeginAtAsync(connection, SteadyQueryStoreSeed.OpenStart(60).AddDays(-1).AddHours(-2).AddMinutes(3), ct);
        var either = await CompareAsync(null);
        Assert.Equal(SteadyQueryStoreSeed.Executions * (either.BaselineTo - either.CountedFrom!.Value).TotalHours, either.Row.BaselineExecutionCount);
        await SteadyQueryStoreSeed.ReadRawOnlyAsync(connection, ct);
        var began = await CompareAsync(null);
        Assert.Equal((4L * SteadyQueryStoreSeed.Executions, 3L * SteadyQueryStoreSeed.Executions), (began.Row.ExecutionCount, began.Row.BaselineExecutionCount));
        Assert.Equal(began.BaselineFrom.AddHours(1), began.CountedFrom);

        await SteadyQueryStoreSeed.FailTheLastReadAsync(connection, 60, end.AddMinutes(-2), ct);
        foreach (var databases in new IReadOnlyList<string>?[] { null, ["d"] })
        {
            var (row, _, _, _) = await CompareAsync(databases);
            Assert.Equal(4L * SteadyQueryStoreSeed.Executions, row.ExecutionCount);
        }

        /* A good run before the baseline: the server was watched and the start was quiet, so the baseline starts at its rows, as it does for any source. */
        await SteadyQueryStoreSeed.LogRunsAsync(connection, began.BaselineFrom.AddMinutes(-5), began.BaselineFrom.AddMinutes(-5), failed: false, ct);
        Assert.Equal(began.BaselineFrom.AddMinutes(123), (await CompareAsync(null)).CountedFrom);
    }

    /// <summary>
    /// #13931: the window names a compared database with a skipped range in either period, also one without a row, and stays the same window. A range between
    /// the periods, one after a late database's own window, or one the backfill has read names none.
    /// </summary>
    [Fact]
    public async Task TheWindow_NamesTheDatabasesWithASkippedRange_InEitherPeriod()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #13931 live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await SteadyQueryStoreSeed.CreateAsync(baseCs!, 60, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        var end = SteadyQueryStoreSeed.PickedEnd;

        Task<PerformanceMonitor.Common.QueryStoreFinishedIntervals.Window> WindowAsync(IReadOnlyList<string>? databases = null) =>
            viewer.ResolveFinishedQueryStoreWindowAsync(SteadyQueryStoreSeed.ServerId, end.AddHours(-4), end, 1, databases, ct);

        var whole = await WindowAsync();
        Assert.True(whole.HasInterval);
        Assert.Empty(whole.Skipped);
        Assert.Equal("", whole.SkippedNote);

        async Task AssertSkippedAsync(string[] expected, string database, DateTime from, DateTime to, IReadOnlyList<string>? databases = null)
        {
            await SteadyQueryStoreSeed.SkipAsync(connection, database, (from, to), ct);
            var window = await WindowAsync(databases);
            Assert.Equal(expected, window.Skipped);
            Assert.Equal(expected.Length > 0, window.SkippedNote.Length > 0);
            if (databases is null)
            {
                Assert.Equal((whole.Start, whole.End), (window.Start, window.End));
            }

            await SteadyQueryStoreSeed.SkipAsync(connection, database, null, ct);
            Assert.Empty((await WindowAsync(databases)).Skipped);
        }

        var (inPicked, inBaseline) = (whole.Start.AddMinutes(70), whole.Start.AddDays(-1).AddMinutes(70));
        await AssertSkippedAsync(["d"], "d", inPicked, inPicked.AddMinutes(50));
        await AssertSkippedAsync(["d"], "d", inPicked, inPicked.AddMinutes(50), ["d"]);
        await AssertSkippedAsync([], "d", inPicked, inPicked.AddMinutes(50), ["other"]);
        await AssertSkippedAsync(["d"], "d", inBaseline, inBaseline.AddMinutes(50));
        await AssertSkippedAsync([], "d", whole.End.AddDays(-1), whole.Start);
        await AssertSkippedAsync(["norow"], "norow", inPicked, inPicked.AddMinutes(50));

        await SteadyQueryStoreSeed.FailTheLastReadAsync(connection, 60, end.AddMinutes(-2), ct);
        whole = await WindowAsync();
        var own = Assert.Single(whole.Late);
        Assert.True(own.End < whole.End);
        await AssertSkippedAsync([], "d", own.End, whole.End);
        await AssertSkippedAsync(["d"], "d", own.End.AddMinutes(-50), whole.End);
    }

    /// <summary>
    /// #13665: two databases, one read-only from noon of the current range on, then through the baseline's first part instead. Its rows are not GONE in the one
    /// and not NEW in the other, and the other database's rows are as before.
    /// </summary>
    [Fact]
    public async Task ADatabaseThatWentReadOnlyInOnePeriod_HasNoGoneAndNoNew()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #13665 live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await SteadyQueryStoreSeed.CreateAsync(baseCs!, 60, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var end = SteadyQueryStoreSeed.PickedEnd;
        var noon = end.Date.AddHours(12);
        await SteadyQueryStoreSeed.LogRunsAsync(connection, end.AddDays(-3), end, failed: false, ct);
        await SteadyQueryStoreSeed.AddDatabaseReadOnlyFromAsync(connection, "full", noon, ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);

        async Task<(Dictionary<string, QueryStatsComparisonItem> Rows, PerformanceMonitor.Common.ComparedQueryStores Stores)> CompareAsync(DateTime from, DateTime to)
        {
            var baseline = (From: from.AddDays(-1), To: to.AddDays(-1));
            var rows = await viewer.GetQueryStoreComparisonAsync(SteadyQueryStoreSeed.ServerId, from, to, baseline.From, baseline.To, cancellationToken: ct);
            ComparisonItemBase.StampWindows(rows, from, to, baseline.From, baseline.To);
            ComparisonBaselineNote.Bind("banner", rows, readsQueryStore: true);
            string[] databases = ["d", "full"];
            var stores = new PerformanceMonitor.Common.ComparedQueryStores(
                await viewer.ReadQueryStoreStopsAsync(SteadyQueryStoreSeed.ServerId, from, to, databases, ct),
                await viewer.ReadQueryStoreStopsAsync(SteadyQueryStoreSeed.ServerId, baseline.From, baseline.To, databases, ct));
            var verdict = await viewer.JudgeComparedRangeAsync(SteadyQueryStoreSeed.ServerId, "query_store", from, to, readRaw: true, overRows: true, ct);
            Assert.True(verdict.IsAllClear, verdict.Sentence);
            ComparisonBaselineNote.NoteCurrent(rows, verdict, "query_store", (from, to), stores);
            return (rows.ToDictionary(r => r.DatabaseName), stores);
        }

        /* The whole day has rows of both in both periods. */
        var day = await CompareAsync(end.Date.AddHours(-7), end.Date.AddHours(16));
        Assert.Equal(("full", (DateTime?)noon, (DateTime?)null), Assert.Single(day.Stores.Current!) is var stop ? (stop.DatabaseName, stop.From, stop.Until) : default);
        Assert.Empty(day.Stores.Baseline!);
        Assert.Null(day.Rows["full"].ExecutionDeltaPct);
        Assert.NotNull(day.Rows["d"].ExecutionDeltaPct);

        /* A second state in the same stop: still one stop from noon on, and no single state is named. */
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO collect.query_store_health (config_id, capture_time, server_id, server_name, database_name, actual_state, interval_length_minutes) VALUES (9999, $2, $1, 'steady', 'full', 'OFF', 60)",
            SteadyQueryStoreSeed.ServerId, noon.AddHours(1));
        var twoStates = Assert.Single((await viewer.ReadQueryStoreStopsAsync(SteadyQueryStoreSeed.ServerId, end.Date.AddHours(-7), end.Date.AddHours(16), ["full"], ct))!);
        Assert.Equal((null, (DateTime?)noon, 1L), (twoStates.State, twoStates.From, twoStates.Times));

        /* The afternoon has a row of the stopped database in the baseline alone. */
        var afternoon = await CompareAsync(noon.AddHours(1), noon.AddHours(4));
        Assert.Equal((0L, true), (afternoon.Rows["full"].ExecutionCount, afternoon.Rows["full"].BaselineExecutionCount > 0));
        Assert.Equal(("", (double?)null), (afternoon.Rows["full"].StatusBadge, afternoon.Rows["full"].ExecutionDeltaPct));

        /* The same database, stopped the day before instead. */
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "UPDATE collect.query_store_health SET actual_state = CASE WHEN capture_time < $2 THEN 'READ_ONLY' ELSE 'READ_WRITE' END WHERE server_id = $1 AND database_name = 'full'",
            SteadyQueryStoreSeed.ServerId, end.Date.AddHours(-1));
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "DELETE FROM collect.query_store_stats WHERE server_id = $1 AND database_name = 'full' AND collection_time < $2", SteadyQueryStoreSeed.ServerId, end.Date.AddHours(-1));
        var morning = await CompareAsync(noon.AddHours(-5), noon.AddHours(-1));
        Assert.Equal((true, 0L), (morning.Rows["full"].ExecutionCount > 0, morning.Rows["full"].BaselineExecutionCount));
        Assert.Empty(morning.Stores.Current!);
        Assert.Equal("full", Assert.Single(morning.Stores.Baseline!).DatabaseName);
        Assert.Equal("", morning.Rows["full"].StatusBadge);
        Assert.NotNull(morning.Rows["d"].ExecutionDeltaPct);
    }
}
