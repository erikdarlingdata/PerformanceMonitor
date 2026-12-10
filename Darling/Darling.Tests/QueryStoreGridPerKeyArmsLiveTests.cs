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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11061: the grid's by-keys statements with every interval-table arm read once per kept (database_name, query_id) pair
/// (<see cref="ViewerDataService.PerKeyStatement"/>). The per-key text of each of the four statements must return the rows of the by-keys text it
/// stands in for, column for column and in order, and its plan must search each interval leaf once per distinct pair. The store has day
/// partitions, as the partition job makes them, so every arm reads several leaves, some of them empty. The seed holds groups in three databases,
/// groups that share a database name or a query id with a kept key, a key kept with two plans, a group with a NULL database name and one with a
/// NULL query id, rows with and without an interval start in the margin arm, the closed-day run and the open arm, a row on each edge of the
/// window, and rows of the kept pairs before the window.
/// </summary>
[Collection(ViewerLoggerStaticsCollection.Name)]
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every test reaches DARLING_TEST_PG only to CREATE and DROP its own database through ScratchPostgres and works entirely inside it, so it cannot race live collection. */
public sealed class QueryStoreGridPerKeyArmsLiveTests
{
    private const string Wide = QueryStoreTopSplitLiveTests.Wide;
    private const int ServerId = 11061;
    private const int Top = 500;

    /// <summary>Day zero. The window starts at 06:00 on it, the closed-day run is days 1 to 3, and the window's literal end is noon on day 5.</summary>
    private static readonly DateTime D0 = new(2026, 9, 15, 0, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime WindowStart = D0.AddHours(6);
    private static readonly DateTime RunStart = D0.AddDays(1);
    private static readonly DateTime RunEnd = D0.AddDays(4);
    private static readonly DateTime LiteralEnd = D0.AddDays(5).AddHours(12);

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct) =>
        QueryStoreIntervalWideBrinIndexLiveTests.ExecAsync(connection, sql, ct);

    private static string Ts(DateTime value) => QueryStoreTopSplitLiveTests.Ts(value);

    /// <summary>One group of the seed: its number (also its plan id), database name, query id, and the average duration of every row.</summary>
    private sealed record Group(int Number, string? Database, long? QueryId, int AvgDurationUs);

    /// <summary>
    /// In rank order. 1, 10 and 2 are the heaviest: a limit of three keeps them, and 1 and 10 are one (database, query) pair with two plans. 3 and
    /// 4 swap the database names and query ids of 1 and 2, so the arrays alone admit their rows. 6 shares 5's database and 9 is a database no
    /// other group has. 7 has no database name and 8 no query id, and they rank last, so a limit of eight over every database binds the arrays
    /// and a limit of ten binds them NULL.
    /// </summary>
    private static readonly Group[] Groups =
    [
        new(1, "Sales", 1, 9000),
        new(10, "Sales", 1, 8500),
        new(2, "app", 2, 8000),
        new(5, "Tenant01", 3, 7000),
        new(9, "Tenant02", 6, 300),
        new(6, "Tenant01", 4, 200),
        new(3, "Sales", 2, 100),
        new(4, "app", 1, 90),
        new(7, null, 5, 50),
        new(8, "Sales", null, 40),
    ];

    private static string Sql(string? text) => text is null ? "NULL" : $"'{text}'";

    private static string Sql(long? number) => number is { } n ? n.ToString(CultureInfo.InvariantCulture) : "NULL";

    private static string Sql(DateTime? stamp) => stamp is { } s ? $"timestamp '{Ts(s)}'" : "NULL";

    /// <summary>
    /// The interval table as the partition job leaves it: one leaf per day from two days before day zero to the day after the literal end, and
    /// a default leaf. The migrated store has one leaf over every value, which a per-leaf plan cannot show.
    /// </summary>
    private static Task DayPartitionsAsync(NpgsqlConnection connection, CancellationToken ct) => ExecAsync(connection, $"""
        DO $$
        DECLARE r record;
        BEGIN
            FOR r IN SELECT inhrelid::regclass AS leaf FROM pg_inherits WHERE inhparent = '{Wide}'::regclass LOOP
                EXECUTE format('ALTER TABLE {Wide} DETACH PARTITION %s', r.leaf);
                EXECUTE format('DROP TABLE %s', r.leaf);
            END LOOP;
            FOR d IN 0..9 LOOP
                EXECUTE format('CREATE TABLE {Wide}_p%s PARTITION OF {Wide} FOR VALUES FROM (%L) TO (%L)',
                    to_char(DATE '{D0.AddDays(-2):yyyy-MM-dd}' + d, 'YYYYMMDD'), DATE '{D0.AddDays(-2):yyyy-MM-dd}' + d, DATE '{D0.AddDays(-2):yyyy-MM-dd}' + d + 1);
            END LOOP;
            EXECUTE 'CREATE TABLE {Wide}_default PARTITION OF {Wide} DEFAULT';
        END $$
        """, ct);

    /// <summary>The execution count of every seed row of <see cref="Groups"/>.</summary>
    private const int ExecutionsPerRow = 10;

    /// <summary>The rows before the window of each group a limit of three over every database keeps (1, 10 and 2), so each of the two kept
    /// pairs, (Sales, 1) and (app, 2), has at least this many.</summary>
    private const int FillerPerPair = 50;

    /// <summary>
    /// One group's rows, each its interval start (NULL for none), collection time and first execution: with an interval start in the margin
    /// arm, the run's days and the open arm, and without one in the margin arm, on the run's first and last days and in the open arm. Two
    /// rows sit on the window's edges. One starts an hour before the window and is collected inside it, so every shape leaves it out (the
    /// window places a row by its start). One starts at the literal end, or a minute per group number after it, so the open end alone reads
    /// it. Every group has the same rows in each shape, so the edge rows move no group's rank.
    /// </summary>
    private static List<(DateTime? Start, DateTime Collected, DateTime First)> SeedRows(Group g)
    {
        var rows = new List<(DateTime? Start, DateTime Collected, DateTime First)>();
        foreach (var start in new[]
                 {
                     D0.AddHours(7).AddMinutes(g.Number), D0.AddDays(2).AddHours(10).AddMinutes(g.Number), RunEnd.AddHours(3).AddMinutes(g.Number),
                     WindowStart.AddHours(-1).AddMinutes(g.Number), LiteralEnd.AddMinutes(g.Number - 1),
                 })
        {
            rows.Add((start, start.AddHours(1).AddMinutes(5), start.AddMinutes(10)));
        }

        foreach (var collected in new[]
                 {
                     D0.AddHours(9).AddMinutes(g.Number), RunStart.AddHours(14).AddMinutes(g.Number), RunEnd.AddHours(-4).AddMinutes(g.Number),
                     RunEnd.AddHours(5).AddMinutes(g.Number),
                 })
        {
            rows.Add((null, collected, collected.AddMinutes(-30)));
        }

        return rows;
    }

    /// <summary>The lowest <c>first_execution_time</c> floor of any interval arm: the window start less <see cref="QueryStoreIntervalWide.PurgeEdgeMargin"/>.</summary>
    private static readonly DateTime FirstExecFloor = WindowStart - QueryStoreIntervalWide.PurgeEdgeMargin;

    /// <summary>Whether the window from <see cref="WindowStart"/> to <paramref name="end"/> (NULL for an open end) places a seed row, by its
    /// interval start or, with none, its collection time.</summary>
    private static bool InWindow((DateTime? Start, DateTime Collected, DateTime First) row, DateTime? end) =>
        (row.Start ?? row.Collected) is var placed && placed >= WindowStart && (end is not { } e || placed < e);

    /// <summary>Each group's rows (<see cref="SeedRows"/>). Then 60,000 rows of 3,000 lighter groups over the same days, so each arm's scan
    /// has a choice to make. Then, in the leaf of the day before day zero (the table is partitioned by first_execution_time), rows placed
    /// before the window whose first execution is below every arm's floor (<see cref="FirstExecFloor"/>) but inside that leaf, which the arms
    /// with that floor still read: <see cref="FillerPerPair"/> of each group a limit of three keeps, and 12,000 of the lighter groups beside
    /// them so that reading the whole leaf costs more than searching it by the pair. A search by the pair inside the floor reads none of the
    /// pair's rows there, and a leaf read over the pair's whole range reads them all.</summary>
    private static async Task SeedAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var values = new List<string>();
        var interval = 0;
        foreach (var g in Groups)
        {
            foreach (var (start, collected, first) in SeedRows(g))
            {
                values.Add(string.Create(CultureInfo.InvariantCulture,
                    $"(timestamp '{Ts(collected)}', {ServerId}, {Sql(g.Database)}, {Sql(g.QueryId)}, {g.Number}, 'Regular', timestamp '{Ts(first)}', timestamp '{Ts(first.AddMinutes(20))}', 'select 1', {ExecutionsPerRow}, {g.AvgDurationUs}, {++interval}, {Sql(start)})"));
            }
        }

        var fillerFirst = FirstExecFloor.Date;
        Assert.True(fillerFirst.AddMinutes(FillerPerPair) < FirstExecFloor, "the pair's rows before the window do not fit under the floor in its leaf");
        foreach (var g in Groups.Take(3))
        {
            for (var i = 0; i < FillerPerPair; i++)
            {
                var first = fillerFirst.AddMinutes(i);
                var start = first.AddMinutes(-10);
                values.Add(string.Create(CultureInfo.InvariantCulture,
                    $"(timestamp '{Ts(start.AddHours(1).AddMinutes(5))}', {ServerId}, {Sql(g.Database)}, {Sql(g.QueryId)}, {g.Number}, 'Regular', timestamp '{Ts(first)}', timestamp '{Ts(first.AddMinutes(20))}', 'select 1', {ExecutionsPerRow}, {g.AvgDurationUs}, {200000 + ++interval}, {Sql(start)})"));
            }
        }

        await ExecAsync(connection, $@"
INSERT INTO {Wide}
    (collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time,
     last_execution_time, query_text, execution_count, avg_duration_us, runtime_stats_interval_id, interval_start_time_utc)
VALUES
{string.Join(",\n", values)};

INSERT INTO {Wide}
    (collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time,
     last_execution_time, query_text, execution_count, avg_duration_us, runtime_stats_interval_id, interval_start_time_utc)
SELECT s.t + interval '65 minutes', {ServerId}, CASE WHEN g % 3 = 0 THEN 'Sales' WHEN g % 3 = 1 THEN 'app' ELSE 'Tenant01' END, 1000 + (g % 3000), 1000 + (g % 3000),
       'Regular', s.t + interval '10 minutes', s.t + interval '30 minutes', 'select 1', 1, 5, 100000 + g, s.t
FROM generate_series(1, 60000) AS g
CROSS JOIN LATERAL (SELECT timestamp '{Ts(D0.AddHours(7))}' + (g % 7200) * interval '1 minute' AS t) AS s;

INSERT INTO {Wide}
    (collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time,
     last_execution_time, query_text, execution_count, avg_duration_us, runtime_stats_interval_id, interval_start_time_utc)
SELECT s.t + interval '65 minutes', {ServerId}, CASE WHEN g % 3 = 0 THEN 'Sales' WHEN g % 3 = 1 THEN 'app' ELSE 'Tenant01' END, 1000 + (g % 3000), 1000 + (g % 3000),
       'Regular', s.t + interval '10 minutes', s.t + interval '30 minutes', 'select 1', 1, 5, 300000 + g, s.t
FROM generate_series(1, 12000) AS g
CROSS JOIN LATERAL (SELECT timestamp '{Ts(fillerFirst)}' + (g % 180) * interval '1 minute' AS t) AS s;
ANALYZE {Wide};", ct);
    }

    /// <summary>A store with day partitions, the seed, the background indexes (the split's partial index among them) and the run's days built.</summary>
    private static async Task<NpgsqlConnection> OpenSeededAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = await QueryStoreTopSplitLiveTests.OpenAsync(scratch, ct);
        await DayPartitionsAsync(connection, ct);
        await SeedAsync(connection, ct);
        await QueryStoreBackgroundIndexesLiveTests.EnsureAllAsync(connection, ct);
        Assert.True(await QueryStoreBackgroundIndexes.IsBuiltAsync(connection, null, QueryStoreBackgroundIndexes.WideNullStartFirstExec, 30, ct));
        for (var day = 1; day <= 3; day++)
        {
            Assert.True(await QueryStoreClosedDayRollup.BuildDayAsync(connection, ServerId, DateOnly.FromDateTime(D0.AddDays(day)), RunEnd.AddDays(3), ct) >= 0,
                $"day {day} of the run was not built");
        }

        await ExecAsync(connection, $"ANALYZE {Wide}; ANALYZE collect.query_store_grid_daily", ct);
        return connection;
    }

    /// <summary>One by-keys statement: its keys text, the by-keys text a round with a NULL key reads, its per-key text, whether it binds the
    /// run, whether it is the split shape, and how many interval arms it has.</summary>
    private sealed record Statements(string Label, string KeysSql, string ByKeysSql, ViewerDataService.PerKeyStatement PerKey, bool Rollup, bool Split, int Arms);

    private static IEnumerable<Statements> AllStatements()
    {
        yield return new("table", ViewerDataService.QueryStoreTopTableKeysSql, ViewerDataService.QueryStoreTopTableByKeysSql, ViewerDataService.QueryStoreTopTablePerKeySql, false, false, 1);
        yield return new("table split", ViewerDataService.QueryStoreTopTableSplitKeysSql, ViewerDataService.QueryStoreTopTableSplitByKeysSql, ViewerDataService.QueryStoreTopTableSplitPerKeySql, false, true, 2);
        foreach (var (label, splitBuilt, arms) in new[] { ("rollup", false, 2), ("rollup split", true, 4) })
        {
            var (keysSql, topSql) = ViewerDataService.QueryStoreTopRollupStatements(splitBuilt, TimeSpan.FromHours(1));
            yield return new(label, keysSql, topSql, ViewerDataService.QueryStoreTopRollupPerKeyStatement(splitBuilt, TimeSpan.FromHours(1)), true, splitBuilt, arms);
        }
    }

    /// <summary>The (database, query, plan) of each row the seed's ranking keeps at <paramref name="limit"/> over <paramref name="databases"/>,
    /// from <see cref="Groups"/>' rank order alone, not from any statement.</summary>
    private static List<string> ExpectedPage(IReadOnlyList<string>? databases, int limit) =>
        Groups.Where(g => databases is null || (g.Database is { } d && databases.Contains(d)))
            .Take(limit)
            .Select(g => string.Create(CultureInfo.InvariantCulture, $"{g.Database}/{g.QueryId}/{g.Number}"))
            .Order(StringComparer.Ordinal)
            .ToList();

    private static List<string> PageKeys(IEnumerable<ViewerQueryStoreRow> rows) =>
        rows.Select(r => string.Create(CultureInfo.InvariantCulture, $"{r.DatabaseName}/{r.QueryId}/{r.PlanId}")).Order(StringComparer.Ordinal).ToList();

    /// <summary>The execution count of each row of <see cref="ExpectedPage"/> for a window ending at <paramref name="end"/>: the seed rows the
    /// window places (<see cref="InWindow"/>), from the seed alone, not from any statement.</summary>
    private static List<string> ExpectedExecutions(IReadOnlyList<string>? databases, int limit, DateTime? end) =>
        Groups.Where(g => databases is null || (g.Database is { } d && databases.Contains(d)))
            .Take(limit)
            .Select(g => string.Create(CultureInfo.InvariantCulture,
                $"{g.Database}/{g.QueryId}/{g.Number} x{ExecutionsPerRow * SeedRows(g).Count(r => InWindow(r, end))}"))
            .Order(StringComparer.Ordinal)
            .ToList();

    private static List<string> PageExecutions(IEnumerable<ViewerQueryStoreRow> rows) =>
        rows.Select(r => string.Create(CultureInfo.InvariantCulture, $"{r.DatabaseName}/{r.QueryId}/{r.PlanId} x{r.TotalExecutions}")).Order(StringComparer.Ordinal).ToList();

    private static void AddShared(NpgsqlCommand command, DateTime? end, IReadOnlyList<string>? databases)
    {
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
        command.Parameters.Add(QueryStoreTopSplitLiveTests.Timestamp(WindowStart));
        command.Parameters.Add(end is { } e
            ? QueryStoreTopSplitLiveTests.Timestamp(e)
            : new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = Top });
        command.Parameters.Add(ViewerDataService.DatabaseFilterParameter(databases));
    }

    private static void AddRun(NpgsqlCommand command)
    {
        command.Parameters.Add(QueryStoreTopSplitLiveTests.Timestamp(RunStart));
        command.Parameters.Add(QueryStoreTopSplitLiveTests.Timestamp(RunEnd));
    }

    /// <summary>The by-keys text's parameters, or the per-key text's when <paramref name="perKey"/> is set, as the grid binds them.</summary>
    private static void Bind(NpgsqlCommand command, Statements statements, ViewerDataService.TableReadKeys keys, DateTime? end, IReadOnlyList<string>? databases, bool perKey)
    {
        AddShared(command, end, databases);
        keys.AddParameters(command);
        if (statements.Rollup)
        {
            AddRun(command);
        }

        if (!perKey || statements.PerKey.TakesFilterParameters)
        {
            keys.AddFilterParameters(command);
        }
    }

    private static async Task<(ViewerDataService.TableReadKeys Keys, int Pairs)> ReadKeysAsync(
        NpgsqlConnection connection, Statements statements, DateTime? end, IReadOnlyList<string>? databases, int limit, CancellationToken ct)
    {
        var keys = new ViewerDataService.TableReadKeys();
        var pairs = new HashSet<(string?, long?)>();
        await using var command = new NpgsqlCommand(statements.KeysSql, connection) { CommandTimeout = 120 };
        AddShared(command, end, databases);
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = limit });
        if (statements.Rollup)
        {
            AddRun(command);
        }

        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            keys.Add(reader);
            pairs.Add((reader.IsDBNull(0) ? null : reader.GetString(0), reader.IsDBNull(1) ? null : reader.GetInt64(1)));
        }

        return (keys, pairs.Count);
    }

    private static IEnumerable<(string Label, DateTime? End, string[]? Databases)> Shapes() =>
    [
        ("closed end", LiteralEnd, null),
        ("open end", null, null),
        ("open end, two databases", null, new[] { "Sales", "Tenant01" }),
    ];

    /// <summary>Every column that identifies or sizes a grid row.</summary>
    private static string Line(ViewerQueryStoreRow r) => JsonSerializer.Serialize(new object?[]
    {
        r.DatabaseName, r.QueryId, r.PlanId, r.ReplicaRole, r.ExecutionTypeDesc, r.TotalExecutions, r.AvgDurationMs, r.MinDurationMs, r.MaxDurationMs,
        r.FirstExecutionTime, r.LastExecutionTime,
    });

    /// <summary>
    /// Each per-key text returns the rows of its by-keys text, every column and in order (<see cref="StoreQueryDifferential"/>), at every window shape
    /// and at a limit of three (two distinct pairs over three keys), five and eight (the arrays bound). The by-keys text is the statement as it was
    /// before the per-key arms: the change composes the per-key text beside it and leaves its text as it is. Then the grid's round loop
    /// (<see cref="ViewerDataService.ReadTablePageByKeysAsync"/>) gives the same page with the per-key text as without it, at limits that keep the
    /// group with a NULL database name (its rounds read the by-keys text) and ones that do not, over a page short enough to take several rounds.
    /// </summary>
    [Fact]
    public async Task EveryPerKeyText_ReturnsItsByKeysTextsRows_AndTheRoundLoopGivesTheSamePage_WithAndWithoutANullKey()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11061 live test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = await OpenSeededAsync(scratch, ct);
        await ExecAsync(connection, "SET enable_indexscan = off", ct);

        /* #11145: the seed's two edge rows, so the closed and open ends read different executions and the window start has a row to leave out. */
        Assert.All(Groups, g =>
        {
            var rows = SeedRows(g);
            Assert.Equal(rows.Count(r => InWindow(r, LiteralEnd)) + 1, rows.Count(r => InWindow(r, null)));
            Assert.Contains(rows, r => r.Start < WindowStart && r.Collected >= WindowStart);
        });

        var compared = 0;
        var nullKeyRounds = 0;
        foreach (var statements in AllStatements())
        {
            foreach (var (shape, end, databases) in Shapes())
            {
                foreach (var limit in new[] { 3, 5, 8 })
                {
                    var label = $"{statements.Label}, {shape}, limit {limit}";
                    var (keys, _) = await ReadKeysAsync(connection, statements, end, databases, limit, ct);
                    Assert.True(keys.Count > 0, $"{label}: the keys statement kept nothing");
                    if (keys.FilterArrays().DatabaseNames is null)
                    {
                        /* A round with a NULL key reads the by-keys text itself, which the round loop below covers. */
                        continue;
                    }

                    /* Exact, with no float tolerance: every summed double of the seed is a whole number of microseconds times an
                       execution count of 1 or 10, far below 2^53, so the per-key arms' row order cannot change a sum or an average. */
                    var rows = await StoreQueryDifferential.AssertSameRowsAsync(
                        connection,
                        statements.ByKeysSql, command => Bind(command, statements, keys, end, databases, perKey: false),
                        statements.PerKey.Sql, command => Bind(command, statements, keys, end, databases, perKey: true),
                        cancellationToken: ct);
                    Assert.True(rows > 1, $"{label}: the page held {rows} rows, so the comparison proves little");
                    compared++;

                    /* The page itself, against the seed's rank order rather than the by-keys text: groups 3 and 4 swap the names and ids of 1
                       and 2, so they are on it only at a limit that keeps them. */
                    var served = statements.Rollup ? new QueryStoreClosedDayRollup.ServedDays(RunStart, RunEnd) : (QueryStoreClosedDayRollup.ServedDays?)null;
                    var (page, _) = await ViewerDataService.ReadTablePageByKeysAsync(
                        connection, null, statements.ByKeysSql, ServerId, WindowStart, end, Top, databases, keys, ct, served, statements.PerKey);
                    Assert.Equal(ExpectedPage(databases, limit), PageKeys(page));

                    /* #11145: each row's executions, against the seed's rows in the window. The row an hour before the window and collected
                       inside it counts in no shape, the row at or after the literal end only at an open end, and the rows with no interval
                       start on the run's days in every shape, read from the built days by a rollup statement and by the arm without a start
                       otherwise. */
                    Assert.Equal(ExpectedExecutions(databases, limit, end), PageExecutions(page));

                    if (limit == 5)
                    {
                        /* The edge-margin rewrite (QueryStoreIntervalWide.WithEdgeMargin) a read with a short interval length takes: it must
                           reach the per-key text's floors as it reaches the by-keys text's, or the two read different rows. */
                        var marginSql = QueryStoreIntervalWide.EdgeMarginSqlFor(TimeSpan.FromHours(2));
                        var marginByKeys = QueryStoreIntervalWide.WithEdgeMargin(statements.ByKeysSql, marginSql);
                        var marginPerKey = QueryStoreIntervalWide.WithEdgeMargin(statements.PerKey.Sql, marginSql);
                        Assert.NotEqual(statements.ByKeysSql, marginByKeys);
                        Assert.NotEqual(statements.PerKey.Sql, marginPerKey);
                        Assert.DoesNotContain(QueryStoreIntervalWide.PurgeEdgeMarginSql, marginPerKey, StringComparison.Ordinal);
                        var marginRows = await StoreQueryDifferential.AssertSameRowsAsync(
                            connection,
                            marginByKeys, command => Bind(command, statements, keys, end, databases, perKey: false),
                            marginPerKey, command => Bind(command, statements, keys, end, databases, perKey: true),
                            cancellationToken: ct);
                        Assert.True(marginRows > 1, $"{label}, edge margin: the page held {marginRows} rows");
                    }
                }

                foreach (var (limit, top) in new[] { (10, Top), (10, 2), (5, 2) })
                {
                    var label = $"{statements.Label}, {shape}, round loop, limit {limit}, top {top}";
                    var (keys, _) = await ReadKeysAsync(connection, statements, end, databases, limit, ct);
                    nullKeyRounds += keys.FilterArrays().DatabaseNames is null ? 1 : 0;
                    var served = statements.Rollup ? new QueryStoreClosedDayRollup.ServedDays(RunStart, RunEnd) : (QueryStoreClosedDayRollup.ServedDays?)null;
                    var (byKeys, byKeysRounds) = await ViewerDataService.ReadTablePageByKeysAsync(
                        connection, null, statements.ByKeysSql, ServerId, WindowStart, end, top, databases, keys, ct, served);
                    var (perKey, perKeyRounds) = await ViewerDataService.ReadTablePageByKeysAsync(
                        connection, null, statements.ByKeysSql, ServerId, WindowStart, end, top, databases, keys, ct, served, statements.PerKey);
                    Assert.True(byKeys.Count > 0, $"{label}: the page is empty");
                    Assert.Equal(byKeys.Select(Line).ToList(), perKey.Select(Line).ToList());
                    Assert.Equal(byKeysRounds, perKeyRounds);
                }
            }
        }

        /* Every limit over every database binds the arrays, and so do three and five over two databases. */
        Assert.True(compared >= 4 * 2 * 3 + 4 * 2, $"only {compared} statement reads bound the arrays");
        /* Every shape over every database keeps the group with no database name at a limit of ten, so its rounds read the by-keys text. */
        Assert.True(nullKeyRounds >= 4 * 2 * 2, $"only {nullKeyRounds} round-loop reads kept a NULL key");
    }

    /// <summary>
    /// The plan of each per-key text, run: no scan of an interval-table leaf runs more than once per distinct kept (database_name, query_id) pair,
    /// every scan that runs carries that pair's two equalities, and the leaves that hold the seed are read through an index on the pair, so each
    /// leaf, the empty ones too, is searched once per pair rather than read once for every key. At a limit of three the keys are two distinct pairs.
    /// </summary>
    [Fact]
    public async Task EveryPerKeyText_SearchesEachIntervalLeafOncePerDistinctPair()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11061 live test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = await OpenSeededAsync(scratch, ct);
        await ExecAsync(connection, "SET enable_indexscan = off", ct);

        foreach (var statements in AllStatements())
        {
            var (keys, pairs) = await ReadKeysAsync(connection, statements, null, null, 3, ct);
            Assert.Equal(3, keys.Count);
            Assert.Equal(2, pairs);

            var leaves = await IntervalLeavesAsync(connection, statements, statements.PerKey.Sql, keys, perKey: true, ct);
            var ran = leaves.Where(s => s.Loops > 0).ToList();
            Assert.True(ran.Count >= 2, $"{statements.Label}: {ran.Count} interval leaf scans ran, of {leaves.Count} in the plan");
            foreach (var leaf in leaves)
            {
                /* At most once per pair, not exactly: the second branch of ranked reads deduped again for the kept keys with a NULL database name
                   or query id, behind an uncorrelated EXISTS that runs once and finds none (a round with such a key reads the by-keys text), so
                   the leaves of that copy never run. Red with the DISTINCT taken out of the pairs, and red with the per-key arms taken out
                   when the planner then drives a loop per key from the keys join: either way a leaf runs 3 times for 2 pairs. */
                Assert.True(leaf.Loops <= pairs,
                    $"{statements.Label}: {leaf.Relation} ran {leaf.Loops} times, more than once per distinct pair ({pairs}): {leaf.Conditions}");
                if (leaf.Loops > 0)
                {
                    /* Red with the per-key arms taken out where the planner reads each leaf once, with the ANY arrays and no pair equality. */
                    Assert.True(SearchesByThePair(leaf.Conditions), $"{statements.Label}: {leaf.Relation} does not search by the pair: {leaf.Conditions}\nplan node: {leaf.Node}");

                    /* #11145: each kept pair has FillerPerPair rows below every arm's first_execution_time floor, so a search by the pair
                       inside the floor reads a handful of rows per run and a read of the pair's whole range reads all of those. */
                    Assert.True(leaf.Read < FillerPerPair,
                        $"{statements.Label}: {leaf.Relation} read {leaf.Read} rows a run, the kept pair's rows outside the window among them: {leaf.Conditions}\nplan node: {leaf.Node}");
                }
            }

            /* Each interval arm that ran (its leaves share one Append, or one nested loop when a single leaf is left) has a leaf that ran once per pair. */
            var arms = ran.GroupBy(s => s.Arm).ToList();
            Assert.True(arms.Count == statements.Arms, $"{statements.Label}: {arms.Count} interval arms ran, expected {statements.Arms}");
            foreach (var arm in arms)
            {
                Assert.True(arm.Any(s => s.Loops == pairs),
                    $"{statements.Label}: arm {arm.Key} has no leaf that ran once per distinct pair ({pairs}): {string.Join(" | ", arm.Select(s => $"{s.Relation} x{s.Loops}"))}");
            }

            /* Every leaf that returned a seed row read it through the pair index, by an index condition on the pair: not a seq scan, and not
               the unique identity index with the pair as a skip-scan filter. */
            var holding = ran.Where(s => s.Rows > 0).ToList();
            Assert.True(holding.Count > 0, $"{statements.Label}: no interval leaf returned a row");
            foreach (var leaf in holding)
            {
                Assert.True(leaf.Indexes.Any(i => i.StartsWith(PairIndex, StringComparison.Ordinal)),
                    $"{statements.Label}: {leaf.Relation} read its rows through [{string.Join(", ", leaf.Indexes)}], not the pair index: {leaf.Conditions}");
                Assert.True(leaf.Conditions.IndexOf("Index: ", StringComparison.Ordinal) is var at && at >= 0 && SearchesByThePair(leaf.Conditions[at..]),
                    $"{statements.Label}: {leaf.Relation} has no index condition on the pair: {leaf.Conditions}\nplan node: {leaf.Node}");
            }
        }
    }

    /// <summary>The short name of <see cref="QueryStoreBackgroundIndexes.WideDatabaseQueryFirstExec"/>, which each leaf's own child index starts with.</summary>
    private static readonly string PairIndex = QueryStoreBackgroundIndexes.SplitTableName(QueryStoreBackgroundIndexes.WideDatabaseQueryFirstExecIndexName).Name;

    /// <summary>
    /// The grid reads the per-key text only once <see cref="QueryStoreBackgroundIndexes.WideDatabaseQueryFirstExec"/> is built: without it each
    /// per-pair search is a range scan of the window. On a store without the index <see cref="ViewerDataService.ResolvePerKeyStatementAsync"/>
    /// gives no per-key text for any of the four statements, and the statement the read then runs (the by-keys text) searches no leaf by the
    /// pair. With the index built again it gives each statement's per-key text, whose leaves all search by the pair.
    /// </summary>
    [Fact]
    public async Task ThePerKeyText_IsChosen_OnlyOnceThePairIndexIsBuilt()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11061 live test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = await OpenSeededAsync(scratch, ct);
        await ExecAsync(connection, "SET enable_indexscan = off", ct);
        await ExecAsync(connection, $"DROP INDEX {QueryStoreBackgroundIndexes.WideDatabaseQueryFirstExecIndexName}", ct);
        Assert.False(await QueryStoreBackgroundIndexes.IsBuiltAsync(connection, null, QueryStoreBackgroundIndexes.WideDatabaseQueryFirstExec, 30, ct));

        foreach (var built in new[] { false, true })
        {
            if (built)
            {
                await QueryStoreBackgroundIndexesLiveTests.EnsureAllAsync(connection, ct);
                await ExecAsync(connection, $"ANALYZE {Wide}", ct);
            }

            foreach (var statements in AllStatements())
            {
                var label = $"{statements.Label}, pair index {(built ? "built" : "not built")}";
                var chosen = await ViewerDataService.ResolvePerKeyStatementAsync(connection, null, statements.Rollup, statements.Split, TimeSpan.FromHours(1), ct);
                Assert.True(built == (chosen is not null), $"{label}: the read chose {(chosen is null ? "the by-keys text" : "the per-key text")}");
                if (chosen is { } perKey)
                {
                    Assert.Equal(statements.PerKey, perKey);
                }

                var (keys, _) = await ReadKeysAsync(connection, statements, null, null, 3, ct);
                var ran = (await IntervalLeavesAsync(connection, statements, chosen?.Sql ?? statements.ByKeysSql, keys, chosen is not null, ct)).Where(s => s.Loops > 0).ToList();
                Assert.True(ran.Count > 0, $"{label}: no interval leaf ran");
                Assert.True(ran.All(s => SearchesByThePair(s.Conditions) == built),
                    $"{label}: " + string.Join(" | ", ran.Where(s => SearchesByThePair(s.Conditions) != built).Select(s => $"{s.Relation} x{s.Loops}: {s.Conditions}\nplan node: {s.Node}")));
            }
        }
    }

    /// <summary>One scan of an interval-table leaf in a run plan: the leaf, its conditions (index conditions marked "Index:"), how many times
    /// it ran, the rows it returned per run, the rows it read per run (those returned and those its filter and recheck removed), the indexes
    /// it read, the arm it belongs to (its nearest Append or nested loop), and the scan's plan node as JSON, for a failure message.</summary>
    private sealed record Leaf(string Relation, string Conditions, long Loops, double Rows, double Read, IReadOnlyList<string> Indexes, int Arm, string Node);

    /// <summary><paramref name="sql"/> run under EXPLAIN ANALYZE with <paramref name="statements"/>' parameters for <paramref name="keys"/>,
    /// and its interval-table leaf scans, also written to the test output for a red run's diagnosis.</summary>
    private static async Task<List<Leaf>> IntervalLeavesAsync(
        NpgsqlConnection connection, Statements statements, string sql, ViewerDataService.TableReadKeys keys, bool perKey, CancellationToken ct)
    {
        await using var explain = new NpgsqlCommand("EXPLAIN (ANALYZE, FORMAT JSON) " + sql, connection) { CommandTimeout = 120 };
        Bind(explain, statements, keys, null, null, perKey);
        using var plan = JsonDocument.Parse(Convert.ToString(await explain.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture)!);
        var scans = new List<Leaf>();
        var groups = 0;
        Collect(plan.RootElement[0].GetProperty("Plan"), scans, 0, ref groups);
        var leaves = scans.Where(s => s.Relation.StartsWith("query_store_interval_wide", StringComparison.Ordinal)).ToList();
        TestContext.Current.TestOutputHelper?.WriteLine($"{statements.Label}: " + string.Join(" | ",
            leaves.Select(l => $"arm {l.Arm} {l.Relation} x{l.Loops} rows {l.Rows} read {l.Read} [{string.Join(", ", l.Indexes)}]: {l.Conditions}")));
        return leaves;
    }

    /// <summary>Whether <paramref name="conditions"/> hold the pair's two equalities: an <c>=</c> with the column's name on both sides, by
    /// the column names alone. EXPLAIN qualifies either side by whatever alias it deparses (the DISTINCT's fk.fk_*, the unnest's u.* or u_1.*,
    /// a leaf's own name) and may cast it, so neither the alias nor the cast is matched. The by-keys text's join to its keys row is the
    /// same plain equality (<c>k_2.database_name = database_name</c>), and it comes with a null-safe companion on the same alias
    /// (<c>COALESCE(k_2.database_name, ''::text) = COALESCE(database_name, ''::text)</c>, the by-keys KeyMatch), so an equality whose
    /// alias also sits in a COALESCE of that column is the keys join, not the pair.</summary>
    private static bool SearchesByThePair(string conditions) =>
        HasPairEquality(conditions, "database_name") && HasPairEquality(conditions, "query_id");

    private static bool HasPairEquality(string conditions, string column) =>
        PairEquality(column).Matches(conditions).Any(m => !new[] { m.Groups["left"], m.Groups["right"] }.Any(alias =>
            alias.Success && conditions.Contains($"COALESCE({alias.Value}.{column},", StringComparison.Ordinal)));

    private static System.Text.RegularExpressions.Regex PairEquality(string column) => new(
        $@"(?<![\w.])(?:(?<left>\w+)\.)?\w*{column}\)?(?:::[\w ]+)? = \(?(?:(?<right>\w+)\.)?\w*{column}\b", System.Text.RegularExpressions.RegexOptions.CultureInvariant);

    /// <summary>The scans of a plan, by the relation read, with the conditions they carry (a bitmap scan's index conditions marked "Index:"),
    /// how many times they ran, the rows they returned, the indexes under them and the nearest Append or nested loop above them.</summary>
    private static void Collect(JsonElement node, List<Leaf> scans, int arm, ref int groups)
    {
        var type = node.GetProperty("Node Type").GetString();
        if (type is "Append" or "Merge Append" or "Nested Loop")
        {
            arm = ++groups;
        }

        if (node.TryGetProperty("Relation Name", out var relation))
        {
            var present = node;
            var conditions = new List<string>();
            var indexes = new List<string>();
            Conditions(present, conditions, indexes, isScan: true);
            var rows = node.GetProperty("Actual Rows").GetDouble();
            var read = rows;
            foreach (var removed in new[] { "Rows Removed by Filter", "Rows Removed by Index Recheck" })
            {
                read += node.TryGetProperty(removed, out var count) ? count.GetDouble() : 0;
            }

            scans.Add(new Leaf(relation.GetString()!, string.Join(" ", conditions), node.GetProperty("Actual Loops").GetInt64(),
                rows, read, indexes, arm, JsonSerializer.Serialize(node)));
            return;
        }

        if (node.TryGetProperty("Plans", out var children))
        {
            foreach (var child in children.EnumerateArray())
            {
                Collect(child, scans, arm, ref groups);
            }
        }
    }

    /// <summary>A scan's Filter, Recheck Cond and Index Cond, and those of the bitmap index scans under it, with every index name they read.</summary>
    private static void Conditions(JsonElement node, List<string> conditions, List<string> indexes, bool isScan)
    {
        foreach (var name in new[] { "Filter", "Recheck Cond", "Index Cond" })
        {
            if (node.TryGetProperty(name, out var value) && (isScan || name == "Index Cond"))
            {
                conditions.Add((name == "Filter" ? "" : "Index: ") + value.GetString());
            }
        }

        if (node.TryGetProperty("Index Name", out var index))
        {
            indexes.Add(index.GetString()!);
        }

        if (node.TryGetProperty("Plans", out var children))
        {
            foreach (var child in children.EnumerateArray())
            {
                Conditions(child, conditions, indexes, isScan: false);
            }
        }
    }
}
