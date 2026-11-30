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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each test mints its own scratch store database through ScratchPostgres. */

/// <summary>
/// #10086: the store kind's daily reads take one probe a day per name through the partial index over the rows that are not estimates
/// (<see cref="PgTableTuning.StoreMetricsNotEstimatedIndexName"/>). The oracle is behaviour: on a store of 400 days of hourly sweeps the
/// probe reads return the rows the whole-window kind statements return (the read a store without the index runs), for each kind, each
/// window, with and without the partial index. The plan test reads the index names from the planner's own JSON plan.
/// </summary>
public sealed class StoreMetricsDailyForKindByDayLiveTests
{
    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private const int SeededDays = StoreMetricsKindDaysSeed.SeededDays;

    private static async Task ExecAsync(NpgsqlDataSource dataSource, string sql, CancellationToken ct)
    {
        await using var command = dataSource.CreateCommand(sql);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static List<DarlingStoreMetricsReader.StoreMetricDailyPoint> Ordered(IEnumerable<DarlingStoreMetricsReader.StoreMetricDailyPoint> points) =>
        points
            .OrderBy(p => p.ObjectKind, StringComparer.Ordinal)
            .ThenBy(p => p.ObjectName, StringComparer.Ordinal)
            .ThenBy(p => p.Day)
            .ToList();

    private static readonly string[] Kinds =
    {
        StoreSelfMetrics.StoreObjectKind,
        StoreSelfMetrics.HypertableObjectKind,
        StoreSelfMetrics.BackgroundJobObjectKind,
        "no_such_kind",
    };

    private static readonly int[] Windows = { 1, 2, 30, 400, 1000 };

    private static async Task<Dictionary<(string Kind, int DaysBack), List<DarlingStoreMetricsReader.StoreMetricDailyPoint>>> ReadAllAsync(
        NpgsqlDataSource dataSource, DateTime now, CancellationToken ct)
    {
        var all = new Dictionary<(string, int), List<DarlingStoreMetricsReader.StoreMetricDailyPoint>>();
        foreach (var kind in Kinds)
        {
            foreach (var daysBack in Windows)
            {
                all[(kind, daysBack)] = Ordered(await DarlingStoreMetricsReader.GetDailyForKindAsync(dataSource, now.AddDays(-daysBack), kind, ct));
            }
        }

        return all;
    }

    /// <summary>
    /// With both indexes, with only the kind, name and time index (the probes then reach the day's exact row through its estimate rows),
    /// and with neither (the whole-window kind statements), a kind's daily points are the same rows for every window and kind.
    /// </summary>
    [Fact]
    public async Task TheDailyKindRead_ReturnsTheWholeWindowKindReadsRows_WithAndWithoutEachIndex_AgainstDevPostgres()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #10086 oracle test (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        var now = LiveClock.Now();
        await using var dataSource = await StoreMetricsKindDaysSeed.SeededStoreAsync(scratch.ConnectionString, now, ct);

        var both = await ReadAllAsync(dataSource, now, ct);

        await ExecAsync(dataSource, $"DROP INDEX collect.{PgTableTuning.StoreMetricsNotEstimatedIndexName}", ct);
        var withoutPartial = await ReadAllAsync(dataSource, now, ct);

        await ExecAsync(dataSource, $"DROP INDEX collect.{DarlingStoreMetricsReader.StoreMetricsLatestIndexName}", ct);
        var whole = await ReadAllAsync(dataSource, now, ct);

        foreach (var key in whole.Keys)
        {
            Assert.True(whole[key].SequenceEqual(both[key]), $"{key.Kind} at days_back {key.DaysBack}: the probe read with both indexes differs from the whole-window read");
            Assert.True(whole[key].SequenceEqual(withoutPartial[key]), $"{key.Kind} at days_back {key.DaysBack}: the probe read without the partial index differs from the whole-window read");
        }

        /* The seed is not trivial: the store kind has a point a day with both forms, estimate-only days and the estimate beside the exact point. */
        var store = both[(StoreSelfMetrics.StoreObjectKind, SeededDays)];
        Assert.InRange(store.Count, SeededDays, 2 * (SeededDays + 1));
        Assert.Contains(store, p => p.SizeEstimated == false && p.EstimateTotalBytes is not null);
        Assert.Contains(store, p => p.SizeEstimated == true);
        Assert.Contains(store, p => p.SizeEstimated is null);
        Assert.Contains(store, p => p.SizeEstimated == false && p.MetricTime?.Hour == 23);
        Assert.Contains(store, p => p.SizeEstimated == false && p.MetricTime?.Hour == 3);
        Assert.Empty(both[("no_such_kind", SeededDays)]);
        Assert.True(both[(StoreSelfMetrics.StoreObjectKind, 1000)].Count >= store.Count, "a window past the oldest row reads every retained day");
        Assert.Equal(20, both[(StoreSelfMetrics.BackgroundJobObjectKind, 1)].Select(p => p.ObjectName).Distinct().Count());
        Assert.All(both[(StoreSelfMetrics.BackgroundJobObjectKind, SeededDays)], p => Assert.Null(p.SizeEstimated));

        /* The one day window starts at now less a day and keeps rows at or after that start (the reads' metric_time >= $1). The seed has a
           row on every hour up to the hour of now, so the window's days are the days of the hours from the first seeded hour at or after
           the start. Today always has one (its hour 0), and the start day has one only when the start is not past that day's last hour.
           Of the store kind's names only darling has rows this recent, and no day of a one day window is one of the seed's gap days. */
        var windowStart = now.AddDays(-1);
        var firstHour = TruncatedToHour(windowStart);
        if (firstHour < windowStart)
        {
            firstHour = firstHour.AddHours(1);
        }

        var seededHours = (int)(TruncatedToHour(now) - firstHour).TotalHours + 1;
        var expected = Enumerable.Range(0, seededHours)
            .Select(offset => ("darling", firstHour.AddHours(offset).Date))
            .Distinct()
            .ToList();
        Assert.Equal(expected, both[(StoreSelfMetrics.StoreObjectKind, 1)].Select(p => (p.ObjectName, p.Day)).ToList());
    }

    private static DateTime TruncatedToHour(DateTime time) =>
        DateTime.SpecifyKind(new DateTime(time.Ticks - (time.Ticks % TimeSpan.TicksPerHour)), DateTimeKind.Unspecified);

    /// <summary>
    /// The planner's own JSON plan names the index each statement scans: the exact probe scans the partial index (it can prove the
    /// statement's literal predicate against it), the estimate probe scans the kind, name and time index, and the index is partial.
    /// </summary>
    [Fact]
    public async Task TheExactProbe_ScansThePartialIndex_AndTheEstimateProbeScansTheKindNameTimeIndex_AgainstDevPostgres()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #10086 plan test (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        var now = LiveClock.Now();
        await using var dataSource = await StoreMetricsKindDaysSeed.SeededStoreAsync(scratch.ConnectionString, now, ct);
        var since = now.AddDays(-SeededDays);

        var exact = await IndexNamesAsync(dataSource, DarlingStoreMetricsReader.StoreMetricsDailyForKindByDaySql, since, ct);
        var estimates = await IndexNamesAsync(dataSource, DarlingStoreMetricsReader.StoreMetricsDailyEstimatesForKindByDaySql, since, ct);

        Assert.Contains(PgTableTuning.StoreMetricsNotEstimatedIndexName, exact);
        Assert.Contains(DarlingStoreMetricsReader.StoreMetricsLatestIndexName, estimates);
        Assert.DoesNotContain(PgTableTuning.StoreMetricsNotEstimatedIndexName, estimates);

        await using var definition = dataSource.CreateCommand(
            "SELECT pg_get_indexdef(i.indexrelid) FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid "
            + "WHERE c.relname = $1 AND i.indisvalid");
        definition.Parameters.AddWithValue(PgTableTuning.StoreMetricsNotEstimatedIndexName);
        var text = (string?)await definition.ExecuteScalarAsync(ct);
        Assert.NotNull(text);
        Assert.Contains("(object_kind, object_name, metric_time DESC)", text, StringComparison.Ordinal);
        Assert.EndsWith("WHERE (size_estimated IS NOT TRUE)", text, StringComparison.Ordinal);

        /* The partial index holds no hourly estimate row: it is smaller than the index over every row. */
        await using var sizes = dataSource.CreateCommand(
            "SELECT pg_relation_size($1::regclass), pg_relation_size($2::regclass)");
        sizes.Parameters.AddWithValue("collect." + PgTableTuning.StoreMetricsNotEstimatedIndexName);
        sizes.Parameters.AddWithValue("collect." + DarlingStoreMetricsReader.StoreMetricsLatestIndexName);
        await using var reader = await sizes.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        Assert.True(reader.GetInt64(0) < reader.GetInt64(1), $"the partial index is {reader.GetInt64(0):N0} bytes and the full one {reader.GetInt64(1):N0}");
    }

    /// <summary>The <c>Index Name</c> of every scan node in the planner's JSON plan for <paramref name="sql"/>.</summary>
    private static async Task<HashSet<string>> IndexNamesAsync(NpgsqlDataSource dataSource, string sql, DateTime since, CancellationToken ct)
    {
        await using var command = dataSource.CreateCommand("EXPLAIN (FORMAT JSON) " + sql);
        command.Parameters.AddWithValue(since);
        command.Parameters.AddWithValue(StoreSelfMetrics.StoreObjectKind);
        var json = (string?)await command.ExecuteScalarAsync(ct);
        Assert.NotNull(json);
        using var document = JsonDocument.Parse(json!);
        var names = new HashSet<string>(StringComparer.Ordinal);
        Collect(document.RootElement, names);
        return names;
    }

    private static void Collect(JsonElement element, HashSet<string> names)
    {
        switch (element.ValueKind)
        {
            case JsonValueKind.Object:
                foreach (var property in element.EnumerateObject())
                {
                    if (property.Name == "Index Name" && property.Value.ValueKind == JsonValueKind.String)
                    {
                        names.Add(property.Value.GetString()!);
                    }
                    else
                    {
                        Collect(property.Value, names);
                    }
                }

                break;
            case JsonValueKind.Array:
                foreach (var item in element.EnumerateArray())
                {
                    Collect(item, names);
                }

                break;
        }
    }
}
