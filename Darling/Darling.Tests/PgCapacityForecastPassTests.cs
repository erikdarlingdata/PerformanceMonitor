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
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Service.Reports;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#12770: the disk forecast finding and the daily pass's retry rule.</summary>
public sealed class PgCapacityForecastPassTests
{
    private const double GiB = 1024d * 1024 * 1024;
    private static readonly DateTime Day = new(2026, 3, 10, 0, 0, 0, DateTimeKind.Utc);

    private static PgDiskForecast Disk(double? daysLeft, double usedGiB) => new(
        "dated", "s",
        [new PgSeriesForecast("/data", "dated", "s", daysLeft is { } d ? Day.AddDays(d) : null, daysLeft, usedGiB * GiB, 100 * GiB, GiB, Day)],
        0);

    [Theory]
    [InlineData(20, 0.6)]
    [InlineData(5, 1.0)]
    public void TheDiskForecastFinding_WarnsInside30Days_AndIsCriticalInside7(double days, double severity)
    {
        var fact = PgTargetDiskForecastFinding.ToFact(Disk(days, usedGiB: 50), 1)!;

        Assert.Equal(severity, PgTargetScorer.ScoreBase(fact), 3);
        var advice = PgTargetAdvice.Compose(fact.Key, new Dictionary<string, Fact> { [fact.Key] = fact })!;
        Assert.Contains("/data", advice.Headline);
        Assert.Contains(Day.AddDays(days).ToString("yyyy-MM-dd", CultureInfo.InvariantCulture), advice.Headline);
    }

    [Fact]
    public void TheDiskForecastFinding_IsSilentForAVolumeThatIsAlreadyLow_AndWithoutADate()
    {
        /* 5 GiB free of 100 is under the current-level finding's share. */
        Assert.Null(PgTargetDiskForecastFinding.ToFact(Disk(5, usedGiB: 95), 1));
        Assert.Null(PgTargetDiskForecastFinding.ToFact(Disk(null, usedGiB: 50), 1));
    }

    /// <summary>No finding reads Azure's current storage level, so the forecast is the only one there is until the server goes read-only.</summary>
    [Fact]
    public void TheDiskForecastFinding_StaysOnForAzureStorage_WhenItIsLow()
    {
        var disk = Disk(5, usedGiB: 95);
        var azure = disk with { Volumes = [disk.Volumes[0] with { Name = PgTargetAdvice.AzureStorageName + " (srv)" }] };

        Assert.Equal(1.0, PgTargetScorer.ScoreBase(PgTargetDiskForecastFinding.ToFact(azure, 1)!), 3);
    }

    [Fact]
    public async Task OneFailingServer_DoesNotStopTheOthers_AndOnlyItIsRetried()
    {
        var ct = TestContext.Current.CancellationToken;
        var calls = new List<int>();
        var broken = true;
        var pass = new PgCapacityForecastPass(
            servers: () => [(1, "a"), (2, "b"), (3, "c")],
            compute: (id, _, _) =>
            {
                calls.Add(id);
                return id == 2 && broken ? Task.FromException(new InvalidOperationException("down")) : Task.CompletedTask;
            },
            prune: _ => Task.CompletedTask,
            enabled: () => true,
            logger: NullLogger.Instance,
            clock: () => Day.AddHours(12));

        Assert.False(await pass.RunPassAsync(ct));
        Assert.Equal([1, 2, 3], calls);

        calls.Clear();
        broken = false;
        Assert.True(await pass.RunPassAsync(ct));
        Assert.Equal([2], calls);
    }
}

/// <summary>#12770: the stored forecast and the daily report's section over a real store.</summary>
/* #1776 own-store: each test mints its own scratch database through ScratchPostgres. */
public sealed class PgCapacityForecastStoreLiveTests
{
    private static readonly DateTime Now = new(2026, 3, 10, 0, 30, 0, DateTimeKind.Utc);

    private static PgCapacityForecastStore.Row Row(int serverId, string resource, string? name, DateTime? date) =>
        new(serverId, resource, name, "dated", "s", date, 1, null, null, null, Now);

    [Fact]
    public async Task ThePassStoresOneRowPerResource_ReplacesThem_AndDropsARemovedServersRows()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the capacity forecast store test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, 912771, "capacity-store", ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);

        await PgCapacityForecastPass.ComputeAsync(source, 912771, Now, ct);
        await PgCapacityForecastPass.ComputeAsync(source, 912771, Now.AddDays(1), ct);

        var rows = await PgCapacityForecastStore.ReadAsync(source, 912771, Now.AddDays(1), ct);
        Assert.Equal(["connections", "disk", "multixacts", "sequences", "transaction_ids"], rows.Select(r => r.Resource).Order(StringComparer.Ordinal));
        Assert.All(rows, r => Assert.Equal(Now.AddDays(1), r.ComputedAtUtc));
        Assert.Empty(await PgCapacityForecastStore.ReadAsync(source, 912771, Now.AddDays(5), ct));

        await PgCapacityForecastStore.ReplaceAsync(source, 912799, [Row(912799, "disk", "/gone", null)], ct);
        await PgCapacityForecastStore.PruneAsync(source, ct);
        var kept = (await PgCapacityForecastStore.ReadFleetAsync(source, Now.AddDays(1), ct)).Select(r => r.ServerId).Distinct();
        Assert.Equal(912771, Assert.Single(kept));
    }

    [Fact]
    public async Task StoredHostSamples_GiveTheDiskFinding_AsOfTheWindowsEnd()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the disk forecast finding test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgTargetFactCollectorTests.RegisterServerAsync(connection, 912772, "disk-forecast", MonitoredEngineKind.Postgres, 17, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);

        /* 200 GiB, 4 GiB more used each day: 120 used on the last day, so 80 free is 20 days. Five days earlier it was 25 days. */
        const long gib = 1024L * 1024 * 1024;
        var end = DateTime.UtcNow.Date.AddHours(-1);
        for (var ago = 29; ago >= 0; ago--)
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO pg_host_stats (collection_id, collection_time, server_id, server_name, data_dir_mount, data_dir_total_bytes, data_dir_free_bytes) VALUES ($1, $2, 912772, 'disk-forecast', '/data', $3, $4)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(end.AddDays(-ago).AddMinutes(-5)), 200 * gib, (80 + 4L * ago) * gib);
        }

        var collector = new PgTargetFactCollector(source);
        async Task<Fact?> FindingAsync(DateTime windowEnd) =>
            (await collector.CollectFactsAsync(new AnalysisContext
            {
                ServerId = 912772, ServerName = "disk-forecast", TimeRangeStart = windowEnd.AddHours(-4), TimeRangeEnd = windowEnd, ServerUtcOffset = TimeSpan.Zero,
            })).SingleOrDefault(f => f.Key == PgTargetFactKeys.DiskFullForecast);

        var finding = await FindingAsync(end);
        Assert.NotNull(finding);
        Assert.Equal("/data", finding.ObjectName);
        Assert.InRange(finding.Value, 19, 21);
        Assert.InRange((await FindingAsync(end.AddDays(-5)))!.Value, 24, 26);
    }

    [Fact]
    public async Task TheDailyReportListsANearDate_LeavesOutAFarOne_AndOmitsAnEmptySection()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the capacity report test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var end = Now.Date;
        var reportDay = DateOnly.FromDateTime(end);

        await PgCapacityForecastStore.ReplaceAsync(source, 1, [Row(1, "disk", "/a<b", end.AddDays(10)), Row(1, "connections", null, end.AddDays(120))], ct);
        await PgCapacityForecastStore.ReplaceAsync(source, 2, [Row(2, "connections", null, end.AddDays(120))], ct);

        var capacity = await new DailyHealthReportBuilder(source).ReadCapacityAsync([1, 2], end, reportDay, ct);

        Assert.Equal(10, Assert.Single(capacity[1]).DaysLeft);
        Assert.False(capacity.ContainsKey(2));

        DailyHealthServerReport Server(int id) => new(id, "s" + id, true, "Healthy", [], [], [], [], [], [])
        {
            Capacity = capacity.TryGetValue(id, out var items) ? items : [],
        };
        var data = new DailyHealthReportData("t", end.AddDays(-1), end, reportDay, "UTC", [Server(1), Server(2)]);
        Assert.False(Server(1).IsQuiet);
        Assert.True(Server(2).IsQuiet);
        Assert.Contains("Capacity: Disk /a<b reaches its limit on 2026-03-20 (10 days left)", DailyHealthReportRenderer.Text(data));
        var html = DailyHealthReportRenderer.Html(data);
        Assert.Contains("Disk /a&lt;b reaches its limit on 2026-03-20", html);
        Assert.Equal(html.IndexOf(">Capacity<", StringComparison.Ordinal), html.LastIndexOf(">Capacity<", StringComparison.Ordinal));
    }
}
