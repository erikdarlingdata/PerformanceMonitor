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
using NpgsqlTypes;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #9000: the Store Growth self-alert, end to end against the hourly sizes in <c>collect.store_metrics</c>. Each fact seeds hourly rows into a
/// scratch store of its own, reads them back through the service's read, and applies the verdict to a recording deliverer.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Each fact mints its own scratch database through
   ScratchPostgres and never touches the shared store's tables. */
public sealed class StoreGrowthAlertLiveTests
{
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string to run the live #9000 Store Growth tests (they mint their own scratch databases).";
    private const double Gb = 1024.0 * 1024.0 * 1024.0;

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    /// <summary>One series: its name, kind, and the growth in GB of each day, newest day first (index 0 is the last 24 hours). A day without a
    /// value ends the history: no hourly rows are written before it. <paramref name="SkipHoursAgo"/> leaves out the hourly rows it names (a
    /// restart, a skipped sweep).</summary>
    private sealed record Series(string Name, string Kind, double[] DailyGrowthGb, Func<int, bool>? SkipHoursAgo = null);

    private static DateTime NewestHour()
    {
        var now = DateTime.UtcNow;
        return new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Unspecified);
    }

    private static async Task<StoreGrowthReading> SeedAndReadAsync(string connectionString, CancellationToken ct, params Series[] series)
    {
        var newest = NewestHour();
        var rows = new List<(string Name, string Kind, DateTime[] Times, long[] Sizes)>();
        foreach (var s in series)
        {
            var times = new List<DateTime>();
            var sizes = new List<long>();
            const double nowSizeGb = 1000.0;
            for (var hoursAgo = 0; hoursAgo < s.DailyGrowthGb.Length * 24; hoursAgo++)
            {
                var day = hoursAgo / 24;
                var back = 0.0;
                for (var d = 0; d < day; d++)
                {
                    back += s.DailyGrowthGb[d];
                }

                back += (hoursAgo % 24) / 24.0 * s.DailyGrowthGb[day];
                if (s.SkipHoursAgo?.Invoke(hoursAgo) == true)
                {
                    continue;
                }

                times.Add(newest.AddHours(-hoursAgo));
                sizes.Add((long)((nowSizeGb - back) * Gb));
            }

            rows.Add((s.Name, s.Kind, times.ToArray(), sizes.ToArray()));
        }

        return await SeedRowsAndReadAsync(connectionString, ct, rows);
    }

    private static async Task<StoreGrowthReading> SeedRowsAndReadAsync(
        string connectionString, CancellationToken ct, IEnumerable<(string Name, string Kind, DateTime[] Times, long[] Sizes)> rows)
    {
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        foreach (var (name, kind, times, sizes) in rows)
        {
            await using var insert = new NpgsqlCommand(
                "INSERT INTO collect.store_metrics (metric_time, object_name, object_kind, total_bytes) " +
                "SELECT t, $1, $2, b FROM unnest($3::timestamp[], $4::bigint[]) AS u(t, b)", connection);
            insert.Parameters.AddWithValue(name);
            insert.Parameters.AddWithValue(kind);
            insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp, Value = times });
            insert.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, Value = sizes });
            await insert.ExecuteNonQueryAsync(ct);
        }

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        return await StoreGrowthReader.ReadAsync(dataSource, ct);
    }

    private static double[] Days(int count, double gb, double lastDayGb)
    {
        var days = Enumerable.Repeat(gb, count).ToArray();
        days[0] = lastDayGb;
        return days;
    }

    private static Series Store(double[] days, Func<int, bool>? skip = null) => new("store", StoreSelfMetrics.StoreObjectKind, days, skip);

    private static Series Dimension(string name, double[] days, Func<int, bool>? skip = null) =>
        new(name, StoreSelfMetrics.DimensionObjectKind, days, skip);

    [Fact]
    public async Task TheFieldCase_AStoreOnTwoGbADay_ThenATwentyGbDayInOneObject_FiresAndNamesThatObject()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        var reading = await SeedAndReadAsync(ConnectionString!, ct,
            Store(Days(16, 2.0, 20.0)),
            Dimension("query_plan_dim", Days(16, 1.2, 19.0)),
            Dimension("query_text_dim", Days(16, 0.5, 0.6)));

        var h = new DarlingSelfAlertTests.Harness();
        var e = h.Build();
        await e.ApplyStoreGrowthAsync(reading, (long)(500 * Gb), ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Store Growth", fired.MetricName);
        Assert.Equal(AlertSeverityLevel.Warning, fired.Severity);
        Assert.Contains("query_plan_dim", fired.DetailText);
        Assert.DoesNotContain("query_text_dim", fired.DetailText);
        /* #10789: a day is the mean of its hourly sizes, so a day that ramps by 19 GB after a day of 1.2 GB has a mean 10.5 GB above the day
           before (19 - 19 x 11.5 / 24 + 1.2 x 11.5 / 24), and the store's 20 GB day after 2 GB days is 11.4 GB. */
        Assert.Contains("query_plan_dim grew 10.5 GB against a typical 1.2 GB", fired.DetailText);
        Assert.Contains("The store's mean size over the last 24 hours is 11.4 GB above", fired.DetailText);
        Assert.Contains("Its typical day over the 14 days before is 2 GB", fired.DetailText);
        /* #10868: both ramps began inside the last 24 hours after a usual day, so 11.4 GB is part of a 20 GB day. 500 GB over it (about 44
           days) is not a count of days, and the text says what the figure is instead. */
        Assert.DoesNotContain("full in about", fired.DetailText);
        Assert.Contains("The store volume has 500 GB free. The days until it is full are left out", fired.DetailText);
        Assert.Contains("Still taking in a change: the store, query_plan_dim.", fired.DetailText);
    }

    [Fact]
    public async Task WhenTheVolumeIsUnknown_TheTextHasNoDaysUntilFull()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        var reading = await SeedAndReadAsync(ConnectionString!, ct,
            Store(Days(16, 2.0, 20.0)), Dimension("query_plan_dim", Days(16, 1.2, 19.0)));

        var h = new DarlingSelfAlertTests.Harness();
        await h.Build().ApplyStoreGrowthAsync(reading, null, ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Contains("query_plan_dim", fired.DetailText);
        Assert.DoesNotContain("full in about", fired.DetailText);
    }

    [Fact]
    public async Task ASteadyHighGrowthStore_BaselineIsHigh_NoAlert()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        var reading = await SeedAndReadAsync(ConnectionString!, ct,
            Store(Days(21, 10.0, 10.0)), Dimension("query_plan_dim", Days(21, 8.0, 8.0)));

        var h = new DarlingSelfAlertTests.Harness();
        await h.Build().ApplyStoreGrowthAsync(reading, (long)(500 * Gb), ct);

        Assert.Empty(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task ASpikeUnderTheFloors_NoAlert_AndAZeroFloorLetsTheSameSpikeThrough()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        var reading = await SeedAndReadAsync(ConnectionString!, ct,
            Store(Days(16, 0.5, 4.0)), Dimension("query_plan_dim", Days(16, 0.1, 1.5)));

        var h = new DarlingSelfAlertTests.Harness();
        await h.Build().ApplyStoreGrowthAsync(reading, null, ct);
        Assert.Empty(h.Deliverer.Outcomes);

        var noFloors = new DarlingSelfAlertTests.Harness { StoreGrowth = new StoreGrowthSettings(true, 0, 0) };
        await noFloors.Build().ApplyStoreGrowthAsync(reading, null, ct);
        Assert.Single(noFloors.Deliverer.Outcomes);
    }

    [Fact]
    public async Task SixDaysOfHistory_NoBaseline_NoAlert()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        var reading = await SeedAndReadAsync(ConnectionString!, ct,
            Store(Days(7, 1.0, 30.0)), Dimension("query_plan_dim", Days(7, 0.5, 29.0)));

        var h = new DarlingSelfAlertTests.Harness();
        await h.Build().ApplyStoreGrowthAsync(reading, null, ct);

        Assert.Empty(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task ADayOfNegativeGrowth_CountsAsZero_NoAlertAndNoError()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        var shrinkingLastDay = Days(16, 2.0, -15.0);
        var shrinkingEarlierDay = Days(16, 2.0, 2.0);
        shrinkingEarlierDay[3] = -50.0;
        var reading = await SeedAndReadAsync(ConnectionString!, ct,
            Store(shrinkingLastDay), Dimension("query_plan_dim", shrinkingEarlierDay));

        var h = new DarlingSelfAlertTests.Harness();
        await h.Build().ApplyStoreGrowthAsync(reading, null, ct);

        Assert.Empty(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task AStandingBreachAlertsOnce_AndClearsWithOneResolution()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        var spike = await SeedAndReadAsync(ConnectionString!, ct, Store(Days(16, 2.0, 20.0)), Dimension("query_plan_dim", Days(16, 1.2, 19.0)));
        var calm = await SeedAndReadAsync(ConnectionString!, ct, Store(Days(16, 2.0, 2.0)), Dimension("query_plan_dim", Days(16, 1.2, 1.2)));

        var h = new DarlingSelfAlertTests.Harness();
        var e = h.Build();
        await e.ApplyStoreGrowthAsync(spike, null, ct);
        h.Now = h.Now.AddHours(1);
        await e.ApplyStoreGrowthAsync(spike, null, ct);
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = h.Now.AddHours(1);
        await e.ApplyStoreGrowthAsync(calm, null, ct);
        var resolution = Assert.Single(h.History.Records);
        Assert.Equal("Store Growth Resolved", resolution.MetricName);
    }

    [Fact]
    public async Task ADayWithFewerThanTwelveSamples_IsNotARecovery_NoResolutionAndNoSecondAlert()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        var spike = await SeedAndReadAsync(ConnectionString!, ct, Store(Days(16, 2.0, 20.0)), Dimension("query_plan_dim", Days(16, 1.2, 19.0)));
        /* The same spike, but nothing was written from 24 to 36 hours back, so the day before the last has 11 of its 24 samples. */
        static bool Gap(int hoursAgo) => hoursAgo is >= 24 and <= 36;
        var missing = await SeedAndReadAsync(ConnectionString!, ct,
            Store(Days(16, 2.0, 20.0), Gap), Dimension("query_plan_dim", Days(16, 1.2, 19.0), Gap));

        var h = new DarlingSelfAlertTests.Harness();
        var e = h.Build();
        await e.ApplyStoreGrowthAsync(spike, null, ct);
        Assert.Single(h.Deliverer.Outcomes);
        Assert.Null(missing.Series.Single(s => s.IsStore).Sizes[1]);

        h.Now = h.Now.AddHours(1);
        await e.ApplyStoreGrowthAsync(missing, null, ct);
        Assert.Empty(h.History.Records);
        Assert.Single(h.Deliverer.Outcomes);

        /* The sample is back and the same spike still stands: the alert is still the one that fired, not a new one. */
        h.Now = h.Now.AddHours(1);
        await e.ApplyStoreGrowthAsync(spike, null, ct);
        Assert.Empty(h.History.Records);
        Assert.Single(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task ADayWithTwelveOfItsSamples_IsJudged()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        /* Nothing from 24 to 35 hours back, so the day before the last has 12 of its 24 samples, enough for a day. */
        static bool Gap(int hoursAgo) => hoursAgo is >= 24 and <= 35;
        var reading = await SeedAndReadAsync(ConnectionString!, ct,
            Store(Days(16, 2.0, 20.0), Gap), Dimension("query_plan_dim", Days(16, 1.2, 19.0), Gap));

        var h = new DarlingSelfAlertTests.Harness();
        await h.Build().ApplyStoreGrowthAsync(reading, null, ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Store Growth", fired.MetricName);
        Assert.Contains("query_plan_dim", fired.DetailText);
    }

    [Fact]
    public async Task ASawtoothObject_ReadsAsTheMeanOfEachDaysHourlySamples_NotTheSampleAtTheAnchor()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        /* #10789: a compressed table climbs 600 MB an hour and drops 3,000 MB every 6 hours. Every anchor lands on the top of a tooth, so the
           sample at the anchor is 3,000 MB over the floor of the tooth, and every day's mean is 1,500 MB over it. */
        const long Mb = 1024L * 1024;
        const long Floor = 20 * 1024 * Mb;
        var newest = NewestHour();
        var hours = Enumerable.Range(0, 16 * 24).ToArray();
        var times = hours.Select(h => newest.AddHours(-h)).ToArray();
        var reading = await SeedRowsAndReadAsync(ConnectionString!, ct, new[]
        {
            ("store", StoreSelfMetrics.StoreObjectKind, times, hours.Select(_ => 500L * 1024 * Mb).ToArray()),
            ("query_store_stats", StoreSelfMetrics.HypertableObjectKind, times, hours.Select(h => Floor + (5 - h % 6) * 600 * Mb).ToArray()),
        });

        var sizes = reading.Series.Single(s => s.Name == "query_store_stats").Sizes;
        Assert.Equal(16, sizes.Length);
        Assert.All(sizes, size => Assert.Equal((long?)(Floor + 1500 * Mb), size));
        Assert.False(StoreGrowthJudge.Judge(reading.Series.Single(s => s.Name == "query_store_stats"), 2)?.Crossed ?? true);
    }

    [Fact]
    public async Task TheLastDaysRise_IsTheMeanOfItsNewestHours_LessTheMeanOfTheSameHoursADayBefore()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        /* #10881: the store climbs 2 GB a day, so its last day's newest 4 hours sit a whole day, 2 GB, over the same hours a day before.
           The object grew 1.2 GB a day until a flat last day, so its rise is only the day before's last 1.5 hours on average, 0.075 GB. */
        var reading = await SeedAndReadAsync(ConnectionString!, ct, Store(Days(16, 2.0, 2.0)), Dimension("query_plan_dim", Days(16, 1.2, 0.0)));

        var store = reading.Series.Single(s => s.IsStore).LastDayRise;
        var flat = reading.Series.Single(s => s.Name == "query_plan_dim").LastDayRise;
        Assert.NotNull(store);
        Assert.InRange(store!.Value, (long)(1.99 * Gb), (long)(2.01 * Gb));
        Assert.NotNull(flat);
        Assert.InRange(flat!.Value, (long)(0.07 * Gb), (long)(0.08 * Gb));
    }

    [Fact]
    public async Task ADayEndWithTooFewSamples_GivesNoRise_ButTheDaySizeStands()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        /* #10881: the store's day before keeps one sample in its newest 4 hours (25 to 27 hours back missing), and the object has none in
           the last day's newest 4 (0 to 3 hours back missing). Both days still hold 12 samples or more, so their sizes stand, and the rise
           of each is unknown rather than a mean of one point or of none. */
        var reading = await SeedAndReadAsync(ConnectionString!, ct,
            Store(Days(16, 2.0, 2.0), h => h is >= 25 and <= 27),
            Dimension("query_plan_dim", Days(16, 1.2, 1.2), h => h is >= 0 and <= 3));

        var store = reading.Series.Single(s => s.IsStore);
        var thin = reading.Series.Single(s => s.Name == "query_plan_dim");
        Assert.NotNull(store.Sizes[0]);
        Assert.NotNull(store.Sizes[1]);
        Assert.Null(store.LastDayRise);
        Assert.NotNull(thin.Sizes[0]);
        Assert.Null(thin.LastDayRise);
    }

    [Fact]
    public async Task TwoObjectsOfDifferentKindsWithOneName_AreTwoSeries_NotOneBlendedMean()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        var reading = await SeedAndReadAsync(ConnectionString!, ct,
            Store(Days(16, 2.0, 20.0)),
            Dimension("query_plan_dim", Days(16, 1.2, 19.0)),
            new Series("query_plan_dim", StoreSelfMetrics.HypertableObjectKind, Days(16, 0.1, 0.1)));

        var named = reading.Series.Where(s => s.Name == "query_plan_dim").ToList();
        /* #10911: each series carries its own kind, so the two lines keep two marks in the evaluator. */
        Assert.Equal(
            new[] { StoreSelfMetrics.DimensionObjectKind, StoreSelfMetrics.HypertableObjectKind }.OrderBy(k => k, StringComparer.Ordinal),
            named.Select(s => s.Kind).OrderBy(k => k, StringComparer.Ordinal));
        Assert.Equal(2, named.Count);
        Assert.All(named, s => Assert.All(s.Sizes, size => Assert.NotNull(size)));
        var crossed = Assert.Single(StoreGrowthJudge.Judge(reading, new StoreGrowthSettings(true, 5, 2)).Objects);
        Assert.Equal(StoreSelfMetrics.DimensionObjectKind, crossed.Kind);
    }

    [Fact]
    public async Task TheStoredSwitchAndFloors_SurviveTheServiceReload_AndStartOnForAFreshStore()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        await new StoreConfigProvider(dataSource).SeedIfEmptyAsync(new DarlingConfig(), ct);
        var fresh = new DarlingConfig();
        StoreConfigProvider.ApplyToConfig(fresh, (await new StoreConfigProvider(dataSource).LoadViewAsync(fresh, ct))!);
        var freshSettings = new DarlingAlertSettings(fresh);
        Assert.True(freshSettings.SelfStoreGrowthEnabled);
        Assert.Equal(5, freshSettings.SelfStoreGrowthFloorGb);
        Assert.Equal(2, freshSettings.SelfStoreGrowthObjectFloorGb);

        await using (var update = new NpgsqlCommand(
            "UPDATE config.config_alert_settings SET self_store_growth_enabled = FALSE, self_store_growth_floor_gb = 40, self_store_growth_object_floor_gb = 0 WHERE id = 1", connection))
        {
            await update.ExecuteNonQueryAsync(ct);
        }

        var reloaded = new DarlingConfig();
        StoreConfigProvider.ApplyToConfig(reloaded, (await new StoreConfigProvider(dataSource).LoadViewAsync(reloaded, ct))!);
        var settings = new DarlingAlertSettings(reloaded);
        Assert.False(settings.SelfStoreGrowthEnabled);
        Assert.Equal(40, settings.SelfStoreGrowthFloorGb);
        Assert.Equal(0, settings.SelfStoreGrowthObjectFloorGb);
    }
}
