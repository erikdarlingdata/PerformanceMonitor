/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#10524: the CPU count rule the headroom read applies, CpuAttribution's, with no store.</summary>
public sealed class HeadroomCpuCountRuleTests
{
    private static readonly DateTime At = new(2026, 11, 30, 0, 0, 0, DateTimeKind.Utc);

    private static (DateTime At, int? Vcores)[] Vcores(params (DateTime At, int? Vcores)[] captures) => captures;

    [Fact]
    public void AzureSqlDatabaseUsesItsVcoresNotTheSchedulersItCanSee()
    {
        var (counts, source) = DarlingHeadroomReader.ApplyCountRule(new[] { (At, 16), (At.AddHours(1), 16) }, 5, Vcores((At.AddDays(-1), 4)));

        Assert.Equal("vcore_count", source);
        var only = Assert.Single(counts);
        Assert.Equal(4, only.CpuCount);
        Assert.Equal(At.AddDays(-1), only.SampleTimeUtc);
    }

    /* A switch from 8 vCores to a DTU-model objective or an elastic pool inside the lookback: the newest capture names no vCores,
       so no count applies, the same as an Azure SQL Database that never had vCores. */
    [Fact]
    public void AzureSwitchFromVcoresToDtuHasNoCount()
    {
        var samples = new[] { (At.AddDays(-2), 16), (At.AddDays(-1), 16), (At, 16) };
        var (counts, source) = DarlingHeadroomReader.ApplyCountRule(samples, 5, Vcores((At.AddDays(-10), 8), (At.AddDays(-1.5), null)));

        Assert.Empty(counts);
        Assert.Null(source);
    }

    /* A scale from 8 to 16 vCores captured after the last cpu_scheduler_stats row is a count change at its capture. */
    [Fact]
    public void AzureVcoreScaleAfterTheLastSchedulerRowIsACountChange()
    {
        var samples = new[] { (At.AddDays(-3), 16), (At.AddDays(-2), 16) };
        var (counts, source) = DarlingHeadroomReader.ApplyCountRule(samples, 5, Vcores((At.AddDays(-10), 8), (At.AddDays(-1), 16)));

        Assert.Equal("vcore_count", source);
        Assert.Equal(new[] { 8, 16 }, counts.Select(c => c.CpuCount).ToArray());
        Assert.Equal(At.AddDays(-1), counts[^1].SampleTimeUtc);
    }

    [Fact]
    public void DtuObjectiveOrElasticPoolHasNoCount()
    {
        var (counts, source) = DarlingHeadroomReader.ApplyCountRule(new[] { (At, 16) }, 5, Vcores((At.AddDays(-1), null)));

        Assert.Empty(counts);
        Assert.Null(source);
    }

    [Fact]
    public void BoxedServerUsesTheStoredCpuCount()
    {
        var (counts, source) = DarlingHeadroomReader.ApplyCountRule(new[] { (At, 8), (At.AddDays(1), 16) }, 3, Vcores());

        Assert.Equal("cpu_count", source);
        Assert.Equal(new[] { 8, 16 }, counts.Select(c => c.CpuCount).ToArray());
    }

    /* #10566: a Managed Instance's CPU percent is the ring buffer's ProcessUtilization, a share of the logical CPUs the system shows,
       the count sys.dm_os_sys_info.cpu_count gives. So its count stays cpu_count even with its vCores recorded, and the cores needed it
       gives are the logical processors in use, one per vCore. Its properties captures' cpu_count stand in when no scheduler row is left. */
    [Fact]
    public void ManagedInstanceUsesTheCpuCountItsPercentIsOf_NotItsRecordedVcores()
    {
        var (counts, source) = DarlingHeadroomReader.ApplyCountRule(new[] { (At, 64) }, 8, Vcores((At.AddDays(-1), 16)), new (DateTime, int?)[] { (At.AddDays(-1), 64) });
        Assert.Equal("cpu_count", source);
        Assert.Equal(64, Assert.Single(counts).CpuCount);
        Assert.Equal(64, ServerHardwareScope.OwnCpuCount(8, cpuCount: 64, vcoreCount: 16));

        var (fromProperties, propertiesSource) = DarlingHeadroomReader.ApplyCountRule(Array.Empty<(DateTime, int)>(), 8, Vcores((At.AddDays(-1), 16)), new (DateTime, int?)[] { (At.AddDays(-1), 64) });
        Assert.Equal("server_properties", propertiesSource);
        Assert.Equal(64, Assert.Single(fromProperties).CpuCount);
    }

    /* A 4 to 8 vCore scale between two captures: the captures are the count samples, so the scale is a count change at its
       capture. */
    [Fact]
    public void AzureVcoreScaleInsideTheWindowIsACountChange()
    {
        var samples = new[] { (At, 16), (At.AddDays(1), 16), (At.AddDays(2), 16) };
        var (counts, source) = DarlingHeadroomReader.ApplyCountRule(samples, 5, Vcores((At.AddDays(-3), 4), (At.AddDays(1.5), 8)));

        Assert.Equal("vcore_count", source);
        Assert.Equal(new[] { 4, 8 }, counts.Select(c => c.CpuCount).ToArray());
        Assert.Equal(new[] { At.AddDays(-3), At.AddDays(1.5) }, counts.Select(c => c.SampleTimeUtc).ToArray());
    }

    /* An Azure SQL Database with vCores and no cpu_scheduler_stats row in the window is counted from its captures, not answered as
       a DTU-model objective. */
    [Fact]
    public void AzureDatabaseWithNoSchedulerRowTakesItsCapturesAsTheCount()
    {
        var (counts, source) = DarlingHeadroomReader.ApplyCountRule(Array.Empty<(DateTime, int)>(), 5, Vcores((At.AddDays(-3), 4), (At, 8)));

        Assert.Equal("vcore_count", source);
        Assert.Equal(new[] { 4, 8 }, counts.Select(c => c.CpuCount).ToArray());
        Assert.Equal(new[] { At.AddDays(-3), At }, counts.Select(c => c.SampleTimeUtc).ToArray());
    }

    /* A box server with no cpu_scheduler_stats row in the window (that collector off or failing) is counted from its properties
       captures' cpu_count, so a 4 to 8 CPU change is a count change, not a workload drop. */
    [Fact]
    public void BoxServerWithNoSchedulerRowTakesItsPropertiesCpuCount()
    {
        var (counts, source) = DarlingHeadroomReader.ApplyCountRule(
            Array.Empty<(DateTime, int)>(), 3, Vcores(), new (DateTime, int?)[] { (At.AddDays(-3), 4), (At, 8) });

        Assert.Equal("server_properties", source);
        Assert.Equal(new[] { 4, 8 }, counts.Select(c => c.CpuCount).ToArray());
        Assert.Equal(new[] { At.AddDays(-3), At }, counts.Select(c => c.SampleTimeUtc).ToArray());
    }
}

/// <summary>
/// #10524: <c>get_headroom_projection</c> and <see cref="DarlingHeadroomReader"/> over a real store: hours from minute rows, one CPU
/// count per collection, the Azure vCore count and the DTU-model answer, load rows with no interval skipped and stated, a store with
/// no load source, every projected hour on include_hours, and a PostgreSQL target's answer.
/// </summary>
[Collection("live-postgres")]
public sealed class HeadroomProjectionReadLiveTests
{
    private const string BoxServer = "darling-headroom-box";
    private const string AzureServer = "darling-headroom-azure";
    private const string PostgresServer = "darling-headroom-pg";
    private static readonly int BoxId = ServerIdHelper.GetDeterministicHashCode(BoxServer);
    private static readonly int AzureId = ServerIdHelper.GetDeterministicHashCode(AzureServer);
    private static readonly int PostgresId = ServerIdHelper.GetDeterministicHashCode(PostgresServer);

    /* The clock: every read is anchored at as_of, never the wall clock. */
    private static readonly DateTime AsOf = new(2026, 11, 30, 0, 0, 0, DateTimeKind.Utc);
    private static string AsOfText => AsOf.ToString("o", CultureInfo.InvariantCulture);

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static async Task WithStoreAsync(Func<NpgsqlConnection, CancellationToken, Task> seed, Func<NpgsqlDataSource, CancellationToken, Task> body)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the headroom read live tests (they mint their own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await EnsureLoadSourceAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, BoxId, BoxServer, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, AzureId, AzureServer, ct);

        var bodySucceeded = false;
        try
        {
            await seed(connection, ct);
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            await body(postgres, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /* A store without TimescaleDB gets the baseline as a plain view at service start, so the scratch store gets the same view here. */
    private static async Task EnsureLoadSourceAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await using var probe = new NpgsqlCommand("SELECT to_regclass('collect." + TimescaleSupport.PerfmonIntervalBaselineView + "') IS NULL", c);
        if (await probe.ExecuteScalarAsync(ct) is true)
        {
            await DarlingMcpTestData.ExecAsync(c, ct, TimescaleSupport.CreateBaselineFallbackViewSql(TimescaleSupport.PerfmonIntervalBaselineView, TimescaleSupport.CreatePerfmonIntervalBaselineSql));
        }
    }

    /// <summary>Minute CPU rows from <paramref name="from"/> to <paramref name="to"/>, one per minute at <paramref name="percent"/>.</summary>
    private static Task MinutesAsync(NpgsqlConnection c, CancellationToken ct, int serverId, string server, DateTime from, DateTime to, int percent) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
SELECT (extract(epoch FROM t)::bigint / 60) * 1000 + ($1::bigint % 1000 + 1000) % 1000, t, $1, $2, t, $5, 0
FROM generate_series($3::timestamp, $4::timestamp - interval '1 minute', interval '1 minute') AS t",
            serverId, server, DarlingMcpTestData.Naive(from), DarlingMcpTestData.Naive(to), percent);

    /// <summary>CPU count rows every hour, two rows per collection (a pre-#5710 split), the higher one the count.</summary>
    private static Task CountsAsync(NpgsqlConnection c, CancellationToken ct, int serverId, string server, DateTime from, DateTime to, int cpuCount) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.cpu_scheduler_stats
    (collection_id, collection_time, server_id, server_name, max_workers_count, scheduler_count, cpu_count,
     total_runnable_tasks_count, total_work_queue_count, total_current_workers_count, avg_runnable_tasks_count, runnable_percent)
SELECT extract(epoch FROM t)::bigint * 10 + part, t, $1, $2, 960, $5, CASE WHEN part = 0 THEN $5 ELSE 1 END, 0, 0, 20, 0, 0
FROM generate_series($3::timestamp, $4::timestamp - interval '1 hour', interval '1 hour') AS t
CROSS JOIN (VALUES (0), (1)) AS p(part)",
            serverId, server, DarlingMcpTestData.Naive(from), DarlingMcpTestData.Naive(to), cpuCount);

    private static Task PerfmonAsync(NpgsqlConnection c, CancellationToken ct, int serverId, string server, DateTime at, long delta, int? interval) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.perfmon_stats
    (collection_id, collection_time, server_id, server_name, object_name, counter_name, instance_name, cntr_value, delta_cntr_value, sample_interval_seconds)
VALUES ($1, $2, $3, $4, 'SQLServer:SQL Statistics', 'Batch Requests/sec', '', $5, $5, $6)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), serverId, server, delta, (object?)interval ?? DBNull.Value);

    private static JsonElement Parse(string json) => JsonDocument.Parse(json).RootElement;

    [Fact]
    public async Task MinuteRowsBecomeCountedHoursInTodaysBoxWithOneCountPerCollectionAndNullIntervalsSkipped()
    {
        var from = AsOf.AddDays(-14);
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, BoxId, BoxServer, from, AsOf, 60);
            await CountsAsync(c, ct, BoxId, BoxServer, from, AsOf, 8);
            /* One load hour with a measured collection and one with no interval: the second is skipped and counted. */
            await PerfmonAsync(c, ct, BoxId, BoxServer, AsOf.AddHours(-3).AddMinutes(10), 6000, 60);
            await PerfmonAsync(c, ct, BoxId, BoxServer, AsOf.AddHours(-3).AddMinutes(20), 3000, null);
        }, async (postgres, ct) =>
        {
            var read = await DarlingHeadroomReader.ReadAsync(postgres, BoxId, from, AsOf, 30, ct);
            Assert.Equal(14 * 24, read.CpuHours.Count);
            Assert.All(read.CpuHours, h => Assert.Equal(60, h.SampledMinutes));
            Assert.All(read.CpuHours, h => Assert.Equal(60.0, h.P95Percent, 6));
            Assert.Equal(14 * 24, read.CpuCounts.Count);
            Assert.All(read.CpuCounts, s => Assert.Equal(8, s.CpuCount));
            Assert.Equal("cpu_count", read.CpuCountSource);
            Assert.Equal(1, read.LoadCollectionsWithoutInterval);
            Assert.Equal(100.0, Assert.Single(read.LoadHours).BatchRequestsPerSecond, 6);

            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 14, as_of: AsOfText, cancellationToken: ct));
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            var cpu = root.GetProperty("cpu");
            Assert.Equal(8, cpu.GetProperty("today_cpu_count").GetInt32());
            Assert.Equal("cpu_count", cpu.GetProperty("cpu_count_source").GetString());
            Assert.Equal(336, cpu.GetProperty("counted_hours").GetInt32());
            Assert.Equal("not_reached", cpu.GetProperty("state").GetString());
            Assert.True(cpu.GetProperty("band_measured").GetBoolean());
            Assert.Equal(80.0, cpu.GetProperty("limit").GetProperty("value").GetDouble());
            var days = cpu.GetProperty("days").EnumerateArray().ToList();
            Assert.Equal(28, days.Count);
            Assert.All(days, d => Assert.Equal(60.0, d.GetProperty("peak").GetProperty("projected_p95").GetDouble(), 2));
            Assert.Equal(JsonValueKind.Null, cpu.GetProperty("hours").ValueKind);
            Assert.Contains(cpu.GetProperty("assumptions").EnumerateArray(), a => a.GetProperty("key").GetString() == "load_without_interval");
            Assert.Equal(JsonValueKind.Null, root.GetProperty("storage").ValueKind);
            Assert.Contains("projection, not a forecast of plan changes", root.GetProperty("note").GetString(), StringComparison.OrdinalIgnoreCase);
        });
    }

    [Fact]
    public async Task AzureSqlDatabaseIsProjectedInItsVcoresNotItsSchedulerCount()
    {
        var from = AsOf.AddDays(-14);
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, AzureId, AzureServer, from, AsOf, 50);
            await CountsAsync(c, ct, AzureId, AzureServer, from, AsOf, 16);
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO collect.server_properties (collection_id, collection_time, server_id, server_name, edition, engine_edition, cpu_count, vcore_count) VALUES ($1, $2, $3, $4, 'SQL Azure', 5, 16, 4)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(AsOf.AddDays(-1)), AzureId, AzureServer);
        }, async (postgres, ct) =>
        {
            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, AzureServer, lookback_days: 14, as_of: AsOfText, cancellationToken: ct));
            var cpu = root.GetProperty("cpu");
            Assert.Equal(4, cpu.GetProperty("today_cpu_count").GetInt32());
            Assert.Equal("vcore_count", cpu.GetProperty("cpu_count_source").GetString());
            Assert.Contains(cpu.GetProperty("assumptions").EnumerateArray(), a => a.GetProperty("key").GetString() == "cpu_count_source");
        });
    }

    [Fact]
    public async Task IncludeHoursAddsEveryProjectedHourBesideTheDailyPeaks()
    {
        var from = AsOf.AddDays(-14);
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, BoxId, BoxServer, from, AsOf, 60);
            await CountsAsync(c, ct, BoxId, BoxServer, from, AsOf, 8);
        }, async (postgres, ct) =>
        {
            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 14, lookahead_days: 3, include_hours: true, as_of: AsOfText, cancellationToken: ct));
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            var cpu = root.GetProperty("cpu");
            Assert.True(cpu.GetProperty("band_measured").GetBoolean());
            var hours = cpu.GetProperty("hours").EnumerateArray().ToList();
            Assert.Equal(3 * 24, hours.Count);
            for (int i = 0; i < hours.Count; i++)
            {
                Assert.Equal(AsOf.AddHours(i), hours[i].GetProperty("hour_utc").GetDateTime().ToUniversalTime());
                Assert.Equal(60.0, hours[i].GetProperty("projected_p95").GetDouble(), 2);
                Assert.Equal(JsonValueKind.Number, hours[i].GetProperty("lower_95").ValueKind);
                Assert.Equal(JsonValueKind.Number, hours[i].GetProperty("upper_95").ValueKind);
                Assert.False(hours[i].TryGetProperty("beyond_measured_load", out _));
            }

            /* Each day's peak hour is one of the hours listed. */
            var days = cpu.GetProperty("days").EnumerateArray().ToList();
            Assert.Equal(3, days.Count);
            var listed = hours.Select(h => h.GetProperty("hour_utc").GetString()).ToHashSet(StringComparer.Ordinal);
            Assert.All(days, d => Assert.Contains(d.GetProperty("peak").GetProperty("hour_utc").GetString(), listed));

            var daysOnly = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 14, lookahead_days: 3, as_of: AsOfText, cancellationToken: ct)).GetProperty("cpu");
            Assert.Equal(JsonValueKind.Null, daysOnly.GetProperty("hours").ValueKind);
            Assert.Equal(3, daysOnly.GetProperty("days").GetArrayLength());
        });
    }

    /* 28 days of hours are far over the response budget: paging from offset 0 by next_offset gives every day and every hour exactly
       once, in order, and each page fits 32,768 bytes. */
    [Fact]
    public async Task IncludeHoursAtTwentyEightDaysPagesEveryHourOnceWithinTheBudget()
    {
        var from = AsOf.AddDays(-14);
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, BoxId, BoxServer, from, AsOf, 60);
            await CountsAsync(c, ct, BoxId, BoxServer, from, AsOf, 8);
        }, async (postgres, ct) =>
        {
            var hours = new System.Collections.Generic.List<string>();
            var days = new System.Collections.Generic.List<string>();
            int offset = 0;
            int pages = 0;
            while (true)
            {
                var json = await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 14, include_hours: true, as_of: AsOfText, offset: offset, cancellationToken: ct);
                Assert.True(System.Text.Encoding.UTF8.GetByteCount(json) <= McpResponseBudget.DefaultBytes, $"page at offset {offset} is {System.Text.Encoding.UTF8.GetByteCount(json)} bytes");
                var root = Parse(json);
                Assert.False(root.TryGetProperty("status", out _), root.ToString());
                Assert.Equal(offset, root.GetProperty("offset").GetInt32());
                var cpu = root.GetProperty("cpu");
                Assert.Equal(28, cpu.GetProperty("days_total").GetInt32());
                Assert.Equal(28 * 24, cpu.GetProperty("hours_total").GetInt32());
                days.AddRange(cpu.GetProperty("days").EnumerateArray().Select(d => d.GetProperty("day").GetString()!));
                hours.AddRange(cpu.GetProperty("hours").EnumerateArray().Select(h => h.GetProperty("hour_utc").GetString()!));
                pages++;
                if (!root.GetProperty("truncated").GetBoolean())
                {
                    Assert.Equal(JsonValueKind.Null, root.GetProperty("next_offset").ValueKind);
                    break;
                }

                Assert.Contains("offset " + root.GetProperty("next_offset").GetInt32().ToString(CultureInfo.InvariantCulture), root.GetProperty("budget_note").GetString(), StringComparison.Ordinal);
                Assert.True(root.GetProperty("next_offset").GetInt32() > offset);
                offset = root.GetProperty("next_offset").GetInt32();
                Assert.True(pages < 100, "paging does not end");
            }

            Assert.True(pages > 1, "28 days of hours fit one page, so the page cut is not exercised");
            Assert.Equal(28, days.Count);
            Assert.Equal(28, days.Distinct(StringComparer.Ordinal).Count());
            Assert.Equal(28 * 24, hours.Count);
            for (int i = 0; i < hours.Count; i++)
            {
                Assert.Equal(AsOf.AddHours(i), DateTime.Parse(hours[i], CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind).ToUniversalTime());
            }
        });
    }

    /* Rows exist but no hour holds 30 sampled minutes: the answer is the unavailable status the guide defines, not a normal answer. */
    [Fact]
    public async Task RawRowsWithNoCountedHourAnswerUnavailable()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
SELECT (extract(epoch FROM t)::bigint / 60) * 1000 + ($1::bigint % 1000 + 1000) % 1000, t, $1, $2, t, 50, 0
FROM generate_series($3::timestamp, $4::timestamp - interval '1 minute', interval '1 minute') AS t
WHERE extract(minute FROM t) < 20",
                BoxId, BoxServer, DarlingMcpTestData.Naive(AsOf.AddDays(-2)), DarlingMcpTestData.Naive(AsOf));
        }, async (postgres, ct) =>
        {
            var read = await DarlingHeadroomReader.ReadAsync(postgres, BoxId, AsOf.AddDays(-2), AsOf, 30, ct);
            Assert.Equal(48, read.CpuHours.Count);
            Assert.All(read.CpuHours, h => Assert.Equal(20, h.SampledMinutes));

            var json = await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 2, as_of: AsOfText, cancellationToken: ct);
            Assert.Equal("unavailable", DarlingMcpTestData.StatusOf(json));
            Assert.Contains("none has 30 sampled minutes", json, StringComparison.Ordinal);
        });
    }

    /* A mid-hour as_of: the load read takes only the collections inside [start, end), so the first partial hour keeps its own
       collection and drops the one before start, and the last hour drops the collection after as_of. The CPU hours at both ends
       hold only the minutes inside the window. */
    [Fact]
    public async Task MidHourAsOfReadsOnlyTheWindowWithPartialFirstAndLastHours()
    {
        var asOf = AsOf.AddMinutes(35);
        var start = asOf.AddDays(-1);
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, BoxId, BoxServer, start.AddHours(-2), asOf.AddHours(2), 60);
            await PerfmonAsync(c, ct, BoxId, BoxServer, start.AddMinutes(-25), 600000, 60);
            await PerfmonAsync(c, ct, BoxId, BoxServer, start.AddMinutes(5), 6000, 60);
            await PerfmonAsync(c, ct, BoxId, BoxServer, asOf.AddMinutes(-15), 3000, 60);
            await PerfmonAsync(c, ct, BoxId, BoxServer, asOf.AddMinutes(15), 300000, 60);
        }, async (postgres, ct) =>
        {
            var read = await DarlingHeadroomReader.ReadAsync(postgres, BoxId, start, asOf, 30, ct);

            Assert.Equal(25, read.CpuHours.Count);
            Assert.Equal(start.AddMinutes(-35), read.CpuHours[0].HourUtc);
            Assert.Equal(25, read.CpuHours[0].SampledMinutes);
            Assert.Equal(AsOf, read.CpuHours[^1].HourUtc);
            Assert.Equal(35, read.CpuHours[^1].SampledMinutes);
            Assert.All(read.CpuHours.Skip(1).SkipLast(1), h => Assert.Equal(60, h.SampledMinutes));

            Assert.Equal(2, read.LoadHours.Count);
            Assert.Equal(start.AddMinutes(-35), read.LoadHours[0].HourUtc);
            Assert.Equal(100.0, read.LoadHours[0].BatchRequestsPerSecond, 6);
            Assert.Equal(AsOf, read.LoadHours[1].HourUtc);
            Assert.Equal(50.0, read.LoadHours[1].BatchRequestsPerSecond, 6);
        });
    }

    /* A ring-buffer catch-up: one collection carries the 60 minutes before it. Each minute lands in the hour it was sampled. */
    [Fact]
    public async Task RingBufferCatchUpLandsInTheHoursItSampled()
    {
        var collected = AsOf.AddHours(-1).AddMinutes(5);
        await WithStoreAsync(async (c, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sample_time_utc, sqlserver_cpu_utilization, other_process_cpu_utilization)
SELECT (extract(epoch FROM t)::bigint / 60) * 1000 + ($1::bigint % 1000 + 1000) % 1000, $4::timestamp, $1, $2, t, t, 40, 0
FROM generate_series($3::timestamp, $4::timestamp - interval '1 minute', interval '1 minute') AS t",
                BoxId, BoxServer, DarlingMcpTestData.Naive(collected.AddHours(-1)), DarlingMcpTestData.Naive(collected));
        }, async (postgres, ct) =>
        {
            var read = await DarlingHeadroomReader.ReadAsync(postgres, BoxId, AsOf.AddDays(-1), AsOf, 30, ct);

            Assert.Equal(2, read.CpuHours.Count);
            Assert.Equal(AsOf.AddHours(-2), read.CpuHours[0].HourUtc);
            Assert.Equal(55, read.CpuHours[0].SampledMinutes);
            Assert.Equal(AsOf.AddHours(-1), read.CpuHours[1].HourUtc);
            Assert.Equal(5, read.CpuHours[1].SampledMinutes);
        });
    }

    /* Azure SQL Database rows every 15 seconds: 8 sampled minutes are 32 rows, and they count as 8 minutes, so the hour does not
       count. */
    [Fact]
    public async Task AzureFifteenSecondRowsCountOncePerMinute()
    {
        var hour = AsOf.AddHours(-5);
        await WithStoreAsync(async (c, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sample_time_utc, sqlserver_cpu_utilization, other_process_cpu_utilization)
SELECT (extract(epoch FROM t)::bigint / 15) * 1000 + ($1::bigint % 1000 + 1000) % 1000, t, $1, $2, t, t, 30, 0
FROM generate_series($3::timestamp, $3::timestamp + interval '8 minutes' - interval '15 seconds', interval '15 seconds') AS t",
                AzureId, AzureServer, DarlingMcpTestData.Naive(hour));
        }, async (postgres, ct) =>
        {
            var read = await DarlingHeadroomReader.ReadAsync(postgres, AzureId, AsOf.AddDays(-1), AsOf, 30, ct);

            var only = Assert.Single(read.CpuHours);
            Assert.Equal(hour, only.HourUtc);
            Assert.Equal(8, only.SampledMinutes);
        });
    }

    /* An Azure SQL Database scaled from 4 to 8 vCores mid-lookback, its cores used unchanged: the scale is a CPU count change, the
       pre-scale hours are shown in today's 8 vCores, and no level step is read from it. */
    [Fact]
    public async Task AzureVcoreScaleMidLookbackIsACountChangeNotAWorkloadStep()
    {
        var from = AsOf.AddDays(-14);
        var scale = AsOf.AddDays(-7);
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, AzureId, AzureServer, from, scale, 50);
            await MinutesAsync(c, ct, AzureId, AzureServer, scale, AsOf, 25);
            await CountsAsync(c, ct, AzureId, AzureServer, from, AsOf, 16);
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO collect.server_properties (collection_id, collection_time, server_id, server_name, edition, engine_edition, cpu_count, vcore_count) VALUES ($1, $2, $3, $4, 'SQL Azure', 5, 16, 4), ($5, $6, $3, $4, 'SQL Azure', 5, 16, 8)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(AsOf.AddDays(-20)), AzureId, AzureServer,
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(scale));
        }, async (postgres, ct) =>
        {
            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, AzureServer, lookback_days: 14, as_of: AsOfText, cancellationToken: ct));
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            var cpu = root.GetProperty("cpu");
            Assert.Equal(8, cpu.GetProperty("today_cpu_count").GetInt32());
            Assert.Equal("vcore_count", cpu.GetProperty("cpu_count_source").GetString());
            var change = Assert.Single(cpu.GetProperty("cpu_count_changes").EnumerateArray());
            Assert.Equal(4, change.GetProperty("from").GetInt32());
            Assert.Equal(8, change.GetProperty("to").GetInt32());
            Assert.Equal(JsonValueKind.Null, cpu.GetProperty("level_step").ValueKind);
            Assert.All(cpu.GetProperty("days").EnumerateArray(), d => Assert.Equal(25.0, d.GetProperty("peak").GetProperty("projected_p95").GetDouble(), 2));
        });
    }

    [Fact]
    public async Task StoreWithNoBaselineViewAnswersCpuWithoutTheMultiplier()
    {
        var from = AsOf.AddDays(-14);
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, BoxId, BoxServer, from, AsOf, 60);
            await CountsAsync(c, ct, BoxId, BoxServer, from, AsOf, 8);
            await PerfmonAsync(c, ct, BoxId, BoxServer, AsOf.AddHours(-3).AddMinutes(10), 6000, 60);
            await DropLoadSourceAsync(c, ct);
        }, async (postgres, ct) =>
        {
            var read = await DarlingHeadroomReader.ReadAsync(postgres, BoxId, from, AsOf, 30, ct);
            Assert.True(read.LoadSourceMissing);
            Assert.Empty(read.LoadHours);
            Assert.Equal(14 * 24, read.CpuHours.Count);

            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 14, queries_multiplier: 1.5, as_of: AsOfText, cancellationToken: ct));
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            var cpu = root.GetProperty("cpu");
            Assert.Equal("not_reached", cpu.GetProperty("state").GetString());
            Assert.Equal(1.0, cpu.GetProperty("queries_multiplier_applied").GetDouble());
            Assert.False(cpu.GetProperty("multiplier_check").GetProperty("passed").GetBoolean());
            Assert.Contains(cpu.GetProperty("assumptions").EnumerateArray(), a => a.GetProperty("key").GetString() == "load_source_missing");
        });
    }

    [Fact]
    public async Task MultiplierCheckCarriesTheNinetyFifthPercentileSlopeAndWhetherItsFitHolds()
    {
        // Hour h of the day runs 10 + 5h batch requests/sec, 54 minutes at 5 + h% and 6 at 10 + 3h%, so the hourly 95th
        // percentile is 10 + 3h (0.6 points per batch request/sec) and the hourly mean 5.5 + 1.2h (0.24).
        var from = AsOf.AddDays(-14);
        await WithStoreAsync(async (c, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
SELECT (extract(epoch FROM t)::bigint / 60) * 1000 + ($1::bigint % 1000 + 1000) % 1000, t, $1, $2, t,
       CASE WHEN extract(minute FROM t) < 54 THEN 5 + extract(hour FROM t)::int ELSE 10 + 3 * extract(hour FROM t)::int END, 0
FROM generate_series($3::timestamp, $4::timestamp - interval '1 minute', interval '1 minute') AS t",
                BoxId, BoxServer, DarlingMcpTestData.Naive(from), DarlingMcpTestData.Naive(AsOf));
            await CountsAsync(c, ct, BoxId, BoxServer, from, AsOf, 8);
            for (DateTime hour = from; hour < AsOf; hour = hour.AddHours(1))
            {
                await PerfmonAsync(c, ct, BoxId, BoxServer, hour.AddMinutes(10), (10 + 5 * hour.Hour) * 60L, 60);
            }
        }, async (postgres, ct) =>
        {
            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 14, as_of: AsOfText, cancellationToken: ct));
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            var check = root.GetProperty("cpu").GetProperty("multiplier_check");
            Assert.True(check.GetProperty("passed").GetBoolean(), check.ToString());
            Assert.Equal(0.24, check.GetProperty("slope").GetDouble(), 3);
            Assert.Equal(0.6, check.GetProperty("p95_slope").GetDouble(), 3);
            Assert.True(check.GetProperty("p95_fit_holds").GetBoolean());
            Assert.Equal(JsonValueKind.Null, check.GetProperty("p95_fit_failure").ValueKind);
        });
    }

    [Fact]
    public async Task MultiplierCheckNamesTheSlopeAsThePartOfAFallingNinetyFifthPercentilesFitCheckThatFailed()
    {
        // #10852: hour h of the day runs 10 + 5h batch requests/sec, 54 minutes at 5 + h% and 6 at 60 - h%, so the hourly mean (10.5 + 0.8h)
        // rises and holds, and the hourly 95th percentile (60 - h) falls on a line that predicts its busiest hours: only its slope fails.
        var from = AsOf.AddDays(-14);
        await WithStoreAsync(async (c, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
SELECT (extract(epoch FROM t)::bigint / 60) * 1000 + ($1::bigint % 1000 + 1000) % 1000, t, $1, $2, t,
       CASE WHEN extract(minute FROM t) < 54 THEN 5 + extract(hour FROM t)::int ELSE 60 - extract(hour FROM t)::int END, 0
FROM generate_series($3::timestamp, $4::timestamp - interval '1 minute', interval '1 minute') AS t",
                BoxId, BoxServer, DarlingMcpTestData.Naive(from), DarlingMcpTestData.Naive(AsOf));
            await CountsAsync(c, ct, BoxId, BoxServer, from, AsOf, 8);
            for (DateTime hour = from; hour < AsOf; hour = hour.AddHours(1))
            {
                await PerfmonAsync(c, ct, BoxId, BoxServer, hour.AddMinutes(10), (10 + 5 * hour.Hour) * 60L, 60);
            }
        }, async (postgres, ct) =>
        {
            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 14, as_of: AsOfText, cancellationToken: ct));
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            var check = root.GetProperty("cpu").GetProperty("multiplier_check");
            Assert.True(check.GetProperty("passed").GetBoolean(), check.ToString());
            // A weak fit moves by the larger of its slope and the mean's: the mean's 0.16.
            Assert.Equal(0.16, check.GetProperty("p95_slope").GetDouble(), 3);
            Assert.False(check.GetProperty("p95_fit_holds").GetBoolean(), check.ToString());
            Assert.Equal("slope", check.GetProperty("p95_fit_failure").GetString());
        });
    }

    [Fact]
    public async Task DtuModelAzureDatabaseUsesCpuPercentAsSampledAndSaysWhy()
    {
        const string dtuServer = "darling-headroom-dtu";
        int dtuId = ServerIdHelper.GetDeterministicHashCode(dtuServer);
        var from = AsOf.AddDays(-14);
        await WithStoreAsync(async (c, ct) =>
        {
            await DarlingMcpTestData.RegisterServerAsync(c, dtuId, dtuServer, ct);
            await MinutesAsync(c, ct, dtuId, dtuServer, from, AsOf, 50);
            await CountsAsync(c, ct, dtuId, dtuServer, from, AsOf, 16);
            /* A DTU-model objective names no vCores. */
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO collect.server_properties (collection_id, collection_time, server_id, server_name, edition, engine_edition, cpu_count, vcore_count) VALUES ($1, $2, $3, $4, 'SQL Azure', 5, 16, NULL)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(AsOf.AddDays(-1)), dtuId, dtuServer);
        }, async (postgres, ct) =>
        {
            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, dtuServer, lookback_days: 14, as_of: AsOfText, cancellationToken: ct));
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            var cpu = root.GetProperty("cpu");
            Assert.Equal(JsonValueKind.Null, cpu.GetProperty("today_cpu_count").ValueKind);
            Assert.Equal(JsonValueKind.Null, cpu.GetProperty("cpu_count_source").ValueKind);
            var assumptions = cpu.GetProperty("assumptions").EnumerateArray().ToList();
            var source = Assert.Single(assumptions, a => a.GetProperty("key").GetString() == "cpu_count_source");
            Assert.Equal("The service objective names no vCores (a DTU-model objective or an elastic pool), so no CPU count applies.", source.GetProperty("sentence").GetString());
            Assert.Contains(assumptions, a => a.GetProperty("key").GetString() == "cores_used" && a.GetProperty("sentence").GetString()!.Contains("CPU percent is used as it was sampled", StringComparison.Ordinal));
            Assert.All(cpu.GetProperty("days").EnumerateArray(), d => Assert.Equal(50.0, d.GetProperty("peak").GetProperty("projected_p95").GetDouble(), 2));
        });
    }

    /* Drops the hourly Batch Requests/sec source, a plain view or a continuous aggregate, as on a store whose baseline supply was never set up. */
    private static async Task DropLoadSourceAsync(NpgsqlConnection c, CancellationToken ct)
    {
        const string view = "collect." + TimescaleSupport.PerfmonIntervalBaselineView;
        try
        {
            await DarlingMcpTestData.ExecAsync(c, ct, "DROP VIEW IF EXISTS " + view + " CASCADE");
        }
        catch (PostgresException)
        {
            await DarlingMcpTestData.ExecAsync(c, ct, "DROP MATERIALIZED VIEW IF EXISTS " + view + " CASCADE");
        }

        await using var probe = new NpgsqlCommand("SELECT to_regclass('" + view + "') IS NULL", c);
        Assert.True(await probe.ExecuteScalarAsync(ct) is true, view + " is still present");
    }

    [Fact]
    public async Task PostgreSqlTargetAnswersNotCollected()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await DarlingMcpTestData.RegisterServerAsync(c, PostgresId, PostgresServer, ct);
            await DarlingMcpTestData.ExecAsync(c, ct, "UPDATE servers SET engine_kind = 'postgres' WHERE server_id = $1", PostgresId);
        }, async (postgres, ct) =>
        {
            var json = await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, PostgresServer, as_of: AsOfText, cancellationToken: ct);
            Assert.Equal("not_collected", DarlingMcpTestData.StatusOf(json));
        });
    }

    /* A box server whose cpu_scheduler_stats collector is off (no row in the window) and whose properties captures go from 4 to 8
       CPUs mid-lookback, its cores used unchanged: the count falls back to the captures' cpu_count, so the change is a CPU count
       change, the hours before it are shown in today's 8 CPUs, and no level step is read from it. */
    [Fact]
    public async Task BoxServerWithNoSchedulerRowIsCountedFromItsPropertiesCaptures()
    {
        var from = AsOf.AddDays(-14);
        var change = AsOf.AddDays(-7);
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, BoxId, BoxServer, from, change, 50);
            await MinutesAsync(c, ct, BoxId, BoxServer, change, AsOf, 25);
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO collect.server_properties (collection_id, collection_time, server_id, server_name, edition, engine_edition, cpu_count, vcore_count) VALUES ($1, $2, $3, $4, 'Enterprise Edition', 3, 4, NULL), ($5, $6, $3, $4, 'Enterprise Edition', 3, 8, NULL)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(AsOf.AddDays(-20)), BoxId, BoxServer,
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(change));
        }, async (postgres, ct) =>
        {
            var read = await DarlingHeadroomReader.ReadAsync(postgres, BoxId, from, AsOf, 30, ct);
            Assert.Equal("server_properties", read.CpuCountSource);
            Assert.Equal(new[] { 4, 8 }, read.CpuCounts.Select(s => s.CpuCount).ToArray());

            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 14, as_of: AsOfText, cancellationToken: ct));
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            var cpu = root.GetProperty("cpu");
            Assert.Equal(8, cpu.GetProperty("today_cpu_count").GetInt32());
            Assert.Equal("server_properties", cpu.GetProperty("cpu_count_source").GetString());
            var countChange = Assert.Single(cpu.GetProperty("cpu_count_changes").EnumerateArray());
            Assert.Equal(4, countChange.GetProperty("from").GetInt32());
            Assert.Equal(8, countChange.GetProperty("to").GetInt32());
            Assert.Equal(JsonValueKind.Null, cpu.GetProperty("level_step").ValueKind);
            Assert.All(cpu.GetProperty("days").EnumerateArray(), d => Assert.Equal(25.0, d.GetProperty("peak").GetProperty("projected_p95").GetDouble(), 2));
        });
    }

    /* #10588: the properties captures' UTC offset and time zone id are read with the count series, the newest capture before the
       window and every one inside it, and an answer with an offset captured is keyed on the local clock (local_hours, no utc_hours). */
    [Fact]
    public async Task PropertiesCapturesCarryTheServerClockIntoTheProjection()
    {
        var from = AsOf.AddDays(-14);
        var change = AsOf.AddDays(-7);
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, BoxId, BoxServer, from, AsOf, 25);
            await CountsAsync(c, ct, BoxId, BoxServer, from, AsOf, 4);
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO collect.server_properties (collection_id, collection_time, server_id, server_name, edition, engine_edition, cpu_count, vcore_count, utc_offset_minutes, time_zone_id) VALUES ($1, $2, $3, $4, 'Enterprise Edition', 3, 4, NULL, -240, 'Eastern Standard Time'), ($5, $6, $3, $4, 'Enterprise Edition', 3, 4, NULL, -300, 'Eastern Standard Time'), ($7, $8, $3, $4, 'Enterprise Edition', 3, 4, NULL, NULL, NULL)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(AsOf.AddDays(-20)), BoxId, BoxServer,
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(change),
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(AsOf.AddDays(-1)));
        }, async (postgres, ct) =>
        {
            var read = await DarlingHeadroomReader.ReadAsync(postgres, BoxId, from, AsOf, 30, ct);
            var clock = read.ClockCaptures!;
            Assert.Equal(new DateTime?[] { AsOf.AddDays(-20), change, AsOf.AddDays(-1) }, clock.Select(c => (DateTime?)c.CapturedAtUtc).ToArray());
            Assert.Equal(new int?[] { -240, -300, null }, clock.Select(c => c.UtcOffsetMinutes).ToArray());
            Assert.Equal(new[] { "Eastern Standard Time", "Eastern Standard Time", null }, clock.Select(c => c.TimeZoneId).ToArray());
            Assert.All(clock, c => Assert.Equal(DateTimeKind.Utc, c.CapturedAtUtc.Kind));

            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 14, as_of: AsOfText, cancellationToken: ct));
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            var keys = root.GetProperty("cpu").GetProperty("assumptions").EnumerateArray().Select(a => a.GetProperty("key").GetString()).ToList();
            Assert.Contains("local_hours", keys);
            Assert.DoesNotContain("utc_hours", keys);
        });
    }

    /* #10629: the newest capture before the window has no offset. It stays the series' seed for the count, and the clock is also
       seeded by the newest capture before the window that has one, so the hours before the window's first offset keep -240. An
       older capture with an offset, -180, is not the newest and is left out. */
    [Fact]
    public async Task SeedCaptureWithNoOffsetLeavesTheClockToTheNewestCaptureWithOne()
    {
        var from = AsOf.AddDays(-14);
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, BoxId, BoxServer, from, AsOf, 25);
            await CountsAsync(c, ct, BoxId, BoxServer, from, AsOf, 4);
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO collect.server_properties (collection_id, collection_time, server_id, server_name, edition, engine_edition, cpu_count, vcore_count, utc_offset_minutes, time_zone_id) VALUES ($1, $2, $3, $4, 'Enterprise Edition', 3, 4, NULL, -240, NULL), ($5, $6, $3, $4, 'Enterprise Edition', 3, 4, NULL, NULL, NULL), ($7, $8, $3, $4, 'Enterprise Edition', 3, 4, NULL, -300, NULL), ($9, $10, $3, $4, 'Enterprise Edition', 3, 4, NULL, -180, NULL)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(AsOf.AddDays(-30)), BoxId, BoxServer,
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(AsOf.AddDays(-20)),
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(AsOf.AddDays(-7)),
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(AsOf.AddDays(-40)));
        }, async (postgres, ct) =>
        {
            var read = await DarlingHeadroomReader.ReadAsync(postgres, BoxId, from, AsOf, 30, ct);
            var clock = read.ClockCaptures!;
            Assert.Equal(new DateTime?[] { AsOf.AddDays(-30), AsOf.AddDays(-20), AsOf.AddDays(-7) }, clock.Select(c => (DateTime?)c.CapturedAtUtc).ToArray());
            Assert.Equal(new int?[] { -240, null, -300 }, clock.Select(c => c.UtcOffsetMinutes).ToArray());
            Assert.All(clock, c => Assert.Equal(DateTimeKind.Utc, c.CapturedAtUtc.Kind));
        });
    }

    /* #10629: a server on -300 with that offset captured, at 60% so the answer is not quiet and lists its days. Its days are cut at
       its local midnight, 05:00 UTC, so a 3-day lookahead from as_of at 00:00 UTC (local 19:00 the day before) spans four local days
       of 5, 24, 24 and 19 hours. 04:00 UTC (local 23:00) runs at 70% and 05:00 UTC (local midnight) at 75%, so each day's peak
       hour shows where the day was cut: the first day's is 04:00 UTC and every other day's is 05:00 UTC. */
    [Fact]
    public async Task DaysAreCutAtTheServersLocalMidnight()
    {
        var from = AsOf.AddDays(-14);
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, BoxId, BoxServer, from, AsOf, 60);
            await DarlingMcpTestData.ExecAsync(c, ct,
                "UPDATE collect.cpu_utilization_stats SET sqlserver_cpu_utilization = CASE WHEN date_part('hour', sample_time) = 4 THEN 70 ELSE 75 END WHERE server_id = $1 AND date_part('hour', sample_time) IN (4, 5)",
                BoxId);
            await CountsAsync(c, ct, BoxId, BoxServer, from, AsOf, 8);
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO collect.server_properties (collection_id, collection_time, server_id, server_name, edition, engine_edition, cpu_count, vcore_count, utc_offset_minutes, time_zone_id) VALUES ($1, $2, $3, $4, 'Enterprise Edition', 3, 4, NULL, -300, NULL)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(AsOf.AddDays(-20)), BoxId, BoxServer);
        }, async (postgres, ct) =>
        {
            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 14, lookahead_days: 3, as_of: AsOfText, cancellationToken: ct));
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            var cpu = root.GetProperty("cpu");
            Assert.Equal(JsonValueKind.Null, cpu.GetProperty("quiet_sentence").ValueKind);
            var days = cpu.GetProperty("days").EnumerateArray().ToList();
            Assert.Equal(new[] { "2026-11-29", "2026-11-30", "2026-12-01", "2026-12-02" }, days.Select(d => d.GetProperty("day").GetString()).ToArray());
            var peaks = days.Select(d => DateTime.Parse(d.GetProperty("peak").GetProperty("hour_utc").GetString()!, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind)).ToArray();
            Assert.Equal(new[] { AsOf.AddHours(4), AsOf.AddHours(5), AsOf.AddDays(1).AddHours(5), AsOf.AddDays(2).AddHours(5) }, peaks);
            Assert.Contains("days[].day is the server's local date, cut at its local midnight", root.GetProperty("note").GetString(), StringComparison.Ordinal);
        });
    }

    /* #13898: a quiet answer lists no day, so its note gives the reason and does not describe a list. */
    [Fact]
    public async Task AQuietAnswer_SaysWhyItListsNoDay()
    {
        var from = AsOf.AddDays(-14);
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, BoxId, BoxServer, from, AsOf, 10);
            await CountsAsync(c, ct, BoxId, BoxServer, from, AsOf, 8);
        }, async (postgres, ct) =>
        {
            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 14, lookahead_days: 7, as_of: AsOfText, cancellationToken: ct));
            var cpu = root.GetProperty("cpu");
            Assert.Equal("quiet", cpu.GetProperty("state").GetString());
            Assert.Equal(0, cpu.GetProperty("days").GetArrayLength());
            var note = root.GetProperty("note").GetString()!;
            Assert.Contains("no day or hour is listed", note, StringComparison.Ordinal);
            Assert.DoesNotContain("days[] lists each", note, StringComparison.Ordinal);
        });
    }

    /* #10629: an offset-only server on +60 until 23:15 UTC on 11-29 and on -60 from then, with as_of at 23:45. The first projected
       hour, 23:00 UTC, is still on +60 and opens local 11-30, and the next, 00:00 UTC, is 23:00 on local 11-29, so the clock moves
       back over midnight. The days are listed in date order, 11-29 then 11-30, each peak at its UTC hour (flat CPU, so the earliest
       hour of each day). */
    [Fact]
    public async Task DaysAreListedInDateOrderWhenTheClockMovesBackOverMidnight()
    {
        var asOf = AsOf.AddMinutes(-15);
        var from = asOf.AddDays(-14);
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, BoxId, BoxServer, from, asOf, 60);
            await CountsAsync(c, ct, BoxId, BoxServer, from, asOf, 8);
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO collect.server_properties (collection_id, collection_time, server_id, server_name, edition, engine_edition, cpu_count, vcore_count, utc_offset_minutes, time_zone_id) VALUES ($1, $2, $3, $4, 'Enterprise Edition', 3, 4, NULL, 60, NULL), ($5, $6, $3, $4, 'Enterprise Edition', 3, 4, NULL, -60, NULL)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(AsOf.AddDays(-20)), BoxId, BoxServer,
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(AsOf.AddMinutes(-45)));
        }, async (postgres, ct) =>
        {
            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 14, lookahead_days: 1, as_of: asOf.ToString("o", CultureInfo.InvariantCulture), cancellationToken: ct));
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            var cpu = root.GetProperty("cpu");
            Assert.Equal(JsonValueKind.Null, cpu.GetProperty("quiet_sentence").ValueKind);
            var days = cpu.GetProperty("days").EnumerateArray().ToList();
            Assert.Equal(new[] { "2026-11-29", "2026-11-30" }, days.Select(d => d.GetProperty("day").GetString()).ToArray());
            var peaks = days.Select(d => DateTime.Parse(d.GetProperty("peak").GetProperty("hour_utc").GetString()!, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind)).ToArray();
            Assert.Equal(new[] { AsOf, AsOf.AddHours(-1) }, peaks);
        });
    }

    /* A box server on 8 CPUs before the window, with no cpu_scheduler_stats row in its first hour and 16 CPUs from the second: the
       newest collection before the window carries the 8 in, so the first hour is counted on 8 and the scale is a change. */
    [Fact]
    public async Task CountBeforeTheWindowCarriesIntoHoursBeforeItsFirstCollection()
    {
        var from = AsOf.AddDays(-14);
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, BoxId, BoxServer, from, AsOf, 50);
            await CountsAsync(c, ct, BoxId, BoxServer, from.AddHours(-3), from.AddHours(-2), 8);
            await CountsAsync(c, ct, BoxId, BoxServer, from.AddHours(1), AsOf, 16);
        }, async (postgres, ct) =>
        {
            var read = await DarlingHeadroomReader.ReadAsync(postgres, BoxId, from, AsOf, 30, ct);
            Assert.Equal("cpu_count", read.CpuCountSource);
            Assert.Equal(from.AddHours(-3), read.CpuCounts[0].SampleTimeUtc);
            Assert.Equal(8, read.CpuCounts[0].CpuCount);
            Assert.All(read.CpuCounts.Skip(1), s => Assert.Equal(16, s.CpuCount));

            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 14, as_of: AsOfText, cancellationToken: ct));
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            var cpu = root.GetProperty("cpu");
            Assert.Equal(16, cpu.GetProperty("today_cpu_count").GetInt32());
            var countChange = Assert.Single(cpu.GetProperty("cpu_count_changes").EnumerateArray());
            Assert.Equal(8, countChange.GetProperty("from").GetInt32());
            Assert.Equal(16, countChange.GetProperty("to").GetInt32());
        });
    }

    /* A box server whose cpu_scheduler_stats collector stopped before the window, its last row (4 CPUs) still stored, and whose
       properties captures inside the window go from 4 to 8 CPUs: the window holds no scheduler row of its own, so the old row is
       not carried, the captures are the count, and the resize is a count change to today's 8. */
    [Fact]
    public async Task SchedulerRowOnlyBeforeTheWindowLeavesTheCountToThePropertiesCaptures()
    {
        var from = AsOf.AddDays(-14);
        var change = AsOf.AddDays(-7);
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, BoxId, BoxServer, from, change, 50);
            await MinutesAsync(c, ct, BoxId, BoxServer, change, AsOf, 25);
            await CountsAsync(c, ct, BoxId, BoxServer, AsOf.AddDays(-20), AsOf.AddDays(-20).AddHours(1), 4);
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO collect.server_properties (collection_id, collection_time, server_id, server_name, edition, engine_edition, cpu_count, vcore_count) VALUES ($1, $2, $3, $4, 'Enterprise Edition', 3, 4, NULL), ($5, $6, $3, $4, 'Enterprise Edition', 3, 8, NULL)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(AsOf.AddDays(-13)), BoxId, BoxServer,
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(change));
        }, async (postgres, ct) =>
        {
            var read = await DarlingHeadroomReader.ReadAsync(postgres, BoxId, from, AsOf, 30, ct);
            Assert.Equal("server_properties", read.CpuCountSource);
            Assert.Equal(new[] { AsOf.AddDays(-13), change }, read.CpuCounts.Select(s => s.SampleTimeUtc).ToArray());
            Assert.Equal(new[] { 4, 8 }, read.CpuCounts.Select(s => s.CpuCount).ToArray());

            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 14, as_of: AsOfText, cancellationToken: ct));
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            var cpu = root.GetProperty("cpu");
            Assert.Equal(8, cpu.GetProperty("today_cpu_count").GetInt32());
            Assert.Equal("server_properties", cpu.GetProperty("cpu_count_source").GetString());
            var countChange = Assert.Single(cpu.GetProperty("cpu_count_changes").EnumerateArray());
            Assert.Equal(4, countChange.GetProperty("from").GetInt32());
            Assert.Equal(8, countChange.GetProperty("to").GetInt32());
        });
    }

    /* An Azure SQL Database on 8 vCores that switches to a DTU-model objective mid-lookback, its scheduler rows still collected:
       the newest capture names no vCores, so no count applies and the answer says why, as for a database that never had vCores. */
    [Fact]
    public async Task AzureSwitchFromVcoresToDtuMidLookbackAnswersNoCount()
    {
        var from = AsOf.AddDays(-14);
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, AzureId, AzureServer, from, AsOf, 50);
            await CountsAsync(c, ct, AzureId, AzureServer, from, AsOf, 16);
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO collect.server_properties (collection_id, collection_time, server_id, server_name, edition, engine_edition, cpu_count, vcore_count) VALUES ($1, $2, $3, $4, 'SQL Azure', 5, 16, 8), ($5, $6, $3, $4, 'SQL Azure', 5, 16, NULL)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(AsOf.AddDays(-20)), AzureId, AzureServer,
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(AsOf.AddDays(-7)));
        }, async (postgres, ct) =>
        {
            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, AzureServer, lookback_days: 14, as_of: AsOfText, cancellationToken: ct));
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            var cpu = root.GetProperty("cpu");
            Assert.Equal(JsonValueKind.Null, cpu.GetProperty("today_cpu_count").ValueKind);
            Assert.Equal(JsonValueKind.Null, cpu.GetProperty("cpu_count_source").ValueKind);
            var source = Assert.Single(cpu.GetProperty("assumptions").EnumerateArray(), a => a.GetProperty("key").GetString() == "cpu_count_source");
            Assert.Equal("The service objective names no vCores (a DTU-model objective or an elastic pool), so no CPU count applies.", source.GetProperty("sentence").GetString());
        });
    }

    /* An Azure SQL Database scaled from 8 to 16 vCores a day before as_of, after its last cpu_scheduler_stats row, its cores used
       unchanged: the capture is the count change, so today's count is 16. */
    [Fact]
    public async Task AzureVcoreScaleAfterTheLastSchedulerRowSetsTodaysCount()
    {
        var from = AsOf.AddDays(-14);
        var scale = AsOf.AddDays(-1);
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, AzureId, AzureServer, from, scale, 50);
            await MinutesAsync(c, ct, AzureId, AzureServer, scale, AsOf, 25);
            await CountsAsync(c, ct, AzureId, AzureServer, from, AsOf.AddDays(-2), 16);
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO collect.server_properties (collection_id, collection_time, server_id, server_name, edition, engine_edition, cpu_count, vcore_count) VALUES ($1, $2, $3, $4, 'SQL Azure', 5, 16, 8), ($5, $6, $3, $4, 'SQL Azure', 5, 32, 16)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(AsOf.AddDays(-20)), AzureId, AzureServer,
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(scale));
        }, async (postgres, ct) =>
        {
            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, AzureServer, lookback_days: 14, as_of: AsOfText, cancellationToken: ct));
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            var cpu = root.GetProperty("cpu");
            Assert.Equal(16, cpu.GetProperty("today_cpu_count").GetInt32());
            Assert.Equal("vcore_count", cpu.GetProperty("cpu_count_source").GetString());
            var change = Assert.Single(cpu.GetProperty("cpu_count_changes").EnumerateArray());
            Assert.Equal(8, change.GetProperty("from").GetInt32());
            Assert.Equal(16, change.GetProperty("to").GetInt32());
        });
    }

    /* Each out-of-range argument is refused by name before anything is read, and a server_name the registry does not hold is
       refused too. */
    [Fact]
    public async Task OutOfRangeArgumentsAndAnUnknownServerAreRefused()
    {
        await WithStoreAsync(static (_, _) => Task.CompletedTask, async (postgres, ct) =>
        {
            var cases = new (string Parameter, Func<Task<string>> Call)[]
            {
                ("lookback_days", () => DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 0, as_of: AsOfText, cancellationToken: ct)),
                ("lookback_days", () => DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 29, as_of: AsOfText, cancellationToken: ct)),
                ("lookahead_days", () => DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookahead_days: 0, as_of: AsOfText, cancellationToken: ct)),
                ("lookahead_days", () => DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookahead_days: 29, as_of: AsOfText, cancellationToken: ct)),
                ("queries_multiplier", () => DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, queries_multiplier: 0, as_of: AsOfText, cancellationToken: ct)),
                ("queries_multiplier", () => DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, queries_multiplier: 10.5, as_of: AsOfText, cancellationToken: ct)),
                ("queries_multiplier", () => DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, queries_multiplier: double.NaN, as_of: AsOfText, cancellationToken: ct)),
            };
            foreach (var (parameter, call) in cases)
            {
                var json = await call();
                Assert.Equal("invalid", DarlingMcpTestData.StatusOf(json));
                Assert.Contains(parameter, json, StringComparison.Ordinal);
            }

            var unknown = await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, "darling-headroom-no-such-server", as_of: AsOfText, cancellationToken: ct);
            Assert.Equal("invalid", DarlingMcpTestData.StatusOf(unknown));
            Assert.Contains("server_name", unknown, StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task InvalidLevelShiftIsRefused()
    {
        await WithStoreAsync(static (_, _) => Task.CompletedTask, async (postgres, ct) =>
        {
            var json = await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, level_shift: "sideways", as_of: AsOfText, cancellationToken: ct);
            Assert.Equal("invalid", DarlingMcpTestData.StatusOf(json));
        });
    }

    private static int s_sizeIdBase = 1000;

    /// <summary>#10525: one size row a day for one file at 06:00 on each of the <paramref name="days"/> days before as_of
    /// (as_of is midnight), used reaching <paramref name="usedLast"/> on the last of them and growing by
    /// <paramref name="slope"/> MB a day.</summary>
    private static Task FileDaysAsync(NpgsqlConnection c, CancellationToken ct, int serverId, string server, string database, int fileId,
        string type, string mount, decimal usedLast, decimal slope, decimal volumeFree, int days = 60) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.database_size_stats
    (collection_id, collection_time, server_id, server_name, database_name, file_id, file_name, file_type_desc,
     used_size_mb, total_size_mb, max_size_mb, volume_mount_point, volume_free_mb, auto_growth_mb)
SELECT $11::bigint * 1000 + 500 + d, $3::timestamp + d * interval '1 day', $1, $2, $4, $5, $4 || '_' || $5::text, $6,
       $7 + $8 * d, $7 + $8 * d, -1, $9, $10, 64
FROM generate_series(1 - $12::integer, 0) AS d",
            serverId, server, DarlingMcpTestData.Naive(AsOf.AddHours(-18)), database, fileId, type, usedLast, slope, mount, volumeFree,
            (long)Interlocked.Increment(ref s_sizeIdBase), days);

    /// <summary>#10643: size rows at 06:00 on days <paramref name="fromDay"/> to <paramref name="toDay"/> (0 is the day before
    /// as_of), a used size of <paramref name="used"/> (null for a failed used-space probe) on 1,000 MB allocated.</summary>
    private static Task SizeRowsAsync(NpgsqlConnection c, CancellationToken ct, string database, int fileId, string fileName, string type,
        decimal? used, int fromDay, int toDay) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.database_size_stats
    (collection_id, collection_time, server_id, server_name, database_name, file_id, file_name, file_type_desc,
     used_size_mb, total_size_mb, max_size_mb, volume_mount_point, volume_free_mb, auto_growth_mb)
SELECT $9::bigint * 1000 + 500 + d, $3::timestamp + d * interval '1 day', $1, $2, $4, $5, $6, $7, $8::numeric, 1000, -1, 'D:\', 100000, 64
FROM generate_series($10::integer, $11::integer) AS d",
            BoxId, BoxServer, DarlingMcpTestData.Naive(AsOf.AddHours(-18)), database, fileId, fileName, type, (object?)used ?? DBNull.Value,
            (long)Interlocked.Increment(ref s_sizeIdBase), fromDay, toDay);

    /// <summary>A 128-character name of one multibyte character and a number.</summary>
    private static string LongName(char c, int n) => new string(c, 125) + n.ToString("000", CultureInfo.InvariantCulture);

    [Fact]
    public async Task NoCountedCpuHour_AnswersUnavailable_AndStillReturnsTheStorageSection()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            /* #10630: CPU rows in only 20 minutes of each hour, so no hour counts, and one growing data file. */
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
SELECT (extract(epoch FROM t)::bigint / 60) * 1000 + ($1::bigint % 1000 + 1000) % 1000, t, $1, $2, t, 50, 0
FROM generate_series($3::timestamp, $4::timestamp - interval '1 minute', interval '1 minute') AS t
WHERE extract(minute FROM t) < 20",
                BoxId, BoxServer, DarlingMcpTestData.Naive(AsOf.AddDays(-2)), DarlingMcpTestData.Naive(AsOf));
            await FileDaysAsync(c, ct, BoxId, BoxServer, "SalesDb", 1, "ROWS", "D:\\", 1000m, 1m, 100m);
        }, async (postgres, ct) =>
        {
            var json = await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 2, as_of: AsOfText, cancellationToken: ct);
            var root = Parse(json);
            Assert.Equal("unavailable", root.GetProperty("status").GetString());
            Assert.Contains("none has 30 sampled minutes", root.GetProperty("message").GetString(), StringComparison.Ordinal);
            Assert.False(root.TryGetProperty("cpu", out _));
            var storage = root.GetProperty("storage");
            Assert.Equal(1, storage.GetProperty("files_total").GetInt32());
            Assert.Equal("SalesDb", storage.GetProperty("files")[0].GetProperty("database").GetString());
        });
    }

    [Fact]
    public async Task NoCountedCpuHour_AndAStorageReadThatFails_NeverSaysTheCpuAnswerIsComplete()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            /* #10630: CPU rows in only 20 minutes of each hour, so no hour counts, and the storage read's view is gone, so
               the storage read throws. The reply has no CPU answer to call complete. */
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
SELECT (extract(epoch FROM t)::bigint / 60) * 1000 + ($1::bigint % 1000 + 1000) % 1000, t, $1, $2, t, 50, 0
FROM generate_series($3::timestamp, $4::timestamp - interval '1 minute', interval '1 minute') AS t
WHERE extract(minute FROM t) < 20",
                BoxId, BoxServer, DarlingMcpTestData.Naive(AsOf.AddDays(-2)), DarlingMcpTestData.Naive(AsOf));
            await FileDaysAsync(c, ct, BoxId, BoxServer, "SalesDb", 1, "ROWS", "D:\\", 1000m, 1m, 100m);
            await DarlingMcpTestData.ExecAsync(c, ct, "ALTER VIEW v_database_size_stats RENAME TO v_database_size_stats_gone");
        }, async (postgres, ct) =>
        {
            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 2, as_of: AsOfText, cancellationToken: ct));
            Assert.Equal("unavailable", root.GetProperty("status").GetString());
            Assert.False(root.TryGetProperty("cpu", out _));
            Assert.Equal(JsonValueKind.Null, root.GetProperty("storage").ValueKind);
            var note = root.GetProperty("storage_note").GetString();
            Assert.StartsWith("The storage read failed (", note);
            Assert.DoesNotContain("CPU", note, StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task EveryLeftOutReasonWithFiveLongMultibyteNames_KeepsEveryPageAndTheSectionsInsideTheirBudgets()
    {
        var from = AsOf.AddDays(-14);
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, BoxId, BoxServer, from, AsOf, 60);
            await CountsAsync(c, ct, BoxId, BoxServer, from, AsOf, 8);
            /* #10643: five files for every left-out reason a boxed SQL Server can give (no_limit is an Azure SQL Database or
               managed instance reason), each database and file name 128 multibyte characters. */
            for (var n = 1; n <= 5; n++)
            {
                await SizeRowsAsync(c, ct, "tempdb", n, LongName('临', n), "ROWS", 100m, -1, 0);
                await SizeRowsAsync(c, ct, LongName('日', n), 2, LongName('志', n), "LOG", 50m, -1, 0);
                await SizeRowsAsync(c, ct, LongName('本', n), 3, LongName('流', n), "FILESTREAM", null, -1, 0);
                await SizeRowsAsync(c, ct, LongName('本', n), 4, LongName('全', n), "FULLTEXT", null, -1, 0);
                await SizeRowsAsync(c, ct, LongName('本', n), 5, LongName('空', n), "", null, -1, 0);
                await SizeRowsAsync(c, ct, LongName('語', n), 1, LongName('无', n), "ROWS", null, -1, 0);
                await SizeRowsAsync(c, ct, LongName('字', n), 1, LongName('旧', n), "ROWS", 500m, -20, -5);
                await SizeRowsAsync(c, ct, LongName('数', n), 1, LongName('据', n), "ROWS", 500m, -29, 0);
                await SizeRowsAsync(c, ct, LongName('数', n), 2, LongName('去', n), "ROWS", 500m, -29, -1);
            }
        }, async (postgres, ct) =>
        {
            int offset = 0;
            for (var page = 0; ; page++)
            {
                Assert.True(page < 50, "the pages never end");
                var json = await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 14, include_hours: true, as_of: AsOfText, offset: offset, cancellationToken: ct);
                Assert.True(System.Text.Encoding.UTF8.GetByteCount(json) <= 32 * 1024, $"page {page}:{System.Text.Encoding.UTF8.GetByteCount(json)} bytes");
                var root = Parse(json);
                if (page == 0)
                {
                    var storage = root.GetProperty("storage");
                    int sections = System.Text.Encoding.UTF8.GetByteCount(storage.GetRawText()) + System.Text.Encoding.UTF8.GetByteCount(root.GetProperty("limits").GetRawText());
                    Assert.True(sections <= DarlingMcpHeadroomTools.SectionsBytes, $"page {page}: storage and limits {sections} bytes");

                    /* Every reason keeps its count of 5, and the note says the names were cut. */
                    var leftOut = storage.GetProperty("left_out").EnumerateArray().ToList();
                    Assert.Equal(8, leftOut.Count);
                    Assert.All(leftOut, l => Assert.Equal(5, l.GetProperty("count").GetInt32()));
                    Assert.All(leftOut, l => Assert.True(l.GetProperty("first_files").GetArrayLength() < 5));
                    Assert.Contains("left_out names", storage.GetProperty("files_note").GetString(), StringComparison.Ordinal);
                    Assert.Equal(5, storage.GetProperty("files_total").GetInt32());
                }
                else
                {
                    /* The sections that do not page are on the page at offset 0 only. */
                    Assert.False(root.TryGetProperty("storage", out _), $"page {page}");
                    Assert.False(root.TryGetProperty("limits", out _), $"page {page}");
                }

                if (!root.GetProperty("truncated").GetBoolean())
                    break;
                offset = root.GetProperty("next_offset").GetInt32();
            }
        });
    }

    [Fact]
    public async Task AGrowingFileWithNoDate_IsListedBeforeTenFilesThatAreNotGrowing_AndTheSectionIsLowConfidence()
    {
        var from = AsOf.AddDays(-14);
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, BoxId, BoxServer, from, AsOf, 60);
            await CountsAsync(c, ct, BoxId, BoxServer, from, AsOf, 8);
            /* Ten static data files with 50 MB free each, one that sat at 700 MB for 46 days, then grew 100 MB a day for
               the last 14, with 1,000 MB free: its 14-day and 60-day lines disagree, so it gets no date. And one that grows
               a steady 1 MB a day with 100 MB free, dated and confident, not full inside the lookahead. */
            for (var db = 1; db <= 10; db++)
            {
                await FileDaysAsync(c, ct, BoxId, BoxServer, $"StaticDb{db:00}", 1, "ROWS", "D:\\", 500m, 0m, 50m);
            }
            await FileDaysAsync(c, ct, BoxId, BoxServer, "SteadyDb", 1, "ROWS", "E:\\", 1000m, 1m, 100m);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.database_size_stats
    (collection_id, collection_time, server_id, server_name, database_name, file_id, file_name, file_type_desc,
     used_size_mb, total_size_mb, max_size_mb, volume_mount_point, volume_free_mb, auto_growth_mb)
SELECT $4::bigint * 1000 + 500 + d, $3::timestamp + d * interval '1 day', $1, $2, 'GrowingDb', 1, 'GrowingDb_1', 'ROWS',
       v.used, v.used, -1, 'G:\', 1000, 64
FROM generate_series(-59, 0) AS d
CROSS JOIN LATERAL (SELECT (CASE WHEN d >= -13 THEN 2000 + 100 * d ELSE 700 END)::numeric AS used) AS v",
                BoxId, BoxServer, DarlingMcpTestData.Naive(AsOf.AddHours(-18)), (long)Interlocked.Increment(ref s_sizeIdBase));
        }, async (postgres, ct) =>
        {
            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 14, as_of: AsOfText, cancellationToken: ct));
            var storage = root.GetProperty("storage");
            Assert.Equal(12, storage.GetProperty("files_total").GetInt32());
            Assert.Equal(0, storage.GetProperty("files_reaching_limit").GetInt32());
            /* No file reaches its limit, so the growing and undated files come first by headroom and the static ones
               after them, though each static file has less room. */
            var files = storage.GetProperty("files").EnumerateArray().ToList();
            Assert.Equal(10, files.Count);
            Assert.Equal(new[] { "SteadyDb", "GrowingDb" }, files.Take(2).Select(f => f.GetProperty("database").GetString()).ToArray());
            Assert.Equal("not_full_within_lookahead", files[0].GetProperty("status").GetString());
            Assert.Equal("growth_uneven", files[1].GetProperty("status").GetString());
            Assert.All(files.Skip(2), f => Assert.Equal("not_growing", f.GetProperty("status").GetString()));
            /* The nearest file is confident, but no listed file reaches its limit and the growing one is low confidence,
               so the section is low confidence. */
            Assert.False(files[0].GetProperty("low_confidence").GetBoolean());
            Assert.Equal("reached_with_growth", storage.GetProperty("state").GetString());
            Assert.True(storage.GetProperty("low_confidence").GetBoolean());
        });
    }

    [Fact]
    public async Task StorageSectionProjectsEachDataFile_AndDatabaseNameNarrowsIt()
    {
        var from = AsOf.AddDays(-14);
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, BoxId, BoxServer, from, AsOf, 60);
            await CountsAsync(c, ct, BoxId, BoxServer, from, AsOf, 8);
            /* SalesDb's data file grows 10 MB a day with 200 MB free: full in about 20 days, inside the 28-day lookahead.
               OtherDb's grows 1 MB a day with 100 GB free. Each database has a log file. */
            await FileDaysAsync(c, ct, BoxId, BoxServer, "SalesDb", 1, "ROWS", "D:\\", 1000m, 10m, 200m);
            await FileDaysAsync(c, ct, BoxId, BoxServer, "SalesDb", 2, "LOG", "L:\\", 50m, 0m, 200m);
            await FileDaysAsync(c, ct, BoxId, BoxServer, "OtherDb", 1, "ROWS", "E:\\", 5000m, 1m, 102400m);
            await FileDaysAsync(c, ct, BoxId, BoxServer, "OtherDb", 2, "LOG", "L:\\", 50m, 0m, 200m);
        }, async (postgres, ct) =>
        {
            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 14, as_of: AsOfText, cancellationToken: ct));
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            Assert.Equal(JsonValueKind.Null, root.GetProperty("storage_note").ValueKind);
            var storage = root.GetProperty("storage");
            Assert.Equal("reached_at_today", storage.GetProperty("state").GetString());
            Assert.Equal(2, storage.GetProperty("files_total").GetInt32());
            Assert.Equal(1, storage.GetProperty("files_reaching_limit").GetInt32());
            var files = storage.GetProperty("files").EnumerateArray().ToList();
            Assert.Equal(new[] { "SalesDb", "OtherDb" }, files.Select(f => f.GetProperty("database").GetString()).ToArray());
            var sales = files[0];
            Assert.Equal("full_by", sales.GetProperty("status").GetString());
            Assert.Equal("reached_at_today", sales.GetProperty("state").GetString());
            Assert.Equal("volume_free", sales.GetProperty("limit").GetProperty("kind").GetString());
            Assert.Equal(200.0, sales.GetProperty("headroom_mb").GetDouble(), 1);
            Assert.InRange((DateTime.Parse(sales.GetProperty("reached_at_utc").GetString()!, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind) - AsOf).TotalDays, 18.0, 20.0);
            Assert.Equal(JsonValueKind.Number, sales.GetProperty("fitted_used_mb").ValueKind);
            /* reached_at_multiplier agrees with the state: SalesDb's 1x line reaches its 1200 MB limit by day 28 (1287.5
               MB there), so it is at or below 1. headroom_multiplier is the limit over today's used size, 1.2. */
            Assert.InRange(sales.GetProperty("reached_at_multiplier").GetDouble(), 0.0, 1.0);
            Assert.Equal(1.2, sales.GetProperty("headroom_multiplier").GetDouble(), 6);
            /* OtherDb's 1x line reaches 5028.75 MB at day 28, under its 107,400 MB limit: reached with growth at 21.36x,
               under the 1000x offered, and no date at today's data. */
            var other = files[1];
            Assert.Equal("not_full_within_lookahead", other.GetProperty("status").GetString());
            Assert.Equal("reached_with_growth", other.GetProperty("state").GetString());
            Assert.Equal(21.36, other.GetProperty("reached_at_multiplier").GetDouble(), 6);
            Assert.Equal(JsonValueKind.Null, other.GetProperty("reached_at_utc").ValueKind);
            var leftOut = Assert.Single(storage.GetProperty("left_out").EnumerateArray());
            Assert.Equal("log", leftOut.GetProperty("kind").GetString());
            Assert.Equal(2, leftOut.GetProperty("count").GetInt32());
            Assert.Contains(storage.GetProperty("assumptions").EnumerateArray(), a => a.GetProperty("key").GetString() == "one_file_per_volume");

            var narrowed = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, database_name: "OtherDb", lookback_days: 14, as_of: AsOfText, cancellationToken: ct));
            var narrowedStorage = narrowed.GetProperty("storage");
            Assert.Equal("OtherDb", Assert.Single(narrowedStorage.GetProperty("files").EnumerateArray()).GetProperty("database").GetString());
            Assert.Equal(1, Assert.Single(narrowedStorage.GetProperty("left_out").EnumerateArray()).GetProperty("count").GetInt32());
            /* CPU is server-wide: the database does not narrow it. */
            Assert.Equal(root.GetProperty("cpu").GetProperty("counted_hours").GetInt32(), narrowed.GetProperty("cpu").GetProperty("counted_hours").GetInt32());
        });
    }

    [Fact]
    public async Task StorageSectionIsNull_WithANote_WhenTheServerHasNoFileSizeRows()
    {
        var from = AsOf.AddDays(-14);
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, BoxId, BoxServer, from, AsOf, 60);
            await CountsAsync(c, ct, BoxId, BoxServer, from, AsOf, 8);
        }, async (postgres, ct) =>
        {
            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 14, as_of: AsOfText, cancellationToken: ct));
            Assert.Equal(JsonValueKind.Null, root.GetProperty("storage").ValueKind);
            Assert.StartsWith("No database file size rows in the 60 days before", root.GetProperty("storage_note").GetString());
            Assert.Equal("not_reached", root.GetProperty("cpu").GetProperty("state").GetString());
        });
    }

    [Fact]
    public async Task StorageReadThatFails_LeavesStorageNullWithANote_AndTheCpuAnswerWhole()
    {
        var from = AsOf.AddDays(-14);
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, BoxId, BoxServer, from, AsOf, 60);
            await CountsAsync(c, ct, BoxId, BoxServer, from, AsOf, 8);
            await FileDaysAsync(c, ct, BoxId, BoxServer, "SalesDb", 1, "ROWS", "D:\\", 1000m, 10m, 200m);
            /* The storage read's view is gone, so the read throws. */
            await DarlingMcpTestData.ExecAsync(c, ct, "ALTER VIEW v_database_size_stats RENAME TO v_database_size_stats_gone");
        }, async (postgres, ct) =>
        {
            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 14, as_of: AsOfText, cancellationToken: ct));
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            Assert.Equal(JsonValueKind.Null, root.GetProperty("storage").ValueKind);
            Assert.StartsWith("The storage read failed (", root.GetProperty("storage_note").GetString());
            Assert.Equal("not_reached", root.GetProperty("cpu").GetProperty("state").GetString());
        });
    }

    [Fact]
    public async Task ManyFiles_KeepTheReplyInsideTheBudget_WithTheLeftOutListCollapsed_AndTheCpuDaysStillPaging()
    {
        var from = AsOf.AddDays(-14);
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, BoxId, BoxServer, from, AsOf, 60);
            await CountsAsync(c, ct, BoxId, BoxServer, from, AsOf, 8);
            /* 100 data files on three volumes, each about 15 to 25 days from its volume's limit, and 200 log files. */
            for (var n = 1; n <= 200; n++)
            {
                var database = string.Create(CultureInfo.InvariantCulture, $"Db{n:000}");
                if (n <= 100)
                {
                    await FileDaysAsync(c, ct, BoxId, BoxServer, database, 1, "ROWS", (n % 3) switch { 0 => "D:\\", 1 => "E:\\", _ => "F:\\" }, 1000m + n, 10m, 150m + n);
                }
                await FileDaysAsync(c, ct, BoxId, BoxServer, database, 2, "LOG", "L:\\", 50m, 0m, 200m, days: 2);
            }
        }, async (postgres, ct) =>
        {
            var json = await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 14, include_hours: true, as_of: AsOfText, cancellationToken: ct);
            /* The MCP reply budget is 32 KB. */
            Assert.True(System.Text.Encoding.UTF8.GetByteCount(json) <= 32 * 1024, $"{System.Text.Encoding.UTF8.GetByteCount(json)} bytes");
            var root = Parse(json);
            Assert.True(root.GetProperty("truncated").GetBoolean());
            var next = root.GetProperty("next_offset").GetInt32();
            Assert.True(next > 0);
            var storage = root.GetProperty("storage");
            Assert.Equal(100, storage.GetProperty("files_total").GetInt32());
            Assert.Equal(100, storage.GetProperty("files_reaching_limit").GetInt32());
            Assert.Equal(DarlingMcpHeadroomTools.StorageFilesShownMost, storage.GetProperty("files").GetArrayLength());
            Assert.Equal(JsonValueKind.String, storage.GetProperty("files_note").ValueKind);
            var logs = Assert.Single(storage.GetProperty("left_out").EnumerateArray());
            Assert.Equal(200, logs.GetProperty("count").GetInt32());
            Assert.Equal(new[] { "Db001", "Db002", "Db003", "Db004", "Db005" },
                logs.GetProperty("first_files").EnumerateArray().Select(f => f.GetProperty("database").GetString()).ToArray());

            /* The next page leaves the storage section to the page at offset 0 and says so. */
            var second = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 14, include_hours: true, as_of: AsOfText, offset: next, cancellationToken: ct));
            Assert.False(second.TryGetProperty("storage", out _));
            Assert.Equal(JsonValueKind.String, second.GetProperty("sections_note").ValueKind);
            Assert.Equal(next, second.GetProperty("offset").GetInt32());
        });
    }

    /// <summary>#11642: the top-level sections that do not page. The page at offset 0 carries them and a page past it leaves them off.</summary>
    private static readonly string[] NonPagingSections =
    [
        "storage", "storage_note", "marks_note", "limits_status", "limits", "limits_note", "maintenance_status", "maintenance",
        "maintenance_note", "ceilings", "tenants_status", "tenants", "tenants_note", "resize", "plan_risk",
    ];

    /// <summary>#11642: the cpu fields a page past offset 0 carries: what places and reads its hours, then its days and hours.</summary>
    private static readonly string[] LaterPageCpuFields =
        ["band_measured", "days", "days_total", "guardrail", "hours", "hours_total", "low_confidence", "state", "today_cpu_count"];

    /* 14 days of minute CPU, a CPU count, 100 data files and 200 log files: the storage section is long, so the page at offset 0 spends
       much of the reply budget on its sections, and 28 days of hours page over several pages. */
    private static async Task SeedLongSectionsAsync(NpgsqlConnection c, CancellationToken ct)
    {
        var from = AsOf.AddDays(-14);
        await MinutesAsync(c, ct, BoxId, BoxServer, from, AsOf, 60);
        await CountsAsync(c, ct, BoxId, BoxServer, from, AsOf, 8);
        for (var n = 1; n <= 200; n++)
        {
            var database = string.Create(CultureInfo.InvariantCulture, $"Db{n:000}");
            if (n <= 100)
            {
                await FileDaysAsync(c, ct, BoxId, BoxServer, database, 1, "ROWS", (n % 3) switch { 0 => "D:\\", 1 => "E:\\", _ => "F:\\" }, 1000m + n, 10m, 150m + n);
            }

            await FileDaysAsync(c, ct, BoxId, BoxServer, database, 2, "LOG", "L:\\", 50m, 0m, 200m, days: 2);
        }
    }

    private static async Task<(string Json, JsonElement Root)> ProjectPageAsync(NpgsqlDataSource postgres, int offset, CancellationToken ct)
    {
        var json = await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 14, include_hours: true, as_of: AsOfText, offset: offset, cancellationToken: ct);
        var root = Parse(json);
        Assert.False(root.TryGetProperty("status", out _), root.ToString());
        return (json, root);
    }

    /* A page past offset 0 carries the paging fields, its days and hours and what places them, and says where the other sections are.
       Its hours join the first page's into every hour of the lookahead once each. */
    [Fact]
    public async Task APagePastOffsetZero_CarriesOnlyItsHoursAndWhatPlacesThem_AndItsHoursJoinTheFirstPagesIntoEveryHour()
    {
        await WithStoreAsync(SeedLongSectionsAsync, async (postgres, ct) =>
        {
            var (_, first) = await ProjectPageAsync(postgres, 0, ct);
            Assert.True(first.GetProperty("truncated").GetBoolean());
            var firstCpu = first.GetProperty("cpu");
            var days = new System.Collections.Generic.List<string>();
            var hours = new System.Collections.Generic.List<string>();
            days.AddRange(firstCpu.GetProperty("days").EnumerateArray().Select(d => d.GetProperty("day").GetString()!));
            hours.AddRange(firstCpu.GetProperty("hours").EnumerateArray().Select(h => h.GetProperty("hour_utc").GetString()!));
            int offset = first.GetProperty("next_offset").GetInt32();
            int pages = 1;
            while (true)
            {
                var (json, root) = await ProjectPageAsync(postgres, offset, ct);
                Assert.True(System.Text.Encoding.UTF8.GetByteCount(json) <= McpResponseBudget.DefaultBytes, $"page at offset {offset} is {System.Text.Encoding.UTF8.GetByteCount(json)} bytes");
                Assert.Equal(offset, root.GetProperty("offset").GetInt32());
                foreach (var section in NonPagingSections)
                    Assert.False(root.TryGetProperty(section, out _), $"{section} is on the page at offset {offset}");
                Assert.Equal(JsonValueKind.String, root.GetProperty("sections_note").ValueKind);
                foreach (var placing in new[] { "server", "database", "as_of", "lookback_days", "lookahead_days" })
                    Assert.Equal(first.GetProperty(placing).GetRawText(), root.GetProperty(placing).GetRawText());

                var cpu = root.GetProperty("cpu");
                Assert.Equal(LaterPageCpuFields, cpu.EnumerateObject().Select(p => p.Name).Order(StringComparer.Ordinal).ToArray());
                foreach (var field in new[] { "state", "low_confidence", "band_measured", "today_cpu_count" })
                    Assert.Equal(firstCpu.GetProperty(field).GetRawText(), cpu.GetProperty(field).GetRawText());
                var guardrail = cpu.GetProperty("guardrail");
                Assert.Equal(new[] { "band_shown", "tripped" }, guardrail.EnumerateObject().Select(p => p.Name).Order(StringComparer.Ordinal).ToArray());
                foreach (var field in new[] { "tripped", "band_shown" })
                    Assert.Equal(firstCpu.GetProperty("guardrail").GetProperty(field).GetRawText(), guardrail.GetProperty(field).GetRawText());
                Assert.Equal(28, cpu.GetProperty("days_total").GetInt32());
                Assert.Equal(28 * 24, cpu.GetProperty("hours_total").GetInt32());
                days.AddRange(cpu.GetProperty("days").EnumerateArray().Select(d => d.GetProperty("day").GetString()!));
                hours.AddRange(cpu.GetProperty("hours").EnumerateArray().Select(h => h.GetProperty("hour_utc").GetString()!));
                pages++;
                if (!root.GetProperty("truncated").GetBoolean())
                {
                    Assert.Equal(JsonValueKind.Null, root.GetProperty("next_offset").ValueKind);
                    break;
                }

                Assert.True(root.GetProperty("next_offset").GetInt32() > offset);
                offset = root.GetProperty("next_offset").GetInt32();
                Assert.True(pages < 100, "paging does not end");
            }

            Assert.True(pages > 2, "28 days of hours fit two pages, so a page past the first is not exercised");
            Assert.Equal(28, days.Count);
            Assert.Equal(28, days.Distinct(StringComparer.Ordinal).Count());
            Assert.Equal(28 * 24, hours.Count);
            for (int i = 0; i < hours.Count; i++)
            {
                Assert.Equal(AsOf.AddHours(i), DateTime.Parse(hours[i], CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind).ToUniversalTime());
            }
        });
    }

    /* The page at offset 0 keeps every section and the whole cpu node, and has no sections_note. */
    [Fact]
    public async Task ThePageAtOffsetZero_StillCarriesEverySectionAndTheWholeCpuNode()
    {
        await WithStoreAsync(SeedLongSectionsAsync, async (postgres, ct) =>
        {
            var (_, root) = await ProjectPageAsync(postgres, 0, ct);
            Assert.False(root.TryGetProperty("sections_note", out _));
            foreach (var section in NonPagingSections)
                Assert.True(root.TryGetProperty(section, out _), section);
            Assert.Equal(100, root.GetProperty("storage").GetProperty("files_total").GetInt32());

            var cpu = root.GetProperty("cpu");
            foreach (var field in new[]
            {
                "state", "sentence", "quiet_sentence", "low_confidence", "guardrail", "band_measured", "today_use_percent", "today_cpu_count",
                "cpu_count_source", "limit", "headroom", "problem_key", "highlighted", "mark", "queries_multiplier_requested",
                "queries_multiplier_applied", "projected_weekly_peak_percent", "lookback_weeks_used", "counted_hours", "cpu_count_changes",
                "cpu_count_changes_left_out", "cpu_count_sentence", "level_step", "multiplier_check", "assumptions", "days_total", "hours_total",
                "days", "hours",
            })
                Assert.True(cpu.TryGetProperty(field, out _), field);
            foreach (var field in new[] { "tripped", "missed_of_last_5", "checks", "tolerance_cpu_points", "band_shown", "sentence" })
                Assert.True(cpu.GetProperty("guardrail").TryGetProperty(field, out _), field);
        });
    }

    /* The page past offset 0 gives the room the sections took to more days and hours: its entries beat the page at offset 0's by what
       those sections could hold, counted in the widest hour the page lists, with no entry count pinned. */
    [Fact]
    public async Task APagePastOffsetZero_HoldsMoreEntriesThanThePageWithEverySectionKept()
    {
        await WithStoreAsync(SeedLongSectionsAsync, async (postgres, ct) =>
        {
            var (_, first) = await ProjectPageAsync(postgres, 0, ct);
            Assert.True(first.GetProperty("truncated").GetBoolean());
            int firstEntries = first.GetProperty("next_offset").GetInt32();
            var (_, second) = await ProjectPageAsync(postgres, firstEntries, ct);
            Assert.True(second.GetProperty("truncated").GetBoolean());
            int secondEntries = second.GetProperty("next_offset").GetInt32() - firstEntries;

            int sectionBytes = NonPagingSections.Sum(s => System.Text.Encoding.UTF8.GetByteCount(first.GetProperty(s).GetRawText()));
            int widestHour = second.GetProperty("cpu").GetProperty("hours").EnumerateArray().Max(h => h.GetRawText().Length);
            Assert.True(sectionBytes > 4 * widestHour, $"the sections on the first page take {sectionBytes} bytes, too few to compare");
            Assert.True(secondEntries - firstEntries >= sectionBytes / (2 * widestHour),
                $"the first page lists {firstEntries} entries beside {sectionBytes} bytes of sections, the page past it {secondEntries}, widest hour {widestHour} bytes");
        });
    }
}
