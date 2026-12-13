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

/* #1776 own-store: each test mints its own scratch database, so nothing here shares rows with another test. */
/// <summary>
/// #11404 over a real store: the order <c>get_headroom_projection</c> starts its reads in. One box server has 14 days of minute CPU, an
/// hourly CPU count, two properties captures (the newer one with no UTC offset, so the clock seed read runs), one load hour, two queries
/// of hourly query CPU and one data file. Each test holds the CPU hours read at a seam until the read it checks has started (or a 20 s
/// bound passes, which turns a read that never starts into a failure instead of a hang), so the order is the test's own and nothing
/// waits on a clock.
/// </summary>
public sealed class HeadroomCallStartOrderLiveTests
{
    private const string ServerName = "darling-headroom-order";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private static readonly DateTime AsOf = new(2026, 11, 30, 12, 0, 0, DateTimeKind.Utc);
    private static readonly TimeSpan GiveUp = TimeSpan.FromSeconds(20);
    private static string AsOfText => AsOf.ToString("o", CultureInfo.InvariantCulture);

    private static JsonElement Parse(string json) => JsonDocument.Parse(json).RootElement;

    private static async Task WithStoreAsync(Func<NpgsqlConnection, CancellationToken, Task>? alter, Func<NpgsqlDataSource, CancellationToken, Task> body)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the headroom call order live tests (they mint their own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await EnsureLoadSourceAsync(connection, ct);
        await SeedAsync(connection, ct);
        if (alter is not null)
        {
            await alter(connection, ct);
        }

        var bodySucceeded = false;
        try
        {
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

    private static async Task SeedAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await DarlingMcpTestData.RegisterServerAsync(c, ServerId, ServerName, ct);

        /* The older capture names the UTC offset, and the newer one, before the window, names none: the window's clock is seeded from
           the older one by a read of its own. Both name edition 3 (a box server) and 8 CPUs. */
        await DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, engine_edition, cpu_count, utc_offset_minutes) VALUES ($1, $2, $3, $4, 3, 8, -300)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(AsOf.AddDays(-40)), ServerId, ServerName);
        await DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, engine_edition, cpu_count) VALUES ($1, $2, $3, $4, 3, 8)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(AsOf.AddDays(-20)), ServerId, ServerName);

        /* 14 days of minute CPU at 40% of 8 CPUs, one count row an hour. */
        var from = DarlingMcpTestData.Naive(AsOf.AddDays(-14));
        var to = DarlingMcpTestData.Naive(AsOf);
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
SELECT (extract(epoch FROM t)::bigint / 60) * 1000 + ($1::bigint % 1000 + 1000) % 1000, t, $1, $2, t, 40, 0
FROM generate_series($3::timestamp, $4::timestamp - interval '1 minute', interval '1 minute') AS t",
            ServerId, ServerName, from, to);
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.cpu_scheduler_stats
    (collection_id, collection_time, server_id, server_name, max_workers_count, scheduler_count, cpu_count,
     total_runnable_tasks_count, total_work_queue_count, total_current_workers_count, avg_runnable_tasks_count, runnable_percent)
SELECT extract(epoch FROM t)::bigint * 10, t, $1, $2, 960, 8, 8, 0, 0, 20, 0, 0
FROM generate_series($3::timestamp, $4::timestamp - interval '1 hour', interval '1 hour') AS t",
            ServerId, ServerName, from, to);

        /* One load collection: 6000 batches over 60 s is 100 per second. */
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.perfmon_stats
    (collection_id, collection_time, server_id, server_name, object_name, counter_name, instance_name, cntr_value, delta_cntr_value, sample_interval_seconds)
VALUES ($1, $2, $3, $4, 'SQLServer:SQL Statistics', 'Batch Requests/sec', '', 6000, 6000, 60)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(AsOf.AddHours(-3).AddMinutes(10)), ServerId, ServerName);

        /* A Wednesday 14:00 CPU peak and hourly query CPU for two hashes, so plan_risk ranks queries. */
        await DarlingMcpTestData.ExecAsync(c, ct,
            "UPDATE collect.cpu_utilization_stats SET sqlserver_cpu_utilization = 95 WHERE server_id = $1 AND extract(dow FROM collection_time) = 3 AND extract(hour FROM collection_time) = 14",
            ServerId);
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
SELECT extract(epoch FROM t)::bigint * 10 + p.n, t + interval '30 minutes', $1, $2, 'db', p.q, '0x0' || p.n::text, p.cpu * 274, p.cpu * 274, 10, 3600
FROM generate_series($3::timestamp, $4::timestamp - interval '1 hour', interval '1 hour') AS t
CROSS JOIN (VALUES (1, '0x01', 30000000::bigint), (2, '0x02', 70000000::bigint)) AS p(n, q, cpu)",
            ServerId, ServerName, from, to);

        /* One data file, a row a day for 20 days ending an hour before as_of. */
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.database_size_stats (collection_id, collection_time, server_id, server_name, database_name, file_id, file_name, file_type_desc, used_size_mb, total_size_mb, max_size_mb, volume_mount_point, volume_free_mb, auto_growth_mb)
SELECT 7000 + g, $1::timestamp - g * interval '1 day', $2, $3, 'SalesDb', 1, 'sales_data', 'ROWS', 8000 - 70 * g, 20000, -1, 'D:\', 50000, 64
FROM generate_series(0, 19) AS g",
            DarlingMcpTestData.Naive(AsOf.AddHours(-1)), ServerId, ServerName);
    }

    /// <summary>True when <paramref name="task"/> completed inside the give-up bound.</summary>
    private static async Task<bool> CompletesAsync(Task task, CancellationToken token)
    {
        await Task.WhenAny(task, Task.Delay(GiveUp, token));
        return task.IsCompleted;
    }

    /// <summary>A section held at its seam until the token it reads on is cancelled. <see cref="Entered"/> completes when the section
    /// reaches the seam, <see cref="Ended"/> once the wait has ended, true when it ended on a cancelled token.</summary>
    private sealed class Hold
    {
        public TaskCompletionSource Entered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource<bool> Ended { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public async Task WaitAsync(CancellationToken token)
        {
            Entered.TrySetResult();
            try
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, token);
            }
            finally
            {
                Ended.TrySetResult(token.IsCancellationRequested);
            }
        }
    }

    private static TaskCompletionSource Signal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static bool IsCpuHours(string sql) => string.Equals(sql, DarlingHeadroomReader.CpuHoursSql, StringComparison.Ordinal);

    [Fact]
    public async Task TheCountsPropertiesSeriesAndLoadReads_StartWhileTheCpuHoursReadIsHeld_AndAnswerTheSameRows()
    {
        /* #11404: the CPU hours read waits until the counts, properties, series and load reads have each reached their seam. Started with
           the hours read, all four are there while it is held. Started after it, none is, and the hold gives up at the bound. The read
           answers the rows an unheld read answers: the counts, the edition, the clock (seeded from the older capture) and the load. */
        await WithStoreAsync(null, async (postgres, ct) =>
        {
            var start = AsOf.AddDays(-14);
            var unheld = await DarlingHeadroomReader.ReadAsync(postgres, ServerId, start, AsOf, 30, ct);

            TaskCompletionSource counts = Signal(), properties = Signal(), series = Signal(), load = Signal();
            var gaveUp = false;
            DarlingHeadroomReader.TestOnlyBeforeRead.Value = async (sql, t) =>
            {
                if (IsCpuHours(sql))
                {
                    gaveUp = !await CompletesAsync(Task.WhenAll(counts.Task, properties.Task, series.Task, load.Task), t);
                }
                else if (string.Equals(sql, DarlingHeadroomReader.CpuCountsSql, StringComparison.Ordinal))
                {
                    counts.TrySetResult();
                }
                else if (string.Equals(sql, DarlingHeadroomReader.PropertiesSql, StringComparison.Ordinal))
                {
                    properties.TrySetResult();
                }
                else if (string.Equals(sql, DarlingHeadroomReader.PropertiesSeriesSql, StringComparison.Ordinal))
                {
                    series.TrySetResult();
                }
            };
            DarlingHeadroomReader.TestOnlyBeforeLoadHoursRead.Value = _ =>
            {
                load.TrySetResult();
                return Task.CompletedTask;
            };
            HeadroomCpuRead held;
            try
            {
                held = await DarlingHeadroomReader.ReadAsync(postgres, ServerId, start, AsOf, 30, ct);
            }
            finally
            {
                DarlingHeadroomReader.TestOnlyBeforeRead.Value = null;
                DarlingHeadroomReader.TestOnlyBeforeLoadHoursRead.Value = null;
            }

            Assert.False(gaveUp, "the counts, properties, series and load reads did not all start while the CPU hours read was held");
            Assert.Equal(14 * 24, held.CpuHours.Count);
            Assert.All(held.CpuCounts, s => Assert.Equal(8, s.CpuCount));
            Assert.NotEmpty(held.CpuCounts);
            Assert.Equal("cpu_count", held.CpuCountSource);
            Assert.Equal(3, held.EngineEdition);
            var clock = Assert.IsAssignableFrom<System.Collections.Generic.IReadOnlyList<PerformanceMonitor.Analysis.PerfCast.ServerClockCapture>>(held.ClockCaptures);
            Assert.Equal(2, clock.Count);
            Assert.Equal(-300, clock[0].UtcOffsetMinutes);
            Assert.Null(clock[1].UtcOffsetMinutes);
            Assert.Equal(100.0, Assert.Single(held.LoadHours).BatchRequestsPerSecond, 6);
            Assert.False(held.LoadSourceMissing);

            Assert.Equal(unheld.CpuHours, held.CpuHours);
            Assert.Equal(unheld.CpuCounts, held.CpuCounts);
            Assert.Equal(unheld.LoadHours, held.LoadHours);
            Assert.Equal(unheld.CpuCountSource, held.CpuCountSource);
            Assert.Equal(unheld.EngineEdition, held.EngineEdition);
            Assert.Equal(unheld.LoadCollectionsWithoutInterval, held.LoadCollectionsWithoutInterval);
            Assert.Equal(unheld.ClockCaptures, held.ClockCaptures);
        });
    }

    [Fact]
    public async Task ThePlanRiskRanking_StartsFromTheHourListWhileTheCpuHoursReadIsHeld_AndAnswersTheSameSection()
    {
        /* #11404: the CPU hours read waits until plan_risk's plans read seam has run, which is after its ranking has answered. The
           ranking takes the hours a statement of its own lists, so it runs while the CPU hours read is held. Started from the CPU
           hours, it cannot, and the hold gives up at the bound. The section is what an unheld call answers. */
        await WithStoreAsync(null, async (postgres, ct) =>
        {
            var unheld = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, ServerName, lookback_days: 14, as_of: AsOfText, cancellationToken: ct));
            Assert.False(unheld.TryGetProperty("status", out _), unheld.ToString());

            var rankAnswered = Signal();
            var gaveUp = false;
            DarlingHeadroomReader.TestOnlyBeforeRead.Value = async (sql, t) =>
            {
                if (IsCpuHours(sql))
                {
                    gaveUp = !await CompletesAsync(rankAnswered.Task, t);
                }
            };
            DarlingMcpHeadroomPlanRisk.TestOnlyBeforePlansRead.Value = _ =>
            {
                rankAnswered.TrySetResult();
                return Task.CompletedTask;
            };
            string json;
            try
            {
                json = await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, ServerName, lookback_days: 14, as_of: AsOfText, cancellationToken: ct);
            }
            finally
            {
                DarlingHeadroomReader.TestOnlyBeforeRead.Value = null;
                DarlingMcpHeadroomPlanRisk.TestOnlyBeforePlansRead.Value = null;
            }

            Assert.False(gaveUp, "plan_risk's ranking did not start while the CPU hours read was held");
            var root = Parse(json);
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            var planRisk = root.GetProperty("plan_risk");
            Assert.Equal(2, planRisk.GetProperty("queries_checked").GetInt32());
            Assert.Equal(2, planRisk.GetProperty("plans_missing").GetInt32());
            Assert.Equal(unheld.GetProperty("plan_risk").GetRawText(), planRisk.GetRawText());
            Assert.Equal(unheld.GetProperty("cpu").GetRawText(), root.GetProperty("cpu").GetRawText());
        });
    }

    [Fact]
    public async Task AWindowWithCpuRowsButNoCountedHour_AnswersNoPlanRisk_AndLeavesNoPlanRiskRunning()
    {
        /* #11404: only 20 minutes of each hour hold a CPU sample, so the hour list is not empty and no hour counts. plan_risk's ranking
           starts from the hour list (the CPU hours read waits until its plans read seam has run), the call finds no counted hour and
           answers storage only. Its reply has no plan_risk section, and the plan_risk read was ended on the cancel before the call
           answered: nothing of it runs on. */
        await WithStoreAsync((c, ct) => DarlingMcpTestData.ExecAsync(c, ct,
            "DELETE FROM collect.cpu_utilization_stats WHERE server_id = $1 AND extract(minute FROM collection_time) >= 20", ServerId), async (postgres, ct) =>
        {
            var planRisk = new Hold();
            var gaveUp = false;
            DarlingHeadroomReader.TestOnlyBeforeRead.Value = async (sql, t) =>
            {
                if (IsCpuHours(sql))
                {
                    gaveUp = !await CompletesAsync(planRisk.Entered.Task, t);
                }
            };
            DarlingMcpHeadroomPlanRisk.TestOnlyBeforePlansRead.Value = planRisk.WaitAsync;
            string json;
            try
            {
                json = await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, ServerName, lookback_days: 14, as_of: AsOfText, cancellationToken: ct);
            }
            finally
            {
                DarlingHeadroomReader.TestOnlyBeforeRead.Value = null;
                DarlingMcpHeadroomPlanRisk.TestOnlyBeforePlansRead.Value = null;
            }

            Assert.False(gaveUp, "plan_risk's ranking did not start while the CPU hours read was held");
            var root = Parse(json);
            Assert.Equal("unavailable", root.GetProperty("status").GetString());
            Assert.Contains("none has 30 sampled minutes", root.GetProperty("message").GetString(), StringComparison.Ordinal);
            Assert.False(root.TryGetProperty("cpu", out _));
            Assert.False(root.TryGetProperty("plan_risk", out _), root.ToString());
            Assert.Equal(1, root.GetProperty("storage").GetProperty("files_total").GetInt32());
            Assert.True(planRisk.Ended.Task.IsCompleted);
            Assert.True(await planRisk.Ended.Task);
        });
    }

    [Fact]
    public async Task TheStorageRead_StartsWhileTheCpuHoursReadIsHeld_WhenNoTenantsAreAsked_AndAnswersTheSameSection()
    {
        /* #11404: the CPU hours read waits until the storage read's seam has run. With no tenants_to_add the storage read starts with
           the call, so it does. Started at the fan-out, it cannot, and the hold gives up at the bound. The section is what an unheld
           call answers: the file series projected on the engine edition the CPU read found. */
        await WithStoreAsync(null, async (postgres, ct) =>
        {
            var unheld = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, ServerName, lookback_days: 14, as_of: AsOfText, cancellationToken: ct));
            Assert.False(unheld.TryGetProperty("status", out _), unheld.ToString());

            var storageStarted = Signal();
            var gaveUp = false;
            DarlingHeadroomReader.TestOnlyBeforeRead.Value = async (sql, t) =>
            {
                if (IsCpuHours(sql))
                {
                    gaveUp = !await CompletesAsync(storageStarted.Task, t);
                }
            };
            DarlingMcpHeadroomTools.TestOnlyBeforeStorageRead.Value = _ =>
            {
                storageStarted.TrySetResult();
                return Task.CompletedTask;
            };
            string json;
            try
            {
                json = await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, ServerName, lookback_days: 14, as_of: AsOfText, cancellationToken: ct);
            }
            finally
            {
                DarlingHeadroomReader.TestOnlyBeforeRead.Value = null;
                DarlingMcpHeadroomTools.TestOnlyBeforeStorageRead.Value = null;
            }

            Assert.False(gaveUp, "the storage read did not start while the CPU hours read was held");
            var root = Parse(json);
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            var storage = root.GetProperty("storage");
            Assert.Equal(1, storage.GetProperty("files_total").GetInt32());
            Assert.Equal("SalesDb", storage.GetProperty("files")[0].GetProperty("database").GetString());
            Assert.Equal(unheld.GetProperty("storage").GetRawText(), storage.GetRawText());
            Assert.Equal(unheld.GetProperty("cpu").GetRawText(), root.GetProperty("cpu").GetRawText());
        });
    }

    [Fact]
    public async Task TheHourListStatement_ListsTheHoursTheCpuHoursStatementCounts_WhateverTheirSampledMinutes()
    {
        /* #11404: the plan_risk ranking runs over the hour list, so the list is the CPU hours' hours: an hour of only NULL CPU and an
           hour with no row are in neither, and an hour with 10 sampled minutes is in both. The window starts mid-hour, so its first and
           last hours are partial. */
        var nullHour = AsOf.AddDays(-3).Date.AddHours(5);
        var absentHour = AsOf.AddDays(-5).Date.AddHours(7);
        var shortHour = AsOf.AddDays(-2).Date.AddHours(9);
        await WithStoreAsync(async (c, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(c, ct,
                "UPDATE collect.cpu_utilization_stats SET sqlserver_cpu_utilization = NULL WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3",
                ServerId, DarlingMcpTestData.Naive(nullHour), DarlingMcpTestData.Naive(nullHour.AddHours(1)));
            await DarlingMcpTestData.ExecAsync(c, ct,
                "DELETE FROM collect.cpu_utilization_stats WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3",
                ServerId, DarlingMcpTestData.Naive(absentHour), DarlingMcpTestData.Naive(absentHour.AddHours(1)));
            await DarlingMcpTestData.ExecAsync(c, ct,
                "DELETE FROM collect.cpu_utilization_stats WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3 AND extract(minute FROM collection_time) >= 10",
                ServerId, DarlingMcpTestData.Naive(shortHour), DarlingMcpTestData.Naive(shortHour.AddHours(1)));
        }, async (postgres, ct) =>
        {
            var start = AsOf.AddDays(-14).AddMinutes(25);
            var end = AsOf.AddMinutes(-25);
            var read = await DarlingHeadroomReader.ReadAsync(postgres, ServerId, start, end, 30, ct);
            var listed = await DarlingHeadroomReader.ReadCpuSampleHoursAsync(postgres, ServerId, start, end, 30, ct);

            Assert.Equal(read.CpuHours.Select(h => h.HourUtc).ToList(), listed);
            Assert.DoesNotContain(nullHour, listed);
            Assert.DoesNotContain(absentHour, listed);
            Assert.Contains(shortHour, listed);
            Assert.Equal(10, read.CpuHours.Single(h => h.HourUtc == shortHour).SampledMinutes);
            Assert.Equal(start.Date.AddHours(start.Hour), listed[0]);
            Assert.Equal(end.Date.AddHours(end.Hour), listed[^1]);
        });
    }
}
