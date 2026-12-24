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
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each test mints its own scratch database, so nothing here shares rows with another test. */
/// <summary>#10527 over a real store: <c>get_headroom_projection</c>'s maintenance section. One server five hours behind UTC has 14 days of
/// minute CPU and a job tagged as index maintenance that runs daily at 01:00 local from 19 days before as_of to 1 day after it, 6000 s plus
/// 4 s per MB of that day's data size (1000 MB plus 10 MB a day), so today's 10000 s run stays inside 01:00 to 06:00 until 3x data. The
/// as-of instant is fixed, so nothing reads the clock.</summary>
public sealed class HeadroomProjectionMaintenanceLiveTests
{
    private const string ServerName = "darling-headroom-maint";
    private const string IndexJob = "Nightly index work";
    private const int OffsetMinutes = -300;
    private const long IdBase = 105272000;
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private static readonly DateTime AsOf = new(2026, 11, 30, 12, 0, 0, DateTimeKind.Utc);
    private static string AsOfText => AsOf.ToString("o", CultureInfo.InvariantCulture);
    private static long _nextId;

    private static JsonElement Parse(string json) => JsonDocument.Parse(json).RootElement;

    private static DateTime LocalDay(int day) => DateTime.SpecifyKind(AsOf.Date.AddDays(day), DateTimeKind.Unspecified);

    private static async Task WithStoreAsync(bool tagged, Func<NpgsqlConnection, CancellationToken, Task>? alter, Func<NpgsqlDataSource, CancellationToken, Task> body)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the headroom maintenance live tests (they mint their own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await SeedAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        if (tagged)
        {
            await PerfCastMaintenanceJobStore.SetAsync(postgres, ServerId, IndexJob, MaintenanceJobKind.IndexMaintenance, new TimeOnly(6, 0), "test", 30, ct);
        }
        if (alter is not null)
        {
            await alter(connection, ct);
        }

        var bodySucceeded = false;
        try
        {
            await body(postgres, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static async Task SeedAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await DarlingMcpTestData.RegisterServerAsync(c, ServerId, ServerName, ct);
        /* A tag references the control plane's server row. */
        await DarlingMcpTestData.ExecAsync(c, ct, "INSERT INTO config.config_monitored_servers (server_id, name, host) VALUES ($1, $2, 'h1')", ServerId, ServerName);
        await DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, utc_offset_minutes) VALUES ($1, $2, $3, $4, $5)",
            CollectionIdGenerator.Next(), LocalDay(-40), ServerId, ServerName, OffsetMinutes);

        /* 14 days of minute CPU at 40% of 8 CPUs, one count row an hour, so the CPU section has counted hours. */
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

        /* A size total at 03:00 UTC each day and the job at 01:00 local (06:00 UTC), from day -19 to day +1. The day +1 run and total
           are after as_of, and the runs before day -13 are before a 14-day lookback's start (11-16 12:00 UTC). */
        for (var d = -19; d <= 1; d++)
        {
            var mb = 1000m + 10m * d;
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO database_size_stats (collection_id, collection_time, server_id, server_name, database_name, file_id, file_name, file_type_desc, used_size_mb, total_size_mb) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
                CollectionIdGenerator.Next(), LocalDay(d).AddHours(3), ServerId, ServerName, "SalesDb", 1, "file1", "ROWS", mb, mb);
            var start = LocalDay(d).AddHours(1);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO job_history (job_history_id, collection_time, server_id, server_name, instance_id,
                                           job_id, job_name, job_enabled, category_name, step_id, step_name, run_status,
                                           run_status_desc, run_datetime, run_duration_seconds, retries_attempted, message)
                  VALUES ($1, $2, $3, $4, $5, $6, $7, true, 'Database Maintenance', 0, '(Job outcome)', 1, 'Succeeded', $8, $9, 0, 'The job succeeded.')",
                IdBase + Interlocked.Increment(ref _nextId), DateTime.SpecifyKind(AsOf, DateTimeKind.Unspecified), ServerId, ServerName,
                (long)(start - LocalDay(-40)).TotalHours * 10, "job-" + IndexJob, IndexJob, start, 6000L + 4L * (long)mb);
        }
    }

    [Fact]
    public async Task ATaggedJob_IsProjectedInTheAnswer_OverTheToolsLookbackEndingAtAsOf()
    {
        await WithStoreAsync(tagged: true, null, async (postgres, ct) =>
        {
            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, ServerName, lookback_days: 14, as_of: AsOfText, cancellationToken: ct));
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            Assert.Equal("ok", root.GetProperty("maintenance_status").GetString());
            Assert.Equal(JsonValueKind.Null, root.GetProperty("maintenance_note").ValueKind);
            var maintenance = root.GetProperty("maintenance");
            Assert.Equal(1, maintenance.GetProperty("jobs_total").GetInt32());
            Assert.True(maintenance.GetProperty("untested").GetBoolean());
            Assert.Contains(MaintenanceWindowProjection.UntestedAssumption, maintenance.GetProperty("assumptions").EnumerateArray().Select(a => a.GetString()));
            var job = Assert.Single(maintenance.GetProperty("jobs").EnumerateArray());
            Assert.Equal(IndexJob, job.GetProperty("job_name").GetString());
            Assert.Equal("index_maintenance", job.GetProperty("kind").GetString());
            Assert.Equal("06:00", job.GetProperty("must_finish_by").GetString());
            Assert.Equal("crosses_window", job.GetProperty("status").GetString());
            Assert.Equal(3.00m, job.GetProperty("crossing_growth").GetDecimal());
            /* The 14 runs of the 14-day lookback ending at as_of: not the 6 before its start, nor the one after as_of. */
            Assert.Equal(14, job.GetProperty("fitted_runs").GetInt32());

            /* A 7-day lookback fits the 7 runs inside it, so the section follows the tool's lookback_days. */
            var week = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, ServerName, lookback_days: 7, as_of: AsOfText, cancellationToken: ct));
            Assert.Equal(7, Assert.Single(week.GetProperty("maintenance").GetProperty("jobs").EnumerateArray()).GetProperty("fitted_runs").GetInt32());

            /* The CPU section beside it is whole. */
            Assert.Equal("quiet", root.GetProperty("cpu").GetProperty("state").GetString());
        });
    }

    [Fact]
    public async Task AServerWithNoTaggedJob_AnswersMaintenanceEmpty_WithANote()
    {
        await WithStoreAsync(tagged: false, null, async (postgres, ct) =>
        {
            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, ServerName, lookback_days: 14, as_of: AsOfText, cancellationToken: ct));
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            Assert.Equal("empty", root.GetProperty("maintenance_status").GetString());
            Assert.Equal(JsonValueKind.Null, root.GetProperty("maintenance").ValueKind);
            Assert.Contains("set_maintenance_job", root.GetProperty("maintenance_note").GetString(), StringComparison.Ordinal);
            Assert.Equal("quiet", root.GetProperty("cpu").GetProperty("state").GetString());
        });
    }

    [Fact]
    public async Task AMaintenanceReadThatFails_LeavesTheSectionNullWithANote_AndTheRestOfTheAnswerStanding()
    {
        /* The tag table is gone, so the maintenance read throws. */
        await WithStoreAsync(tagged: true, (c, ct) => DarlingMcpTestData.ExecAsync(c, ct, "ALTER TABLE config.perfcast_maintenance_jobs RENAME TO perfcast_maintenance_jobs_gone"), async (postgres, ct) =>
        {
            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, ServerName, lookback_days: 14, as_of: AsOfText, cancellationToken: ct));
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            Assert.Equal("failed", root.GetProperty("maintenance_status").GetString());
            Assert.Equal(JsonValueKind.Null, root.GetProperty("maintenance").ValueKind);
            Assert.StartsWith("The maintenance windows are not shown: the store read failed (", root.GetProperty("maintenance_note").GetString(), StringComparison.Ordinal);
            Assert.Equal("quiet", root.GetProperty("cpu").GetProperty("state").GetString());
            Assert.Equal(JsonValueKind.Object, root.GetProperty("storage").ValueKind);
            Assert.NotEqual("failed", root.GetProperty("limits_status").GetString());
        });
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AnAzureSqlDatabase_AnswersMaintenanceNotCollected_TaggedOrNot(bool tagged)
    {
        /* Engine edition 5 has no SQL Agent, so no job history: never empty with a tagging hint, never ok from a stored tag. */
        await WithStoreAsync(tagged, (c, ct) => DarlingMcpTestData.ExecAsync(c, ct, "UPDATE servers SET sql_engine_edition = 5 WHERE server_id = $1", ServerId), async (postgres, ct) =>
        {
            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, ServerName, lookback_days: 14, as_of: AsOfText, cancellationToken: ct));
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            Assert.Equal("not_collected", root.GetProperty("maintenance_status").GetString());
            Assert.Equal(JsonValueKind.Null, root.GetProperty("maintenance").ValueKind);
            var note = root.GetProperty("maintenance_note").GetString();
            Assert.Contains(CollectorEngineCapability.DescribeEngineEdition(5), note, StringComparison.Ordinal);
            Assert.EndsWith("No maintenance window is projected for this server. The CPU, storage and limits sections are unaffected.", note, StringComparison.Ordinal);
            Assert.DoesNotContain("set_maintenance_job", note, StringComparison.Ordinal);
            Assert.Equal("quiet", root.GetProperty("cpu").GetProperty("state").GetString());
        });
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AnEngineReadThatFails_AnswersMaintenanceFailed_NeverTheSqlServerPath(bool tagged)
    {
        /* #10750: only the job history engine read throws, and the tag read after it succeeds, so with no claim the section would answer
           empty with a tagging hint (untagged) or project the tag as on a SQL Server target (tagged). The hook throws before the read is
           sent, so nothing waits on a clock. */
        await WithStoreAsync(tagged, null, async (postgres, ct) =>
        {
            DarlingEngineCapability.ReasonsReadSeam.Value = static (collector, _) =>
                collector == "job_history" ? throw new InvalidOperationException("The registry read failed.") : Task.CompletedTask;
            string json;
            try
            {
                json = await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, ServerName, lookback_days: 14, as_of: AsOfText, cancellationToken: ct);
            }
            finally
            {
                DarlingEngineCapability.ReasonsReadSeam.Value = null;
            }

            var root = Parse(json);
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            Assert.Equal("failed", root.GetProperty("maintenance_status").GetString());
            Assert.Equal(JsonValueKind.Null, root.GetProperty("maintenance").ValueKind);
            Assert.Equal("The maintenance windows are not shown: the store read failed (InvalidOperationException). The CPU, storage and limits sections are unaffected.",
                root.GetProperty("maintenance_note").GetString());
            Assert.Equal("quiet", root.GetProperty("cpu").GetProperty("state").GetString());
        });
    }

    [Fact]
    public async Task AMaintenanceReadThatStalls_FailsAtTheSectionsDeadline_AndTheCpuAnswerStillArrives()
    {
        /* job_history is locked, so the runs read waits. The caller gives up after 15 s, before any 20 s command timeout, so only the
           section's own deadline (2 s here) lets the CPU answer through. */
        await WithStoreAsync(tagged: true, null, async (postgres, ct) =>
        {
            await using var holder = await postgres.OpenConnectionAsync(ct);
            await using var lockTx = await holder.BeginTransactionAsync(ct);
            await using (var take = new NpgsqlCommand("LOCK TABLE job_history IN ACCESS EXCLUSIVE MODE", holder, lockTx))
            {
                await take.ExecuteNonQueryAsync(ct);
            }

            using var caller = CancellationTokenSource.CreateLinkedTokenSource(ct);
            caller.CancelAfter(TimeSpan.FromSeconds(15));
            DarlingMcpHeadroomMaintenance.SectionDeadlineSeam.Value = TimeSpan.FromSeconds(2);
            string json;
            try
            {
                json = await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, ServerName, lookback_days: 14, as_of: AsOfText, cancellationToken: caller.Token);
            }
            finally
            {
                DarlingMcpHeadroomMaintenance.SectionDeadlineSeam.Value = null;
                await lockTx.RollbackAsync(ct);
            }

            var root = Parse(json);
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            Assert.Equal("failed", root.GetProperty("maintenance_status").GetString());
            Assert.Equal(JsonValueKind.Null, root.GetProperty("maintenance").ValueKind);
            Assert.Equal("The maintenance windows are not shown: the store reads passed the section's 2 s deadline. The CPU, storage and limits sections are unaffected.",
                root.GetProperty("maintenance_note").GetString());
            Assert.Equal("quiet", root.GetProperty("cpu").GetProperty("state").GetString());
        });
    }

    [Fact]
    public async Task TheResizeAndMaintenanceSections_ReadTogether()
    {
        /* #11048: each section's hook marks itself entered, then waits for the other's. Read one after the other, the first waits until
           its own deadline and answers failed. Read together, both enter and both answer. */
        await WithStoreAsync(tagged: true, null, async (postgres, ct) =>
        {
            var resizeEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var maintenanceEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            DarlingMcpHeadroomResizeSection.TestOnlyBeforeQueryHoursRead.Value = async t =>
            {
                resizeEntered.TrySetResult();
                await maintenanceEntered.Task.WaitAsync(t);
            };
            DarlingEngineCapability.ReasonsReadSeam.Value = async (collector, t) =>
            {
                if (collector != "job_history") return;
                maintenanceEntered.TrySetResult();
                await resizeEntered.Task.WaitAsync(t);
            };
            string json;
            try
            {
                json = await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, ServerName, lookback_days: 14, as_of: AsOfText, cancellationToken: ct);
            }
            finally
            {
                DarlingMcpHeadroomResizeSection.TestOnlyBeforeQueryHoursRead.Value = null;
                DarlingEngineCapability.ReasonsReadSeam.Value = null;
            }

            var root = Parse(json);
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            Assert.True(resizeEntered.Task.IsCompleted);
            Assert.True(maintenanceEntered.Task.IsCompleted);
            Assert.NotEqual("failed", root.GetProperty("resize").GetProperty("state").GetString());
            Assert.Equal("ok", root.GetProperty("maintenance_status").GetString());
        });
    }

    [Fact]
    public async Task TheSlowReadSource_IsTheLastEndingSections_WhicheverSectionNotesLast()
    {
        /* #11137: resize and maintenance each note a source from a hook inside the section, once the test releases that section's gate.
           The test releases them in one order, then the other, waiting for each note before the next release, and takes maintenance as
           the section that ended last (900 ms to 100 ms on the test's own clock). Both calls keep maintenance's source and reason. */
        await WithStoreAsync(tagged: true, null, async (postgres, ct) =>
        {
            var first = await SourceWhenNotedInOrderAsync(postgres, resizeFirst: true, ct);
            var second = await SourceWhenNotedInOrderAsync(postgres, resizeFirst: false, ct);

            Assert.Equal((ReadScope.SourceIntervalTable, "maintenance_hook"), first);
            Assert.Equal(first, second);
        });
    }

    /// <summary>#11137: one call with resize and maintenance noting their sources in the order given, and the source and reason the call's
    /// scope keeps.</summary>
    private static async Task<(string? Source, string? Reason)> SourceWhenNotedInOrderAsync(NpgsqlDataSource postgres, bool resizeFirst, CancellationToken ct)
    {
        var resizeGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var maintenanceGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var resizeNoted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var maintenanceNoted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        DarlingMcpHeadroomResizeSection.TestOnlyBeforeQueryHoursRead.Value = async t =>
        {
            await resizeGate.Task.WaitAsync(t);
            ReadScope.NoteSource(ReadScope.SourceRaw, "resize_hook");
            resizeNoted.TrySetResult();
        };
        DarlingEngineCapability.ReasonsReadSeam.Value = async (collector, t) =>
        {
            if (collector != "job_history") return;
            await maintenanceGate.Task.WaitAsync(t);
            ReadScope.NoteSource(ReadScope.SourceIntervalTable, "maintenance_hook");
            maintenanceNoted.TrySetResult();
        };
        DarlingMcpHeadroomTools.TestOnlySectionClockMs.Value = name => name switch { "maintenance" => 900, "resize" => 100, _ => 10 };
        try
        {
            using var opened = ReadScope.Open(null);
            var call = DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, ServerName, lookback_days: 14, as_of: AsOfText, cancellationToken: ct);
            var (firstGate, firstNoted, secondGate, secondNoted) = resizeFirst
                ? (resizeGate, resizeNoted, maintenanceGate, maintenanceNoted)
                : (maintenanceGate, maintenanceNoted, resizeGate, resizeNoted);
            firstGate.TrySetResult();
            await firstNoted.Task.WaitAsync(ct);
            secondGate.TrySetResult();
            await secondNoted.Task.WaitAsync(ct);
            var root = Parse(await call);

            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            Assert.NotEqual("failed", root.GetProperty("resize").GetProperty("state").GetString());
            Assert.Equal("ok", root.GetProperty("maintenance_status").GetString());
            return (opened.Scope.Source, opened.Scope.SourceReason);
        }
        finally
        {
            DarlingMcpHeadroomResizeSection.TestOnlyBeforeQueryHoursRead.Value = null;
            DarlingEngineCapability.ReasonsReadSeam.Value = null;
            DarlingMcpHeadroomTools.TestOnlySectionClockMs.Value = null;
        }
    }

    [Fact]
    public async Task TheSlowReadSource_IsTheSectionThatEndedLast_NotTheOneThatRanLongest()
    {
        /* #11404: resize starts with the CPU hours, before the fan-out starts maintenance, so it runs longer than maintenance when it
           ends first. On the test's clock resize starts at 0 ms and ends at 1,500 ms and maintenance starts at 1,000 ms and ends at
           1,600 ms: resize ran 1,500 ms to maintenance's 600 ms, and maintenance ended last. The call keeps maintenance's source and
           reason. The clock gives every other section 10 ms, so they end first. */
        await WithStoreAsync(tagged: true, PeakAndQueryCpuAsync, async (postgres, ct) =>
        {
            double now = 0;
            var resizeReleased = 0;
            var resizeEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var maintenanceEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var resizeGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var maintenanceGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var resizeEnded = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            DarlingMcpHeadroomResizeSection.TestOnlyBeforeQueryHoursRead.Value = async t =>
            {
                resizeEntered.TrySetResult();
                await resizeGate.Task.WaitAsync(t);
                ReadScope.NoteSource(ReadScope.SourceRaw, "resize_hook");
            };
            DarlingEngineCapability.ReasonsReadSeam.Value = async (collector, t) =>
            {
                if (collector != "job_history") return;
                maintenanceEntered.TrySetResult();
                await maintenanceGate.Task.WaitAsync(t);
                ReadScope.NoteSource(ReadScope.SourceIntervalTable, "maintenance_hook");
            };
            DarlingHeadroomReader.TestOnlyBeforeLoadHoursRead.Value = async t =>
            {
                await resizeEntered.Task.WaitAsync(TimeSpan.FromSeconds(30), t);
                Volatile.Write(ref now, 1000);
            };
            DarlingMcpHeadroomTools.TestOnlySectionClockMs.Value = name =>
            {
                var at = Volatile.Read(ref now);
                if (name == "resize" && Volatile.Read(ref resizeReleased) == 1) resizeEnded.TrySetResult();
                return name is "resize" or "maintenance" ? at : 10;
            };
            try
            {
                using var opened = ReadScope.Open(null);
                var call = DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, ServerName, lookback_days: 14, as_of: AsOfText, cancellationToken: ct);
                await maintenanceEntered.Task.WaitAsync(TimeSpan.FromSeconds(30), ct);
                Volatile.Write(ref now, 1500);
                Volatile.Write(ref resizeReleased, 1);
                resizeGate.TrySetResult();
                await resizeEnded.Task.WaitAsync(TimeSpan.FromSeconds(30), ct);
                Volatile.Write(ref now, 1600);
                maintenanceGate.TrySetResult();
                var root = Parse(await call);

                Assert.False(root.TryGetProperty("status", out _), root.ToString());
                Assert.Equal((ReadScope.SourceIntervalTable, "maintenance_hook"), (opened.Scope.Source, opened.Scope.SourceReason));
            }
            finally
            {
                DarlingMcpHeadroomResizeSection.TestOnlyBeforeQueryHoursRead.Value = null;
                DarlingEngineCapability.ReasonsReadSeam.Value = null;
                DarlingHeadroomReader.TestOnlyBeforeLoadHoursRead.Value = null;
                DarlingMcpHeadroomTools.TestOnlySectionClockMs.Value = null;
            }
        });
    }

    [Fact]
    public async Task TheSlowReadSource_TakesResizesEndAtItsStoreRead_NotAfterItsWaitForTheProjection()
    {
        /* #11404: resize's store read ends while the load hours read is held, and the resize section then waits for the projection. On
           the test's clock its read ends at 500 ms, plan_risk ends at 800 ms and the hold ends at 1,000 ms, so resize ends at 1,000 ms
           when the wait counts and plan_risk ends last when it does not. The call keeps plan_risk's source and reason. The clock gives
           every other section 10 ms, so they end first. */
        await WithStoreAsync(tagged: true, PeakAndQueryCpuAsync, async (postgres, ct) =>
        {
            double now = 0;
            var resizeReleased = 0;
            var planRiskReleased = 0;
            var resizeEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var planRiskEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var resizeGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var planRiskGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var loadGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var resizeEnded = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var planRiskEnded = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            DarlingMcpHeadroomResizeSection.TestOnlyBeforeQueryHoursRead.Value = async t =>
            {
                resizeEntered.TrySetResult();
                await resizeGate.Task.WaitAsync(t);
                ReadScope.NoteSource(ReadScope.SourceRaw, "resize_hook");
            };
            DarlingMcpHeadroomPlanRisk.TestOnlyBeforePlansRead.Value = async t =>
            {
                planRiskEntered.TrySetResult();
                await planRiskGate.Task.WaitAsync(t);
                ReadScope.NoteSource(ReadScope.SourceIntervalTable, "plan_risk_hook");
            };
            DarlingHeadroomReader.TestOnlyBeforeLoadHoursRead.Value = async t =>
            {
                await Task.WhenAll(resizeEntered.Task, planRiskEntered.Task).WaitAsync(TimeSpan.FromSeconds(30), t);
                await loadGate.Task.WaitAsync(TimeSpan.FromSeconds(60), t);
            };
            DarlingMcpHeadroomTools.TestOnlySectionClockMs.Value = name =>
            {
                var at = Volatile.Read(ref now);
                if (name == "resize" && Volatile.Read(ref resizeReleased) == 1) resizeEnded.TrySetResult();
                if (name == "plan_risk" && Volatile.Read(ref planRiskReleased) == 1) planRiskEnded.TrySetResult();
                return name is "resize" or "plan_risk" ? at : 10;
            };
            try
            {
                using var opened = ReadScope.Open(null);
                var call = DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, ServerName, lookback_days: 14, as_of: AsOfText, cancellationToken: ct);
                await Task.WhenAll(resizeEntered.Task, planRiskEntered.Task).WaitAsync(TimeSpan.FromSeconds(30), ct);
                Volatile.Write(ref now, 500);
                Volatile.Write(ref resizeReleased, 1);
                resizeGate.TrySetResult();
                await resizeEnded.Task.WaitAsync(TimeSpan.FromSeconds(30), ct);
                Volatile.Write(ref now, 800);
                Volatile.Write(ref planRiskReleased, 1);
                planRiskGate.TrySetResult();
                await planRiskEnded.Task.WaitAsync(TimeSpan.FromSeconds(30), ct);
                Volatile.Write(ref now, 1000);
                loadGate.TrySetResult();
                var root = Parse(await call);

                Assert.False(root.TryGetProperty("status", out _), root.ToString());
                Assert.Equal((ReadScope.SourceIntervalTable, "plan_risk_hook"), (opened.Scope.Source, opened.Scope.SourceReason));
            }
            finally
            {
                DarlingMcpHeadroomResizeSection.TestOnlyBeforeQueryHoursRead.Value = null;
                DarlingMcpHeadroomPlanRisk.TestOnlyBeforePlansRead.Value = null;
                DarlingHeadroomReader.TestOnlyBeforeLoadHoursRead.Value = null;
                DarlingMcpHeadroomTools.TestOnlySectionClockMs.Value = null;
            }
        });
    }

    [Fact]
    public async Task OneCall_ReadsTheEngineKindOnce()
    {
        /* #11048: limits reads the engine kind, and ceilings, resize and plan_risk take it, so the registry's engine_kind is read once a
           call. Counted through the statement capture every MCP read runs under. */
        await WithStoreAsync(tagged: true, null, async (postgres, ct) =>
        {
            ReadStatementCapture.Register();
            using var opened = ReadScope.Open(null);
            var scope = opened.Scope;
            scope.CaptureStatements = true;
            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, ServerName, lookback_days: 14, as_of: AsOfText, cancellationToken: ct));

            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            Assert.NotEqual("failed", root.GetProperty("resize").GetProperty("state").GetString());
            var engineKindHash = StatementLabel.Hash(DarlingSqlLimitsReader.EngineKindSql);
            Assert.Equal(1, scope.Snapshot().Count(s => s.Hash == engineKindHash));
        });
    }

    [Fact]
    public async Task OneCall_ReadsTheHourListOnceAndTheCpuHoursOnce_AndRanksOverTheGivenHours()
    {
        /* #11048: the plan_risk ranking takes the hours holding a CPU sample, so its statement is the one over the given hours and
           it never scans the raw CPU rows. #11404: the hours come from a statement of their own that lists them beside the CPU hours
           read, so the call reads the raw CPU rows twice, once for the CPU hours and once for the hour list. A Wednesday 14:00 CPU peak
           with hourly query CPU gives the ranking a query to rank. Counted through the statement capture every MCP read runs under. */
        await WithStoreAsync(tagged: true, PeakAndQueryCpuAsync, async (postgres, ct) =>
        {
            ReadStatementCapture.Register();
            using var opened = ReadScope.Open(null);
            var scope = opened.Scope;
            scope.CaptureStatements = true;
            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, ServerName, lookback_days: 14, as_of: AsOfText, cancellationToken: ct));

            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            var planRisk = root.GetProperty("plan_risk");
            Assert.NotEqual("failed", planRisk.GetProperty("state").GetString());
            Assert.True(planRisk.GetProperty("queries_checked").GetInt32() > 0, planRisk.ToString());
            var statements = scope.Snapshot();
            Assert.Equal(1, statements.Count(s => s.Hash == StatementLabel.Hash(DarlingHeadroomReader.CpuHoursSql)));
            Assert.Equal(1, statements.Count(s => s.Hash == StatementLabel.Hash(DarlingHeadroomReader.CpuSampleHoursSql)));
            Assert.Equal(1, statements.Count(s => s.Hash == StatementLabel.Hash(DarlingHeadroomReader.PlanRiskRankRawGivenHoursSql)));
            Assert.Equal(0, statements.Count(s => s.Hash == StatementLabel.Hash(DarlingHeadroomReader.PlanRiskRankRawSql)));
        });
    }

    [Fact]
    public async Task ThePlanRiskRank_AnswersWhileTheLimitsFactsReadIsHeld()
    {
        /* #11212: the limits facts hook marks itself entered and waits for plan_risk's plans read hook, which runs only once the ranking
           has answered, and that hook waits for the limits hook. Read with the sections, both enter and limits answers. Read before the
           sections, the ranking never starts while the limits hook holds, so the hook gives up at the test's bound and limits answers
           failed. */
        await WithStoreAsync(tagged: true, PeakAndQueryCpuAsync, async (postgres, ct) =>
        {
            var limitsEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var rankAnswered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            DarlingMcpHeadroomLimits.TestOnlyBeforeFactsRead.Value = async t =>
            {
                limitsEntered.TrySetResult();
                await rankAnswered.Task.WaitAsync(TimeSpan.FromSeconds(20), t);
            };
            DarlingMcpHeadroomPlanRisk.TestOnlyBeforePlansRead.Value = async t =>
            {
                rankAnswered.TrySetResult();
                await limitsEntered.Task.WaitAsync(t);
            };
            string json;
            try
            {
                json = await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, ServerName, lookback_days: 14, as_of: AsOfText, cancellationToken: ct);
            }
            finally
            {
                DarlingMcpHeadroomLimits.TestOnlyBeforeFactsRead.Value = null;
                DarlingMcpHeadroomPlanRisk.TestOnlyBeforePlansRead.Value = null;
            }

            var root = Parse(json);
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            Assert.True(limitsEntered.Task.IsCompleted);
            Assert.True(rankAnswered.Task.IsCompleted);
            Assert.NotEqual("failed", root.GetProperty("limits_status").GetString());
            var planRisk = root.GetProperty("plan_risk");
            Assert.NotEqual("failed", planRisk.GetProperty("state").GetString());
            Assert.True(planRisk.GetProperty("queries_checked").GetInt32() > 0, planRisk.ToString());
        });
    }

    [Fact]
    public async Task ALimitsFactsReadThatThrows_AnswersLimitsFailed_AndTheSectionsBesideItAnswer()
    {
        /* #11212: the limits facts read beside the sections. One that fails answers limits failed with its note, as before, and does not
           cancel the sections reading with it: plan_risk still ranks and lists its queries. */
        await WithStoreAsync(tagged: true, PeakAndQueryCpuAsync, async (postgres, ct) =>
        {
            DarlingMcpHeadroomLimits.TestOnlyBeforeFactsRead.Value = _ => throw new TimeoutException("held past its deadline");
            string json;
            try
            {
                json = await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, ServerName, lookback_days: 14, as_of: AsOfText, cancellationToken: ct);
            }
            finally
            {
                DarlingMcpHeadroomLimits.TestOnlyBeforeFactsRead.Value = null;
            }

            var root = Parse(json);
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            Assert.Equal("failed", root.GetProperty("limits_status").GetString());
            Assert.Equal(JsonValueKind.Null, root.GetProperty("limits").ValueKind);
            Assert.Equal(string.Create(CultureInfo.InvariantCulture, $"The SQL Server and edition limits are not stated: the store read timed out after {McpCommandDeadlines.ReadSeconds} s. The CPU section is unaffected."),
                root.GetProperty("limits_note").GetString());
            var planRisk = root.GetProperty("plan_risk");
            Assert.NotEqual("failed", planRisk.GetProperty("state").GetString());
            Assert.True(planRisk.GetProperty("queries_checked").GetInt32() > 0, planRisk.ToString());
            Assert.Equal("ok", root.GetProperty("maintenance_status").GetString());
        });
    }

    [Fact]
    public async Task ThePlanAndSemaphoreReads_ReadTogether_OnceTheRankingHasAnswered()
    {
        /* #11212: the plans read hook marks itself entered and waits for the semaphore read hook, which waits for it. Read one after the
           other, the plans read waits until plan_risk's own deadline and the section answers failed. Read together, both enter and plan_risk
           lists its queries. */
        await WithStoreAsync(tagged: true, PeakAndQueryCpuAsync, async (postgres, ct) =>
        {
            var plansEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var semaphoresEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            DarlingMcpHeadroomPlanRisk.TestOnlyBeforePlansRead.Value = async t =>
            {
                plansEntered.TrySetResult();
                await semaphoresEntered.Task.WaitAsync(t);
            };
            DarlingMcpHeadroomPlanRisk.TestOnlyBeforeSemaphoresRead.Value = async t =>
            {
                semaphoresEntered.TrySetResult();
                await plansEntered.Task.WaitAsync(t);
            };
            string json;
            try
            {
                json = await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, ServerName, lookback_days: 14, as_of: AsOfText, cancellationToken: ct);
            }
            finally
            {
                DarlingMcpHeadroomPlanRisk.TestOnlyBeforePlansRead.Value = null;
                DarlingMcpHeadroomPlanRisk.TestOnlyBeforeSemaphoresRead.Value = null;
            }

            var root = Parse(json);
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            Assert.True(plansEntered.Task.IsCompleted);
            Assert.True(semaphoresEntered.Task.IsCompleted);
            var planRisk = root.GetProperty("plan_risk");
            Assert.NotEqual("failed", planRisk.GetProperty("state").GetString());
            Assert.True(planRisk.GetProperty("queries_checked").GetInt32() > 0, planRisk.ToString());
        });
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TheSemaphoreAndGrantCapReads_WaitForTheRanking_AndRunOnlyWhenItListsAQuery(bool queryCpu)
    {
        /* #11212: the semaphore and grant cap reads start once the ranking has answered. With no query CPU it lists nothing, so neither
           runs. With query CPU each runs once. Counted through the statement capture every MCP read runs under. */
        await WithStoreAsync(tagged: true, queryCpu ? PeakAndQueryCpuAsync : null, async (postgres, ct) =>
        {
            ReadStatementCapture.Register();
            using var opened = ReadScope.Open(null);
            var scope = opened.Scope;
            scope.CaptureStatements = true;
            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, ServerName, lookback_days: 14, as_of: AsOfText, cancellationToken: ct));

            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            Assert.NotEqual("failed", root.GetProperty("plan_risk").GetProperty("state").GetString());
            var statements = scope.Snapshot();
            var expected = queryCpu ? 1 : 0;
            Assert.Equal(expected, statements.Count(s => s.Hash == StatementLabel.Hash(DarlingResourceSemaphoreReader.LatestSql)));
            Assert.Equal(expected, statements.Count(s => s.Hash == StatementLabel.Hash(DarlingPlanRiskRead.DefaultGroupGrantCapSql)));
        });
    }

    /// <summary>A Wednesday 14:00 CPU peak over the class store's CPU and hourly query CPU for two hashes over the 14-day lookback, so the
    /// ceilings section lists query consumers and plan_risk ranks queries.</summary>
    private static async Task PeakAndQueryCpuAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await DarlingMcpTestData.ExecAsync(c, ct,
            "UPDATE collect.cpu_utilization_stats SET sqlserver_cpu_utilization = 95 WHERE server_id = $1 AND extract(dow FROM collection_time) = 3 AND extract(hour FROM collection_time) = 14",
            ServerId);
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
SELECT extract(epoch FROM t)::bigint * 10 + p.n, t + interval '30 minutes', $1, $2, 'db', p.q, '0x0' || p.n::text, p.cpu * 274, p.cpu * 274, 10, 3600
FROM generate_series($3::timestamp, $4::timestamp - interval '1 hour', interval '1 hour') AS t
CROSS JOIN (VALUES (1, '0x01', 30000000::bigint), (2, '0x02', 70000000::bigint)) AS p(n, q, cpu)",
            ServerId, ServerName, DarlingMcpTestData.Naive(AsOf.AddDays(-14)), DarlingMcpTestData.Naive(AsOf));
    }

    /// <summary>The rollup coverage of a TimescaleDB store whose hourlies hold the buckets from <paramref name="floor"/> to below
    /// <paramref name="ceiling"/>, as the plan_risk section's rollup lookup answers it.</summary>
    private static async Task<RollupCoverage> HourlyCoverageAsync(NpgsqlDataSource postgres, DateTime floor, DateTime ceiling, CancellationToken ct) =>
        await HeadroomCeilingsReadLiveTests.CoverageOf(floor, ceiling)(postgres, ct);

    /// <summary>The ranking statement over the stitched hourly as the store runs it for [<paramref name="start"/>, <paramref name="end"/>]
    /// on <paramref name="coverage"/>: <paramref name="stitchedSql"/> with the relation the route plans in place of its placeholder.</summary>
    private static string StitchedHash(string stitchedSql, RollupCoverage coverage, DateTime start, DateTime end)
    {
        var plan = PerfCastConsumerReader.PlanHourly(coverage, TimescaleSupport.QueryStatsHourlyView, start, end).Plan;
        Assert.NotNull(plan);
        return StatementLabel.Hash(stitchedSql.Replace("$ROLLUP$", plan.Relation, StringComparison.Ordinal));
    }

    [Fact]
    public async Task OneCall_OnAStoreWithRollups_RanksOverTheGivenHoursOnTheStitchedRoute()
    {
        /* #11048: a store with rollup coverage (every TimescaleDB store) ranks over the stitched hourly. The ranking still takes the CPU
           read's hours, so the call runs the stitched statement over the given hours and reads the raw CPU rows only in the CPU read. The
           io hourly is a table built from the raw rows, and the coverage serves its buckets up to a day and a half before as_of. */
        var floor = new DateTime(2026, 11, 10, 0, 0, 0, DateTimeKind.Utc);
        var ceiling = new DateTime(2026, 11, 29, 0, 0, 0, DateTimeKind.Utc);
        await WithStoreAsync(tagged: true, async (c, ct) =>
        {
            await PeakAndQueryCpuAsync(c, ct);
            await DarlingMcpTestData.ExecAsync(c, ct, HeadroomCeilingsReadLiveTests.MaterializedRollup(TimescaleSupport.CreateQueryStatsIoHourlySql));
        }, async (postgres, ct) =>
        {
            var coverage = await HourlyCoverageAsync(postgres, floor, ceiling, ct);
            DarlingMcpHeadroomCeilings.TestOnlyRollupsOf.Value = (_, _) => ValueTask.FromResult((RollupAvailability.All, coverage));
            ReadStatementCapture.Register();
            using var opened = ReadScope.Open(null);
            var scope = opened.Scope;
            scope.CaptureStatements = true;
            JsonElement root;
            try
            {
                root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, ServerName, lookback_days: 14, as_of: AsOfText, cancellationToken: ct));
            }
            finally
            {
                DarlingMcpHeadroomCeilings.TestOnlyRollupsOf.Value = null;
            }

            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            var planRisk = root.GetProperty("plan_risk");
            Assert.NotEqual("failed", planRisk.GetProperty("state").GetString());
            Assert.True(planRisk.GetProperty("queries_checked").GetInt32() > 0, planRisk.ToString());
            var statements = scope.Snapshot();
            var start = AsOf.AddDays(-14);
            Assert.Equal(1, statements.Count(s => s.Hash == StatementLabel.Hash(DarlingHeadroomReader.CpuHoursSql)));
            Assert.Equal(1, statements.Count(s => s.Hash == StitchedHash(DarlingHeadroomReader.PlanRiskRankStitchedGivenHoursSql, coverage, start, AsOf)));
            Assert.Equal(0, statements.Count(s => s.Hash == StitchedHash(DarlingHeadroomReader.PlanRiskRankStitchedSql, coverage, start, AsOf)));
            Assert.Equal(0, statements.Count(s => s.Hash == StatementLabel.Hash(DarlingHeadroomReader.PlanRiskRankRawGivenHoursSql)));
            Assert.Equal(0, statements.Count(s => s.Hash == StatementLabel.Hash(DarlingHeadroomReader.PlanRiskRankRawSql)));
        });
    }

    [Fact]
    public async Task TheGivenHoursRank_IsTheComputedHoursRank_OnTheRawAndTheStitchedRoute()
    {
        /* #11048: plan_risk ranked over the CPU read's hours ranks the same queries as plan_risk ranking over the hours it reads itself. The
           window ends at 11:30, so it starts mid-hour, one hour's CPU rows hold a NULL SQL Server CPU and one hour has no CPU row. 0x01 and
           0x02 run every hour, 0x0A only in the start's hour (after the start), 0x0B only in the NULL hour and 0x0C only in the hour with no
           CPU row, each with a crossing plan, so a query the two hour sets disagree on changes the queries checked or listed. The raw route
           reads with no rollup, then the stitched route over an io hourly built from the raw rows whose coverage ends below the hour with no
           CPU row, so that hour is read from the raw rows and the NULL hour from the hourly. */
        var end = AsOf.AddMinutes(-30);
        const int lookbackDays = 7;
        var start = end.AddDays(-lookbackDays);
        var nullHour = new DateTime(2026, 11, 26, 5, 0, 0, DateTimeKind.Utc);
        var missingHour = new DateTime(2026, 11, 29, 5, 0, 0, DateTimeKind.Utc);
        await WithStoreAsync(tagged: false, async (c, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(c, ct,
                "UPDATE collect.cpu_utilization_stats SET sqlserver_cpu_utilization = NULL WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3",
                ServerId, DarlingMcpTestData.Naive(nullHour), DarlingMcpTestData.Naive(nullHour.AddHours(1)));
            await DarlingMcpTestData.ExecAsync(c, ct,
                "DELETE FROM collect.cpu_utilization_stats WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3",
                ServerId, DarlingMcpTestData.Naive(missingHour), DarlingMcpTestData.Naive(missingHour.AddHours(1)));
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, statement_start_offset, statement_end_offset, delta_worker_time, delta_elapsed_time, delta_execution_count, delta_spills, sample_interval_seconds, query_plan_xml, max_grant_kb)
SELECT extract(epoch FROM t)::bigint * 10 + p.n, t + interval '30 minutes', $1, $2, 'db', p.q, p.q || '_SQL', 0, 400, p.cpu, p.cpu, 10, 0, 3600, $5, 2048
FROM generate_series($3::timestamp, $4::timestamp, interval '1 hour') AS t
CROSS JOIN (VALUES (1, '0x01', 30000000::bigint), (2, '0x02', 70000000::bigint)) AS p(n, q, cpu)",
                ServerId, ServerName, DarlingMcpTestData.Naive(new DateTime(2026, 11, 23, 11, 0, 0, DateTimeKind.Utc)), DarlingMcpTestData.Naive(new DateTime(2026, 11, 30, 11, 0, 0, DateTimeKind.Utc)),
                HeadroomPlanRiskTestData.CrossingPlanXml);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, statement_start_offset, statement_end_offset, delta_worker_time, delta_elapsed_time, delta_execution_count, delta_spills, sample_interval_seconds, query_plan_xml, max_grant_kb)
SELECT p.n, p.at, $1, $2, 'db', p.q, p.q || '_SQL', 0, 400, 500000000, 500000000, 10, 0, 3600, $6, 2048
FROM (VALUES (7, '0x0A', $3::timestamp), (8, '0x0B', $4::timestamp), (9, '0x0C', $5::timestamp)) AS p(n, q, at)",
                ServerId, ServerName, DarlingMcpTestData.Naive(start.AddMinutes(15)), DarlingMcpTestData.Naive(nullHour.AddMinutes(30)),
                DarlingMcpTestData.Naive(missingHour.AddMinutes(30)), HeadroomPlanRiskTestData.CrossingPlanXml);
        }, async (postgres, ct) =>
        {
            var cpuRead = await DarlingHeadroomReader.ReadAsync(postgres, ServerId, start, end, 30, ct);
            var cpuHours = cpuRead.CpuHours.Select(h => h.HourUtc).ToList();
            Assert.DoesNotContain(nullHour, cpuHours);
            Assert.DoesNotContain(missingHour, cpuHours);

            ReadStatementCapture.Register();

            async Task<string> RankAsync(
                Func<NpgsqlDataSource, CancellationToken, ValueTask<(RollupAvailability Rollups, RollupCoverage Coverage)>> rollupsOf,
                IReadOnlyCollection<DateTime>? given, string expectedHash)
            {
                using var opened = ReadScope.Open(null);
                var scope = opened.Scope;
                scope.CaptureStatements = true;
                var result = await DarlingPlanRiskRead.ComputeAsync(postgres, ServerId, end, lookbackDays, 30, rollupsOf, null, ct, cpuSampleHours: given);
                Assert.Equal(1, scope.Snapshot().Count(s => s.Hash == expectedHash));
                Assert.True(result.QueriesChecked >= 2, result.Sentence);
                Assert.DoesNotContain(result.Queries, q => q.QueryHash is "0x0B" or "0x0C");
                return string.Create(CultureInfo.InvariantCulture, $"checked {result.QueriesChecked}: ")
                    + string.Join(", ", result.Queries.Select(q => string.Create(CultureInfo.InvariantCulture, $"{q.Rank} {q.QueryHash} {q.CpuMs:R}")));
            }

            var noRollups = HeadroomPlanRiskTestData.Rollups(RollupAvailability.None);
            var rawComputed = await RankAsync(noRollups, null, StatementLabel.Hash(DarlingHeadroomReader.PlanRiskRankRawSql));
            var rawGiven = await RankAsync(noRollups, cpuHours, StatementLabel.Hash(DarlingHeadroomReader.PlanRiskRankRawGivenHoursSql));
            Assert.Equal(rawComputed, rawGiven);

            await using (var c = await postgres.OpenConnectionAsync(ct))
            {
                await DarlingMcpTestData.ExecAsync(c, ct, HeadroomCeilingsReadLiveTests.MaterializedRollup(TimescaleSupport.CreateQueryStatsIoHourlySql));
            }

            var coverage = await HourlyCoverageAsync(postgres, new DateTime(2026, 11, 20, 0, 0, 0, DateTimeKind.Utc), new DateTime(2026, 11, 29, 0, 0, 0, DateTimeKind.Utc), ct);
            Func<NpgsqlDataSource, CancellationToken, ValueTask<(RollupAvailability Rollups, RollupCoverage Coverage)>> rollups =
                (_, _) => ValueTask.FromResult((RollupAvailability.All, coverage));
            var stitchedComputed = await RankAsync(rollups, null, StitchedHash(DarlingHeadroomReader.PlanRiskRankStitchedSql, coverage, start, end));
            var stitchedGiven = await RankAsync(rollups, cpuHours, StitchedHash(DarlingHeadroomReader.PlanRiskRankStitchedGivenHoursSql, coverage, start, end));
            Assert.Equal(stitchedComputed, stitchedGiven);
        });
    }

    /// <summary>A section held at its seam until the token it reads on is cancelled. <see cref="Entered"/> completes when the section reaches
    /// the seam, <see cref="Ended"/> once the wait has ended, true when it ended on a cancelled token.</summary>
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

    /// <summary>Holds ceilings at its links read, resize before its query hours read, plan_risk before its plan read and maintenance at its
    /// registry read, and runs <paramref name="storage"/> at the start of the storage section.</summary>
    private static void HoldSections(Hold ceilings, Hold resize, Hold planRisk, Func<CancellationToken, Task> storage, Hold maintenance)
    {
        DarlingMcpHeadroomCeilings.TestOnlyBeforeLinksRead.Value = ceilings.WaitAsync;
        DarlingMcpHeadroomResizeSection.TestOnlyBeforeQueryHoursRead.Value = resize.WaitAsync;
        DarlingMcpHeadroomPlanRisk.TestOnlyBeforePlansRead.Value = planRisk.WaitAsync;
        DarlingMcpHeadroomTools.TestOnlyBeforeStorageRead.Value = storage;
        DarlingEngineCapability.ReasonsReadSeam.Value = (collector, t) => collector == "job_history" ? maintenance.WaitAsync(t) : Task.CompletedTask;
    }

    private static void ReleaseSections()
    {
        DarlingMcpHeadroomCeilings.TestOnlyBeforeLinksRead.Value = null;
        DarlingMcpHeadroomResizeSection.TestOnlyBeforeQueryHoursRead.Value = null;
        DarlingMcpHeadroomPlanRisk.TestOnlyBeforePlansRead.Value = null;
        DarlingMcpHeadroomTools.TestOnlyBeforeStorageRead.Value = null;
        DarlingEngineCapability.ReasonsReadSeam.Value = null;
    }

    [Fact]
    public async Task ASectionThatThrows_CancelsTheHeldSections_AndTheCallAnswersItsOwnError()
    {
        /* #11048: storage throws once ceilings, resize, plan_risk and maintenance are each held at a seam that waits on the section's
           token. The call cancels the four, which end on that cancel and not on their own deadlines (no section logs a failed read), and
           the call answers storage's own error, not the cancellation it caused in the others. */
        const string Fault = "the storage section's own fault";
        await WithStoreAsync(tagged: true, PeakAndQueryCpuAsync, async (postgres, ct) =>
        {
            Hold ceilings = new(), resize = new(), planRisk = new(), maintenance = new();
            var held = new[] { ceilings, resize, planRisk, maintenance };
            HoldSections(ceilings, resize, planRisk, async t =>
            {
                /* The bound only turns a section that never reaches its seam into a failure instead of a hang. */
                await Task.WhenAll(held.Select(h => h.Entered.Task)).WaitAsync(TimeSpan.FromMinutes(2), t);
                throw new InvalidOperationException(Fault);
            }, maintenance);
            var log = new CapturingTestLogger();
            string json;
            try
            {
                json = await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, ServerName, lookback_days: 14, as_of: AsOfText, logger: log, cancellationToken: ct);
            }
            finally
            {
                ReleaseSections();
            }

            var root = Parse(json);
            Assert.Equal("error", root.GetProperty("status").GetString());
            Assert.Equal("Error during get_headroom_projection: " + Fault, root.GetProperty("message").GetString());
            var endedOnCancel = await Task.WhenAll(held.Select(h => h.Ended.Task)).WaitAsync(ct);
            Assert.All(endedOnCancel, onCancel => Assert.True(onCancel));
            Assert.DoesNotContain(log.Lines, l => l.Contains("read for server", StringComparison.Ordinal) && l.Contains("failed", StringComparison.Ordinal));
        });
    }

    [Fact]
    public async Task TheCallersCancel_WhileEverySectionIsHeld_ThrowsTheCallersCancellation_AndEndsEverySection()
    {
        /* #11048: the caller cancels while all five sections are held at a seam that waits on the section's token. The call throws the
           caller's own cancellation, not a section's. The ceilings, resize and storage seams are awaited by their sections, so they have
           ended when the call throws. plan_risk and maintenance wait at a seam StoreReadDeadline stops waiting for, so each is shown to end
           on the cancel. */
        await WithStoreAsync(tagged: true, PeakAndQueryCpuAsync, async (postgres, ct) =>
        {
            using var caller = CancellationTokenSource.CreateLinkedTokenSource(ct);
            Hold ceilings = new(), resize = new(), planRisk = new(), storage = new(), maintenance = new();
            var all = new[] { ceilings, resize, planRisk, storage, maintenance };
            HoldSections(ceilings, resize, planRisk, storage.WaitAsync, maintenance);
            try
            {
                var call = DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, ServerName, lookback_days: 14, as_of: AsOfText, cancellationToken: caller.Token);
                var everyEntered = Task.WhenAll(all.Select(h => h.Entered.Task));
                await Task.WhenAny(everyEntered, call);
                Assert.True(everyEntered.IsCompletedSuccessfully, call.IsCompleted ? await call : "a section never reached its seam");
                await caller.CancelAsync();
                var ex = await Assert.ThrowsAnyAsync<OperationCanceledException>(() => call);
                Assert.Equal(caller.Token, ex.CancellationToken);
                Assert.All(new[] { ceilings, resize, storage }, h => Assert.True(h.Ended.Task.IsCompleted));
                Assert.All(await Task.WhenAll(all.Select(h => h.Ended.Task)).WaitAsync(ct), onCancel => Assert.True(onCancel));
            }
            finally
            {
                ReleaseSections();
            }
        });
    }

    [Fact]
    public async Task TheCallersOwnCancel_DuringTheMaintenanceRead_Propagates()
    {
        await WithStoreAsync(tagged: true, null, async (postgres, ct) =>
        {
            using var caller = CancellationTokenSource.CreateLinkedTokenSource(ct);
            /* The caller cancels as the maintenance read sends its runs read, and that read ends cancelled, so the section's catch sees the
               caller's own cancel. */
            DarlingPerfCastMaintenanceReader.CommandSeam.Value = (sql, _) =>
            {
                if (!string.Equals(sql, DarlingPerfCastMaintenanceReader.RunsSql, StringComparison.Ordinal)) return Task.CompletedTask;
                caller.Cancel();
                return Task.FromCanceled(caller.Token);
            };
            try
            {
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                    DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, ServerName, lookback_days: 14, as_of: AsOfText, cancellationToken: caller.Token));
            }
            finally
            {
                DarlingPerfCastMaintenanceReader.CommandSeam.Value = null;
            }

            Assert.True(caller.IsCancellationRequested);
        });
    }

    [Fact]
    public async Task AnAsOfReplay_ReadsNoJobHistoryCollectedAfterAsOf()
    {
        /* The only job history row is a run after as_of, collected a day after it, so at as_of the server had no job history: the section
           says so and does not judge the job's runs or the server's backups from a row it could not have read then. */
        await WithStoreAsync(tagged: true, async (c, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(c, ct, "DELETE FROM job_history WHERE server_id = $1", ServerId);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO job_history (job_history_id, collection_time, server_id, server_name, instance_id,
                                           job_id, job_name, job_enabled, category_name, step_id, step_name, run_status,
                                           run_status_desc, run_datetime, run_duration_seconds, retries_attempted, message)
                  VALUES ($1, $2, $3, $4, $5, $6, $7, true, 'Database Maintenance', 0, '(Job outcome)', 1, 'Succeeded', $8, 10000, 0, 'The job succeeded.')",
                IdBase + 900, DateTime.SpecifyKind(AsOf.AddDays(1), DateTimeKind.Unspecified), ServerId, ServerName, 9000L, "job-" + IndexJob, IndexJob,
                LocalDay(1).AddHours(1));
        }, async (postgres, ct) =>
        {
            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, ServerName, lookback_days: 14, as_of: AsOfText, cancellationToken: ct));
            Assert.Equal("ok", root.GetProperty("maintenance_status").GetString());
            var maintenance = root.GetProperty("maintenance");
            var assumptions = maintenance.GetProperty("assumptions").EnumerateArray().Select(a => a.GetString()).ToList();
            Assert.Contains(MaintenanceWindowProjection.JobHistoryNotCollectedYetAssumption, assumptions);
            Assert.DoesNotContain(MaintenanceWindowProjection.BackupsOutsideAgentAssumption, assumptions);
            Assert.Equal(0, Assert.Single(maintenance.GetProperty("jobs").EnumerateArray()).GetProperty("fitted_runs").GetInt32());
        });
    }

    [Fact]
    public async Task ThePlanRiskAndResizeReads_StartWhileTheLoadHoursReadIsHeld()
    {
        /* #11404: the load hours read is the last read of the CPU read and starts after the CPU hours came in. Its hook waits until
           plan_risk's plans read hook has run (its ranking, the first store command of the section, has answered) and resize's query
           hours read hook has run. Started when the CPU hours came in, both run while the load hours read is held. Started at the
           fan-out, neither runs until the hold ends, so the hold gives up at the bound and the test reports it. */
        await WithStoreAsync(tagged: true, PeakAndQueryCpuAsync, async (postgres, ct) =>
        {
            var rankAnswered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var resizeStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var gaveUp = false;
            DarlingHeadroomReader.TestOnlyBeforeLoadHoursRead.Value = async t =>
            {
                var both = Task.WhenAll(rankAnswered.Task, resizeStarted.Task);
                await Task.WhenAny(both, Task.Delay(TimeSpan.FromSeconds(20), t));
                gaveUp = !both.IsCompleted;
            };
            DarlingMcpHeadroomPlanRisk.TestOnlyBeforePlansRead.Value = _ =>
            {
                rankAnswered.TrySetResult();
                return Task.CompletedTask;
            };
            DarlingMcpHeadroomResizeSection.TestOnlyBeforeQueryHoursRead.Value = _ =>
            {
                resizeStarted.TrySetResult();
                return Task.CompletedTask;
            };
            string json;
            try
            {
                json = await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, ServerName, lookback_days: 14, as_of: AsOfText, cancellationToken: ct);
            }
            finally
            {
                DarlingHeadroomReader.TestOnlyBeforeLoadHoursRead.Value = null;
                DarlingMcpHeadroomPlanRisk.TestOnlyBeforePlansRead.Value = null;
                DarlingMcpHeadroomResizeSection.TestOnlyBeforeQueryHoursRead.Value = null;
            }

            Assert.False(gaveUp, "plan_risk's ranking and resize's read did not start while the load hours read was held");
            var root = Parse(json);
            Assert.False(root.TryGetProperty("status", out _), root.ToString());
            var planRisk = root.GetProperty("plan_risk");
            Assert.NotEqual("failed", planRisk.GetProperty("state").GetString());
            Assert.True(planRisk.GetProperty("queries_checked").GetInt32() > 0, planRisk.ToString());
            Assert.NotEqual("failed", root.GetProperty("resize").GetProperty("state").GetString());
        });
    }

    [Fact]
    public async Task AThrowAfterThePlanRiskAndResizeReadsStart_EndsBoth_BeforeTheCallAnswers()
    {
        /* #11404: plan_risk and resize each wait at a seam on the token their section reads on, and the load hours read throws once both
           are there. The call answers the throw's own error, and answers only after both ended on the cancel it made: resize's seam is
           awaited by its section, so it has ended when the call answers, and plan_risk's ended on the cancel. */
        const string Fault = "the load hours read's own fault";
        await WithStoreAsync(tagged: true, PeakAndQueryCpuAsync, async (postgres, ct) =>
        {
            Hold resize = new(), planRisk = new();
            DarlingMcpHeadroomResizeSection.TestOnlyBeforeQueryHoursRead.Value = resize.WaitAsync;
            DarlingMcpHeadroomPlanRisk.TestOnlyBeforePlansRead.Value = planRisk.WaitAsync;
            DarlingHeadroomReader.TestOnlyBeforeLoadHoursRead.Value = async t =>
            {
                /* The bound only turns a section that never reaches its seam into a failure instead of a hang. */
                await Task.WhenAll(resize.Entered.Task, planRisk.Entered.Task).WaitAsync(TimeSpan.FromSeconds(30), t);
                throw new InvalidOperationException(Fault);
            };
            var log = new CapturingTestLogger();
            string json;
            try
            {
                json = await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, ServerName, lookback_days: 14, as_of: AsOfText, logger: log, cancellationToken: ct);
            }
            finally
            {
                DarlingHeadroomReader.TestOnlyBeforeLoadHoursRead.Value = null;
                DarlingMcpHeadroomResizeSection.TestOnlyBeforeQueryHoursRead.Value = null;
                DarlingMcpHeadroomPlanRisk.TestOnlyBeforePlansRead.Value = null;
            }

            var root = Parse(json);
            Assert.Equal("error", root.GetProperty("status").GetString());
            Assert.Equal("Error during get_headroom_projection: " + Fault, root.GetProperty("message").GetString());
            Assert.True(resize.Ended.Task.IsCompleted);
            Assert.True(await resize.Ended.Task);
            Assert.True(await planRisk.Ended.Task.WaitAsync(ct));
            Assert.DoesNotContain(log.Lines, l => l.Contains("read for server", StringComparison.Ordinal) && l.Contains("failed", StringComparison.Ordinal));
        });
    }

    [Fact]
    public async Task ATenantsRefusalAfterThePlanRiskAndResizeReadsStart_EndsBoth_BeforeTheCallAnswers()
    {
        /* #11404: the same two seams, held, and the load hours read lets go once both are there. The tenants include list names no
           database, so the call refuses after the CPU read, with plan_risk and resize already started. It answers the refusal, and
           answers only after both ended on the cancel it made. */
        await WithStoreAsync(tagged: true, PeakAndQueryCpuAsync, async (postgres, ct) =>
        {
            Hold resize = new(), planRisk = new();
            DarlingMcpHeadroomResizeSection.TestOnlyBeforeQueryHoursRead.Value = resize.WaitAsync;
            DarlingMcpHeadroomPlanRisk.TestOnlyBeforePlansRead.Value = planRisk.WaitAsync;
            DarlingHeadroomReader.TestOnlyBeforeLoadHoursRead.Value = t =>
                Task.WhenAll(resize.Entered.Task, planRisk.Entered.Task).WaitAsync(TimeSpan.FromSeconds(30), t);
            string json;
            try
            {
                json = await DarlingMcpHeadroomTools.ProjectAsync(postgres, ServerName, null, 14, 28, 1.0, null, false, AsOfText, 0,
                    1, null, null, "NoSuchDatabase", null, TimeSpan.FromSeconds(DarlingMcpHeadroomTenants.ReadSeconds), null, null, ct);
            }
            finally
            {
                DarlingHeadroomReader.TestOnlyBeforeLoadHoursRead.Value = null;
                DarlingMcpHeadroomResizeSection.TestOnlyBeforeQueryHoursRead.Value = null;
                DarlingMcpHeadroomPlanRisk.TestOnlyBeforePlansRead.Value = null;
            }

            Assert.Contains("Invalid tenant_include value", json, StringComparison.Ordinal);
            Assert.True(resize.Ended.Task.IsCompleted);
            Assert.True(await resize.Ended.Task);
            Assert.True(await planRisk.Ended.Task.WaitAsync(ct));
        });
    }

    [Fact]
    public async Task TheAnswersPlanRiskAndResizeNodes_HoldTheValuesOfTheSeededStore()
    {
        /* #11404: plan_risk and resize start when the CPU hours come in and are built at the fan-out, and their nodes are what the call
           answered when they started at the fan-out. The store is the class's: two queries of hourly CPU over 14 days with no stored plan,
           on a server whose Wednesday 14:00 CPU is 95% over 336 counted hours on 8 CPUs, so resize states the 2-core gap and plan_risk
           checks both queries and reads no plan. */
        await WithStoreAsync(tagged: true, PeakAndQueryCpuAsync, async (postgres, ct) =>
        {
            var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, ServerName, lookback_days: 14, as_of: AsOfText, cancellationToken: ct));
            Assert.False(root.TryGetProperty("status", out _), root.ToString());

            var planRisk = root.GetProperty("plan_risk");
            Assert.Equal("unavailable", planRisk.GetProperty("state").GetString());
            Assert.Equal(2, planRisk.GetProperty("queries_checked").GetInt32());
            Assert.Equal(0, planRisk.GetProperty("plans_parsed").GetInt32());
            Assert.Equal(2, planRisk.GetProperty("plans_missing").GetInt32());
            Assert.Equal(0, planRisk.GetProperty("plans_too_large").GetInt32());
            Assert.Empty(planRisk.GetProperty("queries").EnumerateArray());
            Assert.True(planRisk.GetProperty("spills_read").GetBoolean());

            var resize = root.GetProperty("resize");
            Assert.Equal(ResizeEngine.StateCoresGap, resize.GetProperty("state").GetString());
            Assert.False(resize.GetProperty("low_confidence").GetBoolean());
            Assert.Equal(336, resize.GetProperty("counted_hours").GetInt32());
            var gap = resize.GetProperty("gap");
            Assert.Equal(8, gap.GetProperty("today_cpu_count").GetInt32());
            Assert.Equal(10, gap.GetProperty("cores_needed").GetInt32());
            Assert.Equal(2, gap.GetProperty("gap_cores").GetInt32());
            Assert.Equal(95, gap.GetProperty("projected_peak_percent").GetDouble());
            Assert.True(gap.GetProperty("best_case").GetBoolean());
            Assert.Equal(JsonValueKind.Null, resize.GetProperty("resize").ValueKind);
        });
    }
}
