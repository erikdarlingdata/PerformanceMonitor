/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;

namespace Darling.Tests;

/// <summary>
/// #11715 phase 2: the service-state steps of the Darling speed-budget seed. The seeder writes raw rows a day at a time and calls these around
/// them, so the store ends in the state the service leaves it: partitions made ahead of the clock, the continuous aggregates refreshed up to
/// their policies' <c>end_offset</c> and the chunks older than their policies' <c>compress_after</c> compressed as each day closes (the service's
/// own timeline, which also keeps the disk peak near two raw days), then the baselines, every store builder and VACUUM ANALYZE at the end.
/// Every step calls the product's own code where it exists. The only code of ours is the loop that refreshes and compresses by what
/// <c>timescaledb_information.jobs</c> says, because the service does that through TimescaleDB's job scheduler, which a seed cannot wait on.
/// </summary>
internal sealed class DarlingSpeedBudgetState : IDarlingSeedPhases
{
    /// <summary>The most ticks of one builder the finish runs. A builder that still reports work after this many is left to the first-call pass's note.</summary>
    private const int MaxTicksPerBuilder = 400;

    private readonly ILogger _logger;

    public DarlingSpeedBudgetState()
        : this(NullLogger.Instance)
    {
    }

    internal DarlingSpeedBudgetState(ILogger logger) => _logger = logger;

    /// <summary>The ticks each builder ran in <see cref="FinishAsync"/>, by builder name: what a caller reads to see that a catch-up looped.</summary>
    public Dictionary<string, int> BuilderTicks { get; } = new(StringComparer.Ordinal);

    /// <summary>
    /// How long a step of <see cref="FinishAsync"/> took that <c>DarlingSeeded.Timings</c> cannot name, because the store times <see cref="FinishAsync"/>
    /// as one phase. <c>policy_jobs_run</c> is the single run of every TimescaleDB policy job.
    /// </summary>
    public Dictionary<string, TimeSpan> Timings { get; } = new(StringComparer.Ordinal);

    public async Task BeforeInsertsAsync(string connectionString, DateTime startUtc, DateTime endUtc, CancellationToken ct)
    {
        await using var connection = await OpenAsync(connectionString, ct);
        await RunPartitionPassesAsync(connection, startUtc, ct);
    }

    public async Task AfterDayAsync(string connectionString, DateTime dayStartUtc, DateTime dayEndUtc, CancellationToken ct)
    {
        await using var connection = await OpenAsync(connectionString, ct);

        /* The next day's partitions, made at the close of this one: the pass makes today and three days ahead, so one pass at the start
           would leave the week's last days to DEFAULT. */
        await RunPartitionPassesAsync(connection, dayEndUtc, ct);
        await RefreshAggregatesAsync(connection, dayEndUtc, ct);
        await CompressByPolicyAsync(connection, dayEndUtc, ct);
    }

    public async Task FinishAsync(string connectionString, DateTime endUtc, CancellationToken ct)
    {
        await using (var connection = await OpenAsync(connectionString, ct))
        {
            await RunPartitionPassesAsync(connection, endUtc, ct);

            /* No clock parameter: it reads the real UtcNow for its horizon, which is the seed's end when the seed ends now. */
            await TimescaleSupport.BackfillBaselineAggregatesAsync(connection, _logger, ct);
            await RefreshAggregatesAsync(connection, endUtc, ct);
        }

        await RunBuildersAsync(connectionString, endUtc, ct);

        await using (var connection = await OpenAsync(connectionString, ct))
        {
            /* The rollups the builders wrote, and anything the day slices left, by the same policies. */
            await CompressByPolicyAsync(connection, endUtc, ct);

            /* #11715: every policy job runs once to completion before the VACUUM, so nothing the policies would do is left for the first-call pass. */
            var jobsWatch = Stopwatch.StartNew();
            //RED await RunPolicyJobsOnceAsync(connection, ct);
            Timings["policy_jobs_run"] = jobsWatch.Elapsed;

            /* A live store has autovacuum statistics, so the first call plans on them. */
            await using var vacuum = new NpgsqlCommand("VACUUM (ANALYZE)", connection) { CommandTimeout = 0 };
            await vacuum.ExecuteNonQueryAsync(ct);

            //RED await MoveJobStartsPastThePassAsync(connection, ct);
        }
    }

    /// <summary>
    /// Runs each TimescaleDB policy job of the store schema once, oldest next start first, and waits for it. The first-call pass restarts
    /// PostgreSQL before every call, and on each start the scheduler runs every job whose next start has passed: a seed that leaves them all
    /// overdue makes a long job (a compression or a refresh over days of rows) land inside the call being timed, and a restart that cuts it
    /// short leaves it overdue again for the next call. A store the service has run for days does not have every policy job overdue at once.
    /// </summary>
    internal static async Task RunPolicyJobsOnceAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var jobs = new List<int>();
        await using (var read = new NpgsqlCommand(
            $@"SELECT job_id FROM timescaledb_information.jobs
               WHERE proc_name LIKE 'policy\_%' AND hypertable_schema = '{PgSchemaGenerator.CollectSchema}'
               ORDER BY next_start NULLS FIRST, job_id",
            connection))
        await using (var reader = await read.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                jobs.Add(reader.GetInt32(0));
            }
        }

        foreach (var jobId in jobs)
        {
            await using var run = new NpgsqlCommand("CALL run_job($1)", connection) { CommandTimeout = 0 };
            run.Parameters.AddWithValue(jobId);
            await run.ExecuteNonQueryAsync(ct);
        }
    }

    /// <summary>
    /// Moves the next start of every scheduled job past the pass, so a restart finds no job due. The jobs stay scheduled: the store reads that
    /// report job state (job runs, maintenance readiness, compression health) must still see them.
    /// </summary>
    internal static async Task MoveJobStartsPastThePassAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var move = new NpgsqlCommand(
            @"SELECT alter_job(job_id, next_start => now() + interval '12 hours')
              FROM timescaledb_information.jobs
              WHERE scheduled",
            connection) { CommandTimeout = 0 };
        await move.ExecuteNonQueryAsync(ct);
    }

    private static async Task<NpgsqlConnection> OpenAsync(string connectionString, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(connectionString) { CommandTimeout = 0, Pooling = false }.ConnectionString);
        await connection.OpenAsync(ct);

        /* The chunk bounds TimescaleDB reports for a naive timestamp dimension are timestamptz, read in the session's zone. */
        await using var zone = new NpgsqlCommand("SET TIME ZONE 'UTC'", connection);
        await zone.ExecuteNonQueryAsync(ct);
        return connection;
    }

    private async Task RunPartitionPassesAsync(NpgsqlConnection connection, DateTime clockUtc, CancellationToken ct)
    {
        await QueryStoreIntervalPartitions.RunMaintenancePassAsync(connection, clockUtc, _logger, ct);
        await PlanContentPartitions.RunCreateAheadAsync(connection, clockUtc, _logger, ct);
    }

    private static string Literal(DateTime value) =>
        "'" + DateTime.SpecifyKind(value, DateTimeKind.Unspecified).ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture) + "'::timestamp";

    /// <summary>The continuous aggregates in the product's order: the hourly list (the baselines last), the daily list, then the rest of the catalog that has a refresh job.</summary>
    internal static IReadOnlyList<string> RefreshOrder(IEnumerable<string> viewsWithRefreshJob)
    {
        var withJob = viewsWithRefreshJob.ToHashSet(StringComparer.Ordinal);
        var ordered = TimescaleSupport.HourlyRefreshPhaseOrder
            .Concat(TimescaleSupport.DailyAggregates.Select(a => a.View))
            .Concat(TimescaleSupport.OffGridAggregates.Select(a => a.View))
            .Where(withJob.Contains)
            .Distinct(StringComparer.Ordinal)
            .ToList();
        ordered.AddRange(withJob.Except(ordered, StringComparer.Ordinal).OrderBy(v => v, StringComparer.Ordinal));
        return ordered;
    }

    /// <summary>
    /// Refreshes every continuous aggregate up to its refresh policy's <c>end_offset</c> before <paramref name="nowUtc"/>, the window the
    /// service's job refreshes at that time. The start is open: only the regions the day's inserts invalidated are rebuilt.
    /// </summary>
    internal static async Task RefreshAggregatesAsync(NpgsqlConnection connection, DateTime nowUtc, CancellationToken ct)
    {
        var ends = new Dictionary<string, string>(StringComparer.Ordinal);
        await using (var read = new NpgsqlCommand(
            $@"SELECT hypertable_name,
                      CASE WHEN config->>'end_offset' IS NULL THEN {Literal(nowUtc)}
                           ELSE {Literal(nowUtc)} - (config->>'end_offset')::interval END::text
               FROM timescaledb_information.jobs
               WHERE proc_name = 'policy_refresh_continuous_aggregate' AND hypertable_schema = '{PgSchemaGenerator.CollectSchema}'",
            connection))
        await using (var reader = await read.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                ends[reader.GetString(0)] = reader.GetString(1);
            }
        }

        foreach (var view in RefreshOrder(ends.Keys))
        {
            await using var refresh = new NpgsqlCommand(
                $"CALL refresh_continuous_aggregate('{PgSchemaGenerator.CollectSchema}.{view}', NULL, '{ends[view]}'::timestamp)", connection) { CommandTimeout = 0 };
            await refresh.ExecuteNonQueryAsync(ct);
        }
    }

    /// <summary>
    /// Compresses every chunk older than its compression policy's <c>compress_after</c> before <paramref name="nowUtc"/>: the chunks whose upper
    /// bound the policy's job would take at that time. A continuous aggregate's policy names its user view, and its chunks sit in the
    /// materialization hypertable.
    /// </summary>
    internal static async Task CompressByPolicyAsync(NpgsqlConnection connection, DateTime nowUtc, CancellationToken ct)
    {
        var chunks = new List<string>();
        await using (var read = new NpgsqlCommand(
            $@"SELECT format('%I.%I', c.chunk_schema, c.chunk_name)
               FROM timescaledb_information.jobs j
               LEFT JOIN timescaledb_information.continuous_aggregates ca
                      ON ca.view_schema = j.hypertable_schema AND ca.view_name = j.hypertable_name
               JOIN timescaledb_information.chunks c
                      ON c.hypertable_schema = COALESCE(ca.materialization_hypertable_schema, j.hypertable_schema)
                     AND c.hypertable_name = COALESCE(ca.materialization_hypertable_name, j.hypertable_name)
               WHERE j.proc_name = 'policy_compression'
                 AND NOT c.is_compressed
                 AND c.range_end <= ({Literal(nowUtc)} - (j.config->>'compress_after')::interval)::timestamptz
               ORDER BY c.chunk_schema, c.chunk_name",
            connection))
        await using (var reader = await read.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                chunks.Add(reader.GetString(0));
            }
        }

        foreach (var chunk in chunks)
        {
            await using var compress = new NpgsqlCommand("SELECT compress_chunk($1::regclass, if_not_compressed => true)", connection) { CommandTimeout = 0 };
            compress.Parameters.AddWithValue(chunk);
            await compress.ExecuteNonQueryAsync(ct);
        }
    }

    /// <summary>
    /// Each builder tick of the hourly store-maintenance tick and the query_stats catch-up, run with the clock at <paramref name="endUtc"/> and
    /// repeated while the builder reports work left, in the order the service runs them. Left out: the Overview baseline writer, which
    /// needs the analysis service's entry provider and so a running worker.
    /// </summary>
    private async Task RunBuildersAsync(string connectionString, DateTime endUtc, CancellationToken ct)
    {
        await using var source = NpgsqlDataSource.Create(
            new NpgsqlConnectionStringBuilder(connectionString) { CommandTimeout = 0 }.ConnectionString);

        var none = Array.Empty<ScheduleOverride>();
        var statsDays = DarlingRetention.EffectivePurgeRetentionDays("query_stats", StoreConfigProvider.ResolveFleetRetentionDays("query_stats", none));
        var wideDays = DarlingRetention.QueryStoreIntervalWideRetentionDays;

        /* The query_stats catch-up first: the service runs it after a tick that left hours behind, and the hourly tick's builders read what it builds. */
        await LoopAsync("query_stats_host_hourly", async () =>
        {
            var tick = await QueryStatsHostHourly.RunTickAsync(source, endUtc, statsDays, _logger, ct);
            return HourlyBuilderCatchUp.LeftWorkBehind(tick.HoursBuilt, tick.Failed, tick.Deferred, QueryStatsHostHourly.MaxHoursPerTick);
        });
        await LoopAsync("query_heatmap_hourly", async () =>
        {
            var tick = await QueryHeatmapHourly.RunTickAsync(source, endUtc, statsDays, _logger, ct);
            return HourlyBuilderCatchUp.LeftWorkBehind(tick.HoursBuilt, tick.Failed, tick.Deferred, QueryStatsHostHourly.MaxHoursPerTick);
        });
        await LoopAsync("query_stats_io_daily_count", async () =>
        {
            var pass = await QueryStatsIoDailyCount.RunPassAsync(source, _logger, ct);
            return pass.CaughtUp > 0 && !pass.Skipped;
        });
        await LoopAsync("pg_io_stats_hourly", async () =>
        {
            var tick = await PgIoStatsHourlyBuilder.RunTickAsync(source, endUtc, _logger, ct);
            return tick.Deferred > 0 && tick.Built > 0;
        });
        await LoopAsync("plan_regression_daily", async () =>
        {
            var tick = await PlanRegressionDaily.RunTickAsync(source, endUtc, _logger, ct);
            return tick.Deferred > 0 && tick.Built > 0;
        });
        await LoopAsync("query_store_compose_stamp", async () =>
        {
            var tick = await QueryStoreComposeStamp.RunTickAsync(source, endUtc, wideDays, _logger, ct);
            return tick.Deferred > 0 && tick.BuiltStale + tick.BuiltMissing + tick.DaysBuilt + tick.BuiltBacklog > 0;
        });
        await LoopAsync("query_store_top_daily", async () =>
        {
            var tick = await QueryStoreTopDaily.RunTickAsync(source, endUtc, wideDays, _logger, ct);
            return tick.Deferred > 0 && tick.Built > 0;
        });
        await LoopAsync("object_executions_daily", async () =>
        {
            var tick = await ObjectExecutionsDaily.RunTickAsync(source, endUtc, _logger, ct);
            return tick.Deferred > 0 && tick.Copied > 0;
        });
        await LoopAsync("object_references_daily", async () =>
        {
            var tick = await ObjectReferencesDaily.RunTickAsync(source, endUtc, _logger, ct);
            return tick.Deferred > 0 && tick.Built > 0;
        });
        await LoopAsync("job_outcome_daily", async () =>
        {
            var tick = await JobOutcomeDaily.RunTickAsync(source, endUtc, _logger, ct);
            return tick.Deferred && tick.Steps > 0;
        });

        /* No clock parameter: its steps read the real UtcNow, which is the seed's end when the seed ends now. */
        await LoopAsync("object_usage_chain", async () =>
        {
            var tick = await ObjectUsageChainTick.RunTickAsync(source, _logger, ct);
            return tick.Deferred && tick.Steps > 0;
        });
        await LoopAsync("query_store_closed_day", async () =>
        {
            var tick = await QueryStoreClosedDayRollup.RunTickAsync(
                source, endUtc, wideDays, DarlingRetention.QueryStoreStatsPurgeRetentionDays(none), _logger, ct);
            return tick.Deferred > 0 && tick.Built + tick.HoursBuilt > 0;
        });
    }

    private async Task LoopAsync(string name, Func<Task<bool>> tickLeftWork)
    {
        var ticks = 0;
        do
        {
            ticks++;
        }
        while (await tickLeftWork() && ticks < MaxTicksPerBuilder);

        BuilderTicks[name] = ticks;
    }
}
