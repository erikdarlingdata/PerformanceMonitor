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
    /// <summary>The most ticks of one builder the finish runs. A builder that still builds work after this many is stuck, and the finish fails naming it.</summary>
    private const int MaxTicksPerBuilder = 400;

    /// <summary>The most passes of the materialization hole repair <see cref="SettleRawRetentionAsync"/> runs before it stamps the epoch.</summary>
    private const int MaxHoleRepairPasses = 4;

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
    /// as one phase. <c>policy_jobs_run</c> is the single run of every TimescaleDB policy job. <c>query_store_latest_apply</c> and <c>query_store_wide_apply</c>
    /// are the time the two interval tables' applies took in all the days' batches, which run in <see cref="AfterDayAsync"/>.
    /// </summary>
    public Dictionary<string, TimeSpan> Timings { get; } = new(StringComparer.Ordinal);

    public async Task BeforeInsertsAsync(string connectionString, DateTime startUtc, DateTime endUtc, CancellationToken ct)
    {
        await using var connection = await OpenAsync(connectionString, ct);

        /* #11715: the Query Store history starts QueryStoreExtraDays before the week, so the first partition pass is made from there and the wide table has a
           day partition for each of those days (the pass makes none below its clock). */
        var queryStoreStartUtc = startUtc.AddDays(-DarlingSpeedBudgetStore.QueryStoreExtraDays);
        await RunPartitionPassesAsync(connection, queryStoreStartUtc, ct);

        /* #11715: the store the window stands for was created before it began, so its ledger counts from the window's first whole hour. The V164 rung
           sets counted_since to the hour after the store is migrated, which is after the seed's whole window, and both hourly builders start at it. */
        var firstWholeHour = new DateTime(startUtc.Year, startUtc.Month, startUtc.Day, startUtc.Hour, 0, 0, DateTimeKind.Unspecified);
        if (firstWholeHour < startUtc)
        {
            firstWholeHour = firstWholeHour.AddHours(1);
        }

        await QueryStatsLedgerSeed.SetCountedSinceAsync(connection, firstWholeHour, ct);

        /* #11715: the Query Store wide table's coverage claim, made the way the service makes it before a server's first batch: the server has no raw row
           yet, so filled_since is the writer's clock. A mature server's claim is older than its table's floor (the purge has cut since), so the clock is
           QueryStoreFilledBeforeDays before the history's start and the server is not a young one for clause 3. Reads of a settled store answer from the
           table because this claim covers their window, and the batches AfterDayAsync applies keep it whole. */
        var filledClockUtc = queryStoreStartUtc.AddDays(-DarlingSpeedBudgetStore.QueryStoreFilledBeforeDays);
        var serverIds = await ReadSqlServerIdsAsync(connection, ct);
        if (serverIds.Count > 0)
        {
            /* The service prepares the latest table's claim and then the wide table's for every batch (DarlingCollectorRunner, one coverage row each), and the two
               tables' claims are as old as each other here, so a read that needs both finds the same history behind each. */
            var latest = new QueryStoreIntervalLatest(_logger, () => filledClockUtc);
            var wide = new QueryStoreIntervalWide(_logger, () => filledClockUtc);
            foreach (var serverId in serverIds)
            {
                Assert(await latest.PrepareServerAsync(connection, serverId, 0, ct), $"The Query Store latest writer could not prepare server {serverId}.");
                Assert(await wide.PrepareServerAsync(connection, serverId, 0, ct), $"The Query Store wide writer could not prepare server {serverId}.");
            }

            _latest = latest;
            _wide = wide;

            await WriteQueryStoreCollectionLogAsync(connection, serverIds, queryStoreStartUtc, endUtc, ct);
        }
    }

    /// <summary>The cadence of the Query Store collection log rows the seed writes, in minutes, well inside <see cref="QueryStoreIntervalWide.MaxBelowFloorCadence"/>.</summary>
    internal const int QueryStoreLogCadenceMinutes = 15;

    /// <summary>
    /// #11715: the successful <c>query_store</c> runs the service logs for every collection, over the whole Query Store history from the midnight of its first day. A read that goes
    /// below raw's floor (<c>QueryStoreIntervalWide.CadenceAllowsAsync</c>, for the wide and the latest table) asks the log for the largest gap in the three days from its table's
    /// floor day, and answers raw's floor when that gap is over <see cref="QueryStoreIntervalWide.MaxBelowFloorCadence"/>. The seeder writes the generic log rows for the week only,
    /// and the days before it hold none, so the gap from the floor day's midnight to the week's first row was days long and a 24 hour regression read took its baseline
    /// from raw's few days, not from the interval tables' week.
    /// </summary>
    private static async Task WriteQueryStoreCollectionLogAsync(NpgsqlConnection connection, IReadOnlyList<int> serverIds, DateTime queryStoreStartUtc, DateTime endUtc, CancellationToken ct)
    {
        await using var insert = new NpgsqlCommand(
            @"INSERT INTO collect.collection_log (log_id, collection_time, server_id, collector_name, status, rows_collected, duration_ms)
              SELECT 9100000000000 + s.ord * 1000000 + n.i, $1 + n.i * ($2 * INTERVAL '1 minute'), s.server_id, 'query_store', 'SUCCESS', 3, 40
              FROM unnest($3::integer[]) WITH ORDINALITY AS s(server_id, ord)
              CROSS JOIN generate_series(0, $4::integer) AS n(i)", connection) { CommandTimeout = 0 };
        var first = DateTime.SpecifyKind(queryStoreStartUtc.Date, DateTimeKind.Unspecified);
        insert.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, first);
        insert.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Integer, QueryStoreLogCadenceMinutes);
        insert.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Integer, serverIds.ToArray());
        insert.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Integer, (int)((endUtc - first).TotalMinutes / QueryStoreLogCadenceMinutes));
        await insert.ExecuteNonQueryAsync(ct);
    }

    private QueryStoreIntervalLatest? _latest;
    private QueryStoreIntervalWide? _wide;

    private static void Assert(bool ok, string message)
    {
        if (!ok)
        {
            throw new InvalidOperationException(message);
        }
    }

    /// <summary>The registered SQL Server targets (the engine is NULL for a PostgreSQL one): the servers whose Query Store the service fills.</summary>
    private static async Task<List<int>> ReadSqlServerIdsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var ids = new List<int>();
        await using var read = new NpgsqlCommand("SELECT server_id FROM config.config_monitored_servers WHERE engine IS NOT NULL ORDER BY server_id", connection);
        await using var reader = await read.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            ids.Add(reader.GetInt32(0));
        }

        return ids;
    }

    /// <summary>
    /// #11715: the service's own applies for each raw Query Store batch the day holds, oldest first and one transaction each, as the collector's COPY runs them: the
    /// latest-snapshot table (<see cref="QueryStoreIntervalLatest.ApplyBatchAsync"/>) and then the wide table (<see cref="QueryStoreIntervalWide.ApplyBatchAsync"/>).
    /// Neither table is written from raw anywhere else, so each holds what a fill would, and each coverage row's <c>applied_through</c> reaches the day's last batch.
    /// The latest table is what <c>RegressionSpans.CostFromLatest</c> starts a 24 hour regression read's baseline from, and what <c>PlanRegressionDaily</c> builds from.
    /// </summary>
    private async Task ApplyQueryStoreIntervalsAsync(NpgsqlConnection connection, DateTime dayStartUtc, DateTime dayEndUtc, CancellationToken ct)
    {
        if (_wide is null || _latest is null)
        {
            return;
        }

        var batches = new List<(int ServerId, DateTime CollectionTime, string[] Databases)>();
        await using (var read = new NpgsqlCommand(
            @"SELECT server_id, collection_time, array_agg(DISTINCT database_name ORDER BY database_name)
              FROM collect.query_store_stats
              WHERE collection_time >= $1 AND collection_time < $2
              GROUP BY server_id, collection_time
              ORDER BY collection_time, server_id", connection) { CommandTimeout = 0 })
        {
            read.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, DateTime.SpecifyKind(dayStartUtc, DateTimeKind.Unspecified));
            read.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, DateTime.SpecifyKind(dayEndUtc, DateTimeKind.Unspecified));
            await using var reader = await read.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                batches.Add((reader.GetInt32(0), reader.GetDateTime(1), reader.GetFieldValue<string[]>(2)));
            }
        }

        foreach (var (serverId, collectionTime, databases) in batches)
        {
            await using var transaction = await connection.BeginTransactionAsync(ct);

            var latestWatch = Stopwatch.StartNew();
            var latestResult = await _latest.ApplyBatchAsync(connection, transaction, serverId, collectionTime, databases, skipApply: false, 0, ct);
            AddTiming("query_store_latest_apply", latestWatch.Elapsed);
            Assert(latestResult == QueryStoreIntervalLatest.ApplyResult.Applied, $"The Query Store latest apply for server {serverId} at {collectionTime:o} was recorded as pending.");

            var wideWatch = Stopwatch.StartNew();
            var wideResult = await _wide.ApplyBatchAsync(connection, transaction, serverId, collectionTime, databases, skipApply: false, 0, ct);
            AddTiming("query_store_wide_apply", wideWatch.Elapsed);
            Assert(wideResult == QueryStoreIntervalWide.ApplyResult.Applied, $"The Query Store wide apply for server {serverId} at {collectionTime:o} was recorded as pending.");

            await transaction.CommitAsync(ct);
        }
    }

    private void AddTiming(string name, TimeSpan elapsed) =>
        Timings[name] = Timings.TryGetValue(name, out var total) ? total + elapsed : elapsed;

    public async Task AfterDayAsync(string connectionString, DateTime dayStartUtc, DateTime dayEndUtc, CancellationToken ct)
    {
        /* #11715: the day statements stamp whole seconds, so a bound with a fraction would put the day's first collection in the previous day's range. */
        dayStartUtc = new DateTime(dayStartUtc.Ticks - dayStartUtc.Ticks % TimeSpan.TicksPerSecond, dayStartUtc.Kind);
        dayEndUtc = new DateTime(dayEndUtc.Ticks - dayEndUtc.Ticks % TimeSpan.TicksPerSecond, dayEndUtc.Kind);

        await using var connection = await OpenAsync(connectionString, ct);
        await ApplyQueryStoreIntervalsAsync(connection, dayStartUtc, dayEndUtc, ct);

        /* The next day's partitions, made at the close of this one: the pass makes today and three days ahead, so one pass at the start
           would leave the week's last days to DEFAULT. */
        await RunPartitionPassesAsync(connection, dayEndUtc, ct);

        /* #11715: the ledger rows the collector's COPY writes with each batch, here for the whole day at once and before the day's chunk can be compressed. */
        await QueryStatsLedgerSeed.RecountAsync(connection, dayStartUtc, dayEndUtc, ct);
        /* #11775: the day's raw rows are stamped at the whole second of the day's start (the seed's TIMESTAMP literals carry no fraction), so the day's collections
           begin at that whole second, before the sub-second start the store passes here. With the start as given, each day's first collection fell in the previous day's
           range, before it was written, and had no summary row: a hole inside the window that the covered read does not see. */
        await WriteCollectionSummariesAsync(connection, WholeSecond(dayStartUtc), WholeSecond(dayEndUtc), ct);

        /* #11715: the interval length a normal server holds, in the day's captures, before the day's chunk can be compressed. */
        await SetQueryStoreIntervalLengthAsync(connection, dayStartUtc, dayEndUtc, ct);
        await RefreshAggregatesAsync(connection, dayEndUtc, ct);
        await CompressByPolicyAsync(connection, dayEndUtc, ct);
    }

    /// <summary>
    /// #11775: the per-collection rows the collector writes in the same transaction as its raw batch, here for the collections in [<paramref name="fromUtc"/>, <paramref name="toUtc"/>):
    /// <c>query_stats_collection</c> (<see cref="QueryStatsCollectionSummary.UpsertSql"/>'s aggregate) and <c>procedure_stats_totals</c> (<see cref="ProcedureStatsTotals.UpsertSql"/>'s).
    /// The duration trends read these in place of the raw rows once they cover the window, so a seeded store without them made both tools read a whole day of raw rows
    /// (360,000 buffers) that a running service's store does not. The rows go in in key order, as the collector appends them, because a hash aggregate's order scatters one
    /// day's rows over the table's pages and the trends' index scan then pins a page per row (23,477 buffers for 16,437 rows at scale 0.03). A server's floor row is written only where the service finds a hole, so none is written here.
    /// </summary>
    internal static async Task WriteCollectionSummariesAsync(NpgsqlConnection connection, DateTime fromUtc, DateTime toUtc, CancellationToken ct)
    {
        foreach (var sql in new[]
        {
            """
            INSERT INTO collect.query_stats_collection (server_id, collection_time, database_name, n, sum_elapsed, sum_exec, max_interval)
            SELECT server_id, collection_time, database_name, COUNT(*), SUM(delta_elapsed_time)::bigint, SUM(delta_execution_count)::bigint, MAX(sample_interval_seconds)
            FROM collect.query_stats
            WHERE collection_time >= $1 AND collection_time < $2
            GROUP BY server_id, collection_time, database_name
            ORDER BY server_id, collection_time, database_name
            ON CONFLICT DO NOTHING
            """,
            """
            INSERT INTO collect.procedure_stats_totals (server_id, collection_time, database_name, total_elapsed_time, total_execution_count, row_count, max_sample_interval_seconds)
            SELECT server_id, collection_time, database_name, SUM(delta_elapsed_time)::bigint, SUM(delta_execution_count)::bigint, COUNT(*), MAX(sample_interval_seconds)
            FROM collect.procedure_stats
            WHERE collection_time >= $1 AND collection_time < $2
            GROUP BY server_id, collection_time, database_name
            ORDER BY server_id, collection_time, database_name
            ON CONFLICT DO NOTHING
            """,
        })
        {
            await using var insert = new NpgsqlCommand(sql, connection) { CommandTimeout = 0 };
            insert.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, DateTime.SpecifyKind(fromUtc, DateTimeKind.Unspecified));
            insert.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, DateTime.SpecifyKind(toUtc, DateTimeKind.Unspecified));
            await insert.ExecuteNonQueryAsync(ct);
        }
    }

    private static DateTime WholeSecond(DateTime value) => new(value.Ticks - value.Ticks % TimeSpan.TicksPerSecond, value.Kind);

    /// <summary>The Query Store interval length of a default server, in minutes.</summary>
    internal const int QueryStoreIntervalLengthMinutes = 60;

    /// <summary>
    /// #11715: the interval length every database's Query Store health capture of the day reports. <see cref="QueryStoreIntervalWide.ResolveEdgeMarginAsync"/>
    /// takes the margin of a read's floor from the longest positive <c>interval_length_minutes</c> of <c>v_query_store_health</c>, and falls back to the
    /// 26 hour <see cref="QueryStoreIntervalWide.PurgeEdgeMargin"/> when a database holds a NULL or zero length. The seeder fills the column from its
    /// type, which is no length a server reports, so a read of the seeded store widened its floor to 26 hours where a 60 minute server's is one hour.
    /// </summary>
    private static async Task SetQueryStoreIntervalLengthAsync(NpgsqlConnection connection, DateTime dayStartUtc, DateTime dayEndUtc, CancellationToken ct)
    {
        await using var update = new NpgsqlCommand(
            @"UPDATE collect.query_store_health SET interval_length_minutes = $1
              WHERE capture_time >= $2 AND capture_time < $3 AND interval_length_minutes IS DISTINCT FROM $1", connection) { CommandTimeout = 0 };
        update.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Bigint, (long)QueryStoreIntervalLengthMinutes);
        update.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, DateTime.SpecifyKind(dayStartUtc, DateTimeKind.Unspecified));
        update.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, DateTime.SpecifyKind(dayEndUtc, DateTimeKind.Unspecified));
        await update.ExecuteNonQueryAsync(ct);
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
        }

        /* #11715: the Query Store read indexes and the self-key backfill, which the service builds in the background 20 minutes after each start. A store
           the pass times is a settled one, so they are built before the policy jobs and the VACUUM. */
        var indexWatch = Stopwatch.StartNew();
        await BuildBackgroundObjectsAsync(connectionString, ct);
        Timings["background_indexes"] = indexWatch.Elapsed;

        await using (var connection = await OpenAsync(connectionString, ct))
        {
            /* #11715: the builders and the wide table's apply have read every raw day by now, so the raw tables are cut to what a settled store holds. */
            var retentionWatch = Stopwatch.StartNew();
            await SettleRawRetentionAsync(connection, ct);
            Timings["raw_retention"] = retentionWatch.Elapsed;
        }

        await using (var connection = await OpenAsync(connectionString, ct))
        {
            /* #11715: every policy job runs once to completion before the VACUUM, so nothing the policies would do is left for the first-call pass. */
            var jobsWatch = Stopwatch.StartNew();
            await EnsureJobExecutionLoggingAsync(connection, ct);
            await RunPolicyJobsOnceAsync(connection, PolicyJobLimit, Timings, ct);
            Timings["policy_jobs_run"] = jobsWatch.Elapsed;

            /* A live store has autovacuum statistics, so the first call plans on them. */
            await using var vacuum = new NpgsqlCommand("VACUUM (ANALYZE)", connection) { CommandTimeout = 0 };
            await vacuum.ExecuteNonQueryAsync(ct);

            await MoveJobStartsPastThePassAsync(connection, ct);
        }
    }

    /// <summary>
    /// #11715: the raw tables <see cref="TimescaleSupport.RawRelations"/> end the seed holding what a settled store holds, <see cref="TimescaleSupport.RawRetentionSpan"/>
    /// of history, not the seed's whole week. The raw retention jobs are never on TimescaleDB's scheduler (#4299), so the policy jobs run after this
    /// never touch them: the service drops raw chunks itself, in <see cref="DarlingWorker.TriggerRawPurgeCoreAsync"/>, once the hourly pass has run the retention sweep
    /// (<see cref="TimescaleSupport.EnsureRetentionPoliciesAsync(NpgsqlConnection, ILogger?, TimescaleSupport.RetentionSweepPass, CancellationToken)"/>) and a
    /// materialization-hole repair has stamped the postmaster start the trigger's epoch check reads. This runs those three in the service's order, each the
    /// product's own entry point, and takes the purge's outcome from the record the trigger writes: a relation whose purge did not run throws with the outcome,
    /// so a rollup that does not cover the seeded history is named instead of left in a store that reads on a shape the field never has.
    /// </summary>
    internal async Task SettleRawRetentionAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        /* The start-path sweep first: it creates the three raw jobs the epoch stamp is written on (a stamp on a store with no job row writes nothing). */
        await TimescaleSupport.EnsureRetentionPoliciesAsync(connection, _logger, TimescaleSupport.RetentionSweepPass.Startup, ct);

        /* A rollup whose chunks go while the repair or the purge's gate reads it looks like one with a hole, so each sweep's armed jobs finish their first run first. */
        await WaitForArmedRollupRetentionAsync(connection, PolicyJobLimit, ct);

        long postmasterEpoch;
        await using (var epochRead = new NpgsqlCommand(TimescaleSupport.PostmasterStartEpochMicrosecondsSql, connection))
        {
            postmasterEpoch = (long)(await epochRead.ExecuteScalarAsync(ct))!;
        }

        /* The service relaunches the repair every hour while a hole is left (a pass caps what it repairs, so a range it deferred is closed by the next one), and the
           purge's hole scan holds the raw table until none is. The seed has no hour to wait, so it runs the same pass again at once, a few times at most. */
        TimescaleSupport.MaterializationHoleRepairSummary summary;
        var pass = 0;
        do
        {
            summary = await TimescaleSupport.RepairMaterializationHolesAsync(connection, _logger, DateTime.UtcNow, ct);
            pass++;
        }
        while (DarlingWorker.RepairEpochStampAllowed(summary) && summary.HolesFound > 0 && pass < MaxHoleRepairPasses);

        if (!DarlingWorker.RepairEpochStampAllowed(summary))
        {
            throw new InvalidOperationException($"The materialization hole repair the raw purge waits on finished with {summary.Failures} failures, so its epoch is not stamped.");
        }

        foreach (var relation in TimescaleSupport.RawRelations)
        {
            await using var stamp = new NpgsqlCommand(TimescaleSupport.RawRepairEpochStampSql(relation), connection) { CommandTimeout = 0 };
            stamp.Parameters.AddWithValue(postmasterEpoch);
            await stamp.ExecuteNonQueryAsync(ct);
        }

        /* The hourly pass: the sweep, then the trigger that reads what the sweep measured. */
        await TimescaleSupport.EnsureRetentionPoliciesAsync(connection, _logger, TimescaleSupport.RetentionSweepPass.Periodic, ct);
        await WaitForArmedRollupRetentionAsync(connection, PolicyJobLimit, ct);
        await DarlingWorker.TriggerRawPurgeCoreAsync(connection, _logger, ct);

        var notRun = new List<string>();
        foreach (var relation in TimescaleSupport.RawRelations)
        {
            var outcome = await TimescaleSupport.ReadRawLastPurgeOutcomeAsync(connection, relation, _logger, ct);
            if (outcome?.Outcome != "ran")
            {
                notRun.Add($"{relation}: {outcome?.Outcome ?? "no record"}");
                if (outcome?.Outcome == "hole")
                {
                    notRun.Add(await DescribeHolesAsync(connection, relation, ct));
                }
            }
        }

        if (notRun.Count > 0)
        {
            throw new InvalidOperationException(
                $"The service's raw purge did not run for {string.Join("; ", notRun)}. The last of {pass} repair passes left {summary.HolesRemaining} holes remaining and {summary.HolesDeferred} deferred.");
        }
    }

    /// <summary>
    /// The rollups of <paramref name="relation"/> that hold a hole now in the range its purge gate scans (#11715): from its oldest chunk to the retention span before now,
    /// the gate's own window. The gate scans a rollup it judged within that rollup's own retention from that horizon only, and this scans it from the oldest chunk, so
    /// buckets the rollup's retention dropped are named here too. The purge's record says only "hole", so a failure that names no rollup and no range cannot be told from one that a second repair pass would close.
    /// </summary>
    private static async Task<string> DescribeHolesAsync(NpgsqlConnection connection, string relation, CancellationToken ct)
    {
        await using var floor = new NpgsqlCommand(
            "SELECT min(c.range_start) AT TIME ZONE 'UTC' FROM timescaledb_information.chunks AS c WHERE c.hypertable_schema = 'collect' AND c.hypertable_name = $1", connection);
        floor.Parameters.AddWithValue(relation);
        if (await floor.ExecuteScalarAsync(ct) is not DateTime from)
        {
            return $"{relation} holds no chunk";
        }

        var to = DateTime.SpecifyKind(DateTime.UtcNow - TimescaleSupport.RawRetentionSpan, DateTimeKind.Unspecified);
        from = DateTime.SpecifyKind(from, DateTimeKind.Unspecified);
        var holey = new List<string>();
        foreach (var target in TimescaleSupport.MaterializationHoleTargets.Where(t => string.Equals(t.Source, relation, StringComparison.Ordinal) && TimescaleSupport.HoldsRawPurge(t.View)))
        {
            var materialization = await TimescaleSupport.ResolveMaterializationAsync(connection, target.View, ct);
            if (materialization is null || !await TimescaleSupport.HoleFreeThroughAsync(connection, target, materialization.Value, from, to, [], ct))
            {
                holey.Add(target.View);
            }
        }

        var range = $"[{from:o}, {to:o})";
        return holey.Count == 0
            ? $"no rollup of {relation} holds a hole in {range} now"
            : $"{string.Join(", ", holey)} hold a hole in {range}";
    }

    /// <summary>The eight Query Store read indexes the service builds in the background (#11715), by their catalog names.</summary>
    internal static readonly IReadOnlyList<string> QueryStoreReadIndexes =
    [
        QueryStoreBackgroundIndexes.WideServerFirstExecIndexName,
        QueryStoreBackgroundIndexes.LatestServerFirstExecIndexName,
        QueryStoreBackgroundIndexes.WideNonRegularFirstExecIndexName,
        QueryStoreBackgroundIndexes.WideNullStartFirstExecIndexName,
        QueryStoreBackgroundIndexes.WideDatabaseQueryFirstExecIndexName,
        QueryStoreBackgroundIndexes.LatestDatabaseQueryFirstExecIndexName,
        QueryStoreBackgroundIndexes.StatementTextServerLastSeenIndexName,
        QueryStoreBackgroundIndexes.GridDailyRankingIndexName,
    ];

    /// <summary>
    /// What the service's background start-up tasks leave behind (#11715), through the service's own entry points with no delay: Phase A of the
    /// interval partitions (the index builds wait for it), every background index in the service's order, and the Query Store self-key backfill.
    /// Each entry point logs its own failure and never throws, so <see cref="ReadQueryStoreIndexValidityAsync"/> is what tells whether it worked.
    /// </summary>
    internal async Task BuildBackgroundObjectsAsync(string connectionString, CancellationToken ct)
    {
        await using var source = NpgsqlDataSource.Create(
            new NpgsqlConnectionStringBuilder(connectionString) { CommandTimeout = 0 }.ConnectionString);

        foreach (var table in QueryStoreIntervalPartitions.DayPartitioned)
        {
            await using var connection = await source.OpenConnectionAsync(ct);
            await QueryStoreIntervalPartitions.RunPromotionAsync(connection, table, DateTime.UtcNow, _logger, ct);
        }

        await QueryStoreBackgroundIndexes.RunDelayedAsync(source, _logger, TimeSpan.Zero, QueryStoreBackgroundIndexes.All, ct);
        await QueryStoreSelfKeys.RunDelayedAsync(source, _logger, TimeSpan.Zero, ct);
    }

    /// <summary>For each of <see cref="QueryStoreReadIndexes"/>: whether the index exists and is valid (<c>pg_index.indisvalid</c>), as a query plans on it.</summary>
    internal static async Task<IReadOnlyDictionary<string, bool>> ReadQueryStoreIndexValidityAsync(string connectionString, CancellationToken ct)
    {
        var result = new Dictionary<string, bool>(StringComparer.Ordinal);
        await using var connection = await OpenAsync(connectionString, ct);
        foreach (var name in QueryStoreReadIndexes)
        {
            await using var read = new NpgsqlCommand(
                "SELECT i.indisvalid FROM pg_index i WHERE i.indexrelid = to_regclass($1)", connection);
            read.Parameters.AddWithValue(name);
            result[name] = await read.ExecuteScalarAsync(ct) is true;
        }

        return result;
    }

    /// <summary>
    /// The service's managed cluster logs every background job run (<c>timescaledb.enable_job_execution_logging</c> on, a conf block the product writes), and
    /// <c>get_store_job_runs</c> reads that log. A test cluster has it off, so the scheduler's runs left no history. The setting applies cluster-wide on a reload,
    /// so it is turned on for the cluster before the policy jobs run (#11715). A login that may not alter the system leaves it as it is.
    /// </summary>
    internal static async Task EnsureJobExecutionLoggingAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        try
        {
            await using var alter = new NpgsqlCommand("ALTER SYSTEM SET timescaledb.enable_job_execution_logging = on", connection);
            await alter.ExecuteNonQueryAsync(ct);
            await using var reload = new NpgsqlCommand("SELECT pg_reload_conf()", connection);
            await reload.ExecuteScalarAsync(ct);
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.InsufficientPrivilege)
        {
            return;
        }

        /* A new session sees the reloaded value; the scheduler reloads on the same signal. */
        for (var attempt = 0; attempt < 20; attempt++)
        {
            await using var probe = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(connection.ConnectionString) { Pooling = false }.ConnectionString);
            await probe.OpenAsync(ct);
            await using var show = new NpgsqlCommand("SHOW timescaledb.enable_job_execution_logging", probe);
            if (string.Equals((string?)await show.ExecuteScalarAsync(ct), "on", StringComparison.OrdinalIgnoreCase))
            {
                return;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(250), ct);
        }
    }

    /// <summary>The longest one policy job is waited for (#11715): a compression or a refresh over days of rows is long, a job that has not finished in this is stuck.</summary>
    internal static readonly TimeSpan PolicyJobLimit = TimeSpan.FromMinutes(90);

    /// <summary>
    /// Runs every TimescaleDB policy job of the store schema once, then once more through the scheduler. The first-call pass restarts PostgreSQL
    /// before every call, and on each start the scheduler runs every job whose next start has passed: a seed that leaves them all overdue makes a long
    /// job (a compression or a refresh over days of rows) land inside the call being timed, and a restart that cuts it short leaves it overdue again
    /// for the next call. A store the service has run for days does not have every policy job overdue at once.
    /// The work is <c>CALL run_job</c> for each job, oldest next start first: it takes a second at scale 0.01. The scheduler's run follows for every job
    /// together (next start set to now for all of them, one wait over <c>job_stats</c>), because TimescaleDB keeps its job history
    /// (<c>get_store_job_runs</c>) for the scheduler's runs only, and a scheduler run is a near no-op once the work is done. Waiting for each job's
    /// scheduler run one at a time took 613 s at scale 0.01 against 1 s for the work: that is the scheduler's pickup latency per job, not work.
    /// <paramref name="limit"/> bounds the wait for all the scheduler runs together.
    /// </summary>
    internal static async Task RunPolicyJobsOnceAsync(NpgsqlConnection connection, CancellationToken ct) =>
        await RunPolicyJobsOnceAsync(connection, PolicyJobLimit, null, ct);

    internal static async Task RunPolicyJobsOnceAsync(NpgsqlConnection connection, TimeSpan limit, Dictionary<string, TimeSpan>? timings, CancellationToken ct)
    {
        var jobs = new List<int>();
        await using (var read = new NpgsqlCommand(
            $@"SELECT job_id FROM timescaledb_information.jobs
               WHERE proc_name LIKE 'policy\_%' AND hypertable_schema = '{PgSchemaGenerator.CollectSchema}' AND scheduled
               ORDER BY next_start NULLS FIRST, job_id",
            connection))
        await using (var reader = await read.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                jobs.Add(reader.GetInt32(0));
            }
        }

        var work = Stopwatch.StartNew();
        foreach (var jobId in jobs)
        {
            await RunPolicyJobAsync(connection, jobId, ct);
        }

        if (timings is not null)
        {
            timings["policy_jobs_work"] = work.Elapsed;
        }

        /* The database's own clock on both sides: a run counts when it started after this point. */
        DateTime startedAfter;
        await using (var mark = new NpgsqlCommand("SELECT clock_timestamp()::timestamp", connection))
        {
            startedAfter = (DateTime)(await mark.ExecuteScalarAsync(ct))!;
        }

        var scheduled = Stopwatch.StartNew();
        await using (var due = new NpgsqlCommand("SELECT alter_job(job_id, next_start => clock_timestamp()) FROM unnest($1) AS t(job_id)", connection))
        {
            due.Parameters.AddWithValue(jobs.ToArray());
            await due.ExecuteNonQueryAsync(ct);
        }

        await WaitForSchedulerRunsAsync(connection, jobs, startedAfter, limit, ct);
        if (timings is not null)
        {
            timings["policy_jobs_scheduled"] = scheduled.Elapsed;
        }
    }

    /// <summary>One policy job's work in this session, after any refresh of the same view that the scheduler is running.</summary>
    internal static Task RunPolicyJobAsync(NpgsqlConnection connection, int jobId, CancellationToken ct) =>
        RetryWhileRefreshRunsAsync(async () =>
        {
            await using var run = new NpgsqlCommand("CALL run_job($1)", connection) { CommandTimeout = 0 };
            run.Parameters.AddWithValue(jobId);
            await run.ExecuteNonQueryAsync(ct);
        }, ct);

    /// <summary>
    /// Waits until every armed retention job of the store schema has finished its first run (#11715). The sweep arms a rollup's retention job when its
    /// consumers cover it, and TimescaleDB's scheduler starts a job that never ran within seconds of that, so <c>query_store_stats_interval_hourly</c>, whose
    /// retention is shorter than the seeded Query Store history, loses its oldest chunks at any point of the steps after the sweep. The raw purge's gate
    /// measures coverage and then scans for holes in two statements: chunks dropped between them read as a hole, where a measure taken after the drop judges the
    /// rollup within its own retention. On a running store the jobs' first runs are long over when a purge is judged, because they follow the arm and
    /// the next hourly pass is an hour away. After its first run a job is next due a day later, so none starts while the seed finishes.
    /// The raw jobs are never scheduled, so they are not waited for.
    /// </summary>
    internal static async Task WaitForArmedRollupRetentionAsync(NpgsqlConnection connection, TimeSpan limit, CancellationToken ct)
    {
        var jobs = new List<int>();
        await using (var read = new NpgsqlCommand(
            $@"SELECT job_id FROM timescaledb_information.jobs
               WHERE proc_name = 'policy_retention' AND hypertable_schema = '{PgSchemaGenerator.CollectSchema}' AND scheduled",
            connection))
        await using (var reader = await read.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                jobs.Add(reader.GetInt32(0));
            }
        }

        await WaitForSchedulerRunsAsync(connection, jobs, DateTime.MinValue, limit, ct);
    }

    /// <summary>
    /// Waits until <c>job_stats</c> shows, for every job, a run that started after <paramref name="startedAfter"/> and has finished. A job whose run
    /// ended in anything but success is an error as soon as it is seen, as a failed <c>run_job</c> was. TimescaleDB marks a run as failed when it starts and
    /// corrects that when it ends, so only a run with a duration, which it has once it ended, is judged.
    /// </summary>
    private static async Task WaitForSchedulerRunsAsync(NpgsqlConnection connection, IReadOnlyList<int> jobs, DateTime startedAfter, TimeSpan limit, CancellationToken ct)
    {
        var watch = Stopwatch.StartNew();
        var waiting = jobs.ToHashSet();
        while (waiting.Count > 0)
        {
            await using (var poll = new NpgsqlCommand(
                @"SELECT job_id, last_run_status FROM timescaledb_information.job_stats
                  WHERE job_id = ANY($1) AND last_run_started_at::timestamp >= $2 AND job_status <> 'Running' AND last_run_status IS NOT NULL
                    AND last_run_duration IS NOT NULL",
                connection))
            {
                poll.Parameters.AddWithValue(waiting.ToArray());
                poll.Parameters.AddWithValue(startedAfter);
                await using var reader = await poll.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    var jobId = reader.GetInt32(0);
                    var status = reader.GetString(1);
                    if (!string.Equals(status, "Success", StringComparison.OrdinalIgnoreCase))
                    {
                        throw new InvalidOperationException($"TimescaleDB job {jobId} ended {status} in the scheduler's run.");
                    }

                    waiting.Remove(jobId);
                }
            }

            if (waiting.Count == 0)
            {
                return;
            }

            if (watch.Elapsed > limit)
            {
                throw new TimeoutException($"{waiting.Count} TimescaleDB jobs ({string.Join(", ", waiting.Order().Take(10))}) did not finish a scheduler run within {limit.TotalMinutes:0.#} minutes.");
            }

            await Task.Delay(TimeSpan.FromSeconds(1), ct);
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

    /// <summary>How often and how long a refresh waits for the view's own refresh job to end: ten minutes in all (#11715).</summary>
    private const int ConcurrentRefreshAttempts = 300;
    private static readonly TimeSpan ConcurrentRefreshWait = TimeSpan.FromSeconds(2);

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
            /* The view's own job covers its policy window only, so this refresh still has to run after it. */
            await RetryWhileRefreshRunsAsync(async () =>
            {
                await using var refresh = new NpgsqlCommand(
                    $"CALL refresh_continuous_aggregate('{PgSchemaGenerator.CollectSchema}.{view}', NULL, '{ends[view]}'::timestamp)", connection) { CommandTimeout = 0 };
                await refresh.ExecuteNonQueryAsync(ct);
            }, ct);
        }
    }

    /// <summary>TimescaleDB fails a refresh at once (55P03) while another session refreshes the same view (#11715, #14034).</summary>
    private static async Task RetryWhileRefreshRunsAsync(Func<Task> work, CancellationToken ct)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await work();
                return;
            }
            catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.LockNotAvailable && attempt < ConcurrentRefreshAttempts)
            {
                await Task.Delay(ConcurrentRefreshWait, ct);
            }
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
            try
            {
                await compress.ExecuteNonQueryAsync(ct);
            }
            catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.DuplicateObject)
            {
                /* #11715: a TimescaleDB job compressed the chunk while this call waited, and if_not_compressed had already passed. 42710 is the chunk being compressed, the state asked for. */
            }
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
        await LoopAsync("query_stats_top_lists", async () =>
        {
            var tick = await QueryStatsTopLists.RunTickAsync(source, endUtc, full: true, _logger, ct);
            return tick.Deferred > 0 && tick.Built > 0;
        });
        await LoopAsync("pg_io_stats_hourly", async () =>
        {
            var tick = await PgIoStatsHourlyBuilder.RunTickAsync(source, endUtc, _logger, ct);
            return tick.Deferred > 0 && tick.Built > 0;
        });
        /* #12181: the stored text stamp first, as the service runs it: a seeded server has no done key, so the rollup holds its older hours (Held, not Deferred,
           so the loop below would end after one tick without them) until the stamp writes the key. The seed's text rows are already stamped, so this writes keys only. */
        await LoopAsync("pg_statement_text_stamp", async () =>
        {
            var tick = await PgStatementTextStamp.RunTickAsync(source, _logger, ct);
            return tick.Left > 0;
        });
        await LoopAsync("pg_statement_fingerprint_hourly", async () =>
        {
            /* #12181: the repair pass rebuilds hours already built and reports what it has left, so the loop also runs until no repair is left. */
            var tick = await PgStatementFingerprintHourlyBuilder.RunTickAsync(source, endUtc, _logger, ct);
            return (tick.Deferred > 0 && tick.Built > 0) || tick.RepairLeft > 0;
        });
        await LoopAsync("plan_regression_daily", async () =>
        {
            /* #11715: Deferred is the plan's count less the started builds, and the plan is cut at MaxBuildsPerTick, so a tick that stops at its cap reports 0.
               The loop runs until a tick builds nothing. */
            var tick = await PlanRegressionDaily.RunTickAsync(source, endUtc, _logger, ct);
            return tick.Built > 0;
        });
        await LoopAsync("query_store_compose_stamp", async () =>
        {
            /* #11715: the plan holds at most MaxBuildsPerTick (6) hours and Deferred counts only those, so a tick at its cap reports 0 with hours left. The
               hours left include the ones only the comparison table lacks (cmp_built_seq NULL or behind), which the plan takes as comparison-only builds. */
            var tick = await QueryStoreComposeStamp.RunTickAsync(source, endUtc, wideDays, _logger, ct);
            return tick.BuiltStale + tick.BuiltMissing + tick.DaysBuilt + tick.BuiltBacklog > 0;
        });
        await LoopAsync("query_store_top_daily", async () =>
        {
            /* #11715: the plan is cut at MaxBuildsPerTick (60), so Deferred is 0 at the cap. */
            var tick = await QueryStoreTopDaily.RunTickAsync(source, endUtc, wideDays, _logger, ct);
            return tick.Built > 0;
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
            /* #11715: the plan is cut at MaxBuildsPerTick, so Deferred is 0 at the cap. */
            return tick.Built + tick.HoursBuilt > 0;
        });
    }

    private async Task LoopAsync(string name, Func<Task<bool>> tickLeftWork)
    {
        var ticks = 0;
        bool leftWork;
        do
        {
            ticks++;
            leftWork = await tickLeftWork();
        }
        while (leftWork && ticks < MaxTicksPerBuilder);

        BuilderTicks[name] = ticks;

        /* #11715: a builder that still builds after MaxTicksPerBuilder ticks is stuck (a tick that builds the same item each time), and a seed that left
           its rollup half built made the reads take slow paths no real store takes. */
        if (leftWork)
        {
            throw new InvalidOperationException($"The {name} builder still built work after {MaxTicksPerBuilder} ticks, so the seed cannot finish it.");
        }
    }
}
