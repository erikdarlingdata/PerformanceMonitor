/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// Darling's <see cref="IAlertReadAdapter"/>: the collected alert feeds read from Postgres, each query Lite's DuckDB read ported
/// against the same table and column names (see PgSchemaGenerator), with three adjustments:
/// (1) no <c>v_</c> views exist here, so the raw tables are queried directly
/// (2) Lite's long-running-query read uses a bare <c>NOW()</c>, which here is <c>timestamptz</c> and would resolve in the server's time
///     zone against the naive-UTC <c>timestamp</c> columns, so the PG twin binds a parameterized naive-UTC now
/// (3) DuckDB's <c>N'...'</c> literals become plain <c>'...'</c>
/// Bound timestamps are naive-UTC Kind-Unspecified, as the COPY writer stores them. The blocking read merges XE and DMV rows with the
/// shared <see cref="BlockedProcessReportMerge"/>.
/// <para>
/// <c>serverKey</c> is the deterministic storage-name hash rendered as a string, parsed back to the <c>server_id</c> int here.
/// </para>
/// </summary>
public sealed class DarlingAlertReadAdapter : IAlertReadAdapter
{
    /// <summary>
    /// The explicit command deadline for every read in the alert evaluation pass (#2874). Without one each read inherited Npgsql's 30 s
    /// default, and a timeout surfaced as "Exception while reading from stream", which reads as a network fault (#2826).
    ///
    /// <para>This pass has no enclosing budget (<c>EvaluateAlertsAsync</c> gets the plain stopping token), so the per-command deadline is
    /// the pass budget times the reads in sequence, while the body holds one of <see cref="DarlingWorker.MaxConcurrentServerSweeps"/> fleet
    /// permits. The other timeouts (#2810, #2871) sit under <c>DarlingWorker.s_analysisTimeout</c> and cannot be copied here.</para>
    ///
    /// <para><b>Bounded below</b> by measurement: the slowest read, the forced-plan check (<see cref="ForcePlanFailuresSql"/>), cost 1,744.9 ms cold
    /// when it scanned ~6.0 GB of <c>query_store_stats</c>, and every other read lands under 3 ms. Ten seconds is 5.7x that. That figure is the
    /// floor the number came from, not a current cost: the covering index in <c>PgTableTuning</c> made the read an Index Only Scan (#3573).
    /// The collection-signals read's top-N sort once breached the margin too and was fixed by making it chunk-orderable (#3496).</para>
    ///
    /// <para><b>Bounded above</b> by the 30 s cadence (<c>s_alertSweepInterval</c>): a stalled read must leave the pass able to finish inside it.
    /// A read over this deadline skips one alert check and logs it, and the next pass runs 30 s later, while a read that runs long holds a fleet
    /// permit and delays collection for every server behind it. So erring short is right here, the reverse of #2810.</para>
    ///
    /// <para><b>After #3848's retry.</b> A read over the deadline is retried once, two seconds later (<see cref="ExecuteWithOneRetryAsync"/>),
    /// so a stalled read costs at most 22 s, reached only when every read on every server stalls twice, a fleet-wide store outage. The case
    /// the retry is for costs 12 s on one read: sparse transients in the store's own write bands (compression, the daily-tier WAL storm,
    /// hourly refreshes, 8 to 25 s fsync tails). The retry is reader-side and independent of the write-band grid redesign (#3678, #3781, #3745).</para>
    ///
    /// <para>The data cannot fit a distribution: every observed failure was killed at the 30 s ceiling, so the record is right-censored.
    /// Ten seconds comes from the measured cost and the cadence.</para>
    ///
    /// <para><c>PgPlanForceActionStore</c> is not covered. Its only caller is <c>PlanForceBot.RunAfterAnalysisAsync</c> on the analysis interval,
    /// so the cadence bound does not apply to it (#2874).</para>
    /// </summary>
    internal const int AlertPassCommandTimeoutSeconds = 10;

    /// <summary>
    /// How long <see cref="ExecuteWithOneRetryAsync"/> waits between a read's two attempts (#3848). It is the monitoring seat's
    /// retry-once pause, which lost no read across the week that produced the issue. It has to outlast a transient measured in seconds
    /// (a checkpoint fsync tail, a compression chunk, an hourly materialization's WAL burst), because a zero-wait retry against a store
    /// that just held a statement for ten seconds spends another ten for the same answer. A pause long enough to outlast a 25 s fsync
    /// tail would be a second deadline. Like the deadline above, it is not fitted to the censored failure data.
    /// </summary>
    internal const int AlertPassRetryDelaySeconds = 2;

    private readonly NpgsqlDataSource _postgres;
    private readonly Func<int, int>? _runningJobsCadenceMinutes;
    private readonly Func<int, int>? _blockingSnapshotCadenceMinutes;
    private readonly AlertReadFailureCounter? _readFailures;
    private readonly Func<TimeSpan, CancellationToken, Task> _delay;
    private readonly ILogger? _logger;

    /// <param name="runningJobsCadenceMinutes">
    /// Resolves a server's effective running_jobs collection cadence in minutes for the #1812 snapshot-freshness bound, from the same
    /// <c>StoreConfigProvider.ResolveSchedule</c> the sweep uses. Null or a non-positive answer falls back to the
    /// <see cref="CollectorScheduleDefaults"/> cadence.
    /// </param>
    /// <param name="blockingSnapshotCadenceMinutes">
    /// The same resolver for the dmv_blocking_snapshot cadence, behind #1839's freshness bound.
    /// </param>
    /// <param name="readFailures">
    /// #3848: the counter every retried read is tallied on. Passed explicitly, as the engine takes it, so a test cannot pollute
    /// <see cref="AlertReadFailureCounter.Shared"/>. Null retries the same way and counts nothing.
    /// </param>
    /// <param name="queryStoreWriteFence">
    /// #4659: the fence the collector runner brackets every Query Store write with. Null means the forced-plan failure read saves
    /// and reuses nothing, and every pass runs the full read.
    /// </param>
    /// <param name="delay">
    /// The pause between a read's two attempts, injectable so a test can assert the wait of <see cref="AlertPassRetryDelaySeconds"/>
    /// without spending it. Defaults to <see cref="Task.Delay(TimeSpan, CancellationToken)"/>.
    /// </param>
    public DarlingAlertReadAdapter(
        NpgsqlDataSource postgres,
        Func<int, int>? runningJobsCadenceMinutes = null,
        Func<int, int>? blockingSnapshotCadenceMinutes = null,
        AlertReadFailureCounter? readFailures = null,
        Func<TimeSpan, CancellationToken, Task>? delay = null,
        ILogger? logger = null,
        QueryStoreWriteFence? queryStoreWriteFence = null)
    {
        _queryStoreWriteFence = queryStoreWriteFence;
        _postgres = postgres ?? throw new ArgumentNullException(nameof(postgres));
        _runningJobsCadenceMinutes = runningJobsCadenceMinutes;
        _blockingSnapshotCadenceMinutes = blockingSnapshotCadenceMinutes;
        _readFailures = readFailures;
        _delay = delay ?? Task.Delay;
        _logger = logger;
    }

    /* ---------------- the retry seam (#3848) ---------------- */

    /// <summary>
    /// Runs one alert-pass read under the <see cref="AlertPassCommandTimeoutSeconds"/> deadline its command carries. On a command-timeout
    /// failure and nothing else, it waits <see cref="AlertPassRetryDelaySeconds"/> and runs the read once more (#3848).
    ///
    /// <para>One seam, because the retry decision is one decision. Each read's body is passed in whole, so the retry re-runs from the
    /// connection open and not a half-consumed command. The multi-statement reads (database state's maintenance statements, the
    /// anomalous-jobs freshness probe) are safe to re-run because every statement is <c>INSERT ... ON CONFLICT DO NOTHING</c>, an
    /// <c>UPDATE</c> to a fixed value, a <c>DELETE</c> of rows absent from the newest snapshot, or a read. That holds only because this type
    /// makes no accumulating write, the test <see cref="StoreWriteReattempt.IsSafeToReattempt"/> applies, and a <c>StoreCopyPhase</c> conjunct
    /// has no meaning for a read.</para>
    ///
    /// <para><b>What counts as a command timeout</b> (measured on Npgsql 10.0.3, postgres:17-alpine, <c>pg_sleep(30)</c> at
    /// <c>CommandTimeout = 2</c>). A client-side expiry arrives as an <see cref="NpgsqlException"/> whose <see cref="Exception.InnerException"/>
    /// is a <see cref="TimeoutException"/>, with no SQLSTATE (#2826, #3013). It looked the same from <c>ExecuteScalarAsync</c>,
    /// <c>ExecuteReaderAsync</c> and <c>ReadAsync</c> mid-stream. The connection stays open and reusable, and the backend statement is
    /// cancelled, so the second attempt neither inherits a poisoned connection nor races a running statement.</para>
    ///
    /// <para><b>What does not count</b>, each measured:</para>
    /// <list type="bullet">
    /// <item>The store's own <c>statement_timeout</c> arrives as a <see cref="PostgresException"/>, SQLSTATE <c>57014</c>, with no
    /// <see cref="TimeoutException"/> in the chain. The backend answered, and an identical retry gets the same answer, so the
    /// <see cref="PostgresException"/> test comes first at every level of the chain walk (<see cref="PostgresTransportFault"/>).</item>
    /// <item>The pass's stopping token arrives as an <see cref="OperationCanceledException"/> wrapping a <see cref="PostgresException"/> at
    /// <c>57014</c>, or bare when pre-cancelled. Both propagate, and the <c>passToken</c> guard is checked too, because a retry that outlives
    /// an orderly stop while holding a sweep permit is useless (<see cref="StoreWriteReattempt"/>).</item>
    /// <item>A connect timeout is an <see cref="NpgsqlException"/> over a <see cref="TimeoutException"/> too, so it is retried. That is
    /// deliberate: a store unreachable inside the connect timeout is worth asking again two seconds later. The only discriminator is an
    /// exception message, which #3013 refuses to key on.</item>
    /// </list>
    ///
    /// <para>Any other exception propagates on the first attempt with no delay.</para>
    ///
    /// <para>A retry that succeeds records <see cref="AlertReadFailureCounter.RecordRetriedRead"/> and nothing else. A retry that also times
    /// out records the retry and propagates, so the caller's catch arm records one read failure and its elapsed measures its last attempt.
    /// The retry is counted per attempt pair, so a count only on success would understate the write bands' cost.</para>
    /// </summary>
    /// <param name="read">The whole read, run under the caller's token and re-invoked as-is on the retry.</param>
    /// <param name="serverKey">
    /// The alert pass's server key as the caller's raw string, not the parsed <c>server_id</c>, because that is the spelling the counter is
    /// keyed on (the silent-zero hazard <c>AlertReadFailureSurfaceTests</c> pins from source).
    /// </param>
    /// <param name="readName">The read's short constant name, for the counter.</param>
    /// <param name="passToken">
    /// The pass's stopping token. A read cancelled through it is never retried, and the wait honours it.
    /// </param>
    /// <remarks>
    /// <c>internal</c> so <c>AlertReadRetrySeamTests</c> can drive it with a fake read throwing the measured exception shapes on a fake
    /// delay, without a live store. The body is the static overload below, which <c>DarlingSelfAlertEvaluator</c>'s reads also hold (#3854).
    /// </remarks>
    internal Task<T> ExecuteWithOneRetryAsync<T>(
        Func<CancellationToken, Task<T>> read,
        string serverKey,
        string readName,
        CancellationToken passToken)
        => ExecuteWithOneRetryAsync(read, serverKey, readName, _readFailures, _delay, passToken);

    /// <summary>
    /// The seam's body, with the counter and the pause passed in rather than read off an instance (#3854).
    ///
    /// <para>One seam serves every alert-pass read, on this adapter and on <c>DarlingSelfAlertEvaluator</c> and the worker's latest-CPU
    /// read, all on the same <see cref="AlertPassCommandTimeoutSeconds"/> deadline and the same <see cref="AlertReadFailureCounter"/>. The
    /// discrimination, the cancellation arm ahead of the filter, the attempt-pair count and the pass token's hold on the pause are defined
    /// here once, so two copies cannot disagree. It is static because the callers share nothing else. The instance overload stays as the
    /// adapter's entry point so its forwarder shape, and the census pin derived from it, is untouched.</para>
    /// </summary>
    /// <param name="readFailures">
    /// Where the retry is tallied, or null when nothing is counting. Passed explicitly so a caller whose counter lives on its own
    /// instance need not route its reads through this type.
    /// </param>
    /// <param name="delay">
    /// The pause between the two attempts, injected so a test asserts the seam waited <see cref="AlertPassRetryDelaySeconds"/> as a value.
    /// </param>
    internal static async Task<T> ExecuteWithOneRetryAsync<T>(
        Func<CancellationToken, Task<T>> read,
        string? serverKey,
        string readName,
        AlertReadFailureCounter? readFailures,
        Func<TimeSpan, CancellationToken, Task> delay,
        CancellationToken passToken)
    {
        /* #9549: how long the first attempt ran, kept with the retry so the Store Checkpointer Pressure self-alert can
           tell whether the read ran inside a checkpoint sync. */
        var firstAttemptClock = System.Diagnostics.Stopwatch.StartNew();
        try
        {
            return await read(passToken);
        }
        /* Ahead of the filter, as StoreWriteReattempt orders its arms: a cancellation must never be reclassified as a retryable stall,
           and an arm that relies on a predicate not matching is one edit from retrying through a shutdown. It also catches a token cancel
           measured as an OperationCanceledException wrapping PostgresException 57014. */
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception firstAttempt) when (
            !passToken.IsCancellationRequested && IsCommandTimeout(firstAttempt))
        {
            /* Counted here, before the second attempt, so the figure means "a read crossed the deadline and was re-asked" whatever the
               retry does. Counting after the wait would drop retries a shutdown interrupts, and counting only on success would understate
               the bands' cost. */
            readFailures?.RecordRetriedRead(serverKey, readName, firstAttemptClock.ElapsedMilliseconds);

            /* The pause runs on the pass's token, so a stopping service does not wait out two seconds per in-flight read. A trip throws
               TaskCanceledException (measured), an OperationCanceledException, so no second attempt is made. */
            await delay(TimeSpan.FromSeconds(AlertPassRetryDelaySeconds), passToken);

            /* The same read, re-invoked whole under the same deadline. A failure here propagates and the caller's fault arm records one
               read failure, so a read that stalls twice counts once as a failure and once as a retry. The first exception is not chained
               on, as StoreWriteReattempt does, since two faults in one message column is worse than the one that ended the read. */
            return await read(passToken);
        }
    }

    /// <summary>
    /// Whether <paramref name="exception"/> is a client-side command (or connect) deadline expiry, the only fault #3848 retries.
    ///
    /// <para>The chain is walked, because Npgsql wraps: the measured shape is <see cref="NpgsqlException"/> over
    /// <see cref="TimeoutException"/>, and both render as the "Exception while reading from stream" text a lost connection does. The walk
    /// is <see cref="PostgresTransportFault.IsTransportFault"/>'s but not its predicate, which also admits
    /// <see cref="System.Net.Sockets.SocketException"/> and <see cref="System.IO.IOException"/>. Those are connection faults and not a slow
    /// read on a live store, so they propagate and stay counted.</para>
    ///
    /// <para><see cref="PostgresException"/> answers false at every level, tested before the timeout at each step. The backend received the
    /// statement and replied, including its own <c>statement_timeout</c> at SQLSTATE <c>57014</c> (measured as a bare
    /// <see cref="PostgresException"/>), and an identical second attempt gets the same answer.</para>
    ///
    /// <para>There is no fallback to "any <see cref="NpgsqlException"/>". A bare one with no <see cref="TimeoutException"/> inside is another
    /// client fault, and a catch-all would drift into retrying everything when Npgsql adds a wrapper. The gate is narrow on purpose.</para>
    /// </summary>
    internal static bool IsCommandTimeout(Exception exception)
    {
        for (var current = exception; current is not null; current = current.InnerException)
        {
            if (current is Npgsql.PostgresException)
            {
                return false;
            }

            if (current is TimeoutException)
            {
                return true;
            }
        }

        return false;
    }

    /* ---------------- blocking (XE-preferred + DMV fallback) ---------------- */

    /// <summary>
    /// The XE blocked-process-report read: the shared alert row's fields, one row per wait
    /// (<see cref="BlockedProcessReportMerge.AlertWaitsSql"/>). $1 server_id, $2 window start, $3 window end (naive UTC).
    /// </summary>
    /// <remarks>#9340: leaves out a pair whose two sessions are both the monitor's own, so it raises no blocking alert. A pair with a user
    /// session on either side, or a NULL app name, stays. It windows on <c>collection_time</c> and not <c>event_time</c>: the sweep is a delivery
    /// cursor, and on the event time a report collected late would fall before the window and never alert.</remarks>
    public static readonly string BlockedProcessReportsSql = BlockedProcessReportMerge.AlertWaitsSql(BlockingWaits.SqlDialect.Postgres, @"
SELECT
    event_time,
    database_name,
    blocked_spid,
    blocking_spid,
    wait_time_ms,
    lock_mode,
    blocked_sql_text,
    blocking_sql_text,
    blocked_process_report_xml,
    contentious_object
FROM blocked_process_reports
WHERE server_id = $1
AND   collection_time >= $2
AND   collection_time <= $3
AND   " + PerformanceMonitor.Common.MonitorApplicationNames.StoreNotMonitorOnlyBlockingPairPredicate);

    /// <summary>
    /// The always-on DMV blocking-snapshot fallback read, Lite's query trimmed the same way (dmv_blocking_snapshots has no report XML
    /// column). Same parameters as <see cref="BlockedProcessReportsSql"/>.
    /// </summary>
    public static readonly string DmvBlockingSnapshotsSql = BlockedProcessReportMerge.AlertWaitsSql(BlockingWaits.SqlDialect.Postgres, @"
SELECT
    event_time,
    database_name,
    blocked_spid,
    blocking_spid,
    wait_time_ms,
    lock_mode,
    blocked_sql_text,
    blocking_sql_text,
    CAST(NULL AS text) AS blocked_process_report_xml,
    contentious_object
FROM dmv_blocking_snapshots
WHERE server_id = $1
AND   collection_time >= $2
AND   collection_time <= $3
AND   " + PerformanceMonitor.Common.MonitorApplicationNames.StoreNotMonitorOnlyBlockingPairPredicate);

    public Task<List<BlockedProcessAlertRow>> GetRecentBlockedProcessReportsAsync(
        string serverKey, int hoursBack, CancellationToken cancellationToken = default)
    {
        /* #3848: the one retry seam re-asks the store once, two seconds later, when this read crosses its 10 s deadline. The name is the one
           the engine's catch arm records a failure under. */
        return ExecuteWithOneRetryAsync(
            ct => GetRecentBlockedProcessReportsCoreAsync(serverKey, hoursBack, ct),
            serverKey,
            "blocking",
            cancellationToken);
    }

    private async Task<List<BlockedProcessAlertRow>> GetRecentBlockedProcessReportsCoreAsync(
        string serverKey, int hoursBack, CancellationToken cancellationToken)
    {
        var serverId = ParseServerKey(serverKey);
        var (startTime, endTime) = Window(hoursBack);

        var items = new List<BlockedProcessAlertRow>();
        var dmvItems = new List<BlockedProcessAlertRow>();

        await using (var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AlertEngine, cancellationToken))
        {
            using (var command = new NpgsqlCommand(BlockedProcessReportsSql, connection) { CommandTimeout = AlertPassCommandTimeoutSeconds })
            {
                command.Parameters.AddWithValue(serverId);
                command.Parameters.AddWithValue(startTime);
                command.Parameters.AddWithValue(endTime);

                using var reader = await command.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    items.Add(new BlockedProcessAlertRow
                    {
                        EventTime = reader.IsDBNull(0) ? null : reader.GetDateTime(0),
                        DatabaseName = reader.IsDBNull(1) ? "" : reader.GetString(1),
                        BlockedSpid = reader.IsDBNull(2) ? 0 : reader.GetInt32(2),
                        BlockingSpid = reader.IsDBNull(3) ? 0 : reader.GetInt32(3),
                        WaitTimeMs = reader.IsDBNull(4) ? 0 : reader.GetInt64(4),
                        LockMode = reader.IsDBNull(5) ? "" : reader.GetString(5),
                        BlockedSqlText = reader.IsDBNull(6) ? "" : reader.GetString(6),
                        BlockingSqlText = reader.IsDBNull(7) ? "" : reader.GetString(7),
                        BlockedProcessReportXml = reader.IsDBNull(8) ? "" : reader.GetString(8),
                        ContentiousObject = reader.IsDBNull(9) ? "" : reader.GetString(9)
                    });
                }
            }

            using (var command = new NpgsqlCommand(DmvBlockingSnapshotsSql, connection) { CommandTimeout = AlertPassCommandTimeoutSeconds })
            {
                command.Parameters.AddWithValue(serverId);
                command.Parameters.AddWithValue(startTime);
                command.Parameters.AddWithValue(endTime);

                using var reader = await command.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    dmvItems.Add(new BlockedProcessAlertRow
                    {
                        EventTime = reader.IsDBNull(0) ? null : reader.GetDateTime(0),
                        DatabaseName = reader.IsDBNull(1) ? "" : reader.GetString(1),
                        BlockedSpid = reader.IsDBNull(2) ? 0 : reader.GetInt32(2),
                        BlockingSpid = reader.IsDBNull(3) ? 0 : reader.GetInt32(3),
                        WaitTimeMs = reader.IsDBNull(4) ? 0 : reader.GetInt64(4),
                        LockMode = reader.IsDBNull(5) ? "" : reader.GetString(5),
                        BlockedSqlText = reader.IsDBNull(6) ? "" : reader.GetString(6),
                        BlockingSqlText = reader.IsDBNull(7) ? "" : reader.GetString(7),
                        ContentiousObject = reader.IsDBNull(9) ? "" : reader.GetString(9),
                        Source = BlockedProcessAlertRow.DmvSnapshotSource
                    });
                }
            }
        }

        /* Lite's XE-preferred fallback semantics, verbatim via the shared merge: keep all BPR
           rows; append a DMV row only where no BPR covers the same SPID pair in the same minute.
           #12630: no re-cap, which would drop waits from the count. */
        BlockedProcessReportMerge.AppendDmvFallbackRows(items, dmvItems, cap: int.MaxValue);

        return items;
    }

    /* ---------------- current blocking wait (#1839) ---------------- */

    /// <summary>
    /// Lite's latest-blocking-snapshot sum: one snapshot selected by <c>collection_time = MAX(collection_time)</c> (never a window, see
    /// <see cref="CurrentBlockingWaitResult"/>), its <c>wait_time_ms</c> summed and its distinct blocked SPIDs counted. $1 server_id, used twice.
    /// <para>
    /// #6645: a row whose blocked and blocking spid are the same is a parallel query waiting on itself. The aggregates leave those rows out
    /// with FILTER and not the WHERE, so a newest snapshot of only such rows still reads as a snapshot with nothing blocked.
    /// </para>
    /// <para>
    /// #7028: the total is <see cref="BlockingWaits.SnapshotTotalWaitMsSql"/>, which the blocking band's snapshot arm aggregates too.
    /// </para>
    /// <para>
    /// One statement, because Npgsql fails silently on multi-statement commands with positional parameters, so the freshness probe comes back
    /// as a column of this aggregate.
    /// </para>
    /// </summary>
    public const string CurrentBlockingWaitSql = $@"
SELECT
    collection_time,
    {BlockingWaits.SnapshotTotalWaitMsSql} AS total_wait_ms,
    CAST(COUNT(DISTINCT blocked_spid) FILTER (WHERE {BlockingWaits.NotSelfWaitSql}) AS integer) AS blocked_sessions
FROM dmv_blocking_snapshots
WHERE server_id = $1
AND   collection_time = (
    SELECT MAX(collection_time)
    FROM dmv_blocking_snapshots
    WHERE server_id = $1
)
GROUP BY collection_time";

    public Task<CurrentBlockingWaitResult?> GetCurrentBlockingWaitAsync(
        string serverKey, CancellationToken cancellationToken = default)
    {
        /* #3848: the one retry seam re-asks the store once, two seconds later, when this read crosses its 10 s deadline. The name is the one
           the engine's catch arm records a failure under. */
        return ExecuteWithOneRetryAsync(
            ct => GetCurrentBlockingWaitCoreAsync(serverKey, ct),
            serverKey,
            "blocking wait time",
            cancellationToken);
    }

    private async Task<CurrentBlockingWaitResult?> GetCurrentBlockingWaitCoreAsync(
        string serverKey, CancellationToken cancellationToken)
    {
        var serverId = ParseServerKey(serverKey);

        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AlertEngine, cancellationToken);
        using var command = new NpgsqlCommand(CurrentBlockingWaitSql, connection) { CommandTimeout = AlertPassCommandTimeoutSeconds };
        command.Parameters.AddWithValue(serverId);

        using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        /* The SQL casts pin both aggregates to bigint/integer, so these read directly — PG's SUM(bigint)
           is numeric and COUNT is bigint, neither of which Npgsql would hand back as long/int untyped. */
        var snapshotTime = reader.GetDateTime(0);
        var totalWaitMs = reader.IsDBNull(1) ? 0L : reader.GetInt64(1);
        var blockedSessions = reader.IsDBNull(2) ? 0 : reader.GetInt32(2);

        /* #1812 freshness, same rule as Lite's adapter — parity is the point. The stored times are
           naive UTC, so they compare directly against DateTime.UtcNow. */
        var cadence = ResolveCadence(_blockingSnapshotCadenceMinutes, serverId, "dmv_blocking_snapshot");
        bool isFresh = DateTime.UtcNow - snapshotTime <= CurrentBlockingWaitResult.MaxSnapshotAge(cadence);

        /* #3653 (A5): the cadence rides along so the engine's persistence gate can tell a skipped quiet
           collection from an adjacent one — the same resolved number the freshness bound was taken at. */
        return new CurrentBlockingWaitResult(snapshotTime, totalWaitMs, blockedSessions, isFresh, cadence);
    }

    /* ---------------- deadlocks ---------------- */

    /// <summary>Lite's deadlock read (column list trimmed to the shared alert row's fields). #12630: the alert counts these
    /// rows, so the LIMIT is only a guard on the sweep's memory and not the grid's page.</summary>
    /// <remarks>Deliberately windows on <c>collection_time</c>, NOT <c>deadlock_time</c>: the alert sweep is a
    /// delivery cursor ("rows collected since the last sweep"), so a deadlock collected late must still alert.</remarks>
    public const string DeadlocksSql = @"
SELECT
    victim_process_id,
    victim_sql_text,
    deadlock_graph_xml,
    collection_time
FROM deadlocks
WHERE server_id = $1
AND   collection_time >= $2
AND   collection_time <= $3
ORDER BY deadlock_time DESC
LIMIT 5000";

    public Task<List<DeadlockAlertRow>> GetRecentDeadlocksAsync(
        string serverKey, int hoursBack, CancellationToken cancellationToken = default)
    {
        /* #3848: the one retry seam re-asks the store once, two seconds later, when this read crosses its 10 s deadline. The name is the one
           the engine's catch arm records a failure under. */
        return ExecuteWithOneRetryAsync(
            ct => GetRecentDeadlocksCoreAsync(serverKey, hoursBack, ct),
            serverKey,
            "deadlocks",
            cancellationToken);
    }

    private async Task<List<DeadlockAlertRow>> GetRecentDeadlocksCoreAsync(
        string serverKey, int hoursBack, CancellationToken cancellationToken)
    {
        var serverId = ParseServerKey(serverKey);
        var (startTime, endTime) = Window(hoursBack);

        var items = new List<DeadlockAlertRow>();
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AlertEngine, cancellationToken);
        using var command = new NpgsqlCommand(DeadlocksSql, connection) { CommandTimeout = AlertPassCommandTimeoutSeconds };
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(startTime);
        command.Parameters.AddWithValue(endTime);

        using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var row = new DeadlockAlertRow
            {
                VictimProcessId = reader.IsDBNull(0) ? "" : reader.GetString(0),
                VictimSqlText = reader.IsDBNull(1) ? "" : reader.GetString(1),
                DeadlockGraphXml = reader.IsDBNull(2) ? "" : reader.GetString(2),
                /* #5642: the row's own collection instant (naive UTC in the store), the age line's newest sample. */
                NewestSampleUtc = reader.IsDBNull(3) ? null : DateTime.SpecifyKind(reader.GetDateTime(3), DateTimeKind.Utc)
            };
            /* #12630: one graph at a time past the newest ones, so a deadlock storm is not held in memory. */
            if (items.Count >= DeadlockAlertRow.AlertGraphRows)
            {
                row.DropGraph();
            }

            items.Add(row);
        }

        return items;
    }

    /* ---------------- poison waits ---------------- */

    /// <summary>
    /// Accumulated poison wait per wait type over the alert's window (#3539 A4), the SQL Server twin of
    /// <see cref="DarlingPostgresAlertReadAdapter.PoisonWaitSql"/>, over <c>wait_stats</c>. $1 server_id, $2 the parameterized naive-UTC window
    /// floor (now minus <see cref="PoisonWaitEvaluator.WindowMinutes"/>), because a bare <c>now()</c> is timestamptz and would compare in the
    /// server's time zone.
    ///
    /// <para>It SUMs every row in the window per wait type and applies no threshold. There is no <c>LIMIT</c>, because a limit on a sum
    /// undercounts. There is no <c>delta_waiting_tasks &gt; 0</c> filter, because THREADPOOL rows can hold hundreds of ms of wait and zero
    /// completed tasks (a task still waiting across the interval boundary), and that wait is evidence. Every wait type with any row in the
    /// window comes back whatever its sum, because the engine needs "observed and quiet" distinct from "not observed" (an empty result holds a
    /// standing alert open, and a sub-bar row clears it).</para>
    ///
    /// <para><b>(0, 0) rows.</b> The delta calculator writes zero deltas both for an idle interval and for "no delta is knowable" (first
    /// sighting, counter reset, a gap past the policy), and the two cannot be told apart. A SUM treats them correctly, since zero adds nothing and
    /// the evaluator's denominator is the window's wall clock. They count toward <c>observed_intervals</c>, which only says the collector delivered
    /// a row and is not a "known quiet" claim. Deltas are never negative (the calculator returns 0 on a reset), so no floor is applied.</para>
    ///
    /// <para><b>newest_collection_time (#9338).</b> It is the newest row that added wait (a positive delta in time or tasks), not the newest row
    /// of any kind. The engine will not re-fire on evidence it already fired on, and the collector keeps writing (0, 0) rows after a spike, which
    /// would otherwise look like new evidence and re-fire at every cooldown. A type with no wait in the window returns NULL, which the reader turns
    /// into <see cref="DateTime.MinValue"/>, so it is under the bar and never fires.</para>
    ///
    /// <para><b>Cost</b> under the 10-second read deadline while the hourly CAGG refresh runs (#3597). The WHERE is predicate-identical to the
    /// retired read's (one server_id, the three wait_type literals, a collection_time floor ten minutes back), so it touches the same rows and
    /// aggregates them: about 30 rows per server in the uncompressed head of the current chunk. The PostgreSQL twin
    /// (<see cref="DarlingPostgresAlertReadAdapter.PoisonWaitSql"/>) has run this shape since #2711.</para>
    ///
    /// <para>This text carries no <c>sample_interval_seconds</c> handling, so the V128 lane adding that column can rebase onto it.</para>
    /// </summary>
    public const string PoisonWaitsSql = @"
SELECT
    wait_type,
    SUM(delta_wait_time_ms)::bigint AS accumulated_wait_ms,
    SUM(delta_waiting_tasks)::bigint AS accumulated_waits,
    COUNT(*)::bigint AS observed_intervals,
    MAX(collection_time) FILTER (WHERE delta_wait_time_ms > 0 OR delta_waiting_tasks > 0) AS newest_collection_time
FROM wait_stats
WHERE server_id = $1
AND wait_type IN ('THREADPOOL', 'RESOURCE_SEMAPHORE', 'RESOURCE_SEMAPHORE_QUERY_COMPILE')
AND collection_time >= $2
GROUP BY wait_type
ORDER BY accumulated_wait_ms DESC";

    public Task<List<PoisonWaitAccumulation>> GetPoisonWaitAccumulationAsync(
        string serverKey, int windowMinutes, CancellationToken cancellationToken = default)
    {
        /* #3848: the one retry seam re-asks the store once, two seconds later, when this read crosses its 10 s deadline. The name is the one
           the engine's catch arm records a failure under. */
        return ExecuteWithOneRetryAsync(
            ct => GetPoisonWaitAccumulationCoreAsync(serverKey, windowMinutes, ct),
            serverKey,
            "poison waits",
            cancellationToken);
    }

    private async Task<List<PoisonWaitAccumulation>> GetPoisonWaitAccumulationCoreAsync(
        string serverKey, int windowMinutes, CancellationToken cancellationToken)
    {
        var serverId = ParseServerKey(serverKey);

        var items = new List<PoisonWaitAccumulation>();
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AlertEngine, cancellationToken);
        using var command = new NpgsqlCommand(PoisonWaitsSql, connection) { CommandTimeout = AlertPassCommandTimeoutSeconds };
        command.Parameters.AddWithValue(serverId);
        /* The engine's window, not a local recency constant: the window IS the denominator the bars
           normalize against, so read and evaluation must agree on it or the "average tasks stuck"
           arithmetic silently means something else (the PostgreSQL twin's reasoning, verbatim). */
        command.Parameters.AddWithValue(NaiveUtcNow().AddMinutes(-windowMinutes));

        using (var reader = await command.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                items.Add(new PoisonWaitAccumulation(
                    reader.GetString(0),
                    reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
                    reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
                    reader.IsDBNull(3) ? 0 : reader.GetInt64(3),
                    reader.IsDBNull(4) ? DateTime.MinValue : reader.GetDateTime(4)));
            }
        }

        return items;
    }

    /* ---------------- runnable queue (#5641) ---------------- */

    /// <summary>
    /// The Runnable Queue alert's sample read (#5641) over <c>cpu_scheduler_stats</c>, the PostgreSQL-store twin of
    /// <c>LocalDataService.RunnableQueueSamplesSql</c>. $1 server_id, $2 the parameterized naive-UTC floor (now minus the engine's lookback,
    /// bound at full precision because PostgreSQL keeps microseconds in <c>collection_time</c>).
    ///
    /// <para>One row per <c>collection_time</c>, newest first. The collector can write several rows for one collection_time, each covering a
    /// subset of the schedulers while every row says the full <c>scheduler_count</c> (#5710), so rows are folded by the shared
    /// <see cref="CpuSchedulerCollectionSql"/>. A lone row uses its own <c>avg_runnable_tasks_count</c> (the average over <c>VISIBLE ONLINE</c>
    /// schedulers, the number the bars were measured on, never the node or offline-CPU columns, #5656). Several use
    /// <c>SUM(total_runnable_tasks_count) / MAX(scheduler_count)</c>, cast to <c>numeric</c> first so the division is not integer division. A row
    /// whose average is NULL is not a row, since the filter runs before the fold. After the GROUP BY there is no tie, so no ORDER BY tiebreaker.</para>
    ///
    /// <para><b>Cost.</b> One server and the engine's 60-minute lookback (<c>RunnableQueueEvaluator.ReadLookbackMinutes</c>), all in the newest chunk.</para>
    /// </summary>
    public static readonly string RunnableQueueSql = $"""
SELECT
    collection_time,
    CAST(avg_runnable_tasks_count AS double precision) AS per_scheduler,
    CAST(total_runnable_tasks_count AS bigint) AS total_runnable_tasks_count,
    CAST(scheduler_count AS integer) AS scheduler_count
FROM
(
    {CpuSchedulerCollectionSql.PerCollection("cpu_scheduler_stats", "server_id = $1 AND collection_time >= $2 AND avg_runnable_tasks_count IS NOT NULL", newestOnly: false)}
) AS collections
ORDER BY collection_time DESC
""";

    public Task<IReadOnlyList<RunnableQueueSample>> GetRunnableQueueSamplesAsync(
        string serverKey, int lookbackMinutes, CancellationToken cancellationToken = default)
    {
        /* The one retry seam (#3848), under the name the engine's catch arm records a failure under. */
        return ExecuteWithOneRetryAsync(
            ct => GetRunnableQueueSamplesCoreAsync(serverKey, lookbackMinutes, ct),
            serverKey,
            "runnable queue",
            cancellationToken);
    }

    private async Task<IReadOnlyList<RunnableQueueSample>> GetRunnableQueueSamplesCoreAsync(
        string serverKey, int lookbackMinutes, CancellationToken cancellationToken)
    {
        var serverId = ParseServerKey(serverKey);

        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AlertEngine, cancellationToken);
        using var command = new NpgsqlCommand(RunnableQueueSql, connection) { CommandTimeout = AlertPassCommandTimeoutSeconds };
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(NaiveUtcNow().AddMinutes(-lookbackMinutes));

        var samples = new List<RunnableQueueSample>();
        using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            /* A split collection whose scheduler count is NULL has no per-scheduler value: not a sample. */
            if (reader.IsDBNull(1))
            {
                continue;
            }

            samples.Add(new RunnableQueueSample(
                reader.GetDateTime(0),
                reader.GetDouble(1),
                reader.IsDBNull(2) ? null : reader.GetInt64(2),
                reader.IsDBNull(3) ? null : reader.GetInt32(3)));
        }

        return samples;
    }

    /* ---------------- client timeouts (#5640) ---------------- */

    /// <summary>
    /// The Client Timeouts alert's window read (#5640), the PostgreSQL-store twin of <c>LocalDataService.GetAttentionWindowAsync</c>: five
    /// statements from the shared <see cref="AttentionWindowSql"/> text over <c>collection_log</c> and <c>attention_events</c>, on one
    /// connection. $1 server_id, $2 the parameterized naive-UTC floor at full precision. No span, threshold or rule is applied here.
    /// </summary>
    public Task<AttentionWindow> GetAttentionWindowAsync(
        string serverKey, int lookbackMinutes, CancellationToken cancellationToken = default)
    {
        /* The one retry seam (#3848), under the name the engine's catch arm records a failure under. */
        return ExecuteWithOneRetryAsync(
            ct => GetAttentionWindowCoreAsync(serverKey, lookbackMinutes, ct),
            serverKey,
            "client timeouts",
            cancellationToken);
    }

    private async Task<AttentionWindow> GetAttentionWindowCoreAsync(
        string serverKey, int lookbackMinutes, CancellationToken cancellationToken)
    {
        var serverId = ParseServerKey(serverKey);
        var floor = NaiveUtcNow().AddMinutes(-lookbackMinutes);

        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AlertEngine, cancellationToken);

        var runs = await QueryAttentionAsync(connection, AttentionWindowSql.Runs("collection_log"), serverId, floor,
            r => r.GetDateTime(0), cancellationToken);
        /* #9024: while the store 277 copy runs, the older rows are in the legacy table, so the events read through the relation that counts each row once. */
        return await AttentionReadRelation.ReadAsync(connection, async events =>
        {
            var counts = await QueryAttentionAsync(connection, AttentionWindowSql.Counts(events), serverId, floor,
                r => new AttentionCountRow(r.GetDateTime(0), r.GetInt64(1)), cancellationToken);
            var groups = await QueryAttentionAsync(connection, AttentionWindowSql.SampleGroups(events), serverId, floor,
                r => new AttentionSampleGroup(
                    r.GetDateTime(0),
                    r.IsDBNull(1) ? null : r.GetString(1),
                    r.IsDBNull(2) ? null : r.GetString(2),
                    r.GetInt64(3),
                    r.GetInt64(4),
                    r.GetInt64(5),
                    r.GetInt64(6),
                    r.GetInt64(7)), cancellationToken);
            /* Round 2 of #5714 (L6): the card's top lists cover the samples inside the covered span, not the whole lookback (the span is
               a few minutes; the lookback an hour). A span that kept no samples falls back to the lookback and says so. */
            var (topFloor, topsFromLookback) = AttentionEvaluator.TopListFloor(runs, groups, floor);
            /* Final round of #5714 (L2): the lists are bounded like the count is, > floor AND <= newest + RowSkewSeconds (the MCP read's cut). */
            var topCeiling = AttentionEvaluator.TopListCeiling(runs);
            var statements = await QueryAttentionAsync(connection, AttentionWindowSql.TopStatements(events, bounded: true), serverId, topFloor, topCeiling,
                r => new AttentionTopItem(r.GetString(0), r.GetInt64(1), r.IsDBNull(2) ? null : r.GetString(2)), cancellationToken);
            var databases = await QueryAttentionAsync(connection, AttentionWindowSql.TopBy(events, "database_name", bounded: true), serverId, topFloor, topCeiling,
                r => new AttentionTopItem(r.GetString(0), r.GetInt64(1)), cancellationToken);
            var applications = await QueryAttentionAsync(connection, AttentionWindowSql.TopBy(events, "client_app_name", bounded: true), serverId, topFloor, topCeiling,
                r => new AttentionTopItem(r.GetString(0), r.GetInt64(1)), cancellationToken);

            var hosts = await QueryAttentionAsync(connection, AttentionWindowSql.TopBy(events, "client_hostname", bounded: true), serverId, topFloor, topCeiling,
                r => new AttentionTopItem(r.GetString(0), r.GetInt64(1)), cancellationToken);

            return new AttentionWindow(runs, counts, groups, statements, databases, applications, topsFromLookback, hosts);
        }, cancellationToken);
    }

    /// <summary>The deadline of the Client Timeouts baseline read (#5736): a 7-day range of one server, run about once a day.</summary>
    internal const int AttentionBaselineCommandTimeoutSeconds = 30;

    /// <summary>
    /// The server's Client Timeouts baseline (#5736): the per-minute buckets of the last <see cref="AttentionBaselineMath.LookbackDays"/> days from
    /// <see cref="AttentionWindowSql.BaselineMinutes"/> (the definition of <c>tools/attention-rate-measure.sql</c>), bounded by server_id and time so
    /// both reads use their <c>(server_id, collection_time)</c> index, then <see cref="AttentionBaselineMath.Compute"/>.
    /// </summary>
    public Task<AttentionBaseline?> GetAttentionBaselineAsync(
        string serverKey, DateTime nowUtc, CancellationToken cancellationToken = default)
    {
        return ExecuteWithOneRetryAsync(
            ct => GetAttentionBaselineCoreAsync(serverKey, nowUtc, ct),
            serverKey,
            "client timeouts",
            cancellationToken);
    }

    private async Task<AttentionBaseline?> GetAttentionBaselineCoreAsync(string serverKey, DateTime nowUtc, CancellationToken cancellationToken)
    {
        var serverId = ParseServerKey(serverKey);
        var to = DateTime.SpecifyKind(nowUtc, DateTimeKind.Unspecified);
        var from = to.AddDays(-AttentionBaselineMath.LookbackDays);

        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AlertEngine, cancellationToken);
        /* #9024: the baseline is a 7-day read, so during the store 277 copy it must see the rows still waiting in the legacy table. */
        var minutes = await AttentionReadRelation.ReadAsync(connection, async events =>
        {
            /* #9881: the captured calls of the range are read first and bound to the minutes read as arrays, so the planner knows how many there
               are. Both statements run in one REPEATABLE READ transaction, so a collection that commits between them cannot bring samples whose
               calls the arrays do not hold. The transaction starts inside the relation read, so the second attempt AttentionReadRelation makes
               after an undefined table runs in a transaction of its own: a failed statement leaves its transaction aborted. */
            await using var transaction = await connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, cancellationToken);

            var calls = new AttentionCallArrays();
            await using var callsCommand = new NpgsqlCommand(AttentionWindowSql.BaselineCalls(events), connection, transaction)
            {
                CommandTimeout = AttentionBaselineCommandTimeoutSeconds,
            };
            callsCommand.Parameters.AddWithValue(serverId);
            callsCommand.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, from);
            callsCommand.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, to);
            await using (var callsReader = await callsCommand.ExecuteReaderAsync(cancellationToken))
            {
                while (await callsReader.ReadAsync(cancellationToken))
                {
                    _ = calls.Add(callsReader);
                }
            }

            await using var command = new NpgsqlCommand(AttentionWindowSql.BaselineMinutes("collection_log", events, callsAt: 4), connection, transaction)
            {
                CommandTimeout = AttentionBaselineCommandTimeoutSeconds,
            };
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, from);
            command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, to);
            calls.AddTo(command);

            var rows = new List<AttentionMinute>();
            await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
            {
                while (await reader.ReadAsync(cancellationToken))
                {
                    rows.Add(new AttentionMinute(reader.GetDateTime(0), reader.GetInt64(1)));
                }
            }

            await transaction.CommitAsync(cancellationToken);
            return rows;
        }, cancellationToken);

        return AttentionBaselineMath.ComputeOrExplain(minutes);
    }

    /// <summary>The bounded twin (final round of #5714, L2): <c>$2</c> the exclusive floor, <c>$3</c> the inclusive ceiling, both typed as
    /// naive timestamps like the MCP read binds them.</summary>
    private static async Task<List<T>> QueryAttentionAsync<T>(
        NpgsqlConnection connection, string sql, int serverId, DateTime floor, DateTime ceiling, Func<NpgsqlDataReader, T> map, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = AlertPassCommandTimeoutSeconds };
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, DateTime.SpecifyKind(floor, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, DateTime.SpecifyKind(ceiling, DateTimeKind.Unspecified));

        var rows = new List<T>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(map(reader));
        }

        return rows;
    }

    private static async Task<List<T>> QueryAttentionAsync<T>(
        NpgsqlConnection connection, string sql, int serverId, DateTime floor, Func<NpgsqlDataReader, T> map, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = AlertPassCommandTimeoutSeconds };
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(floor);

        var rows = new List<T>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(map(reader));
        }

        return rows;
    }

    /* ---------------- long-running queries ---------------- */

    /// <summary>The characters of a statement the long-running-query alert prints (#5320: judged whole, then cut to this).</summary>
    internal const int AlertStatementPreviewLength = 300;

    /// <summary>
    /// Lite's long-running-query read with two PG dialect adjustments: the bare <c>NOW() - INTERVAL '10 MINUTES'</c> becomes the parameterized
    /// naive-UTC $4 (a bare <c>now()</c> is timestamptz), and the opt-out filters (<c>{0}</c>) lose their N'' prefix.
    /// $1 server_id, $2 elapsed-ms threshold, $3 max results, $4 staleness floor. <c>{1}</c> and <c>{2}</c> are the #3653 opt-out knob's two arm
    /// expressions and <c>{3}</c> is the <c>excludedDatabases</c> list's (#3742), from
    /// <see cref="LongRunningQueryExclusions.BuildSqlPredicates(string, string, string, IReadOnlyList{string}, int)"/> (the literal <c>FALSE</c> for
    /// an arm with no entries), whose operands bind from $5 onward: program prefixes, then logins, then databases.
    ///
    /// <para><b>Why a CTE and three flags and not one more <c>AND NOT</c>.</b> The knob applies ahead of <c>LIMIT</c>, because the sessions it removes
    /// are the longest-running and would fill the cap, and the fire payload needs how many it removed and which arm did it. Flagging each
    /// over-threshold row once per arm lets the outer query keep the unflagged ones under the cap and count the flagged ones as scalars over the same
    /// CTE, in one statement (Npgsql positional parameters do not survive a batch) and one snapshot. The counts are distinct <c>session_id</c>s, not
    /// rows, since a MARS session with two request rows is one session. The login count is taken <c>AND NOT</c> the program flag so a session
    /// matching both arms counts once, under the program prefix. The outer alias is <c>r</c>, like the inner's, so the pins on this text keep reading.</para>
    ///
    /// <para><b>#3742: <c>excludedDatabases</c> is the third flag, for the same reason.</b> Applying the database list in C# after the cap let an excluded
    /// database's ETL hold the longest sessions and leave the alert short or empty. The list now rides the CTE as <c>excluded_by_database</c>, the
    /// outer <c>WHERE</c> drops it with the knob's two, and its count is taken <c>AND NOT</c> both knob flags. The database arm is last, so a session
    /// the knob would remove anyway is the knob's, and the three counts sum to the sessions removed (see the builder's doc).</para>
    /// </summary>
    public const string LongRunningQueriesSqlTemplate = @"
WITH candidates AS (
    SELECT
        r.session_id,
        r.database_name,
        r.query_text,
        r.total_elapsed_time_ms / 1000 AS elapsed_seconds,
        r.cpu_time_ms,
        r.reads,
        r.writes,
        r.wait_type,
        r.blocking_session_id,
        r.query_hash,
        r.program_name,
        r.login_name,
        r.total_elapsed_time_ms,
        r.collection_time,
        {1} AS excluded_by_program_prefix,
        {2} AS excluded_by_login,
        {3} AS excluded_by_database
    FROM query_snapshots AS r
    WHERE r.server_id = $1
        AND r.collection_time = (SELECT MAX(vqs.collection_time) FROM query_snapshots AS vqs WHERE vqs.server_id = $1)
        AND r.collection_time >= $4
        AND r.session_id > 50
        {0}
        AND r.total_elapsed_time_ms >= $2
)
SELECT
    r.session_id,
    r.database_name,
    r.query_text,
    r.elapsed_seconds,
    r.cpu_time_ms,
    r.reads,
    r.writes,
    r.wait_type,
    r.blocking_session_id,
    r.query_hash,
    r.program_name,
    r.login_name,
    CAST((SELECT COUNT(DISTINCT x.session_id) FROM candidates AS x WHERE x.excluded_by_program_prefix) AS integer) AS excluded_by_program_prefix_count,
    CAST((SELECT COUNT(DISTINCT x.session_id) FROM candidates AS x WHERE x.excluded_by_login AND NOT x.excluded_by_program_prefix) AS integer) AS excluded_by_login_count,
    CAST((SELECT COUNT(DISTINCT x.session_id) FROM candidates AS x WHERE x.excluded_by_database AND NOT (x.excluded_by_program_prefix OR x.excluded_by_login)) AS integer) AS excluded_by_database_count,
    r.collection_time AS newest_collection_time
FROM candidates AS r
WHERE NOT (r.excluded_by_program_prefix OR r.excluded_by_login OR r.excluded_by_database)
ORDER BY r.total_elapsed_time_ms DESC
LIMIT $3";

    /// <summary>The template's long-running order, the one clause <see cref="CpuRankedOrderBy"/> replaces.</summary>
    private const string LongRunningOrderBy = "ORDER BY r.total_elapsed_time_ms DESC";

    /// <summary>#5641: the CPU-first order for a caller that wants the heaviest CPU consumers (the Runnable Queue
    /// card). PostgreSQL sorts NULL first on DESC, so NULLS LAST is spelled; ties fall to elapsed, then session id.</summary>
    private const string CpuRankedOrderBy = "ORDER BY r.cpu_time_ms DESC NULLS LAST, r.total_elapsed_time_ms DESC, r.session_id";

    /// <summary>The five opt-out noise filters — Lite's clauses with the N'' prefixes dropped.</summary>
    /* sp_server_diagnostics (the AG/FCI health-check session) usually sits in SP_SERVER_DIAGNOSTICS_SLEEP, but it
       also does Extended Events work, so it can be captured in a different wait (e.g. PREEMPTIVE_XE_GETTARGETSTATE)
       where the wait-type match alone misses it and the Long-Running Query alert fires anyway. The query-text
       match (case-insensitive, NULL-safe) catches it regardless of the wait it happens to be in at capture time. */
    /* A request that is running and not waiting has a NULL wait_type. Each wait-type filter keeps it (wait_type IS NULL OR ...):
       an opt-out drops the waits it names, and a request with no current wait is in none of them. Without the NULL arm a long
       query would leave the read on every sample that catches it running, and the alert would clear while it still runs. */
    public const string SpServerDiagnosticsFilter =
        "AND (r.wait_type IS NULL OR r.wait_type NOT LIKE '%SP_SERVER_DIAGNOSTICS%')\n    AND (r.query_text IS NULL OR r.query_text NOT ILIKE '%sp_server_diagnostics%')";
    public const string WaitForFilter = "AND (r.wait_type IS NULL OR r.wait_type NOT IN ('WAITFOR', 'BROKER_RECEIVE_WAITFOR'))";
    /* #10169: the switch matches BACKUP and RESTORE statements as well as the two backup waits, so a backup sample waiting on something else
       (ASYNC_IO_COMPLETION, say) leaves the read. The statement test is anchored at the start of the text (leading whitespace allowed), so a SELECT
       that only mentions a backup column or table is kept. NULL text is kept.
       #10165: the request's command (BACKUP DATABASE or RESTORE VERIFYONLY) is matched on its first word too, so a backup sample with no statement text,
       or in any wait, still leaves the read. NULL command (a row stored before V350) is kept and falls back to the wait and text match. */
    public const string BackupsFilter =
        "AND (r.wait_type IS NULL OR r.wait_type NOT IN ('BACKUPTHREAD', 'BACKUPIO'))\n    AND (r.query_text IS NULL OR r.query_text !~* '^\\s*(backup|restore)\\y')\n    AND (r.command IS NULL OR r.command !~* '^\\s*(backup|restore)\\y')";
    public const string MiscWaitsFilter = "AND (r.wait_type IS NULL OR r.wait_type NOT IN ('XE_LIVE_TARGET_TVF'))";
    public const string CdcFilter = "AND COALESCE(r.is_cdc_capture, FALSE) = FALSE";

    /// <summary>#7573: the collector stores the monitor's own sessions again, so Active Queries can show them behind its switch. This alert read leaves them out itself, as it did when the collector dropped them (#7416). Always on: a monitor query is never the operator's long-running query to act on.</summary>
    public static readonly string MonitorSessionFilter = "AND " + PerformanceMonitor.Common.MonitorApplicationNames.StoreNotMonitorProgramPredicate("r.program_name");

    public Task<LongRunningQueryReadResult> GetLongRunningQueriesAsync(
        string serverKey,
        int thresholdMinutes,
        int maxResults,
        bool excludeSpServerDiagnostics,
        bool excludeWaitFor,
        bool excludeBackups,
        bool excludeMiscWaits,
        bool excludeCdc,
        IReadOnlyList<string> excludedDatabases,
        LongRunningQueryExclusions exclusions,
        bool orderByCpu = false,
        CancellationToken cancellationToken = default)
    {
        /* #3848: the one retry seam re-asks the store once, two seconds later, when this read crosses its 10 s deadline. The name is the one
           the engine's catch arm records a failure under. */
        return ExecuteWithOneRetryAsync(
            ct => GetLongRunningQueriesCoreAsync(serverKey, thresholdMinutes, maxResults, excludeSpServerDiagnostics, excludeWaitFor, excludeBackups, excludeMiscWaits, excludeCdc, excludedDatabases, exclusions, orderByCpu, ct),
            serverKey,
            "long-running queries",
            cancellationToken);
    }

    private async Task<LongRunningQueryReadResult> GetLongRunningQueriesCoreAsync(
        string serverKey,
        int thresholdMinutes,
        int maxResults,
        bool excludeSpServerDiagnostics,
        bool excludeWaitFor,
        bool excludeBackups,
        bool excludeMiscWaits,
        bool excludeCdc,
        IReadOnlyList<string> excludedDatabases,
        LongRunningQueryExclusions exclusions,
        bool orderByCpu,
        CancellationToken cancellationToken)
    {
        var serverId = ParseServerKey(serverKey);
        var thresholdMs = (long)thresholdMinutes * 60 * 1000;
        maxResults = Math.Clamp(maxResults, 1, 1000);
        ArgumentNullException.ThrowIfNull(exclusions);

        var filters = string.Join("\n    ", new[]
        {
            excludeSpServerDiagnostics ? SpServerDiagnosticsFilter : "",
            excludeWaitFor ? WaitForFilter : "",
            excludeBackups ? BackupsFilter : "",
            excludeMiscWaits ? MiscWaitsFilter : "",
            excludeCdc ? CdcFilter : "",
            MonitorSessionFilter
        }.Where(f => f.Length > 0));

        /* #3653 (A5, Q5): the opt-out knob's two arms, operands binding as $5 onward after the four fixed
           parameters (program prefixes first, then logins — the builder's order is the binding order); #3742:
           the shared excludedDatabases list is the third arm, its operands appended after the logins, so it
           is applied in this statement ahead of LIMIT and no ordinal the knob bound before it existed moves. */
        var exclusionSql = exclusions.BuildSqlPredicates("r.program_name", "r.login_name", "r.database_name", excludedDatabases, firstParameterOrdinal: 5);
        var sql = LongRunningQueriesSqlTemplate
            .Replace("{0}", filters)
            .Replace("{1}", exclusionSql.ProgramPrefixPredicate)
            .Replace("{2}", exclusionSql.LoginPredicate)
            .Replace("{3}", exclusionSql.DatabasePredicate);
        if (orderByCpu)
        {
            sql = sql.Replace(LongRunningOrderBy, CpuRankedOrderBy, StringComparison.Ordinal);
        }

        var items = new List<LongRunningQueryInfo>();
        int excludedByProgramPrefix = 0;
        int excludedByLogin = 0;
        int excludedByDatabase = 0;
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AlertEngine, cancellationToken);
        using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = AlertPassCommandTimeoutSeconds };
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(thresholdMs);
        command.Parameters.AddWithValue(maxResults);
        command.Parameters.AddWithValue(NaiveUtcNow().AddMinutes(-10));
        foreach (var operand in exclusionSql.Operands)
        {
            command.Parameters.AddWithValue(operand);
        }

        using (var reader = await command.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                items.Add(new LongRunningQueryInfo
                {
                    SessionId = reader.IsDBNull(0) ? 0 : reader.GetInt32(0),
                    DatabaseName = reader.IsDBNull(1) ? "" : reader.GetString(1),
                    /* #5320: the whole statement is judged, then cut to the alert's 300 characters here. The read used to cut
                       in SQL (SUBSTRING), so a value early in a batch whose naming text sat past the 300th character read clean. */
                    QueryText = reader.IsDBNull(2) ? "" : McpHelpers.StatementPreview(reader.GetString(2), AlertStatementPreviewLength) ?? "",
                    ElapsedSeconds = reader.IsDBNull(3) ? 0 : reader.GetInt64(3),
                    CpuTimeMs = reader.IsDBNull(4) ? 0 : reader.GetInt64(4),
                    Reads = reader.IsDBNull(5) ? 0 : reader.GetInt64(5),
                    Writes = reader.IsDBNull(6) ? 0 : reader.GetInt64(6),
                    WaitType = reader.IsDBNull(7) ? null : reader.GetString(7),
                    BlockingSessionId = reader.IsDBNull(8) ? null : (int?)reader.GetInt32(8),
                    QueryHash = reader.IsDBNull(9) ? null : reader.GetString(9),
                    ProgramName = reader.IsDBNull(10) ? "" : reader.GetString(10),
                    LoginName = reader.IsDBNull(11) ? "" : reader.GetString(11),
                    /* #5642: the snapshot's own collection instant (naive UTC in the store). */
                    NewestSampleUtc = reader.IsDBNull(15) ? null : DateTime.SpecifyKind(reader.GetDateTime(15), DateTimeKind.Utc)
                });
                /* The same three scalars on every row — read once is enough; a read with no rows has nothing to
                   fire and therefore nothing to render the counts beside. */
                excludedByProgramPrefix = reader.IsDBNull(12) ? 0 : reader.GetInt32(12);
                excludedByLogin = reader.IsDBNull(13) ? 0 : reader.GetInt32(13);
                excludedByDatabase = reader.IsDBNull(14) ? 0 : reader.GetInt32(14);
            }
        }

        /* #3742: no post-read database filter here any more — the list is the CTE's third flag above, applied
           ahead of LIMIT, so the page is a page of MATCHES and the rows it removed are counted, not silently
           consumed. A `.Where` on items at this point would be the defect coming back. */
        return new LongRunningQueryReadResult(items, excludedByProgramPrefix, excludedByLogin, excludedByDatabase);
    }

    /* ---------------- database file growth (#2349) ---------------- */

    /// <summary>
    /// Per-file current size, growth over the lookback window, and the file's volume.
    ///
    /// <para><c>DISTINCT ON</c> takes the current row per (database, file), and the baseline join takes the oldest sample inside the window
    /// for the same key. Growth is the difference, and is 0 when the window holds a single sample, which reads as "no rise observed" and not as
    /// a rise of the whole file on a server that just started collecting.</para>
    ///
    /// <para>Both sides are bounded on <c>collection_time</c>, the partitioning column, so the window prunes chunks. The reported window width
    /// is measured, so a gap in collection cannot make a slow rise look fast.</para>
    ///
    /// <para>The newest sample's <c>collection_time</c> travels with the row as <c>observed_at</c>, the last column (#3636). The growth reads
    /// identically on every pass until the next collection lands, and this collector's cadence is an hour against a 5-minute cooldown, so the
    /// engine needs the observation's identity to fire the rise gate once per collection. It is appended so the ordinals the reader binds do not
    /// move. #3579's <c>observed_at</c> on the forced-plan read is the same column for the same reason.</para>
    ///
    /// <para>A row stored before the allocated/used fix for another database on an Azure SQL Database server holds that database's used space as
    /// its total, where later rows hold the allocated size (<see cref="AzureSiblingDatabaseSize"/>), and beside a later row it would read as a rise
    /// of the whole allocation (10,121 MB for a Hyperscale database that did not grow). Both CTEs leave those rows out at read time, so history is
    /// not rewritten and the newest row and baseline share a shape. The database reads as growth 0 until a second new-shape sample is in the window,
    /// and is not listed until the first collection after the upgrade.</para>
    ///
    /// <para>$1 server_id, $2 window start (naive UTC).</para>
    /// </summary>
    public const string DatabaseFileGrowthSql = @"
WITH current_files AS (
    SELECT DISTINCT ON (database_name, file_name)
        database_name, file_name, physical_name, file_type_desc, collection_time,
        total_size_mb, auto_growth_mb, is_percent_growth, growth_pct, max_size_mb,
        " + VolumeKey.Sql + @" AS volume_mount_point, volume_total_mb, volume_free_mb
    FROM database_size_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   " + AzureSiblingDatabaseSize.ExcludePreFixRows + @"
    ORDER BY database_name, file_name, collection_time DESC
),
baseline AS (
    SELECT DISTINCT ON (database_name, file_name)
        database_name, file_name, collection_time, total_size_mb
    FROM database_size_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   " + AzureSiblingDatabaseSize.ExcludePreFixRows + @"
    ORDER BY database_name, file_name, collection_time ASC
)
SELECT
    c.database_name,
    c.file_name,
    COALESCE(c.physical_name, '') AS physical_name,
    COALESCE(c.file_type_desc, '') AS file_type_desc,
    COALESCE(c.total_size_mb, 0) AS total_size_mb,
    COALESCE(c.total_size_mb, 0) - COALESCE(b.total_size_mb, c.total_size_mb, 0) AS growth_mb,
    COALESCE(EXTRACT(EPOCH FROM (c.collection_time - b.collection_time)) / 60.0, 0) AS growth_window_minutes,
    c.volume_mount_point,
    c.volume_total_mb,
    c.volume_free_mb,
    c.auto_growth_mb,
    COALESCE(c.is_percent_growth, false) AS is_percent_growth,
    c.growth_pct,
    c.max_size_mb,
    c.collection_time AS observed_at
FROM current_files c
LEFT JOIN baseline b
  ON  b.database_name = c.database_name
  AND b.file_name = c.file_name
WHERE c.total_size_mb IS NOT NULL
ORDER BY c.database_name, c.file_name";

    public Task<List<DatabaseFileGrowthInfo>> GetDatabaseFileGrowthAsync(
        string serverKey, int lookbackMinutes, CancellationToken cancellationToken = default)
    {
        /* #3848: the one retry seam re-asks the store once, two seconds later, when this read crosses its 10 s deadline. The name is the one
           the engine's catch arm records a failure under. */
        return ExecuteWithOneRetryAsync(
            ct => GetDatabaseFileGrowthCoreAsync(serverKey, lookbackMinutes, ct),
            serverKey,
            "database file growth",
            cancellationToken);
    }

    private async Task<List<DatabaseFileGrowthInfo>> GetDatabaseFileGrowthCoreAsync(
        string serverKey, int lookbackMinutes, CancellationToken cancellationToken)
    {
        var serverId = ParseServerKey(serverKey);
        var windowStart = DateTime.SpecifyKind(
            DateTime.UtcNow.AddMinutes(-Math.Max(1, lookbackMinutes)), DateTimeKind.Unspecified);

        var items = new List<DatabaseFileGrowthInfo>();
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AlertEngine, cancellationToken);
        using var command = new NpgsqlCommand(DatabaseFileGrowthSql, connection) { CommandTimeout = AlertPassCommandTimeoutSeconds };
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(windowStart);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            items.Add(new DatabaseFileGrowthInfo
            {
                DatabaseName = reader.IsDBNull(0) ? "" : reader.GetString(0),
                FileName = reader.IsDBNull(1) ? "" : reader.GetString(1),
                PhysicalName = reader.GetString(2),
                FileTypeDesc = reader.GetString(3),
                TotalSizeMb = Convert.ToDouble(reader.GetValue(4)),
                GrowthMb = Convert.ToDouble(reader.GetValue(5)),
                GrowthWindowMinutes = Convert.ToDouble(reader.GetValue(6)),
                VolumeMountPoint = reader.IsDBNull(7) ? null : reader.GetString(7),
                VolumeTotalMb = reader.IsDBNull(8) ? null : Convert.ToDouble(reader.GetValue(8)),
                VolumeFreeMb = reader.IsDBNull(9) ? null : Convert.ToDouble(reader.GetValue(9)),
                AutoGrowthMb = reader.IsDBNull(10) ? null : Convert.ToDouble(reader.GetValue(10)),
                IsPercentGrowth = !reader.IsDBNull(11) && reader.GetBoolean(11),
                GrowthPct = reader.IsDBNull(12) ? null : Convert.ToDouble(reader.GetValue(12)),
                MaxSizeMb = reader.IsDBNull(13) ? null : Convert.ToDouble(reader.GetValue(13)),
                /* #3636: the stored value is naive UTC (the $2 window bound above is built the same way), read
                   back with Kind Unspecified; stamped Utc because that is what it IS and what the property's name
                   says. The engine only ever compares one file's stamps with each other, so the Kind is honesty
                   rather than arithmetic — #3579's forced-plan read does exactly this. */
                ObservedAtUtc = reader.IsDBNull(14) ? null : DateTime.SpecifyKind(reader.GetDateTime(14), DateTimeKind.Utc),
            });
        }

        return items;
    }

    /* ---------------- volume free space ---------------- */

    /// <summary>Lite's per-volume free-space read verbatim (database_size_stats table).</summary>
    public const string VolumeFreeSpaceSql = @"
SELECT
    " + VolumeKey.Sql + @" AS volume_mount_point,
    MAX(volume_total_mb) AS volume_total_mb,
    MIN(volume_free_mb) AS volume_free_mb,
    MAX(collection_time) AS newest_collection_time
FROM database_size_stats
WHERE server_id = $1
AND   collection_time = (
    SELECT MAX(collection_time)
    FROM database_size_stats
    WHERE server_id = $1
)
AND   " + VolumeKey.Sql + @" IS NOT NULL
AND   volume_total_mb > 0
GROUP BY " + VolumeKey.Sql + @"
ORDER BY MIN(volume_free_mb) / MAX(volume_total_mb)";

    /// <summary>
    /// #7017: <see cref="VolumeFreeSpaceSql"/> bounded below by <c>collection_time</c> $2, a value a previous read of the same server
    /// returned (<see cref="NewestRowFloor"/>), never a clock, so a server whose newest snapshot is old or absent does not open every chunk
    /// since on each pass. The bound sits on the newest-snapshot subquery and the outer filter.
    /// </summary>
    public const string VolumeFreeSpaceSinceSql = @"
SELECT
    " + VolumeKey.Sql + @" AS volume_mount_point,
    MAX(volume_total_mb) AS volume_total_mb,
    MIN(volume_free_mb) AS volume_free_mb,
    MAX(collection_time) AS newest_collection_time
FROM database_size_stats
WHERE server_id = $1
AND   collection_time >= $2
AND   collection_time = (
    SELECT MAX(collection_time)
    FROM database_size_stats
    WHERE server_id = $1
    AND   collection_time >= $2
)
AND   " + VolumeKey.Sql + @" IS NOT NULL
AND   volume_total_mb > 0
GROUP BY " + VolumeKey.Sql + @"
ORDER BY MIN(volume_free_mb) / MAX(volume_total_mb)";

    /// <summary>Where each server's next volume free-space read starts (#7017).</summary>
    private readonly NewestRowFloor _volumeFloor = new();

    /// <summary>Adds the floor as the statement's $2: a typed naive timestamp, the column's own type.</summary>
    private static void AddFloorParameter(NpgsqlCommand command, DateTime? since)
    {
        if (since is { } floor)
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp, Value = floor });
        }
    }

    public Task<List<VolumeFreeSpaceInfo>> GetVolumeFreeSpaceAsync(
        string serverKey, CancellationToken cancellationToken = default)
    {
        /* #3848: the one retry seam re-asks the store once, two seconds later, when this read crosses its 10 s deadline. The name is the one
           the engine's catch arm records a failure under. */
        return ExecuteWithOneRetryAsync(
            ct => GetVolumeFreeSpaceCoreAsync(serverKey, ct),
            serverKey,
            "volume free space",
            cancellationToken);
    }

    private async Task<List<VolumeFreeSpaceInfo>> GetVolumeFreeSpaceCoreAsync(
        string serverKey, CancellationToken cancellationToken)
    {
        var serverId = ParseServerKey(serverKey);

        var items = new List<VolumeFreeSpaceInfo>();
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AlertEngine, cancellationToken);
        /* #7017: the shared floor loop (see GetTempDbSpaceCoreAsync). Every row of one read carries the newest snapshot's instant,
           so the floor is the newest one seen. A bounded read that finds nothing asks again without a bound. */
        await _volumeFloor.ReadAsync(serverId, async since =>
        {
            items.Clear();
            DateTime? newest = null;
            using var command = new NpgsqlCommand(since is null ? VolumeFreeSpaceSql : VolumeFreeSpaceSinceSql, connection) { CommandTimeout = AlertPassCommandTimeoutSeconds };
            command.Parameters.AddWithValue(serverId);
            AddFloorParameter(command, since);

            using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                var item = new VolumeFreeSpaceInfo
                {
                    MountPoint = reader.IsDBNull(0) ? "" : reader.GetString(0),
                    TotalMb = reader.IsDBNull(1) ? 0 : ToDouble(reader.GetValue(1)),
                    FreeMb = reader.IsDBNull(2) ? 0 : ToDouble(reader.GetValue(2)),
                    /* #5642: the newest snapshot's instant (naive UTC in the store). */
                    NewestSampleUtc = reader.IsDBNull(3) ? null : DateTime.SpecifyKind(reader.GetDateTime(3), DateTimeKind.Utc)
                };
                items.Add(item);
                if (item.NewestSampleUtc is { } sampled && (newest is null || sampled > newest))
                {
                    newest = sampled;
                }
            }

            return newest;
        });

        return items;
    }

    /* ---------------- persistent version store (#1984) ---------------- */

    /// <summary>
    /// The newest pvs_stats snapshot's ADR databases, worst (highest PVS share) first, by the latest-collection convention of
    /// <see cref="VolumeFreeSpaceSql"/>. ADR-OFF rows are excluded here because a database that cannot have a PVS cannot breach, and every
    /// collected server carries system databases with ADR off.
    /// </summary>
    public const string PvsPressureSql = @"
SELECT
    database_name,
    persistent_version_store_size_mb,
    database_data_size_mb,
    current_aborted_transaction_count,
    oldest_active_transaction_id,
    oldest_aborted_transaction_id,
    aborted_version_cleaner_start_time,
    aborted_version_cleaner_end_time,
    collection_time
FROM pvs_stats
WHERE server_id = $1
AND   collection_time = (
    SELECT MAX(collection_time)
    FROM pvs_stats
    WHERE server_id = $1
)
AND   is_accelerated_database_recovery_on
ORDER BY
    CASE WHEN database_data_size_mb > 0
         THEN persistent_version_store_size_mb / database_data_size_mb
         ELSE 0 END DESC";

    /// <summary>
    /// #7017: <see cref="PvsPressureSql"/> bounded below by <c>collection_time</c> $2, a value a previous read of the same server
    /// returned (<see cref="NewestRowFloor"/>), never a clock. The bound sits on the newest-snapshot subquery and the outer filter.
    /// </summary>
    public const string PvsPressureSinceSql = @"
SELECT
    database_name,
    persistent_version_store_size_mb,
    database_data_size_mb,
    current_aborted_transaction_count,
    oldest_active_transaction_id,
    oldest_aborted_transaction_id,
    aborted_version_cleaner_start_time,
    aborted_version_cleaner_end_time,
    collection_time
FROM pvs_stats
WHERE server_id = $1
AND   collection_time >= $2
AND   collection_time = (
    SELECT MAX(collection_time)
    FROM pvs_stats
    WHERE server_id = $1
    AND   collection_time >= $2
)
AND   is_accelerated_database_recovery_on
ORDER BY
    CASE WHEN database_data_size_mb > 0
         THEN persistent_version_store_size_mb / database_data_size_mb
         ELSE 0 END DESC";

    /// <summary>Where each server's next PVS pressure read starts (#7017).</summary>
    private readonly NewestRowFloor _pvsFloor = new();

    public Task<List<PvsPressureInfo>> GetPvsPressureAsync(
        string serverKey, CancellationToken cancellationToken = default)
    {
        /* #3848: the one retry seam re-asks the store once, two seconds later, when this read crosses its 10 s deadline. The name is the one
           the engine's catch arm records a failure under. */
        return ExecuteWithOneRetryAsync(
            ct => GetPvsPressureCoreAsync(serverKey, ct),
            serverKey,
            "PVS pressure",
            cancellationToken);
    }

    private async Task<List<PvsPressureInfo>> GetPvsPressureCoreAsync(
        string serverKey, CancellationToken cancellationToken)
    {
        var serverId = ParseServerKey(serverKey);

        var items = new List<PvsPressureInfo>();
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AlertEngine, cancellationToken);
        /* #7017: the shared floor loop (see GetTempDbSpaceCoreAsync). Every row of one read carries the newest snapshot's instant,
           so the floor is the newest one seen. A snapshot with no ADR-on database returns no row, which the floor treats as an
           empty read: the unbounded read it falls back to returns no row either, so the result is the same. */
        await _pvsFloor.ReadAsync(serverId, async since =>
        {
            items.Clear();
            DateTime? newest = null;
            using var command = new NpgsqlCommand(since is null ? PvsPressureSql : PvsPressureSinceSql, connection) { CommandTimeout = AlertPassCommandTimeoutSeconds };
            command.Parameters.AddWithValue(serverId);
            AddFloorParameter(command, since);

            using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                var item = new PvsPressureInfo
                {
                    DatabaseName = reader.IsDBNull(0) ? "" : reader.GetString(0),
                    PvsSizeMb = reader.IsDBNull(1) ? 0 : ToDouble(reader.GetValue(1)),
                    DatabaseDataSizeMb = reader.IsDBNull(2) ? 0 : ToDouble(reader.GetValue(2)),
                    CurrentAbortedTransactionCount = reader.IsDBNull(3) ? 0 : reader.GetInt64(3),
                    OldestActiveTransactionId = reader.IsDBNull(4) ? 0 : reader.GetInt64(4),
                    OldestAbortedTransactionId = reader.IsDBNull(5) ? 0 : reader.GetInt64(5),
                    /* MS's documented shape for "cleanup is ongoing": a start time with no end time. */
                    AbortedCleanupOngoing = !reader.IsDBNull(6) && reader.IsDBNull(7),
                    /* #5642: the newest snapshot's instant (naive UTC in the store). */
                    NewestSampleUtc = reader.IsDBNull(8) ? null : DateTime.SpecifyKind(reader.GetDateTime(8), DateTimeKind.Utc)
                };
                items.Add(item);
                if (item.NewestSampleUtc is { } sampled && (newest is null || sampled > newest))
                {
                    newest = sampled;
                }
            }

            return newest;
        });

        return items;
    }

    /* ---------------- tempdb ---------------- */

    /// <summary>Lite's latest-tempdb-snapshot read verbatim (tempdb_stats table). <c>collection_time</c> rides
    /// as the last column since #3653 (A5): it is the row the read already orders by, projected so the engine's
    /// persistence gate can tell a fresh collection from a re-read of the last one — see
    /// <see cref="TempDbSpaceInfo.CollectionTimeUtc"/>. Same shape as before: one row, one index seek.</summary>
    public const string TempDbSpaceSql = @"
SELECT
    total_reserved_mb,
    unallocated_mb,
    user_object_reserved_mb,
    internal_object_reserved_mb,
    version_store_reserved_mb,
    top_session_tempdb_mb,
    top_session_id,
    max_size_mb,
    collection_time,
    log_total_mb,
    log_used_mb,
    log_used_percent,
    log_reuse_wait_desc,
    log_truncation_holdup_reason,
    holder_session_id,
    holder_login_name,
    holder_program_name,
    holder_begin_time,
    holder_log_bytes_used,
    holder_log_bytes_reserved
FROM tempdb_stats
WHERE server_id = $1
ORDER BY collection_time DESC
LIMIT 1";

    /// <summary>
    /// #6968: <see cref="TempDbSpaceSql"/> bounded below by <c>collection_time</c> $2, a value a previous read of the same server
    /// returned (<see cref="NewestRowFloor"/>), never a clock. The planner then excludes every older chunk, so a server whose newest row is
    /// old or absent does not open every chunk since on each pass.
    /// </summary>
    public const string TempDbSpaceSinceSql = @"
SELECT
    total_reserved_mb,
    unallocated_mb,
    user_object_reserved_mb,
    internal_object_reserved_mb,
    version_store_reserved_mb,
    top_session_tempdb_mb,
    top_session_id,
    max_size_mb,
    collection_time,
    log_total_mb,
    log_used_mb,
    log_used_percent,
    log_reuse_wait_desc,
    log_truncation_holdup_reason,
    holder_session_id,
    holder_login_name,
    holder_program_name,
    holder_begin_time,
    holder_log_bytes_used,
    holder_log_bytes_reserved
FROM tempdb_stats
WHERE server_id = $1
AND   collection_time >= $2
ORDER BY collection_time DESC
LIMIT 1";

    /// <summary>Where each server's next tempdb read starts (#6968).</summary>
    private readonly NewestRowFloor _tempDbFloor = new();

    public Task<TempDbSpaceInfo?> GetTempDbSpaceAsync(
        string serverKey, CancellationToken cancellationToken = default)
    {
        /* #3848: the one retry seam re-asks the store once, two seconds later, when this read crosses its 10 s deadline. The name is the one
           the engine's catch arm records a failure under. */
        return ExecuteWithOneRetryAsync(
            ct => GetTempDbSpaceCoreAsync(serverKey, ct),
            serverKey,
            "TempDB space",
            cancellationToken);
    }

    private async Task<TempDbSpaceInfo?> GetTempDbSpaceCoreAsync(
        string serverKey, CancellationToken cancellationToken)
    {
        var serverId = ParseServerKey(serverKey);

        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AlertEngine, cancellationToken);
        TempDbSpaceInfo? found = null;
        /* #6968: the shared floor loop remembers where the newest row is. A bounded read that finds nothing means the row the
           bound came from is gone, so it asks again without one (the read that shipped before). collection_time is NOT NULL,
           so a found row has one. */
        await _tempDbFloor.ReadAsync(serverId, async since =>
        {
            found = null;
            using var command = new NpgsqlCommand(since is null ? TempDbSpaceSql : TempDbSpaceSinceSql, connection) { CommandTimeout = AlertPassCommandTimeoutSeconds };
            command.Parameters.AddWithValue(serverId);
            if (since is { } floor)
            {
                command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp, Value = floor });
            }

            using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken))
            {
                found = new TempDbSpaceInfo
                {
                    TotalReservedMb = reader.IsDBNull(0) ? 0 : ToDouble(reader.GetValue(0)),
                    UnallocatedMb = reader.IsDBNull(1) ? 0 : ToDouble(reader.GetValue(1)),
                    UserObjectReservedMb = reader.IsDBNull(2) ? 0 : ToDouble(reader.GetValue(2)),
                    InternalObjectReservedMb = reader.IsDBNull(3) ? 0 : ToDouble(reader.GetValue(3)),
                    VersionStoreReservedMb = reader.IsDBNull(4) ? 0 : ToDouble(reader.GetValue(4)),
                    TopConsumerMb = reader.IsDBNull(5) ? 0 : ToDouble(reader.GetValue(5)),
                    TopConsumerSessionId = reader.IsDBNull(6) ? 0 : reader.GetInt32(6),
                    /* NULL on every row collected before the V81 rung, and 0 is what "no ceiling measured"
                       is spelled as, so history keeps reporting the percentage it always did rather than
                       dividing by a zero cap. */
                    MaxSizeMb = reader.IsDBNull(7) ? 0 : ToDouble(reader.GetValue(7)),
                    /* #3653 (A5): naive UTC off the `timestamp` column, read back Kind Unspecified and stamped Utc
                       because that is what it IS and what the property's name says (the #3636 file-growth read's
                       idiom). The engine only ever compares one server's stamps with each other, so the Kind is
                       honesty rather than arithmetic. */
                    CollectionTimeUtc = reader.IsDBNull(8) ? null : DateTime.SpecifyKind(reader.GetDateTime(8), DateTimeKind.Utc),
                    /* #8881: the tempdb log, all NULL on a row collected before V269, on an engine that lacks the function, and (the
                       holder) below 50 percent used. A NULL stays null here: the log alert reads null as "no measurement", never as zero. */
                    LogTotalMb = reader.IsDBNull(9) ? null : ToDouble(reader.GetValue(9)),
                    LogUsedMb = reader.IsDBNull(10) ? null : ToDouble(reader.GetValue(10)),
                    LogUsedPercent = reader.IsDBNull(11) ? null : ToDouble(reader.GetValue(11)),
                    LogReuseWaitDesc = reader.IsDBNull(12) ? null : reader.GetString(12),
                    LogTruncationHoldupReason = reader.IsDBNull(13) ? null : reader.GetString(13),
                    HolderSessionId = reader.IsDBNull(14) ? null : reader.GetInt32(14),
                    HolderLoginName = reader.IsDBNull(15) ? null : reader.GetString(15),
                    HolderProgramName = reader.IsDBNull(16) ? null : reader.GetString(16),
                    HolderBeginTimeUtc = reader.IsDBNull(17) ? null : DateTime.SpecifyKind(reader.GetDateTime(17), DateTimeKind.Utc),
                    HolderLogBytesUsed = reader.IsDBNull(18) ? null : reader.GetInt64(18),
                    HolderLogBytesReserved = reader.IsDBNull(19) ? null : reader.GetInt64(19)
                };
            }

            return found?.CollectionTimeUtc;
        });

        return found;
    }

    /* ---------------- tempdb files for the growth-fit alert (#8882) ---------------- */

    /// <summary>
    /// The tempdb files (database_id 2) of the newest <c>database_size_stats</c> collection: each file's growth settings, its volume
    /// and the volume's free space, all from one collection so they describe one instant. $1 server_id.
    /// </summary>
    public const string TempDbFilesSql = @"
SELECT
    file_id,
    file_name,
    COALESCE(file_type_desc, '') AS file_type_desc,
    total_size_mb,
    auto_growth_mb,
    COALESCE(is_percent_growth, false) AS is_percent_growth,
    growth_pct,
    max_size_mb,
    " + VolumeKey.Sql + @" AS volume_mount_point,
    volume_total_mb,
    volume_free_mb,
    is_autogrow_all_files,
    collection_time
FROM database_size_stats
WHERE server_id = $1
AND   database_id = 2
AND   collection_time = (
    SELECT MAX(collection_time)
    FROM database_size_stats
    WHERE server_id = $1
    AND   database_id = 2
)
ORDER BY file_id";

    /// <summary><see cref="TempDbFilesSql"/> bounded below by <c>collection_time</c> $2, a value a previous read of the same server
    /// returned (<see cref="NewestRowFloor"/>), never a clock. Same rows, same order.</summary>
    public const string TempDbFilesSinceSql = @"
SELECT
    file_id,
    file_name,
    COALESCE(file_type_desc, '') AS file_type_desc,
    total_size_mb,
    auto_growth_mb,
    COALESCE(is_percent_growth, false) AS is_percent_growth,
    growth_pct,
    max_size_mb,
    " + VolumeKey.Sql + @" AS volume_mount_point,
    volume_total_mb,
    volume_free_mb,
    is_autogrow_all_files,
    collection_time
FROM database_size_stats
WHERE server_id = $1
AND   database_id = 2
AND   collection_time >= $2
AND   collection_time = (
    SELECT MAX(collection_time)
    FROM database_size_stats
    WHERE server_id = $1
    AND   database_id = 2
    AND   collection_time >= $2
)
ORDER BY file_id";

    private readonly NewestRowFloor _tempDbFilesFloor = new();

    public Task<List<TempDbFileInfo>> GetTempDbFilesAsync(
        string serverKey, CancellationToken cancellationToken = default)
    {
        return ExecuteWithOneRetryAsync(
            ct => GetTempDbFilesCoreAsync(serverKey, ct),
            serverKey,
            "TempDB growth fit",
            cancellationToken);
    }

    private async Task<List<TempDbFileInfo>> GetTempDbFilesCoreAsync(
        string serverKey, CancellationToken cancellationToken)
    {
        var serverId = ParseServerKey(serverKey);

        var items = new List<TempDbFileInfo>();
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AlertEngine, cancellationToken);
        await _tempDbFilesFloor.ReadAsync(serverId, async since =>
        {
            items.Clear();
            DateTime? newest = null;
            using var command = new NpgsqlCommand(since is null ? TempDbFilesSql : TempDbFilesSinceSql, connection) { CommandTimeout = AlertPassCommandTimeoutSeconds };
            command.Parameters.AddWithValue(serverId);
            AddFloorParameter(command, since);

            using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                var item = new TempDbFileInfo
                {
                    FileId = reader.IsDBNull(0) ? 0 : Convert.ToInt32(reader.GetValue(0), System.Globalization.CultureInfo.InvariantCulture),
                    FileName = reader.IsDBNull(1) ? "" : reader.GetString(1),
                    FileTypeDesc = reader.IsDBNull(2) ? "" : reader.GetString(2),
                    TotalSizeMb = reader.IsDBNull(3) ? null : ToDouble(reader.GetValue(3)),
                    AutoGrowthMb = reader.IsDBNull(4) ? null : ToDouble(reader.GetValue(4)),
                    IsPercentGrowth = !reader.IsDBNull(5) && reader.GetBoolean(5),
                    GrowthPct = reader.IsDBNull(6) ? null : ToDouble(reader.GetValue(6)),
                    MaxSizeMb = reader.IsDBNull(7) ? null : ToDouble(reader.GetValue(7)),
                    VolumeMountPoint = reader.IsDBNull(8) ? null : reader.GetString(8),
                    VolumeTotalMb = reader.IsDBNull(9) ? null : ToDouble(reader.GetValue(9)),
                    VolumeFreeMb = reader.IsDBNull(10) ? null : ToDouble(reader.GetValue(10)),
                    IsAutogrowAllFiles = reader.IsDBNull(11) ? null : reader.GetBoolean(11),
                    CollectionTimeUtc = reader.IsDBNull(12) ? null : DateTime.SpecifyKind(reader.GetDateTime(12), DateTimeKind.Utc)
                };
                items.Add(item);
                if (item.CollectionTimeUtc is { } sampled && (newest is null || sampled > newest))
                {
                    newest = sampled;
                }
            }

            return newest;
        });

        return items;
    }

    /* ---------------- anomalous jobs ---------------- */

    /// <summary>
    /// Lite's anomalous-jobs read (running_jobs table). $2 is the threshold percent (multiplier x 100, as numeric, since percent_of_average is
    /// numeric(10,1)). $4 is the absolute limit in minutes (#10165, 0 is off): a job whose current run is at least that long is read too, but only
    /// with a successful run in the last 30 days (<c>successful_run_count</c> above zero). It tests the count and not the average, because the
    /// average is a truncated integer and a job whose runs take under a second has an average of 0. <c>percent_of_average</c> is NULL when the
    /// average is not above 0 (RunningJobsCollector), and the ORDER BY says NULLS LAST because PostgreSQL sorts NULLs first on DESC. $3 is the newest
    /// snapshot's <c>collection_time</c>, resolved by the freshness probe below and bound as a literal so the planner excludes every other chunk at
    /// plan time (#8013).
    /// <para><c>start_time</c> is the monitored server's own clock, so the newest snapshot's collected UTC offset and time zone id (one
    /// <c>server_properties</c> row) are projected beside it, not <c>COALESCE(..., 0)</c>: the alert body renders an absent offset as an unconverted
    /// server-clock instant (see <c>AlertTimestamp</c>). They ride this statement to keep the pass's command count.</para>
    /// <para>The reader turns that pair into the offset in force at each job's <c>start_time</c> (<see cref="ServerLocalTimes.JobStartOffsetMinutes"/>,
    /// #4821), because the newest offset alone puts a job that started before the zone's last daylight saving change an hour off in
    /// <c>AnomalousJobInfo.StartTimeUtc</c> and the alert's "Started" label.</para>
    /// </summary>
    public const string AnomalousJobsSql = @"
WITH svr AS (
    SELECT sp.utc_offset_minutes, sp.time_zone_id
    FROM server_properties AS sp
    WHERE sp.server_id = $1
    AND   sp.utc_offset_minutes IS NOT NULL
    ORDER BY sp.collection_time DESC
    LIMIT 1
)
SELECT
    job_name,
    job_id,
    current_duration_seconds,
    avg_duration_seconds,
    p95_duration_seconds,
    percent_of_average,
    start_time,
    (SELECT utc_offset_minutes FROM svr) AS utc_offset_minutes,
    (SELECT time_zone_id FROM svr) AS time_zone_id
FROM running_jobs
WHERE server_id = $1
AND collection_time = $3
AND (
        (avg_duration_seconds >= 60 AND percent_of_average >= $2)
     OR ($4 > 0 AND successful_run_count > 0 AND current_duration_seconds >= $4 * 60)
)
ORDER BY percent_of_average DESC NULLS LAST, current_duration_seconds DESC
LIMIT 5";

    /// <summary>The newest <c>running_jobs</c> snapshot inside a window: $1 server_id, $2 window start. Bounded below so
    /// the planner excludes every chunk before the window at plan time; not bounded above, because the collector host's
    /// clock is not this reader's and a snapshot stamped a few minutes ahead is still the newest (#8013).</summary>
    public const string RunningJobsLatestSnapshotWindowedProbeSql = "SELECT MAX(collection_time) FROM running_jobs WHERE server_id = $1 AND collection_time >= $2";

    /// <summary>The unbounded fallback of the probe above, run only when the window is empty, so a server whose collection
    /// stopped earlier still resolves its newest snapshot (which the freshness rule then reports as stale). $1 server_id.</summary>
    public const string RunningJobsLatestSnapshotFallbackProbeSql = "SELECT MAX(collection_time) FROM running_jobs WHERE server_id = $1";

    public Task<AnomalousJobsResult> GetAnomalousJobsAsync(
        string serverKey, int multiplier, int maxMinutes = 0, CancellationToken cancellationToken = default)
    {
        /* #3848: the one retry seam re-asks the store once, two seconds later, when this read crosses its 10 s deadline. The name is the one
           the engine's catch arm records a failure under. */
        return ExecuteWithOneRetryAsync(
            ct => GetAnomalousJobsCoreAsync(serverKey, multiplier, maxMinutes, ct),
            serverKey,
            "anomalous jobs",
            cancellationToken);
    }

    private async Task<AnomalousJobsResult> GetAnomalousJobsCoreAsync(
        string serverKey, int multiplier, int maxMinutes, CancellationToken cancellationToken)
    {
        var serverId = ParseServerKey(serverKey);
        var thresholdPercent = (decimal)(multiplier * 100);

        var items = new List<AnomalousJobInfo>();
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AlertEngine, cancellationToken);

        /* #1812: the latest snapshot is only evidence when fresh — a stopped collector, missed cycles,
           or lost msdb access leaves a stale "latest" that would otherwise read as NOW, and the engine's
           per-run cooldown key expires each pass, so a stale snapshot re-fires the same historical run
           every cooldown, forever. Same rule as Lite's adapter; parity is the point. */
        /* #8013: the probe is windowed to the last two days first (generous over the five-minute cadence), so the planner
           excludes every older chunk; the unbounded probe runs only when the window is empty, so a stopped collector's
           newest snapshot still resolves and is still judged stale by the rule below. The windowed MAX, when it finds a
           row, IS the unbounded MAX. */
        object? snapshot;
        using (var snapshotProbe = new NpgsqlCommand(RunningJobsLatestSnapshotWindowedProbeSql, connection) { CommandTimeout = AlertPassCommandTimeoutSeconds })
        {
            snapshotProbe.Parameters.AddWithValue(serverId);
            snapshotProbe.Parameters.AddWithValue(DateTime.SpecifyKind(DateTime.UtcNow.AddDays(-2), DateTimeKind.Unspecified));
            snapshot = await snapshotProbe.ExecuteScalarAsync(cancellationToken);
        }

        if (snapshot is not DateTime)
        {
            using var fallbackProbe = new NpgsqlCommand(RunningJobsLatestSnapshotFallbackProbeSql, connection) { CommandTimeout = AlertPassCommandTimeoutSeconds };
            fallbackProbe.Parameters.AddWithValue(serverId);
            snapshot = await fallbackProbe.ExecuteScalarAsync(cancellationToken);
        }

        var cadence = ResolveRunningJobsCadence(serverId);
        if (snapshot is not DateTime snapshotTime
            || DateTime.UtcNow - snapshotTime > AnomalousJobsResult.MaxSnapshotAge(cadence))
        {
            return AnomalousJobsResult.Stale;
        }

        /* #5642: the snapshot the rows below were read from, for the age line (naive UTC in the store). */
        DateTime? newestSampleUtc = DateTime.SpecifyKind(snapshotTime, DateTimeKind.Utc);

        using var command = new NpgsqlCommand(AnomalousJobsSql, connection) { CommandTimeout = AlertPassCommandTimeoutSeconds };
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(thresholdPercent);
        /* The store's naive stamp, bound as it came back, so the equality is timestamp against timestamp. */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(snapshotTime, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(maxMinutes);

        ServerClock? clock = null;
        using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var startTime = reader.IsDBNull(6) ? DateTime.MinValue : reader.GetDateTime(6);
            var snapshotOffset = reader.IsDBNull(7) ? (int?)null : reader.GetInt32(7);
            /* #4821: every row carries the same newest-snapshot zone and offset, so the clock is built once. */
            clock ??= ServerLocalTimes.ClockFrom(reader.IsDBNull(8) ? null : reader.GetString(8), snapshotOffset);
            items.Add(new AnomalousJobInfo
            {
                JobName = reader.GetString(0),
                JobId = reader.IsDBNull(1) ? "" : reader.GetString(1),
                CurrentDurationSeconds = reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
                AvgDurationSeconds = reader.IsDBNull(3) ? 0 : reader.GetInt64(3),
                P95DurationSeconds = reader.IsDBNull(4) ? 0 : reader.GetInt64(4),
                PercentOfAverage = reader.IsDBNull(5) ? null : reader.GetDecimal(5),
                StartTime = startTime,
                /* The offset in force when THIS job started, so StartTimeUtc and the "Started" label are right for a
                   job from before the last daylight saving change; a null offset stays null. */
                UtcOffsetMinutes = ServerLocalTimes.JobStartOffsetMinutes(clock, startTime, snapshotOffset),
                NewestSampleUtc = newestSampleUtc
            });
        }

        return new AnomalousJobsResult(SnapshotIsFresh: true, items);
    }

    /* ---------------- database state (baseline deviation) ---------------- */

    /// <summary>The newest database_states collection of the server ($1), as the four upkeep statements below read it.</summary>
    private const string NewestDatabaseStateTime = "(SELECT MAX(collection_time) FROM database_states WHERE server_id = $1)";

    /// <summary>
    /// #7017: <see cref="NewestDatabaseStateTime"/> bounded below by <c>collection_time</c> $2. The four upkeep statements (seed, heal, prune,
    /// clear-recovered) read only the newest collection, and the bound is the database-state floor (<see cref="NewestRowFloor"/>): the previous
    /// collection's time or earlier, never after the newest row, so the lookup returns the same row while TimescaleDB leaves out older chunks.
    /// Each <c>...SinceSql</c> below is its unbounded statement with this one fragment swapped in, so the two cannot drift.
    /// </summary>
    private const string NewestDatabaseStateTimeSince = "(SELECT MAX(collection_time) FROM database_states WHERE server_id = $1 AND collection_time >= $2)";

    /// <summary>The seed with the newest-collection lookup bounded by $2 (#7017). Same rows as <see cref="SeedDatabaseStateExpectedSql"/>.</summary>
    public static readonly string SeedDatabaseStateExpectedSinceSql = SeedDatabaseStateExpectedSql.Replace(NewestDatabaseStateTime, NewestDatabaseStateTimeSince, StringComparison.Ordinal);

    /// <summary>The heal with the newest-collection lookup bounded by $2 (#7017). Same rows as <see cref="HealDatabaseStateBaselineToOnlineSql"/>.</summary>
    public static readonly string HealDatabaseStateBaselineToOnlineSinceSql = HealDatabaseStateBaselineToOnlineSql.Replace(NewestDatabaseStateTime, NewestDatabaseStateTimeSince, StringComparison.Ordinal);

    /// <summary>The prune with the newest-collection lookup bounded by $2 (#7017). Same rows as <see cref="PruneDatabaseStateExpectedSql"/>.</summary>
    public static readonly string PruneDatabaseStateExpectedSinceSql = PruneDatabaseStateExpectedSql.Replace(NewestDatabaseStateTime, NewestDatabaseStateTimeSince, StringComparison.Ordinal);

    /// <summary>The clear-recovered with the newest-collection lookup bounded by $2 (#7017). Same rows as <see cref="ClearRecoveredDatabaseStateAlertsSql"/>.</summary>
    public static readonly string ClearRecoveredDatabaseStateAlertsSinceSql = ClearRecoveredDatabaseStateAlertsSql.Replace(NewestDatabaseStateTime, NewestDatabaseStateTimeSince, StringComparison.Ordinal);

    /// <summary>
    /// Seeds a first-observation baseline for any database in the latest snapshot that has none (insert-if-absent, never overwriting a
    /// baseline or user override). A first observation in an integrity or transient state is not baselined
    /// (<see cref="DatabaseStateTokens.NeverBaselinedSqlList"/>), so onboarding a server mid-outage or mid-restore does not learn that state as
    /// expected. The database stays pending until it settles, and the deviation read alerts meanwhile only if the state is critical.
    /// config schema qualified explicitly, database_states resolves to collect through the search_path. $1 server_id.
    /// </summary>
    public const string SeedDatabaseStateExpectedSql = $@"
INSERT INTO config.database_state_expected (server_id, database_name, expected_state, is_user_override, updated_at)
SELECT $1, ds.database_name, CASE WHEN ds.is_in_standby THEN 'STANDBY' ELSE ds.state_desc END, false, (now() AT TIME ZONE 'UTC')
FROM database_states ds
WHERE ds.server_id = $1
AND   ds.collection_time = {NewestDatabaseStateTime}
AND   ds.state_desc IS NOT NULL
AND   (CASE WHEN ds.is_in_standby THEN 'STANDBY' ELSE ds.state_desc END) NOT IN ({DatabaseStateTokens.NeverBaselinedSqlList})
ON CONFLICT (server_id, database_name) DO NOTHING";

    /// <summary>
    /// #2189: re-learns an illegitimate inferred baseline as ONLINE once the database reaches ONLINE. An expectation recording a state the seed
    /// would refuse to learn (<see cref="DatabaseStateTokens.NeverBaselinedSqlList"/>) is a snapshot of a database mid-something, and once the
    /// database is healthy the steady state is learned instead of paging about the improvement forever. It heals rows the old seed poisoned, and it
    /// covers "reset to current" pressed during a restore or outage, which records whatever it sees with no state filter.
    ///
    /// <para><c>is_user_override = false</c>: an operator who declared an expected state meant it (#2166's composition contract), so a database
    /// parked at expected OFFLINE stays silent while parked and alerts when it comes back ONLINE. Only the machine's own inference is second-guessed.</para>
    ///
    /// <para>The state list is not "anything that is not ONLINE". OFFLINE and STANDBY are steady states the seed learns, and leaving one is real
    /// news. A STANDBY secondary that turns up ONLINE has stopped being a secondary (somebody recovered it, or log shipping is broken), and healing it
    /// would replace that alert with silence. An auto-baselined OFFLINE database brought up for an hour and re-parked would deviate forever against a
    /// baseline it never had.</para>
    ///
    /// <para>It reads the effective state, not <c>state_desc</c>, with the same CASE as the seed and the deviation read. A standby log-shipping
    /// secondary reports <c>state_desc = 'ONLINE'</c> with <c>is_in_standby</c> set, so the raw column would re-baseline every secondary to ONLINE
    /// and alert it forever for being STANDBY (#1986).</para>
    ///
    /// <para>The alerted-state memory is dropped with the baseline it described (#2166), since it only meant something against the stale expectation.
    /// Clearing can cost an extra alert and never a missed one. $1 server_id.</para>
    /// </summary>
    public const string HealDatabaseStateBaselineToOnlineSql = $@"
UPDATE config.database_state_expected e
SET expected_state = 'ONLINE',
    updated_at = (now() AT TIME ZONE 'UTC'),
    last_alerted_state = NULL,
    last_alerted_at = NULL
WHERE e.server_id = $1
AND   e.is_user_override = false
AND   e.expected_state IN ({DatabaseStateTokens.NeverBaselinedSqlList})
AND   EXISTS (
    SELECT 1
    FROM database_states ds
    WHERE ds.server_id = $1
    AND   ds.collection_time = {NewestDatabaseStateTime}
    AND   ds.database_name = e.database_name
    AND   (CASE WHEN ds.is_in_standby THEN 'STANDBY' ELSE ds.state_desc END) = 'ONLINE'
)";

    /// <summary>
    /// Tidies auto-baselines for databases no longer in the newest snapshot (dropped/renamed); user
    /// overrides are kept. $1 server_id.
    /// </summary>
    public const string PruneDatabaseStateExpectedSql = $@"
DELETE FROM config.database_state_expected e
WHERE e.server_id = $1
AND   e.is_user_override = false
AND   NOT EXISTS (
    SELECT 1 FROM database_states ds
    WHERE ds.server_id = $1
    AND   ds.collection_time = {NewestDatabaseStateTime}
    AND   ds.database_name = e.database_name
)";

    /// <summary>
    /// #2166: clears the alerted-state memory for any database the store now shows back at its expected state. It runs beside the seed and the
    /// prune on the same connection, as store maintenance derived from what the store holds and not from what a process observed.
    ///
    /// <para>The engine also clears on the falling edge it witnesses, but only through its in-memory active set, which empties on restart. A
    /// restart between an alert and the recovery left <c>last_alerted_state</c> sticky forever and the next parking read as already announced. This
    /// statement asks the store, so it has no such gap. The engine's clear stays as the immediate path and this owns the invariant.</para>
    ///
    /// <para>One sample at expected is enough, where the deviation rule needs two: clearing can only cause an extra alert, and a flap does not
    /// survive the two-sample deviation test to alert in the first place. The "(ignore)" sentinel clears too. $1 server_id.</para>
    /// </summary>
    public const string ClearRecoveredDatabaseStateAlertsSql = $@"
UPDATE config.database_state_expected e
SET last_alerted_state = NULL,
    last_alerted_at = NULL
WHERE e.server_id = $1
AND   e.last_alerted_state IS NOT NULL
AND   (e.expected_state = '(ignore)'
       OR EXISTS (
           SELECT 1
           FROM database_states ds
           WHERE ds.server_id = $1
           AND   ds.collection_time = {NewestDatabaseStateTime}
           AND   ds.database_name = e.database_name
           AND   (CASE WHEN ds.is_in_standby THEN 'STANDBY' ELSE ds.state_desc END) = e.expected_state
       ))";

    /// <summary>The database-state deviation read (see <see cref="DarlingDatabaseStateDeviations.Sql"/>, #7647: the one copy the fleet reads too). $1 server_id.</summary>
    public const string DatabaseStateDeviationsSql = DarlingDatabaseStateDeviations.Sql;

    /// <summary>#7017: the same read bounded below by <c>collection_time</c> $2 (see <see cref="DarlingDatabaseStateDeviations.SinceSql"/>).</summary>
    public const string DatabaseStateDeviationsSinceSql = DarlingDatabaseStateDeviations.SinceSql;

    /// <summary>Where each server's next database-state read starts (#7017): the previous collection, not the newest.</summary>
    private readonly NewestRowFloor _databaseStateFloor = new();

    public Task<List<DatabaseStateInfo>> GetDatabaseStatesAsync(
        string serverKey, CancellationToken cancellationToken = default)
    {
        /* #3848: the one retry seam re-asks the store once, two seconds later, when this read crosses its 10 s deadline. The name is the one
           the engine's catch arm records a failure under. */
        return ExecuteWithOneRetryAsync(
            ct => GetDatabaseStatesCoreAsync(serverKey, ct),
            serverKey,
            "database state",
            cancellationToken);
    }

    /* The shared interface returns null for "no verdict" (Lite's store has too little evidence to judge). This
       host always has a verdict, so the public method above stays non-nullable and the compiler keeps it that
       way: this explicit member is the only place the two shapes meet, and it passes the list through
       unchanged. */
    async Task<List<DatabaseStateInfo>?> IAlertReadAdapter.GetDatabaseStatesAsync(
        string serverKey, CancellationToken cancellationToken)
    {
        return await GetDatabaseStatesAsync(serverKey, cancellationToken);
    }

    private async Task<List<DatabaseStateInfo>> GetDatabaseStatesCoreAsync(
        string serverKey, CancellationToken cancellationToken)
    {
        var serverId = ParseServerKey(serverKey);

        var items = new List<DatabaseStateInfo>();
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AlertEngine, cancellationToken);

        /* #4606: the seed, heal, prune and clear-recovered maintenance ahead of the deviation read has its own deadlock retry, the narrowest seam
           covering the victim statement. ExecuteWithOneRetryAsync excludes PostgresException on purpose and its other callers have no idempotence
           argument. Every statement here is safe to repeat whole, as in #2143's drop_chunks retry (ExecuteDropChunksWithDeadlockRetryAsync in
           DarlingRetention.cs): the seed is INSERT ... ON CONFLICT DO NOTHING, the heal and prune are keyed off the newest snapshot, and
           clear-recovered is an UPDATE to a fixed NULL. */
        /* #7017: the four statements read only the newest collection, so each takes the database-state floor as a lower bound on
           that lookup when there is one (the floor is the previous collection's time or earlier, so the lookup returns the same
           row). Read once for the sequence and only READ: settling the floor stays with the deviation read below, which is what
           knows what the store holds. A retry of the sequence reuses the same bound, which is still at or before the newest row. */
        var maintenanceSince = _databaseStateFloor.SinceFor(serverId);
        await ExecuteDatabaseStateMaintenanceWithDeadlockRetryAsync(async () =>
        {
            using (var seed = new NpgsqlCommand(maintenanceSince is null ? SeedDatabaseStateExpectedSql : SeedDatabaseStateExpectedSinceSql, connection) { CommandTimeout = AlertPassCommandTimeoutSeconds })
            {
                seed.Parameters.AddWithValue(serverId);
                AddFloorParameter(seed, maintenanceSince);
                await seed.ExecuteNonQueryAsync(cancellationToken);
            }

            /* Beside the seed because it is the same job from the other end (#2189): the seed learns a
               baseline for a database that has none, this un-learns one the database has since outgrown.
               Both run before the read, so a poisoned expectation is corrected on the cycle that notices it
               rather than firing once more first. */
            using (var heal = new NpgsqlCommand(maintenanceSince is null ? HealDatabaseStateBaselineToOnlineSql : HealDatabaseStateBaselineToOnlineSinceSql, connection) { CommandTimeout = AlertPassCommandTimeoutSeconds })
            {
                heal.Parameters.AddWithValue(serverId);
                AddFloorParameter(heal, maintenanceSince);
                await heal.ExecuteNonQueryAsync(cancellationToken);
            }

            using (var prune = new NpgsqlCommand(maintenanceSince is null ? PruneDatabaseStateExpectedSql : PruneDatabaseStateExpectedSinceSql, connection) { CommandTimeout = AlertPassCommandTimeoutSeconds })
            {
                prune.Parameters.AddWithValue(serverId);
                AddFloorParameter(prune, maintenanceSince);
                await prune.ExecuteNonQueryAsync(cancellationToken);
            }

            /* Before the read, so this cycle judges against a memory the store has already healed rather
               than one carried over from a restart (#2166). A database cleared here is one that is back at
               its expected state, so it cannot appear in the deviation read below either way — the
               ordering matters for the NEXT deviation, not this one. */
            using (var clearRecovered = new NpgsqlCommand(maintenanceSince is null ? ClearRecoveredDatabaseStateAlertsSql : ClearRecoveredDatabaseStateAlertsSinceSql, connection) { CommandTimeout = AlertPassCommandTimeoutSeconds })
            {
                clearRecovered.Parameters.AddWithValue(serverId);
                AddFloorParameter(clearRecovered, maintenanceSince);
                await clearRecovered.ExecuteNonQueryAsync(cancellationToken);
            }
        }, serverId, _logger);

        /* #7017: the shared floor loop (see GetTempDbSpaceCoreAsync), with the floor one collection back: the previous
           collection's time, or the newest's when there is only one. The read returns a row even when nothing deviates, carrying
           both times, and returns none only when the store has no collection at or above the bound (the floor row is gone, or
           the server has no rows), which the loop answers with an unbounded read. */
        await _databaseStateFloor.ReadAsync(serverId, async since =>
        {
            items.Clear();
            DateTime? previousCollection = null;
            DateTime? newestCollection = null;
            using var command = new NpgsqlCommand(since is null ? DatabaseStateDeviationsSql : DatabaseStateDeviationsSinceSql, connection) { CommandTimeout = AlertPassCommandTimeoutSeconds };
            command.Parameters.AddWithValue(serverId);
            AddFloorParameter(command, since);

            using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                previousCollection = reader.IsDBNull(4) ? null : reader.GetDateTime(4);
                newestCollection = reader.IsDBNull(5) ? null : reader.GetDateTime(5);
                if (reader.IsDBNull(0))
                {
                    /* The row that carries the times when nothing deviates. */
                    continue;
                }

                items.Add(new DatabaseStateInfo
                {
                    DatabaseName = reader.GetString(0),
                    StateDesc = reader.IsDBNull(1) ? "" : reader.GetString(1),
                    ExpectedState = reader.IsDBNull(2) ? "" : reader.GetString(2),
                    LastAlertedState = reader.IsDBNull(3) ? "" : reader.GetString(3),
                    /* #5642: the newest collection both samples of the two-sample rule end at (naive UTC). */
                    NewestSampleUtc = reader.IsDBNull(5) ? null : DateTime.SpecifyKind(reader.GetDateTime(5), DateTimeKind.Utc)
                });
            }

            return previousCollection ?? newestCollection;
        });

        return items;
    }

    /// <summary>
    /// Runs the database-state seed, heal, prune and clear-recovered sequence with a single immediate retry on
    /// <see cref="PostgresErrorCodes.DeadlockDetected"/> (40P01), the shape of <see cref="DarlingRetention.ExecuteDropChunksWithDeadlockRetryAsync"/>
    /// (#4606). A <c>drop_chunks</c> holding or waiting for an AccessExclusiveLock can pick this sequence's AccessShareLock as its victim, and the
    /// partner clears within milliseconds. Only one retry, because a second deadlock in a row is standing contention and surfacing it is right.
    /// Any non-deadlock exception propagates on the first attempt. The <see cref="ExecuteWithOneRetryAsync{T}"/> retry is untouched, since this sits
    /// inside the read that seam wraps, so a deadlock retried here never counts there. Internal and delegate-seamed so the arms pin without a store.
    /// </summary>
    internal static async Task ExecuteDatabaseStateMaintenanceWithDeadlockRetryAsync(
        Func<Task> maintenance, int serverId, ILogger? logger)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await maintenance();
                return;
            }
            catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.DeadlockDetected && attempt == 1)
            {
                /* Logged once, at Information — this is the expected transient the retry exists to absorb,
                   not a fault: the naming (SQLSTATE + statement family) matches DarlingRetention's own
                   deadlock-retry log so the two halves of this deadlock read the same way in a log search. */
                logger?.LogInformation(
                    "Alert pass database-state maintenance deadlocked ({SqlState}) for server {ServerId} — retrying once (the partner clears in milliseconds)",
                    ex.SqlState, serverId);
            }
        }
    }

    /// <summary>How far back <see cref="ForcePlanFailuresSql"/> looks for a plan's two most recent
    /// collections. Bound as a parameter rather than written into the SQL — see that query's remarks.</summary>
    internal static readonly TimeSpan ForcePlanFailureWindow = TimeSpan.FromHours(2);

    /// <summary>
    /// Forced plans whose failure counter rose between the two most recent collections that carried the plan (#2157). $1 server_id.
    ///
    /// <para>query_store_stats holds one row per plan per interval per collection, and the forcing columns are plan-level attributes repeated
    /// across those rows, so the CTE collapses each (plan, collection_time) to one value with MAX before any comparison. The two-hour window
    /// bounds the hypertable scan, and a plan not collected within it is not failing now (Query Store flushes every 900s).</para>
    ///
    /// <para>The window's lower bound is bound as <c>$2</c> from <see cref="NaiveUtcNow"/>, never <c>now() - interval '2 hours'</c>.
    /// <c>collection_time</c> is naive UTC <c>timestamp</c> and <c>now()</c> is <c>timestamptz</c>, so the comparison converts the naive side at
    /// the session's TimeZone, which initdb takes from the host OS and BuildConfAppend does not pin. Measured on timescaledb:latest-pg17 with one row
    /// per 52s, a one-hour window returned 70 rows under <c>TimeZone='UTC'</c> and 347 under <c>'America/New_York'</c>, and at
    /// <c>'Pacific/Kiritimati'</c> it returns nothing, so the alert never fires there. The service clock also stamped <c>collection_time</c>, so the
    /// two agree on "two hours ago".</para>
    ///
    /// <para>The <c>&gt;</c> comparison makes this a delta read: equal counters and a lower counter (unforce/re-force reset) are silence.</para>
    ///
    /// <para>The newer sighting's <c>collection_time</c> is the last column <c>observed_at</c> (#3579). The delta is a fact about two collections
    /// and reads the same on every pass until the next collection lands, so the engine needs the observation's identity to fire once per collection
    /// and not once per cooldown. It is appended so the ordinals the reader binds do not move, and it is <c>n.collection_time</c>, already in
    /// <c>per_collection</c>'s GROUP BY and the covering index, so the access path is untouched.</para>
    ///
    /// <para>The older sighting's <c>collection_time</c> is the ninth column <c>prior_observed_at</c> (#4659), <c>p.collection_time</c>. It lets a
    /// pass reuse the previous answer while the server's newest collection is unchanged, since the window's lower edge can only drop a row whose
    /// older collection it passes.</para>
    ///
    /// <para><b>The covering index lists exactly the columns here (#3573).</b> <c>PgTableTuning.ForcePlanFailuresIndexName</c> is
    /// <c>(server_id, collection_time DESC) INCLUDE</c> every other column this statement touches, so it runs as an Index Only Scan over one server's
    /// two hours. V1's plain composite was refused by the planner, because <c>server_id</c>'s physical correlation is ~0.02, so heap fetches were priced
    /// as one random page per row and the whole fleet's slice was streamed through the time index (<c>Rows Removed by Filter: 691,058</c> to keep 37,878,
    /// 57,307 buffers, a 10.3 s cold tail against the 10 s deadline). Referencing a <c>qs</c> column the index does not carry fails nothing and
    /// silently reverts to the fleet-wide scan. <c>ForcePlanFailuresAccessPathTests</c> pins the two lists against each other and EXPLAINs the
    /// statement on a live store, so add the column to the index in the same change.</para>
    /// </summary>
    public const string ForcePlanFailuresSql = @"
WITH per_collection AS (
    SELECT
        qs.database_name,
        qs.query_id,
        qs.plan_id,
        qs.collection_time,
        MAX(COALESCE(qs.force_failure_count, 0)) AS failures,
        MAX(CASE WHEN qs.is_forced_plan THEN 1 ELSE 0 END) AS forced,
        MAX(COALESCE(qs.plan_forcing_type, '')) AS forcing_type,
        MAX(COALESCE(qs.last_force_failure_reason, '')) AS reason
    FROM query_store_stats AS qs
    WHERE qs.server_id = $1
    AND   qs.collection_time > $2
    GROUP BY qs.database_name, qs.query_id, qs.plan_id, qs.collection_time
),
ranked AS (
    SELECT
        pc.*,
        ROW_NUMBER() OVER (PARTITION BY pc.database_name, pc.query_id, pc.plan_id ORDER BY pc.collection_time DESC) AS rn
    FROM per_collection AS pc
)
SELECT
    n.database_name,
    n.query_id,
    n.plan_id,
    n.forcing_type,
    n.reason,
    n.failures - p.failures AS failure_delta,
    n.failures AS total_failures,
    n.collection_time AS observed_at,
    p.collection_time AS prior_observed_at
FROM ranked AS n
JOIN ranked AS p
  ON  p.database_name = n.database_name
  AND p.query_id = n.query_id
  AND p.plan_id = n.plan_id
  AND p.rn = 2
WHERE n.rn = 1
AND   n.forced = 1
AND   n.failures > p.failures
ORDER BY n.database_name, n.query_id, n.plan_id";

    /// <summary>#4659's probe: the server's newest collection inside the window. An Index Only Scan on the same
    /// covering index (<c>server_id, collection_time DESC</c>) that reads one tuple.</summary>
    public const string ForcePlanFailuresNewestCollectionSql = @"
SELECT MAX(qs.collection_time)
FROM query_store_stats AS qs
WHERE qs.server_id = $1
AND   qs.collection_time > $2";

    /// <summary>#4659: one server's last full answer, keyed by the newest collection it was computed at and by the
    /// write-fence generation it was read under. Each row carries its older (rn = 2) collection so a later pass can
    /// drop the rows the sliding window has since excluded.</summary>
    private sealed record ForcePlanFailuresMemo(DateTime NewestCollection, long Generation, IReadOnlyList<(ForcePlanFailureInfo Info, DateTime PriorObservedAt)> Rows);

    private readonly ConcurrentDictionary<int, ForcePlanFailuresMemo> _forcePlanFailuresMemo = new();

    private readonly QueryStoreWriteFence? _queryStoreWriteFence;

    /// <summary>Test seam: awaited after the full read has read its rows and before the fence is checked for the
    /// save.</summary>
    internal Func<Task>? BeforeMemoStoreForTests { get; set; }

    /// <summary>Number of times the full forced-plan failure read has run on this adapter (#4659).</summary>
    internal int ForcePlanFailuresFullReads;

    /// <summary>#4659: keeps the entry read under the higher generation, so a slow pass never overwrites a newer memo.</summary>
    internal void StoreMemoForTests(int serverId, long generation, DateTime newest) =>
        StoreMemo(serverId, new ForcePlanFailuresMemo(newest, generation, Array.Empty<(ForcePlanFailureInfo, DateTime)>()));

    internal long? MemoGenerationForTests(int serverId) =>
        _forcePlanFailuresMemo.TryGetValue(serverId, out var m) ? m.Generation : null;

    private void StoreMemo(int serverId, ForcePlanFailuresMemo fresh) =>
        _forcePlanFailuresMemo.AddOrUpdate(serverId, fresh, (_, existing) => existing.Generation > fresh.Generation ? existing : fresh);

    /// <summary>#4659, PURE: the previous answer at a later window start. Exactly the full read's answer while the
    /// server's newest collection is unchanged: the window's lower edge can only remove a plan whose older
    /// collection it passes, never add one. The returned rows are the memo's own objects, shared across passes and
    /// with the engine: callers must not mutate them.</summary>
    internal static List<ForcePlanFailureInfo> ReuseForWindow(
        IReadOnlyList<(ForcePlanFailureInfo Info, DateTime PriorObservedAt)> rows, DateTime windowStartNaive) =>
        rows.Where(r => r.PriorObservedAt > windowStartNaive).Select(r => r.Info).ToList();

    /// <summary>The restart and memory dump rise the store holds (#8884): the shared <see cref="InstanceEvents.StateSql"/> over this server's
    /// <c>collector_state</c> rows, judged by the shared <see cref="InstanceEvents"/> functions. Lite's twin is
    /// <c>LocalDataService.GetInstanceEventsAsync</c>.</summary>
    public Task<InstanceEventInfo> GetInstanceEventsAsync(
        string serverKey, CancellationToken cancellationToken = default)
    {
        return ExecuteWithOneRetryAsync(
            ct => GetInstanceEventsCoreAsync(serverKey, ct),
            serverKey,
            "instance events",
            cancellationToken);
    }

    private async Task<InstanceEventInfo> GetInstanceEventsCoreAsync(
        string serverKey, CancellationToken cancellationToken)
    {
        var serverId = ParseServerKey(serverKey);
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AlertEngine, cancellationToken);
        using var command = new NpgsqlCommand(InstanceEvents.StateSql, connection) { CommandTimeout = AlertPassCommandTimeoutSeconds };
        command.Parameters.AddWithValue(serverId);
        var state = new List<BaselineDiscontinuities.StateRow>();
        await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                state.Add(new BaselineDiscontinuities.StateRow(
                    reader.GetString(0),
                    reader.GetString(1),
                    reader.GetString(2),
                    reader.GetDateTime(3)));
            }
        }

        var info = InstanceEventInfoMapper.ToInstanceEventInfo(state);
        if (info.Restart is not null)
        {
            return info;
        }

        /* #12098: a PostgreSQL target keeps no identity pair, so its restart is read from the postmaster start time its write stats rows carry. One
           source for Aurora, RDS and a stock server, since nothing else fires Instance Restarted for a PostgreSQL target. A SQL Server target has no
           pg_write_stats rows, so this finds nothing there (one indexed lookup on server_id). It runs after the state reader closes, on the same
           connection, so the pass holds one connection under the alert engine's session name and keeps its command timeout. */
        var now = DateTime.UtcNow;
        var restarts = await DarlingPgWriteStatsReader.GetPgRestartsAsync(
            connection, serverId, now.AddMinutes(-PgRestartLookbackMinutes), now, 1, AlertPassCommandTimeoutSeconds, cancellationToken);
        return restarts.Count == 0
            ? info
            : info with { Restart = new InstanceRestartInfo(restarts[0].PreviousStartUtc, restarts[0].NewStartUtc, restarts[0].TimeUtc) };
    }

    /// <summary>How far back, in minutes, the PostgreSQL restart read looks for two write stats samples with different postmaster start times (#12098). It is the
    /// engine's <see cref="AlertEngine.InstanceEventFreshMinutes"/> plus room for the sample before the restart, which a gap in collection can put far back.</summary>
    private const int PgRestartLookbackMinutes = AlertEngine.InstanceEventFreshMinutes + 45;

    /// <summary>
    /// The Severe Error alert's read (#8890): the raw <c>error_reported</c> events the system_health collector first stored for one server at or after
    /// <c>$2</c>, each once. A collector run can store an event again up to <see cref="CollectorContext.EventFallbackWindow"/> later, so the read looks
    /// that far back (<c>$4</c>) for the first copy and drops an event whose first copy is older than <c>$2</c>, the rule of Lite's
    /// <c>StoredEventCopies.SystemHealthEvents</c>. A copy is the same event time and XML. The event time is also held to the collector's skew allowance
    /// before <c>$2</c> (<c>$3</c>, <see cref="EventWindowFloor.SkewAllowance"/>) so the read uses the hypertable's time index. The shred and the filter
    /// are the shared <see cref="SevereErrorAlertRule.FromStoredEvents"/>.
    /// </summary>
    public const string SevereErrorEventsSql = @"
SELECT
    first_copy.event_xml,
    first_copy.collection_time
FROM
(
    SELECT DISTINCT ON (event_time, md5(event_xml))
        event_xml,
        collection_time
    FROM v_system_health_events
    WHERE server_id = $1
    AND   collection_time >= $4
    AND   event_time >= $3
    AND   event_type = 'error_reported'
    AND   event_xml IS NOT NULL
    ORDER BY event_time, md5(event_xml), collection_time
) AS first_copy
WHERE first_copy.collection_time >= $2
ORDER BY first_copy.collection_time";

    /// <summary>The severe errors the store holds for the Severe Error alert (#8890), each event once, with its database named as it was at the error's
    /// time. Lite's twin is <c>LocalDataService.GetSevereErrorAlertEventsAsync</c>.</summary>
    public Task<List<SevereErrorEventInfo>> GetSevereErrorsAsync(
        string serverKey, DateTime collectedSinceUtc, CancellationToken cancellationToken = default)
    {
        return ExecuteWithOneRetryAsync(
            ct => GetSevereErrorsCoreAsync(serverKey, collectedSinceUtc, ct),
            serverKey,
            "severe errors",
            cancellationToken);
    }

    private async Task<List<SevereErrorEventInfo>> GetSevereErrorsCoreAsync(
        string serverKey, DateTime collectedSinceUtc, CancellationToken cancellationToken)
    {
        var serverId = ParseServerKey(serverKey);
        var stored = new List<(string EventXml, DateTime CollectedAtUtc)>();
        await using (var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AlertEngine, cancellationToken))
        await using (var command = new NpgsqlCommand(SevereErrorEventsSql, connection) { CommandTimeout = AlertPassCommandTimeoutSeconds })
        {
            command.Parameters.AddWithValue(serverId);
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(collectedSinceUtc, DateTimeKind.Unspecified) });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(collectedSinceUtc - EventWindowFloor.SkewAllowance, DateTimeKind.Unspecified) });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(collectedSinceUtc - CollectorContext.EventFallbackWindow, DateTimeKind.Unspecified) });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                stored.Add((reader.GetString(0), reader.GetDateTime(1)));
            }
        }

        var errors = SevereErrorAlertRule.FromStoredEvents(stored);
        if (errors.Count == 0)
        {
            return errors;
        }

        /* #5373: each error is named by what its database id carried at the error's own time. */
        var ids = stored
            .Select(s => SystemHealthParser.ParseSevereError(s.EventXml))
            .Where(r => r is not null && SevereErrorAlertRule.Qualifies(r))
            .Select(r => (r!.DatabaseId, r.EventTime))
            .ToList();
        var names = await DatabaseNameHistoryReader.ReadAsync(_postgres, serverId, ids, AlertPassCommandTimeoutSeconds, cancellationToken);
        return SevereErrorAlertRule.FromStoredEvents(stored, (id, time) => names.Resolve(id, time));
    }

    public Task<List<ForcePlanFailureInfo>> GetForcePlanFailuresAsync(
        string serverKey, CancellationToken cancellationToken = default)
    {
        /* #3848: the one retry seam re-asks the store once, two seconds later, when this read crosses its 10 s deadline. The name is the one
           the engine's catch arm records a failure under. */
        return ExecuteWithOneRetryAsync(
            ct => GetForcePlanFailuresCoreAsync(serverKey, ct),
            serverKey,
            "forced-plan failures",
            cancellationToken);
    }

    private async Task<List<ForcePlanFailureInfo>> GetForcePlanFailuresCoreAsync(
        string serverKey, CancellationToken cancellationToken)
    {
        var serverId = ParseServerKey(serverKey);

        /* One value, whole microseconds, for the probe, the SQL and the trim: Npgsql sends a timestamp at
           microsecond precision, so the trim compares against exactly what the store compared against. */
        var windowStart = FloorToMicrosecond(NaiveUtcNow() - ForcePlanFailureWindow);
        var fence = _queryStoreWriteFence;
        var before = fence?.Snapshot(serverId);
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AlertEngine, cancellationToken);

        DateTime? newest;
        using (var probe = new NpgsqlCommand(ForcePlanFailuresNewestCollectionSql, connection) { CommandTimeout = AlertPassCommandTimeoutSeconds })
        {
            probe.Parameters.AddWithValue(serverId);
            probe.Parameters.AddWithValue(windowStart);
            var scalar = await probe.ExecuteScalarAsync(cancellationToken);
            newest = scalar is DateTime stamp ? stamp : null;
        }

        if (newest is null)
        {
            _forcePlanFailuresMemo.TryRemove(serverId, out _);
            return new List<ForcePlanFailureInfo>();
        }

        /* Reused only when no Query Store write was in flight when this pass began, the memo was read under the
           same generation, and nothing began since. A live fan-out commits one database at a time under one
           collection_time, so the newest collection alone cannot say a later database's rows are still to come. */
        if (before is { Quiet: true } b
            && _forcePlanFailuresMemo.TryGetValue(serverId, out var memo)
            && memo.Generation == b.Generation
            && memo.NewestCollection == newest.Value
            && fence!.Snapshot(serverId) == (b.Generation, true))
        {
            return ReuseForWindow(memo.Rows, windowStart);
        }

        Interlocked.Increment(ref ForcePlanFailuresFullReads);
        var rows = new List<(ForcePlanFailureInfo Info, DateTime PriorObservedAt)>();
        using var command = new NpgsqlCommand(ForcePlanFailuresSql, connection) { CommandTimeout = AlertPassCommandTimeoutSeconds };
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(windowStart);
        using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            var info = new ForcePlanFailureInfo
            {
                DatabaseName = reader.IsDBNull(0) ? "" : reader.GetString(0),
                QueryId = reader.IsDBNull(1) ? 0 : reader.GetInt64(1),
                PlanId = reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
                ForcingType = reader.IsDBNull(3) ? "" : reader.GetString(3),
                FailureReason = reader.IsDBNull(4) ? "" : reader.GetString(4),
                FailureDelta = reader.IsDBNull(5) ? 0 : reader.GetInt64(5),
                TotalFailures = reader.IsDBNull(6) ? 0 : reader.GetInt64(6),
                /* #3579: the stored value is naive UTC (see the window-bound remarks above), read back with
                   Kind Unspecified; stamped Utc because that is what it IS and what the property's name says.
                   The engine only ever compares one plan's stamps with each other, so the Kind is honesty
                   rather than arithmetic. */
                ObservedAtUtc = reader.IsDBNull(7) ? null : DateTime.SpecifyKind(reader.GetDateTime(7), DateTimeKind.Utc)
            };
            rows.Add((info, reader.GetDateTime(8)));
        }

        if (BeforeMemoStoreForTests is { } beforeStore)
        {
            await beforeStore();
        }

        /* Saved only if the fence was quiet at both ends and did not move: a write that began, committed or
           ended during the read may or may not be in what was read. */
        var after = fence?.Snapshot(serverId);
        if (before is { Quiet: true } b0 && after is { Quiet: true } a0 && a0.Generation == b0.Generation)
        {
            StoreMemo(serverId, new ForcePlanFailuresMemo(newest.Value, b0.Generation, rows));
        }

        /* Not quiet, or the generation moved: nothing is stored and nothing is removed. A memo that cannot be
           reused is harmless, because reuse needs an equal generation and a quiet fence; removing here could evict
           a newer valid memo a concurrent pass just stored. */

        return rows.Select(r => r.Info).ToList();
    }

    private int ResolveRunningJobsCadence(int serverId) =>
        ResolveCadence(_runningJobsCadenceMinutes, serverId, "running_jobs");

    /// <summary>
    /// A server's effective cadence for one collector: the worker's resolver when it answers usefully,
    /// otherwise the shipped default, otherwise 2 minutes (an unregistered collector name).
    /// </summary>
    private static int ResolveCadence(Func<int, int>? resolver, int serverId, string collectorName)
    {
        var resolved = resolver?.Invoke(serverId) ?? 0;
        if (resolved > 0)
        {
            return resolved;
        }

        return PerformanceMonitor.Collectors.CollectorScheduleDefaults.All.TryGetValue(collectorName, out var schedule)
            ? schedule.FrequencyMinutes
            : 2;
    }

    /* ---------------- wait pile-up (#10153) ---------------- */

    /// <summary>
    /// The Wait Pile-up alert's collector runs (#10153): every successful <c>query_snapshots</c> run that started in the lookback, from the collection log.
    /// A run that found no active request writes no snapshot row, so this is the only proof it ran. $1 server_id, $2 the naive-UTC floor.
    /// <para><b>The run's start, not its log time.</b> Darling stamps the log row when the run ends (<c>DarlingObservability.LogCollectionAsync</c>) and the
    /// snapshot rows when it starts (<c>DarlingCollectorRunner.RunCoreAsync</c>), so the log time minus <c>duration_ms</c> is returned. <c>duration_ms</c> is
    /// the SQL fetch plus the storage phase, so the result lands a moment after its rows' stamp, and <see cref="WaitPileupEvaluator.Read"/> matches the two
    /// within <see cref="WaitPileupEvaluator.MatchTolerance"/>. Otherwise a run slower than half the cadence would sit nearer the next run's rows.</para>
    /// <para><b>Floors.</b> The log time floor finds runs that ended in the lookback, and the start floor keeps those that also started in it.</para>
    /// </summary>
    public static readonly string WaitPileupRunsSql = $"""
SELECT DISTINCT runs.run_start
FROM
(
    SELECT collection_time - make_interval(secs => COALESCE(duration_ms, 0) / 1000.0) AS run_start
    FROM collection_log
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collector_name = '{WaitPileupEvaluator.CollectorName}'
    AND   status = '{PerformanceMonitor.Common.AttentionWindowSql.SuccessStatus}'
) AS runs
WHERE runs.run_start >= $2
ORDER BY runs.run_start DESC
""";

    /// <summary>
    /// The Wait Pile-up alert's counts (#10153): the snapshot rows in the lookback that were waiting, per (collection_time, trimmed wait_type, database_name).
    /// The monitor's own sessions are left out (<see cref="MonitorSessionFilter"/>), and so are system sessions (<c>session_id &gt; 50</c>, the Long-Running Query
    /// read's rule). The excluded waits and databases are the engine's (<see cref="WaitPileupEvaluator.Read"/>). $1 server_id, $2 the floor.
    /// <para><b>Cost.</b> One server, from <see cref="WaitPileupEvaluator.CountsFloor"/> (the oldest judged run less the match tolerance), grouped to a few
    /// rows per collection.</para>
    /// </summary>
    public static readonly string WaitPileupCountsSql = $"""
SELECT
    r.collection_time,
    btrim(r.wait_type) AS wait_type,
    r.database_name,
    CAST(COUNT(*) AS integer) AS requests
FROM query_snapshots AS r
WHERE r.server_id = $1
AND   r.collection_time >= $2
AND   r.session_id > 50
AND   r.wait_type IS NOT NULL
AND   btrim(r.wait_type) <> ''
{MonitorSessionFilter}
GROUP BY r.collection_time, btrim(r.wait_type), r.database_name
""";

    /// <summary>
    /// The Wait Pile-up card's requests (#10153): the rows of the one snapshot collection $2 (matched to the newest judged run) whose trimmed wait type is
    /// in $3, longest elapsed first, at most $4 rows for each wait type. The same session rules as <see cref="WaitPileupCountsSql"/>.
    /// <see cref="ExcludedDatabasesToken"/> is replaced by the excluded-database predicate (operands $5 onward), applied ahead of the per-wait-type rank so
    /// the cap counts only rows the card can show (#10752).
    /// </summary>
    public static readonly string WaitPileupRequestsSql = $"""
SELECT
    ranked.wait_type,
    ranked.database_name,
    ranked.login_name,
    ranked.program_name,
    ranked.query_hash,
    ranked.query_text,
    ranked.total_elapsed_time_ms
FROM (
    SELECT
        btrim(r.wait_type) AS wait_type,
        r.database_name,
        r.login_name,
        r.program_name,
        r.query_hash,
        r.query_text,
        r.total_elapsed_time_ms,
        row_number() OVER (PARTITION BY btrim(r.wait_type) ORDER BY r.total_elapsed_time_ms DESC NULLS LAST, r.session_id) AS wait_rank
    FROM query_snapshots AS r
    WHERE r.server_id = $1
    AND   r.collection_time = $2
    AND   r.session_id > 50
    AND   btrim(r.wait_type) = ANY($3)
    {MonitorSessionFilter}
    AND   NOT {ExcludedDatabasesToken}
) AS ranked
WHERE ranked.wait_rank <= $4
ORDER BY ranked.wait_type, ranked.wait_rank
""";

    /// <summary>The place in <see cref="WaitPileupRequestsSql"/> the excluded-database predicate goes.</summary>
    private const string ExcludedDatabasesToken = "/*excluded_databases*/";

    public Task<WaitPileupWindow> GetWaitPileupWindowAsync(
        string serverKey, int lookbackMinutes, DateTime now, int windowMinutes, CancellationToken cancellationToken = default)
    {
        /* The one retry seam (#3848), under the name the engine's catch arm records a failure under. */
        return ExecuteWithOneRetryAsync(
            ct => GetWaitPileupWindowCoreAsync(serverKey, lookbackMinutes, now, windowMinutes, ct),
            serverKey,
            "wait pile-up",
            cancellationToken);
    }

    private async Task<WaitPileupWindow> GetWaitPileupWindowCoreAsync(
        string serverKey, int lookbackMinutes, DateTime now, int windowMinutes, CancellationToken cancellationToken)
    {
        var serverId = ParseServerKey(serverKey);
        /* The engine's evaluation time, naive UTC, so the floors here and the runs the evaluator judges are on one clock. */
        var evaluatedAt = DateTime.SpecifyKind(now, DateTimeKind.Unspecified);
        var floor = FloorToMicrosecond(evaluatedAt.AddMinutes(-lookbackMinutes));

        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AlertEngine, cancellationToken);

        var runs = new List<DateTime>();
        using (var command = new NpgsqlCommand(WaitPileupRunsSql, connection) { CommandTimeout = AlertPassCommandTimeoutSeconds })
        {
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(floor);
            using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                runs.Add(reader.GetDateTime(0));
            }
        }

        /* Only the collections the rule can match: from the oldest judged run less the match tolerance. No evaluation, no counts read. */
        var countsFloor = WaitPileupEvaluator.CountsFloor(runs, evaluatedAt, windowMinutes);
        if (countsFloor is null)
        {
            return runs.Count == 0 ? WaitPileupWindow.Empty : new WaitPileupWindow(runs, Array.Empty<WaitPileupCount>());
        }

        var counts = new List<WaitPileupCount>();
        using (var command = new NpgsqlCommand(WaitPileupCountsSql, connection) { CommandTimeout = AlertPassCommandTimeoutSeconds })
        {
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(FloorToMicrosecond(countsFloor.Value));
            using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                counts.Add(new WaitPileupCount(
                    reader.GetDateTime(0),
                    reader.GetString(1),
                    reader.IsDBNull(2) ? null : reader.GetString(2),
                    reader.GetInt32(3)));
            }
        }

        return runs.Count == 0 && counts.Count == 0 ? WaitPileupWindow.Empty : new WaitPileupWindow(runs, counts);
    }

    public Task<IReadOnlyList<WaitPileupRequest>> GetWaitPileupRequestsAsync(
        string serverKey, DateTime collectionTimeUtc, IReadOnlyList<string> waitTypes, IReadOnlyList<string> excludedDatabases, int maxRows,
        CancellationToken cancellationToken = default)
    {
        return ExecuteWithOneRetryAsync(
            ct => GetWaitPileupRequestsCoreAsync(serverKey, collectionTimeUtc, waitTypes, excludedDatabases, maxRows, ct),
            serverKey,
            "wait pile-up requests",
            cancellationToken);
    }

    private async Task<IReadOnlyList<WaitPileupRequest>> GetWaitPileupRequestsCoreAsync(
        string serverKey, DateTime collectionTimeUtc, IReadOnlyList<string> waitTypes, IReadOnlyList<string> excludedDatabases, int maxRows,
        CancellationToken cancellationToken)
    {
        if (waitTypes.Count == 0)
        {
            return Array.Empty<WaitPileupRequest>();
        }

        var serverId = ParseServerKey(serverKey);
        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AlertEngine, cancellationToken);
        /* #10752: the excluded databases are left out in the query, ahead of the per-wait-type cap. The builder's database operands bind from $5. */
        var exclusionSql = LongRunningQueryExclusions.None.BuildSqlPredicates("r.program_name", "r.login_name", "r.database_name", excludedDatabases, firstParameterOrdinal: 5);
        var sql = WaitPileupRequestsSql.Replace(ExcludedDatabasesToken, exclusionSql.DatabasePredicate, StringComparison.Ordinal);
        using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = AlertPassCommandTimeoutSeconds };
        command.Parameters.AddWithValue(serverId);
        /* The collection time came back from the store as naive UTC; Kind is pinned so Npgsql binds it as timestamp, never timestamptz. */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(collectionTimeUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(waitTypes.Select(w => w.Trim()).ToArray());
        command.Parameters.AddWithValue(Math.Clamp(maxRows, 1, 1000));
        foreach (var operand in exclusionSql.Operands)
        {
            command.Parameters.AddWithValue(operand);
        }

        var requests = new List<WaitPileupRequest>();
        using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            requests.Add(new WaitPileupRequest(
                reader.GetString(0),
                reader.IsDBNull(1) ? null : reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetString(2),
                reader.IsDBNull(3) ? null : reader.GetString(3),
                reader.IsDBNull(4) ? null : reader.GetString(4),
                /* The whole statement is judged, then cut to the alert's preview length (#5320). */
                reader.IsDBNull(5) ? null : McpHelpers.StatementPreview(reader.GetString(5), AlertStatementPreviewLength),
                reader.IsDBNull(6) ? 0 : reader.GetInt64(6)));
        }

        return requests;
    }

    /* ---------------- helpers ---------------- */

    /// <summary>#4659: the value truncated to whole microseconds (10 ticks), the precision a Postgres timestamp holds.</summary>
    internal static DateTime FloorToMicrosecond(DateTime value) =>
        DateTime.SpecifyKind(new DateTime(value.Ticks - value.Ticks % 10), value.Kind);

    /// <summary>Naive-UTC now, Kind-Unspecified — the product's PG timestamp discipline.</summary>
    private static DateTime NaiveUtcNow() =>
        DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);

    /// <summary>The (start, end) collection_time window Lite's GetTimeRange produces for hoursBack.</summary>
    private static (DateTime StartTime, DateTime EndTime) Window(int hoursBack)
    {
        var endTime = NaiveUtcNow();
        return (endTime.AddHours(-hoursBack), endTime);
    }

    private static int ParseServerKey(string serverKey) =>
        int.Parse(serverKey, CultureInfo.InvariantCulture);

    /// <summary>numeric(p,s) columns read back as decimal — coerce like Lite's ToDouble.</summary>
    private static double ToDouble(object value) =>
        Convert.ToDouble(value, CultureInfo.InvariantCulture);
}
