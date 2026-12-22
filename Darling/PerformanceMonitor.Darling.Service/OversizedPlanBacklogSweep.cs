/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data;
using System.Diagnostics;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Service.Targets;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// Drains <c>collect.oversized_plan_backlog</c> (#3392): the low-frequency, one-plan-at-a-time errand that fetches the cached plans
/// <see cref="QueryPlanXmlCaptureLimits"/> declined to capture.
/// <para>One plan per connection per fetch is the design, not a starting cadence. Several large plans in one result set is the shape the cap
/// prevents: the client materializes each plan as one string, and the Large Object Heap churn causes process-wide GC pauses that stall unrelated
/// collectors (see <see cref="QueryPlanXmlCaptureLimits"/>). <see cref="FetchSql"/> is a single-row <c>sys.dm_exec_text_query_plan</c> call with three
/// scalar parameters, and <see cref="FetchOnePlanAsync"/> is the only method touching a monitored server, takes one plan and opens and disposes its
/// own connection.</para>
/// <para>Its own cadence, invoked from <c>DarlingWorker</c>'s fleet-level checks beside the daily purge (the <see cref="DarlingRetention"/> shape), so it
/// cannot extend a live collection cycle. <see cref="SweepInterval"/> is well below every measured compile age (13.6 hours to 144.6 days), so a pass
/// is not racing cache eviction.</para>
/// <para>An empty backlog costs one indexed SELECT per server per tick, so there is no knob to turn off.</para>
/// <para>Every outcome is a recorded state, never an exception. Zero rows back means the handle renders no plan, so <c>expired_at</c> is
/// stamped. A fetch that could not complete stamps only the attempt, so the row stays claimable: retiring a row over a transient connect failure would
/// recreate the blind spot this closes.</para>
/// <para>Every tick is a recorded state too, including empty ones (#3399): one <c>collection_log</c> run-record per tick under the fleet sentinel
/// (<see cref="DarlingObservability.LogOversizedPlanSweepRunAsync"/>), so an absent row past <see cref="SweepInterval"/> means the pass did not run.
/// The write is in a <c>finally</c> and takes <see cref="CancellationToken.None"/> (as in <see cref="RecordOutcomeAsync"/>), so a tick interrupted by
/// shutdown still records what it did.</para>
/// </summary>
internal static class OversizedPlanBacklogSweep
{
    /// <summary>
    /// How often one pass runs: far below the shortest measured compile age (13.6 hours), so handles stay resolvable over many passes. It is also the
    /// sentinel run-record rate (#3399): every tick writes one <c>collection_log</c> row, held for
    /// <see cref="DarlingRetention.CollectionLogRetentionDays"/> days. Shortening it buys drain with rows in a table retention must prune, and shrinks
    /// the room for the connect wait (<see cref="ConnectWaitDelay"/> times <see cref="MaxConnectWaitAttempts"/>) to stay a minority of one interval.
    /// </summary>
    internal static readonly TimeSpan SweepInterval = TimeSpan.FromMinutes(15);

    /// <summary>
    /// How long the gate waits before re-attempting a tick whose target list came back empty on a host that has sweepable targets, the cold-start
    /// case where registrations exist and have not finished connecting.
    /// <para>It is coarse relative to the fleet loop's 15-second cadence (four passes): a re-attempt at or below that cadence re-fires the gate on every
    /// pass until the first connect, and each pass writes a run-record. One minute cleared the measured cold start (first tick 1m50s after service start,
    /// servers connecting 30 seconds after that), so the first re-attempt finds a runtime.</para>
    /// </summary>
    internal static readonly TimeSpan ConnectWaitDelay = TimeSpan.FromMinutes(1);

    /// <summary>
    /// How many consecutive <see cref="ConnectWaitDelay"/> re-attempts the gate may spend waiting for a first runtime before falling back to
    /// <see cref="SweepInterval"/>. The wait covers about ten times the measured connect latency for at most a few extra run-records, and stays a
    /// fraction of one interval: a budget covering a whole interval is that interval under another name.
    /// <para>Spent, not reset, when it runs out: <see cref="NextSweepDelay"/> holds the count at this maximum, so a host whose targets never connect pays
    /// the burst once per process and then writes one run-record per interval. Clearing it would repeat the burst every interval.</para>
    /// </summary>
    internal const int MaxConnectWaitAttempts = 5;

    /// <summary>
    /// #4732: the longest delay <see cref="NextSweepDelay"/> can return, which is how far ahead of now the worker's stamp can sit when written.
    /// The worker's due check treats a stamp further ahead as a wall clock that stepped backwards, so this must never be smaller than either
    /// delay, or the sweep wakes early. Derived from both.
    /// </summary>
    internal static readonly TimeSpan LongestSweepDelay =
        SweepInterval >= ConnectWaitDelay ? SweepInterval : ConnectWaitDelay;

    /// <summary>
    /// Plans one pass may fetch for one server. It is the RATE bound. The per-fetch isolation above is the MEMORY bound, and raising this batches nothing.
    /// <para>It is a ceiling on a LIMIT, not a quota: <c>OversizedPlanBacklog.ClaimSql</c> takes at most this many rows, so a drained backlog costs one
    /// indexed store SELECT and no target work. The same ceiling gives each measured store class the rate its backlog depth asks for.</para>
    /// <para>Worst case at the top of the range: one server's pass is serial under <see cref="PerPlanBudget"/>, so ten fetches at the cap take
    /// 150 seconds, and the fleet pass is serial too. The statement filter's judging is the service's own work and adds to that
    /// (<see cref="SessionFor"/>, #5367). A claim takes at most <c>OversizedPlanBacklog.TriedRowsPerClaim</c> tried rows while never-tried rows wait, so the worst
    /// pass is 240 seconds, or 300 when tried rows fill the claim.
    /// Two passes never overlap: <c>DarlingWorker</c> tracks the pass and its gate will not launch on an incomplete one. A pass that outruns
    /// <see cref="SweepInterval"/> runs back-to-back at the same one-plan-at-a-time load. The measured pass is 126 plans in 6,155 ms.</para>
    /// </summary>
    internal const int MaxPlansPerServerPerTick = 10;

    /// <summary>
    /// #8404: the most rows a day of passes can take off one server's backlog when every pass finishes inside <see cref="SweepInterval"/>:
    /// <see cref="MaxPlansPerServerPerTick"/> times the passes a day holds. The claim bounds captured plus expired together, so this bounds the day's
    /// drain. It is the interval's ceiling, not the reachable figure: a pass that overruns its interval costs the next slot.
    /// <c>get_oversized_plan_backlog</c> reports it beside <see cref="ReachableRowsPerServer"/>.
    /// </summary>
    internal static int RowsPerServerPerDayCeiling => MaxPlansPerServerPerTick * (int)(TimeSpan.FromDays(1) / SweepInterval);

    /// <summary>
    /// #8404: the most rows the given number of passes could have taken off one server's backlog, captured and expired together. It is held
    /// against the passes that FINISHED in the day: the run record is written when a pass ends, so a pass in flight adds up to one claim with no
    /// record yet. The count is store-wide and includes passes that reached no server, so this is an upper bound.
    /// </summary>
    internal static int ReachableRowsPerServer(int passes) => passes * MaxPlansPerServerPerTick;

    /// <summary>
    /// #8567: the most never-tried pending rows one server keeps: what <see cref="RowsPerServerPerDayCeiling"/> drains in one retention period
    /// (<see cref="DarlingRetention.OversizedPlanBacklogRetentionDays"/>). Each pass drops the least recently sighted rows past it unfetched
    /// (<c>OversizedPlanBacklog.DropOverCapSql</c>). It does not widen the drain. It bounds what waits, so a server whose over-cap plans arrive faster
    /// than the ceiling stops accumulating rows the claim's largest-first order would never reach.
    /// </summary>
    internal static int PendingRowsPerServerCap =>
        RowsPerServerPerDayCeiling * DarlingRetention.OversizedPlanBacklogRetentionDays;

    /// <summary>
    /// #8567: the most rows one trim statement drops for one server in one pass. A server far over the cap is brought down over several passes,
    /// so no trim approaches <c>OversizedPlanBacklog.CommandTimeoutSeconds</c>. About forty times the most one server was measured adding between two
    /// passes, so the trim gains on any arrival seen.
    /// </summary>
    internal const int MaxRowsDroppedPerServerPerTick = 20_000;

    /// <summary>
    /// #8567: the day <c>get_oversized_plan_backlog</c> counts <c>rows_dropped_last_day</c> over. It is how long the trim keeps its per-hour drop
    /// counts (<c>OversizedPlanBacklog.PurgeDropCountsSql</c>, #8691) and how long a row an older build dropped and held stays
    /// (<c>OversizedPlanBacklog.PurgeDroppedSql</c>), so every drop of that day is there to count and none outlives it.
    /// </summary>
    internal static readonly TimeSpan DroppedRowHold = TimeSpan.FromDays(1);

    /// <summary>
    /// WALL-CLOCK ceiling for one plan's fetch: connect, execute and drain. A command timeout bounds the wait for a network read and SqlClient resets it
    /// on every read that arrives, so a large result that trickles never trips it (see <c>ICollectorSchemaInfo.PerItemWallClockBudget</c>). A plan that
    /// cannot be read in this time on the collector's own path is abandoned and re-attempted on a later pass. The claim orders tried rows by attempt
    /// age, and takes at most half of a claim's slots so tried rows cannot keep a never-tried row out.
    /// </summary>
    internal static readonly TimeSpan PerPlanBudget = TimeSpan.FromSeconds(15);

    /// <summary>
    /// The provider-level twin of <see cref="PerPlanBudget"/>, set so a stalled EXECUTE surfaces as a driver error naming the timeout instead of a
    /// cancellation. Equal to the budget, so it can only fire at or before the wall clock.
    /// </summary>
    internal const int FetchCommandTimeoutSeconds = 15;

    /// <summary>
    /// The fetch: one row, one plan, three scalar parameters.
    /// <para>The parameters are the values the collector's own plan apply passed (statement offsets for <c>query_stats</c>, module-grain literals for
    /// <c>procedure_stats</c>), because a <c>plan_handle</c> with the wrong offsets is a different statement's plan.</para>
    /// <para>The handle round-trips through <c>CONVERT(varbinary(64), @plan_handle, 1)</c> from the <c>varchar(130)</c> hex form the backlog stores. It binds
    /// as <c>NVarChar260</c>, not <c>NVarChar128</c>: a truncated handle converts cleanly and matches nothing, which would be read as an evicted plan and
    /// stamped as an expiry on every row.</para>
    /// <para><c>query_plan</c> is NULL for some plans the DMV finds but cannot render, so the predicate collapses both misses into "no rows".</para>
    /// <para>No <c>OPTION(RECOMPILE)</c>: there is no parameter-sensitive ranking here, and the cached plan for a three-scalar TVF call should be reused.</para>
    /// </summary>
    internal const string FetchSql = @"
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

SELECT /* PerformanceMonitorLite */
    tqp.query_plan
FROM sys.dm_exec_text_query_plan
     (
         CONVERT(varbinary(64), @plan_handle, 1),
         @statement_start_offset,
         @statement_end_offset
     ) AS tqp
WHERE tqp.query_plan IS NOT NULL;";

    /// <summary>What one fetch established.</summary>
    internal enum PlanFetchVerdict
    {
        /// <summary>The plan came back and is stored.</summary>
        Captured,

        /// <summary>The handle no longer renders a plan — a benign, expected end state.</summary>
        Expired,

        /// <summary>The fetch could not complete (a connect failure, a driver fault, its own budget, or a judging
        /// budget an earlier plan had already used). Nothing was learned; the row stays claimable and the attempt is
        /// NOT counted toward <see cref="MaxJudgeAttempts"/>.</summary>
        Failed,

        /// <summary>The plan had the whole judging budget to itself and overran it. The row stays claimable and the
        /// attempt IS counted: this is the only outcome that counts toward <see cref="MaxJudgeAttempts"/> (#5367 review, A-M1).</summary>
        JudgeTimedOut,
    }

    /// <summary>
    /// What one tick did, accumulated across the fleet pass for the run-record (#3399). Mutable and passed down because the per-server step is
    /// failure-isolated: a server that faults mid-pass has already contributed captures and expiries, which a return value would discard. Not
    /// thread-safe, because the pass is a serial <c>foreach</c> (concurrent plan fetches are the regression this class prevents).
    /// </summary>
    internal sealed class SweepTally
    {
        /// <summary>Servers the pass REACHED — incremented before the attempt, so it is the denominator
        /// <see cref="ServersFaulted"/> is read against rather than a count of clean ones.</summary>
        internal int ServersSwept { get; set; }

        /// <summary>Servers whose pass ended on an unexpected fault (logged and isolated per server).</summary>
        internal int ServersFaulted { get; set; }

        /// <summary>Backlog rows the claims returned across the fleet.</summary>
        internal int PlansClaimed { get; set; }

        /// <summary>Plans fetched and stored — what <c>rows_collected</c> reports.</summary>
        internal int PlansCaptured { get; set; }

        /// <summary>Handles that no longer render a plan, stamped <c>expired_at</c>.</summary>
        internal int PlansExpired { get; set; }

        /// <summary>Fetches that could not complete. The rows stay claimable, so this is a retry count.</summary>
        internal int FetchFailures { get; set; }

        /// <summary>#8567: never-tried rows dropped unfetched because a newer sighting of the same query is waiting.</summary>
        internal int RowsSuperseded { get; set; }

        /// <summary>#8567: never-tried rows dropped unfetched because the server was past <see cref="PendingRowsPerServerCap"/>.</summary>
        internal int RowsOverCap { get; set; }

        /// <summary>#8567: servers whose trim did not complete. Their claim still ran, on an untrimmed backlog.</summary>
        internal int TrimFaults { get; set; }

        /// <summary>Milliseconds inside <see cref="FetchOnePlanAsync"/> — what <c>sql_duration_ms</c> means.</summary>
        internal long TargetMs { get; set; }

        /// <summary>Whether shutdown ended the pass before it reached every server.</summary>
        internal bool Interrupted { get; set; }
    }

    /// <summary>
    /// The status and summary for one tick's run-record. SUCCESS when every fetch and server pass completed, WARNING when a fetch failed, a server
    /// faulted, or shutdown cut the pass short (the <see cref="DarlingRetention.BuildRunRecordSummary"/> vocabulary). The four counts are always
    /// emitted, empty tick included, so a zero is a measurement. The fault and interrupt clauses appear only when they happened. Pure.
    /// </summary>
    internal static (string Status, string Message) BuildRunRecordSummary(SweepTally tally)
    {
        ArgumentNullException.ThrowIfNull(tally);

        var status = tally.FetchFailures == 0 && tally.ServersFaulted == 0 && tally.TrimFaults == 0 && !tally.Interrupted
            ? "SUCCESS"
            : "WARNING";

        var message =
            $"Swept {CountText.Plural(tally.ServersSwept, "server")}: "
            + $"{CountText.Plural(tally.PlansClaimed, "plan")} claimed, "
            + $"{tally.PlansCaptured.ToString(CultureInfo.InvariantCulture)} captured, "
            + $"{tally.PlansExpired.ToString(CultureInfo.InvariantCulture)} expired, "
            + $"{CountText.Plural(tally.FetchFailures, "fetch failure")}";

        /* #8567: the rows the pass dropped unfetched, with the reason for each, only on a pass that dropped some. */
        if (tally.RowsSuperseded > 0 || tally.RowsOverCap > 0)
        {
            message +=
                $", {(tally.RowsSuperseded + tally.RowsOverCap).ToString(CultureInfo.InvariantCulture)} dropped unfetched "
                + $"({tally.RowsSuperseded.ToString(CultureInfo.InvariantCulture)} superseded by a newer sighting of the same query, "
                + $"{tally.RowsOverCap.ToString(CultureInfo.InvariantCulture)} past the pending cap)";
        }

        if (tally.TrimFaults > 0)
        {
            message += $", the trim did not complete on {CountText.Plural(tally.TrimFaults, "server")}";
        }

        if (tally.ServersFaulted > 0)
        {
            message += $", {CountText.Plural(tally.ServersFaulted, "server")} faulted (see prior warnings)";
        }

        if (tally.Interrupted)
        {
            message += "; interrupted by service shutdown";
        }

        return (status, message);
    }

    /// <summary>
    /// Whether one monitored-server registration could ever carry a runtime this sweep would visit: the pre-connect half of the per-server skip in
    /// <see cref="RunAsync"/>.
    /// <para>It reads the registration, not the runtime, because the gate must separate "no target has connected yet" from "this host has no sweepable
    /// target", and <c>ServerLoopState.Runtime</c> is null in both. <c>MonitoredServer.IsPostgres</c> settles it exactly: <c>DarlingServerConnector.ConnectAsync</c>
    /// branches on it and only its PostgreSQL arm stamps <c>CollectorTargetInfo.Engine</c>.</para>
    /// <para><c>MonitoredServer.TargetEngine</c> folds an absent or misspelled engine to SQL Server, so a typo counts as sweepable, as the connector will treat it.</para>
    /// </summary>
    internal static bool IsSweepableTarget(MonitoredServer config)
    {
        ArgumentNullException.ThrowIfNull(config);

        return !config.IsPostgres;
    }

    /// <summary>
    /// When the next tick is due and what is left of the connect-wait budget. Pure.
    /// <para>An empty target list means two opposite things. Sweepable targets with no connected runtime are mid-connect (transient), so a full
    /// <see cref="SweepInterval"/> would waste a slot. No sweepable target (a PostgreSQL-only host, where the cap, backlog and sweep live in the SQL
    /// Server plan-XML collectors) is permanent, so that host takes the full interval, because a re-attempt there would never terminate.</para>
    /// <para>Any connected target ends the wait and clears the budget, so a restart costs about one extra run-record.</para>
    /// </summary>
    /// <param name="sweepableTargets">Registrations <see cref="IsSweepableTarget"/> admits, connected or not.</param>
    /// <param name="connectedTargets">Those of them carrying a runtime now, which this pass will visit.</param>
    /// <param name="connectWaitAttempts">Re-attempts already spent waiting for a first runtime.</param>
    internal static (TimeSpan Delay, int ConnectWaitAttempts) NextSweepDelay(
        int sweepableTargets, int connectedTargets, int connectWaitAttempts)
    {
        if (sweepableTargets <= 0 || connectedTargets > 0)
        {
            return (SweepInterval, 0);
        }

        return connectWaitAttempts < MaxConnectWaitAttempts
            ? (ConnectWaitDelay, connectWaitAttempts + 1)
            : (SweepInterval, connectWaitAttempts);
    }

    /// <summary>One pass over the fleet. Never throws; a server that fails is logged and the pass continues.</summary>
    /// <param name="servers">
    /// The connected runtimes from the tick's server snapshot. A registration with no live runtime has no connection to borrow.
    /// Whether to wait for one is <see cref="NextSweepDelay"/>'s question.
    /// </param>
    /// <param name="targetProvider">Tests pass one to see what the sweep does to a target. Null picks the server's own.</param>
    internal static async Task RunAsync(
        NpgsqlDataSource postgres,
        IReadOnlyList<ServerRuntime> servers,
        ILogger? logger,
        CancellationToken cancellationToken,
        ITargetProvider? targetProvider = null)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(servers);

        var tally = new SweepTally();
        var sw = Stopwatch.StartNew();

        try
        {
            foreach (var server in servers)
            {
                if (cancellationToken.IsCancellationRequested)
                {
                    tally.Interrupted = true;
                    return;
                }

                /* The engine gate lives HERE, at the boundary a query would cross, rather than resting on the
                   backlog never holding a PostgreSQL server's rows — the PlanForceBot's reasoning. Only the two
                   SQL Server collectors describe observations, so a PostgreSQL row is unreachable today, and this
                   is what keeps it unreachable if that ever stops being true. */
                if (server.Config.IsPostgres || server.Target.Engine != CollectorTargetEngine.SqlServer)
                {
                    continue;
                }

                /* Counted BEFORE the attempt, so it is the number of servers this tick REACHED. Counting only
                   clean passes would make the run-record's fault clause a fraction of itself. */
                tally.ServersSwept++;

                try
                {
                    await SweepServerAsync(postgres, server, tally, logger, targetProvider, cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    /* Service shutdown ends the pass quietly. The caller tracks this task without awaiting it, so
                       a fault escaping here would be an UNOBSERVED exception rather than one anybody handles —
                       and a shutdown is not a fault. Outcomes already fetched were written on
                       CancellationToken.None, so nothing measured is discarded. */
                    tally.Interrupted = true;
                    return;
                }
                catch (Exception ex)
                {
                    /* Failure-isolated per server: this pass is launched and not awaited, so an escaping fault
                       would be an UNOBSERVED exception rather than one anybody handles — and the fleet would
                       lose the whole tick's sweep with nothing logged.

                       Unfiltered on purpose, unlike the usual `ex is not OperationCanceledException` arm. That
                       filter exists so a shutdown is never swallowed as a fault, and the arm ABOVE already
                       answers the shutdown case on the token. What is left is a cancellation whose token is not
                       ours, which is not a shutdown and so IS a per-server fault — filtered out, it would be
                       the one exception shape that escapes. */
                    tally.ServersFaulted++;

                    logger?.LogDebug(
                        "Oversized-plan backlog sweep on '{Server}' ended early: {Message}",
                        server.Config.DisplayName, ex.Message);
                }
            }
        }
        finally
        {
            /* ONE run-record per tick, on every exit path (#3399) — the early returns above are the
               interesting ones, because a record written only after a complete pass is a record whose
               absence means either "the sweep is dead" or "the last pass was interrupted", and those need
               opposite responses. CancellationToken.None for the RecordOutcomeAsync reason: the tick's
               measurements are already paid for, so a shutdown arriving here must not discard them.
               Failure-isolated inside the writer, so this cannot fault the task the worker tracks. */
            sw.Stop();

            var (status, message) = BuildRunRecordSummary(tally);
            await DarlingObservability.LogOversizedPlanSweepRunAsync(
                postgres, status, tally.PlansCaptured, sw.ElapsedMilliseconds, tally.TargetMs, message,
                logger, CancellationToken.None).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// One server's pass: claim a small set, then fetch each claimed plan SEPARATELY. The loop is the only
    /// thing that iterates; every step inside it is single-plan.
    /// </summary>
    private static async Task SweepServerAsync(
        NpgsqlDataSource postgres,
        ServerRuntime server,
        SweepTally tally,
        ILogger? logger,
        ITargetProvider? targetProvider,
        CancellationToken cancellationToken)
    {
        var pending = await ClaimAsync(postgres, server.ServerId, cancellationToken, tally, logger).ConfigureAwait(false);
        tally.PlansClaimed += pending.Count;

        /* #4348: one standalone scrub session per batch (a pass over one server's claimed plans), so the 15-second
           judging budget is shared across the batch and a plan the budget cannot cover stays claimable. */
        var scrub = new SensitiveStatements.Session();

        if (pending.Count == 0)
        {
            return;
        }

        foreach (var plan in pending)
        {
            if (cancellationToken.IsCancellationRequested)
            {
                tally.Interrupted = true;
                LogScrub(scrub, server, logger);
                return;
            }

            /* Timed around the fetch ALONE, which is the only step here that touches a monitored server —
               so the sum is what sql_duration_ms claims to be on the run-record, and the claim and the
               outcome write fall to the storage phase where they belong. */
            var fetchStart = Stopwatch.GetTimestamp();

            var session = SessionFor(plan, scrub);
            var (verdict, planXml, error) = await FetchOnePlanAsync(server, plan, session, logger, targetProvider, cancellationToken)
                .ConfigureAwait(false);

            if (!ReferenceEquals(session, scrub))
            {
                LogScrub(session, server, logger);
            }

            tally.TargetMs += (long)Stopwatch.GetElapsedTime(fetchStart).TotalMilliseconds;

            await RecordOutcomeAsync(postgres, server, plan, verdict, planXml, logger).ConfigureAwait(false);

            switch (verdict)
            {
                case PlanFetchVerdict.Captured:
                    tally.PlansCaptured++;
                    logger?.LogInformation(
                        "Oversized-plan backlog: captured a {Bytes}-byte {Collector} plan on '{Server}' that exceeded the {Cap}-byte capture cap (#3392)",
                        plan.Observation.ObservedBytes, plan.CollectorName, server.Config.DisplayName,
                        QueryPlanXmlCaptureLimits.MaxCapturedPlanXmlBytes);
                    break;

                case PlanFetchVerdict.Expired:
                    tally.PlansExpired++;
                    logger?.LogDebug(
                        "Oversized-plan backlog: the {Collector} plan handle for a {Bytes}-byte plan on '{Server}' no longer renders a plan — recorded as expired (#3392)",
                        plan.CollectorName, plan.Observation.ObservedBytes, server.Config.DisplayName);
                    break;

                default:
                    tally.FetchFailures++;
                    logger?.LogDebug(
                        "Oversized-plan backlog: the {Collector} fetch for a {Bytes}-byte plan on '{Server}' did not complete ({Message}) — the row stays claimable (#3392)",
                        plan.CollectorName, plan.Observation.ObservedBytes, server.Config.DisplayName, error);
                    break;
            }
        }

        LogScrub(scrub, server, logger);
    }

    /// <summary>#4348: the batch's statement-filter counters, once per batch and only when the batch judged
    /// something it withheld or could not judge.</summary>
    private static void LogScrub(SensitiveStatements.Session scrub, ServerRuntime server, ILogger? logger)
    {
        if (scrub.Named == 0 && scrub.TimedOut == 0 && scrub.Unjudged == 0)
        {
            return;
        }

        logger?.LogInformation(
            "Oversized-plan backlog: statement filter on '{Server}': {Named} withheld, {TimedOut} timed out, {Unjudged} unjudged, {Ms} ms",
            server.Config.DisplayName, scrub.Named, scrub.TimedOut, scrub.Unjudged, scrub.ElapsedMs);
    }

    /// <summary>
    /// One server's step before any fetch: the trim (<see cref="TrimAsync"/>), then the server's next few un-captured rows, oldest attempt first, on one
    /// store connection. The claim only reads: it takes no lock and marks nothing, because the sweep is the single writer here and a lock held across a
    /// target fetch is the shape a bound must never take.
    /// </summary>
    /// <param name="tally">The pass's tally, which takes the trim's counts. Null when no pass is being recorded.</param>
    internal static async Task<List<OversizedPlanBacklog.PendingPlan>> ClaimAsync(
        NpgsqlDataSource postgres,
        int serverId,
        CancellationToken cancellationToken,
        SweepTally? tally = null,
        ILogger? logger = null)
    {
        var claimed = new List<OversizedPlanBacklog.PendingPlan>(MaxPlansPerServerPerTick);

        await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.OversizedPlanIntake, cancellationToken).ConfigureAwait(false);

        await TrimAsync(connection, serverId, DateTime.UtcNow, tally, logger, cancellationToken).ConfigureAwait(false);

        /* A trim that failed can leave the connection closed. The claim does not depend on the trim, so it gets
           an open one either way. */
        if (connection.State != ConnectionState.Open)
        {
            await connection.CloseAsync().ConfigureAwait(false);
            await connection.OpenAsync(cancellationToken).ConfigureAwait(false);

            /* #11529: the reopen starts from the pool's name, so the session is named again. */
            await StoreSessionNames.NameAsync(connection, StoreSessionNames.OversizedPlanIntake, cancellationToken).ConfigureAwait(false);
        }

        await using var command = new NpgsqlCommand(
            OversizedPlanBacklog.ClaimSql(MaxPlansPerServerPerTick), connection)
        {
            CommandTimeout = OversizedPlanBacklog.CommandTimeoutSeconds,
        };

        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });

        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            claimed.Add(new OversizedPlanBacklog.PendingPlan(
                reader.GetString(0),
                new OversizedPlanObservation(
                    reader.GetString(1),
                    reader.GetString(2),
                    reader.GetInt32(3),
                    reader.GetInt32(4),
                    reader.IsDBNull(5) ? null : reader.GetString(5),
                    QueryHash: null,
                    reader.GetInt64(6)),
                reader.GetInt32(7),
                reader.GetBoolean(8)));
        }

        return claimed;
    }

    /// <summary>
    /// #8567: holds one server's waiting rows to what the claim can serve. Four statements, each its own transaction: remove rows an older build
    /// dropped and held past <see cref="DroppedRowHold"/>, remove drop counts older than that (#8691), drop every never-tried row last sighted more than
    /// <see cref="OversizedPlanBacklog.SightingRefreshWidthMinutes"/> before the newest sighting of its query (a stored <c>last_seen_at</c> trails the
    /// latest sighting by up to that width), then drop the least recently sighted never-tried rows past <see cref="PendingRowsPerServerCap"/>. A drop
    /// deletes the row and adds it to the hour's count in one statement (#8691), and a later sighting inserts it again.
    /// <para>Never throws, short of a shutdown: a failed trim is counted on the tally (a WARNING run record) and the claim runs on the backlog as it
    /// stands. Reaches no monitored server.</para>
    /// </summary>
    /// <param name="connection">The claim's open store connection.</param>
    /// <param name="utcNow">The pass's clock: the stamp a dropped row takes, and what the hold is measured back from.</param>
    internal static async Task TrimAsync(
        NpgsqlConnection connection,
        int serverId,
        DateTime utcNow,
        SweepTally? tally,
        ILogger? logger,
        CancellationToken cancellationToken)
    {
        /* Naive-UTC storage — see PgCollectorRowWriter. */
        var now = DateTime.SpecifyKind(utcNow, DateTimeKind.Unspecified);

        try
        {
            await using (var purge = new NpgsqlCommand(OversizedPlanBacklog.PurgeDroppedSql, connection)
            {
                CommandTimeout = OversizedPlanBacklog.CommandTimeoutSeconds,
            })
            {
                purge.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
                purge.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = now - DroppedRowHold });
                await purge.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            }

            await using (var purgeCounts = new NpgsqlCommand(OversizedPlanBacklog.PurgeDropCountsSql, connection)
            {
                CommandTimeout = OversizedPlanBacklog.CommandTimeoutSeconds,
            })
            {
                purgeCounts.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = now - DroppedRowHold });
                await purgeCounts.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            }

            /* #8789: the new rows the collectors' sightings left out since the last pass, which the trim would have dropped and
               counted here. Taken once per pass, so a plan left out on every collection cycle between two passes counts once, as
               it did when the trim deleted it. They are over-cap drops. */
            int leftOut;
            await using (var take = new NpgsqlCommand(OversizedPlanBacklog.TakeLeftOutSql, connection)
            {
                CommandTimeout = OversizedPlanBacklog.CommandTimeoutSeconds,
            })
            {
                take.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
                take.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = now });
                leftOut = Convert.ToInt32(await take.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false), CultureInfo.InvariantCulture);
            }

            if (tally is not null)
            {
                tally.RowsOverCap += leftOut;
            }

            int superseded;
            await using (var supersede = new NpgsqlCommand(OversizedPlanBacklog.SupersedeSql, connection)
            {
                CommandTimeout = OversizedPlanBacklog.CommandTimeoutSeconds,
            })
            {
                supersede.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
                supersede.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = now });
                supersede.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = now - DroppedRowHold });
                supersede.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = MaxRowsDroppedPerServerPerTick });
                superseded = Convert.ToInt32(await supersede.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false), CultureInfo.InvariantCulture);
            }

            if (tally is not null)
            {
                tally.RowsSuperseded += superseded;
            }

            /* The cap is held against rows that are each the newest sighting of their query. A supersede that
               stopped at its limit has more of them to drop, so the cap waits for a pass where it did not: cutting
               by sighting age first would drop a query's only row while another query's stale re-keys stayed. */
            var overCap = 0;
            if (superseded < MaxRowsDroppedPerServerPerTick)
            {
                await using var cap = new NpgsqlCommand(OversizedPlanBacklog.DropOverCapSql, connection)
                {
                    CommandTimeout = OversizedPlanBacklog.CommandTimeoutSeconds,
                };

                cap.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
                cap.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = now });
                cap.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = now - DroppedRowHold });
                cap.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = PendingRowsPerServerCap });
                cap.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = MaxRowsDroppedPerServerPerTick });
                overCap = Convert.ToInt32(await cap.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false), CultureInfo.InvariantCulture);
            }

            if (tally is not null)
            {
                tally.RowsOverCap += overCap;
            }

            if (superseded > 0 || overCap > 0 || leftOut > 0)
            {
                logger?.LogInformation(
                    "Oversized-plan backlog: dropped {Superseded} pending row(s) on server {ServerId} unfetched for a newer sighting of the same query and {OverCap} past the {Cap}-row pending cap (#8567)",
                    superseded, serverId, overCap + leftOut, PendingRowsPerServerCap);
            }
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            /* Isolated, so a store fault in the trim costs this pass the trim and not the claim. A shutdown is not
               a fault and is not caught: the pass's own handler ends the pass on it. */
            if (tally is not null)
            {
                tally.TrimFaults++;
            }

            logger?.LogDebug(
                "Oversized-plan backlog: the trim on server {ServerId} did not complete: {Message} (#8567)",
                serverId, ex.Message);
        }
    }

    /// <summary>
    /// One plan, on its own connection, under its own budget. The only method here that reaches a monitored server. The connection is opened and
    /// disposed inside it, so per-fetch isolation is a property of this signature, not of how a caller loops.
    /// </summary>
    private static async Task<(PlanFetchVerdict Verdict, string? PlanXml, string? Error)> FetchOnePlanAsync(
        ServerRuntime server,
        OversizedPlanBacklog.PendingPlan plan,
        SensitiveStatements.Session scrub,
        ILogger? logger,
        ITargetProvider? targetProvider,
        CancellationToken cancellationToken)
    {
        using var budget = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        budget.CancelAfter(PerPlanBudget);

        try
        {
            var provider = targetProvider ?? TargetProviders.For(server.Target);

            await using var connection = provider.CreateConnection(server.ConnectionString);
            await connection.OpenAsync(budget.Token).ConfigureAwait(false);

            using var command = provider.CreateCommand(
                new CollectorQuery(FetchSql, new[]
                {
                    /* NVarChar260, never NVarChar128 — see FetchSql: the hex handle is 130 characters and a
                       truncated one matches nothing, which would read as an expiry. */
                    new CollectorParameter("@plan_handle", plan.Observation.PlanHandle, CollectorParameterType.NVarChar260),
                    new CollectorParameter("@statement_start_offset", plan.Observation.StatementStartOffset, CollectorParameterType.Int32),
                    new CollectorParameter("@statement_end_offset", plan.Observation.StatementEndOffset, CollectorParameterType.Int32),
                }),
                connection,
                FetchCommandTimeoutSeconds);

            await using var reader = await command.ExecuteReaderAsync(budget.Token).ConfigureAwait(false);

            if (!await reader.ReadAsync(budget.Token).ConfigureAwait(false) || await reader.IsDBNullAsync(0, budget.Token).ConfigureAwait(false))
            {
                return (PlanFetchVerdict.Expired, null, null);
            }

            /* One managed string, up to a few megabytes, once per fetch. That allocation is the thing the
               capture cap exists to bound — and it is bounded here by the shape rather than by a size: one
               plan at a time, on a connection nothing else is using, off the collection path, at most
               MaxPlansPerServerPerTick per server per pass. The cap's problem was two hundred of these inside
               a cycle's drain, not one of them. */
            var planXml = reader.GetString(0);

            return JudgeFetchedPlan(scrub, planXml, plan.AttemptCount);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || budget.IsCancellationRequested)
        {
            /* Classified on the TOKEN, not the exception type, the StallWaitProbeRunner reasoning: cancelling
               a SqlClient operation does not reliably surface as OperationCanceledException, and a service
               shutdown must never be recorded as this fetch's own outcome. A shutdown re-throws. */
            if (cancellationToken.IsCancellationRequested)
            {
                throw;
            }

            logger?.LogDebug(
                "Oversized-plan backlog: a {Collector} plan fetch on '{Server}' failed after at most {Budget}s: {Message} (#3392)",
                plan.CollectorName, server.Config.DisplayName,
                PerPlanBudget.TotalSeconds.ToString("F0", CultureInfo.InvariantCulture), ex.Message);

            return (PlanFetchVerdict.Failed, null, ex.Message);
        }
    }

    /// <summary>
    /// How many judge timeouts a row gets before a plan the judging budget keeps failing to cover is retired as the whole-plan marker (#5320).
    /// The claim orders by last attempt only, so without a cap a plan that always needs more than the session budget is fetched and judged on every
    /// pass. The first timeout leaves the row claimable in case the budget was short that once, and the second is the plan, not the pass. Only a timeout
    /// on a plan that had the whole budget adds to <c>attempt_count</c> (<see cref="PlanFetchVerdict.JudgeTimedOut"/>). A connect failure, an expiry,
    /// or a plan that met a partly used budget says nothing about the plan (#5367).
    /// </summary>
    internal const int MaxJudgeAttempts = 2;

    /// <summary>
    /// #4348: the statement filter on a fetched plan, where the value first lands and before it is stored. <paramref name="scrub"/> is the batch's
    /// session. The sweep never makes one here.
    /// <para>A plan the judging budget could not cover is normally not stored as the marker: the verdict is <see cref="PlanFetchVerdict.Failed"/> or
    /// <see cref="PlanFetchVerdict.JudgeTimedOut"/>, so the row stays claimable for the next pass. Only a plan that had the whole budget to itself can say
    /// anything about itself. If it overruns, it is <c>JudgeTimedOut</c>, which counts one attempt, and on a row already timed out
    /// <see cref="MaxJudgeAttempts"/> minus one times that is terminal: the marker is stored as the capture, setting <c>captured_at</c>. A plan that met a
    /// budget an earlier plan had used stays Failed and is not counted.</para>
    /// </summary>
    /// <param name="scrub">The batch's statement-filter session.</param>
    /// <param name="planXml">The fetched plan.</param>
    /// <param name="priorAttempts">The row's <c>attempt_count</c> when it was claimed.</param>
    internal static (PlanFetchVerdict Verdict, string? PlanXml, string? Error) JudgeFetchedPlan(
        SensitiveStatements.Session scrub, string planXml, int priorAttempts)
    {
        /* Whole budget: nothing was presented to this session before this plan, so the 15 seconds are this plan's
           alone. Values counts every non-empty value, which is what charges the budget, and a spent session has
           had values presented, so the one test covers the partly spent and the fully spent. */
        var wholeBudget = scrub.Values == 0 && !scrub.Spent;

        if (!scrub.TryXml(planXml, out var judged))
        {
            if (!wholeBudget)
            {
                return (PlanFetchVerdict.Failed, null, "the statement filter's judging budget was spent before this plan");
            }

            if (priorAttempts + 1 >= MaxJudgeAttempts)
            {
                return (PlanFetchVerdict.Captured, judged, null);
            }

            return (PlanFetchVerdict.JudgeTimedOut, null, "the plan overran the statement filter's judging budget");
        }

        return (PlanFetchVerdict.Captured, judged, null);
    }

    /// <summary>
    /// The judging session for one claimed plan (#5367): the batch's shared session for a row never tried, a session of its own for a tried row.
    /// <para><see cref="JudgeFetchedPlan"/> retires a plan only when it was judged on a whole budget, which on the shared session means first in its batch.
    /// A tried row is claimed behind the never-tried rows, so it could stay out of first place on every pass and be fetched and judged forever. A session of its own
    /// gives every tried row a whole budget, so each claim ends in a judged plan, a counted timeout, or the marker. The cost is the time bound in
    /// <see cref="MaxPlansPerServerPerTick"/>.</para>
    /// </summary>
    internal static SensitiveStatements.Session SessionFor(
        OversizedPlanBacklog.PendingPlan plan,
        SensitiveStatements.Session batch,
        Func<SensitiveStatements.Session>? fresh = null) =>
        plan.Tried ? (fresh ?? (() => new SensitiveStatements.Session()))() : batch;

    /// <summary>
    /// The statement that records a verdict. Only a judge timeout adds to <c>attempt_count</c> (and a capture, which
    /// retires the row): a connect failure, an expiry or a budget skip stamps the attempt time and nothing else.
    /// </summary>
    internal static string OutcomeSql(PlanFetchVerdict verdict) => verdict switch
    {
        PlanFetchVerdict.Captured => OversizedPlanBacklog.RecordCaptureSql,
        PlanFetchVerdict.Expired => OversizedPlanBacklog.RecordExpirySql,
        PlanFetchVerdict.JudgeTimedOut => OversizedPlanBacklog.RecordAttemptSql,
        _ => OversizedPlanBacklog.RecordFailureSql,
    };

    /// <summary>
    /// Stamps one row's outcome. Runs on <see cref="CancellationToken.None"/> like the stall probe's store write: the target query is already paid
    /// for, so a shutdown between the fetch and the write would discard a real DMV read. Never throws.
    /// </summary>
    private static async Task RecordOutcomeAsync(
        NpgsqlDataSource postgres,
        ServerRuntime server,
        OversizedPlanBacklog.PendingPlan plan,
        PlanFetchVerdict verdict,
        string? planXml,
        ILogger? logger)
    {
        var sql = OutcomeSql(verdict);

        try
        {
            await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.OversizedPlanIntake, CancellationToken.None).ConfigureAwait(false);
            await using var command = new NpgsqlCommand(sql, connection)
            {
                CommandTimeout = OversizedPlanBacklog.CommandTimeoutSeconds,
            };

            /* $1..$6 are the primary key, $7 the attempt stamp, $8 the content when there is any. Naive-UTC
               storage — see PgCollectorRowWriter. */
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = server.ServerId });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = plan.CollectorName });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = plan.Observation.PlanHandle });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = plan.Observation.SqlHandle });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = plan.Observation.StatementStartOffset });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = plan.Observation.StatementEndOffset });
            command.Parameters.Add(new NpgsqlParameter
            {
                NpgsqlDbType = NpgsqlDbType.Timestamp,
                Value = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified),
            });

            if (verdict == PlanFetchVerdict.Captured)
            {
                command.Parameters.Add(new NpgsqlParameter
                {
                    NpgsqlDbType = NpgsqlDbType.Text,
                    Value = PgCollectorRowWriter.StripEmbeddedNuls(planXml ?? string.Empty),
                });
            }

            await command.ExecuteNonQueryAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger?.LogDebug(
                "Oversized-plan backlog: the {Verdict} outcome for a {Collector} plan on '{Server}' was not stored: {Message}",
                verdict, plan.CollectorName, server.Config.DisplayName, ex.Message);
        }
    }
}
