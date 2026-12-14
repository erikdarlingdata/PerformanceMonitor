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
/// Drains <c>collect.oversized_plan_backlog</c> (#3392): the low-frequency, deliberately
/// one-plan-at-a-time errand that goes back for the cached plans
/// <see cref="QueryPlanXmlCaptureLimits"/> declined to capture.
///
/// <para><b>ONE PLAN PER CONNECTION PER FETCH, and that is the whole design, not a starting cadence.</b>
/// Several large plan fetches in one result set is precisely the shape the cap exists to prevent: the cost is
/// not the target's execution and not the wire, it is the CLIENT materializing each plan as one managed
/// string, whose Large-Object-Heap churn produces process-wide GC pauses that stall unrelated collectors on
/// unrelated connections (the mechanism <see cref="QueryPlanXmlCaptureLimits"/> documents and measured). So
/// "make it faster by fetching a few at once" is not an optimization here, it is the regression. The
/// structure enforces it rather than asking: <see cref="FetchSql"/> is a single-row
/// <c>sys.dm_exec_text_query_plan</c> call taking three SCALAR parameters — there is no set-valued input to
/// widen — and <see cref="FetchOnePlanAsync"/> is the only method here that touches a monitored server, takes
/// exactly one plan, and opens and disposes its OWN connection, so N plans cost N connections by
/// construction. <c>OversizedPlanBacklogPins</c> holds each of those properties.</para>
///
/// <para><b>Its own cadence, off the host loop, never the collector rotation.</b> Invoked from
/// <c>DarlingWorker</c>'s fleet-level cadence checks beside the daily purge — the
/// <see cref="DarlingRetention"/> shape — so it cannot compete with, queue behind, or extend a live
/// collection cycle's wall-clock budget. <see cref="SweepInterval"/> is generously below every compile age
/// measured on the population it drains (13.6 hours to 144.6 days on the fleet's outlier server), so a
/// pass every fifteen minutes is not racing cache eviction.</para>
///
/// <para><b>An empty backlog costs one indexed SELECT per server per tick.</b> A deployment that captures no
/// plans at all never records a sighting, so its backlog is permanently empty and its claim returns nothing —
/// there is no knob to turn off, because there is nothing to turn off.</para>
///
/// <para><b>Every outcome is a recorded state, never an exception.</b> Zero rows back means the handle no
/// longer renders a plan: <c>expired_at</c> is stamped and the sweep moves on, which the issue calls a benign
/// expected outcome for a best-effort backlog. A fetch that could not COMPLETE is deliberately not that — it
/// stamps only the attempt, so the row stays claimable. Conflating the two would retire a row over a
/// transient connect failure and recreate the blind spot this exists to close.</para>
///
/// <para><b>And every TICK is a recorded state too, including the empty ones (#3399).</b> The per-plan
/// verdicts above describe rows; they cannot describe a pass that claimed nothing, and a pass that claimed
/// nothing is the ordinary case on a deployment whose backlog is drained. So one
/// <c>collection_log</c> run-record lands per tick under the fleet sentinel
/// (<see cref="DarlingObservability.LogOversizedPlanSweepRunAsync"/>), whatever the tick found — which is
/// what makes an ABSENT row past <see cref="SweepInterval"/> mean the pass did not run, rather than meaning
/// nothing needed fetching. The write is in a <c>finally</c> and takes
/// <see cref="CancellationToken.None"/>, the <see cref="RecordOutcomeAsync"/> reasoning one level up: a tick
/// interrupted by shutdown still measured everything it did, and a run-record that is skipped on the paths
/// that end a pass early is a run-record whose absence no longer means anything.</para>
/// </summary>
internal static class OversizedPlanBacklogSweep
{
    /// <summary>
    /// How often one pass runs. Every fifteen minutes: far below the shortest compile age measured on the
    /// plans this drains (13.6 hours, which is fifty-four passes), so the handles are still resolvable many
    /// passes over, and with <see cref="MaxPlansPerServerPerTick"/> it is at most forty single-row DMV reads
    /// per server per hour — 1,680 across a 42-server fleet, against the ~1,400 new over-cap identities an
    /// hour measured on the store class whose arrival outruns its drain.
    ///
    /// <para><b>It is also the sentinel run-record rate</b>, since every tick writes one
    /// <c>collection_log</c> row under the fleet sentinel whatever it found (#3399): four an hour, 96 a day,
    /// held for <see cref="DarlingRetention.CollectionLogRetentionDays"/> days. Shortening it buys drain with
    /// rows in the one table retention has to prune, and eats into the connect-wait budget below, which only
    /// shortens anything while <see cref="ConnectWaitDelay"/> times <see cref="MaxConnectWaitAttempts"/>
    /// stays a minority of one interval.</para>
    /// </summary>
    internal static readonly TimeSpan SweepInterval = TimeSpan.FromMinutes(15);

    /// <summary>
    /// How long the gate waits before RE-ATTEMPTING a tick whose target list came back empty on a host that
    /// HAS sweepable targets — the cold-start case, where the registrations exist and simply have not
    /// finished connecting yet.
    ///
    /// <para>One minute is four passes of the fleet loop's own 15-second cadence, and that ratio is the
    /// property that matters rather than the absolute value: a re-attempt scheduled at or below the loop's
    /// cadence re-fires the gate on every pass until the first connect, and every one of those passes writes
    /// a run-record. So this is deliberately coarse relative to the loop instead of as small as it could be.</para>
    ///
    /// <para>Sized from the measured cold start — the first tick landed 1m50s after service start and the
    /// fleet's servers began connecting 30 seconds after that — so one minute clears the observed connect
    /// latency with room, and the FIRST re-attempt is the one that finds a runtime.</para>
    /// </summary>
    internal static readonly TimeSpan ConnectWaitDelay = TimeSpan.FromMinutes(1);

    /// <summary>
    /// How many consecutive <see cref="ConnectWaitDelay"/> re-attempts the gate may spend waiting for a
    /// first runtime before falling back to <see cref="SweepInterval"/>. Five, so the wait covers five
    /// minutes — about ten times the measured connect latency — for at most five extra run-records, and a
    /// third of one <see cref="SweepInterval"/>. That ratio is the bound worth watching rather than the
    /// count: a budget covering a whole interval is that interval under another name, and the gate would
    /// have no short path left to take.
    ///
    /// <para><b>Spent, not reset, when it runs out.</b> <see cref="NextSweepDelay"/> HOLDS the count at this
    /// maximum rather than clearing it, so a host whose SQL Server targets never connect at all pays the
    /// burst once per process and then writes exactly one run-record per interval forever. Clearing it there
    /// would turn a permanently unreachable fleet into a fresh burst every interval, which is the row-growth
    /// objection to a plain short retry interval.</para>
    /// </summary>
    internal const int MaxConnectWaitAttempts = 5;

    /// <summary>
    /// #4732: the longest delay <see cref="NextSweepDelay"/> can return, which is how far ahead of now the worker's
    /// stamp for this sweep can sit when it is written. The worker's due check treats a stamp further ahead than this
    /// as a wall clock that stepped backwards, so this must never be smaller than either delay: a smaller span would
    /// wake the sweep early. Derived from both, so lengthening the connect wait past the interval widens it.
    /// </summary>
    internal static readonly TimeSpan LongestSweepDelay =
        SweepInterval >= ConnectWaitDelay ? SweepInterval : ConnectWaitDelay;

    /// <summary>
    /// Plans one pass may fetch for one server. Ten, and the number is the RATE bound; the per-fetch
    /// isolation above is the MEMORY bound, and the two are independent — raising this would not batch
    /// anything, it would take longer.
    ///
    /// <para><b>A ceiling on a LIMIT, not a quota.</b> <c>OversizedPlanBacklog.ClaimSql</c> takes at most
    /// this many rows, so a server whose backlog is drained claims what is there and its tick costs one
    /// indexed store SELECT and no target work at all. That is why the two measured store classes — one
    /// arriving at a handful of long-lived cache residents per server, one at ~1,400 new identities an hour
    /// fleet-wide — need no separate values: the same ceiling produces the rate each one's own backlog depth
    /// asks for.</para>
    ///
    /// <para><b>What it costs at the top of the range.</b> One server's pass is serial under
    /// <see cref="PerPlanBudget"/>, so the worst case for one monitored server is ten times fifteen seconds,
    /// 150 seconds of fetch; the fleet pass is serial too, so 42 servers all timing out at the cap is 105 minutes of
    /// fetch. The statement filter's judging is the service's own work, not the monitored server's, and adds to that:
    /// a row never tried shares one 15-second judging budget with the rest of its batch, and a row tried before
    /// judges on a budget of its own (<see cref="SessionFor"/>, #5367). A claim takes at most
    /// <c>OversizedPlanBacklog.TriedRowsPerClaim</c> tried rows while never-tried rows are waiting (five of ten), so the
    /// worst pass is five tried rows that each overrun their own budget plus five never-tried rows that share one:
    /// five times (15 s fetch plus 15 s judging) plus five times 15 s fetch plus one 15 s budget, 240 seconds. With no
    /// never-tried rows waiting the tried rows fill the claim, ten times (15 s fetch plus 15 s judging), 300 seconds;
    /// that pass spends no time on new rows because there are none.
    /// Two passes never overlap whatever the interval — <c>DarlingWorker</c> tracks the pass and its gate
    /// will not launch on top of an incomplete one — so a pass that outruns <see cref="SweepInterval"/> runs
    /// back-to-back with its successor at the SAME one-plan-at-a-time load rather than at two passes' worth
    /// of concurrent fetches. That is the bound which matters, and it is the per-fetch isolation above that
    /// provides it. The measured pass is nowhere near any of this: 126 plans in 6,155 ms, ~49 ms each.</para>
    /// </summary>
    internal const int MaxPlansPerServerPerTick = 10;

    /// <summary>
    /// #8404: the most rows a day of passes can take off one server's backlog when every pass finishes inside
    /// <see cref="SweepInterval"/>: <see cref="MaxPlansPerServerPerTick"/> times the passes a day holds at that interval.
    /// The claim bounds captured plus expired together, so this bounds the day's DRAIN, not captures alone. It is the
    /// interval's ceiling, not the reachable figure: the worker launches a pass only after the previous one has
    /// finished, so a pass that overruns its interval costs the next slot, and the passes that ran in a day can sit
    /// below the interval's count. <c>get_oversized_plan_backlog</c> reports this beside <see cref="ReachableRowsPerServer"/>
    /// for the passes its run records show. Derived from the two constants, so it moves with them.
    /// </summary>
    internal static int RowsPerServerPerDayCeiling => MaxPlansPerServerPerTick * (int)(TimeSpan.FromDays(1) / SweepInterval);

    /// <summary>
    /// #8404: the most rows the given number of passes could have taken off one server's backlog, each pass claiming at
    /// most <see cref="MaxPlansPerServerPerTick"/>, captured and expired together. The figure a day's drain is held
    /// against, for the passes that FINISHED in the day: the run record is written when a pass ends and captures are
    /// stamped during it, so a pass in flight adds up to one claim to the drain with no record yet. The count is
    /// store-wide and includes passes that reached no server, so this is an upper bound; a server drained at or near
    /// it with pending rows waiting was at the cap for those passes, and with no pass finished nothing reads against it.
    /// </summary>
    internal static int ReachableRowsPerServer(int passes) => passes * MaxPlansPerServerPerTick;

    /// <summary>
    /// #8567: the most never-tried pending rows one server keeps: what <see cref="RowsPerServerPerDayCeiling"/> drains
    /// in one retention period (<see cref="DarlingRetention.OversizedPlanBacklogRetentionDays"/>), 960 a day for 30
    /// days, 28,800. Each pass drops the least recently sighted rows past it unfetched
    /// (<c>OversizedPlanBacklog.DropOverCapSql</c>). Derived from the two figures, so it moves with either.
    ///
    /// <para>It does not slow or widen the drain: <see cref="MaxPlansPerServerPerTick"/> is still what one pass
    /// fetches. It bounds what waits, so a server whose over-cap plans arrive faster than that ceiling stops
    /// accumulating rows the claim's largest-first order would never reach.</para>
    /// </summary>
    internal static int PendingRowsPerServerCap =>
        RowsPerServerPerDayCeiling * DarlingRetention.OversizedPlanBacklogRetentionDays;

    /// <summary>
    /// #8567: the most rows one trim statement drops for one server in one pass. A server far over what a pass can
    /// usefully keep is brought down over several passes rather than in one statement, so no trim approaches
    /// <c>OversizedPlanBacklog.CommandTimeoutSeconds</c> and none writes more than this many narrow rows at once.
    /// Twenty thousand is about forty times the most one server was measured adding between two passes, so the trim
    /// gains on any arrival seen, and a server holding three hundred thousand stale rows is clear in fifteen passes.
    /// </summary>
    internal const int MaxRowsDroppedPerServerPerTick = 20_000;

    /// <summary>
    /// #8567: the day <c>get_oversized_plan_backlog</c> counts <c>rows_dropped_last_day</c> over. Since #8691 it is how long the
    /// trim keeps its per-hour drop counts (<c>OversizedPlanBacklog.PurgeDropCountsSql</c>), and how long a row an older build
    /// dropped and held stays in the table (<c>OversizedPlanBacklog.PurgeDroppedSql</c>), so every drop of that day is still
    /// there to count and none outlives it.
    /// </summary>
    internal static readonly TimeSpan DroppedRowHold = TimeSpan.FromDays(1);

    /// <summary>
    /// WALL-CLOCK ceiling for one plan's fetch — connect, execute AND drain. It is the binding constraint,
    /// for the reason <c>ICollectorSchemaInfo.PerItemWallClockBudget</c> records: a command timeout bounds the
    /// wait for a network read and SqlClient RESETS it on every read that arrives, so a large result that
    /// trickles never trips it. Fifteen seconds is the top of the issue's range, and a plan that cannot be
    /// read in fifteen seconds on the collector's own same-region path is one this pass should abandon and
    /// re-attempt on a later pass rather than hold a connection for — later rather than next, because the
    /// claim orders the tried rows by attempt age, so a row just tried waits behind the other tried rows, and takes
    /// at most half of a claim's slots so it cannot keep a never-tried row out.
    /// </summary>
    internal static readonly TimeSpan PerPlanBudget = TimeSpan.FromSeconds(15);

    /// <summary>
    /// The provider-level twin of <see cref="PerPlanBudget"/>, set rather than inherited so a stalled EXECUTE
    /// surfaces as a driver error naming the timeout instead of as a cancellation. Equal to the budget on
    /// purpose: it can only ever fire at or before the wall clock, so it never widens the bound.
    /// </summary>
    internal const int FetchCommandTimeoutSeconds = 15;

    /// <summary>
    /// The fetch: ONE row, ONE plan, three scalar parameters.
    ///
    /// <para>The parameters are the values the collector's own plan apply passed — the statement offsets for
    /// <c>query_stats</c>, the module-grain literals for <c>procedure_stats</c> — so this is the same call
    /// that produced the measurement, not a re-derivation of it. A <c>plan_handle</c> with the wrong offsets
    /// is a different statement's plan.</para>
    ///
    /// <para>The handle round-trips through <c>CONVERT(varbinary(64), @plan_handle, 1)</c> from the
    /// <c>varchar(130)</c> hex form the backlog stores, the same conversion <c>procedure_stats</c>' own apply
    /// makes. It binds as <c>NVarChar260</c> and NOT <c>NVarChar128</c>: the hex form is 130 characters, and a
    /// truncated handle converts cleanly and then matches nothing — which this code would read as an evicted
    /// plan and stamp as an expiry, silently, on every row.</para>
    ///
    /// <para><c>query_plan</c> is NULL rather than absent for some plans the DMV can find but not render, so
    /// the predicate collapses both misses into "no rows" and there is one outcome to handle instead of
    /// two.</para>
    ///
    /// <para>No <c>OPTION(RECOMPILE)</c>, unlike the collectors: there is no parameter-sensitive ranking here
    /// to protect, and the cached plan for a three-scalar TVF call is the one this wants reused.</para>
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
    /// What one tick did, accumulated across the fleet pass so the run-record can report it (#3399).
    ///
    /// <para>Mutable and passed down rather than returned up, because the per-server step is failure-isolated:
    /// a server that faults mid-pass has already contributed captures and expiries, and a return value would
    /// discard them on exactly the tick whose counts matter most. Not thread-safe and does not need to be —
    /// the pass is a serial <c>foreach</c> by design, since concurrent plan fetches are the regression the
    /// whole class is shaped to prevent.</para>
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
    /// The status and the human summary for one tick's run-record. SUCCESS when every fetch and every
    /// server's pass completed; WARNING when a fetch failed, a server faulted, or shutdown cut the pass
    /// short — the <see cref="DarlingRetention.BuildRunRecordSummary"/> vocabulary, so the sentinel
    /// population reads with one set of words rather than two.
    ///
    /// <para>The four counts the outcome is made of are emitted UNCONDITIONALLY, empty tick included, so
    /// every row of this collector says the same things in the same order and a zero is a measurement rather
    /// than an omission. The fault and interrupt clauses are appended only when they happened, which is where
    /// this follows the retention summary rather than leading with noise.</para>
    ///
    /// <para>Pure, so the branch and the text are pinnable without a store or a fleet.</para>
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
    /// Whether one monitored-server registration could EVER carry a runtime this sweep would visit — the
    /// pre-connect half of the per-server skip inside <see cref="RunAsync"/>, which asks the same question
    /// of a runtime that already exists.
    ///
    /// <para><b>It reads the registration, not the runtime, and that is the whole point.</b> The gate has to
    /// separate "no target has connected yet" from "this host has no sweepable target at all", and a runtime
    /// answers neither — <c>ServerLoopState.Runtime</c> is null in both cases. <c>MonitoredServer.IsPostgres</c>
    /// is the only fact available before a connect that settles it, and it settles it exactly:
    /// <c>DarlingServerConnector.ConnectAsync</c> branches on that same property and only its PostgreSQL arm
    /// stamps <c>CollectorTargetInfo.Engine</c>, so a registration this admits produces a runtime whose
    /// engine is SQL Server, and one it rejects produces a runtime <see cref="RunAsync"/> skips.</para>
    ///
    /// <para>Total, with no third state: <c>MonitoredServer.TargetEngine</c> folds an absent or misspelled
    /// engine token to SQL Server rather than throwing, so a typo counts as sweepable here — the direction
    /// that matches what the connector will then actually do with it.</para>
    /// </summary>
    internal static bool IsSweepableTarget(MonitoredServer config)
    {
        ArgumentNullException.ThrowIfNull(config);

        return !config.IsPostgres;
    }

    /// <summary>
    /// When the next tick is due and what is left of the connect-wait budget — the whole schedule decision,
    /// pure, so the branch is pinnable without a worker, a store or a fleet.
    ///
    /// <para><b>Two causes of an empty target list, meaning opposite things.</b> A tick with sweepable
    /// targets and no connected runtime among them is TRANSIENT: those registrations are mid-connect and
    /// will carry a runtime within a minute, so a full <see cref="SweepInterval"/> spends a whole slot of
    /// draining on a pass that reached nothing. A tick with NO sweepable target is PERMANENT — a
    /// PostgreSQL-only monitoring host, where the cap, the backlog and this sweep all live in the SQL Server
    /// plan-XML collectors, so there is nothing to sweep and never will be. That host takes the full
    /// interval and writes exactly one run-record per interval, because a re-attempt there is a retry loop
    /// with no terminating condition.</para>
    ///
    /// <para>Any connected target at all ends the wait and clears the budget, so what a restart costs is
    /// bounded by how fast the FIRST server connects rather than by the whole fleet: on the measured fleet
    /// that is one extra run-record, not <see cref="MaxConnectWaitAttempts"/> of them.</para>
    /// </summary>
    /// <param name="sweepableTargets">Registrations <see cref="IsSweepableTarget"/> admits, connected or not.</param>
    /// <param name="connectedTargets">Those of them carrying a runtime now — what this pass will visit.</param>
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
    /// The connected runtimes from the tick's stable server snapshot. A registration with no live runtime
    /// has no connection to borrow, so the gate leaves it out; whether it is worth waiting a minute for one
    /// is <see cref="NextSweepDelay"/>'s question, not this pass's.
    /// </param>
    internal static async Task RunAsync(
        NpgsqlDataSource postgres,
        IReadOnlyList<ServerRuntime> servers,
        ILogger? logger,
        CancellationToken cancellationToken)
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
                    await SweepServerAsync(postgres, server, tally, logger, cancellationToken).ConfigureAwait(false);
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
            var (verdict, planXml, error) = await FetchOnePlanAsync(server, plan, session, logger, cancellationToken)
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
    /// One server's step before any fetch: the trim (<see cref="TrimAsync"/>), then this server's next few
    /// un-captured rows, oldest ATTEMPT first, on one store connection. The trim's statements each commit on
    /// their own before the claim reads, and the claim itself reads only: it takes no lock and marks nothing,
    /// because the sweep is the single writer on this path and a lock held across a target fetch is the one
    /// shape a bound must never take.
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
    /// #8567: holds one server's waiting rows to what the claim can serve, before the claim reads them. Four
    /// statements, each its own transaction: remove the rows an older build dropped and held more than <see cref="DroppedRowHold"/>
    /// ago, remove the drop counts older than that (#8691), drop every never-tried row last sighted more than
    /// <see cref="OversizedPlanBacklog.SightingRefreshWidthMinutes"/> before the newest sighting of its query (a stored
    /// <c>last_seen_at</c> trails a plan's latest sighting by up to that width, so a smaller gap is not a supersede), then drop the
    /// least recently sighted never-tried rows past <see cref="PendingRowsPerServerCap"/>. A drop deletes
    /// the row and adds it to the hour's count in the same statement (#8691), so the read counts the day's drops without the
    /// rows, and a later sighting of the plan inserts it again.
    ///
    /// <para>Never throws, short of a shutdown: a trim that fails is counted on the tally, which makes the pass's
    /// run record a WARNING that says so, and the claim then runs on the backlog as it stands. Reaches no
    /// monitored server.</para>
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
    /// ONE plan, on a connection of its own, under its own budget. This is the only method here that reaches a
    /// monitored server, and the connection is opened and disposed inside it — so the per-fetch isolation the
    /// class doc rests on is a property of this signature, not of how carefully a caller loops.
    /// </summary>
    private static async Task<(PlanFetchVerdict Verdict, string? PlanXml, string? Error)> FetchOnePlanAsync(
        ServerRuntime server,
        OversizedPlanBacklog.PendingPlan plan,
        SensitiveStatements.Session scrub,
        ILogger? logger,
        CancellationToken cancellationToken)
    {
        using var budget = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        budget.CancelAfter(PerPlanBudget);

        try
        {
            var provider = TargetProviders.For(server.Target);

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
    /// How many judge timeouts a row gets before a plan the judging budget keeps failing to cover is retired as the
    /// whole-plan marker (#5320). The backlog table had no cap on attempts (the claim orders by the last attempt
    /// and nothing else), so without this a plan that always needs more than the session budget would be fetched
    /// and judged again on every pass with no end. Two: the first timeout leaves the row claimable, in case the
    /// budget was only short that once; the second is the plan, not the pass. Only a timeout on a plan that had the
    /// WHOLE budget to itself counts (<see cref="PlanFetchVerdict.JudgeTimedOut"/> is the one verdict that adds to
    /// <c>attempt_count</c>); a connect failure, an expiry, or a plan that met a budget an earlier plan had partly
    /// used says nothing about the plan (#5367 review, A-M1).
    /// </summary>
    internal const int MaxJudgeAttempts = 2;

    /// <summary>
    /// #4348: the statement filter on a fetched plan, where the value first lands and before it is stored.
    /// <paramref name="scrub"/> is the batch's session, passed in; the sweep never makes one of its own here.
    ///
    /// <para>A plan the judging budget could not cover is normally NOT stored as the marker: the verdict is
    /// <see cref="PlanFetchVerdict.Failed"/> or <see cref="PlanFetchVerdict.JudgeTimedOut"/>, so the backlog row
    /// stays claimable and the next pass, with a fresh budget, fetches it again. Only a plan that had the WHOLE
    /// budget to itself (nothing judged on the session before it) can say anything about itself. If it overruns,
    /// it is <see cref="PlanFetchVerdict.JudgeTimedOut"/>, which counts one attempt; on a row already timed out
    /// <see cref="MaxJudgeAttempts"/> minus one times that is terminal: the whole-plan marker is stored as the
    /// capture, which sets <c>captured_at</c>, so the claim never returns the row again. A plan that met a budget
    /// an earlier plan in the batch had partly or wholly used stays Failed, which is not counted, however many
    /// attempts the row has.</para>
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
    /// The judging session for one claimed plan (#5367): the batch's shared session for a row never tried, a session of
    /// its own for a row that was tried before.
    ///
    /// <para><b>Why a session of its own, not a claim order alone.</b> <see cref="JudgeFetchedPlan"/> retires a plan
    /// only when it was judged on a whole budget, which on the shared session means first in its batch. A row that
    /// was tried once (a connect failure, or a budget an earlier plan had used) is claimed behind the rows never tried
    /// and, even claimed first among the tried rows, is first in the batch only when nothing is ahead of it. That
    /// order can repeat for ever, and the row is then fetched and judged again on every pass, the forever-retry the
    /// retirement limit removed. A session of its own gives every tried row a whole budget whatever its place in the
    /// batch, so each claim of it ends in a judged plan, a counted timeout, or (on the second timeout) the marker.
    /// The cost is the time bound: see <see cref="MaxPlansPerServerPerTick"/>.</para>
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
    /// Stamps one row's outcome. Runs on <see cref="CancellationToken.None"/> for the reason the stall probe's
    /// store write does: the target query is already paid for, so a shutdown arriving between the fetch and
    /// the write would discard content that cost a real DMV read. Never throws.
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
