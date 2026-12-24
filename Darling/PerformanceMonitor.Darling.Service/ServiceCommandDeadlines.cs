/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// Explicit command deadlines for this project's store access (#2874), one constant per BUDGET REGIME. Do not reuse a constant
/// across regimes: each came from a different enclosing constraint and none transferred.
/// </summary>
public static class ServiceCommandDeadlines
{
    /// <summary>
    /// The per-server collection body's store reads and writes, including the binary COPY. Nothing encloses them
    /// (<c>DarlingWorker.SweepWatchdogSeconds</c> only logs), so this is the only bound.
    /// <para>Above the slowest store write. Below what would trip the watchdog on a sequential body that is merely slow
    /// (#1581, #2170). <c>CommandTimeout</c> does not cover connect (#2819).</para>
    /// </summary>
    public const int CollectionSweepSeconds = 10;

    /// <summary>
    /// <c>PgPlanForceActionStore</c>'s commands. Nothing encloses them: the pass budget's token reaches only
    /// <c>AnalyzeAsync</c> (#2882).
    /// <para>Ceiling: the bot's reads and writes for <c>PlanForceBot.MaxTargetsPerPass</c> targets run sequentially and
    /// must fit the pass budget. Floor: room for a cold store read (#2882, #2940).</para>
    /// </summary>
    public const int PostAnalysisForcePlanSeconds = 5;

    /// <summary>
    /// The force-plan state read for a notification (#8542). Awaited inside the pass, so it takes the bot's bound. On
    /// expiry the page still goes out and says the store was not checked.
    /// </summary>
    public const int NotificationForcePlanStateSeconds = PostAnalysisForcePlanSeconds;

    /// <summary>
    /// The CLI verbs' store reads and writes. A person or installer waits on a console, and
    /// <c>TryReadEndpointTogglesAsync</c> tells them ten seconds, so nothing here may exceed that.
    /// <para>Connect follows Npgsql's <c>Timeout</c> (#2940), so only that method's token covers <c>OpenAsync</c>.</para>
    /// </summary>
    public const int CliStoreReadSeconds = 10;

    /// <summary>
    /// The command deadline inside <c>TryReadEndpointTogglesAsync</c>, strictly above its token's
    /// <see cref="CliStoreReadSeconds"/> budget: a <c>CommandTimeout</c> expiry renders as "Exception while reading from
    /// stream", the network-fault wording #2826 exists to stop.
    /// </summary>
    public const int CliBudgetBackstopSeconds = CliStoreReadSeconds + 5;

    /// <summary>
    /// Once-per-start bootstrap store commands. Nothing encloses them, not even a host startup timeout.
    /// <para>Long on purpose (#2874): a failure on this path exits the service or ends collection, and the store may be
    /// cold or recovering. Below <c>PgMigrations.MigrationCommandTimeoutSeconds</c>, which bounds data-moving DDL.</para>
    /// </summary>
    public const int BootstrapSeconds = 60;

    /// <summary>
    /// The bootstrap's <c>pg_database</c> probe, which has a retry above it. Short on purpose: a Windows backend that loses
    /// the shared-memory reservation race dies on its first query, and six attempts at <see cref="BootstrapSeconds"/> would
    /// outlast the installers' <c>WaitForStatus('Running')</c>.
    /// <para><c>CREATE DATABASE</c> takes <see cref="BootstrapSeconds"/>, since a retry restarts the copy (#4352).</para>
    /// </summary>
    public const int BootstrapConnectProbeSeconds = 10;

    /// <summary>
    /// Store commands awaited inline on the serial collection-loop thread, so a stall delays the whole fleet's cycle.
    /// A command also run at bootstrap takes this tighter bound.
    /// <para>None may scale with store size (#3199, <c>SerialLoopStoreSizeSourceTests</c>).</para>
    /// <para>Well below the tick interval, since the delay is finish-to-start. Too short is worse than too long: a config
    /// read that dies after the watermark advances drops the operator's change (#3204, #2819, #2940).</para>
    /// </summary>
    public const int SerialLoopSeconds = 5;

    /// <summary>
    /// The once-per-start host/settings profile log (#4214, #9418), one token around the whole gather. Short because it
    /// must never delay startup. It skips store facts that scale with the store (#3199).
    /// <para>Above one statement's <see cref="CliStoreReadSeconds"/>, as <see cref="CliBudgetBackstopSeconds"/> is.</para>
    /// </summary>
    public const int StartupHostProfileSeconds = CliStoreReadSeconds + 5;

    /// <summary>
    /// The outer bound of the <c>get_store_host</c> MCP read (#4214), which takes no <c>CancellationToken</c> and includes
    /// store facts that scale with the store (#3199).
    /// <para>Clears two statements at <see cref="CliStoreReadSeconds"/> plus margin, so a slow uncompressed-chunk read
    /// leaves budget for the settings read (#5718, #9418).</para>
    /// </summary>
    public const int McpStoreHostProfileSeconds = (CliStoreReadSeconds * 2) + 5;

    /// <summary>
    /// The command plane's own bookkeeping. Nothing encloses it, the loop is serial and nothing re-runs a command.
    /// <para>Above the single-row statements with room for the result report, whose failure leaves a successful command
    /// reaped as failed. Below the poll interval and the viewer's <c>ViewerDataService.DefaultCommandTimeout</c>.</para>
    /// <para>It narrows the lease overrun without closing it (#2888, #2901). <c>CommandTimeout</c> does not cover connect
    /// (#2819).</para>
    /// </summary>
    public const int CommandPlaneSeconds = 5;

    /// <summary>
    /// The <c>execute_actual_plan</c> store resolve. The resolvers have no <c>collection_time</c> predicate, so each reads
    /// every retained chunk and needs more than <see cref="CommandPlaneSeconds"/> (#2795, #2874).
    /// <para>The ceiling is what is left of the viewer's <c>ViewerDataService.ImperativeCommandTimeout</c> after the capture
    /// timeout, one claim poll and the report, so a timeout shows as a store error rather than a viewer poll miss.</para>
    /// </summary>
    public const int ActualPlanResolveSeconds = 45;

    /// <summary>
    /// The Query Store backfill worker's store reads (#2795, #2796, #4197).
    /// <para><c>AbandonableStep</c> only abandons, so this deadline is the only thing that kills the statement. It stays
    /// under <c>DarlingWorker.BackfillSliceDeadline</c> and well above a cold read, because a failure is swallowed at debug
    /// level and reads as no work.</para>
    /// <para>The <c>MIN</c> seeks the oldest row, so a plain <c>collection_time</c> floor would hide it (#2344).</para>
    /// </summary>
    public const int QueryStoreBackfillReadSeconds = 120;

    /// <summary>
    /// The config reload beacon, <c>StoreConfigProvider.ReadConfigVersionAsync</c>, run every sweep tick at the top of the
    /// serial loop, so a stall delays the whole fleet (#2901, #2928). It fails open and keeps the live config, so an
    /// overrun only delays a change by a tick.
    /// </summary>
    public const int ConfigReloadBeaconSeconds = 3;
}
