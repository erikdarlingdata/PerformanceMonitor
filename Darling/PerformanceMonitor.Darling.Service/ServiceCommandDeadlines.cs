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
    /// The per-server collection body's store reads and writes: every collector's state read, its watermark read, its
    /// <c>collection_log</c> row, and the binary COPY that is the store write on all four transports.
    ///
    /// <para>Nothing encloses these: <c>ProcessServerSweepAsync</c> runs on the plain stopping token, and the 60 s
    /// <c>DarlingWorker.SweepWatchdogSeconds</c> only LOGS. The body holds a scarce sweep permit and one store connection for its
    /// whole duration, so the per-command deadline is the only bound.</para>
    ///
    /// <para><b>Above</b> the worst measured store write of a collector run (1.53 s on the busiest server of a 43-server fleet),
    /// with about 6.5x headroom. Connection acquisition is not in this floor, because <c>CommandTimeout</c> starts when the
    /// command executes on an open connection and the connect phase follows the connection string's <c>Timeout</c> (#2819).</para>
    ///
    /// <para><b>Below</b> the point where the deadline costs more than it saves. The body runs its collectors SEQUENTIALLY, with
    /// cycles up to 48 s. One blown 10 s deadline lands under the 60 s watchdog, and a 30 s default would land at 78 s and
    /// raise the "collection body has not completed" warning on a body that is merely slow (#1581, #2170).</para>
    ///
    /// <para>It is derived at <c>max_concurrent_sweeps</c> = 8 and holds at 16, so raising the knob does not invalidate it.
    /// It is not derived from the 120 s <c>PerItemWallClockBudget</c> abandonment tail, which is external contention on the
    /// monitored target, nor from <c>collector_cost.max_sql_ms</c>, which that budget censors.</para>
    /// </summary>
    public const int CollectionSweepSeconds = 10;

    /// <summary>
    /// <c>PgPlanForceActionStore</c>'s four commands: the force-plan bot's journal write and windowed history read, plus the two
    /// reads #2731's write path will consume.
    ///
    /// <para>Nothing encloses these. <c>PlanForceBot.RunAfterAnalysisAsync</c> runs on the plain <c>stoppingToken</c>, outside
    /// <c>passCts.CancelAfter(s_analysisTimeout)</c>, whose token reaches only <c>analysisService.AnalyzeAsync</c> (#2882).</para>
    ///
    /// <para><b>The ceiling is the analysis pass's own 120 s budget</b>, which is the product's statement of how long a server's
    /// collection may be suspended for analysis. The bot makes at most <c>PlanForceBot.MaxTargetsPerPass</c> (10) history reads
    /// plus one journal write each, sequentially: 20 commands. 20 x 5 s = 100 s fits, and Npgsql's inherited 30 s would be 600 s.</para>
    ///
    /// <para><b>The floor</b> is not connection acquisition (the connect phase follows the connection string's <c>Timeout</c>,
    /// #2940). Both statements run in a few milliseconds on a 5.0 M row table, so the floor is anchored on the one cold
    /// production store read measured, #2882's forced-plan read at 1,744.9 ms. Under about 2 s could fire on a cold read, and 5 s
    /// carries about 2.9x. The ceiling fixes the number, not the floor.</para>
    ///
    /// <para><c>GetPendingReviewsAsync</c> and <c>GetRecentActionsAsync</c> have no production caller yet and take this constant
    /// because their class is the bot's. When <c>GetRecentActionsAsync</c> becomes an MCP read it belongs on
    /// <c>Mcp.McpCommandDeadlines.ReadSeconds</c>.</para>
    /// </summary>
    public const int PostAnalysisForcePlanSeconds = 5;

    /// <summary>
    /// The forcing and automatic-plan-correction state read a notification makes for its lead finding's force-plan targets
    /// (#8542). The worker awaits it inside the analysis pass and the pileup pass while the message is built, so it takes the
    /// bot's bound, <see cref="PostAnalysisForcePlanSeconds"/>, not an interactive read's. A read that runs out of it does not
    /// hold the page: the reason comes back and the advice T-SQL opens by saying the store was not checked.
    /// </summary>
    public const int NotificationForcePlanStateSeconds = PostAnalysisForcePlanSeconds;

    /// <summary>
    /// The store reads and writes the CLI verbs perform: the <c>config_service</c> update of <c>--enable-mcp</c>,
    /// <c>--disable-mcp</c>, <c>--enable-web</c> and <c>--disable-web</c>, <c>--configure-firewall</c>'s endpoint-toggle read,
    /// <c>--recompress-plan-dim</c>'s plan-codec preflight, and the two reads <c>--drop-xe-sessions</c> makes before it connects
    /// to a server (#4961): the long-query schedule rows and each registration's last-known instance name.
    ///
    /// <para>Every one runs with a person or an installer script waiting on a console, with no enclosing budget, retry or next
    /// tick. <c>DarlingCliCommands.TryReadEndpointTogglesAsync</c> already wraps its read in a linked
    /// <c>CancellationTokenSource</c> at ten seconds and prints "the store did not answer within 10 seconds", so a
    /// <c>CommandTimeout</c> above ten seconds would outlive the budget the operator is told about (Npgsql's inherited 30 s
    /// does). The statements are sub-millisecond single-row reads and updates, against #2882's 1,744.9 ms cold-read anchor.</para>
    ///
    /// <para>The CTS and the <c>CommandTimeout</c> bound different spans. The connect phase follows <c>Timeout</c> (#2940), so
    /// the CTS is the only one that covers <c>OpenAsync</c>, which is where an installer hangs, and this constant bounds the
    /// statement.</para>
    /// </summary>
    public const int CliStoreReadSeconds = 10;

    /// <summary>
    /// The command deadline at the ONE CLI site that already has a budget of its own, <c>TryReadEndpointTogglesAsync</c>'s
    /// linked <c>CancellationTokenSource</c>, set ABOVE <see cref="CliStoreReadSeconds"/> so the budget wins the race.
    ///
    /// <para>The two arms report differently. The CTS surfaces as <c>OperationCanceledException</c>, which the arm that says
    /// "the store did not answer within N seconds" catches. An Npgsql <c>CommandTimeout</c> expiry is an <c>NpgsqlException</c>
    /// wrapping a <c>TimeoutException</c>, falls to the general arm and renders "Exception while reading from stream", the
    /// network-fault wording #2826 exists to stop. A tie would hand an installer that misdiagnosis half the time.</para>
    ///
    /// <para>The same ordering rule as <c>HypotheticalIndexExperiment.ForwardCommandTimeoutSeconds</c> above the server-side
    /// <c>SET LOCAL statement_timeout</c>: the bound that produces the better message must fire first, and the other is a
    /// backstop strictly above it. The backstop still bounds the statement if the token is never observed. The other two CLI
    /// sites have no budget around them, so <see cref="CliStoreReadSeconds"/> is their bound.</para>
    /// </summary>
    public const int CliBudgetBackstopSeconds = CliStoreReadSeconds + 5;

    /// <summary>
    /// The once-per-process STARTUP / BOOTSTRAP path's store commands: the managed-Postgres network reconcile's catalog checks,
    /// the in-place major-upgrade path's identity, extension and sentinel reads, least-privilege role provisioning, the
    /// delta-baseline re-seed, and the config store's first-run seed.
    ///
    /// <para>Every one runs once per process start on the plain stopping token, before the collection loop exists. Nothing
    /// encloses them: no <c>CancelAfter</c>, no <c>HostOptions.StartupTimeout</c> (the framework default is infinite), no health
    /// check, no container <c>HEALTHCHECK</c>. The installers' <c>WaitForStatus('Running')</c> does not bound it either, because
    /// <c>DarlingWorker</c> reports Running before the first statement runs.</para>
    ///
    /// <para><b>This is the one regime in #2874 whose value goes UP.</b> Two of the failure handlers on this path are
    /// <c>LogCritical</c> then <c>return</c>: a managed bootstrap throw exits the service, and a migrate-path throw ends
    /// collection with no retry. A deadline that fires during a slow-but-HEALTHY start turns a recoverable delay into a dead
    /// service, while a late one only delays this instance's first collection cycle. The defect #2874 exists for is that 30 s is
    /// a number nobody chose and renders as "Exception while reading from stream", which here misreads a slow store as an
    /// unreachable one.</para>
    ///
    /// <para><b>Above</b> the measured cold worst case: <c>VerifySentinelReadAsync</c>'s <c>count(*)</c> over
    /// <c>collect.collection_log</c> at 151.6 ms, the delta seeds at 117 ms, the provisioning DDL batch at 79 ms, everything else
    /// at or below a few ms. 60 s is about 400x on purpose, because those figures are local NVMe on Linux while this path runs
    /// on Windows storage against a cold store, possibly recovering from an unclean shutdown or a <c>pg_upgrade</c> statistics
    /// pass.</para>
    ///
    /// <para><b>Below</b> <c>PgMigrations.MigrationCommandTimeoutSeconds</c> (300 s per rung), which bounds data-MOVING DDL. The
    /// sites here are catalog reads, single-row seeds, one <c>count(*)</c>, one idempotent grant batch and the first start's
    /// <c>CREATE DATABASE</c> from the small <c>template1</c> (19-68 ms).</para>
    ///
    /// <para>It is not derived from #1772. That failure (a 276 GB store where the delta seed could not finish inside 30 s) was
    /// fixed by binding <c>$1</c> on both halves of the seed query, as <c>DarlingDeltaCalculator</c> records: bounded 117 ms
    /// against 566 ms for the unbounded inner <c>MAX()</c>. It shows the inherited default does fire on this path and fails
    /// silently, which argues for a generous deadline. Nor is it the pool: these sites run on non-pooled connections or one
    /// borrowed connection while nothing else collects.</para>
    /// </summary>
    public const int BootstrapSeconds = 60;

    /// <summary>
    /// The <c>pg_database</c> probe in <c>DarlingManagedPostgres.OpenProbedMaintenanceConnectionAsync</c>, the bootstrap's first
    /// real interaction with the freshly started server, and the ONLY site in this group with a retry above it.
    ///
    /// <para><b>It cannot take <see cref="BootstrapSeconds"/>.</b> The connect and this probe retry as one unit, six attempts
    /// separated by 2 s. Npgsql 10.0.3 throws <c>NpgsqlException("Exception while reading from stream")</c> wrapping a
    /// <c>TimeoutException</c> for a command past its <c>CommandTimeout</c>, and <c>IsTransientConnectionFault</c> walks the
    /// inner chain and retries exactly that. A SERVER-side <c>statement_timeout</c> arrives as <c>PostgresException 57014</c>,
    /// which that test rejects as "the server replied". So the worst-case delay is <c>6 x deadline + 10 s</c>: 190 s at the
    /// inherited 30 s, 370 s at <see cref="BootstrapSeconds"/>, 70 s at 10 s, which is inside the installers' 2-minute
    /// <c>WaitForStatus('Running')</c>.</para>
    ///
    /// <para><b>Above</b> the measured 12-14 ms by about 700x. The retry exists for a Windows backend that loses the
    /// shared-memory reservation race and DIES on its first query, which arrives as a reset in milliseconds, so waiting
    /// <see cref="BootstrapSeconds"/> on a dead backend defeats the retry.</para>
    ///
    /// <para><c>CREATE DATABASE</c> is not under it. It runs once after the probe on the probe's own connection and takes
    /// <see cref="BootstrapSeconds"/>, and a retry cannot help a slow template copy: the timeout cancels the statement, the
    /// server rolls the partial copy back, and the next attempt starts over under the same deadline (#4352).</para>
    ///
    /// <para>The probe runs against the MAINTENANCE database (<c>postgres</c>), so its floor is a connection probe's.</para>
    /// </summary>
    public const int BootstrapConnectProbeSeconds = 10;

    /// <summary>
    /// The store commands awaited INLINE on the serial collection-loop thread: the control-plane reload body
    /// (<c>StoreConfigProvider.LoadViewAsync</c>'s config commands, <c>DarlingObservability.SyncServerEnabledStatesAsync</c>'s two
    /// registry statements and the managed-role <c>statement_timeout</c> re-assert), the store-size lookup behind the
    /// disk-pressure check, and the daily retention sweep's run record. The first ten run ahead of the per-server launches and
    /// the last two after them, in the same tick.
    ///
    /// <para>Every one is awaited directly inside <c>DarlingWorker</c>'s <c>while (!stoppingToken.IsCancellationRequested)</c>
    /// body on the plain stopping token, on the same thread as the launches. A stall here delays the whole fleet's cycle and
    /// repeats for as long as the service runs, which makes it a regime of its own.</para>
    ///
    /// <para>Nine of the twelve ALSO run once on the bootstrap path, so they take this constant and not
    /// <see cref="BootstrapSeconds"/>: a dual-caller site takes the TIGHTER of its two bounds.</para>
    ///
    /// <para><b>Above</b> the measured cold worst case: <c>LoadViewAsync</c>'s commands together took 16.1 ms cold on a 4.05 GB
    /// store and the two registry statements 3.8 ms, so the worst single command is single-digit milliseconds. The
    /// <c>ALTER ROLE</c> re-assert is one statement of a 63-statement batch that took 79 ms.</para>
    ///
    /// <para><b>Every one must be independent of store size (#3199).</b> The disk-pressure store-size lookup used
    /// <c>pg_database_size</c>, which stats every file in the database directory. It took 6.2 ms on a 4.05 GB fixture but
    /// 2,090-3,745 ms on a 225 GiB store, and the cancelled statements that exposed it were the 2% tail. It is now a newest-row
    /// read over <c>collect.store_metrics</c>' <c>(metric_time)</c> index (<c>StoreSelfMetrics.LatestStoreSizeSql</c>, 0.101 ms
    /// cold on that store). No command on this thread may run a read whose cost scales with the store, which
    /// <c>SerialLoopStoreSizeSourceTests</c> asserts as a scan. A member that needs one belongs on a cadence with its own
    /// budget and connection, like the hourly self-metrics sweep (<c>StoreSelfMetrics.SweepTimeoutSeconds</c>).</para>
    ///
    /// <para><b>Below</b> the loop's tick interval. There is no chain bound (#3204): <c>DarlingWorker.SweepWatchdogSeconds</c> is
    /// fed per-server body launch times, picks a log level and cancels nothing, and the same thread also awaits commands under
    /// <see cref="CollectionSweepSeconds"/>, <c>DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds</c>,
    /// <c>DarlingRetention</c>'s own 300 s and <c>StoreSelfMetrics.SweepTimeoutSeconds</c>. What holds is per-command: the tick
    /// delay is the LAST statement in the body, so the period is finish-to-start and every second spent here pushes the next
    /// tick's launches out one for one. A deadline at or above the 15 s interval would let one stalled command more than double
    /// the delivered period, and 5 s is a third of it. Raising it to 6 would also clear the tick, Npgsql's default and the
    /// bootstrap's number, and costs delivered cadence in proportion.</para>
    ///
    /// <para><b>Looser than the reload beacon's own bound, and it must stay so.</b> <c>ReadConfigVersionAsync</c> runs on EVERY
    /// 15 s tick and is a single-row lookup, so it is bounded separately. The twelve here run only after the beacon sees a
    /// version change or on the 5-minute disk-check cadence, and each is heavier.</para>
    ///
    /// <para><b>The failure asymmetry is the binding one.</b> A view read that dies is retried, because
    /// <c>DarlingWorker.ConfigVersionWatermark</c> stays behind. Every read after the config swap isolates its own failure and
    /// the watermark still advances, so a read that dies there leaves that part of the operator's change unapplied until
    /// something bumps the version again. An over-eager deadline
    /// swallows a setting change silently, while a late one delays one tick of a rare event. The disk-check read's failure is
    /// milder (null store size at Debug, retried in five minutes), so it rides the reload body's number.</para>
    ///
    /// <para>Connection acquisition is not in these floors: the connect phase tracks Npgsql's <c>Timeout</c> and not
    /// <c>CommandTimeout</c> (#2819, #2940).</para>
    /// </summary>
    public const int SerialLoopSeconds = 5;

    /// <summary>
    /// The once-per-start store host/settings profile log (#4214 ruling 9). After the store migrates, <c>DarlingWorker</c> wraps
    /// <c>DarlingStoreHostProfile.GatherStartupProfileAsync</c> in one linked CTS at this bound: the host facts, the
    /// <c>pg_settings</c> read and the managed conf-file attribution for the sizing settings. It excludes the STORE facts that
    /// scale with the store (size, uncompressed-chunk totals), which stay in <c>--check-settings</c> and the later MCP read
    /// under <see cref="CliStoreReadSeconds"/> or a budget of their own (#3199, <c>SerialLoopStoreSizeSourceTests</c>).
    ///
    /// <para>It is not <see cref="BootstrapSeconds"/>, because bootstrap failures are terminal and so err long. This step must
    /// "never fail or delay startup", so a slow store degrades to one missing log line and the deadline stays short.</para>
    ///
    /// <para><b>Above</b> the slowest query it wraps. <c>GatherSettingProfilesAsync</c> reads <c>pg_settings</c>, then (#9418)
    /// three catalog reads for where each setting's value comes from. Each statement carries <see cref="CliStoreReadSeconds"/>
    /// as its own <c>CommandTimeout</c> through the helper <c>--check-settings</c> shares. The four run in sequence on one
    /// connection with one token, so this deadline cuts the gather off at the running statement and is a backstop. It also
    /// backstops <c>OpenAsync</c> and the conf-file reads. It is <see cref="CliStoreReadSeconds"/> + 5 for the same reason as
    /// <see cref="CliBudgetBackstopSeconds"/>.</para>
    /// </summary>
    public const int StartupHostProfileSeconds = CliStoreReadSeconds + 5;

    /// <summary>
    /// The <c>get_store_host</c> MCP read's own regime (#4214 part 2): a linked CTS around
    /// <c>DarlingStoreHostProfile.GatherAsync</c>, the same orchestration <c>--check-settings</c> calls, store facts included
    /// (unlike <see cref="StartupHostProfileSeconds"/>'s startup profile).
    ///
    /// <para>The MCP surface needs its own outer bound. None of the <c>[McpServerTool]</c> methods take a
    /// <c>CancellationToken</c> (see <c>McpCommandDeadlines</c>), so a caller that gives up leaves the read running. It cannot take
    /// <c>McpCommandDeadlines.ReadSeconds</c> (20 s), because this read's component queries scale with the STORE (#3199).</para>
    ///
    /// <para><b>Above</b> the sum of what it wraps. <c>GatherAsync</c> runs the version, buffer, stored-size and
    /// uncompressed-chunk reads (<c>GatherStoreFactsAsync</c>) and then <c>GatherSettingProfilesAsync</c> with its three
    /// provenance reads (#9418), each bounded at <see cref="CliStoreReadSeconds"/>, plus the conf-file reads. This surface asks
    /// for the hourly sweep's STORED size (#5718), so the live <c>StoreSizeSql</c> walk is not on this path and the one
    /// statement that scales with the store is <c>UncompressedChunkSizeSql</c> (<c>SerialLoopStoreSizeSourceTests</c>' regex).
    /// The bound clears two statements at their own ceiling plus the 5 s margin <see cref="StartupHostProfileSeconds"/> carries,
    /// so a slow uncompressed-chunk read, which fails alone, cannot also eat the budget the settings read needs.</para>
    /// </summary>
    public const int McpStoreHostProfileSeconds = (CliStoreReadSeconds * 2) + 5;

    /// <summary>
    /// The store&lt;-&gt;service COMMAND plane's own bookkeeping: the stale-command reaper, the atomic claim, the desired-state
    /// store write a claimed command dispatches, the terminal result report, and the <c>pg_statement_text</c> lookup
    /// <c>test_hypothetical_index</c> resolves its statement from.
    ///
    /// <para>Nothing encloses these: <c>RunCommandLoopAsync</c> runs on the plain stopping token, and nothing re-runs a command
    /// (the reaper marks an abandoned row terminal <c>failed</c> and never re-queues it). The loop holds its own SERIAL thread, and
    /// <c>DarlingCommandExecutor.ReclaimStaleCommandsSql</c> runs FIRST on every tick, so a stalled reaper is added tick period
    /// for the whole plane.</para>
    ///
    /// <para><b>Above</b> the measured worst case by three orders of magnitude. Every statement is a single row on a keyed,
    /// non-hypertable relation, and #2901 measured the viewer end of the same plane at 3.9 ms cold. The headroom is for the report
    /// write, which ENDS the claim lease: a report that gives up leaves the row <c>in_progress</c>, and the reaper then reports a
    /// command that SUCCEEDED as reclaimed-failed five minutes later. Connection acquisition (#2819) is not in this floor,
    /// because <c>CommandTimeout</c> does not bound <c>OpenConnectionAsync</c>.</para>
    ///
    /// <para><b>Below</b> the cadence the plane guarantees. <c>DarlingWorker.s_commandPollInterval</c> is 5 s ("picked up within
    /// ~5s") and the loop is single-threaded, so a stalled statement adds a tick: the worst tick is 10 s at 5 s and 35 s at
    /// Npgsql's inherited 30 s. The executor's four statements chain inside the 45 s the viewer states
    /// (<c>ViewerDataService.DefaultCommandTimeout</c>), which 4 x 5 = 20 s fits and 4 x 30 = 120 s does not.</para>
    ///
    /// <para>It NARROWS the lease overrun and does not close it (#2888, #2901). <c>DarlingCommandExecutor.StaleCommandTimeout</c> is
    /// five minutes with no heartbeat, and a command's time is dominated by work this deadline does not bound (a full collector
    /// sweep for <c>snapshot_now</c>, 120 s of re-execution for <c>execute_actual_plan</c>). The lease misreports when the report
    /// write fails, and failing fast is better than failing slow.</para>
    /// </summary>
    public const int CommandPlaneSeconds = 5;

    /// <summary>
    /// The <c>execute_actual_plan</c> store resolve, <c>DarlingWorker.RunExecuteActualPlanAsync</c>'s one read, which turns the
    /// command's identifier-only payload into the query text, estimated plan and isolation level it re-executes.
    ///
    /// <para>Its own regime, because its FLOOR is larger than <see cref="CommandPlaneSeconds"/>. None of the three resolvers has a
    /// predicate on <c>collection_time</c>, the partitioning column, so each is a <c>LIMIT 1</c> over every chunk in retention, and
    /// the <c>query_store_stats</c> resolver sorts rows carrying <c>query_plan_text</c> first. That table was 62.5 GB across 19
    /// chunks on a large store (#2795), where reads of it were cancelled at Npgsql's 30 s default 2,092 and 631 times in a day.
    /// The plane's 5 s would fail a button that works today, the "a wrong bound is worse than no bound" case #2874 opens with.</para>
    ///
    /// <para>Derived from what is left of the command's budget. <c>ActualPlanCaptureTimeoutSeconds</c> (120) bounds the
    /// re-execution that follows inside the same claim, and the viewer waits <c>ViewerDataService.ImperativeCommandTimeout</c>
    /// (180 s). 180 - 120 leaves 60 s, of which the claim costs up to one 5 s poll tick and the report up to
    /// <see cref="CommandPlaneSeconds"/>, so 45 s is the remainder. A timeout then surfaces as a legible "store error" and not a
    /// viewer poll miss (see <c>ActiveQueriesFetchTimeoutSeconds</c>).</para>
    ///
    /// <para>This read has no cold timing of its own. The 62.5 GB figure is #2795's, measured on unbounded AGGREGATES, while this
    /// read seeks <c>idx_query_store_stats_server_db_query_plan_time</c>'s leading three columns, so it bounds the cost from
    /// above.</para>
    /// </summary>
    public const int ActualPlanResolveSeconds = 45;

    /// <summary>
    /// The Query Store backfill worker's two store reads: the candidate-database scan and the derived-ceiling
    /// <c>MIN(last_execution_time)</c>.
    ///
    /// <para><b>The enclosing budget does not bound them.</b> <c>DarlingWorker.BackfillSliceDeadline</c> is 300 s, but
    /// <c>AbandonableStep</c> ABANDONS: it races the work against a <c>Task.Delay</c> and signals nothing. Measured on a live store,
    /// a 20 s statement with <c>CommandTimeout = 0</c> under a 3 s deadline returned <c>Abandoned</c> at 3.0 s while its backend
    /// was still <c>active</c>, and with <c>CommandTimeout = 5</c> it faulted at 5.0 s with the backend gone. The command deadline
    /// is the only thing that kills the statement. With no deadline, a 40 s statement faulted at 30.0 s with "Exception while
    /// reading from stream", so the undocumented Npgsql default decided.</para>
    ///
    /// <para><b>Above</b> the worst case, which here means above Npgsql's default. Both reads were in #2795's production
    /// cancellation census (631 and 2,092 times in a day), at 40,743-50,560 ms cold and 9,279 ms warm on the 62.5 GB / 19-chunk
    /// table, so 120 s clears the worst with 2.4x headroom. Both failures are swallowed at <c>LogDebug</c> and read as no backfill
    /// work, the silent-degradation shape of #2795 and #2796. The <c>MIN</c> finds the OLDEST stored row, so a plain
    /// <c>collection_time</c> floor would hide what it looks for (#2344).</para>
    ///
    /// <para>#4197 bounds both reads, so 120 s is a safety margin and not the expected cost. The candidate scan binds
    /// <c>floorLimit</c> (<c>HorizonFor</c>, 23 hours with continuous aggregates, 3 days without) and plans against only the
    /// newest 1-2 chunks. The <c>MIN</c> asks an <c>EXISTS ... collection_time &lt;= floorLimit LIMIT 1</c> first, and only the miss
    /// path runs a MIN bounded at <c>collection_time &gt; floorLimit</c>, which is exact because <c>last_execution_time</c> never
    /// exceeds its own row's <c>collection_time</c>.</para>
    ///
    /// <para><b>Below</b> the point where the loop walks away from a live statement: under the 300 s
    /// <c>BackfillSliceDeadline</c>, so the statement dies before the step abandons it, since an abandoned read keeps burning a
    /// pooled connection while the in-flight guard quarantines that server's backfill. Also under
    /// <c>s_queryStoreBackfillInterval</c> (300 s), so a read alone cannot consume a whole tick.</para>
    /// </summary>
    public const int QueryStoreBackfillReadSeconds = 120;

    /// <summary>
    /// The control-plane reload beacon, <c>StoreConfigProvider.ReadConfigVersionAsync</c>'s
    /// <c>SELECT config_version FROM config_service WHERE id = 1</c>.
    ///
    /// <para>It is classified by token and re-run: it takes the plain stopping token and the collection sweep re-runs it EVERY
    /// 15 s for the life of the process, unlike the startup seeding and reconcile reads in its file (#2928).</para>
    ///
    /// <para><b>Above</b> the 3.9 ms cold #2901 measured for a single-row <c>config.*</c> read (<c>config_service</c> holds one
    /// row).</para>
    ///
    /// <para><b>Below</b> the tick, and tighter than <see cref="CommandPlaneSeconds"/>. The read is awaited at the TOP of the sweep
    /// loop on the serial thread, ahead of every server's launch, so a stall is fleet-wide latency: at Npgsql's inherited 30 s it
    /// makes the 15 s <c>s_sweepInterval</c> period 45 s. It fails OPEN (the catch warns, returns null and keeps the live config),
    /// so an exceeded deadline costs at most one tick of delay in applying a config change. 3 s is a fifth of the tick.</para>
    /// </summary>
    public const int ConfigReloadBeaconSeconds = 3;
}
