/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using ModelContextProtocol.Server;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using PerformanceMonitor.Darling.Service.FrontDoor;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

public sealed partial class DarlingMcpAlertTools
{
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_alert_settings"), Description("Gets the alert configuration currently in effect: enabled flags, thresholds, cooldowns, delivery mode, and cadences. cooldown_minutes gates whether an alert FIRES; delivery.cooldown_minutes separately bounds the resulting post, per alert fingerprint and, for a re-notification, per metric across every monitored server. Darling: an unseeded store answers status unavailable and darling.json's defaults still govern until it seeds. Lite always answers its live in-memory settings. An empty knob list (e.g. long_running_query's exclusions) means cleared, not a default in force.<<GUIDE>>Gets the current alert configuration the service is using: which alerts are enabled and their thresholds (CPU, blocking, deadlocks, poison waits, runnable queue (runnable tasks per scheduler), client timeouts (attentions per minute), wait pile-up (active requests on one wait type), long-running queries/jobs (a job also has long_running_job.max_minutes, an absolute limit in minutes where 0 is off), tempdb, low disk, failed jobs, database state, Availability Group health, connection loss), the cooldown, excluded databases, the deadlock/blocking delivery mode and cooldown, the scheduled-analysis cadence, and the fleet-sweep cadence. TWO different cooldowns are reported and they govern different stages: top-level cooldown_minutes gates whether the alert engine FIRES at all, while delivery.cooldown_minutes bounds the resulting Slack/Teams/PagerDuty/webhook/email post twice over: once per alert FINGERPRINT, and once per METRIC across the whole fleet for a RE-notification. The second bound is why one fault on forty servers does not cost forty posts an hour; what it holds back is named on the post that does go out, under 'Other Servers Affected', or 'Also On This Server' for that post's own server. A first notice is never held back by either bound, and PerEvent delivery mode opts out of the per-metric one. A channel going quiet with alerts still in get_alert_history is delivery.cooldown_minutes, not cooldown_minutes. The self_alerts group holds the thresholds for alerts about the MONITOR STORE itself rather than a monitored server, those arrive with Server: 'Monitor Store' by default, or with the store's own peers.storeName label when the operator set that file-only field (a multi-store estate names each store on its own self-alerts), so an alert naming either spelling is tuned here and nowhere else, including Retention Held's warn/critical ratios. Mute rules match the alert row's server spelling, so on a store with storeName set, scope self-alert mutes to that label, not to 'Monitor Store'. The health_bands group is NOT an alert: its two tiers decide what band a server's card, the worst-first ranking and get_fleet_overview's counts read, in deadlocks per HOUR normalised over whatever window was asked for, so the same pair means the same condition on a 1-hour read and a 24-hour one. Tuning deadlocks.count_threshold does not move the band and tuning health_bands does not move the alert. The blocking count tiers in that group (blocking_warn_per_hour and blocking_critical_per_hour) have a different unit on each engine: on SQL Server they are blocked WAITS per hour, the unit blocking.count_threshold counts in, and the group reports blocking_band_unit: waits_per_hour; on a PostgreSQL target they band blocked CAPTURES per hour at the default 1-minute cadence (the share of the card's pg_blocking captures that saw blocking, times 60; a tier above 60 means every capture), and the group reports blocking_band_unit_postgres: captures_per_hour_at_1_minute_cadence. blocking_band_unit names the SQL Server unit only. The file_growth group's rise_mb is megabytes per HOUR, averaged over file_growth.lookback_minutes, a rate, not a total for the window: 10240 means 10 GB/hr whether the lookback is 5 minutes or 24 hours, and the engine scales it to the window, or to the time between the two sizes when longer. The fleet_sweep group is NOT an alert family either, and its cadence is a SECOND cadence, separate from the scheduled-analysis one: fleet_sweep.enabled turns the scheduled whole-fleet sweep report on or off, and fleet_sweep.interval_minutes (15–1440, default 60, hourly) is how often it runs. The alerts_enabled master switch deliberately does not govern sweep production, only delivery: sweeps keep running under alerts_enabled: false (that is when they carry the would-have-paged ledger), so muting the fleet does not blind the report surface. Separately, deadlocks.pg_count_threshold and blocking.pg_count_threshold are the PostgreSQL versions of those two alerts' count gates, reported inside those same groups, and they are deliberately NOT the same numbers as the count_threshold beside them: the two engines count with different instruments (captured deadlock graphs versus deadlocks parsed from the server log; engine-recorded blocked-process reports versus a periodic SAMPLE of pg_stat_activity), and while both engines' cards now band deadlocks and blocking through the same health_bands tiers, each in its own unit (see the blocking count tiers above). The enabled switch in each group governs BOTH engines; the two thresholds do not move each other. On a store with no PostgreSQL targets both PostgreSQL keys are inert. poison_wait.threshold_ms is RETIRED: since the Poison Wait alert grades ACCUMULATED wait over a ten-minute window, this value is stored and reported for compatibility but consulted by nothing; poison_wait.threshold_ms_note says so beside it on every read, and update_alert_settings accepts it with a warning rather than refusing a round-tripped payload. poison_wait.enabled is the live switch. client_timeouts.enabled is the Client Timeouts alert's switch (ON by default), and the alert's bars are RELATIVE to each server's own normal rate: client_timeouts.warning_per_minute and client_timeouts.critical_per_minute are the FLOORS (client attentions, a client cancelled a query or its timeout expired, per minute over the attention collector's last runs, about 3 minutes; Warning at least 1, Critical never below Warning), and client_timeouts.warning_multiple and client_timeouts.critical_multiple (defaults 3 and 10) scale the server's baseline, the p99.9 of its own 3-minute average attention rate over the last 7 days, read about once a day. The Warning bar is the higher of the Warning floor and warning_multiple x baseline, the Critical bar the higher of the Critical floor and critical_multiple x baseline, and a server with under a day of capture, or under 720 minutes with a successful collector run, has no baseline and uses the floors alone. The fired alert names the baseline, the multiple and the bar crossed. analysis.uncorroborated_route is where a notify-worthy but UNCORROBORATED finding goes, one fact in its chain and no matched co-fire check: 'digest' (the default) keeps it off every paging channel and puts it in the once-a-day Daily Digest and the web/MCP surfaces, 'page' restores the earlier paging of every notify-worthy finding; a corroborated finding pages under either. It is the EFFECTIVE route, never null, resolved from the knob's two homes with the STORE winning: the settings row's analysis_uncorroborated_route column when it holds a route, else darling.json's analysis.uncorroboratedRoute (read once at service start), else the shipped 'digest'. analysis.uncorroborated_route_source says which home decided ('store', 'file' or 'default'), and analysis.uncorroborated_route_note restates the precedence beside it; a store column left NULL (every store that has not set it, and every fresh seed) reads 'file'. Set it with update_alert_settings or the Viewer's Settings window (Notifications > Automated Analysis): live in the running service within one collection sweep, consulted on the next scheduled-analysis delivery, no restart; send null through update_alert_settings to clear the column and hand the decision back to the file. long_running_query.excluded_program_name_prefixes and long_running_query.excluded_logins are the Long-Running Query alert's OPT-OUT knob: a session whose program_name STARTS WITH an entry of the first list, or whose login_name IS an entry of the second (both case-insensitive, no wildcard grammar), is NOT EVALUATED by that alert at all (not read into the decision, not counted, not fingerprinted), which is the opposite of a mute rule (a mute silences a fire already decided; an exclusion means the session never reaches the decision, and excluding a paging program resolves the open incident). The exclusion is applied in the read ahead of long_running_query.max_results, so an excluded session never consumes a result slot, and the fired alert's card carries Excluded Count / Excluded By Program Prefix / Excluded By Login items saying how many SESSIONS each list removed on that evaluation (a session matching both counts once, under the prefix). The lists ship SEEDED from a 7-day read of one large production store, whose long-running population fell into four classes: (1) SQL Agent job steps, program_name prefix 'SQLAgent - TSQL JobStep', ~460 sessions a week across 11 jobs, medians 35–62 min, the default prefix; (2) the NT AUTHORITY\\SYSTEM and NT AUTHORITY\\NETWORK SERVICE logins (the permanent multi-day CDC-shaped background) the default logins; (3) the application's admin login, deliberately NOT a default, because it runs the job wave but also real ad-hoc long-runners, and the job-step prefix already covers its share; (4) named humans, never excluded, they are what the page is for. The seeds are DEFAULTS: an empty list here means the operator cleared it and that arm excludes nothing. SMTP/webhook delivery credentials are managed separately and are not reported here. delivery.send_resolutions says, per channel (slack, teams, webhook for the generic webhook, email), whether the message that an alert has cleared is also sent to the destinations its fire reached; all four are off by default, and a notification route can override them (get_notification_routes, send_resolutions). The credentials themselves are not reported: configure them in the standalone Darling Viewer app's Settings window (Notifications section), which connects to this store (including remotely, not just localhost) rather than requiring desktop access to this specific box.")]    public static async Task<string> GetAlertSettings(        NpgsqlDataSource postgres,
        [Description("Optional: a server name. Adds server_view: each tunable threshold with its global value, effective value and source, plus that server's database overrides.")] string? server_name = null,
        CancellationToken cancellationToken = default)
    {
        try
        {
            /* ONE snapshot across both config tables. The delivery cooldown is the single value on
               config_notification rather than config_alert_settings, so reporting the configuration takes two
               SELECTs -- and two independent reads could straddle a concurrent update_alert_settings commit
               and report a mix of pre- and post-update state, which is the very thing the write path takes a
               transaction to avoid producing. See DarlingAlertReader.GetAlertConfigurationAsync. */
            var (s, deliveryCooldown) = await DarlingAlertReader.GetAlertConfigurationAsync(postgres, cancellationToken);
            if (s is null)
                return McpHelpers.Status(
                    "unavailable",
                    "No alert-settings row is present in the store yet. The service seeds it on startup (or the Viewer's Settings window writes it); until then the service runs on its darling.json defaults.");

            /* Absent means the notification row is unseeded, which the service seeds in the SAME pass as the
               settings row -- so it is the same unseeded control plane the arm above reports, and reporting
               the shipped 15 instead would state a number nobody wrote. */
            if (deliveryCooldown is null)
                return McpHelpers.Status(
                    "unavailable",
                    "No notification row is present in the store yet, so the delivery cooldown cannot be reported. The service seeds it alongside the alert-settings row on startup (or the Viewer's Settings window writes it); until then the service runs on its darling.json defaults.");

            if (string.IsNullOrWhiteSpace(server_name))
            {
                var global = JsonSerializer.SerializeToNode(BuildAlertSettingsPayload(s, deliveryCooldown), McpHelpers.JsonOptions)!.AsObject();

                /* #12412: the PostgreSQL families sit beside the payload, not in it: a list of alert families is not a settings group the Settings page edits, and the writer ignores it on a round-trip. */
                global["postgresql_alerts"] = JsonSerializer.SerializeToNode(DarlingPgAlertFamilies.Build(s), McpHelpers.JsonOptions);
                return global.ToJsonString(McpHelpers.JsonOptions);
            }

            /* #5916: the one server's effective thresholds. Resolved after the shared snapshot so an unknown server answers
               its own error and the global read above is unchanged. */
            var (resolved, resolveError) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
            if (resolveError is not null)
                return resolveError;

            var node = JsonSerializer.SerializeToNode(BuildAlertSettingsPayload(s, deliveryCooldown), McpHelpers.JsonOptions)!.AsObject();
            var (serverView, effective) = await DarlingMcpThresholdOverrideTools.BuildServerViewAsync(
                postgres, s, resolved.ServerId, resolved.DisplayName, cancellationToken);

            /* #12412: the families' bars for this server are the values the service resolves for it (override, then tag, then global), the bar each pass judges on. */
            node["postgresql_alerts"] = JsonSerializer.SerializeToNode(DarlingPgAlertFamilies.Build(s, effective), McpHelpers.JsonOptions);
            node["server_view"] = JsonSerializer.SerializeToNode(serverView, McpHelpers.JsonOptions);
            return node.ToJsonString(McpHelpers.JsonOptions);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_alert_settings", ex);
        }
    }

    /// <summary>The <c>analysis.uncorroborated_route_note</c> text (#3712): the knob has TWO homes since V137, so
    /// the reader is told the precedence, how to move the decision between them, and where the EFFECTIVE
    /// decision is visible per finding. Restates <see cref="DarlingAlertSettings.ResolveUncorroboratedRoute"/>
    /// in prose; the machine-readable half is <c>uncorroborated_route_source</c> beside it.</summary>
    internal const string UncorroboratedRouteNote =
        "The effective route, resolved store-over-file. config_alert_settings.analysis_uncorroborated_route ("
        + "set it with update_alert_settings or the Viewer's Settings window (Notifications > Automated Analysis), live in the running service within one "
        + "collection sweep, no restart) wins when it holds 'digest' or 'page'; NULL there defers to darling.json's "
        + "analysis.uncorroboratedRoute, read once at service start; a file value that is neither spelling defers to the "
        + "shipped 'digest'. uncorroborated_route_source names the home that decided: 'store', 'file' or 'default'. Send "
        + "uncorroborated_route: null through update_alert_settings to clear the store column and let the file govern again. "
        + "A corroborated finding pages under either value. The decision the running service made for each finding is on "
        + "its get_alert_history row as routing / routing_reason.";

    /// <summary>
    /// The deprecation note for <c>poison_wait.threshold_ms</c> (#3653), emitted by <see cref="BuildAlertSettingsPayload"/> and returned
    /// under <c>warnings</c> by <c>update_alert_settings</c>, and pinned by <c>DarlingMcpAlertToolsTests</c>. Lite's <c>McpAlertTools</c>
    /// carries the same text by hand (Lite.Tests cannot reference this assembly), and its test reads this declaration.
    /// </summary>
    internal const string PoisonWaitThresholdMsNote =
        "no longer used: the alert grades accumulated wait over a ten-minute window, and this value is stored and reported but not consulted";

    /// <summary>The #3712 route knob for the read surface: the row's store half
    /// (<see cref="DarlingAlertReader.AlertSettingsReadRow.AnalysisUncorroboratedRoute"/>) beside the file half
    /// (<see cref="DarlingFileLevelAlertSettings.UncorroboratedRoute"/>), through the resolver the engine seam uses, so
    /// <c>get_alert_settings</c> and <c>DarlingAlertSettings</c> cannot read one row two ways. Where nothing has published
    /// (a harness) the file half is null and the resolution says <c>default</c>.</summary>
    private static UncorroboratedRouteResolution UncorroboratedRoute(DarlingAlertReader.AlertSettingsReadRow s) =>
        DarlingAlertSettings.ResolveUncorroboratedRoute(s.AnalysisUncorroboratedRoute, DarlingFileLevelAlertSettings.UncorroboratedRoute);

    /// <summary>The nested JSON shape get_alert_settings returns and update_alert_settings echoes back, with the field names
    /// update_alert_settings accepts, so a read, modify, write round-trips.
    /// <para>#2417 found that broken in both directions. It is now asserted as set equality between this payload's keys and the columns
    /// <c>AlertSettingsSelectSql</c> reads (<c>EveryColumnRead_IsEmittedByThePayload_AndAcceptedByTheWriter</c>), so a key here without
    /// the matching arm in <see cref="BuildAlertSettingsUpdate"/> fails that test.</para>
    /// <para>The equality is held per table (#3314): <c>delivery.cooldown_minutes</c> maps to <c>config_notification.email_cooldown_minutes</c>,
    /// so it is passed in separately and not read off <paramref name="s"/>.</para></summary>
    private static object BuildAlertSettingsPayload(
        DarlingAlertReader.AlertSettingsReadRow s, DarlingAlertReader.DeliveryRead delivery) => new
    {
        alerts_enabled = s.Enabled,
        notify_connection_changes = s.NotifyConnectionChanges,
        /* #2417: the connection family's two sub-settings, kept TOP-LEVEL beside their master switch
           rather than folded into a `connection` group. The master shipped as a top-level key and Lite
           emits it there too, so a group could only ever hold two of the three -- splitting one family
           across two levels of the document is worse for a reader than two extra top-level keys. The
           spellings are the store's own column names, which are also the keys Lite already reads out of
           settings.json (App.LoadAlertSettings), so Lite's payload can adopt them verbatim. */
        notify_connection_down_at_startup = s.NotifyConnectionDownAtStartup,
        connection_refire_minutes = s.ConnectionRefireMinutes,
        cpu = new { enabled = s.CpuEnabled, threshold_percent = s.CpuThresholdPercent, mode = s.CpuMode },
        blocking = new
        {
            enabled = s.BlockingEnabled,
            count_threshold = s.BlockingCountThreshold,
            /* #1839: the second gate — total blocked wait in the latest snapshot (0 = off). */
            wait_threshold_seconds = s.BlockingWaitSecondsThreshold,
            /* #3444 (V122): the PostgreSQL threshold, reported INSIDE this group rather than under a
               postgres_alerts section of its own. The two engines' figures belong side by side because
               that is the only placement where an operator reading "blocking" sees that there are two of
               them — the same argument FleetDeadlockRateThresholdSql makes about not putting a knob in a
               second table somebody has to know to look in. `enabled` above governs BOTH engines. */
            pg_count_threshold = s.PgBlockingCountThreshold
        },
        deadlocks = new
        {
            enabled = s.DeadlockEnabled,
            count_threshold = s.DeadlockCountThreshold,
            /* #3444 (V122): the PostgreSQL threshold — see the blocking group above for why it sits here
               rather than in a section of its own, and the V122 rung for why it is not this group's
               count_threshold. `enabled` governs both engines. */
            pg_count_threshold = s.PgDeadlockCountThreshold
        },
        /* #3368 (V120): the per-server HEALTH BAND tiers, reported as their own group rather than folded
           into the alert group above — the distinction is the point. `deadlocks` governs whether an alert is
           DELIVERED; these two decide what colour a server's card, the worst-first "needs attention"
           ranking and get_fleet_overview's band counts read. Nesting a band tier under the alert would
           invite tuning one and expecting the other to move. */
        health_bands = new
        {
            deadlock_warn_per_hour = s.DeadlockWarnPerHour,
            deadlock_critical_per_hour = s.DeadlockCriticalPerHour,
            /* #6927 (V228): the blocking band, beside the deadlock one: waits per hour (#7028) and the longest single block in seconds. */
            blocking_warn_per_hour = s.BlockingWarnPerHour,
            blocking_critical_per_hour = s.BlockingCriticalPerHour,
            blocking_warn_wait_seconds = s.BlockingWarnWaitSeconds,
            blocking_critical_wait_seconds = s.BlockingCriticalWaitSeconds,
            /* #7028 (V230): the snapshot arm, the longest total blocked wait in one sampled snapshot, seconds, 0 = that tier is off. */
            blocking_warn_snapshot_wait_seconds = s.BlockingWarnSnapshotWaitSeconds,
            blocking_critical_snapshot_wait_seconds = s.BlockingCriticalSnapshotWaitSeconds,
            /* #7028: the unit of the two count tiers above on SQL Server: blocked waits per hour, the unit blocking.count_threshold counts in. */
            blocking_band_unit = "waits_per_hour",
            /* #7616 / #3631: the same two tiers band a PostgreSQL card in blocked captures per hour at the 1-minute cadence. One field cannot
               carry two units, and blocking_band_unit is a published key a client reads as the SQL Server unit, so the PostgreSQL unit sits beside it. */
            blocking_band_unit_postgres = "captures_per_hour_at_1_minute_cadence"
        },
        poison_wait = new
        {
            enabled = s.PoisonWaitEnabled,
            /* #3653 (from #3541): the key STAYS — it is a published field a client may read or hand back, and
               removing it would be a contract break for a value that costs nothing to carry — but since #3593
               nothing consults it. The alert grades ACCUMULATED wait over PoisonWaitEvaluator.WindowMinutes
               (IAlertEngineSettings.PoisonWaitThresholdMs records why the member survives on the contract);
               this was the avg-ms-per-wait bar the retired shape judged one collector row against. The note
               sits BESIDE the value, on the wire, because the description is the only other place an agent
               could learn it and a description is read once. The writer accepts the note back untouched (a
               read → modify → write round-trip is this payload's invariant) and warns when the value itself
               is set. */
            threshold_ms = s.PoisonWaitThresholdMs,
            threshold_ms_note = PoisonWaitThresholdMsNote
        },
        /* #5641 (V177): the Runnable Queue alert. The AVERAGE of runnable tasks per scheduler (the last 5 minutes' collections when
           there are 3 or more, else the newest 3 inside 10 minutes) against two
           bars. Reported through RunnableQueueEvaluator.ClampBars, the way the engine reads them, so the payload
           never shows a pair (Warning below 1, Critical below Warning) the engine would rewrite. */
        runnable_queue = new
        {
            enabled = s.RunnableQueueEnabled,
            warning_per_scheduler = DarlingMcpThresholdOverrideTools.GlobalValueAsEngineReadsIt(s, "runnable_queue.warning_per_scheduler"),
            critical_per_scheduler = DarlingMcpThresholdOverrideTools.GlobalValueAsEngineReadsIt(s, "runnable_queue.critical_per_scheduler")
        },
        /* #5640 (V179): the Client Timeouts alert. Client attentions (a client cancelled a query or its timeout expired) per
           minute over the attention collector's last runs against two bars, ON by default. Reported through
           AttentionEvaluator.ClampBars, the way the engine reads them, so the payload never shows a pair the engine would rewrite. */
        client_timeouts = new
        {
            enabled = s.ClientTimeoutsEnabled,
            warning_per_minute = DarlingMcpThresholdOverrideTools.GlobalValueAsEngineReadsIt(s, "client_timeouts.warning_per_minute"),
            critical_per_minute = DarlingMcpThresholdOverrideTools.GlobalValueAsEngineReadsIt(s, "client_timeouts.critical_per_minute"),
            /* #5736 (V211): the relative bars. The two bars above are FLOORS; the bar in force for a server is the higher of its floor and
               the multiple times that server's own baseline. The multiples go through the engine's own clamp. */
            warning_multiple = AttentionBaselineMath.ClampMultiples(s.ClientTimeoutsWarningMultiple, s.ClientTimeoutsCriticalMultiple).Warning,
            critical_multiple = AttentionBaselineMath.ClampMultiples(s.ClientTimeoutsWarningMultiple, s.ClientTimeoutsCriticalMultiple).Critical
        },
        long_running_query = new
        {
            enabled = s.LongRunningQueryEnabled,
            threshold_minutes = s.LongRunningQueryThresholdMinutes,
            max_results = s.LongRunningQueryMaxResults,
            exclude_sp_server_diagnostics = s.LongRunningQueryExcludeSpServerDiagnostics,
            exclude_wait_for = s.LongRunningQueryExcludeWaitFor,
            exclude_backups = s.LongRunningQueryExcludeBackups,
            exclude_misc_waits = s.LongRunningQueryExcludeMiscWaits,
            exclude_cdc = s.LongRunningQueryExcludeCdc,
            /* #3653 (A5, Q5): the opt-out knob -- sessions whose program_name starts with a prefix / whose login_name
               equals an entry are NOT EVALUATED by the alert (applied in the read, ahead of its row cap), which is
               the opposite of a mute rule. Case-insensitive, no wildcard grammar. Reported as the arrays the store
               holds (seeded by the V135 rung's DEFAULT) so a round-trip through update_alert_settings is
               byte-identical. */
            excluded_program_name_prefixes = s.LongRunningQueryExcludedProgramNamePrefixes,
            excluded_logins = s.LongRunningQueryExcludedLogins
        },
        tempdb_space = new { enabled = s.TempDbSpaceEnabled, threshold_percent = s.TempDbSpaceThresholdPercent },
        /* #8881 (V269): the TempDB Log Space alert's switch and bar. */
        tempdb_log_space = new { enabled = s.TempDbLogSpaceEnabled, threshold_percent = s.TempDbLogSpaceThresholdPercent },
        tempdb_growth_fit = new { enabled = s.TempDbGrowthFitEnabled },
        low_disk = new
        {
            enabled = s.LowDiskEnabled,
            threshold_percent = s.LowDiskThresholdPercent,
            threshold_gb = s.LowDiskThresholdGb,
            /* #2107: the CRITICAL severity tier's floors (#1136) — previously compile-time. */
            critical_free_percent = s.DiskCriticalFreePercent,
            critical_free_gb = s.DiskCriticalFreeGb
        },
        /* #2107: the monitor's own self-alerts (store volume, collection health) — previously
           compile-time constants. */
        self_alerts = new
        {
            disk_free_warn_percent = s.SelfDiskFreeWarnPercent,
            /* #3528 (V126): the percent's GB floor — pressure requires BOTH the percent above breached
               AND free space below this many GB (0 removes the floor), so a large store volume at a low
               percent stops paging CRITICAL. The pvs.floor_gb composition, not low_disk's OR pair. */
            disk_free_warn_gb = s.SelfDiskFreeWarnGb,
            /* #9000 (V276): the Store Growth alert. It fires when the mean size of the store or one object over the last 24 hours is at least
               this many GB above the 24 hours before AND at least 3 times its own typical day, at a new 14-day high, or two days running and still climbing. A floor
               of 0 removes that floor. */
            store_growth_enabled = s.SelfStoreGrowthEnabled,
            store_growth_floor_gb = s.SelfStoreGrowthFloorGb,
            store_growth_object_floor_gb = s.SelfStoreGrowthObjectFloorGb,
            collection_stale_minutes = s.CollectionStaleMinutes,
            collection_failure_threshold = s.CollectionFailureThreshold,
            /* #2136: the Store Job Over Cadence warning percent (Critical is fixed at 100). */
            store_job_cadence_warn_percent = s.StoreJobCadenceWarnPercent,
            /* #3297 (V119): the Retention Held tiers — how many times its own configured horizon a retention
               policy held by the rollup-coverage gate must be holding before it warns, and before it goes
               critical. Reported HERE beside the other store self-alerts because "Monitor Store" is the
               subject: #3296's operator received an hourly CRITICAL named Retention Held against Monitor
               Store and could find nothing in Settings or on this surface that matched either word, because
               these two numbers were compile-time constants. UNLIKE its cadence neighbour the critical tier
               is a knob rather than a fixed 100 — a hold has no structural ceiling the way a job outrunning
               its own cadence does. */
            retention_hold_warn_ratio = s.RetentionHoldWarnRatio,
            retention_hold_critical_ratio = s.RetentionHoldCriticalRatio
        },
        pvs = new { enabled = s.PvsEnabled, threshold_percent = s.PvsThresholdPercent, floor_gb = s.PvsFloorGb },
        /* #2391: #2349's knobs reached 3.5.0 with the store plane only, so an alert that ships OFF could
           be enabled only by UPDATEing config_alert_settings by hand. Reported by @gotqn. */
        file_growth = new
        {
            enabled = s.FileGrowthEnabled,
            /* #3539 A8c: MB per HOUR, averaged over lookback_minutes — a rate, not the in-window delta the key's
               spelling suggests. The key keeps its name (a rename breaks every client that reads or writes it,
               and Lite's McpAlertSettingsKeyTests derive its shape from this source); the unit is stated in
               both tool descriptions, which is where an agent reads it. */
            rise_mb = s.FileGrowthRiseMb,
            volume_percent = s.FileGrowthVolumePercent,
            lookback_minutes = s.FileGrowthLookbackMinutes
        },
        long_running_job = new { enabled = s.LongRunningJobEnabled, multiplier = s.LongRunningJobMultiplier, max_minutes = s.LongRunningJobMaxMinutes },
        failed_job = new { enabled = s.FailedJobEnabled, lookback_minutes = s.FailedJobLookbackMinutes },
        database_state = new { enabled = s.DatabaseStateEnabled },
        /* #6875: the Identity Capacity alert (an identity column is nearly out of values). Off by default. The two bars are percent used; a threshold override
           (identity_capacity.warning_percent, identity_capacity.critical_percent) replaces them for one server or one database. */
        identity_capacity = new { enabled = s.IdentityCapacityEnabled, warning_percent = s.IdentityCapacityWarningPercent, critical_percent = s.IdentityCapacityCriticalPercent },
        /* #6874: the Agent Alert Gaps alert (SQL Server Agent alert setup has a gap). Off by default. */
        agent_alert_gaps = new { enabled = s.AgentAlertGapsEnabled },
        /* #14043: the Agent Alert Fired alert (an enabled SQL Server Agent alert fired since the last capture). Off by default. */
        agent_alert_fired = new { enabled = s.AgentAlertFiredEnabled },
        /* #7041: the scheduled Daily Health Report. Off by default. send_at is a local time of day (HH:mm) in time_zone; time_zone null is the service host's zone; title null is "Daily Health Report". */
        daily_report = new { enabled = s.DailyReportEnabled, send_at = s.DailyReportSendAt, time_zone = s.DailyReportTimeZone, title = s.DailyReportTitle },
        /* #6873: the database protection alerts (a full backup, a log backup or a CHECKDB older than its threshold). Off by default. */
        /* #7611: each alert's age. A threshold override (backup_overdue.threshold_hours, log_backup_overdue.threshold_minutes, checkdb_overdue.threshold_hours) replaces it for one server or one database. */
        backup_overdue = new { enabled = s.BackupOverdueEnabled, threshold_hours = s.BackupOverdueThresholdHours },
        log_backup_overdue = new { enabled = s.LogBackupOverdueEnabled, threshold_minutes = s.LogBackupOverdueThresholdMinutes },
        checkdb_overdue = new { enabled = s.CheckDbOverdueEnabled, threshold_hours = s.CheckDbOverdueThresholdHours },
        /* #8884: the Instance Restarted and Memory Dumps alerts. On by default. */
        instance_restarted = new { enabled = s.InstanceRestartedEnabled },
        memory_dumps = new { enabled = s.MemoryDumpsEnabled },
        /* #8890: the Severe Error alert. Off by default. */
        severe_error = new { enabled = s.SevereErrorEnabled },
        /* #10153 (V342): the Wait Pile-up alert. Off by default. Active requests on one wait type in every collection of the window against two bars,
           reported the way the engine reads them (bars through WaitPileupEvaluator.ClampBars, window through ClampWindow). */
        wait_pileup = new
        {
            enabled = s.WaitPileupEnabled,
            warning_requests = DarlingMcpThresholdOverrideTools.GlobalValueAsEngineReadsIt(s, "wait_pileup.warning_requests"),
            critical_requests = DarlingMcpThresholdOverrideTools.GlobalValueAsEngineReadsIt(s, "wait_pileup.critical_requests"),
            window_minutes = DarlingMcpThresholdOverrideTools.GlobalValueAsEngineReadsIt(s, "wait_pileup.window_minutes")
        },
        /* #1119 (V363): the Report Failure alert (a report server execution that did not succeed). Off by default. The lookback is reported the way the
           engine reads it (ReportFailureAlert.ClampLookback); a threshold override (report_failure.lookback_minutes) replaces it for one server. */
        report_failure = new
        {
            enabled = s.ReportFailureEnabled,
            lookback_minutes = DarlingMcpThresholdOverrideTools.GlobalValueAsEngineReadsIt(s, DarlingThresholdKeys.ReportFailureLookbackMinutes)
        },
        /* #2417: the AG family, read out of the store since V35/V37 and emitted to nobody until now -- so
           an agent asked why nothing alerted when a replica fell behind could not see the lag threshold,
           could not see whether AG notification was on at all, and had no way to tell "configured not to
           alert" from "failed to alert". Grouped like every other alert family, and the master switch is
           named `enabled` for the same reason cpu/blocking/pvs/database_state are: inside this payload
           `enabled` always means "this alert family is on", and notify_ag_health IS that switch rather
           than a second opt-in behind one. The thresholds take the house <what>_threshold_<unit> spelling
           (blocking.wait_threshold_seconds, poison_wait.threshold_ms, low_disk.threshold_gb) instead of
           transliterating the columns' older _alert_<unit> suffix, which appears nowhere else on the wire. */
        ag = new
        {
            enabled = s.NotifyAgHealth,
            lag_threshold_seconds = s.AgLagAlertSeconds,
            redo_queue_threshold_kb = s.AgRedoQueueAlertKb,
            disconnect_refire_minutes = s.AgDisconnectRefireMinutes
        },
        cooldown_minutes = s.CooldownMinutes,
        excluded_databases = s.ExcludedDatabases,
        excluded_volumes = s.ExcludedVolumes,
        delivery = new
        {
            mode = s.DeliveryMode,
            per_event_max = s.PerEventMax,
            /* #3314: the per-fingerprint DELIVERY cooldown -- stored as
               config_notification.email_cooldown_minutes and, until now, the one alert-engine number no MCP
               tool reported and none could write, so a headless Slack-only deployment could reach the sole
               throttle on its channel volume only through the WPF Settings window. Reported HERE, beside
               mode and per_event_max, because volume is what it governs and that is where someone tuning
               volume looks -- not under a channel name for a channel they may not have configured.
               DISTINCT from the top-level cooldown_minutes, which gates AlertEngine's FIRE decision: two
               stages, two numbers, and only one of them used to be visible. */
            cooldown_minutes = delivery.CooldownMinutes,
            /* #5825 (V187): whether each channel also sends the message that an alert has cleared, to the destinations
               its fire reached. Off by default; a notification route can override it (get_notification_routes,
               send_resolutions). "webhook" is the generic webhook, as in Settings. */
            send_resolutions = new
            {
                slack = delivery.SendResolutions.Slack,
                teams = delivery.SendResolutions.Teams,
                webhook = delivery.SendResolutions.Webhook,
                email = delivery.SendResolutions.Email,
            }
        },
        analysis = new
        {
            enabled = s.AnalysisEnabled,
            interval_minutes = s.AnalysisIntervalMinutes,
            notifications_enabled = s.AnalysisNotificationsEnabled,
            notify_severity = s.AnalysisNotifySeverity,
            /* #2107: was a hardcoded 360 in Darling while Lite passed a configured value through. */
            notify_cooldown_minutes = s.AnalysisNotifyCooldownMinutes,
            /* #3712: where an UNCORROBORATED finding goes — 'digest' (shipped) or 'page' — as the EFFECTIVE route
               the service applies, resolved by the SAME function the engine seam uses
               (DarlingAlertSettings.ResolveUncorroboratedRoute) over the knob's two homes: the row's
               analysis_uncorroborated_route column (V137, read raw off the row above) wins when it holds a route;
               NULL defers to darling.json's analysis.uncorroboratedRoute, read off the ambient publish both
               config-loading hosts install (DarlingFileLevelAlertSettings — the file is not in the store, and
               the alert tools are static methods over the store); neither defers to the shipped digest. Never
               null: a resolution always ends somewhere, and _source says where — 'store', 'file', or 'default'.
               An unpublished harness reads 'default' + 'digest', which is a true statement about what that
               process would apply, where the pre-V137 null claimed only that nothing had been published. */
            uncorroborated_route = UncorroboratedRoute(s).RouteText,
            uncorroborated_route_source = UncorroboratedRoute(s).Source,
            uncorroborated_route_note = UncorroboratedRouteNote
        },
        /* #3466 (V124): the fleet sweep's own switch and cadence — the scheduled whole-fleet report,
           NOT an alert family. The alert master switch deliberately does not govern it (sweeps under
           alerts_enabled: false carry the would-have-paged ledger, which is the muted-mode contract's
           whole point), so it gets its own group rather than a member of one the master switch covers.
           Darling-only: Lite has no fleet to sweep, and McpAlertSettingsKeyTests records the omission. */
        fleet_sweep = new
        {
            enabled = s.FleetSweepEnabled,
            interval_minutes = s.FleetSweepIntervalMinutes
        }
    };
}
