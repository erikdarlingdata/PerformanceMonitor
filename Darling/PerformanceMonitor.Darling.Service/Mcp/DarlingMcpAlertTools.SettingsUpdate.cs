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
    [DarlingToolAccess(ToolAccess.Write)]
    [McpServerTool(Name = "update_alert_settings"), Description(
        "PARTIAL update of the single global alert-settings row the service delivers on. Call " +
        "get_alert_settings FIRST; send back only the changed fields, in the same nested shape; " +
        "omitted fields stay unchanged. An invalid value or unknown field writes NOTHING; returns " +
        "status invalid. poison_wait.threshold_ms is RETIRED: accepted with a warnings entry but " +
        "never changes when the Poison Wait alert fires; poison_wait.enabled governs it. " +
        "health_bands and fleet_sweep are NOT alert families: health_bands only sets card bands " +
        "(delivers nothing); alerts_enabled does not govern fleet_sweep." +
        "<<GUIDE>>" +
        "Tunes the alert engine's configuration, a PARTIAL update of the single global alert-settings row. Call " +
        "get_alert_settings FIRST, change only the fields you want, and pass THOSE fields back here as JSON in the " +
        "SAME nested shape get_alert_settings returns (e.g. {\"cpu\":{\"threshold_percent\":90},\"cooldown_minutes\":10}); " +
        "every setting you do NOT include is left unchanged. Each provided field is validated against the SAME rules " +
        "the Viewer's Settings window enforces: thresholds in range, cpu.mode 'sql'|'total', delivery.mode " +
        "'Summary'|'PerEvent', counts within their bounds; an out-of-range value or an unknown field returns " +
        "{status:\"invalid\", ...} and writes NOTHING. On success the running service hot-reloads the change within " +
        "one collection sweep. TWO cooldowns are writable and they are different stages: cooldown_minutes gates " +
        "the engine's FIRE decision, delivery.cooldown_minutes bounds the resulting " +
        "Slack/Teams/PagerDuty/webhook/email post both per alert FINGERPRINT and, for a re-notification, " +
        "per METRIC across the whole fleet, so one fault on forty servers does not cost forty posts an " +
        "hour, and the servers that bound holds back are named on the post that does go out. A first " +
        "notice is never held back by either bound, and delivery.mode PerEvent opts out of the per-metric " +
        "one. Its stored name, email_cooldown_minutes, is also accepted as a top-level alias, but send " +
        "only one of the two spellings. long_running_job.max_minutes (0 to 10080, 0 = off) adds an absolute limit to the Long-Running Job alert: " +
        "a running job whose current run reaches that many minutes fires, but only when it has at least one successful run in the last 30 days, " +
        "so a job with no history never fires on it. long_running_job.multiplier still applies alongside it. " +
        "An alert whose Server reads 'Monitor Store' (or the store's own " +
        "peers.storeName label, when that file-only field is set) " +
        "is about the monitor's own store and is tuned under self_alerts, including Retention Held, whose " +
        "self_alerts.retention_hold_warn_ratio and self_alerts.retention_hold_critical_ratio are how many times " +
        "its configured horizon a held retention tier must be holding to warn and to go critical. Both accept " +
        "2.0 upward only: healthy whole-chunk granularity reaches 1.4x on a store that is working correctly, so " +
        "a lower threshold fires on nothing being wrong. Setting critical BELOW warn is accepted and means every " +
        "fire is Critical. The health_bands group is NOT an alert and does not deliver anything: " +
        "health_bands.deadlock_warn_per_hour and health_bands.deadlock_critical_per_hour are the per-server " +
        "HEALTH BAND tiers in deadlocks per HOUR, normalised over the window each surface asked for, and they " +
        "decide what colour a card reads and how get_fleet_overview counts bands. Both accept 1.0 upward: one " +
        "per hour is the tightest setting that is still a rate, so no value here can restore the 'any deadlock " +
        "is Critical' reading these tiers replaced. Setting critical BELOW warn is accepted and means every " +
        "banded rate is Critical. " +
        "health_bands.blocking_warn_per_hour and health_bands.blocking_critical_per_hour are the blocking band's tiers in blocked WAITS per HOUR, " +
        "the same unit as blocking.count_threshold (accepting 1 to 10000; one wait is one or more blocked-process report rows, so a count that was read as reports now reads as waits). " +
        "On a PostgreSQL target the same two tiers band blocked CAPTURES per hour at the default 1-minute cadence (the share of its pg_blocking captures that saw blocking, times 60; a tier above 60 means every capture), because a capture is a sample, not a wait. " +
        "health_bands.blocking_warn_wait_seconds and health_bands.blocking_critical_wait_seconds are its bars on the longest " +
        "single block in seconds (accepting 1 to 86400). They default to 5 and 20 waits per hour and 10 and 60 seconds. " +
        "health_bands.blocking_warn_snapshot_wait_seconds and health_bands.blocking_critical_snapshot_wait_seconds are a third arm: the longest total " +
        "blocked wait in one sampled snapshot, in seconds, held for the same consecutive samples the Blocking Wait Time alert holds it for, accepting 0 or 1 to 86400. " +
        "Both default to 0, which turns that tier off, as blocking.wait_threshold_seconds does at 0; set them to blocking.wait_threshold_seconds to colour a card on the same measure that alert fires on. " +
        "These tiers decide the colour of the fleet cards, the Overview tab, the Daily Health Calendar and get_fleet_overview, so set them to match the blocking alerts' own " +
        "thresholds (blocking.count_threshold and blocking.wait_threshold_seconds). get_alert_settings reports blocking_band_unit: waits_per_hour (SQL Server) and blocking_band_unit_postgres: captures_per_hour_at_1_minute_cadence (PostgreSQL), read-only labels that update_alert_settings accepts and ignores. " +
        "Unlike the deadlock tiers, each blocking pair must keep critical at or above warn (the snapshot pair only when both are above 0), and a write that would leave it below is refused. " +
        "file_growth.rise_mb is megabytes per HOUR averaged over file_growth.lookback_minutes (a rate, the same 10240 is 10 GB/hr on any lookback; the engine scales it to the window, or to the time between the two sizes when longer), so shortening the lookback does not tighten the rise gate and lengthening it does not loosen it; only the rate does. " +
        "Two keys govern the PostgreSQL versions of the two count alerts and are NOT the same numbers as their SQL Server neighbours: deadlocks.pg_count_threshold and blocking.pg_count_threshold, both accepting 1 upward. They sit inside those groups rather than a section of their own so both engines' figures are visible together, but tuning deadlocks.count_threshold does NOT move the PostgreSQL gate and tuning deadlocks.pg_count_threshold does NOT move the SQL Server one. The enabled switch in each group DOES govern both engines. They are separate because the two engines count with different instruments - SQL Server's figure is captured deadlock graphs, the PostgreSQL one is deadlocks parsed from the server log (get_pg_deadlocks) - and an operator tuning one should not silently move the other. Both engines' fleet cards now band deadlocks through the SAME health_bands.deadlock_warn_per_hour tiers (the PostgreSQL card differences the server's own pg_stat_database.deadlocks counter over the window), so the move - raising a fire gate to meet the band's Warning bar so a page and an amber dot describe the same server - is available on either knob. On the blocking side the SQL Server count is engine-recorded blocked-process reports and the PostgreSQL one is distinct root blockers in a periodic SAMPLE of pg_stat_activity. Both PostgreSQL keys are ignored on a store with no PostgreSQL targets. " +
        "The fleet_sweep group is NOT an alert family and the alerts_enabled master switch does not govern it: " +
        "fleet_sweep.enabled turns the scheduled whole-fleet sweep report on or off, and " +
        "fleet_sweep.interval_minutes (15\u20131440, default 60) is its cadence. Sweeps deliberately keep running " +
        "under alerts_enabled: false (that is when they carry the would-have-paged ledger), so muting the " +
        "fleet does not blind the report surface. " +
        "delivery.send_resolutions takes any of slack, teams, webhook and email as true or false: whether that channel " +
        "also sends the message that an alert has cleared, to the destinations its fire reached. " +
        "For silencing ONE recurring signature for a " +
        "long stretch, use create_mute_rule instead of a long delivery cooldown: a mute is scoped, expires, is " +
        "listed by get_mute_rules, and still logs the alert, where the cooldown is global to every fingerprint " +
        "on every server and no tool reports what it suppressed. SMTP/webhook delivery credentials are managed " +
        "separately and cannot be set here " +
        ": configure them in the standalone Darling Viewer app's Settings window (Notifications section), which " +
        "connects to this store (including remotely, not just localhost) rather than requiring desktop access to " +
        "this specific box. " +
        "poison_wait.threshold_ms is RETIRED: the Poison Wait alert grades accumulated wait over a ten-minute window, " +
        "so this value is accepted and stored for round-trip compatibility but consulted by nothing, setting it returns " +
        "status updated with a warnings entry saying so, and does not change when the alert fires. poison_wait.enabled still governs the alert. " +
        "runnable_queue.enabled switches the Runnable Queue alert; runnable_queue.warning_per_scheduler (at least 1, default 8) and " +
        "runnable_queue.critical_per_scheduler (default 16) are runnable tasks per scheduler, averaged over the collections of the last 5 minutes when there are at least 3, otherwise over the newest 3 if all fall in the last 10 minutes (or in 4 times the gap between cpu_scheduler_stats collections when that is longer, so the Low-Impact preset's 5-minute collection still evaluates), and Critical may never sit below Warning: " +
        "a body that sends both bars in the wrong order, or one bar that would cross the stored other, writes nothing and returns status invalid. " +
        "client_timeouts.enabled switches the Client Timeouts alert (ON by default); client_timeouts.warning_per_minute (at least 1, default 10) and " +
        "client_timeouts.critical_per_minute (default 60) are the FLOORS of its bars, client attentions per minute over the attention collector's last runs (about 3 minutes), and Critical may never sit below Warning: " +
        "the same two-bars rule as runnable_queue, with the same status invalid and nothing written. client_timeouts.warning_multiple (at least 1, default 3) and client_timeouts.critical_multiple (default 10) " +
        "scale each server's own baseline (the p99.9 of its 3-minute average attention rate over the last 7 days): the Warning bar is the higher of the Warning floor and warning_multiple x baseline, the Critical bar the higher of the " +
        "Critical floor and critical_multiple x baseline, and a server with under a day of capture is graded on the floors alone. The multiples follow the same order rule. " +
        "wait_pileup.enabled switches the Wait Pile-up alert (OFF by default); wait_pileup.warning_requests (at least 1, default 10) and wait_pileup.critical_requests (default 20) are active requests " +
        "waiting on one wait type in EVERY query_snapshots collection of the last wait_pileup.window_minutes (3 to 60, default 5); Critical may never sit below Warning, the same two-bars rule as runnable_queue. " +
        "report_failure.enabled switches the Report Failure alert (OFF by default), a report server (SSRS / Power BI Report Server) execution whose status is not rsSuccess, read from the ssrs_execution_log collector (also off by default); " +
        "report_failure.lookback_minutes (1 to 1440, default 60) leaves out a failure that ended longer ago than that when it was collected, so keep it above the collector's interval. " +
        "agent_alert_fired.enabled switches the Agent Alert Fired alert (OFF by default), an enabled SQL Server Agent alert whose occurrence count rose since the last agent_alerts capture, with or without an operator. " +
        "daily_report is the scheduled Daily Health Report (off by default): enabled, send_at (a local time of day written HH:mm, default 07:00), time_zone (an IANA id the service host knows, for example America/New_York; null is the host's own zone) " +
        "and title (up to 100 characters; null is \"Daily Health Report\"). A bad time, an unknown zone or a blank title is refused and nothing is written. " +
        "analysis.uncorroborated_route is WRITABLE: 'digest' or 'page' (case-insensitive; stored lower-case) writes " +
        "config_alert_settings.analysis_uncorroborated_route, which the running service reads OVER darling.json's analysis.uncorroboratedRoute " +
        "from its next collection sweep and consults on the next scheduled-analysis delivery, no restart, no file edit; null CLEARS the column " +
        "so the file governs again (get_alert_settings then reports uncorroborated_route_source 'file'); any other value is refused and nothing " +
        "is written. Handing a whole get_alert_settings payload back writes the EFFECTIVE route it reported into the store, so a value the file " +
        "had been supplying becomes the store's from then on: the response carries a warnings entry when the echoed uncorroborated_route_source " +
        "was 'file' or 'default', and uncorroborated_route_source / uncorroborated_route_note themselves are read-only companions, accepted and " +
        "ignored on the way in. A corroborated finding pages under either route. " +
        "long_running_query.excluded_program_name_prefixes and long_running_query.excluded_logins are the two arrays of the " +
        "Long-Running Query alert's OPT-OUT knob: a session whose program_name STARTS WITH a prefix in the first, or whose login_name " +
        "IS an entry of the second (both case-insensitive, no wildcard grammar, a * is a character), is NOT EVALUATED by that " +
        "alert (never read into the decision, never counted, never fingerprinted), which is not a mute (a mute silences a fire " +
        "already decided; use create_mute_rule for that). Entries are trimmed, blanks and case-insensitive duplicates dropped. " +
        "Pass the FULL list each time: it replaces, like excluded_databases; an EMPTY array clears that arm and is honoured (the " +
        "shipped values are DEFAULTS from a 7-day production read, the SQL Agent job-step prefix and the two NT AUTHORITY service " +
        "logins; the application's admin login is deliberately not one, because it also runs real ad-hoc long-runners). The fired " +
        "card's Excluded Count item, split by arm, shows the knob working. " +
        "excluded_databases is the shared list of databases the alerts skip, a name or a pattern (* matches any run of characters, so archive_* skips every database whose name starts with archive_.) with no other wildcard. " +
        "excluded_volumes is the Volume Free Space alert's fleet-wide list of mount points to ignore (for example [\"S:\\\\\", \"/mnt/scratch\"]): " +
        "the whole mount point, any case, a trailing \\ or / on either side ignored, never a prefix match. Excluded volumes are dropped before " +
        "the breach test, so the worst volume, the severity and the card come from the volumes that remain, and a server whose only low volumes " +
        "are excluded resolves. Pass the FULL list each time; an EMPTY array clears it. " +
        "Returns {status:\"updated\", updated_fields:[...] (the delivery cooldown is named delivery.cooldown_minutes, as in the call and get_alert_settings), warnings:[...], settings:{...}, previous:{...}, undo} with the full new settings (previous holds the sent fields as they were, in the same nested shape, and undo is the update_alert_settings call that sets them back; an analysis.uncorroborated_route the file or the default was deciding comes back as null, which clears the store column again; warnings is " +
        "empty unless a stored-but-unconsulted field was sent, or a round-trip moved the route knob's source from the file to the store), or " +
        "{status:\"unavailable\"} when the settings row has not been seeded yet.")]
    public static async Task<string> UpdateAlertSettings(
        NpgsqlDataSource postgres,
        [Description("A JSON object with ONLY the alert-settings fields to change, in the nested shape get_alert_settings returns (e.g. {\"cpu\":{\"threshold_percent\":90},\"blocking\":{\"enabled\":false},\"cooldown_minutes\":10}).")] string settings_json)
    {
        try
        {
            JsonNode? root;
            try
            {
                root = JsonNode.Parse(settings_json);
            }
            catch (JsonException ex)
            {
                return Outcome("invalid", JsonParseError.Describe("settings_json", ex));
            }

            if (root is not JsonObject body)
            {
                return Outcome("invalid", "settings_json must be a JSON object of the fields to change (see get_alert_settings for the shape).");
            }

            var (updates, error, warnings) = BuildAlertSettingsUpdate(body);
            if (error != null)
            {
                return Outcome("invalid", error);
            }

            if (updates.Count == 0)
            {
                return Outcome("invalid", "No known alert-settings fields were provided. Send fields in the shape get_alert_settings returns (e.g. {\"cpu\":{\"threshold_percent\":90}}).");
            }

            /* Only the provided columns are written. Column names are this method's compile-time constants (never
               the caller's input), so interpolating them into the SET list is injection-safe; every VALUE is a
               bound parameter. The single-row config_version self-bump is left to the config-table trigger.

               ONE STATEMENT PER TABLE, in ONE transaction (#3314): the delivery cooldown lives on
               config_notification while every other knob is on config_alert_settings, and a partial update is
               the worst outcome available here -- the caller is told "updated" and the re-read below reports a
               merged state that half-landed, with no indication which half. The statement order is FIXED
               rather than the grouping's hash order, so two concurrent tools can never take the two singleton
               rows in opposite orders. Both tables carry a bump trigger, so either statement alone is enough
               to make the service reload.

               NEITHER statement touches modified_at, matching what this tool has always done to
               config_alert_settings. Both Viewer upserts do bump it, and the asymmetry is deliberate: nothing
               reads modified_at -- it is in no viewer projection, no payload and no decision -- and bumping it
               on config_notification would mean granting mcp UPDATE on a SECOND column of a table holding
               bearer secrets, to maintain a value with no reader. */
            await using var connection = await postgres.OpenConnectionAsync();
            await using var transaction = await connection.BeginTransactionAsync();

            /* #6403: the settings as they stand before the write, read INSIDE this transaction after the rows it updates are locked
               (fixed table order, the same as the writes below), so `previous` is exactly what the write replaced: a concurrent
               update_alert_settings waits on the lock rather than landing between this read and the UPDATE. A read in its own
               transaction before this one would not hold that. */
            foreach (var table in WritableTables)
            {
                if (!updates.Any(u => string.Equals(u.Table, table, StringComparison.Ordinal)))
                {
                    continue;
                }

                var lockSql = $"SELECT id FROM {table} WHERE id = 1 FOR UPDATE";
                await using var lockCommand = new NpgsqlCommand(lockSql, connection) { Transaction = transaction };
                lockCommand.CommandTimeout = McpCommandDeadlines.ReadSeconds;
                await lockCommand.ExecuteScalarAsync();
            }

            var (settingsBefore, cooldownBefore) = await DarlingAlertReader.GetAlertConfigurationAsync(connection, transaction);
            var previous = settingsBefore is null || cooldownBefore is null
                ? new JsonObject()
                : AlertSettingsPreviousFields(
                    JsonSerializer.SerializeToNode(BuildAlertSettingsPayload(settingsBefore, cooldownBefore), McpHelpers.JsonOptions),
                    updates);

            foreach (var table in WritableTables)
            {
                var forTable = updates.Where(u => string.Equals(u.Table, table, StringComparison.Ordinal)).ToList();
                if (forTable.Count == 0)
                {
                    continue;
                }

                var setClause = string.Join(", ", forTable.Select((u, i) => $"{u.Column} = ${i + 1}"));
                /* Constructed two-arg on the store connection with the transaction ASSIGNED, not passed as a
                   third ctor argument. McpReadCommandTimeoutTests classifies every command on this surface as
                   addressing the store or a monitored TARGET, and the three-arg
                   new NpgsqlCommand(sql, connection, transaction) form is the monitored-target shape (the
                   HypoPG experiment's, bounded by a server-side SET LOCAL rather than by McpCommandDeadlines).
                   Widening that allowlist to admit a transaction would have let a real target command take a
                   store bound, so the store command takes the shape the guard already recognises. The SQL is
                   hoisted to a local for the same reason: the recognised form's first argument is an
                   identifier. */
                var sql = $"UPDATE {table} SET {setClause} WHERE id = 1";
                await using var command = new NpgsqlCommand(sql, connection) { Transaction = transaction };
                command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
                foreach (var target in forTable)
                {
                    command.Parameters.Add(target.Param);
                }

                if (await command.ExecuteNonQueryAsync() == 0)
                {
                    /* Rolled back by the transaction's disposal on the early return -- nothing this call
                       provided is left applied, so the reported failure and the store agree. */
                    return Outcome("unavailable",
                        $"No {table} row is present in the store yet (id = 1). The service seeds it on startup (or the Viewer's Settings window writes it); until then there is nothing to update.");
                }
            }

            /* #5641: a lone Runnable Queue bar must not cross the stored other one (Critical never below Warning). Read
               back inside the write transaction, after the UPDATE, so the comparison is over the row that would commit;
               returning here disposes the transaction without committing, so nothing this call sent is left applied. */
            if (updates.Any(u => u.Column == RunnableQueueWarningColumn || u.Column == RunnableQueueCriticalColumn))
            {
                const string barsSql = "SELECT runnable_queue_warning_per_scheduler, runnable_queue_critical_per_scheduler FROM config_alert_settings WHERE id = 1";
                await using var barsCommand = new NpgsqlCommand(barsSql, connection) { Transaction = transaction };
                barsCommand.CommandTimeout = McpCommandDeadlines.ReadSeconds;
                await using var barsReader = await barsCommand.ExecuteReaderAsync();
                if (await barsReader.ReadAsync() && barsReader.GetInt32(1) < barsReader.GetInt32(0))
                {
                    return Outcome("invalid", RunnableQueueBarsOrderMessage
                        + $" (stored after this write: Warning {barsReader.GetInt32(0)}, Critical {barsReader.GetInt32(1)}; nothing was written.)");
                }
            }

            /* #10153: the same lone-bar rule for the Wait Pile-up bars. */
            if (updates.Any(u => u.Column == WaitPileupWarningColumn || u.Column == WaitPileupCriticalColumn))
            {
                const string pileupBarsSql = "SELECT wait_pileup_warning_requests, wait_pileup_critical_requests FROM config_alert_settings WHERE id = 1";
                await using var pileupBarsCommand = new NpgsqlCommand(pileupBarsSql, connection) { Transaction = transaction };
                pileupBarsCommand.CommandTimeout = McpCommandDeadlines.ReadSeconds;
                await using var pileupBarsReader = await pileupBarsCommand.ExecuteReaderAsync();
                if (await pileupBarsReader.ReadAsync() && pileupBarsReader.GetInt32(1) < pileupBarsReader.GetInt32(0))
                {
                    return Outcome("invalid", WaitPileupBarsOrderMessage
                        + $" (stored after this write: Warning {pileupBarsReader.GetInt32(0)}, Critical {pileupBarsReader.GetInt32(1)}; nothing was written.)");
                }
            }

            /* #6927: the same lone-bar rule for the two blocking band pairs. */
            if (updates.Any(u => u.Column is BlockingWarnPerHourColumn or BlockingCriticalPerHourColumn or BlockingWarnWaitColumn or BlockingCriticalWaitColumn or BlockingWarnSnapshotColumn or BlockingCriticalSnapshotColumn))
            {
                const string blockingBandSql = "SELECT blocking_warn_per_hour, blocking_critical_per_hour, blocking_warn_wait_seconds, blocking_critical_wait_seconds, blocking_warn_snapshot_wait_seconds, blocking_critical_snapshot_wait_seconds FROM config_alert_settings WHERE id = 1";
                await using var blockingBandCommand = new NpgsqlCommand(blockingBandSql, connection) { Transaction = transaction };
                blockingBandCommand.CommandTimeout = McpCommandDeadlines.ReadSeconds;
                await using var blockingBandReader = await blockingBandCommand.ExecuteReaderAsync();
                if (await blockingBandReader.ReadAsync())
                {
                    if (blockingBandReader.GetDouble(1) < blockingBandReader.GetDouble(0))
                    {
                        return Outcome("invalid", BlockingRateBarsOrderMessage
                            + $" (stored after this write: warn {blockingBandReader.GetDouble(0).ToString("0.###", CultureInfo.InvariantCulture)}, critical {blockingBandReader.GetDouble(1).ToString("0.###", CultureInfo.InvariantCulture)}; nothing was written.)");
                    }

                    if (blockingBandReader.GetDouble(3) < blockingBandReader.GetDouble(2))
                    {
                        return Outcome("invalid", BlockingWaitBarsOrderMessage
                            + $" (stored after this write: warn {blockingBandReader.GetDouble(2).ToString("0.###", CultureInfo.InvariantCulture)}, critical {blockingBandReader.GetDouble(3).ToString("0.###", CultureInfo.InvariantCulture)}; nothing was written.)");
                    }

                    /* #7028: the snapshot pair, where 0 means off, so the order only binds when both are above 0. */
                    if (blockingBandReader.GetDouble(4) > 0 && blockingBandReader.GetDouble(5) > 0
                        && blockingBandReader.GetDouble(5) < blockingBandReader.GetDouble(4))
                    {
                        return Outcome("invalid", BlockingSnapshotBarsOrderMessage
                            + $" (stored after this write: warn {blockingBandReader.GetDouble(4).ToString("0.###", CultureInfo.InvariantCulture)}, critical {blockingBandReader.GetDouble(5).ToString("0.###", CultureInfo.InvariantCulture)}; nothing was written.)");
                    }
                }
            }

            /* #5640: the same lone-bar rule for the Client Timeouts pair. */
            if (updates.Any(u => u.Column == ClientTimeoutsWarningColumn || u.Column == ClientTimeoutsCriticalColumn))
            {
                const string timeoutBarsSql = "SELECT client_timeouts_warning_per_minute, client_timeouts_critical_per_minute FROM config_alert_settings WHERE id = 1";
                await using var timeoutBarsCommand = new NpgsqlCommand(timeoutBarsSql, connection) { Transaction = transaction };
                timeoutBarsCommand.CommandTimeout = McpCommandDeadlines.ReadSeconds;
                await using var timeoutBarsReader = await timeoutBarsCommand.ExecuteReaderAsync();
                if (await timeoutBarsReader.ReadAsync() && timeoutBarsReader.GetInt32(1) < timeoutBarsReader.GetInt32(0))
                {
                    return Outcome("invalid", ClientTimeoutsBarsOrderMessage
                        + $" (stored after this write: Warning {timeoutBarsReader.GetInt32(0)}, Critical {timeoutBarsReader.GetInt32(1)}; nothing was written.)");
                }
            }

            /* #5736: the same lone-multiple rule for the Client Timeouts multiples. */
            if (updates.Any(u => u.Column == ClientTimeoutsWarningMultipleColumn || u.Column == ClientTimeoutsCriticalMultipleColumn))
            {
                const string timeoutMultiplesSql = "SELECT client_timeouts_warning_multiple, client_timeouts_critical_multiple FROM config_alert_settings WHERE id = 1";
                await using var timeoutMultiplesCommand = new NpgsqlCommand(timeoutMultiplesSql, connection) { Transaction = transaction };
                timeoutMultiplesCommand.CommandTimeout = McpCommandDeadlines.ReadSeconds;
                await using var timeoutMultiplesReader = await timeoutMultiplesCommand.ExecuteReaderAsync();
                if (await timeoutMultiplesReader.ReadAsync() && timeoutMultiplesReader.GetInt32(1) < timeoutMultiplesReader.GetInt32(0))
                {
                    return Outcome("invalid", ClientTimeoutsMultiplesOrderMessage
                        + $" (stored after this write: Warning {timeoutMultiplesReader.GetInt32(0)}, Critical {timeoutMultiplesReader.GetInt32(1)}; nothing was written.)");
                }
            }

            /* #12944: the same lone-value rule for the identity capacity percentages. */
            if (updates.Any(u => u.Column == IdentityWarningColumn || u.Column == IdentityCriticalColumn))
            {
                const string identitySql = "SELECT identity_capacity_warning_percent, identity_capacity_critical_percent FROM config_alert_settings WHERE id = 1";
                await using var identityCommand = new NpgsqlCommand(identitySql, connection) { Transaction = transaction };
                identityCommand.CommandTimeout = McpCommandDeadlines.ReadSeconds;
                await using var identityReader = await identityCommand.ExecuteReaderAsync();
                if (await identityReader.ReadAsync() && identityReader.GetInt32(1) < identityReader.GetInt32(0))
                {
                    return Outcome("invalid", IdentityCapacityOrderMessage
                        + $" (stored after this write: Warning {identityReader.GetInt32(0)}, Critical {identityReader.GetInt32(1)}; nothing was written.)");
                }
            }

            await transaction.CommitAsync();
            await connection.CloseAsync(); // #13139: the re-read takes its own connection

            /* Re-read so the caller sees the authoritative merged state — the write fired the config-table trigger
               that self-bumps config_version, so the running service reloads this within one sweep. ONE snapshot
               across both tables, for the reason get_alert_settings uses one: "authoritative merged state" is
               a claim a pair of independent reads cannot keep. */
            var (reread, rereadCooldown) = await DarlingAlertReader.GetAlertConfigurationAsync(postgres);
            return JsonSerializer.Serialize(new
            {
                status = "updated",
                /* Bare column names, unqualified, even though two tables are now in play: this array is a
                   consumer API and qualifying the existing entries would redefine every one of them. No
                   writable column name appears on both tables, so a bare name is still unambiguous --
                   asserted, not assumed, by WritableColumnNames_DoNotCollideAcrossTheTwoTables. The one
                   exception is the cooldown, reported as delivery.cooldown_minutes (#6455): that is the name
                   DeliveryCooldownColumn's doc and Darling/README.md already gave it, so the code was the part
                   that was wrong. */
                updated_fields = updates.Select(u => UpdatedFieldName(u.Column)).ToArray(),
                /* #3653: always present, usually empty — a caller branching on it should not have to probe
                   for the key. Non-empty only when a field was written that nothing consults (today:
                   poison_wait.threshold_ms); the field IS in updated_fields, because it was updated. */
                warnings = warnings.ToArray(),
                settings = reread is null || rereadCooldown is null ? null : BuildAlertSettingsPayload(reread, rereadCooldown),
                previous,
                undo = UndoCall("update_alert_settings", new { settings_json = previous.ToJsonString() }),
            }, McpHelpers.JsonOptions);
        }
        catch (Exception ex)
        {
            return McpHelpers.FormatError("update_alert_settings", ex);
        }
    }

    /// <summary>
    /// The fields an update_alert_settings call sent, as the settings held them before it (#6403), in the nested shape get_alert_settings
    /// returns, so the object is the whole of what the undo sends. A field with no place in the read shape is left out. The uncorroborated
    /// route reads as the store's value only when the store decided it. Otherwise the previous is null, which clears the store column so
    /// the file governs as before.
    /// </summary>
    private static JsonObject AlertSettingsPreviousFields(JsonNode? beforePayload, IEnumerable<UpdateTarget> updates)
    {
        var previous = new JsonObject();
        if (beforePayload is not JsonObject root)
        {
            return previous;
        }

        foreach (var update in updates)
        {
            var path = (update.Field == DeliveryCooldownColumn ? "delivery.cooldown_minutes" : update.Field).Split('.');
            JsonNode? value = root;
            foreach (var segment in path)
            {
                if (value is not JsonObject obj || !obj.TryGetPropertyValue(segment, out value))
                {
                    value = null;
                    goto next;
                }
            }

            if (update.Field == "analysis.uncorroborated_route"
                && !string.Equals((root["analysis"] as JsonObject)?["uncorroborated_route_source"]?.GetValue<string>(), DarlingAlertSettings.RouteSourceStore, StringComparison.Ordinal))
            {
                value = null;
            }

            var target = previous;
            for (var i = 0; i < path.Length - 1; i++)
            {
                if (target[path[i]] is not JsonObject child)
                {
                    child = new JsonObject();
                    target[path[i]] = child;
                }

                target = child;
            }

            target[path[^1]] = value?.DeepClone();
            next:;
        }

        return previous;
    }

    private const string RunnableQueueWarningColumn = "runnable_queue_warning_per_scheduler";
    private const string RunnableQueueCriticalColumn = "runnable_queue_critical_per_scheduler";
    private const string IdentityWarningColumn = "identity_capacity_warning_percent";
    private const string IdentityCriticalColumn = "identity_capacity_critical_percent";
    private const string IdentityCapacityOrderMessage =
        "'identity_capacity.critical_percent' must not be lower than 'identity_capacity.warning_percent' (the Critical bar can never sit below the Warning bar).";
    private const string ClientTimeoutsWarningColumn = "client_timeouts_warning_per_minute";
    private const string ClientTimeoutsCriticalColumn = "client_timeouts_critical_per_minute";
    private const string ClientTimeoutsWarningMultipleColumn = "client_timeouts_warning_multiple";
    private const string ClientTimeoutsCriticalMultipleColumn = "client_timeouts_critical_multiple";
    private const string ClientTimeoutsMultiplesOrderMessage =
        "'client_timeouts.critical_multiple' must not be lower than 'client_timeouts.warning_multiple' (the Critical bar can never sit below the Warning bar).";
    private const string ClientTimeoutsBarsOrderMessage =
        "'client_timeouts.critical_per_minute' must not be lower than 'client_timeouts.warning_per_minute' (the Critical bar can never sit below the Warning bar).";
    private const string BlockingWarnPerHourColumn = "blocking_warn_per_hour";
    private const string BlockingCriticalPerHourColumn = "blocking_critical_per_hour";
    private const string BlockingWarnWaitColumn = "blocking_warn_wait_seconds";
    private const string BlockingCriticalWaitColumn = "blocking_critical_wait_seconds";
    private const string BlockingWarnSnapshotColumn = "blocking_warn_snapshot_wait_seconds";
    private const string BlockingCriticalSnapshotColumn = "blocking_critical_snapshot_wait_seconds";
    private const string BlockingSnapshotBarsOrderMessage =
        "'health_bands.blocking_critical_snapshot_wait_seconds' must not be lower than 'health_bands.blocking_warn_snapshot_wait_seconds' when both are above 0 (the Critical bar can never sit below the Warning bar; 0 turns a tier off).";
    private const string BlockingRateBarsOrderMessage =
        "'health_bands.blocking_critical_per_hour' must not be lower than 'health_bands.blocking_warn_per_hour' (the Critical bar can never sit below the Warning bar).";
    private const string BlockingWaitBarsOrderMessage =
        "'health_bands.blocking_critical_wait_seconds' must not be lower than 'health_bands.blocking_warn_wait_seconds' (the Critical bar can never sit below the Warning bar).";
    private const string RunnableQueueBarsOrderMessage =
        "'runnable_queue.critical_per_scheduler' must not be lower than 'runnable_queue.warning_per_scheduler' (the Critical bar can never sit below the Warning bar).";
    private const string WaitPileupWarningColumn = "wait_pileup_warning_requests";
    private const string WaitPileupCriticalColumn = "wait_pileup_critical_requests";
    private const string WaitPileupBarsOrderMessage =
        "'wait_pileup.critical_requests' must not be lower than 'wait_pileup.warning_requests' (the Critical bar can never sit below the Warning bar).";

    internal const string AlertSettingsTable = "config_alert_settings";
    internal const string NotificationTable = "config_notification";

    /// <summary>The delivery cooldown's stored column name — the wire alias as well as the column, which is
    /// the whole point of keeping it: <c>delivery.cooldown_minutes</c> is what the tool reports, and this is
    /// what every existing config file, Settings window and hand-written UPDATE already calls it.</summary>
    internal const string DeliveryCooldownColumn = "email_cooldown_minutes";

    /// <summary>
    /// The name update_alert_settings reports a written column under (#6455). The delivery cooldown is stored as
    /// <c>email_cooldown_minutes</c> but read as <c>delivery.cooldown_minutes</c>, so the answer uses that name. Other columns keep their own.
    /// </summary>
    internal static string UpdatedFieldName(string column) =>
        column == DeliveryCooldownColumn ? "delivery.cooldown_minutes" : column;

    /// <summary>
    /// Parses a partial alert-settings update (get_alert_settings' nested shape) into ordered (column, parameter) pairs, checked against
    /// the Viewer's Settings window ranges. A bad value or unknown field returns <c>Error</c> and writes nothing. Column names are
    /// compile-time constants, so interpolating them into SET is injection-safe.
    /// <para><c>Warnings</c> (#3653) flag an inert field, <c>poison_wait.threshold_ms</c> (#3593): it is stored and reported, since
    /// refusing it would break the round-trip the tool description asks of callers.</para>
    /// </summary>
    private static (List<UpdateTarget> Updates, string? Error, List<string> Warnings) BuildAlertSettingsUpdate(JsonObject body)
    {
        var updates = new List<UpdateTarget>();
        var warnings = new List<string>();
        string? error = null;

        void AddBool(string column, JsonNode? node, string field, string table = AlertSettingsTable)
        {
            if (error != null) return;
            if (node is JsonValue v && v.TryGetValue<bool>(out var b))
                updates.Add(new UpdateTarget(table, column, field, new NpgsqlParameter<bool> { TypedValue = b }));
            else
                error = $"'{field}' must be true or false.";
        }

        /* `table` defaults to the settings row because all but one column lives there; the delivery
           cooldown passes NotificationTable. Routing rather than a second parser so every field still
           validates through one set of adders and one first-error rule. */
        void AddInt(string column, JsonNode? node, string field, int min, int max, string table = AlertSettingsTable)
        {
            if (error != null) return;
            if (node is JsonValue v && v.TryGetValue<int>(out var i))
            {
                if (i < min || i > max)
                    error = $"'{field}' must be an integer between {min} and {max}.";
                else
                    updates.Add(new UpdateTarget(table, column, field, new NpgsqlParameter<int> { TypedValue = i }));
            }
            else
            {
                error = $"'{field}' must be an integer between {min} and {max}.";
            }
        }

        /* ag_redo_queue_alert_kb is the one bigint on this row, and DarlingAlertSettings clamps it in
           long arithmetic. Binding it through AddInt would work today only because the ceiling happens to
           fit in an int; typing it here means a raised ceiling stays writable instead of silently
           rejecting every value above int.MaxValue as "not an integer". */
        void AddLong(string column, JsonNode? node, string field, long min, long max)
        {
            if (error != null) return;
            if (node is JsonValue v && v.TryGetValue<long>(out var l))
            {
                if (l < min || l > max)
                    error = $"'{field}' must be an integer between {min} and {max}.";
                else
                    updates.Add(new UpdateTarget(AlertSettingsTable, column, field, new NpgsqlParameter<long> { TypedValue = l }));
            }
            else
            {
                error = $"'{field}' must be an integer between {min} and {max}.";
            }
        }

        void AddDouble(string column, JsonNode? node, string field, double min, double max)
        {
            if (error != null) return;
            if (node is JsonValue v && v.TryGetValue<double>(out var d))
            {
                if (d < min || d > max)
                    error = $"'{field}' must be a number between {min.ToString("0.0", CultureInfo.InvariantCulture)} and {max.ToString("0.0", CultureInfo.InvariantCulture)}.";
                else
                    updates.Add(new UpdateTarget(AlertSettingsTable, column, field, new NpgsqlParameter<double> { TypedValue = d }));
            }
            else
            {
                error = $"'{field}' must be a number between {min.ToString("0.0", CultureInfo.InvariantCulture)} and {max.ToString("0.0", CultureInfo.InvariantCulture)}.";
            }
        }

        /* #7028: a bar where 0 means the tier is off. Anything between 0 and the floor is refused, because the band's clamp would
           rewrite it to the floor and the setting would not stick. */
        void AddOptionalDouble(string column, JsonNode? node, string field, double min, double max)
        {
            if (error != null) return;
            if (node is JsonValue v && v.TryGetValue<double>(out var d) && (d == 0 || (d >= min && d <= max)))
            {
                updates.Add(new UpdateTarget(AlertSettingsTable, column, field, new NpgsqlParameter<double> { TypedValue = d }));
            }
            else
            {
                error = $"'{field}' must be 0 (that tier is off) or a number between {min.ToString("0.0", CultureInfo.InvariantCulture)} and {max.ToString("0.0", CultureInfo.InvariantCulture)}.";
            }
        }

        void AddEnum(string column, JsonNode? node, string field, params string[] allowed)
        {
            if (error != null) return;
            if (node is JsonValue v && v.TryGetValue<string>(out var s))
            {
                var match = allowed.FirstOrDefault(a => string.Equals(a, s, StringComparison.OrdinalIgnoreCase));
                if (match == null)
                    error = $"'{field}' must be one of: {string.Join(", ", allowed)}.";
                else
                    updates.Add(new UpdateTarget(AlertSettingsTable, column, field, new NpgsqlParameter<string> { TypedValue = match }));
            }
            else
            {
                error = $"'{field}' must be one of: {string.Join(", ", allowed)}.";
            }
        }

        void AddStringArray(string column, JsonNode? node, string field, Func<IEnumerable<string>, IReadOnlyList<string>>? normalize = null, Func<IEnumerable<string>, string?>? refuse = null)
        {
            if (error != null) return;
            if (node is JsonArray arr)
            {
                var array = new List<string>();
                foreach (var el in arr)
                {
                    if (el is JsonValue ev && ev.TryGetValue<string>(out var s))
                    {
                        array.Add(s);
                    }
                    else
                    {
                        error = $"'{field}' must be an array of strings.";
                        return;
                    }
                }

                /* #6098 input checks: an optional per-field refusal runs before the normaliser, so input the normaliser
                   would drop or cut off (a comma, a control character, too long, too many) is refused with the tool's
                   ordinary invalid answer and nothing is written, instead of the caller finding out later. */
                if (refuse?.Invoke(array) is { } refusal)
                {
                    error = refusal;
                    return;
                }

                /* #3653 (A5, Q5): an optional per-field normaliser, so a list whose meaning has a stated canonical
                   form (the Long-Running Query opt-out patterns) is stored in that form; excluded_databases keeps
                   its raw spelling, as it always has, and gains only the #6098 bounds. */
                var stored = normalize is null ? array.ToArray() : normalize(array).ToArray();
                updates.Add(new UpdateTarget(AlertSettingsTable, column, field,
                    new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = stored }));
            }
            else
            {
                error = $"'{field}' must be an array of strings.";
            }
        }

        /* #3712 (V137): the route knob's TRI-STATE column, the one nullable text on this row. 'digest' / 'page'
           (case-insensitive) is stored in the canonical lower-case wire spelling (FindingRouting.RouteText) --
           the form the V137 CHECK admits and the form every reader compares against, so a 'Page' typed here
           is not a value no reader wrote. An explicit JSON null is a VALUE, not an omission: it writes SQL
           NULL, which is "hand the decision back to darling.json's analysis.uncorroboratedRoute" -- the third
           state, and the only way to reach it once a route has been stored. Anything else is refused by the
           tool's ordinary invalid arm (400-class on the web surface, #3739) with the three accepted spellings
           named: a route has no clamp, so there is no "nearest valid value" to store instead, and the CHECK
           would have refused it at the store anyway -- better to say so here than to surface a 23514. */
        void AddNullableRoute(string column, JsonNode? node, string field)
        {
            if (error != null) return;
            if (node is null)
            {
                updates.Add(new UpdateTarget(AlertSettingsTable, column, field,
                    new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = DBNull.Value }));
                return;
            }

            if (node is JsonValue v && v.TryGetValue<string>(out var text) && FindingRouting.TryParseRoute(text) is { } route)
            {
                updates.Add(new UpdateTarget(AlertSettingsTable, column, field, new NpgsqlParameter<string> { TypedValue = FindingRouting.RouteText(route) }));
                return;
            }

            error = $"'{field}' must be '{FindingRouting.DigestText}', '{FindingRouting.PageText}', or null (null clears the store column so darling.json's analysis.uncorroboratedRoute governs again).";
        }

        /* #7041: the Daily Health Report's send time, a local time of day as HH:mm. */
        void AddSendAt(string column, JsonNode? node, string field)
        {
            if (error != null) return;
            if (node is JsonValue v && v.TryGetValue<string>(out var text)
                && Reports.DailyHealthReportSettings.TryParseSendAt(text, out var sendAt))
            {
                updates.Add(new UpdateTarget(AlertSettingsTable, column, field,
                    new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Time, Value = sendAt.ToTimeSpan() }));
                return;
            }

            error = $"'{field}' must be a time of day written HH:mm, for example \"07:00\".";
        }

        /* #7041: the report's time zone. null clears the column (the service host's zone); anything else must be an id the host resolves. */
        void AddNullableZone(string column, JsonNode? node, string field)
        {
            if (error != null) return;
            if (node is null)
            {
                updates.Add(new UpdateTarget(AlertSettingsTable, column, field,
                    new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = DBNull.Value }));
                return;
            }

            if (node is JsonValue v && v.TryGetValue<string>(out var text)
                && !string.IsNullOrWhiteSpace(text) && Reports.DailyHealthReportSettings.TryResolveZone(text, out _))
            {
                updates.Add(new UpdateTarget(AlertSettingsTable, column, field, new NpgsqlParameter<string> { TypedValue = text.Trim() }));
                return;
            }

            error = $"'{field}' must be a time zone id this host knows (an IANA id such as \"America/New_York\"), or null for the service host's zone.";
        }

        /* #7041: the report's title. null clears the column (the shipped title); anything else is checked for length and control characters. */
        void AddNullableTitle(string column, JsonNode? node, string field)
        {
            if (error != null) return;
            if (node is null)
            {
                updates.Add(new UpdateTarget(AlertSettingsTable, column, field,
                    new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = DBNull.Value }));
                return;
            }

            if (node is JsonValue v && v.TryGetValue<string>(out var text))
            {
                if (Reports.DailyHealthReportSettings.TryValidateTitle(text, out var titleError))
                {
                    updates.Add(new UpdateTarget(AlertSettingsTable, column, field, new NpgsqlParameter<string> { TypedValue = text.Trim() }));
                    return;
                }

                error = $"'{field}' {titleError}";
                return;
            }

            error = $"'{field}' must be a string, or null for the shipped title.";
        }

        /* #3712: the route knob's provenance echo. get_alert_settings emits the EFFECTIVE route under
           analysis.uncorroborated_route and WHICH home decided it under analysis.uncorroborated_route_source, and
           this tool's own description tells a caller to hand the whole read payload back -- so a round-trip
           that changed some other knob also hands back a route the FILE had been supplying, and writing it
           makes the store govern from then on. The value does not change; the provenance does, and a later
           edit to darling.json would then do nothing. That is stated on the success envelope where the caller
           is looking, ONLY when the echoed source says the file or the default had been deciding -- a partial
           update naming the route alone is a deliberate write and gets no such note. The two locals are read
           after the loop, because the echo may arrive before or after the route in document order. */
        string? routeSourceEcho = null;
        var routeWritten = false;

        /* Descends one nested group (e.g. "cpu": {...}); an unknown key inside it is rejected like an unknown
           top-level field, so the whole write is refused rather than silently ignoring a typo'd field. */
        void Group(JsonNode? node, string group, Action<string, JsonNode?> handleKey)
        {
            if (error != null) return;
            if (node is not JsonObject obj)
            {
                error = $"'{group}' must be an object.";
                return;
            }

            foreach (var kv in obj)
            {
                if (error != null) return;
                handleKey(kv.Key, kv.Value);
            }
        }

        foreach (var prop in body)
        {
            if (error != null) break;
            switch (prop.Key)
            {
                case "alerts_enabled": AddBool("enabled", prop.Value, "alerts_enabled"); break;
                case "notify_connection_changes": AddBool("notify_connection_changes", prop.Value, "notify_connection_changes"); break;
                case "backup_overdue":
                    Group(prop.Value, "backup_overdue", (k, n) =>
                    {
                        switch (k)
                        {
                            case "enabled": AddBool("backup_overdue_enabled", n, "backup_overdue.enabled"); break;
                            case "threshold_hours": AddInt("backup_overdue_threshold_hours", n, "backup_overdue.threshold_hours", 1, 1440); break;
                            default: error = $"Unknown field 'backup_overdue.{k}'."; break;
                        }
                    });
                    break;

                case "log_backup_overdue":
                    Group(prop.Value, "log_backup_overdue", (k, n) =>
                    {
                        switch (k)
                        {
                            case "enabled": AddBool("log_backup_overdue_enabled", n, "log_backup_overdue.enabled"); break;
                            case "threshold_minutes": AddInt("log_backup_overdue_threshold_minutes", n, "log_backup_overdue.threshold_minutes", 1, 86400); break;
                            default: error = $"Unknown field 'log_backup_overdue.{k}'."; break;
                        }
                    });
                    break;

                case "checkdb_overdue":
                    Group(prop.Value, "checkdb_overdue", (k, n) =>
                    {
                        switch (k)
                        {
                            case "enabled": AddBool("checkdb_overdue_enabled", n, "checkdb_overdue.enabled"); break;
                            case "threshold_hours": AddInt("checkdb_overdue_threshold_hours", n, "checkdb_overdue.threshold_hours", 1, 8760); break;
                            default: error = $"Unknown field 'checkdb_overdue.{k}'."; break;
                        }
                    });
                    break;

                /* #12412: the read-only PostgreSQL family list coming home from a get_alert_settings round-trip. Our own text, claims no column, not validated. */
                case "postgresql_alerts": break;
                /* #2417: bounds mirror DarlingAlertSettings' clamps EXACTLY -- Clamp(0, 1440) on the
                   refire, nothing to clamp on the at-startup opt-in. Zero is IN range because 0 is the
                   shipped configuration (one alert per outage, no re-fire), not an invalid one. */
                case "notify_connection_down_at_startup": AddBool("notify_connection_down_at_startup", prop.Value, "notify_connection_down_at_startup"); break;
                case "connection_refire_minutes": AddInt("connection_refire_minutes", prop.Value, "connection_refire_minutes", 0, 1440); break;
                case "cooldown_minutes": AddInt("cooldown_minutes", prop.Value, "cooldown_minutes", 1, 120); break;
                /* #3314: the STORED column name, accepted as an alias for delivery.cooldown_minutes so an
                   existing darling.json key, a hand-written UPDATE, or Lite's settings.json spelling keeps
                   working against the tool. Not emitted by get_alert_settings -- two wire keys for one
                   column is its own bug for a client, so the alias is write-only and the canonical name is
                   the only one that round-trips. Sending both in one body is refused below rather than
                   letting one silently win. */
                case DeliveryCooldownColumn: AddInt(DeliveryCooldownColumn, prop.Value, DeliveryCooldownColumn, 1, 120, NotificationTable); break;
                case "excluded_databases": AddStringArray("excluded_databases", prop.Value, "excluded_databases", ExcludedDatabaseNames.Normalize, r => ExcludedDatabaseNames.Refusal(r, "excluded_databases")); break;
                /* #6098: the Volume Free Space alert's fleet-wide excluded mount points, stored in the shared canonical
                   form (trimmed, blanks dropped, a trailing separator ignored when de-duplicating). */
                case "excluded_volumes": AddStringArray("excluded_volumes", prop.Value, "excluded_volumes", VolumeExclusions.Normalize, r => VolumeExclusions.Refusal(r, "excluded_volumes")); break;

                case "cpu":
                    Group(prop.Value, "cpu", (k, n) =>
                    {
                        switch (k)
                        {
                            case "enabled": AddBool("cpu_enabled", n, "cpu.enabled"); break;
                            case "threshold_percent": AddInt("cpu_threshold_percent", n, "cpu.threshold_percent", 1, 100); break;
                            case "mode": AddEnum("cpu_mode", n, "cpu.mode", "sql", "total"); break;
                            default: error = $"Unknown field 'cpu.{k}'."; break;
                        }
                    });
                    break;

                case "blocking":
                    Group(prop.Value, "blocking", (k, n) =>
                    {
                        switch (k)
                        {
                            case "enabled": AddBool("blocking_enabled", n, "blocking.enabled"); break;
                            /* #3528: the floor is the named constant rather than the literal 1 it always
                               was, because the read side now clamps to it — the same structural parity the
                               pg twin below has held since V122. */
                            case "count_threshold": AddInt("blocking_count_threshold", n, "blocking.count_threshold", PostgresAlertEvaluator.CountThresholdFloor, int.MaxValue); break;
                            /* #2417: get_alert_settings has emitted this key since #1839 and the writer
                               never took it, so handing a whole read payload back -- the round trip this
                               tool's own description tells the caller to perform -- was rejected with
                               "Unknown field 'blocking.wait_threshold_seconds'", naming a field the caller
                               did not choose to send. The bound is the engine's Math.Max(0, ...), so 0
                               keeps disabling the second gate rather than becoming invalid. */
                            case "wait_threshold_seconds": AddInt("blocking_wait_seconds_threshold", n, "blocking.wait_threshold_seconds", 0, int.MaxValue); break;
                            /* #3444 (V122): the PostgreSQL count gate. The floor is the SAME named
                               constant DarlingAlertSettings clamps to, not a retyped 1, so this writer
                               cannot ACCEPT a value the read-side clamp then rewrites. The twin above
                               holds the identical bound-and-clamp pair since #3528. */
                            case "pg_count_threshold": AddInt("pg_blocking_count_threshold", n, "blocking.pg_count_threshold", PostgresAlertEvaluator.CountThresholdFloor, int.MaxValue); break;
                            default: error = $"Unknown field 'blocking.{k}'."; break;
                        }
                    });
                    break;

                case "deadlocks":
                    Group(prop.Value, "deadlocks", (k, n) =>
                    {
                        switch (k)
                        {
                            case "enabled": AddBool("deadlock_enabled", n, "deadlocks.enabled"); break;
                            /* #3528: the named constant for its blocking sibling's reason. */
                            case "count_threshold": AddInt("deadlock_count_threshold", n, "deadlocks.count_threshold", PostgresAlertEvaluator.CountThresholdFloor, int.MaxValue); break;
                            /* #3444 (V122): the PostgreSQL count gate — same bound sourcing as its
                               blocking sibling. */
                            case "pg_count_threshold": AddInt("pg_deadlock_count_threshold", n, "deadlocks.pg_count_threshold", PostgresAlertEvaluator.CountThresholdFloor, int.MaxValue); break;
                            default: error = $"Unknown field 'deadlocks.{k}'."; break;
                        }
                    });
                    break;

                /* #3368 (V120): the deadlock HEALTH BAND tiers. Bounds are the SAME named constants
                   DeadlockRateThresholds clamps to, not a retyped pair, so update_alert_settings cannot
                   ACCEPT a value the clamp then rewrites — the "setting did not stick" failure. The floor is
                   what keeps the knob a rate: see the constants for why one per hour is the tightest
                   threshold that cannot reach a bare-count band. */
                case "health_bands":
                    Group(prop.Value, "health_bands", (k, n) =>
                    {
                        switch (k)
                        {
                            case "deadlock_warn_per_hour":
                                AddDouble("deadlock_warn_per_hour", n, "health_bands.deadlock_warn_per_hour",
                                    ServerHealthThresholds.DeadlockRatePerHourFloor,
                                    ServerHealthThresholds.DeadlockRatePerHourCeiling);
                                break;
                            case "deadlock_critical_per_hour":
                                AddDouble("deadlock_critical_per_hour", n, "health_bands.deadlock_critical_per_hour",
                                    ServerHealthThresholds.DeadlockRatePerHourFloor,
                                    ServerHealthThresholds.DeadlockRatePerHourCeiling);
                                break;
                            /* #6927 (V228): the blocking band, same named bounds BlockingBandThresholds clamps to. */
                            case "blocking_warn_per_hour":
                                AddDouble("blocking_warn_per_hour", n, "health_bands.blocking_warn_per_hour",
                                    ServerHealthThresholds.BlockingRatePerHourFloor,
                                    ServerHealthThresholds.BlockingRatePerHourCeiling);
                                break;
                            case "blocking_critical_per_hour":
                                AddDouble("blocking_critical_per_hour", n, "health_bands.blocking_critical_per_hour",
                                    ServerHealthThresholds.BlockingRatePerHourFloor,
                                    ServerHealthThresholds.BlockingRatePerHourCeiling);
                                break;
                            case "blocking_warn_wait_seconds":
                                AddDouble("blocking_warn_wait_seconds", n, "health_bands.blocking_warn_wait_seconds",
                                    ServerHealthThresholds.BlockingWaitSecondsFloor,
                                    ServerHealthThresholds.BlockingWaitSecondsCeiling);
                                break;
                            case "blocking_critical_wait_seconds":
                                AddDouble("blocking_critical_wait_seconds", n, "health_bands.blocking_critical_wait_seconds",
                                    ServerHealthThresholds.BlockingWaitSecondsFloor,
                                    ServerHealthThresholds.BlockingWaitSecondsCeiling);
                                break;
                            /* #7028: the read-only unit label coming home from a get_alert_settings round-trip. Our own text, claims no column, not validated. */
                            case "blocking_band_unit": break;
                            case "blocking_band_unit_postgres": break;
                            /* #7028 (V230): the snapshot arm. 0 turns the tier off, otherwise the bounds the band clamps to. */
                            case "blocking_warn_snapshot_wait_seconds":
                                AddOptionalDouble("blocking_warn_snapshot_wait_seconds", n, "health_bands.blocking_warn_snapshot_wait_seconds",
                                    ServerHealthThresholds.BlockingWaitSecondsFloor,
                                    ServerHealthThresholds.BlockingWaitSecondsCeiling);
                                break;
                            case "blocking_critical_snapshot_wait_seconds":
                                AddOptionalDouble("blocking_critical_snapshot_wait_seconds", n, "health_bands.blocking_critical_snapshot_wait_seconds",
                                    ServerHealthThresholds.BlockingWaitSecondsFloor,
                                    ServerHealthThresholds.BlockingWaitSecondsCeiling);
                                break;
                            default: error = $"Unknown field 'health_bands.{k}'."; break;
                        }
                    });
                    break;

                case "poison_wait":
                    Group(prop.Value, "poison_wait", (k, n) =>
                    {
                        switch (k)
                        {
                            case "enabled": AddBool("poison_wait_enabled", n, "poison_wait.enabled"); break;
                            /* #3653: accepted and stored under the same bounds it always had, then WARNED about
                               — nothing has read this column since #3593 (see PoisonWaitThresholdMsNote). The
                               bound check still runs first, so a value that was never valid is still refused as
                               invalid rather than stored with a warning. */
                            case "threshold_ms":
                                AddInt("poison_wait_threshold_ms", n, "poison_wait.threshold_ms", 1, int.MaxValue);
                                if (error is null)
                                {
                                    warnings.Add("poison_wait.threshold_ms was stored but is " + PoisonWaitThresholdMsNote + ".");
                                }
                                break;
                            /* #3653: the note get_alert_settings emits beside threshold_ms, handed back by a
                               caller who round-tripped the whole payload. Not a setting, so no column and no
                               warning — it is our own text coming home, and refusing it would fail the
                               read → write invariant EveryColumnRead_IsEmittedByThePayload_AndAcceptedByTheWriter
                               holds. */
                            case "threshold_ms_note": break;
                            default: error = $"Unknown field 'poison_wait.{k}'."; break;
                        }
                    });
                    break;

                /* #5641 (V177): the Runnable Queue alert's switch and bars. The Warning floor is the engine's own
                   (RunnableQueueEvaluator.ClampBars raises anything below 1), so this writer cannot ACCEPT a value the
                   read-side clamp then rewrites. The cross-field rule (Critical never below Warning) is checked after the
                   loop for the two-in-one-body case, and against the stored row inside the write transaction for a lone bar. */
                case "runnable_queue":
                    Group(prop.Value, "runnable_queue", (k, n) =>
                    {
                        switch (k)
                        {
                            case "enabled": AddBool("runnable_queue_enabled", n, "runnable_queue.enabled"); break;
                            case "warning_per_scheduler":
                                AddInt("runnable_queue_warning_per_scheduler", n, "runnable_queue.warning_per_scheduler", 1, int.MaxValue);
                                break;
                            case "critical_per_scheduler":
                                AddInt("runnable_queue_critical_per_scheduler", n, "runnable_queue.critical_per_scheduler", 1, int.MaxValue);
                                break;
                            default: error = $"Unknown field 'runnable_queue.{k}'."; break;
                        }
                    });
                    break;

                /* #5640 (V179): the Client Timeouts alert's switch and bars, the Runnable Queue shape above: the Warning floor is
                   the engine's own (AttentionEvaluator.ClampBars), the cross-field rule is checked after the loop for the
                   two-in-one-body case and against the stored row inside the write transaction for a lone bar. */
                case "client_timeouts":
                    Group(prop.Value, "client_timeouts", (k, n) =>
                    {
                        switch (k)
                        {
                            case "enabled": AddBool("client_timeouts_enabled", n, "client_timeouts.enabled"); break;
                            case "warning_per_minute":
                                AddInt("client_timeouts_warning_per_minute", n, "client_timeouts.warning_per_minute", 1, int.MaxValue);
                                break;
                            case "critical_per_minute":
                                AddInt("client_timeouts_critical_per_minute", n, "client_timeouts.critical_per_minute", 1, int.MaxValue);
                                break;
                            case "warning_multiple":
                                AddInt("client_timeouts_warning_multiple", n, "client_timeouts.warning_multiple", 1, int.MaxValue);
                                break;
                            case "critical_multiple":
                                AddInt("client_timeouts_critical_multiple", n, "client_timeouts.critical_multiple", 1, int.MaxValue);
                                break;
                            default: error = $"Unknown field 'client_timeouts.{k}'."; break;
                        }
                    });
                    break;

                case "long_running_query":
                    Group(prop.Value, "long_running_query", (k, n) =>
                    {
                        switch (k)
                        {
                            case "enabled": AddBool("long_running_query_enabled", n, "long_running_query.enabled"); break;
                            case "threshold_minutes": AddInt("long_running_query_threshold_minutes", n, "long_running_query.threshold_minutes", 1, int.MaxValue); break;
                            case "max_results": AddInt("long_running_query_max_results", n, "long_running_query.max_results", 1, 1000); break;
                            case "exclude_sp_server_diagnostics": AddBool("long_running_query_exclude_sp_server_diagnostics", n, "long_running_query.exclude_sp_server_diagnostics"); break;
                            case "exclude_wait_for": AddBool("long_running_query_exclude_wait_for", n, "long_running_query.exclude_wait_for"); break;
                            case "exclude_backups": AddBool("long_running_query_exclude_backups", n, "long_running_query.exclude_backups"); break;
                            case "exclude_misc_waits": AddBool("long_running_query_exclude_misc_waits", n, "long_running_query.exclude_misc_waits"); break;
                            case "exclude_cdc": AddBool("long_running_query_exclude_cdc", n, "long_running_query.exclude_cdc"); break;
                            /* #3653 (A5, Q5): normalised through the shared rule on the way in (trim, blanks dropped,
                               case-insensitive dedupe) -- the same treatment the Viewer's Settings
                               window and the service's seed give the lists, so what the store holds is what the
                               engine applies and what the next get_alert_settings reports. */
                            case "excluded_program_name_prefixes": AddStringArray("long_running_query_excluded_program_name_prefixes", n, "long_running_query.excluded_program_name_prefixes", LongRunningQueryExclusions.Normalize, r => LongRunningQueryExclusions.Refusal(r, "long_running_query.excluded_program_name_prefixes")); break;
                            case "excluded_logins": AddStringArray("long_running_query_excluded_logins", n, "long_running_query.excluded_logins", LongRunningQueryExclusions.Normalize, r => LongRunningQueryExclusions.Refusal(r, "long_running_query.excluded_logins")); break;
                            default: error = $"Unknown field 'long_running_query.{k}'."; break;
                        }
                    });
                    break;

                case "instance_restarted":
                    Group(prop.Value, "instance_restarted", (k, n) =>
                    {
                        switch (k)
                        {
                            case "enabled": AddBool("instance_restarted_enabled", n, "instance_restarted.enabled"); break;
                            default: error = $"Unknown field 'instance_restarted.{k}'."; break;
                        }
                    });
                    break;

                case "memory_dumps":
                    Group(prop.Value, "memory_dumps", (k, n) =>
                    {
                        switch (k)
                        {
                            case "enabled": AddBool("memory_dumps_enabled", n, "memory_dumps.enabled"); break;
                            default: error = $"Unknown field 'memory_dumps.{k}'."; break;
                        }
                    });
                    break;

                case "severe_error":
                    Group(prop.Value, "severe_error", (k, n) =>
                    {
                        switch (k)
                        {
                            case "enabled": AddBool("severe_error_enabled", n, "severe_error.enabled"); break;
                            default: error = $"Unknown field 'severe_error.{k}'."; break;
                        }
                    });
                    break;

                /* #10153: the bars' write floor is 1, the floor WaitPileupEvaluator.ClampBars applies, and the window's bounds are ClampWindow's,
                   so this writer cannot accept a value the engine then rewrites. */
                case "wait_pileup":
                    Group(prop.Value, "wait_pileup", (k, n) =>
                    {
                        switch (k)
                        {
                            case "enabled": AddBool("wait_pileup_enabled", n, "wait_pileup.enabled"); break;
                            case "warning_requests":
                                AddInt(WaitPileupWarningColumn, n, "wait_pileup.warning_requests", 1, int.MaxValue);
                                break;
                            case "critical_requests":
                                AddInt(WaitPileupCriticalColumn, n, "wait_pileup.critical_requests", 1, int.MaxValue);
                                break;
                            case "window_minutes":
                                AddInt("wait_pileup_window_minutes", n, "wait_pileup.window_minutes", WaitPileupEvaluator.MinWindowMinutes, WaitPileupEvaluator.MaxWindowMinutes);
                                break;
                            default: error = $"Unknown field 'wait_pileup.{k}'."; break;
                        }
                    });
                    break;

                /* #1119: the lookback's bounds are ReportFailureAlert.ClampLookback's, so this writer cannot accept a value the engine then rewrites. */
                case "report_failure":
                    Group(prop.Value, "report_failure", (k, n) =>
                    {
                        switch (k)
                        {
                            case "enabled": AddBool("report_failure_enabled", n, "report_failure.enabled"); break;
                            case "lookback_minutes":
                                AddInt("report_failure_lookback_minutes", n, DarlingThresholdKeys.ReportFailureLookbackMinutes, ReportFailureAlert.MinLookbackMinutes, ReportFailureAlert.MaxLookbackMinutes);
                                break;
                            default: error = $"Unknown field 'report_failure.{k}'."; break;
                        }
                    });
                    break;

                case "tempdb_space":
                    Group(prop.Value, "tempdb_space", (k, n) =>
                    {
                        switch (k)
                        {
                            case "enabled": AddBool("tempdb_space_enabled", n, "tempdb_space.enabled"); break;
                            case "threshold_percent": AddInt("tempdb_space_threshold_percent", n, "tempdb_space.threshold_percent", 1, 100); break;
                            default: error = $"Unknown field 'tempdb_space.{k}'."; break;
                        }
                    });
                    break;

                case "tempdb_log_space":
                    Group(prop.Value, "tempdb_log_space", (k, n) =>
                    {
                        switch (k)
                        {
                            case "enabled": AddBool("tempdb_log_space_enabled", n, "tempdb_log_space.enabled"); break;
                            case "threshold_percent": AddInt("tempdb_log_space_threshold_percent", n, "tempdb_log_space.threshold_percent", 1, 100); break;
                            default: error = $"Unknown field 'tempdb_log_space.{k}'."; break;
                        }
                    });
                    break;

                case "tempdb_growth_fit":
                    Group(prop.Value, "tempdb_growth_fit", (k, n) =>
                    {
                        switch (k)
                        {
                            case "enabled": AddBool("tempdb_growth_fit_enabled", n, "tempdb_growth_fit.enabled"); break;
                            default: error = $"Unknown field 'tempdb_growth_fit.{k}'."; break;
                        }
                    });
                    break;

                case "low_disk":
                    Group(prop.Value, "low_disk", (k, n) =>
                    {
                        switch (k)
                        {
                            case "enabled": AddBool("low_disk_enabled", n, "low_disk.enabled"); break;
                            case "threshold_percent": AddInt("low_disk_threshold_percent", n, "low_disk.threshold_percent", 0, 100); break;
                            case "threshold_gb": AddInt("low_disk_threshold_gb", n, "low_disk.threshold_gb", 0, int.MaxValue); break;
                            /* #2107: the CRITICAL tier floors, clamped like the warning thresholds. */
                            case "critical_free_percent": AddInt("disk_critical_free_percent", n, "low_disk.critical_free_percent", 0, 100); break;
                            case "critical_free_gb": AddInt("disk_critical_free_gb", n, "low_disk.critical_free_gb", 0, int.MaxValue); break;
                            default: error = $"Unknown field 'low_disk.{k}'."; break;
                        }
                    });
                    break;

                case "self_alerts":
                    /* #2107: the monitor's own store-volume and collection-health thresholds. The
                       clamps match DarlingAlertSettings' read-side clamps, so a value stored here is
                       the value the sweep uses. */
                    Group(prop.Value, "self_alerts", (k, n) =>
                    {
                        switch (k)
                        {
                            case "disk_free_warn_percent": AddInt("self_disk_free_warn_percent", n, "self_alerts.disk_free_warn_percent", 0, 100); break;
                            /* #3528: bound mirrors DarlingAlertSettings' Math.Max(0, ...) — 0 is IN range
                               because it removes the floor (the pvs.floor_gb reading), not nonsense. */
                            case "disk_free_warn_gb": AddInt("self_disk_free_warn_gb", n, "self_alerts.disk_free_warn_gb", 0, int.MaxValue); break;
                            /* #9000: bounds mirror DarlingAlertSettings' Math.Max(0, ...), and 0 removes a floor. */
                            case "store_growth_enabled": AddBool("self_store_growth_enabled", n, "self_alerts.store_growth_enabled"); break;
                            case "store_growth_floor_gb": AddInt("self_store_growth_floor_gb", n, "self_alerts.store_growth_floor_gb", 0, int.MaxValue); break;
                            case "store_growth_object_floor_gb": AddInt("self_store_growth_object_floor_gb", n, "self_alerts.store_growth_object_floor_gb", 0, int.MaxValue); break;
                            case "collection_stale_minutes": AddInt("collection_stale_minutes", n, "self_alerts.collection_stale_minutes", 5, 1440); break;
                            case "collection_failure_threshold": AddInt("collection_failure_threshold", n, "self_alerts.collection_failure_threshold", 1, 1000); break;
                            case "store_job_cadence_warn_percent": AddInt("store_job_cadence_warn_percent", n, "self_alerts.store_job_cadence_warn_percent", 5, 100); break;
                            /* #3297: bounds are the SAME named constants DarlingAlertSettings clamps to, not
                               a retyped pair -- the file-growth note above gives the reason, and here the
                               constants make it structural rather than a matching literal. The floor is the
                               shipped warning default, so these knobs RAISE the tiers and cannot lower them:
                               healthy chunk granularity reaches 1.4x measured on production, so anything at
                               or below ~1.5x fires on a store that is working correctly, and the band above
                               that up to 2.0x is margin nobody has measured. See the constants for the rest,
                               including why the ceiling exists rather than leaving the knob open. */
                            case "retention_hold_warn_ratio":
                                AddDouble("retention_hold_warn_ratio", n, "self_alerts.retention_hold_warn_ratio",
                                    TimescaleSupport.RetentionHoldRatioFloor, TimescaleSupport.RetentionHoldRatioCeiling);
                                break;
                            case "retention_hold_critical_ratio":
                                AddDouble("retention_hold_critical_ratio", n, "self_alerts.retention_hold_critical_ratio",
                                    TimescaleSupport.RetentionHoldRatioFloor, TimescaleSupport.RetentionHoldRatioCeiling);
                                break;
                            default: error = $"Unknown field 'self_alerts.{k}'."; break;
                        }
                    });
                    break;

                case "pvs":
                    Group(prop.Value, "pvs", (k, n) =>
                    {
                        switch (k)
                        {
                            case "enabled": AddBool("pvs_enabled", n, "pvs.enabled"); break;
                            case "threshold_percent": AddInt("pvs_threshold_percent", n, "pvs.threshold_percent", 0, 100); break;
                            case "floor_gb": AddInt("pvs_floor_gb", n, "pvs.floor_gb", 0, int.MaxValue); break;
                            default: error = $"Unknown field 'pvs.{k}'."; break;
                        }
                    });
                    break;

                /* #2391: bounds mirror DarlingAlertSettings' clamps EXACTLY — Max(0) on the rise,
                   [0,100] on the volume percent, [5,1440] on the lookback. If these drift apart the tool
                   accepts a value the engine then silently rewrites, which reads as the setting not
                   sticking. Zero on either gate disables that gate rather than being invalid (#2349),
                   which is why the rise floor is 0 and not 1. rise_mb is MB per HOUR (#3539 A8c); the
                   column takes the same integer it always did, and the engine scales it to the window. */
                case "file_growth":
                    Group(prop.Value, "file_growth", (k, n) =>
                    {
                        switch (k)
                        {
                            case "enabled": AddBool("file_growth_enabled", n, "file_growth.enabled"); break;
                            case "rise_mb": AddInt("file_growth_rise_mb", n, "file_growth.rise_mb", 0, int.MaxValue); break;
                            case "volume_percent": AddInt("file_growth_volume_percent", n, "file_growth.volume_percent", 0, 100); break;
                            case "lookback_minutes": AddInt("file_growth_lookback_minutes", n, "file_growth.lookback_minutes", 5, 1440); break;
                            default: error = $"Unknown field 'file_growth.{k}'."; break;
                        }
                    });
                    break;

                case "long_running_job":
                    Group(prop.Value, "long_running_job", (k, n) =>
                    {
                        switch (k)
                        {
                            case "enabled": AddBool("long_running_job_enabled", n, "long_running_job.enabled"); break;
                            case "multiplier": AddInt("long_running_job_multiplier", n, "long_running_job.multiplier", 2, 20); break;
                            case "max_minutes": AddInt("long_running_job_max_minutes", n, "long_running_job.max_minutes", 0, 10080); break;
                            default: error = $"Unknown field 'long_running_job.{k}'."; break;
                        }
                    });
                    break;

                case "failed_job":
                    Group(prop.Value, "failed_job", (k, n) =>
                    {
                        switch (k)
                        {
                            case "enabled": AddBool("failed_job_enabled", n, "failed_job.enabled"); break;
                            case "lookback_minutes": AddInt("failed_job_lookback_minutes", n, "failed_job.lookback_minutes", 1, 1440); break;
                            default: error = $"Unknown field 'failed_job.{k}'."; break;
                        }
                    });
                    break;

                case "identity_capacity":
                    Group(prop.Value, "identity_capacity", (k, n) =>
                    {
                        switch (k)
                        {
                            case "enabled": AddBool("identity_capacity_enabled", n, "identity_capacity.enabled"); break;
                            case "warning_percent": AddInt(IdentityWarningColumn, n, "identity_capacity.warning_percent", 1, 100); break;
                            case "critical_percent": AddInt(IdentityCriticalColumn, n, "identity_capacity.critical_percent", 1, 100); break;
                            default: error = $"Unknown field 'identity_capacity.{k}'."; break;
                        }
                    });
                    break;

                case "database_state":
                    Group(prop.Value, "database_state", (k, n) =>
                    {
                        switch (k)
                        {
                            case "enabled": AddBool("database_state_enabled", n, "database_state.enabled"); break;
                            default: error = $"Unknown field 'database_state.{k}'."; break;
                        }
                    });
                    break;

                /* #7041: the Daily Health Report. send_at is HH:mm and must parse; time_zone and title take null (the host's zone, the shipped title) and
                   are otherwise validated here so a bad id or a blank title is refused with a message instead of being stored and silently replaced at the first tick. */
                case "daily_report":
                    Group(prop.Value, "daily_report", (k, n) =>
                    {
                        switch (k)
                        {
                            case "enabled": AddBool("daily_report_enabled", n, "daily_report.enabled"); break;
                            case "send_at": AddSendAt("daily_report_send_at", n, "daily_report.send_at"); break;
                            case "time_zone": AddNullableZone("daily_report_time_zone", n, "daily_report.time_zone"); break;
                            case "title": AddNullableTitle("daily_report_title", n, "daily_report.title"); break;
                            default: error = $"Unknown field 'daily_report.{k}'."; break;
                        }
                    });
                    break;

                case "agent_alert_gaps":
                    Group(prop.Value, "agent_alert_gaps", (k, n) =>
                    {
                        switch (k)
                        {
                            case "enabled": AddBool("agent_alert_gaps_enabled", n, "agent_alert_gaps.enabled"); break;
                            default: error = $"Unknown field 'agent_alert_gaps.{k}'."; break;
                        }
                    });
                    break;

                case "agent_alert_fired":
                    Group(prop.Value, "agent_alert_fired", (k, n) =>
                    {
                        switch (k)
                        {
                            case "enabled": AddBool("agent_alert_fired_enabled", n, "agent_alert_fired.enabled"); break;
                            default: error = $"Unknown field 'agent_alert_fired.{k}'."; break;
                        }
                    });
                    break;

                /* #2417: bounds mirror DarlingAlertSettings' clamps EXACTLY -- Clamp(lag, 0, 86400),
                   Clamp(redo, 0L, 1073741824L), Clamp(refire, 0, 1440). Zero is IN range on all three
                   and means OFF for that gate (the redo queue SHIPS at 0, because a healthy queue size
                   is workload-specific), so a floor of 1 would remove the shipped configuration. */
                case "ag":
                    Group(prop.Value, "ag", (k, n) =>
                    {
                        switch (k)
                        {
                            case "enabled": AddBool("notify_ag_health", n, "ag.enabled"); break;
                            case "lag_threshold_seconds": AddInt("ag_lag_alert_seconds", n, "ag.lag_threshold_seconds", 0, 86400); break;
                            case "redo_queue_threshold_kb": AddLong("ag_redo_queue_alert_kb", n, "ag.redo_queue_threshold_kb", 0L, 1073741824L); break;
                            case "disconnect_refire_minutes": AddInt("ag_disconnect_refire_minutes", n, "ag.disconnect_refire_minutes", 0, 1440); break;
                            default: error = $"Unknown field 'ag.{k}'."; break;
                        }
                    });
                    break;

                case "delivery":
                    Group(prop.Value, "delivery", (k, n) =>
                    {
                        switch (k)
                        {
                            case "mode": AddEnum("delivery_mode", n, "delivery.mode", "Summary", "PerEvent"); break;
                            case "per_event_max": AddInt("per_event_max", n, "delivery.per_event_max", 1, 100); break;
                            /* #3314. The bound is DarlingAlertSettings' Clamp(..., 1, 120) EXACTLY -- the
                               same parity the file-growth and AG bounds hold, and for the same reason: a
                               wider bound here would ACCEPT a value the engine then silently rewrites on
                               read, which presents to the operator as the setting not sticking. Raising the
                               ceiling is therefore an engine change across both SKUs, not a bound edit; see
                               the PR for why long suppression belongs to create_mute_rule instead. */
                            case "cooldown_minutes": AddInt(DeliveryCooldownColumn, n, "delivery.cooldown_minutes", 1, 120, NotificationTable); break;
                            /* #5825 (V187): the four per-channel resolution flags, each its own column on the notification row. */
                            case "send_resolutions":
                                if (n is not JsonObject flags)
                                {
                                    error = "'delivery.send_resolutions' must be an object with any of slack, teams, webhook and email set to true or false.";
                                    break;
                                }

                                foreach (var flag in flags)
                                {
                                    var column = flag.Key switch
                                    {
                                        "slack" => "slack_send_resolutions",
                                        "teams" => "teams_send_resolutions",
                                        "webhook" => "generic_send_resolutions",
                                        "email" => "email_send_resolutions",
                                        _ => null,
                                    };
                                    if (column is null)
                                    {
                                        error ??= $"Unknown field 'delivery.send_resolutions.{flag.Key}'.";
                                        break;
                                    }

                                    AddBool(column, flag.Value, "delivery.send_resolutions." + flag.Key, NotificationTable);
                                }

                                break;
                            default: error = $"Unknown field 'delivery.{k}'."; break;
                        }
                    });
                    break;

                case "analysis":
                    Group(prop.Value, "analysis", (k, n) =>
                    {
                        switch (k)
                        {
                            case "enabled": AddBool("analysis_enabled", n, "analysis.enabled"); break;
                            case "interval_minutes": AddInt("analysis_interval_minutes", n, "analysis.interval_minutes", 5, 360); break;
                            case "notifications_enabled": AddBool("analysis_notifications_enabled", n, "analysis.notifications_enabled"); break;
                            case "notify_severity": AddDouble("analysis_notify_severity", n, "analysis.notify_severity", 0.0, 2.0); break;
                            /* #2107: the clamp matches the shared engine's documented [30, 10080]. */
                            case "notify_cooldown_minutes": AddInt("analysis_notify_cooldown_minutes", n, "analysis.notify_cooldown_minutes", 30, 10080); break;
                            /* #3712 (V137): the route knob's store half -- 'digest' / 'page' write the column, null clears
                               it back to "the file governs". Before the rung this arm refused a change by name with the
                               file key; the store column is now the writable home and the file is what NULL defers to. */
                            case "uncorroborated_route":
                                AddNullableRoute("analysis_uncorroborated_route", n, "analysis.uncorroborated_route");
                                routeWritten = error is null;
                                break;
                            /* Read-only companions coming home from a get_alert_settings round-trip: the note is the
                               tool's own text; the source is the reader's provenance label, remembered so the
                               post-loop warning can say when a write moved the decision off the file. Neither claims
                               a column and neither is validated -- our own text is not the caller's input. */
                            case "uncorroborated_route_source":
                                routeSourceEcho = n is JsonValue sv && sv.TryGetValue<string>(out var sourceText) ? sourceText : null;
                                break;
                            case "uncorroborated_route_note": break;
                            default: error = $"Unknown field 'analysis.{k}'."; break;
                        }
                    });
                    break;

                /* #3466 (V124): bounds are FleetSweepCadence's named constants — the same figures the
                   worker clamps to on read and the Viewer's save gate enforces — so no value this tool
                   accepts is a value another surface then silently rewrites, the "setting did not
                   stick" parity every knob group above holds. The bounds' own reasoning (a sweep span
                   must hold enough samples to band on; a sweep rarer than daily starves the lane-4
                   rollup) lives on the constants. */
                case "fleet_sweep":
                    Group(prop.Value, "fleet_sweep", (k, n) =>
                    {
                        switch (k)
                        {
                            case "enabled": AddBool("fleet_sweep_enabled", n, "fleet_sweep.enabled"); break;
                            case "interval_minutes":
                                AddInt("fleet_sweep_interval_minutes", n, "fleet_sweep.interval_minutes",
                                    FleetSweepCadence.IntervalMinutesFloor, FleetSweepCadence.IntervalMinutesCeiling);
                                break;
                            default: error = $"Unknown field 'fleet_sweep.{k}'."; break;
                        }
                    });
                    break;

                default:
                    error = $"Unknown field '{prop.Key}'. Send fields in the nested shape get_alert_settings returns.";
                    break;
            }
        }

        /* #3712: the provenance note described above the locals -- the route was written AND the payload's own
           echo said the file (or the shipped default) had been deciding, so this write moved the decision into
           the store. Not an error (the write is exactly what the caller sent) and not a refusal (the round-trip
           this tool's description prescribes must not fail on a field the caller did not choose); a sentence
           on the success envelope saying what moved and how to move it back. */
        if (error == null && routeWritten
            && (string.Equals(routeSourceEcho, DarlingAlertSettings.RouteSourceFile, StringComparison.Ordinal)
                || string.Equals(routeSourceEcho, DarlingAlertSettings.RouteSourceDefault, StringComparison.Ordinal)))
        {
            warnings.Add("analysis.uncorroborated_route was written to the store, which now governs it; the payload's uncorroborated_route_source said '"
                + routeSourceEcho + "' had been deciding, so darling.json's analysis.uncorroboratedRoute no longer applies until the column is cleared "
                + "(send analysis.uncorroborated_route: null).");
        }

        /* Two accepted keys claiming ONE column. The only pair that can do this today is
           delivery.cooldown_minutes and its email_cooldown_minutes alias, and both landing in one SET list
           is a Postgres error (multiple assignments to the same column) -- so refusing it here names the two
           spellings instead of surfacing a dialect message, and the caller learns which key to drop. Checked
           over (table, column) because the two planes are written by separate statements. */
        /* #5641: both Runnable Queue bars in one body must already be in order. A lone bar is compared with the
           stored other one inside UpdateAlertSettings' transaction (the builder has no store). */
        if (error == null
            && updates.FirstOrDefault(u => u.Column == RunnableQueueWarningColumn) is { Param: NpgsqlParameter<int> warningParam }
            && updates.FirstOrDefault(u => u.Column == RunnableQueueCriticalColumn) is { Param: NpgsqlParameter<int> criticalParam }
            && criticalParam.TypedValue < warningParam.TypedValue)
        {
            error = RunnableQueueBarsOrderMessage;
        }

        /* #10153: the same rule for the two Wait Pile-up bars. */
        if (error == null
            && updates.FirstOrDefault(u => u.Column == WaitPileupWarningColumn) is { Param: NpgsqlParameter<int> pileupWarningParam }
            && updates.FirstOrDefault(u => u.Column == WaitPileupCriticalColumn) is { Param: NpgsqlParameter<int> pileupCriticalParam }
            && pileupCriticalParam.TypedValue < pileupWarningParam.TypedValue)
        {
            error = WaitPileupBarsOrderMessage;
        }

        /* #6927: both bars of a blocking band pair in one body must already be in order; a lone bar is compared with the stored other one
           inside UpdateAlertSettings' transaction (the builder has no store). */
        if (error == null
            && updates.FirstOrDefault(u => u.Column == BlockingWarnPerHourColumn) is { Param: NpgsqlParameter<double> blockWarnRate }
            && updates.FirstOrDefault(u => u.Column == BlockingCriticalPerHourColumn) is { Param: NpgsqlParameter<double> blockCriticalRate }
            && blockCriticalRate.TypedValue < blockWarnRate.TypedValue)
        {
            error = BlockingRateBarsOrderMessage;
        }

        if (error == null
            && updates.FirstOrDefault(u => u.Column == BlockingWarnWaitColumn) is { Param: NpgsqlParameter<double> blockWarnWait }
            && updates.FirstOrDefault(u => u.Column == BlockingCriticalWaitColumn) is { Param: NpgsqlParameter<double> blockCriticalWait }
            && blockCriticalWait.TypedValue < blockWarnWait.TypedValue)
        {
            error = BlockingWaitBarsOrderMessage;
        }

        /* #7028: the snapshot pair, where 0 means off, so the order only binds when both are above 0. */
        if (error == null
            && updates.FirstOrDefault(u => u.Column == BlockingWarnSnapshotColumn) is { Param: NpgsqlParameter<double> blockWarnSnapshot }
            && updates.FirstOrDefault(u => u.Column == BlockingCriticalSnapshotColumn) is { Param: NpgsqlParameter<double> blockCriticalSnapshot }
            && blockWarnSnapshot.TypedValue > 0
            && blockCriticalSnapshot.TypedValue > 0
            && blockCriticalSnapshot.TypedValue < blockWarnSnapshot.TypedValue)
        {
            error = BlockingSnapshotBarsOrderMessage;
        }

        /* #5640: both Client Timeouts bars in one body must already be in order; a lone bar is compared with the stored other one. */
        if (error == null
            && updates.FirstOrDefault(u => u.Column == ClientTimeoutsWarningColumn) is { Param: NpgsqlParameter<int> timeoutWarningParam }
            && updates.FirstOrDefault(u => u.Column == ClientTimeoutsCriticalColumn) is { Param: NpgsqlParameter<int> timeoutCriticalParam }
            && timeoutCriticalParam.TypedValue < timeoutWarningParam.TypedValue)
        {
            error = ClientTimeoutsBarsOrderMessage;
        }

        /* #5736: both multiples in one body must already be in order; a lone multiple is compared with the stored other one. */
        if (error == null
            && updates.FirstOrDefault(u => u.Column == ClientTimeoutsWarningMultipleColumn) is { Param: NpgsqlParameter<int> multipleWarningParam }
            && updates.FirstOrDefault(u => u.Column == ClientTimeoutsCriticalMultipleColumn) is { Param: NpgsqlParameter<int> multipleCriticalParam }
            && multipleCriticalParam.TypedValue < multipleWarningParam.TypedValue)
        {
            error = ClientTimeoutsMultiplesOrderMessage;
        }

        /* #12944: both identity percentages in one body must be in order; a lone one is compared with the stored other one. */
        if (error == null
            && updates.FirstOrDefault(u => u.Column == IdentityWarningColumn) is { Param: NpgsqlParameter<int> identityWarningParam }
            && updates.FirstOrDefault(u => u.Column == IdentityCriticalColumn) is { Param: NpgsqlParameter<int> identityCriticalParam }
            && identityCriticalParam.TypedValue < identityWarningParam.TypedValue)
        {
            error = IdentityCapacityOrderMessage;
        }

        if (error == null)
        {
            var clash = updates
                .GroupBy(u => (u.Table, u.Column))
                .FirstOrDefault(g => g.Count() > 1);
            if (clash != null)
            {
                error = $"'{string.Join("' and '", clash.Select(u => u.Field))}' are two names for the same setting "
                    + $"({clash.Key.Table}.{clash.Key.Column}); send only one of them.";
            }
        }

        return (updates, error, warnings);
    }

    /// <summary>One validated field of a partial update: the table it writes, the column, the wire field name it arrived under
    /// (for the two-names-one-column message), and the bound parameter. The table is carried per field because <c>update_alert_settings</c>
    /// spans two singleton config tables (#3314): <c>config_alert_settings</c> and <c>config_notification</c> (the delivery cooldown).</summary>
    private sealed record UpdateTarget(string Table, string Column, string Field, NpgsqlParameter Param);
}
