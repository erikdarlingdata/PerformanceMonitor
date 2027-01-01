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
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Darling.Service.FrontDoor;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

public sealed partial class DarlingMcpDataTools
{
    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_collection_health"), Description("Per-collector 7-day health for a server. STOPPED (gate off) does not count as failing; rows_stored=0 is NOT a fault by itself: output_finding says whether it is a resting event-collector or a denial needing a grant. last_error is a sticky slot, not necessarily current: check last_error_at/denied_since_last_success. regressed_from_productive floors WARNING on an axis SEPARATE from failed_collector_count, never add them. alert_read_health uses a DIFFERENT since-restart window, not this one; zero there means none since restart, not none in 7 days. collector_name works for one server too: only that collector's full row. Default lists healthy collectors by name. <<GUIDE>> An enabled collector with a set run time and no run in the last 7 days is listed as a short row (collector, status, message, last_run, last_success, run_at, next_run_utc, run_time_note): status NO_RECENT_RUN, or NEVER_RUN when the log holds no run. It adds to no health count, and when no collector has a run the reply is unavailable and carries only these rows. never_ran_read_failed / run_times_read_failed: true when unread, else absent. A collector reads STOPPED rather than FAILING when it has attempted nothing at all (no success, no error, nothing), for longer than the FAILING cutoff, despite a history of runs: that is a collector whose gate (AppliesTo) flipped off for this target rather than one that keeps running and erroring, and it does not count toward a server's failing-collector total. A collector reads EXTENSION_MISSING when every attempt in the window was skipped because a PostgreSQL extension it declares is not installed on the target - last_error names the extension, CREATE EXTENSION (plus shared_preload_libraries and a restart where the message says so) is the remedy, never a grant, and an optional extension left uninstalled is a legitimate resting state rather than a fault. That last reading holds ONLY for a collector that never produced on this target, and regressed_from_productive is the field that tells you which one you are looking at: it is true when this collector WAS storing rows and has reported a named skip - EXTENSION_MISSING, PERMISSIONS or SESSION_MISSING - on every cycle since. That is a restart or an upgrade changing what the collector can read, which is a regression rather than rest, and it is not something the band can tell you on its own: the skip bands are reached only when the whole window holds no success, so a collector that regressed inside the last day still has a fresh success, reads HEALTHY on the ordinary staleness ladder, and is floored to WARNING by this flag alone. last_productive_at is when this collector last stored anything, rows_in_prior_7d is how much it stored over this seven-day window and is served only when the flag is true (only then is that figure entirely pre-regression, because a named skip stores nothing), and regression_finding is the sentence that puts the three facts in the order they happened. The flag is also true for the second regression class: a collector that WAS storing rows and has recorded SUCCESS with zero rows on its last three runs, which no skip word or staleness reading can show. A collector whose rows exist only while the target is busy (waiting_tasks, query_snapshots, running_jobs, job_history, procedure_stats, query_stats, pg_lock_stats, pg_session_states) must also have gone 72 hours without a row, because an idle target legitimately returns nothing for that long, and query_store must have gone just over a day, its longest Query Store interval. Darling's get_fleet_overview counts the same rows per server as its regressed_collector_count. That count is a SEPARATE AXIS from its failed_collector_count and the two must never be added: one regression reads WARNING on its first day and FAILING once its success clock runs out, and is regressed on both. Each row also carries last_note/note_count: what a NON-failing run reported, e.g. an enumeration that came back with 0 items. For a note without counts, note_count equal to total_runs means the collector has been collecting nothing all window, not a fault (the target may be legitimately empty), but the reason a HEALTHY collector can still have no data; when last_note carries label=value counts it is the newest NOTED run's counts and never a window total, and note_count equal to total_runs then says only that every run measured itself. target_has_user_databases tells those two apart: true means the target DID have user databases in the same window, so an all-window empty enumeration is worth investigating (a login that cannot enter them, an exclusion filter that matched everything, a databases scope on the collector's schedule row that admits nothing - the last a Darling-only schedule knob); false means either no user databases or no inventory to go on. Each row also carries abandoned and abandon_rate_pct: cycles the 120-second whole-server wall-clock budget gave up on, which stored nothing and advanced no watermark. Unlike a yield, which retries, an abandoned cycle is collected data you do not have. A rate above 0.5% bands the collector WARNING, so a WARNING here may have nothing to do with errors - read abandoned beside errors to attribute it. Read last_error with care: it is a single slot carrying the newest ERROR, PERMISSIONS, or EXTENSION_MISSING message in the whole window, and a message in it is NOT evidence that the condition is current. Read last_error_at for when it happened, last_denied_at for when the newest DENIAL specifically happened, and denied_since_last_success for the derived answer - true means a denial is the collector's current state, false means every denial in the window predates a later success and the collector is reading fine now. Do not infer a live condition from last_error alone. Total abandonment still reads FAILING through staleness; the rate exists for the partial case, where a collector abandons some cycles and succeeds often enough to stay fresh, which otherwise read HEALTHY with errors 0 indefinitely. The sweep_pressure block is the server-level roll-up: it compares the collectors' combined execution demand (average duration amortized by cadence) against the minute the fastest cadence holds. SATURATED means the collection body cannot fit inside its cadence, so relaunches are skipped and the server collects at a multiple of its configured interval while every collector still reads healthy: heaviest_collectors names where that budget goes. That verdict is the SUSTAINED answer only. peak_cycle_risk is the separate single-sweep answer: peak_cycle_ms is what the body costs on the cycle where every scheduled cadence comes due together, and BODY_OVERRUN means that one body cannot fit the budget even when the verdict reads OK, the signature of one infrequent heavy collector, which amortization hides and heaviest_collectors therefore ranks out of sight. peak_collector names it, and peak_cycle_note explains it. Read both fields: a server can be OK/BODY_OVERRUN (a schedule-shape problem, fix by moving or splitting that collector) or SATURATED/BODY_OVERRUN (a capacity problem). Every collector row carries avg_duration_ms, p95_duration_ms and max_duration_ms, because a collector's runs are not always one population. Read the three together: avg close to p95 close to max is one population, avg far below p95 is two, and p95 far below max is one pathological run. peak_cycle_ms is built from p95 (floored at the mean, so it can never read lower than a mean-based figure) for exactly that reason, and peak_collector carries peak_run_ms beside avg_duration_ms so the gap is visible. p95_duration_ms is exact on Lite; on Darling it is the upper bound of its log-spaced duration bucket, up to about 47% above the exact p95, and the peak cycle charges the bucket's lower bound, which peak_cycle_note says. Those three still describe RUNS, and a collector that runs once per DATABASE writes one blended row, so no run-level statistic can say which database cost what. Up to eleven fan out from an enumeration on any SQL Server target (query_store, plan_correction, query_store_health, query_store_forced_plans, query_store_hints, identity_capacity, and object_inventory, object_dependencies and ssrs_execution_log in Darling only, index_object_stats, database_scoped_config); separately, eleven more fan out over a per-database connection loop when the target is Azure SQL DB, and pg_autovacuum_stats always does on PostgreSQL. The per-collector `fanout` block is that answer, null for a collector that does not fan out: `items` is how wide the fan-out was, `slowest`/`slowest_ms` name the dearest database and its cost on the window's worst run, `run_ms` is that whole run, `slowest_share_pct` is slowest_ms / run_ms as a percentage (the slowest item's share of the whole pass), and `dominance` is slowest_ms * items / run_ms, the slowest item against the MEAN item: 1.0 for a perfectly even fan-out, rising with concentration. The remediation decision routes through the SHARE, not through dominance: a low share means the cost is the fan-out's WIDTH (no single database is worth chasing, and bounded parallelism is the lever), while a high share means one database dominates the pass and a per-database schedule override or a stagger is what helps. Dominance is NOT that verdict, because its ceiling is items. A fixed threshold on dominance misreads exactly the widest fan-outs, where the cost lives. Dominance only reads as dominance when it approaches a meaningful fraction of items (share = dominance / items); it stays published as the evenness ratio, for continuity. Do not try to infer any of this from p95 versus avg, on a per-database collector that ratio is usually saturated by empty-versus-productive runs and says nothing about databases. Every field named so far describes what a collector SPENT; rows_stored, runs_with_rows and productive_run_pct are what it BOUGHT, counted over the same window as total_runs and the durations, so cost and output on a row always describe the same runs. Read them together for the readings that need different actions: rows_stored above zero is expensive AND productive; rows_stored zero with denied_since_last_success false, no faulted run and no note is a collector that read and found nothing, which for one that stores a row only when an event occurs (e.g. deadlocks, blocked_process_report, pg_blocking, pg_xmin_horizon) is the correct resting state and needs no action; rows_stored zero with denied_since_last_success true is a collector that could not read and needs a grant. output_finding says which zero reading applies and is null whenever rows_stored is positive. Six readings, in decision order: a current denial is the grant case; errors plus session_missing above zero means that many runs recorded a fault rather than a result, so on those runs the collector was UNABLE to read and the resting-state reading is withheld for the whole window (every run faulted is nothing read at all and needs action); a newest run that never asked its source (last_note says why) is not one that read and found nothing; note_count above zero means the runs recorded what they found, so the finding defers to last_note instead of assuming a category - which keeps a DELIBERATE zero distinguishable from a collector that quietly stopped storing rows; nothing on the row explaining the zero from an event collector is that collector at rest; and the same from a collector that is NOT event-triggered - a configuration or snapshot read such as database_scoped_config, which returns a row per setting per database - is its source coming back empty on every run, which is not a resting state and the finding says needs a look. The event-collector set is a closed list on the shared classifier, so a collector left off it gets the non-reassuring sentence. query_store on a read-replica target is the deliberate case: it is not an event collector, and every run notes an empty enumeration because Query Store on a readable secondary is excluded by design. This is deliberately NOT a band. A verdict keyed on cost-plus-zero-rows would fire on the healthy quiet install rather than the blind one. These are NOT the hourly per-collector series Darling's get_collector_cost reports as total_rows - a separate series over that caller's own days_back and across every server at once, and Darling-only, so Lite has no twin of it; the top-level output_note names both windows and disclaims that one. rows_stored is also what a run STORED, never what the monitored engine counted, so a zero cannot tell a genuinely quiet source apart from a reader capturing nothing off a busy one - nothing on this surface measures that. One block on this response is deliberately NOT on the seven-day window: alert_read_health, which counts the alerting layer's OWN store reads that failed and were swallowed. A condition check that cannot read the store logs one line and skips - correctly, because firing on absent evidence would fabricate an alert and resolving on it would fabricate a recovery - and that skip is not a collector run, so it writes no collection_log row and reaches no other health surface: only a grep of the service log found the class. It matters out of proportion to the count because the alert pass runs on a much shorter store deadline than the collection sweep, so as store latency rises the alerting layer is the FIRST thing to fail and collection is the last. Read server_read_failures beside server_alert_passes for this server (a pass is one alert evaluation pass containing many reads, so more failures than passes is ordinary and the pair is NOT a ratio; a Darling sweep runs two passes for a SQL Server target, three for a PostgreSQL one, and Lite runs one, so the denominator is comparable within a host and engine but not across them), instance_read_failures for the whole service (which also covers the fleet-scoped conditions that belong to no server and so appear in no per-server count: " + AlertReadFailureCounter.FleetScopedReads + "), fleet_read_failures for how many of that service total belong to no server at all - the figure that makes a nonzero service count readable from a server whose own count is zero, because those two populations take opposite actions: a blind fleet-scoped read means the store's own self-alerts went quiet and two of them are the reads whose alerts would say the store is in trouble, while one on another server is answered by reading this same block there, last_failure_read for which condition went blind most recently, last_failure_elapsed_ms for how long that read ran before it faulted - which is the term that says whose deadline ended it ONLY WHERE THE ALERT PASS SETS ONE. The Darling service does, on every store read; Lite's alerting reads go into its local store with no command deadline at all, so on Lite this is a plain duration that says a read became slow and nothing about who ended it. Where there is a deadline: an elapsed at or about it means this process stopped waiting while the statement was still running on the store, one well below that bound means the store returned a fault, and the exception text cannot make that distinction because a client-side deadline renders as a torn stream with no SQLSTATE exactly like a dropped connection. A figure well ABOVE the bound is a third reading: the failure was not a single bounded read, which each site's clock restart between consecutive awaits makes rare and which is expected only on the shared engine sweep entry, whose awaited operation is a whole alert pass - and last_failure_at to tell a healed episode from a live one: this count never ages out of a window, so a nonzero value with a stamp from days ago is history. Every count on this block carries its own newest-failure stamp, read name and elapsed, so none of them sits undated: last_failure_* are THIS server's, fleet_last_failure_* are the fleet-scoped conditions' and are attributable by construction, and instance_last_failure_* are the newest failure anywhere in this service whatever its scope - that last trio may therefore name a read on a server you did not ask about and makes no claim about which, which is why the fleet trio is reported separately rather than inferred from it. The third population is a subtraction: instance_read_failures minus server_read_failures minus fleet_read_failures is how many failed on OTHER servers, and that one has no stamp here by design - nothing holds a newest failure for it, and a count with nothing to date or name it is the gap the three trios close, so read this block on those servers to attribute it. retried_reads is the SECOND population and on the Darling service is where most of what this block used to count now lands: reads that crossed the 10 s alert-pass deadline once and succeeded on the single retry two seconds later - the store's write bands' cost, counted rather than blinding an alert. Read the two together: retries rising with failures at zero is a store under write pressure whose alerting is intact, and both rising is a store where a second attempt twelve seconds later still found the band on, which wants the store's write schedule looked at rather than the reader's. A read that failed twice counts in both. It carries no stamp and no read name, deliberately: a retried read did not go blind, so there is no episode to date. instance_retried_reads is the same figure across the whole service, with no fleet part because nothing records a fleet-scoped retry today. On Lite both read zero as a property of the SKU and not of a quiet store: Lite's alerting reads carry no command deadline, so there is no deadline to cross and nothing to retry. counting_since is when this process began counting, early in its own startup - these are in-memory counts and a restart takes them to zero, so a zero means \"none since counting_since\" and NOT \"none in seven days\"; check the stamp before reading the zero as reassurance. It does NOT count alerts that failed to DELIVER and makes no claim about them - that is get_alert_history's question. And deliberately not a band. The service block beside alert_read_health is the build-attribution read: nothing else on this surface says WHAT build is answering, so the question an operator watching an install actually asks - \"is the running service the build that carries fix X\" - is answered by version directly instead of by restart inference plus a merge-list lookup the watcher has no way to perform. version is the running build's informational version - the same read the Darling service's --version verb prints, with any SemVer build-metadata suffix stripped and the prerelease suffix KEPT, because the nightly stamp lives in the prerelease and one nightly differs from the next in nothing else; Lite has no version verb and reads the same attribute off its own app assembly, stamped from the same single declaration. counting_since remains the restart detector, and a restart is NOT a build: a crash-restart moves it exactly as an install does. started_at is the SAME instant counting_since carries, deliberately: one clock for one fact. compiled_schema_version is the schema rung this BUILD expects - the compiled constant, not a read of the store's migrated rung - so beside version it says what this build requires of the store it serves, whether or not that store has caught up. When a recent analysis pass could not read one of its fact families for this server, the payload also carries analysis_caveats (analysis_time, families_failed, families_total, entries[{family, read, outcome, message, failed_in_last_passes}]): the analysis pass's own reads of the collectors' tables, a different layer from the collector rows; absent when the last 24 remembered passes were clean. Process memory: a service restart forgets. Default answer for one server: healthy_collectors names each collector that is HEALTHY, stored rows and has no error, session_missing, extension_missing, denied or abandoned run and no newest run that did not look. healthy_zero_rows_collectors names those that stored nothing where zero is normal. collectors holds a row for every other one, named in full: partial_detail: true, what is wrong and since when (session_missing, abandoned, rows_stored, last_success, last_error, last_error_at, last_denied_at, denied_since_last_success, regressed_from_productive, regression_finding, recovered_note, last_note and note_count for a did-not-look note, output_finding, and *_truncated when a text was cut). A missing key there means null, false or 0. query_store also has a row while plan_fetch_pending is above 0. not_collected lists the collectors this server does not run, grouped by reason. collectors_total counts every collector and collectors_returned those not left off for size. full_detail=true gives every field of every collector in collectors. collector_name gives one collector's full row with server, server_connection and service only. rows_stored and runs_with_rows cover the same seven days as total_runs, are what runs STORED and not what the engine counted, and are not get_collector_cost's total_rows. Run time: a collector that runs once a day or less often can have a run time, a fixed time of day on the monitored server's own clock. run_at is that time as 24-hour HH:MM, or null when the collector has none. next_run_utc is when the collector is next due, in UTC, or null when it has no run time or is disabled. It is the run time plus this server's fixed spread of under 60 minutes, so a fleet-wide run time does not start every server in the same minute, and a run may start up to 60 minutes after it. When next_run_utc equals the time of the read, the collector is due now and has not run for this slot yet. A day missed past those 60 minutes is skipped, never replayed, so a collector that skipped a day reads STALE before its next run (a daily collector goes stale after 36 hours). run_time_note says so: how long the collector has not run, the stale line it is past, and when the next run is due. A server whose clock is not known yet reads the run time as UTC. A run time does not change the health bands or frequency_minutes, which stay on the shipped cadence. A partial row carries run_at and next_run_utc only when the collector has a run time, so one without them has none. A partial row carries run_time_note under the same condition, and a collector listed by name only has no skipped day. skipped_cycles: slots skipped in 24 h; status unavailable, figures null if its read failed. get_collection_log: skipped_cycle_rows counts them. FLEET FORM: server_name \"*\" with collector_name gives its newest SUCCESS and failure per server (hours_back, default 24), others under not_applicable. needs_setup = all EXTENSION_MISSING (servers_needing_setup); no_completed_run = none finished; stopped_producing = rows, then empty runs. Held to 32 KB. read_source: on the query_store row, where its newest run read from, e.g. \"replica 12, primary 2\"; absent otherwise. plan_fetch_pending, plan_fetch_pending_oldest_s, plan_fetch_left_out: on the query_store row, from its newest run. Pending above zero for hours means the fetch cannot keep up. Left out is by design: plans seen in fewer than 6 intervals in 24 h that never rank. null means none recorded, never 0.")]
    public static Task<string> GetCollectionHealth(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Every field of every collector. One server: the default names healthy collectors and gives a row to each one that needs a look. Fleet: see its note.")] bool full_detail = false,
        Microsoft.Extensions.Logging.ILogger? logger = null,
        [Description("One collector (e.g. query_store, wait_stats). One server: answers only its full row. With server_name \"*\": required, reported on every server.")] string? collector_name = null,
        [Description("With server_name \"*\": hours of history, 1 to 168. Default 24. Ignored for one server (always 7 days).")] int? hours_back = null,
        CancellationToken cancellationToken = default) =>
        GetCollectionHealth(postgres, server_name, full_detail, logger, collector_name, hours_back, McpResponseBudget.DefaultBytes, cancellationToken);

    /// <summary>The same read under a caller's reply budget. The web passes null and keeps every collector (#12837).</summary>
    internal static Task<string> GetCollectionHealth(
        NpgsqlDataSource postgres,
        string? server_name,
        bool full_detail,
        Microsoft.Extensions.Logging.ILogger? logger,
        string? collector_name,
        int? hours_back,
        int? responseByteBudget,
        CancellationToken cancellationToken) =>
        server_name is not null && server_name.Trim() == "*"
            ? GetCollectionHealthFleetAsync(postgres, collector_name, hours_back ?? 24, full_detail, cancellationToken)
            : GetCollectionHealthCoreAsync(postgres, server_name, full_detail, uncutText: false, logger, cancellationToken, responseByteBudget: responseByteBudget, collector_name: collector_name);

    /// <summary>The enabled servers and the engine facts the fleet liveness read needs to say which servers a collector does not apply to
    /// (the same columns <see cref="DarlingEngineCapability.ServerEngineSql"/> reads, for every enabled server at once, plus the stored PostgreSQL role, V366 #12033).</summary>
    internal const string FleetServersSql = @"
SELECT server_id, server_name, display_name, sql_engine_edition, engine_kind, is_aws_rds, is_aws_rds_web_or_express, sql_major_version, postgres_major_version, is_in_recovery
FROM servers
WHERE is_enabled
ORDER BY server_name";

    /// <summary>
    /// #12033: one <see cref="FleetServersSql"/> row as the liveness facts, with the stored PostgreSQL major and role so a read replica's writer-only
    /// collectors land under not_applicable and not under no_run_in_window. A NULL major is 0 and a NULL role is null, neither of which makes a claim.
    /// </summary>
    internal static CollectorFleetLiveness.ServerFacts ReadServerFacts(NpgsqlDataReader reader) =>
        new(
            reader.GetInt32(0), reader.GetString(1), reader.IsDBNull(2) ? null : reader.GetString(2),
            reader.IsDBNull(3) ? CollectorEngineCapability.UnknownEngineEdition : reader.GetInt32(3),
            reader.IsDBNull(4) ? null : reader.GetString(4),
            CollectorEngineCapability.AwsRdsKindOf(
                !reader.IsDBNull(5) && reader.GetBoolean(5), !reader.IsDBNull(6) && reader.GetBoolean(6)),
            reader.IsDBNull(7) ? 0 : reader.GetInt32(7),
            PostgresMajorVersion: reader.IsDBNull(8) ? 0 : reader.GetInt32(8),
            IsInRecovery: reader.IsDBNull(9) ? null : reader.GetBoolean(9));

    /// <summary>
    /// #6074: <c>get_collection_health</c> with <c>server_name</c> "*": one collector's liveness on every enabled server
    /// (<see cref="CollectorFleetLiveness.LivenessSql"/>, one row per server). Two reads plus two for <c>query_store_hints</c> (#8361), or one for a collector that needs an address (#12844).
    /// </summary>
    private static async Task<string> GetCollectionHealthFleetAsync(
        NpgsqlDataSource postgres, string? collector_name, int hours_back, bool full_detail, CancellationToken cancellationToken)
    {
        if (CollectorFleetLiveness.ValidateCollector(collector_name) is { } badCollector) return badCollector;
        var hoursError = McpHelpers.ValidateHoursBack(hours_back);
        if (hoursError != null) return hoursError;

        var collector = collector_name!.Trim();
        try
        {
            var windowEnd = DateTime.UtcNow;
            var windowStart = windowEnd.AddHours(-hours_back);
            ReadScope.NoteWindow(windowStart, windowEnd);

            var servers = new List<CollectorFleetLiveness.ServerFacts>();
            await using (var command = postgres.CreateCommand(FleetServersSql))
            {
                command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
                await using var reader = await command.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    servers.Add(ReadServerFacts(reader));
                }
            }

            if (servers.Count == 0)
                return McpHelpers.Status("unavailable", "No enabled server is registered, so there is no fleet to report on.");

            /* #11926, #12407: the Performance Insights collectors are judged at the cadence the per-server rows use, a per-server
               or fleet schedule override first. One read of every schedule row, resolved per server in memory, only for those collectors, so no other
               fleet answer pays a read. A failed read fails the tool: the shipped cadence would give a band the one-server read does not.
               #12147: the same for a collector whose stopped-producing check measures quiet time against its cadence. */
            if (CollectorHealthClassifier.IsPerformanceInsightsCollector(collector)
                || CollectorHealthClassifier.IsActivitySourcedCollector(collector))
            {
                var overrides = await DarlingDataReader.ReadScheduleOverridesAsync(postgres, serverId: null, cancellationToken, throwOnFailure: true);
                servers = servers
                    .Select(s => s with { FrequencyMinutes = DarlingDataReader.ResolveScheduledFrequency(collector, s.ServerId, overrides) })
                    .ToList();
            }

            var runs = new List<CollectorFleetLiveness.RunFacts>();
            await using (var command = postgres.CreateCommand(
                CollectorFleetLiveness.LivenessSql("collection_log", CollectorHealthClassifier.CanProduceThenStop(collector))))
            {
                command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
                DarlingMcpReadParameters.AddText(command, collector);
                DarlingMcpReadParameters.AddTimestamp(command, windowStart);
                DarlingMcpReadParameters.AddTimestamp(command, windowEnd);
                DarlingMcpReadParameters.AddTimestamp(command, CollectorFleetLiveness.BandWindowStart(windowEnd));
                await using var reader = await command.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    runs.Add(new CollectorFleetLiveness.RunFacts(
                        reader.GetInt32(0),
                        reader.IsDBNull(1) ? null : reader.GetDateTime(1),
                        reader.IsDBNull(2) ? null : reader.GetDateTime(2),
                        Convert.ToInt64(reader.GetValue(3), System.Globalization.CultureInfo.InvariantCulture),
                        Convert.ToInt64(reader.GetValue(4), System.Globalization.CultureInfo.InvariantCulture),
                        reader.IsDBNull(5) ? null : reader.GetString(5),
                        reader.IsDBNull(6) ? null : reader.GetString(6),
                        Convert.ToInt64(reader.GetValue(7), System.Globalization.CultureInfo.InvariantCulture),
                        Convert.ToInt64(reader.GetValue(8), System.Globalization.CultureInfo.InvariantCulture),
                        Convert.ToInt64(reader.GetValue(9), System.Globalization.CultureInfo.InvariantCulture),
                        reader.IsDBNull(10) ? null : reader.GetDateTime(10),
                        reader.IsDBNull(11) ? null : reader.GetDateTime(11),
                        reader.IsDBNull(12) ? null : reader.GetDateTime(12),
                        Convert.ToInt64(reader.GetValue(13), System.Globalization.CultureInfo.InvariantCulture),
                        CollectorFleetLiveness.ReadEmptySuccessStreak(
                            reader.IsDBNull(14) ? null : Convert.ToInt64(reader.GetValue(14), System.Globalization.CultureInfo.InvariantCulture),
                            reader.IsDBNull(15) ? null : Convert.ToDouble(reader.GetValue(15), System.Globalization.CultureInfo.InvariantCulture),
                            reader.IsDBNull(16) ? null : reader.GetString(16)),
                        reader.IsDBNull(17) ? null : reader.GetDateTime(17)));
                }
            }

            /* #8361: the scheduler does not run query_store_hints on a server whose every Query Store database is a readable
               secondary, so such a server has no run in the window. The servers with no run that the engine gap does not already
               list are asked about together, under the gate's own judgment and in two commands whatever their number (this route
               answers outside admission), so each that is one is listed under not_applicable with the readable-secondary sentence,
               the way an engine gap is, instead of beside servers whose service is down. */
            IReadOnlyDictionary<int, string>? noRunReasons = null;
            if (string.Equals(collector, DarlingGatedCollectorRows.QueryStoreSecondaryCollector, StringComparison.Ordinal))
            {
                var ran = runs.Select(r => r.ServerId).ToHashSet();
                var asked = servers
                    .Where(s => !ran.Contains(s.ServerId)
                        && CollectorEngineCapability.NotCollectedMessage(s.ServerName, s.EngineEdition, s.EngineKind, collector, s.AwsRdsKind, sqlMajorVersion: s.SqlMajorVersion, postgresMajorVersion: s.PostgresMajorVersion, postgresIsInRecovery: s.IsInRecovery) is null)
                    .ToList();
                noRunReasons = await DarlingGatedCollectorRows.QueryStoreSecondaryFleetMessagesAsync(postgres, asked, cancellationToken);
            }
            else if (CollectorAddresses.IsNeededBy(collector))
            {
                /* #12844: the runner skips a server with no address for this collector, so its missing run is a setting and not an outage. */
                var ran = runs.Select(r => r.ServerId).ToHashSet();
                var addresses = await CollectorAddresses.ReadFleetAsync(postgres, McpCommandDeadlines.ReadSeconds, cancellationToken);
                var reasons = new Dictionary<int, string>();
                foreach (var server in servers.Where(s => !ran.Contains(s.ServerId)))
                {
                    if (CollectorAddresses.MissingMessage(server.ServerName, server.EngineKind, collector, addresses.GetValueOrDefault(server.ServerId)) is { } reason)
                    {
                        reasons[server.ServerId] = reason;
                    }
                }

                noRunReasons = reasons;
            }

            return CollectorFleetLiveness.Build(collector, hours_back, windowStart, windowEnd, servers, runs, noRunReasons, full_detail);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_collection_health", ex);
        }
    }

    /// <summary>
    /// <see cref="GetCollectionHealth"/> with the skipped-slot read passed in, so a test can fail it without a store fault.
    /// Not a tool: same parameters and output otherwise.
    /// </summary>
    internal static Task<string> GetCollectionHealthWithSkippedCycleRead(
        NpgsqlDataSource postgres, string? server_name, Func<Task<SkippedCycleSummary>> skippedCycleRead, CancellationToken cancellationToken) =>
        GetCollectionHealthCoreAsync(postgres, server_name, full_detail: false, uncutText: false, logger: null, cancellationToken, skippedCycleRead);

    /// <summary>
    /// The diagnostics bundle's read: the default shape with <c>last_error</c> and <c>output_finding</c> whole. The bundle aliases the text first
    /// and cuts it afterwards, so a name that straddles the tool's own cut is never left as a prefix. Not a tool.
    /// </summary>
    internal static Task<string> GetCollectionHealthUncut(NpgsqlDataSource postgres, string? server_name, CancellationToken cancellationToken) =>
        GetCollectionHealthCoreAsync(postgres, server_name, full_detail: false, uncutText: true, logger: null, cancellationToken);

    /// <summary>The registry read behind <c>server_connection</c> on <c>get_collection_health</c> (#7590).</summary>
    internal const string ServerConnectionSql = $"""
        SELECT s.connect_down_since, s.last_connect_error, s.next_connect_attempt,
               (SELECT cl.collection_time FROM v_collection_log cl WHERE cl.server_id = s.server_id AND {CollectionCycleRow.NotCycleRowSql}
                ORDER BY cl.collection_time DESC LIMIT 1) AS last_collection
        FROM servers s WHERE s.server_id = $1
        """;

    /// <summary>The server-level connection answer for <c>get_collection_health</c>: null while the last connect succeeded, else an object saying
    /// collection is waiting on the connection, since when, the last connect error and the next retry time (#7590). A read that fails answers null: this block is
    /// additive and must not take the collector rows down with it.</summary>
    internal static async Task<object?> ReadServerConnectionAsync(
        NpgsqlDataSource postgres, int serverId, DateTime nowUtc, Microsoft.Extensions.Logging.ILogger? logger, CancellationToken cancellationToken,
        bool hasCollectorRows = true)
    {
        try
        {
            await using var command = postgres.CreateCommand(ServerConnectionSql);
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            command.Parameters.AddWithValue(serverId);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken) || reader.IsDBNull(0))
            {
                return null;
            }

            var since = DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Unspecified);
            /* A collection newer than the first failure proves a later connect worked: the flag whose clearing write was lost says nothing. */
            DateTime? lastCollection = reader.IsDBNull(3) ? null : DateTime.SpecifyKind(reader.GetDateTime(3), DateTimeKind.Unspecified);
            if (ServerHealthClassifier.EffectiveConnectDownSince(lastCollection, since) is null)
            {
                return null;
            }

            var error = reader.IsDBNull(1) ? null : reader.GetString(1);
            DateTime? next = reader.IsDBNull(2) ? null : DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Unspecified);
            return ServerHealthClassifier.ServerConnectionBlock(since, error, next, nowUtc, hasCollectorRows);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(ex, "get_collection_health: the connection state could not be read; the reply carries none");
            return null;
        }
    }

    private static async Task<string> GetCollectionHealthCoreAsync(
        NpgsqlDataSource postgres,
        string? server_name,
        bool full_detail,
        bool uncutText,
        Microsoft.Extensions.Logging.ILogger? logger,
        CancellationToken cancellationToken,
        Func<Task<SkippedCycleSummary>>? skippedCycleRead = null, int? responseByteBudget = McpResponseBudget.DefaultBytes,
        string? collector_name = null)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        try
        {
            /* #3856: through the single-flight memo, never the direct read. This statement is 29 columns per
               collector over a four-window-function subquery across seven days of collection_log, and it was
               the one surface of that scan #3738 left unmemoized when it gave the fleet rollup's twin one scan
               per minute per host (#3735). On 2026-09-21 21:3xZ the mcp role's 15 s statement_timeout cancelled
               it (57014) inside the hourly materializations' write band — first occurrence on record, and the
               retry succeeded, which is the band's signature rather than the plan's.

               nowUtc is read ONCE and used twice, deliberately: it is the instant the trailing-7-day window is
               cut from AND the reference collection_health_age_seconds is measured against, and two
               DateTime.UtcNow reads would put a payload's age on a different clock from the window it
               describes. The memo keys on (server, window start) and this call site's window start is the same
               fixed now - 7 days get_fleet_overview's rollup cuts — which is what #3856 asked to be verified
               before relying on the windows matching. It does not make the two reads INTERCHANGEABLE (the
               rollup's memo holds per-server counts off a twelve-column aggregate, not these rows; see
               GetCollectionHealthMemoizedAsync), and that is why this is its own memo rather than a filter over
               that one. */
            var nowUtc = DateTime.UtcNow;
            /* #5814: the window is fixed in code, so the tool notes it; the slow-read row and the read-latency band
               (ReadWindowBand.FixedHours) both carry these 7 days. */
            var windowStartUtc = nowUtc.AddHours(-ReadWindowBand.CollectionHealthHours);
            ReadScope.NoteWindow(windowStartUtc, nowUtc);
            var (rows, collectionHealthAgeSeconds) = await DarlingDataReader.GetCollectionHealthMemoizedAsync(
                postgres, resolved.ServerId, windowStartUtc, nowUtc, cancellationToken);

            /* #14511: a logged name is accepted even when the catalog does not hold it, because this read lists it. */
            var asked = string.IsNullOrWhiteSpace(collector_name) ? null : collector_name.Trim();
            if (asked is not null && !rows.Any(r => string.Equals(r.CollectorName, asked, StringComparison.Ordinal)))
            {
                if (CollectorFleetLiveness.ValidateCollector(asked) is { } unknownCollector) return unknownCollector;
                asked = CollectorCatalog.Find(asked)!.Name;
            }

            /* #4938: a collector's run time, read fresh and AFTER the memo. The rows above are held for a minute and
               the run time is an operator setting, so a time that was just set shows on the next call. It is never an
               input to the band: HealthStatus is classified from the shipped cadence inside the aggregate.
               #13585: a collector with a run time and no run in the window comes beside the rows, so no count or sweep figure reads it. */
            var (runTimesRead, runTimes, noRunRows) = await ExplainingRead.OrElseAsync<(bool, IReadOnlyDictionary<string, CollectorRunTimeReading>, IReadOnlyList<CollectorNoRunRow>)>(
                async ct =>
                {
                    var (readings, noRun) = await DarlingCollectorRunTimeReader.ReadAsync(postgres, resolved.ServerId, rows, nowUtc, logger, ct);
                    return (true, readings, noRun);
                },
                (false, new Dictionary<string, CollectorRunTimeReading>(), []),
                ex => logger?.LogWarning(ex, "The collector run times could not be read, so {Tool} answers without them.", "get_collection_health"), cancellationToken);
            if (asked is not null)
                noRunRows = noRunRows.Where(r => string.Equals(r.CollectorName, asked, StringComparison.Ordinal)).ToList();
            /* One read answers both, so both are not known together. */
            string WithUnread(string json) => McpHelpers.WithTrueFlags(json, ("never_ran_read_failed", !runTimesRead), ("run_times_read_failed", !runTimesRead));

            static object NoRunCollectionHealthRow(CollectorNoRunRow r) => new
            {
                collector = r.CollectorName,
                status = r.Status,
                message = r.Message,
                last_run = McpHelpers.FormatUtcInstant(r.LastRunTime),
                last_success = McpHelpers.FormatUtcInstant(r.LastSuccessTime),
                run_at = r.RunTime.RunAt,
                next_run_utc = r.RunTime.NextRunUtcText,
                run_time_note = r.RunTime.SkippedDayNote,
            };

            if (rows.Count == 0)
            {
                /* #7590: a server whose connect is failing may have no collector rows in the window (the outage outlasted it, or retention
                   dropped them), and that is exactly when the reason matters most. The word stays unavailable, as it is without a failed
                   connect, and the connection block and its sentence are there whatever the log holds. */
                var downConnection = await ReadServerConnectionAsync(postgres, resolved.ServerId, DateTime.UtcNow, logger, cancellationToken, hasCollectorRows: false);
                if (downConnection is null && noRunRows.Count == 0)
                    return WithUnread(McpHelpers.Status("unavailable", "No collection health data available."));

                var noData = downConnection is null
                    ? "No collection health data available."
                    : "No collection health data available. " + JsonSerializer.SerializeToElement(downConnection, McpHelpers.JsonOptions).GetProperty("message").GetString();
                if (noRunRows.Count == 0)
                {
                    return WithUnread(JsonSerializer.Serialize(new
                    {
                        status = "unavailable",
                        message = noData,
                        server = resolved.DisplayName,
                        server_connection = downConnection,
                    }, McpHelpers.JsonOptions));
                }

                /* #13585: nothing was read, so no verdict and no counts, only the scheduled collectors. */
                return JsonSerializer.Serialize(new
                {
                    status = "unavailable",
                    message = noData,
                    server = resolved.DisplayName,
                    server_connection = downConnection,
                    collectors = noRunRows.Select(NoRunCollectionHealthRow).ToList(),
                }, McpHelpers.JsonOptions);
            }

            /* Click-through 5: on a SQL Server that does not have Always On, the two AG collectors run, find nothing and
               log HEALTHY with zero rows, and the zero-output sentence then called a persistent zero something that "needs a
               look". They are shown as not applicable instead (a not_collected row saying why), exactly where the server's
               latest properties say Always On is off. A server with no properties row yet makes no claim. The rows still
               feed the sweep arithmetic below: this only changes what the response lists. An AG collector whose band is not
               HEALTHY keeps its real row (L5): a failing collector must keep its Last Error. */
            var alwaysOnOff = await DarlingGatedCollectorRows.AlwaysOnOffAsync(postgres, resolved.ServerId, cancellationToken);

            /* #6912: a collector that does not run on this server's engine reads not_collected whatever it logged before the gate existed.
               Its older runs would otherwise band it FAILING for the whole seven-day window. Left out of every row list, count and sweep
               figure below, and listed once as not_collected with the engine's own sentence. */
            var engineGate = await DarlingGatedCollectorRows.ReadEngineGateAsync(postgres, resolved.ServerId, resolved.DisplayName, cancellationToken);
            var runningRows = engineGate is null ? rows : engineGate.RowsThatRun(rows);

            List<CollectorHealth> shownRows = alwaysOnOff
                ? DarlingGatedCollectorRows.RowsShownWhenAlwaysOnOff(runningRows)
                : runningRows;

            /* #8361: on a server whose every Query Store database is a readable secondary the scheduler does not run
               query_store_hints (nothing it could read), so its row reads HEALTHY with zero rows while its last run is recent and
               STOPPED once the gate has held it off past the cutoff. Shown as not_collected with the readable-secondary sentence
               instead, the way the Always On rows are, under the gate's own judgment: the newest health capture decides while the
               query_store_health collector's effective schedule lets it refresh on this server; a frozen capture is overruled by a
               PRIMARY or SECONDARY stored replica role, and under any other role the newest successful query_store run newer than the
               capture decides by the databases it found to read (some found, the capture is left out; none found, it stands; no
               such run, the role decides); a failing or denied row keeps its own. Only the listing changes: the rows still feed
               the sweep arithmetic below. */
            var queryStoreSecondary = await DarlingGatedCollectorRows.QueryStoreSecondaryMessageAsync(postgres, resolved.ServerId, resolved.DisplayName, cancellationToken);
            if (queryStoreSecondary is not null)
                shownRows = DarlingGatedCollectorRows.RowsShownWhenQueryStoreSecondary(shownRows);

            /* #11334: the Query Store plan fetch's pending set, from the newest run's row. */
            var planFetchPending = asked is null or QueryStoreWideReadGuard.QueryStoreRawCollector
                ? await DarlingDataReader.ReadCollectionHealthPlanFetchPendingAsync(postgres, resolved.ServerId, windowStartUtc, cancellationToken)
                : null;
            /* #14511: a collector with nothing to report is a name only. A plan fetch backlog is something to report. */
            bool IsNameOnly(CollectorHealth r) =>
                (IsCollectionHealthCompactEligible(r) || IsCollectionHealthExplainedZero(r))
                && !(planFetchPending?.Pending > 0 && string.Equals(r.CollectorName, QueryStoreWideReadGuard.QueryStoreRawCollector, StringComparison.Ordinal));
            var healthyNames = shownRows.Where(r => IsNameOnly(r) && r.RowsStored > 0).Select(r => r.CollectorName).ToList();
            var healthyZeroNames = shownRows.Where(r => IsNameOnly(r) && r.RowsStored == 0).Select(r => r.CollectorName).ToList();
            var listedRows = full_detail ? shownRows : shownRows.Where(r => !IsNameOnly(r)).ToList();
            /* #4198's second cut: a row that fails the predicate above used to keep the full ~30-field shape
               below regardless of full_detail. Measured on both SKUs' #4198 fixtures that alone could not clear
               the response budget -- the weight is 30+ small fields times every row that needs a look, which
               previewing free text cannot touch -- so that row now gets PartialCollectionHealthRow instead,
               unless full_detail=true asks for everything. */
            var result = listedRows.Select(r =>
            {
                runTimes.TryGetValue(r.CollectorName, out var runTime);
                return full_detail
                    ? (object)FullCollectionHealthRow(r, runTime)
                    : PartialCollectionHealthRow(r, runTime, uncutText ? int.MaxValue : ErrorMessagePreviewLength, uncutText ? int.MaxValue : OutputFindingPreviewLength);
            });
            result = result.Concat(noRunRows.Select(NoRunCollectionHealthRow));
            var notCollected = (await DarlingGatedCollectorRows.AppendAsync(postgres, resolved.ServerId, resolved.DisplayName, rows, cancellationToken)).ToList();
            if (alwaysOnOff)
                notCollected.AddRange(DarlingGatedCollectorRows.AlwaysOnOffRows(runningRows));
            if (queryStoreSecondary is not null)
                notCollected.AddRange(DarlingGatedCollectorRows.QueryStoreSecondaryRows(runningRows, queryStoreSecondary));
            if (engineGate is not null)
                notCollected.AddRange(engineGate.NotCollectedRows(rows));

            var alertReads = AlertReadFailureCounter.Shared.ReadFor(resolved.ServerId.ToString(CultureInfo.InvariantCulture));
            /* #3453: the build that is answering. ProductVersion() keeps the prerelease suffix, which names the nightly. */
            object service = new
                {
                    version = DarlingCliCommands.ProductVersion(),
                    /* The SAME instant alert_read_health.counting_since carries below, deliberately: both
                       mean "when this process came up", and a second clock for one fact would put two
                       near-identical stamps on one payload whose skew a reader would have to explain
                       away. Round-trip "o", matching every other stamp on this response. */
                    started_at = McpHelpers.FormatUtcInstant(alertReads.CountingSinceUtc),
                    /* The rung this BUILD expects - the compiled constant, never a literal, so the field
                       moves with every future migration by construction. Deliberately NOT the store's
                       migrated rung: that is a store read with its own failure modes, and the pair
                       version-plus-expectation is the build's half of "what is actually running". The
                       startup migration pass is what makes the two rungs agree on a healthy install. */
                    compiled_schema_version = StorageVersion.SchemaVersion
                };

            if (asked is not null)
            {
                string NameOf(object row) => McpResponseBudget.CollectorNameOf(row, McpHelpers.JsonOptions);
                var logged = shownRows.Find(r => string.Equals(r.CollectorName, asked, StringComparison.Ordinal));
                var oneRow = logged is not null
                    ? FullCollectionHealthRow(logged, runTimes.GetValueOrDefault(asked))
                    : noRunRows.Select(NoRunCollectionHealthRow).Concat(notCollected).FirstOrDefault(r => string.Equals(NameOf(r), asked, StringComparison.Ordinal));
                if (oneRow is null
                    && await DarlingGatedCollectorRows.NotCollectedMessageAsync(postgres, resolved.ServerId, resolved.DisplayName, asked, cancellationToken) is { } gap)
                {
                    oneRow = new { collector = asked, status = DarlingGatedCollectorRows.NotCollectedStatus, message = gap };
                }

                var connection = await ReadServerConnectionAsync(postgres, resolved.ServerId, nowUtc, logger, cancellationToken);
                if (oneRow is null)
                {
                    return WithUnread(JsonSerializer.Serialize(new
                    {
                        status = "unavailable",
                        message = $"{asked} has no run on {resolved.DisplayName} in the last 7 days. get_collector_schedules says whether it is enabled.",
                        server = resolved.DisplayName,
                        server_connection = connection,
                        service,
                    }, McpHelpers.JsonOptions));
                }

                var sources = await DarlingDataReader.ReadCollectionHealthReadSourcesAsync(postgres, resolved.ServerId, windowStartUtc, cancellationToken);
                return WithUnread(DarlingDataReader.WithPlanFetchPending(McpHelpers.WithCollectorReadSource(JsonSerializer.Serialize(new
                {
                    server = resolved.DisplayName,
                    server_connection = connection,
                    service,
                    collectors = new[] { oneRow },
                    collection_health_age_seconds = collectionHealthAgeSeconds,
                }, McpHelpers.JsonOptions), sources), planFetchPending));
            }

            static object FullCollectionHealthRow(CollectorHealth r, CollectorRunTimeReading? runTime) => new
            {
                collector = r.CollectorName,
                status = r.HealthStatus,
                total_runs = r.TotalRuns,
                successes = r.SuccessCount,
                errors = r.ErrorCount,
                /* #3754: runs whose XE session was missing or could not be created (SESSION_MISSING). Its
                   own number rather than folded into errors, because it is not one: it feeds no band (the
                   capture-down story is the self-alert's) and it is not a grant. Until now the status reached
                   this surface as total_runs and nothing else, so a collector whose every run was
                   SESSION_MISSING read `errors 0` beside a FAILING band and an output_finding that said it had
                   read and found nothing. It is the second count output_finding reads as "could not read".
                   0 for every collector that reads no XE session. */
                session_missing = r.SessionMissingCount,
                /* Deliberate 1s lock-timeout yields (#1805) — benign, distinct from errors; clustering
                   here is a lock-contention signal about the monitored server. */
                yields = r.YieldCount,
                /* #2804: runs the #2673 wall-clock budget gave up on. Unlike a yield, which retries, an
                   abandoned cycle stored nothing and advanced no watermark — it is data LOSS, and it is
                   the reason a WARNING here may have nothing to do with `errors`. Before this it reached
                   the surface only inside note_summary's prose, so there was no number to threshold,
                   alert or trend on. */
                abandoned = r.AbandonedCount,
                abandon_rate_pct = Math.Round(r.AbandonRatePercent, 2),
                failure_rate_pct = Math.Round(r.FailureRatePercent, 1),
                avg_duration_ms = Math.Round(r.AvgDurationMs, 0),
                /* #2460: the mean above is a blend whenever a collector's runs come in two sizes, and
                   on this fleet one of them plainly does — query_store averaged 13,834 ms over 1,155
                   runs where 958 yielded nothing at ~36 ms, which puts the other 197 at ~80,900 ms
                   each. p95 is what a HEAVY run of this collector costs and is what the peak-cycle
                   arithmetic below is built from; max is carried beside it so a routine tail can be
                   told from a single pathological cycle, which is the one thing a max alone cannot
                   say about itself. Read the three together: avg ~= p95 ~= max is one population,
                   avg << p95 is two, and p95 << max is one bad run. */
                p95_duration_ms = Math.Round(r.P95DurationMs, 0),
                max_duration_ms = Math.Round(r.MaxDurationMs, 0),
                /* #3017: what the spend BOUGHT, beside what it cost. Every field above this line
                   describes cost — the run count, the three durations, and the sweep-pressure roll-up
                   built from them — and none of them said whether any of it bought anything. The rows
                   figure lived on get_collector_cost, a different tool over a different (hourly,
                   fleet-wide) series, so correlating spend against output was a join a caller had to
                   know to make.

                   Measured: pg_deadlocks was the single dearest collector on a managed store —
                   49,258,335 ms over 79,333 runs in seven days, about 13.7 h/week — and stored zero
                   rows. THAT ZERO WAS CORRECT: the reader was working on all 50 targets and there were
                   no deadlocks to find. Which is exactly why this is a fact placed beside the cost and
                   NOT a band — a verdict keyed on cost-plus-zero-rows fires on the healthy quiet
                   install rather than the blind one, the cry-wolf failure #1852 exists to prevent.

                   Flat rather than a nested block like `fanout`: the denominator these are read against
                   is total_runs, which is already flat on this row, and nesting the numerator away from
                   its denominator would be the half-a-ratio shape the block would have existed to
                   prevent. runs_with_rows is get_pg_blocking's captures_with_blocking move — 12 rows
                   over 3 of 79,333 runs is a different collector from 12 rows over all of them. */
                rows_stored = r.RowsStored,
                runs_with_rows = r.RunsWithRows,
                productive_run_pct = Math.Round(r.ProductiveRunPercent, 1),
                last_success = McpHelpers.FormatUtcInstant(r.LastSuccessTime),
                last_run = McpHelpers.FormatUtcInstant(r.LastRunTime),
                last_error = r.LastError,
                /* #3010: WHEN that error was, which the field never carried. `last_error` is a single slot
                   holding the newest ERROR/PERMISSIONS message in the window, and it was served with no
                   timestamp beside it — so a condition from six days ago, on a code path the collector no
                   longer takes, reads exactly like one from the last cycle.

                   That is not hypothetical. `pg_deadlocks` moved from the in-database pg_read_file route
                   to the RDS log API; its PERMISSIONS rows stop dead at the cutover and every cycle since
                   has been a SUCCESS on all 50 targets. Six days later this tool still reported HEALTHY,
                   errors 0, a reassuring note, AND `permission denied for function pg_read_file`. Every
                   element was individually true and together they described a server being refused right
                   now, which was false. A bug report was filed on exactly that reading.

                   So all three ride together: the instant of the newest failure of either class, the
                   instant of the newest DENIAL specifically, and the derived answer to the only question a
                   reader actually has — is this current, or a fossil. */
                last_error_at = McpHelpers.FormatUtcInstant(r.LastErrorTime),
                last_denied_at = McpHelpers.FormatUtcInstant(r.LastDeniedTime),
                denied_since_last_success = r.DeniedSinceLastSuccess,
                /* #3017's third term, and the whole reason this waited for #3010. rows_stored = 0 spans
                   two collectors that want opposite actions: one that read and found nothing, and one
                   that could not read. denied_since_last_success is what separates them, so the finding
                   sits directly beneath it and names which reading applies. Null when the collector
                   stored something — a note that fires on the healthy case is how a signal teaches
                   people to ignore it (FormatPeakCycleNote's own reasoning).

                   Composed from the shared formatter, like note_summary above, so the web table and any
                   other consumer cannot re-derive the sentence differently. Reading the predicate here
                   does not band on it: this is display text and HealthStatus never sees it. */
                output_finding = r.OutputFinding,
                /* #3819: whether this collector STOPPED producing, and the three facts behind it. A named
                   skip means one thing on a collector that never produced here (the Aurora
                   optional-extension class, a legitimate resting state) and the opposite on one that was
                   producing until a restart or an upgrade — and until now the row read the same both
                   ways. Worse, the band agreed with the benign reading for a full day: the ladder's skip
                   arms need a window with NO success in it, so a regressed collector never reaches them
                   and reads HEALTHY until its last productive cycle ages past the FAILING cutoff.

                   rows_in_prior_7d and the finding are null unless the flag is true. The rows figure is
                   rows_stored above, served under its own name only when no refused run stored rows
                   (#13143), so the name cannot claim a scope the row does not support. last_productive_at rides
                   unconditionally — "when did this last store anything" is worth answering on every row.

                   Composed from the shared classifier, like output_finding and note_summary above, so no
                   consumer re-derives either the predicate or the sentence differently. */
                /* #3885 widened the flag from the skip class to EITHER regression class: a collector
                   recording SUCCESS with zero rows on three consecutive runs after a productive history
                   has stopped doing what it used to do just as surely as one reporting a skip word, and
                   that class is strictly harder to see — its successes are fresh, so no staleness reading
                   moves and the row read HEALTHY for a fortnight on 41 of 43 servers of the largest
                   production store. One field, one finding slot, one fleet count, because the two classes
                   are disjoint by construction and an operator asks one question of them.

                   zero_row_success_runs rides unconditionally, like last_productive_at: "how many runs
                   have stored nothing" is worth answering on every row, and on a HEALTHY row below the
                   N=3 boundary it is exactly what says how close this collector is to it. */
                regressed_from_productive = r.AnyRegression,
                last_productive_at = McpHelpers.FormatUtcInstant(r.LastProductiveTime),
                rows_in_prior_7d = r.AnyRegression && !(r.RegressedFromProductive && CollectorHealthClassifier.StoresRowsWhileRefused(r.LastNonSkipTime, r.LastProductiveTime))
                    ? r.RowsStored
                    : (long?)null,
                regression_finding = r.AnyRegressionFinding,
                zero_row_success_runs = r.TrailingZeroRowSuccessRuns,
                /* #1837: what a NON-failing run reported — an enumeration that came back with 0 items,
                   items whose enumeration probe failed. note_count == total_runs means every run in the
                   window came back that way, which is the "collecting nothing for weeks" case that reads
                   as HEALTHY (correctly — an empty target is not a fault) and needs saying out loud. */
                last_note = r.LastNote,
                note_count = r.NoteCount,
                /* #1852: whether the store saw user databases on this target in the same window. The
                   fact that separates "nothing to collect" from "collecting nothing" — a caller
                   diagnosing an empty collector gets it as a boolean instead of parsing it out of the
                   sentence below. False also means "no inventory to go on", never "no databases". */
                target_has_user_databases = r.TargetHasUserDatabases,
                /* The same string both WPF grids render, composed on this side so the web dashboard and
                   any other consumer cannot re-derive it differently. */
                note_summary = CollectorHealthClassifier.FormatCollectionNote(
                    r.LastNote, r.NoteCount, r.TotalRuns, r.CollectorName, r.TargetHasUserDatabases, r.RecoveredNote),
                /* #2472: the per-database breakdown of a collector that fans out, null for one that does
                   not. Emitted as a nested object rather than sibling fields so a consumer cannot read a
                   slowest item without the width it has to be judged against — the parts only mean
                   something together, computed here so every consumer gets the same arithmetic instead of
                   three of them inventing it.

                   #3502: `slowest_share_pct` is the verdict — the slowest item's share of the whole pass,
                   which is what the width-versus-concentration decision turns on. `dominance` stays for
                   continuity as the evenness ratio (slowest against the MEAN item); its ceiling is `items`,
                   so at width it reads high with no concentration behind it, which is exactly how it got
                   read as a verdict it never was. Share is non-null wherever dominance is: it is derived
                   from it, so the two cannot drift apart or describe different runs.

                   This is the thing avg/p95/max structurally cannot say: they aggregate over runs, and one
                   run is one blended row however many databases it covered. */
                fanout = r.FanoutDominance is null ? null : new
                {
                    items = r.FanoutItems,
                    /* #5813: a query_store database whose read the time budget ended is stored under its plain
                       name (the column is an identity); the words are added here, from its budget-sized cost. */
                    slowest = QueryStoreReadBudget.RenderSlowestItem(r.CollectorName, r.SlowestItem, r.SlowestItemMs),
                    slowest_ms = r.SlowestItemMs,
                    run_ms = r.SlowestRunDurationMs,
                    slowest_share_pct = Math.Round(r.FanoutSlowestSharePercent!.Value, 2),
                    dominance = Math.Round(r.FanoutDominance.Value, 2)
                },
                /* #4938: the collector's run time, appended after the last field so nothing a consumer indexes by
                   position moved. run_at is the configured time as HH:MM on the monitored server's clock; null
                   means the collector has no run time. next_run_utc is when it is next due, UTC: the run time plus
                   the server's fixed spread, and the time of this read when the collector is due now. Null with a
                   run_at present means the collector is disabled. run_time_note is set only when a day was skipped:
                   no run for longer than the stale line while the next slot is still ahead. None of the three is a
                   band input. */
                run_at = runTime?.RunAt,
                next_run_utc = runTime?.NextRunUtcText,
                run_time_note = runTime?.SkippedDayNote
            };

            /* #2296: the roll-up that makes half-rate collection visible. Every collector on a saturated
               server reads HEALTHY — from each one's own seat nothing is wrong — so the condition only
               existed as a service-log warning ("collection body has not completed … skipping relaunch").
               The verdict compares the collectors' combined execution demand (average duration amortized
               by cadence) against the minute the fastest cadence holds; heaviest_collectors names where
               the budget goes, which is the actionable half of the answer.

               #4999: of the collectors that run IN the body only. A collector that runs detached (every
               daily one, and query_store, plan_correction, pg_wait_sampling) runs beside the body, so its
               single-run cost is not a cost the body pays: charged to it, index_object_stats read as the
               collector that owns a body it never ran in. One filter feeds both readings, so the roll-up and
               the heaviest list describe the same population. */
            var pressure = SweepPressureClassifier.Compute(SweepBodyCollectors(runningRows));
            /* #6384: the ranking and its rounding are SweepPressureReport.HeaviestOf's, the one the viewer's Heaviest
               Collectors panel runs too. Only the run time is joined here. */
            var heaviest = HeaviestCollectorRows(runningRows, runTimes);

            /* #2446: the collector that owns the most of ONE sweep, which is a different collector from
               the ones above whenever it is infrequent enough for amortization to hide it. Named on every
               server, not only on BODY_OVERRUN — knowing where a body's time concentrates is worth having
               before it is a problem, and this is exactly the row heaviest_collectors ranks out of sight. */
            var peakCollector = pressure.PeakCollectorName == null ? null : new
            {
                collector = pressure.PeakCollectorName,
                /* #2460: what one aligned body is charged for this collector — its p95, floored at its
                   mean — with the mean kept beside it, because on a bimodal collector the GAP between
                   the two is the finding. amortized_ms_per_minute stays derived from the mean: that is
                   what amortization means, and a rate built from a tail would claim work the server
                   never sustains. */
                peak_run_ms = Math.Round(pressure.PeakCollectorPeakRunMs, 0),
                avg_duration_ms = Math.Round(pressure.PeakCollectorAvgDurationMs, 0),
                frequency_minutes = pressure.PeakCollectorFrequencyMinutes,
                amortized_ms_per_minute = Math.Round(pressure.PeakCollectorAvgDurationMs / pressure.PeakCollectorFrequencyMinutes, 0),
                pct_of_sweep_budget_per_run = Math.Round(pressure.PeakCollectorPeakRunMs / SweepPressureClassifier.SweepBudgetMs * 100.0, 1)
            };
            var peakCycleNote = WithP95Basis(SweepPressureClassifier.FormatPeakCycleNote(pressure), runningRows, full_detail ? P95BucketBasisSentence : P95BucketBasisShort);

            /* #3013: the alerting layer's own store reads, which appear on no other health surface. A
               condition check that cannot read the store logs one line and skips — correctly, since firing
               on absent evidence fabricates an alert — but the skip is not a collector run, so it writes no
               collection_log row and every field above this line stays green while the alert pass goes
               blind one condition at a time. The key is derived the way THIS SKU's alert pass derives it
               (invariant), so the read and the write land in the same bucket; AlertReadFailureSurfaceTests
               pins that agreement from source rather than trusting it. */
            /* #5735: the collection loop's skipped slots over the last 24 h, read fresh and OUTSIDE the one-minute
               collector-health memo above (the rows are not collectors, so the collector half never carries them, and a
               row just written must not show a minute late). One bounded range scan on the watermark index, at the same
               read deadline as every other read in this tool. The block is the one supplementary figure in the payload
               (the collector rows, the sweep verdict and the caveats are the answer), so a failed read degrades the block
               to status "unavailable" with its figures null, rather than removing the whole payload from the tool an
               operator reaches for when collection looks wrong. Cancellation still propagates. */
            var skippedCycles = await ReadSkippedCyclesOrNullAsync(
                skippedCycleRead ?? (() => SkippedCycleReader.GetSkippedCycleSummaryAsync(
                    postgres, resolved.ServerId, commandTimeoutSeconds: McpCommandDeadlines.ReadSeconds, cancellationToken: cancellationToken)),
                logger);

            /* #3691: wraps the whole payload rather than sitting in it as a property — McpHelpers.JsonOptions
               WRITES nulls, so a property would ship analysis_caveats: null on every clean answer — and it reads
               the process-wide ledger because the scheduled sweep builds a fresh analysis service per pass.
               A different layer from the collector rows above: 43 healthy collectors above a family the pass timed out reading. */
            var collectionCaveats = await DarlingCollectionCaveatReader.ReadAsync(postgres, resolved.ServerId, logger, cancellationToken);
            /* #6180, #12204, #12214: full_detail serves ~30 fields for every collector (52 KB measured), past the shared response target.
               Past the budget whole rows are left off by need: the appended rows first, then the healthy rows, the explained zeros, the
               HEALTHY rows that need a look, the rows with a band other than HEALTHY, and last the rows with an error or a denial. The
               logged rows come first in collectorRows and rank by their own state, the rows appended after them rank last, and the reply
               says how many rows it kept and names every row it leaves off.
               The reply is built per count so the caveats attached below count against the budget too. */
            var cutEntries = result
                .Select((row, index) => index < listedRows.Count
                    ? (Row: row, Names: (IReadOnlyList<string>)[listedRows[index].CollectorName], Rank: CollectionHealthCutRank(listedRows[index]))
                    /* #13585: a collector with no run follows the logged rows and is cut like a row with a band other than HEALTHY. */
                    : (Row: row, Names: [noRunRows[index - listedRows.Count].CollectorName], Rank: McpResponseBudget.CollectionHealthCutRank(false, false, CollectorDetailNote.NoRecentRunStatus, 0, 0)))
                .ToList();
            /* #14511: by default the collectors this server does not run are grouped by reason. */
            cutEntries.AddRange(full_detail
                ? notCollected.Select(row => (row, (IReadOnlyList<string>)[McpResponseBudget.CollectorNameOf(row, McpHelpers.JsonOptions)], McpResponseBudget.CutAppended))
                : CollectorEngineCapability.GroupNotCollected(notCollected.Select(NotCollectedFactsOf))
                    .Select(g => ((object)new { reason = g.Reason, collectors = g.Collectors }, g.Collectors, McpResponseBudget.CutAppended)));
            var collectorsTotal = shownRows.Count + noRunRows.Count + notCollected.Count;
            /* #6254: the Query Store collector's newest read source, when it has one. Empty with the replica setting off, and then the
               reply is the one it was before. Read after the memo like the run times above: it is a fact about the newest run. */
            var readSources = await DarlingDataReader.ReadCollectionHealthReadSourcesAsync(postgres, resolved.ServerId, windowStartUtc, cancellationToken);
            /* #7590: the server-level answer. Null (and so absent from the reply) while the last connect succeeded. */
            var serverConnection = await ReadServerConnectionAsync(postgres, resolved.ServerId, nowUtc, logger, cancellationToken);
            Func<IReadOnlyList<(object Row, IReadOnlyList<string> Names, int Rank)>, IReadOnlyList<(object Row, IReadOnlyList<string> Names, int Rank)>, string> healthReply = (keptEntries, leftOffEntries) => WithUnread(DarlingDataReader.WithPlanFetchPending(McpHelpers.WithCollectorReadSource(DarlingCollectionCaveatReader.AttachToJson(JsonSerializer.Serialize(CollectionCaveatLedger.Shared.Attach(McpResponseBudget.WithNamesAfter(WithoutNullKeys(new
            {
                server = resolved.DisplayName,
                /* #7590: set only while the service cannot connect to this server. The collector rows below are the last runs from before the
                   connection failed, so none of them is being run now: this says collection is waiting on the connection and does not relabel them. */
                server_connection = serverConnection,
                /* #3453: the build-attribution read. Nothing else on the MCP surface says WHAT build is
                   answering: counting_since moving proves a RESTART (a crash-restart reads identically to
                   an install), and a capability fingerprint identifies a build only when the change in
                   question happens to move one. The version is this assembly's informational version
                   through the SAME method the CLI's --version verb prints, so the two surfaces cannot
                   drift; the nightly stamp lives in its prerelease suffix, which is exactly what
                   distinguishes one nightly from the next and why this is ProductVersion() and not a
                   display-normalized form that would strip it. */
                service,
                /* #3013: a BLOCK rather than flat fields, unlike #3017's row-level output figures. There the
                   denominator (total_runs) was already on the row, so nesting the numerator away from it
                   would have split a ratio; here neither number exists on the response yet, so the block is
                   what keeps them together. Deliberately not a band and not a status input: any threshold
                   over it would have to guess how many blind reads make alerting unhealthy, and a wrong
                   guess on THIS surface fails in the direction #3013 is about. */
                alert_read_health = AlertReadHealthBlock(alertReads, full_detail ? AlertReadFailureCounter.WindowNote : AlertReadFailureCounter.ShortWindowNote),
                /* #5735: always present; zero is a real answer (status ok, count_24h 0, slots 0, the rest null), so a missing
                   field never reads as "none". A failed read is status unavailable with every figure null. On this SKU a slot is one scheduled run of one collector. */
                skipped_cycles = SkippedCyclesBlock(skippedCycles),
                sweep_pressure = new
                {
                    busy_ms_per_minute = Math.Round(pressure.BusyMsPerMinute, 0),
                    busy_percent = Math.Round(pressure.BusyPercent, 1),
                    verdict = pressure.Verdict,
                    /* #2446: the second dimension, and deliberately NOT folded into verdict. verdict
                       answers "does sustained demand fit the cadence on average"; this answers "does one
                       scheduled body fit at all". They disagree exactly when an infrequent heavy collector
                       owns most of a single sweep — which an amortized number cannot see by construction,
                       since dividing by that collector's own long cadence is what makes it small. Its own
                       vocabulary (FITS / BODY_OVERRUN) so it can never be read as a fourth verdict band,
                       and its own field so a fleet scan can filter on it. */
                    peak_cycle_ms = Math.Round(pressure.PeakCycleMs, 0),
                    peak_cycle_percent = Math.Round(pressure.PeakCyclePercent, 1),
                    peak_cycle_risk = pressure.PeakCycleRisk,
                    peak_collector = peakCollector,
                    peak_cycle_note = string.IsNullOrEmpty(peakCycleNote) ? null : peakCycleNote,
                    heaviest_collectors = heaviest,
                    note = pressure.Verdict switch
                    {
                        SweepPressureClassifier.Saturated =>
                            "The collection body cannot finish inside its cadence: relaunches are skipped every cycle and this server collects at a multiple of its configured interval, while each collector above correctly reads healthy from its own seat. The lever is capacity or placement (lighter or fewer scheduled collectors, a longer cadence, or a collector closer to the target), not collector repair.",
                        SweepPressureClassifier.AtRisk =>
                            "The collection body's average demand is close to its cadence; variance will intermittently push it over, skipping relaunches and stretching the delivered interval.",
                        _ => null
                    }
                },
                /* #3017: the windows, said once for the whole array rather than repeated on all ~41
                   rows. It names the window rows_stored/runs_with_rows were counted over — the same
                   fixed trailing seven days as total_runs and the durations, out of one aggregate, so
                   cost and output on a row can never describe different runs — and DISCLAIMS the one it
                   did not read: get_collector_cost's hourly series over the caller's own days_back and
                   across every server at once. That disclaiming is #3027's discipline one level down; a
                   sentence claiming both windows were read here would be the same defect it was written
                   to avoid. It also says outright that rows are what a run STORED and never what the
                   monitored engine counted, because nothing on this surface measures the second. */
                output_note = full_detail ? CollectorHealthClassifier.OutputWindowNote : null,
                /* #4198: what the default cut left out and how to get it back, read fresh every call rather
                   than a static sentence — full_detail=true changes compactCount to 0, so the note always
                   describes what THIS response actually did instead of what the argument nominally requested. */
                collector_detail_note = full_detail
                    ? CollectorDetailNote.FullDetail
                    : CollectorDetailNote.BuildDefault(healthyNames.Count, healthyZeroNames.Count, shownRows.Count, notCollected.Count, noRunRows.Count),
                /* #6180: the response-size cut, observed (see healthReply above). Null note and false flag when every collector fit.
                   #12204: a cut reply also carries collectors_omitted, the names of the rows left off, written after collectors_total. */
                truncated = leftOffEntries.Count > 0,
                collectors_returned = collectorsTotal - leftOffEntries.Sum(e => e.Names.Count),
                collectors_total = collectorsTotal,
                size_note = leftOffEntries.Count > 0
                    ? McpResponseBudget.CollectionHealthSizeNote(leftOffEntries.Sum(e => e.Names.Count), collectorsTotal, full_detail)
                    : null,
                collectors = keptEntries.Where(e => full_detail || e.Rank != McpResponseBudget.CutAppended).Select(e => e.Row).ToList(),
                healthy_collectors = full_detail ? null : healthyNames,
                healthy_zero_rows_collectors = full_detail ? null : healthyZeroNames,
                not_collected = full_detail ? null : keptEntries.Where(e => e.Rank == McpResponseBudget.CutAppended).Select(e => e.Row).ToList(),
                /* #3856: how old the collector half of this payload is, in whole seconds — the same field, the
                   same name and the same semantics get_fleet_overview has carried since #3735, because it is
                   now the same kind of reading: one 7-day scan per minute per host per server, shared by every
                   get_collection_health call of that minute. 0 means this call's own statement produced it.

                   Published UNCONDITIONALLY, including on the 0, for the self-proving-flag reason (#3574's
                   visibility, #3735's own): a memo whose hit is indistinguishable from a fresh read has not
                   reported, and a caller watching a collector it just fixed needs to know whether it is reading
                   a minute-old answer before concluding the fix did not take. Trailing, after collectors, so
                   nothing an existing consumer indexes by position moved in a reply that fits — the same placement
                   rule every column of the statement behind it follows. A cut reply carries collectors_omitted after
                   collectors_total (#12204), so the keys after that one sit a place later in it. */
                collection_health_age_seconds = collectionHealthAgeSeconds
            }, "output_note", "healthy_collectors", "healthy_zero_rows_collectors", "not_collected"), "collectors_total", "collectors_omitted", leftOffEntries.SelectMany(e => e.Names).ToList(), McpHelpers.JsonOptions), resolved.ServerId, McpHelpers.JsonOptions), McpHelpers.JsonOptions), collectionCaveats), readSources), planFetchPending));
            return responseByteBudget is int budget
                ? McpResponseBudget.FitPrefixByRank(cutEntries, e => e.Rank, healthReply, budget).Json
                : healthReply(cutEntries, []);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_collection_health", ex);
        }
    }

    /// <summary>The <c>status</c> word of a <c>skipped_cycles</c> block that was read.</summary>
    internal const string SkippedCyclesRead = "ok";

    /// <summary>
    /// The <c>status</c> word of a <c>skipped_cycles</c> block whose read failed: this server may have skipped slots and the
    /// read could not say. Every figure on that block is then null, which is not the zero a real empty window reports.
    /// </summary>
    internal const string SkippedCyclesUnavailable = "unavailable";

    /// <summary>
    /// #5735: runs the skipped-slot read and returns null when it fails, so the caller can degrade the block instead of losing the payload.
    /// Cancellation propagates. Every other failure is logged once and swallowed, as <see cref="DarlingCollectionCaveatReader"/> does.
    /// </summary>
    internal static async Task<SkippedCycleSummary?> ReadSkippedCyclesOrNullAsync(
        Func<Task<SkippedCycleSummary>> read, Microsoft.Extensions.Logging.ILogger? logger)
    {
        ArgumentNullException.ThrowIfNull(read);
        try
        {
            return await read();
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(ex, "get_collection_health: the skipped-slot read failed, so the skipped_cycles block reports status {Status}.",
                SkippedCyclesUnavailable);
            return null;
        }
    }

    /// <summary>#12805: the <c>alert_read_health</c> block, shared by <c>get_collection_health</c> and the <c>fetch_alert_read_health</c> command.</summary>
    internal static object AlertReadHealthBlock(AlertReadFailureCounter.Reading alertReads, string note = AlertReadFailureCounter.WindowNote) =>
        new
        {
            /* Both scopes, because the two answer different questions and neither substitutes. The
               per-server number is the actionable unit and matches this tool's scope; the instance
               number is the only home the FLEET-scoped store self-alerts have — disk pressure,
               compression-job health, store-job cadence, retention holds belong to no server, so a
               per-server-only figure would have left them exactly as invisible as #3013 found the
               whole class. */
            server_read_failures = alertReads.ServerReadFailures,
            server_alert_passes = alertReads.ServerAlertPasses,
            instance_read_failures = alertReads.InstanceReadFailures,
            /* The currency term, and the reason a count alone would be misread: this figure never
               ages out of a window, so without a stamp beside it a healed episode from days ago and
               one still in progress read identically. Exactly last_error's #3010 lesson.

               Round-trip "o", matching last_success / last_error_at / last_denied_at on the full
               collector rows and last_success on the compact rows of this same response, which keep
               full precision. A raw DateTime would serialize to an ISO string too, but with
               trailing zeros trimmed, so two timestamps on one payload would carry different
               precision guarantees for no reason. The partial rows (collectors that need a look)
               are the exception: they write whole-second, truncated times, which nothing reads
               below a second. */
            last_failure_at = McpHelpers.FormatUtcInstant(alertReads.LastFailureAtUtc),
            last_failure_read = alertReads.LastFailureRead,
            /* The classification term. The name says WHICH read went blind; this says whose deadline
               ended it — at or about DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds means
               this service stopped waiting while the statement was still running on the store, and
               well below that bound means the store returned a fault. The exception text cannot
               separate those two, because Npgsql renders a client-side deadline as a torn stream
               with no SQLSTATE, identically to a dropped connection.

               Null exactly when last_failure_at is null, from the counter's own single currency
               test, so this response can never carry a duration belonging to no event. */
            last_failure_elapsed_ms = alertReads.LastFailureElapsedMs,
            /* The fleet scope, whose failures belong to NO server and so land in no per-server
               bucket. Without this count a nonzero instance total beside a zero server count spans
               two populations that take opposite actions and cannot be told apart — a blind read on
               another server, answered by this same block there, and a blind read on a condition
               that belongs to no server, which no per-server block answers at all. Two of the
               conditions in that set are the store background-job health reads, so this count is
               most likely to be nonzero exactly when the population it isolates is the one that
               matters. The failures on OTHER servers are the subtraction of these two from the
               instance total, and are not a field: nothing holds a newest failure for that
               population, and a count with no stamp to date it is what the three trios here fix. */
            fleet_read_failures = alertReads.FleetReadFailures,
            /* The fleet count's own currency and identity terms, and the only attributable read
               name on the block — a failure recorded under a null key belongs to the fleet bucket
               by construction, where the instance-wide newest below may be on any server. */
            fleet_last_failure_at = McpHelpers.FormatUtcInstant(alertReads.FleetLastFailureAtUtc),
            fleet_last_failure_read = alertReads.FleetLastFailureRead,
            /* Read against what the named read actually is rather than against the alert pass's
               deadline: the store background-job health reads in this set swallow their own faults
               one level down and run on their own budget, so for that entry this is a duration for
               whatever faulted and not evidence about who ended it. */
            fleet_last_failure_elapsed_ms = alertReads.FleetLastFailureElapsedMs,
            /* The instance count's currency term — the newest failure anywhere in this service,
               whatever its scope. It is the only one that covers the other-server population, and
               it makes no claim about scope: it may name a read on a server the caller did not ask
               about, which is why the fleet trio is reported separately rather than inferred from
               this one. */
            instance_last_failure_at = McpHelpers.FormatUtcInstant(alertReads.InstanceLastFailureAtUtc),
            instance_last_failure_read = alertReads.InstanceLastFailureRead,
            instance_last_failure_elapsed_ms = alertReads.InstanceLastFailureElapsedMs,
            /* The floor under the zero. A restart resets these counts, so counting_since is what
               says whether a zero covers weeks or ninety seconds. */
            counting_since = McpHelpers.FormatUtcInstant(alertReads.CountingSinceUtc),
            /* #3848: the second population, and on this SKU it is where most of what the counts
               above used to hold now lands — reads that crossed the 10 s deadline once and
               succeeded on the single retry two seconds later. The write bands' cost, counted
               rather than blinding an alert. Trailing fields deliberately: the two counts they are
               READ against sit at the top of this block, and a reader reaches these after the
               failure figures rather than instead of them.

               No stamp and no read name beside them, unlike every count above, and that asymmetry
               is the design: those three date and attribute a condition that went BLIND, and a
               retried read did not — it was judged on evidence that arrived late. A stamp here
               would invite reading a retry as a soft failure. counting_since is their currency
               term like everything else on the block. */
            retried_reads = alertReads.ServerRetriedReads,
            instance_retried_reads = alertReads.InstanceRetriedReads,
            finding = AlertReadFailureCounter.FormatFinding(alertReads),
            note
        };

    /// <summary>
    /// #5735: the <c>skipped_cycles</c> block of <c>get_collection_health</c>, always present. Zero is a real answer. A failed read
    /// (<paramref name="s"/> null) is status unavailable with every figure null, never a zero.
    /// </summary>
    internal static object SkippedCyclesBlock(SkippedCycleSummary? s) => new
    {
        status = s is null ? SkippedCyclesUnavailable : SkippedCyclesRead,
        count_24h = s?.Count,
        slots_skipped_24h = s?.SlotsSkipped,
        last_at = McpHelpers.FormatUtcInstant(s?.LastAtUtc),
        last_slowest_step = s?.LastSlowestStep,
        last_slowest_step_ms = s?.LastSlowestStepMs,
        last_message = s?.LastMessage
    };

    /// <summary>#6384: the rows of <c>sweep_pressure.heaviest_collectors</c>: the ranking and its rounding are
    /// <see cref="SweepPressureReport.HeaviestOf"/>'s (the one the viewer's Heaviest Collectors panel runs too), and the
    /// run time (#4938) is joined here, null for a collector with none. Its own method so a test can read the rows
    /// the tool answers with.</summary>
    internal static IReadOnlyList<object> HeaviestCollectorRows(
        IEnumerable<CollectorHealth> rows, IReadOnlyDictionary<string, CollectorRunTimeReading> runTimes) =>
        SweepPressureReport.HeaviestOf(rows.Where(r => !r.SwitchedOff).Select(ToSweepCost))
            .Select(r => (object)new
            {
                collector = r.Collector,
                avg_duration_ms = r.AvgDurationMs,
                p95_duration_ms = r.P95DurationMs,
                max_duration_ms = r.MaxDurationMs,
                frequency_minutes = r.FrequencyMinutes,
                /* #4938: the run time beside the shipped cadence it replaces for a daily collector; null when the
                   collector has none. The web table shows it next to "Every (min)". */
                run_at = runTimes.TryGetValue(r.Collector, out var heaviestRunTime) ? heaviestRunTime.RunAt : null,
                /* #2446: the ranking key said out loud, beside the single-run cost it is derived from.
                   The list still ranks by amortized contribution, because that is what explains
                   busy_percent — but an operator reading it to find the collector that overran a body
                   was reading the wrong column with nothing on the row to say so. */
                amortized_ms_per_minute = r.AmortizedMsPerMinute,
                /* #2460: "% of the budget PER RUN" now comes from the run that actually costs
                   something — PeakRunMs, the p95 floored at the mean — rather than from a mean that
                   on a bimodal collector describes no run at all. It is the same number the peak
                   cycle charges this collector, so the column and the cycle reconcile by hand;
                   taken from the mean, this row said query_store cost 23% of a body when its heavy
                   run costs 135% of one. Through the shared helper rather than re-derived here, so
                   the floor rule cannot drift between the two SKUs' tools. */
                pct_of_sweep_budget_per_run = r.PctOfSweepBudgetPerRun
            }).ToList();

    /// <summary>#6384: the sweep arithmetic's input row for one health row (shared with the viewer through <see cref="SweepPressureReport"/>).</summary>
    internal static SweepCollectorCost ToSweepCost(CollectorHealth r) =>
        new(r.CollectorName, r.AvgDurationMs, r.P95DurationMs, r.P95Bucketed, r.MaxDurationMs, r.FrequencyMinutes);

    /// <summary>
    /// #4999: the collectors whose single-run cost the server's sequential pass pays, using <see cref="DarlingWorker.RunsDetached"/> on the
    /// row's scheduled interval, so an interval override that crosses the daily line moves the row here too.
    /// </summary>
    internal static IEnumerable<CollectorHealth> SweepBodyRows(IEnumerable<CollectorHealth> rows) =>
        rows.Where(r => !r.SwitchedOff && !DarlingWorker.RunsDetached(r.CollectorName, r.FrequencyMinutes));

    /// <summary>
    /// #4999: <see cref="SweepBodyRows"/> for <see cref="SweepPressureClassifier.Compute"/>. It charges <see cref="CollectorHealth.P95ChargedMs"/>
    /// (the bucket's lower bound), so bucketing alone never raises <c>peak_cycle_risk</c>.
    /// </summary>
    internal static IEnumerable<(string CollectorName, double AvgDurationMs, double P95DurationMs, int FrequencyMinutes)> SweepBodyCollectors(
        IEnumerable<CollectorHealth> rows) =>
        SweepBodyRows(rows).Select(r => (r.CollectorName, r.AvgDurationMs, r.P95ChargedMs, r.FrequencyMinutes));

    /// <summary>#5810 review: the sentence <c>peak_cycle_note</c> carries whenever a sweep-body collector's p95 came from
    /// the rollup's duration buckets, so the peak-cycle fields name their basis.</summary>
    internal const string P95BucketBasisSentence =
        "p95 basis: each collector's p95 is a log-spaced duration bucket from the hourly rollup; p95_duration_ms shows the bucket's upper bound (up to about 47% above the exact value), and the peak cycle, peak_run_ms and pct_of_sweep_budget_per_run charge its lower bound, the least the exact p95 can be.";

    /// <summary>The default answer's <see cref="P95BucketBasisSentence"/>. The tool guide holds the rest.</summary>
    internal const string P95BucketBasisShort = "p95_duration_ms is a bucket's upper bound, up to about 47% above the exact value.";

    /// <summary>#5810 review: <paramref name="note"/> with <see cref="P95BucketBasisSentence"/> appended when any
    /// sweep-body row's p95 is bucketed (and not empty); the sentence alone when the peak cycle fits.</summary>
    internal static string WithP95Basis(string note, IEnumerable<CollectorHealth> rows, string basis = P95BucketBasisSentence)
    {
        if (!SweepBodyRows(rows).Any(r => r.P95Bucketed && r.P95DurationMs > 0))
        {
            return note;
        }

        return string.IsNullOrEmpty(note) ? basis : note + " " + basis;
    }

    /* #4198, #14511: a HEALTHY collector with nothing to report, which the default answer only names. HEALTHY alone is not enough:
       the band allows a few errors or abandoned cycles. A newest run that did not look at its source (#12153) is something to report.
       A yield retries and is not (#1805). A denial or a regression already shows in the counts or the band. */
    internal static bool IsCollectionHealthCompactEligible(CollectorHealth r) =>
        r.HealthStatus == CollectorHealthClassifier.Healthy
        && r.ErrorCount == 0
        && r.SessionMissingCount == 0
        && r.ExtensionMissingCount == 0
        && r.PermissionDeniedCount == 0
        && r.AbandonedCount == 0
        && !CollectorHealthClassifier.IsDidNotLookNote(r.LatestRunNote)
        && (r.RowsStored > 0 || CollectorHealthClassifier.IsEventCollector(r.CollectorName));

    /// <summary>#9086: the HEALTHY zero-row row whose output_finding explains the zero, so the note does not count it among the collectors that
    /// need a look. Field-for-field the twin product's predicate over the one shared rule.</summary>
    private static bool IsCollectionHealthExplainedZero(CollectorHealth r) =>
        CollectorHealthClassifier.IsExplainedZero(
            r.HealthStatus, r.CollectorName, r.RowsStored, r.TotalRuns, r.ErrorCount, r.SessionMissingCount,
            r.ExtensionMissingCount, r.PermissionDeniedCount, r.AbandonedCount, r.NoteCount);

    /// <summary>#12204, #12214: how soon the row is left off when the reply is over the budget, from its own state, the one compact predicate,
    /// the #9086 explained-zero predicate and its band (<see cref="McpResponseBudget.CollectionHealthCutRank"/>). Field-for-field the twin product's.</summary>
    internal static int CollectionHealthCutRank(CollectorHealth r) =>
        McpResponseBudget.CollectionHealthCutRank(
            IsCollectionHealthCompactEligible(r), IsCollectionHealthExplainedZero(r), r.HealthStatus, r.ErrorCount, r.PermissionDeniedCount);

    /// <summary><paramref name="payload"/> without the named keys that are null, so a key only one answer form has is absent from the other.</summary>
    private static JsonObject WithoutNullKeys(object payload, params string[] keys)
    {
        var node = JsonSerializer.SerializeToNode(payload, McpHelpers.JsonOptions)!.AsObject();
        foreach (var key in keys.Where(k => node[k] is null))
        {
            node.Remove(key);
        }

        return node;
    }

    private static (string Collector, string Message) NotCollectedFactsOf(object row)
    {
        var element = JsonSerializer.SerializeToElement(row, McpHelpers.JsonOptions);
        return (element.GetProperty("collector").GetString()!, element.GetProperty("message").GetString() ?? string.Empty);
    }

    /// <summary>#4198: the default shape of a row that fails <see cref="IsCollectionHealthCompactEligible"/>, cut to what says a collector is wrong
    /// and since when, because previewing the free-text fields alone could not clear the response budget. <c>partial_detail: true</c> marks it and
    /// is deliberately NOT <c>compact</c>: CollectionHealthPayloadBudgetLiveTests and its Lite twin assert a row needing a look never carries
    /// <c>compact</c>. #5748: null, false and 0 keys are omitted except collector, status, partial_detail, total_runs and errors.
    /// full_detail=true restores every field.</summary>
    internal static Dictionary<string, object?> PartialCollectionHealthRow(CollectorHealth r, CollectorRunTimeReading? runTime, int errorPreview, int findingPreview)
    {
        /* OutputFinding recomputes FormatOutputFinding's sentence on every access -- read it once rather than
           twice (preview, then the truncated comparison). */
        var outputFinding = r.OutputFinding;
        /* #5748: a partial row names only the keys that say something. A key whose value is null, false or 0 is left
           out, because spelling out ~10 such keys on every row that needs a look cost about a third of the answer, and
           with every collector in that state the worst case passed the default budget as collectors were added. The
           identity keys below are the exception and are always present: collector, status, partial_detail, total_runs
           and errors (errors is 0 on a row that is partial for another reason, and that 0 is the answer). A missing key
           therefore means null, false or 0; full_detail=true returns every field. This replaces #4198's follow-up rule
           that every partial row carries the same keys so a reader can compare them: the comparison now reads a missing
           key as its default. Field-for-field Lite's twin. */
        var row = new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["collector"] = r.CollectorName,
            ["status"] = r.HealthStatus,
            ["partial_detail"] = true,
            ["total_runs"] = r.TotalRuns,
            ["errors"] = r.ErrorCount,
        };
        /* #4198 follow-up: IsCollectionHealthCompactEligible fails a HEALTHY row on session-missing runs, abandoned
           cycles, or a denial even after a later success, so each of the three has a field here for the row to say why
           it is partial. Same names and formats FullCollectionHealthRow uses, so a caller already reading the full
           shape does not learn a second vocabulary for the same facts. */
        AddUnlessDefault(row, "session_missing", r.SessionMissingCount);
        AddUnlessDefault(row, "abandoned", r.AbandonedCount);
        AddUnlessDefault(row, "rows_stored", r.RowsStored);
        /* #7643: the times to the whole second. The worst case (every collector a partial row) passed 75% of the budget when the
           49th collector came, as #5748 found at the 43rd; the seven fraction digits of two or three times a row were about 800 B of
           it and say nothing a health read needs. Same round-trip form and kind suffix as the full row, which keeps the fractions. */
        AddUnlessDefault(row, "last_success", WholeSecond(r.LastSuccessTime));
        AddUnlessDefault(row, "last_error", McpHelpers.Truncate(r.LastError, errorPreview));
        /* The two truncated flags are written as plain indexer assignments, the form McpPayloadContractCensusTests reads
           a payload key from, so the census still sees these cut keys. */
        if (r.LastError is not null && r.LastError.Length > errorPreview)
            row["last_error_truncated"] = true;
        AddUnlessDefault(row, "last_error_at", WholeSecond(r.LastErrorTime));
        AddUnlessDefault(row, "last_denied_at", WholeSecond(r.LastDeniedTime));
        AddUnlessDefault(row, "denied_since_last_success", r.DeniedSinceLastSuccess);
        AddUnlessDefault(row, "regressed_from_productive", r.AnyRegression);
        /* #4620: the flag used to ride here without the sentence that explains it, so a WARNING row whose only issue
           was a regression said nothing about why. Whole, not previewed like output_finding: both regression
           sentences are fixed templates around a count, an instant and a status word (about 200 characters at most),
           and only a regressed row carries one at all. */
        AddUnlessDefault(row, "regression_finding", r.AnyRegressionFinding);
        /* #5646: the recovery sentence, with the last failure time. */
        AddUnlessDefault(row, "recovered_note", r.RecoveredNote);
        /* #12153: a did-not-look note is a fixed short sentence, so it rides whole with the count of runs that left a note.
           The gate is the newest run's own note. LastNote is the newest noted run's text, which is the newest run's note
           except when two SUCCESS rows share the newest instant. Any other note stays off the partial row: a resting
           collector writes one on most runs. */
        if (CollectorHealthClassifier.IsDidNotLookNote(r.LatestRunNote))
        {
            AddUnlessDefault(row, "last_note", r.LastNote);
            AddUnlessDefault(row, "note_count", r.NoteCount);
        }
        AddUnlessDefault(row, "output_finding", McpHelpers.TruncateAtWord(outputFinding, findingPreview));
        if (outputFinding is not null && outputFinding.Length > findingPreview)
            row["output_finding_truncated"] = true;
        /* #4938: a partial row carries the run time only when the collector has one, like a compact row. A collector
           with none has nothing to add, and the keys are omitted by the rule above anyway. run_time_note rides with
           them: only a collector with a run time can skip a day, and the note is null unless a day was skipped. A
           skipped day reads STALE or worse, so its row is never a compact one: the note has no compact twin. The full
           row always carries it. */
        if (runTime is not null)
        {
            AddUnlessDefault(row, "run_at", runTime.RunAt);
            AddUnlessDefault(row, "next_run_utc", runTime.NextRunUtcText);
            AddUnlessDefault(row, "run_time_note", runTime.SkippedDayNote);
        }
        return row;
    }

    /// <summary>#7643: a partial row's time to the whole second. #11469: always UTC with the Z, like the full row's (a stored time is
    /// Kind=Unspecified, and the "K" suffix printed nothing for it). Field-for-field Lite's twin.</summary>
    internal static string? WholeSecond(DateTime? value) =>
        value is { } instant
            ? DateTime.SpecifyKind(instant, DateTimeKind.Utc).ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture)
            : null;

    /// <summary>#5748: adds a partial row's key unless the value is null, false or 0. Three overloads rather than one
    /// object check, so a number is compared as a number and a bool as a bool. Field-for-field Lite's twin.</summary>
    private static void AddUnlessDefault(Dictionary<string, object?> row, string key, string? value)
    {
        if (value is not null) row[key] = value;
    }

    private static void AddUnlessDefault(Dictionary<string, object?> row, string key, bool value)
    {
        if (value) row[key] = true;
    }

    private static void AddUnlessDefault(Dictionary<string, object?> row, string key, long value)
    {
        if (value != 0) row[key] = value;
    }
}
