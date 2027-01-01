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
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #12132: <c>get_pg_autovacuum_workers</c>, the workers running on a PostgreSQL server and how far each has got, from the stored one-minute
/// <c>pg_autovacuum_workers</c> samples through <see cref="DarlingPgAutovacuumWorkersReader"/>. Separate from <c>get_pg_autovacuum_health</c>, which reads the
/// hourly table sample and cannot see a worker held on one table for hours. Statuses: <c>empty</c>, <c>unavailable</c>, <c>not_collected</c>
/// (standby or no <c>backend_type</c>) and <c>precondition</c> (the login cannot see other backends, with the GRANT).
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpPgAutovacuumWorkersTools
{
    /// <summary>The default window, a day.</summary>
    internal const int DefaultHoursBack = 24;

    /// <summary>The longest window: the collector's 30-day retention.</summary>
    internal const int MaxHoursBack = 720;

    private const string CollectorTable = "pg_autovacuum_workers";

    /// <summary>The grant that lets the login see other backends' type and activity, named once.</summary>
    internal const string MonitorGrant = "GRANT pg_monitor TO <the monitoring login>;";

    private static string? Format(DateTime? t) =>
        t is { } v ? DateTime.SpecifyKind(v, DateTimeKind.Utc).ToString("o", CultureInfo.InvariantCulture) : null;

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_autovacuum_workers"), Description(
        "Autovacuum workers running on a PostgreSQL server now and how far each has got, with how often every worker slot was busy. <<GUIDE>> " +
        "The pg_autovacuum_workers collector (every minute, primary servers on PostgreSQL 10 and later) stores one sample: the count of pg_stat_activity autovacuum workers against autovacuum_max_workers, and per worker its database, relation, phase, heap blocks scanned of total, index_vacuum_count and age. " +
        "workers has running, max and saturated (running reached max, so the next table waits for a free slot). active[] is each worker in the newest sample: operation is vacuum, analyze or brin summarize (only a vacuum has progress; the relation of a brin summarize is an index), to_prevent_wraparound marks an anti-wraparound run, running_seconds is the time in its current table, percent_scanned is heap blocks scanned of total, and multi_pass is true when index_vacuum_count is above 1, which means autovacuum_work_mem is too small for the table's dead tuples and every extra pass rescans every index. " +
        "dead_tuples gives max_dead_tuples and num_dead_tuples on PostgreSQL 16 and earlier and max_dead_tuple_bytes and dead_tuple_bytes on 17 and later, the other pair null (dead_tuples_note says so). window has samples, unreadable_samples (taken by a login that could not see other backends, left out of saturated_share), saturated_samples and saturated_share (over the readable samples), peak_workers and longest_runs[]: one worker inside one table's transaction, with still_running. " +
        "Relation is cut from the worker's activity text, so it is the schema-qualified name in whichever database the worker is in. " +
        "include_trend true adds trend.hours[]: per UTC hour, readable_samples, peak_busy_share and mean_busy_share (running workers over autovacuum_max_workers, 0 to 1, per sample). Unreadable samples and samples with no positive max_workers are left out, as the maintenance shape-shift finding leaves them. An hour with samples and none readable has measured false and null shares, which is not an idle hour; an hour with no sample is absent. The first and last hour of the window can be partial. " +
        "An empty reply carries autovacuum_newest_sample, the autovacuum setting in the newest sample: on, off, or null when it was not recorded. " +
        "Status words: empty (samples exist and no worker ran), unavailable (no sample stored yet), precondition (the login cannot see other backends: GRANT pg_monitor), not_collected (a standby runs no autovacuum, or PostgreSQL below 10).")]
    public static async Task<string> GetPgAutovacuumWorkers(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of samples ending at as_of (default 24). The workers listed are the newest sample's, and window counts the whole span.")] [HoursBackLimit(MaxHoursBack)] int hours_back = DefaultHoursBack,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        [Description("Add trend.hours[], the busy share of the autovacuum worker slots per hour of the window. Default false.")] bool include_trend = false,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorForAnswerAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, MaxHoursBack, out var windowEnd);
        if (validation != null) return validation;
        var start = windowEnd.AddHours(-hours_back);

        try
        {
            var newest = await DarlingPgAutovacuumWorkersReader.ReadNewestAsync(postgres, resolved.ServerId, start, windowEnd, cancellationToken);
            ReadScope.NoteSource(ReadScope.SourceRaw);

            /* Both notices below share one probe of the row floor. */
            Task<DateTime?>? floor = null;
            Task<DateTime?> FloorAsync() => floor ??= DarlingMcpWindowNotice.Probe(postgres, CollectorTable, resolved.ServerName, start, windowEnd, cancellationToken);
            var notice = await DarlingMcpWindowNotice.ReadAsync(
                FloorAsync,
                start, windowEnd, CollectorTable,
                "window.samples, saturated_share and longest_runs cover only effective_start onward, so a short history understates them.",
                emptyAnswer: newest.Count == 0, cancellationToken: cancellationToken,
                watched: DarlingMcpWindowNotice.WatchedByTable(postgres, CollectorTable, resolved.ServerName, start, windowEnd, null, cancellationToken));

            if (newest.Count == 0)
            {
                var unmet = await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, CollectorTable, cancellationToken)
                    ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, CollectorTable, (windowEnd.AddHours(-hours_back), windowEnd), cancellationToken);
                if (unmet is not null) return unmet;

                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd,
                    McpHelpers.Status("unavailable",
                        $"No autovacuum worker sample in the {hours_back}-hour window ending {Format(windowEnd)}. "
                        + notice.WatchSentenceOr("The pg_autovacuum_workers collector runs every minute, so a server it has not reached yet has none."),
                        notice.WithoutAllClear().AsHints()),
                    cancellationToken, start);
            }

            var captured = newest[0].CapturedAt;
            if (newest[0].Readable == false)
            {
                return McpHelpers.Status("precondition",
                    "The monitoring login cannot see other backends' type, so the autovacuum worker count is unknown and is not zero. Run " + MonitorGrant + " (pg_read_all_stats is enough).",
                    notice.AsHints());
            }

            var window = await DarlingPgAutovacuumWorkersReader.ReadWindowAsync(postgres, resolved.ServerId, start, windowEnd, cancellationToken);
            var runs = await DarlingPgAutovacuumWorkersReader.ReadLongestRunsAsync(postgres, resolved.ServerId, start, windowEnd, cancellationToken);
            var active = newest.Where(r => r.Pid is not null).ToList();
            var trend = include_trend
                ? await DarlingPgAutovacuumWorkersReader.ReadTrendAsync(postgres, resolved.ServerId, start, windowEnd, cancellationToken)
                : null;

            /* A worker seen between two transactions has no xact_start, so it is in the peak and not in the runs. */
            if (active.Count == 0 && runs.Count == 0 && window.PeakWorkers == 0)
            {
                var first = newest[0];
                /* #12132: a sample the login could not read says nothing about the workers, so it is not part of "idle at every sample". */
                var readable = window.Samples - window.UnreadableSamples;
                var unreadableNote = window.UnreadableSamples == 0
                    ? ""
                    : $" {window.UnreadableSamples} of the {window.Samples} samples were unreadable (the login could not see other backends) and are not counted.";
                /* #13018: the samples say nothing about the part of the range the collector did not run in. */
                var idle = await DarlingMcpWindowNotice.ReadAsync(
                    FloorAsync,
                    start, windowEnd, CollectorTable, emptyAnswer: true, cancellationToken: cancellationToken,
                    watched: DarlingMcpWindowNotice.WatchedByTable(postgres, CollectorTable, resolved.ServerName, start, windowEnd, null, cancellationToken));
                return McpHelpers.WatchedStatus(WithSetting(DarlingMcpWindowNotice.FinishEmpty(McpHelpers.Status("empty",
                    idle.QuietUnlessCut(
                        factual: $"No autovacuum worker ran in {readable} readable samples of the {hours_back}-hour window ending {Format(windowEnd)}",
                        coveredClaim: ".") + " " +
                    (first.AutovacuumOn switch
                    {
                        false => "The autovacuum setting is off, so no worker starts on its own.",
                        true => $"Autovacuum is on with up to {first.MaxWorkers} workers, so it was idle at every readable sample (a run shorter than a minute can fall between two samples).",
                        null => "The autovacuum setting was not recorded in the newest sample.",
                    }) +
                    unreadableNote,
                    idle.AsHints()), idle), first.AutovacuumOn));
            }

            var (postgresMajor, _) = await DarlingEngineCapability.PostgresTargetFactsAsync(postgres, resolved.ServerId, cancellationToken);
            var head = newest[0];
            return DarlingMcpWindowNotice.Finish(JsonSerializer.Serialize(
                Describe(resolved.DisplayName, windowEnd, hours_back, notice, captured, head, active, window, runs, postgresMajor, trend),
                McpHelpers.JsonOptions), notice);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_autovacuum_workers", ex);
        }
    }

    private static string? SettingWord(bool? on) => on switch { true => "on", false => "off", null => null };

    /// <summary>#13208: the empty reply with the newest sample's autovacuum setting as a field, beside <c>message</c>, so no client matches the message's words.</summary>
    private static string WithSetting(string emptyAnswer, bool? autovacuumOn)
    {
        var node = JsonNode.Parse(emptyAnswer)!.AsObject();
        node["autovacuum_newest_sample"] = SettingWord(autovacuumOn);
        return node.ToJsonString(McpHelpers.JsonOptions);
    }

    internal static object Describe(
        string server, DateTime windowEnd, int hoursBack, McpWindowNotice notice, DateTime captured,
        DarlingPgAutovacuumWorkersReader.PgAutovacuumWorkerRow head, IReadOnlyList<DarlingPgAutovacuumWorkersReader.PgAutovacuumWorkerRow> active,
        DarlingPgAutovacuumWorkersReader.PgAutovacuumWindow window, IReadOnlyList<DarlingPgAutovacuumWorkersReader.PgAutovacuumRun> runs, int? postgresMajor,
        IReadOnlyList<DarlingPgAutovacuumWorkersReader.PgAutovacuumTrendHour>? trend = null)
    {
        var running = head.WorkersRunning ?? active.Count;
        var deadNote = postgresMajor is >= 17
            ? "This server reports dead tuple memory in bytes (PostgreSQL 17 and later): max_dead_tuples and num_dead_tuples are null."
            : postgresMajor is > 0 and < 17
                ? $"This server runs PostgreSQL {postgresMajor}, which counts dead tuples: max_dead_tuple_bytes and dead_tuple_bytes need PostgreSQL 17 and are null."
                : "The server version is not known: whichever pair the server has is filled and the other is null.";

        return new
        {
            server,
            as_of = Format(windowEnd),
            hours_back = hoursBack,
            effective_start = notice.EffectiveStart,
            window_truncated = notice.WindowTruncated,
            truncation_note = notice.TruncationNote,
            captured_at = Format(captured),
            workers = new
            {
                running,
                max = head.MaxWorkers,
                saturated = head.MaxWorkers is > 0 && running >= head.MaxWorkers,
                autovacuum = SettingWord(head.AutovacuumOn),
            },
            active = active.Select(r => new
            {
                pid = r.Pid,
                database = r.Datname,
                relation = r.Relation,
                operation = r.Phase == PgAutovacuumPhase.BrinSummarize ? "brin summarize" : r.IsAnalyze == true ? "analyze" : "vacuum",
                phase = r.Phase,
                to_prevent_wraparound = r.ToPreventWraparound == true,
                running_seconds = Seconds(captured, r.XactStart),
                worker_age_seconds = Seconds(captured, r.BackendStart),
                heap_blks_total = r.HeapBlksTotal,
                heap_blks_scanned = r.HeapBlksScanned,
                heap_blks_vacuumed = r.HeapBlksVacuumed,
                percent_scanned = r.HeapBlksTotal is > 0 && r.HeapBlksScanned is { } scanned ? Math.Round(100.0 * scanned / r.HeapBlksTotal.Value, 1) : (double?)null,
                index_vacuum_count = r.IndexVacuumCount,
                multi_pass = r.IndexVacuumCount is > 1,
                dead_tuples = new { max_dead_tuples = r.MaxDeadTuples, num_dead_tuples = r.NumDeadTuples, max_dead_tuple_bytes = r.MaxDeadTupleBytes, dead_tuple_bytes = r.DeadTupleBytes },
            }),
            dead_tuples_note = deadNote,
            window = new
            {
                samples = window.Samples,
                saturated_samples = window.SaturatedSamples,
                unreadable_samples = window.UnreadableSamples,
                saturated_share = window.Samples - window.UnreadableSamples <= 0 ? (double?)null : Math.Round((double)window.SaturatedSamples / (window.Samples - window.UnreadableSamples), 3),
                peak_workers = window.PeakWorkers,
                longest_runs = runs.Select(r => new
                {
                    pid = r.Pid,
                    database = r.Datname,
                    relation = r.Relation,
                    to_prevent_wraparound = r.ToPreventWraparound,
                    started_at = Format(r.XactStart),
                    last_seen_at = Format(r.LastSeen),
                    running_seconds = Seconds(r.LastSeen, r.XactStart),
                    max_index_vacuum_count = r.MaxIndexVacuumCount,
                    still_running = r.LastSeen == captured,
                    samples = r.Samples,
                }),
            },
            trend = trend is null ? null : new
            {
                hours = trend.Select(h => new
                {
                    hour_start = Format(h.HourStart),
                    measured = h.Samples > 0,
                    readable_samples = h.Samples,
                    peak_busy_share = h.PeakBusyShare is { } peak ? Math.Round(peak, 3) : (double?)null,
                    mean_busy_share = h.MeanBusyShare is { } mean ? Math.Round(mean, 3) : (double?)null,
                }),
            },
            note = "Times are UTC. active[] is the newest sample only. A worker shows once per table it vacuums, so the same pid on the same relation in many samples is one long run, and the same relation on a new pid is a run that restarted. " +
                   "An anti-wraparound run is not cancelled by a conflicting lock request, so one that keeps restarting is worth a look at get_pg_wraparound_risk.",
        };
    }

    private static long? Seconds(DateTime later, DateTime? earlier) =>
        earlier is { } e ? (long)Math.Max(0, (later - e).TotalSeconds) : null;
}
