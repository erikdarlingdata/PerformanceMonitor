/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.ComponentModel;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #12756: <c>get_pg_progress</c>, the running and recent index builds, ANALYZEs, CLUSTERs, base backups and COPYs of a PostgreSQL
/// server, through <see cref="DarlingPgProgressReader"/>.
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpPgProgressTools
{
    /// <summary>The longest window: the collector's 7-day retention.</summary>
    internal const int MaxHoursBack = 168;

    /// <summary>The most operations one call lists.</summary>
    internal const int MaxListed = 100;

    private const string CollectorTable = "pg_progress";

    private static string? Format(DateTime? t) =>
        t is { } v ? DateTime.SpecifyKind(v, DateTimeKind.Utc).ToString("o", CultureInfo.InvariantCulture) : null;

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_progress"), Description(
        "Running and recently finished index builds, ANALYZEs, CLUSTERs, base backups and COPYs on PostgreSQL, with percent of the phase and when they last moved. <<GUIDE>> " +
        "The pg_progress collector (every minute, PostgreSQL 12 and later) samples the pg_stat_progress_* views: create_index and cluster from 12 (cluster also shows VACUUM FULL), analyze and basebackup from 13, copy from 14. Autovacuum's own ANALYZE shows too, and VACUUM is in get_pg_autovacuum_workers. " +
        "operations[] lists running ones first (running true: the collector's newest run showed it), then finished ones, newest first. done and total are the current phase's figures in unit (blocks, tuples or bytes) and percent is done over total: a phase with no total (a wait, a sort, COPY TO) has a null percent, never 0, and percent starts again at each phase. " +
        "last_moved_at is the last sample whose done or phase differed from the one before, and unmoved_seconds is how long a running operation has not moved: a large value is a stall, unless the phase has no counter. waiting_on_pid is set while a concurrent index build waits for another session's transaction: end or wait for that session. " +
        "relation is schema.table in the database the monitoring login connects to, else the table's oid. started_seen_at is the first sample in the window that showed the operation, not the time it started, and last_seen_at is the last: an operation shorter than a minute can fall between samples. A login without pg_read_all_stats sees other sessions' operations without their figures. " +
        "Status words: empty (the collector ran and nothing was running), unavailable (no successful run in the window), precondition (the collector's latest run was refused or denied), not_collected (the engine has no such data).")]
    public static async Task<string> GetPgProgress(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of samples ending at as_of (default 24).")] [HoursBackLimit(MaxHoursBack)] int hours_back = 24,
        [Description("Maximum operations to list, running ones first. Default 50, most 100.")] int limit = 50,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        CancellationToken cancellationToken = default)
    {
        if (limit < 1 || limit > MaxListed)
            return McpHelpers.Refusal("limit", $"Invalid limit value '{limit}'. Must be 1-{MaxListed}.");

        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorForAnswerAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, MaxHoursBack, out var windowEnd);
        if (validation != null) return validation;
        var start = windowEnd.AddHours(-hours_back);

        try
        {
            var rows = await DarlingPgProgressReader.ReadAsync(postgres, resolved.ServerId, start, windowEnd, limit, cancellationToken);
            var runs = await DarlingPgProgressReader.ReadRunsAsync(postgres, resolved.ServerId, start, windowEnd, cancellationToken);
            ReadScope.NoteSource(ReadScope.SourceRaw);

            var notice = await DarlingMcpWindowNotice.ReadAsync(
                () => DarlingMcpWindowNotice.Probe(postgres, CollectorTable, resolved.ServerName, start, windowEnd, cancellationToken),
                start, windowEnd, CollectorTable,
                "operations cover only effective_start onward.",
                emptyAnswer: rows.Count == 0, cancellationToken: cancellationToken,
                watched: DarlingMcpWindowNotice.WatchedByTable(postgres, CollectorTable, resolved.ServerName, start, windowEnd, null, cancellationToken));

            if (rows.Count == 0)
            {
                var unmet = await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, CollectorTable, cancellationToken)
                    ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, CollectorTable, (windowEnd.AddHours(-hours_back), windowEnd), cancellationToken);
                if (unmet is not null) return unmet;

                var (word, message) = runs.Runs > 0
                    ? ("empty", notice.QuietUnlessCut(
                        factual: $"No index build, ANALYZE, CLUSTER, base backup or COPY is stored for {resolved.DisplayName} {McpHelpers.InTheLast(CountText.Plural(hours_back, "hour"))}",
                        coveredClaim: $": none was running in {CountText.Plural(runs.Runs, "sample")}.", tail: " One shorter than a minute can fall between two samples."))
                    : ("unavailable", $"No successful pg_progress run in the {hours_back}-hour window ending {Format(windowEnd)}. "
                        + notice.WatchSentenceOr("The collector runs every minute, so a server it has not reached yet has none."));

                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd,
                    DarlingMcpWindowNotice.FinishEmpty(McpHelpers.Status(word, message, (runs.Runs > 0 ? notice : notice.WithoutAllClear()).AsHints()), notice),
                    cancellationToken, start);
            }

            var total = rows[0].Operations;

            return DarlingMcpWindowNotice.Finish(JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                as_of = Format(windowEnd),
                hours_back,
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                captured_at = Format(runs.NewestRunAt),
                running = rows[0].RunningOperations,
                operations_in_window = total,
                truncated = rows.Count < total,
                operations = rows.Select(r => new
                {
                    pid = r.Pid,
                    backend_start = Format(r.BackendStart),
                    database = r.Datname,
                    relation = r.Relation,
                    operation = r.Operation,
                    command = r.Command,
                    phase = r.Phase,
                    running = r.Running,
                    done = r.Done,
                    total = r.Total,
                    unit = r.Unit,
                    percent = r.Percent,
                    waiting_on_pid = r.WaitingOnPid,
                    started_seen_at = Format(r.FirstSeen),
                    last_seen_at = Format(r.LastSeen),
                    last_moved_at = Format(r.LastMoved),
                    unmoved_seconds = r.Running ? (long?)(long)(r.LastSeen - r.LastMoved).TotalSeconds : null,
                    samples = r.Samples,
                }),
                note = "Times are UTC. percent is of the current phase only. running false means the collector no longer sees the operation: it finished, failed or was cancelled, which the samples do not tell apart.",
            }, McpHelpers.JsonOptions), notice);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_progress", ex);
        }
    }
}
