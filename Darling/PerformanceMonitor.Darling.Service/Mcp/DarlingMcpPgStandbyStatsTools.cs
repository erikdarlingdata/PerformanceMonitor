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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;

#pragma warning disable CA1707 // MCP tools use snake_case naming convention

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #12099: <c>get_pg_standby_stats</c>, what a PostgreSQL standby reports about its own replication: the WAL receiver, the replay pause state, replay lag in
/// bytes and seconds, and the queries recovery cancelled. A STORED read of the <c>pg_standby_stats</c> collector through <see cref="DarlingPgStandbyStatsReader"/>.
///
/// <para><b>A separate read from <c>get_pg_replication_stats</c>, and why.</b> That one is the primary's view: one row per connected downstream, empty on a
/// standby. This one is one standby's view of itself, from a different table and a different server role, so folding it in as an arm would give one tool
/// two shapes of answer and two meanings of empty.</para>
/// </summary>
[McpServerToolType]
public sealed class DarlingMcpPgStandbyStatsTools
{
    internal const int DefaultHoursBack = 24;

    /// <summary>The collector's 30-day retention.</summary>
    internal const int MaxHoursBack = 720;

    private const string CollectorTable = "pg_standby_stats";

    private static string? Format(DateTime? t) =>
        t is { } v ? DateTime.SpecifyKind(v, DateTimeKind.Utc).ToString("o", CultureInfo.InvariantCulture) : null;

    [DarlingToolAccess(ToolAccess.Read)]
    [McpServerTool(Name = "get_pg_standby_stats"), Description(
        "What a PostgreSQL standby reports about its own replication: WAL receiver status, replay pause state, replay lag and recovery-conflict cancels. <<GUIDE>> " +
        "Reads the pg_standby_stats collector (every minute, only while the server is in recovery). standby holds the newest sample: receiver_status (streaming is healthy, null means no WAL receiver process), replay_pause_state, replay_lag_bytes (WAL received and not yet replayed) and replay_lag_seconds (age of the last replayed transaction), each beside its worst value in the window. " +
        "Seconds grow on a primary with no writes, so read them with the bytes: a large age with zero bytes is an idle primary, not a stall. A paused replay leaves the receiver streaming, and the primary still shows the standby as streaming. " +
        "conflict_cancels counts the queries recovery cancelled inside the window, by kind (tablespace, lock, snapshot, bufferpin, deadlock, logical_slot), summed over every database. The first sample in the window has no earlier one to difference against, so cancels before it are not counted. " +
        "stalled.stalled is true when the receiver is not streaming, replay is paused, or received WAL has waited longer than the 300 second threshold plus the standby's recovery_min_apply_delay (a delayed standby is behind on purpose), which is a chosen value and not a measured one. A cause must show on each of the newest 3 samples, so fewer than 3 stored samples is never stalled. " +
        "Fields a server's version lacks are null: sender_host below PostgreSQL 11, written_lsn below 13, a requested pause below 14, logical_slot cancels below 16. Status words: not_collected (this server is a primary, or an Aurora target, which has no WAL receiver), unavailable (no sample in the window), precondition (the collector's latest run was refused or denied).")]
    public static async Task<string> GetPgStandbyStats(
        NpgsqlDataSource postgres,
        [Description("Server name or display name.")] string? server_name = null,
        [Description("Hours of samples ending at as_of (default 24, most 720).")] int hours_back = DefaultHoursBack,
        [Description(McpHelpers.AsOfDescription)] string? as_of = null,
        CancellationToken cancellationToken = default)
    {
        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorForAnswerAsync(postgres, server_name, cancellationToken);
        if (error != null) return error;

        var validation = DarlingReadWindow.Validate(hours_back, as_of, MaxHoursBack, out var windowEnd);
        if (validation != null) return validation;
        var start = windowEnd.AddHours(-hours_back);

        try
        {
            var row = await DarlingPgStandbyStatsReader.GetPgStandbyStatsAsync(postgres, resolved.ServerId, start, windowEnd, cancellationToken);
            ReadScope.NoteSource(ReadScope.SourceRaw);

            var notice = await DarlingMcpWindowNotice.ReadAsync(
                () => DarlingMcpWindowNotice.Probe(postgres, CollectorTable, resolved.ServerName, start, windowEnd, cancellationToken),
                start, windowEnd, CollectorTable,
                "conflict_cancels and the worst values cover only effective_start onward, so a short history understates them.",
                emptyAnswer: row is null, cancellationToken: cancellationToken);

            if (row is null)
            {
                /* The role gap is the first answer: a primary and an Aurora target both say what they are, never an empty list. */
                var unmet = await DarlingEngineCapability.NotCollectedStatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "pg_standby_stats", cancellationToken)
                    ?? await DarlingRuntimePrecondition.StatusAsync(postgres, resolved.ServerId, resolved.DisplayName, "pg_standby_stats", cancellationToken);
                if (unmet is not null) return unmet;

                return await DarlingServerOfflineNote.EmptyAsync(postgres, resolved.ServerId, resolved.DisplayName, windowEnd,
                    McpHelpers.Status("unavailable",
                        $"No standby sample for {resolved.DisplayName} in the {hours_back}-hour window ending {Format(windowEnd)}. The pg_standby_stats collector runs every minute while the server is in recovery, " +
                        "so a server that was promoted, or that connected recently, can have none.",
                        notice.AsHints()),
                    cancellationToken, start);
            }

            var verdict = StandbyStalledFinding.Decide(row.Recent);
            long? cancelsTotal = row.CancelsTablespace is null && row.CancelsLock is null && row.CancelsSnapshot is null
                && row.CancelsBufferpin is null && row.CancelsDeadlock is null && row.CancelsLogicalSlot is null
                ? null
                : (row.CancelsTablespace ?? 0) + (row.CancelsLock ?? 0) + (row.CancelsSnapshot ?? 0)
                  + (row.CancelsBufferpin ?? 0) + (row.CancelsDeadlock ?? 0) + (row.CancelsLogicalSlot ?? 0);

            return DarlingMcpWindowNotice.Finish(JsonSerializer.Serialize(new
            {
                server = resolved.DisplayName,
                as_of = Format(windowEnd),
                hours_back,
                effective_start = notice.EffectiveStart,
                window_truncated = notice.WindowTruncated,
                truncation_note = notice.TruncationNote,
                standby = new
                {
                    captured_at = Format(row.CapturedAt),
                    receiver_status = row.ReceiverStatus,
                    receiver_streaming = row.ReceiverStatus is null ? (bool?)null : string.Equals(row.ReceiverStatus, "streaming", StringComparison.OrdinalIgnoreCase),
                    sender_host = row.SenderHost,
                    slot_name = row.SlotName,
                    written_lsn = row.WrittenLsn,
                    flushed_lsn = row.FlushedLsn,
                    replay_lsn = row.ReplayLsn,
                    last_msg_receipt_time = Format(row.LastMsgReceiptTime),
                    latest_end_time = Format(row.LatestEndTime),
                    last_replay_time = Format(row.LastReplayTime),
                    replay_pause_state = row.ReplayPauseState,
                    replay_lag_bytes = row.ReplayLagBytes,
                    replay_lag_seconds = row.ReplayLagSeconds is { } s ? Math.Round(s, 3) : (double?)null,
                    apply_delay_seconds = row.ApplyDelaySeconds,
                    worst_replay_lag_bytes = row.WorstReplayLagBytes,
                    worst_replay_lag_seconds = row.WorstReplayLagSeconds is { } w ? Math.Round(w, 3) : (double?)null,
                },
                window = new
                {
                    samples = row.Samples,
                    samples_receiver_not_streaming = row.SamplesNotStreaming,
                    samples_replay_paused = row.SamplesPaused,
                },
                conflict_cancels = new
                {
                    total = cancelsTotal,
                    tablespace = row.CancelsTablespace,
                    @lock = row.CancelsLock,
                    snapshot = row.CancelsSnapshot,
                    bufferpin = row.CancelsBufferpin,
                    deadlock = row.CancelsDeadlock,
                    logical_slot = row.CancelsLogicalSlot,
                },
                stalled = new
                {
                    stalled = verdict is not null,
                    receiver_not_streaming = verdict?.ReceiverNotStreaming ?? false,
                    replay_paused = verdict?.ReplayPaused ?? false,
                    replay_lagging = verdict?.ReplayLagging ?? false,
                    replay_lag_seconds_threshold = StandbyStalledFinding.ReplayLagSecondsThreshold,
                    consecutive_samples_required = StandbyStalledFinding.PersistSamples,
                },
                note = "Times are UTC. receiver_status null means the standby has no WAL receiver (it may replay from an archive), which is not judged as a stop on its own. " +
                       "replay_lag_seconds is the age of the last replayed transaction and grows when the primary is idle, so it counts toward stalled only while replay_lag_bytes is above zero, and only past the threshold plus apply_delay_seconds. " +
                       "conflict_cancels are differenced between neighbouring samples, and a step down (a stats reset, a dropped database) is ignored.",
            }, McpHelpers.JsonOptions), notice);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return McpHelpers.FormatError("get_pg_standby_stats", ex);
        }
    }
}
