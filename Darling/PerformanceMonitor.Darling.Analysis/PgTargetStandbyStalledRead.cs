/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>
/// #12099: decides whether a PostgreSQL standby has stopped replaying, from its newest stored <c>pg_standby_stats</c> sample.
/// Three independent causes, any one of which fires it.
/// </summary>
public static class StandbyStalledFinding
{
    /// <summary>How far back the newest sample may sit, in minutes, and still describe the standby as it is. A standby that was promoted or removed stops
    /// writing rows, and its last sample must not raise a finding for the rest of the window.</summary>
    public const int FreshMinutes = 30;

    /// <summary>The replay age, in seconds, past which replay with WAL waiting to be applied counts as stalled. CHOSEN, not measured: five minutes is
    /// longer than a replay conflict wait (<c>max_standby_streaming_delay</c> defaults to 30 seconds) and a checkpoint on the standby, and short enough
    /// that a reader on the standby is already seeing stale data. It applies only while received WAL is unreplayed, because the age also grows on an idle primary.</summary>
    public const double ReplayLagSecondsThreshold = 300;

    /* The metadata keys are the advice's own, so the fact and the text composed from it cannot drift apart. */
    public const string ReceiverNotStreamingKey = PgTargetAdvice.StandbyReceiverNotStreamingKey;
    public const string ReplayPausedKey = PgTargetAdvice.StandbyReplayPausedKey;
    public const string ReplayLaggingKey = PgTargetAdvice.StandbyReplayLaggingKey;
    public const string ReplayLagSecondsKey = PgTargetAdvice.StandbyReplayLagSecondsKey;
    public const string ReplayLagBytesKey = "replay_lag_bytes";

    /// <param name="ReceiverNotStreaming">A WAL receiver exists and its status is not <c>streaming</c>. A standby with no receiver at all (fed from an archive) is not judged on this.</param>
    /// <param name="ReplayPaused">The replay pause state is <c>paused</c> or <c>pause requested</c>.</param>
    /// <param name="ReplayLagging">WAL has been received and not replayed (bytes above zero) and the last replayed transaction is older than <see cref="ReplayLagSecondsThreshold"/>.</param>
    public sealed record Verdict(bool ReceiverNotStreaming, bool ReplayPaused, bool ReplayLagging, int Reasons);

    /// <summary>The verdict for the newest sample, or <c>null</c> when none of the three holds.</summary>
    public static Verdict? Decide(string? receiverStatus, string? replayPauseState, long? replayLagBytes, double? replayLagSeconds)
    {
        var notStreaming = receiverStatus is { Length: > 0 } status && !string.Equals(status, "streaming", StringComparison.OrdinalIgnoreCase);
        var paused = replayPauseState is "paused" or "pause requested";
        var lagging = replayLagBytes is > 0 && replayLagSeconds is { } seconds && seconds > ReplayLagSecondsThreshold;
        var reasons = (notStreaming ? 1 : 0) + (paused ? 1 : 0) + (lagging ? 1 : 0);
        return reasons == 0 ? null : new Verdict(notStreaming, paused, lagging, reasons);
    }
}

public sealed partial class PgTargetFactCollector
{
    /// <summary>
    /// #12099: <c>PG_STANDBY_STALLED</c>. Reads the newest <c>pg_standby_stats</c> sample of the last <see cref="StandbyStalledFinding.FreshMinutes"/> minutes
    /// through <see cref="DarlingPgStandbyStatsReader"/>, the read <c>get_pg_standby_stats</c> serves. A primary, an Aurora target and a standby that is
    /// replaying have no sample or no verdict, so the fact is absent there.
    /// </summary>
    private async Task ReadStandbyStalledFactAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            var end = context.TimeRangeEnd;
            var row = await DarlingPgStandbyStatsReader.GetPgStandbyStatsAsync(
                _postgres, context.ServerId, end.AddMinutes(-StandbyStalledFinding.FreshMinutes), end, context.CancellationToken);
            if (row is null) return;

            var verdict = StandbyStalledFinding.Decide(row.ReceiverStatus, row.ReplayPauseState, row.ReplayLagBytes, row.ReplayLagSeconds);
            if (verdict is null) return;

            var fact = new Fact
            {
                Source = PgTargetSources.ConfigSource,
                Key = PgTargetFactKeys.StandbyStalled,
                Value = verdict.Reasons,
                ServerId = context.ServerId,
                Metadata =
                {
                    [StandbyStalledFinding.ReceiverNotStreamingKey] = verdict.ReceiverNotStreaming ? 1 : 0,
                    [StandbyStalledFinding.ReplayPausedKey] = verdict.ReplayPaused ? 1 : 0,
                    [StandbyStalledFinding.ReplayLaggingKey] = verdict.ReplayLagging ? 1 : 0,
                },
            };
            if (row.ReplayLagSeconds is { } seconds) fact.Metadata[StandbyStalledFinding.ReplayLagSecondsKey] = Math.Round(seconds, 1);
            if (row.ReplayLagBytes is { } bytes) fact.Metadata[StandbyStalledFinding.ReplayLagBytesKey] = bytes;
            facts.Add(fact);
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            ReportCollectionFailure(ex, context);
        }
    }
}
