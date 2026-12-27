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
/// #12101: the decision behind <see cref="PgTargetFactKeys.SubscriptionStalled"/>. It takes the rows <c>get_pg_subscriptions</c>
/// returns, so the analysis and the read state the same numbers. A subscription counts when it is enabled with no apply worker, or
/// its apply or sync errors rose in the window. With a worker running they must not have stopped (<see cref="Recovered"/>), because
/// an older error is one it recovered from (#13479). For a disabled subscription the whole window counts, because
/// <c>disable_on_error</c> disables a subscription on the very error that stalled it. A disabled subscription with no new errors is
/// its owner's choice. The error counters are NULL below PostgreSQL 15, and NULL counts as no errors.
/// </summary>
public static class PgTargetSubscriptionStalledFinding
{
    /// <summary>The hours of stored captures read, the same as the read's default <c>hours_back</c>.</summary>
    public const int WindowHours = 24;

    /// <summary>The subscriptions that met a trigger, and what each trigger counted.</summary>
    public sealed record Decision(IReadOnlyList<DarlingPgSubscriptionReader.PgSubscriptionRow> Stalled, int NoWorker, long ApplyErrors, long SyncErrors);

    /// <summary><paramref name="rows"/> are the reader's rows. Null when no subscription is stalled.</summary>
    public static Decision? Decide(IReadOnlyList<DarlingPgSubscriptionReader.PgSubscriptionRow> rows)
    {
        ArgumentNullException.ThrowIfNull(rows);

        var stalled = new List<DarlingPgSubscriptionReader.PgSubscriptionRow>();
        var noWorker = 0;
        long applyErrors = 0;
        long syncErrors = 0;
        foreach (var row in rows)
        {
            var missing = row.State == DarlingPgSubscriptionReader.StateNoWorker;
            var apply = row.ApplyErrorsInWindow ?? 0;
            var sync = row.SyncErrorsInWindow ?? 0;
            if (!missing && apply <= 0 && sync <= 0)
                continue;
            if (row.State == DarlingPgSubscriptionReader.StateStreaming && Recovered(row))
                continue;

            stalled.Add(row);
            if (missing)
                noWorker++;
            applyErrors += Math.Max(0, apply);
            syncErrors += Math.Max(0, sync);
        }

        return stalled.Count == 0 ? null : new Decision(stalled, noWorker, applyErrors, syncErrors);
    }

    /// <summary>
    /// Whether the errors of a streaming subscription stopped: none in the newest captures, no table copy running after a failed one, and quiet for
    /// twice the time between the last two errors, because an attempt that copies a large table can run for an hour before it fails again.
    /// </summary>
    private static bool Recovered(DarlingPgSubscriptionReader.PgSubscriptionRow row)
    {
        if (row.ErrorsInNewestCaptures != 0 || (row.SyncErrorsInWindow > 0 && row.SyncWorkerCount > 0))
            return false;

        return row.LastErrorAt is not { } last || row.PreviousErrorAt is not { } previous || row.CapturedAt - last > (last - previous) * 2;
    }

    /// <summary>The fact for <paramref name="decision"/>: Value is how many subscriptions are stalled, the first one rides in the names and its own figures in the metadata.</summary>
    public static Fact ToFact(Decision decision, int serverId)
    {
        ArgumentNullException.ThrowIfNull(decision);

        var first = decision.Stalled[0];
        var fact = new Fact
        {
            Source = PgTargetSources.ConfigSource,
            Key = PgTargetFactKeys.SubscriptionStalled,
            Value = decision.Stalled.Count,
            ServerId = serverId,
            DatabaseName = first.DatabaseName,
            ObjectName = first.SubscriptionName,
        };
        fact.Metadata[PgTargetAdvice.SubscriptionNoWorkerKey] = first.State == DarlingPgSubscriptionReader.StateNoWorker ? 1 : 0;
        fact.Metadata[PgTargetAdvice.SubscriptionApplyErrorsKey] = Math.Max(0, first.ApplyErrorsInWindow ?? 0);
        fact.Metadata[PgTargetAdvice.SubscriptionSyncErrorsKey] = Math.Max(0, first.SyncErrorsInWindow ?? 0);
        return fact;
    }
}

public sealed partial class PgTargetFactCollector
{
    /// <summary>
    /// #12101: <c>PG_SUBSCRIPTION_STALLED</c>. Reads the <c>pg_subscription_stats</c> captures of the last
    /// <see cref="PgTargetSubscriptionStalledFinding.WindowHours"/> hours through <see cref="DarlingPgSubscriptionReader"/> and
    /// emits one fact when a subscription has no apply worker or its errors still rise. No capture emits nothing.
    /// </summary>
    private async Task ReadSubscriptionStalledFactAsync(AnalysisContext context, List<Fact> facts)
    {
        try
        {
            var end = context.TimeRangeEnd;
            var rows = await DarlingPgSubscriptionReader.ReadAsync(
                _postgres, context.ServerId, end.AddHours(-PgTargetSubscriptionStalledFinding.WindowHours), end, null, context.CancellationToken);

            if (PgTargetSubscriptionStalledFinding.Decide(rows) is { } decision)
                facts.Add(PgTargetSubscriptionStalledFinding.ToFact(decision, context.ServerId));
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            ReportCollectionFailure(ex, context);
        }
    }
}
