// Copyright (c) 2026 Erik Darling, Darling Data LLC
//
// Licensed under the MIT License. See LICENSE file in the project root for full license information.

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// Asked once per server key per process (#5715 part B): the tier of the newest <see cref="MetricName"/> fire in
/// [<see cref="SinceUtc"/>, <see cref="UntilUtc"/>), unless a <see cref="ResolutionTitle"/> row closed it since.
/// </summary>
/// <param name="ServerKey">The engine's server key, the history row's server id.</param>
/// <param name="MetricName">The fire's metric name ("High CPU").</param>
/// <param name="ResolutionTitle">The resolution row's metric name ("CPU Resolved"): those rows are written under their title.</param>
/// <param name="SinceUtc">The start of the family's window: its cooldown, or 30 days for Deadlocks, whose episode pages once. An older
/// fire seeds nothing.</param>
/// <param name="UntilUtc">EXCLUSIVE: the engine's start instant. This process's in-memory tier covers later rows.</param>
/// <param name="CountMuted">False for the one family whose fire site does not record a muted fire's tier.</param>
/// <param name="TierlessRowIsWarning">True for Volume Free Space, which persists a tier only for Critical, so a tierless row
/// means Warning. For every other family a tierless row seeds nothing.</param>
public sealed record EscalationSeedQuery(
    string ServerKey, string MetricName, string ResolutionTitle, DateTime SinceUtc, DateTime UntilUtc, bool CountMuted,
    bool TierlessRowIsWarning);

/// <summary>
/// Asked on the first sweep of a server key in a process (#7068), with or without the condition, by an alert that outlives a
/// restart, and again after a failed read: the newest <see cref="MetricName"/> fire before <see cref="UntilUtc"/> that no
/// <see cref="ResolutionTitles"/> row closed. No lower bound: an incident standing for days is the same one after a restart.
/// </summary>
/// <param name="ServerKey">The engine's server key.</param>
/// <param name="MetricName">The fire's metric name.</param>
/// <param name="ResolutionTitles">The resolution rows' metric names.</param>
/// <param name="UntilUtc">EXCLUSIVE upper bound: the engine's start instant.</param>
/// <param name="CountMuted">False leaves muted fires out, for an alert whose in-process tier is the DELIVERED one (High CPU,
/// #7085).</param>
/// <param name="OnlyReached">True reads only the fires that may have reached somebody (<see cref="IAlertHistoryStore.GetReachedStandingAsync"/>).</param>
public sealed record OpenFireQuery(
    string ServerKey, string MetricName, IReadOnlyList<string> ResolutionTitles, DateTime UntilUtc, bool CountMuted = true,
    bool OnlyReached = false);

/// <summary>
/// The resolution titles of the six alerts that opt into <see cref="TierEscalation"/>, as constants so the engine's
/// <c>AlertResolution</c> sites and the history read name the same string (a resolution row is stored under its title),
/// and the host-side reader that answers an <see cref="EscalationSeedQuery"/> from an <see cref="IAlertHistoryStore"/>.
/// </summary>
public static class EscalationSeed
{
    public const string CpuResolvedTitle = OpenEngineAlerts.CpuResolvedTitle;
    public const string DeadlocksClearedTitle = OpenEngineAlerts.DeadlocksClearedTitle;
    public const string PoisonWaitsClearedTitle = "Poison Waits Cleared";
    public const string RunnableQueueClearedTitle = "Runnable Queue Cleared";
    public const string ClientTimeoutsClearedTitle = "Client Timeouts Cleared";
    public const string VolumeFreeSpaceResolvedTitle = "Volume Free Space Resolved";
    public const string PvsResolvedTitle = "Version Store (PVS) Resolved";

    /// <summary>The clear of an alert with no tiers: only the read of an alert from before the restart needs it.</summary>
    public const string LongRunningQueriesClearedTitle = "Long-Running Queries Cleared";

    /// <summary>
    /// #7068: answers an <see cref="OpenFireQuery"/> from <paramref name="store"/>, the standing-incident seed's reader for
    /// Lite and Darling alike. A failed read throws and the engine logs and counts it.
    /// </summary>
    public static Func<OpenFireQuery, CancellationToken, Task<AlertHistoryStanding>> OpenFireReaderFor(IAlertHistoryStore store)
    {
        if (store is null)
        {
            throw new ArgumentNullException(nameof(store));
        }

        return (query, _) => query.OnlyReached
            ? store.GetReachedStandingAsync(query.ServerKey, query.MetricName, query.ResolutionTitles, query.UntilUtc)
            : store.GetStandingAsync(query.ServerKey, query.MetricName, query.ResolutionTitles, null, query.UntilUtc, query.CountMuted);
    }

    /// <summary>
    /// Answers an <see cref="EscalationSeedQuery"/> from <paramref name="store"/>. The store's read throws on a failure
    /// and this lets it: the engine counts a read failure and retries on the next sweep.
    /// <para>The answer is the row's own tier. Only a Warning ever seeds, and the ENGINE drops anything else
    /// (<c>AlertEngine.EnsureEscalationSeededAsync</c>), so a Critical cannot cancel the next incident's escalation.</para>
    /// </summary>
    public static Func<EscalationSeedQuery, CancellationToken, Task<AlertSeverityLevel?>> ReaderFor(IAlertHistoryStore store)
    {
        if (store is null)
        {
            throw new ArgumentNullException(nameof(store));
        }

        /* A fire row with no persisted tier seeds nothing, except in the family whose Warning rows are tierless by design
           (Volume Free Space writes a tier only for a Critical fire): the engine's family table says which, not the metric
           name. The name classifier called a tierless Deadlocks or Poison Wait row Critical (round 1 of #5715). */
        return (query, _) => store.GetLastFiredTierAsync(
            query.ServerKey, query.MetricName, query.ResolutionTitle, query.SinceUtc, query.CountMuted,
            query.TierlessRowIsWarning ? AlertSeverityLevel.Warning : null,
            query.UntilUtc);
    }
}
