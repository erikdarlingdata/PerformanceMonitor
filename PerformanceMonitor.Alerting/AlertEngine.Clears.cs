/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Alerting;

public sealed partial class AlertEngine
{
    /// <summary>The name the clears a silenced server owes are saved under, in the per-server incident table.</summary>
    internal const string OwedClearsMetric = "Owed Clears";

    private const string OwedClearsSeedStep = "owed-clears";

    /* The open incidents this process delivered an alert for. */
    private readonly ConcurrentDictionary<(string Key, string Metric, string? Subject), bool> _reachedSomebody = new();

    /* Alerts that cleared once in this process: the fire rows from before the start belong to incidents that are over. */
    private readonly ConcurrentDictionary<(string Key, string Metric, string? Subject), bool> _clearedSinceStart = new();

    private readonly ConcurrentDictionary<string, List<AlertResolution>> _owedClears = new();

    /// <summary>True when the clear of a server-wide alert was sent since the start, or is owed. The history before the start shows it open.</summary>
    private bool ClearedOrOwedSinceStart(string key, string metric) =>
        _clearedSinceStart.ContainsKey((key, metric, null))
        || (_owedClears.TryGetValue(key, out var owed) && owed.Any(o => o.MetricName == metric));

    private const string TempDbSpaceResolvedTitle = "tempdb Space Resolved";
    private const string TempDbLogSpaceResolvedTitle = "tempdb Log Space Resolved";
    private const string TempDbGrowthFitResolvedTitle = "tempdb Growth Fit Resolved";
    private const string FileGrowthResolvedTitle = "Database File Growth Resolved";

    /* The incidents that were open when this process started and whose alert history is not read yet. */
    private readonly ConcurrentDictionary<(string Key, string Metric), bool> _restoredOpen = new();

    /// <summary>
    /// A restored open incident starts with a full cooldown, so that a restart does not repeat its alert. When the alert history
    /// shows that no alert reached anyone, this takes that cooldown away. A history that cannot be read keeps it.
    /// </summary>
    private async Task DropRestoredCooldownIfUnsentAsync(
        string key, string metric, string resolutionTitle, ConcurrentDictionary<string, DateTime> stamps, CancellationToken ct)
    {
        if (!_restoredOpen.TryRemove((key, metric), out _))
        {
            return;
        }

        if (HistoryIsOfAnEndedIncident(key, metric)
            || await ReadStandingAsync(key, metric, resolutionTitle, ct, countMuted: false, onlyReached: true) is { } standing
                && standing.NewestOpen() is null)
        {
            stamps.TryRemove(key, out _);
        }
    }

    /// <summary>True when a clear was owed at the start: the alerts in the history belong to that incident, which is over.</summary>
    private bool HistoryIsOfAnEndedIncident(string key, string metric) =>
        _clearedSinceStart.ContainsKey((key, metric, null))
        || (_owedClears.TryGetValue(key, out var owed) && owed.Any(o => o.MetricName == metric));

    /// <summary>
    /// The one way a check reports that its incident ended. While the server is silenced the clear of a delivered alert is held,
    /// and saved, until <see cref="SendOwedClearsAsync"/>. The clear of an alert that reached nobody is never held.
    /// </summary>
    private async Task ClearAsync(AlertResolution resolution, bool suppressed, DateTime now, CancellationToken ct)
    {
        var reached = await TakeReachedSomebodyAsync(resolution, ct);
        if (!suppressed)
        {
            await NotifyResolutionAsync(resolution with { ReachedNobody = !reached }, ct);
            return;
        }

        var owed = _owedClears.GetOrAdd(resolution.ServerKey, _ => []);
        if (!reached || owed.Any(o => o.MetricName == resolution.MetricName && o.Subject == resolution.Subject))
        {
            return;
        }

        owed.Add(resolution with { EndedUtc = now });
        await SaveOccurrencesAsync(resolution.ServerKey, OwedClearsMetric,
            owed.ToDictionary(o => JsonSerializer.Serialize(o), _ => new IncidentOccurrenceState(1, 1, now, now), StringComparer.Ordinal));
    }

    private Task SeedOwedClearsAsync(string key, CancellationToken ct) =>
        SeedStepAsync(key, OwedClearsSeedStep, "clears owed from before the restart", async () =>
        {
            var saved = await _stateStore.LoadIncidentOccurrencesAsync(key, OwedClearsMetric);
            if (saved is { Count: > 0 })
            {
                _owedClears[key] = saved.Keys.Select(o => JsonSerializer.Deserialize<AlertResolution>(o)!).ToList();
            }
        }, ct);

    private async Task SendOwedClearsAsync(string key, CancellationToken ct)
    {
        if (!_owedClears.TryRemove(key, out var owed) || owed.Count == 0)
        {
            return;
        }

        foreach (var resolution in owed)
        {
            /* _cpuEarlierPage stays: this clear is a toast, so the earlier page still holds the email and webhook cooldowns. */
            _clearedSinceStart[(key, resolution.MetricName, resolution.Subject)] = true;
            await NotifyResolutionAsync(resolution with
            {
                Message = string.Create(CultureInfo.InvariantCulture,
                    $"{resolution.Message} (ended at {resolution.EndedUtc:yyyy-MM-dd HH:mm} UTC, while this server was silenced)"),
                SentTogether = owed.Count > 1 ? owed : null,
            }, ct);
        }

        await ClearOccurrencesAsync(key, OwedClearsMetric);
    }

    /// <summary>
    /// Whether an alert of the ended incident reached anyone, and forgets it. For an incident from before this process the alert
    /// history answers. When that read fails, the answer is yes.
    /// </summary>
    private async Task<bool> TakeReachedSomebodyAsync(AlertResolution resolution, CancellationToken ct)
    {
        var id = (resolution.ServerKey, resolution.MetricName, resolution.Subject);
        var firstClear = _clearedSinceStart.TryAdd(id, true);
        if (_reachedSomebody.TryRemove(id, out _))
        {
            return true;
        }

        if (!firstClear || _openFireReader is null)
        {
            return false;
        }

        var standing = await ReadStandingAsync(
            resolution.ServerKey, resolution.MetricName, resolution.Title, ct, countMuted: false, onlyReached: true);
        return standing is null || standing.OpenFor(
            fire => IsAbout(AlertResolutionRecords.ReadFiredSubject(fire.ContextJson)),
            clear => IsAbout(AlertResolutionRecords.ReadResolvesSubject(clear.ContextJson))) is not null;

        bool IsAbout(string? subject) => subject is null || resolution.Subject is null || subject == resolution.Subject;
    }
}
