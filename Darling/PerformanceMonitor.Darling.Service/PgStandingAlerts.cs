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
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Darling.Service;

/// <summary>#12274: what one standing-alert family's read came back with: whether it answered, the capture time it was judged on, and the findings it produced.</summary>
internal sealed record PgStandingRead(PostgresReadStatus Status, DateTime? NewestSampleUtc, IReadOnlyList<PostgresAlertEvaluator.Finding> Findings)
{
    /// <summary>#12875: why this server no longer raises the family's alerts. Set, it closes every standing subject and resets the gate.</summary>
    public string? ReleasedBecause { get; init; }
}

/// <summary>
/// The state and the decisions of the PostgreSQL standing alerts (#12274). All of it is in memory, so a condition that
/// ends during a restart sends no cleared notice.
/// </summary>
internal sealed class PgStandingAlerts
{
    private readonly Func<DateTime> _utcNow;
    private readonly Func<AlertOutcome, CancellationToken, Task<AlertDelivery?>> _deliver;
    private readonly Func<AlertResolution, Task> _resolve;
    private readonly Func<AlertMuteContext, MuteJudgment> _judgeMute;
    private readonly FailedSendBackoff _failedSends;
    private readonly ILogger _logger;

    /* The cooldown stamp is per server|metric|subject|severity, the standing set and the gate per server|metric|subject. */
    private readonly ConcurrentDictionary<string, DateTime> _lastPgStandingAlert = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, bool> _pgStandingSubjects = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, (PersistenceState State, DateTime? LastSampleUtc)> _pgStandingGate = new(StringComparer.Ordinal);

    public PgStandingAlerts(
        Func<DateTime> utcNow, Func<AlertOutcome, CancellationToken, Task<AlertDelivery?>> deliver, Func<AlertResolution, Task> resolve,
        Func<AlertMuteContext, MuteJudgment> judgeMute, FailedSendBackoff failedSends, ILogger logger)
    {
        _utcNow = utcNow;
        _deliver = deliver;
        _resolve = resolve;
        _judgeMute = judgeMute;
        _failedSends = failedSends;
        _logger = logger;
    }

    internal ConcurrentDictionary<string, DateTime> LastSentForTests => _lastPgStandingAlert;

    internal ConcurrentDictionary<string, bool> StandingForTests => _pgStandingSubjects;

    /// <summary>
    /// #12274: the subjects whose standing alert a read clears. Only an answered read clears: a read with no sample (the collector stored nothing inside the freshness window)
    /// freezes every standing alert where it stands, because silence is not health (#3653). An answered read clears each standing subject that has no finding now.
    /// </summary>
    internal static List<string> PgStandingToClear(
        IEnumerable<string> standingSubjects, PostgresReadStatus status, IReadOnlyCollection<string> firingSubjects) =>
        status != PostgresReadStatus.Ok
            ? new List<string>()
            : standingSubjects.Where(subject => !firingSubjects.Contains(subject)).ToList();

    /// <summary>
    /// #12287: runs the persistence gate over one answered read of a standing-alert family and returns the subjects whose
    /// incident is open after it. A breaching subject advances toward <paramref name="breachSamples"/>, a non-breaching one
    /// toward <paramref name="clearSamples"/>, and an open subject stays open through the clear streak. The streak moves
    /// once per collection. A subject with no streak and no open incident is dropped.
    /// </summary>
    internal static HashSet<string> PgGateObserve(
        ConcurrentDictionary<string, (PersistenceState State, DateTime? LastSampleUtc)> gateState, string prefix, DateTime? sampleUtc,
        IReadOnlySet<string> breachingSubjects, int breachSamples, int clearSamples, Func<string, DateTime?>? sampleOf = null)
    {
        var subjects = new HashSet<string>(breachingSubjects, StringComparer.Ordinal);
        foreach (var key in gateState.Keys)
        {
            if (key.StartsWith(prefix, StringComparison.Ordinal))
            {
                subjects.Add(key[prefix.Length..]);
            }
        }

        var open = new HashSet<string>(StringComparer.Ordinal);
        foreach (var subject in subjects)
        {
            var key = prefix + subject;
            var (state, last) = gateState.TryGetValue(key, out var prior) ? prior : (PersistenceState.Initial, (DateTime?)null);
            /* #12844: a subject read from an older run than the family's newest advances on its own run's time. */
            var at = sampleOf?.Invoke(subject) ?? sampleUtc;
            if (at is null || last != at)
            {
                state = AlertPersistenceGate.Evaluate(state, breachingSubjects.Contains(subject), breachSamples, clearSamples).State;
                last = at ?? last;
            }

            if (state.Firing)
            {
                open.Add(subject);
            }

            if (state.Firing || state.ConsecutiveBreaches > 0)
            {
                gateState[key] = (state, last);
            }
            else
            {
                gateState.TryRemove(key, out _);
            }
        }

        return open;
    }

    /// <summary>#12875: closes a family this server no longer raises: its gate is reset and each standing subject gets its cleared notice.</summary>
    public async Task ReleaseAsync(AlertServerSnapshot snapshot, string metricName, string clearedTitle, string because)
    {
        var prefix = string.Create(CultureInfo.InvariantCulture, $"{snapshot.ServerKey}|{metricName}|");
        foreach (var key in _pgStandingGate.Keys.Where(k => k.StartsWith(prefix, StringComparison.Ordinal)))
        {
            _pgStandingGate.TryRemove(key, out _);
        }

        foreach (var key in _pgStandingSubjects.Keys.Where(k => k.StartsWith(prefix, StringComparison.Ordinal)))
        {
            _pgStandingSubjects.TryRemove(key, out _);
            await _resolve(new AlertResolution(
                snapshot.ServerKey, snapshot.ServerName, metricName, clearedTitle, $"{snapshot.ServerName}: {key[prefix.Length..]} is closed here, {because}",
                key[prefix.Length..]));
        }
    }

    /// <summary>
    /// #12274: one answered read fires each finding (a cooldown per subject and severity) and sends a cleared notice for
    /// each standing subject the read omits. A read with no sample does neither (<see cref="PgStandingToClear"/>).
    /// <paramref name="sent"/> runs after each send, so the caller's clock times the reads only.
    /// </summary>
    public async Task ApplyAsync(
        AlertServerSnapshot snapshot, string metricName, string clearedTitle, Func<string, string> clearedMessage, PgStandingRead read,
        int cooldownMinutes, Action sent, CancellationToken cancellationToken,
        (int BreachSamples, int ClearSamples)? gate = null, Func<string, DateTime?>? sampleOf = null)
    {
        if (read.ReleasedBecause is { } because)
        {
            await ReleaseAsync(snapshot, metricName, clearedTitle, because);
            sent();
            return;
        }

        if (read.Status != PostgresReadStatus.Ok)
        {
            return;
        }

        var now = _utcNow();
        var cooldown = TimeSpan.FromMinutes(Math.Max(1, cooldownMinutes));
        var prefix = string.Create(CultureInfo.InvariantCulture, $"{snapshot.ServerKey}|{metricName}|");

        var firing = read.Findings.Select(f => f.Subject).ToHashSet(StringComparer.Ordinal);
        IReadOnlyList<PostgresAlertEvaluator.Finding> findings = read.Findings;
        if (gate is { } persistence)
        {
            /* #12287: a presence-shaped condition pages at K consecutive collections and closes after the clear count, so one breaching sample pages nothing and one dip clears nothing. */
            var gateOpen = PgGateObserve(
                _pgStandingGate, string.Create(CultureInfo.InvariantCulture, $"{snapshot.ServerKey}|{metricName}|"), read.NewestSampleUtc,
                firing, persistence.BreachSamples, persistence.ClearSamples, sampleOf);
            findings = read.Findings.Where(f => gateOpen.Contains(f.Subject)).ToList();
            firing = gateOpen;
        }

        var standing = _pgStandingSubjects.Keys
            .Where(k => k.StartsWith(prefix, StringComparison.Ordinal))
            .Select(k => k[prefix.Length..])
            .ToList();
        foreach (var subject in PgStandingToClear(standing, read.Status, firing))
        {
            _pgStandingSubjects.TryRemove(prefix + subject, out _);
            await _resolve(new AlertResolution(
                snapshot.ServerKey, snapshot.ServerName, metricName, clearedTitle, clearedMessage(subject), subject));
            sent();
        }

        foreach (var finding in findings)
        {
            _pgStandingSubjects[prefix + finding.Subject] = true;

            var cooldownKey = string.Create(CultureInfo.InvariantCulture, $"{prefix}{finding.Subject}|{finding.Severity}");
            if (LastFiredStamp.TryGet(_lastPgStandingAlert, cooldownKey, now, out var last) && now - last < cooldown)
            {
                continue;
            }

            _lastPgStandingAlert[cooldownKey] = now;

            var mute = _judgeMute(new AlertMuteContext
            {
                ServerName = snapshot.ServerName,
                ServerId = snapshot.ServerId,
                MetricName = finding.MetricName,
                DatabaseName = metricName == PostgresAlertEvaluator.IdleInTransactionMetric ? finding.Subject : null,
            });

            var delivery = await _deliver(
                new AlertOutcome(
                    snapshot.ServerKey,
                    snapshot.ServerName,
                    finding.MetricName,
                    finding.CurrentValue,
                    finding.ThresholdValue,
                    Context: AlertSampleAge.Stamp(
                        new AlertContext
                        {
                            Incidents = new List<AlertIncident>
                            {
                                DarlingWorker.BuildPgSubjectIncident(snapshot.FingerprintServerName, finding.MetricName, finding.Subject, finding.Subject),
                            },
                        },
                        "collection", sampleOf?.Invoke(finding.Subject) ?? read.NewestSampleUtc, now),
                    DetailText: finding.ShortMessage,
                    finding.NumericCurrentValue,
                    finding.NumericThresholdValue,
                    Muted: mute.Muted,
                    Severity: finding.Severity,
                    ShortMessage: finding.ShortMessage,
                    Hold: mute.Hold)
                {
                    Subject = finding.Subject,
                },
                cancellationToken);
            sent();

            /* #4795: a send that reached no channel gets its cooldown stamp back-dated, so the next sweep that still sees the condition fires it again. */
            DarlingWorker.AfterPgFireCore(_failedSends, _logger, finding.MetricName, _lastPgStandingAlert, cooldownKey, now, cooldown, delivery);
        }
    }
}
