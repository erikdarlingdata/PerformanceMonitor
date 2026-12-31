using System;
using System.Collections.Generic;
using System.Linq;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Notifications;

namespace Darling.Tests;

/// <summary>One fire row of the alert history. No flag at all is a throttled one: written, and no channel was tried.</summary>
internal sealed record SequenceAlertRow(
    DateTime At, bool Sent = false, bool Failed = false, bool Muted = false, bool Digest = false, bool Tray = false,
    double Value = 0, string? ContextJson = null)
{
    public string NotificationType =>
        Muted ? "muted"
        : Digest ? AlertDelivery.ChannelDigest
        : Tray ? AlertDelivery.ChannelTray
        : Sent ? "email"
        : Failed ? "failed" : "throttled";

    public string? SendError => Failed ? "smtp down" : null;
}

/// <summary>
/// The alert history of the sequence tests. It answers an <see cref="OpenFireQuery"/> as the PostgreSQL store does, or as the DuckDB
/// store of Lite does. The store tests of both apps compare it with the real store.
/// </summary>
internal sealed class SequenceAlertHistory(bool lite)
{
    public List<SequenceAlertRow> Fires { get; } = [];

    public List<DateTime> Clears { get; } = [];

    /// <summary>Adds the row of a send with the result "told", "failed" or "muted".</summary>
    public void Fire(DateTime at, string result, double value) =>
        Fires.Add(new SequenceAlertRow(at, Sent: result == "told", Failed: result == "failed", Muted: result == "muted", Value: value));

    public AlertHistoryStanding Answer(OpenFireQuery query)
    {
        var fires = Fires.Where(f => f.At < query.UntilUtc && !f.Digest && (query.OnlyReached ? Reached(f) : Counts(f, query.CountMuted)))
            .OrderByDescending(f => f.At)
            .Select(f => new AlertHistoryFire(f.At, f.Value, f.ContextJson))
            .ToList();

        /* A clear after the upper bound counts too. One older than every fire closes nothing. */
        return fires.Count == 0
            ? AlertHistoryStanding.Empty
            : new AlertHistoryStanding(fires, Clears.Where(c => c >= fires[^1].FireAtUtc)
                .OrderByDescending(c => c).Select(c => new AlertHistoryClear(c, null, null)).ToList());
    }

    private static bool Counts(SequenceAlertRow row, bool countMuted) => (row.Sent || !row.Failed) && (countMuted || !row.Muted);

    /* Lite cannot tell whether the toast of a failed send showed, so that row counts as reached. */
    private bool Reached(SequenceAlertRow row) => !row.Muted && (row.Sent || (lite && (row.Failed || row.Tray)));

    /// <summary>One row of every kind before <paramref name="until"/>, one at it, and clears before, between and after them.</summary>
    public static SequenceAlertHistory OneRowOfEveryKind(bool lite, DateTime until)
    {
        var history = new SequenceAlertHistory(lite);
        history.Fires.AddRange(
        [
            new(until.AddMinutes(-10), Failed: true),
            new(until.AddMinutes(-9), Muted: true),
            new(until.AddMinutes(-8), Tray: true),
            new(until.AddMinutes(-7), Sent: true, ContextJson: "{\"Severity\":\"Warning\"}"),
            new(until.AddMinutes(-6), Sent: true, Failed: true),
            new(until.AddMinutes(-5)),
            new(until.AddMinutes(-4), Digest: true),
            new(until.AddMinutes(-3), Muted: true),
            new(until.AddMinutes(-2), Failed: true, ContextJson: "{\"Severity\":\"Critical\"}"),
            new(until, Sent: true),
        ]);
        history.Clears.AddRange([until.AddMinutes(-11), until.AddMinutes(-8.5), until.AddMinutes(-7.5), until.AddMinutes(-4.5), until.AddMinutes(1)]);
        return history;
    }

    /// <summary>What a store and this class must agree on for one query.</summary>
    public static string Describe(AlertHistoryStanding standing) =>
        string.Join('\n', standing.Fires.Select(f => $"fire {f.FireAtUtc:HH:mm:ss.ffffff} {f.CurrentValue} {f.ContextJson}")
            .Concat(standing.Clears.Select(c => $"clear {c.AtUtc:HH:mm:ss.ffffff}")));
}
