using System.Collections.Generic;
using System.Globalization;
using PerformanceMonitor.Darling.Storage;

using SnapshotRunReach = PerformanceMonitor.Collectors.SnapshotRunReach;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// #8576: the words of the Active Queries sub-tab that tests hold to. The header names the stored captures of the range, and
/// plan tabs opened from a row use the plain-hyphen title shape ("QS Plan - Q1/P2", "Actual Plan - SPID 5").
/// </summary>
public static class ViewerActiveQueriesText
{
    /// <summary>The header over the Active Queries grid: what the grid shows, the captures stored for the range, not what runs now.</summary>
    public const string SectionHeader = "Captured Queries";

    /// <summary>
    /// The Plan Viewer tab title (and its tooltip) for a plan opened from an Active Queries row: "Estimated Plan - Session 126", or
    /// "Live Plan - Session 126" for the live plan. A plain hyphen, as the other plan tab titles use.
    /// </summary>
    public static string PlanTabLabel(bool live, int sessionId) =>
        string.Create(CultureInfo.InvariantCulture, $"{(live ? "Live" : "Estimated")} Plan - Session {sessionId}");

    /// <summary>
    /// The label beside the Latest Snapshot button (#13682). <paramref name="captureTime"/> is the shown time of the newest capture, null
    /// without one. <paramref name="reach"/> is what the run behind it did not read (#13703), null when it read every database.
    /// </summary>
    internal static string LatestSnapshotLabel(string? captureTime, bool onlyMonitorCaptures, IReadOnlyList<string> picked, SnapshotRunReach? reach) =>
        captureTime is not null ? $"Latest snapshot: {captureTime}{(reach?.MissingText(picked) is { } missing ? $" (not complete: {missing})" : "")}"
        : onlyMonitorCaptures ? "Only snapshots of the monitor's own statements are stored"
        : "No snapshots stored";

    /// <summary>What the grid says when the newest capture has no row to show (#13682), for a server whose collector has no note of its own.</summary>
    internal static string LatestSnapshotEmptyText(
        bool hasCapture, bool onlyMonitorCaptures, IReadOnlyList<string> picked, bool includeMonitor, SnapshotRunReach? reach)
    {
        if (!hasCapture)
        {
            return onlyMonitorCaptures
                ? "Every stored snapshot holds only the monitor's own statements, which are left out."
                : "No active query snapshot is stored for this server.";
        }

        /* The grid shows the first sentence of a long text, so a database that was not read comes before what the snapshot does not hold. */
        var notRead = reach?.NotRead(picked) ?? [];
        var sentences = new List<string>();
        if (notRead.Count > 0)
        {
            sentences.Add($"This snapshot did not read {string.Join(", ", notRead)}.");
        }

        if (reach?.FailedCountText(picked) is { } failed)
        {
            sentences.Add($"{failed} for this snapshot.");
        }

        if (picked.Count == 0 || notRead.Count < picked.Count)
        {
            var databases = picked.Count == 0 ? "" : notRead.Count > 0 ? " for the other picked databases" : " for the picked databases";
            sentences.Add($"This snapshot has no running query{databases}, not counting WAITFOR{(includeMonitor ? "" : " and the monitor's own")}.");
        }

        if (reach?.StopText is { } stop)
        {
            sentences.Add($"This snapshot is not complete: {stop} before its time was up.");
        }

        return string.Join(" ", sentences);
    }
}
