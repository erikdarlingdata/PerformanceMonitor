using System.Globalization;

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
    /// without one. <paramref name="stop"/> is how far the run behind it came when it stopped early.
    /// </summary>
    internal static string LatestSnapshotLabel(string? captureTime, bool onlyMonitorCaptures, (int Reached, int Total)? stop) =>
        captureTime is not null ? $"Latest snapshot: {captureTime}{(stop is { } at ? $" (not complete: its run reached {Databases(at)})" : "")}"
        : onlyMonitorCaptures ? "Only snapshots of the monitor's own statements are stored"
        : "No snapshots stored";

    /// <summary>What the grid says when the newest capture has no row to show (#13682), for a server whose collector has no note of its own.</summary>
    internal static string LatestSnapshotEmptyText(
        bool hasCapture, bool onlyMonitorCaptures, bool databasesPicked, bool includeMonitor, (int Reached, int Total)? stop)
    {
        if (!hasCapture)
        {
            return onlyMonitorCaptures
                ? "Every stored snapshot holds only the monitor's own statements, which are left out."
                : "No active query snapshot is stored for this server.";
        }

        var leftOut = includeMonitor ? "WAITFOR statements are left out." : "WAITFOR statements and the monitor's own are left out.";
        return $"This snapshot has no running query{(databasesPicked ? " for the picked databases" : " to show")}. {leftOut}"
            + (stop is { } at ? $" This snapshot is not complete: its run reached {Databases(at)} before its time was up." : "");
    }

    private static string Databases((int Reached, int Total) stop) =>
        string.Create(CultureInfo.InvariantCulture, $"{stop.Reached:N0} of {stop.Total:N0} databases");
}
