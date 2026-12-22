using System;
using System.Globalization;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// Where an analysis source's stored history starts, and its retention (#8910). The window-empty answer uses it to tell a
/// window retention removed (it ends before <see cref="OldestRowUtc"/> with the purge running) from one collection missed.
/// One type for both products.
/// </summary>
/// <param name="OldestRowUtc">The oldest row the store holds for the source.</param>
/// <param name="RetentionHorizonUtc">Retention keeps rows back to this instant.</param>
/// <param name="LatestOldestRowUtc">The latest the oldest surviving row can be after a purge: horizon plus chunk slack
/// (Darling), or the first month start at or after the cutoff plus slack (Lite). Later means the store never held the window.</param>
/// <param name="EarliestOldestRowUtc">The earliest it can be while the purge runs. An earlier oldest row means the purge
/// has stalled.</param>
/// <param name="Source">The collector table of the oldest row (wait_stats, or pg_database_stats on PostgreSQL).</param>
/// <param name="RetentionDescription">The retention in words.</param>
public sealed record RetentionBoundary(
    DateTime OldestRowUtc,
    DateTime RetentionHorizonUtc,
    DateTime LatestOldestRowUtc,
    DateTime EarliestOldestRowUtc,
    string Source,
    string RetentionDescription)
{
    /// <summary>
    /// The slack a product adds around the instant its purge rule gives. A purge removes whole chunks or files, and a collector
    /// outage moves the first row later. A store whose first row is much newer than the horizon never held the window.
    /// </summary>
    public static readonly TimeSpan HorizonSlack = TimeSpan.FromDays(1);

    /// <summary>
    /// True when a window ending at <paramref name="windowEndUtc"/> ended before the oldest row the store keeps and that row sits
    /// where a running purge leaves it (no later than <see cref="LatestOldestRowUtc"/>, no earlier than
    /// <see cref="EarliestOldestRowUtc"/>), so the purge removed rows the store once held. A stalled purge leaves the oldest row far
    /// before the horizon, so nothing is claimed.
    /// </summary>
    public bool RemovedWindow(DateTime windowEndUtc) =>
        windowEndUtc < OldestRowUtc && OldestRowUtc <= LatestOldestRowUtc && OldestRowUtc >= EarliestOldestRowUtc;

    /// <summary>The sentence that says retention removed the window.</summary>
    public string Describe() =>
        string.Create(
            CultureInfo.InvariantCulture,
            $"This window ends before the oldest row this store keeps ({OldestRowUtc:yyyy-MM-dd HH:mm} UTC, {RetentionDescription}). Retention removed it, and collection did not break.");
}
