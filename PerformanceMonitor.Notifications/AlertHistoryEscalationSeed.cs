// Copyright (c) 2026 Erik Darling, Darling Data LLC
//
// Licensed under the MIT License. See LICENSE file in the project root for full license information.

using System;

namespace PerformanceMonitor.Notifications;

/// <summary>
/// The shared half of <see cref="IAlertHistoryStore.GetLastFiredTierAsync"/> (#5715 part B): the failed-send
/// predicate both stores spell in SQL, and the one place that turns "newest fire row" and "newest resolution row"
/// into the tier the engine seeds, so the DuckDB and PostgreSQL stores cannot answer the tie question differently.
/// </summary>
public static class AlertHistoryEscalationSeed
{
    /// <summary>
    /// Drops a row only when EVERY channel failed (<c>alert_sent</c> false and <c>send_error</c> not null): that fire restores
    /// the tier (<c>TierEscalation.Restore</c>), so history must not seed it. A legacy <c>undelivered</c> row is counted, which
    /// is harmless: only a Warning seeds, so the next Critical can only be an escalation.
    /// </summary>
    public const string KeepUnlessEveryChannelFailedFilter = "\nAND   (alert_sent OR send_error IS NULL)";

    /// <summary>
    /// #7086: SQL that drops digest rows from the standing-fire read. A fire held back from paging
    /// (<see cref="AlertHold"/>) is written with the <c>digest</c> disposition and paged nobody, so after a
    /// restart it must seed neither an escalation tier nor an open fire. <c>notification_type</c> is NOT NULL
    /// in both stores.
    /// </summary>
    public const string ExcludeDigestFilter = "\nAND   notification_type <> '" + AlertDelivery.ChannelDigest + "'";

    /// <summary>SQL that drops muted rows, for a family whose engine fire site does not record a muted fire's tier.</summary>
    public const string ExcludeMutedFilter = "\nAND   NOT muted";

    /// <summary>SQL that keeps the fires a remote channel sent, for a store with no tray.</summary>
    public const string ReachedByChannelFilter = "\nAND   alert_sent" + ExcludeMutedFilter;

    /// <summary>SQL that keeps the fires that reached somebody in Lite. A row with a failed send does not say whether the toast
    /// showed, so it counts as reached.</summary>
    public const string ReachedByChannelOrTrayFilter =
        "\nAND   (alert_sent OR send_error IS NOT NULL OR notification_type = '" + AlertDelivery.ChannelTray + "')" + ExcludeMutedFilter;

    /// <summary>
    /// Truncates <paramref name="value"/> to the microsecond both stores keep (a .NET tick is 100 ns and is not
    /// stored), so a window bound and a stored row compare at one precision and <see cref="Resolve"/>'s tie
    /// rule is decided by stored instants alone.
    /// </summary>
    public static DateTime TruncateToMicroseconds(DateTime value) => new(value.Ticks - (value.Ticks % 10), value.Kind);

    /// <summary>A fire is open unless a resolution row is as new as it or newer (a tie closes it). The one tie rule, shared by
    /// the tier seed above and <see cref="IAlertHistoryStore.GetOpenFireAsync"/> in both stores.</summary>
    public static bool IsOpen(DateTime fireAtUtc, DateTime? resolvedAtUtc) => resolvedAtUtc is not { } resolved || resolved < fireAtUtc;

    /// <summary>
    /// Tier of the newest fire row (<paramref name="contextJson"/>, read as <c>AlertHistoryRowSeverity.FiredAt</c> does). Null
    /// with no fire or tier, or a resolution as new or newer: a tie goes to the resolution, else a finished incident bypasses
    /// a cooldown. Volume Free Space stores a tier only for Critical: <paramref name="tierWhenRowCarriesNone"/> is Warning for it.
    /// </summary>
    public static AlertSeverityLevel? Resolve(
        DateTime? fireAtUtc, string? contextJson, DateTime? resolvedAtUtc, AlertSeverityLevel? tierWhenRowCarriesNone = null)
    {
        if (fireAtUtc is not { } fired)
        {
            return null;
        }

        if (!IsOpen(fired, resolvedAtUtc))
        {
            return null;
        }

        return AlertContextSerializer.TryReadSeverity(contextJson) ?? tierWhenRowCarriesNone;
    }
}
