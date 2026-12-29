/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// When every page of the FinOps tab has to read the selected server again. The page on screen reads at once, another page when it is
/// opened (#13973). The first show after start-up always reloads, since the store can hold nothing newer than the last run. Later shows
/// skip it when the last whole load is recent. A visible tab reloads when a collection for its selected server completes, at most once a minute.
/// </summary>
internal static class FinOpsShowReloadPolicy
{
    /// <summary>How recent the last whole per-server load may be for a show to skip the reload: flipping between tabs does not re-run the open page's reads each time.</summary>
    internal static readonly TimeSpan MinAge = TimeSpan.FromSeconds(30);

    /// <summary>How recent the last whole load may be for a completed collection to skip the reload: a collector cycle runs every minute, and one round of the open page's reads per cycle is the most a visible tab should add.</summary>
    internal static readonly TimeSpan CollectionReloadMinAge = TimeSpan.FromSeconds(60);

    /// <summary>
    /// True when showing the tab should run the whole per-server load: the first show since start-up
    /// (<paramref name="firstShowSinceStart"/>), none has run yet, or the last began at least <see cref="MinAge"/> ago.
    /// </summary>
    internal static bool ShouldReloadOnShow(DateTime? lastLoadStartedUtc, DateTime nowUtc, bool firstShowSinceStart = false) =>
        firstShowSinceStart || lastLoadStartedUtc is not DateTime last || nowUtc - last >= MinAge;

    /// <summary>
    /// True when a selection change should run the whole per-server load now (#9233): only while the tab is shown. A hidden tab
    /// leaves the load to its first show (<see cref="ShouldReloadOnShow"/>).
    /// </summary>
    internal static bool ShouldLoadOnSelectionChange(bool tabVisible) => tabVisible;

    /// <summary>
    /// True when a collection that finished at <paramref name="lastCollectionUtc"/> should reload the visible tab: it finished after
    /// the last whole load began, and that load began at least <see cref="CollectionReloadMinAge"/> ago. No load yet reloads.
    /// </summary>
    internal static bool ShouldReloadAfterCollection(DateTime? lastLoadStartedUtc, DateTime lastCollectionUtc, DateTime nowUtc) =>
        lastLoadStartedUtc is not DateTime last || (lastCollectionUtc > last && nowUtc - last >= CollectionReloadMinAge);
}
