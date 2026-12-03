/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The MainWindow server-management + status-chrome partial (ported to parity with Lite's MainWindow):
/// the sidebar's favorite pinning + collection-freshness status dots, the right-click server menu, the
/// footer Add / Manage / Import / log buttons, the sidebar collapse toggle, and the multi-field status bar.
///
/// <para>Control plane (Stage 3): Add / Edit / Remove / Enable WRITE the desired-state
/// <c>config.config_monitored_servers</c> through <see cref="ViewerDataService"/>, so the Darling service
/// starts/stops collecting on its next reload — the sidebar shows that config-driven managed set
/// (<see cref="ViewerDataService.GetManagedServersAsync"/>), enriched with the observed collection facts.
/// The dots still come from collection freshness (the viewer never pings a monitored server), and
/// Connect/Disconnect have no meaning and are omitted. Favorites remain viewer-local
/// (<see cref="ViewerServerStore"/>, filed under the server's id so an edit of its host keeps the star, #4768),
/// starred and sorted-to-top here.</para>
/// </summary>
public partial class MainWindow
{
    /// <summary>The viewer's own server-definition registry, backing Add / Manage / Edit / Remove + favorites.</summary>
    private readonly ViewerServerStore _serverStore = new();

    /// <summary>The viewer's credential-profile registry, lazily built (it depends on <see cref="_serverStore"/>).</summary>
    private ViewerProfileStore? _profileStoreInstance;
    private ViewerProfileStore ProfileStore => _profileStoreInstance ??= new ViewerProfileStore(_serverStore);

    private bool _sidebarCollapsed;

    // ── Server-list enrichment (favorites + freshness) ──────────────────────────────

    /// <summary>
    /// Stamps each row's favorite flag from the registry (by server id; #4768) and returns the list sorted
    /// favorites-first, then by display name — Lite's pin ordering. Called on load and after a registry change.
    /// A flag an earlier version filed under the server's name is carried over to the id on this read.
    /// </summary>
    private List<DarlingServer> ApplyFavoritesAndSort(List<DarlingServer> servers)
    {
        foreach (var s in servers)
        {
            s.IsFavorite = _serverStore.IsFavorite(s.ServerId, s.ServerName);
        }

        return SortWithFavorites(servers);
    }

    private static List<DarlingServer> SortWithFavorites(List<DarlingServer> servers) =>
        servers
            .OrderByDescending(s => s.IsFavorite)
            .ThenBy(s => s.DisplayName, StringComparer.OrdinalIgnoreCase)
            .ToList();

    /// <summary>Re-stamps favorites on the currently-shown rows and re-sorts, preserving the selection.</summary>
    private void ReapplyFavoritesToServerList()
    {
        /* Favourite pins are a property of the SERVER, so stamp them across the whole fleet — not just
           whatever the sidebar currently shows. */
        foreach (var s in _fleet.All)
        {
            s.IsFavorite = _serverStore.IsFavorite(s.ServerId, s.ServerName);
        }

        /* Re-sort through the model and rebind its projection once, rather than assigning a fresh list to
           ItemsSource behind the model's back (which is how the bound list and the fleet drifted apart). */
        var selected = (ServerList.SelectedItem as FleetServerRow)?.Server.ServerId;
        _fleet.SetAll(SortWithFavorites(_fleet.All.ToList()));
        ServerListKeyboard.Rebind(ServerList, _fleet.Visible);

        /* A re-sort is not the user choosing a server, so the restore leaves the Recommendations and FinOps
           pickers where they are. */
        RestoreSidebarSelection(_fleet.ResolveSelection(selected));
    }

    /// <summary>Single-flight guard for <see cref="RefreshServerStatusAsync"/>. Declared beside the one method
    /// that owns it rather than with the shell's other guards, so a future caller reads the rule where the rule
    /// applies. Dispatcher-affine like every other guard here: the fleet timers, the connect path and the tab
    /// handlers all run on the UI thread, so the check-then-set needs no interlock.</summary>
    private bool _statusRefreshInFlight;
    private bool _statusRefreshRequested;

    /// <summary>
    /// Refreshes the sidebar status dots and the status bar's collector-health + collection fields from a
    /// collection-freshness query (the same MAX(collection_time) signal the Overview cards use).
    /// Updates each row in place so the dots recolour without resetting the list's selection.
    ///
    /// <para><b>Single-flight</b>, because both fleet timers fire this unawaited on an interval an operator can
    /// dial down to 10s (<see cref="ViewerAppSettings.NocRefreshIntervalSeconds"/>) and nothing else bounds it.
    /// One pass is TWO store reads — the freshness query plus <see cref="UpdateCollectorHealthTextAsync"/>'s own
    /// — each capped at <see cref="ViewerCommandDeadlines.CurrentInteractiveReadSeconds"/>, which is the solo
    /// 15 s when this is called on its own and the wider figure when a caller has declared a fan-out around it
    /// (both fleet-timer callers do). So an unguarded pass could hold a permit for twice that against the store
    /// connection pool (<see cref="ViewerStorePool.MaxPoolSize"/> — ten on a managed seat, the operator's value
    /// on a bring-your-own one) while the next tick started another. A deadline caps how long one stacked read
    /// holds a permit; it cannot stop the stacking, which is what this does.</para>
    ///
    /// <para><paramref name="replayIfBusy"/> is why this is not <c>_alertPollInFlight</c>'s plain drop. A
    /// PERIODIC caller drops, because the next tick IS its retry and replaying one would delete the interval's
    /// gap exactly when the store is slowest — back-to-back reads is the state being fixed, not a fix. A caller
    /// whose STATE changed under the in-flight read replays, because that read cannot answer for it: the
    /// freshness dictionary is fetched before an add/edit/remove and applied to <c>_fleet.All</c> after it, so a
    /// server registered mid-read is simply absent from the dictionary and paints as never-collected until
    /// something re-reads. The flag coalesces, so N requests during one pass cost one extra pass, not N.</para>
    /// </summary>
    private async Task RefreshServerStatusAsync(bool replayIfBusy = false)
    {
        if (_dataService is null)
        {
            return;
        }

        if (_statusRefreshInFlight)
        {
            if (replayIfBusy)
            {
                _statusRefreshRequested = true;
            }

            return;
        }

        _statusRefreshInFlight = true;
        try
        {
            do
            {
                _statusRefreshRequested = false;
                await ReadAndApplyServerStatusAsync();
            }
            while (_statusRefreshRequested);
        }
        finally
        {
            _statusRefreshInFlight = false;
        }
    }

    /// <summary>
    /// Drops the viewer-local favorite pin and alert-acknowledgement state for a server that left the
    /// registry. The one cleanup both kinds of remove run: the context-menu remove in this window, and a
    /// remove made elsewhere that <see cref="SyncServerSetAsync"/> notices.
    /// </summary>
    private void ForgetRemovedServer(DarlingServer server)
    {
        _serverStore.SetFavorite(server.ServerId, false, server.ServerName);
        _alertStateService.RemoveServerState(server.ServerId);
    }

    private bool _serverSetSyncInFlight;

    /// <summary>True while passes are skipped for want of a config list, so the skip is logged once, not per tick.</summary>
    private bool _serverSetSyncSkipping;

    /// <summary>
    /// Picks up servers added or removed outside this window (another viewer, the web viewer, the MCP add and
    /// remove tools) on the fleet refresh tick. Reads the config server list, which on a seeded store is the
    /// list <see cref="LoadServersAsync"/> loads, and compares its server ids with the loaded fleet's
    /// (<see cref="ViewerServerSetSync"/>). An unchanged set ends there, with no reload and no sidebar
    /// rebuild. A changed set runs <see cref="ForgetRemovedServer"/> for each server that left, then the
    /// reload a local add or remove ends with, which keeps the selection.
    ///
    /// <para>Only the config list can change anything. When the store is not seeded, or the seeded check
    /// fails this tick, there is no config list and the pass does nothing: the observed list the load falls
    /// back to lacks every configured server that has never collected, and comparing it would forget each of
    /// them. A store an older service has not seeded keeps the behavior it had before this sync: changes made
    /// elsewhere show after a restart.</para>
    ///
    /// <para>Single-flight like the tick's other reads: a tick that lands while a pass is still in flight
    /// drops, and the next tick compares again. A failed read is logged and left to the next tick rather than
    /// shown as a connection failure, because nothing on screen is wrong yet that was not wrong before.</para>
    /// </summary>
    private async Task SyncServerSetAsync()
    {
        if (_dataService is null)
        {
            return;
        }

        if (_serverSetSyncInFlight)
        {
            return;
        }

        _serverSetSyncInFlight = true;
        try
        {
            var registered = await _dataService.GetConfigManagedServersAsync();

            if (registered is null && !_serverSetSyncSkipping)
            {
                ViewerLogger.Info(
                    "ServerList",
                    "server list sync paused: the config server list is not readable (the store is not seeded, " +
                    "or the seeded check failed); it resumes on the first tick that can read it");
            }

            _serverSetSyncSkipping = registered is null;

            await ViewerServerSetSync.ApplyAsync(
                _fleet.All,
                registered,
                ForgetRemovedServer,
                () => LoadServersAsync(preserveSelection: true));
        }
        catch (Exception ex)
        {
            ViewerLogger.Warn("ServerList", $"server list read failed: {ex.Message}");
        }
        finally
        {
            _serverSetSyncInFlight = false;
        }
    }

    /// <summary>
    /// One pass of the freshness read + status-bar paint, with no guarding of its own — every caller must come
    /// through <see cref="RefreshServerStatusAsync"/>, which is the only thing keeping the passes serialized.
    /// </summary>
    private async Task ReadAndApplyServerStatusAsync()
    {
        if (_dataService is null)
        {
            return;
        }

        Dictionary<int, (DateTime? LastCollectionUtc, bool Attempted)> freshness;
        try
        {
            freshness = await _dataService.GetServerCollectionStateAsync();
        }
        catch (Exception ex)
        {
            /* Nothing was read this tick, so the dots and the Collection field must not keep last tick's answer: a
               green dot and "Collection: Active" under an unreachable store are claims nothing measured. */
            ViewerLogger.Warn("ServerStatus", $"freshness read failed: {ex.Message}");
            foreach (var s in _fleet.All)
            {
                s.ClearFreshness();
            }

            CollectionStatusText.Text = CollectionStatusUnknownLabel;
            return;
        }

        /* #7590: the service's own connect answer, read beside the freshness. A read that fails leaves the age rule in charge. */
        Dictionary<int, (DateTime SinceUtc, string? Error, DateTime? NextAttemptUtc)> connectDown;
        try
        {
            connectDown = await _dataService.GetServerConnectDownAsync();
        }
        catch (Exception ex)
        {
            ViewerLogger.Warn("ServerStatus", $"connect state read failed: {ex.Message}");
            connectDown = new Dictionary<int, (DateTime SinceUtc, string? Error, DateTime? NextAttemptUtc)>();
        }

        var nowUtc = DateTime.UtcNow;
        var servers = _fleet.All;

        DateTime? newest = null;

        foreach (var s in servers)
        {
            DateTime? last = freshness.TryGetValue(s.ServerId, out var t) ? t.LastCollectionUtc : null;
            /* #8464: whether any collector has run against the server, refreshed with its newest success so a server the collectors
               start failing against after the registry read bands Offline on this tick, not as awaiting its first collection. */
            s.Attempted = t.Attempted || s.Attempted;
            s.ConnectDownSince = connectDown.TryGetValue(s.ServerId, out var down) ? down.SinceUtc : null;
            s.LastConnectError = connectDown.TryGetValue(s.ServerId, out var down2) ? down2.Error : null;
            s.NextConnectAttemptUtc = connectDown.TryGetValue(s.ServerId, out var down3) ? down3.NextAttemptUtc : null;
            s.ApplyFreshness(last, nowUtc);

            if (last.HasValue && (newest is null || last.Value > newest.Value))
            {
                newest = last.Value;
            }
        }

        /* The status bar's collector-health field is the SELECTED server's REAL per-collector health —
           the server COUNT is a separate field (ServerCountText). Mirrors Lite's UpdateCollectorHealth. */
        await UpdateCollectorHealthTextAsync();

        CollectionStatusText.Text = CollectionStatusLabel(newest, nowUtc);
    }

    /// <summary>The status bar's Collection field when the freshness read failed: neither Active nor Idle, because
    /// neither was measured.</summary>
    internal const string CollectionStatusUnknownLabel = "Collection: Unknown";

    /// <summary>The status bar's Collection field from the fleet's newest collection: Idle when nothing has collected,
    /// Active within 90 seconds, otherwise how long ago.</summary>
    internal static string CollectionStatusLabel(DateTime? newestUtc, DateTime nowUtc)
    {
        if (newestUtc is null)
        {
            return "Collection: Idle";
        }

        var age = nowUtc - newestUtc.Value;
        return age.TotalSeconds < 90
            ? "Collection: Active"
            : $"Collection: {FormatAge(age)} ago";
    }

    /// <summary>
    /// The collector-health SCOPE the active tab defines: a per-server tab's server id, or null for the
    /// fleet-cumulative total on an aggregate tab.
    ///
    /// <para>Extracted so <see cref="UpdateCollectorHealthTextAsync"/>'s capture and its post-read verify
    /// are the SAME expression. Two spellings of "which scope is on screen" would compare two things and
    /// mean neither, and the verify is only worth having if it cannot drift from what it verifies.</para>
    ///
    /// <para>The scope is the SERVER ID, not the tab: Overview / Alert History / FinOps / Recommendations
    /// all read the same fleet aggregate, so moving between them is not a scope change and must not
    /// invalidate a read that is already in flight for it.</para>
    /// </summary>
    private int? SelectedTabCollectorScope() =>
        MainTabs.SelectedItem is System.Windows.Controls.TabItem { Content: ViewerServerTab serverTab }
            ? serverTab.ServerId
            : null;

    /// <summary>
    /// Sets the status bar's collector-health field from the ACTIVE TAB's scope, mirroring Lite's
    /// <c>UpdateCollectorHealth</c>: a per-server tab shows THAT server's collectors; an aggregate tab
    /// (Overview / Alert History / FinOps / Recommendations) shows the FLEET-CUMULATIVE total across all
    /// enabled servers (Lite's <c>GetHealthSummary(null)</c> on a non-server view). "Collectors: N OK" when
    /// all healthy, or "Collectors: N erroring" (with the failing names) when any collector is FAILING. Reads
    /// <see cref="ViewerDataService.GetFleetCollectionHealthByServerAsync"/> (#4226), whose rows carry the interval
    /// each collector is scheduled at on its server (#4999), and the
    /// <see cref="CollectorHealthRow.HealthStatus"/> banding the Collection Health tab's
    /// <see cref="ViewerDataService.GetCollectionHealthAsync"/> uses, so the status bar and that tab always agree.
    /// FAILING is the only "erroring" band — NO_PERMISSIONS (e.g. an RDS login lacking msdb rights) and
    /// SKIPPED-as-healthy (e.g. running_jobs on Azure SQL DB) surface in the Collection Health tab, not here,
    /// exactly like Lite. The server COUNT is a separate field (ServerCountText); this one is collectors,
    /// which is why the pre-fix "Collectors: {online-servers} OK" read wrong.
    ///
    /// <para><b>The scope is captured before the read and verified after it</b> (#2924). One field carries
    /// every scope's answer, so an answer read for a scope that has since left the screen must be dropped
    /// rather than painted: the operator can change tab during the read, which is one store read bounded at
    /// <see cref="ViewerCommandDeadlines.CurrentInteractiveReadSeconds"/>.</para>
    ///
    /// <para><b>A drop is right here, where <see cref="RefreshServerStatusAsync"/> needs a replay</b>, and
    /// the difference is whether anything else is going to ask. The event that invalidates the scope IS a
    /// re-read: <c>MainTabs_SelectionChanged</c> calls this method for the newly selected tab, so a
    /// mismatching answer is stale by definition and its replacement is already in flight. Replaying here
    /// would issue a third read for a scope two calls are already answering; dropping leaves the newest
    /// call — the only one whose scope can still match when it lands — to paint.</para>
    ///
    /// <para>The verify is what makes the ORDER of two overlapping calls stop mattering.
    /// <see cref="RefreshServerStatusAsync"/>'s guard serializes the timer path against itself, but the
    /// tab-change caller reaches this method directly and so can overlap it; without the verify, the read
    /// that STARTED later can land first and then be overwritten by the earlier one's stale scope, which
    /// stands until the next fleet tick.</para>
    /// </summary>
    private async Task UpdateCollectorHealthTextAsync()
    {
        if (_dataService is null)
        {
            CollectorHealthText.Text = "";
            CollectorHealthText.ToolTip = null;
            return;
        }

        /* Per-server tab -> that server's collectors; an aggregate tab -> the fleet-cumulative total across all
           enabled servers (mirrors Lite's cumulative count on a non-server view). */
        int? serverId = SelectedTabCollectorScope();

        List<CollectorHealthRow> health;
        try
        {
            /* #4226: the same fleet-wide rollup-backed, memoized read the Overview cards take their counts
               from — a per-server tab filters it to that server's rows; an aggregate tab concatenates every
               server's rows for the cumulative total, replacing what used to be a second raw fleet scan
               (the fleet-cumulative statement #4999 removed) or a raw per-server scan (GetCollectionHealthAsync) every tick.
               FleetCollectionHealthByServerSql itself carries no config_monitored_servers.is_enabled scope
               (a #4226 regression, fixed below it): a per-server tab must see that EXACT server's rows
               whether or not it is currently enabled or even registered yet, the same as the raw scans it
               replaced. Only the CUMULATIVE branch (no tab scope) still wants "enabled fleet only" — the
               scope that removed statement had — so it is applied here, against the registry already in
               memory, instead of inside the shared SQL. */
            var byServer = await _dataService.GetFleetCollectionHealthByServerAsync();
            if (serverId.HasValue)
            {
                health = byServer.TryGetValue(serverId.Value, out var serverRows) ? serverRows : new List<CollectorHealthRow>();
            }
            else
            {
                var enabledServerIds = _fleet.All.Where(s => s.IsEnabled).Select(s => s.ServerId).ToHashSet();
                health = byServer
                    .Where(kvp => enabledServerIds.Contains(kvp.Key))
                    .SelectMany(kvp => kvp.Value)
                    .ToList();
            }
        }
        catch (Exception ex)
        {
            ViewerLogger.Warn("ServerStatus", $"collector health read failed: {ex.Message}");
            return;
        }

        /* The tab moved while the read was in flight, so this answer describes a scope that is no longer on
           screen. Drop it ahead of EVERY paint below, the empty-result clear included — painting "" for a
           departed scope is the same wrong answer as painting its count. */
        if (SelectedTabCollectorScope() != serverId)
        {
            return;
        }

        PaintCollectorHealth(CollectorHealthText, health);
    }

    /// <summary>
    /// Paints the status bar's collector health from the rows in scope. Erroring collectors are named in a tooltip the code sets.
    /// The healthy count clears its own tooltip, so the status bar part's style shows the whole text while the part is trimmed.
    /// </summary>
    internal static void PaintCollectorHealth(System.Windows.Controls.TextBlock text, List<CollectorHealthRow> health)
    {
        if (health.Count == 0)
        {
            text.Text = "";
            text.ToolTip = null;
            return;
        }

        var failing = health.Where(h => h.HealthStatus == "FAILING" && !h.EngineGated).ToList();
        if (failing.Count > 0)
        {
            text.Text = $"Collectors: {failing.Count} erroring";
            // #4635: the fixed OrangeRed (#FF4500) was 3.44:1 on Light's status bar, under WCAG AA's 4.5:1 text floor.
            /* #4679: a live reference, not a copy - a copy kept the old theme's colour after a theme switch until the next tick. No fallback: all three themes declare the key. */
            text.SetResourceReference(System.Windows.Controls.TextBlock.ForegroundProperty, "CriticalTextBrush");
            text.ToolTip = "Failing: " + string.Join(", ", failing.Select(h => h.CollectorName).Distinct());
        }
        else
        {
            /* #6828: OK counts HEALTHY collectors only, so a WARNING collector is not called OK and the number matches the Overview cards'
               healthy counts (the same BandTally), and the warning and not-collected counts follow when there are any. */
            var tally = new CollectorHealthClassifier.BandTally();
            foreach (var h in health)
            {
                tally = tally.Add(h.CollectorName, h.HealthStatus, h.ServerAlwaysOnOff, h.EngineGated);
            }

            text.Text = CollectorCountText.StatusBar(tally);
            text.SetResourceReference(System.Windows.Controls.TextBlock.ForegroundProperty, "ForegroundMutedBrush");
            text.ClearValue(FrameworkElement.ToolTipProperty);
        }
    }

    /// <summary>Single-flight guard for <see cref="RefreshStoreSizeAsync"/>. See that method for why this one
    /// has no replay companion.</summary>
    private bool _storeSizeRefreshInFlight;

    /// <summary>
    /// Refreshes the status bar's database-size field from the store's on-disk size.
    ///
    /// <para><b>Single-flight with a plain drop</b> — <c>_alertPollInFlight</c>'s shape, not
    /// <see cref="RefreshServerStatusAsync"/>'s replay — because a dropped request here is genuinely redundant
    /// rather than merely late. This read takes no scope: one store-wide size, painted into one status-bar
    /// field. So the in-flight read writes the same field with an answer no staler than a fresh read's, and no
    /// caller can be left waiting on a value the running read will not produce. A replay flag would only buy a
    /// second read of a number that moves in gigabytes per day, on the exact cadence being throttled.</para>
    /// </summary>
    private async Task RefreshStoreSizeAsync()
    {
        if (_dataService is null || _storeSizeRefreshInFlight)
        {
            return;
        }

        _storeSizeRefreshInFlight = true;
        try
        {
            var bytes = await _dataService.GetStoreSizeBytesAsync();
            DatabaseSizeText.Text = bytes.HasValue
                ? $"Database: {(_dataService.StoreSizeIsEstimate ? "~" : "")}{FormatBytes(bytes.Value)}{(_dataService.StoreSizeIsEstimate ? " (estimate)" : "")}"
                : "Database: --";
        }
        catch (Exception ex)
        {
            ViewerLogger.Warn("ServerStatus", $"store size read failed: {ex.Message}");
        }
        finally
        {
            _storeSizeRefreshInFlight = false;
        }
    }

    private static string FormatAge(TimeSpan age)
    {
        if (age.TotalMinutes < 1) return $"{age.TotalSeconds:F0}s";
        if (age.TotalHours < 1) return $"{age.TotalMinutes:F0}m";
        if (age.TotalDays < 1) return $"{age.TotalHours:F0}h";
        return $"{age.TotalDays:F0}d";
    }

    private static string FormatBytes(long bytes)
    {
        const double mb = 1024.0 * 1024.0;
        const double gb = mb * 1024.0;
        return bytes >= gb ? $"{bytes / gb:F1} GB" : $"{bytes / mb:F0} MB";
    }

    // ── Server-row context menu (Toggle Favorite / Edit / Remove — no Connect/Disconnect) ─────

    /// <summary>The <see cref="DarlingServer"/> behind a server-row context-menu click (mirrors Lite's resolver).</summary>
    private static DarlingServer? GetServerFromContextMenu(object sender)
    {
        if (sender is not MenuItem menuItem)
        {
            return null;
        }

        var contextMenu = menuItem.Parent as ContextMenu;
        var target = contextMenu?.PlacementTarget as FrameworkElement;
        return (target?.DataContext as FleetServerRow)?.Server;
    }

    private void ServerContextMenu_ToggleFavorite_Click(object sender, RoutedEventArgs e)
    {
        var server = GetServerFromContextMenu(sender);
        if (server is null)
        {
            return;
        }

        var isFavorite = _serverStore.ToggleFavorite(server.ServerId, server.ServerName);
        server.IsFavorite = isFavorite;
        ReapplyFavoritesToServerList();

        /* #2434: the status line is this action's whole report, so it must not say the pin happened when
           viewer-servers.json refused the write — the star would be back where it was on the next launch
           with nothing said. The store's log line has the reason; this is the half the user sees. */
        StatusText.Text = _serverStore.LastSaveSucceeded
            ? (isFavorite ? $"Pinned {server.DisplayName}" : $"Unpinned {server.DisplayName}")
            : $"Could not save the pin for {server.DisplayName}: see the viewer log. It will be back as it was on the next launch.";
    }

    private async void ServerContextMenu_Edit_Click(object sender, RoutedEventArgs e)
    {
        var server = GetServerFromContextMenu(sender);
        if (server is null || _dataService is null)
        {
            return;
        }

        try
        {
            /* Load the store row by the shared server_id. It is normally present (the sidebar shows the
               config-driven set); on a pre-seed store showing collect.servers, seed a new definition from the
               server's name so the operator can add it to the store. */
            var row = await _dataService.GetMonitoredServerAsync(server.ServerId);
            /* Filed under the server's id (#4768); the collected name and the row's host are what earlier
               versions filed it under, so a flag found under either is carried over here. */
            var favorite = _serverStore.IsFavorite(server.ServerId, server.ServerName, row?.Host);

            var dialog = row is not null
                ? new AddServerDialog(_dataService, _serverStore, ProfileStore, row, favorite) { Owner = this }
                : new AddServerDialog(_dataService, _serverStore, ProfileStore, server.ServerName, server.DisplayName) { Owner = this };

            if (dialog.ShowDialog() == true)
            {
                await LoadServersAsync(preserveSelection: true);
                StatusText.Text = $"Saved '{dialog.SavedDisplayName ?? server.DisplayName}'.";
            }
        }
        catch (Exception ex)
        {
            ViewerLogger.Error("ServerManagement", "Failed to open the edit dialog", ex);
            StatusText.Text = $"Could not edit the server: {ex.Message}";
        }
    }

    private async void ServerContextMenu_Remove_Click(object sender, RoutedEventArgs e)
    {
        var server = GetServerFromContextMenu(sender);
        if (server is null || _dataService is null || _dataService.IsReadOnly)
        {
            return;
        }

        var result = MessageBox.Show(
            $"Remove '{server.DisplayName}' from monitoring?\n\n" +
            "This deletes the server definition from the store, so the Darling service stops collecting it on " +
            "its next reload. Already-collected history is kept.",
            "Remove Server",
            MessageBoxButton.YesNo,
            MessageBoxImage.Question);

        if (result != MessageBoxResult.Yes)
        {
            return;
        }

        try
        {
            await _dataService.DeleteMonitoredServerAsync(server.ServerId);
            /* Drop the viewer-local favorite pin + alert-acknowledgement state for the gone server.
               Deliberately not gated on the write (#2434), unlike the pin toggle and the import above:
               this is removing a pin for a server that no longer exists, so a refused write leaves a stale
               entry nothing reads rather than losing anything the operator would miss. The store logs it. */
            ForgetRemovedServer(server);
            await LoadServersAsync(preserveSelection: true);
            StatusText.Text = $"Removed '{server.DisplayName}' from monitoring.";
        }
        catch (ViewerReadOnlyException ex)
        {
            StatusText.Text = ex.Message;
        }
        catch (ViewerSchemaSkewException ex)
        {
            StatusText.Text = ex.Message;
        }
        catch (Exception ex)
        {
            ViewerLogger.Error("ServerManagement", "Failed to remove server", ex);
            StatusText.Text = $"Could not remove the server: {ex.Message}";
        }
    }

    // ── Server-row silence (one-click whole-server alert mute via a server-scoped MuteRule) ─────

    /// <summary>
    /// "Silence This Server" — writes a whole-server mute rule (see
    /// <see cref="ViewerDataService.BuildServerSilenceRule"/>) the running Darling service honors on its next
    /// config reload: every future alert for this server is flagged muted (channels skipped for email/Teams/Slack).
    /// The tray does not wait for that: the rule joins <see cref="_viewerMuteRules"/> on success, so this viewer's
    /// toast filter honors it from the next poll (#3570 — before, "never toasts" held only once the service had
    /// reloaded and stamped the next row muted). The Darling shortcut over the multi-step Manage Mute Rules
    /// dialog, mirroring Lite's one-click "Silence This Server". Idempotent: an existing active silence is
    /// reported, not duplicated. Keyed on the server's store id (the display name is not unique). A read-only seat / schema-skew / failure degrades to the friendly status message like
    /// the other server-row writes.
    /// </summary>
    private async void ServerContextMenu_Silence_Click(object sender, RoutedEventArgs e)
    {
        var server = GetServerFromContextMenu(sender);
        if (server is null || _dataService is null || _dataService.IsReadOnly)
        {
            return;
        }

        try
        {
            var rules = await _dataService.GetMuteRulesAsync();
            if (rules.Any(r => ViewerDataService.IsWholeServerSilence(r, server.ServerId, server.DisplayName) && r.Enabled && !r.IsExpired && !r.IsUpcomingAt(DateTime.UtcNow)))
            {
                StatusText.Text = $"'{server.DisplayName}' is already silenced.";
                return;
            }

            var silence = ViewerDataService.BuildServerSilenceRule(server.ServerId, server.DisplayName);
            await _dataService.InsertMuteRuleAsync(silence);
            /* #2031: flip the sidebar's muted-bell immediately — the poll would catch up anyway. #3570: and
               hand the rule to the toast filter now (persist-then-cache), for the same reason. */
            server.SetSilenced(true);
            _viewerMuteRules.Add(silence);
            StatusText.Text =
                $"Silenced all alerts for '{server.DisplayName}': tray toasts stop now; the service applies it within "
                + $"{ViewerDataService.ServiceReloadTickSeconds} s. Right-click → Unsilence to restore.";
        }
        catch (ViewerReadOnlyException ex)
        {
            StatusText.Text = ex.Message;
        }
        catch (ViewerSchemaSkewException ex)
        {
            StatusText.Text = ex.Message;
        }
        catch (Exception ex)
        {
            ViewerLogger.Error("ServerManagement", "Failed to silence the server", ex);
            StatusText.Text = $"Could not silence the server: {ex.Message}";
        }
    }

    /// <summary>
    /// "Unsilence" — removes every whole-server silence rule for this server (the counter-action to
    /// <see cref="ServerContextMenu_Silence_Click"/>), so the service resumes delivering its alerts on the next
    /// reload. Only blanket silences match (see <see cref="ViewerDataService.IsWholeServerSilence"/>), so a
    /// specific metric/query mute the operator authored for the server is left alone. Reports when the server was
    /// not silenced.
    /// </summary>
    private async void ServerContextMenu_Unsilence_Click(object sender, RoutedEventArgs e)
    {
        var server = GetServerFromContextMenu(sender);
        if (server is null || _dataService is null || _dataService.IsReadOnly)
        {
            return;
        }

        try
        {
            var rules = await _dataService.GetMuteRulesAsync();
            var plan = ViewerDataService.PlanUnsilence(
                rules, server.ServerId, server.DisplayName,
                _fleet.All.Select(x => (x.ServerId, x.DisplayName)).ToList());
            const string listLoading = "the server list is still loading, so an older silence that also covers other servers was kept. Try again in a moment.";
            if (plan.DeleteRuleIds.Count == 0)
            {
                StatusText.Text = plan.ServerListIncomplete
                    ? $"'{server.DisplayName}' is still silenced: {listLoading}"
                    : $"'{server.DisplayName}' is not silenced.";
                return;
            }

            /* Replacements first: a failure part-way leaves a server silenced twice, never unsilenced. */
            foreach (var replacement in plan.CreateRules)
            {
                await _dataService.InsertMuteRuleAsync(replacement);
                _viewerMuteRules.Add(replacement);
            }

            foreach (var id in plan.DeleteRuleIds)
            {
                await _dataService.DeleteMuteRuleAsync(id);
            }

            /* #2031: flip the sidebar's muted-bell immediately — the poll would catch up anyway. #3570: and
               drop the silences from the toast filter's set too, so an un-silenced server can toast on the
               next poll rather than after the next re-read. */
            _viewerMuteRules.RemoveAll(r => plan.DeleteRuleIds.Contains(r.Id));
            if (plan.ServerListIncomplete)
            {
                /* A legacy silence was kept, so the server is still silenced: leave the bell on. */
                StatusText.Text = $"'{server.DisplayName}' is still silenced: {listLoading}";
                return;
            }

            server.SetSilenced(false);
            StatusText.Text = plan.CreateRules.Count == 0
                ? $"Unsilenced '{server.DisplayName}'."
                : $"Unsilenced '{server.DisplayName}'; kept {CountText.Plural(plan.CreateRules.Count, "other server")} that shared its legacy silence silenced, now keyed by server.";
            if (plan.CreateRules.Count > 0)
            {
                ViewerLogger.Info("ServerManagement", StatusText.Text);
            }
        }
        catch (ViewerReadOnlyException ex)
        {
            StatusText.Text = ex.Message;
        }
        catch (ViewerSchemaSkewException ex)
        {
            StatusText.Text = ex.Message;
        }
        catch (Exception ex)
        {
            ViewerLogger.Error("ServerManagement", "Failed to unsilence the server", ex);
            StatusText.Text = $"Could not unsilence the server: {ex.Message}";
        }
    }

    /// <summary>
    /// Refreshes every server's whole-server-silence indicator (#2031) from the store's mute rules — the
    /// sidebar muted-bell and the context menu's Silence/Unsilence exclusivity both read the resulting
    /// <see cref="DarlingServer.IsSilenced"/> flag — and, from the SAME read, replaces
    /// <see cref="_viewerMuteRules"/>, the rule set the tray-toast filter judges polled rows against (#3570).
    /// One store read serves both because they want the same thing: the rules in force right now, as the store
    /// has them. Rides the alert poll (the same cadence as the badge), over the WHOLE fleet like the badge does,
    /// so a rule created from another seat (or over MCP) reaches both the bell and the tray within a poll tick.
    ///
    /// <para>Never throws — a broken read must not disturb the refresh loop — and on a failed read the rule set
    /// is LEFT AS IT WAS rather than emptied: the previous read's rules, plus whatever this viewer wrote since,
    /// stay in force for the tray until a read succeeds. Emptying it would let one store blip un-mute every
    /// snoozed toast on this seat, which is the #3354 defect one process over.</para>
    /// </summary>
    private async Task UpdateServerSilencedAsync()
    {
        if (_dataService is null)
        {
            return;
        }

        try
        {
            var readStartedUtc = DateTime.UtcNow;
            var rules = await _dataService.GetMuteRulesAsync();
            var active = rules.Where(r => r.Enabled && !r.IsExpired && !r.IsUpcomingAt(DateTime.UtcNow)).ToList();

            /* Replace, not merge: the store is the authority. A rule this viewer added locally before this read
               began is in the store too (persist-then-cache), so it comes back in `rules`; a rule deleted from
               another seat is absent from `rules` and drops out here, which is the un-mute direction working.

               The one exception is a rule this viewer wrote WHILE the read was in flight. The click handlers
               run on this same UI thread, so a Snooze can land between the await above and this line; that
               rule is not in `rules` (the SELECT began before the INSERT) and a plain replace would drop it
               until the next poll — a one-tick hole in the very guarantee #3570 adds. Every local writer
               stamps CreatedAtUtc at the click, so "written during this read" is exactly "created at or after
               the read began", and only THOSE are carried over. A stale rule from a previous read can never
               pass that test, so a remote delete still lands on this poll. */
            foreach (var local in _viewerMuteRules)
            {
                if (local.CreatedAtUtc >= readStartedUtc && !active.Any(a => a.Id == local.Id))
                {
                    active.Add(local);
                }
            }

            _viewerMuteRules = active;

            foreach (var server in _fleet.All)
            {
                server.SetSilenced(active.Any(r => ViewerDataService.IsWholeServerSilence(r, server.ServerId, server.DisplayName)));
            }
        }
        catch (Exception ex)
        {
            ViewerLogger.Warn("ServerManagement", $"Silenced-state refresh failed: {ex.Message}");
        }
    }

    // ── Footer buttons (Add / Manage / Import Settings / View Log / Open Log Folder) ─────

    private async void AddServerButton_Click(object sender, RoutedEventArgs e)
    {
        if (_dataService is null)
        {
            StatusText.Text = "Connect to a Darling store before adding servers.";
            return;
        }

        var dialog = new AddServerDialog(_dataService, _serverStore, ProfileStore) { Owner = this };
        if (dialog.ShowDialog() == true)
        {
            await LoadServersAsync(preserveSelection: true);
            StatusText.Text = string.IsNullOrEmpty(dialog.SavedDisplayName)
                ? "Server saved."
                : $"Saved '{dialog.SavedDisplayName}'. The Darling service will start collecting it on its next reload.";
        }
    }

    private async void AddMultipleServersButton_Click(object sender, RoutedEventArgs e)
    {
        if (_dataService is null)
        {
            StatusText.Text = "Connect to a Darling store before adding servers.";
            return;
        }

        var dialog = new AddMultipleServersDialog(_dataService, _serverStore, ProfileStore) { Owner = this };
        if (dialog.ShowDialog() == true && dialog.AddedCount > 0)
        {
            await LoadServersAsync(preserveSelection: true);
            var msg = $"Added {CountText.Plural(dialog.AddedCount, "server")}";
            if (dialog.SkippedCount > 0) msg += $", skipped {CountText.Plural(dialog.SkippedCount, "duplicate")}";
            if (dialog.CollidedCount > 0) msg += $", {dialog.CollidedCount} collided (id matches another server)";
            if (dialog.FailedCount > 0) msg += $", {dialog.FailedCount} failed";
            StatusText.Text = msg + $". The Darling service will start collecting {(dialog.AddedCount == 1 ? "it" : "them")} on its next reload.";
        }
    }

    private async void ManageServersButton_Click(object sender, RoutedEventArgs e)
    {
        var window = new ManageServersWindow(_serverStore, ProfileStore, _dataService) { Owner = this };
        window.ShowDialog();
        if (window.ServersChanged)
        {
            await LoadServersAsync(preserveSelection: true);
        }
    }

    /// <summary>
    /// One-time import of the pre-Stage-3 <c>viewer-servers.json</c> server DEFINITIONS into the store, run
    /// once on first connect (see <see cref="ViewerServerMigration"/>). Best-effort: a failure never blocks
    /// startup — the sidebar still shows whatever the store already holds.
    /// </summary>
    private async Task MigrateViewerServersAsync()
    {
        if (_dataService is null || !OperatingSystem.IsWindows())
        {
            return;
        }

        try
        {
            var migration = new ViewerServerMigration(_serverStore, ProfileStore);
            var imported = await migration.MigrateAsync(_dataService);
            if (imported > 0)
            {
                ViewerLogger.Info("ServerMigration", $"Imported {imported} viewer-registered server(s) into the store.");
            }
        }
        catch (Exception ex)
        {
            ViewerLogger.Warn("ServerMigration", $"viewer-servers.json migrate-in failed: {ex.Message}");
        }
    }

    /// <summary>
    /// One-time import of the pre-Stage-3b viewer-local OPERATIONAL settings (alert engine, automated
    /// analysis, SMTP + Teams/Slack, MCP) out of viewer-settings.json into the control-plane store — the
    /// operational twin of <see cref="MigrateViewerServersAsync"/>. Defaults-only + marker-guarded (see
    /// <see cref="ViewerControlPlaneMigration"/>): never clobbers an operator-tuned store, runs once,
    /// best-effort. Read-only/disconnected seats skip.
    /// </summary>
    private async Task MigrateControlPlaneSettingsAsync()
    {
        if (_dataService is null || !OperatingSystem.IsWindows())
        {
            return;
        }

        try
        {
            var migration = new ViewerControlPlaneMigration(_appSettingsStore.Load());
            var imported = await migration.MigrateAsync(_dataService);
            if (imported > 0)
            {
                ViewerLogger.Info("ControlPlaneMigration", $"Imported {imported} viewer-local settings section(s) into the store.");
            }
        }
        catch (Exception ex)
        {
            ViewerLogger.Warn("ControlPlaneMigration", $"viewer-settings.json operational migrate-in failed: {ex.Message}");
        }
    }

    private void ViewLogButton_Click(object sender, RoutedEventArgs e)
    {
        var logFile = ViewerLogger.GetCurrentLogFile();
        try
        {
            var target = File.Exists(logFile) ? logFile : ViewerLogger.GetLogDirectory();
            if (string.IsNullOrEmpty(target))
            {
                MessageBox.Show("No log file has been written yet.", "View Log", MessageBoxButton.OK, MessageBoxImage.Information);
                return;
            }

            Process.Start(new ProcessStartInfo { FileName = target, UseShellExecute = true });
        }
        catch (Exception ex)
        {
            MessageBox.Show($"Could not open log file: {ex.Message}", "Error", MessageBoxButton.OK, MessageBoxImage.Error);
        }
    }

    private void OpenLogFolderButton_Click(object sender, RoutedEventArgs e)
    {
        var logDir = ViewerLogger.GetLogDirectory();
        if (string.IsNullOrEmpty(logDir))
        {
            logDir = ViewerLogger.DefaultLogDirectory();
        }

        try
        {
            Directory.CreateDirectory(logDir);
            Process.Start(new ProcessStartInfo { FileName = logDir, UseShellExecute = true });
        }
        catch (Exception ex)
        {
            MessageBox.Show($"Could not open log folder: {ex.Message}", "Error", MessageBoxButton.OK, MessageBoxImage.Error);
        }
    }

    /// <summary>
    /// Imports server definitions (and copies viewer settings/preferences when absent) from a previous
    /// viewer's per-user config folder — the Darling analog of Lite's Import Settings. Lite's DuckDB
    /// "Import Data" has no viewer meaning and is omitted. The migratable definitions are pushed into the
    /// store (Stage 3) so the service picks them up; cross-machine secrets don't travel, so SQL servers
    /// without a locally-resolvable secret land in the local registry only until re-credentialed.
    /// </summary>
    private async void ImportSettingsButton_Click(object sender, RoutedEventArgs e)
    {
        var dialog = new Microsoft.Win32.OpenFolderDialog
        {
            Title = "Select a previous PerformanceMonitorDarling config folder"
        };

        if (dialog.ShowDialog() != true)
        {
            return;
        }

        var sourceServers = Path.Combine(dialog.FolderName, "viewer-servers.json");
        if (!File.Exists(sourceServers))
        {
            MessageBox.Show(
                "No viewer-servers.json found in the selected folder.\n\n" +
                "Select the PerformanceMonitorDarling folder of a previous viewer install " +
                "(under %APPDATA%).",
                "Import Settings",
                MessageBoxButton.OK,
                MessageBoxImage.Warning);
            return;
        }

        try
        {
            var (imported, skipped) = _serverStore.ImportServersFromFile(sourceServers);

            var targetDir = Path.GetDirectoryName(ViewerServerStore.DefaultFilePath());
            var copied = 0;
            if (!string.IsNullOrEmpty(targetDir))
            {
                /* viewer-profiles.json rides along so imported profile-backed servers don't reference a
                   missing profile (secrets stay per-user in Credential Manager and are re-entered). */
                foreach (var fileName in new[] { "viewer-settings.json", "viewer-preferences.json", "viewer-profiles.json" })
                {
                    var source = Path.Combine(dialog.FolderName, fileName);
                    var destination = Path.Combine(targetDir, fileName);
                    if (File.Exists(source) && !File.Exists(destination))
                    {
                        Directory.CreateDirectory(targetDir);
                        File.Copy(source, destination);
                        copied++;
                    }
                }
            }

            /* Push the migratable definitions into the store so the service collects them (integrated auth
               travels; a SQL server's secret does not cross machines, so it lands locally only). */
            var pushedToStore = 0;
            var collidedInStore = 0;
            var refusedHostsInStore = 0;
            if (_dataService is not null && !_dataService.IsReadOnly && OperatingSystem.IsWindows())
            {
                var storeImport = await ViewerServerMigration.ImportFromStoreAsync(_serverStore, ProfileStore, _dataService);
                (pushedToStore, collidedInStore) = storeImport;
                refusedHostsInStore = storeImport.Refused;
            }

            /* #2434: "Imported N" is a claim about a file, and the registry write behind it can refuse —
               it does when viewer-servers.json could not be read AND could not be copied aside, which is
               exactly when the operator most needs to be told rather than reassured. Only checked when
               something was actually imported: with nothing to write, no write was attempted. */
            var registrySaved = imported == 0 || _serverStore.LastSaveSucceeded;

            var message = registrySaved
                ? $"Imported {CountText.Plural(imported, "server definition")}."
                : $"Read {CountText.Plural(imported, "server definition")}, but {(imported == 1 ? "it" : "they")} could not be saved to "
                  + $"{Path.GetFileName(ViewerServerStore.DefaultFilePath())}: see the viewer log. {(imported == 1 ? "It" : "They")} will "
                  + "not be there on the next launch.";
            if (skipped > 0)
            {
                message += $"\nSkipped {CountText.Plural(skipped, "already-configured server")}.";
            }
            if (pushedToStore > 0)
            {
                message += $"\nAdded {pushedToStore} to the monitored store (the service will collect them on its next reload).";
            }
            if (collidedInStore > 0)
            {
                message += $"\n{collidedInStore} not added to the monitored store: the id matches a different server already there (see the viewer log).";
            }
            if (refusedHostsInStore > 0)
            {
                message += $"\n{refusedHostsInStore} not added to the monitored store: the host is a named pipe, admin or path-style one, or a name, host, database or login holds a control character, which is not accepted (see the viewer log).";
            }
            if (copied > 0)
            {
                message += $"\nCopied {CountText.Plural(copied, "settings file")}. Restart the viewer to apply {(copied == 1 ? "it" : "them")}.";
            }
            message += "\n\nServer credentials are NOT importable (they live only in Windows Credential Manager, " +
                       "per user). Re-enter any SQL/service-principal secret in Manage Servers.";

            MessageBox.Show(message, "Import Settings", MessageBoxButton.OK,
                registrySaved ? MessageBoxImage.Information : MessageBoxImage.Warning);

            if (imported > 0 || pushedToStore > 0)
            {
                await LoadServersAsync(preserveSelection: true);
            }
        }
        catch (Exception ex)
        {
            ViewerLogger.Error("ImportSettings", "Import failed", ex);
            MessageBox.Show($"Failed to import settings: {ex.Message}", "Import Error", MessageBoxButton.OK, MessageBoxImage.Error);
        }
    }

    // ── Sidebar collapse toggle ─────────────────────────────────────────────────────

    /* #8266: false until the user collapses or opens the sidebar with its button. From then on the window width no longer
       switches it. */
    private bool _sidebarChosenByUser;

    /* The content grid's width (the window less its 10 DIP margins) below which the sidebar's 280 leaves too little for the tabs:
       it shows its rail instead. A 900 wide window is under it; 1280 is not. */
    private const double SidebarAutoCollapseWidth = 1080;

    private void ToggleSidebar_Click(object sender, RoutedEventArgs e)
    {
        _sidebarChosenByUser = true;
        SetSidebarCollapsed(!_sidebarCollapsed);
    }

    private void RootGrid_SizeChanged(object sender, SizeChangedEventArgs e)
    {
        if (_sidebarChosenByUser || !e.WidthChanged)
        {
            return;
        }

        var narrow = e.NewSize.Width < SidebarAutoCollapseWidth;
        if (narrow != _sidebarCollapsed)
        {
            SetSidebarCollapsed(narrow);
        }
    }

    private void SetSidebarCollapsed(bool collapsed)
    {
        _sidebarCollapsed = collapsed;

        if (collapsed)
        {
            SidebarColumn.Width = new GridLength(40);
            SidebarHeaderText.Visibility = Visibility.Collapsed;
            ServerSearchRow.Visibility = Visibility.Collapsed;
            ServerList.Visibility = Visibility.Collapsed;
            SidebarFooter.Visibility = Visibility.Collapsed;
            ServersHintText.Visibility = Visibility.Collapsed;
            SidebarToggleButton.Content = "»";
        }
        else
        {
            SidebarColumn.Width = new GridLength(280);
            SidebarHeaderText.Visibility = Visibility.Visible;
            ServerSearchRow.Visibility = Visibility.Visible;
            ServerList.Visibility = Visibility.Visible;
            SidebarFooter.Visibility = Visibility.Visible;
            ServersHintText.Visibility = ServerList.Items.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
            SidebarToggleButton.Content = "«";
        }
    }
}
