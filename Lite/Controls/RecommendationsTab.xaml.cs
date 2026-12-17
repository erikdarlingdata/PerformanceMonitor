/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Analysis.Recommendations;
using PerformanceMonitorLite.Database;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Controls;

/// <summary>
/// The Lite Recommendations surface (WS1c). Renders the advise-only
/// <see cref="LiteRecommendationItem"/> list from <see cref="LiteRecommendationsReader"/> as a
/// card list grouped into collapsible Critical / Warning / Info sections — mirroring the
/// Dashboard's Recommendations tab UX, but ADVISE-ONLY.
///
/// <para>
/// Lite is local-DuckDB, so there is NO Apply button and NO privileged execution path here, and there
/// permanently will not be (#2138): a per-workstation store cannot hold a shared audit trail of writes
/// to a server, which is what a remediation journal has to be. Each card offers "Ask AI" (copies an
/// MCP investigation prompt); cards whose finding carries a derivable copy-paste statement also
/// offer "Copy fix". The Dashboard's "Open in Active Queries" deep-link is omitted: the Lite
/// surface is a shared tab with a server selector, not a per-server tab that owns an Active Queries
/// view.
/// </para>
///
/// <para>
/// "Refresh" re-reads the latest persisted finding batch (advise-only — Lite does not persist the
/// drill-down detail the SQL generators need, so copy-paste SQL is usually absent on this path).
/// "Generate now" runs an on-demand analysis and maps the freshly-enriched in-memory findings
/// directly, so copy-paste SQL IS populated for that pass.
/// </para>
/// </summary>
public partial class RecommendationsTab : UserControl
{
    private DuckDbInitializer? _duckDb;
    private ScheduleManager? _scheduleManager;
    private ServerManager? _serverManager;
    private FindingStore? _findingStore;
    private AnalysisService? _historyProbe;
    private LiteRecommendationsReader? _reader;

    /* #4766: reads the selected server's own clock for the cards' Ask-AI prompt window. */
    private LocalDataService? _dataService;

    /* #4766: the clock of the open server tab for a server id, or null when that server has no tab open. */
    private Func<int, ServerClock?> _openTabClock = _ => null;

    private int _hoursBack = 24;
    private bool _isBusy;

    /* #2933: the one site in Lite that a generation token cannot help. _isBusy makes two loads of this
       card list mutually exclusive, so there is no interleave to order — what goes wrong here is the
       opposite: the operator switches server during a Generate now, ServerSelector_SelectionChanged's
       RefreshDataAsync bounces off _isBusy and is DROPPED, and the generate then paints the previous
       server's advice under a selector naming the new one, with nothing left to correct it. A drop-based
       mechanism can only make that worse. So this flag is the Darling viewer's replay companion
       (RefreshVisibleAsync's _refreshRequested, ViewerServerTab.RefreshActiveInnerTabAsync's): a request
       that arrives mid-load is remembered instead of discarded, and the holder re-runs once it is free,
       re-reading the selected server at the re-entered load's own entry. */
    private bool _reloadRequested;

    public RecommendationsTab()
    {
        InitializeComponent();
    }

    /// <summary>
    /// Initializes the control with required dependencies. <paramref name="duckDb"/> is the shared
    /// DuckDB handle (for the finding-store read + Generate now); <paramref name="serverManager"/>
    /// provides the server list and connection strings (Generate now). Mirrors the FinOps/Alerts
    /// tabs' Initialize-from-MainWindow contract.
    /// </summary>
    /// <param name="scheduleManager">Supplies each collector's cadence on the selected server (#3896). May be null:
    /// null bounds every read by the shipped default cadence.</param>
    /// <param name="openTabClock">#4766: the clock of the open server tab for a server id, or null when that server
    /// has no tab open. The second place a card's clock comes from, after the server's own collected one
    /// (<see cref="LiteRecommendationsViewModel.CardClock"/>).</param>
    public void Initialize(
        DuckDbInitializer duckDb, ServerManager serverManager, ScheduleManager? scheduleManager,
        Func<int, ServerClock?> openTabClock)
    {
        _duckDb = duckDb ?? throw new ArgumentNullException(nameof(duckDb));
        _scheduleManager = scheduleManager;
        _openTabClock = openTabClock;
        _serverManager = serverManager ?? throw new ArgumentNullException(nameof(serverManager));

        _findingStore = new FindingStore(_duckDb);
        _reader = new LiteRecommendationsReader(_findingStore);
        _dataService = new LocalDataService(_duckDb);
        _historyProbe = new AnalysisService(_duckDb);

        PopulateServerSelector();
        _ = RefreshDataAsync();
    }

    /// <summary>
    /// Refreshes the server dropdown from the current server list. Called when servers are
    /// added or removed (mirrors <c>FinOpsTab.RefreshServerList</c>).
    /// </summary>
    public void RefreshServerList()
    {
        if (_serverManager == null) return;

        var previousSelection = ServerSelector.SelectedItem as ServerConnection;
        var servers = _serverManager.GetAllServers();
        ServerSelector.ItemsSource = servers;

        if (previousSelection != null)
        {
            var match = servers.FirstOrDefault(s => s.Id == previousSelection.Id);
            if (match != null)
            {
                ServerSelector.SelectedItem = match;
                return;
            }
        }

        if (servers.Count > 0)
            ServerSelector.SelectedIndex = 0;
    }

    private void PopulateServerSelector()
    {
        if (_serverManager == null) return;

        var servers = _serverManager.GetAllServers();
        ServerSelector.ItemsSource = servers;
        if (servers.Count > 0)
            ServerSelector.SelectedIndex = 0;
    }

    private int GetSelectedServerId()
    {
        if (ServerSelector.SelectedItem is ServerConnection server)
            return RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
        return 0;
    }

    /// <summary>
    /// Re-reads recommendations for the selected server and re-renders. Read-only: surfaces the
    /// Loaded or all-clear Empty state, or the insufficient-data state when there are no findings and the
    /// server has not collected the history the analysis needs (<see cref="AnalysisHistoryGate"/>).
    /// </summary>
    public async Task RefreshDataAsync()
    {
        if (_reader is null || _dataService is null)
            return;

        if (_isBusy)
        {
            /* Remembered, not dropped: whoever holds the flag re-runs below and re-reads the selector. */
            _reloadRequested = true;
            return;
        }

        _isBusy = true;
        try
        {
            /* Re-read the selector on every pass, so a request that arrived mid-load is answered for the
               server selected NOW rather than the one selected when this call started. */
            do
            {
                _reloadRequested = false;

                if (ServerSelector.SelectedItem is not ServerConnection server)
                {
                    ApplyViewModel(LiteRecommendationsViewModel.FromItems(Array.Empty<LiteRecommendationItem>()));
                    continue;
                }

                ApplyViewModel(LiteRecommendationsViewModel.Loading());

                var serverId = GetSelectedServerId();
                var serverName = server.DisplayNameWithIntent;

                var items = await Task.Run(() => _reader.GetRecommendationsAsync(serverId, serverName, _hoursBack));

                /* A server with no stored findings and not enough collected history is still collecting, not
                   clear: ask the same history rule the analysis pass applies and show its message. A probe
                   that fails to read the span returns null, so it falls through to the normal all-clear path. */
                if (items.Count == 0 && _historyProbe is not null
                    && await Task.Run(() => _historyProbe.GetInsufficientHistoryMessageAsync(serverId))
                        is { Length: > 0 } insufficientMessage)
                {
                    ApplyViewModel(LiteRecommendationsViewModel.InsufficientData(insufficientMessage));
                    continue;
                }

                /* #4766: the cards' clock is the SELECTED server's own, read by the same serverId the findings
                   were read for. This tab has its own server selector, so it can show a server other than the one
                   whose tab the main window has open, and ServerTimeHelper's clock follows that tab; its offset
                   is also the one in force today, an hour off for a finding from before a daylight saving change.
                   A server with no collected clock yet keeps the offset its OWN server tab shows (never the
                   selected tab's), and with no tab open the machine's, not UTC. */
                var serverClock = await ReadCardClockAsync(_dataService, serverId, _openTabClock);

                var replicaNote = await ReadReplicaNoteAsync(serverId);
                ApplyViewModel(LiteRecommendationsViewModel.FromItems(items, serverClock).WithReplicaNote(replicaNote));
            }
            while (_reloadRequested);
        }
        catch (Exception ex)
        {
            AppLogger.Error("Recommendations", $"Failed to load recommendations: {ex.Message}", ex);
            // The failed notice replaces the spinner. The empty state is the all-clear, which a failed read cannot give (#11994).
            ApplyViewModel(LiteRecommendationsViewModel.Failed());
        }
        finally
        {
            _isBusy = false;
        }
    }

    /// <summary>
    /// The clock the cards of the server with <paramref name="serverId"/> convert on (#4766): that server's own
    /// collected clock, else the clock of that server's own open tab (<paramref name="openTabClock"/>), else the
    /// machine's (see <see cref="LiteRecommendationsViewModel.CardClock"/>). The read goes through the data service
    /// directly and not through <c>McpServerLocalWindow.ClockForAsync</c>, whose UTC fallback is the MCP tools' and
    /// not the desktop's: a server with no <c>server_properties</c> row yet is shown in UTC there and at the connect
    /// probe's offset on its own tab. The tab's clock is asked for before the read, on the caller's (UI) thread,
    /// because the open tabs are UI objects.
    /// </summary>
    private static async Task<ServerClock> ReadCardClockAsync(
        LocalDataService dataService, int serverId, Func<int, ServerClock?> openTabClock)
    {
        var openTab = openTabClock.Invoke(serverId);
        var collected = await Task.Run(() => dataService.GetServerClockAsync(serverId));
        return LiteRecommendationsViewModel.CardClock(collected, openTab);
    }

    /// <summary>
    /// Runs an on-demand analysis for the selected server (same construction path the background
    /// collector uses), then renders the freshly-enriched in-memory findings directly — which, unlike
    /// the stored-finding read path, carry drill-down detail, so copy-paste SQL is populated. If the
    /// engine reports insufficient collected history, surfaces the insufficient-data state; if it
    /// reports an empty analysis window (#3524/#3551 — the span gate passed on lifetime history but
    /// the window itself collected nothing, a dead-collector shape), surfaces the window-empty
    /// notice instead of the false all-clear an empty findings list would render as.
    /// </summary>
    private async void GenerateNowButton_Click(object sender, RoutedEventArgs e)
    {
        if (_duckDb is null || _serverManager is null || _dataService is null)
            return;

        if (_isBusy)
        {
            _reloadRequested = true;
            return;
        }

        if (ServerSelector.SelectedItem is not ServerConnection server)
            return;

        _isBusy = true;
        try
        {
            ApplyViewModel(LiteRecommendationsViewModel.Loading());
            StatusText.Text = "Generating…";

            var serverId = GetSelectedServerId();
            var serverName = server.DisplayNameWithIntent;

            // Fresh per-run AnalysisService (IsAnalyzing is per-instance), mirroring the collector.
            // AnalyzeAsync persists findings AND returns them enriched with drill-down detail.
            var planFetcher = new SqlPlanFetcher(_serverManager);
            var schedules = _scheduleManager;
            var servers = _serverManager;
            var analysisService = new AnalysisService(
                _duckDb,
                planFetcher,
            /* #3896: the cadence each collector runs at on this server, for the latest-value lookbacks. */
                schedules is null
                    ? null
                    : (id, collector) => schedules.GetFrequencyForStorageServer(servers, id, collector),
                /* #3941: the store's shared baseline tier, which the scheduled passes keep warm. */
                BaselineCache.For(_duckDb));

            var findings = await Task.Run(() => analysisService.AnalyzeAsync(serverId, serverName, hoursBack: 4));

            if (analysisService.InsufficientDataMessage is { Length: > 0 } message)
            {
                StatusText.Text = string.Empty;
                ApplyViewModel(LiteRecommendationsViewModel.InsufficientData(message));
                return;
            }

            /* #11994: a pass that ended on a fault returned no finding, so mapping the empty list below would render the all-clear.
               The failed notice takes the spinner's place. */
            if (analysisService.LastPassFaulted)
            {
                StatusText.Text = "Generate failed. See log.";
                ApplyViewModel(LiteRecommendationsViewModel.Failed());
                return;
            }

            /* #3524/#3551: zero facts in the window is a dead-collector shape, not a clean bill of
               health — mapping the empty findings list below would render the all-clear. */
            if (analysisService.WindowEmptyMessage is { Length: > 0 } windowEmptyMessage)
            {
                StatusText.Text = string.Empty;
                ApplyViewModel(LiteRecommendationsViewModel.WindowEmpty(windowEmptyMessage));
                return;
            }

            StatusText.Text = string.Empty;
            /* #8542: the cards of a fresh analysis follow the store's forcing state the way the stored load's do. */
            var items = await Task.Run(() => LiteRecommendationsReader.MapWithForcePlanStateAsync(
                findings, serverName, lens: null,
                batch => analysisService.TryGetForcePlanTargetStatesAsync(serverId, batch)));

            /* #4766: the selected server's own clock, by the serverId the analysis ran for (see RefreshDataAsync). */
            var serverClock = await ReadCardClockAsync(_dataService, serverId, _openTabClock);

            var replicaNote = await ReadReplicaNoteAsync(serverId);
            ApplyViewModel(LiteRecommendationsViewModel.FromItems(items, serverClock).WithReplicaNote(replicaNote));
        }
        catch (Exception ex)
        {
            AppLogger.Error("Recommendations", $"Failed to generate recommendations: {ex.Message}", ex);
            StatusText.Text = "Generate failed. See log.";
            ApplyViewModel(LiteRecommendationsViewModel.Failed());
        }
        finally
        {
            _isBusy = false;

            /* A server switch during the generate bounced off _isBusy above. Honour it here rather than
               leave the freshly-generated advice for the PREVIOUS server sitting under the new server's
               name. In the finally and not below the try, because the insufficient-data branch returns
               from inside it and would skip a trailing block. The generate itself is one-shot and is
               never replayed; only the read that was refused is. */
            if (_reloadRequested)
            {
                await RefreshDataAsync();
            }
        }
    }

    private async void RefreshButton_Click(object sender, RoutedEventArgs e)
    {
        StatusText.Text = string.Empty;
        await RefreshDataAsync();
    }

    private async void ServerSelector_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (!IsLoaded) return;
        StatusText.Text = string.Empty;
        await RefreshDataAsync();
    }

    /// <summary>
    /// Copies a card's suggested T-SQL to the clipboard (advise-only). SetDataObject with
    /// copy=false avoids WPF's problematic Clipboard.Flush() (matches the Lite convention).
    /// </summary>
    private void CopyFix_Click(object sender, RoutedEventArgs e)
    {
        if (sender is not FrameworkElement fe || fe.DataContext is not LiteRecommendationCardViewModel card)
            return;

        if (string.IsNullOrEmpty(card.CopyPasteSql))
            return;

        if (ClipboardText.TrySetDataObject(card.CopyPasteSql))
        {
            StatusText.Text = "Fix copied to clipboard.";
        }
        else
        {
            StatusText.Text = "Couldn't copy: the clipboard is in use.";
        }
    }

    /// <summary>
    /// Copies the MCP investigation prompt for a card to the clipboard (no dialog; a brief status
    /// confirmation). Lite exposes the same MCP analysis tools the prompt references.
    /// </summary>
    private void AskAi_Click(object sender, RoutedEventArgs e)
    {
        if (sender is not FrameworkElement fe || fe.DataContext is not LiteRecommendationCardViewModel card)
            return;

        if (ClipboardText.TrySetDataObject(card.AskAiPrompt))
        {
            StatusText.Text = "AI prompt copied to clipboard.";
        }
        else
        {
            StatusText.Text = "Couldn't copy: the clipboard is in use.";
        }
    }

    /// <summary>#5558: the shared note when this node holds a secondary copy of any database in an availability group
    /// (the findings for those databases are the primary's), else null. A failed read shows no note.</summary>
    private async Task<string?> ReadReplicaNoteAsync(int serverId)
    {
        if (_duckDb is null) return null;
        try
        {
            return await Task.Run(() => PerformanceMonitorLite.Analysis.SecondaryReplicaScope.NoteAsync(_duckDb, serverId));
        }
        catch (Exception ex)
        {
            AppLogger.Debug("Recommendations", $"Availability group note read failed, showing none: {ex.Message}");
            return null;
        }
    }

    /// <summary>
    /// Swaps the visible region to match the view-model's state and binds the sections. Mirrors the
    /// Dashboard control's ApplyViewModel.
    /// </summary>
    private void ApplyViewModel(LiteRecommendationsViewModel vm)
    {
        /* #5558: the availability group note rides with the list or the all-clear, never with a state that replaces them. */
        var replicaNote = vm.State is LiteRecommendationsState.Loaded or LiteRecommendationsState.Empty ? vm.ReplicaNote : null;
        ReplicaNoteText.Text = replicaNote ?? string.Empty;
        ReplicaNoteText.Visibility = replicaNote is null ? Visibility.Collapsed : Visibility.Visible;
        FailedMessage.Visibility = vm.State is LiteRecommendationsState.Failed ? Visibility.Visible : Visibility.Collapsed;

        switch (vm.State)
        {
            case LiteRecommendationsState.Loading:
                LoadingOverlay.IsLoading = true;
                SectionsScroll.Visibility = Visibility.Collapsed;
                EmptyMessage.Visibility = Visibility.Collapsed;
                InsufficientDataMessage.Visibility = Visibility.Collapsed;
                WindowEmptyMessage.Visibility = Visibility.Collapsed;
                break;

            case LiteRecommendationsState.InsufficientData:
                LoadingOverlay.IsLoading = false;
                SectionsScroll.Visibility = Visibility.Collapsed;
                EmptyMessage.Visibility = Visibility.Collapsed;
                WindowEmptyMessage.Visibility = Visibility.Collapsed;
                InsufficientDataMessage.Text = vm.InsufficientDataMessage;
                InsufficientDataMessage.Visibility = Visibility.Visible;
                break;

            case LiteRecommendationsState.WindowEmpty:
                LoadingOverlay.IsLoading = false;
                SectionsScroll.Visibility = Visibility.Collapsed;
                EmptyMessage.Visibility = Visibility.Collapsed;
                InsufficientDataMessage.Visibility = Visibility.Collapsed;
                WindowEmptyMessage.Text = vm.WindowEmptyMessage;
                WindowEmptyMessage.Visibility = Visibility.Visible;
                break;

            case LiteRecommendationsState.Failed:
                LoadingOverlay.IsLoading = false;
                SectionsScroll.Visibility = Visibility.Collapsed;
                EmptyMessage.Visibility = Visibility.Collapsed;
                InsufficientDataMessage.Visibility = Visibility.Collapsed;
                WindowEmptyMessage.Visibility = Visibility.Collapsed;
                break;

            case LiteRecommendationsState.Empty:
                LoadingOverlay.IsLoading = false;
                SectionsList.ItemsSource = null;
                SectionsScroll.Visibility = Visibility.Collapsed;
                InsufficientDataMessage.Visibility = Visibility.Collapsed;
                WindowEmptyMessage.Visibility = Visibility.Collapsed;
                EmptyMessage.Visibility = Visibility.Visible;
                break;

            case LiteRecommendationsState.Loaded:
            default:
                LoadingOverlay.IsLoading = false;
                EmptyMessage.Visibility = Visibility.Collapsed;
                InsufficientDataMessage.Visibility = Visibility.Collapsed;
                WindowEmptyMessage.Visibility = Visibility.Collapsed;
                SectionsList.ItemsSource = vm.Sections;
                SectionsScroll.Visibility = Visibility.Visible;
                break;
        }
    }
}
