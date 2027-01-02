/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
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
/// Lite's advise-only Recommendations tab. No Apply button or privileged execution path, permanently (#2138): a per-workstation store
/// cannot hold a shared audit trail of writes. It is a shared tab, so no "Open in Active Queries" link. "Refresh"
/// re-reads the persisted batch, which
/// lacks the drill-down the SQL generators need, so copy-paste SQL is usually absent. "Generate now" populates it.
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

    /// <summary>A test's stand-in for the read of the stored recommendations; null in the product.</summary>
    internal Func<int, Task<List<LiteRecommendationItem>>>? ReadOverride { get; set; }

    /* #13891: leaving the page stops its load, and the next show runs it again. "Generate now" does not run through here, so it goes on. */
    private readonly ShownPageReads _pageReads;

    /// <summary>Whether this page is on screen. A test sets it for a page that is in no window.</summary>
    internal Func<bool> IsShown { get; set; }

    public RecommendationsTab()
    {
        IsShown = () => IsVisible;
        _pageReads = new ShownPageReads(() => IsShown());
        InitializeComponent();
        IsVisibleChanged += (_, _) => OnShownOrHidden();
    }

    private void OnShownOrHidden()
    {
        if (IsShown())
        {
            _pageReads.RunOwed();
            return;
        }

        /* A move to another parent hides the page for a moment, so it looks again once the move is over. */
        Dispatcher.InvokeAsync(() =>
        {
            if (_pageReads.StopIfHidden())
            {
                LoadingOverlay.IsLoading = false;
            }
        });
    }

    /// <summary>
    /// <paramref name="duckDb"/> serves the finding-store read and Generate now, <paramref name="serverManager"/> the server list and
    /// connections.
    /// </summary>
    /// <param name="scheduleManager">Each collector's cadence on the selected server (#3896). Null bounds every read by the default
    /// cadence.</param>
    /// <param name="openTabClock">The open server tab's clock for a server id, or null (#4766). Second to the collected one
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
        _dataService = new LocalDataService(_duckDb)
        {
            RegisteredAtUtcLookup = serverId => Mcp.ServerResolver.RegisteredAtUtc(serverManager, serverId),
            EngineGatedLookup = (serverId, collector) => Mcp.McpEngineCapability.IsEngineGated(serverManager, serverId, collector),
            LiveEngineEditionLookup = serverId => Mcp.McpEngineCapability.LiveEngineEditionOf(serverManager, serverId),
        };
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
    /// Re-reads recommendations for the selected server and re-renders. Read-only. A hidden page reads when it is shown.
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
                LiteRecommendationsViewModel? answer = null;
                await _pageReads.ReadAsync(nameof(ReadCardsAsync), async stop => answer = await ReadCardsAsync(stop), RefreshDataAsync);
                /* Drawn here, so the spinner ends in the same step that starts the next pass or frees the page for a click. */
                if (answer is not null)
                {
                    Draw(answer);
                }
            }
            while (_reloadRequested);
        }
        finally
        {
            _isBusy = false;
        }
    }

    /// <summary>Draws an answer. A fault while drawing is logged and shows the failed notice, since most callers do not await the load (#13998).</summary>
    private void Draw(LiteRecommendationsViewModel answer)
    {
        try
        {
            ApplyViewModel(answer);
        }
        catch (Exception ex)
        {
            AppLogger.Error("Recommendations", $"Failed to draw recommendations: {ex.Message}", ex);
            ApplyViewModel(LiteRecommendationsViewModel.Failed());
        }
    }

    /// <summary>
    /// One read of the stored cards. Shows the insufficient-data state when there are no findings and the server lacks the history the
    /// analysis needs (<see cref="AnalysisHistoryGate"/>). A stop throws out of here.
    /// </summary>
    private async Task<LiteRecommendationsViewModel> ReadCardsAsync(CancellationToken stop)
    {
        ReadScope.Enter(stop);
        if (ServerSelector.SelectedItem is not ServerConnection server)
        {
            return LiteRecommendationsViewModel.FromItems(Array.Empty<LiteRecommendationItem>());
        }

        try
        {
            ApplyViewModel(LiteRecommendationsViewModel.Loading());

            var serverId = GetSelectedServerId();
            var serverName = server.DisplayNameWithIntent;

            var items = await Task.Run(() => ReadOverride?.Invoke(serverId) ?? _reader!.GetRecommendationsAsync(serverId, serverName, _hoursBack), stop);

            /* A server with no stored findings and not enough collected history is still collecting, not
               clear: ask the same history rule the analysis pass applies and show its message. A probe
               that fails to read the span returns null, so it falls through to the normal all-clear path. */
            if (items.Count == 0 && _historyProbe is not null
                && await Task.Run(() => _historyProbe.GetInsufficientHistoryMessageAsync(serverId), stop)
                    is { Length: > 0 } insufficientMessage)
            {
                stop.ThrowIfCancellationRequested();
                return LiteRecommendationsViewModel.InsufficientData(insufficientMessage);
            }

            /* #4766: the cards' clock is the selected server's own, since this page's selector can name a server other than the one
               whose tab is open. */
            var serverClock = await ReadCardClockAsync(_dataService!, serverId, _openTabClock);

            var replicaNote = await ReadReplicaNoteAsync(serverId);
            /* #13771: the last pass may have left facts unread, which the run history cannot say. #13879: when most were unread, the stored
               cards stay, so the note stands above them too. */
            var last = _findingStore?.LastQuietPass(serverId);
            var note = items.Count == 0
                ? await UnwatchedNoteAsync(_dataService!, serverId, serverClock)
                    ?? await LeftOutNoteAsync(_findingStore!, serverId, _hoursBack, last?.TimeUtc, serverClock) ?? last?.UnreadNote ?? last?.Note
                : last?.UnreadNote;
            stop.ThrowIfCancellationRequested();
            return LiteRecommendationsViewModel.FromGenerated(items, serverClock, note, replicaNote);
        }
        catch (Exception ex) when (!stop.IsCancellationRequested)
        {
            AppLogger.Error("Recommendations", $"Failed to load recommendations: {ex.Message}", ex);
            // The failed notice replaces the spinner. The empty state is the all-clear, which a failed read cannot give (#11994).
            return LiteRecommendationsViewModel.Failed();
        }
    }

    /// <summary>The hours one analysis pass looks back, on this tab and in the background.</summary>
    private const int AnalysisHours = QuietPasses.WindowHours;

    /// <summary>
    /// Why an empty list is not "All clear" (#12948): what the waits collector, which measures a pass's coverage, watched of the last
    /// <see cref="AnalysisHours"/> hours. Null when it watched all of them. Lite keeps a pass that found nothing in memory only
    /// (<see cref="QuietPasses"/>), so a reload asks the run history.
    /// </summary>
    internal static async Task<string?> UnwatchedNoteAsync(LocalDataService dataService, int serverId, ServerClock clock)
    {
        var end = DateTime.UtcNow;
        var zone = ServerTimeHelper.DisplayZoneFor(ServerTimeHelper.CurrentDisplayMode, clock);
        var verdict = await Task.Run(() => dataService.JudgeWatchedRangeAsync(serverId, "wait_stats", end.AddHours(-AnalysisHours), end,
            t => ServerTimeHelper.FormatInstant(t, zone, "yyyy-MM-dd HH:mm"), overRows: true));
        return verdict.Sentence;
    }

    /// <summary>
    /// Why an empty list is not "All clear" after a store reset left out findings of the last <paramref name="hoursBack"/> hours, or has not
    /// put the saved ones back (#14684). A left-out finding needs no note when a later pass found nothing (<paramref name="quietPassUtc"/>),
    /// because that pass is the current state.
    /// </summary>
    internal static async Task<string?> LeftOutNoteAsync(FindingStore store, int serverId, int hoursBack, DateTime? quietPassUtc, ServerClock clock)
    {
        if (await Task.Run(() => store.RestorePending))
        {
            return FindingStore.RestorePendingText;
        }

        var leftOutTo = await Task.Run(() => store.GetFindingsLeftOutToAsync(serverId, DateTime.UtcNow.AddHours(-hoursBack)));
        if (leftOutTo is not { } upTo || quietPassUtc > upTo)
        {
            return null;
        }

        var zone = ServerTimeHelper.DisplayZoneFor(ServerTimeHelper.CurrentDisplayMode, clock);
        return FindingStore.LeftOutText(ServerTimeHelper.FormatInstant(upTo, zone, "yyyy-MM-dd HH:mm"));
    }

    /// <summary>
    /// The clock the cards of the server with <paramref name="serverId"/> convert on (#4766): its collected clock, else its open
    /// tab's (<paramref name="openTabClock"/>), else the machine's (<see cref="LiteRecommendationsViewModel.CardClock"/>).
    /// It does not use <c>McpServerLocalWindow.ClockForAsync</c>, whose UTC fallback is the MCP tools' and not the desktop's.
    /// The tab's clock is asked for on the caller's (UI) thread because open tabs are UI objects.
    /// </summary>
    private static async Task<ServerClock> ReadCardClockAsync(
        LocalDataService dataService, int serverId, Func<int, ServerClock?> openTabClock)
    {
        var openTab = openTabClock.Invoke(serverId);
        var collected = await Task.Run(() => dataService.GetServerClockAsync(serverId));
        return LiteRecommendationsViewModel.CardClock(collected, openTab);
    }

    /// <summary>
    /// Runs an on-demand analysis for the selected server (the background collector's construction path) and renders the
    /// freshly-enriched in-memory findings, which carry drill-down detail, so copy-paste SQL is populated. Insufficient collected
    /// history shows the insufficient-data state. An empty analysis window (#3524, #3551: the span gate passed on lifetime
    /// history but the window collected nothing) shows the window-empty notice, not a false all-clear.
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
            var planFetcher = new SqlPlanFetcher(_serverManager, _duckDb);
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
                BaselineCache.For(_duckDb))
            {
                LiveEngineEditionLookup = id => Mcp.McpEngineCapability.LiveEngineEditionOf(servers, id)
            };

            var findings = await Task.Run(() => analysisService.AnalyzeAsync(serverId, serverName, hoursBack: AnalysisHours));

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

            var notAllClear = WindowCoverage.NotAllClearNote(
                analysisService.LastWindowCoverage,
                CollectionCaveats.Describe(analysisService.LastCollectionFailures, analysisService.LastCollectionFamilyCount));
            StatusText.Text = string.Empty;
            /* #8542: the cards of a fresh analysis follow the store's forcing state the way the stored load's do. */
            var items = await Task.Run(() => LiteRecommendationsReader.MapWithForcePlanStateAsync(
                findings, serverName, lens: null,
                batch => analysisService.TryGetForcePlanTargetStatesAsync(serverId, batch)));

            /* #4766: the selected server's own clock, by the serverId the analysis ran for (see RefreshDataAsync). */
            var serverClock = await ReadCardClockAsync(_dataService, serverId, _openTabClock);

            var replicaNote = await ReadReplicaNoteAsync(serverId);
            if (items.Count == 0)
            {
                notAllClear ??= await UnwatchedNoteAsync(_dataService, serverId, serverClock);
            }

            ApplyViewModel(LiteRecommendationsViewModel.FromGenerated(items, serverClock, notAllClear, replicaNote));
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
                /* #13688: the status text is about the server the generate ran for. */
                if ((ServerSelector.SelectedItem as ServerConnection)?.Id != server.Id)
                {
                    StatusText.Text = string.Empty;
                }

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
        catch (Exception ex) when (!ReadScope.IsCancelled)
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
                PerformanceMonitor.Ui.EmptyState.SetMessage(InsufficientDataMessage, vm.InsufficientDataMessage);
                InsufficientDataMessage.Visibility = Visibility.Visible;
                break;

            case LiteRecommendationsState.WindowEmpty:
                LoadingOverlay.IsLoading = false;
                SectionsScroll.Visibility = Visibility.Collapsed;
                EmptyMessage.Visibility = Visibility.Collapsed;
                InsufficientDataMessage.Visibility = Visibility.Collapsed;
                PerformanceMonitor.Ui.EmptyState.SetMessage(WindowEmptyMessage, vm.WindowEmptyMessage);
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
