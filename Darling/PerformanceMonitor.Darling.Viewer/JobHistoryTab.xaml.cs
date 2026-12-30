/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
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
using System.Windows.Controls.Primitives;
using System.Windows.Threading;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// Fleet-wide retained SQL Agent job-run history (#1433), the Viewer twin of Lite's <c>JobHistoryTab</c> and a sibling of
/// <see cref="AlertsHistoryTab"/>, read through <see cref="ViewerDataService.GetJobHistoryAsync"/>. Job history is a durable
/// record, so there is no dismiss or mute surface. Load failures surface via <see cref="StatusChanged"/>.
/// </summary>
public partial class JobHistoryTab : UserControl
{
    private ViewerDataService? _dataService;

    /// <summary>The registered servers' names and addresses by server id, for a name that two servers share (#14110). Set by the shell.</summary>
    internal Func<IReadOnlyDictionary<int, (string Name, string Address)>>? RegisteredServers { get; set; }
    private DataGridFilterManager<ViewerJobHistoryRow>? _filterManager;
    private readonly PerformanceMonitor.Ui.ScopedLoadGenerations _loads = new();
    private Popup? _filterPopup;
    private ColumnFilterPopup? _filterPopupContent;
    private DateTime? _lastRefreshed;

    /// <summary>The server (null is All Servers) whose job runs are on screen (#13501).</summary>
    internal PerformanceMonitor.Ui.ShownServer Shown { get; } = new();
    private bool _refreshFailed;
    private readonly DispatcherTimer _staleDataTimer;

    /// <summary>The rows the last read returned, before the per-column filter popups (#4966); Status and Category are in the read itself (#5703). The cap label
    /// belongs to the read, so the column-filter handler, which only sees the grid, needs this to say whether the read was
    /// cut at <see cref="RowCap"/>.</summary>
    private int _lastReadRowCount;

    /// <summary>Raised with a short status message on load outcomes so the shell can show it.</summary>
    public event Action<string>? StatusChanged;

    public JobHistoryTab()
    {
        InitializeComponent();
        /* #5562: the shared picker; the old combo defaulted to the last 24 hours and offered 7, 30 and 90 days, which are
           one click away in the picker's presets (1w, 1mo) and a typed "90d". */
        TimeRangePickerControl.ZoneProvider = PickerZone;
        TimeRangePickerControl.Value = TimeRangePresets.Find("1d")!;
        /* R8: the old "Last Year" (365 days). The parser has no year unit, so "1y" cannot be typed; this choice is the way to a year. */
        TimeRangePickerControl.SetLongestChoice(ViewerTimeRangeWindow.JobHistoryLongestChoice, "Last Year");
        /* #5565: a cross-server list has one fixed filter scope, so its filters survive a restart. */
        ColumnFilterScope.SetServer(this, ColumnFilterScope.AllServers);
        _staleDataTimer = new DispatcherTimer { Interval = TimeSpan.FromSeconds(10) };
        _staleDataTimer.Tick += StaleDataTimer_Tick;
        /* #6136: each column is at least as wide as its own header, so "Duration" and "Retries" are not cut at the fixed widths. */
        Loaded += (_, _) => DataGridHeaderFit.Apply(this);
    }

    /// <summary>Wires the data service and the column-filter manager, and starts the stale-data ticker.</summary>
    public void Initialize(ViewerDataService dataService)
    {
        _dataService = dataService;
        _filterManager = new DataGridFilterManager<ViewerJobHistoryRow>(JobHistoryDataGrid);
        _staleDataTimer.Start();
    }

    /// <summary>Reloads the job history (the shell calls this when the tab becomes visible / on the timer).</summary>
    public Task RefreshJobsAsync() => LoadJobsAsync();

    /// <summary>#8549: a load on a clock the caller owns, so a test reads the phases the load booked. The load logs nothing on it.</summary>
    internal Task RefreshJobsAsync(ViewerLoadTimer loadTimer) => LoadJobsAsync(loadTimer);

    /* #8549: the first open's clock (see ViewerFirstOpen): the shell starts it when the tab becomes visible and the tab's first load runs on it.
       The tab wrote no SlowLoad line at all: a field store's first open took 5.5 s and its 30-day Category list read 21 s, both unlogged. */
    private readonly ViewerFirstOpen _firstOpen = new();

    /// <summary>Where a slow load's line goes; null is the Viewer log's "SlowLoad" source. A test swaps it to read the line.</summary>
    internal Action<string>? SlowLoadSink { get; set; }

    /// <summary>The first open's slow-load threshold. A test lowers it to read a line without waiting three seconds.</summary>
    internal int FirstOpenSlowThresholdMs { get => _firstOpen.SlowThresholdMs; set => _firstOpen.SlowThresholdMs = value; }

    /// <summary>#8549: the shell calls this when it makes the tab visible, so a wait behind another tab's refresh counts in a slow first open's line.</summary>
    internal void BeginFirstOpen() => _firstOpen.Begin();

    /// <summary>#8549: the shell calls this when the fleet lane starts the tab's refresh.</summary>
    internal void FirstOpenRefreshStarted() => _firstOpen.RefreshStarted();

    /// <summary>The read's row cap (#4478) — the 2,000 <see cref="LoadJobsAsync"/> passes to
    /// <see cref="ViewerDataService.GetJobHistoryAsync"/>.</summary>
    internal const int RowCap = 2000;

    /// <summary>
    /// The grid's "Showing since" note (#4966), through <see cref="ViewerServerTab.ShowEventDataStartAsync"/>. The first collection
    /// copies msdb's history, so a run can predate the coverage start: the note names the earlier of the coverage start and the earliest
    /// run in <paramref name="read"/>. The read lists the newest <see cref="RowCap"/> runs, so a full page names its oldest run. Status
    /// and Category filter in the read, ahead of the cap (#5703), so the cap label counts the same rows. A separate step so tests run it.
    /// </summary>
    internal static Task ShowJobHistoryDataStartAsync(TextBlock banner, Task<DateTime?> probe, DateTime startUtc, IEnumerable<ViewerJobHistoryRow> read,
        TimeZoneInfo? zone = null) =>
        ViewerServerTab.ShowEventDataStartAsync(banner, probe, "Job History", startUtc, read.Select(r => r.RunDateTimeUtc), RowCap, zone: zone);

    /// <summary>#13514: a cut All Servers page is not complete from its oldest row, so this replaces that banner.</summary>
    internal static void ShowSharedCutNote(TextBlock banner, DateTime? completeFromUtc, DateTime startUtc, TimeZoneInfo zone, string zoneWord)
    {
        if (completeFromUtc is { } from && from > startUtc)
        {
            banner.Text = JobHistoryCap.SharedCutNote($"{DisplayZone.Format(from, zone, "yyyy-MM-dd HH:mm:ss")} {zoneWord}");
            banner.Visibility = Visibility.Visible;
        }
    }

    /// <summary>The zone the notes over the grid are worded in, and its word (#13646): the zone the rows are drawn in, which is one server's
    /// when All Servers holds the runs of one server only.</summary>
    internal static (TimeZoneInfo Zone, string Word) NoteZone(
        TimeDisplayMode mode, int? serverId, IReadOnlyCollection<ViewerJobHistoryRow> rows, IReadOnlyDictionary<int, PerformanceMonitor.Analysis.Baselines.ServerClock> rowClocks, TimeZoneInfo machine)
    {
        var one = MultiServerTime.ServerOf(serverId, rows.Select(r => r.ServerId).ToList());
        return (ViewerTimeHelper.ListZoneFor(mode, one, rowClocks, machine), MultiServerTime.ZoneWord(MultiServerTime.EffectiveMode(mode, one is null)));
    }

    /// <summary>The scope (a server id, or null for All Servers) the picker's "Data starts" note was last read for, when, and what it
    /// read, so a load within the read's life writes the note again: a failed read on another scope hides it in between.</summary>
    private int? _oldestRetainedScope;
    private DateTime _oldestRetainedReadUtc = DateTime.MinValue;
    private DateTime? _oldestRetainedUtc;

    /// <summary>Is the picker's "Data starts" read for this scope still within <see cref="ViewerServerTab.ServerDataStartMaxAge"/>?</summary>
    private bool PickerDataStartCached(int? serverId) =>
        _oldestRetainedScope == serverId && DateTime.UtcNow - _oldestRetainedReadUtc < ViewerServerTab.ServerDataStartMaxAge;

    /// <summary>
    /// Starts the read behind the picker's "Data starts" note (<see cref="ViewerDataService.GetJobHistoryOldestRetainedAsync"/>),
    /// or returns null for a scope whose read is still within its life. The load starts it beside the page's read and awaits it
    /// after the bind (#10112).
    /// </summary>
    private Task<DateTime?>? StartPickerDataStartRead(int? serverId, ViewerLoadTimer timer, CancellationToken cancellationToken) =>
        _dataService == null || PickerDataStartCached(serverId)
            ? null
            : ViewerServerTab.Timed(timer, "oldest retained read", _dataService.GetJobHistoryOldestRetainedAsync(serverId, cancellationToken));

    /// <summary>
    /// Points the picker's "Data starts" note at the oldest job history stored for the scope on screen. It previews any typed range, so
    /// it cannot use the "Showing since" probe's floor. One read per scope, at most once per
    /// <see cref="ViewerServerTab.ServerDataStartMaxAge"/>, since the start moves only later (purge). A failed read hides the note and
    /// leaves the read time old so the next load retries. A superseded load writes nothing.
    /// </summary>
    private async Task RefreshPickerDataStartAsync(int? serverId, int gen, Task<DateTime?>? read)
    {
        if (read is null)
        {
            TimeRangePickerControl.DataStartUtc = _oldestRetainedUtc;
            return;
        }

        DateTime? oldest;
        try
        {
            oldest = await read;
        }
        catch
        {
            /* The note only previews where a typed range would run out of data. A read that failed makes no claim, so the note is
               hidden rather than trust a start the failed read could not confirm; the read time stays old, so the next load tries again. */
            if (_loads.Superseded(nameof(LoadJobsAsync), gen)) return;
            TimeRangePickerControl.DataStartUtc = null;
            return;
        }

        if (_loads.Superseded(nameof(LoadJobsAsync), gen)) return;
        _oldestRetainedScope = serverId;
        _oldestRetainedReadUtc = DateTime.UtcNow;
        _oldestRetainedUtc = oldest;
        TimeRangePickerControl.DataStartUtc = oldest;
    }

    /// <summary>
    /// Puts one load's rows on the grid. Synchronous on purpose: <see cref="JobHistoryLoadSteps.BindWhenCurrentAsync{T}"/> runs it
    /// straight after the last supersede check, with nothing awaited between (#5703).
    /// </summary>
    internal void BindRows(List<ViewerJobHistoryRow> all)
    {
        /* The Server / Category combos grow and never shrink: they hold what is already on offer, every monitored server the collector
           runs on and every category with a run in the window (read beside the grid, #5703, and added by ApplyKnownChoicesAsync when
           that read arrives), and what the rows add. The per-column filter popups still layer on top. */
        PopulateServerFilter(all);
        PopulateCategoryFilter(all);

        if (_filterManager != null)
        {
            _filterManager.UpdateData(all);
        }
        else
        {
            JobHistoryDataGrid.ItemsSource = all;
        }
    }

    /// <param name="loadTimer">The load's phase clock; null starts one that logs a slow load itself (#8549: the tab had no SlowLoad line).</param>
    private async Task LoadJobsAsync(ViewerLoadTimer? loadTimer = null)
    {
        if (_dataService == null)
        {
            return;
        }

        var timer = loadTimer ?? _firstOpen.Take() ?? new ViewerLoadTimer();
        /* #8549: a newer load cancels this one's store reads (the token below), so a quick re-pick does not leave the older reads running
           beside the newest, holding pool slots and IO ahead of it. A cancelled read ends the load quietly: see the catch below. */
        var (gen, loadToken) = _loads.ClaimCancelling(nameof(LoadJobsAsync));

        NoJobsMessage.Visibility = Visibility.Collapsed;
        LoadingMessage.Visibility = Visibility.Visible;

        int? serverId = GetSelectedServerId();
        var bound = false;
        try
        {
            var (windowStartUtc, windowEndUtc, windowIsLive) = ViewerTimeRangeWindow.Window(
                TimeRangePickerControl.Value, DateTime.UtcNow, PickerZone());
            /* #4966: the window's start is worked out once, and the read and the data-start probe both take it. The probe starts
               beside the read; its answer is awaited only after the rows are on screen, so a probe that fails costs the note and
               never the grid. */
            var nowUtc = windowEndUtc;
            var sinceUtc = windowStartUtc;
            /* The read, the data-start probe, the picker's "Data starts" read (#10112) and (on a load that refreshes them) the two choices
               reads (servers, categories) run together: priced as five. */
            /* The choices are keyed on what identifies the window and the server (JobHistoryChoicesKey), not on its span: a live window
               with a fixed start (Today, Month to Date, "since X") grows its span on every refresh, which would read them every time. */
            var choicesKey = JobHistoryChoicesKey.For(
                ViewerTimeRangeWindow.StartSlides(TimeRangePickerControl.Value, DateTime.UtcNow, PickerZone()),
                windowStartUtc, windowEndUtc, windowIsLive, serverId);
            var refreshChoices = _choicesFreshness.NeedsRead(choicesKey, DateTime.UtcNow);
            using var readFanOut = ViewerReadFanOut.Of(5);
            var dataStartTask = ViewerServerTab.Timed(timer, "data start read", _dataService.GetJobHistoryDataStartAsync(serverId, sinceUtc, nowUtc, loadToken));

            /* #5562 R6: a range that ended in the past sends its end to the read, so the end bound is applied before the row cap.
               #5703: Status and Category go into the read too. The cap keeps the newest runs of the whole fleet, so a filter applied to
               those rows afterwards (as this tab did) never saw a failure that a busier server's newer runs had pushed past the cap: All
               Servers lost runs the single-server grid showed. The reader applies them inside each server's newest rows, ahead of the cap. */
            var statusFilter = GetSelectedStatus();
            var categoryFilter = GetSelectedCategory();
            /* #5703: the Server and Category choices that do not depend on the runs read: read once per window and every few minutes after,
               beside the grid's read; a failure costs the extra choices and never the grid. */
            var service = _dataService;
            /* The two reads start side by side, here, where the width is declared; JoinChoicesAsync only waits for both. */
            var serversTask = refreshChoices ? ReadHalfAsync("servers", "server", () => ViewerServerTab.Timed(timer, "server choices read", service.GetJobHistoryServersAsync(loadToken)), choicesKey) : null;
            var categoriesTask = refreshChoices
                ? ReadHalfAsync("categories", "category", () => _categoryCache.GetAsync(choicesKey, DateTime.UtcNow,
                    () => ViewerServerTab.Timed(timer, "category choices read",
                        service.GetJobHistoryCategoriesAsync(windowStartUtc, windowIsLive ? null : windowEndUtc, serverId: serverId))), choicesKey)
                : null;
            var choicesTask = serversTask is null || categoriesTask is null ? null : JoinChoicesAsync(serversTask, categoriesTask);
            /* #8133: at All Servers every server with runs in the window is guaranteed its share of the cap, so one busy server cannot fill
               the page alone. */
            _dataService.ShareJobHistoryCapPerServer = true;
            var readTask = ViewerServerTab.Timed(timer, "job history read", _dataService.GetJobHistoryAsync(sinceUtc, serverId, RowCap, untilUtc: windowIsLive ? null : windowEndUtc, runStatus: statusFilter, category: categoryFilter, cancellationToken: loadToken));
            /* #10112: the picker's "Data starts" read starts here, beside the page read, and is awaited after the bind, where it was read
               before: the load ends at the longer of the two, not at their sum. A scope read within its life starts none. */
            var pickerStartRead = StartPickerDataStartRead(serverId, timer, loadToken);
            await ViewerServerTab.AwaitReadWatchingProbeAsync(readTask, dataStartTask, "Job History");
            var all = await readTask;
            readFanOut.Release();
            foreach (var read in all)
            {
                if (read.Clock is { } readClock) _rowClocks[read.ServerId] = readClock;
            }

            /* The last supersede check and the bind sit in one synchronous run (JobHistoryLoadSteps.BindWhenCurrentAsync): a load that
               was current at the check cannot be superseded before it binds, so an older load never binds over a newer one. The
               choices are applied after the bind, by a load that is still current; the grid never waits on their read. */
            if (!await JobHistoryLoadSteps.BindWhenCurrentAsync(readTask, () => _loads.Superseded(nameof(LoadJobsAsync), gen), r => timer.Step("job grid bind", () => BindRows(r))))
            {
                return;
            }

            bound = true;
            Shown.Read(serverId);
            _refreshFailed = false;

            /* The rows are bound, so the loading note comes down now, ahead of the agent-status read and the data-start note: each can
               take a while, and neither may keep "Loading job history…" over rows a reader can already see. Like every other paint in
               this method, the collapse sits behind this load's own supersession check. */
            if (_loads.Superseded(nameof(LoadJobsAsync), gen)) return;
            LoadingMessage.Visibility = Visibility.Collapsed;

            var choicesApplied = ApplyKnownChoicesAsync(choicesTask, choicesKey, gen, all);

            string? watchSentence = null;
            if (all.Count == 0)
            {
                if (_servers is null)
                {
                    /* The judge needs to know which servers there are, and which of them the collector runs on. */
                    await choicesApplied;
                }

                watchSentence = await service.JobHistoryEmptyClaimAsync(serverId, _servers, sinceUtc, nowUtc, loadToken);
                if (_loads.Superseded(nameof(LoadJobsAsync), gen)) return;
            }

            _watchSentence = watchSentence;
            _readFiltered = statusFilter is not null || categoryFilter is not null;
            _lastReadRowCount = all.Count;
            _sharedCompleteFromUtc = serverId is null
                ? JobHistoryCap.SharedCompleteFrom(all.Select(r => (r.ServerId, r.RunDateTimeUtc)), RowCap)
                : null;
            var displayCount = JobHistoryDataGrid.Items.Count;
            EmptyState.SetMessage(NoJobsMessage, CurrentEmptyNote());
            NoJobsMessage.Visibility = displayCount == 0 ? Visibility.Visible : Visibility.Collapsed;
            RunTimeHeaderText.Text = TimeColumnTitle.For("Run Time", ViewerTimeHelper.CurrentDisplayMode, all.Any(r => r.MixedServers)); // D5: the column names its clock
            DataGridHeaderFit.Apply(JobHistoryDataGrid); // #6136: the longer title ("Run Time (server)") widens its column

            /* The cap applies to the read (all.Count), not the display count after the per-column filter popups: a column filter
               narrowing the grid must not make the "newest 2,000" label disappear when the underlying read still hit the cap.
               The Status and Category filters are in the read itself (#5703), so the count is of the runs they matched. The
               column-filter handler builds the same text from the same row count (#4966). */
            JobCountIndicator.Text = CountTextFor(displayCount);

            _lastRefreshed = DateTime.UtcNow;
            UpdateStaleDataIndicator();

            /* The rows are on screen, so the tab is refreshed. The agent-status, data-start and choices reads below are best effort
               and report their own failures; a failure line one of them raises after this stamp stands. */
            StatusChanged?.Invoke($"job history: refreshed {ViewerTimeHelper.RefreshedStamp()}");

            await UpdateAgentStatusAsync(serverId, timer, loadToken);
            if (_loads.Superseded(nameof(LoadJobsAsync), gen)) return;

            /* #4966: the rows are bound and the loading note is down; the probe is awaited last. This await settles it whether it
               succeeded or faulted, without throwing, so the supersede check lands before the note is written and the step below awaits a finished
               task. A probe that threw is logged by the step and hides the note. */
            await ((Task)dataStartTask).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing | ConfigureAwaitOptions.ContinueOnCapturedContext);
            if (_loads.Superseded(nameof(LoadJobsAsync), gen)) return;

            var (noteZone, noteZoneWord) = NoteZone(ViewerTimeHelper.CurrentDisplayMode, serverId, all, _rowClocks, TimeZoneInfo.Local);
            await ShowJobHistoryDataStartAsync(JobHistoryTruncationBanner, dataStartTask, sinceUtc, all, noteZone);
            ShowSharedCutNote(JobHistoryTruncationBanner, _sharedCompleteFromUtc, sinceUtc, noteZone, noteZoneWord);
            await RefreshPickerDataStartAsync(serverId, gen, pickerStartRead);
            await choicesApplied;
            /* #8549: the grid's rows are measured and drawn after this method's own code, so the clock waits for that pass and the line names it. */
            await timer.SettleLayoutAsync(Dispatcher);
        }
        catch (Exception ex)
        {
            /* A load a newer one cancelled (#8549) ends here with no error line, no stamp and no change to the grid. */
            if (_loads.Superseded(nameof(LoadJobsAsync), gen)) return;

            /* #9365: one warning line in the Viewer log naming the tab and the read, and plain words in the status bar, never the driver's text. */
            StatusChanged?.Invoke(ViewerRefreshFailure.Report("Job History", timer, ex, hasRange: true));

            LoadingMessage.Visibility = Visibility.Collapsed;
            if (!bound)
            {
                ShowFailedRead(serverId);
            }
        }
        finally
        {
            /* #8549: a load a newer one stopped says so (the newer claim cancels this token), so its line names the read it was waiting on
               as stopped, not as client work. */
            if (loadToken.IsCancellationRequested)
            {
                timer.MarkSuperseded();
            }

            /* #8549: a slow load names the read or step that was slow. A caller that passed its own clock reads it and logs nothing. */
            if (loadTimer is null)
            {
                timer.FinishAndLog("Job History", SlowLoadSink);
            }
        }
    }

    /// <summary>
    /// Another server's runs, count, Agent status and note are emptied. This server's own stay, with a note beside the refresh time.
    /// </summary>
    private void ShowFailedRead(int? serverId)
    {
        if (!Shown.MustEmpty(serverId))
        {
            _refreshFailed = true;
            UpdateStaleDataIndicator();
            return;
        }

        BindRows([]);
        _lastReadRowCount = 0;
        JobCountIndicator.Text = "";
        AgentStatusIndicator.Text = "";
        JobHistoryTruncationBanner.Text = "";
        JobHistoryTruncationBanner.Visibility = Visibility.Collapsed;
        _refreshFailed = false;
        _lastRefreshed = null;
        LastRefreshedIndicator.Text = "";
        EmptyState.SetMessage(NoJobsMessage, PerformanceMonitor.Ui.ShownServer.EmptiedText);
        NoJobsMessage.Visibility = Visibility.Visible;
    }

    /// <summary>
    /// Populates the header Agent indicator (#1433). With a server selected it shows that server's Agent status and next run,
    /// across all servers a running/stopped roll-up. A stopped Agent is red. A failed agent_status read clears the indicator.
    /// </summary>
    private async Task UpdateAgentStatusAsync(int? serverId, ViewerLoadTimer? timer = null, CancellationToken cancellationToken = default)
    {
        if (_dataService == null) return;

        timer ??= new ViewerLoadTimer();
        try
        {
            var statuses = await ViewerServerTab.Timed(timer, "agent status read", _dataService.GetAgentStatusAsync(serverId, cancellationToken));

            var okBrush = TryFindResource("ForegroundMutedBrush") as System.Windows.Media.Brush
                ?? System.Windows.Media.Brushes.Gray;
            var alertBrush = new System.Windows.Media.SolidColorBrush(
                System.Windows.Media.Color.FromRgb(0xDC, 0x26, 0x26));

            if (statuses.Count == 0)
            {
                AgentStatusIndicator.Text = "";
                return;
            }

            if (serverId.HasValue)
            {
                var s = statuses[0];
                AgentStatusIndicator.Text = $"Agent: {s.StatusDisplay}, next run: {s.NextScheduledRunLocal}";
                AgentStatusIndicator.Foreground = s.AgentRunning ? okBrush : alertBrush;
            }
            else
            {
                var running = statuses.Count(x => x.AgentRunning);
                var stopped = statuses.Count - running;
                AgentStatusIndicator.Text = stopped > 0
                    ? $"Agents: {running}/{statuses.Count} running, {stopped} stopped"
                    : $"Agents: {running}/{statuses.Count} running";
                AgentStatusIndicator.Foreground = stopped > 0 ? alertBrush : okBrush;
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            /* A newer load cancelled this one (#8549): it is not a failure, and the newer load writes the indicator. */
        }
        catch (Exception ex)
        {
            /* #9365: one warning line in the Viewer log naming the tab and the read, and plain words in the status bar, never the driver's text. */
            StatusChanged?.Invoke(ViewerRefreshFailure.Report("Job History", timer, ex, hasRange: true));
            AgentStatusIndicator.Text = "";
        }
    }

    /// <summary>How long the monitored-server and category choices read beside the grid stay current before they are read again.</summary>
    private static readonly TimeSpan ChoicesLifetime = TimeSpan.FromMinutes(5);

    /// <summary>Every monitored SQL Server, as the last read found them (<see cref="ViewerDataService.GetJobHistoryServerChoicesAsync"/>).</summary>
    private List<JobHistoryFilterChoices.ServerChoice> _knownServers = [];

    /// <summary>Every category with a run in the window (the picked server's when one is picked), as the last read found them (<see cref="ViewerDataService.GetJobHistoryCategoriesAsync"/>).</summary>
    private List<string> _knownCategories = [];

    /// <summary>When the choices are read again: for a different window or server, or after <see cref="ChoicesLifetime"/>.</summary>
    private readonly JobHistoryChoicesFreshness _choicesFreshness = new(ChoicesLifetime);

    /// <summary>How long a category list stays current for its window and server (#8549). Longer than <see cref="ChoicesLifetime"/>: the
    /// read is the slowest statement of the tab on a large store, and a category that appears later still reaches the drop-down through
    /// the runs the grid reads.</summary>
    private static readonly TimeSpan CategoriesLifetime = TimeSpan.FromMinutes(30);

    /// <summary>The category lists read this session, per window and server, with one read in flight per key (#8549): a load that was
    /// superseded while the read ran, a refresh after <see cref="ChoicesLifetime"/> and a return to a window already read all take the
    /// same answer instead of running the statement again.</summary>
    private readonly JobHistoryCategoryCache _categoryCache = new(CategoriesLifetime);

    /// <summary>Failed choices reads, logged once per window (the next refresh still reads again).</summary>
    private readonly ChoicesFailureLogGate<JobHistoryChoicesKey> _choicesFailures = new();

    /// <summary>Waits for the two choices reads the load started (null when this load did not start them). Neither throws: a failed
    /// read is null for its half (see <see cref="ReadHalfAsync{T}"/>).</summary>
    private static async Task<(ViewerDataService.JobHistoryServers? Servers, List<string>? Categories)> JoinChoicesAsync(
        Task<ViewerDataService.JobHistoryServers?> serversTask, Task<List<string>?> categoriesTask)
    {
        var servers = await serversTask;
        var categories = await categoriesTask;
        return (servers, categories);
    }

    /// <summary>One half of the choices read. Never throws: a failed read returns null, says so on the status line, and is written to the
    /// viewer's log once per window (the next refresh still reads again).</summary>
    private async Task<T?> ReadHalfAsync<T>(string source, string noun, Func<Task<T>> read, JobHistoryChoicesKey key) where T : class
    {
        try
        {
            var result = await read();
            _choicesFailures.Succeeded(source);
            return result;
        }
        catch (OperationCanceledException)
        {
            /* The load that started this read was superseded and cancelled it (#8549): not a failure, and nothing is written. */
            return null;
        }
        catch (Exception ex)
        {
            /* #9365: the line below is this read's own log line, so only the status text changes and no second line is written. */
            StatusChanged?.Invoke(ViewerRefreshFailure.PlainText("Job History", $"{noun} choices"));
            if (_choicesFailures.ShouldLog(source, key))
            {
                ViewerLogger.Error("JobHistory", $"failed to load the job history {noun} choices; the drop-down keeps what it had and the read is tried again on the next refresh", ex);
            }

            return null;
        }
    }

    /// <summary>Takes the choices read beside the grid once they arrive, and only if this load is still the current one (null when this
    /// load did not read them). A half that failed keeps the last one, and the choices are read again on the next load until both halves
    /// have succeeded for this window. The grid is already bound: it never waits on this read.</summary>
    private Task<bool> ApplyKnownChoicesAsync(
        Task<(ViewerDataService.JobHistoryServers? Servers, List<string>? Categories)>? choicesTask,
        JobHistoryChoicesKey key, int gen, List<ViewerJobHistoryRow> rows) =>
        JobHistoryLoadSteps.ApplyWhenCurrentAsync(choicesTask, () => _loads.Superseded(nameof(LoadJobsAsync), gen), choices =>
        {
            ApplyChoices(choices.Servers, choices.Categories, rows);
            if (choices.Servers is not null && choices.Categories is not null)
            {
                _choicesFreshness.Record(key, DateTime.UtcNow);
            }
        });

    /// <summary>
    /// Takes the choices read beside the grid and redraws the Server and Category drop-downs from them and from <paramref name="rows"/>.
    /// A half that is null (its read failed) keeps the last one. Internal so the tests drive the tab's own redraw.
    /// </summary>
    internal void ApplyChoices(ViewerDataService.JobHistoryServers? servers, List<string>? categories, List<ViewerJobHistoryRow> rows)
    {
        if (servers is not null)
        {
            _knownServers = servers.Choices;
            _servers = servers;
        }

        StartCategoriesOverWhenServerChanged();
        if (categories is not null)
        {
            _knownCategories = categories;
        }

        /* The rows can be on the grid before the server list arrives: show, sort and filter them again by their new labels. */
        if (PopulateServerFilter(rows) && _filterManager is { } manager && ReferenceEquals(manager.UnfilteredRows, rows))
        {
            manager.UpdateData(rows);
            if (manager.AnyFilterActive && _lastRefreshed is not null)
            {
                JobCountIndicator.Text = CountTextFor(JobHistoryDataGrid.Items.Count);
            }
        }

        PopulateCategoryFilter(rows);

        /* #6391: the empty-grid sentence follows the picked server, and the engine list may have arrived after the grid bound. */
        EmptyState.SetMessage(NoJobsMessage, CurrentEmptyNote());
    }

    /// <summary>The Azure SQL Database servers among the Server choices, as the last read found them (they have no SQL Agent, so they never have rows).</summary>
    private ViewerDataService.JobHistoryServers? _servers;

    /// <summary>The server the Category drop-down was last built for (null is All Servers), so a different pick starts the list over.</summary>
    private int? _categoryListServerId;

    /// <summary>
    /// What the empty grid says (#6391): the no-SQL-Agent sentence the web's Job History uses for an Azure SQL Database, the
    /// engine's own sentence for a PostgreSQL target (#8564: the collector never runs against another engine), else the usual
    /// note. At All Servers the engine's sentence replaces the usual note only when every registered server is such a target.
    /// </summary>
    internal static string EmptyNote(int? pickedServerId, ViewerDataService.JobHistoryServers? servers, string? watchSentence = null, bool filtered = false)
    {
        var usual = watchSentence ?? JobHistoryFilterChoices.NoRunsText(filtered);
        if (servers is null)
        {
            return usual;
        }

        if (pickedServerId is int id)
        {
            return servers.AzureSqlDatabaseIds.Contains(id) ? AzureNoAgentLine
                : servers.EngineGapNotes is { } picked && picked.TryGetValue(id, out var note) ? note
                : usual;
        }

        return servers.EngineGapNotes is { Count: > 0 } all && all.Count == servers.Choices.Count
            ? all[servers.Choices[0].ServerId]
            : usual;
    }

    /// <summary>#12948: what the last empty read may claim, or null when its range was watched to its end.</summary>
    private string? _watchSentence;

    /// <summary>Whether the last read had a Status or Category filter (#13537).</summary>
    private bool _readFiltered;

    /// <summary>The time from which the cut All Servers page on screen is complete (#13514), else null.</summary>
    private DateTime? _sharedCompleteFromUtc;

    /// <summary>Filtered when the read was, or when the column filters emptied a grid that read rows.</summary>
    private string CurrentEmptyNote() =>
        EmptyNote(GetSelectedServerId(), _servers, _watchSentence, _readFiltered || _lastReadRowCount > 0);

    private string CountTextFor(int shownCount) => _sharedCompleteFromUtc is null
        ? JobHistoryCap.CountText(shownCount, _lastReadRowCount, RowCap)
        : JobHistoryCap.SharedCountText(shownCount, RowCap);

    /// <summary>The web Job History's sentence for an Azure SQL Database (job-history.js AZURE_NO_AGENT_LINE).</summary>
    internal const string AzureNoAgentLine = "Azure SQL Database has no SQL Agent, so it has no job history.";

    /// <summary>Redraws the Server drop-down and gives each row the label of its server there. True when a row's label changed.</summary>
    private bool PopulateServerFilter(List<ViewerJobHistoryRow> rows)
    {
        /* #5703: the choices only grow (JobHistoryFilterChoices.MergeServers): those already on offer, every monitored server (a read that
           Status or Category narrowed, or that a busier server's newest runs filled, holds only some of them), and the rows just read. */
        var offered = ServerFilterComboBox.Items
            .OfType<ComboBoxItem>()
            .Skip(1)
            .Where(i => int.TryParse(i.Tag?.ToString(), out _) && (i.DataContext ?? i.Content) is string)
            .Select(i => new JobHistoryFilterChoices.ServerChoice(int.Parse(i.Tag!.ToString()!, System.Globalization.CultureInfo.InvariantCulture), (string)(i.DataContext ?? i.Content)));
        var currentSelection = ServerFilterComboBox.SelectedIndex > 0
            ? (ServerFilterComboBox.SelectedItem as ComboBoxItem)?.Tag?.ToString()
            : null;
        JobHistoryFilterChoices.ServerChoice? selected = GetSelectedServerId() is int selectedId && ServerFilterComboBox.SelectedItem is ComboBoxItem picked && (picked.DataContext ?? picked.Content) is string selectedName
            ? new JobHistoryFilterChoices.ServerChoice(selectedId, selectedName)
            : null;
        var servers = JobHistoryFilterChoices.MergeServers(
            offered, _knownServers, rows.Select(r => new JobHistoryFilterChoices.ServerChoice(r.ServerId, r.ServerName)), selected);

        var existingIds = ServerFilterComboBox.Items
            .OfType<ComboBoxItem>()
            .Skip(1)
            .Select(i => i.Tag?.ToString())
            .ToList();

        /* The item keeps the plain name in DataContext, because the next read merges by it. */
        var labels = JobHistoryFilterChoices.ServerLabels(servers, RegisteredServers?.Invoke());

        /* A row whose own name is not the choice's name keeps its own. */
        var labelOf = servers.Zip(labels).ToDictionary(p => p.First, p => p.Second);
        var relabelled = false;
        foreach (var row in rows)
        {
            var label = labelOf.GetValueOrDefault(new JobHistoryFilterChoices.ServerChoice(row.ServerId, row.ServerName), row.ServerName);
            relabelled |= label != row.ServerLabel;
            row.ServerLabel = label;
        }

        var newIds = servers.Select(s => s.ServerId.ToString(System.Globalization.CultureInfo.InvariantCulture)).ToList();
        if (newIds.SequenceEqual(existingIds) && labels.SequenceEqual(ServerFilterComboBox.Items.OfType<ComboBoxItem>().Skip(1).Select(i => i.Content)))
        {
            return relabelled;
        }

        ServerFilterComboBox.SelectionChanged -= Filter_SelectionChanged;

        while (ServerFilterComboBox.Items.Count > 1)
        {
            ServerFilterComboBox.Items.RemoveAt(1);
        }

        foreach (var ((serverId, serverName), label) in servers.Zip(labels))
        {
            ServerFilterComboBox.Items.Add(new ComboBoxItem { Content = label, DataContext = serverName, Tag = serverId.ToString(System.Globalization.CultureInfo.InvariantCulture) });
        }

        if (currentSelection != null)
        {
            for (var i = 1; i < ServerFilterComboBox.Items.Count; i++)
            {
                if ((ServerFilterComboBox.Items[i] as ComboBoxItem)?.Tag?.ToString() == currentSelection)
                {
                    ServerFilterComboBox.SelectedIndex = i;
                    break;
                }
            }
        }

        ServerFilterComboBox.SelectionChanged += Filter_SelectionChanged;
        return relabelled;
    }

    /// <summary>
    /// #6391: the Category list is the picked server's categories (or the fleet's at All Servers). A different pick starts it
    /// over, since the offered and read categories belong to the earlier server. Run before a choices read is taken in so the
    /// new server's categories are kept.
    /// </summary>
    private void StartCategoriesOverWhenServerChanged()
    {
        var pickedServer = GetSelectedServerId();
        if (pickedServer == _categoryListServerId)
        {
            return;
        }

        _categoryListServerId = pickedServer;
        _knownCategories = [];
        CategoryFilterComboBox.SelectionChanged -= Filter_SelectionChanged;
        while (CategoryFilterComboBox.Items.Count > 1)
        {
            CategoryFilterComboBox.Items.RemoveAt(1);
        }

        CategoryFilterComboBox.SelectedIndex = 0;
        CategoryFilterComboBox.SelectionChanged += Filter_SelectionChanged;
    }

    private void PopulateCategoryFilter(List<ViewerJobHistoryRow> rows)
    {
        /* #5703: the choices only grow (JobHistoryFilterChoices.MergeCategories): those already on offer, every category with a run in the
           window (a read the row cap does not touch), and the rows just read. */
        StartCategoriesOverWhenServerChanged();

        var offered = CategoryFilterComboBox.Items
            .OfType<ComboBoxItem>()
            .Skip(1)
            .Select(i => i.Tag?.ToString());
        var currentSelection = CategoryFilterComboBox.SelectedIndex > 0
            ? (CategoryFilterComboBox.SelectedItem as ComboBoxItem)?.Tag?.ToString()
            : null;
        var categories = JobHistoryFilterChoices.MergeCategories(offered, _knownCategories, rows.Select(r => r.CategoryName), GetSelectedCategory());

        var existing = CategoryFilterComboBox.Items
            .OfType<ComboBoxItem>()
            .Skip(1)
            .Select(i => i.Tag?.ToString())
            .ToList();

        if (categories.SequenceEqual(existing, StringComparer.OrdinalIgnoreCase))
        {
            return;
        }

        CategoryFilterComboBox.SelectionChanged -= Filter_SelectionChanged;

        while (CategoryFilterComboBox.Items.Count > 1)
        {
            CategoryFilterComboBox.Items.RemoveAt(1);
        }

        foreach (var category in categories)
        {
            CategoryFilterComboBox.Items.Add(new ComboBoxItem { Content = category, Tag = category });
        }

        if (currentSelection != null)
        {
            for (var i = 1; i < CategoryFilterComboBox.Items.Count; i++)
            {
                if ((CategoryFilterComboBox.Items[i] as ComboBoxItem)?.Tag?.ToString() == currentSelection)
                {
                    CategoryFilterComboBox.SelectedIndex = i;
                    break;
                }
            }
        }

        CategoryFilterComboBox.SelectionChanged += Filter_SelectionChanged;
    }


    /// <summary>The clock each server's runs carried in the reads so far (#8645), so the picker words a range in the zone the rows beside it use.</summary>
    private readonly Dictionary<int, PerformanceMonitor.Analysis.Baselines.ServerClock> _rowClocks = new();

    /// <summary>The zone the range picker reads typed times in, and the window is worked out in (#8645): the picked server's clock, else, for
    /// All Servers, the one clock a view of several servers reads on. Never the active server tab's (<see cref="ViewerTimeHelper.ListZoneFor"/>).</summary>
    private TimeZoneInfo PickerZone() =>
        ViewerTimeHelper.ListZoneFor(ViewerTimeHelper.CurrentDisplayMode, GetSelectedServerId(), _rowClocks, TimeZoneInfo.Local);

    private int? GetSelectedServerId()
    {
        return JobHistoryFilterChoices.ServerFilter(ServerFilterComboBox.SelectedIndex, (ServerFilterComboBox.SelectedItem as ComboBoxItem)?.Tag as string);
    }

    private int? GetSelectedStatus()
    {
        return JobHistoryFilterChoices.StatusFilter(StatusFilterComboBox.SelectedIndex, (StatusFilterComboBox.SelectedItem as ComboBoxItem)?.Tag as string);
    }

    private string? GetSelectedCategory()
    {
        return JobHistoryFilterChoices.CategoryFilter(CategoryFilterComboBox.SelectedIndex, (CategoryFilterComboBox.SelectedItem as ComboBoxItem)?.Tag as string);
    }

    #region Column Filter Handlers

    private void FilterButton_Click(object sender, RoutedEventArgs e)
    {
        if (sender is not Button button || button.Tag is not string columnName)
        {
            return;
        }

        if (_filterPopup == null)
        {
            _filterPopupContent = new ColumnFilterPopup();
            _filterPopupContent.FilterApplied += FilterPopup_FilterApplied;
            _filterPopupContent.FilterCleared += FilterPopup_FilterCleared;

            _filterPopup = new Popup
            {
                Child = _filterPopupContent,
                StaysOpen = false,
                Placement = PlacementMode.Bottom,
                AllowsTransparency = true
            };
        }

        ColumnFilterState? existingFilter = null;
        _filterManager?.Filters.TryGetValue(columnName, out existingFilter);
        _filterPopupContent!.Initialize(columnName, existingFilter, columnHeader: ColumnFilterPopup.ColumnHeaderFor(button));

        _filterPopup.PlacementTarget = button;
        _filterPopup.IsOpen = true;
    }

    internal void FilterPopup_FilterApplied(object? sender, FilterAppliedEventArgs e)
    {
        if (_filterPopup != null)
        {
            _filterPopup.IsOpen = false;
        }

        _filterManager?.SetFilter(e.FilterState);

        /* A grid that a failed read emptied has no count, and its message says that the read failed. */
        if (_lastRefreshed is null)
        {
            return;
        }

        /* The count follows the column filter, and keeps the cap label whenever the read hit the cap (#4966): this used
           to rewrite it as a bare "N run(s)", which took the label off a count whose read was still cut. */
        JobCountIndicator.Text = CountTextFor(JobHistoryDataGrid.Items.Count);
        EmptyState.SetMessage(NoJobsMessage, CurrentEmptyNote());
        NoJobsMessage.Visibility = JobHistoryDataGrid.Items.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
    }

    private void FilterPopup_FilterCleared(object? sender, EventArgs e)
    {
        if (_filterPopup != null)
        {
            _filterPopup.IsOpen = false;
        }
    }

    #endregion

    #region Stale Data Indicator

    private void StaleDataTimer_Tick(object? sender, EventArgs e) => UpdateStaleDataIndicator();

    private void UpdateStaleDataIndicator()
    {
        if (_lastRefreshed.HasValue)
        {
            var elapsed = DateTime.UtcNow - _lastRefreshed.Value;
            LastRefreshedIndicator.Text = elapsed.TotalSeconds < 5
                ? "Refreshed just now"
                : elapsed.TotalMinutes < 1
                    ? $"Refreshed {(int)elapsed.TotalSeconds}s ago"
                    : $"Refreshed {(int)elapsed.TotalMinutes}m ago";
        }

        if (_refreshFailed)
        {
            LastRefreshedIndicator.Text = PerformanceMonitor.Ui.ShownServer.WithKeptNote(LastRefreshedIndicator.Text);
        }
    }

    #endregion

    #region Event Handlers

    private async void TimeRangePicker_RangeChanged(object? sender, TimeRangeChangedEventArgs e)
    {
        if (IsLoaded)
        {
            await LoadJobsAsync();
        }
    }

    private async void Filter_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (CategoryFilterComboBox is null || NoJobsMessage is null)
        {
            return;
        }

        /* #6391: a category belongs to the server it was picked for. A different server starts the Category pick over, before the read,
           so the read does not carry the earlier server's category into a server that has no such category. */
        if (ReferenceEquals(sender, ServerFilterComboBox) && CategoryFilterComboBox.SelectedIndex > 0)
        {
            CategoryFilterComboBox.SelectionChanged -= Filter_SelectionChanged;
            CategoryFilterComboBox.SelectedIndex = 0;
            CategoryFilterComboBox.SelectionChanged += Filter_SelectionChanged;
        }

        _watchSentence = null;
        _readFiltered = false;
        EmptyState.SetMessage(NoJobsMessage, CurrentEmptyNote());

        if (IsLoaded)
        {
            await LoadJobsAsync();
        }
    }

    private async void RefreshButton_Click(object sender, RoutedEventArgs e) => await LoadJobsAsync();

    #endregion

    #region Context Menu Handlers

    private void CopyCell_Click(object sender, RoutedEventArgs e) => DataGridExport.CopyCell(sender);

    private void CopyRow_Click(object sender, RoutedEventArgs e) => DataGridExport.CopyRow(sender);

    private void CopyAllRows_Click(object sender, RoutedEventArgs e) => DataGridExport.CopyAllRows(sender);

    private void ExportToCsv_Click(object sender, RoutedEventArgs e) =>
        DataGridExport.ExportToCsv(sender, "job_history", ViewerExportSettings.CsvSeparator);

    #endregion
}
