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
using System.Windows;
using System.Windows.Controls;
using System.Windows.Controls.Primitives;
using System.Windows.Threading;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitorLite.Helpers;
using PerformanceMonitorLite.Services;
using PerformanceMonitor.Ui;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Controls;

/// <summary>
/// Fleet-wide retained SQL Agent job-run history (#1433), a sibling of <see cref="AlertsHistoryTab"/> reading <c>v_job_history</c> via
/// <see cref="LocalDataService.GetJobHistoryAsync(DateTime, int, int?, IReadOnlyDictionary{int, ServerClock}?)"/>.
/// Job history is a durable record, so there is no dismiss or mute surface.
/// </summary>
public partial class JobHistoryTab : UserControl
{
    private LocalDataService? _dataService;
    private Func<IReadOnlyDictionary<int, string>>? _displayNames;

    /// <summary>The configured servers the Server drop-down offers before any run names them (#5703): those the job history collector
    /// runs on, by the name the grid speaks (<see cref="LocalDataService.BuildJobHistoryChoiceMap"/>). Set by the shell in
    /// <c>MainWindow.AlertEngine.cs</c>, beside the engine editions it resolves a server's edition from. Null offers none, so the rows
    /// alone name the servers.</summary>
    internal Func<IReadOnlyDictionary<int, string>>? OfferedServers { get; set; }

    /// <summary>The configured servers' names and addresses by server id, for a name that two servers share (#14110). Set by the shell.</summary>
    internal Func<IReadOnlyDictionary<int, (string Name, string Address)>>? RegisteredServers { get; set; }
    private Func<IReadOnlyDictionary<int, ServerClock>>? _openTabClocks;
    private DataGridFilterManager<JobHistoryRow>? _filterManager;
    private readonly ScopedLoadGenerations _loads = new();
    private Popup? _filterPopup;
    private ColumnFilterPopup? _filterPopupContent;
    private DateTime? _lastRefreshed;

    /// <summary>The server (null is All Servers) whose job runs are on screen (#13501).</summary>
    internal PerformanceMonitor.Ui.ShownServer Shown { get; } = new();
    private bool _refreshFailed;
    private readonly DispatcherTimer _staleDataTimer;

    public JobHistoryTab()
    {
        InitializeComponent();
        /* #6136: each column is at least as wide as its own header, so no title is cut at a fixed width. */
        Loaded += (_, _) => DataGridHeaderFit.Apply(this);
        RangePicker.Value = TimeRangePresets.FromLegacyHours(24)!; /* 24 hours, as the list opened; '1mo' is the old 30 days, '90d' can be typed */
        /* R8: the old "Last Year" (365 days). The parser has no year unit, so "1y" cannot be typed; this choice is the way to a year. */
        RangePicker.SetLongestChoice(LiteTimeRange.JobHistoryLongestChoice, "Last Year");
        /* #5562 M1: typed times and calendar periods are read in the zone the grid words its rows in (see PickerZone). */
        RangePicker.ZoneProvider = PickerZone;
        /* #5565: a cross-server list has one fixed filter scope, so its filters survive a restart. */
        ColumnFilterScope.SetServer(this, ColumnFilterScope.AllServers);
        _staleDataTimer = new DispatcherTimer { Interval = TimeSpan.FromSeconds(10) };
        _staleDataTimer.Tick += StaleDataTimer_Tick;
    }

    /// <summary>
    /// Initializes the control. <paramref name="displayNames"/> snapshots server_id to display name from <c>ServerConnection</c>
    /// (#2126: <c>servers.display_name</c> is unpopulated). <paramref name="openTabClocks"/> (#4966) snapshots open tabs' clocks, the
    /// second source of a server's clock after the collected one, on the UI thread since tabs are UI objects.
    /// </summary>
    public void Initialize(
        LocalDataService dataService, Func<IReadOnlyDictionary<int, string>>? displayNames = null,
        Func<IReadOnlyDictionary<int, ServerClock>>? openTabClocks = null)
    {
        _dataService = dataService;
        _displayNames = displayNames;
        _openTabClocks = openTabClocks;
        _filterManager = new DataGridFilterManager<JobHistoryRow>(JobHistoryDataGrid);
        _staleDataTimer.Start();
    }

    /// <summary>Refreshes the job history data.</summary>
    public async void RefreshJobs()
    {
        await LoadJobsAsync();
    }

    /// <summary>The read's row cap (#4478) — the 2,000 <see cref="LoadJobsAsync"/> passes to
    /// <see cref="LocalDataService.GetJobHistoryAsync(DateTime, int, int?, IReadOnlyDictionary{int, ServerClock}?)"/>. The
    /// "Showing since" note names the oldest run of a page this full (#4966).</summary>
    internal const int RowCap = 2000;

    /// <summary>The clocks the last read worked each server's window on (<see cref="LocalDataService.GetJobHistoryWithClocksAsync"/>), kept so the picker can word a single server's range in the same clock.</summary>
    private readonly Dictionary<int, ServerClock> _readClocks = new();

    /// <summary>
    /// The zone the picker reads typed times and calendar periods in (#5562 M1) and the "Showing since" note is worded in: the zone
    /// the grid words its rows in, under the process-wide display mode (<see cref="JobHistoryZone(int?, TimeDisplayMode, IReadOnlyDictionary{int, ServerClock}?, IReadOnlyDictionary{int, ServerClock}?)"/>).
    /// </summary>
    internal static TimeZoneInfo JobHistoryZone(int? serverId, IReadOnlyDictionary<int, ServerClock>? readClocks, IReadOnlyDictionary<int, ServerClock>? openTabClocks) =>
        JobHistoryZone(serverId, ServerTimeHelper.CurrentDisplayMode, readClocks, openTabClocks);

    /// <summary>
    /// The zone the grid words its rows in for <paramref name="mode"/>. For All Servers it is the one clock a mixed list reads on
    /// (<see cref="MultiServerTime.MixedZone(TimeDisplayMode)"/>). For one server it is <see cref="ServerTimeHelper.DisplayZoneFor"/>
    /// on that server's clock (its last read's, else its open tab's), or this machine's zone when none is known.
    /// Pure, so a test names the mode instead of setting the process-wide one.
    /// </summary>
    internal static TimeZoneInfo JobHistoryZone(
        int? serverId, TimeDisplayMode mode, IReadOnlyDictionary<int, ServerClock>? readClocks, IReadOnlyDictionary<int, ServerClock>? openTabClocks)
    {
        if (serverId is not int one)
        {
            return MultiServerTime.MixedZone(mode);
        }

        ServerClock? clock = null;
        if (readClocks is not null && readClocks.TryGetValue(one, out var read))
        {
            clock = read;
        }
        else if (openTabClocks is not null && openTabClocks.TryGetValue(one, out var tab))
        {
            clock = tab;
        }

        return clock is null && mode == TimeDisplayMode.ServerTime
            ? TimeZoneInfo.Local
            : ServerTimeHelper.DisplayZoneFor(mode, clock ?? ServerClock.Utc);
    }

    /// <summary>The zone the notes over the grid are worded in, and the word All Servers ends them with (#13646): the zone the rows are drawn
    /// in, which is one server's when All Servers holds the runs of one server only. No word when a server is picked.</summary>
    internal static (TimeZoneInfo Zone, string? Word) NoteZone(
        int? serverId, TimeDisplayMode mode, IReadOnlyCollection<JobHistoryRow> rows, IReadOnlyDictionary<int, ServerClock> readClocks)
    {
        var one = MultiServerTime.ServerOf(serverId, rows.Select(r => r.ServerId).ToList());
        return (JobHistoryZone(one, mode, readClocks, null),
            serverId is null ? MultiServerTime.ZoneWord(MultiServerTime.EffectiveMode(mode, one is null)) : null);
    }

    private TimeZoneInfo PickerZone()
    {
        /* The open tabs' clocks are only asked for when the last read has none for this server (they are UI objects). */
        var serverId = GetSelectedServerId();
        return JobHistoryZone(serverId, _readClocks, serverId is int id && !_readClocks.ContainsKey(id) ? _openTabClocks?.Invoke() : null);
    }

    /// <summary>
    /// Puts one load's rows on the grid. Synchronous on purpose: <see cref="JobHistoryLoadSteps.BindWhenCurrentAsync{T}"/> runs it
    /// straight after the last supersede check, with nothing awaited between (#5703).
    /// </summary>
    internal void BindRows(List<JobHistoryRow> all, IReadOnlyDictionary<int, ServerClock> readClocks)
    {
        foreach (var (id, readClock) in readClocks)
        {
            _readClocks[id] = readClock;
        }

        /* #6137: every row knows its server's clock and whether the list holds several servers, so a mixed list reads on one clock. */
        var mixed = PerformanceMonitor.Ui.MultiServerTime.IsMixed(all.Select(r => r.ServerId));
        foreach (var row in all)
        {
            row.MixedServers = mixed;
            row.Clock = readClocks.TryGetValue(row.ServerId, out var own) ? own : null;
        }

        /* #2126: rows carry the raw collected server name; swap in the operator's alias where the
           config layer knows one, so the Server column and filter speak the same names as every
           other tab. A server no longer in config keeps its raw name (the durable-record case). */
        if (_displayNames?.Invoke() is { Count: > 0 } names)
        {
            foreach (var row in all)
            {
                if (names.TryGetValue(row.ServerId, out var alias) && !string.IsNullOrEmpty(alias))
                {
                    row.ServerName = alias;
                }
            }
        }

        /* The Server / Category combos grow and never shrink: they hold what is already on offer, every configured server the collector
           runs on and every category with a run in the window (read beside the grid, #5703, and added by ApplyKnownCategoriesAsync when
           that read arrives), and what the rows add. The per-column filter popups still layer on top. */
        PopulateServerFilter(all);
        PopulateCategoryFilter(all);

        if (_filterManager != null)
            _filterManager.UpdateData(all);
        else
            JobHistoryDataGrid.ItemsSource = all;
    }

    internal async System.Threading.Tasks.Task LoadJobsAsync()
    {
        if (_dataService == null) return;

        /* #2933: no load guard, and the server/hours combos scope the grid below them — the later-
           starting of two overlapping reads can land first. Same idiom as FinOpsTab's. */
        var gen = _loads.Claim(nameof(LoadJobsAsync));

        NoJobsMessage.Visibility = Visibility.Collapsed;
        LoadingMessage.Visibility = Visibility.Visible;

        int? serverId = GetSelectedServerId();
        var bound = false;
        try
        {

            /* #4966: the window's start is worked out ONCE, and the read and the data-start probe both take that instant: the note is
               worded against the window the rows were read over. The open tabs' clocks are taken here, on the UI thread (they are
               UI objects), and the read gets them as a plain snapshot. */
            var nowUtc = DateTime.UtcNow;
            var (startUtc, rangeEndUtc) = LiteTimeRange.BoundsOf(RangePicker, 24, nowUtc);
            var openTabClocks = _openTabClocks?.Invoke();

            /* #5703: Status and Category go into the read. The cap keeps the newest runs of the whole fleet, so a filter applied to those
               rows afterwards (as this tab did) never saw a failure that a busier server's newer runs had pushed past it: All Servers lost
               runs the single-server grid showed. The read applies them ahead of the cap. */
            var statusFilter = GetSelectedStatus();
            var categoryFilter = GetSelectedCategory();
            /* #5703: the Category choices that do not depend on the runs read: read once per window and every few minutes after, beside
               the grid's read; a failure costs the extra choices and never the grid. */
            /* Keyed on what identifies the window and the server (JobHistoryChoicesKey), not on its span: a live window with a fixed
               start (Today, Month to Date, "since X") grows its span on every 30 s refresh, which would read them every time. The read
               is the picked server's (all servers at All Servers), so the drop-down offers no category the pick would leave empty. */
            var choicesKey = LiteTimeRange.ChoicesKeyOf(RangePicker, startUtc, rangeEndUtc, nowUtc, serverId);
            var categoriesTask = _choicesFreshness.NeedsRead(choicesKey, DateTime.UtcNow)
                ? ReadKnownCategoriesAsync(startUtc, rangeEndUtc, serverId, choicesKey)
                : null;
            /* #8133: at All Servers the cap is shared out per server, so one busy server cannot fill the page alone. */
            _dataService.ShareJobHistoryCapPerServer = true;
            var readTask = System.Threading.Tasks.Task.Run(() => _dataService.GetJobHistoryWithClocksAsync(startUtc, RowCap, serverId, openTabClocks, rangeEndUtc, statusFilter, categoryFilter));

            /* #10112: the picker's "Data starts" read starts beside the page read and is awaited after the bind, where it was read before:
               the load ends at the longer of the two, not at their sum. */
            var service = _dataService;
            var oldestRead = ReadOldestJobHistoryAsync(service, serverId, openTabClocks);

            var (all, readClocks) = await readTask;

            /* The last supersede check and the bind sit in one synchronous run (JobHistoryLoadSteps.BindWhenCurrentAsync): a load that
               was current at the check cannot be superseded before it binds, so an older load never binds over a newer one. The
               Category choices are applied after the bind, by a load that is still current; the grid never waits on their read. */
            if (!await JobHistoryLoadSteps.BindWhenCurrentAsync(readTask, () => _loads.Superseded(nameof(LoadJobsAsync), gen), read => BindRows(read.Rows, read.Clocks)))
            {
                return;
            }

            /* The rows are bound, so the loading note comes down now, ahead of the agent-status read and the data-start note: each can
               take a while, and neither may keep "Loading job history…" over rows a reader can already see. Like every other paint in
               this method, the collapse sits behind this load's own supersession check. */
            if (_loads.Superseded(nameof(LoadJobsAsync), gen)) return;
            LoadingMessage.Visibility = Visibility.Collapsed;
            bound = true;
            Shown.Read(serverId);
            _refreshFailed = false;

            var choicesApplied = ApplyKnownCategoriesAsync(categoriesTask, choicesKey, gen, all);

            var displayCount = JobHistoryDataGrid.ItemsSource is ICollection<JobHistoryRow> coll ? coll.Count : all.Count;
            /* #12948: one server's empty range is worded once its verdict is there, not called quiet first. */
            var filtered = statusFilter is not null || categoryFilter is not null;
            _lastReadRowCount = all.Count;
            _sharedCompleteFromUtc = serverId is null
                ? JobHistoryCap.SharedCompleteFrom(all.Select(r => (r.ServerId, r.RunDateTimeUtc)), RowCap)
                : null;
            PerformanceMonitor.Ui.EmptyState.SetMessage(NoJobsMessage, all.Count == 0 && serverId is not null ? "" : JobHistoryFilterChoices.NoRunsText(filtered || all.Count > 0));
            NoJobsMessage.Visibility = displayCount == 0 ? Visibility.Visible : Visibility.Collapsed;
            RunTimeHeaderText.Text = TimeColumnTitle.For("Run Time", ServerTimeHelper.CurrentDisplayMode, all.Any(r => r.MixedServers)); // D5: the column names its clock
            DataGridHeaderFit.Apply(JobHistoryDataGrid); // #6136: the longer title widens its column

            /* The cap applies to the read (all.Count), not the column-filtered display count: a column filter narrowing the
               grid must not make the "newest 2,000" label disappear when the underlying read still hit the cap. */
            JobCountIndicator.Text = _sharedCompleteFromUtc is null
                ? JobHistoryCap.CountText(displayCount, all.Count, RowCap)
                : JobHistoryCap.SharedCountText(displayCount, RowCap);
            AppLogger.Debug("JobHistory", $"Loaded {displayCount} job run(s) (query returned {all.Count}, since={startUtc:O}, until={(rangeEndUtc.HasValue ? rangeEndUtc.Value.ToString("O") : "now")}, serverId={serverId?.ToString() ?? "all"})");

            _lastRefreshed = DateTime.UtcNow;
            UpdateStaleDataIndicator();

            await UpdateAgentStatusAsync(serverId);
            if (_loads.Superseded(nameof(LoadJobsAsync), gen)) return;

            /* #4966: the rows are bound and the loading note is down; the note comes last, from the read (all). Status and Category are
               applied in the read, ahead of the row cap (#5703), so a full page of matching runs names its oldest run and the cap label
               counts the same rows. A probe that fails costs the note and never the grid. */
            var watched = await ShowDataStartNoteAsync(serverId, readClocks, startUtc, rangeEndUtc ?? nowUtc, all, gen);
            if (_loads.Superseded(nameof(LoadJobsAsync), gen)) return;
            ShowNoJobsWatched(NoJobsMessage, JobHistoryWindowTruncatedBanner, all.Count, watched, filtered || all.Count > 0);
            if (_sharedCompleteFromUtc is { } completeFrom && completeFrom > startUtc)
            {
                var (zone, zoneWord) = NoteZone(serverId, ServerTimeHelper.CurrentDisplayMode, all, readClocks);
                ShowSharedCutNote(JobHistoryWindowTruncatedBanner, completeFrom, zone, zoneWord);
            }
            await RefreshPickerDataStartAsync(oldestRead, gen);
            await choicesApplied;
        }
        catch (Exception ex)
        {
            AppLogger.Error("JobHistory", $"Failed to load job history: {ex.Message}", ex);
            if (_loads.Superseded(nameof(LoadJobsAsync), gen)) return;

            LoadingMessage.Visibility = Visibility.Collapsed;
            if (!bound && ShowFailedRead(serverId)) return;
            if (NoJobsMessage.Text.Length == 0)
                PerformanceMonitor.Ui.EmptyState.SetMessage(NoJobsMessage, WatchVerdict.Unknown.Sentence);
        }
    }

    /// <summary>
    /// Another server's runs, count, Agent status and note are emptied: true. This server's own stay, with a note beside the refresh time: false.
    /// </summary>
    private bool ShowFailedRead(int? serverId)
    {
        if (!Shown.MustEmpty(serverId))
        {
            _refreshFailed = true;
            UpdateStaleDataIndicator();
            return false;
        }

        /* An Agent status read of the previous server that is still running must not fill the indicator again. */
        _loads.Claim(nameof(UpdateAgentStatusAsync));
        BindRows([], new Dictionary<int, ServerClock>());
        JobCountIndicator.Text = "";
        AgentStatusIndicator.Text = "";
        JobHistoryWindowTruncatedBanner.Text = "";
        JobHistoryWindowTruncatedBanner.Visibility = Visibility.Collapsed;
        _refreshFailed = false;
        _lastRefreshed = null;
        LastRefreshedIndicator.Text = "";
        PerformanceMonitor.Ui.EmptyState.SetMessage(NoJobsMessage, PerformanceMonitor.Ui.ShownServer.EmptiedText);
        NoJobsMessage.Visibility = Visibility.Visible;
        return true;
    }

    internal static readonly string NoJobsText = JobHistoryFilterChoices.NoRunsText(false);

    /// <summary>How many runs the last read returned, before the column filters.</summary>
    private int _lastReadRowCount;

    /// <summary>The time from which the cut All Servers page on screen is complete (#13514), else null.</summary>
    private DateTime? _sharedCompleteFromUtc;

    /// <summary>#13514: a cut All Servers page is not complete from its oldest row, so this replaces that banner.</summary>
    internal static void ShowSharedCutNote(TextBlock banner, DateTime completeFromUtc, TimeZoneInfo zone, string? zoneWord)
    {
        var from = PerformanceMonitor.Ui.DisplayZone.Format(completeFromUtc, zone, "yyyy-MM-dd HH:mm:ss");
        banner.Text = JobHistoryCap.SharedCutNote(zoneWord is null ? from : from + " " + zoneWord);
        banner.Visibility = Visibility.Visible;
    }

    /// <summary>An empty grid says how much of its range was watched (#12948), and the banner does not repeat it.</summary>
    internal static void ShowNoJobsWatched(TextBlock message, TextBlock banner, int rows, WatchVerdict? watched, bool filtered = false)
    {
        var sentence = rows == 0 ? watched?.Sentence : null;
        PerformanceMonitor.Ui.EmptyState.SetMessage(message, sentence ?? JobHistoryFilterChoices.NoRunsText(filtered));
        if (sentence is not null)
        {
            banner.Visibility = Visibility.Collapsed;
        }
    }

    /// <summary>
    /// The grid's "Showing since" note (#4966), worded in the grid's row zone
    /// (<see cref="NoteZone"/>).
    /// One server uses the read's clock (<see cref="LocalDataService.ReadJobHistoryClockAsync"/>). All Servers names its clock
    /// and probes the whole set (<see cref="LocalDataService.GetJobHistoryDataStartAsync"/>). A superseded load writes nothing.
    /// </summary>
    private async System.Threading.Tasks.Task<WatchVerdict?> ShowDataStartNoteAsync(
        int? serverId, IReadOnlyDictionary<int, ServerClock> readClocks, DateTime startUtc, DateTime endUtc,
        List<JobHistoryRow> read, int gen)
    {
        if (_dataService == null) return null;
        var service = _dataService;

        /* One clock read: for one server the note is worded on the clock the read windowed on, handed back by the read. */
        var (zone, zoneWord) = NoteZone(serverId, ServerTimeHelper.CurrentDisplayMode, read, readClocks);

        if (_loads.Superseded(nameof(LoadJobsAsync), gen)) return null;

        return await ShowJobHistoryDataStartAsync(
            JobHistoryWindowTruncatedBanner,
            () => System.Threading.Tasks.Task.Run(() => service.GetJobHistoryDataStartAsync(serverId, startUtc, endUtc)),
            startUtc, endUtc, read, zone, zoneWord: zoneWord,
            superseded: () => _loads.Superseded(nameof(LoadJobsAsync), gen),
            /* #12948: one server's collector can be judged. All Servers has no one sentence for the fleet and keeps the start alone. */
            judge: serverId is not { } one ? null : () => System.Threading.Tasks.Task.Run(() =>
                ServerTab.JudgeRelationAsync(service, one, QueryWindowRelation.JobHistory, startUtc, endUtc, zone, overRows: read.Count > 0)));
    }

    /// <summary>
    /// The picker's "Data starts" read, started beside the grid's read (#10112). It never faults: a failure is logged and
    /// answers null, so a load that ends before awaiting it leaves no faulted task for <c>App.OnUnobservedTaskException</c>.
    /// </summary>
    private static async System.Threading.Tasks.Task<DateTime?> ReadOldestJobHistoryAsync(
        LocalDataService service, int? serverId, IReadOnlyDictionary<int, ServerClock>? openTabClocks)
    {
        try
        {
            return await System.Threading.Tasks.Task.Run(() => service.GetOldestJobHistoryAsync(serverId, openTabClocks));
        }
        catch (Exception ex)
        {
            AppLogger.Debug("JobHistory", $"The oldest job history read failed, the picker's note names the retention edge: {ex.Message}");
            return null;
        }
    }

    /// <summary>
    /// Points the picker's "Data starts" note at the oldest job history the store holds for the scope on screen
    /// (<see cref="LocalDataService.GetOldestJobHistoryAsync"/>), else the archive's retention edge. It cannot take the
    /// "Showing since" probe's floor: the probe reads the oldest row INSIDE its window, which for a covered window is the
    /// window's own start. The read is cached per scope. A failed read leaves the retention edge, and a superseded load writes nothing.
    /// </summary>
    private async System.Threading.Tasks.Task RefreshPickerDataStartAsync(System.Threading.Tasks.Task<DateTime?> read, int gen)
    {
        /* The read the load started beside the grid's read (#10112), on the load's one snapshot of the open tabs' clocks, the one the
           grid's read took. It never faults (see ReadOldestJobHistoryAsync): a failed read answers null, the retention edge. */
        var oldest = await read;

        if (_loads.Superseded(nameof(LoadJobsAsync), gen)) return;
        RangePicker.DataStartUtc = LiteTimeRange.DataStartFor(oldest, DateTime.UtcNow);
    }

    /// <summary>
    /// The grid's "Showing since" banner (#4966), through the steps the server tab's grids share. A first collection copies msdb's
    /// history, so a run can predate the probe's coverage: under the cap the note names the earlier of coverage start and earliest run
    /// (<see cref="ServerTab.EarlierOfFloorAndRowShown"/>). A full <see cref="RowCap"/> page names its oldest run without a probe
    /// (<see cref="ServerTab.CappedGridBannerAsync{T}"/>). A short window, or a probe that throws, shows no note
    /// (<see cref="ServerTab.ProbeWindowFloorOrNullAsync"/>). Status and Category apply in the read, ahead of the cap (#5703). The cap
    /// label (<see cref="JobHistoryCap"/>) stays. Separate so tests can run it without the control.
    /// </summary>
    /// <param name="banner">The grid's banner.</param>
    /// <param name="probe">The data-start probe, called at most once and never for a short window or full page.</param>
    /// <param name="startUtc">The window start the read and probe took.</param>
    /// <param name="endUtc">The window's end.</param>
    /// <param name="read">The runs the read returned.</param>
    /// <param name="zone">The zone the time is worded in, to the second.</param>
    /// <param name="zoneWord">"UTC", "local" or "server" ending the All Servers text, null for a single server.</param>
    /// <param name="superseded">True when a newer load started, checked after the probe and before the banner is written.</param>
    /// <param name="judge">How much of the window was watched (#12948), or null for no claim.</param>
    internal static async System.Threading.Tasks.Task<WatchVerdict?> ShowJobHistoryDataStartAsync(
        TextBlock banner, Func<System.Threading.Tasks.Task<DateTime?>> probe, DateTime startUtc, DateTime endUtc,
        IReadOnlyCollection<JobHistoryRow> read, TimeZoneInfo zone, string? zoneWord, Func<bool>? superseded = null,
        Func<System.Threading.Tasks.Task<WatchVerdict?>>? judge = null)
    {
        var runTimes = read.Where(r => r.RunDateTimeUtc.HasValue).Select(r => r.RunDateTimeUtc!.Value).ToList();

        void Word()
        {
            if (zoneWord is not null && banner.Visibility == Visibility.Visible)
            {
                banner.Text += " " + zoneWord;
            }
        }

        WatchVerdict? watched = null;
        await ServerTab.CappedGridBannerAsync(runTimes, RowCap, t => t,
            oldestRowShown =>
            {
                ServerTab.ApplyCappedWindowFloorToBanner(banner, oldestRowShown, startUtc, zone);
                Word();
            },
            async () =>
            {
                var floor = await ServerTab.ProbeWindowFloorOrNullAsync(probe, "Job History", startUtc, endUtc);
                watched = judge is null ? null : await judge();
                if (superseded?.Invoke() == true) return;

                ServerTab.ApplyWindowFloorToBanner(banner, ServerTab.EarlierOfFloorAndRowShown(floor, ServerTab.EarliestRowShown(runTimes, t => t)), startUtc, zone, watched, endUtc);
                Word();
            });
        return watched;
    }

    internal static List<AgentStatusRow> MonitoredOnly(List<AgentStatusRow> statuses, IReadOnlyDictionary<int, string> monitored) =>
        statuses.Where(s => monitored.ContainsKey(s.ServerId)).ToList();

    /// <summary>
    /// Populates the header Agent indicator (#1433). One server shows its Agent status and next run, all servers a running or
    /// stopped roll-up. A stopped Agent is red. A failed agent_status read just clears the indicator.
    /// </summary>
    private async System.Threading.Tasks.Task UpdateAgentStatusAsync(int? serverId)
    {
        if (_dataService == null) return;

        var gen = _loads.Claim(nameof(UpdateAgentStatusAsync));

        try
        {
            var statuses = await System.Threading.Tasks.Task.Run(() => _dataService.GetAgentStatusAsync(serverId));
            /* #13514: the roll-up counts only monitored servers, not the stored status of a removed or disabled one. */
            if (serverId is null && OfferedServers?.Invoke() is { } monitored)
            {
                statuses = MonitoredOnly(statuses, monitored);
            }

            if (_loads.Superseded(nameof(UpdateAgentStatusAsync), gen)) return;

            var okBrush = TryFindResource("ForegroundMutedBrush") as System.Windows.Media.Brush
                ?? System.Windows.Media.Brushes.Gray;
            var alertBrush = new System.Windows.Media.SolidColorBrush(
                System.Windows.Media.Color.FromRgb(0xDC, 0x26, 0x26));

            if (statuses.Count == 0)
            {
                AgentStatusIndicator.Text = "";
                return;
            }

            /* Red is reserved for a fresh reading of a genuinely stopped Agent on a server that RUNS one.
               A stale snapshot and a target that never ran Agent (a container built without it, Express, a
               Linux-minimal image) are absence of signal, not a problem, and painting them red trained the
               operator to ignore the indicator. */
            if (serverId.HasValue)
            {
                var s = statuses[0];
                AgentStatusIndicator.Text = s.IsAgentProblem || s.AgentRunning
                    ? $"Agent: {s.StatusDisplay}, next run: {s.NextScheduledRunLocal}"
                    : $"Agent: {s.StatusDisplay}";
                AgentStatusIndicator.Foreground = s.IsAgentProblem ? alertBrush : okBrush;
            }
            else
            {
                /* Fleet roll-up counts only the servers the question applies to: a server that never ran Agent
                   is not "stopped", and a stale one is not evidence either way. */
                var known = statuses.Where(x => !x.IsStale && x.EverSeenRunning).ToList();
                var running = known.Count(x => x.AgentRunning);
                var stopped = known.Count - running;

                AgentStatusIndicator.Text = known.Count == 0
                    ? "Agents: none observed"
                    : stopped > 0
                        ? $"Agents: {running}/{known.Count} running, {stopped} stopped"
                        : $"Agents: {running}/{known.Count} running";
                AgentStatusIndicator.Foreground = stopped > 0 ? alertBrush : okBrush;
            }
        }
        catch (Exception ex)
        {
            AppLogger.Debug("JobHistory", $"Failed to load agent status: {ex.Message}");

            /* The error path paints too: a superseded read's failure must not blank the indicator the
               newest read has already filled in. */
            if (_loads.Superseded(nameof(UpdateAgentStatusAsync), gen)) return;

            AgentStatusIndicator.Text = "";
        }
    }

    /// <summary>How long the category choices read beside the grid stay current before they are read again.</summary>
    private static readonly TimeSpan ChoicesLifetime = TimeSpan.FromMinutes(5);

    /// <summary>Every category with a run in the window (the picked server's when one is picked), as the last read found them (<see cref="LocalDataService.GetJobHistoryCategoriesAsync"/>).</summary>
    private List<string> _knownCategories = [];

    /// <summary>When the choices are read again: for a different window or server, or after <see cref="ChoicesLifetime"/>.</summary>
    private readonly JobHistoryChoicesFreshness _choicesFreshness = new(ChoicesLifetime);

    /// <summary>How long a category list stays current for its window and server (#8549); a category that appears later still reaches
    /// the drop-down through the runs the grid reads.</summary>
    private static readonly TimeSpan CategoriesLifetime = TimeSpan.FromMinutes(30);

    /// <summary>The category lists read this session, per window and server, with one read in flight per key (#8549): a load superseded
    /// while the read ran, a refresh after <see cref="ChoicesLifetime"/> and a return to a window already read take the same answer
    /// instead of running the statement again.</summary>
    private readonly JobHistoryCategoryCache _categoryCache = new(CategoriesLifetime);

    /// <summary>The configured servers the job history collector runs on, by the name the grid's Server column speaks (the shell's
    /// snapshot, <see cref="LocalDataService.BuildJobHistoryChoiceMap"/>). A disabled server or an Azure SQL Database cannot have job
    /// history, so it is not offered unless it has rows in the window (the rows add it).</summary>
    private List<JobHistoryFilterChoices.ServerChoice> KnownServers() =>
        OfferedServers?.Invoke()
            .Where(p => !string.IsNullOrEmpty(p.Value))
            .Select(p => new JobHistoryFilterChoices.ServerChoice(p.Key, p.Value))
            .ToList()
        ?? [];

    /// <summary>Reads the window's categories. Never throws: a failed read returns null and is logged.</summary>
    private async System.Threading.Tasks.Task<List<string>?> ReadKnownCategoriesAsync(
        DateTime startUtc, DateTime? endUtc, int? serverId, JobHistoryChoicesKey key)
    {
        var service = _dataService!;
        try
        {
            var categories = await _categoryCache.GetAsync(key, DateTime.UtcNow,
                () => System.Threading.Tasks.Task.Run(() => service.GetJobHistoryCategoriesAsync(startUtc, endUtc, serverId)));
            _choicesFailures.Succeeded("categories");
            return categories;
        }
        catch (Exception ex)
        {
            /* Logged once for a window; the next refresh still reads again. */
            if (_choicesFailures.ShouldLog("categories", key))
            {
                AppLogger.Error("JobHistory", $"Failed to load the job history category choices: {ex.Message}", ex);
            }

            return null;
        }
    }

    private readonly ChoicesFailureLogGate<JobHistoryChoicesKey> _choicesFailures = new();

    /// <summary>Takes the categories read beside the grid once they arrive, and only if this load is still the current one (null when
    /// this load did not read them, or the read failed, which keeps the last ones and reads again on the next load). The grid is
    /// already bound: it never waits on this read (<see cref="JobHistoryLoadSteps.ApplyWhenCurrentAsync{T}"/>).</summary>
    private System.Threading.Tasks.Task<bool> ApplyKnownCategoriesAsync(
        System.Threading.Tasks.Task<List<string>?>? categoriesTask, JobHistoryChoicesKey key, int gen, List<JobHistoryRow> rows) =>
        JobHistoryLoadSteps.ApplyWhenCurrentAsync(categoriesTask, () => _loads.Superseded(nameof(LoadJobsAsync), gen), categories =>
        {
            if (categories is null)
            {
                return;
            }

            _knownCategories = categories;
            _choicesFreshness.Record(key, DateTime.UtcNow);
            PopulateServerFilter(rows);
            PopulateCategoryFilter(rows);
        });

    /// <summary>Brings the Server filter up to date with a read, and gives the read's rows the names it shows (#14148).</summary>
    private void PopulateServerFilter(List<JobHistoryRow> rows)
    {
        /* #5703: the choices only grow (JobHistoryFilterChoices.MergeServers): those already on offer, every configured server (a read that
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
            offered, KnownServers(), rows.Select(r => new JobHistoryFilterChoices.ServerChoice(r.ServerId, r.ServerName)), selected);

        var existingIds = ServerFilterComboBox.Items
            .OfType<ComboBoxItem>()
            .Skip(1)
            .Select(i => i.Tag?.ToString())
            .ToList();

        /* The item keeps the plain name in DataContext, because the next read merges by it. */
        var labels = JobHistoryFilterChoices.ServerLabels(servers, RegisteredServers?.Invoke());

        /* A row whose own name is not the choice's name keeps its own. */
        var labelOf = servers.Zip(labels).ToDictionary(p => p.First, p => p.Second);
        foreach (var row in rows)
        {
            if (labelOf.TryGetValue(new JobHistoryFilterChoices.ServerChoice(row.ServerId, row.ServerName), out var label)) row.ServerLabel = label;
        }

        var newIds = servers.Select(s => s.ServerId.ToString(System.Globalization.CultureInfo.InvariantCulture)).ToList();
        if (newIds.SequenceEqual(existingIds) && labels.SequenceEqual(ServerFilterComboBox.Items.OfType<ComboBoxItem>().Skip(1).Select(i => i.Content))) return;

        ServerFilterComboBox.SelectionChanged -= Filter_SelectionChanged;

        while (ServerFilterComboBox.Items.Count > 1)
            ServerFilterComboBox.Items.RemoveAt(1);

        foreach (var ((serverId, serverName), label) in servers.Zip(labels))
        {
            ServerFilterComboBox.Items.Add(new ComboBoxItem
            {
                Content = label,
                DataContext = serverName,
                Tag = serverId.ToString(System.Globalization.CultureInfo.InvariantCulture)
            });
        }

        if (currentSelection != null)
        {
            for (int i = 1; i < ServerFilterComboBox.Items.Count; i++)
            {
                if ((ServerFilterComboBox.Items[i] as ComboBoxItem)?.Tag?.ToString() == currentSelection)
                {
                    ServerFilterComboBox.SelectedIndex = i;
                    break;
                }
            }
        }

        ServerFilterComboBox.SelectionChanged += Filter_SelectionChanged;
    }

    private void PopulateCategoryFilter(List<JobHistoryRow> rows)
    {
        /* #5703: the choices only grow (JobHistoryFilterChoices.MergeCategories): those already on offer, every category with a run in the
           window (a read the row cap does not touch), and the rows just read. */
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

        if (categories.SequenceEqual(existing, StringComparer.OrdinalIgnoreCase)) return;

        CategoryFilterComboBox.SelectionChanged -= Filter_SelectionChanged;

        while (CategoryFilterComboBox.Items.Count > 1)
            CategoryFilterComboBox.Items.RemoveAt(1);

        foreach (var category in categories)
        {
            CategoryFilterComboBox.Items.Add(new ComboBoxItem { Content = category, Tag = category });
        }

        if (currentSelection != null)
        {
            for (int i = 1; i < CategoryFilterComboBox.Items.Count; i++)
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
        if (sender is not Button button || button.Tag is not string columnName) return;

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
            _filterPopup.IsOpen = false;

        _filterManager?.SetFilter(e.FilterState);

        /* A grid that a failed read emptied has no count, and its message says that the read failed. */
        if (_lastRefreshed is null) return;

        /* The count and the empty sentence follow the column filter. */
        var shown = JobHistoryDataGrid.Items.Count;
        JobCountIndicator.Text = _sharedCompleteFromUtc is null
            ? JobHistoryCap.CountText(shown, _lastReadRowCount, RowCap)
            : JobHistoryCap.SharedCountText(shown, RowCap);
        if (_lastReadRowCount > 0)
        {
            PerformanceMonitor.Ui.EmptyState.SetMessage(NoJobsMessage, JobHistoryFilterChoices.NoRunsText(true));
            NoJobsMessage.Visibility = shown == 0 ? Visibility.Visible : Visibility.Collapsed;
        }
    }

    private void FilterPopup_FilterCleared(object? sender, EventArgs e)
    {
        if (_filterPopup != null)
            _filterPopup.IsOpen = false;
    }

    #endregion

    #region Stale Data Indicator

    private void StaleDataTimer_Tick(object? sender, EventArgs e)
    {
        UpdateStaleDataIndicator();
    }

    private void UpdateStaleDataIndicator()
    {
        StaleDataIndicator.Update(LastRefreshedIndicator, ArchivalWarning, _lastRefreshed);
        if (_refreshFailed)
        {
            LastRefreshedIndicator.Text = PerformanceMonitor.Ui.ShownServer.WithKeptNote(LastRefreshedIndicator.Text);
        }
    }

    #endregion

    #region Event Handlers

    private async void Filter_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (IsLoaded)
            await LoadJobsAsync();
    }

    private async void RangePicker_RangeChanged(object? sender, TimeRangeChangedEventArgs e)
    {
        if (IsLoaded)
            await LoadJobsAsync();
    }

    private async void RefreshButton_Click(object sender, RoutedEventArgs e)
    {
        await LoadJobsAsync();
    }

    #endregion

    #region Context Menu Handlers

    private void CopyCell_Click(object sender, RoutedEventArgs e) => DataGridExport.CopyCell(sender);

    private void CopyRow_Click(object sender, RoutedEventArgs e) => DataGridExport.CopyRow(sender);

    private void CopyAllRows_Click(object sender, RoutedEventArgs e) => DataGridExport.CopyAllRows(sender);

    private void ExportToCsv_Click(object sender, RoutedEventArgs e) =>
        DataGridExport.ExportToCsv(sender, "job_history", App.CsvSeparator);

    #endregion
}
