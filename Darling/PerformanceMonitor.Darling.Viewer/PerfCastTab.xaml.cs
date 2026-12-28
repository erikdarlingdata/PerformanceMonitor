/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>One row of the PerfCast limits table (#10529), built from one <see cref="PerfCastSummary"/>.</summary>
public sealed record PerfCastLimitRow(string Subject, string TodayUse, string Limit, string Basis, string State, string Headroom, bool IsCurrentProblem);

/// <summary>One row of the PerfCast plan risk table (#10977), built from one <see cref="PlanRiskEntry"/> (sentence, #11074).
/// The grid sorts the multiplier, grant and spills columns on <paramref name="MultiplierSort"/> (1.0 for a query capped or
/// spilling today), <paramref name="GrantSortKb"/> (null when today's grant is unknown) and <paramref name="SpillSort"/>
/// (pages spilled, else executions, null for a query that does not spill), not on their display text.</summary>
public sealed record PerfCastPlanRiskRow(
    string QueryHash, string Multiplier, string State, string Grant, string Line, string Spills, string Sentence, decimal MultiplierSort,
    long? GrantSortKb, long? SpillSort);

/// <summary>
/// PerfCast (#10529): one server's read-only CPU headroom projection on the read server's clock (<see cref="ChartZone"/>). A tripped
/// guardrail draws the 95% band alone and marks low confidence (#10653). A picker change cancels the read in flight, a
/// server change first clears the last result, and load failures go to <see cref="StatusChanged"/>.
/// </summary>
public partial class PerfCastTab : UserControl
{
    /// <summary>The lookbacks offered, in days: the engine reads at most <see cref="CpuHeadroomEngine.MaxLookbackDays"/>.</summary>
    internal static readonly int[] LookbackDays = { 7, 14, 21, CpuHeadroomEngine.MaxLookbackDays };

    /// <summary>The lookaheads offered, in days: the engine projects at most <see cref="CpuHeadroomEngine.MaxLookaheadDays"/>.</summary>
    internal static readonly int[] LookaheadDays = { 7, 14, 21, CpuHeadroomEngine.MaxLookaheadDays };

    /// <summary>The queries multipliers offered. The engine applies at most what the server offers and says so in an assumption.</summary>
    internal static readonly double[] Multipliers = { 1.0, 1.25, 1.5, 2.0, 3.0 };

    private Func<ViewerPerfCastQuery, CancellationToken, Task<ViewerPerfCastRead>>? _read;
    private readonly ScopedLoadGenerations _loads = new();
    private CancellationTokenSource? _inFlight;
    private bool _binding;
    private LevelShiftChoice _levelShift = LevelShiftChoice.Unresolved;

    /// <summary>The projection and note the chart last drew, so a theme change redraws them with no new read.</summary>
    private CpuProjection? _chartProjection;
    private string? _chartMessage;

    /// <summary>Whether the shown read's saved projection guardrail tripped (#10653): the chart then draws the 95% band only, the band
    /// get_headroom_projection's reply shows (guardrail.band_shown), and a theme change redraws it so.</summary>
    private bool _guardrailTripped;

    /// <summary>The shown read's server clock (<see cref="ViewerPerfCastRead.Clock"/>, #10653), the clock the chart's axis and the level
    /// step's dates are drawn on in Server Time mode, so a theme change redraws on it too. Null with no read or a read with no clock.</summary>
    private ServerClock? _chartClock;

    /// <summary>The theme the chart was last drawn under.</summary>
    private string _drawnTheme = ThemeManager.CurrentTheme;

    /// <summary>Raised with a short status message on load outcomes so the shell can show it.</summary>
    public event Action<string>? StatusChanged;

    /// <summary>Where a slow load's line goes (#11075); null is the Viewer log's "SlowLoad" source. A test swaps it to read the line.</summary>
    internal Action<string>? SlowLoadSink { get; set; }

    /// <summary>The slow-load threshold of a projection load (#11075). A test lowers it to read a line without a slow read.</summary>
    internal int SlowThresholdMs { get; set; } = ViewerLoadTimer.SlowLoadThresholdMs;

    public PerfCastTab()
    {
        InitializeComponent();

        /* The chart takes the theme when it is drawn, so a theme change redraws it from the last result. The static event is held
           only while the tab is loaded, the way AvailabilityGroupsTab holds it, and a tab loaded again after a theme change while it
           was away redraws then. */
        Loaded += (_, _) =>
        {
            ThemeManager.ThemeChanged -= OnThemeChanged;
            ThemeManager.ThemeChanged += OnThemeChanged;
            if (_drawnTheme != ThemeManager.CurrentTheme)
            {
                RedrawChart();
            }
        };
        Unloaded += (_, _) => ThemeManager.ThemeChanged -= OnThemeChanged;

        _binding = true;
        try
        {
            LookbackComboBox.ItemsSource = LookbackDays.Select(d => new PickerChoice<int>(d, $"{d} days")).ToList();
            LookbackComboBox.SelectedIndex = LookbackDays.Length - 1;
            LookaheadComboBox.ItemsSource = LookaheadDays.Select(d => new PickerChoice<int>(d, $"{d} days")).ToList();
            LookaheadComboBox.SelectedIndex = LookaheadDays.Length - 1;
            MultiplierComboBox.ItemsSource = MultiplierChoices(Multipliers);
            MultiplierComboBox.SelectedIndex = 0;
        }
        finally
        {
            _binding = false;
        }

        Show(null);
    }

    /// <summary>The picker's server list read of <see cref="RefreshAsync"/>, null when no store is wired (a test's tab with fixed servers).</summary>
    private Func<Task<IReadOnlyList<DarlingServer>>>? _serverListRead;

    /// <summary>#11075: the latest load and the picks it read, so a refresh that finds the picked server's load running waits for that
    /// load instead of starting a second one, and a lane replay that finds it done for the same picks starts none. Null with no load
    /// started.</summary>
    private Task? _loadInFlight;
    private ViewerPerfCastQuery? _loadInFlightQuery;

    /// <summary>#11075: how many loads the tab has started, the latest being number <see cref="_loadsStarted"/>, and the first load a lane
    /// replay may take as its answer: the load running at the last <see cref="BeginOpen"/>, else the next one started after it.</summary>
    private int _loadsStarted;
    private int _replayAnsweredFrom;

    /// <summary>#11075: the clock of a tab open the shell began (<see cref="BeginOpen"/>), taken by the next <see cref="RefreshAsync"/> so
    /// the open's slow-load line counts the wait before the tab's load. Null with no open pending.</summary>
    private System.Diagnostics.Stopwatch? _openClock;

    /// <summary>The phase a tab open's wait before its load is booked as, from the tab's selection to the refresh's start (#11075).</summary>
    internal const string OpenWaitPhase = "wait before the tab's load";

    /// <summary>The phase a refresh that joins the load in flight books its wait for that load as (#11075).</summary>
    internal const string JoinWaitPhase = "wait for the load in flight";

    /// <summary>#11075: the shell calls this as the tab is selected, before it queues the tab's refresh, so a refresh that waits behind
    /// another tab's load books that wait on the open's slow-load line. A lane replay after it takes only the load running now or a
    /// later one as its answer, never one an earlier visit to the tab finished.</summary>
    public void BeginOpen()
    {
        _openClock = System.Diagnostics.Stopwatch.StartNew();
        _replayAnsweredFrom = _loadInFlight is { IsCompleted: false } ? _loadsStarted : _loadsStarted + 1;
    }

    /// <summary>Wires the data service.</summary>
    public void Initialize(ViewerDataService dataService)
    {
        _read = dataService.ReadPerfCastCpuAsync;
        _serverListRead = async () => await dataService.GetPickerServersAsync();
    }

    /// <summary>Wires a read in place of the store, with the servers to pick from (the tests' seam). A <paramref name="serverListRead"/>
    /// stands in for the store's server list read of <see cref="RefreshAsync"/>; without one a refresh keeps the given servers.</summary>
    internal void InitializeWith(IReadOnlyList<DarlingServer> servers, Func<ViewerPerfCastQuery, CancellationToken, Task<ViewerPerfCastRead>> read,
        Func<Task<IReadOnlyList<DarlingServer>>>? serverListRead = null)
    {
        _read = read;
        _serverListRead = serverListRead;
        _binding = true;
        try
        {
            ServerComboBox.ItemsSource = servers;
            ServerComboBox.SelectedItem = servers.Count > 0 ? servers[0] : null;
        }
        finally
        {
            _binding = false;
        }
    }

    /// <summary>Reloads the server list and the picked server's projection (the shell calls this when the tab becomes visible, the Refresh
    /// button when it is pressed).</summary>
    public Task RefreshAsync() => RefreshAsync(replay: false);

    /// <summary><see cref="RefreshAsync()"/> for the shell's refresh lane: <paramref name="replay"/> is true on a pass a trigger asked for
    /// while an earlier pass ran (a sidebar click, or the tab left and selected again, during the open's load). A replay that finds the
    /// latest load done for the picks on screen, and that load running at or started after the last open, starts no load (#11075).</summary>
    public async Task RefreshAsync(bool replay)
    {
        /* #11075: one clock from the open to the stamp: the wait before this refresh, the server list read and the projection load are
           booked on the timer the load's slow-load line is written from. */
        var opened = _openClock is not null;
        var timer = OpenTimer();
        if (replay && LatestLoadAnswersThePicks())
        {
            /* The pass before this one already showed the answer for these picks. An open that waited for it still leaves its line. */
            if (opened)
            {
                timer.Surface = PickedSurface();
                timer.FinishAndLog("PerfCast", SlowLoadSink);
            }

            return;
        }

        if (_serverListRead == null)
        {
            await LoadOrJoinAsync(timer);
            return;
        }

        var gen = _loads.Claim(nameof(RefreshAsync));
        try
        {
            var servers = await ViewerServerTab.Timed(timer, "server list read", _serverListRead());
            if (_loads.Superseded(nameof(RefreshAsync), gen)) return;

            var pickedId = (ServerComboBox.SelectedItem as DarlingServer)?.ServerId;
            var picked = servers.FirstOrDefault(s => s.ServerId == pickedId);
            _binding = true;
            try
            {
                ServerComboBox.ItemsSource = servers;
                ServerComboBox.SelectedItem = picked ?? (servers.Count > 0 ? servers[0] : null);
            }
            finally
            {
                _binding = false;
            }

            if (picked is null)
            {
                /* The picked server is gone from the list, so the fallback server starts as a server change does (#10653). */
                _levelShift = LevelShiftChoice.Unresolved;
                ClearView();
            }

            await LoadOrJoinAsync(timer);
        }
        catch (Exception ex)
        {
            if (_loads.Superseded(nameof(RefreshAsync), gen)) return;

            /* #9365: one warning line in the Viewer log naming the tab and the read, and plain words in the status bar, never the driver's text. */
            StatusChanged?.Invoke(ViewerRefreshFailure.Report("PerfCast", timer, ex));
        }
    }

    /// <summary>The query the pickers make now, or null with no server picked.</summary>
    internal ViewerPerfCastQuery? CurrentQuery() =>
        ServerComboBox.SelectedItem is DarlingServer server
            ? new ViewerPerfCastQuery(
                server,
                DateTime.UtcNow,
                (LookbackComboBox.SelectedItem as PickerChoice<int>)?.Value ?? CpuHeadroomEngine.MaxLookbackDays,
                (LookaheadComboBox.SelectedItem as PickerChoice<int>)?.Value ?? CpuHeadroomEngine.MaxLookaheadDays,
                (MultiplierComboBox.SelectedItem as PickerChoice<double>)?.Value ?? 1.0,
                _levelShift)
            : null;

    /// <summary>The timer of a refresh: started at the shell's <see cref="BeginOpen"/> when one is pending, with the wait since then booked
    /// as <see cref="OpenWaitPhase"/>, else started now.</summary>
    private ViewerLoadTimer OpenTimer()
    {
        var waitedMs = _openClock?.ElapsedMilliseconds;
        _openClock = null;
        if (waitedMs is not { } ms)
        {
            return new ViewerLoadTimer(SlowThresholdMs);
        }

        var timer = new ViewerLoadTimer(SlowThresholdMs, ms);
        timer.BookPhaseEndingNow(OpenWaitPhase, 0);
        return timer;
    }

    /// <summary>#11075: a refresh's load: the picked server's load still in flight when there is one, so a refresh that lands while it
    /// runs (the Refresh button, a tab reselected) waits for it and starts no second load, else a new load on the refresh's
    /// <paramref name="timer"/>.</summary>
    private Task LoadOrJoinAsync(ViewerLoadTimer timer)
    {
        if (_loadInFlight is { IsCompleted: false } running
            && _loadInFlightQuery?.Server.ServerId is { } id
            && (ServerComboBox.SelectedItem as DarlingServer)?.ServerId == id)
        {
            return JoinAsync(timer, running);
        }

        return StartLoad(timer);
    }

    /// <summary>#11075: a refresh that joins the load in flight books its wait for that load on its own <paramref name="timer"/> and writes
    /// its own slow-load line when the load ends: an open that joins a pick's load counts its wait and its server list read from the
    /// open, since the load's own line starts at the pick.</summary>
    private async Task JoinAsync(ViewerLoadTimer timer, Task running)
    {
        timer.Surface = PickedSurface();
        try
        {
            await ViewerServerTab.Timed(timer, JoinWaitPhase, running);
        }
        finally
        {
            timer.FinishAndLog("PerfCast", SlowLoadSink);
        }
    }

    /// <summary>Whether the latest load is done, ran for the picks on screen (server, lookback, lookahead and multiplier) and is a load a
    /// lane replay may take as its answer (see <see cref="BeginOpen"/>).</summary>
    private bool LatestLoadAnswersThePicks() =>
        _loadInFlight is { IsCompleted: true }
        && _loadsStarted >= _replayAnsweredFrom
        && _loadInFlightQuery is { } done
        && CurrentQuery() is { } now
        && done.Server.ServerId == now.Server.ServerId
        && done.LookbackDays == now.LookbackDays
        && done.LookaheadDays == now.LookaheadDays
        && done.QueriesMultiplier.Equals(now.QueriesMultiplier);

    /// <summary>The slow-load line's surface for the picked server.</summary>
    private string PickedSurface() => $"PerfCast > {(ServerComboBox.SelectedItem as DarlingServer)?.DisplayName}";

    /// <summary>Reads and shows the projection for the pickers' query. A newer load, including one with no server to read, cancels
    /// this one's read and supersedes its answer.</summary>
    internal Task LoadProjectionAsync() => StartLoad(null);

    /// <summary>Starts a load and keeps it as the latest load with its picks, which <see cref="LoadOrJoinAsync"/> and
    /// <see cref="LatestLoadAnswersThePicks"/> read.</summary>
    private Task StartLoad(ViewerLoadTimer? timer)
    {
        var query = CurrentQuery();
        _loadsStarted++;
        var load = LoadProjectionCoreAsync(timer);
        _loadInFlight = load;
        _loadInFlightQuery = query;
        return load;
    }

    private async Task LoadProjectionCoreAsync(ViewerLoadTimer? openTimer)
    {
        _inFlight?.Cancel();
        _inFlight?.Dispose();
        _inFlight = null;
        var gen = _loads.Claim(nameof(LoadProjectionAsync));
        if (_planRiskPending)
        {
            _planRiskPending = false;
            ShowPlanRisk(new ViewerPerfCastPlanRisk(ViewerPerfCastPlanRisk.Stopped, PlanRiskStoppedText, null));
        }

        var query = CurrentQuery();
        if (_read == null || query == null)
        {
            Show(null);
            return;
        }

        var cts = new CancellationTokenSource();
        _inFlight = cts;
        /* #11075: the load's clock goes with the query, so each store read is booked by name, and a load that reaches the slow-load
           threshold writes one SlowLoad line naming the server and the slow read. A refresh's load runs on the refresh's clock, so its
           line counts the wait and the server list read before the projection read too. */
        var timer = openTimer ?? new ViewerLoadTimer(SlowThresholdMs);
        timer.Surface = $"PerfCast > {query.Server.DisplayName}";
        try
        {
            var read = await ViewerServerTab.Timed(timer, "perfcast projection read", _read(query with { Timer = timer, PlanRiskLater = true }, cts.Token));
            if (_loads.Superseded(nameof(LoadProjectionAsync), gen))
            {
                /* A newer pick took over while this read returned normally: a slow one still leaves its line, its reads still out marked
                   stopped by a newer pick (#11075). */
                if (read.PendingPlanRisk is { } dropped)
                {
                    await ((Task)dropped).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing | ConfigureAwaitOptions.ContinueOnCapturedContext);
                }

                timer.MarkSuperseded();
                timer.FinishAndLog("PerfCast", SlowLoadSink);
                return;
            }

            timer.Step("show projection", () => Show(read));
            LastRefreshedIndicator.Text = "Last refreshed " + ViewerTimeHelper.RefreshedStamp();
            StatusChanged?.Invoke($"perfcast: refreshed {ViewerTimeHelper.RefreshedStamp()}");
            if (read.PendingPlanRisk is { } pending)
            {
                await ShowPendingPlanRiskAsync(pending, gen, cts.Token);
                if (_loads.Superseded(nameof(LoadProjectionAsync), gen))
                {
                    timer.MarkSuperseded();
                }
            }

            timer.FinishAndLog("PerfCast", SlowLoadSink);
        }
        catch (OperationCanceledException) when (cts.IsCancellationRequested)
        {
            /* A picker changed while this read ran: the newer load shows its own answer. A slow one still leaves its line, its reads marked
               stopped by a newer pick (#11075). */
            timer.MarkSuperseded();
            timer.FinishAndLog("PerfCast", SlowLoadSink);
        }
        catch (Exception ex)
        {
            if (_loads.Superseded(nameof(LoadProjectionAsync), gen)) return;

            /* #9365: one warning line in the Viewer log naming the tab and the read, and plain words in the status bar, never the driver's text. */
            StatusChanged?.Invoke(ViewerRefreshFailure.Report("PerfCast", timer, ex));
            MarkPreviousAnswer(PreviousAnswerFailedText);
        }
    }

    /// <summary>Whether a read's answer is on screen: set by <see cref="Show"/>, false after Show(null) (no server, or a cleared view).</summary>
    private bool _answerShown;

    /// <summary>True while the shown answer's plan risk read is still running.</summary>
    private bool _planRiskPending;

    internal const string PlanRiskLoadingText = "Reading the stored plans.";

    internal const string PlanRiskStoppedText = "The plan risk read for this answer was stopped by a newer pick.";

    /// <summary>
    /// #12862: fills the plan risk area when its read lands, unless a newer load or another answer has taken over. A read that
    /// throws shows its failure in the area and leaves the projection drawn.
    /// </summary>
    private async Task ShowPendingPlanRiskAsync(Task<ViewerPerfCastPlanRisk> pending, int gen, CancellationToken cancellationToken)
    {
        ViewerPerfCastPlanRisk planRisk;
        try
        {
            planRisk = await pending;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            return;
        }
        catch (Exception ex)
        {
            ViewerLogger.Warn(ViewerRefreshFailure.LogSource, $"PerfCast plan risk read failed: {ex.Message}");
            planRisk = ViewerPerfCastPlanRisk.FailedFor(ex, ViewerCommandDeadlines.CurrentInteractiveReadSeconds);
        }

        if (_loads.Superseded(nameof(LoadProjectionAsync), gen) || !_planRiskPending) return;

        _planRiskPending = false;
        ShowPlanRisk(planRisk);
    }

    /// <summary>#11087: the line over the answer while a picker change's read runs.</summary>
    internal const string PreviousAnswerRunningText = "Showing the previous read's answer while the read for these picks runs.";

    /// <summary>#11087: the line over the answer after its next read failed (the status bar gives the failure).</summary>
    internal const string PreviousAnswerFailedText = "Showing the previous read's answer: the read for these picks failed.";

    /// <summary>#11087: marks the answer on screen as the previous read's, until <see cref="Show"/> shows the next one. With no answer on
    /// screen (a server change clears the view first) there is nothing to mark, so the line stays hidden.</summary>
    private void MarkPreviousAnswer(string text)
    {
        if (!_answerShown) return;

        PreviousAnswerLine.Text = text;
        PreviousAnswerLine.Visibility = Visibility.Visible;
    }

    /// <summary>Shows a read: the state line, the low-confidence line, the chart or the sentence in its place, the assumptions and the
    /// limits table. Only a projection with hours, and a state that is not NoData, Quiet or Untested, draws a chart. With no chart the
    /// read's own sentence stands in its place: the state line carries the headroom or quiet sentence, and the note under it carries the
    /// read's reason when that is a different sentence (a NoData projection's reason, or the message of a read with no projection).</summary>
    internal void Show(ViewerPerfCastRead? read)
    {
        var projection = read?.Projection;
        var guardrail = projection is null ? null : read?.Guardrail;
        _guardrailTripped = guardrail?.Tripped == true;
        _answerShown = read is not null;
        PreviousAnswerLine.Visibility = Visibility.Collapsed;
        _chartClock = read?.Clock;
        _planRiskPending = projection is not null && read?.PendingPlanRisk is not null;
        if (read is null || projection is null)
        {
            StateLine.Text = "";
            LowConfidenceLine.Visibility = Visibility.Collapsed;
            LevelStepPanel.Visibility = Visibility.Collapsed;
            _levelShift = LevelShiftChoice.Unresolved;
            AssumptionsList.ItemsSource = Array.Empty<PerfCastAssumption>();
            LimitsDataGrid.ItemsSource = Array.Empty<PerfCastLimitRow>();
            ShowPlanRisk(null);
            ShowAppliedMultiplier(null);
            ShowChart(null, read?.Message ?? "Pick a server to see its projection.");
            return;
        }

        var summary = projection.Summary;
        var headroom = summary.Headroom;
        string shown = ShownSentence(summary, _guardrailTripped);
        StateLine.Text = StateText(projection, _guardrailTripped);

        /* #10653: a tripped guardrail makes the answer low confidence and gives its own sentence, as get_headroom_projection's reply
           sets low_confidence and carries guardrail.sentence: the trip reason, then the band shown, none when the band was not measured. */
        LowConfidenceLine.Text = _guardrailTripped
            ? "Low confidence: " + PerfCastGuardrail.SentenceFor(guardrail!, projection.BandMeasured)
                + (summary.LowConfidence ? " The read also marks this projection low confidence. The assumptions say why." : "")
            : "Low confidence: the read marks this projection low confidence. The assumptions say why.";
        LowConfidenceLine.Visibility = summary.LowConfidence || _guardrailTripped ? Visibility.Visible : Visibility.Collapsed;
        AssumptionsList.ItemsSource = summary.Assumptions
            .Concat(read.ReadAssumptions ?? Array.Empty<PerfCastAssumption>())
            .Concat(SqlLimitsAssumptions(read.Limits))
            .ToList();
        LimitsDataGrid.ItemsSource = LimitRows(new[] { summary }).Concat(SqlLimitRows(read.Limits, projection.QueriesMultiplierApplied)).ToList();
        ShowPlanRisk(_planRiskPending
            ? new ViewerPerfCastPlanRisk(ViewerPerfCastPlanRisk.Loading, PlanRiskLoadingText, null)
            : read.PlanRisk);
        ShowAppliedMultiplier(projection);
        ShowLevelStep(projection.LevelStep);

        string? noChart = headroom.State switch
        {
            PerfCastHeadroomState.NoData or PerfCastHeadroomState.Untested or PerfCastHeadroomState.Quiet => projection.NoProjectionReason ?? shown,
            _ when projection.Hours.Count == 0 => projection.NoProjectionReason ?? shown,
            _ => null,
        };
        ShowChart(noChart is null ? projection : null, noChart is null || noChart == shown ? null : noChart);
    }

    /// <summary>The queries multiplier picker's choices, each labeled in the 0.0# form the engine's sentences use (#11074), so the picker
    /// and the sentence give a multiplier the same way.</summary>
    internal static List<PickerChoice<double>> MultiplierChoices(IEnumerable<double> multipliers) =>
        multipliers.Select(m => new PickerChoice<double>(m, MultiplierText(m))).ToList();

    /// <summary>A queries multiplier as the picker and the engine's sentences give it: 1.0x, 1.25x, 3.0x.</summary>
    internal static string MultiplierText(double multiplier) => string.Create(CultureInfo.InvariantCulture, $"{multiplier:0.0#}x");

    /// <summary>#11074: the line beside the picker that gives the multiplier the projection applied when it is under the one asked (a
    /// lookback with less history offers less, or the server offers none), null when the asked multiplier applies in full or the
    /// projection applied none (no projection: <see cref="CpuProjection.NoProjectionReason"/> is set). The picker keeps the asked value,
    /// so the next read asks for it again, and the assumptions say why it was pulled back.</summary>
    internal static string? AppliedMultiplierText(double asked, CpuProjection projection) =>
        projection.NoProjectionReason is null && double.IsFinite(projection.QueriesMultiplierApplied)
        && asked - projection.QueriesMultiplierApplied > 1e-9
            ? "applied " + MultiplierText(projection.QueriesMultiplierApplied)
            : null;

    /// <summary>Shows or hides <see cref="AppliedMultiplierText"/> beside the picker for the shown projection, null for none.</summary>
    private void ShowAppliedMultiplier(CpuProjection? projection)
    {
        double asked = (MultiplierComboBox.SelectedItem as PickerChoice<double>)?.Value ?? 1.0;
        string? text = projection is null ? null : AppliedMultiplierText(asked, projection);
        MultiplierAppliedLine.Text = text ?? "";
        MultiplierAppliedLine.Visibility = text is null ? Visibility.Collapsed : Visibility.Visible;
    }

    /// <summary>#12805: a heading shows only over rows. With no projection the state line above says why.</summary>
    private void ShowSectionsWithRows()
    {
        static Visibility For(ItemsControl list) => list.Items.Count > 0 ? Visibility.Visible : Visibility.Collapsed;
        AssumptionsPanel.Visibility = For(AssumptionsList);
        LimitsHeading.Visibility = LimitsDataGrid.Visibility = For(LimitsDataGrid);
        PlanRiskHeading.Visibility = PlanRiskDataGrid.Visibility = For(PlanRiskDataGrid);
    }

    /// <summary>#10977: the plan risk area: one row per listed query (<see cref="PlanRiskRows"/>), the count left off the list
    /// (<see cref="PlanRiskLeftOffText"/>) and the section's sentence when its state is not plan_risk or its spills are limited (<see cref="PlanRiskNote"/>).</summary>
    private void ShowPlanRisk(ViewerPerfCastPlanRisk? planRisk)
    {
        PlanRiskDataGrid.ItemsSource = PlanRiskRows(planRisk?.Result);
        var leftOff = PlanRiskLeftOffText(planRisk?.Result);
        PlanRiskLeftOffLine.Text = leftOff ?? "";
        PlanRiskLeftOffLine.Visibility = leftOff is null ? Visibility.Collapsed : Visibility.Visible;
        var note = PlanRiskNote(planRisk);
        PlanRiskNoteLine.Text = note ?? "";
        PlanRiskNoteLine.Visibility = note is null ? Visibility.Collapsed : Visibility.Visible;
        ShowSectionsWithRows();
    }

    /// <summary>One plan risk row per listed query, in the engine's order. The multiplier is the data multiplier the grant crosses the line
    /// at (none for a query capped or spilling today), the state is in words, the grant is today's in KB, the line is its kind, KB and
    /// source in words, and the spills are the pages spilled, the executions and the last time of a query's spilling intervals (#11074).</summary>
    internal static IReadOnlyList<PerfCastPlanRiskRow> PlanRiskRows(PlanRiskResult? result) =>
        result is null
            ? Array.Empty<PerfCastPlanRiskRow>()
            : result.Queries.Select(q =>
            {
                bool crosses = string.Equals(q.State, PlanRiskEngine.EntryCrossesWithGrowth, StringComparison.Ordinal);
                string lineWords = PlanRiskWords(q.LineKind);
                return new PerfCastPlanRiskRow(
                    q.QueryHash,
                    crosses ? q.CrossingMultiplier.ToString("0.0#", CultureInfo.InvariantCulture) + "x" : "today",
                    PlanRiskWords(q.State),
                    q.TodayKb is { } kb ? kb.ToString("N0", CultureInfo.InvariantCulture) + " KB" : "not known",
                    q.LineKb is { } line
                        ? string.Create(CultureInfo.InvariantCulture, $"{lineWords} {line:N0} KB ({PlanRiskWords(q.LineSource)})")
                        : lineWords,
                    SpillsText(q),
                    q.Sentence,
                    crosses ? q.CrossingMultiplier : 1.0m,
                    q.TodayKb,
                    SpillSort(q));
            }).ToList();

    /// <summary>A listed query's spills: <see cref="PlanRiskEntry.Spills"/> sums delta_spills (8 KB pages written to tempdb) over
    /// the query_stats intervals that spilled, <see cref="PlanRiskEntry.SpillExecutions"/> sums every execution in those
    /// intervals, and <see cref="PlanRiskEntry.LastSpillUtc"/> is the end of the last of them. Empty when no interval spilled.</summary>
    internal static string SpillsText(PlanRiskEntry entry)
    {
        if (entry.SpillExecutions is not > 0) return "";

        static string Count(long n, string one, string many) =>
            string.Create(CultureInfo.InvariantCulture, $"{n:N0} {(n == 1 ? one : many)}");

        string executions = "in intervals with " + Count(entry.SpillExecutions.Value, "execution", "executions");
        string text = entry.Spills is > 0
            ? Count(entry.Spills.Value, "page", "pages") + " spilled, " + executions
            : "spilled " + executions;
        return entry.LastSpillUtc is { } last
            ? text + string.Create(CultureInfo.InvariantCulture, $", last seen {last:yyyy-MM-dd HH:mm} UTC")
            : text;
    }

    /// <summary>The Spills column's sort key: the pages spilled when the store has them, else the executions of the spilling intervals,
    /// null for a query with no spilling interval (<see cref="SpillsText"/> is empty for it).</summary>
    internal static long? SpillSort(PlanRiskEntry entry) =>
        entry.SpillExecutions is not > 0 ? null
        : entry.Spills is > 0 ? entry.Spills.Value
        : entry.SpillExecutions.Value;

    /// <summary>#11074: a plan risk label from the engine (a section state, entry state, line kind or line source) in words. A label with
    /// no words here reads as itself with its underscores as spaces, so a state the engine adds never shows blank.</summary>
    internal static string PlanRiskWords(string? label) => label switch
    {
        null => "",
        PlanRiskEngine.StatePlanRisk => "plan risk",
        PlanRiskEngine.StateNothingFlagged => "nothing flagged",
        PlanRiskEngine.StateUnavailable => "unavailable",
        "spills_not_read" => "spills not read",
        "not_collected" => "not collected",
        PlanRiskEngine.EntryCrossesWithGrowth => "crosses with growth",
        PlanRiskEngine.EntryCappedToday => "capped today",
        PlanRiskEngine.EntrySpillsToday => "spills today",
        PlanRiskEngine.LinePerQueryGrantCap => "per-query grant cap",
        PlanRiskEngine.LineItsOwnGrant => "its own grant",
        PlanRiskEngine.LineSourceSemaphore => "resource semaphore target memory",
        PlanRiskEngine.LineSourcePlan => "the plan's estimated available memory grant",
        _ => label.Replace('_', ' '),
    };

    /// <summary>The line under the plan risk table that counts the flagged queries left off its list, null when none are.</summary>
    internal static string? PlanRiskLeftOffText(PlanRiskResult? result) =>
        result is { QueriesLeftOff: > 0 }
            ? result.QueriesLeftOff == 1
                ? "1 more flagged query is left off the list."
                : string.Create(CultureInfo.InvariantCulture, $"{result.QueriesLeftOff} more flagged queries are left off the list.")
            : null;

    /// <summary>The plan risk section's sentence when its state is not plan_risk (nothing flagged, spills not read, unavailable, not collected or failed)
    /// or its spills were not read (#11039, the sentence then says so), null when it lists its risks with its spills read or there is no
    /// read. The state is given in words (<see cref="PlanRiskWords"/>), and a section that lists its risks gives none, as the heading
    /// above already says plan risk. Spills known for part of the lookback only (#13875) add the time they start.</summary>
    internal static string? PlanRiskNote(ViewerPerfCastPlanRisk? planRisk)
    {
        if (planRisk is null) return null;

        bool lists = string.Equals(planRisk.State, PlanRiskEngine.StatePlanRisk, StringComparison.Ordinal);
        string? section = !lists ? "Plan risk (" + PlanRiskWords(planRisk.State) + "): " + planRisk.Sentence
            : planRisk.Result is { SpillsRead: false } ? "Plan risk: " + planRisk.Sentence
            : null;
        string? reach = planRisk.Result?.SpillsKnownFromUtc is { } from
            ? string.Create(CultureInfo.InvariantCulture, $"Spills are known from {from:yyyy-MM-dd HH:mm} UTC only, not for the whole lookback.")
            : null;
        return section is null ? reach : reach is null ? section : section + " " + reach;
    }

    /// <summary>The sentence the state line shows: the quiet sentence on a quiet answer that has one, else the headroom sentence. A tripped
    /// guardrail never shows the quiet sentence, as get_headroom_projection's reply gives no quiet_sentence then.</summary>
    private static string ShownSentence(PerfCastSummary summary, bool guardrailTripped) =>
        !guardrailTripped && summary.Headroom.State == PerfCastHeadroomState.Quiet && summary.QuietSentence is not null
            ? summary.QuietSentence
            : summary.Headroom.Sentence;

    /// <summary>The line over the chart, labeled as a projection, with a limit reached today called a current problem.</summary>
    internal static string StateText(CpuProjection projection, bool guardrailTripped = false)
    {
        var summary = projection.Summary;
        string sentence = ShownSentence(summary, guardrailTripped);
        return summary.Headroom.State == PerfCastHeadroomState.ReachedAtToday
            ? "Projection: the limit is reached at today's workload, a current problem. " + sentence
            : "Projection: " + sentence;
    }

    /// <summary>One limits row per summary, in the order given, so another resource's summary adds a row with no change here.</summary>
    internal static IReadOnlyList<PerfCastLimitRow> LimitRows(IEnumerable<PerfCastSummary> summaries) =>
        summaries.Select(s =>
        {
            var (use, limit) = Amounts(s.TodayUse, s.Limit.Value, s.Limit.Unit);
            return new PerfCastLimitRow(
                string.IsNullOrEmpty(s.Subject.Name) ? s.Limit.Resource : $"{s.Limit.Resource}: {s.Subject.Name}",
                use ?? "not measured",
                limit,
                s.Limit.Basis,
                StateWords(s.Headroom.State),
                s.Headroom.Sentence,
                s.Headroom.State == PerfCastHeadroomState.ReachedAtToday);
        }).ToList();

    /// <summary>The subject of the one row a limits read with no findings shows (not collected, unavailable, failed, or ok with none).</summary>
    internal const string SqlLimitsSubject = "SQL Server and edition limits";

    /// <summary>The state and sentence of the one row an ok limits read with no findings shows: the facts held no limit to check.</summary>
    internal const string NoFindingsState = "no findings";

    internal const string NoFindingsSentence = "No SQL Server or edition limit was found near: the store's facts for this server gave no limit to check against.";

    /// <summary>The use column of the cores needed when they are in logical CPUs and do not convert to the limit's cores (#10651).</summary>
    internal const string CoresUseNotInUnit = "not in the limit's unit";

    /// <summary>The use column of the cores needed with no verdict against a virtual machine whose socket size in logical CPUs, and with
    /// it the limit, is not known: over the logical CPUs it shows when it shows fewer than its sockets, or over the sockets the edition
    /// can use (#10793).</summary>
    internal const string CoresUseSocketSizeUnknown = "socket size not known";

    /// <summary>The state words of a limit whose use was measured against a limit that may not be its own (#10888), never a pass or a
    /// crossing.</summary>
    internal const string NotCheckedState = "not checked";

    /// <summary>The limit column of a finding whose limit is withheld with its use (<see cref="SqlLimitFinding.LimitUnknown"/>, #11008).</summary>
    internal const string LimitNotKnown = "not known";

    /// <summary>The unit of a virtual machine's edition core limit, the logical CPUs the cores needed are counted in.</summary>
    private const string LogicalCpusUnit = "logical CPUs";

    /// <summary>
    /// The SQL Server and edition limit rows (#10529), uncapped. Unverified, untested and unknown-limit findings say so in their cells. An
    /// unknown use never shows 0 or a verdict. A core need that cannot be set against its limit says why
    /// (<see cref="CoresUseNotInUnit"/>, <see cref="CoresUseSocketSizeUnknown"/>). A non-ok or empty read is one row
    /// saying so, and no read gives none (#10653).
    /// </summary>
    internal static IReadOnlyList<PerfCastLimitRow> SqlLimitRows(ViewerPerfCastLimits? limits, double multiplierApplied)
    {
        if (limits is null)
        {
            return Array.Empty<PerfCastLimitRow>();
        }

        if (limits.Status != DarlingSqlLimitsReader.StatusOk)
        {
            return new[] { new PerfCastLimitRow(SqlLimitsSubject, "", "", "", limits.Status.Replace('_', ' '), limits.Message ?? "", false) };
        }

        if (limits.Summaries.Count == 0)
        {
            return new[] { new PerfCastLimitRow(SqlLimitsSubject, "", "", "", NoFindingsState, NoFindingsSentence, false) };
        }

        var ordered = SqlLimitsJudge.Ordered(limits.Summaries).SelectMany(g => g.Ordered).ToList();
        var rows = LimitRows(ordered.Select(s => s.Summary));
        return rows.Select((row, i) =>
        {
            var s = ordered[i];
            // A measured use against a limit that may not be this database's or server's gives no verdict (#10888).
            if (s.Finding.Unverified)
            {
                row = row with { State = NotCheckedState };
            }

            if (s.Untested)
            {
                row = row with { State = row.State + ", untested" };
            }

            // A file withheld as another database's shows no limit amount: its limit is withheld with its size (#11008).
            if (s.Finding.LimitUnknown)
            {
                row = row with { Limit = LimitNotKnown };
            }

            // The cores needed were measured, in logical CPUs. Against a limit in cores they do not convert to it (#10651). Against a
            // virtual machine's limit in logical CPUs, the need's own unit, the limit is not known because the socket size is not (#10793).
            // A need counted from the vCores of an objective that may be a dropped database's, or one the newest files do not confirm, is
            // not known at all, so it keeps "not measured" (#10895).
            if (s.Finding.UseUnknown && !s.Finding.Unverified && s.Finding.Kind == SqlLimitKind.EditionCores)
            {
                row = row with { TodayUse = s.Finding.Limit.Unit == LogicalCpusUnit ? CoresUseSocketSizeUnknown : CoresUseNotInUnit };
            }

            if (multiplierApplied > 1d && SqlLimitsSummaries.IsScaled(s.Finding) && s.Summary.TodayUse is not null
                && s.Summary.Headroom.State != PerfCastHeadroomState.ReachedAtToday)
            {
                row = row with { TodayUse = string.Create(CultureInfo.InvariantCulture, $"{row.TodayUse} at {multiplierApplied:0.##}x queries") };
            }

            return row;
        }).ToList();
    }

    /// <summary>The SQL Server and edition limits' own assumptions (#10653), listed after the CPU read's as
    /// <c>get_headroom_projection</c>'s limits section lists them. None with no limits read.</summary>
    internal static IEnumerable<PerfCastAssumption> SqlLimitsAssumptions(ViewerPerfCastLimits? limits) =>
        (limits?.Assumptions ?? Array.Empty<SqlLimitAssumption>()).Select(a => new PerfCastAssumption(a.Key, a.Sentence));

    /// <summary>A use and its limit in the limit's unit (#10653): to one decimal, or as many more, up to four, as keep a use that is not
    /// its limit from printing as the limit's own amount (9,999.98 MB under a 10,000 MB cap). A null use gives a null use text.</summary>
    internal static (string? Use, string Limit) Amounts(double? use, double limit, string unit)
    {
        for (int decimals = 1; ; decimals++)
        {
            string format = "#,0." + new string('#', decimals);
            string limitText = Amount(limit, unit, format);
            if (use is not double u)
            {
                return (null, limitText);
            }

            string useText = Amount(u, unit, format);
            if (useText != limitText || u == limit || decimals == 4)
            {
                return (useText, limitText);
            }
        }
    }

    /// <summary>A value in its limit's unit, with the thousands separator the findings' sentences use, to the decimals the format gives
    /// (<see cref="Amounts"/> starts at one): "52.5 percent of today's CPUs", "10,240 MB".</summary>
    private static string Amount(double value, string unit, string format) =>
        value.ToString(format, CultureInfo.InvariantCulture) + " " + unit;

    internal static string StateWords(PerfCastHeadroomState state) => state switch
    {
        PerfCastHeadroomState.NoData => "no data",
        PerfCastHeadroomState.ReachedAtToday => "reached today, a current problem",
        PerfCastHeadroomState.ReachedWithGrowth => "reached with growth",
        PerfCastHeadroomState.NotReached => "not reached",
        PerfCastHeadroomState.Quiet => "quiet",
        PerfCastHeadroomState.NoDate => "no date",
        PerfCastHeadroomState.Untested => "untested",
        _ => state.ToString(),
    };

    private void ShowLevelStep(CpuLevelStep? step)
    {
        if (step is null)
        {
            /* With no step shown there is no choice to clear, so none is sent to the next read (#10653). */
            _levelShift = LevelShiftChoice.Unresolved;
            LevelStepPanel.Visibility = Visibility.Collapsed;
            return;
        }

        LevelStepPanel.Visibility = Visibility.Visible;
        LevelStepSentence.Text = step.Sentence;
        _binding = true;
        try
        {
            SinceStepChoice.IsChecked = step.Treatment == LevelShiftChoice.SinceStep;
            ExcludeChoice.IsChecked = step.Treatment == LevelShiftChoice.Exclude;
            KeepBothChoice.IsChecked = step.Treatment == LevelShiftChoice.KeepBoth;
        }
        finally
        {
            _binding = false;
        }
    }

    private void OnThemeChanged(string _) => RedrawChart();

    /// <summary>Draws the last result again in the current theme, with no new read.</summary>
    internal void RedrawChart() => ShowChart(_chartProjection, _chartMessage);

    /// <summary>
    /// The X axis of a chart with a level step: it starts at the later of the step's start and now minus the lookahead's length,
    /// and ends at the lookahead's end, so a step far back cannot squeeze the projection.
    /// </summary>
    internal static (DateTime Start, DateTime End) StepAxisSpan(CpuLevelStep step, IReadOnlyList<CpuProjectionHour> hours)
    {
        DateTime now = hours[0].HourUtc;
        DateTime end = hours[^1].HourUtc.AddHours(1);
        DateTime earliest = now - (end - now);
        return (step.StartUtc > earliest ? step.StartUtc : earliest, end);
    }

    /// <summary>
    /// The zone the chart's axis and level step dates draw in (#10653): the display mode's zone on the shown read's server clock,
    /// never the active server tab's. A read with no clock draws on the viewer machine's.
    /// </summary>
    internal TimeZoneInfo ChartZone() =>
        ViewerTimeHelper.DisplayZoneFor(ViewerTimeHelper.CurrentDisplayMode, _chartClock ?? ViewerTimeHelper.MachineClock());

    /// <summary>The share of the drawn Y range the chart leaves over its highest value.</summary>
    private const double TopMargin = 0.1;

    /// <summary>The chart's legend, a panel outside the plot's data area (#11074), under it or beside it as <see cref="WrappedLegendLayout"/>
    /// places it, so the Y axis starts at 0 and the legend still never covers a low CPU band. Each draw replaces it, as the plot's Clear
    /// leaves its panels.</summary>
    private ScottPlot.IPanel? _legendPanel;

    /// <summary>The lowest and highest values a chart of <paramref name="projection"/> draws: its outer band when the band is measured,
    /// else its projected line, and its limit line. A value that is not finite draws nothing, so it is left out.</summary>
    internal static (double Low, double High) DrawnYRange(CpuProjection projection)
    {
        double limit = projection.Summary.Limit.Value;
        var values = projection.BandMeasured
            ? projection.Hours.SelectMany(h => new[] { h.Lower95, h.Upper95 })
            : projection.Hours.Select(h => h.ProjectedP95);
        var drawn = values.Append(limit).Where(double.IsFinite).ToList();
        return drawn.Count == 0 ? (0d, 0d) : (drawn.Min(), drawn.Max());
    }

    private void ShowChart(CpuProjection? projection, string? message)
    {
        _chartProjection = projection;
        _chartMessage = message;
        _drawnTheme = ThemeManager.CurrentTheme;
        var plot = ProjectionChart.Plot;
        plot.Clear();
        if (projection is null)
        {
            ProjectionChart.Visibility = Visibility.Collapsed;
            PerformanceMonitor.Ui.EmptyState.SetMessage(NoChartMessage, message ?? "");
            NoChartMessage.Visibility = string.IsNullOrEmpty(message) ? Visibility.Collapsed : Visibility.Visible;
            ProjectionChart.Refresh();
            return;
        }

        ProjectionChart.Visibility = Visibility.Visible;
        NoChartMessage.Visibility = Visibility.Collapsed;
        var hours = projection.Hours;
        double[] xs = hours.Select(h => h.HourUtc.ToOADate()).ToArray();
        string lineColor = ChartPalette.SeriesColor("MetricTrend");
        if (projection.BandMeasured)
        {
            var outer = plot.Add.FillY(xs, hours.Select(h => h.Lower95).ToArray(), hours.Select(h => h.Upper95).ToArray());
            outer.FillStyle.Color = ScottPlot.Color.FromHex(lineColor).WithAlpha(0.18);
            outer.LegendText = "95% band";

            /* #10653: a tripped guardrail shows the 95% band only, as the tool's hours carry no lower_80 or upper_80 then. */
            if (!_guardrailTripped)
            {
                var inner = plot.Add.FillY(xs, hours.Select(h => h.Lower80).ToArray(), hours.Select(h => h.Upper80).ToArray());
                inner.FillStyle.Color = ScottPlot.Color.FromHex(lineColor).WithAlpha(0.35);
                inner.LegendText = "80% band";
            }
        }

        var line = plot.Add.Scatter(xs, hours.Select(h => h.ProjectedP95).ToArray());
        line.Color = ScottPlot.Color.FromHex(lineColor);
        line.MarkerSize = 0;
        line.LegendText = "Projected hourly 95th percentile";

        var limit = plot.Add.HorizontalLine(projection.Summary.Limit.Value);
        limit.Color = ScottPlot.Color.FromHex(ChartPalette.SeriesColor("Threshold"));
        limit.LinePattern = ScottPlot.LinePattern.Dashed;
        limit.LegendText = "Limit: " + projection.Summary.Limit.Basis;

        (DateTime Start, DateTime End)? axis = null;
        if (projection.LevelStep is { } step && xs.Length > 0)
        {
            /* The engine's result carries no measured lookback hours, so the part left of now holds only the step. A step that starts
               before the axis start is drawn from the left edge, marked there, and its label gives its start date. An ended step's label
               gives its end date too, and one that ended before the axis start has no width on the axis, so it is marked at the left
               edge only, its label giving both dates (#10653). The dates are on the PerfCast server's clock (ChartZone). */
            var span = StepAxisSpan(step, hours);
            axis = span;
            var zone = ChartZone();
            string Day(DateTime utc) => ViewerTimeHelper.FormatForDisplay(utc, zone, "yyyy-MM-dd");
            bool clipped = step.StartUtc < span.Start;
            DateTime stepEnd = step.EndUtc ?? hours[0].HourUtc;
            DateTime from = clipped ? span.Start : step.StartUtc;
            string label = (clipped ? "Level step, started " + Day(step.StartUtc) : "Level step")
                + (step.EndUtc is { } endedUtc ? ", ended " + Day(endedUtc) : "");
            string stepColor = ChartPalette.SeriesColor("Threshold");
            if (stepEnd > from)
            {
                var stepSpan = plot.Add.HorizontalSpan(from.ToOADate(), stepEnd.ToOADate());
                stepSpan.FillStyle.Color = ScottPlot.Color.FromHex(stepColor).WithAlpha(0.15);
                stepSpan.LegendText = label;
                if (clipped)
                {
                    var edge = plot.Add.VerticalLine(span.Start.ToOADate());
                    edge.Color = ScottPlot.Color.FromHex(stepColor);
                    edge.LinePattern = ScottPlot.LinePattern.Dotted;
                }
            }
            else
            {
                var edge = plot.Add.VerticalLine(from.ToOADate());
                edge.Color = ScottPlot.Color.FromHex(stepColor);
                edge.LinePattern = ScottPlot.LinePattern.Dotted;
                edge.LegendText = label;
            }
        }

        plot.Title("CPU projection, percent of today's CPUs");
        plot.Axes.DateTimeTicksBottomUtc(() => ViewerTimeHelper.DisplayZoneFor(ViewerTimeHelper.CurrentDisplayMode, _chartClock ?? ViewerTimeHelper.MachineClock()));
        if (_legendPanel is not null)
        {
            plot.Axes.Remove(_legendPanel);
        }

        var legendPanel = plot.ShowLegend(ScottPlot.Edge.Bottom);
        _legendPanel = legendPanel;
        plot.Layout.LayoutEngine = new WrappedLegendLayout(legendPanel);
        ChartStyle.ApplyThemeToChart(ProjectionChart);

        /* The legend sits on the figure's own background outside the plot, as the other tabs' legends under a chart do. */
        plot.Legend.BackgroundColor = ScottPlot.Colors.Transparent;
        plot.Legend.OutlineColor = ScottPlot.Colors.Transparent;
        plot.Legend.ShadowColor = ScottPlot.Colors.Transparent;

        /* Every draw scales to its own plottables, so a step axis from an earlier draw never stays on a draw without a step. The Y axis
           starts at 0, as a share of CPUs does, and holds the highest drawn value (the outer band when measured, else the projected line,
           and the limit line) with TopMargin of its range over it. The legend is outside the data area, so it covers no band (#11074). */
        plot.Axes.AutoScale();
        var (_, high) = DrawnYRange(projection);
        double rangeY = high > 0 ? high : 1d;
        plot.Axes.SetLimitsY(0, rangeY + rangeY * TopMargin);
        if (axis is { } x)
        {
            plot.Axes.SetLimitsX(x.Start.ToOADate(), x.End.ToOADate());
        }

        ProjectionChart.Refresh();
    }

    private async void LevelStepChoice_Checked(object sender, RoutedEventArgs e)
    {
        /* A hidden panel belongs to a read no longer shown (a lookback change hides it until the new read shows), so its choice is never
           sent (#10653). */
        if (_binding || LevelStepPanel.Visibility != Visibility.Visible) return;

        _levelShift = sender == SinceStepChoice ? LevelShiftChoice.SinceStep
            : sender == ExcludeChoice ? LevelShiftChoice.Exclude
            : LevelShiftChoice.KeepBoth;
        MarkPreviousAnswer(PreviousAnswerRunningText);
        await LoadProjectionAsync();
    }

    private async void Picker_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (_binding) return;

        if (sender == ServerComboBox)
        {
            /* A level step belongs to one server's history, so another server starts unresolved, and none of the last server's result
               stays under the new server's name while its read runs or after it fails (#10653). */
            _levelShift = LevelShiftChoice.Unresolved;
            ClearView();
        }
        else if (sender == LookbackComboBox)
        {
            /* A level step is found in the lookback, so another lookback starts unresolved, and the last read's step controls are hidden
               until the new read shows (ShowLevelStep with no step does both), so a click while it runs cannot cancel it and send the
               old step's choice for the new window (#10653). */
            ShowLevelStep(null);
        }

        /* The applied multiplier belongs to the last read's projection, so any picker change hides it until the new read shows, and a
           read that fails or does not return never leaves it beside a picker it no longer matches (#11074). The answer still on screen is
           marked as the previous read's until the new read shows (#11087). */
        ShowAppliedMultiplier(projection: null);
        MarkPreviousAnswer(text: PreviousAnswerRunningText);
        await LoadProjectionAsync();
    }

    /// <summary>The shell status a cleared view gives while its new read runs (#10653), in place of the last read's refreshed line.</summary>
    internal const string LoadingStatus = "perfcast: loading";

    /// <summary>Clears the shown result, its refreshed stamp and the shell's refreshed line (#10653), for a server change or a fallback
    /// server.</summary>
    private void ClearView()
    {
        Show(null);
        ShowChart(null, null);
        LastRefreshedIndicator.Text = "";
        StatusChanged?.Invoke(LoadingStatus);
    }

    private async void RefreshButton_Click(object sender, RoutedEventArgs e) => await RefreshAsync();

    /// <summary>One picker item: the value and the words shown.</summary>
    internal sealed record PickerChoice<T>(T Value, string Text)
    {
        public override string ToString() => Text;
    }
}
