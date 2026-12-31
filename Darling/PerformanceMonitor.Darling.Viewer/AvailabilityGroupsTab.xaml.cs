/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Collections.ObjectModel;
using System.Linq;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The fleet Availability Groups tab (#991), twin of the web AG page, self-loading like <see cref="JobHistoryTab"/>
/// (<c>Initialize</c>, then <c>RefreshAgAsync</c> on activation and timer).
///
/// <para>Hidden until the store has AG rows. The shell owns the reveal through <see cref="HasAvailabilityGroups"/>, and the tab
/// renders an empty state if shown with no rows.</para>
/// </summary>
public partial class AvailabilityGroupsTab : UserControl
{
    private ViewerDataService? _dataService;

    /// <summary>The newest load, running or ended.</summary>
    private Task? _running;

    /// <summary>The load that starts when the running one ends, null when none waits.</summary>
    private Task? _waiting;

    /// <summary>The one long-lived card collection AgCards is ever bound to (#4238) — a refresh reconciles this
    /// in place through <see cref="AgTopology.Reconcile{TItem,TKey}"/> rather than replacing it, so an unchanged
    /// AG's realized container survives the refresh.</summary>
    private readonly ObservableCollection<AgTopologyCard> _cards = new();

    /// <summary>The last render's fingerprint (<see cref="AgTopology.ComputeDigest"/>). A refresh whose rows hash
    /// the same skips reconciling and re-binding entirely — the common case, since the AG collectors run far
    /// less often than the shell's 30 s refresh timer.</summary>
    private int? _lastDigest;

    /// <summary>Raised with a short status message on load outcomes so the shell can show it.</summary>
    public event Action<string>? StatusChanged;

    /// <summary>True once a load has seen at least one AG — the shell's cue to reveal the tab.</summary>
    public bool HasAvailabilityGroups { get; private set; }

    public AvailabilityGroupsTab()
    {
        InitializeComponent();
        AgCards.ItemsSource = _cards;
        _boundTheme = ThemeManager.CurrentTheme;
        Loaded += (_, _) =>
        {
            ThemeManager.ThemeChanged += OnThemeChanged;
            if (_boundTheme != ThemeManager.CurrentTheme)
            {
                BindCardsAgain();
            }
        };
        Unloaded += (_, _) => ThemeManager.ThemeChanged -= OnThemeChanged;
    }

    /// <summary>The theme the cards were last bound under.</summary>
    private string _boundTheme;

    private void OnThemeChanged(string _) => BindCardsAgain();

    /// <summary>#8221: a card's severity brushes are read from the theme when it is bound (<see cref="SeverityBrushConverter"/>), so a
    /// theme change binds the cards again; the collection and its cards are the same ones.</summary>
    private void BindCardsAgain()
    {
        _boundTheme = ThemeManager.CurrentTheme;
        AgCards.ItemsSource = null;
        AgCards.ItemsSource = _cards;
    }

    /// <summary>Wires the data service. Nothing is read until the first refresh.</summary>
    public void Initialize(ViewerDataService dataService)
    {
        _dataService = dataService;
    }

    /// <summary>Reloads the fleet's AG topology (the shell calls this when the tab becomes visible / on the timer).</summary>
    public Task RefreshAgAsync() => LoadAsync();

    /* The first open's clock (see ViewerFirstOpen): the shell starts it when the tab becomes visible. */
    private readonly ViewerFirstOpen _firstOpen = new();

    /// <summary>True once the shell has made the tab visible.</summary>
    private bool _shown;

    /// <summary>Where a slow load's line goes; null is the Viewer log's "SlowLoad" source. A test swaps it to read the line.</summary>
    internal Action<string>? SlowLoadSink { get; set; }

    /// <summary>The tab's slow-load threshold. A test lowers it to read a line without a slow store.</summary>
    internal int FirstOpenSlowThresholdMs { get => _firstOpen.SlowThresholdMs; set => _firstOpen.SlowThresholdMs = value; }

    /// <summary>The shell calls this when it makes the tab visible, so a wait behind another tab's refresh counts in a slow first open's line.</summary>
    internal void BeginFirstOpen()
    {
        _shown = true;
        _firstOpen.Begin();
    }

    /// <summary>The shell calls this when the fleet lane starts the tab's refresh.</summary>
    internal void FirstOpenRefreshStarted() => _firstOpen.RefreshStarted();

    private async void RefreshButton_Click(object sender, RoutedEventArgs e) => await LoadAsync();

    /// <summary>One load at a time. A load asked for while another runs waits for it and then reads again, with the wait on its own clock. At most one
    /// load waits: it reads after every request that joins it, so quick clicks on Refresh cost one more load and not one each.</summary>
    private Task LoadAsync()
    {
        if (_dataService is not { } dataService)
        {
            return Task.CompletedTask;
        }

        /* The shell asks the hidden tab on every timer tick, only to see whether the fleet has groups: the running load answers that. */
        if (!_shown && _running is { IsCompleted: false } hidden)
        {
            return hidden;
        }

        if (_waiting is { } waiting)
        {
            return waiting;
        }

        /* The shell loads the hidden tab once at startup. That load leaves the first-open clock for the reader's own open. */
        var timer = (_shown ? _firstOpen.Take() : null) ?? new ViewerLoadTimer(_firstOpen.SlowThresholdMs);
        return _running is { IsCompleted: false } running
            ? _waiting = LoadAfterAsync(running, dataService, timer)
            : _running = LoadOnceAsync(dataService, timer);
    }

    private async Task LoadAfterAsync(Task running, ViewerDataService dataService, ViewerLoadTimer timer)
    {
        var asked = timer.ElapsedMs;
        await running;
        timer.BookPhaseEndingNow("waited for the load already running", asked);
        _running = LoadOnceAsync(dataService, timer);
        _waiting = null;
        await _running;
    }

    /// <summary>Reads the groups and the distributed links side by side and binds both. Reports its own failures and never throws.</summary>
    private async Task LoadOnceAsync(ViewerDataService dataService, ViewerLoadTimer timer)
    {
        var links = Task.CompletedTask;
        try
        {
            /* Lazy: a store with no groups and no links reads no server list. */
            var names = new Lazy<Task<List<DarlingServer>>>(() => ViewerServerTab.Timed(timer, "server names read", dataService.GetServersAsync()));
            var groupsRead = ViewerServerTab.Timed(timer, "availability groups read", dataService.GetAvailabilityGroupsAsync(() => names.Value));
            links = LoadDagLinksAsync(dataService, timer, () => names.Value);
            var groups = await groupsRead;

            /* The links' failure line comes before the cards' line, which is the one that stays in the status bar. */
            await links;

            /* Same rows as the last render — skip reconciling and re-binding 40+ cards entirely, rather than
               walking them to discover that nothing would change on screen (#4238). */
            var digest = AgTopology.ComputeDigest(groups);
            if (_lastDigest == digest)
            {
                /* Nothing to rebind; the line stands again, so a failure reported since the last render does not outlive the read that recovered. */
                StatusChanged?.Invoke(StatusLine(groups.Count));
            }
            else
            {
                _lastDigest = digest;
                timer.Step("show the cards", () => Render(groups));
            }

            /* Also with unchanged rows: cards bound while the tab was hidden are laid out when it is first shown. */
            await timer.SettleLayoutAsync(Dispatcher);
        }
        catch (Exception ex)
        {
            /* A failed read must not blank a tab that was showing good data a moment ago; report and leave it. */
            /* #9365: one warning line in the Viewer log naming the tab and the read, and plain words in the status bar, never the driver's text.
               Built before the wait for the links, so its time is the failed read's own. */
            var failure = ViewerRefreshFailure.Report("Availability Groups", timer, ex);
            await links;
            StatusChanged?.Invoke(failure);
        }
        finally
        {
            timer.FinishAndLog("Availability Groups", SlowLoadSink);
        }
    }

    /// <summary>The distributed AG links (#12342). A failed read leaves the grid as it was and reports in plain words, and never blanks the cards.</summary>
    private async Task LoadDagLinksAsync(ViewerDataService dataService, ViewerLoadTimer timer, Func<Task<List<DarlingServer>>> servers)
    {
        try
        {
            var links = await ViewerServerTab.Timed(timer, "distributed availability groups read", dataService.GetDagLinksAsync(servers));
            timer.Step("show the distributed links", () => RenderDagLinks(links));
        }
        catch (Exception ex)
        {
            StatusChanged?.Invoke(ViewerRefreshFailure.Report("Distributed availability groups", timer, ex));
        }
    }

    /// <summary>The links last bound, and the fingerprint they were bound under (<see cref="DagLinkTopology.ComputeDigest"/>).</summary>
    private int? _lastDagDigest;

    /// <summary>Binds the distributed AG grid and shows or hides its section. <c>internal</c> so a test drives it with constructed links.
    /// A fleet with no link collapses the section: a distributed AG is rare, and a permanently empty grid is noise.</summary>
    internal void RenderDagLinks(List<DagLinkView> links)
    {
        DagSection.Visibility = links.Count == 0 ? Visibility.Collapsed : Visibility.Visible;
        DagSummaryText.Text = DagLinkTopology.BuildSummary(links);

        var digest = DagLinkTopology.ComputeDigest(links);
        if (_lastDagDigest == digest)
        {
            return;
        }

        _lastDagDigest = digest;
        DagGrid.ItemsSource = links;
    }

    /// <summary>Applies a freshly read topology to the tab. <c>internal</c> so tests can drive it directly with
    /// constructed card lists, the same way <see cref="BuildSummary"/> already is (#4238) — bypassing the store
    /// read lets the refresh-in-place pins run without a live server.</summary>
    internal void Render(List<AgTopologyCard> groups)
    {
        HasAvailabilityGroups = groups.Count > 0;

        /* Reconciled in place, keyed by (reporting server, AG): an unchanged AG keeps its card instance (and so
           its realized WPF container); only a topology change adds or removes one (#4238). */
        AgTopology.Reconcile(_cards, groups, AgTopology.CardKey, static (existing, updated) => existing.UpdateFrom(updated));

        EmptyState.Visibility = groups.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
        AgCards.Visibility = groups.Count == 0 ? Visibility.Collapsed : Visibility.Visible;
        SummaryText.Text = BuildSummary(groups);

        StatusChanged?.Invoke(StatusLine(groups.Count));
    }

    /// <summary>The tab's status line for a loaded topology: the summary, or that none was observed.</summary>
    private string StatusLine(int groupCount) => groupCount == 0
        ? "No Availability Groups observed."
        : $"Availability Groups: {SummaryText.Text}";

    /// <summary>
    /// The counts, and why there are two of them: an AG whose replicas are all monitored produces one CARD per
    /// monitored replica, so "views" and "groups" legitimately differ and a reader seeing the same AG name twice
    /// needs that said out loud rather than inferred.
    /// </summary>
    internal static string BuildSummary(IReadOnlyList<AgTopologyCard> groups)
    {
        if (groups.Count == 0)
        {
            return "none observed";
        }

        /* Counted by the shared projection so Lite's header and this one cannot drift apart. */
        var (distinctAgs, servers, views) = AgTopology.Counts(groups);

        return $"{distinctAgs} group{(distinctAgs == 1 ? "" : "s")}, {servers} reporting server{(servers == 1 ? "" : "s")}, {views} view{(views == 1 ? "" : "s")}";
    }
}
