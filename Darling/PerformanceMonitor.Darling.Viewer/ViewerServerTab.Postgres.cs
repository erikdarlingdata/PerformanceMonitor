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
using Npgsql;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The PostgreSQL inner tabs (#2530): which tab set a server gets, what each tab loads, and the grid projections.
/// Grids bind projections, not reader records, because -1 is the store's not-applicable sentinel, some values are
/// NULL for "cannot tell", and timestamps are naive UTC (<see cref="ViewerTimeHelper.ForDisplay"/>).
/// </summary>
public partial class ViewerServerTab
{
    /// <summary>Row limit for the PostgreSQL grids: a WPF DataGrid realising tens of thousands of rows hangs the UI thread.</summary>
    private const int PgGridRowLimit = 200;

    /// <summary>#8919: reads this PostgreSQL server's recorded time zone and applies it. The shared clock refresh calls it only for a PostgreSQL tab.</summary>
    private async Task RefreshPgServerClockAsync()
    {
        var (pgClock, zoneName) = await _dataService.GetPgServerClockAsync(_server.ServerId);
        ApplyPgServerClock(pgClock, zoneName);
    }

    /// <summary>
    /// #8919: applies the time zone a PostgreSQL target's <c>pg_server_config</c> snapshot records (<paramref name="zoneName"/>).
    /// With none recorded, Server Time reads UTC and the time display box says so.
    /// </summary>
    internal void ApplyPgServerClock(ServerClock? clock, string? zoneName)
    {
        _serverClock = clock ?? ServerClock.Utc;
        TimeDisplayModeBox.ToolTip = clock is null
            ? "How timestamps are displayed. This server's time zone is not recorded, so Server Time shows UTC."
            : $"How timestamps are displayed. Server Time is this server's own time zone ({zoneName}).";
    }

    /// <summary>
    /// Picks the engine's tab set in the constructor (#2530), and again when <see cref="UpdateServer"/> learns the engine (#13530). Only a positive PostgreSQL claim switches:
    /// <see cref="DarlingServer.IsPostgres"/> is false for an unknown or never-connected server, which keeps the SQL Server tabs.
    /// </summary>
    private void ApplyEngineTabSet()
    {
        ShowEngineBadge();

        if (!_server.IsPostgres)
        {
            /* The landing tab is selected here, as the PostgreSQL branch below selects its own. A TabControl reports no selection (-1)
               until its template is applied and its containers are generated, and a first refresh that reaches the load before the
               first layout pass (every read before it answered from a cache) would read that -1 as the tab to load. */
            InnerTabs.SelectedIndex = OverviewInnerTabIndex;
            return;
        }

        /* Collapse the SQL Server run and reveal the PostgreSQL one. Visibility rather than removal, so
           both sets keep their fixed indices: LoadInnerTabAsync dispatches on SelectedIndex and every
           drill-down in the viewer navigates by one of the index constants above. */
        for (var i = 0; i < InnerTabs.Items.Count; i++)
        {
            if (InnerTabs.Items[i] is TabItem item)
            {
                item.Visibility = ViewerPostgresTabs.Owns(i) ? Visibility.Visible : Visibility.Collapsed;
            }
        }

        /* A collapsed TabItem can still be the SELECTED one — WPF hides the header and shows the content
           anyway — so the selection has to move explicitly. Index 0 (the SQL Server Overview lanes) would
           otherwise be what a PostgreSQL server opens on. */
        InnerTabs.SelectedIndex = ViewerPostgresTabs.FirstInnerTabIndex;

        /* The per-server database filter drives the SQL Server database-scoped reads and nothing else. On a
           PostgreSQL server it would sit there offering to filter views that never consult it, which is a
           worse answer than not offering. */
        DatabaseFilterButton.Visibility = Visibility.Collapsed;

        /* IsPostgres is only true for a token the describer recognises, so the description has words here by
           construction; the coalesce is the compiler's, not a state this can reach. */
        PgEngineBanner.Text = $"{_server.DisplayName} runs {_server.EngineDescription ?? "PostgreSQL"}.";

        /* Looked up by ID, never by position: the registry's order is the STRIP order and is free to change,
           while these assignments are about which tab gets which framing. Indexing by position would
           have put the Storage note above the Activity grids the first time someone reordered. */
        PerformanceMonitor.Ui.EmptyState.SetMessage(PgActivityNote, ViewerPostgresTabs.NoteFor("activity"));
        PerformanceMonitor.Ui.EmptyState.SetMessage(PgStorageNote, ViewerPostgresTabs.NoteFor("storage"));
    }

    private void ShowEngineBadge()
    {
        if (_server.EngineDescription is { } engine)
        {
            ServerEngineText.Text = engine;
            ServerEngineBadge.Visibility = Visibility.Visible;
        }
    }

    // ─────────────────────────────────────────────────────────────────────────────────────────────
    // Empty-state prose
    // ─────────────────────────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// How often a collector runs on this server: its schedule override, else the shipped default, from the cached
    /// <see cref="_scheduleOverrides"/>. <paramref name="fallbackMinutes"/> covers an unknown or non-recurring collector.
    /// </summary>
    private async Task<int> EffectiveCollectorMinutesAsync(string collectorName, int fallbackMinutes)
    {
        var overrides = await _scheduleOverrides.GetAsync();
        var interval = ViewerTimeRangeWindow.SampleIntervalFor(collectorName, _server.ServerId, overrides);
        return interval is { } span ? (int)span.TotalMinutes : fallbackMinutes;
    }

    /// <summary>
    /// What an empty panel says: an engine gap (nothing to do), a healthy zero (nothing wrong) or missing data
    /// (something to chase). Empty for a panel with rows.
    /// </summary>
    private string PanelNote(string collectorName, int rowCount, string healthyEmptyText)
    {
        var gap = PgCollectorGap(collectorName, rowCount);

        return EmptyNote(gap, _pgOffline, rowCount, healthyEmptyText);
    }

    /// <summary>
    /// #7410: <see cref="PanelNote"/> for a panel whose empty state has a long explanation. <paramref name="shortText"/> is the plain sentence
    /// the panel shows; <paramref name="fullText"/> is the explanation that used to be the panel's whole note, kept one hover away.
    /// </summary>
    private PanelNoteText PanelNoteParts(string collectorName, int rowCount, string shortText, string fullText, ClearedRows? cleared = null)
    {
        var gap = PgCollectorGap(collectorName, rowCount + (cleared?.Count ?? 0));

        return EmptyNoteParts(gap, _pgOffline, rowCount, shortText, fullText, cleared);
    }

    /// <summary>The note a panel shows (<see cref="Text"/>) and the longer explanation behind a hover (<see cref="Detail"/>, null when there is none).</summary>
    internal readonly record struct PanelNoteText(string Text, string? Detail);

    /// <summary>
    /// The pure half of <see cref="PanelNoteParts"/>: <see cref="EmptyNote"/>'s rules, with the healthy sentence split into
    /// a short line and its explanation. The detail is dropped when it adds nothing.
    /// </summary>
    internal static PanelNoteText EmptyNoteParts(
        string? gap, bool offline, int rowCount, string shortText, string fullText, ClearedRows? cleared = null)
    {
        /* #7878, #7910: the grid lists current rows only, so rows that cleared or were dropped earlier in the window are counted here
           instead. With none current, the healthy sentence ("nothing in this window") would be false, so the panel says what the newest
           capture holds and how many earlier ones it left out. An engine gap and an offline server keep their own sentences. */
        if (cleared is { Count: > 0 } && gap is null && !(offline && rowCount == 0))
        {
            return new PanelNoteText(rowCount == 0 ? cleared.Value.NothingNow + " " + cleared.Value.Sentence : cleared.Value.Sentence, null);
        }

        var text = EmptyNote(gap, offline, rowCount, shortText);
        var healthy = gap is null && rowCount == 0 && !(offline && shortText.Length > 0);
        return healthy && fullText.Length > 0 && fullText != text ? new PanelNoteText(text, fullText) : new PanelNoteText(text, null);
    }

    /// <summary>
    /// Rows left out because they are not in the collector's newest capture (#7878, #7910). <see cref="NothingNow"/> is
    /// shown when no current row is left, and <see cref="AtLeast"/> marks a count read from a full page.
    /// </summary>
    internal readonly record struct ClearedRows(int Count, string Noun, string NothingNow, bool AtLeast = false, string? Dropped = null)
    {
        /// <summary>The names in <see cref="Dropped"/> when the caller has them, else the count, as the note says it.</summary>
        internal string Sentence => Dropped is not null
            ? $"{Dropped} {CountText.WasOrWere(Count)} present earlier in this window and {(Count == 1 ? "has" : "have")} been dropped since."
            : $"{(AtLeast ? "At least " : string.Empty)}{Count} {Noun}{(Count == 1 ? string.Empty : "s")} from earlier in this window "
            + $"{(Count == 1 && !AtLeast ? "is" : "are")} not in the newest capture, so {(Count == 1 && !AtLeast ? "it is" : "they are")} not listed here.";

        internal static ClearedRows Xmin(int count) => new(count, "xmin holder", "Nothing holds the xmin horizon back in the newest capture.");

        internal static ClearedRows Autovacuum(int count, bool atLeast = false) =>
            new(count, "table", "No table reports an autovacuum backlog in the newest capture.", atLeast);

        internal static ClearedRows Wraparound(int count) => new(count, "database", "No per-database freeze headroom was collected in the newest capture.");

        internal static ClearedRows Slot(int count) => new(count, "replication slot", "The newest capture has no replication slots.");

        /// <summary>The dropped slots by name, as get_pg_replication_slots names them (#13259).</summary>
        internal static ClearedRows Slot(IReadOnlyList<string> dropped) => Slot(dropped.Count) with { Dropped = CountText.Names(dropped) };
    }

    /// <summary>Shows a note on a panel's TextBlock: the short line, and the full explanation as its tooltip (cleared when there is none).</summary>
    private static void ShowNote(TextBlock block, PanelNoteText note, string suffix = "")
    {
        PerformanceMonitor.Ui.EmptyState.SetShortened(block, note.Text + suffix, note.Detail);
    }

    /// <summary>The note with the failed read beside it (#13452), unless it already gives that reason.</summary>
    internal static PanelNoteText WithFailedRun(PanelNoteText note, CollectorWatchReader.FailedRun? run, Func<DateTime, string> formatTime)
    {
        if (run is null || (run.Reason is { } said && $"{note.Text} {note.Detail}".Contains(said, StringComparison.Ordinal)))
        {
            return note;
        }

        var why = run.Reason ?? $"The run ended as {(run.Status.Length == 0 ? "an unknown status" : run.Status)}. The collection log names the failure.";
        return new PanelNoteText($"{note.Text} A read failed at {formatTime(run.AtUtc)}, so events can be missing.".TrimStart(), $"{note.Detail} {why}".TrimStart());
    }

    /// <summary>The words a panel with no rows shows when the shared Overview card calls this server Offline (#6155).</summary>
    internal const string OfflineEmptyText =
        "This server is offline, so an empty panel may be missing data, not a healthy answer.";

    /// <summary>The words of an offline server's panel whose collector has no run in the range (#13529).</summary>
    internal const string OfflineNotMeasuredText = "This server is offline, and nothing was measured in this range.";

    /// <summary>
    /// The pure half of <see cref="PanelNote"/>. An engine gap speaks first. An offline server's empty panel says it may be
    /// missing data, not the healthy sentence (#6155).
    /// </summary>
    internal static string EmptyNote(string? gap, bool offline, int rowCount, string healthyEmptyText)
    {
        if (gap is not null)
        {
            return gap;
        }

        if (rowCount > 0)
        {
            return string.Empty;
        }

        return offline && healthyEmptyText.Length > 0 ? OfflineEmptyText : healthyEmptyText;
    }

    /// <summary>True when the Overview card's rule (<see cref="ServerSummaryItem.ClassifyFreshness(DateTime?, DateTime?, DateTime)"/>)
    /// calls this server Offline; read before each PostgreSQL tab loads, and false when the read fails.</summary>
    private bool _pgOffline;

    /// <summary>
    /// #8913: optional extensions the newest census shows as absent, so a panel reports the engine limit, not a setup step.
    /// Null until read or when the read fails.
    /// </summary>
    private System.Collections.Generic.IReadOnlyCollection<string>? _extensionsNotOffered;

    /// <summary>#12296: the Aurora or RDS only collectors that have a run on record for this server, each with its newest run. Null until read.</summary>
    private System.Collections.Generic.Dictionary<string, DateTime>? _rdsEndpointRan;

    private async Task RefreshPgOfflineAsync(ViewerLoadTimer? timer = null)
    {
        if (MonitoredEngineKind.IsAurora(_server.EngineKind))
        {
            var notOffered = await ExplainOrAsync(
                Timed(timer, "PostgreSQL extensions not offered read", _dataService.GetExtensionsNotOfferedAsync(_server.ServerId)), _extensionsNotOffered, "Extensions not offered");
            _extensionsNotOffered = notOffered;
        }

        /* #12033: the stored role, read with each PostgreSQL tab load because a failover moves it, so a read replica's writer-only panels say so. */
        (_postgresIsInRecovery, _collectorAddresses) = await Timed(timer, "PostgreSQL role read", ReadPostgresGateFactsAsync());

        /* #12296: a stock-kind server is self-hosted or RDS and only the collectors' run record says which, so the Aurora or RDS only collectors are read
           with each tab load. A failed read leaves it null, which makes no claim. */
        try
        {
            _rdsEndpointRan = await Timed(timer, "PostgreSQL RDS endpoint collector runs read", _dataService.GetPostgresRdsEndpointRunsAsync(_server.ServerId, _server.EngineKind));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _rdsEndpointRan = null;
        }

        try
        {
            var freshness = await Timed(timer, "server collection state read", _dataService.GetServerCollectionStateAsync());
            var found = freshness.TryGetValue(_server.ServerId, out var state);
            _pgOffline = ServerSummaryItem.ClassifyFreshness(
                found ? state.LastCollectionUtc : null,
                _server.RegisteredAt, DateTime.UtcNow, _server.ConnectDownSince, found ? state.Attempted : _server.Attempted) == ServerFreshness.Offline;
        }
        catch
        {
            _pgOffline = false;
        }
    }

    /// <summary>True when a panel's collector cannot run here whatever the server's role — used to skip the read entirely rather than
    /// spend a round trip proving a permanent gap is still permanent. The role is not asked (#12033): a failover moves it, so a panel
    /// whose collector the role alone gates off still reads, and <see cref="PgCollectorGap"/> says the role only when nothing is stored.</summary>
    private bool PgCollectorIsGatedOff(string collectorName) => PgCollectorEngineGap(collectorName) is not null;

    /// <summary>The sentence for a collector this target can never run: the engine's gap, else (#8918) the PostgreSQL version's, else null.
    /// The server's role is left out (#12033).</summary>
    private string? PgCollectorEngineGap(string collectorName) =>
        GooglePostgresCloudGap.Message(_server.DisplayName, _server.EngineKind, collectorName)
        ?? (_server.IsHorizonDb ? CollectorEngineCapability.HorizonDbServerLogGapMessage(_server.DisplayName, collectorName) : null)
        ?? CollectorEngineCapability.NotCollectedMessage(
            _server.DisplayName, _server.EngineEdition, _server.EngineKind, collectorName, _server.AwsRdsKind, _extensionsNotOffered)
        ?? ViewerDataService.PostgresVersionGap(_server, collectorName);

    /// <summary>#12033: the sentence for a collector only the stored role gates off (a read replica), or null when the role does not, or when an
    /// engine or version gap already speaks (<see cref="PgCollectorEngineGap"/>). #13526: an Aurora or RDS only collector with no run on record is
    /// here too, because the log can be shorter than the stored rows.</summary>
    private string? PgCollectorReplicaGap(string collectorName) =>
        PgCollectorEngineGap(collectorName) is null
            ? ViewerDataService.RdsEndpointGap(_server, collectorName, _rdsEndpointRan?.Keys) ?? CollectorEngineCapability.NotCollectedMessage(
                _server.DisplayName, _server.EngineEdition, _server.EngineKind, collectorName, _server.AwsRdsKind, _extensionsNotOffered,
                postgresIsInRecovery: _postgresIsInRecovery)
            : null;

    /// <summary>The sentence a panel with <paramref name="storedRows"/> rows says about its collector: an engine or version gap always, the read
    /// replica sentence only when the panel has no rows (#12033).</summary>
    private string? PgCollectorGap(string collectorName, int storedRows) =>
        PanelGap(PgCollectorEngineGap(collectorName), PgCollectorReplicaGap(collectorName), storedRows);

    /// <summary>
    /// #12033: the gap a panel states. An engine or version gap is permanent and speaks first. The role is not: a failover moves it, and
    /// rows stored while the server was a writer stay true, so the replica sentence is the empty-state note and never hides rows.
    /// </summary>
    internal static string? PanelGap(string? engineGap, string? replicaGap, int storedRows) =>
        engineGap ?? (storedRows == 0 ? replicaGap : null);

    // ─────────────────────────────────────────────────────────────────────────────────────────────
    // Tab loaders
    // ─────────────────────────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// Overview: every PostgreSQL collector for this server, driven by the catalog so a gated-off collector, which writes
    /// no <c>collection_log</c> row, still shows with its explanation.
    /// </summary>
    private async Task LoadPgOverviewAsync(ViewerLoadTimer? timer = null)
    {
        var (startUtc, endUtc) = GetWindowUtc();
        var collectors = ViewerPostgresTabs.PostgresCollectors();

        /* Two sections share this note: each load starts from the tab's own words, so a failure does not outlive it. */
        ShowNote(PgOverviewNote, new PanelNoteText(ViewerPostgresTabs.NoteFor("overview"), null));
        PgOverviewNote.Visibility = PgOverviewNote.Text.Length > 0 ? Visibility.Visible : Visibility.Collapsed;

        await RunPgSectionsAsync(
        [
            Section("collector health", PgOverviewNote, () => LoadPgCollectorHealthAsync(collectors, startUtc, endUtc, timer), PgCollectorHealthGrid),
            Section("collection caveats", PgOverviewNote, () => LoadPgCollectionCaveatsAsync(timer), PgCollectionCaveatsGrid),
            Section("extensions", PgExtensionsNote, () => LoadPgExtensionsAsync(startUtc, endUtc, timer), PgExtensionsGrid, PgExtensionCensusGrid),
            Section("configuration changes", PgConfigChangesNote, () => LoadPgConfigChangesAsync(startUtc, endUtc, timer), PgConfigChangesGrid),
            Section("schema changes", PgSchemaChangesNote, () => LoadPgSchemaChangesAsync(startUtc, endUtc, timer), PgSchemaChangesGrid),
            Section("security checks", PgSecurityChecksNote, () => LoadPgSecurityChecksAsync(timer), PgSecurityChecksGrid),
            Section("configuration audit", PgConfigAuditNote, () => LoadPgConfigAuditAsync(timer), PgConfigAuditGrid),
            Section("server configuration", PgServerConfigNote, () => LoadPgServerConfigAsync(timer), PgServerConfigGrid),
            Section("logging audit", PgLoggingAuditNote, () => LoadPgLoggingAuditAsync(timer), PgLoggingAuditGrid),
            Section("CPU utilization", PgCpuNote, () => LoadPgCpuUtilizationAsync(startUtc, endUtc, timer), PgCpuGrid),
            Section("host statistics", PgHostStatsNote, () => LoadPgHostStatsAsync(startUtc, endUtc, timer), PgHostStatsGrid),
        ]);
    }

    private async Task LoadPgCollectorHealthAsync(IReadOnlyList<ICollectorSchemaInfo> collectors, DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer)
    {
        AskAlertReadsOnce();
        var facts = await Timed(timer, "PostgreSQL collector log facts read", _dataService.GetPostgresCollectorLogFactsAsync(
            _server.ServerId, startUtc, endUtc, collectors.Select(c => c.Name).ToList()));

        PgCollectorHealthGrid.ItemsSource =
            ViewerDataService.BuildPostgresCollectorHealth(_server, collectors, facts, _extensionsNotOffered, _postgresIsInRecovery, _rdsEndpointRan?.Keys, _collectorAddresses,
                _rdsEndpointRan?.Where(r => r.Value < endUtc - CollectorEngineCapability.RdsEndpointRunLookback).ToDictionary(r => r.Key, r => r.Value));
    }

    private async Task LoadPgCollectionCaveatsAsync(ViewerLoadTimer? timer)
    {
        /* #3691 part a2: the persisted analysis collection caveats, as on the SQL Server Collection Health tab. */
        var caveats = await ExplainOrAsync<List<CollectionCaveatRow>?>(
            Timed(timer, "collection caveats read", _dataService.GetCollectionCaveatsAsync(_server.ServerId))!, null, "Collection Health analysis caveats");
        ClientStep(timer, "PostgreSQL collection caveats grid build", () => ShowCaveats(PgCollectionCaveatsExpander, PgCollectionCaveatsGrid, caveats));
    }

    /// <summary>
    /// Host CPU, memory, load and data directory free space of a self-hosted server (#12100), from pg_host_stats
    /// (optional system_stats extension). An empty grid says what to run.
    /// </summary>
    private async Task LoadPgHostStatsAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        if (PgCollectorIsGatedOff("pg_host_stats"))
        {
            PgHostStatsGrid.ItemsSource = null;
            PerformanceMonitor.Ui.EmptyState.SetMessage(PgHostStatsNote, PanelNote("pg_host_stats", 0, string.Empty));
            return;
        }

        var rows = await Timed(timer, "PostgreSQL host stats read", _dataService.GetPgHostStatsAsync(_server.ServerId, startUtc, endUtc));

        ClientStep(timer, "PostgreSQL host stats grid build", () => PgHostStatsGrid.ItemsSource = rows);
        var hostMinutes = await Timed(timer, "collector schedule read", EffectiveCollectorMinutesAsync("pg_host_stats", 5));
        PerformanceMonitor.Ui.EmptyState.SetMessage(PgHostStatsNote, PanelNote("pg_host_stats", rows.Count,
            "Needs the system_stats extension: run CREATE EXTENSION system_stats in the collector's database, "
                + "then GRANT monitor_system_stats TO the monitoring login. pg_monitor does not cover it. "
                + $"CPU figures are short samples taken {CollectorCadenceText.Every(hostMinutes)}, with I/O wait counted as idle."));
    }

    /// <summary>
    /// The instance CPU gauge, read from AWS Performance Insights (#2719) or Azure Monitor (#12299), so an empty grid means the ingestor has not run.
    /// </summary>
    private async Task LoadPgCpuUtilizationAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        if (PgCollectorIsGatedOff("pg_cpu_utilization"))
        {
            PgCpuGrid.ItemsSource = null;
            PerformanceMonitor.Ui.EmptyState.SetMessage(PgCpuNote, PanelNote("pg_cpu_utilization", 0, string.Empty));
            PgCpuDataStartBanner.Visibility = Visibility.Collapsed;
            return;
        }

        using var readFanOut = ViewerReadFanOut.Of(2);
        var dataStartTask = Timed(timer, "PostgreSQL cpu utilization data start read", StartPgDataStartProbe("pg_cpu_utilization", startUtc, endUtc));
        var rowsTask = Timed(timer, "PostgreSQL CPU utilization history read", _dataService.GetPgCpuUtilizationHistoryAsync(_server.ServerId, startUtc, endUtc));
        await AwaitReadWatchingProbeAsync(rowsTask, dataStartTask, "PostgreSQL CPU");
        var rows = rowsTask.Result;
        readFanOut.Release();

        ClientStep(timer, "PostgreSQL CPU grid build", () =>
        {
            PgCpuMemoryColumn.Visibility = rows.Any(r => r.MemoryPercent is not null) ? Visibility.Visible : Visibility.Collapsed;
            PgCpuGrid.ItemsSource = rows;
        });
        UpdateTruncationBanner(PgCpuDataStartBanner, await DataStartOrNullAsync(dataStartTask, "PostgreSQL CPU"), startUtc);
        var cpuMinutes = await Timed(timer, "collector schedule read", EffectiveCollectorMinutesAsync("pg_cpu_utilization", 5));
        PerformanceMonitor.Ui.EmptyState.SetMessage(PgCpuNote, await WatchedPanelNoteAsync("pg_cpu_utilization", rows.Count,
            $"This collector samples {(_server.IsAzurePostgres ? "Azure Monitor" : _server.IsGooglePostgres ? "Google Cloud Monitoring" : "AWS Performance Insights")} {CollectorCadenceText.Every(cpuMinutes)}, so a server added "
            + "recently may have nothing here yet."
            + (_server.IsAzurePostgres && !_server.HasAzureResourceId ? " It needs the server's Azure resource id, which is not set."
                : _server.IsGooglePostgres && !_server.HasGoogleResourceName ? " It needs the server's Google resource name, which is not set." : string.Empty), startUtc, endUtc, timer));
    }

    /// <summary>
    /// The extension capability grid (#2545). The note leads with the actionable count (usable, available, not installed);
    /// zero means a platform limit.
    /// </summary>
    private async Task LoadPgExtensionsAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        if (PgCollectorIsGatedOff("pg_extension_availability"))
        {
            PgExtensionsGrid.ItemsSource = null;
            PgExtensionCensusGrid.ItemsSource = null;
            PerformanceMonitor.Ui.EmptyState.SetMessage(PgExtensionCensusNote, string.Empty);
            PerformanceMonitor.Ui.EmptyState.SetMessage(PgExtensionsNote, PanelNote("pg_extension_availability", 0, string.Empty));
            return;
        }

        var panel = await Timed(timer, "PostgreSQL extension panel read", _dataService.GetPgExtensionPanelAsync(_server.ServerId, startUtc, endUtc));
        var rows = panel.Rows;

        ClientStep(timer, "PostgreSQL extensions grid build", () => PgExtensionsGrid.ItemsSource = rows.Select(PgDisplay.Extension).ToList());
        await LoadPgExtensionInstallCensusAsync(startUtc, endUtc, timer);

        var extensionMinutes = await Timed(timer, "collector schedule read", EffectiveCollectorMinutesAsync("pg_extension_availability", 1440));
        PerformanceMonitor.Ui.EmptyState.SetMessage(PgExtensionsNote, PanelNote("pg_extension_availability", rows.Count,
            $"The extension collector runs {CollectorCadenceText.Every(extensionMinutes)}, so a server added in the last "
            + $"{CollectorCadenceText.Span(extensionMinutes)} has nothing here yet.")
            + (rows.Count == 0 ? string.Empty : PgExtensionPanelText.Headline(rows, panel.EntryDatabase)));
    }

    /// <summary>Fills the Extension Install Census under the Extensions grid: one row per extension created anywhere on the server,
    /// from the same shared read as the web's <c>install_census</c>. The scalars-only row a server with no stored rows produces
    /// carries the denominators and is left out of the grid, as in the web.</summary>
    private async Task LoadPgExtensionInstallCensusAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        var census = await Timed(timer, "PostgreSQL extension install census read", _dataService.GetPgExtensionInstallCensusAsync(_server.ServerId, startUtc, endUtc));
        var rows = census.Where(r => r.ExtensionName is not null).Select(PgExtensionCensusGridRow.From).ToList();
        ClientStep(timer, "PostgreSQL extension census grid build", () => PgExtensionCensusGrid.ItemsSource = rows);
        PerformanceMonitor.Ui.EmptyState.SetMessage(PgExtensionCensusNote, rows.Count == 0
            ? PanelNote("pg_extension_availability", 0, "Extensions: nothing is created on this server beyond what PostgreSQL installs itself, or the inventory has not been collected yet.")
            : $"Extensions: {CountText.Plural(rows.Count, "extension")} created on this server, counted across all {CountText.Plural(census[0].DatabasesTotal, "database")}.");
    }

    /// <summary>
    /// Parameters that differ between consecutive snapshots in the window (#6387), the same read as
    /// <c>get_pg_server_config_changes</c>. One row past the cap is fetched to tell "exactly full" from "more".
    /// </summary>
    private async Task LoadPgConfigChangesAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        if (PgCollectorIsGatedOff("pg_server_config"))
        {
            PgConfigChangesGrid.ItemsSource = null;
            ShowNote(PgConfigChangesNote, PanelNoteParts("pg_server_config", 0, string.Empty, string.Empty));
            PgConfigChangesDataStartBanner.Visibility = Visibility.Collapsed;
            return;
        }

        /* #4966: where this grid's data starts. The diff compares consecutive snapshots, so a window that begins before the
           store's coverage reads "no change" when it is "not collected yet"; the probe says which. */
        using var readFanOut = ViewerReadFanOut.Of(2);
        var dataStartTask = Timed(timer, "PostgreSQL server config data start read", StartPgDataStartProbe("pg_server_config", startUtc, endUtc));
        var fetchedTask = Timed(timer, "PostgreSQL server config changes read", _dataService.GetPgServerConfigChangesAsync(
            _server.ServerId, startUtc, endUtc, ViewerDataService.PgConfigChangesRowCap + 1));
        await AwaitReadWatchingProbeAsync(fetchedTask, dataStartTask, "PostgreSQL Configuration Changes");
        var fetched = fetchedTask.Result;
        readFanOut.Release();

        var (rows, truncated, bannerRowCap) = TrimConfigChanges(fetched);

        ClientStep(timer, "PostgreSQL config changes grid build", () => PgConfigChangesGrid.ItemsSource = rows.Select(PgDisplay.ConfigChange).ToList());
        await ShowEventDataStartAsync(PgConfigChangesDataStartBanner, dataStartTask, "PostgreSQL Configuration Changes", startUtc,
            rows.Select(r => (DateTime?)r.ChangedAtUtc), bannerRowCap);
        var watched = await PgWatchedAsync("pg_server_config", rows.Count, startUtc, endUtc, timer);

        var configMinutes = await Timed(timer, "collector schedule read", EffectiveCollectorMinutesAsync("pg_server_config", 60));
        var (configShort, configFull) = PgRangeNote(watched,
            "No setting changed value in this window.",
            "No configuration parameter changed value in this window. This compares consecutive snapshots, so an "
            + "unchanged server is legitimately empty here: it is a finding, not missing data.");
        ShowNote(PgConfigChangesNote, PanelNoteParts("pg_server_config", rows.Count, configShort, configFull),
            rows.Count == 0
                ? string.Empty
                : $"Newest first. The collector runs {CollectorCadenceText.Every(configMinutes)}, so a change happened in the {CollectorCadenceText.Span(configMinutes)} before it was seen."
                  + (truncated
                      ? $"  Showing the newest {ViewerDataService.PgConfigChangesRowCap}; narrow the window to see the rest."
                      : string.Empty));
    }

    /// <summary>The configuration audit, the rows <c>audit_config</c> serves. Takes no window.</summary>
    private async Task LoadPgConfigAuditAsync(ViewerLoadTimer? timer = null)
    {
        var rows = await Timed(timer, "PostgreSQL configuration audit read", _dataService.GetPgConfigAuditAsync(
            _server.ServerId, _server.DisplayName, MonitoredEngineKind.IsAurora(_server.EngineKind)));
        /* An empty audit of a stored snapshot is an answer; without a snapshot nothing was audited. */
        var note = "No configuration settings to audit.";
        if (rows.Count == 0
            && await Timed(timer, "PostgreSQL configuration snapshot read", _dataService.GetPgLoggingAuditAsync(_server.ServerId)) is null)
        {
            var minutes = await Timed(timer, "collector schedule read", EffectiveCollectorMinutesAsync("pg_server_config", 60));
            note = PanelNote("pg_server_config", 0,
                $"No configuration has been collected yet. The configuration collector runs {CollectorCadenceText.Every(minutes)}.");
        }

        ClientStep(timer, "PostgreSQL configuration audit grid build", () => ShowPgConfigAudit(rows, note));
    }

    private const string BufferUsageSetupText = "Nothing recorded. This panel needs the pg_buffercache extension, see Extensions on the Overview tab.";

    /// <summary>The empty buffer pool panel (#13761): the setup step only when the runs were refused for it, else the range's own answer.</summary>
    internal static string BufferUsageEmptyText(WatchVerdict? watched, bool endsInThePast) =>
        !endsInThePast && PgSetupIsMissing(watched)
            ? BufferUsageSetupText
            : PgRangeNote(watched, "No buffer pool contents recorded in this window.", string.Empty).Short;

    /// <summary>The PostgreSQL Configuration Audit grid, with its one sentence when the audit has no row.</summary>
    internal void ShowPgConfigAudit(List<PgConfigRecommendation> rows, string emptyNote = "No configuration settings to audit.")
    {
        PgConfigAuditGrid.ItemsSource = rows;
        PerformanceMonitor.Ui.EmptyState.SetMessage(PgConfigAuditNote, rows.Count == 0 ? emptyNote : string.Empty);
    }

    /// <summary>
    /// Trims the one-past-cap read (#6387). <c>BannerRowCap</c> is set only when truncated, because
    /// <see cref="ViewerEventDataStart.ReadHitCap"/> (<c>count &gt;= cap</c>) would flag a complete grid holding exactly the cap.
    /// </summary>
    internal static (List<DarlingPgServerConfigReader.PgConfigChangeRow> Rows, bool Truncated, int? BannerRowCap) TrimConfigChanges(
        List<DarlingPgServerConfigReader.PgConfigChangeRow> fetched)
    {
        var truncated = fetched.Count > ViewerDataService.PgConfigChangesRowCap;
        var rows = truncated ? fetched.Take(ViewerDataService.PgConfigChangesRowCap).ToList() : fetched;
        return (rows, truncated, truncated ? (int?)ViewerDataService.PgConfigChangesRowCap : null);
    }

    /// <summary>
    /// #12809: the schema changes seen in the window, the stored log <c>get_schema_changes</c> reads. One row past the cap is fetched
    /// to tell "exactly full" from "more". The log has a row only for a change, so its data starts at the first baseline.
    /// </summary>
    private async Task LoadPgSchemaChangesAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        if (PgCollectorIsGatedOff("pg_schema_changes"))
        {
            PgSchemaChangesGrid.ItemsSource = null;
            ShowNote(PgSchemaChangesNote, PanelNoteParts("pg_schema_changes", 0, string.Empty, string.Empty));
            PgSchemaChangesDataStartBanner.Visibility = Visibility.Collapsed;
            return;
        }

        using var readFanOut = ViewerReadFanOut.Of(2);
        var coverageTask = ExplainOrAsync<DarlingPgSchemaChangesReader.PgSchemaCoverage?>(
            Timed(timer, "PostgreSQL schema changes coverage read", _dataService.GetPgSchemaChangesCoverageAsync(_server.ServerId, startUtc, endUtc))!, null, "PostgreSQL Schema Changes coverage");
        var fetchedTask = Timed(timer, "PostgreSQL schema changes read", _dataService.GetPgSchemaChangesAsync(
            _server.ServerId, startUtc, endUtc, ViewerDataService.PgSchemaChangesRowCap + 1));
        await Task.WhenAll(coverageTask, fetchedTask);
        var coverage = coverageTask.Result;
        var fetched = fetchedTask.Result;
        readFanOut.Release();

        var (rows, truncated, bannerRowCap) = TrimSchemaChanges(fetched);

        ClientStep(timer, "PostgreSQL schema changes grid build", () => PgSchemaChangesGrid.ItemsSource = rows.Select(PgDisplay.SchemaChange).ToList());
        await ShowEventDataStartAsync(PgSchemaChangesDataStartBanner, Task.FromResult(coverage?.SinceUtc), "PostgreSQL Schema Changes", startUtc,
            rows.Select(r => (DateTime?)r.DetectedAt), bannerRowCap);

        var empty = SchemaChangesEmptyText(coverage, _server.DisplayName);
        var (emptyShort, emptyFull) = coverage is { Captured: true }
            ? PgRangeNote(await PgWatchedAsync("pg_schema_changes", rows.Count, startUtc, endUtc, timer), empty.Text, empty.Detail ?? empty.Text)
            : (empty.Text, empty.Text);
        var note = rows.Count > 0 && coverage is null or { Unread.Count: > 0 } ? empty : PanelNoteParts("pg_schema_changes", rows.Count, emptyShort, emptyFull);
        ShowNote(PgSchemaChangesNote, note,
            truncated ? (note.Text.Length > 0 ? " " : string.Empty) + $"Showing the newest {ViewerDataService.PgSchemaChangesRowCap}; narrow the window to see the rest." : string.Empty);
    }

    /// <summary>#12809: what an empty Schema Changes grid says. A server or a database that no pass has read is not "no change".
    /// The tooltip names every part that was not read, and the note names the first two.</summary>
    internal static PanelNoteText SchemaChangesEmptyText(DarlingPgSchemaChangesReader.PgSchemaCoverage? coverage, string serverName) =>
        coverage is null ? new("Which databases were read is not known, so changes can be missing here.", null)
        : !coverage.Captured ? new($"The schema of {serverName} has not been collected yet.", null)
        : coverage.Unread.Count == 0 ? new("No schema change in this window.", null)
        : new(DarlingPgSchemaChangesReader.UnreadNote(coverage.Unread, 2), DarlingPgSchemaChangesReader.UnreadNote(coverage.Unread));

    /// <summary>Trims the one-past-cap read (#12809), as <see cref="TrimConfigChanges"/> does.</summary>
    internal static (List<DarlingPgSchemaChangesReader.PgSchemaChangeRow> Rows, bool Truncated, int? BannerRowCap) TrimSchemaChanges(
        List<DarlingPgSchemaChangesReader.PgSchemaChangeRow> fetched)
    {
        var truncated = fetched.Count > ViewerDataService.PgSchemaChangesRowCap;
        var rows = truncated ? fetched.Take(ViewerDataService.PgSchemaChangesRowCap).ToList() : fetched;
        return (rows, truncated, truncated ? (int?)ViewerDataService.PgSchemaChangesRowCap : null);
    }

    /// <summary>#12816: the current security checks, not windowed. A store that does not have the table yet leaves the grid empty.</summary>
    private async Task LoadPgSecurityChecksAsync(ViewerLoadTimer? timer = null)
    {
        if (PgCollectorIsGatedOff("pg_security_checks"))
        {
            PgSecurityChecksGrid.ItemsSource = null;
            PerformanceMonitor.Ui.EmptyState.SetMessage(PgSecurityChecksNote, PanelNote("pg_security_checks", 0, string.Empty));
            return;
        }

        IReadOnlyList<DarlingPgSecurityChecksReader.PgSecurityCheckRow> rows;
        try
        {
            rows = await Timed(timer, "PostgreSQL security checks read", _dataService.GetPgSecurityChecksAsync(_server.ServerId));
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedTable)
        {
            PgSecurityChecksGrid.ItemsSource = null;
            PerformanceMonitor.Ui.EmptyState.SetMessage(PgSecurityChecksNote, "Update the collector service to see security checks.");
            return;
        }

        ClientStep(timer, "PostgreSQL security checks grid build", () => PgSecurityChecksGrid.ItemsSource = rows.Select(PgDisplay.SecurityCheck).ToList());
        if (rows.Count > 0)
        {
            var notRead = await Timed(timer, "PostgreSQL security checks databases read", _dataService.GetPgSecurityNotReadAsync(_server.ServerId));
            var (lastStatus, lastError, lastAt) = await Timed(timer, "PostgreSQL security checks last run read", _dataService.GetLatestCollectorOutcomeAsync(_server.ServerId, "pg_security_checks"));
            var note = SecurityChecksNote(notRead, PgSecurityCheckText.LastRunFailedNote(lastStatus, lastError, lastAt, rows.Max(r => r.CapturedAt)));
            ShowNote(PgSecurityChecksNote, new PanelNoteText(note.Short, note.Full));
            return;
        }

        var (status, error, at) = await Timed(timer, "PostgreSQL security checks last run read", _dataService.GetLatestCollectorOutcomeAsync(_server.ServerId, "pg_security_checks"));
        var (shortText, fullText) = SecurityChecksEmptyText(_server.DisplayName, status, error, at);
        ShowNote(PgSecurityChecksNote, PanelNoteParts("pg_security_checks", 0, shortText, fullText));
    }

    /// <summary>What a Security grid with rows says: a failed last run first, then the databases the newest run did not read.</summary>
    internal static (string Short, string? Full) SecurityChecksNote(IReadOnlyList<string> notRead, (string Short, string Full)? lastRunFailed)
    {
        var names = PgSecurityCheckText.NotReadShort(notRead);
        var allNames = PgSecurityCheckText.NotReadFull(notRead);
        return lastRunFailed is { } failed
            ? ((failed.Short + " " + names).TrimEnd(), (failed.Full + " " + allNames).TrimEnd())
            : (names, notRead.Count == 0 ? null : allNames);
    }

    /// <summary>#12816: what an empty Security grid says, from the last logged run. A null status is no run.</summary>
    internal static (string Short, string Full) SecurityChecksEmptyText(string serverName, string? status, string? error, DateTime? atUtc) =>
        status is null ? (PgSecurityCheckText.NoRunYet, PgSecurityCheckText.NoRunYet)
        : status == "SUCCESS" ? ("The last security check stored no rows.", PgSecurityCheckText.LastRunDetail(status, error, atUtc))
        : (PgSecurityCheckText.LastRunFailed,
            CollectorOutcomeNote(serverName, "pg_security_checks", status, error, atUtc) ?? PgSecurityCheckText.LastRunDetail(status, error, atUtc));

    /// <summary>
    /// The logging-settings audit (#6387), the same judgment as <c>get_pg_logging_audit</c>. Takes no window.
    /// </summary>
    private async Task LoadPgLoggingAuditAsync(ViewerLoadTimer? timer = null)
    {
        if (PgCollectorIsGatedOff("pg_server_config"))
        {
            PgLoggingAuditGrid.ItemsSource = null;
            PerformanceMonitor.Ui.EmptyState.SetMessage(PgLoggingAuditNote, PanelNote("pg_server_config", 0, string.Empty));
            return;
        }

        var audit = await Timed(timer, "PostgreSQL logging audit read", _dataService.GetPgLoggingAuditAsync(_server.ServerId));
        if (audit is null)
        {
            PgLoggingAuditGrid.ItemsSource = null;
            var auditMinutes = await Timed(timer, "collector schedule read", EffectiveCollectorMinutesAsync("pg_server_config", 60));
            PerformanceMonitor.Ui.EmptyState.SetMessage(PgLoggingAuditNote,
                $"No configuration snapshot to audit. The configuration collector runs {CollectorCadenceText.Every(auditMinutes)}, so a server registered in the last "
                + $"{CollectorCadenceText.Span(auditMinutes)} has not reached its first collection. This is the absence of evidence, not a verdict about "
                + "the server's logging.");
            return;
        }

        ClientStep(timer, "PostgreSQL logging audit grid build", () => PgLoggingAuditGrid.ItemsSource = audit.Facets.Select(PgDisplay.LoggingAudit).ToList());

        var off = audit.Facets.Where(f => f.Verdict == DarlingPgLoggingAudit.Off).Select(f => f.Setting).ToList();
        var unknown = audit.Facets.Where(f => f.Verdict == DarlingPgLoggingAudit.Unknown).Select(f => f.Setting).ToList();
        var instrumented = audit.Facets.Count(f => f.Verdict == DarlingPgLoggingAudit.Instrumented);
        var partial = audit.Facets.Count(f => f.Verdict == DarlingPgLoggingAudit.Partial);
        /* A note shows its first sentence only, so the counts are one sentence and the names are its tooltip. */
        var counts =
            $"As of {PgDisplay.SnapshotTime(audit.CapturedAt)}, {CountText.Plural(instrumented, "setting")} {(instrumented == 1 ? "writes" : "write")} every line "
            + $"{(instrumented == 1 ? "it" : "they")} can, {partial} {(partial == 1 ? "is" : "are")} filtered by a threshold, "
            + $"{off.Count} {(off.Count == 1 ? "is" : "are")} off and {unknown.Count} {(unknown.Count == 1 ? "is" : "are")} not in the snapshot.";
        var names = new List<string>();
        if (off.Count > 0)
        {
            names.Add("Off: " + string.Join(", ", off) + ".");
        }

        if (unknown.Count > 0)
        {
            names.Add("Not in the snapshot: " + string.Join(", ", unknown) + ".");
        }

        ShowNote(PgLoggingAuditNote, new PanelNoteText(counts, names.Count == 0 ? null : string.Join("\n", names)));
    }

    /// <summary>
    /// Double-click opens the deadlock's wait graph (#6387), the same read as <c>get_pg_deadlock_detail</c>.
    /// </summary>
    private async void PgDeadlocksGrid_MouseDoubleClick(object sender, System.Windows.Input.MouseButtonEventArgs e)
    {
        if (!DataGridRowHit.IsOnRow(e.OriginalSource) || PgDeadlocksGrid.SelectedItem is not DarlingPgDeadlockReader.PgDeadlockRow row)
        {
            return;
        }

        var timer = new ViewerLoadTimer();
        var listed = PgDeadlocksGrid.ItemsSource;
        try
        {
            var detail = await Timed(timer, "deadlock graph read", _dataService.GetPgDeadlockDetailAsync(_server.ServerId, row.DeadlockHash));
            var owner = Window.GetWindow(this);
            if (owner.IsGone())
            {
                return;
            }

            var text = detail.Count == 0
                ? "No wait graph is stored for this deadlock any more: a report can age out of retention while its row is still on screen."
                : $"Deadlock at {PgDisplay.SnapshotTime(detail[0].OccurredAtUtc)}, victim PID {detail[0].VictimPid}, "
                  + $"{CountText.Plural(detail[0].ParticipantCount, "session")}\n\n{detail[0].GraphText}";

            var window = new Window
            {
                Title = "PostgreSQL deadlock graph",
                Owner = owner,
                Width = 900,
                Height = 600,
                WindowStartupLocation = WindowStartupLocation.CenterOwner,
                Content = new TextBox
                {
                    Text = text,
                    IsReadOnly = true,
                    TextWrapping = TextWrapping.Wrap,
                    FontFamily = new System.Windows.Media.FontFamily("Consolas"),
                    VerticalScrollBarVisibility = ScrollBarVisibility.Auto,
                    HorizontalScrollBarVisibility = ScrollBarVisibility.Auto,
                    Margin = new Thickness(8),
                },
            };
            window.Show();
        }
        catch (Exception) when (PgDeadlocksGrid.ItemsSource != listed)
        {
            /* The note belongs to the newer list. */
        }
        catch (Exception ex)
        {
            /* #9365: one warning line in the Viewer log naming the tab and the read, and plain words in place of the driver's text. */
            PerformanceMonitor.Ui.EmptyState.SetMessage(PgDeadlocksNote, ViewerRefreshFailure.Report($"{_server.DisplayName}: Deadlocks", timer, ex, hasRange: true));
        }
    }

    /// <summary>
    /// The server's configuration (#2658). Not scoped to the toolbar window: the collector is hourly, so a short window
    /// would read as "no configuration". The note leads with pending_restart, a changed value not yet in effect.
    /// </summary>
    private async Task LoadPgServerConfigAsync(ViewerLoadTimer? timer = null)
    {
        if (PgCollectorIsGatedOff("pg_server_config"))
        {
            PgServerConfigGrid.ItemsSource = null;
            PerformanceMonitor.Ui.EmptyState.SetMessage(PgServerConfigNote, PanelNote("pg_server_config", 0, string.Empty));
            return;
        }

        var rows = await Timed(timer, "PostgreSQL server config read", _dataService.GetPgServerConfigAsync(_server.ServerId));

        /* Non-default only in the grid: several hundred parameters sorted alphabetically is a dump, and the
           ones somebody chose are the answer. The full set stays one MCP call away for anyone who wants it. */
        var chosen = rows.Where(r => !r.IsDefault).ToList();
        ClientStep(timer, "PostgreSQL server config grid build", () => PgServerConfigGrid.ItemsSource = chosen.Select(PgDisplay.ServerConfig).ToList());

        var pendingRestart = rows.Where(r => r.PendingRestart).Select(r => r.Name).ToList();

        PerformanceMonitor.Ui.EmptyState.SetMessage(PgServerConfigNote, (PgDisplay.ServerConfigNote(chosen.Count, pendingRestart) + " " + PanelNote("pg_server_config", chosen.Count,
            "This collector runs hourly, so a server added in the last hour has nothing here yet.")).Trim());
    }

    /// <summary>The Blocking sub-tab of <c>PgActivitySubTabs</c> (its first).</summary>
    private const int PgBlockingSubTabIndex = 0;

    /// <summary>The Query Shapes sub-tab of <c>PgActivitySubTabs</c> (its third, after Blocking and Locks).</summary>
    private const int PgQueryShapesSubTabIndex = 2;

    /// <summary>
    /// #6134: a recommendation's deep link on PostgreSQL. Switches tabs under <see cref="_suppressDrillDownAutoRefresh"/>
    /// so the tab-switch refresh does not race the targeted read, as <see cref="DeepLinkToIncidentAsync"/> does.
    /// </summary>
    internal async Task DeepLinkToPgActivityAsync(RecommendationLinkTarget target, DateTime fromUtc, DateTime toUtc)
    {
        SetToolbarWindowUtc(fromUtc, toUtc);
        _suppressDrillDownAutoRefresh = true;
        try
        {
            InnerTabs.SelectedIndex = PgActivityInnerTabIndex;
            PgActivitySubTabs.SelectedIndex = target == RecommendationLinkTarget.PgBlocking
                ? PgBlockingSubTabIndex
                : PgQueryShapesSubTabIndex;
            if (target == RecommendationLinkTarget.PgBlocking)
            {
                /* The chains grid is the target and is at the top of a page that keeps its scroll position. */
                PgBlockingScroll.ScrollToTop();
            }
        }
        finally
        {
            _suppressDrillDownAutoRefresh = false;
        }

        ShowPickedChoice();
        /* This server's clock, so the picker draws the held window in the tab's display zone. */
        await RefreshServerClockAsync();
        ApplyServerClockToHelper();
        RefreshRangePicker();

        _loadPass?.Cancel();
        await LoadPgActivityInPassAsync();
    }

    private BackgroundCancelSource? _pgActivityPass;

    /// <summary>An Activity load that no tab refresh started. A newer range or a newer load cancels it, and then it draws nothing more (#13525).</summary>
    private async Task LoadPgActivityInPassAsync()
    {
        _pgActivityPass?.Cancel();
        using var pass = new BackgroundCancelSource();
        _pgActivityPass = pass;
        ViewerReadScope.Enter(pass.Token);
        try
        {
            await LoadPgActivityAsync();
            if (!pass.IsCancellationRequested) FirstPaint.Resolve(PgActivityTab.Content as DependencyObject);
        }
        catch (Exception) when (pass.IsCancellationRequested)
        {
            /* The newer load owns the panels. */
        }
        finally
        {
            if (_pgActivityPass == pass)
            {
                _pgActivityPass = null;
            }
        }
    }

    /// <summary>Activity: blocking and query shapes. One load reads every section, so switching sub-tabs needs no second load.</summary>
    private async Task LoadPgActivityAsync(ViewerLoadTimer? timer = null)
    {
        var (startUtc, endUtc) = GetWindowUtc();

        /* #12941: each section draws when its own reads end. A section's number is its reads in flight at once, and the runner keeps their sum
           within the read limit. */
        var byStatement = PgTopByStatementCheckBox.IsChecked == true;
        var topReads = byStatement ? 4 : 3;
        await RunPgSectionsAsync(
        [
            Section("blocking", PgBlockingNote, 4, () => LoadPgBlockingSectionAsync(startUtc, endUtc, timer), PgBlockingChainsGrid, PgBlockingCyclesGrid),
            Section("databases", PgDatabasesNote, 2, () => LoadPgDatabasesSectionAsync(startUtc, endUtc, timer), PgDatabaseStatsGrid),
            Section("top queries", PgStatementsNote, topReads, () => LoadPgTopQueriesSectionAsync(startUtc, endUtc, byStatement, timer),
                PgTopQueriesGrid, PgTopFingerprintsGrid),
            Section("lock statistics", PgLockStatsNote, 2, () => LoadPgLockStatsAsync(startUtc, endUtc, timer), PgLockStatsGrid),
            Section("functions", PgFunctionStatsNote, 3, () => LoadPgFunctionStatsAsync(startUtc, endUtc, timer), PgFunctionStatsGrid),
            Section("kernel statistics", PgKernelStatsNote, 2, () => LoadPgKernelStatsAsync(startUtc, endUtc, timer), PgKernelStatsGrid),
            Section("captured plans", PgCapturedPlansNote, 2, () => LoadPgPlanCaptureAsync(startUtc, endUtc, timer), PgCapturedPlansGrid),
            Section("deadlocks", PgDeadlocksNote, 2, () => LoadPgDeadlocksAsync(startUtc, endUtc, timer), PgDeadlocksGrid),
            Section("log summary", PgLogSummaryNote, 1, () => LoadPgLogSummaryAsync(startUtc, endUtc, timer), PgLogSummaryGrid),
            Section("log events", PgLogEventsNote, 2, () => LoadPgLogEventsAsync(startUtc, endUtc, timer), PgLogEventsGrid),
            Section("instance events", PgInstanceEventsNote, () => LoadPgInstanceEventsAsync(startUtc, endUtc, timer), PgInstanceEventsGrid),
            TrendSection("database trend", PgDatabaseTrendNote, PgDatabaseTrendHost, 1, () => LoadPgDatabaseTrendAsync(startUtc, endUtc, timer)),
            TrendSection("query duration trend", PgQueryDurationTrendNote, PgQueryDurationTrendHost, 1, () => LoadPgQueryDurationTrendAsync(startUtc, endUtc, timer)),
            .. PgConnectionSections(startUtc, endUtc, timer),
            .. PgBouncerSections(startUtc, endUtc, timer),
        ]);
    }

    private async Task LoadPgBlockingSectionAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer)
    {
        /* Three reads and the data-start probe (#4966): priced together. */
        using var readFanOut = ViewerReadFanOut.Of(4);

        var countsTask = ExplainOrAsync<DarlingPgBlockingReader.PgBlockingCaptureCounts?>(
            Timed(timer, "PostgreSQL blocking capture counts read", _dataService.GetPgBlockingCaptureCountsAsync(_server.ServerId, startUtc, endUtc))!, null, "PostgreSQL Blocking capture counts");
        var chainsTask = Timed(timer, "PostgreSQL blocking chains read", _dataService.GetPgBlockingChainsAsync(_server.ServerId, startUtc, endUtc, PgGridRowLimit));
        var cyclesTask = Timed(timer, "PostgreSQL blocking cycles read", _dataService.GetPgBlockingCyclesAsync(_server.ServerId, startUtc, endUtc, PgGridRowLimit));

        /* #4966: where the grids' table starts. The chains and cycles read one table and share one banner. Kept OUT of the WhenAll, so a probe
           that throws costs only its banner. */
        var blockingStartTask = PgCollectorIsGatedOff("pg_blocking") ? Task.FromResult<DateTime?>(null) : Timed(timer, "PostgreSQL blocking data start read", StartPgDataStartProbe("pg_blocking", startUtc, endUtc));

        /* #5022: a join that throws skips the banner step, so the probe is watched. */
        await AwaitReadWatchingProbeAsync(Task.WhenAll(countsTask, chainsTask, cyclesTask), blockingStartTask, "PostgreSQL Blocking");

        /* Released here rather than at the closing brace: nothing after this contends with these reads. */
        readFanOut.Release();
        ViewerReadScope.Current.ThrowIfCancellationRequested(); // an answer for a range no longer shown is not drawn

        var counts = countsTask.Result;
        var chains = chainsTask.Result;
        var cycles = cyclesTask.Result;

        ClientStep(timer, "PostgreSQL blocking chains grid build", () => PgBlockingChainsGrid.ItemsSource = chains.Select(PgDisplay.Chain).ToList());
        ClientStep(timer, "PostgreSQL blocking cycles grid build", () => PgBlockingCyclesGrid.ItemsSource = cycles.Select(PgDisplay.Cycle).ToList());
        PgBlockingCyclesExpander.Visibility = cycles.Count > 0 ? Visibility.Visible : Visibility.Collapsed;

        /* The denominator, always — not only when the grid is empty. "Three chains" means something
           different in a window of 60 captures than in a window of 4, and the edge table cannot tell an
           absent capture from a capture that found nothing: both are an absence of rows. This is the whole
           reason the read carries capture counts from collection_log. */
        PerformanceMonitor.Ui.EmptyState.SetMessage(PgBlockingNote, PgCollectorIsGatedOff("pg_blocking")
            ? PanelNote("pg_blocking", 0, string.Empty)
            : BlockingCapturesNote(counts, chains.Count == 0 && cycles.Count == 0));

        UpdateTruncationBanner(PgBlockingDataStartBanner, await DataStartOrNullAsync(blockingStartTask, "PostgreSQL Blocking"), startUtc);
    }

    /// <summary>What the blocking grids' note says of the captures. Null counts mean their read failed (#13660).</summary>
    internal static string BlockingCapturesNote(DarlingPgBlockingReader.PgBlockingCaptureCounts? counts, bool gridsEmpty) =>
        counts is null
            ? "How many captures ran is not known, because that read failed."
              + (gridsEmpty ? " This grid being empty says nothing about whether anything blocked." : "")
            : counts.CapturesTotal == 0
                ? "No blocking capture ran for this server in this window, so this grid being empty says "
                  + "nothing about whether anything blocked. Check the Overview tab for the pg_blocking "
                  + "collector's status."
                : $"{counts.CapturesWithBlocking:N0} of {counts.CapturesTotal:N0} captures in this window "
                  + $"saw blocking{(gridsEmpty ? ", and none of them produced a chain or a cycle in view" : "")}."
                  + " Blocking is sampled, so read chain counts against the number of samples.";

    private async Task LoadPgDatabasesSectionAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer)
    {
        using var readFanOut = ViewerReadFanOut.Of(2);

        var databasesTask = Timed(timer, "PostgreSQL database stats read", _dataService.GetPgDatabaseStatsAsync(_server.ServerId, startUtc, endUtc, PgGridRowLimit));
        var databasesStartTask = Timed(timer, "PostgreSQL database stats data start read", StartPgDataStartProbe("pg_database_stats", startUtc, endUtc));

        await AwaitReadWatchingProbeAsync(databasesTask, databasesStartTask, "PostgreSQL Database Stats");

        readFanOut.Release();
        ViewerReadScope.Current.ThrowIfCancellationRequested();

        ClientStep(timer, "PostgreSQL database stats grid build", () => PgDatabaseStatsGrid.ItemsSource = databasesTask.Result.Select(PgDisplay.Database).ToList());
        PerformanceMonitor.Ui.EmptyState.SetMessage(PgDatabasesNote, await WatchedPanelNoteAsync("pg_database_stats", databasesTask.Result.Count,
            "No database counter moved in this window.", startUtc, endUtc, timer));

        UpdateTruncationBanner(PgDatabasesDataStartBanner, await DataStartOrNullAsync(databasesStartTask, "PostgreSQL Database Stats"), startUtc);
    }

    /// <summary>The eviction caveat. Null means its read failed, which names no cause on the server (#13660).</summary>
    internal static string? EvictionNote(DarlingPgStatementReader.PgEvictionInfo? evictions) =>
        evictions is null ? "Eviction count unknown: its read failed." : PgStatementEvictionNote.Build(evictions);

    private async Task LoadPgTopQueriesSectionAsync(DateTime startUtc, DateTime endUtc, bool byStatement, ViewerLoadTimer? timer)
    {
        /* The statements and evictions reads, the fingerprints read when the box is ticked, and the data-start probe (#4966). */
        using var readFanOut = ViewerReadFanOut.Of(byStatement ? 4 : 3);

        /* #12278: pg_statement_stats applies to every PostgreSQL target since #2625, so this is false on stock
           PostgreSQL too and the read runs wherever pg_stat_statements is installed. When the collector's own
           gate is on, the read is skipped and the panel carries the capability sentence instead: skipped rather
           than run-and-discarded, because the answer cannot change between now and the query returning. */
        var statementsGatedOff = PgCollectorIsGatedOff("pg_statement_stats");
        /* #12201: the Top Waits read feeds the per-query grid, which the ticked box hides, so it runs only while that grid is shown. */
        var statementsTask = statementsGatedOff
            ? Task.FromResult(new ViewerDataService.PgTopQueriesRead(new List<DarlingPgStatementReader.PgStatementRow>(), null))
            : _dataService.GetPgTopQueriesAsync(_server.ServerId, startUtc, endUtc, withWaits: !byStatement, timer);

        var fingerprintsTask = byStatement && !statementsGatedOff
            ? Timed(timer, "PostgreSQL top statements by fingerprint read", _dataService.GetPgTopFingerprintsAsync(_server.ServerId, startUtc, endUtc, PgGridRowLimit))
            : Task.FromResult(new DarlingPgStatementReader.PgFingerprintGroupPage(new List<DarlingPgStatementReader.PgFingerprintGroupRow>(), 0, 0));

        /* #4677: the eviction inputs behind the caveat under the statement grid. Not read when the collector is
           gated off: there are no statements to qualify. */
        var evictionsTask = statementsGatedOff
            ? Task.FromResult<DarlingPgStatementReader.PgEvictionInfo?>(null)
            : ExplainOrAsync<DarlingPgStatementReader.PgEvictionInfo?>(
                Timed(timer, "PostgreSQL statement evictions read", _dataService.GetPgStatementEvictionsAsync(_server.ServerId, startUtc, endUtc))!, null, "PostgreSQL statement evictions");

        /* #4966: where the grid's table starts, kept OUT of the WhenAll so a probe that throws costs only its banner. */
        var statementsStartTask = statementsGatedOff ? Task.FromResult<DateTime?>(null) : Timed(timer, "PostgreSQL statement stats data start read", StartPgDataStartProbe("pg_statement_stats", startUtc, endUtc));

        await AwaitReadWatchingProbeAsync(Task.WhenAll(statementsTask, evictionsTask, fingerprintsTask), statementsStartTask, "PostgreSQL Top Queries");

        readFanOut.Release();
        ViewerReadScope.Current.ThrowIfCancellationRequested();
        /* The box changed during the reads: the load that change started draws the other grid. */
        if (byStatement != (PgTopByStatementCheckBox.IsChecked == true))
        {
            return;
        }

        var statementsNote = await WatchedPanelNoteAsync("pg_statement_stats", statementsTask.Result.Rows.Count,
            "No statement accumulated execution time in this window.", startUtc, endUtc, timer);
        /* #12948: the box can change during the judge's read too. */
        if (byStatement != (PgTopByStatementCheckBox.IsChecked == true))
        {
            return;
        }

        ClientStep(timer, "PostgreSQL top queries grid build", () => PgTopQueriesGrid.ItemsSource = statementsTask.Result.Rows.Select(PgDisplay.Statement).ToList());
        KeepRowsRange(PgTopQueriesGrid, startUtc, endUtc);
        PerformanceMonitor.Ui.EmptyState.SetMessage(PgStatementsNote, statementsNote);
        /* #12050: one of the two grids is drawn. The empty note of the grouped one says why when per-query rows exist and none has a fingerprint. */
        PgTopQueriesGrid.Visibility = byStatement ? Visibility.Collapsed : Visibility.Visible;
        PgTopFingerprintsGrid.Visibility = byStatement ? Visibility.Visible : Visibility.Collapsed;
        if (byStatement)
        {
            var fingerprints = fingerprintsTask.Result;
            ClientStep(timer, "PostgreSQL top statements grid build", () => PgTopFingerprintsGrid.ItemsSource = PgDisplay.StatementFingerprints(fingerprints));
            if (PgDisplay.StatementFingerprintEmptyNote(fingerprints, statementsTask.Result.Rows.Count) is { } emptyNote)
            {
                PerformanceMonitor.Ui.EmptyState.SetMessage(PgStatementsNote, emptyNote);
            }
        }
        else
        {
            PgTopFingerprintsGrid.ItemsSource = null;
        }

        /* Same wording as get_pg_top_queries' evictions.note: unknown says so, a counter read as 0 says nothing. */
        if (!statementsGatedOff && EvictionNote(evictionsTask.Result) is { } evictionNote)
        {
            PerformanceMonitor.Ui.EmptyState.AddMessage(PgStatementsNote, evictionNote);
        }

        /* #12055: the per-query grid only, since the grouped one carries no waits. */
        if (!byStatement && PgDisplay.InsightsNotJoinedNote(statementsTask.Result.Waits) is { } insightsNote)
        {
            PerformanceMonitor.Ui.EmptyState.AddMessage(PgStatementsNote, insightsNote);
        }

        UpdateTruncationBanner(PgStatementsDataStartBanner, await DataStartOrNullAsync(statementsStartTask, "PostgreSQL Top Queries"), startUtc);
    }

    /// <summary>
    /// #12050: "By statement" swaps the statement grid between the per-query rows and the rows grouped by statement fingerprint. A change reads the
    /// Activity tab again (the grouped read is the only one that differs). Before the tab has loaded there is nothing to redo.
    /// </summary>
    private async void PgTopByStatementCheckBox_Changed(object sender, RoutedEventArgs e)
    {
        if (!IsLoaded)
        {
            return;
        }

        var clock = System.Diagnostics.Stopwatch.StartNew();
        try
        {
            await LoadPgActivityInPassAsync();
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* #9365: one warning line in the Viewer log naming the tab and the read, and plain words in place of the driver's text. */
            PerformanceMonitor.Ui.EmptyState.SetMessage(PgStatementsNote, ViewerRefreshFailure.Report($"{_server.DisplayName}: PostgreSQL Top Queries", null, clock.ElapsedMilliseconds, ex, hasRange: true));
        }
    }

    private static string AzureServiceNoun(DarlingServer server) =>
        server.IsAzureSql ? "Azure SQL server or managed instance" : server.IsHorizonDb ? "Azure HorizonDB cluster" : "Azure Database for PostgreSQL flexible server";

    /// <summary>The empty Instance Signals note of an Azure server with no resource id stored, whose collector never runs. Null for any other server.</summary>
    internal static PanelNoteText? AzureResourceIdNote(DarlingServer server, int rowCount) =>
        rowCount > 0 || !(server.IsAzurePostgres || server.IsAzureSql) || server.HasAzureResourceId
            ? null
            : new PanelNoteText(
                "No signals: this server's Azure resource id is not set.",
                $"This is an {AzureServiceNoun(server)} with no Azure resource id stored, so its storage, I/O and {(server.IsAzureSql ? "CPU" : "connection")} "
                + "figures are not read from Azure Monitor. Set the Azure resource id on the server's settings and the collector reads them from the next run.");

    /// <summary>The empty Instance Signals or Instance Events note of a Google server with no resource name stored (#13213), whose collector
    /// never runs. Null for any other server.</summary>
    internal static PanelNoteText? GoogleResourceNameNote(DarlingServer server, int rowCount, bool events) =>
        rowCount > 0 || !(server.IsGooglePostgres || server.IsCloudSql) || server.HasGoogleResourceName
            ? null
            : new PanelNoteText(
                $"No {(events ? "events" : "signals")}: this server's Google resource name is not set.",
                (events
                    ? "Its restarts, failovers and changes are not read from the Google Cloud operations list. "
                    : $"Its storage, I/O and {(server.IsCloudSql ? "memory" : "connection")} figures are not read from Google Cloud Monitoring. ")
                + "Set the Google resource name on the server's settings and the collector reads them from the next run.");

    /// <summary>The empty Instance Cluster note of a Google server with no resource name stored. Null for any other server.</summary>
    internal static PanelNoteText? GoogleInstancesNameNote(DarlingServer server, int rowCount) =>
        rowCount > 0 || !(server.IsGooglePostgres || server.IsCloudSql) || server.HasGoogleResourceName
            ? null
            : new PanelNoteText(
                "No instances: this server's Google resource name is not set.",
                "Its instances and maintenance are not read from Google Cloud. "
                + "Set the Google resource name on the server's settings and the collector reads them from the next run.");

    /// <summary>The empty instances note of an Azure SQL server with no resource id stored (#13243). Null for any other server.</summary>
    internal static PanelNoteText? AzureInstancesIdNote(DarlingServer server, int rowCount) =>
        rowCount > 0 || !server.IsAzureSql || server.HasAzureResourceId
            ? null
            : new PanelNoteText(
                "No instances: this server's Azure resource id is not set.",
                "Its databases, or the managed instance, are not read from Azure. "
                + "Set the Azure resource id on the server's settings and the collector reads them from the next run.");

    /// <summary>The empty Deadlocks, Log Events or Captured Plans note of a Google server with no resource name stored (#13228), whose server
    /// log is not read. Null for any other server.</summary>
    internal static PanelNoteText? GoogleLogNote(DarlingServer server, int rowCount) =>
        rowCount > 0 || !server.IsGooglePostgres || server.HasGoogleResourceName
            ? null
            : new PanelNoteText(
                "Not collected: this server's Google resource name is not set.",
                "Its server log is not read from Google Cloud Logging. "
                + "Set the Google resource name on the server's settings and the collector reads it from the next run.");

    /// <summary>The empty Deadlocks, Log Events or Captured Plans note of an Azure flexible server with no resource id stored (#13238), whose
    /// server log is not read. Null for any other server: a HorizonDB cluster has a permanent gap instead.</summary>
    internal static PanelNoteText? AzureLogNote(DarlingServer server, int rowCount) =>
        rowCount > 0 || !server.IsAzurePostgres || server.IsHorizonDb || server.HasAzureResourceId
            ? null
            : new PanelNoteText(
                "Not collected: this server's Azure resource id is not set.",
                "Its server log is not read through Azure. Set the Azure resource id on the server's settings, and set the server parameter "
                + "logfiles.download_enable to on. The collector reads the log from the next run.");

    /// <summary>The note of a server-log panel of a Google or Azure server that lacks its resource name or id, else null.</summary>
    internal static PanelNoteText? CloudLogNote(DarlingServer server, int rowCount) => GoogleLogNote(server, rowCount) ?? AzureLogNote(server, rowCount);

    /// <summary>The empty Instance Events note of an Azure server with no resource id stored, whose collector never runs. Null for any other server.</summary>
    internal static PanelNoteText? AzureEventsIdNote(DarlingServer server, int rowCount) =>
        rowCount > 0 || !(server.IsAzurePostgres || server.IsAzureSql) || server.HasAzureResourceId
            ? null
            : new PanelNoteText(
                "No events: this server's Azure resource id is not set.",
                $"This is an {AzureServiceNoun(server)} with no Azure resource id stored, so its restarts and changes are not read "
                + "from the Azure Activity Log. Set the Azure resource id on the server's settings and the collector reads them from the next run.");

    /// <summary>
    /// AWS control-plane events for an Aurora or RDS instance, the Azure Activity Log of an Azure server or the operations list of a Google one, and the newest CloudWatch metrics (#12056). The collectors
    /// have separate gates, and the metrics show low local storage even when there are no events.
    /// </summary>
    private async Task LoadPgInstanceEventsAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        PgInstanceEventsDataStartBanner.Visibility = Visibility.Collapsed;
        if (PgCollectorIsGatedOff("pg_instance_events"))
        {
            PgInstanceEventsGrid.ItemsSource = null;
            ShowNote(PgInstanceEventsNote, PanelNoteParts("pg_instance_events", 0, string.Empty, string.Empty));
        }
        else
        {
            var page = await Timed(timer, "PostgreSQL instance events read", _dataService.GetPgInstanceEventsAsync(_server.ServerId, startUtc, endUtc, PgGridRowLimit));
            ClientStep(timer, "PostgreSQL instance events grid build", () => PgInstanceEventsGrid.ItemsSource = PgDisplay.InstanceEventRows(page.Rows));

            /* #13345: rows say nothing about the time before the first read. An empty grid has its own sentence. */
            if (page.Rows.Count > 0)
            {
                await ShowEventDataStartAsync(PgInstanceEventsDataStartBanner,
                    Timed(timer, "PostgreSQL instance events data start read", _dataService.GetCloudEventsDataStartAsync(_server.ServerId, isSqlServer: false, startUtc, endUtc)),
                    "PostgreSQL Instance Events", startUtc, page.Rows.Select(r => (DateTime?)r.EventTimeUtc), PgGridRowLimit);
            }

            var (eventsShort, eventsFull) = PgRangeNote(await PgWatchedAsync("pg_instance_events", page.Rows.Count, startUtc, endUtc, timer),
                "No control-plane event was stored in this window.",
                _server.IsAzurePostgres
                    ? "No control-plane event was stored in this window. The Azure Activity Log recorded none, or the collector has not read the window yet. "
                      + "It holds actions on the server, not a restart by the platform or a crash. It needs the Monitoring Reader role."
                    : _server.IsGooglePostgres
                    ? "No control-plane event was stored in this window. The Google Cloud operations list held none, or the collector has not read the window yet. "
                      + "It needs roles/cloudsql.viewer for Cloud SQL or roles/alloydb.viewer for AlloyDB."
                    : "No control-plane event was stored in this window. AWS recorded none, which is the healthy answer, or the collector has not "
                + "read the window yet. A role without rds:DescribeEvents shows as a refused read on the Overview tab, not as an empty list.");
            var partRead = page.Rows.Count > 0
                ? await _dataService.GetEventsPartReadNoteAsync(_server.ServerId, "pg_instance_events", startUtc, endUtc, BannerTime) : null;
            var failedRun = await _dataService.GetEventsFailedRunAsync(_server.ServerId, "pg_instance_events", startUtc, endUtc);
            ShowNote(PgInstanceEventsNote, AzureEventsIdNote(_server, page.Rows.Count) ?? GoogleResourceNameNote(_server, page.Rows.Count, events: true)
                    ?? WithFailedRun(PanelNoteParts("pg_instance_events", page.Rows.Count, eventsShort, eventsFull), failedRun, BannerTime),
                page.Rows.Count == 0
                    ? string.Empty
                    : (partRead is null ? "" : "  " + partRead) + $"  Showing {page.Rows.Count} of {page.WindowTotal} events in the window, newest first. When is the time {(_server.IsAzurePostgres ? "Azure" : _server.IsGooglePostgres ? "Google" : "AWS")} stamped on the event.");
        }

        if (PgCollectorIsGatedOff("pg_instance_metrics"))
        {
            PgInstanceSignalsGrid.ItemsSource = null;
            ShowNote(PgInstanceSignalsNote, PanelNoteParts("pg_instance_metrics", 0, string.Empty, string.Empty));
        }
        else
        {
            var signals = await Timed(timer, "PostgreSQL instance signals read", _dataService.GetPgInstanceSignalsAsync(_server.ServerId, startUtc, endUtc));
            var signalRows = PgDisplay.InstanceSignalRows(signals, endUtc);
            ClientStep(timer, "PostgreSQL instance signals grid build", () => PgInstanceSignalsGrid.ItemsSource = signalRows);

            ShowNote(PgInstanceSignalsNote, AzureResourceIdNote(_server, signalRows.Count) ?? GoogleResourceNameNote(_server, signalRows.Count, events: false) ?? await WatchedPanelNotePartsAsync("pg_instance_metrics", signalRows.Count,
                $"No {(_server.IsAzurePostgres ? "Azure Monitor" : _server.IsGooglePostgres ? "Google Cloud Monitoring" : "CloudWatch")} signal was stored in this window.",
                _server.IsAzurePostgres
                    ? "No Azure Monitor signal was stored in this window. The collector reads Azure Monitor every 5 minutes. It needs the server's Azure "
                      + "resource id and the Monitoring Reader role. The Overview tab shows the collector's last run."
                    : _server.IsGooglePostgres
                    ? "No Google Cloud Monitoring signal was stored in this window. The collector reads it every 5 minutes and needs roles/monitoring.viewer "
                      + "on the project. The Overview tab shows the collector's last run."
                    : "No CloudWatch signal was stored in this window. The collector reads CloudWatch every 5 minutes and needs cloudwatch:GetMetricData, "
                      + "so a window shorter than that, or a role without the grant, reads the same way. The Overview tab shows the collector's last run.",
                startUtc, endUtc, timer, setupInText: true),
                signalRows.Count == 0
                    ? string.Empty
                    : $"  {CountText.Plural(signalRows.Count, "signal")}, the newest reading of each metric in the window. Every row carries its own "
                      + "time and age. A metric that stopped publishing keeps its last reading.");
        }

        if (PgCollectorIsGatedOff("pg_instance_cluster"))
        {
            PgInstanceClusterGrid.ItemsSource = null;
            ShowNote(PgInstanceClusterNote, PanelNoteParts("pg_instance_cluster", 0, string.Empty, string.Empty));
            return;
        }

        var cluster = await Timed(timer, "PostgreSQL instance cluster read", _dataService.GetPgInstanceClusterAsync(_server.ServerId, startUtc, endUtc));
        var clusterRows = cluster is null ? new List<PgDisplay.InstanceClusterRow>() : PgDisplay.InstanceClusterRows(cluster);
        ClientStep(timer, "PostgreSQL instance cluster grid build", () => PgInstanceClusterGrid.ItemsSource = clusterRows);

        /* #13135: the members are stored even when AWS refuses the maintenance call, so an empty list then is not a count of none. */
        var notRead = clusterRows.Count > 0 && cluster!.Maintenance.Count == 0 ? await PgMaintenanceNotReadAsync(cluster.CollectionTimeUtc, endUtc, timer) : null;

        ShowNote(PgInstanceClusterNote, GoogleInstancesNameNote(_server, clusterRows.Count) ?? await WatchedPanelNotePartsAsync("pg_instance_cluster", clusterRows.Count,
            "No cluster snapshot was stored in this window.",
            _server.IsGooglePostgres
                ? "No cluster snapshot was stored in this window. The collector reads Google Cloud every 15 minutes. It needs roles/cloudsql.viewer "
                  + "for Cloud SQL or roles/alloydb.viewer for AlloyDB. The Overview tab shows the collector's last run."
                : "No cluster snapshot was stored in this window. The collector reads the cluster members and the queued maintenance from AWS and needs "
            + "rds:DescribeDBClusters and rds:DescribePendingMaintenanceActions, so a window shorter than its schedule, or a role without those "
            + "grants, reads the same way. The Overview tab shows the collector's last run.",
            startUtc, endUtc, timer, setupInText: true),
            clusterRows.Count == 0
                ? string.Empty
                : $"  The latest snapshot, collected at {PgDisplay.Timestamp(cluster!.CollectionTimeUtc)}: "
                  + (notRead is null
                      ? $"{CountText.Plural(cluster.Members.Count, "member")} and {CountText.Plural(cluster.Maintenance.Count, "maintenance action")}."
                      : $"{CountText.Plural(cluster.Members.Count, "member")}, and {notRead}"));
    }

    /// <summary>
    /// Classified log events (#3601). The note names which setting a quiet family depends on, because a target with
    /// logging off looks like a quiet one.
    /// </summary>
    private async Task LoadPgLogEventsAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        if (PgCollectorIsGatedOff("pg_log_events"))
        {
            _pgLogSummaryReads.Begin();
            _pgLogEventReads.Begin();
            _pgLogFilter = null;
            ShowPgLogFilter();
            PgLogSummaryPanel.Visibility = Visibility.Collapsed;
            PgLogEventsGrid.ItemsSource = null;
            ShowNote(PgLogEventsNote, PanelNoteParts("pg_log_events", 0, string.Empty, string.Empty));
            PgLogEventsDataStartBanner.Visibility = Visibility.Collapsed;
            return;
        }

        _pgLogWindow = (startUtc, endUtc);
        _pgLogChoice = PickedChoice;
        await ShowPgLogEventsAsync(startUtc, endUtc, timer);
    }

    /// <summary>A section of its own: a slow summary never holds the events grid, and the load ends after both (#13885).</summary>
    private Task LoadPgLogSummaryAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer) =>
        PgCollectorIsGatedOff("pg_log_events") ? Task.CompletedTask : ShowPgLogSummaryAsync(startUtc, endUtc, timer);

    private PgLogFilterChoice? _pgLogFilter;
    private (DateTime Start, DateTime End) _pgLogWindow;
    private ComparisonChoice? _pgLogChoice;
    private bool _pgLogSelecting;
    /* Every lock wait row carries the same choice, so the picked row is found again by its name. The grid drops its selection while it loads. */
    private string? _pgLogPickedRow;
    private readonly PgLogLatestRead _pgLogSummaryReads = new();
    private readonly PgLogLatestRead _pgLogEventReads = new();

    /// <summary>Test seam: answers the log events read, given the filter, in place of the store.</summary>
    internal Func<PgLogFilterChoice?, Task<DarlingPgLogEventReader.PgLogEventsPage>>? PgLogEventsReadOverride { get; set; }

    /// <summary>The Log Events grid under the current filter. A late answer or failure for an older filter or range is dropped.</summary>
    private async Task ShowPgLogEventsAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        var ticket = _pgLogEventReads.Begin();
        try
        {
            await ShowPgLogEventsAtAsync(ticket, startUtc, endUtc, timer);
        }
        catch (Exception ex) when (ex is not OperationCanceledException && !_pgLogEventReads.IsLatest(ticket))
        {
            /* The newer read owns the grid and the note. */
        }
    }

    private async Task ShowPgLogEventsAtAsync(int ticket, DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer)
    {
        var filter = _pgLogFilter;
        ShowPgLogFilter();

        using var readFanOut = ViewerReadFanOut.Of(2);
        var dataStartTask = Timed(timer, "PostgreSQL log events data start read", StartPgDataStartProbe("pg_log_events", startUtc, endUtc));
        var pageTask = Timed(timer, "PostgreSQL log events read", PgLogEventsReadOverride?.Invoke(filter) ?? _dataService.GetPgLogEventsAsync(
            _server.ServerId, startUtc, endUtc, family: filter?.Family, filters: filter?.Filters ?? default));
        await AwaitReadWatchingProbeAsync(pageTask, dataStartTask, "PostgreSQL Log Events");
        var page = pageTask.Result;
        readFanOut.Release();
        if (!_pgLogEventReads.IsLatest(ticket))
        {
            return;
        }

        ClientStep(timer, "PostgreSQL log events grid build", () => PgLogEventsGrid.ItemsSource = page.Rows);
        await ShowEventDataStartAsync(PgLogEventsDataStartBanner, dataStartTask, "PostgreSQL Log Events", startUtc,
            page.Rows.Select(r => (DateTime?)r.OccurredAtUtc), ViewerDataService.PgLogEventsRowCap);
        if (!_pgLogEventReads.IsLatest(ticket))
        {
            return;
        }

        var watched = await PgWatchedAsync("pg_log_events", page.Rows.Count, startUtc, endUtc, timer);
        if (!_pgLogEventReads.IsLatest(ticket))
        {
            return;
        }

        var lastRead = page.Rows.Count == 0
            ? null
            : PgLogSummaryRows.LastReadNote(await _dataService.JudgePgWatchedAsync("pg_log_events", _server.ServerId, startUtc, endUtc, BannerTime), BannerTime);
        if (!_pgLogEventReads.IsLatest(ticket))
        {
            return;
        }

        var (logShort, logFull) = PgRangeNote(watched,
            filter is null ? "No log event was stored in this window." : "No log event matches the filter.",
            "No classified log event was stored in this window. That is the healthy answer for the error "
            + "and lock-wait families, and it is also what a target with the relevant settings off looks "
            + "like: connection lines need log_connections / log_disconnections, lock waits need "
            + "log_lock_waits, spills need log_temp_files, autovacuum runs need log_autovacuum_min_duration (and PostgreSQL 19 and later "
            + "also needs log_autoanalyze_min_duration for automatic analyze runs). "
            + "It is also what an unreadable log, a log_timezone that is neither UTC nor a named zone, or a non-English lc_messages looks "
            + "like. The Vacuum tab's plan-capture readiness panel reads the same file and reports those.");
        ShowNote(PgLogEventsNote, CloudLogNote(_server, page.Rows.Count) ?? PanelNoteParts("pg_log_events", page.Rows.Count, logShort, logFull),
            page.Rows.Count == 0
                ? string.Empty
                : $"  Showing {page.Rows.Count} of {page.WindowTotal} distinct entries in the window, newest "
                  + "first. Sightings counts repeat reads of the same line."
                  + (lastRead is null ? string.Empty : " " + lastRead));
    }

    /// <summary>The Log Summary grid (#12817). With nothing logged it is collapsed, and the Log Events note says why.</summary>
    private async Task ShowPgLogSummaryAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer)
    {
        var ticket = _pgLogSummaryReads.Begin();
        var clock = System.Diagnostics.Stopwatch.StartNew();
        try
        {
            var from = PgLogSummaryRows.ReadStart(startUtc, endUtc);
            var summary = await Timed(timer, "PostgreSQL log summary read", _dataService.GetPgLogSummaryAsync(_server.ServerId, from, endUtc));
            if (!_pgLogSummaryReads.IsLatest(ticket))
            {
                return;
            }

            var rows = PgLogSummaryRows.Build(summary);
            var kept = PgLogSummaryRows.Keep(_pgLogFilter, rows);
            var cleared = kept != _pgLogFilter;
            _pgLogFilter = kept;

            _pgLogSelecting = true;
            PgLogSummaryGrid.ItemsSource = rows;
            PgLogSummaryGrid.SelectedItem = kept is null ? null : rows.Where(r => r.Filter == kept).OrderByDescending(r => r.Name == _pgLogPickedRow).First();
            _pgLogSelecting = false;

            PgLogSummaryNote.Text = from == startUtc ? string.Empty : "Newest 7 days of the range.";
            PgLogSummaryNote.Visibility = from == startUtc ? Visibility.Collapsed : Visibility.Visible;
            PgLogSummaryNote.ToolTip = null;
            PgLogSummaryGrid.Visibility = Visibility.Visible;
            PgLogSummaryPanel.Visibility = rows.Count == 0 ? Visibility.Collapsed : Visibility.Visible;

            if (cleared)
            {
                await ShowPgLogEventsAsync(startUtc, endUtc);
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            if (!_pgLogSummaryReads.IsLatest(ticket))
            {
                return;
            }

            var failure = ViewerRefreshFailure.Report($"{_server.DisplayName}: PostgreSQL Log Summary", null, clock.ElapsedMilliseconds, ex, hasRange: true);
            PgLogSummaryNote.Text = failure;
            PgLogSummaryNote.ToolTip = failure;
            PgLogSummaryNote.Visibility = Visibility.Visible;
            PgLogSummaryGrid.ItemsSource = null;
            PgLogSummaryGrid.Visibility = Visibility.Collapsed;
            PgLogSummaryPanel.Visibility = Visibility.Visible;
        }
    }

    private void ShowPgLogFilter()
    {
        var text = _pgLogFilter?.Describe();
        PgLogFilterText.Text = text;
        PgLogFilterText.ToolTip = text;
        PgLogFilterPanel.Visibility = text is null ? Visibility.Collapsed : Visibility.Visible;
    }

    private async void PgLogSummaryGrid_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (_pgLogSelecting || PgLogSummaryGrid.SelectedItem is not PgLogSummaryRow { Filter: { } filter } row)
        {
            return;
        }

        _pgLogPickedRow = row.Name;
        if (filter == _pgLogFilter)
        {
            return;
        }

        _pgLogFilter = filter;
        await ReloadPgLogEventsAsync();
    }

    private async void PgLogClearFilter_Click(object sender, RoutedEventArgs e)
    {
        _pgLogFilter = null;
        _pgLogPickedRow = null;
        _pgLogSelecting = true;
        PgLogSummaryGrid.SelectedItem = null;
        _pgLogSelecting = false;
        await ReloadPgLogEventsAsync();
    }

    private async Task ReloadPgLogEventsAsync()
    {
        if (_pgLogChoice is not { } read || read != PickedChoice)
        {
            return; // #13885: the first load, or the load of the newer pick, reads with this filter
        }

        EnterPickedRead();
        var clock = System.Diagnostics.Stopwatch.StartNew();
        try
        {
            await ShowPgLogEventsAsync(_pgLogWindow.Start, _pgLogWindow.End);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            PgLogEventsGrid.ItemsSource = null;
            PerformanceMonitor.Ui.EmptyState.SetShortened(PgLogEventsNote,
                ViewerRefreshFailure.Report($"{_server.DisplayName}: PostgreSQL Log Events", null, clock.ElapsedMilliseconds, ex, hasRange: true), null);
        }
    }

    private static async Task<(bool Read, string? Value)> TrackFunctionsAsync(Task<string?> read) => (true, await read);

    /// <summary>#12757: the Functions sub-tab, time per function ordered by self time.</summary>
    private async Task LoadPgFunctionStatsAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        if (PgCollectorIsGatedOff("pg_function_stats"))
        {
            PgFunctionStatsGrid.ItemsSource = null;
            ShowNote(PgFunctionStatsNote, PanelNoteParts("pg_function_stats", 0, string.Empty, string.Empty));
            PgFunctionStatsDataStartBanner.Visibility = Visibility.Collapsed;
            return;
        }

        using var readFanOut = ViewerReadFanOut.Of(3);
        var dataStartTask = Timed(timer, "PostgreSQL function stats data start read", StartPgDataStartProbe("pg_function_stats", startUtc, endUtc));
        var settingTask = ExplainOrAsync<(bool Read, string? Value)>(
            TrackFunctionsAsync(Timed(timer, "PostgreSQL track_functions read", _dataService.GetPgTrackFunctionsAsync(_server.ServerId, endUtc))), (false, null), "PostgreSQL track_functions");
        var pageTask = Timed(timer, "PostgreSQL top functions read", _dataService.GetPgTopFunctionsAsync(_server.ServerId, startUtc, endUtc, PgGridRowLimit));
        await AwaitReadWatchingProbeAsync(Task.WhenAll(pageTask, settingTask), dataStartTask, "PostgreSQL Functions");
        var page = pageTask.Result;
        readFanOut.Release();

        ClientStep(timer, "PostgreSQL top functions grid build", () => PgFunctionStatsGrid.ItemsSource = PgDisplay.FunctionRows(page));
        UpdateTruncationBanner(PgFunctionStatsDataStartBanner, await DataStartOrNullAsync(dataStartTask, "PostgreSQL Functions"), startUtc);

        /* With track_functions off nothing is recorded however well the range was watched, so that reason goes first (#12948). */
        var setting = settingTask.Result;
        var emptyNote = setting.Read ? PgDisplay.FunctionsEmptyNote(setting.Value) : PgDisplay.FunctionsSettingUnreadNote;
        var note = setting.Value == "none"
            ? PanelNote("pg_function_stats", page.Rows.Count, emptyNote)
            : await WatchedPanelNoteAsync("pg_function_stats", page.Rows.Count, emptyNote, startUtc, endUtc, timer);
        if (page.Rows.Count > 0 && page.Rows.Count < page.ActiveFunctions)
        {
            note = $"Showing the top {page.Rows.Count} of {page.ActiveFunctions} functions by self time.";
        }

        PerformanceMonitor.Ui.EmptyState.SetMessage(PgFunctionStatsNote, note);
    }

    /// <summary>
    /// The Locks sub-tab (#2544): lock mode and relation, which decide the remedy. The note leads with the queued count,
    /// because granted locks are normal.
    /// </summary>
    private async Task LoadPgLockStatsAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        if (PgCollectorIsGatedOff("pg_lock_stats"))
        {
            PgLockStatsGrid.ItemsSource = null;
            ShowNote(PgLockStatsNote, PanelNoteParts("pg_lock_stats", 0, string.Empty, string.Empty));
            PgLockStatsDataStartBanner.Visibility = Visibility.Collapsed;
            return;
        }

        using var readFanOut = ViewerReadFanOut.Of(2);
        var dataStartTask = Timed(timer, "PostgreSQL lock stats data start read", StartPgDataStartProbe("pg_lock_stats", startUtc, endUtc));
        var rowsTask = Timed(timer, "PostgreSQL lock stats read", PgLockStatsReadOverride?.Invoke() ?? _dataService.GetPgLockStatsAsync(_server.ServerId, startUtc, endUtc, PgGridRowLimit));
        await AwaitReadWatchingProbeAsync(rowsTask, dataStartTask, "PostgreSQL Lock Stats");
        var rows = rowsTask.Result;
        readFanOut.Release();

        /* The display row, not the reader's: its Last Seen follows the display mode and sorts by its UTC instant
           (#4766). The counts below read the reader rows, which are unchanged. */
        ClientStep(timer, "PostgreSQL lock stats grid build", () => PgLockStatsGrid.ItemsSource = PgDisplay.LockStatRows(rows));
        UpdateTruncationBanner(PgLockStatsDataStartBanner, await DataStartOrNullAsync(dataStartTask, "PostgreSQL Lock Stats"), startUtc);

        var queued = rows.Where(r => !r.Granted).ToList();
        var totalCaptures = rows.Count == 0 ? 0 : rows[0].TotalCaptures;

        ShowNote(PgLockStatsNote, rows.Count == 0
            ? await WatchedPanelNotePartsAsync("pg_lock_stats", 0,
                "No lock sample was taken for this server in this window.",
                "No lock sample was taken for this server in this window, so an empty grid says nothing "
                + "about whether anything contended. Check the pg_lock_stats collector on the Overview tab.", startUtc, endUtc, timer)
            : LockStatsRowsNote(queued.Count, totalCaptures));
    }

    /// <summary>
    /// #7410: the note over a Lock Stats grid that has rows. One plain line says how many lock queues were seen in how many captures;
    /// how to read the capture columns and the Mode column is kept as the hover text.
    /// </summary>
    internal static PanelNoteText LockStatsRowsNote(int queuedCount, long totalCaptures)
    {
        if (queuedCount == 0)
        {
            return new PanelNoteText(
                $"No lock was waiting in any of {CountText.Plural(totalCaptures, "capture")}. Every lock held in this window was granted.",
                $"No lock was waiting in any of {CountText.Plural(totalCaptures, "capture")}: every lock held in this "
                + "window was granted, which is the healthy answer rather than a missing read.");
        }

        return new PanelNoteText(
            $"{CountText.Plural(queuedCount, "lock queue")} across {CountText.Plural(totalCaptures, "capture")}. Granted locks are listed too.",
            $"{CountText.Plural(queuedCount, "lock queue")} across {CountText.Plural(totalCaptures, "capture")}. Granted locks are listed too. These are SAMPLES, "
            + "so the capture columns are the denominator: a queue seen once in 60 captures is a blip, "
            + "and one seen in 55 is a standing problem. The Mode column decides the remedy: an "
            + "ungranted AccessExclusiveLock is a DDL everything else is queued behind. A blank "
            + "Relation with an OID is a lock in a different database, not a missing name.");
    }

    /// <summary>
    /// Wait events attributed to the query that waited (#2603). The note says which cause an empty grid has: module not
    /// loaded, collector gated off, or nothing waited.
    /// </summary>
    private async Task LoadPgWaitSamplingAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        if (PgCollectorIsGatedOff("pg_wait_sampling"))
        {
            PgWaitSamplingGrid.ItemsSource = null;
            PgWaitInsightsGrid.ItemsSource = null;
            ShowWaitSamplingSource(fromInsights: false);
            PgWaitSamplingGridHost.Visibility = Visibility.Collapsed;
            ShowNote(PgWaitSamplingNote, PanelNoteParts("pg_wait_sampling", 0, string.Empty, string.Empty));
            PgWaitSamplingDataStartBanner.Visibility = Visibility.Collapsed;
            return;
        }

        using var readFanOut = ViewerReadFanOut.Of(2);
        var dataStartTask = Timed(timer, "PostgreSQL wait sampling data start read", StartPgDataStartProbe("pg_wait_sampling", startUtc, endUtc));
        /* #12333: Performance Insights rows when the window has them, else the sampler's, never both. */
        var rowsTask = Timed(timer, "PostgreSQL wait sampling read", _dataService.GetPgWaitSamplingGridAsync(_server.ServerId, startUtc, endUtc, PgGridRowLimit));
        await AwaitReadWatchingProbeAsync(rowsTask, dataStartTask, "PostgreSQL Wait Sampling");
        var view = rowsTask.Result;
        var rows = view.SamplerRows;
        readFanOut.Release();
        var dataStart = await DataStartAnswerAsync(dataStartTask, "PostgreSQL Wait Sampling");
        UpdateTruncationBanner(PgWaitSamplingDataStartBanner, dataStart.Start, startUtc);
        if (view.FromInsights)
        {
            ClientStep(timer, "PostgreSQL wait sampling grid build", () => PgWaitInsightsGrid.ItemsSource = view.InsightsRows);
            KeepRowsRange(PgWaitInsightsGrid, startUtc, endUtc);
            PgWaitSamplingGrid.ItemsSource = null;
            ShowWaitSamplingSource(fromInsights: true);
            ShowNote(PgWaitSamplingNote, new PanelNoteText(PgDisplay.WaitInsightsSummary(view.InsightsRows.Count, view.InsightsTotalSessionSeconds), null));
            return;
        }

        PgWaitInsightsGrid.ItemsSource = null;
        ShowWaitSamplingSource(fromInsights: false);
        /* #3604: the arm that wrote the grid's rows — the same disclosure the MCP read
           makes, because the same table now holds two grains and the note is where this panel says which. */
        var instrument = await Timed(timer, "PostgreSQL wait instrument read", _dataService.GetPgWaitInstrumentAsync(_server.ServerId, startUtc, endUtc));
        var serviceTier = instrument is not null
            && string.Equals(instrument.Instrument, PgWaitInstrument.ServiceSampled, StringComparison.Ordinal);
        var waitMinutes = await Timed(timer, "collector schedule read", EffectiveCollectorMinutesAsync("pg_wait_sampling", 5));

        ClientStep(timer, "PostgreSQL wait sampling grid build", () => PgWaitSamplingGrid.ItemsSource = PgDisplay.WaitSamplingRows(rows));
        KeepRowsRange(PgWaitSamplingGrid, startUtc, endUtc);

        var reset = rows.Any(r => r.CounterReset);
        var switched = SamplerSwitchText(instrument);

        var waitSamplingEmptyShort = switched + "No wait samples were taken for this server in this window.";
        var waitSamplingEmptyFull = switched + (serviceTier
                    ? "No wait samples for this server in this window. This server is on the service-sampled "
                      + "tier (pg_wait_sampling is not installed or not loaded at server start), so the service polled pg_stat_activity once a "
                      + "second for a 30-second window each cycle and found nothing worth counting, the healthy "
                      + "answer at that grain. " + PgWaitInstrument.ServiceSampledCaveat
                    : "No wait samples for this server in this window. The usual cause is that "
                      + "pg_wait_sampling is not in shared_preload_libraries. Check the Extensions panel, "
                      + "which says whether it is installed, available or absent. If it IS loaded, an empty "
                      + "grid means the server waited on nothing worth sampling, which is the healthy answer.");
        PgWaitSamplingGridHost.Visibility = rows.Count > 0 ? Visibility.Visible : Visibility.Collapsed;
        if (rows.Count == 0)
        {
            var (waitShort, waitFull) = PgRangeNote(await PgWatchedAsync("pg_wait_sampling", 0, startUtc, endUtc, timer), waitSamplingEmptyShort, waitSamplingEmptyFull);
            ShowNote(PgWaitSamplingNote, PanelNoteParts("pg_wait_sampling", 0, waitShort, waitFull));
        }
        else
        {
            ShowNote(PgWaitSamplingNote, new PanelNoteText(switched + PgDisplay.WaitSamplingSummary(rows, serviceTier, instrument is not null,
                CollectorCadenceText.Every(waitMinutes), reset), null));
        }
    }

    /// <summary>#12333: the Sampled Waits panel draws one of two grids, the Performance Insights one or the sampler's, never both.</summary>
    private void ShowWaitSamplingSource(bool fromInsights)
    {
        PgWaitInsightsGridHost.Visibility = fromInsights ? Visibility.Visible : Visibility.Collapsed;
        PgWaitSamplingGridHost.Visibility = fromInsights ? Visibility.Collapsed : Visibility.Visible;
    }

    /// <summary>
    /// The kernel's CPU and disk per query (#2603). Zero read bytes is healthy: these count device I/O, not cached reads.
    /// </summary>
    private async Task LoadPgKernelStatsAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        if (PgCollectorIsGatedOff("pg_kernel_stats"))
        {
            PgKernelStatsGrid.ItemsSource = null;
            ShowNote(PgKernelStatsNote, PanelNoteParts("pg_kernel_stats", 0, string.Empty, string.Empty));
            PgKernelStatsDataStartBanner.Visibility = Visibility.Collapsed;
            return;
        }

        using var readFanOut = ViewerReadFanOut.Of(2);
        var dataStartTask = Timed(timer, "PostgreSQL kernel stats data start read", StartPgDataStartProbe("pg_kernel_stats", startUtc, endUtc));
        var rowsTask = Timed(timer, "PostgreSQL kernel stats read", _dataService.GetPgKernelStatsPageAsync(_server.ServerId, startUtc, endUtc, PgGridRowLimit));
        await AwaitReadWatchingProbeAsync(rowsTask, dataStartTask, "PostgreSQL Kernel Stats");
        var page = rowsTask.Result;
        var rows = page.Rows;
        readFanOut.Release();

        ClientStep(timer, "PostgreSQL kernel stats grid build", () => PgKernelStatsGrid.ItemsSource = rows.Select(PgDisplay.KernelStat).ToList());
        KeepRowsRange(PgKernelStatsGrid, startUtc, endUtc);
        UpdateTruncationBanner(PgKernelStatsDataStartBanner, await DataStartOrNullAsync(dataStartTask, "PostgreSQL Kernel Stats"), startUtc);

        var reset = rows.Any(r => r.CounterReset && !r.CountersOlderThanWindow);
        var withoutFigures = DarlingPgKernelStatsReader.WithoutFiguresNote(page.SeriesWithoutFigures, "statement");

        ShowNote(PgKernelStatsNote, rows.Count == 0
            ? await WatchedPanelNotePartsAsync("pg_kernel_stats", 0,
                "No OS CPU figures were collected for this server in this window.",
                "No kernel statistics for this server in this window. The usual cause is that "
                + "pg_stat_kcache is not installed - the Extensions panel says whether it is available "
                + "here. Where it IS installed, this separates a query that was WAITING from one that "
                + "was burning processor, which elapsed time alone cannot do.", startUtc, endUtc, timer, setupInText: true)
            : new PanelNoteText($"{CountText.Plural(rows.Count, "statement")} by OS CPU"
              + (reset ? ", and rows with a counter reset in this window cover only the time since the reset" : string.Empty)
              + (withoutFigures is null ? "." : ". " + withoutFigures)
              + " Read bytes are I/O that reached the device, so zero with high CPU is a cached workload behaving well, not a missing "
              + "measurement. Query ID joins the statement grid above.", null));
    }

    /// <summary>
    /// Predicates and their planner estimate error (#2603). The note leads with the sample rate (default
    /// 1/max_connections), so a small count means the sampler fired rarely.
    /// </summary>
    private async Task LoadPgPredicateStatsAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        if (PgCollectorIsGatedOff("pg_predicate_stats"))
        {
            PgPredicateStatsGrid.ItemsSource = null;
            ShowNote(PgPredicateStatsNote, PanelNoteParts("pg_predicate_stats", 0, string.Empty, string.Empty));
            return;
        }

        var rows = await Timed(timer, "PostgreSQL predicate stats read", _dataService.GetPgPredicateStatsAsync(_server.ServerId, startUtc, endUtc, PgGridRowLimit));

        ClientStep(timer, "PostgreSQL predicate stats grid build", () => PgPredicateStatsGrid.ItemsSource = rows.Select(PgDisplay.PredicateStat).ToList());
        KeepRowsRange(PgPredicateStatsGrid, startUtc, endUtc);

        var sampled = rows.Count == 0 ? 1.0 : rows[0].SampleRate;
        var misestimated = rows.Count(r => r.WorstEstimateErrorRatio >= 10);

        ShowNote(PgPredicateStatsNote, rows.Count == 0
            ? await WatchedPanelNotePartsAsync("pg_predicate_stats", 0,
                "No predicate statistics were collected for this server in this window.",
                "No predicate statistics for this server in this window. pg_qualstats is created PER "
                + "DATABASE, so it may be installed in one database and not another - the Extensions "
                + "panel says which. It also needs its library in shared_preload_libraries and a restart, on a "
                + "read replica too. Note also that its sample_rate defaults to 1/max_connections, so a "
                + "lightly-used database can genuinely record nothing.", startUtc, endUtc, timer, setupInText: true)
            : new PanelNoteText(PgDisplay.PredicateStatsSummary(rows.Count, sampled) + " - these counts are a "
              + "SAMPLE, so a small number means the sampler fired rarely rather than the predicate "
              + "being rare. Filtered % with no supporting index is the index candidate. "
              + $"{CountText.Plural(misestimated, "predicate")} {(misestimated == 1 ? "shows" : "show")} an estimate error of 10x or worse, which is a "
              + "different problem: the planner does not understand that column, and an index will not "
              + "fix a plan built on a wrong row count.", null));
    }

    /// <summary>
    /// Plans captured by auto_explain (#2566). An empty grid usually means a missing EXECUTE grant on
    /// pg_read_file(text, bigint, bigint) on top of pg_monitor. Aurora and RDS have no such route.
    /// </summary>
    private async Task LoadPgPlanCaptureAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        if (PgCollectorIsGatedOff("pg_plan_capture"))
        {
            PgCapturedPlansGrid.ItemsSource = null;
            ShowNote(PgCapturedPlansNote, PanelNoteParts("pg_plan_capture", 0, string.Empty, string.Empty));
            PgCapturedPlansDataStartBanner.Visibility = Visibility.Collapsed;
            return;
        }

        using var readFanOut = ViewerReadFanOut.Of(2);
        var dataStartTask = Timed(timer, "PostgreSQL plan capture data start read", StartPgDataStartProbe("pg_plan_capture", startUtc, endUtc));
        var rowsTask = Timed(timer, "PostgreSQL plan capture read", _dataService.GetPgPlanCaptureAsync(_server.ServerId, startUtc, endUtc, PgGridRowLimit));
        await AwaitReadWatchingProbeAsync(rowsTask, dataStartTask, "PostgreSQL Captured Plans");
        var rows = rowsTask.Result;
        readFanOut.Release();

        ClientStep(timer, "PostgreSQL captured plans grid build", () => PgCapturedPlansGrid.ItemsSource = rows.Select(PgDisplay.CapturedPlan).ToList());
        KeepRowsRange(PgCapturedPlansGrid, startUtc, endUtc);
        UpdateTruncationBanner(PgCapturedPlansDataStartBanner, await DataStartOrNullAsync(dataStartTask, "PostgreSQL Captured Plans"), startUtc);

        var orphans = rows.Count(r => r.QueryId == 0);

        ShowNote(PgCapturedPlansNote, rows.Count == 0
            ? CloudLogNote(_server, rows.Count) ?? await WatchedPanelNotePartsAsync("pg_plan_capture", 0,
                "No plans have been captured. The Plan Capture Readiness panel says what is missing.",
                "No captured plans. The Plan Capture Readiness panel says which precondition is missing - "
                + "usually auto_explain is not loaded, or the monitoring login cannot read the server log. "
                + "That read needs an explicit GRANT EXECUTE on pg_read_file(text, bigint, bigint) on top of "
                + "pg_monitor. pg_read_server_files is not needed: EXECUTE reads files under the data "
                + "directory and under an absolute log_directory. Aurora, RDS, Azure, Cloud SQL and AlloyDB need no "
                + "such grant: their log is read through the cloud provider.", startUtc, endUtc, timer, setupInText: true)
            : new PanelNoteText($"{CountText.Plural(rows.Count, "plan shape")}, ranked by total time. "
              + "Captures counts how often a plan was seen, which is not how often it ran."
              + (orphans > 0
                  ? $" {CountText.Plural(orphans, "plan")} {(orphans == 1 ? "has" : "have")} no query id, so {(orphans == 1 ? "it" : "they")} cannot be joined to a statement. A zero id means "
                    + "compute_query_id is off, or the target logs to csvlog on PostgreSQL 13, whose csvlog has no query_id column."
                  : string.Empty),
                "Double-click a row to open its statement. Right-click to open its plan tree or compare it with another plan of the same statement. "
                + "Literals in the plan are replaced when it is collected."));
    }

    /// <summary>#12275 part 2: a captured plan opens as a tree, with the stored JSON on its second tab. Opened from the row's context menu because a double-click opens the statement (#12273).</summary>
    private void OpenPgPlanTree_Click(object sender, RoutedEventArgs e)
    {
        if (sender is not MenuItem menuItem
            || DataGridHelpers.FindParentDataGrid(menuItem)?.CurrentItem is not PgDisplay.CapturedPlanRow row)
        {
            return;
        }

        PgPlanTreeWindow.Open(Window.GetWindow(this), row.PlanJson, row.IsEstimated);
    }

    /// <summary>
    /// #12275: fills "Compare with..." with the other plan shapes of the row's query id (<see cref="PgPlanCompareChoices.Others"/>).
    /// Disabled when there are none, or for query id 0, which names no statement.
    /// </summary>
    private void PgCapturedPlanMenu_Opened(object sender, RoutedEventArgs e)
    {
        if (sender is not ContextMenu menu)
            return;
        var compare = menu.Items.OfType<MenuItem>().FirstOrDefault(i => i.Tag as string == "compare");
        if (compare == null)
            return;

        compare.Items.Clear();
        compare.IsEnabled = false;
        var row = (menu.PlacementTarget as DataGridRow)?.Item as PgDisplay.CapturedPlanRow ?? PgCapturedPlansGrid.CurrentItem as PgDisplay.CapturedPlanRow;
        if (row == null || PgCapturedPlansGrid.ItemsSource is not IEnumerable<PgDisplay.CapturedPlanRow> rows)
            return;

        foreach (var other in PgPlanCompareChoices.Others(rows, row))
        {
            var item = new MenuItem { Header = PgPlanCompareChoices.Label(other).Replace("_", "__", StringComparison.Ordinal), Tag = (row, other) };
            item.Click += PgComparePlan_Click;
            compare.Items.Add(item);
        }

        compare.IsEnabled = compare.Items.Count > 0;
    }

    private void PgComparePlan_Click(object sender, RoutedEventArgs e)
    {
        if (sender is MenuItem { Tag: ValueTuple<PgDisplay.CapturedPlanRow, PgDisplay.CapturedPlanRow> pair })
            PgPlanCompareWindow.Open(Window.GetWindow(this), pair.Item1, pair.Item2);
    }

    /// <summary>
    /// Deadlocks in the window (#2661). An empty grid can also mean the log cannot be read, lacks DETAIL
    /// (<c>log_error_verbosity = terse</c>) or is not in English (<c>lc_messages</c>, #3061), so the note names those checks.
    /// pg_stat_database's deadlock counter is the independent test (#3030).
    /// </summary>
    private async Task LoadPgDeadlocksAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        if (PgCollectorIsGatedOff("pg_deadlocks"))
        {
            PgDeadlocksGrid.ItemsSource = null;
            ShowNote(PgDeadlocksNote, PanelNoteParts("pg_deadlocks", 0, string.Empty, string.Empty));
            PgDeadlocksDataStartBanner.Visibility = Visibility.Collapsed;
            return;
        }

        using var readFanOut = ViewerReadFanOut.Of(2);
        var dataStartTask = Timed(timer, "PostgreSQL deadlocks data start read", StartPgDataStartProbe("pg_deadlocks", startUtc, endUtc));
        var rowsTask = Timed(timer, "PostgreSQL deadlocks read", _dataService.GetPgDeadlocksAsync(_server.ServerId, startUtc, endUtc));
        await AwaitReadWatchingProbeAsync(rowsTask, dataStartTask, "PostgreSQL Deadlocks");
        var rows = rowsTask.Result;
        readFanOut.Release();

        ClientStep(timer, "PostgreSQL deadlocks grid build", () => PgDeadlocksGrid.ItemsSource = rows);
        await ShowEventDataStartAsync(PgDeadlocksDataStartBanner, dataStartTask, "PostgreSQL Deadlocks", startUtc,
            rows.Select(r => (DateTime?)r.OccurredAtUtc), ViewerDataService.PgDeadlocksRowCap);

        var watched = await PgWatchedAsync("pg_deadlocks", rows.Count, startUtc, endUtc, timer);
        var (deadlockShort, deadlockFull) = PgRangeNote(watched,
            "No deadlock was reported in this window.",
            "No deadlock was reported in this window. That is the healthy answer, and it is also what an "
            + "unreadable server log looks like, or one PostgreSQL wrote in another language, since this "
            + "grid is filled by matching English message text. The Vacuum tab's plan-capture readiness "
            + "panel reads the same file and reports both: whether it can be read, and whether "
            + "lc_messages leaves the messages in English.");
        var cloudNote = CloudLogNote(_server, rows.Count);
        if (rows.Count == 0 && cloudNote is null && !_pgOffline && PgCollectorGap("pg_deadlocks", 0) is null)
        {
            var counter = await Timed(timer, "PostgreSQL deadlock counter read", _dataService.GetPgDeadlockCounterAsync(_server.ServerId, startUtc, endUtc));
            ViewerReadScope.Current.ThrowIfCancellationRequested();
            (deadlockShort, deadlockFull) = PgDeadlockCounterNote(counter) ?? (deadlockShort, deadlockFull);
        }

        ShowNote(PgDeadlocksNote, cloudNote ?? PanelNoteParts("pg_deadlocks", rows.Count, deadlockShort, deadlockFull),
            rows.Count == 0
                ? string.Empty
                : "  Sightings counts how often the collector read the same report. Double-click a row to see its wait graph.");
    }

    /// <summary>#14503: the note of an empty Deadlocks grid when the server's own counter settles the window, else null.</summary>
    private static (string Short, string Full)? PgDeadlockCounterNote(DarlingPgDeadlockReader.CounterAnswer? counter)
    {
        if (counter is { Verdict: DarlingPgDeadlockReader.CounterVerdict.None })
        {
            return ("No deadlock in this window.",
                "No deadlock in this window. The server's own deadlock counter (pg_stat_database.deadlocks) did not rise between "
                + $"{BannerTime(counter.Coverage.FirstUtc!.Value)} and {BannerTime(counter.Coverage.LastUtc!.Value)}.");
        }

        if (counter is not { Verdict: DarlingPgDeadlockReader.CounterVerdict.Counted, LastRiseUtc: { } lastRise })
        {
            return null;
        }

        var counted = $"The server counted {CountText.Plural(counter.Deadlocks, "deadlock")} in this window, but no report was read from its log.";
        return (counted,
            $"{counted} Counted: {counter.Databases}. The last rise was seen at {BannerTime(lastRise)}. "
            + (DateTime.UtcNow - lastRise < DarlingPgDeadlockReader.CounterSlack
                ? "That is recent, so its report can still be on its way: refresh in some minutes. "
                : string.Empty)
            + "An error that the application catches in an exception handler never reaches the log. The Vacuum tab's plan-capture "
            + "readiness panel says whether the log can be read, whether it is in English and whether its line prefix can be parsed. "
            + "The Configuration tab shows log_error_verbosity: terse leaves the wait graph out of the log.");
    }

    /// <summary>
    /// Vacuum: open transactions, xmin horizon, autovacuum backlog and freeze headroom, in causal order. Session states
    /// leads because only it names the session behind a pinned horizon.
    /// </summary>
    private async Task LoadPgVacuumAsync(ViewerLoadTimer? timer = null)
    {
        var (startUtc, endUtc) = GetWindowUtc();

        /* The block is nine reads of its own, so it runs alone and the other sections start after it. */
        await RunPgSectionsAsync(
        [
            Section("sessions, horizon, autovacuum and wraparound", PgSessionStatesNote, () => LoadPgVacuumMainAsync(startUtc, endUtc, timer),
                PgSessionStatesGrid, PgXminHorizonGrid, PgAutovacuumGrid, PgWraparoundGrid, PgWraparoundTablesGrid, PgPlanCaptureGrid),
        ]);

        await RunPgSectionsAsync(
        [
            Section("autovacuum workers", PgAutovacuumWorkersNote, () => LoadPgAutovacuumWorkersAsync(startUtc, endUtc, timer), PgAutovacuumWorkersGrid),
            Section("operation progress", PgProgressNote, () => LoadPgProgressAsync(startUtc, endUtc, timer), PgProgressGrid),
            Section("vacuum recommendations", PgVacuumAdviceNote, () => LoadPgVacuumAdviceAsync(startUtc, endUtc, timer), PgVacuumAdviceGrid),
        ]);
    }

    private async Task LoadPgVacuumMainAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer)
    {

        /* Six reads, and the three data-start probes (#4966) started beside them: priced together. */
        using var readFanOut = ViewerReadFanOut.Of(9);

        var sessionsTask = Timed(timer, "PostgreSQL session states read", _dataService.GetPgSessionStatesAsync(_server.ServerId, startUtc, endUtc, PgGridRowLimit));
        var xminTask = Timed(timer, "PostgreSQL xmin horizon read", _dataService.GetPgXminHorizonAsync(_server.ServerId, startUtc, endUtc));
        var autovacuumTask = Timed(timer, "PostgreSQL autovacuum read", _dataService.GetPgAutovacuumAsync(_server.ServerId, startUtc, endUtc, PgGridRowLimit));
        var wraparoundTask = Timed(timer, "PostgreSQL wraparound read", _dataService.GetPgWraparoundAsync(_server.ServerId, startUtc, endUtc));
        var planCaptureTask = Timed(timer, "PostgreSQL plan capture readiness read", _dataService.GetPgPlanCaptureReadinessAsync(_server.ServerId, startUtc, endUtc, PgGridRowLimit));
        /* #12133: a gated-off collector is not read, so a standby or an engine that never runs it costs no query. */
        var wraparoundTablesTask = PgCollectorIsGatedOff("pg_wraparound_tables")
            ? Task.FromResult(new List<DarlingPgWraparoundTablesReader.PgWraparoundTableRow>())
            : Timed(timer, "PostgreSQL wraparound tables read", _dataService.GetPgWraparoundTablesAsync(_server.ServerId, startUtc, endUtc));

        /* #4966: where each grid's table starts, kept OUT of the WhenAll so a probe that throws costs only its banner. */
        var sessionsStartTask = PgCollectorIsGatedOff("pg_session_states") ? Task.FromResult<DateTime?>(null) : Timed(timer, "PostgreSQL session states data start read", StartPgDataStartProbe("pg_session_states", startUtc, endUtc));
        var xminStartTask = Timed(timer, "PostgreSQL xmin horizon data start read", StartPgDataStartProbe("pg_xmin_horizon", startUtc, endUtc));
        var autovacuumStartTask = Timed(timer, "PostgreSQL autovacuum stats data start read", StartPgDataStartProbe("pg_autovacuum_stats", startUtc, endUtc));

        /* #5022: a join that throws skips the banner step, so each probe is watched (nested: one helper call per probe). */
        await AwaitReadWatchingProbeAsync(
            AwaitReadWatchingProbeAsync(
                AwaitReadWatchingProbeAsync(
                    Task.WhenAll(sessionsTask, xminTask, autovacuumTask, wraparoundTask, planCaptureTask, wraparoundTablesTask),
                    sessionsStartTask, "PostgreSQL Session States"),
                xminStartTask, "PostgreSQL Xmin Horizon"),
            autovacuumStartTask, "PostgreSQL Autovacuum");

        /* Released before the first banner await: the reads and probes are done or detached by here. */
        readFanOut.Release();

        var sessionsStart = await DataStartAnswerAsync(sessionsStartTask, "PostgreSQL Session States");
        var xminStart = await DataStartAnswerAsync(xminStartTask, "PostgreSQL Xmin Horizon");
        var autovacuumStart = await DataStartAnswerAsync(autovacuumStartTask, "PostgreSQL Autovacuum");
        /* #12948: up to four asks, priced together. */
        using var askFanOut = ViewerReadFanOut.Of(4);
        var sessionsAsk = PgWatchedAsync("pg_session_states", sessionsTask.Result.Count, startUtc, endUtc, timer);
        var xminAsk = PgWatchedAsync("pg_xmin_horizon", xminTask.Result.Rows.Count, startUtc, endUtc, timer);
        var autovacuumAsk = PgWatchedAsync("pg_autovacuum_stats", autovacuumTask.Result.Count, startUtc, endUtc, timer);
        var wraparoundAsk = PgWatchedAsync("pg_wraparound_stats", wraparoundTask.Result.Count, startUtc, endUtc, timer);
        await Task.WhenAll(sessionsAsk, xminAsk, autovacuumAsk, wraparoundAsk);
        _pgAutovacuumWatched = (startUtc, endUtc, await autovacuumAsk);
        askFanOut.Release();
        UpdateTruncationBanner(PgSessionStatesDataStartBanner, sessionsStart.Start, startUtc);
        UpdateTruncationBanner(PgXminDataStartBanner, xminStart.Start, startUtc);
        UpdateTruncationBanner(PgAutovacuumDataStartBanner, autovacuumStart.Start, startUtc);

        ClientStep(timer, "PostgreSQL session states grid build", () => PgSessionStatesGrid.ItemsSource = sessionsTask.Result.Select(PgDisplay.SessionState).ToList());

        /* The healthy-empty sentence has to carry BOTH halves. Zero rows here is a real all-clear — the
           collector stores nothing when every transaction is short — and it is an all-clear about a SAMPLE,
           so a transaction that opened and closed between two captures left no trace to find. Saying only
           the first half would overstate it; saying only the second would read as broken collection. */
        var sessionsQuiet = PgRangeNote(await sessionsAsk,
            "No session held a transaction open past the collector's floor in this window. This is sampled, so a short transaction between two samples is not seen.",
            string.Empty).Short;
        PerformanceMonitor.Ui.EmptyState.SetMessage(PgSessionStatesNote, PgCollectorIsGatedOff("pg_session_states")
            ? PanelNote("pg_session_states", 0, string.Empty)
            : sessionsTask.Result.Count == 0
                ? PanelNote("pg_session_states", 0, sessionsQuiet)
                : "Duration alone does not show that a session starves vacuum. \"" + PgDisplay.PinsNothingText + "\" means it held no snapshot "
                  + "or transaction id in any sample, so terminating it would not reclaim a dead row. Sampled, so short transactions are missed. "
                  + "A grey row is redacted because the monitoring login lacks pg_monitor.");

        /* #7878, #7910: the reads return the rows that cleared too (includeCleared), and each grid shows only the current ones. */
        var (xminRows, xminCapturesInWindow) = xminTask.Result;
        var xminCurrent = xminRows.Where(r => r.IsCurrent).ToList();
        ClientStep(timer, "PostgreSQL xmin horizon grid build", () => PgXminHorizonGrid.ItemsSource = xminCurrent.Select(r => PgDisplay.Xmin(r, xminCapturesInWindow)).ToList());
        var (xminShort, xminFull) = PgRangeNote(await xminAsk,
            "Nothing held the xmin horizon back in this window.",
            "Nothing held the xmin horizon back in this window: no long-running transaction, replication "
            + "slot, standby feedback or prepared transaction pinned an old xmin. Zero rows is the healthy "
            + "answer here, not a missing read.");
        ShowNote(PgXminNote, PanelNoteParts("pg_xmin_horizon", xminCurrent.Count, xminShort, xminFull,
            ClearedRows.Xmin(xminRows.Count - xminCurrent.Count)));

        var autovacuumCurrent = autovacuumTask.Result.Where(r => r.IsCurrent).ToList();
        ClientStep(timer, "PostgreSQL autovacuum grid build", () => PgAutovacuumGrid.ItemsSource = autovacuumCurrent.Select(PgDisplay.Autovacuum).ToList());
        var (autovacuumShort, autovacuumFull) = PgRangeNote(await autovacuumAsk,
            "No table reported an autovacuum backlog in this window.",
            "No table reported an autovacuum backlog in this window. This collector runs on the WRITER "
            + "only (pg_stat_user_tables reports zeros on a replica), so an empty grid on a reader is "
            + "expected rather than informative.");
        ShowNote(PgAutovacuumNote, PanelNoteParts("pg_autovacuum_stats", autovacuumCurrent.Count, autovacuumShort, autovacuumFull,
            /* Current tables sort first, so a full page may have stopped before every cleared one: the count is then a floor. */
            ClearedRows.Autovacuum(autovacuumTask.Result.Count - autovacuumCurrent.Count, autovacuumTask.Result.Count >= PgGridRowLimit)));

        var wraparoundCurrent = wraparoundTask.Result.Where(r => r.IsCurrent).ToList();
        ClientStep(timer, "PostgreSQL wraparound grid build", () => PgWraparoundGrid.ItemsSource = wraparoundCurrent.Select(PgDisplay.Wraparound).ToList());
        var (wraparoundShort, wraparoundFull) = PgRangeNote(await wraparoundAsk, "No per-database freeze headroom has been collected in this window.", string.Empty);
        ShowNote(PgWraparoundNote, PanelNoteParts("pg_wraparound_stats", wraparoundCurrent.Count, wraparoundShort, wraparoundFull,
            ClearedRows.Wraparound(wraparoundTask.Result.Count - wraparoundCurrent.Count)));

        /* #12133: the 20 oldest relations across all databases, beside the per-database headroom it explains. The collector is hourly, so a window shorter than that can hold no capture. */
        if (PgCollectorIsGatedOff("pg_wraparound_tables"))
        {
            PgWraparoundTablesGrid.ItemsSource = null;
            ShowNote(PgWraparoundTablesNote, PanelNoteParts("pg_wraparound_tables", 0, string.Empty, string.Empty));
        }
        else
        {
            var wraparoundTableRows = PgDisplay.WraparoundTables(wraparoundTablesTask.Result);
            ClientStep(timer, "PostgreSQL wraparound tables grid build", () => PgWraparoundTablesGrid.ItemsSource = wraparoundTableRows);
            var temporary = wraparoundTableRows.Count(r => r.Temporary == "yes");
            ShowNote(PgWraparoundTablesNote, wraparoundTableRows.Count == 0
                ? await WatchedPanelNotePartsAsync("pg_wraparound_tables", 0,
                    "No relation was collected for this server in this window.",
                    "No relation was collected for this server in this window. The collector runs once an hour, so a window shorter than that can hold no capture. "
                    + "It lists the 20 oldest relations across all databases, so a database with no relation at all reads the same way.", startUtc, endUtc, timer)
                : new PanelNoteText($"{CountText.Plural(wraparoundTableRows.Count, "relation")} from the newest capture, oldest unfrozen id first"
                  + (temporary == 0 ? "" : $", {temporary} of them temporary, which autovacuum cannot clean")
                  + ".",
                    "A TOAST relation names the table it belongs to, and vacuuming that table is what freezes it. A blank MultiXID age is a relation with no multixact id. "
                    + "A leftover temporary table usually comes from a crashed session."));
        }

        ClientStep(timer, "PostgreSQL plan capture grid build", () => PgPlanCaptureGrid.ItemsSource = planCaptureTask.Result.Select(PgDisplay.PlanCapture).ToList());

        /* Three states, and they are genuinely different answers. Gated off is the engine sentence. Zero
           rows means the collector has not run yet on a server that only just started collecting - NOT that
           capture is impossible, which is the mistake worth heading off, because "no rows about readiness"
           and "not ready" look identical. And when rows exist the panel says whether every facet is
           satisfied, because the useful summary is the AND of them: one unsatisfied facet is enough to mean
           no plans. */
        ShowNote(PgPlanCaptureNote, PgCollectorIsGatedOff("pg_plan_capture_readiness")
            ? PanelNoteParts("pg_plan_capture_readiness", 0, string.Empty, string.Empty)
            : PlanCaptureReadinessNote(
                planCaptureTask.Result.Select(r => (r.Facet, r.IsSatisfied)).ToList(),
                planCaptureTask.Result.Where(r => r.IsEngineLimit).Select(r => r.Facet).ToHashSet(StringComparer.Ordinal),
                MonitoredEngineKind.IsGooglePostgres(_server.EngineKind),
                _server.IsAzurePostgres && !_server.IsHorizonDb));
    }

    /// <summary>The index builds, ANALYZEs, CLUSTERs, base backups and COPYs seen in the window, running ones first (#12756).</summary>
    private async Task LoadPgProgressAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        if (PgCollectorIsGatedOff("pg_progress"))
        {
            PgProgressGrid.ItemsSource = null;
            ShowNote(PgProgressNote, PanelNoteParts("pg_progress", 0, string.Empty, string.Empty));
            PgProgressDataStartBanner.Visibility = Visibility.Collapsed;
            return;
        }

        using var readFanOut = ViewerReadFanOut.Of(2);
        var dataStartTask = Timed(timer, "PostgreSQL progress data start read", StartPgDataStartProbe("pg_progress", startUtc, endUtc));
        var progressRead = Timed(timer, "PostgreSQL progress read", _dataService.GetPgProgressAsync(_server.ServerId, startUtc, endUtc, PgGridRowLimit));
        await AwaitReadWatchingProbeAsync(progressRead, dataStartTask, "PostgreSQL Operation Progress");
        var (operations, runs) = await progressRead;
        readFanOut.Release();
        var dataStart = await DataStartAnswerAsync(dataStartTask, "PostgreSQL Operation Progress");
        UpdateTruncationBanner(PgProgressDataStartBanner, dataStart.Start, startUtc);
        var rows = PgDisplay.Progress(operations);

        ClientStep(timer, "PostgreSQL progress grid build", () => PgProgressGrid.ItemsSource = rows);

        var note = PgDisplay.ProgressNote(rows.Count, operations.Count == 0 ? 0 : operations[0].Operations, runs.Runs);
        var (progressShort, progressFull) = PgRangeNote(await PgWatchedAsync("pg_progress", rows.Count, startUtc, endUtc, timer), note, note);
        ShowNote(PgProgressNote, rows.Count == 0
            ? PanelNoteParts("pg_progress", 0, progressShort, progressFull)
            : new PanelNoteText(note, null));
    }

    /// <summary>
    /// The autovacuum workers running in the newest per-minute sample, with how often every slot was busy across the window (#12132).
    /// A sample taken by a login that cannot see other backends is unmeasured, so the note says that and never reads it as an idle server.
    /// </summary>
    private async Task LoadPgAutovacuumWorkersAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        if (PgCollectorIsGatedOff("pg_autovacuum_workers"))
        {
            PgAutovacuumWorkersGrid.ItemsSource = null;
            ShowNote(PgAutovacuumWorkersNote, PanelNoteParts("pg_autovacuum_workers", 0, string.Empty, string.Empty));
            return;
        }

        var (newest, window) = await Timed(timer, "PostgreSQL autovacuum workers read", _dataService.GetPgAutovacuumWorkersAsync(_server.ServerId, startUtc, endUtc));
        var rows = PgDisplay.AutovacuumWorkers(newest).Take(PgGridRowLimit).ToList();

        ClientStep(timer, "PostgreSQL autovacuum workers grid build", () => PgAutovacuumWorkersGrid.ItemsSource = rows);

        var unreadableNewest = newest.Count > 0 && newest.All(r => r.Readable == false);
        var autovacuumOff = newest.Count > 0 && newest.All(r => r.AutovacuumOn == false);
        var windowLine = $"{CountText.Plural(window.Samples, "sample")} in the window, {window.SaturatedSamples} with every worker busy (peak {window.PeakWorkers} at once)"
            + (window.UnreadableSamples == 0 ? "" : $", {window.UnreadableSamples} not counted because the login could not see other backends");

        ShowNote(PgAutovacuumWorkersNote, newest.Count == 0
            ? await WatchedPanelNotePartsAsync("pg_autovacuum_workers", 0,
                "No autovacuum worker sample was collected for this server in this window.",
                "No autovacuum worker sample was collected for this server in this window. The collector runs every minute, so a server it has not reached yet has none. "
                + "It does not run on a read replica, which has no autovacuum.", startUtc, endUtc, timer)
            : unreadableNewest
                ? new PanelNoteText("This login cannot see other backends, so the worker count is unknown. GRANT pg_monitor TO <the monitoring login>; fixes it. " + windowLine + ".", null)
                : rows.Count == 0
                    ? new PanelNoteText(PgDisplay.AutovacuumWorkersNote((autovacuumOff ? "Autovacuum is off on this server and no worker was running" : "No autovacuum worker was running") + " in the newest sample", windowLine, window.SaturatedSamples), null)
                    : new PanelNoteText(PgDisplay.AutovacuumWorkersNote($"{CountText.Plural(rows.Count, "worker")} running in the newest sample, longest first", windowLine, window.SaturatedSamples), "A run is one worker in one transaction on one table."));
    }

    /// <summary>
    /// The vacuum recommendations of the window (#12362 part C): the same items, wording and caveats <c>get_pg_autovacuum_health</c> serves. Advice only,
    /// so the SQL is text in the grid and nothing here runs it. A read that fails costs this panel and says so; the panels above it are already drawn.
    /// </summary>
    private async Task LoadPgVacuumAdviceAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        try
        {
            var section = await Timed(timer, "PostgreSQL vacuum advice read", _dataService.GetPgVacuumAdviceAsync(_server.ServerId, startUtc, endUtc));
            var rows = PgDisplay.VacuumAdvice(section);
            var emptyText = rows.Count > 0 ? PgDisplay.NoVacuumAdviceText : await VacuumAdviceEmptyTextAsync(startUtc, endUtc, timer);
            ClientStep(timer, "PostgreSQL vacuum advice grid build", () => PgVacuumAdviceGrid.ItemsSource = rows);
            ShowNote(PgVacuumAdviceNote, new PanelNoteText(PgDisplay.VacuumAdviceNote(section, emptyText), null));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            PgVacuumAdviceGrid.ItemsSource = null;
            ShowNote(PgVacuumAdviceNote, new PanelNoteText("The vacuum advice could not be read from the store, so no recommendations are given. The panels above are unaffected. " + ex.Message, null));
        }
    }

    /// <summary>The plain name of a plan-capture readiness facet, for the one-line note. A facet this build does not know keeps its own name.</summary>
    internal static string PlanCaptureFacetLabel(string facet, bool capitalize = false)
    {
        var label = PlanCaptureFacetLabelLower(facet);
        return capitalize && label.Length > 0 && label != facet ? char.ToUpperInvariant(label[0]) + label[1..] : label;
    }

    private static string PlanCaptureFacetLabelLower(string facet) => facet switch
    {
        "extension_available" => "the auto_explain extension",
        "library_loaded" => "the auto_explain library loaded at server start",
        "capture_threshold" => "a plan capture threshold",
        "plan_text_setting" => "plan text logging",
        "plan_attribution" => "query ids in the log",
        "message_locale" => "English log messages",
        "log_capture" => "a readable server log",
        _ => facet,
    };

    /// <summary>
    /// #7410: the note over Plan Capture Readiness: one line on readiness and unmet facets, with the long explanation as
    /// hover text.
    /// </summary>
    /// <param name="facets">Every facet row, with whether it is met.</param>
    /// <param name="engineLimited">#8912: unmet facets no setting can meet (plan_attribution on Aurora before PostgreSQL 14,
    /// log_capture on Azure HorizonDB), named separately from the unmet list.</param>
    /// <param name="isGoogle">The server is Cloud SQL or AlloyDB (#13195), so its log is read from Google Cloud Logging.</param>
    /// <param name="isAzureFlexible">The server is an Azure flexible server, so its log files are read through Azure (#13238).</param>
    internal static PanelNoteText PlanCaptureReadinessNote(IReadOnlyList<(string Facet, bool IsSatisfied)> facets, IReadOnlySet<string>? engineLimited = null, bool isGoogle = false, bool isAzureFlexible = false)
    {
        if (facets.Count == 0)
        {
            return new PanelNoteText(
                "Plan capture readiness has not been collected for this server yet.",
                "Plan-capture readiness has not been collected for this server yet. This is an hourly collector, so a "
                + "server added in the last hour has nothing here. It does NOT mean plan capture is unavailable.");
        }

        var unmet = facets.Where(f => !f.IsSatisfied && engineLimited?.Contains(f.Facet) != true).Select(f => PlanCaptureFacetLabel(f.Facet)).ToList();
        var limitText = engineLimited?.Contains("log_capture") == true
            ? "Azure HorizonDB does not hand out its server log. No setting or grant changes that."
            : engineLimited is { Count: > 0 }
            ? "Aurora before PostgreSQL 14 cannot log query ids, so no plan can be joined to a statement. This is an engine limit."
            : null;
        if (unmet.Count == 0 && limitText is not null)
        {
            return new PanelNoteText(
                "Plans cannot be captured on this server. " + limitText,
                "Every step you can change is in place. " + limitText + " The row for it says engine limit, and its detail has the full explanation.");
        }

        if (unmet.Count == 0)
        {
            return new PanelNoteText(
                "Every precondition for plan capture is met on this server.",
                "Every precondition for auto_explain capture is satisfied on this server, and a captured plan carries "
                + "the query id that joins it back to pg_stat_statements. That means plans CAN be captured, not that "
                + "this product is reading them, which is a separate thing: auto_explain writes to the server log, "
                + (isGoogle ? "which Darling reads from Google Cloud Logging."
                    : isAzureFlexible ? "which Darling reads through Azure. Azure leaves out a record of about 16,000 characters or more, so a large plan does not arrive."
                    : "which a SQL connection cannot read."));
        }

        if (isGoogle)
        {
            return new PanelNoteText(
                "Plan capture is not ready on this server. Not met: " + string.Join(", ", unmet) + ".",
                "At least one precondition is unmet, so no plans are captured here or they cannot be joined to a statement. "
                + "Read the rows in order. Each names the database flag to set. Darling reads the log from Google Cloud Logging, "
                + "which needs the server's Google resource name.");
        }

        if (isAzureFlexible)
        {
            return new PanelNoteText(
                "Plan capture is not ready on this server. Not met: " + string.Join(", ", unmet) + ".",
                "At least one precondition is unmet, so no plans are captured here or they cannot be joined to a statement. "
                + "Read the rows in order. Each names the server parameter to set. Darling reads the log files through Azure, "
                + "which needs the server's Azure resource id and logfiles.download_enable set to on.");
        }

        return new PanelNoteText(
            "Plan capture is not ready on this server. Not met: " + string.Join(", ", unmet) + "." + (limitText is null ? string.Empty : " " + limitText),
            "At least one precondition is unmet, so either no execution plans are being captured by auto_explain "
                + "here or the ones that are cannot be attributed. Read the rows in order: extension_available, "
                + "library_loaded, capture_threshold, plan_text_setting, plan_attribution, message_locale. Each names "
                + "the specific step and, on Aurora/RDS, whether it needs a parameter-group change and a reboot rather "
                + "than a SET. plan_attribution is the one that is easy to miss: auto_explain puts no query id in the "
                + "plan itself, so on a server that logs to stderr, without %Q directly after [%p] in log_line_prefix "
                + "no plan is stored at all. A target that logs to csvlog takes the id from the log's own query_id "
                + "column on PostgreSQL 14 or later, and has none before it. On Aurora, which does not let log_line_prefix "
                + "carry %Q, the step is log_destination = csvlog on PostgreSQL 14 or later, and the row's detail says so. "
                + "A target that logs only to jsonlog stores no plan. message_locale is the one that reaches further than this panel: it reports whether the "
                + "target writes its log messages in English, which every log read here matches, so an unmet one also "
                + "means the Blocking sub-tab's deadlock grid cannot be trusted to be empty for the healthy reason.");
    }

    /// <summary>
    /// Waits: <c>pg_wait_stats</c> (Aurora only) beside <c>pg_wait_sampling</c>, loaded together because the tab is read by
    /// comparing them (#3050). Read one after the other, so each keeps the single-read deadline.
    /// </summary>
    private async Task LoadPgWaitsAsync(ViewerLoadTimer? timer = null)
    {
        var (startUtc, endUtc) = GetWindowUtc();

        await RunPgSectionsAsync(
        [
            Section("wait statistics", PgWaitsNote, () => LoadPgWaitStatsAsync(startUtc, endUtc, timer), PgWaitStatsGrid),
            Section("wait sampling", PgWaitSamplingNote, () => LoadPgWaitSamplingAsync(startUtc, endUtc, timer), PgWaitSamplingGrid, PgWaitInsightsGrid),
            TrendSection("wait trend", PgWaitTrendNote, PgWaitTrendHost, 1, () => LoadPgWaitTrendAsync(startUtc, endUtc, timer)),
        ]);
    }

    private async Task LoadPgWaitStatsAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer)
    {
        var waitsGatedOff = PgCollectorIsGatedOff("pg_wait_stats");
        using var readFanOut = ViewerReadFanOut.Of(2);
        var dataStartTask = waitsGatedOff ? Task.FromResult<DateTime?>(null) : Timed(timer, "PostgreSQL wait stats data start read", StartPgDataStartProbe("pg_wait_stats", startUtc, endUtc));
        var rowsTask = waitsGatedOff
            ? Task.FromResult(new List<DarlingPgWaitReader.PgWaitRow>())
            : Timed(timer, "PostgreSQL wait stats read", _dataService.GetPgWaitStatsAsync(_server.ServerId, startUtc, endUtc, PgGridRowLimit));
        await AwaitReadWatchingProbeAsync(rowsTask, dataStartTask, "PostgreSQL Wait Stats");
        var rows = rowsTask.Result;
        readFanOut.Release();

        UpdateTruncationBanner(PgWaitStatsDataStartBanner, await DataStartOrNullAsync(dataStartTask, "PostgreSQL Wait Stats"), startUtc);
        ClientStep(timer, "PostgreSQL wait stats grid build", () => PgWaitStatsGrid.ItemsSource = rows.Select(PgDisplay.Wait).ToList());
        /* The note above says why there are no rows, so an empty grid is not drawn (#12805). */
        PgWaitStatsGridHost.Visibility = rows.Count > 0 ? Visibility.Visible : Visibility.Collapsed;
        PerformanceMonitor.Ui.EmptyState.SetMessage(PgWaitsNote, await WatchedPanelNoteAsync("pg_wait_stats", rows.Count,
            "No wait time was recorded for this server in this window.", startUtc, endUtc, timer));
    }

    /// <summary>I/O — <c>pg_stat_io</c>, differenced over the window.</summary>
    private async Task LoadPgIoAsync(ViewerLoadTimer? timer = null)
    {
        var (startUtc, endUtc) = GetWindowUtc();

        await RunPgSectionsAsync(
        [
            Section("I/O statistics", PgIoNote, () => LoadPgIoStatsAsync(startUtc, endUtc, timer), PgIoStatsGrid),
            Section("write statistics", PgWriteStatsNote, () => LoadPgWriteStatsAsync(startUtc, endUtc, timer), PgWriteStatsGrid),
            Section("SLRU caches", PgSlruNote, () => LoadPgSlruAsync(startUtc, endUtc, timer), PgSlruGrid),
            Section("buffer usage", PgBufferUsageNote, () => LoadPgBufferUsageAsync(startUtc, endUtc, timer), PgBufferUsageGrid),
            TrendSection("I/O trend", PgIoTrendNote, PgIoTrendHost, 1, () => LoadPgIoTrendAsync(startUtc, endUtc, timer)),
        ]);
    }

    private async Task LoadPgIoStatsAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer)
    {
        /* #8918: PostgreSQL 15 has no pg_stat_io, so there is nothing to read and the note says so instead of calling the window idle. */
        var ioGatedOff = PgCollectorIsGatedOff("pg_io_stats");
        using var readFanOut = ViewerReadFanOut.Of(3);
        var dataStartTask = ioGatedOff ? Task.FromResult<DateTime?>(null) : Timed(timer, "PostgreSQL io stats data start read", StartPgDataStartProbe("pg_io_stats", startUtc, endUtc));
        var rowsTask = ioGatedOff
            ? Task.FromResult(new List<DarlingPgIoReader.PgIoRow>())
            : Timed(timer, "PostgreSQL I/O read", _dataService.GetPgIoAsync(_server.ServerId, startUtc, endUtc, PgGridRowLimit));
        var timingTask = ioGatedOff
            ? Task.FromResult(DarlingPgIoTiming.Summary.Unknown)
            : Timed(timer, "PostgreSQL I/O timing setting read", _dataService.GetPgIoTimingAsync(_server.ServerId, startUtc, endUtc));
        await AwaitReadWatchingProbeAsync(Task.WhenAll(rowsTask, timingTask), dataStartTask, "PostgreSQL I/O Stats");
        var (rows, timing) = (rowsTask.Result, timingTask.Result);
        readFanOut.Release();

        ClientStep(timer, "PostgreSQL I/O stats grid build", () => PgIoStatsGrid.ItemsSource = PgDisplay.IoRows(rows, timing));
        UpdateTruncationBanner(PgIoStatsDataStartBanner, await DataStartOrNullAsync(dataStartTask, "PostgreSQL I/O Stats"), startUtc);
        ShowNote(PgIoNote, PgDisplay.IoTimingNote(rows, timing) is { } timingNote ? new PanelNoteText(timingNote, null) : await WatchedPanelNotePartsAsync("pg_io_stats", rows.Count,
            "No I/O was recorded in this window.",
            "No backend / object / context combination did any I/O in this window. This view needs "
            + "PostgreSQL 16 or newer, where pg_stat_io exists; below that the collector does not run and "
            + "the Overview tab says so.",
            startUtc, endUtc, timer));
    }

    /// <summary>
    /// The buffer pool panel (#2544). Needs the <c>pg_buffercache</c> extension, and the note says so when it is absent.
    /// </summary>
    private async Task LoadPgBufferUsageAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        if (PgCollectorIsGatedOff("pg_buffer_usage"))
        {
            PgBufferUsageGrid.ItemsSource = null;
            PerformanceMonitor.Ui.EmptyState.SetMessage(PgBufferUsageNote, PanelNote("pg_buffer_usage", 0, string.Empty));
            return;
        }

        var rows = await Timed(timer, "PostgreSQL buffer usage read", _dataService.GetPgBufferUsageAsync(_server.ServerId, startUtc, endUtc, PgGridRowLimit));

        /* #9508: a snapshot whose per-relation scan was skipped is one totals-only row; the grid lists relations only. */
        ClientStep(timer, "PostgreSQL buffer usage grid build", () => PgBufferUsageGrid.ItemsSource = rows.Where(r => !r.IsTotalsOnly).Select(PgDisplay.BufferUsage).ToList());

        var total = rows.Count == 0 ? 0L : rows[0].PoolBuffersTotal;
        var used = rows.Count == 0 ? 0L : rows[0].PoolBuffersUsed;

        if (rows.Count > 0 && rows[0].IsTotalsOnly)
        {
            PerformanceMonitor.Ui.EmptyState.SetMessage(PgBufferUsageNote, DarlingPgBufferUsageReader.BreakdownNote(rows[0].RelationBreakdown, total)
                + (rows[0].RelationBreakdown == DarlingPgBufferUsageReader.SkippedOverCap
                    ? $" Latest snapshot: {used:N0} of {total:N0} buffers in use ({(total == 0 ? 0 : 100.0 * used / total):N1}% of the pool)."
                    : string.Empty));
            return;
        }

        PerformanceMonitor.Ui.EmptyState.SetShortened(PgBufferUsageNote, rows.Count == 0
            ? PanelNoteParts("pg_buffer_usage", 0, BufferUsageEmptyText(
                await PgWatchedAsync("pg_buffer_usage", 0, startUtc, endUtc, timer), WatchedRange.EndsInThePast(endUtc, DateTime.UtcNow)), string.Empty).Text
            : $"Latest snapshot: {used:N0} of {total:N0} buffers in use "
              + $"({(total == 0 ? 0 : 100.0 * used / total):N1}% of the pool)"
              + (rows[0].RelationsInSnapshot > rows.Count
                  ? $", showing the largest {rows.Count:N0} of {rows[0].RelationsInSnapshot:N0} relations"
                  : string.Empty)
              + ". A low Avg Usage means memory held and little used.",
            rows.Count == 0
                ? null
                : "A Relation shown as " + DarlingPgBufferUsageReader.NotResolvedLabel + " or " + DarlingPgBufferUsageReader.SharedOrDroppedLabel
                  + " is usually a buffer in another database. Names are collected only in the database the collector connects to.");
    }

    /// <summary>
    /// Checkpoint, bgwriter and WAL change over the window (#2544). The note tells apart a gated collector, fewer than two
    /// samples, a statistics reset, and a restart, which blanks the checkpoint figures (#3955).
    /// </summary>
    private async Task LoadPgWriteStatsAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        if (PgCollectorIsGatedOff("pg_write_stats"))
        {
            PgWriteStatsGrid.ItemsSource = null;
            PerformanceMonitor.Ui.EmptyState.SetMessage(PgWriteStatsNote, PanelNote("pg_write_stats", 0, string.Empty));
            PgWriteStatsDataStartBanner.Visibility = Visibility.Collapsed;
            return;
        }

        var row = await Timed(timer, "PostgreSQL write stats read", _dataService.GetPgWriteStatsAsync(_server.ServerId, startUtc, endUtc));

        ClientStep(timer, "PostgreSQL write stats grid build", () => PgWriteStatsGrid.ItemsSource = row is null ? null : PgDisplay.WriteStatsRows(row, _server.EngineKind, _server.PostgresMajorVersion));
        /* #4966: the row already holds the window's first sample (WindowStartUtc), so it is the coverage start and needs no probe. */
        UpdateTruncationBanner(PgWriteStatsDataStartBanner, row?.WindowStartUtc, startUtc);
        if (row is null)
        {
            const string tooFewSamples = "A change needs two collections, so a newly added server shows nothing here yet.";
            PerformanceMonitor.Ui.EmptyState.SetMessage(PgWriteStatsNote,
                PgRangeNote(await PgWatchedAsync("pg_write_stats", 0, startUtc, endUtc, timer), tooFewSamples, tooFewSamples).Short);
            return;
        }

        PerformanceMonitor.Ui.EmptyState.SetShortened(PgWriteStatsNote,
            PgDisplay.WriteStatsShortNote(row, _server.EngineKind), PgDisplay.WriteStatsNote(row, _server.EngineKind));
    }

    /// <summary>The SLRU caches over the window (#13379), from the reads and the sentences get_pg_write_stats uses.</summary>
    private async Task LoadPgSlruAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        var (status, rows) = await Timed(timer, "PostgreSQL SLRU caches read",
            _dataService.GetPgSlruAsync(_server.ServerId, _server.PostgresMajorVersion, startUtc, endUtc));

        var shown = PgDisplay.SlruRows(status, rows);
        ClientStep(timer, "PostgreSQL SLRU caches grid build", () => PgSlruGrid.ItemsSource = shown);
        PgSlruGridHost.Visibility = shown.Count > 0 ? Visibility.Visible : Visibility.Collapsed;
        var (line, full) = PgDisplay.SlruNote(status, rows, _server.EngineKind, _server.PostgresMajorVersion, BannerTime);
        PerformanceMonitor.Ui.EmptyState.SetShortened(PgSlruNote, line, full);
        PgSlruNote.Visibility = line.Length > 0 ? Visibility.Visible : Visibility.Collapsed;
    }

    /// <summary>Replication — slot WAL retention and the xmin each slot pins.</summary>
    private async Task LoadPgReplicationAsync(ViewerLoadTimer? timer = null)
    {
        var (startUtc, endUtc) = GetWindowUtc();

        var patroni = Section("Patroni cluster", PgPatroniNote, () => LoadPgPatroniAsync(endUtc, timer), PgPatroniGrid, PgPatroniPromotionsGrid);
        await RunPgSectionsAsync(
        [
            /* The panel is hidden until a read says the server has a Patroni address, so a failed read has to show it. */
            patroni with { Failed = failure => { PgPatroniPanel.Visibility = Visibility.Visible; patroni.Failed(failure); } },
            Section("replication slots", PgReplicationNote, () => LoadPgSlotsAsync(startUtc, endUtc, timer), PgReplicationSlotsGrid),
            Section("replication standbys", PgReplicationStatsNote, () => LoadPgReplicationStatsAsync(startUtc, endUtc, timer), PgReplicationStatsGrid),
            Section("subscriptions", PgSubscriptionsNote, () => LoadPgSubscriptionsAsync(startUtc, endUtc, timer), PgSubscriptionsGrid),
        ]);
    }

    private async Task LoadPgSlotsAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer)
    {
        var rows = await Timed(timer, "PostgreSQL slots read", _dataService.GetPgSlotsAsync(_server.ServerId, startUtc, endUtc));

        var current = rows.Where(r => r.IsCurrent).ToList();
        ClientStep(timer, "PostgreSQL replication slots grid build", () => PgReplicationSlotsGrid.ItemsSource = current.Select(PgDisplay.Slot).ToList());
        var (slotShort, slotFull) = PgRangeNote(await PgWatchedAsync("pg_replication_slots", rows.Count, startUtc, endUtc, timer),
            "This server has no replication slots.",
            "This server has no replication slots, so nothing is retaining WAL or pinning an xmin on their "
            + "account. Zero rows is the healthy answer here, not a missing read.");
        var note = PanelNoteParts("pg_replication_slots", current.Count, slotShort, slotFull,
            ClearedRows.Slot(rows.Where(r => !r.IsCurrent).Select(r => r.SlotName).OrderBy(n => n, StringComparer.Ordinal).ToList()));
        /* #12755: says so when no slot is logical, so the dashes read as nothing to decode. */
        var noLogical = current.Count > 0 && current.All(r => r.SlotType != "logical") ? DarlingPgSlotReader.NoLogicalSlotNote : "";
        ShowNote(PgReplicationNote, note, noLogical.Length > 0 ? " " + noLogical : "");
    }

    /// <summary>The Patroni cluster and its promotions (#12875). Neither grid shows for a server with no Patroni address.</summary>
    private async Task LoadPgPatroniAsync(DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        if (PgCollectorIsGatedOff("pg_patroni_cluster"))
        {
            PgPatroniPanel.Visibility = Visibility.Collapsed;
            return;
        }

        try
        {
            var read = await Timed(timer, "PostgreSQL Patroni read", _dataService.GetPgPatroniAsync(_server.ServerId, endUtc));

            if (read is null)
            {
                PgPatroniPanel.Visibility = Visibility.Collapsed;
                return;
            }

            PgPatroniGrid.ItemsSource = PgDisplay.PatroniMembers(read.Snapshot?.Members ?? []);
            PgPatroniPromotionsGrid.ItemsSource = PgDisplay.PatroniPromotions(read.History);
            var note = PgDisplay.PatroniNote(read.Snapshot, read.Run, endUtc, read.RunRead);
            ShowNote(PgPatroniNote, new PanelNoteText(note, null));
            PgPatroniNote.Visibility = note.Length == 0 ? Visibility.Collapsed : Visibility.Visible;
            var historyNote = PgDisplay.PatroniHistoryNote(read.HistoryRun, read.HistoryTruncated, read.HistoryRunRead, read.HistoryRead);
            ShowNote(PgPatroniPromotionsNote, historyNote);
            PgPatroniPromotionsNote.Visibility = historyNote.Text.Length == 0 ? Visibility.Collapsed : Visibility.Visible;
            PgPatroniPanel.Visibility = Visibility.Visible;
        }
        catch (PostgresException ex) when (ex.SqlState is PostgresErrorCodes.UndefinedTable or PostgresErrorCodes.UndefinedColumn)
        {
            PgPatroniPanel.Visibility = Visibility.Collapsed;
        }
    }

    /// <summary>
    /// The subscriber side of logical replication (#12101), beneath the standbys grid: each subscription's state, lag and the errors that accrued in the window.
    /// A server with no subscription is the common case and the note says so. The collector runs every five minutes on a writer, so a standby or an Aurora reader (where the subscriptions are replicated and no worker runs) shows the role note.
    /// </summary>
    private async Task LoadPgSubscriptionsAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        if (PgCollectorIsGatedOff("pg_subscription_stats"))
        {
            PgSubscriptionsGrid.ItemsSource = null;
            ShowNote(PgSubscriptionsNote, PanelNoteParts("pg_subscription_stats", 0, string.Empty, string.Empty));
            return;
        }

        var stored = await Timed(timer, "PostgreSQL subscriptions read", _dataService.GetPgSubscriptionsAsync(_server.ServerId, startUtc, endUtc));
        var rows = PgDisplay.Subscriptions(stored);

        ClientStep(timer, "PostgreSQL subscriptions grid build", () => PgSubscriptionsGrid.ItemsSource = rows);

        var stalled = rows.Count(r => r.IsStalled);
        var (subscriptionShort, subscriptionFull) = PgRangeNote(await PgWatchedAsync("pg_subscription_stats", rows.Count, startUtc, endUtc, timer),
            "This server has no logical replication subscription in this window.",
            "This server has no logical replication subscription in this window, so there is no subscriber to fall behind. Zero rows is the healthy answer here, not a missing read.");
        ShowNote(PgSubscriptionsNote, rows.Count == 0
            ? PanelNoteParts("pg_subscription_stats", 0, subscriptionShort, subscriptionFull)
            : new PanelNoteText($"{CountText.Plural(rows.Count, "subscription")}, {stalled} with no apply worker or with errors that continue"
              + (stalled == 0 ? "" : " (tinted, listed first)")
              + ". A blank error count means the server is older than PostgreSQL 15, so it is unknown.",
                "The error columns count the whole window. A subscription whose errors stopped is not flagged, and a disabled one is flagged only when it logged errors."));
    }

    /// <summary>
    /// Connected standbys (#2544). Zero rows on a replica is correct: <c>pg_stat_replication</c> is the primary-side view.
    /// The note leads with the worst lag reached, because a current sample can hide a daily drift.
    /// </summary>
    private async Task LoadPgReplicationStatsAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        if (PgCollectorIsGatedOff("pg_replication_stats"))
        {
            PgReplicationStatsGrid.ItemsSource = null;
            PerformanceMonitor.Ui.EmptyState.SetMessage(PgReplicationStatsNote, PanelNote("pg_replication_stats", 0, string.Empty));
            PgReplicationStatsDataStartBanner.Visibility = Visibility.Collapsed;
            return;
        }

        using var readFanOut = ViewerReadFanOut.Of(2);
        var dataStartTask = Timed(timer, "PostgreSQL replication stats data start read", StartPgDataStartProbe("pg_replication_stats", startUtc, endUtc));
        var rowsTask = Timed(timer, "PostgreSQL replication stats read", _dataService.GetPgReplicationStatsAsync(_server.ServerId, startUtc, endUtc, PgGridRowLimit));
        await AwaitReadWatchingProbeAsync(rowsTask, dataStartTask, "PostgreSQL Replication Stats");
        var rows = rowsTask.Result;
        readFanOut.Release();

        ClientStep(timer, "PostgreSQL replication stats grid build", () => PgReplicationStatsGrid.ItemsSource = PgDisplay.ReplicationStatRows(rows));
        UpdateTruncationBanner(PgReplicationStatsDataStartBanner, await DataStartOrNullAsync(dataStartTask, "PostgreSQL Replication Stats"), startUtc);

        var worst = rows.Count == 0 ? 0L : rows.Max(r => r.WorstReplayBytesBehind ?? 0L);
        var flapping = rows.Count(r => r.TotalSamples > 0 && r.Samples < r.TotalSamples);

        PerformanceMonitor.Ui.EmptyState.SetShortened(PgReplicationStatsNote, rows.Count == 0
            ? await ReplicationStatsEmptyNoteAsync(startUtc, endUtc, timer)
            : PgDisplay.ReplicationStatsNote(rows.Count, flapping, worst),
            rows.Count == 0
                ? null
                : "Compare standbys by bytes behind. The time lag can stay low while a large backlog builds.");
    }

    /// <summary>#9112: the PostgreSQL Storage tab's two store reads, so a test can hand the tab reads that take a known time. The product uses the data service's.</summary>
    internal sealed record PgStorageTabReads(
        Func<DateTime, DateTime, int, Task<List<DarlingPgTableBloatReader.PgTableBloatRow>>> TableBloat,
        Func<DateTime, DateTime, int, Task<List<DarlingPgIndexUsageReader.PgIndexUsageRow>>> IndexUsage);

    /// <summary>A test's stand-in for the Storage tab's reads; null in the product.</summary>
    internal PgStorageTabReads? PgStorageReadsOverride { get; set; }

    private PgStorageTabReads PgStorageReads => PgStorageReadsOverride ?? new PgStorageTabReads(
        (startUtc, endUtc, limit) => _dataService.GetPgTableBloatAsync(_server.ServerId, startUtc, endUtc, limit),
        (startUtc, endUtc, limit) => _dataService.GetPgIndexUsageAsync(_server.ServerId, startUtc, endUtc, limit));

    /// <summary>
    /// Storage: table bloat, index usage and the predicate panel, which drives the hypothetical-index experiment (#2612),
    /// all loaded by this tab (#3050).
    /// </summary>
    private async Task LoadPgStorageAsync(ViewerLoadTimer? timer = null)
    {
        var (startUtc, endUtc) = GetWindowUtc();

        await RunPgSectionsAsync(
        [
            Section("table bloat and index usage", PgTableBloatNote, () => LoadPgStorageMainAsync(startUtc, endUtc, timer), PgTableBloatGrid, PgIndexUsageGrid),
            Section("column statistics", PgColumnStatsNote, () => LoadPgColumnStatsAsync(startUtc, endUtc, timer), PgColumnStatsGrid),
            Section("index bloat", PgIndexBloatNote, () => LoadPgIndexBloatAsync(startUtc, endUtc, timer), PgIndexBloatGrid),
            Section("index candidates", PgIndexCandidatesNote, () => LoadPgIndexCandidatesAsync(startUtc, endUtc), PgIndexCandidatesGrid),
            Section("predicate statistics", PgPredicateStatsNote, () => LoadPgPredicateStatsAsync(startUtc, endUtc, timer), PgPredicateStatsGrid),
            Section("capacity forecast", PgCapacityForecastNote, () => LoadPgCapacityForecastAsync(endUtc, timer), PgCapacityForecastGrid, PgDatabaseGrowthGrid),
            Section("sequence capacity", PgSequenceCapacityNote, () => LoadPgSequenceCapacityAsync(startUtc, endUtc, timer), PgSequenceCapacityGrid),
            Section("index gaps", PgIndexGapsNote, () => LoadPgIndexGapsAsync(startUtc, endUtc, timer), PgIndexGapsGrid),
            Section("disk usage", PgDiskUsageNote, () => LoadPgDiskUsageAsync(startUtc, endUtc, timer), PgDiskUsageGrid),
            Section("scheduled jobs", PgCronJobsNote, () => LoadPgCronJobsAsync(startUtc, endUtc, timer), PgCronJobsGrid),
        ]);
    }

    private async Task LoadPgStorageMainAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer)
    {
        /* Two reads, and the two data-start probes (#4966) started beside them: priced together. */
        using var readFanOut = ViewerReadFanOut.Of(4);

        var bloatTask = Timed(timer, "PostgreSQL table bloat read", PgStorageReads.TableBloat(startUtc, endUtc, PgGridRowLimit));
        var indexTask = Timed(timer, "PostgreSQL index usage read", PgStorageReads.IndexUsage(startUtc, endUtc, PgGridRowLimit));

        var bloatStartTask = PgCollectorIsGatedOff("pg_table_bloat_stats") ? Task.FromResult<DateTime?>(null) : Timed(timer, "PostgreSQL table bloat stats data start read", StartPgDataStartProbe("pg_table_bloat_stats", startUtc, endUtc));
        var indexStartTask = PgCollectorIsGatedOff("pg_index_usage_stats") ? Task.FromResult<DateTime?>(null) : Timed(timer, "PostgreSQL index usage stats data start read", StartPgDataStartProbe("pg_index_usage_stats", startUtc, endUtc));

        /* #5022: a join that throws skips the banner step, so each probe is watched. */
        await AwaitReadWatchingProbeAsync(
            AwaitReadWatchingProbeAsync(
                Task.WhenAll(bloatTask, indexTask),
                bloatStartTask, "PostgreSQL Table Bloat"),
            indexStartTask, "PostgreSQL Index Usage");

        /* Released here, before any banner await. */
        readFanOut.Release();
        ViewerReadScope.Current.ThrowIfCancellationRequested(); // an answer for a range no longer shown is not drawn

        var bloatStart = await DataStartAnswerAsync(bloatStartTask, "PostgreSQL Table Bloat");
        var indexStart = await DataStartAnswerAsync(indexStartTask, "PostgreSQL Index Usage");
        /* #12948: up to two asks, priced together. */
        using var askFanOut = ViewerReadFanOut.Of(2);
        var bloatAsk = PgWatchedAsync("pg_table_bloat_stats", bloatTask.Result.Count, startUtc, endUtc, timer);
        var indexAsk = PgWatchedAsync("pg_index_usage_stats", indexTask.Result.Count, startUtc, endUtc, timer);
        await Task.WhenAll(bloatAsk, indexAsk);
        askFanOut.Release();
        var bloatWatched = await bloatAsk;
        var indexWatched = await indexAsk;
        UpdateTruncationBanner(PgTableBloatDataStartBanner, bloatStart.Start, startUtc);
        UpdateTruncationBanner(PgIndexUsageDataStartBanner, indexStart.Start, startUtc);

        var bloat = bloatTask.Result;
        var indexes = indexTask.Result;

        var bloatRows = bloat.Select(PgDisplay.TableBloat).ToList();
        ClientStep(timer, "PostgreSQL table bloat grid build", () => PgTableBloatGrid.ItemsSource = bloatRows);

        /* #8943: both collectors are gated off on a read replica, so an empty panel there is not the healthy answer. The collection_log runs
           say which empty panels come from a collector that ran (a primary with nothing over the floor) and which from one that never did. */
        var storageEmpty = StorageEmptyTexts(
            bloatRows.Count == 0 || indexes.Count == 0 ? await Timed(timer, "PostgreSQL storage collector runs read", ReadStorageCollectorRunsAsync(startUtc, endUtc)) : null, _pgOffline);
        /* #12948: the healthy sentence is cut to what was watched; a writer-only sentence is no all-clear and stays. */
        string Held(WatchVerdict? watched, string text) =>
            text is TableBloatHealthyEmptyText or IndexUsageHealthyEmptyText ? PgRangeNote(watched, text, text).Short : text;

        /* The suppression count is stated ON THE PANEL rather than left to the per-row Confidence column,
           because the usual cause is a single instance-wide permissions gap: every row is suppressed for
           the same reason, and saying it once above the grid is what gets it fixed. Counted from the
           PROJECTED rows so the sentence and the grid cannot disagree about which rows were suppressed. */
        var suppressed = bloatRows.Count(r => r.EstimateSuppressed);

        PerformanceMonitor.Ui.EmptyState.SetMessage(PgTableBloatNote, PgCollectorIsGatedOff("pg_table_bloat_stats")
            ? PanelNote("pg_table_bloat_stats", 0, string.Empty)
            : bloatRows.Count == 0
                /* #12033: the replica sentence is this panel's empty-state note, and only when no rows are stored: a failover moves the role. */
                ? PanelGap(null, PgCollectorReplicaGap("pg_table_bloat_stats"), bloatRows.Count) ?? Held(bloatWatched, storageEmpty.TableBloat)
                : PgDisplay.TableBloatNote(bloatRows.Count, suppressed));

        ClientStep(timer, "PostgreSQL index usage grid build", () => PgIndexUsageGrid.ItemsSource = indexes.Select(PgDisplay.IndexUsage).ToList());
        PerformanceMonitor.Ui.EmptyState.SetMessage(PgIndexUsageNote, PgCollectorIsGatedOff("pg_index_usage_stats")
            ? PanelNote("pg_index_usage_stats", 0, string.Empty)
            : indexes.Count == 0
                ? PanelGap(null, PgCollectorReplicaGap("pg_index_usage_stats"), indexes.Count) ?? Held(indexWatched, storageEmpty.IndexUsage)
                : "Scans count from the last statistics reset. Check Can It Go? and a long window before you drop an index. "
                  + "Lists indexes of 64 KB or more.");
    }

    /// <summary>
    /// Loads the index candidate list for the window (#12277 part C). A failure shows its sentence on the panel and never breaks the tab. It lives with the other PostgreSQL loaders: the
    /// panel rules and the check button are in <c>ViewerServerTab.PgIndexCandidates.cs</c>.
    /// </summary>
    private async Task LoadPgIndexCandidatesAsync(DateTime startUtc, DateTime endUtc)
    {
        try
        {
            var hasLogin = await _dataService.HasHypotheticalIndexLoginAsync(_server.ServerId);
            _pgCandidateLoginReason = hasLogin switch
            {
                true => null,
                false => HypotheticalIndexLoginText.NoLogin(_server.DisplayName),
                null => "Whether this server has a hypothetical-index login could not be read from the store.",
            };

            var read = await _dataService.GetPgIndexCandidatesAsync(_server.ServerId, _server.DisplayName, startUtc, endUtc);
            ViewerReadScope.Current.ThrowIfCancellationRequested();
            var rows = read.Candidates.Take(PgIndexCandidateListLimit).ToList();

            _pgCandidateSelection = new PgIndexCandidateSelection(rows, _pgCandidateLoginReason);
            _pgCandidateSelection.Changed += UpdatePgCandidateButton;
            PgIndexCandidatesGrid.ItemsSource = _pgCandidateSelection.Rows;

            /* A new window ranks new candidates, so the result of the last check is no longer about this list (#12336). */
            PgIndexCandidateResultsGrid.ItemsSource = null;
            PerformanceMonitor.Ui.EmptyState.SetMessage(PgIndexCandidateResultsNote, string.Empty);

            PerformanceMonitor.Ui.EmptyState.SetMessage(PgIndexCandidatesNote, PgIndexCandidateNote.Compose(read.Sources, read.Candidates.Count, rows.Count, read.Notes));

            UpdatePgCandidateButton();
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _pgCandidateSelection = null;
            PgIndexCandidatesGrid.ItemsSource = null;
            /* A new window ranks new candidates, so the result of the last check is no longer about this list (#12336). */
            PgIndexCandidateResultsGrid.ItemsSource = null;
            PerformanceMonitor.Ui.EmptyState.SetMessage(PgIndexCandidateResultsNote, string.Empty);

            PerformanceMonitor.Ui.EmptyState.SetMessage(PgIndexCandidatesNote, $"The index candidates could not be read: {ex.Message}");
            UpdatePgCandidateButton();
        }
    }

    /// <summary>The panel lists the busiest candidates only: the check takes ten, so a longer list is a scroll with nothing behind it.</summary>
    private const int PgIndexCandidateListLimit = 50;

    /// <summary>
    /// When the server runs out of disk, IDs, sequence values and connections, and how fast its databases grow (#12770), as of the window's end.
    /// A failure shows its sentence on the panel and never breaks the tab.
    /// </summary>
    private async Task LoadPgCapacityForecastAsync(DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        try
        {
            var result = await Timed(timer, "PostgreSQL capacity forecast read", _dataService.GetPgCapacityForecastAsync(_server.ServerId, endUtc));
            PgCapacityForecastGrid.ItemsSource = PgCapacityDisplay.Forecast(result);
            PgDatabaseGrowthGrid.ItemsSource = PgCapacityDisplay.Growth(result);
            ShowNote(PgCapacityForecastNote, new PanelNoteText("Computed from the stored history. A date is at most 365 days ahead.", null));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            PgCapacityForecastGrid.ItemsSource = null;
            PgDatabaseGrowthGrid.ItemsSource = null;
            ShowNote(PgCapacityForecastNote, new PanelNoteText($"The capacity forecast could not be read: {ex.Message}", null));
        }
    }

    /// <summary>
    /// Sequence and key column range headroom (#12052). The collector runs daily, so a shorter window may hold no row.
    /// </summary>
    private async Task LoadPgSequenceCapacityAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        if (PgCollectorIsGatedOff("pg_sequence_capacity"))
        {
            PgSequenceCapacityGrid.ItemsSource = null;
            ShowNote(PgSequenceCapacityNote, PanelNoteParts("pg_sequence_capacity", 0, string.Empty, string.Empty));
            return;
        }

        var stored = await Timed(timer, "PostgreSQL sequence capacity read", _dataService.GetPgSequenceCapacityAsync(_server.ServerId, startUtc, endUtc));
        var rows = PgDisplay.SequenceCapacity(stored).Take(PgGridRowLimit).ToList();

        ClientStep(timer, "PostgreSQL sequence capacity grid build", () => PgSequenceCapacityGrid.ItemsSource = rows);

        var graded = rows.Count(r => r.Rank > 0);
        var flagged = rows.Count(r => r.Rank > 1);
        var unreadable = rows.Count(r => r.Band == "not readable");

        ShowNote(PgSequenceCapacityNote, rows.Count == 0
            ? await WatchedPanelNotePartsAsync("pg_sequence_capacity", 0,
                "No sequence was collected for this server in this window.",
                "No sequence was collected for this server in this window. The collector runs once a day, so a window shorter than a day can hold no "
                + "row. A server with no sequences at all reads the same way.", startUtc, endUtc, timer)
            : new PanelNoteText($"{CountText.Plural(rows.Count, "sequence")}, {graded} graded, {flagged} at warning or critical"
              + (unreadable == 0 ? "" : $", {unreadable} not readable by the monitoring login, so not checked. The Note column names the grant")
              + "." + PgDisplay.SequenceRateNote(stored),
                "Percent is measured from the sequence's minimum, and an int4 key on a bigint sequence ends at the column's own limit. "
                + "Days left needs two stored samples at least 12 hours apart and uses the pace between the oldest and newest."));
    }

    /// <summary>
    /// Duplicate and overlapping indexes and unindexed foreign keys (#12137). The collector runs daily and stores only
    /// findings, so an empty list may mean it has not run yet.
    /// </summary>
    private async Task LoadPgIndexGapsAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        if (PgCollectorIsGatedOff("pg_index_gaps"))
        {
            PgIndexGapsGrid.ItemsSource = null;
            ShowNote(PgIndexGapsNote, PanelNoteParts("pg_index_gaps", 0, string.Empty, string.Empty));
            return;
        }

        var stored = await Timed(timer, "PostgreSQL index gaps read", _dataService.GetPgIndexGapsAsync(_server.ServerId, startUtc, endUtc));
        var found = PgDisplay.IndexGaps(stored);
        var rows = found.Take(PgGridRowLimit).ToList();

        ClientStep(timer, "PostgreSQL index gaps grid build", () => PgIndexGapsGrid.ItemsSource = rows);

        var droppable = found.Count(r => r.CanItGo == "Yes");
        var foreignKeys = found.Count(r => r.Kind == "Foreign key");
        var replicaNote = rows.Count == 0 ? null : await _dataService.GetPgIndexReplicaNoteAsync(_server.ServerId);

        ShowNote(PgIndexGapsNote, rows.Count == 0
            ? await WatchedPanelNotePartsAsync("pg_index_gaps", 0,
                "No duplicate index, overlapping index or foreign key without an index was stored in this window.",
                "No finding was stored in this window. The collector runs once a day and stores a row only for a finding, so an empty list is either a schema with none or a collector "
                + "that has not run yet. Collector health on the Overview tab lists its runs.", startUtc, endUtc, timer)
            : new PanelNoteText($"{CountText.Plural(found.Count - foreignKeys, "redundant index", "redundant indexes")} ({droppable} droppable), {CountText.Plural(foreignKeys, "foreign key")} without an index"
              + (found.Count > rows.Count ? $", {rows.Count} of {found.Count:N0} listed" : string.Empty)
              + ". Scans count from the last statistics reset. Check an index's use before you drop it with DROP INDEX CONCURRENTLY."
              + (replicaNote is null ? string.Empty : " " + replicaNote),
                "A count of 0 right after a reset says little. A blank count means the usage collector has no row for the index."));
    }

    /// <summary>
    /// What a self-hosted server uses on its own disk and whether its WAL archiver keeps up (#12096, #12097): the newest snapshot as one line per part.
    /// The collector runs every five minutes and skips Aurora, which has no local WAL volume.
    /// </summary>
    private async Task LoadPgDiskUsageAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        if (PgCollectorIsGatedOff("pg_disk_usage"))
        {
            PgDiskUsageGrid.ItemsSource = null;
            ShowNote(PgDiskUsageNote, PanelNoteParts("pg_disk_usage", 0, string.Empty, string.Empty));
            return;
        }

        var stored = await Timed(timer, "PostgreSQL disk usage read", _dataService.GetPgDiskUsageAsync(_server.ServerId, startUtc, endUtc));
        var rows = PgDisplay.DiskUsage(stored);

        ClientStep(timer, "PostgreSQL disk usage grid build", () => PgDiskUsageGrid.ItemsSource = rows);

        ShowNote(PgDiskUsageNote, rows.Count == 0
            ? await WatchedPanelNotePartsAsync("pg_disk_usage", 0,
                "No disk usage snapshot was collected for this server in this window.",
                "No disk usage snapshot was collected for this server in this window. The collector runs every five minutes, so a server it has not reached yet has none.", startUtc, endUtc, timer)
            : new PanelNoteText("The latest snapshot. A blank part could not be read by the monitoring login, so it is unknown.",
                "This grid has no volume free space, because core PostgreSQL has no function that returns it. Capacity Forecast uses it where the host statistics or the cloud metrics collect it."));
    }

    /// <summary>
    /// The pg_cron jobs with the outcome of the runs that finished in the window (#12103). Only finished runs are stored, so a job that hangs shows no failure until it ends.
    /// The note names the empty reasons the grid cannot tell apart: pg_cron not installed, the monitoring login unable to read the cron schema, or a window with no run.
    /// </summary>
    private async Task LoadPgCronJobsAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        if (PgCollectorIsGatedOff("pg_cron_job_runs"))
        {
            PgCronJobsGrid.ItemsSource = null;
            ShowNote(PgCronJobsNote, PanelNoteParts("pg_cron_job_runs", 0, string.Empty, string.Empty));
            return;
        }

        var stored = await Timed(timer, "PostgreSQL pg_cron jobs read", _dataService.GetPgCronJobsAsync(_server.ServerId, startUtc, endUtc));
        var rows = PgDisplay.PgCronJobs(stored).Take(PgGridRowLimit).ToList();

        ClientStep(timer, "PostgreSQL pg_cron jobs grid build", () => PgCronJobsGrid.ItemsSource = rows);

        var failing = rows.Count(r => r.Failures > 0);
        var counts = $"{CountText.Plural(rows.Count, "job")}, {failing} with a failed run in this window, failing jobs first. ";

        if (await Timed(timer, "PostgreSQL pg_cron hidden jobs read", _dataService.GetPgCronJobsHiddenAsync(_server.ServerId, startUtc, endUtc)))
        {
            var past = WatchedRange.EndsInThePast(endUtc, DateTime.UtcNow);
            ShowNote(PgCronJobsNote, new PanelNoteText(
                (rows.Count == 0 ? string.Empty : counts) + (past ? "Jobs of other logins may have been hidden in this range." : "Jobs of other logins may be hidden."),
                past ? PgCronJobRunsCollector.JobsHiddenThenNote : PgCronJobRunsCollector.JobsHiddenNote));
            return;
        }

        ShowNote(PgCronJobsNote, rows.Count == 0
            ? await WatchedPanelNotePartsAsync("pg_cron_job_runs", 0,
                "No pg_cron job or finished run was collected for this server in this window.",
                "No pg_cron job or finished run was collected for this server in this window. pg_cron may not be installed, or the monitoring login may lack "
                + "GRANT USAGE ON SCHEMA cron and SELECT on cron.job and cron.job_run_details, which pg_monitor does not cover. "
                + "It also needs a policy on each table to see the jobs of other logins: " + PgCronJobRunsCollector.PolicyStatements + " The collector runs every five minutes.", startUtc, endUtc, timer, setupInText: true)
            : new PanelNoteText(counts
              + "Only finished runs are stored, so a job that hangs shows no failure until it ends.", null));
    }

    /// <summary>The empty-panel sentence for the 1 MB table bloat panel when its collector ran for this server in the window.</summary>
    internal const string TableBloatHealthyEmptyText =
        "No table of at least 1 MB was measured on this server in this window. Below that floor "
        + "bloat is not an actionable amount of space, so zero rows here is the healthy answer "
        + "rather than a missing read.";

    /// <summary>The empty-panel sentence for the 64 KB index usage panel when its collector ran for this server in the window.</summary>
    internal const string IndexUsageHealthyEmptyText =
        "No index of at least 64 KB was recorded on this server in this window. Below that floor "
        + "an index costs effectively nothing to keep, so zero rows here is the healthy answer "
        + "rather than a missing read.";

    /// <summary>
    /// #8943: the empty text for a writer-only collector with no run in the window (a replica, or collection off).
    /// The store does not record which server is the writer, so none is named.
    /// </summary>
    internal static string WriterOnlyEmptyText(string collectorName, string panel) =>
        $"No {collectorName} run is recorded for this server in this window, so this panel was not measured. "
        + $"The {panel} collector is gated off on a read replica, so it is collected on the writer only: "
        + "if this server is a replica, read these figures from the writer. "
        + "If it is not a replica, check Collection Health on the Overview tab.";

    /// <summary>
    /// #8943: the two Storage empty sentences. Null <paramref name="runs"/> makes no claim. A collector with no run gets
    /// <see cref="WriterOnlyEmptyText"/>. An offline server gets no healthy sentence (#13529).
    /// </summary>
    internal static (string TableBloat, string IndexUsage) StorageEmptyTexts(IReadOnlyList<ViewerDataService.PostgresCollectorLogFacts>? runs, bool offline)
    {
        bool Ran(string name) => runs is null || runs.Any(r => string.Equals(r.CollectorName, name, StringComparison.Ordinal) && r.Runs > 0);

        if (offline)
        {
            return (
                Ran("pg_table_bloat_stats") ? OfflineEmptyText : OfflineNotMeasuredText,
                Ran("pg_index_usage_stats") ? OfflineEmptyText : OfflineNotMeasuredText);
        }

        return (
            Ran("pg_table_bloat_stats") ? TableBloatHealthyEmptyText : WriterOnlyEmptyText("pg_table_bloat_stats", "table bloat"),
            Ran("pg_index_usage_stats") ? IndexUsageHealthyEmptyText : WriterOnlyEmptyText("pg_index_usage_stats", "index usage"));
    }

    /// <summary>#8943: the collection_log facts for the two Storage collectors, or null when the read fails.</summary>
    private async Task<IReadOnlyList<ViewerDataService.PostgresCollectorLogFacts>?> ReadStorageCollectorRunsAsync(DateTime startUtc, DateTime endUtc)
    {
        try
        {
            return await _dataService.GetPostgresCollectorLogFactsAsync(
                _server.ServerId, startUtc, endUtc, new[] { "pg_table_bloat_stats", "pg_index_usage_stats" });
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }
    }

    /// <summary>
    /// Estimated index bloat (#3234). The note leads with reclaimable bytes, not percentage, and states the estimate's
    /// accuracy. A healthy index measures about 90 density, not 100.
    /// <para>Rows with no answer sort first, so the note prints coverage from a separate uncapped query
    /// (<see cref="PgIndexBloatCoverage"/>, #3278), on the populated path too.</para>
    /// <para>The grid joins two reads so answers are reached when unanswered rows exceed the cap (#3431, #3434):
    /// <see cref="PgIndexBloatGridBudget"/> reserves part of <see cref="PgGridRowLimit"/> for answered rows.</para>
    /// </summary>
    private async Task LoadPgIndexBloatAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        if (PgCollectorIsGatedOff("pg_index_bloat"))
        {
            PgIndexBloatGrid.ItemsSource = null;
            PerformanceMonitor.Ui.EmptyState.SetMessage(PgIndexBloatNote, PanelNote("pg_index_bloat", 0, string.Empty));
            return;
        }

        /* TWO READS, and the second one is the entire fix (#3434). The default page is #3278's
           answerless-first order, unchanged, and it is where the answerless block comes from. The
           answered_only page is the answered population ranked by reclaimable bytes with nothing ahead of
           it, which is the only route to those rows: they sort behind every answerless row, so a single
           capped page reaches none of them at any cap while that leading block is larger than the cap.

           BOTH at PgGridRowLimit rather than the second at its reserve, because the reserve is a FLOOR
           under the answers and not a ceiling - a server whose answerless population is small still shows
           the same long ranking it always did, and that only works if the second read fetched it.

           CONCURRENT, under a DECLARED fan-out width, because the scope is what prices the reads rather
           than what permits them: ViewerCommandDeadlines hands each command a deadline computed from the
           width the context declares, so two reads issued together without a scope are priced as if each
           were alone and share a deadline neither can meet under the other's contention. LoadPgStorageAsync
           releases its own width before calling this, so the enclosing count here is one and Of(2) is the
           real concurrency. */
        using var readFanOut = ViewerReadFanOut.Of(2);

        var leadingPageTask = Timed(timer, "PostgreSQL index bloat read", _dataService.GetPgIndexBloatAsync(
            _server.ServerId, startUtc, endUtc, PgGridRowLimit));

        var answeredPageTask = Timed(timer, "PostgreSQL index bloat read", _dataService.GetPgIndexBloatAsync(
            _server.ServerId, startUtc, endUtc, PgGridRowLimit, answeredOnly: true));

        await Task.WhenAll(leadingPageTask, answeredPageTask);

        /* Released at the JOIN, not at the closing brace: the coverage census below does not contend with
           two reads that have already finished, and leaving the width declared would price it as if it
           did. Same reason the caller releases before reaching this method. */
        readFanOut.Release();

        /* The composition, its figures and the sentence stating them, as ONE value - so this panel counts
           nothing itself. Whatever the grid shows changes what the row count MEANS, and that count feeds
           both the census below and the prose beside it; a figure derived here from either read rather
           than from the composed page is how a note comes to describe a population the grid is not
           showing, which is the defect this panel is being fixed for arriving one layer in. */
        var page = PgIndexBloatGridBudget.Compose(
            leadingPageTask.Result,
            answeredPageTask.Result,
            r => r.SkippedReason is not null,
            r => r.EstimatedReclaimableBytes ?? 0L,
            PgGridRowLimit);

        var rows = page.Rows;

        ClientStep(timer, "PostgreSQL index bloat grid build", () => PgIndexBloatGrid.ItemsSource = PgDisplay.IndexBloatRows(rows));

        /* #12033: this collector runs on the writer only, and the role moves on a failover, so the read above always runs and the replica
           sentence is the note only when no rows are stored. The coverage census below says nothing a replica's empty panel needs. */
        if (PanelGap(null, PgCollectorReplicaGap("pg_index_bloat"), rows.Count) is { } replicaNote)
        {
            PerformanceMonitor.Ui.EmptyState.SetMessage(PgIndexBloatNote, replicaNote);
            return;
        }

        /* The SAME classifier the MCP tool calls, deliberately (#3278). The panel and the tool answering
           the same question differently is how a defect gets fixed in one surface and left in the other,
           and every figure that makes this answer a POPULATION figure rather than a page one is in there -
           so neither surface authors it.

           Handed the COMPOSED row count, which is what the grid displays: the census prints that figure
           as "rows returned", and the number beside that label has to be the number of rows on screen. */
        var coverage = await Timed(timer, "PostgreSQL index bloat coverage read", _dataService.GetPgIndexBloatCoverageAsync(
            _server.ServerId, endUtc, rows.Count));

        PerformanceMonitor.Ui.EmptyState.SetShortened(PgIndexBloatNote, rows.Count == 0
            /* The coverage verdict, not a guess at the cause: a missing pg_stats grant is only one of them. */
            ? "Nothing recorded in this window, so nothing is known about bloat. Only B-tree indexes are covered. " + coverage.Message
            : PgDisplay.IndexBloatSummary(rows, page.ReclaimableBytesShown)
              + (coverage.Arm is PgIndexBloatCoverageArm.PartialCoverage or PgIndexBloatCoverageArm.NothingTrusted
                  ? ", and some indexes have no trusted estimate"
                  : string.Empty)
              + ". No index page is read. Confirm with pgstatindex (Exact Measurement) before a REINDEX. It reads every page, so run it on one index at a time."
              /* The grid's own counts before the server's (#3434), and coverage on the populated path too. */
              + "  " + page.Composition
              + "  " + coverage.Message,
            rows.Count == 0
                ? null
                : "Rows with an answer are ranked by reclaimable size. Against pgstatindex the median error is 2.79 points and p90 is 6.63. "
                  + "A blank leaf density on an estimated row means the index was not walked.");
    }

    /// <summary>
    /// The column statistics panel (#2543). The note says which cause an empty grid has, such as no SELECT privilege
    /// (<c>pg_stats</c> filters on it) or no table above the floor (<see cref="PgColumnStatsCoverage"/>, #3154).
    /// </summary>
    private async Task LoadPgColumnStatsAsync(DateTime startUtc, DateTime endUtc, ViewerLoadTimer? timer = null)
    {
        if (PgCollectorIsGatedOff("pg_column_stats"))
        {
            PgColumnStatsGrid.ItemsSource = null;
            PerformanceMonitor.Ui.EmptyState.SetMessage(PgColumnStatsNote, PanelNote("pg_column_stats", 0, string.Empty));
            return;
        }

        var rows = await Timed(timer, "PostgreSQL column stats read", _dataService.GetPgColumnStatsAsync(_server.ServerId, startUtc, endUtc, PgGridRowLimit));

        ClientStep(timer, "PostgreSQL column stats grid build", () => PgColumnStatsGrid.ItemsSource = PgDisplay.ColumnStatRows(rows));

        var skewed = rows.Count(r => r.TopValueFrequency >= 0.25);

        /* The SAME classifier the MCP tool calls, deliberately (#3154). The panel and the tool answering
           the same question differently is how a defect gets fixed in one surface and left in the other,
           and the arm selection is the whole content of the answer here - so neither surface authors it. */
        var coverage = await Timed(timer, "PostgreSQL column stats coverage read", _dataService.GetPgColumnStatsCoverageAsync(
            _server.ServerId, endUtc, rows.Count));

        PerformanceMonitor.Ui.EmptyState.SetShortened(PgColumnStatsNote, PgDisplay.ColumnStatsNote(rows.Count, skewed, coverage),
            rows.Count == 0
                ? null
                : "Low correlation on a wide column is why an index scan can be rejected. Most-common values and histogram bounds are not collected, because they hold column data.");
    }

    /// <summary>
    /// #6133: a DataGrid marks the mouse wheel handled even when it cannot scroll, so pass it to the page unless the grid
    /// under the pointer can scroll that way (<c>PageScroll.ForwardWheel</c>).
    /// </summary>
    private void PgVacuumScroll_PreviewMouseWheel(object sender, System.Windows.Input.MouseWheelEventArgs e) => PageScroll.ForwardWheel(sender, e);

    /// <summary>#13554: the Replication page scrolls as one, like Vacuum and Storage.</summary>
    private void PgReplicationScroll_PreviewMouseWheel(object sender, System.Windows.Input.MouseWheelEventArgs e) => PageScroll.ForwardWheel(sender, e);

    /// <summary>#8663: the Storage page scrolls as one, like Vacuum: a wheel over a grid at its end moves the page.</summary>
    private void PgStorageScroll_PreviewMouseWheel(object sender, System.Windows.Input.MouseWheelEventArgs e) => PageScroll.ForwardWheel(sender, e);

    /// <summary>#8917: the Query Shapes page scrolls as one, like Vacuum and Storage: a wheel over a grid at its end moves the page.</summary>
    private void PgQueryShapesScroll_PreviewMouseWheel(object sender, System.Windows.Input.MouseWheelEventArgs e) => PageScroll.ForwardWheel(sender, e);

    /// <summary>#12939: the Blocking page scrolls as one: a wheel over a grid at its end moves the page.</summary>
    private void PgBlockingScroll_PreviewMouseWheel(object sender, System.Windows.Input.MouseWheelEventArgs e) => PageScroll.ForwardWheel(sender, e);
}
