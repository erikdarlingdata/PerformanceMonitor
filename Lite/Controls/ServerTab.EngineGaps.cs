/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Collectors;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Controls;

public partial class ServerTab : UserControl
{
    /* Which collectors are known to have run for this server: everything the store showed on any refresh of a tab that
       reads it. A collector seen to run stays run. It is empty until the first read and after a failed one, and the
       empty history makes no claim. */
    private CollectorRunHistory _collectorRuns = CollectorRunHistory.Empty;

    /* The note the Running Jobs loader built from the shared skipped-collector wording, by collector name. */
    private readonly Dictionary<string, string> _skippedNotes = new(StringComparer.Ordinal);

    /* #12900: true while the server has no successful run at all. Read once per refresh until it is false, then never again:
       a server that has collected something cannot go back to never having done so. */
    private bool _everCollected;
    private bool _nothingCollected;

    /* The note the panels last showed, so only a panel that still says it gets its own text back. */
    private string? _nothingNoteShown;

    /// <summary>The sentence every empty surface shows for a server nothing was ever collected from.</summary>
    internal static string NothingCollectedNote(string serverName, bool isEnabled) =>
        isEnabled
            ? $"Nothing has been collected from {serverName} yet."
            : $"Collection is off for {serverName}, and nothing was collected before.";

    private string? NothingNote => _nothingCollected ? NothingCollectedNote(_server.DisplayName, _server.IsEnabled) : null;

    /// <summary>Whether anything was ever collected from this tab's server. A failed read answers true, which makes no claim.</summary>
    internal async System.Threading.Tasks.Task<bool> HasCollectedAsync()
    {
        await RefreshNothingCollectedAsync();
        return !_nothingCollected;
    }

    private async System.Threading.Tasks.Task RefreshNothingCollectedAsync()
    {
        if (_everCollected)
            return;

        try
        {
            _everCollected = await System.Threading.Tasks.Task.Run(() => _dataService.HasCollectedAsync(_serverId));
            _nothingCollected = !_everCollected;
            if (_nothingCollected)
                KeepOwnEmptyTexts();
        }
        catch (Exception) when (!ReadScope.IsCancelled)
        {
            /* A failed read makes no claim. */
            _nothingCollected = false;
        }
    }

    /// <summary>
    /// After a tab's load: the panels with a fixed sentence say the nothing-collected note while it holds, and no banner names
    /// a start of data there is none of.
    /// </summary>
    private void ApplyNothingCollectedNote()
    {
        var note = NothingNote;
        if (note is null && _nothingNoteShown is null)
            return;

        foreach (var block in TextBlocksUnder(this))
        {
            if (block.Name.EndsWith("NoDataMessage", StringComparison.Ordinal))
            {
                /* The note stands in only for the panel's own text. Whatever else the loader wrote there (an engine gap, a skipped
                   run, a failed read) says more, before and after something is collected. */
                var ownText = block.Tag as string ?? "";
                if (Says(block, _nothingNoteShown) || (note is not null && Says(block, ownText)))
                    PerformanceMonitor.Ui.EmptyState.SetMessage(block, note ?? ownText);
            }
            else if (note is not null && block.Text.StartsWith("Showing since", StringComparison.Ordinal))
            {
                block.Visibility = Visibility.Collapsed;
            }
        }

        _nothingNoteShown = note;
    }

    /* A block holds a text as written (XAML) or as SetMessage shows it: shortened, collector names as words. */
    private static bool Says(TextBlock block, string? text) =>
        text is not null && (block.Text == text || block.Text == PerformanceMonitor.Ui.EmptyState.ShownText(text));

    /* Runs before the tab's loaders write anything, so the Tag holds the panel's own text and not a note. */
    private void KeepOwnEmptyTexts()
    {
        foreach (var block in TextBlocksUnder(this))
        {
            if (block.Tag is null && block.Name.EndsWith("NoDataMessage", StringComparison.Ordinal))
                block.Tag = block.Text;
        }
    }

    private static IEnumerable<TextBlock> TextBlocksUnder(DependencyObject root)
    {
        foreach (var child in LogicalTreeHelper.GetChildren(root))
        {
            if (child is not DependencyObject element)
                continue;

            if (element is TextBlock block)
                yield return block;

            foreach (var nested in TextBlocksUnder(element))
                yield return nested;
        }
    }

    /// <summary>The tabs whose empty states read <see cref="_collectorRuns"/>: Memory, Configuration and Configuration Changes.</summary>
    private static bool TabReadsCollectorRuns(int tabIndex) => tabIndex is 5 or 11 or 17;

    /// <summary>
    /// Brings the known collector runs up to date, once per tab refresh. It reads the store only while a collector the surfaces ask
    /// about has not been seen to run, and never on an Azure SQL Database, where the engine note answers (see
    /// <see cref="CollectorRunHistory.ReadAsync"/>).
    /// </summary>
    private async System.Threading.Tasks.Task RefreshCollectorRunsAsync() =>
        _collectorRuns = await CollectorRunHistory.ReadAsync(
            _collectorRuns, () => System.Threading.Tasks.Task.Run(() => _dataService.GetCollectorRunHistoryAsync(_serverId)), _isAzureSqlDatabase);

    /// <summary>
    /// Brings the running_jobs skipped-collector note up to date for one Running Jobs refresh (see
    /// <see cref="ReadRunningJobsSkippedNoteAsync"/>).
    /// </summary>
    private async System.Threading.Tasks.Task RefreshRunningJobsSkippedNoteAsync()
    {
        var note = await ReadRunningJobsSkippedNoteAsync(
            _server.DisplayName, _isAzureSqlDatabase, () => System.Threading.Tasks.Task.Run(() => _dataService.GetCollectorLastRunAsync(_serverId, "running_jobs")));

        if (note is null)
            _skippedNotes.Remove("running_jobs");
        else
            _skippedNotes["running_jobs"] = note;
    }

    /// <summary>
    /// Reads the running_jobs collector's last run and builds the same skipped-collector sentence the get_running_jobs MCP tool
    /// returns. It makes no read on an Azure SQL Database, where the engine note answers first (the skip
    /// <see cref="CollectorRunHistory.ReadAsync"/> makes). A failed read leaves no note.
    /// </summary>
    internal static async System.Threading.Tasks.Task<string?> ReadRunningJobsSkippedNoteAsync(
        string serverName,
        bool isAzureSqlDatabase,
        Func<System.Threading.Tasks.Task<(DateTime? CollectorLastRunUtc, DateTime? ServerLastCollectedUtc, DateTime? ServerFirstCollectedUtc)>> read)
    {
        if (isAzureSqlDatabase
            && !CollectorEngineCapability.IsCollectedOnEngineEdition("running_jobs", CollectorEngineCapability.AzureSqlDatabaseEngineEdition))
        {
            return null;
        }

        try
        {
            var (lastRun, serverLastCollected, serverFirstCollected) = await read();
            return RunningJobsSkippedNote(serverName, lastRun, serverLastCollected, serverFirstCollected);
        }
        catch (Exception) when (!ReadScope.IsCancelled)
        {
            /* A failed read makes no claim. */
            return null;
        }
    }

    /// <summary>
    /// The running_jobs skipped-collector sentence: the shared reader wording (#6764), the MCP tool's answer minus its closing
    /// sentence for an MCP client, with the same possible cause and first-run grace. Null while the collector has run lately or
    /// the server has collected nothing.
    /// </summary>
    internal static string? RunningJobsSkippedNote(
        string serverName, DateTime? collectorLastRunUtc, DateTime? serverLastCollectedUtc, DateTime? serverFirstCollectedUtc) =>
        CollectorRuntimePrecondition.GatedOffReaderMessage(
            serverName, "running_jobs", CollectorRuntimePrecondition.RunningJobsPossibleCauses,
            collectorLastRunUtc, serverLastCollectedUtc, serverFirstCollectedUtc);

    /// <summary>
    /// The sentence a surface shows when its collector has no log row and no data row for this server in all retained
    /// history, its first-run grace is over, and the engine does not rule the collector out. It makes no claim about why.
    /// </summary>
    internal static string NeverCollectedNote(string serverName, string collectorName) =>
        $"This data is not collected for {serverName}. The {collectorName} collector has never run for it.";

    /// <summary>
    /// The note for an empty surface whose collector has no run for this server, or null when it ran or nothing is known. A skipped note
    /// wins.
    /// running_jobs takes only that note: the collector history refreshes only with the tabs that read it, so it could say never ran after
    /// a run.
    /// </summary>
    /// <param name="serverName">The server as the surface names it.</param>
    /// <param name="collectorName">The collector that feeds the surface.</param>
    /// <param name="skipped">The skipped-collector note for the collector, or null when there is none.</param>
    /// <param name="runs">The collector history for the server.</param>
    internal static string? NoRunNote(string serverName, string collectorName, string? skipped, CollectorRunHistory runs)
    {
        if (skipped is not null || collectorName == "running_jobs")
        {
            return skipped;
        }

        return runs.NotYetRunNote(serverName, collectorName)
            ?? (runs.NeverRan(collectorName) ? NeverCollectedNote(serverName, collectorName) : null);
    }

    /// <summary>
    /// <see cref="EngineGapState"/> from what is known about the collector's runs, with <see cref="NoRunNote"/> as the sentence
    /// for a collector with no run. Every tab surface and the database state editor go through here, so they say the same thing
    /// about a new server.
    /// </summary>
    internal static (string Text, Visibility Visibility) EngineGapStateFromRuns(
        string serverName, bool isAzureSqlDatabase, string collectorName, int rowCount, string? skipped, CollectorRunHistory runs,
        AwsRdsKind awsRdsKind, int sqlMajorVersion = 0, int engineEdition = CollectorEngineCapability.UnknownEngineEdition)
    {
        var noRun = NoRunNote(serverName, collectorName, skipped, runs);
        return EngineGapState(serverName, isAzureSqlDatabase, noRun is not null, collectorName, rowCount, awsRdsKind, noRun, sqlMajorVersion, engineEdition);
    }

    /// <summary>
    /// The sentence an empty panel shows (#9099): the engine or version gap sentence (<see cref="EngineGapNote"/>) while the panel
    /// has no rows and its collector does not collect for this server, else <paramref name="ownText"/>. Only those two axes speak
    /// here: a tab that does not read the collector run history must not say "never collected" from a stale one.
    /// </summary>
    internal static string EmptyPanelText(
        string serverName, bool isAzureSqlDatabase, string collectorName, int rowCount, AwsRdsKind awsRdsKind, int sqlMajorVersion, string ownText,
        int engineEdition = CollectorEngineCapability.UnknownEngineEdition)
    {
        var gap = EngineGapState(
            serverName, isAzureSqlDatabase, collectorNeverRan: false, collectorName, rowCount, awsRdsKind, sqlMajorVersion: sqlMajorVersion, engineEdition: engineEdition);
        return gap.Visibility == Visibility.Visible ? gap.Text : ownText;
    }

    /// <summary><see cref="EmptyPanelText(string, bool, string, int, AwsRdsKind, int, string, int)"/> for this tab's server, for a panel whose
    /// empty sentence is the time-range strip's message (Active Queries, Top Queries by CPU, Procedure Stats).</summary>
    private string EmptyPanelText(string collectorName, int rowCount, string ownText) =>
        EmptyPanelText(_server.DisplayName, _isAzureSqlDatabase, collectorName, rowCount, _awsRdsKind, _sqlMajorVersion, NothingNote ?? ownText, _engineEdition);

    /// <summary>
    /// An empty surface's note: shown only with no rows, when the engine rules the collector out (the MCP <c>not_collected</c> sentence)
    /// or the collector has no run (<paramref name="neverRanNote"/>, else <see cref="NeverCollectedNote"/>).
    /// </summary>
    /// <param name="collectorNeverRan">True when the store has no run of this collector for this server to show (see
    /// <see cref="NoRunNote"/>).</param>
    /// <param name="neverRanNote">Replaces the generic never-ran sentence (the skipped or first-run grace note), or null.</param>
    internal static (string Text, Visibility Visibility) EngineGapState(
        string serverName,
        bool isAzureSqlDatabase,
        bool collectorNeverRan,
        string collectorName,
        int rowCount,
        AwsRdsKind awsRdsKind,
        string? neverRanNote = null,
        int sqlMajorVersion = 0,
        int engineEdition = CollectorEngineCapability.UnknownEngineEdition)
    {
        var text = EngineGapNote(serverName, isAzureSqlDatabase, collectorName, awsRdsKind, sqlMajorVersion, engineEdition)
            ?? (collectorNeverRan ? neverRanNote ?? NeverCollectedNote(serverName, collectorName) : null);

        return text is not null && rowCount == 0 ? (text, Visibility.Visible) : ("", Visibility.Collapsed);
    }

    /// <summary>
    /// For a grid whose only message is its empty text (#12805): with no rows it says the note in place of
    /// <paramref name="ownText"/>. A grid with rows reads nothing.
    /// </summary>
    private System.Threading.Tasks.Task ShowGridNoteAsync(
        DataGrid grid, string collectorName, int rowCount, string ownText, (DateTime StartUtc, DateTime EndUtc) range) =>
        ShowGridNoteAsync(grid, rowCount, ownText, () => GridNoteAsync(collectorName, range));

    /// <summary>The same for a grid whose own text is an all-clear: a range that was not watched says so in its place (#13447).</summary>
    private System.Threading.Tasks.Task ShowWatchedGridNoteAsync(
        DataGrid grid, string collectorName, int rowCount, string ownText, (DateTime StartUtc, DateTime EndUtc) range, Func<bool>? isNewest = null) =>
        ShowGridNoteAsync(grid, rowCount, ownText, async () =>
            await GridNoteAsync(collectorName, range) ?? (await JudgeCollectorAsync(collectorName, range.StartUtc, range.EndUtc))?.Sentence, isNewest);

    /// <summary>The note of an empty grid, or null. The whole-server note wins over everything but the engine's.</summary>
    private async System.Threading.Tasks.Task<string?> GridNoteAsync(string collectorName, (DateTime StartUtc, DateTime EndUtc)? range)
    {
        var note = await ReadGridNoteAsync(
            _dataService, _serverId, _server.DisplayName, _isAzureSqlDatabase, collectorName, _awsRdsKind, _sqlMajorVersion, _engineEdition, range);

        return EngineGapNote(_server.DisplayName, _isAzureSqlDatabase, collectorName, _awsRdsKind, _sqlMajorVersion, _engineEdition) is null
            ? NothingNote ?? note
            : note;
    }

    internal static async System.Threading.Tasks.Task ShowGridNoteAsync(
        DataGrid grid, int rowCount, string ownText, Func<System.Threading.Tasks.Task<string?>> readNote, Func<bool>? isNewest = null)
    {
        if (rowCount > 0)
        {
            PerformanceMonitor.Ui.EmptyState.SetText(grid, ownText);
            return;
        }

        var note = await readNote();

        /* A newer read may have filled the grid meanwhile. */
        if (grid.Items.Count > 0 || isNewest?.Invoke() == false)
            return;

        PerformanceMonitor.Ui.EmptyState.SetText(grid, note ?? ownText);
        PerformanceMonitor.Ui.EmptyState.Show(grid, true);
    }

    /// <summary>The engine gap, skipped-run or never-ran sentence for an empty grid, or null. A failed read makes no claim.</summary>
    internal static async System.Threading.Tasks.Task<string?> ReadGridNoteAsync(
        LocalDataService data, int serverId, string serverName, bool isAzureSqlDatabase, string collectorName,
        AwsRdsKind awsRdsKind, int sqlMajorVersion, int engineEdition, (DateTime StartUtc, DateTime EndUtc)? range = null)
    {
        string? skipped = null;
        var runs = CollectorRunHistory.Empty;
        try
        {
            (skipped, runs) = await System.Threading.Tasks.Task.Run(async () =>
                (await SkippedRunNoteAsync(data, serverId, serverName, collectorName, range), await data.GetCollectorRunHistoryAsync(serverId)));
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Info("ServerTab", $"[{serverName}] {collectorName} run history read failed: {ex.Message}");
        }

        var gap = EngineGapStateFromRuns(
            serverName, isAzureSqlDatabase, collectorName, 0, skipped, runs, awsRdsKind, sqlMajorVersion, engineEdition);
        return gap.Visibility == Visibility.Visible ? gap.Text : null;
    }

    /// <summary>
    /// Fills the empty-state note by <see cref="EngineGapStateFromRuns"/>. With <paramref name="keepsOwnEmptyText"/> (a change grid that
    /// already says "no changes") the gap sentence replaces that text until the gap is gone.
    /// </summary>
    /// <param name="message">The surface's <c>NoDataMessage</c> element, in the same cell as the grid or chart.</param>
    /// <param name="collectorName">The collector that feeds the surface, as the collector catalog names it.</param>
    /// <param name="rowCount">How many rows (or points) the surface is showing.</param>
    /// <param name="keepsOwnEmptyText">Whether the element shows its own text when the surface is empty and no gap applies.</param>
    /// <param name="engineAxisOnly">For a tab that does not read the collector run history (#9099): only engine and version gaps show,
    /// since the other sentences could come from stale history.</param>
    private void ShowEngineGap(TextBlock message, string collectorName, int rowCount, bool keepsOwnEmptyText = false, bool engineAxisOnly = false)
    {
        if (message.Tag is not string ownText)
        {
            ownText = message.Text;
            message.Tag = ownText;
        }

        string? skipped = null;
        if (!engineAxisOnly)
        {
            _skippedNotes.TryGetValue(collectorName, out skipped);
        }

        var gap = EngineGapStateFromRuns(
            _server.DisplayName, _isAzureSqlDatabase, collectorName, rowCount, skipped, engineAxisOnly ? CollectorRunHistory.Empty : _collectorRuns,
            _awsRdsKind, _sqlMajorVersion, _engineEdition);
        var gapShows = gap.Visibility == Visibility.Visible;

        if (rowCount == 0 && NothingNote is { } nothing
            && EngineGapNote(_server.DisplayName, _isAzureSqlDatabase, collectorName, _awsRdsKind, _sqlMajorVersion, _engineEdition) is null)
        {
            gap = (nothing, Visibility.Visible);
            gapShows = true;
        }

        PerformanceMonitor.Ui.EmptyState.SetMessage(message, gapShows ? gap.Text : ownText);
        message.Visibility = gapShows || (keepsOwnEmptyText && rowCount == 0) ? Visibility.Visible : Visibility.Collapsed;
    }

    /// <summary>
    /// A chart's note when its window has no rows and its collector's latest run recorded a named skip such as PERMISSIONS, or it has no
    /// run (#6861). A skip uses <see cref="CollectorRuntimePrecondition.CollectionOutcomeReaderMessage"/>. No run takes
    /// <see cref="NoRunNote"/>, only
    /// on a server that has collected something. The engine note wins (<see cref="EngineGapState"/>), and a skip displaces the no-run text.
    /// </summary>
    internal static (string Text, Visibility Visibility) CollectorOutcomeState(
        string serverName, bool isAzureSqlDatabase, string collectorName, int rowCount,
        string? status, string? errorMessage, DateTime? observedUtc,
        DateTime? collectorLastRunUtc, DateTime? serverLastCollectedUtc, DateTime? serverFirstCollectedUtc, bool pastRange = false)
    {
        string? noRun = null;

        if (CollectorRuntimePrecondition.IsNamedSkip(status))
        {
            noRun = CollectorRuntimePrecondition.CollectionOutcomeReaderMessage(
                serverName, collectorName, status, errorMessage, observedUtc, pastRange: pastRange);
        }
        else if (collectorLastRunUtc is null && serverLastCollectedUtc is not null)
        {
            noRun = CollectorRuntimePrecondition.NotYetRunMessage(serverName, collectorName, serverLastCollectedUtc, serverFirstCollectedUtc)
                ?? NeverCollectedNote(serverName, collectorName);
        }

        return EngineGapState(serverName, isAzureSqlDatabase, noRun is not null, collectorName, rowCount, awsRdsKind: AwsRdsKind.None, noRun);
    }

    /// <summary>
    /// What the tempdb file latency chart's note shows (#6861): the Azure SQL Database sentence from
    /// <see cref="CollectorEngineCapability.TempDbFileIoNotCollectedMessage"/> while the chart has no points, else nothing.
    /// The Darling viewer shows the same sentence.
    /// </summary>
    internal static (string Text, Visibility Visibility) TempDbFileIoGapState(string serverName, bool isAzureSqlDatabase, int pointCount)
    {
        var note = CollectorEngineCapability.TempDbFileIoNotCollectedMessage(
            serverName,
            isAzureSqlDatabase ? CollectorEngineCapability.AzureSqlDatabaseEngineEdition : CollectorEngineCapability.UnknownEngineEdition);

        return (note ?? "", note is not null && pointCount == 0 ? Visibility.Visible : Visibility.Collapsed);
    }

    /// <summary>
    /// Fills the tempdb tab's note (#6861). It reads the collector's last run and its latest tempdb_stats run only when the window
    /// has no tempdb rows and the engine does not rule the collector out. A failed read leaves no note.
    /// </summary>
    private async System.Threading.Tasks.Task ShowTempDbOutcomeAsync(int rowCount, (DateTime StartUtc, DateTime EndUtc) range)
    {
        string? status = null;
        string? errorMessage = null;
        DateTime? observedUtc = null;
        DateTime? collectorLastRunUtc = null;
        DateTime? serverLastCollectedUtc = null;
        DateTime? serverFirstCollectedUtc = null;

        if (rowCount == 0 && EngineGapNote(_server.DisplayName, _isAzureSqlDatabase, "tempdb_stats", awsRdsKind: AwsRdsKind.None) is null)
        {
            try
            {
                (collectorLastRunUtc, serverLastCollectedUtc, serverFirstCollectedUtc) =
                    await System.Threading.Tasks.Task.Run(() => _dataService.GetCollectorLastRunAsync(_serverId, "tempdb_stats"));

                if (collectorLastRunUtc is not null)
                {
                    (status, errorMessage, observedUtc) =
                        await System.Threading.Tasks.Task.Run(() => _dataService.GetLatestCollectorOutcomeAsync(_serverId, "tempdb_stats", range));
                }
            }
            catch (Exception ex) when (!ReadScope.IsCancelled)
            {
                AppLogger.Info("ServerTab", $"[{_server.DisplayName}] tempdb_stats outcome read failed: {ex.Message}");
                status = null;
                collectorLastRunUtc = serverLastCollectedUtc = serverFirstCollectedUtc = null;
            }
        }

        var (text, visibility) = CollectorOutcomeState(
            _server.DisplayName, _isAzureSqlDatabase, "tempdb_stats", rowCount, status, errorMessage, observedUtc,
            collectorLastRunUtc, serverLastCollectedUtc, serverFirstCollectedUtc, PerformanceMonitor.Common.WatchedRange.IsPast(range));

        if (rowCount == 0 && NothingNote is { } nothing && visibility != Visibility.Visible)
            (text, visibility) = (nothing, Visibility.Visible);

        PerformanceMonitor.Ui.EmptyState.SetMessage(TempDbNoDataMessage, text);
        TempDbNoDataMessage.Visibility = visibility;
    }

    /// <summary>
    /// What the Running Jobs tab says in place of "No SQL Agent jobs are running." when the read itself failed: an empty
    /// list from a read that never answered would be a claim nobody checked.
    /// </summary>
    internal static string RunningJobsReadFailedText(Exception ex) =>
        $"The running jobs could not be read: {ex.Message}";

    /// <summary>
    /// Whether the Running Jobs tab shows its "grant the login access to msdb" warning: when the login lacks msdb access and the
    /// running_jobs collector can run here. On an Azure SQL Database or AWS RDS instance it does not run, so no grant could help.
    /// </summary>
    internal static Visibility RunningJobsMsdbWarningVisibility(bool hasMsdbAccess, bool isAzureSqlDatabase, AwsRdsKind awsRdsKind)
    {
        var edition = isAzureSqlDatabase ? CollectorEngineCapability.AzureSqlDatabaseEngineEdition : CollectorEngineCapability.UnknownEngineEdition;

        return !hasMsdbAccess && awsRdsKind == AwsRdsKind.None && CollectorEngineCapability.IsCollectedOnEngineEdition("running_jobs", edition)
            ? Visibility.Visible
            : Visibility.Collapsed;
    }

    /// <summary>
    /// #6912: marks rows of collectors this server's engine does not run, so Status reads <c>not_collected</c> with the engine's sentence,
    /// by the <c>get_collection_health</c> gate (<see cref="PerformanceMonitorLite.Mcp.McpEngineCapability.SplitCollectionHealthByEngine"/>).
    /// Runs logged ahead of the gate (SESSION_MISSING for <c>attention</c> on RDS Web or Express) stay in the window and band FAILING.
    /// An engine not read yet makes no claim.
    /// </summary>
    internal static void ApplyEngineGate(List<CollectorHealthRow> health, string serverName, int engineEdition, AwsRdsKind awsRdsKind, int sqlMajorVersion = 0)
    {
        foreach (var row in health)
        {
            var message = CollectorEngineCapability.NotCollectedMessage(serverName, engineEdition, engineKind: null, row.CollectorName, awsRdsKind, sqlMajorVersion: sqlMajorVersion);
            row.EngineGated = message is not null;
            row.EngineNotCollectedMessage = message;
        }
    }
}
