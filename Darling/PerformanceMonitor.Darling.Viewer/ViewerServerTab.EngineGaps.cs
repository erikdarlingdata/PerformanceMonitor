/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The "not collected here" note for a surface whose collector does not collect for this server, because it cannot run on
/// the engine (an Azure SQL Database has no SQL Server Agent or default trace) or has never run (AWS RDS, where the
/// collector's AppliesTo rule skips it without a row). The wording matches the Default Trace grid, the PostgreSQL panels
/// and the MCP tools' not_collected answer.
/// </summary>
public partial class ViewerServerTab
{
    /// <summary>
    /// The note where <paramref name="collectorName"/> cannot run on this server's engine, from
    /// <see cref="CollectorEngineCapability.NotCollectedMessage"/>. Null where it can run or the engine has not been read yet.
    /// <paramref name="awsRdsKind"/> (#6894): on Amazon RDS the Agent collectors never run, so the note names RDS as the MCP tools do.
    /// </summary>
    internal static string? EngineGapNote(
        string serverName, int engineEdition, string? engineKind, string collectorName, AwsRdsKind awsRdsKind, int sqlMajorVersion = 0) =>
        CollectorEngineCapability.NotCollectedMessage(serverName, engineEdition, engineKind, collectorName, awsRdsKind, sqlMajorVersion: sqlMajorVersion);

    /// <summary>
    /// The text <see cref="CollectorRuntimePrecondition.GatedOffMessage"/> needs for this collector, or null. Only running_jobs
    /// and agent_alerts use it, so both say the same as the MCP tools about AWS RDS. A collector that runs once at load
    /// (server_config, trace_flags) must never use it: its not-invoked arm compares the collector's last run with the
    /// server's last collection, so a load-time collector would read as switched off a day after it ran.
    /// </summary>
    internal static string? SwitchedOffReasonsFor(string collectorName) =>
        string.Equals(collectorName, "running_jobs", StringComparison.Ordinal) ? CollectorRuntimePrecondition.RunningJobsPossibleCauses
        /* #6874: agent_alerts has the same AppliesTo rule on AWS RDS, which the registry cannot tell from a plain SQL Server, and the tool says the same. */
        : string.Equals(collectorName, "agent_alerts", StringComparison.Ordinal) ? CollectorRuntimePrecondition.AgentAlertsPossibleCauses
        : null;

    /// <summary>
    /// The sentence for a collector with no <c>collection_log</c> row for this server in all retained history, on a server
    /// that has rows from other collectors, once its first-run grace is over (see <see cref="EngineGapStateFromRuns"/>).
    /// </summary>
    internal static string NeverRanNote(string serverName, string collectorName) =>
        $"The {collectorName} collector has not run for {serverName}, so this data is not collected for this server.";

    /// <summary>
    /// The text and visibility of a surface's message element once its data is bound. The note shows only when the surface
    /// has no rows and either the engine cannot run the collector (<see cref="EngineGapNote"/>, which wins) or the collector never ran
    /// (<paramref name="collectorNeverRan"/>, with <paramref name="neverRanNote"/> or <see cref="NeverRanNote"/>). Rows prove the
    /// collector ran, so a grid with rows never shows it.
    /// </summary>
    internal static (string Text, Visibility Visibility) EngineGapState(
        string serverName, int engineEdition, string? engineKind, string collectorName, int rowCount,
        AwsRdsKind awsRdsKind, bool collectorNeverRan = false, string? neverRanNote = null, int sqlMajorVersion = 0)
    {
        var note = EngineGapNote(serverName, engineEdition, engineKind, collectorName, awsRdsKind, sqlMajorVersion)
            ?? (collectorNeverRan ? neverRanNote ?? NeverRanNote(serverName, collectorName) : null);

        return (note ?? "", note is not null && rowCount == 0 ? Visibility.Visible : Visibility.Collapsed);
    }

    /// <summary>
    /// Whether a surface must read <c>collection_log</c> at all: only when it has no rows and its engine rule has nothing to say.
    /// With rows the collector plainly ran, and where the engine rule already gives the sentence there is nothing to add.
    /// </summary>
    internal static bool NeedsCollectorRunRead(
        string serverName, int engineEdition, string? engineKind, string collectorName, int rowCount, AwsRdsKind awsRdsKind, int sqlMajorVersion = 0) =>
        rowCount == 0 && EngineGapNote(serverName, engineEdition, engineKind, collectorName, awsRdsKind, sqlMajorVersion) is null;

    /// <summary>
    /// <see cref="EngineGapState"/> from <c>collection_log</c> facts. All null mean no read was made or it failed.
    /// <para>running_jobs asks <see cref="CollectorRuntimePrecondition.GatedOffReaderMessage"/> (#6764), first-run grace included.
    /// Other collectors show a note only with no row at all while the server has one:
    /// <see cref="CollectorRuntimePrecondition.NotYetRunMessage"/>
    /// inside the grace, <see cref="NeverRanNote"/> after. A row of any age means it ran. The first collection has no default,
    /// so a caller cannot drop the grace.</para>
    /// <para><paramref name="outcomeNote"/> (<see cref="CollectorOutcomeNote"/> of the latest run, or null) replaces the
    /// never-ran sentences, since that collector has run (#6861).</para>
    /// </summary>
    internal static (string Text, Visibility Visibility) EngineGapStateFromRuns(
        string serverName, int engineEdition, string? engineKind, string collectorName, int rowCount,
        DateTime? collectorLastRunUtc, DateTime? serverLastCollectedUtc, DateTime? serverFirstCollectedUtc,
        AwsRdsKind awsRdsKind, string? outcomeNote = null, DateTime? serviceStartedUtc = null, int sqlMajorVersion = 0, bool pastRange = false)
    {
        /* #6861: a collector whose LATEST run recorded a named skip (PERMISSIONS and the like) did run, so the never-ran rules
           below have nothing to say about it. The skip's own sentence is the answer, and the engine gap still wins inside
           EngineGapState. */
        string? note = outcomeNote;

        if (note is not null)
        {
            /* the sentence is settled */
        }
        else if (SwitchedOffReasonsFor(collectorName) is { } reasons)
        {
            /* #13447: whether the collector runs today does not explain a past range. */
            note = pastRange ? null : CollectorRuntimePrecondition.GatedOffReaderMessage(
                serverName, collectorName, reasons, collectorLastRunUtc, serverLastCollectedUtc, serverFirstCollectedUtc, serviceStartedUtc);
        }
        else if (collectorLastRunUtc is null && serverLastCollectedUtc is not null)
        {
            note = CollectorRuntimePrecondition.NotYetRunMessage(serverName, collectorName, serverLastCollectedUtc, serverFirstCollectedUtc, serviceStartedUtc)
                ?? NeverRanNote(serverName, collectorName);
        }

        return EngineGapState(serverName, engineEdition, engineKind, collectorName, rowCount, awsRdsKind, note is not null, note, sqlMajorVersion);
    }

    /// <summary>The sentence for a server with no collection at all (#12900).</summary>
    internal static string NothingCollectedNote(string serverName) => $"Nothing has been collected from {serverName} yet.";

    /// <summary>
    /// <see cref="EngineGapStateFromRuns"/> for one server. It reads <c>collection_log</c> only when
    /// <see cref="NeedsCollectorRunRead"/> says, and not for a collector in <paramref name="collectorsSeenToRun"/>, to which it
    /// adds when <see cref="RunSettlesNeverRanRule"/> allows. A failed read keeps the surface's empty state.
    /// <paramref name="readLastRun"/> is <see cref="ViewerDataService.GetCollectorLastRunAsync"/> live.
    /// <paramref name="readLatestOutcome"/> (#6861, <see cref="ViewerDataService.GetLatestCollectorOutcomeAsync"/>) has no default,
    /// so a caller cannot leave a named skip unexplained.
    /// </summary>
    internal static async Task<(string Text, Visibility Visibility)> ReadEngineGapStateAsync(
        CollectorLastRunReader readLastRun, ISet<string>? collectorsSeenToRun, int serverId, string serverName,
        int engineEdition, string? engineKind, string collectorName, int rowCount,
        CollectorOutcomeReader readLatestOutcome, AwsRdsKind awsRdsKind, ServiceStartReader? readServiceStarted = null, int sqlMajorVersion = 0, bool isCloudSql = false,
        bool pastRange = false)
    {
        DateTime? collectorLastRunUtc = null;
        DateTime? serverLastCollectedUtc = null;
        DateTime? serverFirstCollectedUtc = null;
        DateTime? serviceStartedUtc = null;
        var needsRead = NeedsCollectorRunRead(serverName, engineEdition, engineKind, collectorName, rowCount, awsRdsKind, sqlMajorVersion);
        var seenToRun = collectorsSeenToRun?.Contains(collectorName) == true;
        var lastRunRead = false;

        if (!seenToRun && needsRead)
        {
            try
            {
                (collectorLastRunUtc, serverLastCollectedUtc, serverFirstCollectedUtc) = await readLastRun(serverId, collectorName);
                lastRunRead = true;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                collectorLastRunUtc = null;
                serverLastCollectedUtc = null;
                serverFirstCollectedUtc = null;
            }

            /* #6932: a collector with no run waits one cadence after the collecting service started for its first slot, which the
               server's first collection (long ago) cannot say. The start is read only for that case. A failed read leaves it
               null and the sentence stays on the server's own times. */
            if (collectorLastRunUtc is null && serverLastCollectedUtc is not null && readServiceStarted is not null)
            {
                try
                {
                    serviceStartedUtc = await readServiceStarted();
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    serviceStartedUtc = null;
                }
            }

            if (collectorLastRunUtc is not null && RunSettlesNeverRanRule(collectorName))
            {
                collectorsSeenToRun?.Add(collectorName);
            }
        }

        /* #6861: the latest run's status is read for an empty surface of a collector that has run, and on every refresh, because a
           named skip is a current state that comes and goes (a grant is given, a session is created). A collector with no run has
           no status to read, so it makes no second pass through its history. */
        string? outcomeNote = null;

        if (needsRead && (seenToRun || collectorLastRunUtc is not null))
        {
            try
            {
                var (status, errorMessage, observedUtc) = await readLatestOutcome(serverId, collectorName);
                outcomeNote = CollectorOutcomeNote(serverName, collectorName, status, errorMessage, observedUtc, isCloudSql, pastRange);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                outcomeNote = null;
            }
        }

        /* #12900: a read that answered with no collection at all for the server: nothing here is an all-clear. A named skip says
           more, and a failed read says nothing. */
        if (lastRunRead && serverLastCollectedUtc is null && outcomeNote is null)
        {
            return EngineGapState(serverName, engineEdition, engineKind, collectorName, rowCount, awsRdsKind, collectorNeverRan: true,
                neverRanNote: NothingCollectedNote(serverName), sqlMajorVersion);
        }

        return EngineGapStateFromRuns(
            serverName, engineEdition, engineKind, collectorName, rowCount, collectorLastRunUtc, serverLastCollectedUtc, serverFirstCollectedUtc,
            awsRdsKind, outcomeNote, serviceStartedUtc, sqlMajorVersion, pastRange);
    }

    /// <summary>
    /// The sentence for a collector whose latest run was a named skip such as PERMISSIONS: the MCP <c>precondition</c> answer
    /// (<see cref="CollectorRuntimePrecondition.CollectionOutcomeMessage"/>) without its closing paragraph for an MCP client
    /// (<see cref="CollectorRuntimePrecondition.CollectionOutcomeReaderMessage"/>, #6861). Null for every other status.
    /// </summary>
    internal static string? CollectorOutcomeNote(
        string serverName, string collectorName, string? status, string? errorMessage, DateTime? observedUtc, bool isCloudSql = false,
        bool pastRange = false) =>
        CollectorRuntimePrecondition.IsNamedSkip(status)
            ? CollectorRuntimePrecondition.CollectionOutcomeReaderMessage(serverName, collectorName, status, errorMessage, observedUtc, isCloudSql, pastRange)
            : null;

    /// <summary>
    /// The tempdb file latency chart's note (#6861): the Azure SQL Database sentence from
    /// <see cref="CollectorEngineCapability.TempDbFileIoNotCollectedMessage"/> while the chart has no points, else nothing.
    /// </summary>
    internal static (string Text, Visibility Visibility) TempDbFileIoGapState(string serverName, int engineEdition, int pointCount)
    {
        var note = CollectorEngineCapability.TempDbFileIoNotCollectedMessage(serverName, engineEdition);

        return (note ?? "", note is not null && pointCount == 0 ? Visibility.Visible : Visibility.Collapsed);
    }

    /// <summary>
    /// The read of one collector's latest <c>collection_log</c> run: its status, the stored explanation and when it ran.
    /// <see cref="ViewerDataService.GetLatestCollectorOutcomeAsync"/> on the live path, and a stand-in in a test.
    /// </summary>
    internal delegate Task<(string? Status, string? ErrorMessage, DateTime? ObservedUtc)> CollectorOutcomeReader(
        int serverId, string collectorName);

    /// <summary>
    /// The read of when one collector last ran for one server and when that server last and first collected anything:
    /// <see cref="ViewerDataService.GetCollectorLastRunAsync"/> on the live path, and a counting stand-in in a test.
    /// </summary>
    internal delegate Task<(DateTime? CollectorLastRunUtc, DateTime? ServerLastCollectedUtc, DateTime? ServerFirstCollectedUtc)> CollectorLastRunReader(
        int serverId, string collectorName);

    /// <summary>
    /// The read of when the newest collecting service process started (#6932): <see cref="ViewerDataService.GetServiceStartedAsync"/>
    /// on the live path, and a stand-in in a test. Null where the store has no version row yet.
    /// </summary>
    internal delegate Task<DateTime?> ServiceStartReader();

    /// <summary>
    /// Whether one read that saw <paramref name="collectorName"/> run settles the never-ran rule for good. <c>collection_log</c>
    /// only gains rows, except for a collector with a <see cref="SwitchedOffReasonsFor"/> text (running_jobs): its not-invoked
    /// arm compares its last run with the server's last collection, so it needs a fresh read every time.
    /// </summary>
    internal static bool RunSettlesNeverRanRule(string collectorName) => SwitchedOffReasonsFor(collectorName) is null;

    /// <summary>The collectors a read has seen run for this tab's server. It is used on the UI thread only.</summary>
    private readonly HashSet<string> _collectorsSeenToRun = new(StringComparer.Ordinal);

    private Task<(string Text, Visibility Visibility)> EngineGapStateAsync(
        string collectorName, int rowCount, (DateTime StartUtc, DateTime EndUtc)? range = null) =>
        ReadEngineGapStateAsync(
            (serverId, collector) => _dataService.GetCollectorLastRunAsync(serverId, collector), _collectorsSeenToRun,
            _server.ServerId, _server.DisplayName, _server.EngineEdition, _server.EngineKind, collectorName, rowCount,
            (serverId, collector) => _dataService.GetLatestCollectorOutcomeAsync(serverId, collector, range), _server.AwsRdsKind,
            () => _dataService.GetServiceStartedAsync(), _server.SqlMajorVersion ?? 0, _server.IsCloudSql, WatchedRange.IsPast(range));

    /// <summary>
    /// For a grid whose only message is its empty text (#12805): with no rows it says the gap note in place of
    /// <paramref name="ownText"/>. A grid with rows reads nothing. A late note is dropped once <paramref name="ownsGrid"/> says no.
    /// </summary>
    private Task ShowGridNoteAsync(DataGrid grid, string collectorName, int rowCount, string ownText, Func<bool> ownsGrid) =>
        ShowGridNoteAsync(grid, rowCount, ownText, () => EngineGapStateAsync(collectorName, 0), ownsGrid);

    internal static async Task ShowGridNoteAsync(
        DataGrid grid, int rowCount, string ownText, Func<Task<(string Text, Visibility Visibility)>> readGap, Func<bool>? ownsGrid = null)
    {
        if (rowCount > 0)
        {
            PerformanceMonitor.Ui.EmptyState.SetText(grid, ownText);
            return;
        }

        var (text, visibility) = await readGap();

        /* A newer read may have filled the grid meanwhile. */
        if (grid.Items.Count > 0 || ownsGrid?.Invoke() == false)
        {
            return;
        }

        PerformanceMonitor.Ui.EmptyState.SetText(grid, visibility == Visibility.Visible ? text : ownText);
        PerformanceMonitor.Ui.EmptyState.Show(grid, true);
    }

    /// <summary>
    /// Why an empty surface over a range is not an all-clear (#12948), or null when it is one: the engine gap or named skip first,
    /// then the judge's sentence. A skip after a past range does not explain it (#13447). <paramref name="orCollectorName"/> is a second collector whose rows the surface also shows.
    /// </summary>
    private async Task<string?> EmptyRangeNoteAsync(string collectorName, DateTime startUtc, DateTime endUtc, string? orCollectorName = null)
    {
        var (text, visibility) = await EngineGapStateAsync(collectorName, 0, (startUtc, endUtc));
        return visibility == Visibility.Visible ? text : await UnwatchedSentenceAsync(collectorName, startUtc, endUtc, orCollectorName);
    }

    /// <summary><see cref="EmptyRangeNoteAsync"/> for a grid that may have read a rollup, see <see cref="ViewerDataService.EmptyRangeClaimAsync"/>.</summary>
    private async Task<string?> EmptyRoutedRangeNoteAsync(string collectorName, DateTime startUtc, DateTime endUtc, bool readRaw)
    {
        var (text, visibility) = await EngineGapStateAsync(collectorName, 0, (startUtc, endUtc));
        return visibility == Visibility.Visible ? text
            : await _dataService.EmptyRangeClaimAsync(_server.ServerId, collectorName, startUtc, endUtc, readRaw);
    }

    /// <summary><see cref="EmptyRangeNoteAsync"/> for a surface of a capture-session collector, which can also have lost events (#13066).</summary>
    private async Task<string?> EmptyCaptureNoteAsync(string collectorName, string ownText, DateTime startUtc, DateTime endUtc, string? orCollectorName = null)
    {
        var (text, visibility) = await EngineGapStateAsync(collectorName, 0, (startUtc, endUtc));
        return visibility == Visibility.Visible ? text : await UnwatchedOrLossAsync(collectorName, ownText, startUtc, endUtc, orCollectorName);
    }

    /// <summary><see cref="UnwatchedSentenceAsync"/>, then the collector's lost events (#13066).</summary>
    private Task<string?> UnwatchedOrLossAsync(string collectorName, string ownText, DateTime startUtc, DateTime endUtc, string? orCollectorName = null) =>
        _dataService.UnwatchedOrLossAsync(_server.ServerId, collectorName, orCollectorName, ownText, startUtc, endUtc, BannerTime);

    /// <summary>The judge's sentence for an empty range that was not watched to its end, in the tab's display zone, or null (#12948).</summary>
    private async Task<string?> UnwatchedSentenceAsync(string collectorName, DateTime startUtc, DateTime endUtc, string? orCollectorName = null) =>
        (await _dataService.JudgeWatchedRangeAsync(_server.ServerId, collectorName, orCollectorName, startUtc, endUtc, BannerTime)).Sentence;

    /// <summary>
    /// Fills a surface's message element once its data is bound, with what <see cref="EngineGapStateFromRuns"/> says.
    /// </summary>
    /// <param name="keepsOwnEmptyText">Whether the element has its own words for an empty surface with no note
    /// (the Trace Flags grid: "No trace flags are enabled"). The note's sentence replaces them where it applies.</param>
    /// <param name="range">The range the surface was read over, or null for one that shows the newest state.</param>
    private async Task ShowEngineGapAsync(TextBlock message, string collectorName, int rowCount, bool keepsOwnEmptyText = false,
        (DateTime StartUtc, DateTime EndUtc)? range = null)
    {
        if (!keepsOwnEmptyText)
        {
            var (text, visibility) = await EngineGapStateAsync(collectorName, rowCount, range);
            PerformanceMonitor.Ui.EmptyState.SetMessage(message, text);
            message.Visibility = visibility;
            return;
        }

        await SetOwnNoDataTextAsync(message, collectorName, rowCount, range: range);
        message.Visibility = rowCount == 0 ? Visibility.Visible : Visibility.Collapsed;
    }

    /// <summary>
    /// <see cref="ShowEngineGapAsync"/> for an event grid read over a range: an empty one says so in its own words only when the
    /// range was watched to its end (#12948).
    /// </summary>
    private async Task ShowEmptyRangeAsync(TextBlock message, string collectorName, int rowCount, DateTime startUtc, DateTime endUtc)
    {
        await SetOwnNoDataTextAsync(message, collectorName, rowCount, (startUtc, endUtc));
        message.Visibility = rowCount == 0 ? Visibility.Visible : Visibility.Collapsed;
    }

    /// <summary>The words each change grid's empty-state element started with, so a note that stops applying hands them back.</summary>
    private readonly Dictionary<TextBlock, string> _ownNoDataText = [];

    /// <summary>
    /// For an empty-state element that keeps its own words and its own visibility: the note's sentence where
    /// <see cref="EngineGapStateFromRuns"/> or, over a <paramref name="range"/>, the judge gives one, and the element's own words otherwise.
    /// </summary>
    private async Task SetOwnNoDataTextAsync(TextBlock message, string collectorName, int rowCount, (DateTime StartUtc, DateTime EndUtc)? range)
    {
        if (!_ownNoDataText.TryGetValue(message, out var ownText))
        {
            ownText = message.Text;
            _ownNoDataText[message] = ownText;
        }

        if (range is { } asked && rowCount == 0)
        {
            /* #14230: only system_health_events logs a cut-off ring buffer, so the config and default-trace grids get no extra read. */
            var note = collectorName == "system_health_events"
                ? await EmptyCaptureNoteAsync(collectorName, ownText, asked.StartUtc, asked.EndUtc)
                : await EmptyRangeNoteAsync(collectorName, asked.StartUtc, asked.EndUtc);
            /* A load that a newer one replaced writes nothing over its message. */
            ViewerReadScope.Current.ThrowIfCancellationRequested();
            PerformanceMonitor.Ui.EmptyState.SetMessage(message, note ?? ownText);
            return;
        }

        var (text, visibility) = await EngineGapStateAsync(collectorName, rowCount);
        PerformanceMonitor.Ui.EmptyState.SetMessage(message, visibility == Visibility.Visible ? text : ownText);
    }
}
