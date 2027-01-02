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
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>#12948: what an empty screen may claim, from the runs of the collector behind it.</summary>
public sealed partial class ViewerDataService
{
    private const string EmptyClaimTimeFormat = "yyyy-MM-dd HH:mm:ss";

    /// <summary>
    /// Stamps whether the Overview's window was watched to its end, from one read for every card. A failed read stamps "not
    /// watched": it shows nothing about the window.
    /// </summary>
    public async Task<Action<ServerSummaryItem>> ReadCardsWatchedAsync(
        IReadOnlyList<int> serverIds, IReadOnlySet<int> postgresIds, DateTime nowUtc, CancellationToken cancellationToken = default)
    {
        IReadOnlySet<(int ServerId, string Collector)> watched = new HashSet<(int ServerId, string Collector)>();
        try
        {
            watched = await CardWatchReader.ReadAsync(
                _dataSource, serverIds, postgresIds, nowUtc - ServerHealthThresholds.DeadlockRateMinimumWindow, nowUtc,
                ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ViewerLogger.Warn("Overview", $"watched window read failed, zero blocking and deadlock counts show as --: {ex.Message}");
        }

        return card =>
        {
            card.BlockingWatched = CardWatchReader.BlockingWatched(watched, card.ServerId, card.IsPostgres);
            card.DeadlocksWatched = CardWatchReader.DeadlocksWatched(watched, card.ServerId, card.IsPostgres);
        };
    }

    /// <summary>The Job History sentence for a range not watched to its end, or null. At All Servers it names the first such server.</summary>
    internal async Task<string?> JobHistoryEmptyClaimAsync(
        int? pickedServerId, JobHistoryServers? servers, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        bool HasNoCollector(int id) => servers is not null
            && (servers.AzureSqlDatabaseIds.Contains(id) || servers.EngineGapNotes?.ContainsKey(id) == true);

        if (pickedServerId is int picked)
        {
            return HasNoCollector(picked) ? null : (await JudgeJobHistoryAsync(picked, startUtc, endUtc, cancellationToken)).Sentence;
        }

        /* #12948: eight at a time, so a large fleet does not wait on one read after another. The first in list order is named. */
        foreach (var block in (servers?.Choices ?? []).Where(s => !HasNoCollector(s.ServerId)).Chunk(8))
        {
            cancellationToken.ThrowIfCancellationRequested();
            var verdicts = await Task.WhenAll(block.Select(s => JudgeJobHistoryAsync(s.ServerId, startUtc, endUtc, cancellationToken)));
            var first = Array.FindIndex(verdicts, v => v.Sentence is not null);
            if (first >= 0)
            {
                return $"{block[first].ServerName}: {verdicts[first].Sentence}";
            }
        }

        return null;
    }

    /// <summary>The tab lists several servers, so its sentence takes the clock a fleet-wide row takes.</summary>
    private Task<WatchVerdict> JudgeJobHistoryAsync(int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken) =>
        CollectorWatchReader.JudgeAsync(
            _dataSource, serverId, null, "job_history", startUtc, endUtc,
            at => ViewerTimeHelper.FormatFleetWide(at, EmptyClaimTimeFormat),
            onFailure: ex => ViewerLogger.Warn("Job History", $"watched range read failed: {ex.Message}"), cancellationToken: cancellationToken);

    /// <summary>
    /// The sentence for an empty screen whose range was not watched to its end or whose rows are gone, or null for a watched range.
    /// A screen that read a rollup (<paramref name="readRaw"/> false) is judged on the collector's runs alone, because a rollup keeps
    /// rows the raw table lost.
    /// </summary>
    internal async Task<string?> EmptyRangeClaimAsync(
        int serverId, string collectorName, DateTime startUtc, DateTime endUtc, bool readRaw, CancellationToken cancellationToken = default) =>
        (await JudgeEmptyRangeAsync(serverId, collectorName, startUtc, endUtc, readRaw, cancellationToken)).Sentence;

    /// <summary>#13522: how much of a comparison's current range was watched. <paramref name="overRows"/> is for a range that has rows.</summary>
    internal Task<WatchVerdict> JudgeComparedRangeAsync(
        int serverId, string collectorName, DateTime startUtc, DateTime endUtc, bool readRaw, bool overRows, CancellationToken cancellationToken = default) =>
        JudgeEmptyRangeAsync(serverId, collectorName, startUtc, endUtc, readRaw, cancellationToken, PerformanceMonitor.Ui.ComparisonBaselineNote.SpokenCollector(collectorName), overRows);

    /// <summary>#13665: the databases whose Query Store stopped in a compared period, or null when the captures could not be read.</summary>
    internal Task<IReadOnlyList<QueryStoreStop>?> ReadQueryStoreStopsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyCollection<string> databases, CancellationToken cancellationToken = default) =>
        QueryStoreStopReader.ReadAsync(_dataSource, serverId, startUtc, endUtc, databases,
            ex => ViewerLogger.Warn("Viewer", $"Query Store states of a compared period could not be read: {ex.Message}"), cancellationToken: cancellationToken);

    /// <summary>The verdict behind <see cref="EmptyRangeClaimAsync"/>.</summary>
    private Task<WatchVerdict> JudgeEmptyRangeAsync(
        int serverId, string collectorName, DateTime startUtc, DateTime endUtc, bool readRaw, CancellationToken cancellationToken, string? spokenName = null, bool overRows = false) =>
        CollectorWatchReader.JudgeAsync(
            _dataSource, serverId, null, collectorName, startUtc, endUtc,
            at => ViewerTimeHelper.FormatForDisplay(at, EmptyClaimTimeFormat), overRows,
            onFailure: ex => ViewerLogger.Warn("Viewer", $"{collectorName} watched range read failed: {ex.Message}"),
            heldElsewhere: !readRaw, spokenName: spokenName, cancellationToken: cancellationToken);

    /// <summary>
    /// #13253: the verdict on a comparison baseline that came back with no rows, and where the data of its source starts.
    /// <paramref name="dataStart"/> is the read the comparison started (#13201). A source that holds a part of the baseline is judged on
    /// the runs alone. One that holds none of it is judged as raw rows are, so rows that aged out are named as gone, and the start is then the
    /// oldest row stored after the baseline (#13313).
    /// </summary>
    internal async Task<(WatchVerdict Verdict, DateTime? DataStart)> JudgeEmptyBaselineAsync(
        int serverId, string collectorName, DateTime startUtc, DateTime endUtc, Task<DateTime?>? dataStart, CancellationToken cancellationToken = default)
    {
        DateTime? start;
        try
        {
            start = (dataStart is null ? null : await dataStart)
                ?? await ShortRollupBaselineStartAsync(serverId, collectorName, startUtc, endUtc, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ViewerLogger.Warn("Viewer", $"{collectorName} comparison baseline start read failed: {ex.Message}");
            return (WatchVerdict.Unknown, null);
        }

        /* A start inside the baseline can be a run that stored nothing, so only a stored row that old shows that the baseline is held. */
        (bool Gone, DateTime? Oldest)? stored = null;
        if (start > startUtc && start < endUtc)
        {
            stored = await StoredAfterBaselineAsync(serverId, collectorName, startUtc, endUtc, cancellationToken);
            if (stored is null)
            {
                return (WatchVerdict.Unknown, null);
            }
        }

        var held = start < endUtc && stored is not { Gone: true };
        var verdict = await JudgeEmptyRangeAsync(
            serverId, collectorName, startUtc, endUtc, readRaw: !held, cancellationToken, PerformanceMonitor.Ui.ComparisonBaselineNote.SpokenCollector(collectorName));
        if (verdict.Kind != WatchKind.NotHeld)
        {
            return (verdict, start);
        }

        stored ??= await StoredAfterBaselineAsync(serverId, collectorName, startUtc, endUtc, cancellationToken);
        return (verdict, stored?.Oldest);
    }

    /// <summary>
    /// #13313: whether the comparison can read no row from before the baseline's end, and then the oldest row after it, if one is stored.
    /// Null when the read failed, or when it cannot tell (#13344).
    /// </summary>
    private async Task<(bool Gone, DateTime? Oldest)?> StoredAfterBaselineAsync(
        int serverId, string collectorName, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken)
    {
        var statement = "oldest raw or hourly row";
        try
        {
            if (collectorName == "query_store")
            {
                var raw = await OldestStoredAsync("query_store_stats", [], serverId, cancellationToken);
                if (raw < endUtc)
                {
                    return (false, null);
                }

                var table = await QueryStoreIntervalStartAsync(serverId, startUtc, endUtc, name => statement = name, cancellationToken);
                if (table.Oldest < endUtc)
                {
                    return (false, null);
                }

                if (!table.NoneBeforeEnd)
                {
                    ViewerLogger.Info("Viewer", $"{collectorName} comparison baseline: the rows read do not show whether older ones are stored");
                    return null;
                }

                return (true, table.IsStart ? Earlier(raw, table.Oldest) : null);
            }

            var oldest = collectorName switch
            {
                "query_stats" => await OldestStoredAsync("query_stats", ServerDataStart.QueryStatsHourlyViews, serverId, cancellationToken),
                "procedure_stats" => await OldestStoredAsync("procedure_stats", ServerDataStart.ProcedureStatsHourlyViews, serverId, cancellationToken),
                _ => null,
            };
            return oldest < endUtc ? (false, null) : (true, oldest);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ViewerLogger.Warn("Viewer", $"{collectorName} oldest stored row read failed ({statement}): {ex.Message}");
            return null;
        }
    }

    /// <summary>
    /// #13313: the server's oldest row that a comparison from <paramref name="startUtc"/> can read in the Query Store interval table, or null when
    /// none was found or raw answers. #13344: a few rows are read, so <c>IsStart</c> says that no other row is more than an interval older (more when collection stopped right after the read's start), and
    /// <c>NoneBeforeEnd</c> that no row but <c>Oldest</c> can lie before <paramref name="endUtc"/>. <paramref name="reading"/> gets the name of
    /// each statement before it runs.
    /// </summary>
    private async Task<(DateTime? Oldest, bool IsStart, bool NoneBeforeEnd)> QueryStoreIntervalStartAsync(
        int serverId, DateTime startUtc, DateTime endUtc, Action<string> reading, CancellationToken cancellationToken)
    {
        cancellationToken = ViewerReadScope.Effective(cancellationToken);
        reading("store schema version");
        if ((_cachedStoreSchemaVersion ??= await GetStoreSchemaVersionAsync(cancellationToken)) is not int version || version < QueryStoreIntervalWideMinSchemaVersion)
        {
            return (null, true, true);
        }

        reading("Query Store interval table or raw decision");
        var now = DateTime.UtcNow;
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
        var plan = await QueryStoreIntervalWide.ResolveReadAsync(
            connection, serverId, startUtc, now, now, QueryStoreIntervalWide.GridWideMinWindow, ViewerCommandDeadlines.CurrentInteractiveReadSeconds,
            logger: null, legacyRows: QueryStoreIntervalWide.LegacyRows.Allow, cancellationToken, splitAtLiteralEnd: true);
        /* The table may hold older rows than raw, so a decision that failed leaves the start unknown. */
        if (plan.DecisionError is { } error)
        {
            throw error;
        }

        if (!plan.UseTable)
        {
            return (null, true, true);
        }

        reading(nameof(QueryStoreIntervalWide.OldestRowFromSql));
        /* The plan's start can be the oldest raw chunk of the whole store, so it says nothing about this server's rows. */
        await using var command = new NpgsqlCommand(QueryStoreIntervalWide.OldestRowFromSql, connection);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(plan.ReadStart, DateTimeKind.Unspecified) });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);
        var belowComplete = reader.GetBoolean(2);
        return (
            reader.IsDBNull(0) ? null : DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc),
            belowComplete || reader.GetBoolean(1),
            plan.ReadStart >= endUtc || (belowComplete && (reader.IsDBNull(3) || reader.GetDateTime(3) >= endUtc)));
    }

    /// <summary>#13253: the start for a baseline too short for the comparison's own start read (<see cref="DataWindowFloor.GetForServerAsync(NpgsqlDataSource, IReadOnlyList{DataWindowFloor.Source}, int, DateTime, DateTime, int, CancellationToken)"/>)
    /// when a rollup answered it, over the rollup's <c>(server_id, bucket)</c> index. Null for any other baseline.</summary>
    private async Task<DateTime?> ShortRollupBaselineStartAsync(
        int serverId, string collectorName, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken)
    {
        if (endUtc - startUtc > DurationTrendRouting.TruncationSlack)
        {
            return null;
        }

        var (window, rawTable) = collectorName switch
        {
            "query_stats" => (await PlanQueryStatsComparisonWindowAsync(startUtc, endUtc, cancellationToken), "query_stats"),
            "procedure_stats" => (await PlanProcedureStatsComparisonWindowAsync(startUtc, endUtc, cancellationToken), "procedure_stats"),
            _ => (null, ""),
        };
        return window is { UsesRollup: true }
            ? await DataWindowFloor.ReadForServerAsync(_dataSource, BaselineStartSources(window.FromClause!, rawTable), serverId, startUtc, endUtc,
                ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken)
            : null;
    }

    /// <summary>The time one analysis pass looks back.</summary>
    private static readonly TimeSpan s_analysisWindow = TimeSpan.FromHours(4);

    /// <summary>How long after its interval a pass may still finish.</summary>
    private static readonly TimeSpan s_analysisSlack = TimeSpan.FromMinutes(30);

    private const string AnalysisIntervalSql = "SELECT analysis_interval_minutes FROM config_alert_settings WHERE id = 1";

    /// <summary>
    /// #13021: why an analysis with no findings is not "All clear", or null when it is: the collector that measures a pass's coverage
    /// did not watch the last <see cref="s_analysisWindow"/>, or no pass has finished in it. An interval longer than that window gives a pass
    /// until its interval and <see cref="s_analysisSlack"/> are over (#13040).
    /// </summary>
    internal async Task<string?> UnwatchedAnalysisNoteAsync(
        int serverId, bool isPostgres, AnalysisStateMarker state, Func<DateTime, string> formatTime, CancellationToken cancellationToken = default)
    {
        var now = DateTime.UtcNow;
        var start = now - s_analysisWindow;
        var verdict = await CollectorWatchReader.JudgeAsync(
            _dataSource, serverId, null, isPostgres ? "pg_database_stats" : "wait_stats", start, now, formatTime, overRows: true,
            onFailure: ex =>
            {
                if (!cancellationToken.IsCancellationRequested)
                {
                    ViewerLogger.Warn("Recommendations", $"watched range read failed: {ex.Message}");
                }
            }, cancellationToken: cancellationToken);
        if (verdict.Sentence is not null || state.AnalysisTimeUtc >= start)
        {
            return verdict.Sentence;
        }

        return state.AnalysisTimeUtc < now - await ReadAnalysisIntervalAsync(cancellationToken) - s_analysisSlack
            ? $"The last analysis finished on {formatTime(state.AnalysisTimeUtc)}, so newer data has not been analyzed."
            : null;
    }

    /// <summary>The store's analysis interval, or zero when it cannot be read, which leaves the look back above to decide.</summary>
    private async Task<TimeSpan> ReadAnalysisIntervalAsync(CancellationToken cancellationToken)
    {
        cancellationToken = ViewerReadScope.Effective(cancellationToken);
        try
        {
            await using var command = _dataSource.CreateCommand(AnalysisIntervalSql);
            command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
            return await command.ExecuteScalarAsync(cancellationToken) is int minutes ? TimeSpan.FromMinutes(minutes) : TimeSpan.Zero;
        }
        catch (Exception ex) when (ex is not OperationCanceledException && !cancellationToken.IsCancellationRequested)
        {
            ViewerLogger.Warn("Recommendations", $"analysis interval read failed: {ex.Message}");
            return TimeSpan.Zero;
        }
    }

    private const string TraceFlagRunFactsSql = """
        SELECT COUNT(*) OVER (), collection_time, COALESCE(rows_collected, 0)::bigint
        FROM collect.collection_log
        WHERE server_id = $1
        AND   collector_name = 'trace_flags'
        AND   status = 'SUCCESS'
        ORDER BY collection_time DESC
        LIMIT 1
        """;

    /// <summary>The Trace Flags grid's sentence when no successful run shows that no flag is enabled, or null when one does.</summary>
    internal async Task<string?> TraceFlagsEmptyClaimAsync(int serverId, CancellationToken cancellationToken = default)
    {
        cancellationToken = ViewerReadScope.Effective(cancellationToken);
        await using var command = _dataSource.CreateCommand(TraceFlagRunFactsSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        var facts = await reader.ReadAsync(cancellationToken)
            ? new CollectorRunFacts(reader.GetInt64(0), null, DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Utc), reader.GetInt64(2))
            : CollectorRunFacts.None;
        var (status, message) = facts.TraceFlagsEmpty();
        return status == "empty" ? null : message;
    }
}
