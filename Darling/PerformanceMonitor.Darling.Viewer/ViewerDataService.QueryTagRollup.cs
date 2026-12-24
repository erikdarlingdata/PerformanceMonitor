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
using PerformanceMonitor.Common;
using PerformanceMonitor.Common.QueryTags;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// #5988 part B: what the "Resource use by tag" view reads, from the shared <see cref="DarlingQueryTagRollupReader"/> (the code <c>get_resource_use_by_tag</c> runs).
/// <see cref="Unavailable"/> names each section that could not be served and why, <see cref="Refused"/> the servers the Query Store gate refused,
/// <see cref="Notes"/> a section's reach disclosure (a window the raw tier does not hold in full), and <see cref="Unwatched"/> why a
/// server's empty section is no all-clear (#12948).
/// </summary>
public sealed record QueryTagRollupData(
    IReadOnlyList<QueryTagNode> Tags,
    IReadOnlyDictionary<string, List<QueryTagRollupFact>> Sections,
    List<QueryTagDeadlockFact> Deadlocks,
    bool ScanTruncated,
    IReadOnlyDictionary<string, string> Unavailable,
    IReadOnlyDictionary<int, string> Refused,
    IReadOnlyDictionary<string, string> Notes,
    IReadOnlyCollection<int>? PgServerIds = null,
    IReadOnlyDictionary<(string Section, int ServerId), WatchVerdict>? Unwatched = null);

public sealed partial class ViewerDataService
{
    /// <summary>The Manage Query Tags window's store calls (#12805), on this login.</summary>
    public ManageQueryTagsModel CreateQueryTagsModel() =>
        new(_dataSource, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, IsReadOnly);

    /// <summary>
    /// Reads every section's facts for <paramref name="serverIds"/> over the window. Plan cache and procedures read the hourly io
    /// rollup when it reaches the window start and retention has left raw (<see cref="IoHourlyCoversWindow"/>), else raw.
    /// #6794: multi-server reads also take it inside raw retention (<see cref="QueryTagFleetRoute.ReadsHourlyInsideRaw"/>).
    /// Query Store reads the interval table through the MCP tool's gate. Late-starting or hourly sections say so in <c>Notes</c>.
    /// </summary>
    public async Task<QueryTagRollupData> GetQueryTagRollupDataAsync(
        IReadOnlyList<int> serverIds, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var ids = serverIds.ToArray();
        var seconds = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        var tags = await DarlingQueryTagRollupReader.ReadTagsAsync(_dataSource, cancellationToken, seconds);
        var (rollups, coverage) = await GetRollupAvailabilityAsync(cancellationToken);
        var now = DateTime.UtcNow;
        var sections = new Dictionary<string, List<QueryTagRollupFact>>();
        var unavailable = new Dictionary<string, string>();
        var notes = new Dictionary<string, string>();
        var at = QueryTagUsageNotes.Stamper(ids.Length);
        /* #12948: the collectors whose section a rollup or the interval table serves. Those keep their rows longer than the raw tables. */
        var heldElsewhere = new HashSet<string> { "query_store" };

        async Task StatsAsync(
            QueryTagRollupSection section, string hourlySql, string rawSql, string midSql, string ioView,
            bool grainHourly, string hourlyView, string dailyView, RawWindowFloor.Table floorTable)
        {
            var tier = RetentionTierRouter.Resolve(now, startUtc, grainHourly, dailyAvailable: false, coverage.For(hourlyView, dailyView));
            var measured = coverage.HourlyEndCeiling(ioView, startUtc);
            var hourly = IoHourlyCoversWindow(rollups, coverage, ioView, startUtc)
                && (tier != RetentionTier.Raw || QueryTagFleetRoute.ReadsHourlyInsideRaw(ids.Length, startUtc, endUtc, measured, coverage.FloorOf(ioView)));
            var ceiling = hourly ? measured : null;
            try
            {
                /* #11982: a section the route left on raw reads the window's whole hours from the io rollup where the store holds them for each
                   server (the MCP tool's read), and the two edges from raw, so the figures are the raw statement's. */
                sections[section.Name] = hourly
                    ? await DarlingQueryTagRollupReader.ReadFactsAsync(
                        _dataSource, hourlySql, section, ids, startUtc, endUtc, ceiling, cancellationToken, seconds)
                    : await DarlingQueryTagRollupReader.ReadRawOrMidFactsAsync(
                        _dataSource, coverage, ioView, rawSql, midSql, section, ids, startUtc, endUtc, cancellationToken, seconds);
                if (hourly)
                {
                    heldElsewhere.Add(section == QueryTagRollupSection.PlanCache ? "query_stats" : "procedure_stats");
                    notes[section.Name] = QueryTagUsageNotes.Hourly(HourlyWindowEdges.Describe(startUtc, null, endUtc, ceiling), at);
                }
                else
                {
                    foreach (var id in ids)
                    {
                        var floor = await RawWindowFloor.GetAsync(_dataSource, floorTable, id, startUtc, endUtc, seconds, cancellationToken);
                        if (RawWindowFloor.IsTruncated(floor, startUtc))
                        {
                            notes[section.Name] = QueryTagUsageNotes.RawFloor(QueryTagSourceWords.For(section.Name), RawWindowFloor.EffectiveStart(floor, startUtc), at);
                            break;
                        }
                    }
                }
            }
            catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedTable)
            {
                sections[section.Name] = [];
                unavailable[section.Name] = QueryTagUsageNotes.Missing(section.Name);
            }
        }

        await StatsAsync(QueryTagRollupSection.PlanCache, QueryTagRollupSql.PlanCacheHourlySql, QueryTagRollupSql.PlanCacheRawSql, QueryTagRollupSql.PlanCacheMidSql,
            TimescaleSupport.QueryStatsIoHourlyView, rollups.QueryGrainHourly,
            TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsDailyView, RawWindowFloor.Table.QueryStats);

        var qs = await DarlingQueryTagRollupReader.ReadQueryStoreAsync(_dataSource, ids, startUtc, endUtc, null, cancellationToken, seconds);
        if (qs.TableMissing)
        {
            sections[QueryTagRollupSection.QueryStore.Name] = [];
            unavailable[QueryTagRollupSection.QueryStore.Name] = QueryTagUsageNotes.Missing(QueryTagRollupSection.QueryStore.Name);
        }
        else
        {
            sections[QueryTagRollupSection.QueryStore.Name] = qs.Facts;
            if (qs.UsedHashHourly && !string.IsNullOrEmpty(qs.WindowEdgesNote))
            {
                var first = qs.RoutedStarts is { Count: > 0 } routed ? routed.Values.Max() : startUtc;
                notes[QueryTagRollupSection.QueryStore.Name] = QueryTagUsageNotes.QueryStore(qs.UsedHashDaily, first, qs.StartDroppedFrom, endUtc, at);
            }

            if (qs.BacklogHoursWaiting > 0)
            {
                /* #6865: the fleet read leaves out the hours that wait for the hourly builder; this is the newest span that needs none. */
                var served = qs.RoutedStarts is { Count: > 0 } span ? span.Values.Max() : startUtc;
                notes[QueryTagRollupSection.QueryStore.Name] = QueryTagUsageNotes.QueryStoreBacklog(
                    served, qs.BacklogHoursLeftOut, qs.BacklogHoursWaiting, at, notes.GetValueOrDefault(QueryTagRollupSection.QueryStore.Name));
            }

            if (qs.EndsBeforeApplied)
            {
                var name = QueryTagRollupSection.QueryStore.Name;
                notes[name] = notes.TryGetValue(name, out var said) ? said + " " + DarlingQueryTagRollupReader.QueryStoreIntervalNote : DarlingQueryTagRollupReader.QueryStoreIntervalNote;
            }

            if (qs.Allowed.Count == 0)
            {
                unavailable[QueryTagRollupSection.QueryStore.Name] = QueryTagUsageNotes.QueryStoreNotReadable(qs.Refused.Values);
            }
        }

        await StatsAsync(QueryTagRollupSection.Procedures, QueryTagRollupSql.ProceduresHourlySql, QueryTagRollupSql.ProceduresRawSql, QueryTagRollupSql.ProceduresMidSql,
            TimescaleSupport.ProcedureStatsIoHourlyView, rollups.ProcedureGrainHourly,
            TimescaleSupport.ProcedureStatsHourlyView, TimescaleSupport.ProcedureStatsDailyView, RawWindowFloor.Table.ProcedureStats);

        async Task AdditiveAsync(QueryTagRollupSection section, string sql)
        {
            try
            {
                sections[section.Name] = await DarlingQueryTagRollupReader.ReadFactsAsync(
                    _dataSource, sql, section, ids, startUtc, endUtc, null, cancellationToken, seconds);
            }
            catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedTable)
            {
                sections[section.Name] = [];
                unavailable[section.Name] = QueryTagUsageNotes.Missing(section.Name);
            }
        }

        await AdditiveAsync(QueryTagRollupSection.BlockingReports, QueryTagRollupSql.BlockingReportsSql);
        await AdditiveAsync(QueryTagRollupSection.BlockingSnapshots, QueryTagRollupSql.BlockingSnapshotsSql);

        var deadlocks = new List<QueryTagDeadlockFact>();
        var scanTruncated = false;
        try
        {
            (deadlocks, scanTruncated) = await DarlingQueryTagRollupReader.ReadDeadlocksAsync(_dataSource, ids, startUtc, endUtc, null, cancellationToken, seconds);
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedTable)
        {
            unavailable[QueryTagRollupSection.Deadlocks.Name] = QueryTagUsageNotes.Missing(QueryTagRollupSection.Deadlocks.Name);
        }

        /* #12363: the PostgreSQL targets in scope get a section of their own, the stored active-session samples counted per tag by the rules
           whose field has a PostgreSQL meaning (the read get_resource_use_by_tag runs). Sampled sessions, never CPU time. */
        var pgIds = await PostgresServerIdsAsync(ids, seconds, cancellationToken);
        if (pgIds.Count > 0)
        {
            try
            {
                var rules = (await new QueryTagRuleStore(_dataSource, seconds).ListRulesAsync(cancellationToken)).Select(r => r.ToRule()).ToList();
                sections[QueryTagRollupSection.PgActiveSessions.Name] = await DarlingQueryTagRollupReader.ReadPgSessionFactsAsync(
                    _dataSource, pgIds.ToArray(), startUtc, endUtc, rules, cancellationToken, seconds);
            }
            catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedTable)
            {
                sections[QueryTagRollupSection.PgActiveSessions.Name] = [];
                unavailable[QueryTagRollupSection.PgActiveSessions.Name] = QueryTagUsageNotes.Missing(QueryTagRollupSection.PgActiveSessions.Name);
            }
        }

        /* #12948: a fleet read's times take the clock its notes take. With no tag defined the window shows no section, so nothing is judged. */
        IEnumerable<int>? Quiet(string name)
        {
            if (tags.Count == 0 || unavailable.ContainsKey(name))
            {
                return null;
            }

            if (name == QueryTagRollupSection.Deadlocks.Name)
            {
                return ids.Except(pgIds).Except(deadlocks.Select(d => d.ServerId));
            }

            if (!sections.TryGetValue(name, out var facts))
            {
                return null;
            }

            var asked = name == QueryTagRollupSection.PgActiveSessions.Name ? pgIds : ids.Except(pgIds);
            return (name == QueryTagRollupSection.QueryStore.Name ? asked.Except(qs.Refused.Keys) : asked).Except(facts.Select(f => f.ServerId));
        }

        var unwatched = await QueryTagSectionWatch.JudgeAsync(
            Quiet,
            pairs => CardWatchReader.JudgePairsAsync(
                _dataSource, pairs, (_, collector) => heldElsewhere.Contains(collector), startUtc, endUtc, seconds,
                t => ids.Length == 1 ? ViewerTimeHelper.FormatForDisplay(t, EmptyClaimTimeFormat) : ViewerTimeHelper.FormatFleetWide(t, EmptyClaimTimeFormat),
                onFailure: ex => ViewerLogger.Warn("Viewer", $"Query tag watched range read failed: {ex.Message}"), cancellationToken: cancellationToken));

        return new QueryTagRollupData(tags, sections, deadlocks, scanTruncated, unavailable, qs.Refused, notes, pgIds, unwatched);
    }

    /// <summary>#12363: the servers among <paramref name="serverIds"/> whose registry row names a PostgreSQL engine (the question the MCP tool asks).</summary>
    private async Task<HashSet<int>> PostgresServerIdsAsync(int[] serverIds, int seconds, CancellationToken cancellationToken)
    {
        var found = new HashSet<int>();
        await using var command = _dataSource.CreateCommand("SELECT server_id, engine_kind FROM servers WHERE server_id = ANY($1) AND engine_kind IS NOT NULL");
        command.CommandTimeout = seconds;
        command.Parameters.Add(new NpgsqlParameter<int[]> { TypedValue = serverIds });
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            if (PerformanceMonitor.Collectors.MonitoredEngineKind.IsPostgres(reader.GetString(1)))
            {
                found.Add(reader.GetInt32(0));
            }
        }

        return found;
    }

    /// <summary>
    /// #7376: the servers whose Query Store section reads not_collected because each is a readable secondary Darling does not collect Query Store from,
    /// with the reason <c>get_query_store_top</c> gives (<see cref="DarlingQueryStoreReadableSecondary"/>).
    /// Asked after the read, and only of a server the gate refused that holds no Query Store rows and is not in <paramref name="skip"/>.
    /// A server with Query Store rows keeps them. One small read per such server.
    /// </summary>
    public async Task<Dictionary<int, string>> GetQueryStoreNotCollectedAsync(
        QueryTagRollupData data, IEnumerable<DarlingServer> servers, IReadOnlyDictionary<int, string> skip, CancellationToken cancellationToken = default)
    {
        var reasons = new Dictionary<int, string>();
        if (data.Refused.Count == 0)
        {
            return reasons;
        }

        var withRows = data.Sections.GetValueOrDefault(QueryTagRollupSection.QueryStore.Name)?.Select(f => f.ServerId).ToHashSet() ?? [];
        IReadOnlyList<CollectorScheduleRow>? scheduleRows = null;

        foreach (var server in servers)
        {
            if (!data.Refused.ContainsKey(server.ServerId) || withRows.Contains(server.ServerId) || skip.ContainsKey(server.ServerId))
            {
                continue;
            }

            /* #8402: the same judgment the MCP roll-up and the scheduler's gate apply, with the query_store_health collector's effective
               schedule read from the store's rows, so the window and the tools agree on which server is a readable secondary. */
            scheduleRows ??= await ReadScheduleOverridesForHealthAsync(cancellationToken);
            if (await DarlingQueryStoreReadableSecondary.MessageAsync(
                    _dataSource, server.ServerId, server.DisplayName, QueryStoreHealthCaptureRefreshes(scheduleRows, server.ServerId),
                    ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken) is { } reason)
            {
                reasons[server.ServerId] = reason;
            }
        }

        return reasons;
    }

    /// <summary>
    /// Whether the <c>query_store_health</c> collector's effective schedule lets it refresh its capture on the server: the service's
    /// own selection of the server's row over the fleet row, and the collector's default when neither row says.
    /// </summary>
    private static bool QueryStoreHealthCaptureRefreshes(IReadOnlyList<CollectorScheduleRow> rows, int serverId)
    {
        var name = PerformanceMonitor.Collectors.QueryStoreHealthCollector.Instance.Name;
        var (perServer, fleet) = PerformanceMonitor.Collectors.CollectorScheduleDefaults.SelectScheduleOverrides(name, serverId, rows);
        return perServer?.Enabled ?? fleet?.Enabled ?? PerformanceMonitor.Collectors.CollectorScheduleDefaults.All[name].DefaultEnabled;
    }

    /// <summary>The server's newest <c>query_store_health</c> capture time beside the store's own clock, both UTC. $1 server_id.</summary>
    private const string NewestQueryStoreHealthCaptureSql =
        "SELECT (SELECT MAX(h.capture_time) FROM v_query_store_health AS h WHERE h.server_id = $1), (now() AT TIME ZONE 'UTC')";

    /// <summary>
    /// #8541: why a Query Store read on this server has no rows. A readable secondary Darling does not collect from answers
    /// <paramref name="ReadableSecondary"/>, the MCP reads' sentence (<see cref="DarlingQueryStoreReadableSecondary"/>). Otherwise
    /// a <c>query_store_health</c> capture older than <see cref="PerformanceMonitor.Common.QueryStoreSnapshotStaleness.Threshold"/>
    /// (store clock) answers <paramref name="StaleCapture"/>. Both are null when there is no reason to give or a read fails.
    /// </summary>
    public async Task<(string? ReadableSecondary, string? StaleCapture)> GetQueryStoreEmptyReasonAsync(
        int serverId, string displayName, CancellationToken cancellationToken = default)
    {
        try
        {
            var healthCollector = PerformanceMonitor.Collectors.QueryStoreHealthCollector.Instance.Name;
            var scheduleRows = await ReadScheduleOverridesForHealthAsync(cancellationToken);
            var healthCaptureRefreshes = QueryStoreHealthCaptureRefreshes(scheduleRows, serverId);
            if (await DarlingQueryStoreReadableSecondary.MessageAsync(
                    _dataSource, serverId, displayName, healthCaptureRefreshes,
                    ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken) is { } secondary)
            {
                return (secondary, null);
            }

            await using var command = _dataSource.CreateCommand(NewestQueryStoreHealthCaptureSql);
            command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
            if (!await reader.ReadAsync(cancellationToken) || reader.IsDBNull(0))
            {
                return (null, null);
            }

            return (null, PerformanceMonitor.Common.QueryStoreSnapshotStaleness.PanelNote(
                DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc),
                DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Utc),
                healthCollector,
                healthCaptureRefreshes,
                /* The interval the health reads judge the collector by: the server's row, else the fleet row, else the shipped one. */
                PerformanceMonitor.Collectors.CollectorScheduleDefaults.ResolveEffectiveIntervalMinutes(healthCollector, serverId, scheduleRows) is int minutes and > 0
                    ? minutes
                    : PerformanceMonitor.Collectors.CollectorScheduleDefaults.All[healthCollector].FrequencyMinutes));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return (null, null);
        }
    }
}
