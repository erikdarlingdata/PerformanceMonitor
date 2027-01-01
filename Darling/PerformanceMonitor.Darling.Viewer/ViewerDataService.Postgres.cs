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
using Npgsql;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The viewer's PostgreSQL reader layer (#2530) for <see cref="ViewerPostgresTabs"/>. Reads run the SAME SQL as the MCP surface
/// (<c>DarlingPg*Reader</c>), so they cannot diverge. Display projections keep sentinels out of grids: <c>-1</c> is "not
/// measured", <c>pg_stat_io</c>'s write side is absent on Aurora, and naive UTC goes through
/// <see cref="ViewerTimeHelper.ForDisplay"/>.
/// </summary>
public sealed partial class ViewerDataService
{
    /// <summary>
    /// Per-collector collection facts for one server over the window. The <c>text[]</c> cast is required: Npgsql's inference
    /// through <c>= ANY($4)</c> fails at runtime.
    /// <para>A collector this engine can never run writes no <c>collection_log</c> row, so
    /// <see cref="BuildPostgresCollectorHealth"/> composes against the catalog to still show it.</para>
    /// <para>$1 server_id, $2/$3 window (naive UTC), $4 collector names.</para>
    /// </summary>
    public const string PostgresCollectorHealthSql = """
        SELECT
            collector_name                                                        AS collector_name,
            MAX(collection_time)                                                  AS last_run_at,
            MAX(collection_time) FILTER (WHERE status = 'SUCCESS')                AS last_success_at,
            CAST(COUNT(*) AS bigint)                                              AS runs,
            CAST(COUNT(*) FILTER (WHERE status <> 'SUCCESS') AS bigint)           AS failed_runs,
            CAST(COALESCE(SUM(rows_collected), 0) AS bigint)                      AS rows_collected,
            (ARRAY_AGG(status ORDER BY collection_time DESC))[1]                  AS last_status,
            /* The newest NON-EMPTY message, not the newest message. A collector that failed an hour ago and
               has succeeded quietly since would otherwise show a blank explanation for a non-zero failure
               count, which reads as the grid having nothing to say about it. */
            (ARRAY_AGG(error_message ORDER BY (error_message IS NULL), collection_time DESC))[1]
                                                                                  AS last_message
        FROM v_collection_log
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        AND   collector_name = ANY($4::text[])
        GROUP BY collector_name
        """;

    /// <summary>One collector's raw <c>collection_log</c> facts over the window, before the catalog join.</summary>
    public sealed record PostgresCollectorLogFacts(
        string CollectorName,
        DateTime? LastRunAt,
        DateTime? LastSuccessAt,
        long Runs,
        long FailedRuns,
        long RowsCollected,
        string? LastStatus,
        string? LastMessage);

    /// <summary>Runs <see cref="PostgresCollectorHealthSql"/> for the PostgreSQL collectors the catalog ships.</summary>
    public async Task<List<PostgresCollectorLogFacts>> GetPostgresCollectorLogFactsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, IReadOnlyList<string> collectorNames,
        CancellationToken cancellationToken = default)
    {
        var facts = new List<PostgresCollectorLogFacts>();
        if (collectorNames.Count == 0)
        {
            return facts;
        }

        await using var command = _dataSource.CreateCommand(PostgresCollectorHealthSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        /* Kind-Unspecified at the bind, per the store's naive-UTC discipline: a Kind=Utc DateTime makes
           Npgsql infer timestamptz, and PostgreSQL then zone-shifts these naive columns to compare them, so
           east of UTC the window slides off the data and the read silently returns nothing. */
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified) });
        command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = collectorNames.ToArray() });

        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            facts.Add(new PostgresCollectorLogFacts(
                reader.GetString(0),
                reader.IsDBNull(1) ? null : reader.GetDateTime(1),
                reader.IsDBNull(2) ? null : reader.GetDateTime(2),
                reader.IsDBNull(3) ? 0 : reader.GetInt64(3),
                reader.IsDBNull(4) ? 0 : reader.GetInt64(4),
                reader.IsDBNull(5) ? 0 : reader.GetInt64(5),
                reader.IsDBNull(6) ? null : reader.GetString(6),
                reader.IsDBNull(7) ? null : reader.GetString(7)));
        }

        return facts;
    }

    /// <summary>One row of the Overview tab's grid: a PostgreSQL collector and what it did for this server.</summary>
    public sealed class PostgresCollectorHealthRow
    {
        public string Collector { get; init; } = "";
        public string StoreTable { get; init; } = "";
        public string Status { get; init; } = "";
        public string LastRun { get; init; } = "";
        /// <summary>The UTC instant <see cref="LastRun"/> is formatted from. The column sorts by it, not by that text.</summary>
        public DateTime? LastRunUtc { get; init; }
        public long Runs { get; init; }
        public long FailedRuns { get; init; }
        public long RowsCollected { get; init; }
        public string Explanation { get; init; } = "";

        /// <summary>Drives the grid's row highlight: true for a collector this server does not run (its engine,
        /// its version or a missing address), which is a fact to read rather than a fault to chase.</summary>
        public bool IsPermanentGap { get; init; }

        /// <summary>Drives the grid's row highlight for a collector that IS supposed to run and is not.</summary>
        public bool IsFault { get; init; }
    }

    /// <summary>
    /// Composes the Overview grid from <see cref="CollectorCatalog"/>, filled in from the log, so a collector with no row still shows
    /// with its reason (#2530). Three states stay distinct: a permanent engine gap
    /// (<see cref="CollectorEngineCapability.NotCollectedMessage"/>), no rows in the window, and a failed run with its error.
    /// <para>#8913: on Aurora, a collector whose extension is not offered (<paramref name="extensionsNotOffered"/>) is an engine
    /// limit, as on Collection Health.</para>
    /// </summary>
    internal static string? PostgresVersionGap(DarlingServer server, string collectorName) =>
        string.Equals(collectorName, "pg_io_stats", StringComparison.Ordinal)
            ? DarlingPgIoReader.NotCollectedForVersionMessage(server.DisplayName, server.PostgresMajorVersion)
            : null;

    /// <summary>
    /// #12296: the sentence for a collector that runs only on an Aurora or RDS endpoint, on a stock-kind server with no run of it on record.
    /// The engine gate cannot tell self-hosted from RDS, so the collector's own run record decides, as for the MCP reads.
    /// <paramref name="rdsEndpointRan"/> is the collectors with a run on record
    /// (<see cref="GetPostgresRdsEndpointRunsAsync"/>), and null when not read, which makes no claim.
    /// </summary>
    internal static string? RdsEndpointGap(DarlingServer server, string collectorName, IReadOnlyCollection<string>? rdsEndpointRan) =>
        rdsEndpointRan is null
            ? null
            : CollectorEngineCapability.RdsEndpointGapMessage(server.DisplayName, server.EngineKind, collectorName, rdsEndpointRan.Contains(collectorName));

    /// <summary>The collectors that run only on an Aurora or RDS endpoint and have a run on record for this server, each with its newest run (#12296, #13526).</summary>
    public async Task<Dictionary<string, DateTime>> GetPostgresRdsEndpointRunsAsync(
        int serverId, string? engineKind, CancellationToken cancellationToken = default)
    {
        var ran = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        if (!MonitoredEngineKind.IsPostgres(engineKind))
        {
            return ran;
        }

        var names = CollectorCatalog.All
            .Where(d => CollectorEngineCapability.NeedsAwsRdsEndpoint(d, engineKind))
            .Select(d => d.Name)
            .ToArray();
        await using var command = _dataSource.CreateCommand("""
            SELECT c.name, newest.collection_time
            FROM unnest($2::text[]) AS c(name)
            CROSS JOIN LATERAL (
                SELECT l.collection_time
                FROM collect.collection_log AS l
                WHERE l.server_id = $1 AND l.collector_name = c.name
                ORDER BY l.collection_time DESC
                LIMIT 1
            ) AS newest
            """);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = names });
        await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
        while (await reader.ReadAsync(cancellationToken))
        {
            ran[reader.GetString(0)] = DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Utc);
        }

        return ran;
    }

    public static List<PostgresCollectorHealthRow> BuildPostgresCollectorHealth(
        DarlingServer server,
        IReadOnlyList<ICollectorSchemaInfo> postgresCollectors,
        IReadOnlyList<PostgresCollectorLogFacts> logFacts,
        IReadOnlyCollection<string>? extensionsNotOffered = null,
        bool? postgresIsInRecovery = null,
        IReadOnlyCollection<string>? rdsEndpointRan = null,
        CollectorAddresses? addresses = null,
        IReadOnlyDictionary<string, DateTime>? stoppedAt = null)
    {
        ArgumentNullException.ThrowIfNull(server);
        ArgumentNullException.ThrowIfNull(postgresCollectors);
        ArgumentNullException.ThrowIfNull(logFacts);

        var byName = logFacts.ToDictionary(f => f.CollectorName, StringComparer.Ordinal);
        var rows = new List<PostgresCollectorHealthRow>();

        foreach (var definition in postgresCollectors)
        {
            /* #12033: the stored role gates a read replica's writer-only collectors, which run on no replica and so write no log row. The
               PostgreSQL major is judged by PostgresVersionGap below, so a version gap keeps its own status. */
            var engineGap = GooglePostgresCloudGap.Message(server.DisplayName, server.EngineKind, definition.Name)
                ?? (server.IsHorizonDb ? CollectorEngineCapability.HorizonDbServerLogGapMessage(server.DisplayName, definition.Name) : null)
                ?? CollectorEngineCapability.NotCollectedMessage(
                server.DisplayName, server.EngineEdition, server.EngineKind, definition.Name, server.AwsRdsKind, extensionsNotOffered,
                postgresIsInRecovery: postgresIsInRecovery)
                ?? RdsEndpointGap(server, definition.Name, rdsEndpointRan);
            /* #8918: a PostgreSQL 15 target has no pg_stat_io, so pg_io_stats never runs there. That is a gap, not a collector that should have run. */
            var versionGap = engineGap is null ? PostgresVersionGap(server, definition.Name) : null;
            var gap = engineGap ?? versionGap ?? CollectorAddresses.MissingMessage(server.DisplayName, server.EngineKind, definition.Name, addresses);

            byName.TryGetValue(definition.Name, out var facts);

            string status;
            var isFault = false;
            if (gap is not null)
            {
                status = engineGap is not null ? "Not collected on this engine" : versionGap is not null ? "Not collected on this version" : "No address set";
            }
            else if (stoppedAt?.ContainsKey(definition.Name) == true)
            {
                status = "Stopped";
                isFault = true;
            }
            else if (facts is null)
            {
                status = "No runs in this window";
                isFault = true;
            }
            else if (facts.FailedRuns > 0)
            {
                status = string.Equals(facts.LastStatus, "SUCCESS", StringComparison.Ordinal)
                    ? "Recovered"
                    : facts.LastStatus ?? "Failing";
                isFault = !string.Equals(facts.LastStatus, "SUCCESS", StringComparison.Ordinal);
            }
            else
            {
                status = "Collecting";
            }

            var lastRunAt = facts?.LastRunAt ?? (gap is null && stoppedAt is not null && stoppedAt.TryGetValue(definition.Name, out var stopped) ? stopped : null);
            rows.Add(new PostgresCollectorHealthRow
            {
                Collector = definition.Name,
                StoreTable = definition.TargetTable,
                Status = status,
                LastRun = lastRunAt is { } at
                    ? ViewerTimeHelper.FormatForDisplay(at, "yyyy-MM-dd HH:mm")
                    : "",
                LastRunUtc = lastRunAt,
                Runs = facts?.Runs ?? 0,
                FailedRuns = facts?.FailedRuns ?? 0,
                RowsCollected = facts?.RowsCollected ?? 0,
                /* The engine sentence wins over the last error when both exist: a collector that cannot run
                   here has no error worth showing, and a stale one from before a migration would be the more
                   confusing of the two. */
                Explanation = gap ?? facts?.LastMessage ?? "",
                IsPermanentGap = gap is not null,
                IsFault = isFault,
            });
        }

        return rows;
    }


    /// <summary>Vacuum tab, panel 1 — what is holding the xmin horizon back, by cause. Includes rows that cleared since the newest run (#7878): the tab lists the current ones and counts the rest in its note. The same holds for the autovacuum, wraparound and slot reads below.
    /// <para>#8014: also the window's capture count, the denominator of the Held In column. It is read after the rows on the same task, not beside them, so the panel still takes one connection from the pool.</para></summary>
    public async Task<(List<DarlingPgXminReader.PgXminRow> Rows, long CapturesInWindow)> GetPgXminHorizonAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var rows = await DarlingPgXminReader.GetPgXminHorizonAsync(_dataSource, serverId, startUtc, endUtc, includeCleared: true, cancellationToken: cancellationToken);
        var captures = await DarlingPgXminReader.GetXminCapturesInWindowAsync(_dataSource, serverId, startUtc, endUtc, cancellationToken);
        return (rows, captures);
    }

    /// <summary>Vacuum tab, panel 2 — per-table autovacuum backlog, ranked by ratio to the table's own threshold.</summary>
    public Task<List<DarlingPgAutovacuumReader.PgAutovacuumRow>> GetPgAutovacuumAsync(
        int serverId, DateTime startUtc, DateTime endUtc, int limit = 100, CancellationToken cancellationToken = default) =>
        DarlingPgAutovacuumReader.GetPgAutovacuumAsync(_dataSource, serverId, startUtc, endUtc, limit, includeCleared: true, cancellationToken: cancellationToken);

    /// <summary>Vacuum tab, panel 7 (#12362 part C): the vacuum advice, built by the same shared read and rules as <c>get_pg_autovacuum_health</c>'s <c>recommendations</c>.</summary>
    public Task<DarlingPgVacuumAdvice.Section> GetPgVacuumAdviceAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        DarlingPgVacuumAdvice.ReadAsync(
            _dataSource, serverId, startUtc, endUtc, ct => DarlingPgVacuumAdvice.ReadEngineAsync(_dataSource, serverId, ct),
            (what, ex, readFailed) => LogSkippedVacuumSource(VacuumReadFailureGate, serverId, DateTime.UtcNow, what, ex, readFailed, ViewerLogger.Warn, ViewerLogger.Debug),
            cancellationToken);

    private static readonly VacuumReadFailureLogGate VacuumReadFailureGate = new();

    /// <summary>A skipped advice source: an expected skip is a debug line, a failed read a warning at most once per server per <see cref="VacuumReadFailureLogGate.MinGap"/> and a debug line otherwise (#12514).</summary>
    internal static void LogSkippedVacuumSource(
        VacuumReadFailureLogGate gate, int serverId, DateTime nowUtc, string what, Exception ex, bool readFailed,
        Action<string, string> warn, Action<string, string> debug)
    {
        if (!readFailed)
        {
            debug("Vacuum", $"{what}: {ex.Message}");
        }
        else if (gate.IsDue(serverId, nowUtc))
        {
            warn("Vacuum", $"{what} (server {serverId}), further failed reads for this server are not logged for a while: {ViewerRefreshFailure.Chain(ex)}");
        }
        else
        {
            debug("Vacuum", $"{what} (server {serverId}), failed read held back by the log gate: {ViewerRefreshFailure.Chain(ex)}");
        }
    }

    /// <summary>Vacuum tab, panel 3 — per-database transaction-ID and multixact freeze headroom.</summary>
    public Task<List<DarlingPgWraparoundReader.PgWraparoundRow>> GetPgWraparoundAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        DarlingPgWraparoundReader.GetPgWraparoundAsync(_dataSource, serverId, startUtc, endUtc, includeCleared: true, cancellationToken: cancellationToken);

    /// <summary>Vacuum tab, panel 5 (#12133): the 20 oldest relations across all databases (the ones that hold the freeze floors), from the newest capture in the window, the same read <c>get_pg_wraparound_tables</c> serves.</summary>
    public async Task<List<DarlingPgWraparoundTablesReader.PgWraparoundTableRow>> GetPgWraparoundTablesAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        /* #12219: the read lists every relation of the capture, which can be every table of every database. The MCP tool lists its default 20, oldest first, and so does this grid. */
        var rows = await DarlingPgWraparoundTablesReader.ReadAsync(_dataSource, serverId, startUtc, endUtc, null, cancellationToken);
        return rows.Take(PgWraparoundTablesListed).ToList();
    }

    /// <summary>The relations the Freeze floor tables grid lists: the MCP tool's default, <c>get_pg_wraparound_tables</c> limit 20.</summary>
    internal const int PgWraparoundTablesListed = 20;

    /// <summary>Waits tab — Aurora's cumulative wait counters, differenced over the window.</summary>
    public Task<List<DarlingPgWaitReader.PgWaitRow>> GetPgWaitStatsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, int limit = 50, CancellationToken cancellationToken = default) =>
        DarlingPgWaitReader.GetPgWaitStatsAsync(_dataSource, serverId, startUtc, endUtc, limit, cancellationToken);

    /// <summary>What the settings history says of <c>track_io_timing</c> over the I/O grid's window (#13527).</summary>
    public async Task<DarlingPgIoTiming.Summary> GetPgIoTimingAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        (await ReadPgIoTimingAsync(serverId, startUtc, endUtc, cancellationToken)).Over(startUtc, endUtc);

    /// <summary>The settings history of the I/O grid and of its trend. A failed read shows as not known and never costs the rows (#13660).</summary>
    private Task<DarlingPgIoTiming> ReadPgIoTimingAsync(int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken) =>
        DarlingPgIoTiming.ReadOrUnreadAsync(_dataSource, serverId, startUtc, endUtc,
            e => ViewerLogger.Warn("ViewerDataService", $"PostgreSQL I/O: the track_io_timing history could not be read in full, so the missing part is shown as not known | {e.GetType().Name}: {e.Message}"),
            cancellationToken.CanBeCanceled ? cancellationToken : ViewerReadScope.Current);

    /// <summary>I/O tab — <c>pg_stat_io</c> per backend type / object / context, differenced over the window.</summary>
    public Task<List<DarlingPgIoReader.PgIoRow>> GetPgIoAsync(
        int serverId, DateTime startUtc, DateTime endUtc, int limit = 100, CancellationToken cancellationToken = default) =>
        DarlingPgIoReader.GetPgIoAsync(_dataSource, serverId, startUtc, endUtc, limit, cancellationToken);

    /// <summary>Replication tab — slot WAL retention and the xmin each slot pins.</summary>
    public Task<List<DarlingPgSlotReader.PgSlotRow>> GetPgSlotsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        DarlingPgSlotReader.GetPgSlotsAsync(_dataSource, serverId, startUtc, endUtc, includeCleared: true, cancellationToken: cancellationToken);

    /// <summary>Activity tab, panel 1 — the sampling DENOMINATOR: how many captures ran, and how many saw blocking.</summary>
    public Task<DarlingPgBlockingReader.PgBlockingCaptureCounts> GetPgBlockingCaptureCountsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        DarlingPgBlockingReader.GetPgBlockingCaptureCountsAsync(_dataSource, serverId, startUtc, endUtc, cancellationToken);

    /// <summary>Activity tab, panel 2 — blocking chains by root.</summary>
    public Task<List<DarlingPgBlockingReader.PgBlockingChainRow>> GetPgBlockingChainsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, int limit = 50, CancellationToken cancellationToken = default) =>
        DarlingPgBlockingReader.GetPgBlockingChainsAsync(_dataSource, serverId, startUtc, endUtc, limit, cancellationToken);

    /// <summary>Timeline tab: each blocking root once, at its worst sample, so a long chain takes one place of the limit (#13528).</summary>
    public Task<List<DarlingPgBlockingReader.PgBlockingChainRow>> GetPgTimelineBlockingRootsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, int limit, CancellationToken cancellationToken = default) =>
        DarlingPgBlockingReader.GetPgBlockingChainsDedupedByRootAsync(_dataSource, serverId, startUtc, endUtc, limit, cancellationToken);

    /// <summary>Activity tab, panel 3 — lock cycles, which have no root and so appear on no chain.</summary>
    public Task<List<DarlingPgBlockingReader.PgBlockingCycleRow>> GetPgBlockingCyclesAsync(
        int serverId, DateTime startUtc, DateTime endUtc, int limit = 50, CancellationToken cancellationToken = default) =>
        DarlingPgBlockingReader.GetPgBlockingCyclesAsync(_dataSource, serverId, startUtc, endUtc, limit, cancellationToken);

    /// <summary>Activity tab, panel 4 — the eviction inputs behind <see cref="PgStatementEvictionNote"/>.</summary>
    public Task<DarlingPgStatementReader.PgEvictionInfo> GetPgStatementEvictionsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        DarlingPgStatementReader.GetEvictionInfoAsync(_dataSource, serverId, startUtc, endUtc, cancellationToken);

    /// <summary>#12055: the top-queries rows, and the sampler read behind their Top Waits (null when it was not made), which also says whether Performance Insights holds the window's waits.</summary>
    public sealed record PgTopQueriesRead(List<DarlingPgStatementReader.PgStatementRow> Rows, DarlingPgWaitSamplingReader.StatementWaitsRead? Waits);

    /// <summary>The two reads of <see cref="GetPgTopQueriesAsync"/> as the slow-load line names them (#13854).</summary>
    internal const string PgTopQueriesPhase = "PostgreSQL top queries read";
    internal const string PgTopQueriesWaitsPhase = "PostgreSQL top queries waits read";

    /// <summary>Activity tab, panel 4 — top statement shapes by total execution time. <paramref name="timer"/> times the statements and their waits apart.</summary>
    public async Task<PgTopQueriesRead> GetPgTopQueriesAsync(
        int serverId, DateTime startUtc, DateTime endUtc, bool withWaits = true, ViewerLoadTimer? timer = null, CancellationToken cancellationToken = default)
    {
        var statementsTask = DarlingPgStatementReader.GetPgTopQueriesAsync(_dataSource, serverId, startUtc, endUtc, cancellationToken);
        var rows = await (timer?.Track(PgTopQueriesPhase, statementsTask) ?? statementsTask);
        /* A caller whose grid is hidden (the "By statement" view shows the grouped grid instead) skips the waits read: its rows keep no waits, which the cell words as the dash. */
        if (rows.Count == 0 || !withWaits)
        {
            return new PgTopQueriesRead(rows, null);
        }

        /* #12201: the grid's Top Waits column reads the statements' sampled waits through the read the get_pg_top_queries tool uses (#12055), so the two cannot disagree.
           A failed read marks every row unreadable and the statements still return. */
        var waitsTask = DarlingPgWaitSamplingReader.ReadStatementWaitsAsync(
            _dataSource, serverId, startUtc, endUtc, rows.Select(r => r.QueryId).Distinct().ToList(), logger: null, cancellationToken);
        var waits = await (timer?.Track(PgTopQueriesWaitsPhase, waitsTask) ?? waitsTask);
        return new PgTopQueriesRead(rows.Select(r => r with { TopWaits = waits.For(r.QueryId) }).ToList(), waits);
    }

    /// <summary>#12050: Activity tab, panel 4 with "By statement" ticked: the same window grouped by statement fingerprint across the server's databases. <paramref name="limit"/> is the row cap.</summary>
    public Task<DarlingPgStatementReader.PgFingerprintGroupPage> GetPgTopFingerprintsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, int limit, CancellationToken cancellationToken = default) =>
        DarlingPgStatementReader.GetPgTopFingerprintsPageAsync(_dataSource, serverId, startUtc, endUtc, limit, cancellationToken);

    /// <summary>#12757: the Functions sub-tab, time per function ordered by self time, the read <c>get_pg_top_functions</c> serves.</summary>
    public Task<DarlingPgFunctionStatsReader.PgFunctionPage> GetPgTopFunctionsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, int limit, CancellationToken cancellationToken = default) =>
        DarlingPgFunctionStatsReader.GetTopFunctionsAsync(_dataSource, serverId, startUtc, endUtc, databaseName: null, orderByTotal: false, limit, cancellationToken);

    /// <summary>#12757: the collected <c>track_functions</c> setting, which says why the Functions grid can be empty. Null when not collected.</summary>
    public Task<string?> GetPgTrackFunctionsAsync(int serverId, DateTime endUtc, CancellationToken cancellationToken = default) =>
        DarlingPgFunctionStatsReader.GetTrackFunctionsAsync(_dataSource, serverId, endUtc, cancellationToken);

    /// <summary>#12769: the connection trend with the ceiling the window's end can trust, as <c>get_pg_connection_trend</c> reads it.</summary>
    public async Task<(List<DarlingPgConnectionStatsReader.PgConnectionTrendPoint> Points, DarlingPgConnectionStatsReader.PgConnectionCeiling? Ceiling)> GetPgConnectionTrendAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var points = await DarlingPgConnectionStatsReader.GetTrendAsync(
            _dataSource, serverId, startUtc, endUtc, PgTrendBucketMinutes(startUtc, endUtc), cancellationToken);
        var ceiling = await DarlingPgConnectionStatsReader.GetCeilingAsync(_dataSource, serverId, endUtc, cancellationToken);
        return (points, ceiling);
    }

    /// <summary>#12769: the newest capture's totals and the window's connections by <paramref name="groupBy"/>.</summary>
    public async Task<(DarlingPgConnectionStatsReader.PgConnectionTotals? Totals, List<DarlingPgConnectionStatsReader.PgConnectionGroup> Groups)> GetPgConnectionGroupsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, string groupBy, int limit, CancellationToken cancellationToken = default)
    {
        var totals = await DarlingPgConnectionStatsReader.GetTotalsAsync(_dataSource, serverId, startUtc, endUtc, cancellationToken);
        var groups = await DarlingPgConnectionStatsReader.GetBreakdownAsync(_dataSource, serverId, startUtc, endUtc, groupBy, limit, cancellationToken);
        return (totals, groups);
    }

    /// <summary>#12769: the per-database session counters of the window.</summary>
    public Task<List<DarlingPgDatabaseReader.PgDatabaseCounterRow>> GetPgDatabaseCountersAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        DarlingPgDatabaseReader.GetPgDatabaseCountersAsync(_dataSource, serverId, startUtc, endUtc, cancellationToken);

    /// <summary>Activity tab, panel 5 — per-database counters: temp-file spills, cache hits, deadlocks, commit split.</summary>
    public Task<List<DarlingPgDatabaseReader.PgDatabaseRow>> GetPgDatabaseStatsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, int limit = 50, CancellationToken cancellationToken = default) =>
        DarlingPgDatabaseReader.GetPgDatabaseStatsAsync(_dataSource, serverId, startUtc, endUtc, limit, cancellationToken);

    /// <summary>
    /// #8919: the target's own <c>TimeZone</c> setting from the newest <c>pg_server_config</c> snapshot that holds a server-scoped one
    /// (no per-database or per-role override, not set by the collector's session), the rule the analysis baselines use
    /// (<c>PgTargetBaselineProvider.PgTargetClockSql</c>). <c>server_properties</c> has no row for a PostgreSQL target.
    /// </summary>
    public const string PgServerClockSql = @"
SELECT c.setting
FROM pg_server_config AS c
WHERE c.server_id = $1
AND   c.name = 'TimeZone'
AND   coalesce(c.source, '') NOT IN ('client', 'session', 'override')
AND   c.database_name IS NULL
AND   c.role_name IS NULL
AND   c.setting IS NOT NULL
ORDER BY c.collection_time DESC
LIMIT 1";

    /// <summary>
    /// #8919: a PostgreSQL target's clock from its recorded time zone (<see cref="PgServerClockSql"/>), or null when the store holds
    /// none or the name does not resolve on this machine. Null is not a clock: the caller must not show this machine's offset as the server's.
    /// </summary>
    public async Task<(ServerClock? Clock, string? ZoneName)> GetPgServerClockAsync(int serverId, CancellationToken cancellationToken = default)
    {
        await using var command = _dataSource.CreateCommand(PgServerClockSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        if (await command.ExecuteScalarAsync(ViewerReadScope.Effective(cancellationToken)) is not string setting || string.IsNullOrWhiteSpace(setting))
        {
            return (null, null);
        }

        var name = setting.Trim();
        return TimeZoneInfo.TryFindSystemTimeZoneById(name, out _) ? (ServerClock.Resolve(name, null), name) : (null, null);
    }

    /// <summary>Storage tab, panel 1 - the per-table bloat ESTIMATE with its measured sizes and the trust
    /// signals that decide whether the estimate may be rendered at all.</summary>
    public Task<List<DarlingPgTableBloatReader.PgTableBloatRow>> GetPgTableBloatAsync(
        int serverId, DateTime startUtc, DateTime endUtc, int limit = 50, CancellationToken cancellationToken = default) =>
        DarlingPgTableBloatReader.GetPgTableBloatAsync(_dataSource, serverId, startUtc, endUtc, limit, cancellationToken);

    /// <summary>Storage tab, panel 2 - per-index scan counts with the catalog facts that decide whether an
    /// unscanned index can actually go.</summary>
    public Task<List<DarlingPgIndexUsageReader.PgIndexUsageRow>> GetPgIndexUsageAsync(
        int serverId, DateTime startUtc, DateTime endUtc, int limit = 50, CancellationToken cancellationToken = default) =>
        DarlingPgIndexUsageReader.GetPgIndexUsageAsync(_dataSource, serverId, startUtc, endUtc, limit, cancellationToken);

    /// <summary>Vacuum tab, panel 4 - the sessions holding a transaction open, and which of them actually
    /// pins the xmin horizon the panels above it measure.</summary>
    public Task<List<DarlingPgSessionStatesReader.PgSessionStateRow>> GetPgSessionStatesAsync(
        int serverId, DateTime startUtc, DateTime endUtc, int limit = 50, CancellationToken cancellationToken = default) =>
        DarlingPgSessionStatesReader.GetPgSessionStatesAsync(_dataSource, serverId, startUtc, endUtc, limit, cancellationToken);

    /// <summary>Vacuum tab, panel 5 - whether this target can capture execution plans at all, and if not,
    /// which step is missing. Latest state per facet rather than the history: every facet is a
    /// parameter-group setting, so the window holds the same rows repeated.</summary>
    public Task<List<DarlingPgPlanCaptureReadinessReader.PgPlanCaptureReadinessRow>> GetPgPlanCaptureReadinessAsync(
        int serverId, DateTime startUtc, DateTime endUtc, int limit = 50, CancellationToken cancellationToken = default) =>
        DarlingPgPlanCaptureReadinessReader.GetPgPlanCaptureReadinessAsync(_dataSource, serverId, startUtc, endUtc, limit, cancellationToken);

    /// <summary>Waits tab, write-side panel: checkpoints, background writer and WAL over the window (#2544).
    /// Returns a SINGLE row of the CHANGE across the window (the source views are cluster-wide singletons), or null for fewer than two samples,
    /// which is a real state on a freshly added server and not the same as a quiet one.</summary>
    public Task<DarlingPgWriteStatsReader.PgWriteStatsRow?> GetPgWriteStatsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        DarlingPgWriteStatsReader.GetPgWriteStatsAsync(_dataSource, serverId, startUtc, endUtc, cancellationToken);

    /// <summary>I/O tab, the SLRU caches (#13379): the rows and the status word get_pg_write_stats gives them. A major with no pg_stat_slru is not read.</summary>
    public async Task<(string Status, List<DarlingPgWriteStatsReader.PgSlruRow> Rows)> GetPgSlruAsync(
        int serverId, int? postgresMajor, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        if (PgSlruText.NotCollected(postgresMajor))
        {
            return (PgSlruText.NotCollectedStatus, []);
        }

        var rows = await DarlingPgWriteStatsReader.GetPgSlruAsync(_dataSource, serverId, startUtc, endUtc, cancellationToken);
        var ran = await DarlingPgWriteStatsReader.GetPgSlruCollectorRanAsync(_dataSource, serverId, startUtc, endUtc, cancellationToken);
        return (DarlingPgWriteStatsReader.SlruStatus(rows, ran), rows);
    }

    /// <summary>Overview tab - the server's own configuration from pg_settings (#2658), non-default first.
    /// Anchored on the newest snapshot rather than the toolbar window, deliberately: a configuration is the
    /// state NOW, and an hours filter would return nothing for a server whose hourly collector last ran just
    /// outside it - which reads as "this server has no configuration" rather than "ask again".</summary>
    public Task<List<DarlingPgServerConfigReader.PgConfigRow>> GetPgServerConfigAsync(
        int serverId, int limit = 500, CancellationToken cancellationToken = default) =>
        DarlingPgServerConfigReader.GetCurrentConfigAsync(_dataSource, serverId, limit, cancellationToken);

    /// <summary>The newest-first row cap of the Overview tab's configuration-changes grid (#6387): the same 100 the web
    /// panel and <c>get_pg_server_config_changes</c> default to.</summary>
    public const int PgConfigChangesRowCap = 100;

    /// <summary>Overview tab - the configuration parameters whose value changed in the window (#6387), newest first,
    /// old beside new. The SAME read the web panel and <c>get_pg_server_config_changes</c> call
    /// (<see cref="DarlingPgServerConfigReader.GetConfigChangesAsync"/>), so the three cannot disagree. Unlike
    /// <see cref="GetPgServerConfigAsync"/> this IS windowed: a change is an event, stamped at the snapshot that saw it.</summary>
    public Task<List<DarlingPgServerConfigReader.PgConfigChangeRow>> GetPgServerConfigChangesAsync(
        int serverId, DateTime startUtc, DateTime endUtc, int limit = PgConfigChangesRowCap,
        CancellationToken cancellationToken = default) =>
        DarlingPgServerConfigReader.GetConfigChangesAsync(_dataSource, serverId, startUtc, endUtc, limit, cancellationToken);

    /// <summary>The newest-first row cap of the Overview tab's Schema Changes grid (#12809).</summary>
    public const int PgSchemaChangesRowCap = 100;

    /// <summary>Overview tab: the schema changes seen in the window (#12809), newest first, from the same read as
    /// <c>get_schema_changes</c> on a PostgreSQL target.</summary>
    public Task<List<DarlingPgSchemaChangesReader.PgSchemaChangeRow>> GetPgSchemaChangesAsync(
        int serverId, DateTime startUtc, DateTime endUtc, int limit = PgSchemaChangesRowCap, CancellationToken cancellationToken = default) =>
        DarlingPgSchemaChangesReader.GetChangesAsync(_dataSource, serverId, startUtc, endUtc, null, null, null, limit, 0, cancellationToken);

    /// <summary>Whether a schema pass has read this server, and since when (#12809).</summary>
    public Task<DarlingPgSchemaChangesReader.PgSchemaCoverage> GetPgSchemaChangesCoverageAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        DarlingPgSchemaChangesReader.GetCoverageAsync(_dataSource, serverId, startUtc, endUtc, null, cancellationToken);

    /// <summary>Overview tab: the current security checks (#12816), the same read as <c>get_pg_security_checks</c>.</summary>
    public Task<IReadOnlyList<DarlingPgSecurityChecksReader.PgSecurityCheckRow>> GetPgSecurityChecksAsync(int serverId, CancellationToken cancellationToken = default) =>
        DarlingPgSecurityChecksReader.GetLatestAsync(_dataSource, serverId, cancellationToken);

    /// <summary>The databases the newest security check run did not read (#12816).</summary>
    public Task<IReadOnlyList<string>> GetPgSecurityNotReadAsync(int serverId, CancellationToken cancellationToken = default) =>
        DarlingPgSecurityChecksReader.GetNotReadDatabasesAsync(_dataSource, serverId, cancellationToken);

    /// <summary>Overview tab: the logging-settings audit (#6387), the newest <c>pg_server_config</c> snapshot judged through the SAME read and judgment
    /// <c>get_pg_logging_audit</c> uses (<see cref="DarlingPgLoggingAuditReader.GetNewestSnapshotAsync"/>, <see cref="DarlingPgLoggingAudit.Audit"/>).
    /// Null when no snapshot has been collected: an audit of nothing would read as a verdict.</summary>
    public async Task<DarlingPgLoggingAudit.Result?> GetPgLoggingAuditAsync(
        int serverId, CancellationToken cancellationToken = default)
    {
        var snapshot = await DarlingPgLoggingAuditReader.GetNewestSnapshotAsync(_dataSource, serverId, cancellationToken);
        return snapshot.Count == 0 ? null : DarlingPgLoggingAudit.Audit(snapshot);
    }

    /// <summary>Activity tab - one deadlock's whole wait graph (#6387), by the identity <see cref="GetPgDeadlocksAsync"/>
    /// returned on its row. The SAME read the web "Deadlock Graphs" panel and <c>get_pg_deadlock_detail</c> call
    /// (<see cref="DarlingPgDeadlockReader.GetDeadlockDetailAsync"/>).</summary>
    public Task<List<DarlingPgDeadlockReader.PgDeadlockDetailRow>> GetPgDeadlockDetailAsync(
        int serverId, string deadlockHash, int limit = 1, CancellationToken cancellationToken = default) =>
        DarlingPgDeadlockReader.GetDeadlockDetailAsync(_dataSource, serverId, deadlockHash, limit, cancellationToken);

    /// <summary>Overview tab - instance-level CPU utilization for a managed PostgreSQL/Aurora target
    /// (#2719), sourced from AWS Performance Insights rather than a database connection. Newest first, so
    /// the most recent reading is the one an operator sees without scrolling.</summary>
    public sealed record PgCpuUtilizationRow
    {
        public required string Time { get; init; }
        /// <summary>The UTC instant <see cref="Time"/> is formatted from. The column sorts by it, not by that text.</summary>
        public DateTime SampleTimeUtc { get; init; }
        public required double CpuPercent { get; init; }
        /// <summary>Percent of memory in use, from Azure Monitor. Null on Aurora and RDS.</summary>
        public double? MemoryPercent { get; init; }
    }

    public async Task<List<PgCpuUtilizationRow>> GetPgCpuUtilizationHistoryAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var samples = await DarlingPgCpuUtilizationReader.GetHistoryAsync(
            _dataSource, serverId, startUtc, endUtc, cancellationToken);

        return samples
            .OrderByDescending(s => s.SampleTimeUtc)
            .Select(s => new PgCpuUtilizationRow
            {
                Time = ViewerTimeHelper.FormatForDisplay(s.SampleTimeUtc, "yyyy-MM-dd HH:mm"),
                SampleTimeUtc = s.SampleTimeUtc,
                CpuPercent = s.CpuPercent,
                MemoryPercent = s.MemoryPercent,
            })
            .ToList();
    }

    /// <summary>Overview tab - the host of a self-hosted PostgreSQL server (#12100): CPU busy, memory, load average and the free space of the mount that
    /// holds data_directory, one row per snapshot of <c>pg_host_stats</c>, newest first. A figure the host or the extension does not report is null and shows
    /// as an empty cell, never as zero (load is null on Windows, the data directory is null when the login cannot read data_directory).</summary>
    public sealed record PgHostStatsViewRow
    {
        public required string Time { get; init; }
        /// <summary>The UTC instant <see cref="Time"/> is formatted from. The column sorts by it, not by that text.</summary>
        public DateTime CollectionTimeUtc { get; init; }
        public double? CpuBusyPercent { get; init; }
        public double? MemoryUsedPercent { get; init; }
        public long? MemoryUsedBytes { get; init; }
        public string MemoryUsed => MemoryUsedBytes is { } bytes ? PgDisplay.Bytes(bytes) : "";
        public long? MemoryTotalBytes { get; init; }
        public string MemoryTotal => MemoryTotalBytes is { } bytes ? PgDisplay.Bytes(bytes) : "";
        public double? Load1M { get; init; }
        public double? Load5M { get; init; }
        public double? Load15M { get; init; }
        public string? DataDirMount { get; init; }
        public long? DataDirFreeBytes { get; init; }
        public string DataDirFree => DataDirFreeBytes is { } bytes ? PgDisplay.Bytes(bytes) : "";
        public double? DataDirFreePercent { get; init; }
    }

    public async Task<List<PgHostStatsViewRow>> GetPgHostStatsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        MapPgHostStats(await DarlingPgHostStatsReader.ReadAsync(_dataSource, serverId, startUtc, endUtc, cancellationToken: cancellationToken));

    /// <summary>Maps stored host rows (already newest first) to the grid's rows. Percentages are over the stored byte figures, null when the whole is null or zero.</summary>
    internal static List<PgHostStatsViewRow> MapPgHostStats(IEnumerable<DarlingPgHostStatsReader.PgHostStatsRow> rows) =>
        rows.Select(r => new PgHostStatsViewRow
        {
            Time = ViewerTimeHelper.FormatForDisplay(r.CollectionTime, "yyyy-MM-dd HH:mm"),
            CollectionTimeUtc = r.CollectionTime,
            CpuBusyPercent = r.CpuBusyPercent,
            MemoryUsedPercent = r.MemoryUsedBytes is { } used && r.MemoryTotalBytes is > 0 and var total ? Math.Round(used * 100.0 / total, 2) : null,
            MemoryUsedBytes = r.MemoryUsedBytes,
            MemoryTotalBytes = r.MemoryTotalBytes,
            Load1M = r.LoadAvg1M,
            Load5M = r.LoadAvg5M,
            Load15M = r.LoadAvg15M,
            DataDirMount = r.DataDirMount,
            DataDirFreeBytes = r.DataDirFreeBytes,
            DataDirFreePercent = r.DataDirFreeBytes is { } free && r.DataDirTotalBytes is > 0 and var dirTotal ? Math.Round(free * 100.0 / dirTotal, 2) : null,
        }).ToList();

    /// <summary>The newest-first row cap of the Activity tab's deadlocks grid (#4966): <see cref="GetPgDeadlocksAsync"/>'s default.</summary>
    public const int PgDeadlocksRowCap = 100;

    /// <summary>The newest-first row cap of the Activity tab's log-events grid (#4966): <see cref="GetPgLogEventsAsync"/>'s default.</summary>
    public const int PgLogEventsRowCap = 200;

    /// <summary>
    /// Where <paramref name="table"/>'s coverage starts for the window (#4966), through <see cref="DataWindowFloor"/>, or null when
    /// the table holds nothing in the window. A window no longer than the probe's slack starts no query. A table the probe
    /// refuses (<see cref="DataWindowFloor.Source.TryForCollectorTable"/>) answers null, so its grid shows no note.
    /// </summary>
    public Task<DateTime?> GetPgDataStartAsync(
        string table, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        DataWindowFloor.Source.TryForCollectorTable(table, out var source)
            ? DataWindowFloor.GetForServerAsync(_dataSource, source, serverId, startUtc, endUtc,
                ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken)
            : Task.FromResult<DateTime?>(null);

    /// <summary>#13345: where the cloud events of a window start (<see cref="CloudEventsFirstLook.DataStartAsync"/>).</summary>
    public Task<DateTime?> GetCloudEventsDataStartAsync(
        int serverId, bool isSqlServer, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        CloudEventsFirstLook.DataStartAsync(_dataSource, serverId, isSqlServer, startUtc, endUtc,
            ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);

    /// <summary>#12948: whether <paramref name="collectorName"/> watched the range, so an empty panel can say what was watched.</summary>
    internal Task<WatchVerdict> JudgePgWatchedAsync(string collectorName, int serverId, DateTime startUtc, DateTime endUtc, Func<DateTime, string> formatTime) =>
        CollectorWatchReader.JudgeAsync(_dataSource, serverId, null, collectorName, startUtc, endUtc, formatTime,
            onFailure: ex => ViewerLogger.Warn("Watched Range", $"{collectorName} runs read failed: {ex.Message}"),
            cancellationToken: ViewerReadScope.Current);

    /// <summary>Activity tab: PostgreSQL deadlocks reported in the window (#2661), one row per distinct report. Windowed on when the
    /// deadlock HAPPENED, not on collection time: the <c>pg_read_file</c> route finds a report again for as long as it stays in the re-read tail.</summary>
    public Task<List<DarlingPgDeadlockReader.PgDeadlockRow>> GetPgDeadlocksAsync(
        int serverId, DateTime startUtc, DateTime endUtc, int limit = PgDeadlocksRowCap,
        CancellationToken cancellationToken = default) =>
        DarlingPgDeadlockReader.GetDeadlocksAsync(_dataSource, serverId, startUtc, endUtc, limit, cancellationToken);

    /// <summary>#14503: what the server's own deadlock counter says about a window without a report. Null when it could not be read.</summary>
    internal async Task<DarlingPgDeadlockReader.CounterAnswer?> GetPgDeadlockCounterAsync(int serverId, DateTime startUtc, DateTime endUtc)
    {
        try
        {
            return await DarlingPgDeadlockReader.GetCounterAnswerAsync(_dataSource, serverId, startUtc, endUtc, ViewerReadScope.Current);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ViewerLogger.Warn("PostgreSQL Deadlocks", $"The deadlock counter read failed: {ex.Message}");
            return null;
        }
    }

    /// <summary>Activity tab - the classified log events in the window (#3601), newest first, one row per
    /// distinct entry, every family, no severity floor: the grid is the glance and the MCP read carries the
    /// filters. Windowed on when the line was WRITTEN for the deadlock read's reason. 200 is the grid's cap,
    /// stated on the note beside the window's distinct count so a full grid is not read as the window.</summary>
    public Task<DarlingPgLogEventReader.PgLogEventsPage> GetPgLogEventsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, int limit = PgLogEventsRowCap,
        string? family = null, PgLogFilters filters = default,
        CancellationToken cancellationToken = default) =>
        DarlingPgLogEventReader.GetEventsAsync(
            _dataSource, serverId, startUtc, endUtc, family, minSeverityRank: 0, limit, filters, cancellationToken);

    /// <summary>Activity tab: the Log Summary grid above the log events (#12817), the same top lists <c>get_pg_log_summary</c>
    /// reads, unfiltered.</summary>
    public Task<DarlingPgLogSummaryReader.Summary> GetPgLogSummaryAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        DarlingPgLogSummaryReader.GetSummaryAsync(
            _dataSource, serverId, startUtc, endUtc, family: null, default, PgLogSummaryRows.GroupRows, cancellationToken);

    /// <summary>Overview tab - which extensions this target has, could have, or cannot have (#2545). Latest
    /// state per extension rather than the history: installing one is a rare deliberate act, so the window
    /// holds the same answer repeated daily. Monitoring-relevant extensions sort first, and within them the
    /// ACTIONABLE state (available but not installed) sorts above the rest.</summary>
    public Task<List<DarlingPgExtensionAvailabilityReader.PgExtensionRow>> GetPgExtensionAvailabilityAsync(
        int serverId, DateTime startUtc, DateTime endUtc, int limit = 200, CancellationToken cancellationToken = default) =>
        DarlingPgExtensionAvailabilityReader.GetPgExtensionAvailabilityAsync(
            _dataSource, serverId, startUtc, endUtc, limit, cancellationToken: cancellationToken);

    /// <summary>The database a PostgreSQL server entry connects to: <c>config_monitored_servers.database</c>, a non-secret column. Null
    /// when the entry names none, or the server has no entry.</summary>
    public const string PgEntryDatabaseSql = "SELECT database FROM config.config_monitored_servers WHERE server_id = $1";

    /// <summary>The Overview extension panel's rows (#8914): the extension rows of the database the server entry connects to, with its name.
    /// <c>pg_extension</c> is per database, so a cluster-wide read would tell an operator to run CREATE EXTENSION for an extension missing
    /// only from another database (typically <c>postgres</c>). An entry that names no database gets every database's rows.</summary>
    public async Task<PgExtensionPanelData> GetPgExtensionPanelAsync(
        int serverId, DateTime startUtc, DateTime endUtc, int limit = 200, CancellationToken cancellationToken = default)
    {
        string? entryDatabase;
        await using (var command = _dataSource.CreateCommand(PgEntryDatabaseSql))
        {
            command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
            command.Parameters.AddWithValue(serverId);
            entryDatabase = DarlingPgExtensionAvailabilityReader.NormalizeDatabaseFilter(
                await command.ExecuteScalarAsync(ViewerReadScope.Effective(cancellationToken)) as string);
        }

        var rows = await DarlingPgExtensionAvailabilityReader.GetPgExtensionAvailabilityAsync(
            _dataSource, serverId, startUtc, endUtc, limit, entryDatabase, cancellationToken);
        return new PgExtensionPanelData(entryDatabase, rows);
    }

    /// <summary>The extension panel's rows and the database they are scoped to (null: every database).</summary>
    public sealed record PgExtensionPanelData(string? EntryDatabase, List<DarlingPgExtensionAvailabilityReader.PgExtensionRow> Rows);

    /// <summary>Activity tab - lock state by mode, type and relation over the window (#2544). Every row
    /// carries the capture denominator, because these are SAMPLES: three ungranted rows means something
    /// different in 60 captures than in 4. Ungranted sorts first, then by the worst wait anyone served.</summary>
    public Task<List<DarlingPgLockStatsReader.PgLockStatRow>> GetPgLockStatsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, int limit = 50, CancellationToken cancellationToken = default) =>
        DarlingPgLockStatsReader.GetPgLockStatsAsync(_dataSource, serverId, startUtc, endUtc, limit, cancellationToken);

    /// <summary>
    /// Wait events attributed to the query that waited (#2603). Deltas and the samples-to-milliseconds
    /// inference both live in the reader, beside the numbers they derive from.
    /// </summary>
    public Task<List<DarlingPgWaitSamplingReader.PgWaitSamplingRow>> GetPgWaitSamplingAsync(
        int serverId, DateTime startUtc, DateTime endUtc, int limit, CancellationToken cancellationToken = default) =>
        DarlingPgWaitSamplingReader.GetPgWaitSamplingAsync(_dataSource, serverId, startUtc, endUtc, limit, cancellationToken);

    /// <summary>
    /// #12333: the Sampled Waits grid's rows, chosen the way the web's <c>get_pg_wait_sampling</c> chooses. Performance Insights is read first and, when its page holds
    /// a row (<see cref="PgDisplay.WaitInsightsAnswers"/>), it answers and the sampler is not read, so the two are never added. Otherwise the sampler answers.
    /// </summary>
    internal async Task<PgDisplay.WaitSamplingGridView> GetPgWaitSamplingGridAsync(
        int serverId, DateTime startUtc, DateTime endUtc, int limit, CancellationToken cancellationToken = default)
    {
        var insights = await DarlingPgWaitSamplingReader.GetPgWaitInsightsPageAsync(_dataSource, serverId, startUtc, endUtc, limit, cancellationToken);
        var sampler = PgDisplay.WaitInsightsAnswers(insights)
            ? []
            : await GetPgWaitSamplingAsync(serverId, startUtc, endUtc, limit, cancellationToken);
        return PgDisplay.WaitSamplingGridFor(insights, sampler);
    }

    /// <summary>
    /// #12273: everything the store knows about one queryid in the window, the read the MCP tool <c>get_pg_query_detail</c> answers from. The id is the text
    /// of a 64-bit integer (negative 19-digit ids included), parsed here and never passed through a double. The gate (#12320) copies the tool's, so a part
    /// with no row reads <c>not_collected</c>, <c>precondition</c>, <c>empty</c> or <c>unavailable</c>, never an all-clear.
    /// Throws <see cref="ArgumentException"/> for text that is not an int64.
    /// </summary>
    public Task<PerformanceMonitor.Darling.Analysis.PgQueryDetail> GetPgQueryDetailAsync(
        DarlingServer server, string queryId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(server);
        if (!PgQueryDetailSections.TryParseQueryId(queryId, out var id))
        {
            throw new ArgumentException($"queryid '{queryId}' is not a 64-bit integer.", nameof(queryId));
        }

        return PerformanceMonitor.Darling.Analysis.PgQueryDetailRead.ReadAsync(
            _dataSource, server.ServerId, id, null, startUtc, endUtc, PgTrendBucketMinutes(startUtc, endUtc),
            CreatePgQueryDetailGate(server, startUtc, endUtc), null, cancellationToken);
    }

    /// <summary>Which instrument wrote the range's sampled waits (#3604, #13454), or the collector's own recorded
    /// arm when the range holds none, so the panel note can say whether the grid is the extension's 10 ms profile or the service's
    /// one-second floor. Null when no cycle has recorded one, and when the read fails: the note goes without it, the waits still draw.</summary>
    public async Task<DarlingPgWaitSamplingReader.WaitInstrumentState?> GetPgWaitInstrumentAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        try
        {
            return await DarlingPgWaitSamplingReader.GetWaitInstrumentAsync(_dataSource, serverId, startUtc, endUtc, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ViewerLogger.Warn("PostgreSQL waits", $"Wait instrument read failed: {ex.Message}");
            return null;
        }
    }

    /// <summary>
    /// #8913: the optional extensions this server's newest census shows as absent, the fact that turns an Aurora server's kernel and
    /// predicate collectors into an engine limit. Null when the census says none. A failed read throws, so the caller keeps what it knew (#13660).
    /// </summary>
    public async Task<IReadOnlyCollection<string>?> GetExtensionsNotOfferedAsync(int serverId, CancellationToken cancellationToken = default)
    {
        var byServer = await ExtensionsNotOffered.ReadAsync(
            _dataSource, serverId, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken, throwOnFailure: true);
        return byServer.TryGetValue(serverId, out var names) ? names : null;
    }

    /// <summary>The stored PostgreSQL role (<c>servers.is_in_recovery</c>, V366, #12027) and addresses (#12875) of one server. The role is true on a read replica, and null for a server no connect has reported a role for. A missing row and a failed read answer null for both, which makes no claim.</summary>
    public async Task<(bool? IsInRecovery, CollectorAddresses? Addresses)> GetPostgresGateFactsAsync(int serverId, CancellationToken cancellationToken = default)
    {
        try
        {
            await using var command = _dataSource.CreateCommand(
                $"SELECT s.is_in_recovery, {CollectorAddresses.Columns} FROM servers AS s LEFT JOIN config_monitored_servers AS m ON m.server_id = s.server_id WHERE s.server_id = $1");
            command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            await using var reader = await command.ExecuteReaderAsync(ViewerReadScope.Effective(cancellationToken));
            if (!await reader.ReadAsync(cancellationToken))
            {
                return (null, null);
            }

            bool? inRecovery = reader.IsDBNull(0) ? null : reader.GetBoolean(0);
            return (inRecovery, CollectorAddresses.Read(reader, 1));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            ViewerLogger.Warn("Collection Health", $"PostgreSQL role read failed: {ex.Message}");
            return (null, null);
        }
    }

    /// <summary>
    /// The kernel's own CPU and disk per query (#2603). Deltas and reset detection live in the reader.
    /// </summary>
    public Task<DarlingPgKernelStatsReader.PgKernelStatsPage> GetPgKernelStatsPageAsync(
        int serverId, DateTime startUtc, DateTime endUtc, int limit, CancellationToken cancellationToken = default) =>
        DarlingPgKernelStatsReader.GetPgKernelStatsPageAsync(_dataSource, serverId, startUtc, endUtc, limit, cancellationToken);

    /// <summary>
    /// Instance-level CPU from AWS Performance Insights (#2719). Aurora only, see
    /// <see cref="PerformanceMonitor.Collectors.PgCpuUtilizationCollector"/>.
    /// </summary>
    public Task<List<DarlingPgCpuUtilizationReader.CpuSample>> GetPgCpuUtilizationAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        DarlingPgCpuUtilizationReader.GetHistoryAsync(_dataSource, serverId, startUtc, endUtc, cancellationToken);

    /// <summary>
    /// The control-plane events of an Aurora or RDS instance in the window, newest first (#12056), the same read <c>get_pg_instance_events</c>
    /// serves. The page carries the window's count under the same limit so the note can say how many were left out.
    /// </summary>
    public Task<DarlingPgInstanceEventsReader.PgInstanceEventsPage> GetPgInstanceEventsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, int limit, bool isSqlServer = false, CancellationToken cancellationToken = default) =>
        DarlingPgInstanceEventsReader.GetEventsAsync(_dataSource, serverId, startUtc, endUtc, null, limit, isSqlServer: isSqlServer, cancellationToken: cancellationToken);

    /// <summary>The newest CloudWatch datapoint of each instance signal in the window (#12056), the <c>instance_signals</c> of <c>get_pg_instance_events</c>.</summary>
    public Task<IReadOnlyList<DarlingPgInstanceEventsReader.PgInstanceSignalRow>> GetPgInstanceSignalsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, bool isSqlServer = false, CancellationToken cancellationToken = default) =>
        DarlingPgInstanceEventsReader.GetSignalsAsync(_dataSource, serverId, startUtc, endUtc, isSqlServer: isSqlServer, cancellationToken: cancellationToken);

    /// <summary>The newest cluster snapshot in the window (#12056), its members and queued maintenance, or null when none was stored in it.</summary>
    public Task<DarlingPgInstanceEventsReader.PgInstanceClusterSnapshot?> GetPgInstanceClusterAsync(
        int serverId, DateTime startUtc, DateTime endUtc, bool isSqlServer = false, CancellationToken cancellationToken = default) =>
        DarlingPgInstanceEventsReader.GetClusterAsync(_dataSource, serverId, startUtc, endUtc, isSqlServer: isSqlServer, cancellationToken: cancellationToken);

    /// <summary>How the run that stored a cluster snapshot ended (#13143), or null when no run is logged for it.</summary>
    public Task<DarlingPgInstanceEventsReader.PgInstanceClusterRun?> GetPgInstanceClusterRunAsync(
        int serverId, DateTime snapshotUtc, bool isSqlServer = false, CancellationToken cancellationToken = default) =>
        DarlingPgInstanceEventsReader.GetClusterRunAsync(_dataSource, serverId, snapshotUtc, isSqlServer: isSqlServer, cancellationToken: cancellationToken);

    /// <summary>
    /// Which columns are filtered on and how badly the planner estimated them (#2603). Newest per
    /// predicate rather than differenced — see the reader for why a rate is the wrong shape here.
    /// </summary>
    public Task<List<DarlingPgPredicateStatsReader.PgPredicateStatRow>> GetPgPredicateStatsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, int limit, CancellationToken cancellationToken = default) =>
        DarlingPgPredicateStatsReader.GetPgPredicateStatsAsync(_dataSource, serverId, startUtc, endUtc, limit, cancellationToken);

    /// <summary>The capacity forecast as of the window's end (#12770), computed from the stored series as <c>get_pg_capacity_forecast</c> does.</summary>
    public async Task<PgCapacityForecastResult> GetPgCapacityForecastAsync(int serverId, DateTime asOfUtc, CancellationToken cancellationToken = default) =>
        PgCapacityForecast.Build(await DarlingPgCapacityForecastReader.ReadAsync(_dataSource, serverId, asOfUtc, cancellationToken), asOfUtc);

    /// <summary>
    /// How close each sequence and its key column are to the end of their range (#12052): the newest row per sequence in the window
    /// with the oldest stored value beside it, the same read <c>get_pg_sequence_capacity</c> serves. Headroom is graded by
    /// <see cref="PgSequenceHeadroom"/>, never stored.
    /// </summary>
    public Task<List<DarlingPgSequenceCapacityReader.PgSequenceRow>> GetPgSequenceCapacityAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        DarlingPgSequenceCapacityReader.ReadAsync(_dataSource, serverId, startUtc, endUtc, null, cancellationToken);

    /// <summary>The pg_cron jobs with the outcome of the runs that finished in the window (#12103), the same read <c>get_pg_cron_jobs</c> serves.</summary>
    public Task<List<DarlingPgCronJobReader.PgCronJobRow>> GetPgCronJobsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        DarlingPgCronJobReader.ReadJobsAsync(_dataSource, serverId, startUtc, endUtc, cancellationToken);

    /// <summary>#13217: whether the newest pg_cron run in the window recorded that jobs of other logins may be hidden.</summary>
    public Task<bool> GetPgCronJobsHiddenAsync(int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        DarlingPgCronJobReader.ReadJobsHiddenAsync(_dataSource, serverId, startUtc, endUtc, cancellationToken);

    /// <summary>The findings of the newest stored <c>pg_index_gaps</c> capture in the window (#12137): duplicate and overlapping indexes with their scan counts, and foreign keys with no supporting index. The same read <c>get_pg_index_gaps</c> serves.</summary>
    public Task<List<DarlingPgIndexGapsReader.PgIndexGapRow>> GetPgIndexGapsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        DarlingPgIndexGapsReader.ReadAsync(_dataSource, serverId, startUtc, endUtc, null, null, cancellationToken);

    /// <summary>The sentence that says where to run an index statement when the server is a read replica, else null.</summary>
    public Task<string?> GetPgIndexReplicaNoteAsync(int serverId, CancellationToken cancellationToken = default) =>
        DarlingPgIndexGapsReader.ReadReplicaNoteAsync(_dataSource, serverId, cancellationToken);

    /// <summary>The newest stored state of each logical replication subscription in the window, with its apply and sync errors across it (#12101), the same read <c>get_pg_subscriptions</c> serves.</summary>
    public Task<List<DarlingPgSubscriptionReader.PgSubscriptionRow>> GetPgSubscriptionsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        DarlingPgSubscriptionReader.ReadAsync(_dataSource, serverId, startUtc, endUtc, null, cancellationToken);

    /// <summary>What the Patroni panel shows (#12875).</summary>
    public sealed record PgPatroniPanelRead(
        DarlingPgPatroniReader.PgPatroniSnapshot? Snapshot, DarlingPgPatroniReader.PgPatroniRun? Run,
        IReadOnlyList<DarlingPgPatroniReader.PgPatroniHistoryRow> History, DarlingPgPatroniReader.PgPatroniRun? HistoryRun,
        bool HistoryTruncated, bool RunRead = true, bool HistoryRunRead = true, bool HistoryRead = true);

    private const int PatroniPromotionsShown = 20;

    /// <summary>The newest Patroni snapshot at or before <paramref name="endUtc"/>, the timeline history and the newest run of each collector (#12875), or null for a server with no Patroni address.</summary>
    public async Task<PgPatroniPanelRead?> GetPgPatroniAsync(
        int serverId, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        if (!await DarlingPgPatroniReader.HasAddressAsync(_dataSource, serverId, cancellationToken))
        {
            return null;
        }

        var snapshot = DarlingPgPatroniReader.GetSnapshotAsync(_dataSource, serverId, endUtc, cancellationToken);
        var token = ViewerReadScope.Effective(cancellationToken);
        var run = DarlingPgPatroniReader.NewestRunOrUnreadAsync(
            _dataSource, serverId, DarlingPgPatroniReader.ClusterCollector, endUtc, e => LogUnreadRun("Patroni", e), token);
        var historyRun = DarlingPgPatroniReader.NewestRunOrUnreadAsync(
            _dataSource, serverId, DarlingPgPatroniReader.HistoryCollector, endUtc, e => LogUnreadRun("Patroni history", e), token);
        var history = DarlingPgPatroniReader.HistoryOrUnreadAsync(_dataSource, serverId, PatroniPromotionsShown + 1, endUtc,
            e => ViewerLogger.Warn("ViewerDataService", $"Patroni: the promotion history could not be read | {e.GetType().Name}: {e.Message}"), token);
        await Task.WhenAll(snapshot, run, history, historyRun);
        var (historyRead, rows) = await history;
        var (promotions, truncated) = McpHelpers.BoundPage(rows, PatroniPromotionsShown);
        var (runRead, newestRun) = await run;
        var (historyRunRead, newestHistoryRun) = await historyRun;
        return new PgPatroniPanelRead(await snapshot, newestRun, promotions, newestHistoryRun, truncated, runRead, historyRunRead, historyRead);
    }

    private static void LogUnreadRun(string collector, Exception e) =>
        ViewerLogger.Warn("ViewerDataService", $"{collector}: the newest run could not be read, so its error is shown as not known | {e.GetType().Name}: {e.Message}");

    /// <summary>Whether a PgBouncer address is stored for the server, and the pools to show for the window (#12844).</summary>
    public async Task<(bool HasAddress, DarlingPgBouncerReader.PoolsView Pools)> GetPgBouncerPresenceAsync(
        int serverId, string server, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var address = DarlingPgBouncerReader.HasAddressAsync(_dataSource, serverId, cancellationToken);
        var newest = DarlingPgBouncerReader.GetPoolsViewAsync(_dataSource, serverId, server, startUtc, endUtc, cancellationToken);
        await Task.WhenAll(address, newest);
        return (await address, await newest);
    }

    /// <summary>The other PgBouncer reads of the window (#12844), the same reads <c>get_pg_bouncer</c> serves.</summary>
    public async Task<(List<DarlingPgBouncerReader.ConsoleRow> Consoles, List<DarlingPgBouncerReader.WaitingPoint> Waiting, DarlingPgBouncerReader.TrafficPage Traffic, DarlingPgBouncerReader.ClientPage Clients, (string Status, string? Error)? Run, bool RunRead)> GetPgBouncerAsync(
        int serverId, DateTime startUtc, DateTime endUtc, int limit, CancellationToken cancellationToken = default)
    {
        var consoles = DarlingPgBouncerReader.GetConsolesAsync(_dataSource, serverId, startUtc, endUtc, cancellationToken);
        var waiting = DarlingPgBouncerReader.GetWaitingAsync(_dataSource, serverId, startUtc, endUtc, cancellationToken);
        var traffic = DarlingPgBouncerReader.GetTrafficAsync(_dataSource, serverId, startUtc, endUtc, limit, cancellationToken);
        var clients = DarlingPgBouncerReader.GetClientsAsync(_dataSource, serverId, startUtc, endUtc, limit, cancellationToken);
        var run = ExplainingRead.OrElseAsync(
            async ct => (Read: true, Run: await DarlingPgBouncerReader.GetNewestRunAsync(_dataSource, serverId, endUtc, ct)),
            (Read: false, Run: null), e => LogUnreadRun("PgBouncer", e), ViewerReadScope.Effective(cancellationToken));
        await Task.WhenAll(consoles, waiting, traffic, clients, run);
        var (runRead, newestRun) = await run;
        return (await consoles, await waiting, await traffic, await clients, newestRun, runRead);
    }

    /// <summary>The workers of the newest autovacuum sample in the window and the window's saturation counts (#12132), the same reads <c>get_pg_autovacuum_workers</c> serves.</summary>
    public async Task<(List<DarlingPgAutovacuumWorkersReader.PgAutovacuumWorkerRow> Newest, DarlingPgAutovacuumWorkersReader.PgAutovacuumWindow Window)> GetPgAutovacuumWorkersAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        var newest = await DarlingPgAutovacuumWorkersReader.ReadNewestAsync(_dataSource, serverId, startUtc, endUtc, cancellationToken);
        var window = await DarlingPgAutovacuumWorkersReader.ReadWindowAsync(_dataSource, serverId, startUtc, endUtc, cancellationToken);
        return (newest, window);
    }

    /// <summary>The operations seen in the window and the collector's successful runs in it (#12756), the same reads <c>get_pg_progress</c> serves.</summary>
    public async Task<(List<DarlingPgProgressReader.PgProgressRow> Operations, DarlingPgProgressReader.PgProgressRuns Runs)> GetPgProgressAsync(
        int serverId, DateTime startUtc, DateTime endUtc, int limit, CancellationToken cancellationToken = default)
    {
        var operations = await DarlingPgProgressReader.ReadAsync(_dataSource, serverId, startUtc, endUtc, limit, cancellationToken);
        var runs = await DarlingPgProgressReader.ReadRunsAsync(_dataSource, serverId, startUtc, endUtc, cancellationToken);
        return (operations, runs);
    }

    /// <summary>The oldest, the second newest and the newest stored disk usage snapshot of the window (#12096), the same read <c>get_pg_disk_usage</c> serves.</summary>
    public Task<List<DarlingPgDiskUsageReader.PgDiskUsageRow>> GetPgDiskUsageAsync(
        int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        DarlingPgDiskUsageReader.ReadAsync(_dataSource, serverId, startUtc, endUtc, cancellationToken);

    /// <summary>
    /// Plans captured by auto_explain (#2566), grouped by shape. The JSON is redacted at collection — there
    /// is no un-redacted copy in the store for this read to expose.
    /// </summary>
    public Task<List<DarlingPgPlanCaptureReader.PgPlanCaptureRow>> GetPgPlanCaptureAsync(
        int serverId, DateTime startUtc, DateTime endUtc, int limit, CancellationToken cancellationToken = default) =>
        DarlingPgPlanCaptureReader.GetPgPlanCaptureAsync(_dataSource, serverId, startUtc, endUtc, limit, cancellationToken);

    /// <summary>One statement's captured plans with their JSON (#12805), for the query detail window's Open plan and Compare plans.</summary>
    public Task<List<DarlingPgPlanCaptureReader.PgPlanCaptureRow>> GetPgQueryPlanCapturesAsync(
        int serverId, long queryId, DateTime startUtc, DateTime endUtc, int limit, CancellationToken cancellationToken = default) =>
        DarlingPgPlanCaptureReader.GetPgPlanCaptureAsync(_dataSource, serverId, startUtc, endUtc, limit, queryId, cancellationToken);

    /// <summary>Storage tab: per-column planner statistics (#2543), latest per column, ranked by suspicion: heavy skew first,
    /// then low correlation. Returns the ROWS only. Print the row count with <see cref="GetPgColumnStatsCoverageAsync"/>,
    /// or a privilege denial reads as healthy statistics.</summary>
    public Task<List<DarlingPgColumnStatsReader.PgColumnStatRow>> GetPgColumnStatsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, int limit = 100, CancellationToken cancellationToken = default) =>
        DarlingPgColumnStatsReader.GetPgColumnStatsAsync(_dataSource, serverId, startUtc, endUtc, limit, cancellationToken);

    /// <summary>Storage tab: WHICH pg_column_stats outcome produced the row count (#3154): nothing clears the page floor, the login cannot see
    /// pg_stats, coverage is partial, or a fault. The same classifier <c>get_pg_column_stats</c> calls.
    /// <para>Takes the window END only: coverage is a CURRENT state, so no start is accepted.</para></summary>
    public Task<PgColumnStatsCoverageVerdict> GetPgColumnStatsCoverageAsync(
        int serverId, DateTime endUtc, int storedColumnRows, CancellationToken cancellationToken = default) =>
        DarlingPgColumnStatsReader.GetCoverageVerdictAsync(
            _dataSource, serverId, endUtc, storedColumnRows, cancellationToken);

    /// <summary>Replication tab - connected standbys and how far behind each got (#2544). Returns the latest
    /// sample AND the window's worst, because a replica that drifts hundreds of MB behind and recovers reads
    /// as healthy in any single sample - and it is the one most likely to be useless when somebody needs to
    /// fail over to it. Ranked by worst REPLAY bytes, never by the time lag, which understates a stall.</summary>
    public Task<List<DarlingPgReplicationStatsReader.PgReplicationStatRow>> GetPgReplicationStatsAsync(
        int serverId, DateTime startUtc, DateTime endUtc, int limit = 50, CancellationToken cancellationToken = default) =>
        DarlingPgReplicationStatsReader.GetPgReplicationStatsAsync(_dataSource, serverId, startUtc, endUtc, limit, cancellationToken);

    /// <summary>I/O tab - what is resident in shared buffers (#2544). Latest snapshot only, because
    /// residency is a level rather than a counter and averaging it across a day answers nothing. A NULL
    /// relation name means another database's relation or a shared catalog, not a missing name.</summary>
    public Task<List<DarlingPgBufferUsageReader.PgBufferUsageRow>> GetPgBufferUsageAsync(
        int serverId, DateTime startUtc, DateTime endUtc, int limit = 50, CancellationToken cancellationToken = default) =>
        DarlingPgBufferUsageReader.GetPgBufferUsageAsync(_dataSource, serverId, startUtc, endUtc, limit, cancellationToken);

    /// <summary>Storage tab: MEASURED b-tree index bloat (#2561), latest per index, ranked by estimated reclaimable BYTES, not density.
    /// Indexes too large to measure sort to the TOP (unknown is not zero). Returns the ROWS only. Print the count with
    /// <see cref="GetPgIndexBloatCoverageAsync"/>, or answerless rows read as a coverage claim.
    /// <para><paramref name="answeredOnly"/> drops the indexes with no answer (#3431). The panel asks for BOTH pages and composes them
    /// (<see cref="PgIndexBloatGridBudget.Compose"/>), because the answerless-first order (#3278) can fill the whole row cap (#3434).</para></summary>
    public Task<List<DarlingPgIndexBloatReader.PgIndexBloatRow>> GetPgIndexBloatAsync(
        int serverId, DateTime startUtc, DateTime endUtc, int limit = 50, bool answeredOnly = false,
        CancellationToken cancellationToken = default) =>
        DarlingPgIndexBloatReader.GetPgIndexBloatAsync(
            _dataSource, serverId, startUtc, endUtc, limit, answeredOnly, cancellationToken);

    /// <summary>Storage tab: what share of the btree footprint pg_index_bloat has an answer for (#3278), by count AND bytes, with the
    /// suppressed remainder broken down by reason and ranked by bytes. A population-level query, so the grid's row cap cannot reach it.
    /// The same classifier <c>get_pg_index_bloat</c> calls.
    /// <para>Takes the window END only: coverage is a CURRENT state, so no start is accepted.</para></summary>
    public Task<PgIndexBloatCoverageVerdict> GetPgIndexBloatCoverageAsync(
        int serverId, DateTime endUtc, int returnedRows, CancellationToken cancellationToken = default) =>
        DarlingPgIndexBloatReader.GetCoverageVerdictAsync(
            _dataSource, serverId, endUtc, returnedRows, cancellationToken);
}
