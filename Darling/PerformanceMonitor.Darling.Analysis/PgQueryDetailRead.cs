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
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Storage;
using static PerformanceMonitor.Darling.Storage.DarlingPgKernelStatsReader;
using static PerformanceMonitor.Darling.Storage.DarlingPgPlanCaptureReader;
using static PerformanceMonitor.Darling.Storage.DarlingPgPredicateStatsReader;
using static PerformanceMonitor.Darling.Storage.DarlingPgStatementReader;
using static PerformanceMonitor.Darling.Storage.DarlingPgTrendReader;
using static PerformanceMonitor.Darling.Storage.DarlingPgWaitSamplingReader;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>
/// #12273: the status words of one part of <see cref="PgQueryDetail"/>, for this query in this window. <c>empty</c> is a true negative (the
/// collector ran and has no row for the id), <c>not_collected</c> a permanent engine gap, <c>precondition</c> a setup step on the monitored
/// server, <c>unavailable</c> a collector that did not run in the window, <c>unreadable</c> a read of this part that failed.
/// </summary>
public static class PgQueryDetailStatus
{
    public const string Ok = "ok";
    public const string Empty = "empty";
    public const string NotCollected = "not_collected";
    public const string Precondition = "precondition";
    public const string Unavailable = "unavailable";
    public const string Unreadable = "unreadable";
}

/// <summary>One part of the answer with its own status, so one empty or failed source never blanks the rest.</summary>
public sealed record PgQueryDetailPart<T>(string Status, string? Message, T Value);

/// <summary>
/// Says why a collector has no row for this query in this window: <c>not_collected</c>, <c>precondition</c>, <c>empty</c> or <c>unavailable</c>,
/// with the sentence. Null makes no claim, and the part reads <c>empty</c>. The service supplies it from its engine and precondition gates,
/// which live beside the MCP tools and not in this project.
/// </summary>
public delegate Task<(string Status, string Message)?> PgQueryDetailGate(string collectorName, CancellationToken cancellationToken);

/// <summary>One plan shape of the window, the plan JSON left out. The durations are null for a shape no execution measured (an estimated plan, #12364), never 0.</summary>
public sealed record PgQueryDetailPlanShape(
    string? PlanHash, string? TopNodeType, int NodeCount, long Captures, double? TotalDurationMs, double? MaxDurationMs, double? AvgDurationMs,
    DateTime FirstSeen, DateTime LastSeen, string PlanSource = PgPlanCaptureSource.AutoExplain);

/// <summary>A plan hash that first appeared after another one: the order the shapes were first seen in.</summary>
public sealed record PgQueryDetailPlanChange(DateTime At, string? FromPlanHash, string? ToPlanHash);

/// <summary>The plan flip split of one statement: the mean before and after, from the stored per-interval deltas.</summary>
public sealed record PgQueryDetailRegression(
    long CallsBefore, long CallsAfter, double? MeanBeforeMs, double? MeanAfterMs, double? Ratio, DateTime FlipTimeUtc, long HashCount);

/// <summary>User and system CPU and device bytes over the window, summed across the databases that ran the statement.</summary>
public sealed record PgQueryDetailKcache(double UserMs, double SystemMs, long ReadBytes, long WriteBytes, int Databases);

/// <summary>The window's waits of the statement: its samples of every event and the top events.</summary>
public sealed record PgQueryDetailWaits(long Samples, IReadOnlyList<StatementWait> Events);

/// <summary>
/// #12055: the window's waits of the statement from Performance Insights: <c>SessionSeconds</c> is the load of EVERY event of the window (the denominator of a share),
/// <c>Events</c> the busiest ones, and <c>Truncated</c> is true when more events exist than are listed.
/// </summary>
public sealed record PgQueryDetailInsightsWaits(double SessionSeconds, IReadOnlyList<PgWaitInsightsEvent> Events, bool Truncated = false);

/// <summary>A stored finding whose root or leaf fact is this statement's <c>PG_BAD_ACTOR_&lt;queryid&gt;</c>.</summary>
public sealed record PgQueryDetailFinding(
    DateTime AnalysisTime, double Severity, double Confidence, string Category, string StoryPath, string StoryText, string RootFactKey, string? LeafFactKey);

/// <summary>
/// #12291: the statistics totals of one queryid, summed over EVERY database row the read returned (the database filter applied, the display cap not),
/// so a statement that ran in more databases than <see cref="PgQueryDetailRead.PartRowCap"/> still totals to its whole figures.
/// </summary>
public sealed record PgQueryDetailTotals(
    long Calls, long TotalExecTimeMs, long RowsReturned, long SharedBlocksHit, long SharedBlocksRead, long TempBlocksRead, long TempBlocksWritten, long? WalBytes);

/// <summary>
/// #12273: everything the store knows about one queryid in a window. <see cref="Status"/> is <c>ok</c>, <c>empty</c> (no stats row, the text
/// is still returned when stored), <c>not_collected</c> (a SQL Server target) or <c>unreadable</c> (the statistics read failed).
/// </summary>
public sealed record PgQueryDetail(
    long QueryId,
    string? Database,
    DateTime StartUtc,
    DateTime EndUtc,
    int BucketMinutes,
    string Status,
    string? Message,
    string? QueryText,
    string? StatementFingerprint,
    bool ServiceStatement,
    IReadOnlyList<PgStatementRow> Databases,
    long WindowTotalExecTimeMs,
    PgQueryDetailPart<(IReadOnlyList<PgQueryDurationTrendPoint> Duration, IReadOnlyList<PgQueryResourceBucket> Resources)> Series,
    PgQueryDetailPart<PgQueryDetailWaits?> Waits,
    PgQueryDetailPart<PgQueryDetailKcache?> Kcache,
    PgQueryDetailPart<IReadOnlyList<PgQueryDetailPlanShape>> Plans,
    IReadOnlyList<PgQueryDetailPlanChange> PlanChanges,
    PgQueryDetailPart<PgQueryDetailRegression?> Regression,
    PgQueryDetailPart<IReadOnlyList<PgPredicateStatRow>> Predicates,
    PgQueryDetailPart<IReadOnlyList<PgQueryDetailFinding>> Findings,
    /* #12291: Databases holds at most PartRowCap rows. Totals and DatabasesTotal cover every database the read returned, and DatabasesTruncated says the list was cut. */
    PgQueryDetailTotals? Totals = null,
    int DatabasesTotal = 0,
    bool DatabasesTruncated = false,
    int PredicatesTotal = 0,
    bool PredicatesTruncated = false,
    /* #12055: the Performance Insights waits of this queryid, its own part beside the sampler's Waits: the two are separate sources and are never added. */
    PgQueryDetailPart<PgQueryDetailInsightsWaits?>? InsightsWaits = null);

/// <summary>
/// #12273: the composite read behind <c>get_pg_query_detail</c> and the query page. It calls the pinned storage reads of one queryid, the plan flip
/// read pinned to it, the sampled waits and the stored findings, and gives each part its own status. A part whose read throws is
/// <c>unreadable</c> and the others still return, while a cancellation cancels the whole read.
/// <para><c>database</c> narrows the per-database parts (the statistics rows and totals, kcache and predicates). The series, waits, plans and
/// findings are stored by queryid alone and cover every database that ran the statement.</para>
/// </summary>
public static class PgQueryDetailRead
{
    /// <summary>The rows the answer lists per part: one per database for the statistics, the columns of the statement for predicates. A cap on what is SHOWN only (#12291).</summary>
    internal const int PartRowCap = 100;

    /// <summary>Test seam: awaited at the start of each part's read, by part name, so a test can make one part throw.</summary>
    internal static readonly AsyncLocal<Func<string, Task>?> ReadSeam = new();

    /// <summary>The name the findings part asks the gate about: the scheduled analysis pass's own log row, which is never a collector run (#12291).</summary>
    public const string AnalysisPassCollector = "analysis_pass";

    public static async Task<PgQueryDetail> ReadAsync(
        NpgsqlDataSource postgres, int serverId, long queryId, string? database, DateTime startUtc, DateTime endUtc, int bucketMinutes,
        PgQueryDetailGate? gate, ILogger? logger, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        async Task<PgQueryDetailPart<T>> Miss<T>(string collector, T empty, string emptyMessage)
        {
            if (gate is not null)
            {
                try
                {
                    if (await gate(collector, cancellationToken) is { } verdict)
                    {
                        return new PgQueryDetailPart<T>(verdict.Status, verdict.Message, empty);
                    }
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    logger?.LogWarning(ex, "The status of the {Collector} collector could not be read", collector);
                }
            }

            return new PgQueryDetailPart<T>(PgQueryDetailStatus.Empty, emptyMessage, empty);
        }

        PgQueryDetailPart<T> Failed<T>(string part, T empty, Exception ex)
        {
            logger?.LogWarning(ex, "The {Part} of query {QueryId} could not be read", part, queryId);
            return new PgQueryDetailPart<T>(PgQueryDetailStatus.Unreadable, $"The {part} read failed: {ex.Message}", empty);
        }

        async Task Seam(string part)
        {
            if (ReadSeam.Value is { } seam)
            {
                await seam(part);
            }
        }

        /* The statistics rows, one per database that ran the id. They also settle the top level, so they run first. #12291: the database filter, the totals
           and the counts are taken in SQL over every database, and at most PartRowCap rows with their text come back. */
        List<PgStatementRow> shown = [];
        PgQueryDetailStatementsPage? statements = null;
        long windowTotal = 0;
        string status;
        string? message = null;
        try
        {
            await Seam("statistics");
            statements = await GetPgQueryDetailStatementsAsync(postgres, serverId, startUtc, endUtc, PartRowCap, queryId, database, cancellationToken);
            shown = statements.Rows;
            windowTotal = statements.WindowTotalExecTimeMs;
            status = PgQueryDetailStatus.Ok;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(ex, "The statistics of query {QueryId} could not be read", queryId);
            status = PgQueryDetailStatus.Unreadable;
            message = $"The statistics read failed: {ex.Message}";
        }

        /* True while the empty sentence is the general one: no verdict, or the collector simply ran. */
        var generalMessage = true;
        if (status == PgQueryDetailStatus.Ok && statements is { AllRowCount: 0 })
        {
            status = PgQueryDetailStatus.Empty;
            message = $"No statement statistics for queryid {queryId} in this window. pg_stat_statements evicts statements under memory pressure, so an id that was there earlier can be gone rather than idle.";
            if (gate is not null)
            {
                try
                {
                    if (await gate("pg_statement_stats", cancellationToken) is { } verdict)
                    {
                        message = verdict.Message;
                        generalMessage = verdict.Status == PgQueryDetailStatus.Empty;
                        if (verdict.Status == PgQueryDetailStatus.NotCollected)
                        {
                            status = PgQueryDetailStatus.NotCollected;
                        }
                    }
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    logger?.LogWarning(ex, "The status of the pg_statement_stats collector could not be read");
                }
            }
        }

        if (status == PgQueryDetailStatus.NotCollected)
        {
            return new PgQueryDetail(
                queryId, database, startUtc, endUtc, bucketMinutes, status, message, null, null, false, [], 0,
                new(PgQueryDetailStatus.NotCollected, message, ([], [])),
                new(PgQueryDetailStatus.NotCollected, message, null),
                new(PgQueryDetailStatus.NotCollected, message, null),
                new(PgQueryDetailStatus.NotCollected, message, []),
                [],
                new(PgQueryDetailStatus.NotCollected, message, null),
                new(PgQueryDetailStatus.NotCollected, message, []),
                new(PgQueryDetailStatus.NotCollected, message, []),
                InsightsWaits: new(PgQueryDetailStatus.NotCollected, message, null));
        }

        /* #12291: the totals and the count run over every database row that passes the filter, in SQL, and only the list is cut to the cap. */
        var matchedCount = statements?.MatchedCount ?? 0;
        var sums = statements?.Totals;
        var totals = new PgQueryDetailTotals(
            sums?.Calls ?? 0, sums?.TotalExecTimeMs ?? 0, sums?.RowsReturned ?? 0, sums?.SharedBlocksHit ?? 0,
            sums?.SharedBlocksRead ?? 0, sums?.TempBlocksRead ?? 0, sums?.TempBlocksWritten ?? 0, sums?.WalBytes);

        /* The text, when no statistics row carries it: the hourly text store is keyed on queryid alone. */
        var text = shown.Select(r => r.QueryText).FirstOrDefault(t => t is not null);
        var fingerprint = shown.Select(r => r.StatementFingerprint).FirstOrDefault(f => f is not null);
        if (text is null)
        {
            try
            {
                await Seam("text");
                (text, fingerprint) = await ReadStoredTextAsync(postgres, serverId, queryId, cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger?.LogWarning(ex, "The stored text of query {QueryId} could not be read", queryId);
            }
        }

        /* Series: the duration buckets and the rows, temp and WAL buckets. */
        PgQueryDetailPart<(IReadOnlyList<PgQueryDurationTrendPoint>, IReadOnlyList<PgQueryResourceBucket>)> series;
        try
        {
            await Seam("series");
            var duration = await GetQueryDurationBucketsAsync(postgres, serverId, queryId, startUtc, endUtc, bucketMinutes, cancellationToken);
            var resources = await GetQueryResourceBucketsAsync(postgres, serverId, queryId, startUtc, endUtc, bucketMinutes, cancellationToken);
            /* #13733: the totals' WAL rule (#12244). Where no statement of the window reports WAL, or that could not be read, a 0 is not measured. */
            if (statements is not { WindowReportsWal: true } && !resources.Exists(b => b.WalBytes > 0))
            {
                resources = resources.ConvertAll(b => b.WalBytes is 0 ? b with { WalBytes = null } : b);
            }

            /* #12934: resource buckets come only from this statement's samples. An idle statement stores none, so only its stored text tells it
               from an id the store never saw. The general sentence gives way to these, a setup step does not. */
            var knownWithoutSamples = false;
            if (status == PgQueryDetailStatus.Empty && generalMessage)
            {
                if (resources.Count > 0)
                {
                    message = TrackedWithoutStatisticsMessage(queryId, duration.Sum(p => p.Calls), !string.IsNullOrEmpty(database));
                }
                else if (duration.Count == 0 && (text ?? fingerprint) is not null)
                {
                    knownWithoutSamples = true;
                    message = $"Queryid {queryId} is known to the store, but no finished call of it is recorded in this window. It may not have run, may still be running, or pg_stat_statements may have evicted it.";
                }
            }

            series = duration.Count > 0 || resources.Count > 0
                ? new(PgQueryDetailStatus.Ok, null, (duration, resources))
                : knownWithoutSamples
                ? new(PgQueryDetailStatus.Empty, message, ([], []))
                : await Miss<(IReadOnlyList<PgQueryDurationTrendPoint>, IReadOnlyList<PgQueryResourceBucket>)>(
                    "pg_statement_stats", ([], []), $"No samples of queryid {queryId} in this window.");
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            series = Failed<(IReadOnlyList<PgQueryDurationTrendPoint>, IReadOnlyList<PgQueryResourceBucket>)>("series", ([], []), ex);
        }

        /* Waits: the sampler's samples, a window total per event. */
        PgQueryDetailPart<PgQueryDetailWaits?> waits;
        try
        {
            await Seam("waits");
            var read = await ReadStatementWaitsAsync(postgres, serverId, startUtc, endUtc, [queryId], logger, cancellationToken);
            var summary = read.For(queryId);
            waits = summary.Status switch
            {
                "ok" => new(PgQueryDetailStatus.Ok, null, new PgQueryDetailWaits(summary.Samples ?? 0, summary.Top)),
                "unreadable" => new(PgQueryDetailStatus.Unreadable, "The sampled waits could not be read.", null),
                "sampler_off" => await MissOr(PgQueryDetailStatus.Precondition, "The wait sampler has recorded nothing on this server: it is off or was never set up."),
                _ => await Miss<PgQueryDetailWaits?>("pg_wait_sampling", null, $"The sampler ran and saw no wait of queryid {queryId} in this window."),
            };

            async Task<PgQueryDetailPart<PgQueryDetailWaits?>> MissOr(string fallbackStatus, string fallbackMessage)
            {
                var verdict = await Miss<PgQueryDetailWaits?>("pg_wait_sampling", null, fallbackMessage);
                return verdict.Status == PgQueryDetailStatus.Empty ? new(fallbackStatus, fallbackMessage, null) : verdict;
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            waits = Failed<PgQueryDetailWaits?>("waits", null, ex);
        }

        /* Performance Insights waits (#12055): sql_db_id is the engine's statement id, which is the queryid for a plain decimal. The part asks the gate about the
           pg_wait_insights collector, so a target with no Performance Insights collector reads not_collected and one whose collector ran reads empty. */
        PgQueryDetailPart<PgQueryDetailInsightsWaits?> insightsWaits;
        try
        {
            await Seam("insights_waits");
            var insights = await GetPgWaitInsightsForQueryAsync(postgres, serverId, queryId, startUtc, endUtc, InsightsEventsPerQuery, cancellationToken);
            insightsWaits = insights.Events.Count > 0
                ? new(PgQueryDetailStatus.Ok, null, new PgQueryDetailInsightsWaits(insights.TotalSessionSeconds, insights.Events, insights.EventCount > insights.Events.Count))
                : await Miss<PgQueryDetailInsightsWaits?>("pg_wait_insights", null, $"Performance Insights stored no wait of queryid {queryId} in this window.");
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            insightsWaits = Failed<PgQueryDetailInsightsWaits?>("insights waits", null, ex);
        }

        /* Kcache: per-database rows, summed. */
        PgQueryDetailPart<PgQueryDetailKcache?> kcache;
        try
        {
            await Seam("kcache");
            var k = await GetPgKernelStatsSummaryAsync(postgres, serverId, startUtc, endUtc, queryId, database, cancellationToken);
            var withoutFigures = WithoutFiguresNote(k.DatabasesWithoutFigures, "database");
            kcache = k.Databases > 0
                ? new(PgQueryDetailStatus.Ok, withoutFigures, new PgQueryDetailKcache(k.ExecUserTimeMs, k.ExecSystemTimeMs, k.ExecReadBytes, k.ExecWriteBytes, k.Databases))
                : withoutFigures is not null
                ? new(PgQueryDetailStatus.Unavailable, withoutFigures, null)
                : await Miss<PgQueryDetailKcache?>("pg_kernel_stats", null, $"No kernel CPU or device bytes of queryid {queryId} in this window.");
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            kcache = Failed<PgQueryDetailKcache?>("kcache", null, ex);
        }

        /* Plans, and the order the shapes first appeared in. */
        PgQueryDetailPart<IReadOnlyList<PgQueryDetailPlanShape>> plans;
        List<PgQueryDetailPlanChange> changes = [];
        try
        {
            await Seam("plans");
            var captured = await GetPgPlanCaptureAsync(postgres, serverId, startUtc, endUtc, PartRowCap, queryId, cancellationToken);
            var shapes = captured
                .Where(c => c.QueryId == queryId)
                .OrderBy(c => c.FirstSeen).ThenBy(c => c.PlanHash, StringComparer.Ordinal)
                .Select(c => new PgQueryDetailPlanShape(c.PlanHash, c.TopNodeType, c.NodeCount, c.Captures, c.TotalDurationMs, c.MaxDurationMs, c.AvgDurationMs, c.FirstSeen, c.LastSeen, c.PlanSource))
                .ToList();
            /* #12361: a plan change is a change in what the statement RAN. An estimated (generic) shape is not an execution, so it is listed above but never an end of a change. */
            var executed = shapes.Where(s => s.PlanSource != PgPlanCaptureSource.Generic).ToList();
            for (var i = 1; i < executed.Count; i++)
            {
                changes.Add(new PgQueryDetailPlanChange(executed[i].FirstSeen, executed[i - 1].PlanHash, executed[i].PlanHash));
            }

            plans = shapes.Count > 0
                ? new(PgQueryDetailStatus.Ok, null, shapes)
                : await Miss<IReadOnlyList<PgQueryDetailPlanShape>>("pg_plan_capture", [], $"No captured plan of queryid {queryId} in this window.");
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            plans = Failed<IReadOnlyList<PgQueryDetailPlanShape>>("plans", [], ex);
        }

        /* Regression: the plan flip read pinned to this id. */
        PgQueryDetailPart<PgQueryDetailRegression?> regression;
        try
        {
            await Seam("regression");
            var flip = await PgTargetFactCollector.ReadPlanFlipForQueryAsync(postgres, serverId, startUtc, endUtc, queryId, cancellationToken);
            regression = flip is null
                ? plans.Status == PgQueryDetailStatus.Ok
                    ? new(PgQueryDetailStatus.Empty, "The statement ran under one plan shape in this window, so there is no before and after.", null)
                    : new(plans.Status, plans.Message, null)
                : new(PgQueryDetailStatus.Ok, null, new PgQueryDetailRegression(
                    flip.CallsBefore, flip.CallsAfter, flip.MeanBefore, flip.MeanAfter, flip.Ratio, DateTime.SpecifyKind(flip.FlipTime, DateTimeKind.Utc), flip.HashCount));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            regression = Failed<PgQueryDetailRegression?>("regression", null, ex);
        }

        /* Predicates. */
        PgQueryDetailPart<IReadOnlyList<PgPredicateStatRow>> predicates;
        var predicatesTotal = 0;
        try
        {
            await Seam("predicates");
            var (pRows, pTotal) = await GetPgPredicateStatsForQueryAsync(postgres, serverId, startUtc, endUtc, PartRowCap, queryId, database, cancellationToken);
            predicatesTotal = pTotal;
            predicates = pRows.Count > 0
                ? new(PgQueryDetailStatus.Ok, null, pRows)
                : await Miss<IReadOnlyList<PgPredicateStatRow>>("pg_predicate_stats", [], $"No sampled predicate of queryid {queryId} in this window.");
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            predicates = Failed<IReadOnlyList<PgPredicateStatRow>>("predicates", [], ex);
        }

        /* Findings: only this statement's PG_BAD_ACTOR root or leaf. The read throws on a failure (#12291), so a store that cannot be read is unreadable and
           never the empty of "the pass raised no finding". */
        PgQueryDetailPart<IReadOnlyList<PgQueryDetailFinding>> findings;
        try
        {
            await Seam("findings");
            var key = PgTargetFactKeys.BadActorKeyPrefix + queryId.ToString(CultureInfo.InvariantCulture);
            var latest = await new PgFindingStore(postgres, logger).ReadLatestFindingsAsync(serverId, cancellationToken);
            /* #13771: a later pass that found nothing stores no batch, so the newest batch is not the latest pass. */
            var quietPass = await QuietPass.ReadAsync(postgres, serverId, cancellationToken);
            latest.RemoveAll(f => !QuietPass.Stands(f, quietPass?.TimeUtc));
            var mine = latest
                .Where(f => string.Equals(f.RootFactKey, key, StringComparison.Ordinal) || string.Equals(f.LeafFactKey, key, StringComparison.Ordinal))
                .OrderByDescending(f => f.Severity)
                .Select(f => new PgQueryDetailFinding(f.AnalysisTime, f.Severity, f.Confidence, f.Category, f.StoryPath, f.StoryText, f.RootFactKey, f.LeafFactKey))
                .ToList();
            /* #3553: no finding is an all-clear only when a pass ran in the window. The gate answers for the analysis pass's own log row. */
            findings = mine.Count > 0
                ? new(PgQueryDetailStatus.Ok, null, mine)
                : await Miss<IReadOnlyList<PgQueryDetailFinding>>(AnalysisPassCollector, [], $"The latest analysis pass raised no finding for queryid {queryId}.");
            if (findings.Status == PgQueryDetailStatus.Empty && latest.Count == 0 && quietPass?.Note is { } note)
            {
                findings = new(PgQueryDetailStatus.Unavailable, $"The latest analysis pass raised no finding, but it did not see everything. {note}", []);
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            findings = Failed<IReadOnlyList<PgQueryDetailFinding>>("findings", [], ex);
        }

        return new PgQueryDetail(
            queryId, database, startUtc, endUtc, bucketMinutes, status, message, text, fingerprint,
            statements is { AllRowCount: > 0, AllService: true }, shown, windowTotal,
            series, waits, kcache, plans, changes, regression, predicates, findings,
            totals, matchedCount, matchedCount > shown.Count, predicatesTotal, predicatesTotal > predicates.Value.Count, insightsWaits);
    }

    /// <summary>
    /// #12934: the empty sentence for a statement with samples in the window and no execution time to rank. The stored times are whole
    /// milliseconds, so finished calls can sum to 0 ms. A stored sample with no new call is a first sighting, a counter reset or the first one after
    /// a collection gap or a service restart, so its calls are unknown. The series behind the count is stored by queryid alone, for every database.
    /// </summary>
    internal static string TrackedWithoutStatisticsMessage(long queryId, long calls, bool filteredByDatabase) => calls > 0
        ? $"Queryid {queryId} was tracked in this window: its samples{(filteredByDatabase ? ", counted over every database," : "")} record {calls} finished call(s) with a stored execution time of 0 ms, so there are no statistics to show."
        : $"Queryid {queryId} was seen in this window{(filteredByDatabase ? " in at least one database" : "")}, but none of its samples has a usable earlier one (it is new, its counters restarted, or collection was interrupted), so its calls and time here are not known.";

    /// <summary>The statement text and fingerprint the hourly capture stored for the id, null for either when none is.</summary>
    internal const string StoredTextSql = """
        SELECT query_text, statement_fingerprint::text
        FROM collect.pg_statement_text
        WHERE server_id = $1
        AND   queryid   = $2
        """;

    private static async Task<(string? Text, string? Fingerprint)> ReadStoredTextAsync(
        NpgsqlDataSource postgres, int serverId, long queryId, CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand(StoredTextSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(queryId);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken)
            ? (reader.IsDBNull(0) ? null : reader.GetString(0), reader.IsDBNull(1) ? null : reader.GetString(1))
            : (null, null);
    }
}
