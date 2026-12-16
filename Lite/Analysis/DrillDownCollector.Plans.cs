using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.PlanAnalysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;

using PerformanceMonitorLite;
namespace PerformanceMonitorLite.Analysis;

public partial class DrillDownCollector
{
    /// <summary>
    /// For findings that have query hashes (bad actors), fetch the execution plan
    /// live from SQL Server via IPlanFetcher, then run PlanAnalyzer to surface
    /// warnings and missing indexes. No plan storage needed — fetch on demand
    /// only for queries that make it into high-impact findings.
    /// </summary>
    private async Task CollectPlanAnalysis(AnalysisFinding finding, AnalysisContext context)
    {
        if (finding.DrillDown == null) return;

        var analysis = await ReadPlanAnalysisAsync(finding, context);
        if (analysis is not null)
            finding.DrillDown["plan_analysis"] = analysis;
    }

    /// <summary>True for a finding whose drill-down reads a live plan: a bad actor, when a plan fetcher is configured (#11246).</summary>
    private bool ReadsAPlan(AnalysisFinding finding) =>
        _planFetcher != null && finding.RootFactKey.StartsWith("BAD_ACTOR_", StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// The <c>plan_analysis</c> block of a bad actor finding, or null when the finding has none (no plan handle, no plan, a plan with nothing to report).
    /// It touches nothing of the finding but its key and database, so an on-demand pass starts it before the finding's other enrichers have run and
    /// attaches the block where <see cref="CollectPlanAnalysis"/> always put it, after them (#11246).
    /// </summary>
    private async Task<object?> ReadPlanAnalysisAsync(AnalysisFinding finding, AnalysisContext context)
    {
        if (_planFetcher == null) return null;

        // Only analyze plans for bad actor findings (1 plan each).
        // Skip top_cpu_queries (5 plans would be too heavy).
        if (!finding.RootFactKey.StartsWith("BAD_ACTOR_", StringComparison.OrdinalIgnoreCase)) return null;

        var queryHash = finding.RootFactKey.Replace("BAD_ACTOR_", "");
        if (string.IsNullOrEmpty(queryHash)) return null;

        /* #11246: where a slow plan read spent its time, named in one line when it ran past a second. A field log could only say the whole
           enricher call was slow, so the store read, the live fetch and the parse and analysis were indistinguishable. */
        var started = System.Diagnostics.Stopwatch.GetTimestamp();
        var lookedUp = started;
        var fetched = started;
        var planBytes = 0;
        var lookup = "no lookup";
        try
        {
            return await ReadPlanAnalysisCoreAsync(finding, context, queryHash, t => lookedUp = t, t => fetched = t, bytes => planBytes = bytes, tiers => lookup = tiers);
        }
        finally
        {
            var ended = System.Diagnostics.Stopwatch.GetTimestamp();
            /* A read that ended before its fetch (no handle, no plan) never stamped the later steps: they take no time. */
            fetched = Math.Max(fetched, lookedUp);
            if (System.Diagnostics.Stopwatch.GetElapsedTime(started, ended) > SlowPlanReadThreshold && !context.CancellationToken.IsCancellationRequested)
            {
                static long Ms(long from, long to) => (long)System.Diagnostics.Stopwatch.GetElapsedTime(from, to).TotalMilliseconds;
                AppLogger.Info("DrillDownCollector",
                    $"Plan analysis for {queryHash} on {context.ServerName} (server {context.ServerId}) took {Ms(started, ended)} ms: " +
                    $"handle lookup {Ms(started, lookedUp)} ms ({lookup}), live fetch {Ms(lookedUp, fetched)} ms ({planBytes / 1024} KB), filter, parse and analysis {Ms(fetched, ended)} ms");
            }
        }
    }

    /// <summary>A plan read longer than this logs where its time went (#11246). A test sets it to zero to see the line.</summary>
    internal TimeSpan SlowPlanReadThreshold { get; init; } = TimeSpan.FromSeconds(1);

    private async Task<object?> ReadPlanAnalysisCoreAsync(
        AnalysisFinding finding, AnalysisContext context, string queryHash, Action<long> lookedUp, Action<long> fetched, Action<int> planBytes, Action<string> lookupTiers)
    {
        if (_planFetcher is not { } planFetcher) return null;

        // Look up plan_handle and the statement's offsets from DuckDB for this query_hash in the finding's database
        // (#8317). The offsets come from the same newest row as the handle, so the pair names one statement of one
        // plan (#9195). The same as Darling's PlanHandleLookupSql, which sorts the two text keys with COLLATE "C" to match DuckDB's binary order. A tie on time takes the
        // same row as the pass's batch read (#11246).
        string? planHandle = null;
        int? statementStartOffset = null;
        int? statementEndOffset = null;
        try
        {
            /* #11246: the newest row with a plan handle at or after any lower bound is the newest row with one overall, when any exists, because
               every older row is older than all of those. LookUpPlanHandleAsync reads from the newest hour of collected data first, then from
               the window start, then the whole history, each only when the one before found nothing, and each reads only the archive files
               that can hold a row at or after its bound. Unbounded, each bad actor's lookup scanned every archived file of the largest table. */
            /* #11246: the pass's one bad actor read (the detail's scan also keeps each hash's newest handle row) answers the lookup. A hash
               it did not read, or a read that failed, reads for itself as before. */
            var batch = await BadActorBatchOncePerPassAsync(context);
            if (batch is not null && batch.Requested.Contains(queryHash))
            {
                var handle = batch.HandleFor(queryHash, finding.DatabaseName ?? "");
                planHandle = handle?.PlanHandle;
                lookupTiers("answered by the pass's one bad actor read");
                statementStartOffset = handle?.StartOffset;
                statementEndOffset = handle?.EndOffset;
            }
            else
            {
                var found = await LookUpPlanHandleAsync(context, queryHash, finding.DatabaseName ?? "", lookupTiers);

                planHandle = found.PlanHandle;
                statementStartOffset = found.StartOffset;
                statementEndOffset = found.EndOffset;
            }
        }
        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, context.CancellationToken))
        {
            /* No plan_handle for this hash — the fetch below has nothing to ask for. An abandonment
               is NOT swallowed here (#2443). */
            return null;
        }

        lookedUp(System.Diagnostics.Stopwatch.GetTimestamp());
        if (string.IsNullOrEmpty(planHandle)) return null;

        // Fetch plan XML live from SQL Server: the bad actor's own statement when its offsets are known, because a batch
        // plan can carry many statements and megabytes of XML (#9195).
        var planXml = statementStartOffset is { } start && statementEndOffset is { } end
            ? await planFetcher.FetchStatementPlanXmlAsync(context.ServerId, planHandle, start, end, context.CancellationToken)
            : await planFetcher.FetchPlanXmlAsync(context.ServerId, planHandle, context.CancellationToken);
        fetched(System.Diagnostics.Stopwatch.GetTimestamp());
        planBytes(planXml?.Length ?? 0);
        if (string.IsNullOrEmpty(planXml)) return null;
        // #4348: the plan is judged BEFORE it is analyzed. A warning quotes up to 300 characters of a predicate or
        // a statement from the plan, so a statement the filter withholds must reach the analyzer already withheld,
        // with its predicates and parameter values: each quote is then judged with its statement.
        planXml = SensitiveStatements.Xml(planXml)!;

        try
        {
            var plan = ShowPlanParser.Parse(planXml, context.CancellationToken);
            // #4551: a parse-error plan still carries parser-extracted content (SQL Server's own
            // plan warnings and missing-index suggestions), so it can't be treated as empty; return
            // before that content is read. PlanAnalysisPipeline.Run separately skips analysis on it.
            if (!string.IsNullOrWhiteSpace(plan.ParseError))
                return null;

            // #4530: one store read per pass (#11246) so rule 38 can see the server's edition/MAXDOP.
            var metadata = await ServerMetadataOncePerPassAsync(context);
            PlanAnalysisPipeline.Run(plan, App.AnalyzerConfig, metadata, context.CancellationToken);

            // #4514: includes statements nested inside a stored procedure or UDF body, so a
            // finding inside an EXEC <procedure> plan's body reaches the drill-down.
            var allWarnings = PlanStatements.EnumerateAll(plan)
                .Where(s => s.RootNode != null)
                .SelectMany(s =>
                {
                    var nodeWarnings = new List<PlanNode>();
                    CollectPlanNodes(s.RootNode!, nodeWarnings);
                    return s.PlanWarnings
                        .Concat(nodeWarnings.SelectMany(n => n.Warnings));
                })
                .ToList();

            var missingIndexes = plan.AllMissingIndexes;

            if (allWarnings.Count == 0 && missingIndexes.Count == 0) return null;

            return new
            {
                query_hash = queryHash,
                warning_count = allWarnings.Count,
                critical_count = allWarnings.Count(w => w.Severity == PlanWarningSeverity.Critical),
                warnings = allWarnings
                    .OrderByDescending(w => w.Severity)
                    .Take(10)
                    .Select(w => new
                    {
                        severity = w.Severity.ToString(),
                        type = w.WarningType,
                        message = McpHelpers.Truncate(w.Message, 300)
                    }),
                missing_indexes = missingIndexes.Take(5).Select(idx => new
                {
                    table = $"{idx.Schema}.{idx.Table}",
                    impact = idx.Impact,
                    create_statement = idx.CreateStatement
                })
            };
        }
        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, context.CancellationToken))
        {
            // Plan parsing can fail on malformed XML — skip silently. An abandonment is NOT
            // swallowed here (#2443).
            return null;
        }
    }

    /// <summary>The plan handle of the newest row of a query hash, with the statement's offsets from that same row. Null handle when no row has one.</summary>
    internal readonly record struct PlanHandleRow(string? PlanHandle, int? StartOffset, int? EndOffset);

    /// <summary>How far back from the newest collected data the lookup's first read reaches (#11246).</summary>
    internal static readonly TimeSpan RecentHandleTier = TimeSpan.FromHours(1);

    /// <summary>
    /// The newest row with a plan handle of a hash, in three reads that each run only when the one before found nothing (#11246). For any lower
    /// bound, a hash that has a row with a handle at or after it has its newest such row there, so the first read starts one hour before the
    /// earlier of the window end and the newest time the store collected, and opens only the hot table and the archive files from there on. The
    /// second starts at the window start, the third has no bound. None has an upper bound, so a window anchored in the past (as_of) still finds
    /// the newest row overall, which the plan fetch wants. The first read starts at the window end for such a window because a query that ran
    /// in the window and not since has no row in the newest hour, and the second read would then scan the whole window of archive. The bound is
    /// read from the stored times, and the window end is compared with the same stored collection_time everywhere else in the analysis, so both
    /// are on one clock. <paramref name="tiers"/> receives which read answered and what each took in milliseconds.
    /// </summary>
    internal async Task<PlanHandleRow> LookUpPlanHandleAsync(AnalysisContext context, string queryHash, string databaseName, Action<string>? tiers = null)
    {
        var token = context.CancellationToken;
        var started = System.Diagnostics.Stopwatch.GetTimestamp();
        var span = await _duckDb.GetArchiveSpanAsync("query_stats", "collection_time", token);
        var recent = await ReadNewestCollectionTimeAsync(context, span?.Newest);
        var timings = new List<string> { $"newest time {System.Diagnostics.Stopwatch.GetElapsedTime(started).TotalMilliseconds:F0} ms" };

        async Task<PlanHandleRow> Tier(int number, DateTime? from)
        {
            var at = System.Diagnostics.Stopwatch.GetTimestamp();
            var row = await ReadPlanHandleTierAsync(context, queryHash, databaseName, from);
            timings.Add($"tier {number} {System.Diagnostics.Stopwatch.GetElapsedTime(at).TotalMilliseconds:F0} ms");
            if (row.PlanHandle is not null) tiers?.Invoke($"answered by tier {number} ({string.Join(", ", timings)})");
            return row;
        }

        /* A tier that starts at or after the one before it reads only rows that one already read, so it is skipped. */
        var floor = DateTime.MaxValue;
        if (recent is { } newest)
        {
            floor = (context.TimeRangeEnd < newest ? context.TimeRangeEnd : newest) - RecentHandleTier;
            var first = await Tier(1, floor);
            if (first.PlanHandle is not null) return first;
        }

        if (context.TimeRangeStart < floor)
        {
            var windowed = await Tier(2, context.TimeRangeStart);
            if (windowed.PlanHandle is not null) return windowed;
        }

        var all = await Tier(3, null);
        if (all.PlanHandle is null) tiers?.Invoke($"answered by none ({string.Join(", ", timings)})");
        return all;
    }

    /// <summary>
    /// The newest collection time of the server's query statistics, hot table or archive; null when it has none. Read through
    /// <c>v_query_stats</c> cut to the newest archive file, so the answer is the newer of the hot table and that one file and no
    /// older file opens. A store with no archive reads the view with no bound, which is then the hot table (#11246).
    /// </summary>
    private async Task<DateTime?> ReadNewestCollectionTimeAsync(AnalysisContext context, DateTime? archiveNewest)
    {
        ArchiveReadPlan? plan = archiveNewest is { } start
            ? await _duckDb.PlanArchiveReadAsync(context.CancellationToken, new ArchiveWindow("query_stats", "collection_time", start, PruneFiles: true))
            : null;
        using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(context.CancellationToken);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = $"SELECT max(collection_time) FROM v_query_stats WHERE server_id = $1{(archiveNewest is null ? string.Empty : " AND collection_time >= $2")}";
        cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
        if (archiveNewest is { } bound)
        {
            cmd.Parameters.Add(new DuckDBParameter { Value = bound });
            cmd.CommandText = plan!.Apply(cmd.CommandText, bound);
        }

        var newest = await cmd.ExecuteScalarAsync(context.CancellationToken);
        return newest is null or DBNull ? archiveNewest : Convert.ToDateTime(newest, System.Globalization.CultureInfo.InvariantCulture);
    }

    /// <summary>One read of the lookup from <paramref name="from"/> (the whole history when null), on a plan that opens only the archive files that can hold a row at or after it.</summary>
    private async Task<PlanHandleRow> ReadPlanHandleTierAsync(AnalysisContext context, string queryHash, string databaseName, DateTime? from)
    {
        ArchiveReadPlan? plan = from is { } start
            ? await _duckDb.PlanArchiveReadAsync(context.CancellationToken, new ArchiveWindow("query_stats", "collection_time", start, PruneFiles: true))
            : null;
        using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(context.CancellationToken);
        return await ReadPlanHandleAsync(connection, context, queryHash, databaseName, plan, from);
    }

    /// <summary>
    /// The plan handle lookup of <see cref="CollectPlanAnalysis"/> (#8317, #9195): the newest row of the hash, in the finding's
    /// database when it names one. A <paramref name="from"/> reads only rows at or after it, and only the archive files that can hold one (#11246).
    /// </summary>
    private async Task<PlanHandleRow> ReadPlanHandleAsync(
        DuckDBConnection connection, AnalysisContext context, string queryHash, string databaseName, ArchiveReadPlan? plan, DateTime? from)
    {
        using var cmd = connection.CreateCommand();
        cmd.CommandText = $@"
SELECT plan_handle, statement_start_offset, statement_end_offset
FROM v_query_stats
WHERE server_id = $1
AND   query_hash = $2
AND   ($3 = '' OR database_name = $3)
AND   plan_handle IS NOT NULL AND plan_handle != ''
{(from is null ? string.Empty : "AND   collection_time >= $4")}
ORDER BY collection_time DESC, database_name NULLS FIRST, plan_handle, statement_start_offset NULLS LAST
LIMIT 1";

        cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = queryHash });
        cmd.Parameters.Add(new DuckDBParameter { Value = databaseName });
        if (from is { } bound)
        {
            cmd.Parameters.Add(new DuckDBParameter { Value = bound });
            cmd.CommandText = plan!.Apply(cmd.CommandText, bound);
        }

        StatementObserver?.Invoke("plan_handle_lookup", cmd.CommandText);
        using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
        if (!await reader.ReadAsync(context.CancellationToken) || reader.IsDBNull(0))
            return new PlanHandleRow(null, null, null);

        /* A row collected before the offsets were stored has neither: the whole batch's plan is fetched. */
        return !reader.IsDBNull(1) && !reader.IsDBNull(2)
            ? new PlanHandleRow(reader.GetString(0), reader.GetInt32(1), reader.GetInt32(2))
            : new PlanHandleRow(reader.GetString(0), null, null);
    }

    /// <summary>What a pass has read for its findings so far, so findings that need the same figure read it once (#11246).</summary>
    private sealed class PassReads
    {
        /// <summary>The pass's one metadata read, started by the first finding that needs it. Guarded by a lock on this object.</summary>
        internal TaskCompletionSource<(PerformanceMonitor.PlanAnalysis.ServerMetadata? Metadata, bool Succeeded)>? MetadataRead;

        /// <summary>The (hash, database) of every bad actor the pass enriches, set before any finding reads. Null when the pass has none.</summary>
        internal List<(string Hash, string Database)>? BadActors;

        /// <summary>The pass's one bad actor read (#11246), started by the first finding that needs it. Guarded by a lock on this object.</summary>
        internal TaskCompletionSource<BadActorBatchRows?>? BadActorRead;

        /// <summary>The bad actor read an on-demand pass started beside its fact families (#11246), for the hashes of its facts. Null when none was started or the drill-down took it. Guarded by a lock on this object.</summary>
        internal Task<BadActorBatchRows?>? EarlyBadActorRead;

        /// <summary>Ends <see cref="EarlyBadActorRead"/>. Guarded by a lock on this object.</summary>
        internal System.Threading.CancellationTokenSource? EarlyBadActorCancel;
    }

    private static readonly System.Runtime.CompilerServices.ConditionalWeakTable<AnalysisContext, PassReads> s_passReads = new();

    /// <summary>
    /// The server metadata of <see cref="ReadServerMetadataForPlanAnalysisAsync"/> for this pass, read once. It depends on the server and the
    /// window end alone, which a pass fixes, yet every bad actor's plan analysis and the plan advisory read it again, each over every archived
    /// file of the properties and configuration tables (#11246). Findings run beside each other, so the first one to ask starts the read and
    /// every other finding of the pass awaits that same read instead of starting its own. A read that failed is dropped from the cache before
    /// it completes, so the next finding to ask tries again as before.
    /// </summary>
    internal async Task<PerformanceMonitor.PlanAnalysis.ServerMetadata?> ServerMetadataOncePerPassAsync(AnalysisContext context)
    {
        var reads = s_passReads.GetOrCreateValue(context);
        TaskCompletionSource<(PerformanceMonitor.PlanAnalysis.ServerMetadata? Metadata, bool Succeeded)> read;
        bool owner;
        lock (reads)
        {
            owner = reads.MetadataRead is null;
            if (owner)
                reads.MetadataRead = new(TaskCreationOptions.RunContinuationsAsynchronously);
            read = reads.MetadataRead!;
        }

        if (owner)
        {
            try
            {
                var result = await ReadServerMetadataCoreAsync(context.ServerId, context.TimeRangeEnd, context.CancellationToken);
                if (!result.Succeeded)
                {
                    lock (reads)
                    {
                        if (ReferenceEquals(reads.MetadataRead, read))
                            reads.MetadataRead = null;
                    }
                }

                read.SetResult(result);
            }
            catch (Exception ex)
            {
                /* Only the pass's own abandonment gets here: the same token ends every finding's read the same way. */
                read.SetException(ex);
                throw;
            }
        }

        return (await read.Task).Metadata;
    }

    /// <summary>
    /// #4530: the drill-down's own store read for rule 38 (edition/MAXDOP), against the same DuckDB
    /// connection pattern the collector's other reads here use. Mirrors
    /// <c>DarlingServerMetadataReader.ReadAsync</c>; a failure or no rows returns <c>null</c>. The properties row and the
    /// MAXDOP capture are the newest at or before <paramref name="windowEndUtc"/>, the analysis window's end, so a pass as
    /// of a past instant analyzes its plans against the server that instant had.
    /// </summary>
    internal async Task<PerformanceMonitor.PlanAnalysis.ServerMetadata?> ReadServerMetadataForPlanAnalysisAsync(int serverId, DateTime windowEndUtc, System.Threading.CancellationToken cancellationToken) =>
        (await ReadServerMetadataCoreAsync(serverId, windowEndUtc, cancellationToken)).Metadata;

    /// <summary>The read of <see cref="ReadServerMetadataForPlanAnalysisAsync"/>, and whether it ran: no rows is a successful read of null, a failure is not.</summary>
    private async Task<(PerformanceMonitor.PlanAnalysis.ServerMetadata? Metadata, bool Succeeded)> ReadServerMetadataCoreAsync(int serverId, DateTime windowEndUtc, System.Threading.CancellationToken cancellationToken)
    {
        try
        {
            using var readLock = _duckDb.AcquireReadLock(cancellationToken);
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync(cancellationToken);

            using var cmd = connection.CreateCommand();
            cmd.CommandText = @"
SELECT p.edition, p.product_version, p.product_level, p.cpu_count, p.physical_memory_mb,
       (SELECT c.value_in_use
        FROM v_server_config AS c
        WHERE c.server_id = $1
        AND   c.configuration_name = 'max degree of parallelism'
        AND   c.capture_time = (SELECT MAX(capture_time) FROM v_server_config WHERE server_id = $1 AND capture_time <= $2)
        LIMIT 1) AS max_dop,
       p.engine_edition,
       p.vcore_count
FROM v_server_properties AS p
WHERE p.server_id = $1
AND   p.collection_time <= $2
ORDER BY p.collection_time DESC
LIMIT 1";
            cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
            cmd.Parameters.Add(new DuckDBParameter { Value = windowEndUtc });

            StatementObserver?.Invoke("server_metadata", cmd.CommandText);
            using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken)) return (null, true);

            /* Same rule as LocalDataService.GetServerMetadataForPlanAnalysisAsync: an Azure SQL Database's stored
               physical_memory_mb is the HOST's, so the drill-down's server context carries no RAM figure, and its Hardware row
               names the vCores. */
            int? engineEdition = reader.IsDBNull(6) ? null : Convert.ToInt32(reader.GetValue(6));
            int? vcoreCount = reader.IsDBNull(7) ? null : Convert.ToInt32(reader.GetValue(7));
            int? storedCpuCount = reader.IsDBNull(3) ? null : reader.GetInt32(3);
            long? storedPhysicalMemoryMb = reader.IsDBNull(4) ? null : Convert.ToInt64(reader.GetValue(4));

            return (new PerformanceMonitor.PlanAnalysis.ServerMetadata
            {
                Edition = reader.IsDBNull(0) ? null : reader.GetString(0),
                ProductVersion = reader.IsDBNull(1) ? null : reader.GetString(1),
                ProductLevel = reader.IsDBNull(2) ? null : reader.GetString(2),
                CpuCount = storedCpuCount ?? 0,
                PhysicalMemoryMB = ServerHardwareScope.OwnPhysicalMemoryMb(engineEdition, storedPhysicalMemoryMb) ?? 0L,
                EngineEdition = engineEdition,
                VcoreCount = vcoreCount,
                MaxDop = reader.IsDBNull(5) ? 0 : Convert.ToInt32(Convert.ToDouble(reader.GetValue(5))),
            }, true);
        }
        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, cancellationToken))
        {
            return (null, false);
        }
    }

    /// <summary>
    /// WS4: re-parses the top collected query plans (the same top-10-by-cost set the fact collector
    /// summarized) and attaches the specific missing indexes / plan warnings to a MISSING_INDEX or
    /// PLAN_WARNING finding's drill-down. The fact carries only counts (Fact.Metadata is numeric),
    /// so the strings — CREATE statements, warning messages — are rendered here. Mirrors the
    /// Dashboard SqlServerDrillDownCollector. Best-effort: a read/parse failure leaves no detail.
    /// </summary>
    private async Task CollectPlanAdvisoryDetail(AnalysisFinding finding, AnalysisContext context, HashSet<string> pathKeys)
    {
        try
        {
            var planXmls = new List<string>();

            var plan = await _duckDb.PlanArchiveReadAsync("query_stats", "collection_time", context.TimeRangeStart, context.CancellationToken);
            using (var readLock = _duckDb.AcquireReadLock(context.CancellationToken))
            using (var connection = _duckDb.CreateConnection())
            {
                await connection.OpenAsync(context.CancellationToken);

                using var cmd = connection.CreateCommand();
                cmd.CommandText = DuckDbFactCollector.PlanAdvisorySql;
                cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
                cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeStart });
                cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });

                cmd.CommandText = plan.Apply(cmd.CommandText);
                using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
                while (await reader.ReadAsync(context.CancellationToken))
                {
                    if (!reader.IsDBNull(0))
                        planXmls.Add(SensitiveStatements.Xml(reader.GetString(0))!); // #4348: judged before the analyzer quotes it
                }
            }

            if (planXmls.Count == 0)
                return;

            // #4530: one store read per pass (#11246) so rule 38 can see the server's edition/MAXDOP.
            var metadata = await ServerMetadataOncePerPassAsync(context);
            var details = PlanAdvisoryAggregator.ExtractCancellable(planXmls, App.AnalyzerConfig, metadata, context.CancellationToken);

            if (pathKeys.Contains("MISSING_INDEX") && details.MissingIndexes.Count > 0)
            {
                finding.DrillDown!["missing_indexes"] = details.MissingIndexes
                    .OrderByDescending(i => i.Impact)
                    .Take(5)
                    .Select(i => new
                    {
                        table = $"{i.Schema}.{i.Table}",
                        impact = Math.Round(i.Impact, 1),
                        create_statement = i.CreateStatement
                    })
                    .ToList();
            }

            if (pathKeys.Contains("PLAN_WARNING") && details.Warnings.Count > 0)
            {
                finding.DrillDown!["plan_warnings"] = details.Warnings
                    .OrderByDescending(w => w.Severity)
                    .Take(5)
                    .Select(w => new
                    {
                        type = w.WarningType,
                        severity = w.Severity.ToString(),
                        message = McpHelpers.Truncate(w.Message, 300)
                    })
                    .ToList();
            }
        }
        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, context.CancellationToken))
        {
            // Plan read/parse can fail on malformed XML — skip, the detail is best-effort.
            // An abandonment is NOT swallowed here (#2443).
        }
    }
}
