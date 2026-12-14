using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Analysis;

public partial class DrillDownCollector
{
    /// <summary>The prefix of a bad actor's fact key: the query hash follows it.</summary>
    private const string BadActorKeyPrefix = "BAD_ACTOR_";

    /// <summary>
    /// Tells the pass which hashes its bad actor findings read, before any of them reads, so the first one to ask reads them all (#11246).
    /// A finding enriches (its detail read) from <see cref="Severity"/> 0.5 up, the gate every expensive enricher shares.
    /// </summary>
    private static void RegisterBadActors(List<AnalysisFinding> findings, AnalysisContext context)
    {
        var pairs = findings
            .Where(f => f.Severity >= 0.5 && f.RootFactKey.StartsWith(BadActorKeyPrefix, StringComparison.OrdinalIgnoreCase))
            .Select(f => (Hash: f.RootFactKey.Replace(BadActorKeyPrefix, ""), Database: f.DatabaseName ?? ""))
            .Where(p => p.Hash.Length > 0)
            .Distinct()
            .ToList();
        var reads = s_passReads.GetOrCreateValue(context);
        lock (reads)
        {
            /* A pass reads the store as of its own start: a context reused for a second pass does not answer it from the first's read. */
            reads.BadActors = pairs.Count > 0 ? pairs : null;
            reads.BadActorRead = null;
        }
    }

    /// <summary>
    /// What one scan of the window's query statistics says about every bad actor of the pass (#11246): each hash's detail rows (the shared
    /// <see cref="DrillDownSql.BadActorDetail"/> aggregates, a row per database) and its newest plan handle row per database, with the history
    /// read once for the hashes that have none in the window. Each of the pass's bad actors read the window once for its detail and once
    /// for its handle, so the cost grew with their number. Findings run beside each other: the first to ask reads, the others await the
    /// same read. Null when the pass registered no hashes or the read failed, and a finding then reads for itself as it always did.
    /// An abandonment ends every finding's await alike.
    /// </summary>
    private async Task<BadActorBatchRows?> BadActorBatchOncePerPassAsync(AnalysisContext context)
    {
        var reads = s_passReads.GetOrCreateValue(context);
        TaskCompletionSource<BadActorBatchRows?> read;
        bool owner;
        List<(string Hash, string Database)>? pairs;
        lock (reads)
        {
            pairs = reads.BadActors;
            if (pairs is null) return null;
            owner = reads.BadActorRead is null;
            if (owner)
                reads.BadActorRead = new(TaskCreationOptions.RunContinuationsAsynchronously);
            read = reads.BadActorRead!;
        }

        if (owner)
        {
            try
            {
                read.SetResult(await ReadBadActorBatchAsync(context, pairs));
            }
            catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, context.CancellationToken))
            {
                AppLogger.Warn("DrillDownCollector", $"The bad actor batch read failed ({ex.GetType().Name}: {ex.Message}); each bad actor reads for itself");
                read.SetResult(null);
            }
            catch (Exception ex)
            {
                read.SetException(ex);
                throw;
            }
        }

        return await read.Task;
    }

    private async Task<BadActorBatchRows> ReadBadActorBatchAsync(AnalysisContext context, List<(string Hash, string Database)> pairs)
    {
        var hashes = pairs.Select(p => p.Hash).Distinct(StringComparer.Ordinal).ToList();
        var rows = new BadActorBatchRows();
        foreach (var hash in hashes) rows.Requested.Add(hash);
        var hashList = BadActorBatchSql.HashList(hashes);

        /* #11246: every row the read keeps is at or after the window start, so it opens only the archive files that can hold one. */
        var plan = await _duckDb.PlanArchiveReadAsync(context.CancellationToken, new ArchiveWindow("query_stats", "collection_time", context.TimeRangeStart, PruneFiles: true));
        using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(context.CancellationToken);

        using (var cmd = connection.CreateCommand())
        {
            cmd.CommandText = plan.Apply(BadActorBatchSql.DetailWithHandles(hashList), context.TimeRangeStart);
            cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
            cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeStart });
            cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });
            StatementObserver?.Invoke("bad_actor_query", cmd.CommandText);
            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            while (await reader.ReadAsync(context.CancellationToken))
            {
                if (reader.GetBoolean(18))
                    rows.Detail.Add(BadActorBatchRows.DetailColumns(reader));
                if (!reader.IsDBNull(14))
                {
                    var hasOffsets = !reader.IsDBNull(15) && !reader.IsDBNull(16);
                    rows.Handles.Add(new BatchHandle(
                        reader.IsDBNull(0) ? null : reader.GetString(0), reader.GetString(1), reader.GetString(14),
                        hasOffsets ? Convert.ToInt32(reader.GetValue(15)) : null, hasOffsets ? Convert.ToInt32(reader.GetValue(16)) : null,
                        reader.GetDateTime(17)));
                }
            }
        }

        /* A hash with no handle row in the window (every row there has none, or it has no row there) is looked up over the whole history, as the
           per-hash lookup does, for all such hashes in one read. Only a pass that fetches plans needs a handle. */
        if (_planFetcher is null) return rows;
        var missing = pairs.Where(p => rows.HandleFor(p.Hash, p.Database) is null).Select(p => p.Hash).Distinct(StringComparer.Ordinal).ToList();
        if (missing.Count == 0) return rows;

        using var wide = connection.CreateCommand();
        wide.CommandText = BadActorBatchSql.Handles(BadActorBatchSql.HashList(missing), windowed: false);
        wide.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
        StatementObserver?.Invoke("plan_handle_lookup", wide.CommandText);
        using var wideReader = await wide.ExecuteReaderAsync(context.CancellationToken);
        while (await wideReader.ReadAsync(context.CancellationToken))
            rows.Handles.Add(BadActorBatchRows.ReadHandle(wideReader, 0));
        return rows;
    }
}
