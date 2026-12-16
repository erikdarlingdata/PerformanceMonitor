using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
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
                read.SetResult(await ReadOnceAsync(context, reads, pairs));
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

    /// <summary>
    /// The pass's read for the pairs its findings name (#11246). An on-demand pass has started the read for its facts' hashes beside the fact
    /// pass (<see cref="StartBadActorReadEarly"/>), and this takes it when it covers every hash a finding names, then reads the whole-history
    /// handles for the findings' own pairs, which the early read left out. A read that failed, or one that missed a hash a finding names, is
    /// replaced by the read the pass always made.
    /// </summary>
    private async Task<BadActorBatchRows?> ReadOnceAsync(AnalysisContext context, PassReads reads, List<(string Hash, string Database)> pairs)
    {
        Task<BadActorBatchRows?>? early;
        lock (reads)
        {
            early = reads.EarlyBadActorRead;
            reads.EarlyBadActorRead = null;
        }

        var rows = early is null ? null : await early;
        if (rows is null || !pairs.All(p => rows.Requested.Contains(p.Hash)))
            return await ReadBadActorBatchAsync(context, pairs);

        if (_planFetcher is not null && pairs.Any(p => rows.HandleFor(p.Hash, p.Database) is null))
        {
            var ct = context.CancellationToken;
            using var readLock = _duckDb.AcquireReadLock(ct);
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync(ct);
            await AddMissingHandlesAsync(connection, context, rows, pairs, ct);
        }

        return rows;
    }

    /// <summary>
    /// Starts the pass's bad actor read for the hashes of its BAD_ACTOR facts (#11246), beside the fact families still running, so the drill-down
    /// finds it done. Only an on-demand pass calls it. The read runs on a pool thread of its own, since the store's read lock belongs to the thread
    /// that took it. It ends with the pass's token or with <see cref="EndBadActorReadEarlyAsync"/>, never faults, and answers null when it fails,
    /// which sends the drill-down to the read it always made. Findings can name fewer hashes than the facts (the severity gate), and each hash's
    /// rows are its own, so the extra hashes change no finding's answer.
    /// </summary>
    internal void StartBadActorReadEarly(AnalysisContext context, IReadOnlyList<(string Hash, string Database)> facts)
    {
        var pairs = facts.Where(p => p.Hash.Length > 0).Distinct().ToList();
        if (pairs.Count == 0) return;
        var reads = s_passReads.GetOrCreateValue(context);
        var cancel = CancellationTokenSource.CreateLinkedTokenSource(context.CancellationToken);
        var token = cancel.Token;
        var task = Task.Run<BadActorBatchRows?>(async () =>
        {
            try
            {
                return await ReadBadActorBatchAsync(context, pairs, token, deferMissing: true);
            }
            catch (Exception ex)
            {
                if (!token.IsCancellationRequested)
                    AppLogger.Warn("DrillDownCollector", $"The early bad actor batch read failed ({ex.GetType().Name}: {ex.Message}); the drill-down reads it again");
                return null;
            }
        });
        CancellationTokenSource? previous;
        lock (reads)
        {
            previous = reads.EarlyBadActorCancel;
            reads.EarlyBadActorCancel = cancel;
            reads.EarlyBadActorRead = task;
        }

        /* A context reused for a second pass cancels the first pass's read, which ends on its own and never faults. */
        previous?.Cancel();
        previous?.Dispose();
    }

    /// <summary>Ends the early bad actor read of this pass when the drill-down did not take it, and waits for it, so no read is left running when the pass ends (#11246).</summary>
    internal async Task EndBadActorReadEarlyAsync(AnalysisContext context)
    {
        if (!s_passReads.TryGetValue(context, out var reads)) return;
        CancellationTokenSource? cancel;
        Task<BadActorBatchRows?>? read;
        lock (reads)
        {
            cancel = reads.EarlyBadActorCancel;
            read = reads.EarlyBadActorRead;
            reads.EarlyBadActorCancel = null;
            reads.EarlyBadActorRead = null;
        }

        if (cancel is null) return;
        try
        {
            if (read is not null)
            {
                cancel.Cancel();
                await read;
            }
        }
        finally
        {
            cancel.Dispose();
        }
    }

    /// <summary>
    /// <paramref name="token"/> ends the read in place of the pass's own token (#11246: the early read is also ended when the pass leaves without a
    /// drill-down). <paramref name="deferMissing"/> leaves out the last step, the whole-history handle lookup for the pairs with no handle in the
    /// window: the early read covers every fact's hash, and only the hashes a finding names may widen to the whole history, so the drill-down runs
    /// <see cref="AddMissingHandlesAsync"/> for its own pairs. Every other step reads each hash on its own, so a hash's rows do not depend on the
    /// other hashes in the list.
    /// </summary>
    internal async Task<BadActorBatchRows> ReadBadActorBatchAsync(
        AnalysisContext context, List<(string Hash, string Database)> pairs, System.Threading.CancellationToken? token = null, bool deferMissing = false)
    {
        var ct = token ?? context.CancellationToken;
        var hashes = pairs.Select(p => p.Hash).Distinct(StringComparer.Ordinal).ToList();
        var rows = new BadActorBatchRows();
        foreach (var hash in hashes) rows.Requested.Add(hash);
        var hashList = BadActorBatchSql.HashList(hashes);

        /* #11246: every row the read keeps is at or after the window start, so it opens only the archive files that can hold one. */
        var plan = await _duckDb.PlanArchiveReadAsync(ct, new ArchiveWindow("query_stats", "collection_time", context.TimeRangeStart, PruneFiles: true));
        using var readLock = _duckDb.AcquireReadLock(ct);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(ct);

        /* #11246 pass 1: the figures and the times of the rows whose strings are wanted, from the numeric columns. Pass 2 reads the text and the
           handle at those times alone, so the string columns of every other row of the kept files are never decoded. A handle read to find
           the newest row with one reaches the string column only for a pair whose newest rows have none. */
        var textAt = new List<(string? Database, string Hash, DateTime At, object?[] Row)>();
        var handleAt = new List<(string? Database, string Hash, DateTime At)>();
        var unresolved = new HashSet<(string? Database, string Hash)>();
        using (var cmd = connection.CreateCommand())
        {
            cmd.CommandText = plan.Apply(BadActorBatchSql.DetailAndHandleTimes(hashList), context.TimeRangeStart);
            cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
            cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeStart });
            cmd.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });
            StatementObserver?.Invoke("bad_actor_query", cmd.CommandText);
            using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                var database = reader.IsDBNull(0) ? null : reader.GetString(0);
                var hash = reader.GetString(1);
                if (reader.GetBoolean(16))
                {
                    var row = BadActorBatchRows.DetailColumns(reader);
                    rows.Detail.Add(row);
                    textAt.Add((database, hash, reader.GetDateTime(14), row));
                }

                if (!reader.IsDBNull(15))
                    handleAt.Add((database, hash, reader.GetDateTime(15)));
            }
        }

        if (textAt.Count > 0 || handleAt.Count > 0)
        {
            var atRows = new Dictionary<(string? Database, string Hash, DateTime At), List<(string? Handle, int? Start, int? End, string? Text)>>();
            using (var cmd = connection.CreateCommand())
            {
                cmd.CommandText = plan.Apply(
                    BadActorBatchSql.TextAndHandlesAt(hashList, textAt.Select(t => t.At).Concat(handleAt.Select(h => h.At))), context.TimeRangeStart);
                cmd.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
                StatementObserver?.Invoke("bad_actor_text", cmd.CommandText);
                using var reader = await cmd.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    var key = (reader.IsDBNull(0) ? null : reader.GetString(0), reader.GetString(1), reader.GetDateTime(2));
                    var hasOffsets = !reader.IsDBNull(4) && !reader.IsDBNull(5);
                    if (!atRows.TryGetValue(key, out var list))
                        atRows[key] = list = [];
                    list.Add((reader.IsDBNull(3) ? null : reader.GetString(3),
                        hasOffsets ? Convert.ToInt32(reader.GetValue(4)) : null, hasOffsets ? Convert.ToInt32(reader.GetValue(5)) : null,
                        reader.IsDBNull(6) ? null : reader.GetString(6)));
                }
            }

            /* The text is the greatest among the rows at the pair's newest in-window time. */
            foreach (var (database, hash, at, row) in textAt)
            {
                if (!atRows.TryGetValue((database, hash, at), out var list)) continue;
                string? best = null;
                foreach (var candidate in list)
                    if (candidate.Text is not null && (best is null || BadActorBatchSql.CompareCodePoints(candidate.Text, best) > 0)) best = candidate.Text;
                row[2] = best;
            }

            /* The handle row is the first of the pair's rows at its newest time in the order the single statement ranks them: the smaller handle,
               then the smaller start offset, a NULL last. When none of those rows has a handle, the pair's newest handle row is an older one, which
               the next read finds for those pairs alone. */
            foreach (var (database, hash, at) in handleAt)
            {
                (string? Handle, int? Start, int? End, string? Text)? best = null;
                if (atRows.TryGetValue((database, hash, at), out var list))
                {
                    foreach (var candidate in list)
                    {
                        if (!BadActorBatchSql.HasHandle(candidate.Handle)) continue;
                        if (best is null || BadActorBatchSql.CompareHandleRows(candidate.Handle!, candidate.Start, best.Value.Handle!, best.Value.Start) < 0) best = candidate;
                    }
                }

                if (best is { } pick)
                    rows.Handles.Add(new BatchHandle(database, hash, pick.Handle!, pick.Start, pick.End, at));
                else
                    unresolved.Add((database, hash));
            }
        }

        if (unresolved.Count > 0)
        {
            /* #11246: the pairs whose newest rows carry no handle read the older rows' handles, the one statement that decodes the handle column. */
            using var older = connection.CreateCommand();
            older.CommandText = plan.Apply(BadActorBatchSql.Handles(BadActorBatchSql.HashList(unresolved.Select(u => u.Hash)), windowed: true), context.TimeRangeStart);
            older.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
            older.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeStart });
            StatementObserver?.Invoke("bad_actor_handles", older.CommandText);
            using var olderReader = await older.ExecuteReaderAsync(ct);
            while (await olderReader.ReadAsync(ct))
            {
                var handle = BadActorBatchRows.ReadHandle(olderReader, 0);
                if (unresolved.Contains((handle.Database, handle.Hash))) rows.Handles.Add(handle);
            }
        }

        /* A hash with no handle row in the window (every row there has none, or it has no row there) is looked up over the whole history, as the
           per-hash lookup does, for all such hashes in one read. Only a pass that fetches plans needs a handle. */
        if (!deferMissing)
            await AddMissingHandlesAsync(connection, context, rows, pairs, ct);
        return rows;
    }

    /// <summary>The whole-history handle lookup of <see cref="ReadBadActorBatchAsync"/> for the <paramref name="pairs"/> that have no handle in <paramref name="rows"/>.</summary>
    private async Task AddMissingHandlesAsync(
        DuckDBConnection connection, AnalysisContext context, BadActorBatchRows rows, List<(string Hash, string Database)> pairs, System.Threading.CancellationToken ct)
    {
        if (_planFetcher is null) return;
        var missing = pairs.Where(p => rows.HandleFor(p.Hash, p.Database) is null).Select(p => p.Hash).Distinct(StringComparer.Ordinal).ToList();
        if (missing.Count == 0) return;

        using var wide = connection.CreateCommand();
        wide.CommandText = BadActorBatchSql.Handles(BadActorBatchSql.HashList(missing), windowed: false);
        wide.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
        StatementObserver?.Invoke("plan_handle_lookup", wide.CommandText);
        using var wideReader = await wide.ExecuteReaderAsync(ct);
        while (await wideReader.ReadAsync(ct))
            rows.Handles.Add(BadActorBatchRows.ReadHandle(wideReader, 0));
    }
}
