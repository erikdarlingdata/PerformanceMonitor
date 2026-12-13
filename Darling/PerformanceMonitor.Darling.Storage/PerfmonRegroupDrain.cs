/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>Why a drain run ended (#5574); tests assert it, so "nothing ran" can be told apart from "could not run".</summary>
internal enum PerfmonRegroupRunEnd
{
    /// <summary>The catalog was read and no chunk in the reach has the old grouping (converged).</summary>
    NothingLeft,

    /// <summary>The gate was closed (the hypertable still has the old grouping, or TimescaleDB cannot change settings).</summary>
    Blocked,

    /// <summary>The catalog could not be read.</summary>
    ReadFailed,

    /// <summary>Three chunks in a row failed.</summary>
    FailureLimit,

    /// <summary>Every chunk left was skipped (busy, failed, gone, timed out, under the free-disk bar, or already re-grouped by this process).</summary>
    AllSkipped,
}

/// <summary>One run's chunks re-grouped and the reason it ended.</summary>
internal readonly record struct PerfmonRegroupRunResult(int Done, PerfmonRegroupRunEnd End);

/// <summary>What a read of the store volume's free space answered (#11404).</summary>
public enum StoreFreeSpaceState
{
    /// <summary>The volume's free space cannot be read here (a remote store, an unreadable drive, or no reader at all).</summary>
    Unreadable,

    /// <summary>The service has not yet run the pass that tells it where the store's volume is, so there is nothing to read yet.</summary>
    NotYetKnown,

    /// <summary>The free space was read; <see cref="StoreFreeSpace.FreeBytes"/> holds it.</summary>
    Bytes,
}

/// <summary>The store volume's free space as the query_stats recompress reads it (#11404): not known yet, unreadable, or a byte count.</summary>
public readonly record struct StoreFreeSpace(StoreFreeSpaceState State, long FreeBytes)
{
    /// <summary>Free space that no reader has been told how to find yet (the service has not run its first fleet pass).</summary>
    public static StoreFreeSpace NotYetKnown => new(StoreFreeSpaceState.NotYetKnown, 0);

    /// <summary>Free space that cannot be read.</summary>
    public static StoreFreeSpace Unreadable => new(StoreFreeSpaceState.Unreadable, 0);

    /// <summary>A read of the volume: <paramref name="freeBytes"/> bytes, or <see cref="Unreadable"/> when it is <c>null</c>.</summary>
    public static StoreFreeSpace FromBytes(long? freeBytes) => freeBytes is { } bytes ? new(StoreFreeSpaceState.Bytes, bytes) : Unreadable;
}

/// <summary>
/// (#10007) The same loop also recompresses the chunks of an aggregate whose compression order was changed (V279, V294, V324, an
/// <c>applied</c> row in <c>collect.aggregate_compression_order_history</c>) that were compressed before the change and so keep their old
/// order, in the hypertable's current settings, within <see cref="TimescaleSupport.AggregateRecompressReachDays"/> (less
/// <see cref="TimescaleSupport.AggregateRecompressRetentionMarginDays"/> days under the aggregate's retention), and only for an aggregate that has a compression
/// policy job (a chunk left uncompressed by a failed compress half is that policy's to compress). It runs after the perfmon job on the same connection, with its own gate, candidate read and warn-once flags
/// (a private <c>Job</c>), and the same pause, busy-lock handling and failure limit; the text below describes the perfmon job and holds for it.
///
/// The background loop that re-groups the perfmon_stats chunks compressed by <c>server_id</c> alone (#5574), one chunk at
/// a time, newest first, inside the reach: 30 days (<see cref="TimescaleSupport.PerfmonRegroupReachDays"/>), or one day less
/// than the perfmon retention when that is shorter (a chunk retention is about to drop is not worth a rewrite).
///
/// <para><b>Why a loop of its own, not a step of the hourly pass.</b> The first version re-grouped for at most two minutes
/// of each hourly pass. A large store's chunk (13.1 M rows measured, about 14 M per day on the biggest) takes minutes
/// to rewrite, so two minutes an hour reached one chunk an hour and the 30-day reach took more than a day of hourly
/// passes. The hourly pass now only calls <see cref="StartIfIdle"/>, which does no database work and returns at once; the
/// rewrite runs here, on its own connection, so the pass (and the collection sweep that awaits it) never waits for a chunk.</para>
///
/// <para><b>One chunk, then a pause as long as the chunk took</b> (never under <see cref="TimescaleSupport.PerfmonRegroupMinPause"/>),
/// so the store spends at most half its time on the rewrite. Every outcome pauses, a busy lock included: a lock lost at the
/// END of a decompress (the final ACCESS EXCLUSIVE) throws away the whole rewrite, and the pause is the time that cost, not
/// the floor. Thirty chunks of about 3 minutes finish in about three hours, which is "hours, not days" without loading the
/// store: the reads and the collectors share the disk with it.</para>
///
/// <para><b>It stops by itself.</b> When no chunk is left it ends after two catalog reads (Debug); the next hourly pass
/// starts it again for the price of those two reads on a new connection. It also ends on three failed chunks in a row
/// (<see cref="TimescaleSupport.PerfmonRegroupFailureLimit"/>), and when every chunk left was skipped this run (a skipped chunk
/// is not tried again until the next hourly start, so one busy chunk cannot pin the loop). It stops within a statement of
/// the service stopping: the chunk in progress is cancelled and rolls back, or, when only the compress half was cancelled,
/// is left uncompressed for the compression policy to compress with the new grouping.</para>
///
/// <para><b>What it remembers for the life of the process</b> (the drain object lives as long as the service): the chunks it
/// re-grouped, so a chunk that still reads as a candidate afterwards (a TimescaleDB release that spells the setting
/// differently) is skipped with one Warning instead of rewritten forever; the chunks whose decompress was cancelled, by the statement cap
/// (<see cref="TimescaleSupport.PerfmonRegroupStatementTimeoutSeconds"/>) or by the server (a <c>statement_timeout</c> shorter
/// than the cap, or a cancel), which would be cancelled again every hour (the log line says which and how long it ran); and that a failed
/// catalog read has been reported once at Warning.</para>
///
/// <para><b>Chunks it left uncompressed (#10046).</b> A chunk whose compress half found its lock busy on every try is left uncompressed for the
/// compression policy, which compresses the daily aggregates once a day. The decompress writes a marker for the chunk in the same transaction
/// (<see cref="TimescaleSupport.RegroupPerfmonChunkAsync"/>) and the compress deletes it, so a marker means "the drain decompressed this chunk and has not compressed it
/// again". At the start of each job's run (a closed gate skips it, and a converged store still gets it), and between chunks for the chunks the run itself left,
/// the drain tries the compress half once more for each chunk that has a marker and is still uncompressed. The chunks come from one catalog read per job per start
/// (<see cref="TimescaleSupport.ReadLeftUncompressedChunksAsync"/>), so a chunk left by an earlier process or by a cancelled compress half is covered, and a chunk the
/// drain never decompressed (one an operator decompressed, or one the policy has not reached yet) is never touched. A chunk still busy waits for the next start, counts
/// toward neither the failure limit nor the lost-rewrite limit, and does not stop the run. A chunk whose compression fails, or runs into the statement cap, is
/// left to the compression policy while the process lives, as a decompress that was cancelled is. These compressions keep the drain's pace: each one that
/// ran owes the store a pause as long as it took (at least the minimum pause), waited before the next compress or the next rewrite, and the pause the perfmon
/// job owes at its end is waited before the aggregate job's first compress.</para>
///
/// <para>Gated exactly as the first version was: <see cref="TimescaleSupport.PerfmonRegroupBlockedReason"/> is asked
/// before every chunk (the hypertable must already carry the new grouping, TimescaleDB must be able to change settings
/// with compressed chunks, and the per-chunk settings view must exist), and the caller starts it only on a store with
/// TimescaleDB and only on the hourly pass, never on the start path.</para>
/// </summary>
public sealed class PerfmonRegroupDrain
{
    /// <summary>A busy lock that lost at least this much work is worth an Information line of its own (a lock lost at the
    /// start of a decompress costs the 3 s lock wait; anything near this was lost after a rewrite).</summary>
    internal static readonly TimeSpan DefaultLostWorkThreshold = TimeSpan.FromSeconds(10);

    private readonly Func<CancellationToken, ValueTask<NpgsqlConnection>> _openConnection;
    private readonly ILogger? _logger;
    private readonly int _reachDays;
    private readonly TimeSpan _minPause;
    private readonly Func<TimeSpan, CancellationToken, Task> _delay;
    private readonly int _statementTimeoutSeconds;
    private readonly Job _perfmonJob;
    private readonly Job _aggregateJob;
    private readonly Job _fileIoJob;
    private readonly Job _queryStatsJob;
    private readonly Func<StoreFreeSpace>? _readStoreFreeSpace;
    private readonly TimeSpan _lostWorkThreshold;
    private readonly string? _lockTimeoutOverride;
    private readonly object _gate = new();
    private readonly HashSet<string> _regrouped = new(StringComparer.Ordinal);
    private readonly HashSet<string> _gaveUp = new(StringComparer.Ordinal);
    private readonly HashSet<string> _extraTryFailed = new(StringComparer.Ordinal);
    private readonly Func<string, Task>? _afterDecompress;
    private readonly TimeSpan? _compressRetryDelay;
    private readonly Dictionary<string, int> _lostRewrites = new(StringComparer.Ordinal);
    private string _activeLabel;
    private Task? _running;

    /// <param name="openConnection">Opens a store connection; the drain owns and disposes what it gets, one per run.</param>
    /// <param name="logger">Where the per-chunk and per-run lines go.</param>
    /// <param name="readStoreFreeSpace">The free space of the volume that holds the store's data (#11404): its bytes, <see cref="StoreFreeSpace.Unreadable"/> for a volume that cannot
    /// be read (a remote store), or <see cref="StoreFreeSpace.NotYetKnown"/> before the service knows where the volume is. Without a delegate, or when it answers anything but bytes,
    /// no query_stats chunk is recompressed.</param>
    public PerfmonRegroupDrain(
        Func<CancellationToken, ValueTask<NpgsqlConnection>> openConnection, ILogger? logger, Func<StoreFreeSpace>? readStoreFreeSpace = null)
        : this(openConnection, logger, TimescaleSupport.PerfmonRegroupReachDays, TimescaleSupport.PerfmonRegroupMinPause, Task.Delay, readStoreFreeSpace: readStoreFreeSpace)
    {
    }

    /// <summary>The test seam: the reach, the pause floor, the wait itself (a test records the pauses it is asked for
    /// instead of sleeping them), the statement cap in seconds, and (#5667) a lock timeout other than the hourly pass's 3 s, for
    /// a test that needs the statement cap to be the only timeout that can fire on a held chunk, and (#10007) a hook that runs after a chunk's decompress committed
    /// with the chunk's name, and a shorter wait between the compress tries, for a test that holds the chunk only through the compress half. Production passes none.</summary>
    internal PerfmonRegroupDrain(
        Func<CancellationToken, ValueTask<NpgsqlConnection>> openConnection,
        ILogger? logger,
        int reachDays,
        TimeSpan minPause,
        Func<TimeSpan, CancellationToken, Task> delay,
        int statementTimeoutSeconds = TimescaleSupport.PerfmonRegroupStatementTimeoutSeconds,
        Func<NpgsqlConnection, ILogger?, int, CancellationToken, Task<TimescaleSupport.PerfmonRegroupRead>>? readCandidates = null,
        TimeSpan? lostWorkThreshold = null,
        string? lockTimeoutOverride = null,
        Func<NpgsqlConnection, ILogger?, int, CancellationToken, Task<TimescaleSupport.PerfmonRegroupRead>>? readAggregateCandidates = null,
        Func<string, Task>? afterDecompress = null,
        TimeSpan? compressRetryDelay = null,
        Func<NpgsqlConnection, ILogger?, int, CancellationToken, Task<TimescaleSupport.PerfmonRegroupRead>>? readFileIoCandidates = null,
        Func<NpgsqlConnection, ILogger?, int, CancellationToken, Task<TimescaleSupport.PerfmonRegroupRead>>? readQueryStatsCandidates = null,
        Func<StoreFreeSpace>? readStoreFreeSpace = null)
    {
        _readStoreFreeSpace = readStoreFreeSpace;
        _afterDecompress = afterDecompress;
        _compressRetryDelay = compressRetryDelay;
        _lockTimeoutOverride = lockTimeoutOverride;
        _activeLabel = "perfmon_stats";
        _perfmonJob = new Job(
            "perfmon_stats", TimescaleSupport.PerfmonStatsSegmentBy, false,
            EffectiveReachDaysAsync, readCandidates ?? TimescaleSupport.ReadPerfmonRegroupCandidatesAsync);
        /* #11222: file_io_stats's chunks compressed by server_id alone are rewritten by database too, in the same reach as perfmon_stats. */
        _fileIoJob = new Job(
            "file_io_stats", TimescaleSupport.FileIoStatsSegmentBy, false,
            (_, _) => Task.FromResult(_reachDays), readFileIoCandidates ?? TimescaleSupport.ReadFileIoRegroupCandidatesAsync);
        /* #11404: query_stats's chunks compressed in the default order are rewritten in query_hash order. Its reach is the raw tier's retention less a margin, so a chunk the
           raw purge is about to drop is not rewritten, and each chunk first passes the free-disk bar. */
        _queryStatsJob = new Job(
            "query_stats", TimescaleSupport.QueryStatsOrderBy, false,
            (_, _) => Task.FromResult(Math.Min(_reachDays, TimescaleSupport.QueryStatsRegroupReachDays)),
            readQueryStatsCandidates ?? TimescaleSupport.ReadQueryStatsRegroupCandidatesAsync, freeDiskGuard: true);
        _aggregateJob = new Job(
            "aggregate", "the hypertable's compression settings", true,
            (_, _) => Task.FromResult(TimescaleSupport.AggregateRecompressReachDays), readAggregateCandidates ?? TimescaleSupport.ReadAggregateRecompressCandidatesAsync);
        _lostWorkThreshold = lostWorkThreshold ?? DefaultLostWorkThreshold;
        _openConnection = openConnection ?? throw new ArgumentNullException(nameof(openConnection));
        _logger = logger;
        _reachDays = reachDays;
        _minPause = minPause;
        _delay = delay ?? throw new ArgumentNullException(nameof(delay));
        _statementTimeoutSeconds = statementTimeoutSeconds;
    }

    /// <summary>The run in flight (or the last one), so shutdown can wait for it. It never faults.</summary>
    public Task? Completion
    {
        get
        {
            lock (_gate)
            {
                return _running;
            }
        }
    }

    /// <summary>
    /// Starts a run unless one is in flight; returns whether it started one. No database work happens on the caller's
    /// thread: the first thing the run does is open its own connection and read the catalog, so the hourly pass pays
    /// nothing for a converged store.
    /// </summary>
    public bool StartIfIdle(CancellationToken stoppingToken)
    {
        lock (_gate)
        {
            if (_running is { IsCompleted: false })
            {
                return false;
            }

            _running = Task.Run(() => RunGuardedAsync(stoppingToken), CancellationToken.None);
            return true;
        }
    }

    private async Task RunGuardedAsync(CancellationToken stoppingToken)
    {
        try
        {
            await RunAllAsync(stoppingToken);
        }
        catch (OperationCanceledException)
        {
            /* The service is stopping; the chunk in flight rolled back or was left for the compression policy. */
        }
        catch (Exception ex)
        {
            _logger?.LogWarning(
                "TimescaleDB: the {Label} re-group stopped on an error and starts again at the next hourly check (#5574, #10007): {Message}",
                _activeLabel, ex.Message);
        }
    }

    /// <summary>
    /// One run: re-groups chunks, newest first, until none is left, the failure limit is reached, every chunk left was
    /// skipped, or <paramref name="cancellationToken"/> is cancelled (which throws). Returns the chunks re-grouped.
    /// </summary>
    internal async Task<int> RunAsync(CancellationToken cancellationToken) => (await RunDetailedAsync(cancellationToken)).Done;

    /// <summary><see cref="RunAsync"/> with the reason the run ended, so a test can tell "nothing left" from "could not run".</summary>
    internal async Task<PerfmonRegroupRunResult> RunDetailedAsync(CancellationToken cancellationToken)
    {
        await using var connection = await _openConnection(cancellationToken);
        return (await RunJobAsync(connection, _perfmonJob, TimeSpan.Zero, cancellationToken)).Result;
    }

    /// <summary>The aggregate recompress job alone (#10007), on its own connection, so a test can tell its end from the perfmon job's.</summary>
    internal async Task<PerfmonRegroupRunResult> RunAggregatesDetailedAsync(CancellationToken cancellationToken)
    {
        await using var connection = await _openConnection(cancellationToken);
        return (await RunJobAsync(connection, _aggregateJob, TimeSpan.Zero, cancellationToken)).Result;
    }

    /// <summary>The file_io_stats job alone (#11222), on its own connection.</summary>
    internal async Task<PerfmonRegroupRunResult> RunFileIoDetailedAsync(CancellationToken cancellationToken)
    {
        await using var connection = await _openConnection(cancellationToken);
        return (await RunJobAsync(connection, _fileIoJob, TimeSpan.Zero, cancellationToken)).Result;
    }

    /// <summary>The query_stats job alone (#11404), on its own connection.</summary>
    internal async Task<PerfmonRegroupRunResult> RunQueryStatsDetailedAsync(CancellationToken cancellationToken)
    {
        await using var connection = await _openConnection(cancellationToken);
        return (await RunJobAsync(connection, _queryStatsJob, TimeSpan.Zero, cancellationToken)).Result;
    }

    /// <summary>What the hourly start runs (#10007): the perfmon job, then the aggregate job on the same connection. Three failed
    /// perfmon chunks in a row skip the aggregate job (the condition that failed them, a full disk or a missing privilege, fails its chunks too).</summary>
    internal async Task<int> RunAllAsync(CancellationToken cancellationToken)
    {
        await using var connection = await _openConnection(cancellationToken);
        var perfmon = await RunJobAsync(connection, _perfmonJob, TimeSpan.Zero, cancellationToken);
        if (perfmon.Result.End == PerfmonRegroupRunEnd.FailureLimit)
        {
            _logger?.LogInformation(
                "TimescaleDB: the {Label} re-group stopped on {Limit} failed chunks in a row, so the {Aggregate} recompress does not run this time; the next hourly check tries both again (#10007)",
                _perfmonJob.Label, TimescaleSupport.PerfmonRegroupFailureLimit, _aggregateJob.Label);
            return perfmon.Result.Done;
        }

        /* #11222: the file_io_stats job runs after perfmon_stats, with the same carried pause and the same stop on a failed run (the same condition fails its chunks too). */
        var fileIo = await RunJobAsync(connection, _fileIoJob, perfmon.OwedPause, cancellationToken);
        if (fileIo.Result.End == PerfmonRegroupRunEnd.FailureLimit)
        {
            _logger?.LogInformation(
                "TimescaleDB: the {Label} re-group stopped on {Limit} failed chunks in a row, so the {Aggregate} recompress does not run this time; the next hourly check tries both again (#11222)",
                _fileIoJob.Label, TimescaleSupport.PerfmonRegroupFailureLimit, _aggregateJob.Label);
            return perfmon.Result.Done + fileIo.Result.Done;
        }

        /* #11404: the query_stats job runs after file_io_stats, serially on the same connection, with the same carried pause and the same stop on a failed run. */
        var queryStats = await RunJobAsync(connection, _queryStatsJob, fileIo.OwedPause, cancellationToken);
        if (queryStats.Result.End == PerfmonRegroupRunEnd.FailureLimit)
        {
            _logger?.LogInformation(
                "TimescaleDB: the {Label} re-group stopped on {Limit} failed chunks in a row, so the {Aggregate} recompress does not run this time; the next hourly check tries both again (#11404)",
                _queryStatsJob.Label, TimescaleSupport.PerfmonRegroupFailureLimit, _aggregateJob.Label);
            return perfmon.Result.Done + fileIo.Result.Done + queryStats.Result.Done;
        }

        /* The pause the last chunk owes is carried to the first aggregate chunk: the store was just as busy as after any other chunk. */
        var aggregates = await RunJobAsync(connection, _aggregateJob, queryStats.OwedPause, cancellationToken);
        return perfmon.Result.Done + fileIo.Result.Done + queryStats.Result.Done + aggregates.Result.Done;
    }

    private async Task<(PerfmonRegroupRunResult Result, TimeSpan OwedPause)> RunJobAsync(
        NpgsqlConnection connection, Job job, TimeSpan owedPause, CancellationToken cancellationToken)
    {
        _activeLabel = job.Label;
        var reach = await job.ResolveReachAsync(connection, cancellationToken);
        var skipped = new HashSet<string>(StringComparer.Ordinal);
        var freeDiskSkipped = 0;
        var run = Stopwatch.StartNew();
        var done = 0;
        var failuresInARow = 0;
        var left = 0;
        var end = PerfmonRegroupRunEnd.NothingLeft;
        var started = false;
        var swept = false;
        var leftThisRun = new List<TimescaleSupport.LeftUncompressedChunk>();

        while (true)
        {
            if (leftThisRun.Count > 0)
            {
                /* #10046: between chunks, the chunks this run left uncompressed get their one more try. The pause the last rewrite owes is waited before
                   the first compress, and the catalog is read after it. A chunk compressed here ends the rewrite that left it, so it clears the
                   failure that rewrite counted, as a rewrite that compressed does. */
                var retry = leftThisRun.ToArray();
                leftThisRun.Clear();
                var retried = await CompressLeftUncompressedAsync(connection, retry, owedPause, cancellationToken);
                owedPause = retried.OwedPause;
                if (retried.Compressed > 0)
                {
                    failuresInARow = 0;
                }
            }

            var read = await job.ReadCandidates(connection, _logger, reach, cancellationToken);
            LogLeftOutAggregates(job, read);
            if (!swept && read.Status == TimescaleSupport.PerfmonRegroupReadStatus.Candidates)
            {
                /* #10046: the chunks an earlier re-group decompressed and left uncompressed (the ones with a marker) get one more try per start, before
                   any rewrite and also when no chunk has the old grouping any more. A closed gate (the hypertable not yet on the wanted settings) skips it:
                   a compress now would write the old settings again. The pause the perfmon job owes (carried in) is waited before the first compress. */
                swept = true;
                owedPause = (await CompressLeftUncompressedAsync(
                    connection, await TimescaleSupport.ReadLeftUncompressedChunksAsync(connection, _logger, job.Aggregates, cancellationToken), owedPause, cancellationToken)).OwedPause;
            }

            var next = Next(job, read, skipped, out end, out left);
            if (next is null)
            {
                break;
            }

            if (owedPause > TimeSpan.Zero)
            {
                /* The wait is spent only when there is more to do (nothing waits after the last chunk), and the catalog
                   is read again after it: the policy or a restart may have re-grouped the chunk meanwhile. */
                await _delay(owedPause, cancellationToken);
                owedPause = TimeSpan.Zero;
                read = await job.ReadCandidates(connection, _logger, reach, cancellationToken);
                next = Next(job, read, skipped, out end, out left);
                if (next is null)
                {
                    break;
                }
            }

            if (job.FreeDiskGuard)
            {
                var verdict = await CheckFreeDiskAsync(connection, job, next.Value.Chunk, cancellationToken);
                if (verdict == FreeDiskVerdict.Blocked)
                {
                    /* Nothing is rewritten for a store whose free space cannot be read, or is not known yet. */
                    end = PerfmonRegroupRunEnd.Blocked;
                    left = -1;
                    break;
                }

                if (verdict is FreeDiskVerdict.TooLittle or FreeDiskVerdict.SizeUnknown)
                {
                    /* Not a failure and not a lost rewrite: nothing was touched, so nothing is owed a pause and the next chunk is read at once. The chunk is
                       tried again at the next hourly check. A chunk under the bar is counted apart from the busy and failed ones in the run's summary. */
                    skipped.Add(next.Value.Chunk);
                    if (verdict == FreeDiskVerdict.TooLittle)
                    {
                        freeDiskSkipped++;
                    }

                    continue;
                }
            }

            if (!started)
            {
                started = true;
                _logger?.LogInformation(
                    "TimescaleDB: {Label} re-group started: {Chunks} chunk(s) inside the {Days}-day reach have the old grouping; they are re-grouped one at a time, newest first, each followed by a pause as long as it took (at least {MinPauseSeconds} s) (#5574)",
                    job.Label, read.Candidates.Count, reach, (int)_minPause.TotalSeconds);
            }

            var chunk = next.Value.Chunk;
            var outcome = await TimescaleSupport.RegroupPerfmonChunkAsync(connection, _logger, next.Value, cancellationToken, _statementTimeoutSeconds, _lockTimeoutOverride, _afterDecompress, _compressRetryDelay);

            /* Every outcome waits as long as the work took: a lock lost at the end of a decompress threw a whole rewrite away,
               and the store was just as busy as after a good one. */
            owedPause = Max(outcome.Elapsed, _minPause);
            switch (outcome.Result)
            {
                case TimescaleSupport.PerfmonRegroupChunkResult.Regrouped:
                    done++;
                    failuresInARow = 0;
                    _regrouped.Add(chunk);
                    break;

                case TimescaleSupport.PerfmonRegroupChunkResult.LockBusy:
                    /* Nothing changed. Skipped until the next start, so a chunk that stays busy is not hammered. */
                    skipped.Add(chunk);
                    failuresInARow = 0;
                    if (outcome.Elapsed >= _lostWorkThreshold)
                    {
                        _logger?.LogInformation(
                            "TimescaleDB: the lock on {Label} chunk {Chunk} was lost after {ElapsedMs} ms (the probe's wait, or a decompress that rolled back at its final lock); the chunk is tried again at the next hourly check and the drain waits as long as that took (#5574, #10007)",
                            job.Label, chunk, (long)outcome.Elapsed.TotalMilliseconds);
                    }

                    /* #10007: a chunk a reader holds at every hourly start cost a decompress each time (its heap grew with each rolled-back
                       one). The probe makes the loss cheap, and the count ends it: the third lost rewrite is the last one this process tries. */
                    _lostRewrites.TryGetValue(chunk, out var lost);
                    _lostRewrites[chunk] = ++lost;
                    if (lost >= TimescaleSupport.PerfmonRegroupLostRewriteLimit && _gaveUp.Add(chunk))
                    {
                        _logger?.LogWarning(
                            "TimescaleDB: {Label} chunk {Chunk} lost its rewrite to a busy lock {Lost} times, so it is not tried again until the service restarts; a session that holds the chunk for hours keeps its rows in the old order (#10007)",
                            job.Label, chunk, lost);
                    }

                    break;

                case TimescaleSupport.PerfmonRegroupChunkResult.LeftUncompressed:
                    /* The chunk is no longer a candidate (it is not compressed). It gets one more try between chunks (#10046) and one at every
                       start while it has its marker. The store just did a whole rewrite, and it counts toward the limit until a try compresses it. */
                    failuresInARow++;
                    leftThisRun.Add(new TimescaleSupport.LeftUncompressedChunk(chunk, next.Value.Table, next.Value.Wanted ?? TimescaleSupport.PerfmonStatsChunkSegmentBy));
                    break;

                case TimescaleSupport.PerfmonRegroupChunkResult.Gone:
                    /* Retention dropped the chunk between the read and the decompress: nothing to do, nothing failed. */
                    skipped.Add(chunk);
                    failuresInARow = 0;
                    _logger?.LogDebug("TimescaleDB: {Label} chunk {Chunk} no longer exists (retention dropped it), so it is not re-grouped (#5574)", job.Label, chunk);
                    break;

                case TimescaleSupport.PerfmonRegroupChunkResult.TimedOut:
                    /* The decompress was cancelled: by its own cap, or by the server (a statement_timeout on the role or database,
                       or someone's cancel). Either way the same chunk would be cancelled at every hourly start, and a rewrite
                       costs minutes, so it is left alone while this process lives. The statement's own Warning has said why;
                       this line says which of the two it was and how long it really ran (#5574). */
                    skipped.Add(chunk);
                    _gaveUp.Add(chunk);
                    failuresInARow++;
                    var ranSeconds = (int)outcome.Elapsed.TotalSeconds;
                    /* A second of slack: the client's timer runs from the command's start, a timer can fire a few
                       milliseconds early, and a server cancel inside the last second is the cap for every practical purpose. */
                    if (outcome.Elapsed >= TimeSpan.FromSeconds(_statementTimeoutSeconds - 1))
                    {
                        _logger?.LogInformation(
                            "TimescaleDB: {Label} chunk {Chunk} could not be decompressed within {Seconds} s (it hit the statement cap after {Ran} s), so it is not tried again until the service restarts (#5574)",
                            job.Label, chunk, _statementTimeoutSeconds, ranSeconds);
                    }
                    else
                    {
                        _logger?.LogInformation(
                            "TimescaleDB: {Label} chunk {Chunk} was cancelled by the server (a statement_timeout or a cancel) after {Ran} s, before the {Seconds} s statement cap, so it is not tried again until the service restarts (#5574)",
                            job.Label, chunk, ranSeconds, _statementTimeoutSeconds);
                    }

                    break;

                default:
                    skipped.Add(chunk);
                    failuresInARow++;
                    break;
            }

            if (failuresInARow >= TimescaleSupport.PerfmonRegroupFailureLimit)
            {
                _logger?.LogWarning(
                    "TimescaleDB: {Failures} {Label} chunks in a row could not be re-grouped, so the re-group stops; the next hourly check tries again (#5574)",
                    failuresInARow, job.Label);
                left = -1;
                end = PerfmonRegroupRunEnd.FailureLimit;
                break;
            }
        }

        if (done > 0 || skipped.Count > 0 || started)
        {
            _logger?.LogInformation(
                "TimescaleDB: {Label} re-group run over: {Done} chunk(s) re-grouped to '{New}' in {ElapsedMs} ms; {Skipped} skipped for a busy lock or an error (tried again at the next hourly check); {FreeDiskSkipped} skipped for too little free disk (tried again at the next hourly check); {Left} chunk(s) inside the {Days}-day reach still have the old grouping (#5574)",
                job.Label, done, job.Wanted, run.ElapsedMilliseconds, skipped.Count - freeDiskSkipped, freeDiskSkipped, left < 0 ? "an unknown number of" : left.ToString(System.Globalization.CultureInfo.InvariantCulture), reach);
        }
        else if (end == PerfmonRegroupRunEnd.NothingLeft)
        {
            _logger?.LogDebug("TimescaleDB: no {Label} chunk inside the {Days}-day reach has the old grouping to re-group (#5574)", job.Label, reach);
        }
        else if (end == PerfmonRegroupRunEnd.Blocked)
        {
            _logger?.LogDebug("TimescaleDB: the {Label} re-group did not run: the gate is closed (the reason is in the line above) (#5574)", job.Label);
        }

        return (new PerfmonRegroupRunResult(done, end), owedPause);
    }

    /// <summary>
    /// One more try of the compress half for each of <paramref name="chunks"/> (#10046), the chunks the drain decompressed and has not compressed again, in the order given: <c>compress_chunk</c> with
    /// <c>if_not_compressed</c>, one attempt, behind the same lock timeout as every other statement of the drain. A chunk compressed gets one
    /// Information line, and a chunk still busy stays uncompressed for the next start with no Warning of its own and counts toward neither the failure
    /// limit nor the lost-rewrite limit, which only a rewrite does. A chunk whose compression failed or ran into its cap is not tried again while the process lives.
    ///
    /// <para>It keeps the drain's pace: <paramref name="owedPause"/> (the pause the work before it earned) is waited before the first compress, and each compress that ran
    /// owes the store <c>Max(elapsed, minimum pause)</c>, which is waited before the next one. That covers a compress that failed or ran into the statement cap, which did
    /// as much store work as one that finished. A chunk that was busy (the lock was never taken) or skipped owes nothing. Returns the pause still owed, which the
    /// caller waits before its next store statement (and not at all when nothing follows). Also returns how many chunks were compressed. A cancellation propagates.</para>
    /// </summary>
    private async Task<(TimeSpan OwedPause, int Compressed)> CompressLeftUncompressedAsync(
        NpgsqlConnection connection, IReadOnlyList<TimescaleSupport.LeftUncompressedChunk> chunks, TimeSpan owedPause, CancellationToken cancellationToken)
    {
        var compressed = 0;
        foreach (var item in chunks)
        {
            if (_extraTryFailed.Contains(item.Chunk))
            {
                continue;
            }

            if (owedPause > TimeSpan.Zero)
            {
                await _delay(owedPause, cancellationToken);
                owedPause = TimeSpan.Zero;
            }

            var clock = Stopwatch.StartNew();
            var result = await TimescaleSupport.CompressRegroupedChunkAsync(
                connection, _logger, item.Chunk, 1, TimeSpan.Zero, cancellationToken, _statementTimeoutSeconds, _lockTimeoutOverride, item.Table, item.Wanted, extraTry: true);
            if (result == TimescaleSupport.PerfmonRegroupChunkResult.Regrouped)
            {
                owedPause = Max(clock.Elapsed, _minPause);
                compressed++;
                _logger?.LogInformation(
                    "TimescaleDB: {Table} chunk {Chunk} was left uncompressed by an earlier re-group and is compressed again now with '{New}' in {ElapsedMs} ms, without waiting for the compression policy (#10046)",
                    item.Table, item.Chunk, item.Wanted, clock.ElapsedMilliseconds);
            }
            else if (result == TimescaleSupport.PerfmonRegroupChunkResult.Failed)
            {
                /* A compression that failed, or ran into its cap, is not repeated at every start: a whole compression costs minutes. The statement's own Warning has said why. */
                _extraTryFailed.Add(item.Chunk);
                owedPause = Max(clock.Elapsed, _minPause);
                _logger?.LogInformation(
                    "TimescaleDB: {Table} chunk {Chunk} could not be compressed again, so the drain does not try it again until the service restarts and the compression policy compresses it at its next run (#10046)",
                    item.Table, item.Chunk);
            }
        }

        return (owedPause, compressed);
    }

    private enum FreeDiskVerdict
    {
        /// <summary>The free space covers the chunk's rewrite.</summary>
        Enough,

        /// <summary>The free space is under the bar for this chunk, which is skipped.</summary>
        TooLittle,

        /// <summary>The chunk's uncompressed size is not in the catalog, so the bar cannot be checked and the chunk is skipped.</summary>
        SizeUnknown,

        /// <summary>There is no free figure to check against (unreadable, or not known yet): the job ends Blocked and touches no chunk.</summary>
        Blocked,
    }

    /// <summary>
    /// The free-disk bar of a job that decompresses a whole chunk (#11404): the store volume's free bytes must be at least
    /// <see cref="TimescaleSupport.QueryStatsRegroupFreeDiskMultiplier"/> times the chunk's uncompressed size
    /// (<c>chunk_compression_stats</c>) plus <see cref="TimescaleSupport.QueryStatsRegroupFreeDiskHeadroomBytes"/>, because the decompressed heap and about as much WAL sit on
    /// the disk until the compress half frees them. Free space that cannot be read is <see cref="FreeDiskVerdict.Blocked"/> with one Information line per drain instance (the
    /// service keeps one for the process) and Debug after: the old-order chunks age out of the raw tier instead. Free space that is not known yet (the service has not run its
    /// first fleet pass) is also <see cref="FreeDiskVerdict.Blocked"/>, with a Debug line only, and leaves the Information line for a later run that finds the space unreadable.
    /// A chunk whose size the catalog cannot give is skipped for this pass, with one Information line per chunk per drain instance and Debug after. A chunk under the bar gets one Warning.
    /// </summary>
    private async Task<FreeDiskVerdict> CheckFreeDiskAsync(NpgsqlConnection connection, Job job, string chunk, CancellationToken cancellationToken)
    {
        var space = StoreFreeSpace.Unreadable;
        try
        {
            if (_readStoreFreeSpace is { } read)
            {
                space = read();
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger?.LogDebug("TimescaleDB: could not read the store volume's free space for the {Label} re-group: {Message}", job.Label, ex.Message);
        }

        if (space.State == StoreFreeSpaceState.NotYetKnown)
        {
            _logger?.LogDebug("TimescaleDB: the {Label} re-group does not run yet: the service has not found the store volume's free space (its first fleet pass has not run) (#11404)", job.Label);
            return FreeDiskVerdict.Blocked;
        }

        if (space.State != StoreFreeSpaceState.Bytes)
        {
            if (!job.LoggedFreeDiskUnreadable)
            {
                job.LoggedFreeDiskUnreadable = true;
                _logger?.LogInformation(
                    "TimescaleDB: the {Label} re-group does not run: the store volume's free space cannot be read here (a remote store, or an unreadable drive), and a decompressed chunk needs room on that disk, so the chunks in the old order age out of the raw tier's retention instead; this is logged once per service run and repeated only at Debug (#11404)",
                    job.Label);
            }
            else
            {
                _logger?.LogDebug("TimescaleDB: the {Label} re-group does not run: the store volume's free space still cannot be read (#11404)", job.Label);
            }

            return FreeDiskVerdict.Blocked;
        }

        var size = await TimescaleSupport.ReadChunkUncompressedBytesAsync(connection, chunk, cancellationToken);
        if (size is null)
        {
            if (job.LoggedNoSize.Add(chunk))
            {
                _logger?.LogInformation(
                    "TimescaleDB: {Label} chunk {Chunk} is not re-grouped this time: its uncompressed size is not in the catalog, so the free-disk bar cannot be checked; this is logged once per chunk per service run and repeated only at Debug (#11404)", job.Label, chunk);
            }
            else
            {
                _logger?.LogDebug("TimescaleDB: {Label} chunk {Chunk} is not re-grouped this time: its uncompressed size is still not in the catalog (#11404)", job.Label, chunk);
            }

            return FreeDiskVerdict.SizeUnknown;
        }

        var needed = TimescaleSupport.QueryStatsRegroupNeededFreeBytes(size.Value);
        if (space.FreeBytes < needed)
        {
            _logger?.LogWarning(
                "TimescaleDB: {Label} chunk {Chunk} is not re-grouped: the store volume has {FreeBytes} bytes free and the rewrite needs {NeededBytes} ({Multiplier} x the chunk's {ChunkBytes} uncompressed bytes + {HeadroomBytes}); the next hourly check tries again (#11404)",
                job.Label, chunk, space.FreeBytes, needed, TimescaleSupport.QueryStatsRegroupFreeDiskMultiplier, size.Value, TimescaleSupport.QueryStatsRegroupFreeDiskHeadroomBytes);
            return FreeDiskVerdict.TooLittle;
        }

        return FreeDiskVerdict.Enough;
    }

    /// <summary>An aggregate left out of the drain because it has no compression policy job gets one Information line per process (#10007).</summary>
    private void LogLeftOutAggregates(Job job, TimescaleSupport.PerfmonRegroupRead read)
    {
        if (read.LeftOutNoCompressionPolicy is not { Count: > 0 } views)
        {
            return;
        }

        foreach (var view in views)
        {
            if (job.LoggedNoPolicy.Add(view))
            {
                _logger?.LogInformation(
                    "TimescaleDB: aggregate {View} has chunks in an older compression order but no scheduled compression policy job (none, or a paused one), so they are not recompressed: a chunk the drain decompressed and could not compress again would stay uncompressed until someone arms a policy (#10007)",
                    view);
            }
        }
    }

    /// <summary>The reach this run uses: the configured days, or one day less than the perfmon retention when that is
    /// shorter (#5574). A retention that could not be read leaves the configured reach.</summary>
    private async Task<int> EffectiveReachDaysAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        var retention = await TimescaleSupport.ReadPerfmonRetentionDaysAsync(connection, cancellationToken);
        return retention is int days ? Math.Min(_reachDays, Math.Max(0, days - 1)) : _reachDays;
    }

    /// <summary>
    /// The newest candidate this run may still do, or <c>null</c> with <paramref name="end"/> saying why not: the gate
    /// blocked, the read failed (a Warning the first time in the process, Debug after), nothing is left, or every candidate
    /// was skipped. A candidate this process already re-grouped is skipped, with one Warning per process that names the
    /// setting text the view returned (a TimescaleDB that spells it another way than the literal the read compares to).
    /// </summary>
    private TimescaleSupport.PerfmonRegroupCandidate? Next(
        Job job, TimescaleSupport.PerfmonRegroupRead read, HashSet<string> skipped, out PerfmonRegroupRunEnd end, out int left)
    {
        left = -1;
        switch (read.Status)
        {
            case TimescaleSupport.PerfmonRegroupReadStatus.Blocked:
                end = PerfmonRegroupRunEnd.Blocked;
                return null;

            case TimescaleSupport.PerfmonRegroupReadStatus.ReadFailed:
                end = PerfmonRegroupRunEnd.ReadFailed;
                if (!job.WarnedReadFailure)
                {
                    job.WarnedReadFailure = true;
                    _logger?.LogWarning(
                        "TimescaleDB: could not read {Label}'s chunk compression settings, so no chunk is re-grouped; this is logged once per service run and repeated only at Debug (#5574): {Message}",
                        job.Label, read.Detail);
                }
                else
                {
                    _logger?.LogDebug("TimescaleDB: could not read {Label}'s chunk compression settings again (#5574): {Message}", job.Label, read.Detail);
                }

                return null;
        }

        left = read.Candidates.Count;
        foreach (var candidate in read.Candidates)
        {
            if (skipped.Contains(candidate.Chunk) || _gaveUp.Contains(candidate.Chunk))
            {
                continue;
            }

            if (_regrouped.Contains(candidate.Chunk))
            {
                skipped.Add(candidate.Chunk);
                if (!job.WarnedRepeatCandidate)
                {
                    job.WarnedRepeatCandidate = true;
                    _logger?.LogWarning(
                        "TimescaleDB: {Table} chunk {Chunk} was re-grouped by this service run but the catalog still reports its grouping as '{Setting}' (the wanted one is '{New}'), so it is not re-grouped again; check the TimescaleDB version's spelling of the setting (#5574)",
                        candidate.Table, candidate.Chunk, candidate.OldSegmentBy ?? "(none)", candidate.Wanted ?? TimescaleSupport.PerfmonStatsChunkSegmentBy);
                }

                continue;
            }

            end = PerfmonRegroupRunEnd.NothingLeft;
            return candidate;
        }

        end = read.Candidates.Count == 0 ? PerfmonRegroupRunEnd.NothingLeft : PerfmonRegroupRunEnd.AllSkipped;
        return null;
    }

    private static TimeSpan Max(TimeSpan a, TimeSpan b) => a >= b ? a : b;

    /// <summary>One thing the loop rewrites (#10007): perfmon_stats's chunks (#5574) or the aggregates' chunks compressed before their
    /// compression-order change. The loop is the same, so it takes the differences from here: the name the drain-level lines use, the settings
    /// they report as wanted, the reach, the candidate read, and whether this process has already warned about a failed read or a repeat.</summary>
    private sealed class Job
    {
        public Job(
            string label, string wanted, bool aggregates,
            Func<NpgsqlConnection, CancellationToken, Task<int>> resolveReach,
            Func<NpgsqlConnection, ILogger?, int, CancellationToken, Task<TimescaleSupport.PerfmonRegroupRead>> readCandidates,
            bool freeDiskGuard = false)
        {
            FreeDiskGuard = freeDiskGuard;
            Label = label;
            Wanted = wanted;
            Aggregates = aggregates;
            ResolveReachAsync = resolveReach;
            ReadCandidates = readCandidates;
        }

        public string Label { get; }

        /// <summary>Whether a chunk of this job passes the free-disk bar before it is decompressed (#11404): query_stats only.</summary>
        public bool FreeDiskGuard { get; }

        public string Wanted { get; }

        /// <summary>Whether this is the aggregate job, which decides which catalog read finds its chunks left uncompressed (#10046).</summary>
        public bool Aggregates { get; }

        public Func<NpgsqlConnection, CancellationToken, Task<int>> ResolveReachAsync { get; }

        public Func<NpgsqlConnection, ILogger?, int, CancellationToken, Task<TimescaleSupport.PerfmonRegroupRead>> ReadCandidates { get; }

        public bool WarnedReadFailure { get; set; }

        public bool WarnedRepeatCandidate { get; set; }

        /// <summary>Whether this process has already logged, at Information, that the store volume's free space cannot be read (#11404).</summary>
        public bool LoggedFreeDiskUnreadable { get; set; }

        /// <summary>The chunks whose missing uncompressed size this process has already logged at Information (#11404); a later pass logs the chunk at Debug.</summary>
        public HashSet<string> LoggedNoSize { get; } = new(StringComparer.Ordinal);

        public HashSet<string> LoggedNoPolicy { get; } = new(StringComparer.Ordinal);
    }
}
