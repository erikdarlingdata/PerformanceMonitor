/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// #2022, Query Store backfill (phase 2 of #1960): fills the history the live path never takes, newest first. That is
/// the first-contact tail (the live path takes only the trailing 60 minutes) and the post-outage catch-up clamp
/// (<see cref="WatermarkPolicy.MaxCatchup"/>). Each slice windows at most
/// <see cref="QueryStoreBackfillState.MaxSliceSpan"/> (#2102), since query cost grows with window width.
///
/// <para><b>Tail.</b> The ceiling is MIN(last_execution_time) over stored rows for a database. Everything at or above
/// it shipped complete, so each slice ships the newest missing chunk below it and the write lowers the boundary. The
/// live watermark (MAX) cannot see older rows, so the two paths never race for a boundary (#1960).</para>
///
/// <para><b>Clamp holes.</b> MIN/MAX cannot see an interior gap, so the runner records each clamp (raw watermark,
/// clamped floor) under this worker's own <c>collector_state</c> rows (<see cref="StateCollectorName"/>). The worker
/// services the hole newest first and deletes the record when it is filled, empty, or expired.</para>
///
/// <para><b>Horizon.</b> Slices carry a backdated collection_time, which readers, hourly CAGGs and retention all key
/// on. The worker stops at <see cref="HorizonFor"/> (derived from the refresh window and raw tier, #1937): below it
/// a CAGG refresh does not re-materialize the buckets or raw retention drops the rows at once. Re-shipped interval
/// rows are deduped by every reader (#1907/#1841).</para>
///
/// <para><b>Pacing.</b> One slice per server per tick on the worker's own loop, within the per-database byte budget, on
/// its own connections and outside the sweep gate. Azure SQL DB passes the window as command parameters because
/// Azure rejects the sp_executesql nesting (#2058). Lite's worker is tracked on #2058.</para>
/// </summary>
public sealed class QueryStoreBackfill
{
    /// <summary>The stored identity/codec is SHARED with Lite's worker (#2058) — see
    /// <see cref="QueryStoreBackfillState"/>; only the horizon and the host plumbing are per-SKU.</summary>
    public const string StateCollectorName = QueryStoreBackfillState.StateCollectorName;

    /// <summary>
    /// How deep the hourly refresh policy can still reach on its next run: its start offset minus one schedule interval,
    /// because the window slides forward by that much between runs.
    /// </summary>
    private static readonly TimeSpan RefreshReachableDepth =
        TimescaleSupport.HourlyRefreshStartSpan - TimescaleSupport.HourlyRefreshScheduleSpan;

    /// <summary>
    /// How far below now a slice may reach on a store WITHOUT continuous aggregates: the raw read horizon alone.
    /// Plain PostgreSQL is a supported configuration with no hourly rollups to fall out of (#3012). A store that later gains
    /// the extension is not split: the aggregates are born <c>WITH NO DATA</c> and <see cref="RetentionTierRouter"/> routes
    /// windows below a rollup's measured floor to raw.
    /// </summary>
    public static readonly TimeSpan PlainStoreHorizon = RetentionTierRouter.RawMaxAge;

    /// <summary>
    /// How far below now a slice may reach on a store WITH continuous aggregates: the smaller of raw retention
    /// (<see cref="RetentionTierRouter.RawMaxAge"/>) and the hourly refresh reach (<see cref="RefreshReachableDepth"/>).
    /// A backdated row in a bucket the refresh window does not cover is invisible at hourly grain but visible at raw
    /// grain, a silent split between tiers (#3012). <c>QueryStoreBackfillTests</c> pins the figure. Digging deeper would
    /// need <c>refresh_continuous_aggregate</c> run off the backfill loop.
    /// </summary>
    public static readonly TimeSpan RollupStoreHorizon =
        RetentionTierRouter.RawMaxAge <= RefreshReachableDepth
            ? RetentionTierRouter.RawMaxAge
            : RefreshReachableDepth;

    /// <summary>
    /// The horizon for this store. <paramref name="hasContinuousAggregates"/> is the TimescaleDB-extension flag, the same
    /// gate under which <c>EnsureContinuousAggregatesAsync</c> creates the hourly rollups.
    /// </summary>
    public static TimeSpan HorizonFor(bool hasContinuousAggregates)
        => hasContinuousAggregates ? RollupStoreHorizon : PlainStoreHorizon;

    private readonly NpgsqlDataSource _postgres;
    private readonly DarlingCollectorRunner _runner;
    private readonly CollectorDeltaCalculator _deltas;
    private readonly ILogger? _logger;

    /* Whether this store has TimescaleDB continuous aggregates, read LIVE rather than captured: the worker
       sets its flag during startup detection and this class is constructed after that, but reading it through
       a provider keeps the two from depending on construction order. Defaults to true for hosts that do not
       say — the conservative direction, since the narrower horizon cannot produce a tier split. */
    private readonly Func<bool> _hasContinuousAggregates;

    /* #5483: a server's effective database_states interval in minutes, which sets how old a snapshot may be before the
       gone-database check ignores it. Null = the one-hour floor alone (tests and any non-Darling host). */
    private readonly Func<int, int> _databaseStatesIntervalMinutes;

    /// <summary>#5518: the store-write fence the candidate-list cache trusts. Null (a test, a host with no fence) means
    /// no cache: every tick reads the list, as before.</summary>
    private readonly QueryStoreWriteFence? _writeFence;

    /* #2164: the per-database text budget override in MB, read live. Backfill slices
       carry the SAME nvarchar(max) query-text/plan-XML payload over the same link as a live tick, so the
       operator knob has to reach here too — a knob that only bounds the tick would leave the heavier of
       the two paths at the compile-time 64 MB, which is precisely the drain the knob exists to shorten. */
    private readonly Func<int> _textBudgetMb;

    public QueryStoreBackfill(
        NpgsqlDataSource postgres,
        DarlingCollectorRunner runner,
        CollectorDeltaCalculator deltas,
        ILogger? logger,
        Func<int>? textBudgetMb = null,
        Func<bool>? hasContinuousAggregates = null,
        Func<int, int>? databaseStatesIntervalMinutes = null,
        QueryStoreWriteFence? writeFence = null)
    {
        _writeFence = writeFence;
        _postgres = postgres ?? throw new ArgumentNullException(nameof(postgres));
        _runner = runner ?? throw new ArgumentNullException(nameof(runner));
        _deltas = deltas ?? throw new ArgumentNullException(nameof(deltas));
        _logger = logger;
        /* Null provider = keep the collector's compile-time budget (tests and any non-Darling host). */
        _textBudgetMb = textBudgetMb ?? (() => 0);
        _hasContinuousAggregates = hasContinuousAggregates ?? (() => true);
        _databaseStatesIntervalMinutes = databaseStatesIntervalMinutes ?? (_ => 0);
    }

    /// <summary>
    /// Runs at most one backfill slice for one server: the first database with a pending hole or undrained first-contact
    /// tail gets one byte-budgeted slice. A database that failed
    /// <see cref="QueryStoreBackfillState.SkipAfterConsecutiveSliceFailures"/> slices in a row is skipped while any other
    /// has work. Returns true when a slice (or an exhaustion probe) ran, false when the server had no backfill work.
    /// </summary>
    public async Task<bool> RunServerSliceAsync(ServerRuntime server, CancellationToken cancellationToken)
    {
        /* The COMPOSED gate, not the definition's own AppliesTo. Query Store is a SQL Server feature and this
           method opens SqlConnections, but the raw override never checks the engine — it reads
           SqlMajorVersion, and CollectorTargetInfo treats 0 as "assume newest" so a PostgreSQL target (which
           has no SqlMajorVersion at all) sails straight through. Latent today only because the caller happens
           to be reached from a SQL-Server-shaped path; one new call site and it becomes B1 again. */
        if (!CollectorCatalog.AppliesTo(QueryStoreCollector.Instance, server.Target))
        {
            return false;
        }

        /* #2111 yield-to-live: a backfill slice scans the same QS internal tables the live sweep
           reads, on a replica that is often MAXDOP-1 — when the live path is failing on this
           server, running a slice anyway is the contention that keeps it failing. Skip the server
           this tick (false = the tick is free for another server); the hole waits, live recovers,
           backfill resumes. Debug, not Warning: the live failure already logs loudly every cycle,
           and this is the designed response to it. */
        if (QueryStoreBackfillState.ShouldYieldToLive(
            _runner.LastQueryStoreItemFailureUtc(server.ServerId), DateTime.UtcNow))
        {
            _logger?.LogDebug(
                "query_store backfill on '{Server}': yielding to the live path (recent live query_store failure)",
                server.Config.DisplayName);
            return false;
        }

        var state = await _runner.GetCollectorStateAsync(server.ServerId, StateCollectorName, cancellationToken);

        var nowUtc = DateTime.UtcNow;
        var floorLimit = nowUtc - HorizonFor(_hasContinuousAggregates());

        /* #4197: floorLimit is computed BEFORE the candidate read so it can bind the read's own lower
           bound, then the store's list is unioned with every database a hole key already names (state
           is loaded above, for free) — see GetCandidateDatabasesAsync and
           QueryStoreBackfillState.MergeHoleDatabases for why the union is required, not just cheaper. */
        var databases = await GetCandidateDatabasesAsync(server.ServerId, floorLimit, state, cancellationToken, server.Config.DisplayName);

        /* #5483: a database the server no longer has is not a candidate. The list above is read from the rows this
           store holds, so a dropped database stays in it until its rows age out of the horizon, and every tick
           would otherwise try it and fail. Gated on the same AppliesTo that decides whether database_states is
           collected at all: Azure SQL DB has no snapshot by design, so the read would be a guaranteed no-op. */
        if (DatabaseStateCollector.Instance.AppliesTo(server.Target))
        {
            databases = await DropGoneDatabasesAsync(server.ServerId, databases, floorLimit, cancellationToken, server.Config.DisplayName);
        }

        /* Databases whose slices keep failing: their slice is held back while any other database has work
           (see QueryStoreBackfillFailureLedger), then one of them is retried after the walk. */
        List<(string Database, DateTime Floor, DateTime Ceiling, bool IsHole)>? skipped = null;

        foreach (var databaseName in databases)
        {
            cancellationToken.ThrowIfCancellationRequested();

            /* Holes before the tail: a recorded outage gap is the history closest to expiring. */
            if (state.TryGetValue(QueryStoreBackfillState.HoleKeyPrefix + databaseName, out var encoded)
                && QueryStoreBackfillState.TryDecodeNewestHole(encoded, out var holeFrom, out var holeTo))
            {
                if (holeTo <= floorLimit)
                {
                    /* The whole hole sank below the horizon before it was serviced — expired, and
                       deliberately NOT dug after: the staging rule above. */
                    await _runner.DeleteCollectorStateKeyAsync(server.ServerId, StateCollectorName, QueryStoreBackfillState.HoleKeyPrefix + databaseName, cancellationToken);
                    continue;
                }

                var holeFloor = holeFrom > floorLimit ? holeFrom : floorLimit;
                if (_sliceFailures.IsSkipped(server.ServerId, databaseName))
                {
                    (skipped ??= []).Add((databaseName, holeFloor, holeTo, true));
                    continue;
                }

                await RunCountedSliceAsync(server, databaseName, holeFloor, holeTo, isHole: true, cancellationToken);
                return true;
            }

            if (state.ContainsKey(QueryStoreBackfillState.DoneKeyPrefix + databaseName))
            {
                continue;
            }

            /* The derived ceiling: everything at or above the stored MIN shipped complete. Null
               means the live path has not made first contact for this database yet — its 60-minute
               first window establishes the ceiling this worker digs below. */
            var storedFloor = await GetStoredFloorAsync(server.ServerId, databaseName, floorLimit, cancellationToken, server.Config.DisplayName);
            if (storedFloor is null)
            {
                continue;
            }

            if (storedFloor <= floorLimit)
            {
                /* History already reaches the horizon — the pre-existing-store case, marked done
                   without shipping a row so the steady state never re-probes it. */
                await SaveStateAsync(server.ServerId, QueryStoreBackfillState.DoneKeyPrefix + databaseName, nowUtc.ToString("o", CultureInfo.InvariantCulture), cancellationToken);
                continue;
            }

            if (_sliceFailures.IsSkipped(server.ServerId, databaseName))
            {
                (skipped ??= []).Add((databaseName, floorLimit, storedFloor.Value, false));
                continue;
            }

            await RunCountedSliceAsync(server, databaseName, floorLimit, storedFloor.Value, isHole: false, cancellationToken);
            return true;
        }

        /* No other database had work, so retry a skipped one: the one whose last failure is the oldest, so
           several skipped databases take turns instead of the first in the list starving the rest. This costs
           at most one failed slice per tick on an otherwise idle server, exactly what the stall cost before. */
        if (skipped is { Count: > 0 })
        {
            var retry = skipped[0];
            for (var i = 1; i < skipped.Count; i++)
            {
                if (_sliceFailures.LastFailureTicket(server.ServerId, skipped[i].Database)
                    < _sliceFailures.LastFailureTicket(server.ServerId, retry.Database))
                {
                    retry = skipped[i];
                }
            }

            await RunCountedSliceAsync(server, retry.Database, retry.Floor, retry.Ceiling, retry.IsHole, cancellationToken);
            return true;
        }

        return false;
    }

    /// <summary>
    /// The slice window per server (#2111): a server whose slices keep hitting the command timeout digs in narrower chunks
    /// (<see cref="QueryStoreBackfillState.AdaptiveSpan"/>) until one fits. A completed slice keeps the span that fit, and a
    /// run of them widens it one step (#4771, <see cref="QueryStoreBackfillSliceSpans"/>). In memory on purpose.
    /// </summary>
    private readonly QueryStoreBackfillSliceSpans _sliceSpans = new();

    /// <summary>
    /// Consecutive failed slices per (server, database), used only to pick which database to skip. It does not size the
    /// window: a command timeout usually means the whole server is loaded, so narrowing per database would add timeouts.
    /// </summary>
    private readonly QueryStoreBackfillFailureLedger _sliceFailures = new();

    /// <summary>
    /// Which candidate and stored-floor reads are in a run of failures (#4772): each read turns an error into "no work", so
    /// the first failure of a run logs at Warning, repeats at Debug, and a completed read ends the run.
    /// </summary>
    private readonly QueryStoreBackfillReadFailureRuns _readFailures = new();

    /// <summary>Test-only seam: when set, replaces the slice body (called with the database and the
    /// window span the slice would have used). A throw counts as a failed slice and a normal return as a
    /// completed one, through the same accounting. Null in production, where it changes nothing.</summary>
    internal Func<string, TimeSpan, Task>? SliceOverrideForTests { get; set; }

    /// <summary>Runs one slice with the failure accounting wrapped around it — the worker's outer
    /// catch still logs the throw exactly as before.</summary>
    internal async Task RunCountedSliceAsync(
        ServerRuntime server, string databaseName, DateTime floorUtc, DateTime ceilingUtc, bool isHole, CancellationToken cancellationToken)
    {
        try
        {
            await RunSliceAsync(server, databaseName, floorUtc, ceilingUtc, isHole, cancellationToken);
            _sliceSpans.RecordCompletion(server.ServerId);
            _sliceFailures.RecordCompletion(server.ServerId, databaseName);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _sliceSpans.RecordFailure(server.ServerId);
            var failures = _sliceFailures.RecordFailure(server.ServerId, databaseName);

            /* Logged at the failure that crosses the threshold, so it is once per stretch of failures and
               needs no extra state: the count only grows until a completed slice clears it. */
            if (failures == QueryStoreBackfillState.SkipAfterConsecutiveSliceFailures)
            {
                _logger?.LogWarning(
                    "query_store backfill on '{Server}' [{Database}]: {Failures} consecutive slice failures; serving the other databases first and retrying this one only when none has work.",
                    server.Config.DisplayName, databaseName, failures);
            }

            throw;
        }
    }

    /// <summary>#6771: whether a slice for this server fetches plan XML: the server's own <c>capture_plans</c> when it has one, else the
    /// service-wide setting, read live. Aliases <see cref="DarlingCollectorRunner.CapturePlansFor"/> rather than re-spelling it, so the
    /// two cannot drift (#3684).</summary>
    internal bool CapturePlanXmlFor(ServerRuntime server) => _runner.CapturePlansFor(server.CapturePlans);

    /// <summary>
    /// One byte-budgeted, newest-first slice for one database: probe PRODUCTVERSION (the live path's version gates), run the
    /// backfill window query, read through the same budget machinery, COPY through the same writer with the slice ceiling as
    /// the backdated collection_time, then advance the boundary. An empty slice means Query Store retains nothing in the
    /// window: the tail marks done and the hole record deletes.
    /// </summary>
    private async Task RunSliceAsync(
        ServerRuntime server, string databaseName, DateTime floorUtc, DateTime ceilingUtc, bool isHole, CancellationToken cancellationToken)
    {
        /* #2102: one slice queries at most the top MaxSliceSpan of the remaining range. The byte
           budget bounds what SHIPS, not what the query aggregates and sorts — an unchunked wide
           window on a big database times out at the command timeout every tick and the range never
           drains, the same row-cap-is-not-a-cost-cap flaw that wedged the live path. */
        /* #2111 adaptive shrink: after failed slices this server digs in narrower chunks until one fits
           its command timeout. #4771: a completed slice keeps the span that fit instead of swinging back to
           the width that just timed out; a run of them widens it one step. */
        var sliceSpan = _sliceSpans.Current(server.ServerId);
        var sliceFloor = QueryStoreBackfillState.BoundSliceFloor(floorUtc, ceilingUtc, sliceSpan);

        if (SliceOverrideForTests is { } sliceOverride)
        {
            await sliceOverride(databaseName, sliceSpan);
            return;
        }

        var definition = QueryStoreCollector.Instance;
        var context = new CollectorContext
        {
            ServerId = server.ServerId,
            ServerName = server.StorageName,
            CollectionTime = DateTime.UtcNow,
            Deltas = _deltas,
            Target = server.Target,
            ExcludedDatabases = server.Config.ExcludedDatabases?.ToArray() ?? Array.Empty<string>(),
            CapturePlanXml = CapturePlanXmlFor(server),
            /* #2164: 0 from the default provider means "no override" — the collector keeps its constant. */
            TextByteBudgetOverride = _textBudgetMb() > 0 ? _textBudgetMb() * 1024 * 1024 : null,
        };

        var timeout = definition.CommandTimeoutSecondsOverride ?? DarlingCollectorRunner.CommandTimeoutSeconds;
        var rows = new List<QueryStoreCollector.Row>();

        if (server.Target.IsAzureSqlDb)
        {
            /* Azure arm (#2058): the window travels as command parameters on a per-database
               connection — Azure SQL DB rejects the [db].sys.sp_executesql nesting (#1836). The
               version gates are forced on by the target flags, so no PRODUCTVERSION probe is
               needed; CurrentDatabaseName feeds ReadAsync's database attribution exactly as on
               the live Azure path. */
            context.CurrentDatabaseName = databaseName;
            var azurePlan = definition.BuildBackfillQuery(context, sliceFloor, ceilingUtc);
            using var dbConnection = await _runner.OpenAzureDatabaseConnectionAsync(server, databaseName, cancellationToken);
            using var dbCommand = DarlingCollectorRunner.CreateCollectorCommand(azurePlan, dbConnection, timeout);
            using var dbReader = await dbCommand.ExecuteReaderAsync(cancellationToken);
            rows = await definition.ReadAsync(dbReader, context, cancellationToken);
        }
        else
        {
            using var sqlConnection = new SqlConnection(server.ConnectionString);
            await sqlConnection.OpenAsync(cancellationToken);

            /* Same best-effort 10-second PRODUCTVERSION probe as the live enumeration path — the
               version gates shape the SELECT, and the fallback default is the conservative one. */
            var probePlan = definition.BuildEnumerationProbe(context);
            if (probePlan is not null)
            {
                try
                {
                    using var probeCommand = DarlingCollectorRunner.CreateCollectorCommand(probePlan, sqlConnection, 10);
                    var probeResult = await probeCommand.ExecuteScalarAsync(cancellationToken);
                    if (probeResult is not null && probeResult != DBNull.Value)
                    {
                        context.EnumerationProbeResult = probeResult;
                    }
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    _logger?.LogDebug("Backfill version probe on '{Server}' failed; using defaults: {Error}",
                        server.Config.DisplayName, ex.Message);
                }
            }

            var plan = definition.BuildBackfillPerItemQuery(databaseName, context, sliceFloor, ceilingUtc);
            using var command = DarlingCollectorRunner.CreateCollectorCommand(plan, sqlConnection, timeout);
            using var reader = await command.ExecuteReaderAsync(cancellationToken);
            await definition.ReadItemAsync(databaseName, reader, rows, context, cancellationToken);
        }

        if (rows.Count == 0)
        {
            if (sliceFloor > floorUtc)
            {
                /* Only this CHUNK is quiet — the range below it is unexplored, so this is an
                   advance, not a terminal verdict (#2102). The persisted hole ceiling shrinks past
                   the quiet chunk; a derived-boundary tail converts its remainder to a hole record,
                   because MIN over stored rows cannot walk through quiet space (an empty chunk
                   ships nothing, so the derived ceiling would re-ask the same chunk forever). The
                   tail marks done in the same breath — the hole owns the rest of the dig, and the
                   scan services holes first. */
                if (isHole)
                {
                    await RetireDugHoleRangeAsync(PooledState(server.ServerId), databaseName, sliceFloor, ceilingUtc, floorUtc, cancellationToken);
                }
                else
                {
                    var existingState = await _runner.GetCollectorStateAsync(server.ServerId, StateCollectorName, cancellationToken);
                    await SaveStateAsync(server.ServerId, QueryStoreBackfillState.HoleKeyPrefix + databaseName,
                        QueryStoreBackfillState.AddHole(
                            existingState.TryGetValue(QueryStoreBackfillState.HoleKeyPrefix + databaseName, out var existingHole) ? existingHole : null, floorUtc, sliceFloor),
                        cancellationToken);
                    await SaveStateAsync(server.ServerId, QueryStoreBackfillState.DoneKeyPrefix + databaseName, DateTime.UtcNow.ToString("o", CultureInfo.InvariantCulture), cancellationToken);
                }

                _logger?.LogInformation(
                    "query_store backfill on '{Server}' [{Database}]: quiet chunk {Floor:o}..{Ceiling:o}, continuing below ({Range}).",
                    server.Config.DisplayName, databaseName, sliceFloor, ceilingUtc, isHole ? "hole" : "tail");
                return;
            }

            /* Query Store retains nothing inside the window — the monitored catalog is shorter
               than the horizon (or the hole's span was never persisted at the source). Terminal
               for this range, and cheaper to record than to re-ask every tick. */
            if (isHole)
            {
                await RetireDugHoleRangeAsync(PooledState(server.ServerId), databaseName, floorUtc, ceilingUtc, floorUtc, cancellationToken);
            }
            else
            {
                await SaveStateAsync(server.ServerId, QueryStoreBackfillState.DoneKeyPrefix + databaseName, DateTime.UtcNow.ToString("o", CultureInfo.InvariantCulture), cancellationToken);
            }

            _logger?.LogInformation(
                "query_store backfill on '{Server}' [{Database}]: nothing retained below {Ceiling:o} — {Range} complete.",
                server.Config.DisplayName, databaseName, ceilingUtc, isHole ? "hole" : "tail");
            return;
        }

        await StoreSliceAsync(server, databaseName, floorUtc, ceilingUtc, sliceFloor, isHole, rows, context, cancellationToken);
    }

    /// <summary>Test-only seam (#9359): runs inside the slice's state step, right before the state is written, so a test can
    /// fail the slice between its rows and its state. Null in production, where it changes nothing.</summary>
    internal Func<Task>? BeforeSliceStateForTests { get; set; }

    /// <summary>Test-only seam (#9359): runs after a hole slice has read, locked and changed its hole key and before the transaction
    /// commits, so a test can land a live hole record in that window. Null in production, where it changes nothing.</summary>
    internal Func<Task>? AfterSliceStateForTests { get; set; }

    /// <summary>The write half of a slice: stores its rows and then its state (the hole's remainder or the done mark), in ONE
    /// transaction (#9359). Split from <see cref="RunSliceAsync"/> so the read against the monitored server is the only part a
    /// test cannot reach.</summary>
    internal async Task StoreSliceAsync(
        ServerRuntime server, string databaseName, DateTime floorUtc, DateTime ceilingUtc, DateTime sliceFloor, bool isHole,
        List<QueryStoreCollector.Row> rows, CollectorContext context, CancellationToken cancellationToken)
    {
        var definition = QueryStoreCollector.Instance;
        /* Backdated so the rows land beside their own activity — see the class doc's horizon
           contract. The ceiling, not each row's interval, keeps the write one batch. */
        var boundary = context.PerItemShippedBoundary;

        /* #9359: the slice's state (the hole's remainder, the done mark) commits in the SAME transaction as its rows.
           collect.query_store_stats has no unique index, so a slice whose rows committed while its state did not (a stop, a
           failed save) was walked again and stored a second time. The rows and the state live in one store, so one transaction
           removes the window: a fault anywhere rolls both back and the re-walk starts clean. A tail slice with more range
           below it saves nothing (the derived ceiling is read off the stored rows), so it needs no hook. */
        Func<DbConnection, DbTransaction, CancellationToken, Task>? sliceState = null;
        if (isHole)
        {
            /* A chunked slice's rows all sit at or above its own chunk floor, so a missing shipped
               boundary falls back to the chunk floor rather than deleting (#2102) — deletion under
               a bounded window would orphan the unexplored range below it. */
            var shippedTo = boundary ?? sliceFloor;
            sliceState = async (connection, transaction, token) =>
            {
                if (BeforeSliceStateForTests is { } beforeState)
                {
                    await beforeState();
                }

                await RetireDugHoleRangeAsync(
                    TransactionState(server.ServerId, (NpgsqlConnection)connection, (NpgsqlTransaction)transaction), databaseName, shippedTo > floorUtc ? shippedTo : floorUtc, ceilingUtc, floorUtc, token);

                if (AfterSliceStateForTests is { } afterState)
                {
                    await afterState();
                }
            };
        }
        else if (boundary is not null && boundary <= floorUtc)
        {
            sliceState = async (connection, transaction, token) =>
            {
                if (BeforeSliceStateForTests is { } beforeState)
                {
                    await beforeState();
                }

                await TransactionState(server.ServerId, (NpgsqlConnection)connection, (NpgsqlTransaction)transaction)
                    .Save(QueryStoreBackfillState.DoneKeyPrefix + databaseName, DateTime.UtcNow.ToString("o", CultureInfo.InvariantCulture), token);
            };
        }

        context.StoreTransactionWrite = sliceState;
        var written = await _runner.WriteBackfillBatchAsync(definition, rows, server, ceilingUtc, context, cancellationToken);

        _logger?.LogInformation(
            "query_store backfill on '{Server}' [{Database}]: shipped {Rows} rows ({ShippedMB:F1}MB) down to {Boundary:o} ({Range}, ceiling {Ceiling:o}).",
            server.Config.DisplayName, databaseName, written,
            context.PerItemTextBytesShipped / (1024.0 * 1024.0),
            boundary ?? floorUtc, isHole ? "hole" : "tail", ceilingUtc);
    
    }

    /// <summary>Takes the range a hole slice just dug out of the database's recorded holes and saves what is left, or
    /// deletes the key when nothing is (#9352). Reads the value as it is now, so a hole the live collector recorded
    /// while the slice ran stays. Lite's twin is <c>RetireDugHoleRangeAsync</c>.</summary>
    private static async Task RetireDugHoleRangeAsync(
        SliceStateAccess state, string databaseName, DateTime dugFromUtc, DateTime dugToUtc, DateTime floorUtc, CancellationToken cancellationToken)
    {
        var key = QueryStoreBackfillState.HoleKeyPrefix + databaseName;
        var encoded = await state.Read(key, cancellationToken);
        if (encoded is null)
        {
            /* A state read that fails returns no rows, and the slice's own hole key was there when the scan found it. Writing
               nothing leaves the hole as it was, where deleting it would lose the backfill opportunity. */
            return;
        }

        var remaining = QueryStoreBackfillState.RemoveDugRange(encoded, dugFromUtc, dugToUtc, floorUtc);
        if (remaining is null)
        {
            await state.Delete(key, cancellationToken);
        }
        else
        {
            await state.Save(key, remaining, cancellationToken);
        }
    }

    /// <summary>How a slice reads and writes its <c>collector_state</c> keys: through the runner's own best-effort statements
    /// (<see cref="PooledState"/>), or on the slice write's transaction (<see cref="TransactionState"/>, #9359).</summary>
    private sealed record SliceStateAccess(
        Func<string, CancellationToken, Task<string?>> Read,
        Func<string, string, CancellationToken, Task> Save,
        Func<string, CancellationToken, Task> Delete);

    private SliceStateAccess PooledState(int serverId) => new(
        async (key, token) => (await _runner.GetCollectorStateAsync(serverId, StateCollectorName, token)).TryGetValue(key, out var value) ? value : null,
        (key, value, token) => SaveStateAsync(serverId, key, value, token),
        (key, token) => _runner.DeleteCollectorStateKeyAsync(serverId, StateCollectorName, key, token));

    /// <summary>The same three operations on the slice write's own connection and transaction. Unlike the pooled statements these
    /// are not best-effort: a fault throws, which rolls the slice's rows back with it. The read locks the key's row, and the live
    /// collector's hole recorder reads the same row FOR UPDATE (<c>RecordQueryStoreBackfillHoleAsync</c>), so a hole it records
    /// during the commit window merges after this transaction and not under it.</summary>
    private static SliceStateAccess TransactionState(int serverId, NpgsqlConnection connection, NpgsqlTransaction transaction) => new(
        async (key, token) =>
        {
            using var command = new NpgsqlCommand(
                "SELECT state_value FROM collector_state WHERE server_id = $1 AND collector_name = $2 AND state_key = $3 FOR UPDATE", connection, transaction);
            command.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(StateCollectorName);
            command.Parameters.AddWithValue(key);
            return await command.ExecuteScalarAsync(token) as string;
        },
        async (key, value, token) =>
        {
            using var command = new NpgsqlCommand(
                "INSERT INTO collector_state (server_id, collector_name, state_key, state_value, updated_at) VALUES ($1, $2, $3, $4, $5) "
                + "ON CONFLICT (server_id, collector_name, state_key) DO UPDATE SET state_value = EXCLUDED.state_value, updated_at = EXCLUDED.updated_at",
                connection, transaction);
            command.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(StateCollectorName);
            command.Parameters.AddWithValue(key);
            command.Parameters.AddWithValue(value);
            /* Naive UTC, Kind-Unspecified: updated_at is timestamp WITHOUT time zone (see SaveCollectorStateRowsAsync). */
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified) });
            await command.ExecuteNonQueryAsync(token);
        },
        async (key, token) =>
        {
            using var command = new NpgsqlCommand(
                "DELETE FROM collector_state WHERE server_id = $1 AND collector_name = $2 AND state_key = $3", connection, transaction);
            command.CommandTimeout = ServiceCommandDeadlines.CollectionSweepSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(StateCollectorName);
            command.Parameters.AddWithValue(key);
            await command.ExecuteNonQueryAsync(token);
        });

    private Task SaveStateAsync(int serverId, string key, string value, CancellationToken cancellationToken)
        => _runner.SaveCollectorStateAsync(
            serverId, StateCollectorName, new Dictionary<string, string>(StringComparer.Ordinal) { [key] = value }, cancellationToken);

    /// <summary>The candidate read's SQL text — a shared constant so the shape pin and the live plan
    /// test assert the exact statement <see cref="GetCandidateDatabasesAsync"/> runs, not a copy that
    /// can drift from it.</summary>
    internal const string CandidateSql =
        "SELECT DISTINCT database_name FROM query_store_stats WHERE server_id = $1 AND collection_time > $2 ORDER BY database_name";

    /// <summary>#4662, TimescaleDB store, step 1: the chunk of <c>collect.query_store_stats</c> that holds the floor, read
    /// from the catalog at run time. Never derived from a constant: <c>set_chunk_time_interval</c> changes only later chunks.
    /// <c>{floor}</c> is replaced by the floor as <c>yyyy-MM-dd HH:mm:ss.ffffff</c> (invariant culture), a literal so chunk
    /// exclusion happens at plan time. No row means no chunk holds the floor.</summary>
    internal const string CutChunkCatalogSql =
        "SELECT range_start AT TIME ZONE 'UTC' AS cut_start, range_end AT TIME ZONE 'UTC' AS cut_end FROM timescaledb_information.chunks WHERE hypertable_schema = 'collect' AND hypertable_name = 'query_store_stats' AND range_start <= TIMESTAMP '{floor}' AT TIME ZONE 'UTC' AND range_end > TIMESTAMP '{floor}' AT TIME ZONE 'UTC'";

    /// <summary>#4662, TimescaleDB store, step 2: the database list from the cut chunk's start. Inside the chunk
    /// that holds the floor a <c>collection_time &gt; floor</c> bound can only FILTER (it is the fifth key column
    /// of the index), so the old read walked the chunk's index entry by entry; a bound at the chunk start lets
    /// the skip scan seek once per name. <c>{cut_start}</c> is the catalog's <c>cut_start</c>, formatted as above.</summary>
    internal const string CutChunkCandidateSql =
        "SELECT DISTINCT database_name FROM query_store_stats WHERE server_id = $1 AND collection_time >= TIMESTAMP '{cut_start}' ORDER BY database_name";

    /// <summary>#4662, plain PostgreSQL store: no chunks, so no time bound - a walk down the index, one seek per
    /// database. Every name stored for the server is listed, and each is marked done once.</summary>
    internal const string WalkCandidateSql =
        "WITH RECURSIVE walk AS ((SELECT s.database_name FROM query_store_stats AS s WHERE s.server_id = $1 AND s.database_name IS NOT NULL ORDER BY s.database_name LIMIT 1) UNION ALL SELECT (SELECT s.database_name FROM query_store_stats AS s WHERE s.server_id = $1 AND s.database_name > w.database_name ORDER BY s.database_name LIMIT 1) FROM walk AS w WHERE w.database_name IS NOT NULL) SELECT database_name FROM walk WHERE database_name IS NOT NULL";

    private static string TimestampLiteral(DateTime value)
        => value.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture);

    /// <summary>Picks the candidate statement for this store (#4662). Plain PostgreSQL: the walk. TimescaleDB:
    /// the cut-chunk read when the catalog names a chunk that holds the floor; otherwise (no such chunk, or the
    /// catalog read failed) <see cref="CandidateSql"/>, unchanged. A catalog failure never reaches the caller's
    /// catch, which would drop the whole store list.</summary>
    private async Task<string> ChooseCandidateSqlAsync(NpgsqlConnection connection, DateTime floorLimit, CancellationToken cancellationToken)
    {
        if (!_hasContinuousAggregates())
        {
            return WalkCandidateSql;
        }

        try
        {
            using var catalog = new NpgsqlCommand(
                CutChunkCatalogSql.Replace("{floor}", TimestampLiteral(floorLimit), StringComparison.Ordinal), connection);
            catalog.CommandTimeout = ServiceCommandDeadlines.QueryStoreBackfillReadSeconds;
            await using var catalogReader = await catalog.ExecuteReaderAsync(cancellationToken);
            if (await catalogReader.ReadAsync(cancellationToken) && !catalogReader.IsDBNull(0))
            {
                return CutChunkCandidateSql.Replace("{cut_start}", TimestampLiteral(catalogReader.GetDateTime(0)), StringComparison.Ordinal);
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger?.LogDebug(ex, "query_store backfill cut-chunk catalog read failed; using the floor-bound candidate read");
        }

        return CandidateSql;
    }

    /// <summary>#5518: how long a cached cut-chunk list is trusted with no read. The fence makes the cache exact for every
    /// write this service makes, so this bounds only a row another writer adds (a restore, a hand-run INSERT). Such a row
    /// can be missed for about an hour plus one backfill tick. A database created by an outside writer with rows inside the
    /// cut chunk and no done or hole key can be missing for that span, so up to about an hour of its oldest backfill window
    /// is skipped for good. Hole keys are never held back, since the hole union runs every tick.</summary>
    internal static readonly TimeSpan CandidateCacheMaxAge = TimeSpan.FromHours(1);

    /// <summary>The monotonic clock the cache ages by (<see cref="System.Diagnostics.Stopwatch.GetTimestamp"/>, so a
    /// wall-clock step cannot stretch the bound); a test replaces it.</summary>
    internal Func<long> TimestampForCandidateCache { get; set; } = static () => System.Diagnostics.Stopwatch.GetTimestamp();

    /// <summary>Runs after the candidate read has returned its rows and before the list is kept; a test writes through
    /// the fence here, which is exactly the race the snapshot taken BEFORE the read closes.</summary>
    internal Func<Task>? AfterCandidateReadForTests { get; set; }

    /// <summary>How many times the candidate list was READ from the store (not served from the cache). For the tests
    /// that pin the cache.</summary>
    internal int CandidateStoreReadsForTests => Volatile.Read(ref _candidateStoreReads);

    private int _candidateStoreReads;

    /// <summary>#5518: forgets a removed server's cached list and the fence's database names for it, so neither map
    /// keeps an entry for a server that no longer exists. A re-added server starts from a read.</summary>
    internal void ForgetServer(int serverId)
    {
        _candidateCache.TryRemove(serverId, out _);
        _writeFence?.ForgetServer(serverId);
    }

    private sealed record CandidateCacheEntry(string Sql, List<string> Names, IReadOnlySet<string> NameSet, long Sequence, long ReadStartedTimestamp);

    private readonly System.Collections.Concurrent.ConcurrentDictionary<int, CandidateCacheEntry> _candidateCache = new();

    /// <summary>#5518: true when a cached cut-chunk list still answers the read exactly. The statement text names the cut
    /// chunk's start, so a new chunk never matches. Within one chunk the list can only gain a name, and every write here
    /// records its names in the fence before its transaction, so a name outside the list written since the read
    /// invalidates it. The age bound covers writers outside the fence.</summary>
    private bool TryServeCandidatesFromCache(int serverId, string sql, out List<string> names)
    {
        names = [];
        if (_writeFence is null
            || !_candidateCache.TryGetValue(serverId, out var entry)
            || !string.Equals(entry.Sql, sql, StringComparison.Ordinal)
            || System.Diagnostics.Stopwatch.GetElapsedTime(entry.ReadStartedTimestamp, TimestampForCandidateCache()) >= CandidateCacheMaxAge
            || _writeFence.WroteUnknownNameSince(serverId, entry.Sequence, entry.NameSet))
        {
            return false;
        }

        names = [.. entry.Names];
        return true;
    }

    /// <summary>Databases that shipped query_store rows since <paramref name="floorLimit"/>, unioned with every database a
    /// hole key already names: the backfill universe.
    ///
    /// <para>#4197: bound at <paramref name="floorLimit"/>, the boundary <see cref="RunServerSliceAsync"/> uses, because a
    /// 7-day window wider than raw retention excluded no chunk and decompressed every retained chunk each tick (206 ms,
    /// 21,411 buffers measured). A database gone fully quiet drops out of the predicate, so
    /// <see cref="QueryStoreBackfillState.MergeHoleDatabases"/> restores the ones <paramref name="state"/> still holds a hole for.</para>
    ///
    /// <para>#5518: on a TimescaleDB store the cut-chunk read costs an index search per chunk per database, so it is kept per
    /// server until a write names a database outside it, the cut chunk moves or <see cref="CandidateCacheMaxAge"/> passes
    /// (<see cref="TryServeCandidatesFromCache"/>). The hole union is applied every tick, so a new hole key is never held back.</para>
    ///
    /// <para>#4772: a failed read logs one Warning per run of failures (<see cref="QueryStoreBackfillReadFailureRuns"/>).
    /// <paramref name="serverLabel"/> names the server in it and falls back to the id.</para>
    /// </summary>
    internal async Task<List<string>> GetCandidateDatabasesAsync(
        int serverId, DateTime floorLimit, IReadOnlyDictionary<string, string> state, CancellationToken cancellationToken, string? serverLabel = null)
    {
        var databases = new List<string>();
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.QueryStoreBackfill, cancellationToken);
            var sql = await ChooseCandidateSqlAsync(connection, floorLimit, cancellationToken);

            /* #5518: only the cut-chunk read is cached. The floor-bound statement's window moves every tick, and the
               plain-store walk is already a handful of index seeks. */
            var cacheable = _writeFence is not null
                && !string.Equals(sql, CandidateSql, StringComparison.Ordinal)
                && !string.Equals(sql, WalkCandidateSql, StringComparison.Ordinal);
            if (cacheable && TryServeCandidatesFromCache(serverId, sql, out var cached))
            {
                _readFailures.RecordSuccess(serverId);
                return QueryStoreBackfillState.MergeHoleDatabases(cached, state);
            }

            /* Taken BEFORE the read: a write already in flight can commit after it, so a list read beside one is
               returned but not kept. */
            var nameSnapshot = cacheable ? _writeFence!.NameSnapshot(serverId) : default;
            var readStartedTimestamp = TimestampForCandidateCache();
            _candidateCache.TryRemove(serverId, out _);
            Interlocked.Increment(ref _candidateStoreReads);
            using var command = new NpgsqlCommand(sql, connection);
            /* #2874: the enclosing BackfillSliceDeadline ABANDONS rather than cancels, so this is the only
               bound that reaches the statement. */
            command.CommandTimeout = ServiceCommandDeadlines.QueryStoreBackfillReadSeconds;
            command.Parameters.AddWithValue(serverId);
            if (string.Equals(sql, CandidateSql, StringComparison.Ordinal))
            {
                /* Only the floor-bound statement takes the floor as a parameter; the cut-chunk read and the
                   walk carry no second placeholder, and a surplus parameter is a bind error. */
                command.Parameters.AddWithValue(DateTime.SpecifyKind(floorLimit, DateTimeKind.Unspecified));
            }
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                if (!reader.IsDBNull(0))
                {
                    databases.Add(reader.GetString(0));
                }
            }

            if (AfterCandidateReadForTests is { } afterRead)
            {
                await afterRead();
            }

            _readFailures.RecordSuccess(serverId);

            if (cacheable && nameSnapshot.Quiet)
            {
                _candidateCache[serverId] = new CandidateCacheEntry(
                    sql, [.. databases], new HashSet<string>(databases, StringComparer.Ordinal), nameSnapshot.Sequence, readStartedTimestamp);
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* #4772: this read turns an error into "no candidates", so no hole or tail on the server fills until
               it works again, and at Debug (dropped at the default level) nothing said so. One Warning at the
               first failure of a run; the repeats stay at Debug. */
            if (_readFailures.RecordFailure(serverId))
            {
                _logger?.LogWarning(
                    ex,
                    "query_store backfill on '{Server}': reading the databases to backfill failed, so no hole or tail on this server is filled until a read succeeds. Further failures are logged at debug level until then.",
                    serverLabel ?? serverId.ToString(CultureInfo.InvariantCulture));
            }
            else
            {
                _logger?.LogDebug(ex, "query_store backfill candidate read failed; skipping this tick");
            }
        }

        return QueryStoreBackfillState.MergeHoleDatabases(databases, state);
    }

    /// <summary>#5483: databases already reported as gone, per (server, database), so the Information line below is
    /// one per database per run of the service rather than one per tick. In memory on purpose, like the ledgers.
    /// Trimmed each tick to the names still in the candidate list (see <see cref="DropGoneDatabasesAsync"/>), so it
    /// never outgrows the candidates.</summary>
    private readonly System.Collections.Concurrent.ConcurrentDictionary<(int ServerId, string Database), byte> _goneReported = new();

    /// <summary>#5483: failed gone-database checks, one Warning per run of failures like the other backfill reads.
    /// Its own instance, because the candidate read ends ITS run on every success and would otherwise end this
    /// one too, warning every tick.</summary>
    private readonly QueryStoreBackfillReadFailureRuns _goneCheckFailures = new();

    /// <summary>How many databases the server's gone-report set holds. For the tests that pin the trim.</summary>
    internal int GoneReportedCountForTests(int serverId) => _goneReported.Keys.Count(key => key.ServerId == serverId);

    /// <summary>
    /// #5483: removes from <paramref name="candidates"/> every database the server no longer has.
    ///
    /// <para>The list is read from stored rows (<see cref="CandidateSql"/>) plus hole keys, so a dropped database stays in it
    /// until its last row ages past the horizon, and each tick opens a slice that fails with "database does not exist".
    /// <see cref="QueryStoreBackfillFailureLedger"/> only reorders those failures.</para>
    ///
    /// <para>The rule is the orphan prune's (<see cref="QueryStorePerDatabaseState"/>): a candidate is gone when the newest
    /// <c>database_states</c> snapshot does not name it AND the store holds no row for it at or after that snapshot
    /// (<see cref="QueryStoreBackfillState.RowAtOrAfterSnapshotSql"/>), since a snapshot cannot judge a database created after it.
    /// No snapshot, or one with no names, drops nothing. Both reads are on the store.</para>
    ///
    /// <para>A snapshot older than three times the server's database_states interval (floor one hour,
    /// <see cref="QueryStoreBackfillState.IsSnapshotStale"/>) counts as none, since it cannot name a later drop and each probe
    /// would scan every chunk since it.</para>
    ///
    /// <para>A failed read keeps every candidate and logs one Warning per run of failures, the rest at Debug. A database found
    /// gone also forgets its in-memory failure counts.</para>
    /// </summary>
    internal async Task<List<string>> DropGoneDatabasesAsync(
        int serverId, List<string> candidates, DateTime floorLimit, CancellationToken cancellationToken, string? serverLabel = null)
    {
        /* Entries for databases that left the candidate list (their rows aged out) can never be reported again, so
           they go now, before any early return below. */
        var candidateSet = new HashSet<string>(candidates, StringComparer.Ordinal);
        foreach (var key in _goneReported.Keys)
        {
            if (key.ServerId == serverId && !candidateSet.Contains(key.Database))
            {
                _goneReported.TryRemove(key, out _);
            }
        }

        if (candidates.Count == 0)
        {
            return candidates;
        }

        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.QueryStoreBackfill, cancellationToken);

            var snapshotDatabases = new HashSet<string>(StringComparer.Ordinal);
            DateTime? newest = null;
            using (var snapshot = new NpgsqlCommand(QueryStoreBackfillState.NewestSnapshotSql, connection))
            {
                snapshot.CommandTimeout = ServiceCommandDeadlines.QueryStoreBackfillReadSeconds;
                snapshot.Parameters.AddWithValue(serverId);
                snapshot.Parameters.AddWithValue(DateTime.SpecifyKind(floorLimit, DateTimeKind.Unspecified));
                await using var reader = await snapshot.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    newest = reader.GetDateTime(1);
                    if (!reader.IsDBNull(0))
                    {
                        snapshotDatabases.Add(reader.GetString(0));
                    }
                }
            }

            var result = candidates;
            if (newest is DateTime snapshotTime
                && snapshotDatabases.Count > 0
                && !QueryStoreBackfillState.IsSnapshotStale(snapshotTime, DateTime.UtcNow, _databaseStatesIntervalMinutes(serverId)))
            {
                var absent = QueryStoreBackfillState.AbsentFromSnapshot(candidates, snapshotDatabases);
                foreach (var candidate in candidates)
                {
                    if (snapshotDatabases.Contains(candidate))
                    {
                        _goneReported.TryRemove((serverId, candidate), out _);
                    }
                }

                var gone = new HashSet<string>(StringComparer.Ordinal);
                foreach (var database in absent)
                {
                    using var newer = new NpgsqlCommand(QueryStoreBackfillState.RowAtOrAfterSnapshotSql, connection);
                    newer.CommandTimeout = ServiceCommandDeadlines.QueryStoreBackfillReadSeconds;
                    newer.Parameters.AddWithValue(serverId);
                    newer.Parameters.AddWithValue(database);
                    newer.Parameters.AddWithValue(snapshotTime);
                    if (await newer.ExecuteScalarAsync(cancellationToken) is null)
                    {
                        gone.Add(database);
                        if (_goneReported.TryAdd((serverId, database), 0))
                        {
                            _sliceFailures.RecordCompletion(serverId, database);
                            _readFailures.RecordSuccess(serverId, database);
                            /* "Not in the newest list", not "gone from the server": the snapshot is stamped at the
                               start of its run, and a database created between the stamp and the read, whose first
                               query_store rows carry an earlier stamp, is skipped for one snapshot cycle. It has no
                               history to backfill yet, so nothing is lost. */
                            _logger?.LogInformation(
                                "query_store backfill on '{Server}' [{Database}]: not in the newest database_states snapshot and no stored row since; not backfilling it until a snapshot lists it.",
                                serverLabel ?? serverId.ToString(CultureInfo.InvariantCulture), database);
                        }
                    }
                    else
                    {
                        _goneReported.TryRemove((serverId, database), out _);
                    }
                }

                if (gone.Count > 0)
                {
                    result = candidates.FindAll(database => !gone.Contains(database));
                }
            }

            _goneCheckFailures.RecordSuccess(serverId);
            return result;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* A failed check keeps every candidate, so a persistent failure brings the original bug back with nothing
               saying so. One Warning at the first failure of a run; the repeats stay at Debug. */
            if (_goneCheckFailures.RecordFailure(serverId))
            {
                _logger?.LogWarning(
                    ex,
                    "query_store backfill on '{Server}': checking which databases are gone failed, so every candidate is tried until a check succeeds. Further failures are logged at debug level.",
                    serverLabel ?? serverId.ToString(CultureInfo.InvariantCulture));
            }
            else
            {
                _logger?.LogDebug(ex, "query_store backfill gone-database check failed; keeping every candidate this tick");
            }

            return candidates;
        }
    }

    /// <summary>The derived backfill ceiling for one database, the mirror of the runner's MAX() watermark reads. Null (no rows
    /// or failure) skips the database this tick.
    ///
    /// <para>#4197: two bounded steps instead of an unbounded MIN. First an EXISTS at <paramref name="floorLimit"/>
    /// (LIMIT 1): a hit means done, because <c>last_execution_time</c> never exceeds its row's <c>collection_time</c>, so
    /// the true MIN is also at or below floorLimit. The caller only compares the result with floorLimit on that branch, so
    /// returning floorLimit itself keeps its decision identical. Otherwise every stored row is newer than floorLimit and the
    /// MIN bounded by <c>collection_time &gt; floorLimit</c> covers the same rows as the unbounded one.</para>
    ///
    /// <para>#4772: a failed read logs one Warning per run of failures for that database
    /// (<see cref="QueryStoreBackfillReadFailureRuns"/>). <paramref name="serverLabel"/> falls back to the id.</para>
    /// </summary>
    internal async Task<DateTime?> GetStoredFloorAsync(int serverId, string databaseName, DateTime floorLimit, CancellationToken cancellationToken, string? serverLabel = null)
    {
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.QueryStoreBackfill, cancellationToken);

            using (var exists = new NpgsqlCommand(
                "SELECT 1 FROM query_store_stats WHERE server_id = $1 AND database_name = $2 AND collection_time <= $3 LIMIT 1", connection))
            {
                exists.CommandTimeout = ServiceCommandDeadlines.QueryStoreBackfillReadSeconds;
                exists.Parameters.AddWithValue(serverId);
                exists.Parameters.AddWithValue(databaseName);
                exists.Parameters.AddWithValue(DateTime.SpecifyKind(floorLimit, DateTimeKind.Unspecified));
                var hit = await exists.ExecuteScalarAsync(cancellationToken);
                if (hit is not null)
                {
                    _readFailures.RecordSuccess(serverId, databaseName);
                    return floorLimit;
                }
            }

            using (var min = new NpgsqlCommand(
                "SELECT MIN(last_execution_time) FROM query_store_stats WHERE server_id = $1 AND database_name = $2 AND collection_time > $3", connection))
            {
                min.CommandTimeout = ServiceCommandDeadlines.QueryStoreBackfillReadSeconds;
                min.Parameters.AddWithValue(serverId);
                min.Parameters.AddWithValue(databaseName);
                min.Parameters.AddWithValue(DateTime.SpecifyKind(floorLimit, DateTimeKind.Unspecified));
                var result = await min.ExecuteScalarAsync(cancellationToken);
                _readFailures.RecordSuccess(serverId, databaseName);
                if (result is DateTime dt)
                {
                    return dt;
                }
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* #4772: as for the candidate read, one Warning at the first failure of a run for this database. */
            if (_readFailures.RecordFailure(serverId, databaseName))
            {
                _logger?.LogWarning(
                    ex,
                    "query_store backfill on '{Server}' [{Database}]: reading the stored floor failed, so this database is not backfilled until a read succeeds. Further failures are logged at debug level until then.",
                    serverLabel ?? serverId.ToString(CultureInfo.InvariantCulture), databaseName);
            }
            else
            {
                _logger?.LogDebug(ex, "query_store backfill floor read failed for [{Database}]; skipping this tick", databaseName);
            }
        }

        return null;
    }
}
