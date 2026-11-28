/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Models;

namespace PerformanceMonitorLite.Services;

public partial class RemoteCollectorService
{
    /* ── #2058: Lite's Query Store backfill worker — the twin of Darling's QueryStoreBackfill ──
       The stored contract (collector_state identity, hole codec, tail/hole semantics) is the SHARED
       QueryStoreBackfillState; what is per-SKU here is the HORIZON and the host plumbing:

       - Horizon: Lite has no CAGGs or tiered retention to respect, so the staging boundary is the
         resolved query_store RETENTION itself (per-server schedule → default 30 days) — derived,
         never a second hand-maintained number. A backfilled row lands with a BACKDATED
         collection_time (the slice ceiling), so retention purges it on the same clock as live
         rows, and the parquet archive sweeps it like any other aged row (the v_ views union hot +
         archive, so a deep-backfilled row reads identically wherever it currently lives). That is
         why Lite can safely dig ~30 days where Darling stops at its raw tier's 3.
       - Tick: rides CollectionBackgroundService's IfDue idiom (archival, retention, analysis use it
         too), one byte-budgeted slice per server per due-tick, sequentially within the tick. #5731: the
         tick runs on its own housekeeping loop, beside the collection loop and not behind it, so a
         slice no longer waits for sequence to stay out of a collector's way. The per-server
         QueryStoreServerGate is the bound now: a slice for a server whose live Query Store collection
         is running is deferred to the next tick (the Information line below), and the slice's own SQL
         connection never touches the collection paths.
       - The live watermark is untouched by construction: MAX(last_execution_time) cannot see the
         OLDER rows backfill ships, so the two paths never race (the #1960 constraint). */

    /// <summary>Fallback horizon when the schedule resolve fails — the shipped query_store
    /// retention default.</summary>
    private const int BackfillFallbackRetentionDays = 30;

    /// <summary>#2148: per-server abandonment guards, the Darling loop's exact shape — keyed by server
    /// id so one wedged server never blocks its neighbors, never pruned (one small object per server
    /// ever monitored).</summary>
    private readonly ConcurrentDictionary<string, AbandonableStep> _backfillSliceSteps = new(StringComparer.Ordinal);

    /// <summary>
    /// #2165: per-server gates shared by the tick's Query Store collection and this backfill slice, so the two
    /// never run heavy QS text extraction against one server at the same time. Keyed like
    /// <see cref="_backfillSliceSteps"/> and likewise never pruned — one tiny object per server.
    ///
    /// <para>Both loops must resolve the SAME gate instance per server, which is why there is one dictionary
    /// rather than one per loop. Pinned by a test for exactly that reason.</para>
    /// </summary>
    private readonly ConcurrentDictionary<string, QueryStoreServerGate> _queryStoreGates = new(StringComparer.Ordinal);

    /// <summary>#2148: the hard ceiling ONE server's slice may hold the tick — a healthy slice is one
    /// 30s-capped statement plus DuckDB writes, so this is a defect signal, never jitter. Per SERVER
    /// deliberately (review catch, round 2): a shared tick-level deadline would both stall every
    /// server's backfill behind one wedge AND false-trip as fleet size grows.</summary>
    private static readonly TimeSpan BackfillSliceDeadline = TimeSpan.FromSeconds(180);

    /// <summary>
    /// Runs AT MOST one backfill slice per enabled server: the first database found with a pending
    /// hole or an undrained first-contact tail gets one byte-budgeted slice; everything else waits
    /// for a later tick. A database that has failed
    /// <see cref="QueryStoreBackfillState.SkipAfterConsecutiveSliceFailures"/> slices in a row is skipped
    /// while any other database has work, then retried on a tick where none does. Per-server failures log and skip, and per-server WEDGES are abandoned and
    /// quarantined (#2148) — one stuck server never stalls the sweep in either failure mode. Called
    /// from CollectionBackgroundService on its own due-cadence.
    /// </summary>
    public async Task RunQueryStoreBackfillTickAsync(CancellationToken cancellationToken)
    {
        foreach (var server in _serverManager.GetEnabledServers())
        {
            if (cancellationToken.IsCancellationRequested)
            {
                return;
            }

            /* Checked per server, not once per tick: a fatal error can land while an earlier server's slice runs. */
            if (LocalDatabaseIsDown())
            {
                return;
            }

            /* A server whose host this user has not confirmed is not connected to (ServerHostBindings); every connection
               string is refused for it, so it is passed over here rather than failing a slice every tick. */
            if (_serverManager.HostChange(server) != null)
            {
                continue;
            }

            /* #2165: the other half of the gate, and it has to stay closed PAST an abandonment — that is
               the one outcome where the statement is genuinely still running on the monitored server and the
               tick must keep yielding to it. So the lease is HANDED to the step (holdUntilStepEnds) rather
               than scoped here: a `using` in this loop body releases at the end of the ITERATION, which
               opened the gate the instant the deadline handed control back and let the tick collect beside
               the still-running slice. The step disposes the lease exactly once on every outcome, the moment
               its own in-flight guard clears, so the gate and the quarantine open together. */
            var gate = _queryStoreGates
                .GetOrAdd(server.Id, static _ => new QueryStoreServerGate())
                .TryAcquire();

            if (gate is null)
            {
                _logger?.LogInformation(
                    "query_store backfill slice on '{Server}' deferred — the tick's Query Store collection is running (#2165)",
                    server.DisplayName);
                continue;
            }

            var step = _backfillSliceSteps.GetOrAdd(server.Id, static _ => new AbandonableStep());
            var result = await step.RunAsync(
                () => RunQueryStoreBackfillSliceAsync(server, cancellationToken),
                BackfillSliceDeadline,
                onLateFault: ex => _logger?.LogError(ex,
                    "query_store backfill slice on '{Server}' faulted AFTER being abandoned — this is the wedge's own exception (#2148)",
                    server.DisplayName),
                holdUntilStepEnds: gate,
                cancellationToken: cancellationToken);

            switch (result.Outcome)
            {
                case AbandonableStepOutcome.Cancelled:
                    return;
                case AbandonableStepOutcome.Faulted when result.Exception is OperationCanceledException:
                    return;
                case AbandonableStepOutcome.Faulted:
                    _logger?.LogWarning("query_store backfill slice on '{Server}' failed: {Message}",
                        server.DisplayName, result.Exception!.Message);
                    break;
                case AbandonableStepOutcome.Abandoned:
                    _logger?.LogError(
                        "query_store backfill slice on '{Server}' exceeded {Deadline}s and was ABANDONED — " +
                        "other servers' backfill continues; this server is quarantined until the wedged task " +
                        "ends. Defect signal: report with this log (#2148).",
                        server.DisplayName, (int)BackfillSliceDeadline.TotalSeconds);
                    break;
                case AbandonableStepOutcome.SkippedStillRunning:
                    /* Defence in depth since the gate started outliving abandonment: the guard is only ever
                       held by a run whose lease has not been released yet, so the acquire above refuses
                       first and this tick no longer reaches here. */
                    _logger?.LogError(
                        "query_store backfill slice on '{Server}' skipped — a previously-abandoned slice is still wedged (#2148).",
                        server.DisplayName);
                    break;
            }
        }
    }

    /// <summary>
    /// When a server's live query_store collection last failed a per-database item — the yield-to-
    /// live signal (#2111), stamped by the definition runner's item-error path and judged by
    /// <see cref="QueryStoreBackfillState.ShouldYieldToLive"/>. In-memory on purpose — a restart
    /// forgetting the stamps just means one backfill slice races one live cycle once.
    /// </summary>
    private readonly ConcurrentDictionary<int, DateTime> _lastQueryStoreItemFailureUtc = new();

    /// <summary>Consecutive live query_store failures per (server, database) — the adaptive-shrink
    /// signal (#2111 promoted); see Darling's twin for the semantics. Reset on the database's next
    /// successful item.</summary>
    private readonly ConcurrentDictionary<(int ServerId, string Database), int> _consecutiveQueryStoreItemFailures = new();

    /// <summary>#9088: which stale-watermark catch-up clamps were already warned about and recorded as holes, so a database
    /// with no new Query Store rows reports its gap once, not every cycle. In memory: a restart reports once more.</summary>
    private readonly QueryStoreClampReports _queryStoreClampReports = new();

    /// <summary>Lets a test land a clamp report the way a cycle does, because the outage that makes a clamp a new gap outlasts a test (#9352).</summary>
    internal QueryStoreClampReports QueryStoreClampReportsForTests => _queryStoreClampReports;

    private int ConsecutiveQueryStoreItemFailures(int serverId, string database)
        => _consecutiveQueryStoreItemFailures.TryGetValue((serverId, database), out var count) ? count : 0;

    private void OnQueryStoreItemFailed(int serverId, string database)
    {
        _lastQueryStoreItemFailureUtc[serverId] = DateTime.UtcNow;
        _consecutiveQueryStoreItemFailures.AddOrUpdate((serverId, database), 1, static (_, current) => current + 1);
    }

    private void OnQueryStoreItemSucceeded(int serverId, string database)
        => _consecutiveQueryStoreItemFailures.TryRemove((serverId, database), out _);

    /// <summary>The backfill slice window per server — the shrink signal's backfill half. #4771: a completed
    /// slice keeps the span that fit, and a run of them widens it one step
    /// (<see cref="QueryStoreBackfillSliceSpans"/>).</summary>
    private readonly QueryStoreBackfillSliceSpans _sliceSpans = new();

    /// <summary>
    /// Consecutive failed backfill slices per (server, database), the twin of Darling's, used ONLY to decide
    /// which database to skip: one that fails <see cref="QueryStoreBackfillState.SkipAfterConsecutiveSliceFailures"/>
    /// slices in a row is served after the databases behind it instead of ahead of them, so it can no longer
    /// stall them; that database's completed slice resets it. It does not size the slice window: that stays the
    /// per-server count above, because a command timeout usually means the whole server is loaded, and
    /// narrowing per database would add timed-out queries per database against a server that is already
    /// struggling.
    /// </summary>
    private readonly QueryStoreBackfillFailureLedger _sliceFailures = new();

    /// <summary>Which of the candidate and stored-floor reads are in a run of failures (#4772): each read turns an
    /// error into "no work", so the first failure of a run is logged at Warning and the repeats at Debug, and a
    /// read that completes ends the run. The twin of Darling's field. In memory on purpose, like the ledger
    /// above.</summary>
    private readonly QueryStoreBackfillReadFailureRuns _readFailures = new();

    /// <summary>Test-only seam: when set, replaces the slice body (called with the database and the window
    /// span the slice would have used). A throw counts as a failed slice and a normal return as a completed
    /// one, through the same accounting. Null in production, where it changes nothing.</summary>
    internal Func<string, TimeSpan, Task>? SliceOverrideForTests { get; set; }

    /// <summary>Runs one slice with the failure accounting wrapped around it — the caller's outer
    /// catch still logs the throw exactly as before.</summary>
    private async Task RunCountedBackfillSliceAsync(
        ServerConnection server, int serverId, CollectorTargetInfo target, string databaseName,
        DateTime floorUtc, DateTime ceilingUtc, bool isHole, CancellationToken cancellationToken)
    {
        try
        {
            await RunBackfillSliceAsync(server, serverId, target, databaseName, floorUtc, ceilingUtc, isHole, cancellationToken);
            _sliceSpans.RecordCompletion(serverId);
            _sliceFailures.RecordCompletion(serverId, databaseName);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _sliceSpans.RecordFailure(serverId);
            var failures = _sliceFailures.RecordFailure(serverId, databaseName);

            /* Logged at the failure that crosses the threshold, so it is once per stretch of failures and
               needs no extra state: the count only grows until a completed slice clears it. */
            if (failures == QueryStoreBackfillState.SkipAfterConsecutiveSliceFailures)
            {
                _logger?.LogWarning(
                    "query_store backfill on '{Server}' [{Database}]: {Failures} consecutive slice failures; serving the other databases first and retrying this one only when none has work.",
                    server.DisplayName, databaseName, failures);
            }

            throw;
        }
    }

    /// <summary>One server's scan-and-slice — the twin of Darling's RunServerSliceAsync, on Lite's
    /// plumbing (DuckDB reads, ServerConnection credentials, the shared appender write).</summary>
    internal async Task<bool> RunQueryStoreBackfillSliceAsync(ServerConnection server, CancellationToken cancellationToken)
    {
        var status = _serverManager.GetConnectionStatus(server.Id);
        var target = new CollectorTargetInfo
        {
            IsAzureSqlDb = status.SqlEngineEdition == 5,
            IsAzureManagedInstance = status.SqlEngineEdition == 8,
            IsAwsRds = status.IsAwsRds,
            IsAwsRdsWebOrExpress = status.IsAwsRdsWebOrExpress,
            SqlMajorVersion = status.SqlMajorVersion,
            HasMsdbAccess = status.HasMsdbAccess,
        };

        if (!QueryStoreCollector.Instance.AppliesTo(target))
        {
            return false;
        }

        var serverId = GetDeterministicHashCode(GetServerNameForStorage(server));

        /* #2111 yield-to-live: a backfill slice scans the same QS internal tables the live sweep
           reads — when the live path is failing on this server, running a slice anyway is the
           contention that keeps it failing. Skip the server this tick; the hole waits, live
           recovers, backfill resumes. Same policy, same window as Darling's worker. */
        if (QueryStoreBackfillState.ShouldYieldToLive(
            _lastQueryStoreItemFailureUtc.TryGetValue(serverId, out var lastLiveFailure) ? lastLiveFailure : null,
            DateTime.UtcNow))
        {
            _logger?.LogDebug(
                "query_store backfill on '{Server}': yielding to the live path (recent live query_store failure)",
                server.DisplayName);
            return false;
        }
        var state = await GetCollectorStateAsync(serverId, QueryStoreBackfillState.StateCollectorName, cancellationToken);

        var nowUtc = DateTime.UtcNow;
        var floorLimit = nowUtc - BackfillHorizonFor(server);

        /* #4197: the same rule as Darling's twin — floorLimit is computed before the candidate read so
           it can bind the read's own lower bound, then the store's list is unioned with every database
           a hole key already names (state is loaded above, for free). */
        var databases = await GetBackfillCandidateDatabasesAsync(serverId, floorLimit, state, cancellationToken, server.DisplayName);

        /* #5483, the twin of Darling's: a database the server no longer has is not a candidate. The list above is read
           from the rows this store holds, so a dropped database stayed in it until its rows aged out of the horizon,
           and every tick tried it and failed. Gated on the same AppliesTo that decides whether database_states is
           collected at all: Azure SQL DB has no snapshot by design, so the read would be a guaranteed no-op. */
        if (DatabaseStateCollector.Instance.AppliesTo(target))
        {
            /* The server's effective database_states interval (its own override or the default) sets how old a snapshot
               may be before the check ignores it. */
            var databaseStatesInterval = _scheduleManager.GetScheduleForServer(server.Id, DatabaseStateCollector.Instance.Name)?.FrequencyMinutes ?? 0;
            databases = await DropGoneBackfillDatabasesAsync(
                serverId, databases, floorLimit, cancellationToken, server.DisplayName, databaseStatesInterval);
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
                    await DeleteCollectorStateKeyAsync(serverId, QueryStoreBackfillState.StateCollectorName, QueryStoreBackfillState.HoleKeyPrefix + databaseName, cancellationToken);
                    continue;
                }

                var holeFloor = holeFrom > floorLimit ? holeFrom : floorLimit;
                if (_sliceFailures.IsSkipped(serverId, databaseName))
                {
                    (skipped ??= []).Add((databaseName, holeFloor, holeTo, true));
                    continue;
                }

                await RunCountedBackfillSliceAsync(server, serverId, target, databaseName, holeFloor, holeTo, isHole: true, cancellationToken);
                return true;
            }

            if (state.ContainsKey(QueryStoreBackfillState.DoneKeyPrefix + databaseName))
            {
                continue;
            }

            /* The derived ceiling: everything at or above the stored MIN shipped complete. Null
               means the live path has not made first contact for this database yet. */
            var storedFloor = await GetMinCollectedTimeForDatabaseAsync(
                serverId, QueryStoreCollector.Instance.TargetTable, "last_execution_time", "database_name", databaseName, floorLimit, cancellationToken, server.DisplayName);
            if (storedFloor is null)
            {
                continue;
            }

            if (storedFloor <= floorLimit)
            {
                await SaveCollectorStateAsync(serverId, QueryStoreBackfillState.StateCollectorName,
                    new Dictionary<string, string>(StringComparer.Ordinal)
                    {
                        [QueryStoreBackfillState.DoneKeyPrefix + databaseName] = nowUtc.ToString("o", CultureInfo.InvariantCulture)
                    }, cancellationToken);
                continue;
            }

            if (_sliceFailures.IsSkipped(serverId, databaseName))
            {
                (skipped ??= []).Add((databaseName, floorLimit, storedFloor.Value, false));
                continue;
            }

            await RunCountedBackfillSliceAsync(server, serverId, target, databaseName, floorLimit, storedFloor.Value, isHole: false, cancellationToken);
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
                if (_sliceFailures.LastFailureTicket(serverId, skipped[i].Database)
                    < _sliceFailures.LastFailureTicket(serverId, retry.Database))
                {
                    retry = skipped[i];
                }
            }

            await RunCountedBackfillSliceAsync(server, serverId, target, retry.Database, retry.Floor, retry.Ceiling, retry.IsHole, cancellationToken);
            return true;
        }

        return false;
    }

    /// <summary>Lite's staging boundary: the resolved query_store retention for this server (its
    /// own schedule override or the default), floored at 1 day — see the partial doc for why
    /// retention IS the right horizon here.</summary>
    internal TimeSpan BackfillHorizonFor(ServerConnection server)
    {
        var days = _scheduleManager.GetScheduleForServer(server.Id, QueryStoreCollector.Instance.Name)?.RetentionDays
            ?? BackfillFallbackRetentionDays;
        return TimeSpan.FromDays(Math.Max(1, days));
    }

    private async Task RunBackfillSliceAsync(
        ServerConnection server, int serverId, CollectorTargetInfo target, string databaseName,
        DateTime floorUtc, DateTime ceilingUtc, bool isHole, CancellationToken cancellationToken)
    {
        /* #2102: one slice queries at most the top MaxSliceSpan of the remaining range. The byte
           budget bounds what SHIPS, not what the query aggregates and sorts — an unchunked wide
           window on a big database times out at the command timeout every tick and the range never
           drains, the same row-cap-is-not-a-cost-cap flaw that wedged the live path. */
        /* #2111 adaptive shrink: after failed slices this server digs in narrower chunks until one fits
           its command timeout. #4771: a completed slice keeps the span that fit instead of swinging back to
           the width that just timed out; a run of them widens it one step. */
        var sliceSpan = _sliceSpans.Current(serverId);
        var sliceFloor = QueryStoreBackfillState.BoundSliceFloor(floorUtc, ceilingUtc, sliceSpan);

        if (SliceOverrideForTests is { } sliceOverride)
        {
            await sliceOverride(databaseName, sliceSpan);
            return;
        }

        var definition = QueryStoreCollector.Instance;
        var context = new CollectorContext
        {
            ServerId = serverId,
            ServerName = GetServerNameForStorage(server),
            CollectionTime = DateTime.UtcNow,
            Deltas = _deltaCalculator,
            Target = target,
            ExcludedDatabases = server.ExcludedDatabases?.ToArray() ?? Array.Empty<string>(),
            /* Lite never captures plan XML — its byte budget is query text alone. */
        };

        var timeout = definition.CommandTimeoutSecondsOverride ?? CommandTimeoutSeconds;
        var rows = new List<QueryStoreCollector.Row>();

        if (target.IsAzureSqlDb)
        {
            /* Azure arm: the window travels as command parameters on a per-database connection —
               same contract as Darling's, same shared BuildBackfillQuery. */
            context.CurrentDatabaseName = databaseName;
            var azurePlan = definition.BuildBackfillQuery(context, sliceFloor, ceilingUtc);
            using var dbConnection = await OpenAzureDatabaseConnectionAsync(server, databaseName, cancellationToken);
            using var dbCommand = new SqlCommand(azurePlan.Text, dbConnection) { CommandTimeout = timeout };
            AddCollectorParameters(dbCommand, azurePlan);
            using var dbReader = await dbCommand.ExecuteReaderAsync(cancellationToken);
            rows = await definition.ReadAsync(dbReader, context, cancellationToken);
        }
        else
        {
            using var sqlConnection = new SqlConnection(_serverManager.CredentialResolver.GetConnectionString(server));
            await sqlConnection.OpenAsync(cancellationToken);

            /* Same best-effort 10-second PRODUCTVERSION probe as the live enumeration path. */
            var probePlan = definition.BuildEnumerationProbe(context);
            if (probePlan is not null)
            {
                try
                {
                    using var probeCommand = new SqlCommand(probePlan.Text, sqlConnection) { CommandTimeout = 10 };
                    var probeResult = await probeCommand.ExecuteScalarAsync(cancellationToken);
                    if (probeResult is not null && probeResult != DBNull.Value)
                    {
                        context.EnumerationProbeResult = probeResult;
                    }
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    _logger?.LogDebug("Backfill version probe on '{Server}' failed; using defaults: {Error}",
                        server.DisplayName, ex.Message);
                }
            }

            var plan = definition.BuildBackfillPerItemQuery(databaseName, context, sliceFloor, ceilingUtc);
            using var command = new SqlCommand(plan.Text, sqlConnection) { CommandTimeout = timeout };
            AddCollectorParameters(command, plan);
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
                    await RetireDugHoleRangeAsync(serverId, databaseName, sliceFloor, ceilingUtc, floorUtc, cancellationToken);
                }
                else
                {
                    await SaveCollectorStateAsync(serverId, QueryStoreBackfillState.StateCollectorName,
                        new Dictionary<string, string>(StringComparer.Ordinal)
                        {
                            [QueryStoreBackfillState.HoleKeyPrefix + databaseName] = await AddedHoleValueAsync(serverId, databaseName, floorUtc, sliceFloor, cancellationToken),
                            [QueryStoreBackfillState.DoneKeyPrefix + databaseName] = DateTime.UtcNow.ToString("o", CultureInfo.InvariantCulture)
                        }, cancellationToken);
                }

                _logger?.LogInformation(
                    "query_store backfill on '{Server}' [{Database}]: quiet chunk {Floor:o}..{Ceiling:o}, continuing below ({Range}).",
                    server.DisplayName, databaseName, sliceFloor, ceilingUtc, isHole ? "hole" : "tail");
                return;
            }

            if (isHole)
            {
                await RetireDugHoleRangeAsync(serverId, databaseName, floorUtc, ceilingUtc, floorUtc, cancellationToken);
            }
            else
            {
                await SaveCollectorStateAsync(serverId, QueryStoreBackfillState.StateCollectorName,
                    new Dictionary<string, string>(StringComparer.Ordinal)
                    {
                        [QueryStoreBackfillState.DoneKeyPrefix + databaseName] = DateTime.UtcNow.ToString("o", CultureInfo.InvariantCulture)
                    }, cancellationToken);
            }

            _logger?.LogInformation(
                "query_store backfill on '{Server}' [{Database}]: nothing retained below {Ceiling:o} — {Range} complete.",
                server.DisplayName, databaseName, ceilingUtc, isHole ? "hole" : "tail");
            return;
        }

        /* Backdated to the slice ceiling — rows land beside their own activity, and retention/
           archival age them on the same clock as live rows. One batch, the shared appender path. */
        int written;

        /* The read lock, unlike a collector's write: the backfill runs outside the collection gate, so this lock is
           what a reopen after a fatal error waits for, and what keeps this write out of the open's index rebuild. */
        using (_duckDb.AcquireReadLock(cancellationToken))
        using (var duckConnection = _duckDb.CreateConnection())
        {
            await duckConnection.OpenAsync(cancellationToken);
            written = WriteBatch(duckConnection, definition, rows, serverId, context.ServerName, ceilingUtc, context);
            written -= RemoveStoredBackfillCopies(duckConnection, serverId, databaseName, ceilingUtc);
        }

        /* #6254: backfill rows feed the ship guard, so a later look-back read that meets the same key with the same or an
           older state drops it. Only a database the guard already tracks: a plain database never reads with a look-back. */
        if (QueryStoreStateFor(serverId).Guard is { } shipGuard && shipGuard.HasDatabase(databaseName))
        {
            shipGuard.RecordShipped(databaseName, rows);
        }

        var boundary = context.PerItemShippedBoundary;
        if (isHole)
        {
            /* A chunked slice's rows all sit at or above its own chunk floor, so a missing shipped
               boundary falls back to the chunk floor rather than deleting (#2102) — deletion under
               a bounded window would orphan the unexplored range below it. */
            var shippedTo = boundary ?? sliceFloor;
            await RetireDugHoleRangeAsync(serverId, databaseName, shippedTo > floorUtc ? shippedTo : floorUtc, ceilingUtc, floorUtc, cancellationToken);
        }
        else if (boundary is not null && boundary <= floorUtc)
        {
            await SaveCollectorStateAsync(serverId, QueryStoreBackfillState.StateCollectorName,
                new Dictionary<string, string>(StringComparer.Ordinal)
                {
                    [QueryStoreBackfillState.DoneKeyPrefix + databaseName] = DateTime.UtcNow.ToString("o", CultureInfo.InvariantCulture)
                }, cancellationToken);
        }

        _logger?.LogInformation(
            "query_store backfill on '{Server}' [{Database}]: shipped {Rows} rows ({ShippedMB:F1}MB) down to {Boundary:o} ({Range}, ceiling {Ceiling:o}).",
            server.DisplayName, databaseName, written,
            context.PerItemTextBytesShipped / (1024.0 * 1024.0),
            boundary ?? floorUtc, isHole ? "hole" : "tail", ceilingUtc);
    }

    /// <summary>
    /// Removes the rows a backfill slice just wrote that the store already held (#9352). Before the recorded holes were kept
    /// apart (<see cref="QueryStoreBackfillState.AddHole"/>), a catch-up clamp widened the database's one saved hole, so the
    /// dig restarted at the clamp point and walked ranges an earlier pass filled and ranges the live collector already stored.
    /// A slice whose save failed after its write can still be walked again. Two passes whose chunks line up write the same rows under the same stamp
    /// (exact copies), and passes that do not line up write the same rows under another stamp. Both inflate any total over raw
    /// rows, and the read side's dedup only hides them.
    ///
    /// <para>A row of the slice (stamped <paramref name="stamp"/>) goes when a row with a LOWER <c>collection_id</c> is equal to it
    /// in the dedup key and every measurement, <c>collection_time</c> aside: the copy that was stored first stays. Only rows equal
    /// in the measurements are removed, so a row whose interval has since gained executions is kept as the newer state.
    /// Returns the rows removed. This is the guard at the write.</para>
    /// </summary>
    internal static int RemoveStoredBackfillCopies(
        DuckDB.NET.Data.DuckDBConnection connection, int serverId, string databaseName, DateTime stamp)
    {
        var columns = new List<string>();
        using (var read = connection.CreateCommand())
        {
            read.CommandText = "SELECT column_name FROM information_schema.columns WHERE table_schema = 'main' AND table_name = 'query_store_stats' ORDER BY ordinal_position";
            using var reader = read.ExecuteReader();
            while (reader.Read())
            {
                columns.Add(reader.GetString(0));
            }
        }

        var key = QueryStoreSliceRepairService.KeyColumnsFor(columns);
        var same = QueryStoreSliceRepairService.DistinctSliceColumns(columns, key)
            .Where(c => !string.Equals(c, "collection_time", StringComparison.OrdinalIgnoreCase))
            .Select(c => $"o.{c} IS NOT DISTINCT FROM t.{c}");

        using var delete = connection.CreateCommand();
        delete.CommandText =
            "DELETE FROM query_store_stats AS t WHERE t.server_id = $1 AND t.database_name = $2 AND t.collection_time = $3 " +
            $"AND EXISTS (SELECT 1 FROM query_store_stats AS o WHERE o.collection_id < t.collection_id AND {string.Join(" AND ", same)}) " +
            "RETURNING t.execution_type_desc";
        delete.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = serverId });
        delete.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = databaseName });
        delete.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = stamp });

        /* #9994 part 2: the copies' pending rows go in the same transaction as the copies, so no refresh merges a row the store no longer holds.
           The caller's read lock keeps the refresh out until then. */
        using (var begin = connection.CreateCommand())
        {
            begin.CommandText = "BEGIN TRANSACTION";
            begin.ExecuteNonQuery();
        }

        try
        {
            var removed = 0;
            var removedRegular = 0;
            using (var deleted = delete.ExecuteReader())
            {
                while (deleted.Read())
                {
                    removed++;
                    if (!deleted.IsDBNull(0) && string.Equals(deleted.GetString(0), "Regular", StringComparison.Ordinal))
                    {
                        removedRegular++;
                    }
                }
            }

            var removedPending = PerformanceMonitorLite.Database.QueryStoreIntervalNewest.RemovePendingCopies(connection, serverId, databaseName, stamp);

            /* A Regular copy with no pending row was already merged into the newest table by a refresh (an earlier pass wrote the same stamp
               and a refresh ran before this removal). The newest table now names a collection_id the store no longer holds, and the cost
               statement's text lookup uses it. Not ready until a rebuild: it is rare, so no per-key repair. */
            if (removedRegular > removedPending)
            {
                PerformanceMonitorLite.Database.QueryStoreIntervalNewest.MarkNotReady(connection);
            }

            using var commit = connection.CreateCommand();
            commit.CommandText = "COMMIT";
            commit.ExecuteNonQuery();
            return removed;
        }
        catch
        {
            try
            {
                using var rollback = connection.CreateCommand();
                rollback.CommandText = "ROLLBACK";
                rollback.ExecuteNonQuery();
            }
            catch (DuckDB.NET.Data.DuckDBException)
            {
                /* no transaction left to roll back */
            }

            throw;
        }
    }

    /// <summary>Binds a CollectorQuery's parameters onto a SqlCommand — Lite's slice commands share
    /// the definition's typed parameters the same way the runner's command factory does.</summary>
    private static void AddCollectorParameters(SqlCommand command, CollectorQuery plan)
    {
        foreach (var p in plan.Parameters)
        {
            command.Parameters.Add(new SqlParameter(p.Name, System.Data.SqlDbType.DateTime2) { Value = p.Value ?? DBNull.Value });
        }
    }

    /// <summary>The candidate read's SQL text — a shared constant so the shape pin and the DuckDB
    /// fixture test assert the exact statement <see cref="GetBackfillCandidateDatabasesAsync"/> runs.
    /// #4197: the twin of Darling's <c>QueryStoreBackfill.CandidateSql</c>, so both SKUs keep one
    /// rule.</summary>
    internal const string CandidateSql =
        "SELECT DISTINCT database_name FROM query_store_stats WHERE server_id = $1 AND collection_time > $2 ORDER BY database_name";

    /// <summary>Databases that shipped query_store rows since <paramref name="floorLimit"/>, unioned
    /// with every database a hole key already names — the backfill universe. #4197: the twin of
    /// Darling's <c>QueryStoreBackfill.GetCandidateDatabasesAsync</c> — bound at the same
    /// <paramref name="floorLimit"/> the loop uses to decide whether a database still needs digging,
    /// then merged with <see cref="QueryStoreBackfillState.MergeHoleDatabases"/> so a database that
    /// has gone fully quiet does not lose a recorded hole. DuckDB has no chunks to decompress, so the
    /// bound buys Lite nothing but the shared rule; see the PR body's measured table. #4772: a failed read
    /// logs one Warning for each run of failures (<see cref="QueryStoreBackfillReadFailureRuns"/>);
    /// <paramref name="serverLabel"/> names the server in it and falls back to the id.</summary>
    internal async Task<List<string>> GetBackfillCandidateDatabasesAsync(
        int serverId, DateTime floorLimit, IReadOnlyDictionary<string, string> state, CancellationToken cancellationToken, string? serverLabel = null)
    {
        var databases = new List<string>();
        try
        {
            /* The backfill runs outside the collection gate, so its reads take the read lock (see the slice's write). */
            using var readLock = _duckDb.AcquireReadLock(cancellationToken);
            using var conn = _duckDb.CreateConnection();
            await conn.OpenAsync(cancellationToken);
            using var cmd = conn.CreateCommand();
            cmd.CommandText = CandidateSql;
            cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = serverId });
            cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = floorLimit });
            using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                if (!reader.IsDBNull(0))
                {
                    databases.Add(reader.GetString(0));
                }
            }

            _readFailures.RecordSuccess(serverId);
        }
        catch (Exception ex)
        {
            /* #4772, the twin of Darling's catch: one Warning at the first failure of a run, the repeats at Debug.
               A cancelled read is a shutdown, not a failure: it neither warns nor starts a run. */
            if (ex is not OperationCanceledException && _readFailures.RecordFailure(serverId))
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
    /// one per database per run of the app rather than one per tick. In memory on purpose, like the ledgers.
    /// Trimmed each tick to the names still in the candidate list (see <see cref="DropGoneBackfillDatabasesAsync"/>),
    /// so it never outgrows the candidates.</summary>
    private readonly ConcurrentDictionary<(int ServerId, string Database), byte> _goneReported = new();

    /// <summary>#5483: failed gone-database checks, one Warning per run of failures like the other backfill reads.
    /// Its own instance, because the candidate read ends ITS run on every success and would otherwise end this
    /// one too, warning every tick.</summary>
    private readonly QueryStoreBackfillReadFailureRuns _goneCheckFailures = new();

    /// <summary>How many databases the server's gone-report set holds. For the tests that pin the trim.</summary>
    internal int GoneReportedCountForTests(int serverId) => _goneReported.Keys.Count(key => key.ServerId == serverId);

    /// <summary>
    /// #5483: removes from <paramref name="candidates"/> every database the server no longer has — the twin of
    /// Darling's <c>QueryStoreBackfill.DropGoneDatabasesAsync</c>, the same rule on the same shared SQL text
    /// (<see cref="QueryStoreBackfillState.NewestSnapshotSql"/>, <see cref="QueryStoreBackfillState.RowAtOrAfterSnapshotSql"/>).
    ///
    /// <para>The candidate list is read from the rows this store holds (<see cref="CandidateSql"/>), plus any database
    /// a hole key names, so a database dropped from the server stayed in it until its last row aged past the
    /// horizon, and every tick read its stored floor, opened a slice and failed with "database does not exist". The
    /// <c>collector_state</c> keys were never the cause: a failed slice writes none, and the orphan prune retires a
    /// dropped database's <c>done:</c> and <c>hole:</c> keys, but the candidate list does not read them.</para>
    ///
    /// <para>A candidate is gone when the newest <c>database_states</c> snapshot does not name it AND the store holds no
    /// row for it at or after that snapshot (the prune's freshness guard: a snapshot cannot judge a database created
    /// after it was taken). No snapshot, or one with no database names, drops nothing. A snapshot older than three
    /// times <paramref name="databaseStatesIntervalMinutes"/> (floor one hour,
    /// <see cref="QueryStoreBackfillState.IsSnapshotStale"/>) is unknown too: it still names a database dropped after
    /// it, and each probe for a database it misses would scan every chunk since it, every tick. A failed read keeps
    /// every candidate and logs one Warning for each run of failures, the rest at Debug. A database found gone
    /// forgets its in-memory failure counts.</para>
    /// </summary>
    internal async Task<List<string>> DropGoneBackfillDatabasesAsync(
        int serverId, List<string> candidates, DateTime floorLimit, CancellationToken cancellationToken, string? serverLabel = null,
        int databaseStatesIntervalMinutes = 0)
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
            /* The backfill runs outside the collection gate, so its reads take the read lock (see the slice's write). */
            using var readLock = _duckDb.AcquireReadLock(cancellationToken);
            using var conn = _duckDb.CreateConnection();
            await conn.OpenAsync(cancellationToken);

            var snapshotDatabases = new HashSet<string>(StringComparer.Ordinal);
            DateTime? newest = null;
            using (var snapshot = conn.CreateCommand())
            {
                snapshot.CommandText = QueryStoreBackfillState.NewestSnapshotSql;
                snapshot.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = serverId });
                snapshot.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = floorLimit });
                using var reader = await snapshot.ExecuteReaderAsync(cancellationToken);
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
                && !QueryStoreBackfillState.IsSnapshotStale(snapshotTime, DateTime.UtcNow, databaseStatesIntervalMinutes))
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
                    using var newer = conn.CreateCommand();
                    newer.CommandText = QueryStoreBackfillState.RowAtOrAfterSnapshotSql;
                    newer.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = serverId });
                    newer.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = database });
                    newer.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = snapshotTime });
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

    /// <summary>The derived backfill ceiling for one database, the mirror of
    /// <see cref="GetLastCollectedTimeForDatabaseAsync"/>. Null skips this tick; failure never invents
    /// a boundary. #4197: the twin of Darling's exact bounded form — see
    /// <c>QueryStoreBackfill.GetStoredFloorAsync</c> for why the EXISTS-then-bounded-MIN pair returns
    /// the same value an unbounded MIN would. #4772: a failed read logs one Warning for each run of failures
    /// for that database (<see cref="QueryStoreBackfillReadFailureRuns"/>); <paramref name="serverLabel"/>
    /// names the server in it and falls back to the id.</summary>
    internal async Task<DateTime?> GetMinCollectedTimeForDatabaseAsync(
        int serverId, string tableName, string columnName, string databaseColumnName, string databaseName, DateTime floorLimit, CancellationToken cancellationToken, string? serverLabel = null)
    {
        try
        {
            /* The backfill runs outside the collection gate, so its reads take the read lock (see the slice's write).
               #5377: each live read holds it in a scope that ends before the archive read, which takes the
               limiter first and then its own lock, so a read that waits for the limiter holds no lock. */
            bool liveHit;
            DateTime? liveMin = null;
            using (var readLock = _duckDb.AcquireReadLock(cancellationToken))
            {
                using var conn = _duckDb.CreateConnection();
                await conn.OpenAsync(cancellationToken);
                using var exists = conn.CreateCommand();
                exists.CommandText = $"SELECT 1 FROM {tableName} WHERE server_id = $1 AND {databaseColumnName} = $2 AND collection_time <= $3 LIMIT 1";
                exists.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = serverId });
                exists.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = databaseName });
                exists.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = floorLimit });
                liveHit = await exists.ExecuteScalarAsync(cancellationToken) is not null;

                /* #5377 (review F1): the live MIN is read HERE, before the archive read, whether or not the archive
                   turns out to need it. The two reads are no longer under one lock, and the combination is exact only
                   in this order: a hot row that moves to Parquet after this scope bumps the archive generation before
                   the archive read samples it, so the view is re-read and holds the row. Reading the live MIN after the
                   archive read missed a row that moved in between (the floor came out too high). */
                if (!liveHit)
                {
                    using var min = conn.CreateCommand();
                    min.CommandText = $"SELECT MIN({columnName}) FROM {tableName} WHERE server_id = $1 AND {databaseColumnName} = $2 AND collection_time > $3";
                    min.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = serverId });
                    min.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = databaseName });
                    min.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = floorLimit });
                    if (await min.ExecuteScalarAsync(cancellationToken) is DateTime dt)
                        liveMin = dt;
                }
            }

            /* The archive side (#5377 grouped): the oldest collection_time and the oldest value over the whole archived
               history for this database come out of the SAME per-table grouped read the watermark map uses (same table,
               value column and database column), so the backfill shares its cache and single flight and costs no
               per-database scan. A database the archive does not hold is absent from the map: null, null, as the old
               per-database read returned. A row at or before the limit exists exactly when the oldest collection_time
               is <= the limit; when none does, every archived row is newer than the limit, so the unbounded oldest value
               IS the bounded one. Live and archive combine as the lesser value / the OR of the two probes. */
            var map = await ReadArchivedDatabaseMapAsync(tableName, columnName, databaseColumnName, cancellationToken);
            map.TryGetValue((serverId, databaseName), out var archivedEntry);
            var archivedOldestCollection = archivedEntry.OldestCollection;
            var archivedMin = archivedEntry.OldestValue;

            if (liveHit || archivedOldestCollection <= floorLimit)
            {
                _readFailures.RecordSuccess(serverId, databaseName);
                return floorLimit;
            }

            _readFailures.RecordSuccess(serverId, databaseName);
            if (liveMin is DateTime l && archivedMin is DateTime a2)
                return l <= a2 ? l : a2;
            return liveMin ?? archivedMin;
        }
        catch (Exception ex)
        {
            /* #4772, the twin of Darling's catch: one Warning at the first failure of a run for this database. */
            if (ex is not OperationCanceledException && _readFailures.RecordFailure(serverId, databaseName))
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

    /// <summary>Deletes ONE collector_state key — the retirement path for a serviced or expired
    /// hole record (#2058), the DuckDB twin of Darling's DeleteCollectorStateKeyAsync. Best-effort:
    /// a failed delete leaves the row and the next tick re-derives the same verdict.</summary>
    protected async Task DeleteCollectorStateKeyAsync(
        int serverId, string collectorName, string stateKey, CancellationToken cancellationToken)
    {
        try
        {
            /* The write lock, as SaveCollectorStateAsync takes for the same table (#4343). The backfill runs outside
               the collection gate, so this lock is also what a reopen after a fatal error waits for. */
            using var writeLock = _duckDb.AcquireWriteLock();
            using var conn = _duckDb.CreateConnection();
            await conn.OpenAsync(cancellationToken);
            using var cmd = conn.CreateCommand();
            cmd.CommandText = "DELETE FROM collector_state WHERE server_id = $1 AND collector_name = $2 AND state_key = $3";
            cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = serverId });
            cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = collectorName });
            cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = stateKey });
            await cmd.ExecuteNonQueryAsync(cancellationToken);
        }
        catch (Exception ex)
        {
            _logger?.LogDebug(ex, "Deleting collector state {Key} for {Collector} failed; next tick re-derives", stateKey, collectorName);
        }
    }

    /// <summary>
    /// Retires one collector's per-database <c>collector_state</c> rows for databases the server no longer
    /// has (#2188) — the DuckDB twin of <c>DarlingCollectorRunner.PruneOrphanedDatabaseStateKeysSql</c>,
    /// same guards in DuckDB's dialect. <c>$1</c> server_id, <c>$2</c> collector_name, <c>$3</c> the key
    /// prefix, which is also what reconstructs each live database's key for the anti-join.
    ///
    /// <para><b>The existence list is <c>database_states</c>, not query_store's enumeration.</b> The
    /// enumeration is heavily filtered — ONLINE only, AG primaries only, the excluded-database filter, the
    /// vendor-name screen, <c>HAS_DBACCESS</c>, and a per-database probe that can fail — so a database
    /// missing from one cycle's items is far more often offline or unprobeable than dropped, and pruning on
    /// that absence would delete LIVE state on exactly the servers that keep databases parked. database_states
    /// is an unfiltered <c>SELECT ... FROM sys.databases</c>, which answers the only question asked here.
    /// Lite already reads the newest snapshot this same way in
    /// <c>LocalDataService.GetDatabaseStateDeviationsAsync</c>, which prunes auto-baselines for dropped
    /// databases — this is that established idiom applied to collector_state.</para>
    ///
    /// <para><b>The snapshot must be NEWER than the row it judges</b> (<c>updated_at &lt; newest</c>).
    /// Existing is not current: if database_states stops collecting, its newest snapshot freezes, and every
    /// database created after that instant is missing from it while being perfectly alive — presence alone
    /// would prune such a database's state on EVERY tick forever. A snapshot cannot judge a row written
    /// after it was taken. Both stamps are the service clock's UTC (<c>collectionTime</c> and
    /// <see cref="SaveCollectorStateAsync"/> both read <c>DateTime.UtcNow</c>). This also subsumes the
    /// empty-snapshot case for free: <c>&lt;</c> against a NULL MAX is NULL, so a server that has never
    /// collected database_states prunes nothing rather than everything.</para>
    ///
    /// <para><b>Which keys</b> comes from the SHARED <see cref="QueryStorePerDatabaseState.PrunableKeys"/>,
    /// deliberately including prefixes Lite never writes: running one no-op delete is what
    /// guarantees that enabling plan capture here later cannot quietly create an orphan class this forgot
    /// about. Best-effort like its siblings — a failed prune leaves the rows and the next tick retries.</para>
    /// </summary>
    private const string PruneOrphanedDatabaseStateKeysSql = @"
DELETE FROM collector_state
WHERE server_id = $1
AND   collector_name = $2
AND   starts_with(state_key, $3)
AND   updated_at < (SELECT MAX(collection_time) FROM database_states WHERE server_id = $1)
AND   NOT EXISTS
      (
          SELECT 1
          FROM database_states ds
          WHERE ds.server_id = $1
          AND   ds.collection_time = (SELECT MAX(collection_time) FROM database_states WHERE server_id = $1)
          AND   collector_state.state_key = $3 || ds.database_name
      )
RETURNING state_key";

    /// <summary>
    /// The Azure SQL DB variant (#2191) — the DuckDB twin of
    /// <c>DarlingCollectorRunner.PruneForeignDatabaseStateKeysSql</c>. Prunes every per-database state key
    /// that is not the ONE database this registration names.
    ///
    /// <para>No snapshot and no freshness guard, and that is the difference rather than an omission: the
    /// on-prem statement guards because a SNAPSHOT can be empty or stale, while the single legitimate name
    /// here comes from the connection string's own catalog, which is current by construction. #2191 asked for
    /// "an authoritative unfiltered sys.databases read from master, used only on the success path"; #2220
    /// removed the need for any master read on this path, which is what makes it reachable now.</para>
    /// </summary>
    private const string PruneForeignDatabaseStateKeysSql = @"
DELETE FROM collector_state
WHERE server_id = $1
AND   collector_name = $2
AND   starts_with(state_key, $3)
AND   state_key <> $3 || $4
RETURNING state_key";

    /// <summary>
    /// Runs <see cref="PruneOrphanedDatabaseStateKeysSql"/> for every shared owner/prefix pair, once per
    /// query_store cycle for one server — the same trigger and the same placement as Darling's, so the two
    /// cannot drift on WHEN they prune either.
    /// </summary>
    protected async Task<bool> PruneOrphanedQueryStoreDatabaseStateAsync(int serverId, CancellationToken cancellationToken)
    {
        try
        {
            using var conn = _duckDb.CreateConnection();
            await conn.OpenAsync(cancellationToken);
            var pruned = new List<string>();

            foreach (var (owner, prefix) in QueryStorePerDatabaseState.PrunableKeys)
            {
                using var cmd = conn.CreateCommand();
                cmd.CommandText = PruneOrphanedDatabaseStateKeysSql;
                cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = serverId });
                cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = owner });
                cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = prefix });

                /* RETURNING and a reader, not a rows-affected count (#2205). The only symptom of a WRONG
                   delete here is a silent refetch, so a bare number leaves nothing to diagnose it with — on
                   Lite you could see that three rows went without seeing WHICH databases' watermark and
                   backfill state was retired. Correctness already matched Darling exactly (same anti-join,
                   same freshness guard, pinned by the #2195 tests); this closes the FORENSICS gap. */
                using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    pruned.Add(reader.GetString(0));
                }
            }

            if (pruned.Count > 0)
            {
                /* Same shape and same fields as DarlingCollectorRunner's, so an operator reading either
                   SKU's log sees the same sentence. */
                _logger?.LogInformation(
                    "[server_id {ServerId}] pruned {Count} query_store state row(s) for database(s) no longer on the server: {Keys}",
                    serverId, pruned.Count, string.Join(", ", pruned));
            }

            return true;
        }
        catch (Exception ex)
        {
            _logger?.LogDebug(ex, "Pruning orphaned query_store database state failed; next cycle retries");
            return false;
        }
    }

    /// <summary>#4660: when the orphaned per-database state prune last succeeded, per server.</summary>
    private readonly System.Collections.Concurrent.ConcurrentDictionary<int, DateTime> _lastOrphanStatePruneUtc = new();

    /// <summary>#4660: the per-cycle entry: runs the prune when <see cref="OrphanStatePrune.IsDue"/> says so, and records
    /// only a success, so a failure is retried on the next cycle.</summary>
    protected async Task PruneOrphanedQueryStoreDatabaseStateIfDueAsync(int serverId, CancellationToken cancellationToken)
    {
        var now = DateTime.UtcNow;
        if (!OrphanStatePrune.IsDue(_lastOrphanStatePruneUtc.TryGetValue(serverId, out var last) ? last : null, now))
        {
            return;
        }

        if (await PruneOrphanedQueryStoreDatabaseStateAsync(serverId, cancellationToken))
        {
            _lastOrphanStatePruneUtc[serverId] = now;
        }
    }

    /// <summary>
    /// The Azure SQL DB arm of the #2188 prune (#2191) — Darling's twin is
    /// <c>PruneForeignQueryStoreDatabaseStateAsync</c>, same trigger, same placement, same shared
    /// <see cref="QueryStorePerDatabaseState.PrunableKeys"/> set, so the two cannot drift on which prefixes
    /// get pruned or when.
    ///
    /// <para>What it deletes today is mostly #2220's residue: before that fix each Azure registration swept
    /// every sibling database on the logical server and wrote a watermark for each under its own server_id.
    /// <c>collector_state</c> carries no retention, so unlike the collected rows those orphans would persist
    /// indefinitely rather than ageing out.</para>
    /// </summary>
    /// <param name="ownDatabase">The registration's own database. Callers must only reach here when it is
    /// non-empty — a registration naming none is a registration of the logical SERVER, and a single-name
    /// prune there would delete every live watermark it legitimately has.</param>
    protected async Task PruneForeignQueryStoreDatabaseStateAsync(
        int serverId, string ownDatabase, CancellationToken cancellationToken)
    {
        if (string.IsNullOrEmpty(ownDatabase))
        {
            return;
        }

        try
        {
            using var conn = _duckDb.CreateConnection();
            await conn.OpenAsync(cancellationToken);
            var pruned = new List<string>();

            foreach (var (owner, prefix) in QueryStorePerDatabaseState.PrunableKeys)
            {
                using var cmd = conn.CreateCommand();
                cmd.CommandText = PruneForeignDatabaseStateKeysSql;
                cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = serverId });
                cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = owner });
                cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = prefix });
                cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = ownDatabase });

                using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    pruned.Add(reader.GetString(0));
                }
            }

            if (pruned.Count > 0)
            {
                /* Same sentence as Darling's twin, so an operator reading either SKU's log sees one wording. */
                _logger?.LogInformation(
                    "[server_id {ServerId}] pruned {Count} query_store state row(s) belonging to databases other than this registration's [{Database}]: {Keys}",
                    serverId, pruned.Count, ownDatabase, string.Join(", ", pruned));
            }
        }
        catch (Exception ex)
        {
            _logger?.LogDebug(ex, "Pruning foreign query_store database state failed; next cycle retries");
        }
    }

    /// <summary>The hole value after <paramref name="fromUtc"/>..<paramref name="toUtc"/> joins the holes the database
    /// has recorded now (#9352). The tail's conversion to a hole reads the current value, since a clamp may have
    /// recorded a hole while the slice ran.</summary>
    private async Task<string> AddedHoleValueAsync(
        int serverId, string databaseName, DateTime fromUtc, DateTime toUtc, CancellationToken cancellationToken)
    {
        var existing = await GetCollectorStateAsync(serverId, QueryStoreBackfillState.StateCollectorName, cancellationToken);
        return QueryStoreBackfillState.AddHole(
            existing.TryGetValue(QueryStoreBackfillState.HoleKeyPrefix + databaseName, out var encoded) ? encoded : null, fromUtc, toUtc);
    }

    /// <summary>Takes the range a hole slice just dug out of the database's recorded holes and saves what is left, or
    /// deletes the key when nothing is (#9352). Reads the value as it is now, so a hole the live collector recorded
    /// while the slice ran stays.</summary>
    private async Task RetireDugHoleRangeAsync(
        int serverId, string databaseName, DateTime dugFromUtc, DateTime dugToUtc, DateTime floorUtc, CancellationToken cancellationToken)
    {
        await UpdateHoleStateAsync(
            serverId, QueryStoreBackfillState.HoleKeyPrefix + databaseName,
            encoded =>
            {
                if (encoded is null)
                {
                    /* A state read that fails finds no row, and the slice's own hole key was there when the scan found it. Writing
                       nothing leaves the hole as it was, where deleting it would lose the backfill opportunity. */
                    return (null, false);
                }

                var remaining = QueryStoreBackfillState.RemoveDugRange(encoded, dugFromUtc, dugToUtc, floorUtc);
                return remaining is null ? (null, true) : (remaining, false);
            },
            cancellationToken);
    }

    /// <summary>Reads a database's hole key, lets <paramref name="next"/> decide what it becomes, and writes that, all under ONE
    /// write lock hold (#9359). The slice's retirement and the live collector's hole recorder both change this key, and a read
    /// under one lock hold with the write under another let one of them overwrite what the other had just stored: the recorder
    /// put a serviced range back, or the slice dropped a hole recorded while it ran. <paramref name="next"/> returns the value to
    /// write, or a delete, or neither (null and false). Best-effort like the other collector_state writes.</summary>
    private async Task UpdateHoleStateAsync(
        int serverId, string key, Func<string?, (string? Value, bool Delete)> next, CancellationToken cancellationToken)
    {
        try
        {
            using var writeLock = _duckDb.AcquireWriteLock();
            using var conn = _duckDb.CreateConnection();
            await conn.OpenAsync(cancellationToken);

            string? current;
            using (var read = conn.CreateCommand())
            {
                read.CommandText = "SELECT state_value FROM collector_state WHERE server_id = $1 AND collector_name = $2 AND state_key = $3";
                read.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = serverId });
                read.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = QueryStoreBackfillState.StateCollectorName });
                read.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = key });
                current = await read.ExecuteScalarAsync(cancellationToken) as string;
            }

            var (value, delete) = next(current);
            if (value is null && !delete)
            {
                return;
            }

            using var write = conn.CreateCommand();
            write.CommandText = delete
                ? "DELETE FROM collector_state WHERE server_id = $1 AND collector_name = $2 AND state_key = $3"
                : "INSERT OR REPLACE INTO collector_state (server_id, collector_name, state_key, state_value, updated_at) VALUES ($1, $2, $3, $4, $5)";
            write.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = serverId });
            write.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = QueryStoreBackfillState.StateCollectorName });
            write.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = key });
            if (!delete)
            {
                write.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = value });
                write.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = DateTime.UtcNow });
            }

            await write.ExecuteNonQueryAsync(cancellationToken);
        }
        catch (Exception ex)
        {
            _logger?.LogDebug(ex, "Updating query_store backfill state {Key} failed; next tick re-derives", key);
        }
    }

    /// <summary>Loads the clamp entries a previous process stored for the server (#9359), once per server, before the cycle's
    /// first clamp decision. A failed read returns no rows, which is the memory-only behaviour: one possible re-walk after a restart.</summary>
    private async Task SeedQueryStoreClampReportsAsync(int serverId, CancellationToken cancellationToken)
    {
        if (_queryStoreClampReports.IsSeeded(serverId))
        {
            return;
        }

        _queryStoreClampReports.Seed(
            serverId, await GetCollectorStateAsync(serverId, QueryStoreBackfillState.StateCollectorName, cancellationToken));
    }

    /// <summary>Keeps the stored clamp entries current (#9359): the upsert for each clamped landed cycle and the delete for each first
    /// one that no longer clamps, all of a server's cycle under ONE write lock hold, so the cycle takes the DuckDB write lock once
    /// however many databases clamp. Best-effort like <see cref="RecordQueryStoreBackfillHoleAsync"/>: a failed write costs one
    /// possible re-walk after a restart, never wrong data, and its deletes are not confirmed, so the next cycle that does not clamp
    /// returns them again.</summary>
    internal async Task PersistQueryStoreLandedAsync(int serverId, IReadOnlyList<QueryStoreLandedChange> changes, CancellationToken cancellationToken)
    {
        if (changes.Count == 0)
        {
            return;
        }

        try
        {
            using var writeLock = _duckDb.AcquireWriteLock();
            using var conn = _duckDb.CreateConnection();
            await conn.OpenAsync(cancellationToken);
            foreach (var landed in changes)
            {
                using var cmd = conn.CreateCommand();
                cmd.CommandText = landed.Value is null
                    ? "DELETE FROM collector_state WHERE server_id = $1 AND collector_name = $2 AND state_key = $3"
                    : "INSERT OR REPLACE INTO collector_state (server_id, collector_name, state_key, state_value, updated_at) VALUES ($1, $2, $3, $4, $5)";
                cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = serverId });
                cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = QueryStoreBackfillState.StateCollectorName });
                cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = landed.Key });
                if (landed.Value is not null)
                {
                    cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = landed.Value });
                    cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = DateTime.UtcNow });
                }

                await cmd.ExecuteNonQueryAsync(cancellationToken);
            }

            _queryStoreClampReports.Confirm(serverId, changes);
        }
        catch (Exception ex)
        {
            _logger?.LogDebug(ex, "Storing the query_store clamp entries for server {ServerId} failed; a restart may re-walk a database once", serverId);
        }
    }

    /// <summary>Records a clamp-opened Query Store hole for the backfill worker (#2058), under the
    /// WORKER's collector_state name — added to the database's pending holes and merged only with one it
    /// overlaps, so a repeat outage cannot overwrite an unserviced one and cannot send the dig back over
    /// a range it already filled (#9352). Best-effort: a lost record is a lost backfill opportunity,
    /// never wrong data — the clamp WARNING already disclosed the hole. Darling's twin lives in
    /// DarlingCollectorRunner.</summary>
    private async Task RecordQueryStoreBackfillHoleAsync(
        int serverId, string databaseName, DateTime fromUtc, DateTime toUtc, CancellationToken cancellationToken)
    {
        try
        {
            /* #9359: read, merge and save under one write lock hold (UpdateHoleStateAsync), so a slice retiring a dug range cannot
               land between this read and this save and have its progress put back. */
            await UpdateHoleStateAsync(
                serverId, QueryStoreBackfillState.HoleKeyPrefix + databaseName,
                encoded => (QueryStoreBackfillState.AddHole(encoded, fromUtc, toUtc), false),
                cancellationToken);
        }
        catch (Exception ex)
        {
            _logger?.LogDebug(ex, "Recording query_store backfill hole for [{Database}] failed; the clamp WARNING remains the disclosure", databaseName);
        }
    }
}
