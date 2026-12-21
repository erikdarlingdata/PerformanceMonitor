/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Common;
using PerformanceMonitor.Common.QueryTags;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// Per-run outcome the worker logs (mirrors Lite's fetch/store phase split, #1180).
/// <see cref="Note"/>, which reaches <c>collection_log.error_message</c>, is COMPUTED from the two halves below and cannot be
/// assigned, so no caller can drop one half.
/// </summary>
/// <param name="Measurements">
/// The labelled counts the DEFINITION measured on the target (#3161), straight off <see cref="CollectorContext.Measurements"/>.
/// Required, not defaulted: most construction sites are early returns that never reached a definition's read, where
/// <see cref="CollectorContext.NoMeasurements"/> is the correct answer, and a default would let them stand in for the one success
/// site that must pass the real list.
/// </param>
/// <param name="SqlMs">
/// What lands in <c>collection_log.sql_duration_ms</c>: the driver's SQL slice for this run.
///
/// <para>Not a purely target-side figure (#3192). On the enumerated path it is the per-item stopwatch around the watermark
/// refresh plus the whole <c>readItem</c> closure, and for <c>query_store</c> that includes
/// <c>DarlingCollectorRunner.FetchAndStorePlansAsync</c> and <c>FetchAndStoreQueryTextAsync</c>, which probe and write the
/// STORE. One production run put 107,334 ms of a 124,972 ms <c>SqlMs</c> in the store.</para>
///
/// <para>Left blended rather than re-based: <see cref="CollectorCostAccumulator"/> sums it into <c>collect.collector_cost</c>, a
/// 90-day hourly series with no phase split, and re-basing would leave old and new rows meaning different things under a
/// self-alert with a 14-day baseline. <see cref="Mcp.DarlingDataReader.CollectionLogEntry.SqlStoreMs"/> derives the store share
/// from the V110 columns instead.</para>
///
/// <para>On the four AWS-API runs it is the fetch through AWS (#9523). <c>IngestRdsPlansAsync</c>,
/// <c>IngestRdsDeadlocksAsync</c>, <c>IngestRdsLogEventsAsync</c> and <c>IngestPgCpuAsync</c> send no collector query to the
/// target, and <c>DarlingCollectorRunner.RdsRunPhases</c> books the AWS calls, the two setting reads and the parse here, with the
/// store's own time in <see cref="StorageMs"/>.</para>
/// </param>
/// <param name="HostNote">
/// The note the RUNNER authored for a run worth explaining on its collection_log row: the RDS ingest outcome, the whole-cycle
/// budget, the probe-failure summary, the fan-out bookkeeping. Null on an ordinary run. It is only one half of what the column
/// receives, hence not named <c>Note</c>.
/// </param>
/// <param name="Fanout">
/// The per-database rollup for a run that fanned out, null for one that did not (#2472). Defaulted because most construction
/// sites are early returns that never fanned out. Only the success return must set it.
/// </param>
/// <param name="Abandoned">
/// True only for a cycle the #2673 whole-server wall-clock budget gave up on: nothing was stored and no watermark advanced. Its
/// own field because matching on the note's text would tie the collection_log status to a string meant to be reworded.
/// </param>
/// <param name="ServerPhasesMeasured">
/// True when the SERVER-SCOPED path stamped <paramref name="ServerOpenMs"/>/<paramref name="ServerDrainMs"/> (#2851). The
/// enumerated path gates its own split on <c>PerItemOpenMs &gt; 0</c>, which cannot tell "measured" from "non-zero", so a
/// genuinely instant open would suppress the split. Gate on the flag so a measured zero prints as zero.
/// </param>
/// <param name="ServerOpenMs">
/// Milliseconds the server-scoped <c>ExecuteReaderAsync</c> took, the part no client-side budget can shorten. Stamped from a
/// <c>finally</c> (#2816) so a throwing open still reports how long it ran instead of landing in the residual.
/// </param>
/// <param name="ServerDrainMs">
/// Milliseconds the server-scoped <c>ReadAsync</c> took, row streaming, which the read loop and any byte budget govern. Measured
/// so <paramref name="ServerOtherMs"/> is a real residual.
/// </param>
/// <param name="ServerWatermarkMs">
/// Milliseconds the server-scoped watermark read took. NOT part of the <see cref="SqlMs"/> decomposition: it runs before the
/// <c>sqlSlice</c> stopwatch starts, so folding it in would print a permanent <c>wm:0ms</c> and hide a store read #2796 measured
/// at 50 s cold. It is reported as its own figure.
/// </param>
public sealed record CollectorRunResult(
    int Rows,
    long SqlMs,
    long StorageMs,
    IReadOnlyList<CollectorMeasurement> Measurements,
    string? HostNote = null,
    FanoutCost? Fanout = null,
    bool Abandoned = false,
    bool ServerPhasesMeasured = false,
    long ServerOpenMs = 0,
    long ServerDrainMs = 0,
    long ServerWatermarkMs = 0,
    long ServerRowsRead = -1,
    long ServerBytesRead = -1,
    long ServerLastReadMs = -1,
    int? TargetSessionId = null,
    /* V110 (#2860): the per-database fetch split, summed across the fan-out. Passed in already ROLLED UP
       rather than as loose figures plus a flag, unlike the Server* members above, because the rollup is a
       cross-item accumulation the enumerated branch performs and this record cannot: the Server* pattern
       works only because those are single-shot stamps on one path. Same reasoning as FanoutCost, which
       arrives the same way for the same reason. */
    FetchPhaseCost? FetchPhases = null,
    /* #6254: the run's Query Store read-source summary (QueryStoreReplicaRouting.Summarize), written to collection_log.read_source;
       null for every other run and whenever no replica is set. */
    string? ReadSource = null)
{
    /// <summary>
    /// What this run puts in <c>collection_log.error_message</c>: the runner's <see cref="HostNote"/> then the definition's
    /// <see cref="Measurements"/>, composed through the shared <see cref="CollectorMeasurementNote.Compose"/> that Lite's
    /// <c>RunTelemetry.Note</c> also uses. Computed, not stored, so a definition-supplied count cannot be dropped by a host that
    /// never learned about it: a shared member wired into one runner reads as permanently empty in the other SKU and nothing fails
    /// to build.
    /// </summary>
    public string? Note => CollectorMeasurementNote.Compose(HostNote, Measurements);

    /// <summary>
    /// The part of <see cref="SqlMs"/> that is neither the open nor the drain: query building, command construction, the optional
    /// probe-failure rowset and the supplemental query. A residual, so the printed terms sum to <see cref="SqlMs"/> exactly (#2811).
    /// Clamped at zero because the phases run on separate stopwatches.
    /// </summary>
    public long ServerOtherMs => Math.Max(0, SqlMs - ServerOpenMs - ServerDrainMs);

    /// <summary>
    /// The three phase figures as one value for the collection_log write (V108), or NULL when this path did not measure them.
    /// Gated on <see cref="ServerPhasesMeasured"/> so a genuinely instant open records as 0.
    ///
    /// <para>One value so a caller cannot persist half a split. <see cref="ServerOtherMs"/> is absent: it is a residual against
    /// <see cref="SqlMs"/>, and a stored copy could drift from the column it completes. Narrowing to int matches the collection_log
    /// columns, and the #2673 wall-clock budget abandons the cycle at 120 seconds.</para>
    /// </summary>
    public ServerPhaseCost? ServerPhases => ServerPhasesMeasured
        ? new ServerPhaseCost((int)ServerOpenMs, (int)ServerDrainMs, (int)ServerWatermarkMs)
        : null;

    /// <summary>
    /// What the drain actually delivered (V109, #2864), or NULL when this path did not measure it. Gated on
    /// <see cref="ServerPhasesMeasured"/>, since the counting reader is installed where the phase stopwatches are. One value, like
    /// <see cref="ServerPhases"/>: a row count means little without the last-read reading, which says whether rows were still
    /// arriving when the budget fired.
    /// </summary>
    public DrainForensics? Drain => ServerPhasesMeasured
        ? new DrainForensics(ServerRowsRead, ServerBytesRead, ServerLastReadMs, TargetSessionId)
        : null;
}

/// <summary>
/// What a server-scoped drain delivered, as persisted by V109 (#2864).
///
/// <para><c>rows_collected</c> is what a run STORED, so an abandoned cycle shows 0 whether the target sent nothing or sent 149 and
/// then went silent. These four keep that distinction. <paramref name="LastReadMs"/> carries the diagnosis: subtracted from the
/// drain it gives the time with nothing arriving, which separates a slow stream from a stalled one. -1 on any figure means
/// unmeasured or never-happened, never a real measurement.</para>
/// </summary>
public readonly record struct DrainForensics(long RowsRead, long BytesRead, long LastReadMs, int? TargetSessionId);

/// <summary>
/// One server-scoped collector run's phase split, as persisted by V108: the open and the drain that decompose
/// <c>sql_duration_ms</c>, and the watermark read that does NOT (it runs before that stopwatch starts, see
/// <see cref="CollectorRunResult.ServerWatermarkMs"/>). All three or none, so a stored row is never an open without a drain.
/// </summary>
public readonly record struct ServerPhaseCost(int OpenMs, int DrainMs, int WatermarkMs);

/// <summary>
/// One fetch half's phase split, SUMMED across a run's fan-out, as persisted by V110 (#2860).
///
/// <para>The counts turn the durations into rates: <see cref="TargetMs"/> / <see cref="IdsAttempted"/> measured 31.65 ms/id
/// against production's cold plans where #2806's A/B saw about 1.6 ms/id on hot ones. #2902: the fetch carryover has no eviction,
/// so <see cref="IdsAttempted"/> beside <see cref="ProbeIds"/> is the only stored signal of a growing backlog.</para>
///
/// <para><c>other:</c> is absent (#2859's rule): a residual could drift from the parent it completes, and it measured 0.1% of
/// both fetches fleet-wide. <c>chunks</c> is absent as a batching artifact.</para>
/// </summary>
public readonly record struct FetchPhaseSums(int ProbeMs, int TargetMs, int WriteMs, int IdsAttempted, int ProbeIds);

/// <summary>
/// A run's plan-fetch and text-fetch phase sums (V110, #2860), each half null when THAT fetch never ran. The halves are
/// separately nullable because the log line emits its two sub-lines separately, so a run that fetched text but no plans stores
/// the text figures and leaves the plan ones NULL rather than five measured zeros. Within a half it is all-or-nothing.
/// </summary>
/// <param name="PlanPending">The Query Store plan fetch's pending set (V356, #11334), summed across the fan-out, or null when no database reported one. It is independent of
/// <paramref name="Plan"/>: a run whose every database found nothing to fetch ran no fetch, but it still owes a count, and zero is the answer.</param>
public readonly record struct FetchPhaseCost(FetchPhaseSums? Plan, FetchPhaseSums? Text, PlanFetchPending? PlanPending = null);

/// <summary>
/// What the plan fetch leaves owed after a run (V356, #11334): <paramref name="Pending"/> plans that qualify for a fetch and were not fetched, the age in seconds of the oldest
/// of them from first seen, and the <paramref name="LeftOut"/> unranked plans tracked that do not yet qualify. Counts sum across a run's databases, the age is the largest.
/// </summary>
public readonly record struct PlanFetchPending(int Pending, int OldestSeconds, int LeftOut);

/// <summary>
/// Accumulates a fan-out's PER-DATABASE fetch splits into one <see cref="FetchPhaseCost"/> of sums (V110, #2860).
///
/// <para>Sums, because the split is N:1 against this row (N &gt; 1 on 68.8% of <c>query_store</c> runs). V80's rollup answers
/// WHICH DATABASE and a sum answers WHICH PHASE, where an attribution would be 92.8% accurate with a 6.5 : 1 bias toward
/// blaming the target for the store probe.</para>
///
/// <para>Observed for EVERY completed item, not only the ones the log line prints: a quiet database can still pay real fetch
/// time, because #2902's carryover lets a pass with an empty batch drain ids deferred from an earlier one.</para>
/// </summary>
public sealed class FetchPhaseCostAccumulator
{
    /* long, then clamped on the way out. Each per-item figure is an int, but a 7-database fan-out summing
       them is arithmetic the accumulator does rather than the column, and a silent int overflow here would
       surface as a negative duration in the store - the one thing a duration column must never hold. */
    private long _planProbeMs, _planTargetMs, _planWriteMs, _planIds, _planProbeIds;
    private long _textProbeMs, _textTargetMs, _textWriteMs, _textIds, _textProbeIds;

    /* Per half, and set from the SAME condition the log line gates its two sub-lines on, so the stored
       population and the logged population are the same one. See V110's doc comment for why that is the
       right call here and the opposite of V108's MEASURED flag: a 0 ms open is a real event measured at
       zero, while a 0 ms fetch is a fetch that found nothing to do. */
    private bool _planRan, _textRan;

    /* #11334: the pending set, folded from every item that reports one and gated on that report alone, so a run of quiet databases says 0 and not nothing. */
    private bool _pendingKnown;
    private long _pending, _pendingOldest, _leftOut;

    /// <summary>
    /// Folds one completed item's per-database split into the run's totals. Reads the context's <c>PerItem*</c> members, which are
    /// live here: they are cleared at the START of the next item's read.
    /// </summary>
    public void Observe(CollectorContext context)
    {
        ArgumentNullException.ThrowIfNull(context);

        if (context.PerItemPlanFetchMs > 0)
        {
            _planRan = true;
            _planProbeMs += context.PerItemPlanProbeMs;
            _planTargetMs += context.PerItemPlanTargetMs;
            _planWriteMs += context.PerItemPlanWriteMs;
            _planIds += context.PerItemPlanIdsAttempted;
            _planProbeIds += context.PerItemPlanProbeIds;
        }

        if (context.PerItemPlanFetchPending is int pending)
        {
            _pendingKnown = true;
            _pending += pending;
            _pendingOldest = Math.Max(_pendingOldest, context.PerItemPlanFetchOldestSeconds ?? 0);
            _leftOut += context.PerItemPlanFetchLeftOut ?? 0;
        }

        if (context.PerItemTextFetchMs > 0)
        {
            _textRan = true;
            _textProbeMs += context.PerItemTextProbeMs;
            _textTargetMs += context.PerItemTextTargetMs;
            _textWriteMs += context.PerItemTextWriteMs;
            _textIds += context.PerItemTextIdsAttempted;
            _textProbeIds += context.PerItemTextProbeIds;
        }
    }

    /// <summary>
    /// The two halves, or null when NEITHER fetch ran in this run. Null says "this run performed no deferred fetch", not "its
    /// fetch was free".
    /// </summary>
    public FetchPhaseCost? Result =>
        _planRan || _textRan || _pendingKnown
            ? new FetchPhaseCost(
                _planRan ? Narrow(_planProbeMs, _planTargetMs, _planWriteMs, _planIds, _planProbeIds) : null,
                _textRan ? Narrow(_textProbeMs, _textTargetMs, _textWriteMs, _textIds, _textProbeIds) : null,
                _pendingKnown
                    ? new PlanFetchPending(
                        (int)Math.Min(_pending, int.MaxValue), (int)Math.Min(_pendingOldest, int.MaxValue), (int)Math.Min(_leftOut, int.MaxValue))
                    : null)
            : null;

    private static FetchPhaseSums Narrow(long probeMs, long targetMs, long writeMs, long ids, long probeIds) =>
        new((int)Math.Min(probeMs, int.MaxValue), (int)Math.Min(targetMs, int.MaxValue),
            (int)Math.Min(writeMs, int.MaxValue), (int)Math.Min(ids, int.MaxValue),
            (int)Math.Min(probeIds, int.MaxValue));
}

/// <summary>
/// Runs a shared collector definition against one monitored server and binary-COPYs the rows into Postgres, the Darling
/// counterpart of Lite's RemoteCollectorService.DefinitionRunner: AppliesTo skip, host-store watermarks, the three execution
/// paths (per-database Azure connections, enumeration with the optional scalar probe, plain single query with best-effort
/// supplemental), cancellation-aware per-item catches, and separated SQL/storage phase timing. Only the storage engine differs.
/// </summary>
[System.Diagnostics.CodeAnalysis.SuppressMessage("Design", "CA1001:Types that own disposable fields should be disposable",
    Justification = "#11365: the seed gate is a SemaphoreSlim that is only waited on with WaitAsync, which never creates its kernel wait handle, so there is nothing to release; the runner lives as long as the service.")]
public sealed partial class DarlingCollectorRunner
{
    private readonly NpgsqlDataSource _postgres;

    /// <summary>
    /// The query-tag sightings the collectors saw since the last map pass (#5985): the per-batch write path appends in memory and
    /// the map step flushes it (<see cref="QueryTagMapBuilder.RunMapPassAsync"/>).
    /// </summary>
    public QueryTagSightingBuffer QueryTagSightings { get; }
    private readonly CollectorDeltaCalculator _deltas;

    /* #9529: the estimated plans query_snapshots fetched recently, kept between runs so a statement that is still
       running is not asked for the same plan every minute. One per runner, like the delta calculator. */
    private readonly QuerySnapshotPlanCache _snapshotPlanCache = new();
    private readonly ILogger? _logger;

    /* Feeds CollectorContext.CapturePlanXml on every cycle — the query_stats / query_store
       collectors capture the execution plan when true (darling.json "capturePlans", default true).
       Lite never sets the context flag; this is what makes Darling the plan-capturing SKU. Read
       through a provider (not a captured bool) so a control-plane store reload of config_service's
       capture_plans is honored on the NEXT cycle without reconstructing the runner. #6771: this is the service-wide
       value; a server's own capture_plans (ServerRuntime.CapturePlans) wins over it when not null (CapturePlansFor). */
    private readonly Func<bool> _capturePlans;

    /* Feeds CollectorContext.CollectSchemaChangeEvents on every cycle — the default_trace_events
       collector drops its Object:Created/Altered/Deleted (schema DDL) slice when false (darling.json
       "collectSchemaChangeEvents", default true). Lite never sets the context flag, so it keeps
       collecting Object DDL. Read through a provider (not a captured bool) for symmetry with
       _capturePlans, so a future live reload is honored on the NEXT cycle without rebuilding. */
    private readonly Func<bool> _collectSchemaChanges;
    private readonly Func<bool> _compressPlanContent;

    /* #3953: the latest-snapshot-per-interval table's writer. One per runner, because it carries the per-server
       "coverage ensured" and "gap checked at" state that must outlive a cycle. */
    private readonly QueryStoreIntervalLatest _queryStoreIntervalLatest;
    private readonly QueryStoreIntervalWide _queryStoreIntervalWide;

    /* #4659: told before and after every Query Store batch write (see CopyBatchOnceAsync). Null = no reader is caching. */
    private readonly QueryStoreWriteFence? _queryStoreWriteFence;

    /* Feeds CollectorContext.TextByteBudgetOverride on every cycle (#2164) — the query_store collector's
       per-database text budget in MB (config_service.query_store_text_budget_mb, V59). Provider-read for
       the same reason as the two above: a store reload takes effect on the NEXT cycle without rebuilding
       the runner. Lite has no equivalent and keeps the collector's compile-time constant. */
    private readonly Func<int> _textBudgetMb;

    /* #6211: plans per database-hour and metric whose text and plan XML the query_store fetch pulls (config_service.query_store_fetch_top_n,
       V209). Provider-read at each fetch, so a store change takes effect on the next cycle with no restart. Zero or less, which is also what a
       caller that passes no provider gets, fetches every new plan: the behaviour before the setting. */
    private readonly Func<int> _queryStoreFetchTopN;

    /* #11788: darling.json "schemaFullReadDays", the period of the schema pass's optional full read. A file-only knob (an edit needs a restart),
       read through a provider like its siblings. Zero or less, which is also what a caller that passes no provider gets, is off. */
    private readonly Func<int> _schemaFullReadDays;

    /* Feeds the procedure_stats plan-capture cadence (#2862) — how many collection cycles pass between
       plan renders for that ONE collector. Provider-read for the same reason as the knobs above: the
       value is re-read on every cycle, so whichever source ends up feeding it is honored on the NEXT
       cycle without rebuilding the runner. 1 (and anything below) means capture on every cycle, which is
       byte-identical to the pre-#2862 collector. Lite has no equivalent and never sets CapturePlanXml at
       all, so it is unaffected either way. */
    private readonly Func<int> _procedureStatsPlanCycleInterval;

    /* #8146: the clamped xeRingBufferMaxEvents setting, which the XE session creates write and the loss note compares with. */
    internal int RingBufferMaxEvents { get; }

    /* #5158: whether query_stats defers its plan fetch (darling.json "queryStatsDeferredPlanFetch", default true).
       Off gives the inline plan capture exactly as before. Read through a provider on every cycle, but a file-only
       knob: darling.json is loaded once at start and nothing re-reads it, so an edit takes effect on the next
       RESTART. */
    private readonly Func<bool> _queryStatsDeferredPlanFetch;

    /* #5158: what this host knows of the statement plans it has already committed, one cache per server and per
       service lifetime. A restart starts empty (each server renders its plans once more); nothing seeds it from
       the store, because a probe costs more than the render it would save (#2831). */
    private readonly ConcurrentDictionary<int, PlanDigestCache<QueryStatsPlanKey>> _queryStatsPlanCaches = new();

    /* #8994: the plan digest this host committed for each statement shape (QueryStatsPlanShapeKey), one cache per server
       and per service lifetime, settled, evicted and aged out with _queryStatsPlanCaches. A row whose identity misses but
       whose shape hits links to the stored plan, so literal-only variants of an ad hoc statement store one plan, not one
       each. */
    private readonly ConcurrentDictionary<int, PlanDigestCache<QueryStatsPlanShapeKey>> _queryStatsShapeCaches = new();

    /* #7419: the text digests of statements whose text the store already holds, by the same plan identity, one cache per
       server for the service's lifetime (a restart starts empty and each server reads its kept rows' texts once more).
       Aged out at QueryStatsPlanCacheMaxAge like the plan cache. */
    private readonly ConcurrentDictionary<int, PlanDigestCache<QueryStatsPlanKey>> _queryStatsTextCaches = new();

    /// <summary>How long a plan identity may go unseen before the host forgets it (#5158).</summary>
    internal static readonly TimeSpan QueryStatsPlanCacheMaxAge = TimeSpan.FromHours(1);

    /// <summary>
    /// How long a procedure_stats module-plan identity may go unseen before the host forgets it (#5158). The same
    /// value as <see cref="QueryStatsPlanCacheMaxAge"/>, named for the collector that uses it so the two can move apart.
    /// </summary>
    internal static readonly TimeSpan ProcedureStatsPlanCacheMaxAge = QueryStatsPlanCacheMaxAge;

    /* #5158: procedure_stats' knob (darling.json "procedureStatsDeferredPlanFetch": off | shadow | on), read through a
       provider like its siblings. Null provider = off, the shipped default. */
    private readonly Func<string?> _procedureStatsDeferredPlanFetch;

    /* #5158: what this host knows of the module plans it has committed, per server; empty after a restart. */
    private readonly ConcurrentDictionary<int, PlanDigestCache<ProcedureStatsPlanKey>> _procedureStatsPlanCaches = new();

    /* #5367 review, A-L1: the mode each server's procedure_stats cache was last filled under. A shadow pass digests the
       plans its rows carry inline, which can be the whole-plan marker; an on pass would answer a hit on that entry with the
       marker's digest, and the row would store the marker until the entry expired. A switch clears the cache. */
    private readonly ConcurrentDictionary<int, ProcedureStatsPlanFetchMode> _procedureStatsPlanCacheModes = new();

    /* #9535: the query_stats plans each server's plan fetch skipped on their own, asked last on every later run until a
       command answers them. Bounded at the phase's MaxPlansPerRun; empty after a restart. */
    private readonly ConcurrentDictionary<int, PlanFetchLaterKeys<QueryStatsPlanKey>> _queryStatsPlanFetchLater = new();

    /* #9535: the same for procedure_stats, by plan handle (the plan phase and the deferred fetch share it: a handle is the
       same plan whichever of the two asks for it). Bounded at the phase's MaxPlansPerRun. */
    private readonly ConcurrentDictionary<int, PlanFetchLaterKeys<string>> _procedureStatsPlanFetchLater = new();

    /* #5158: how many capture cycles each server has run with the knob on or shadow. The cache's age limit counts these,
       so a cycle the cadence gate skips does not age an entry. */
    private readonly ConcurrentDictionary<int, long> _procedureStatsCaptureOrdinals = new();

    /* The unrecognized knob value already warned about, so the warning appears once per value rather than per cycle. */
    private string? _warnedProcedureStatsPlanFetchValue;

    /// <summary>
    /// Runs between query_stats' main query and its plan fetch, on the same target connection. A test uses it to
    /// age a plan out of the cache in that window. Null in production.
    /// </summary>
    internal Func<CancellationToken, Task>? BetweenPlanPhasesForTests { get; set; }

    /// <summary>The pool-size cap pg_buffer_usage applies, in buffers (#9508), for a test that cannot build a pool over the real cap. Null in production: the collector's own cap.</summary>
    internal long? PgBufferUsagePoolCapBuffersForTests { get; set; }

    /* Resolves the per-collector database scope (#3477) for one (collector, server) pair — the worker
       passes StoreConfigProvider.ResolveDatabaseScope over its live schedule overrides, so a store
       write to config_collector_schedules.databases is honored on the collector's NEXT run through the
       same reload beacon every other schedule column rides. Provider-shaped like its knob siblings:
       resolved ONCE per run, at dispatch, so one run cannot see two different scopes. Empty = unscoped. */
    private readonly Func<string, int, IReadOnlyList<string>> _databaseScope;

    /* The databases monitored as their own servers, for a runtime on an Azure SQL Database logical server
       (AzureMasterScope.SeparatelyMonitoredDatabases). Empty for every other runtime. */
    private readonly Func<ServerRuntime, IReadOnlyList<string>> _separatelyMonitoredDatabases;

    /// <summary>
    /// The #3477 database scope for one collector on one server: per-server row, then fleet row, then unscoped (empty). The same
    /// delegate the read loop resolves at dispatch, so the long-query trace and its read cannot disagree about scope.
    /// </summary>
    internal IReadOnlyList<string> DatabaseScopeFor(string collectorName, int serverId) => _databaseScope(collectorName, serverId);

    /* #7643: the cadence a collector runs at on one server, resolved live over the same overrides the dispatch reads. */
    private readonly Func<string, int, int> _collectorFrequencyMinutes;

    internal int CollectorFrequencyMinutesFor(string collectorName, int serverId) => _collectorFrequencyMinutes(collectorName, serverId);

    /* #8798: whether a collector is enabled on one server, resolved live over the same overrides the dispatch reads to skip a disabled one. */
    private readonly Func<string, int, bool> _collectorEnabled;

    internal bool CollectorEnabledFor(string collectorName, int serverId) => _collectorEnabled(collectorName, serverId);

    /// <summary>The databases monitored as their own servers, for this runtime. Empty unless it is an Azure SQL Database logical server.</summary>
    internal IReadOnlyList<string> SeparatelyMonitoredDatabasesFor(ServerRuntime server) => _separatelyMonitoredDatabases(server);

    /// <summary>
    /// Per-(server, collector) cycle counter for the #2862 plan-capture cadence. In memory and lost on restart: the fleet stagger
    /// comes from the server id (see <see cref="ShouldCapturePlanThisCycle"/>), not accumulated drift, so a fleet-wide restart
    /// cannot bunch every server onto one capture cycle. The only cost is that a server's first post-restart capture lands within
    /// one interval of the restart.
    /// </summary>
    private readonly ConcurrentDictionary<(int ServerId, string Collector), long> _planCadenceCycles = new();

    /// <summary>
    /// In-memory server-scoped watermark cache (#4197 part b): a hit skips the store's watermark reads for a (server, collector).
    /// Only definitions that declare a per-row watermark accessor
    /// (<see cref="ICollectorDefinition{TRow}.WatermarkValueAccessor"/> / <see cref="ICollectorDefinition{TRow}.NumericWatermarkValueAccessor"/>)
    /// participate: a null accessor means "don't cache", so <c>pg_cpu_utilization</c>, whose second writer
    /// (<c>Targets/RdsCpuIngestor.cs</c>) can move its watermark unseen, always reads fresh. See <c>ServerWatermarkCache</c>.
    /// </summary>
    private readonly ServerWatermarkCache _watermarkCache = new();

    /// <summary>
    /// Exact per-(server, database) Query Store watermark cache for the enumerated per-item path and the Azure SQL Database
    /// per-database loop (#5514). The runner lives as long as the service and the backfill holds this same runner, so it sees every
    /// writer. See <see cref="DatabaseWatermarkCache"/> for the hit rule and the single-writer assumption.
    /// </summary>
    private readonly DatabaseWatermarkCache _databaseWatermarkCache = new();

    /// <summary>The Query Store seed read's side-table reader (#5684); it owns the fallback counter and log throttle.</summary>
    private readonly QueryStoreWatermarkReader _queryStoreWatermarkReader;

    internal QueryStoreWatermarkReader QueryStoreWatermarkSeedReader => _queryStoreWatermarkReader;

    /// <summary>The once-per-database-per-UTC-day throttle on the Query Store read's timed-out warning (#5813).</summary>
    private readonly QueryStoreReadTimeoutLog _queryStoreReadTimeouts = new();

    /// <summary>
    /// The per-database budget on the live Query Store runtime-stats read (#5813), <see cref="QueryStoreReadBudget.Budget"/>
    /// in production. Settable so a test can plant a slow read without waiting 30 seconds per database.
    /// </summary>
    internal TimeSpan QueryStoreReadBudgetSpan { get; set; } = QueryStoreReadBudget.Budget;

    /// <summary>The clock the timed-out warning's UTC day is read from (#5813); a test moves it across midnight.</summary>
    internal Func<DateTime> QueryStoreReadTimeoutClockForTests { get; set; } = static () => DateTime.UtcNow;

    /// <summary>The same once-per-database-per-UTC-day throttle, on the plan fetch's budget line (#5813).</summary>
    private readonly QueryStoreReadTimeoutLog _queryStorePlanFetchBudgetLog = new();

    /// <summary>
    /// The per-database, per-pass plan-XML fetch budget (#5813), <see cref="QueryStoreReadBudget.PlanFetchBudget"/> in
    /// production. Settable so a test can plant slow plans without waiting 30 seconds.
    /// </summary>
    internal TimeSpan QueryStorePlanFetchBudgetSpan { get; set; } = QueryStoreReadBudget.PlanFetchBudget;

    /// <summary>
    /// The wall clock query_stats' and procedure_stats' deferred plan fetch may spend before it stops asking for more
    /// plans (#9535), <see cref="BoundedPlanFetch.Budget"/> in production. Settable so a test can spend it at once.
    /// </summary>
    internal TimeSpan PlanFetchBudgetSpan { get; set; } = BoundedPlanFetch.Budget;

    /// <summary>
    /// Each database's last measured plan-fetch time per plan, in milliseconds (#5813), keyed like <see cref="_planFetchCarryover"/>.
    /// <see cref="QueryStoreReadBudget.PlanFetchWidth"/> sizes the next pass's chunks from it. In memory: a restart costs one pass
    /// at the full width, which the budget still bounds.
    /// </summary>
    private readonly ConcurrentDictionary<(int ServerId, string Database, string Collector), double> _planFetchMsPerPlan = new();

    /// <summary>The time per plan the next plan-fetch pass of one database will size its chunks from (#5813); null before
    /// its first measured pass. For tests.</summary>
    internal double? PlanFetchMsPerPlanForTests(int serverId, string database, string collector) =>
        _planFetchMsPerPlan.TryGetValue(FetchStateKey(serverId, database, collector), out var ms) ? ms : null;

    /// <summary>The same once-per-database-per-UTC-day throttle, on the text fetch's budget line (#6102).</summary>
    private readonly QueryStoreReadTimeoutLog _queryStoreTextFetchBudgetLog = new();

    /// <summary>
    /// The per-database, per-pass statement-text fetch budget (#6102), <see cref="QueryStoreReadBudget.TextFetchBudget"/> in
    /// production, separate from <see cref="QueryStorePlanFetchBudgetSpan"/>. Settable so a test can plant slow texts.
    /// </summary>
    internal TimeSpan QueryStoreTextFetchBudgetSpan { get; set; } = QueryStoreReadBudget.TextFetchBudget;

    /// <summary>
    /// Each database's last measured text-fetch time per id, in milliseconds (#6102), the text twin of
    /// <see cref="_planFetchMsPerPlan"/>, sizing the next pass's chunks (<see cref="QueryStoreReadBudget.TextFetchWidth"/>).
    /// </summary>
    private readonly ConcurrentDictionary<(int ServerId, string Database, string Collector), double> _textFetchMsPerText = new();

    /// <summary>The time per text id the next text-fetch pass of one database will size its chunks from (#6102); null before
    /// its first measured pass. For tests.</summary>
    internal double? TextFetchMsPerTextForTests(int serverId, string database, string collector) =>
        _textFetchMsPerText.TryGetValue(FetchStateKey(serverId, database, collector), out var ms) ? ms : null;

    /// <summary>The consecutive text-fetch failures a database carries into its next pass (#2776, #6102); 0 when none. For tests.</summary>
    internal int TextFetchFailuresForTests(int serverId, string database, string collector) =>
        _textFetchFailures.TryGetValue(FetchStateKey(serverId, database, collector), out var failures) ? failures : 0;

    /// <summary>
    /// #5813: adds a failed database's SQL slice to the run's blended SQL time on the Azure per-database loop, when the fault came
    /// before the straight path folded it. Stopped first, so the fault line printed next shows the same figure. Null means the
    /// fault came before the timed region began.
    /// </summary>
    private static void FoldFailedSlice(Stopwatch? sqlSlice, bool sliceFolded, ref long sqlMs)
    {
        if (sqlSlice is null || sliceFolded)
        {
            return;
        }

        sqlSlice.Stop();
        sqlMs += sqlSlice.ElapsedMilliseconds;
    }

    /// <summary>The plan-size estimate the next plan-fetch pass of one database will size its candidate cap from
    /// (#5813 review); null before its first pass. For tests.</summary>
    internal QueryStorePlanXmlState.PlanSizeEstimate? PlanSizeEstimateForTests(int serverId, string database, string collector) =>
        _observedPlanSize.TryGetValue(FetchStateKey(serverId, database, collector), out var estimate) ? estimate : null;

    /// <summary>
    /// #5813: one database's plan-XML fetch was bounded by <see cref="QueryStorePlanFetchBudgetSpan"/>, by a cut or by a predicted
    /// width that left ids for the next pass. Information once per database per UTC day, Debug after: it is the budget working,
    /// not a fault, and the ids not received stay in the backlog.
    /// </summary>
    private void NoteQueryStorePlanFetchBudget(
        ServerRuntime server, string databaseName, bool cut, int received, int deferred, int nextWidth, double? msPerPlan)
    {
        var how = cut ? "cut at" : "held to";
        var perPlan = msPerPlan is double ms ? ms.ToString("0", System.Globalization.CultureInfo.InvariantCulture) : "?";
        if (_queryStorePlanFetchBudgetLog.ShouldWarn(server.ServerId, databaseName, QueryStoreReadTimeoutClockForTests()))
        {
            _logger?.LogInformation(
                "query_store plan fetch on '{Server}' database [{Database}] {How} its {Budget} budget: {Received} plan(s) received, {Deferred} id(s) deferred to the next pass, next pass asks for {NextWidth} ({MsPerPlan} ms a plan). Logged once per database per UTC day.",
                server.Config.DisplayName, databaseName, how, EnumeratedCollectorDriver.DescribeBudget(QueryStorePlanFetchBudgetSpan),
                received, deferred, nextWidth, perPlan);
        }
        else
        {
            _logger?.LogDebug(
                "query_store plan fetch on '{Server}' database [{Database}] {How} its budget again today: {Received} received, {Deferred} deferred, next {NextWidth}.",
                server.Config.DisplayName, databaseName, how, received, deferred, nextWidth);
        }
    }

    /// <summary>
    /// #6102: the text twin of <see cref="NoteQueryStorePlanFetchBudget"/> for <see cref="QueryStoreTextFetchBudgetSpan"/>, with
    /// the same once-per-database-per-UTC-day Information then Debug logging.
    /// </summary>
    private void NoteQueryStoreTextFetchBudget(
        ServerRuntime server, string databaseName, bool cut, int received, int deferred, int nextWidth, double? msPerText)
    {
        var how = cut ? "cut at" : "held to";
        var perText = msPerText is double ms ? ms.ToString("0", System.Globalization.CultureInfo.InvariantCulture) : "?";
        if (_queryStoreTextFetchBudgetLog.ShouldWarn(server.ServerId, databaseName, QueryStoreReadTimeoutClockForTests()))
        {
            _logger?.LogInformation(
                "query_store text fetch on '{Server}' database [{Database}] {How} its {Budget} budget: {Received} text(s) received, {Deferred} id(s) deferred to the next pass, next pass asks for {NextWidth} ({MsPerText} ms an id). Logged once per database per UTC day.",
                server.Config.DisplayName, databaseName, how, EnumeratedCollectorDriver.DescribeBudget(QueryStoreTextFetchBudgetSpan),
                received, deferred, nextWidth, perText);
        }
        else
        {
            _logger?.LogDebug(
                "query_store text fetch on '{Server}' database [{Database}] {How} its budget again today: {Received} received, {Deferred} deferred, next {NextWidth}.",
                server.Config.DisplayName, databaseName, how, received, deferred, nextWidth);
        }
    }

    /// <summary>
    /// #5813: one database's live Query Store read ran out of <see cref="QueryStoreReadBudgetSpan"/>. Counts it in the run's
    /// fan-out cost under its plain name so <c>slowest_item</c> names it, and logs it at Warning once per database per UTC day
    /// (Debug after). Returns false, doing nothing, for any other exception.
    /// </summary>
    private bool NoteQueryStoreReadTimeout(ServerRuntime server, Exception exception, FanoutCostAccumulator fanout)
    {
        if (!QueryStoreReadBudget.ObserveTimeout(exception, fanout))
        {
            return false;
        }

        var timeout = (QueryStoreReadTimeoutException)exception;
        if (_queryStoreReadTimeouts.ShouldWarn(server.ServerId, timeout.Database, QueryStoreReadTimeoutClockForTests()))
        {
            _logger?.LogWarning(
                "query_store on '{Server}' timed out: {Message} Logged once per database per UTC day; every timeout is in that run's collection_log row.",
                server.Config.DisplayName, timeout.Message);
        }
        else
        {
            _logger?.LogDebug("query_store on '{Server}' timed out again today: {Message}", server.Config.DisplayName, timeout.Message);
        }

        return true;
    }

    /// <summary>
    /// When a server's live query_store collection last failed a per-database item, the backfill worker's yield-to-live signal
    /// (#2111), read through <see cref="LastQueryStoreItemFailureUtc"/> and judged by
    /// <see cref="QueryStoreBackfillState.ShouldYieldToLive"/>. Stamped only for query_store. In memory: a restart costs one
    /// backfill slice racing one live cycle once.
    /// </summary>
    private readonly ConcurrentDictionary<int, DateTime> _lastQueryStoreItemFailureUtc = new();

    /// <summary>#4660: when the orphaned per-database state prune last succeeded, per server.</summary>
    private readonly ConcurrentDictionary<int, DateTime> _lastOrphanStatePruneUtc = new();

    /* When each server's failed log_timezone read last logged at Warning (#4051 round-2 review, L-2). See
       LogTimezoneReadFailureLevel. In memory on purpose: a restart that warns once more is the right answer. */
    private readonly ConcurrentDictionary<int, DateTime> _logTimezoneReadWarnedUtc = new();

    /* #4053 part c1: the same throttle as _logTimezoneReadWarnedUtc, for TryReadPgLogUsesCsvlogAsync's own
       probe — its own dictionary because a target can fail one read and not the other (they run on separate
       throwaway connections), and LogTimezoneReadFailureLevel already takes the dictionary as a parameter
       for exactly this reuse (see LogTimezoneReadFailureLevelTests). */
    private readonly ConcurrentDictionary<int, DateTime> _pgLogUsesCsvlogReadWarnedUtc = new();

    /* #4053 review round 1 (item 5): the last good pgLogUsesCsvlog verdict this runner has seen for a
       server, kept so a probe failure can return IT rather than false. False is not a neutral fallback
       here the way it is for a target this route has never successfully read: on a target the route was
       already reading csvlog for, a transient connection or probe failure flipping the verdict to false
       would make the ingestor read the STDERR file instead, from that file's own (stale or absent) marker,
       and re-emit rows the csvlog route already stored under different text — the very duplication
       CommitResume's discipline exists to avoid. Runner-local and in-memory for the same reason every other
       per-server cache on this type is: a restart simply re-probes from nothing, which is the existing
       first-contact behaviour, not a regression. */
    private readonly ConcurrentDictionary<int, bool> _lastPgLogUsesCsvlogVerdict = new();

    /* #6875: where a per-database pass that spent its PassWallClockBudget stopped, per (server, collector): the last database
       it started. The next pass reads the databases after it first and wraps (PassBudget.ResumeOrder). A pass that covered every
       database removes its entry, so the next one starts at the first. In memory on purpose, like the caches around it: a restart
       begins at the first database, which only repeats the databases the pass before it already read. */
    private readonly ConcurrentDictionary<(int ServerId, string Collector), string> _passResumeAfter = new();

    /// <summary>The pass budget for one run of <paramref name="definition"/> on <paramref name="server"/>, and the databases in the order it
    /// reads them (#6875). A definition with no pass budget gets a null budget and the list as it came.</summary>
    internal (PassBudget? Budget, IReadOnlyList<string> Items) BeginPass(ICollectorSchemaInfo definition, int serverId, IReadOnlyList<string> items)
    {
        if (definition.PassWallClockBudget is not { } span)
        {
            return (null, items);
        }

        _passResumeAfter.TryGetValue((serverId, definition.Name), out var resumeAfter);
        return (new PassBudget(span), PassBudget.ResumeOrder(items, resumeAfter));
    }

    /// <summary>Keeps (or clears) the resume point after a pass and returns the stop note, null when the pass covered every database (#6875).</summary>
    internal string? EndPass(PassBudget? budget, ICollectorSchemaInfo definition, int serverId, string? stoppedAfter, int reached, int total)
    {
        if (budget is null)
        {
            return null;
        }

        if (stoppedAfter is null)
        {
            _passResumeAfter.TryRemove((serverId, definition.Name), out _);
            return null;
        }

        _passResumeAfter[(serverId, definition.Name)] = stoppedAfter;
        return PassBudget.StopNote(budget.BudgetSeconds, reached, total);
    }

    /* #4735: the (target, log-tail collector) pairs whose last cycle used every read start and was refused at each.
       A start inside a character is cured by one of the later starts. A byte that is invalid in the database
       encoding, anywhere in the 4 MB window, is refused at all four and would be again on every cycle, so while a
       pair is here its cycle makes one read at shift 0 and no retries. Only a read that succeeds removes it. Keyed
       as the binary-file grant is (ReadBinaryFileCacheKey), plus the collector. In memory on purpose, like the
       caches around it: a restart pays one four-read cycle and sets it again, the safe direction. */
    private readonly ConcurrentDictionary<(string Target, string Collector), byte> _pgLogRefusedAtEveryShift = new();

    /// <summary>The #2111 yield-to-live read side: null when the server has never failed a live
    /// query_store item this process lifetime.</summary>
    public DateTime? LastQueryStoreItemFailureUtc(int serverId)
        => _lastQueryStoreItemFailureUtc.TryGetValue(serverId, out var failure) ? failure : null;

    /// <summary>
    /// Consecutive live query_store failures per DATABASE, the adaptive-shrink signal (#2111): a member whose window keeps
    /// exceeding the command timeout gets a narrower catch-up window (<see cref="QueryStoreBackfillState.AdaptiveSpan"/>) until
    /// one fits, and the skipped range rides the hole records the clamp writes. Reset on the next successful item. In memory: a
    /// restart costs one full-width attempt.
    /// </summary>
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

    /// <summary>#6254: the per-server ship guard and capturing-secondary tracker, kept in memory for the life of the service.</summary>
    private readonly ConcurrentDictionary<int, QueryStoreServerReplicaState> _queryStoreReplicaStates = new();

    /// <summary>Test seam: the replica connection string for a server (null = none); the production builder needs a resolved secret.</summary>
    internal Func<ServerRuntime, string?>? QueryStoreReplicaConnectionStringOverrideForTests { get; set; }

    /// <summary>
    /// #6254: this run's replica state: the server's guard and tracker (seeded from the store on first use, #6279) and whether the
    /// server reads Query Store from a replica. Sets <see cref="CollectorContext.QueryStoreReplicaConfigured"/> so the primary
    /// enumeration returns the flush intervals the routing needs. Azure SQL Database never reads a replica.
    /// </summary>
    private async Task<QueryStoreReplicaRun> PrepareQueryStoreReplicaRunAsync(
        ServerRuntime server, CollectorContext context, CancellationToken cancellationToken)
    {
        var state = _queryStoreReplicaStates.GetOrAdd(server.ServerId, static _ => new QueryStoreServerReplicaState());
        if (!state.Seeded)
        {
            state.Seeded = true;
            try
            {
                /* The databases the store saw a non-primary replica_role for in the last 24 hours, with their newest collection_time. */
                await using var seedConnection = await _postgres.OpenConnectionAsync(StoreSessionNames.CollectorState, cancellationToken);
                await using var seedCommand = new NpgsqlCommand(
                    "SELECT database_name, max(collection_time) FROM collect.query_store_stats WHERE server_id = $1 "
                    + "AND collection_time > (now() AT TIME ZONE 'UTC') - interval '24 hours' "
                    + "AND replica_role IS NOT NULL AND lower(replica_role) <> 'primary' GROUP BY database_name", seedConnection);
                seedCommand.CommandTimeout = CommandTimeoutSeconds;
                seedCommand.Parameters.AddWithValue(server.ServerId);
                var seeds = new List<(string, DateTime)>();
                await using (var seedReader = await seedCommand.ExecuteReaderAsync(cancellationToken))
                {
                    while (await seedReader.ReadAsync(cancellationToken))
                    {
                        seeds.Add((seedReader.GetString(0), DateTime.SpecifyKind(seedReader.GetDateTime(1), DateTimeKind.Utc)));
                    }
                }

                state.Tracker.Seed(seeds);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                _logger?.LogDebug("query_store capturing-secondary seed for '{Server}' failed; detection starts at the first read: {Error}",
                    server.Config.DisplayName, ex.Message);
            }
        }

        var configured = !server.Target.IsAzureSqlDb && QueryStoreReplicaSetting.Normalize(server.Config.QueryStoreReplica) is not null;
        context.QueryStoreReplicaConfigured = configured;
        return new QueryStoreReplicaRun(state, configured, server.Target.IsAzureSqlDb);
    }

    /// <summary>#6254: one connection's AG redo rows (this server's own row per availability-group database), keyed by database.</summary>
    private static async Task ReadQueryStoreRedoAsync(
        ITargetProvider targetProvider, DbConnection connection, Dictionary<string, QueryStoreAgRedoState> into, CancellationToken cancellationToken)
    {
        using var redoCommand = CreateCollectorCommand(targetProvider, QueryStoreCollector.BuildRedoStateQuery(), connection, CommandTimeoutSeconds);
        using var redoReader = await redoCommand.ExecuteReaderAsync(cancellationToken);
        foreach (var (name, redo) in await QueryStoreCollector.ReadRedoStatesAsync(redoReader, cancellationToken))
        {
            into[name] = redo;
        }
    }

    /// <summary>
    /// #6254: opens the replica connection and reads its facts: the major version, the databases it can serve and the redo state
    /// on both sides. A failure leaves <see cref="QueryStoreReplicaRun.ReplicaUnavailable"/> set, so every database reads the
    /// primary and says why. It never fails the run.
    /// </summary>
    private async Task OpenQueryStoreReplicaAsync(
        QueryStoreReplicaRun run, ServerRuntime server, CollectorContext context, ITargetProvider targetProvider,
        DbConnection primaryConnection, CancellationToken cancellationToken)
    {
        try
        {
            run.PrimaryMajorVersion = context.EnumerationProbeResult is null
                ? 0
                : Convert.ToInt32(context.EnumerationProbeResult, CultureInfo.InvariantCulture);

            /* The primary's own AG rows first: they say which databases are in an availability group (the look-back and read_source apply
               to those), and a replica that cannot be reached must not hide that. */
            await ReadQueryStoreRedoAsync(targetProvider, primaryConnection, run.PrimaryRedo, cancellationToken);

            var replicaConnectionString = QueryStoreReplicaConnectionStringOverrideForTests?.Invoke(server)
                ?? DarlingServerConnector.ResolveQueryStoreReplicaConnectionString(server.Config, server.Target.IsAzureSqlDb, _logger);
            var replicaPlan = QueryStoreCollector.Instance.BuildReplicaEnumerationQuery(context);
            if (replicaConnectionString is null || replicaPlan is null)
            {
                run.ReplicaUnavailable = true;
                return;
            }

            run.Connection = targetProvider.CreateConnection(replicaConnectionString);
            await run.Connection.OpenAsync(cancellationToken);

            using (var versionCommand = CreateCollectorCommand(
                targetProvider, new CollectorQuery(QueryStoreCollector.ProductVersionProbeText), run.Connection, 10))
            {
                var version = await versionCommand.ExecuteScalarAsync(cancellationToken);
                run.ReplicaMajorVersion = version is null || version == DBNull.Value ? 0 : Convert.ToInt32(version, CultureInfo.InvariantCulture);
            }

            using (var listCommand = CreateCollectorCommand(targetProvider, replicaPlan, run.Connection, CommandTimeoutSeconds))
            using (var listReader = await listCommand.ExecuteReaderAsync(cancellationToken))
            {
                var listed = await QueryStoreCollector.ReadReplicaEnumerationAsync(listReader, cancellationToken);
                foreach (var database in listed.Databases)
                {
                    run.ReplicaFacts[database.Name] = database;
                }
            }

            await ReadQueryStoreRedoAsync(targetProvider, run.Connection, run.ReplicaRedo, cancellationToken);
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            _logger?.LogWarning(
                "query_store on '{Server}': the replica could not be read ({Message}); every database reads the primary this run.",
                server.Config.DisplayName, ex.Message);
            run.ReplicaUnavailable = true;
        }
    }

    private void OnQueryStoreItemSucceeded(int serverId, string database)
        => _consecutiveQueryStoreItemFailures.TryRemove((serverId, database), out _);

    /// <summary>
    /// Per-DATABASE observed plan-XML size estimate for the plan fetch's candidate sizing (#2312): the real average varies 11x
    /// across the fleet, so
    /// <see cref="QueryStorePlanXmlState.CandidatePlanCount(long?, long, bool, out bool)"/> learns it from each database's own
    /// passes instead of the 160KB first-contact seed. In memory: a restart costs one first-contact-sized pass.
    /// </summary>
    private readonly ConcurrentDictionary<(int ServerId, string Database, string Collector), QueryStorePlanXmlState.PlanSizeEstimate> _observedPlanSize = new();

    /// <summary>
    /// Per-database, per-COLLECTOR ids the activity-driven fetch (#2312) still owes the store, probed missing in an earlier cycle
    /// but deferred by the candidate cap or the byte budget (see <see cref="FetchStateKey"/> for why the collector is in the key,
    /// #2902). Carried in memory because the probe's input is each cycle's batch references, so a plan referenced once would never
    /// re-enter it. A restart forgets the debt, which is cheap for the literal-churn plans that dominate deferrals. Bounded: ids
    /// are 8 bytes.
    /// </summary>
    private readonly ConcurrentDictionary<(int ServerId, string Database, string Collector), long[]> _planFetchCarryover = new();

    /* #11334: when each id in the plan fetch carryover was first found owed, so the oldest pending plan's age survives the passes it waits through. Rewritten whole at the end of every
       pass that completes, so it holds only the ids the carryover still holds. */
    private readonly ConcurrentDictionary<(int ServerId, string Database, string Collector), Dictionary<long, DateTime>> _planFetchOwedSince = new();

    /// <summary>
    /// #11334: per (server, database), the plans that never ranked in the top-N fetch and the distinct intervals each was seen in. In memory
    /// only: a restart empties it, and the first Query Store run per server then starts a background seed from the store (#11365, <see cref="_persistentSeeded"/>).
    /// </summary>
    private readonly ConcurrentDictionary<(int ServerId, string Database), QueryStorePersistentPlans> _persistentPlans = new();

    /// <summary>#11365: the servers whose persistent-plan restart seed has been started in this process. Set before the read, so a failed seed is not retried by the next run.</summary>
    private readonly ConcurrentDictionary<int, byte> _persistentSeeded = new();

    /// <summary>#11365: the servers whose seed has started and not yet landed or ended. Their trackers record what a pass marks done, so the seed does not revive it.</summary>
    private readonly ConcurrentDictionary<int, byte> _persistentSeedPending = new();

    /// <summary>#11365: each server's background seed task, for <see cref="PersistentSeedTaskFor"/>.</summary>
    private readonly ConcurrentDictionary<int, Task<bool>> _persistentSeedTasks = new();

    /// <summary>
    /// #11365: lets one server's seed run at a time, so a service start does not put every server's cold read on the store at once. A seed waits here without its own
    /// deadline running, and gives the wait up quietly when <see cref="StopToken"/> is cancelled.
    /// </summary>
    private readonly SemaphoreSlim _persistentSeedGate = new(1, 1);

    /// <summary>
    /// #11365: cancelled when the service stops. The worker sets it to its stopping token right after it builds the runner. The background seed outlives the pass that started it, so it
    /// cannot use the pass's token (a per-item budget that is gone when the pass ends). Left at <see cref="CancellationToken.None"/> by a caller that never stops, such as a test.
    /// </summary>
    internal CancellationToken StopToken { get; set; }

    /// <summary>Test seam (#11365): awaited by a seed after it holds the gate and before it opens its connection, to hold the seed there.</summary>
    internal Func<int, Task>? SeedBeforeReadHook { get; set; }

    /// <summary>Test seam (#11365): called with the server id as a seed starts and before it waits for the gate.</summary>
    internal Action<int>? SeedQueuedHook { get; set; }

    /// <summary>The clock a seed reads its window from when its read starts (#11365), the UTC clock in production. A test moves it between queueing a seed and releasing the gate.</summary>
    internal Func<DateTime> PersistentSeedClockForTests { get; set; } = static () => DateTime.UtcNow;

    /// <summary>#11334: one database's persistent-plan counts. A test seeds earlier intervals through it, because a live Query Store takes hours to make six.</summary>
    internal QueryStorePersistentPlans PersistentPlansFor(int serverId, string databaseName)
    {
        var tracker = _persistentPlans.GetOrAdd((serverId, databaseName), static _ => new QueryStorePersistentPlans());
        if (_persistentSeedPending.ContainsKey(serverId))
        {
            /* #11365: a tracker made while the server's seed is in flight records what a pass marks done, like the ones the seed start listed. */
            tracker.BeginSeedRead();
        }

        return tracker;
    }

    /// <summary>Text twin of <see cref="_planFetchCarryover"/> — same deferral contract, keyed by query_id.</summary>
    private readonly ConcurrentDictionary<(int ServerId, string Database, string Collector), long[]> _textFetchCarryover = new();

    /// <summary>
    /// #7187: how many fetch attempts in a row threw for an id, for the ids a carryover holds. An attempt is a pass whose target
    /// read of the chunk holding the id threw, and a store-write throw counts against no id. A completed pass that issued the id
    /// resets its count, and a pass that did not issue it neither ends nor extends the run. Kept beside the carryover, a sorted
    /// <c>long[]</c> the retry reads in id order, so a throw can carry an id forward without a poison id staying at the head. Only
    /// ids with a count above zero have an entry.
    /// </summary>
    private readonly ConcurrentDictionary<(int ServerId, string Database, string Collector), Dictionary<long, int>> _planFetchThrowAttempts = new();

    /// <summary>
    /// #11334: <see cref="_planFetchThrowAttempts"/> for the persistent plans a pass admitted. They are never in the carryover, so their count is kept apart. An id that
    /// reaches <see cref="MaxFetchThrowAttempts"/> is forgotten by the persistent tracker and its entry goes.
    /// </summary>
    private readonly ConcurrentDictionary<(int ServerId, string Database, string Collector), Dictionary<long, int>> _planFetchPersistentThrowAttempts = new();

    /// <summary>Text twin of <see cref="_planFetchThrowAttempts"/>, keyed by query_id.</summary>
    private readonly ConcurrentDictionary<(int ServerId, string Database, string Collector), Dictionary<long, int>> _textFetchThrowAttempts = new();

    /// <summary>
    /// #7187: the throws an id survives in the carryover before it is dropped. Five matches how far the #2776 backoff narrows the
    /// width (to a sixteenth), so a pass that threw only because it was too wide has narrowed to a width that fits first.
    /// </summary>
    internal const int MaxFetchThrowAttempts = 5;

    /// <summary>The ids a database's plan fetch still owes the store. For tests.</summary>
    internal long[] PlanFetchCarryoverForTests(int serverId, string database, string collector) =>
        _planFetchCarryover.TryGetValue(FetchStateKey(serverId, database, collector), out var ids) ? ids : [];

    /// <summary>The query ids a database's text fetch still owes the store. For tests.</summary>
    internal long[] TextFetchCarryoverForTests(int serverId, string database, string collector) =>
        _textFetchCarryover.TryGetValue(FetchStateKey(serverId, database, collector), out var ids) ? ids : [];

    /// <summary>
    /// Memoizes <see cref="QueryStoreFetchProbe.TouchAndProbePlansAsync"/>'s verdict so a plan id recently confirmed
    /// resolved-and-current skips the store round trip (#3189, #3216). See <see cref="QueryStoreProbeCache"/> for the measurement
    /// and why it is not keyed per collector like the carryover dictionaries.
    /// </summary>
    private readonly QueryStoreProbeCache _planProbeCache = new();

    /// <summary>Text twin of <see cref="_planProbeCache"/> — same memoization, keyed by query_id.</summary>
    private readonly QueryStoreProbeCache _textProbeCache = new();

    /// <summary>The plan probe cache the plan fetch confirms into, for tests that read when an entry comes up for probing.</summary>
    internal QueryStoreProbeCache PlanProbeCacheForTests => _planProbeCache;

    /// <summary>The text probe cache the text fetch confirms into, for tests that read when an entry comes up for probing.</summary>
    internal QueryStoreProbeCache TextProbeCacheForTests => _textProbeCache;

    /// <summary>
    /// How long <see cref="_planProbeCache"/> / <see cref="_textProbeCache"/> trust a confirmed verdict. The same width as
    /// <see cref="QueryStoreLivenessTouchGuard.GuardHours"/>, the staleness the store's touch guard already accepts, so this cache
    /// changes how often a live reference pays the round trip, not the liveness contract.
    /// </summary>
    private static readonly TimeSpan s_probeCacheTtl = TimeSpan.FromHours(QueryStoreLivenessTouchGuard.GuardHours);

    /// <summary>
    /// Consecutive-failure count for the TEXT fetch (#2776), the input to its
    /// <see cref="QueryStorePlanXmlState.NarrowForFailures"/> call. A dictionary of its own because the text fetch has no
    /// estimator to hang it on (<c>DATALENGTH</c> on text is cheap). The plan side keeps its counter in
    /// <see cref="QueryStorePlanXmlState.PlanSizeEstimate"/>.
    /// </summary>
    private readonly ConcurrentDictionary<(int ServerId, string Database, string Collector), int> _textFetchFailures = new();

    /// <summary>
    /// The key every one of the four fetch-state dictionaries above is read and written under. The COLLECTOR is part of it (#2902).
    ///
    /// <para>The fetch's gate is a SKU flag (<see cref="CollectorContext.CapturePlanXml"/>,
    /// <see cref="CollectorContext.FetchQueryTextSeparately"/>), not a collector identity, so all five collectors on the enumerated
    /// path off Azure reach it, but only query_store can create this state (<see cref="ExtractPlanReferences"/> and its text twin
    /// extract nothing from other batches). Keyed by database alone, the other four drained query_store's deferred ids and had the
    /// fetch's wall clock recorded on their own <c>collection_log</c> row: about 346 s over 38 h on one host, with <c>probed = 0</c>
    /// and <c>ids &gt; 0</c>.</para>
    ///
    /// <para>Keeping the collector in the key holds the invariant in the data structure, instead of re-testing
    /// <c>definition.Name == query_store</c> at each call site. A method rather than an inline tuple so the #2902 pin drives the
    /// shipped construction. Ordinal comparison (the tuple's default for strings) matches the rest of this file.</para>
    /// </summary>
    internal static (int ServerId, string Database, string Collector) FetchStateKey(
        int serverId,
        string databaseName,
        string collectorName)
        => (serverId, databaseName, collectorName);

    /// <summary>
    /// Ids per IN-list statement for the plan fetch. Small because each id is a plan the server will DECOMPRESS to run the budget's
    /// running total, so the real bound is the candidate cap from <see cref="QueryStorePlanXmlState.CandidatePlanCount"/> and 400
    /// only keeps the SQL text a few KB.
    /// </summary>
    private const int PlanFetchIdsPerStatement = 400;

    /// <summary>Ids per IN-list statement for the text fetch. Larger than the plan side because
    /// DATALENGTH(query_sql_text) is cheap — no decompression — so the only cost is statement size.</summary>
    private const int TextFetchIdsPerStatement = 1000;

    public const int CommandTimeoutSeconds = 60;

    /// <summary>The one collector the #2862 cadence gate applies to. Named rather than inferred from
    /// &quot;does it capture plans&quot;, because query_stats, query_store, deadlocks and
    /// blocked_process_report all capture plans too and are deliberately NOT gated: this is a targeted
    /// response to one collector's measured cost, not a fleet-wide policy change.</summary>
    internal const string PlanCadenceGatedCollector = "procedure_stats";

    /// <summary>
    /// Whether a given cycle captures plan XML under the #2862 cadence. Pure (no clock, I/O or state) so the policy is
    /// unit-testable without a host.
    ///
    /// <para><paramref name="interval"/> at or below 1 captures on EVERY cycle.</para>
    ///
    /// <para>The phase is derived from the server id. A bare <c>ordinal % interval</c> would put every server on the SAME capture
    /// cycle, turning a steady load into a spike every fourth cycle and producing the 120 s wall-clock abandonments. Offsetting by
    /// <c>serverId % interval</c> spreads the fleet and survives a restart that resets the counters.</para>
    /// </summary>
    internal static bool ShouldCapturePlanThisCycle(long cycleOrdinal, int serverId, int interval)
    {
        if (interval <= 1)
        {
            return true;
        }

        /* Unsigned so a negative server id (none exist today, but the column is a signed integer and this
           must not throw or bias if one ever does) still lands in [0, interval). */
        var phase = (long)((uint)serverId % (uint)interval);
        return (cycleOrdinal + phase) % interval == 0;
    }

    /// <summary>
    /// The complete plan-capture decision for one collector on one server on this cycle: the SKU flag AND the #2862 cadence gate,
    /// what <see cref="CollectorContext.CapturePlanXml"/> is set from. One named seam so a test can reach it, since a bare
    /// <c>&amp;&amp;</c> in the context initializer is droppable by a refactor with every pin still green.
    /// </summary>
    internal bool ShouldCapturePlanXmlFor(string collectorName, int serverId, bool? serverCapturePlans) =>
        CapturePlansFor(serverCapturePlans) && ShouldCapturePlanForCollector(collectorName, serverId);

    /// <summary>
    /// #6771: whether plan XML is fetched for a server at all: the server's own <c>capture_plans</c> when it has one, else the
    /// service-wide setting, read live. An explicit false stops the fetch for that server with the service-wide setting on, and an
    /// explicit true keeps it with the setting off.
    /// </summary>
    internal bool CapturePlansFor(bool? serverCapturePlans) => serverCapturePlans ?? _capturePlans();

    /// <summary>
    /// #7419: whether query_stats reads its statement text in a second query. Every on-prem and RDS run does. Azure SQL Database
    /// keeps the text in its main query, as it keeps its inline plan, since its per-database path is not covered by the cache of
    /// statements the store already holds.
    /// </summary>
    internal static bool ShouldDeferTextFetchFor(string collectorName, CollectorTargetInfo target) =>
        string.Equals(collectorName, QueryStatsCollector.Instance.Name, StringComparison.Ordinal)
        && !target.IsAzureSqlDb;

    /// <summary>
    /// #5158: whether this run leaves plan XML out of its main query and fetches it in a second target query for only the plans
    /// the host has not committed. True for query_stats on a server-scoped target that captures plans, with the knob on. Azure SQL
    /// Database reads per database with no second query, so it keeps the inline capture.
    /// </summary>
    internal bool ShouldDeferPlanFetchFor(
        string collectorName, bool capturePlanXml, CollectorTargetInfo target, bool? serverCapturePlans) =>
        ShouldDeferPlanFetchFor(
            collectorName, capturePlanXml, target, ProcedureStatsPlanFetchModeFor(collectorName, target, serverCapturePlans));

    /// <summary>
    /// The same decision with procedure_stats' mode already resolved, so one run reads the knob and the capture setting
    /// once (see <see cref="StampPlanFetchFlags"/>).
    /// </summary>
    internal bool ShouldDeferPlanFetchFor(
        string collectorName, bool capturePlanXml, CollectorTargetInfo target, ProcedureStatsPlanFetchMode procedureStatsMode) =>
        capturePlanXml
        && ((string.Equals(collectorName, QueryStatsCollector.Instance.Name, StringComparison.Ordinal)
                && !target.IsAzureSqlDb
                && _queryStatsDeferredPlanFetch())
            || procedureStatsMode == ProcedureStatsPlanFetchMode.On);

    /// <summary>
    /// #5158: the two context flags that describe a run's plan fetch, resolved from ONE read of the knob and of the capture
    /// setting. The store reloads the capture setting live, so separate reads could disagree inside one run (shadow rows carrying
    /// inline plans, then an on-mode fetch run on them over an open reader). Everything after the stamp reads the mode back with
    /// <see cref="ProcedureStatsPlanFetchModes.OfRun"/>.
    /// </summary>
    internal (bool DeferPlanXmlFetch, bool PlanIdentityColumns) StampPlanFetchFlags(
        string collectorName, bool capturePlanXml, CollectorTargetInfo target, bool? serverCapturePlans)
    {
        var mode = ProcedureStatsPlanFetchModeFor(collectorName, target, serverCapturePlans);
        return (
            ShouldDeferPlanFetchFor(collectorName, capturePlanXml, target, mode),
            /* Shadow adds the identity columns after the inline plan on a capture cycle; on sends them every cycle, a
               gated one included, where they stand alone. */
            mode == ProcedureStatsPlanFetchMode.On
                || (mode == ProcedureStatsPlanFetchMode.Shadow && capturePlanXml));
    }

    /// <summary>
    /// #5158: the procedure_stats plan fetch mode for this run. Off for every other collector, while the host captures no plans,
    /// and on Azure SQL Database, where it is unverified whether <c>sys.dm_exec_query_stats</c> lists a module's statements, so the
    /// identity could not be trusted. An unrecognized knob value is off and warns once.
    /// </summary>
    internal ProcedureStatsPlanFetchMode ProcedureStatsPlanFetchModeFor(
        string collectorName, CollectorTargetInfo target, bool? serverCapturePlans)
    {
        if (!string.Equals(collectorName, PlanCadenceGatedCollector, StringComparison.Ordinal)
            || target.IsAzureSqlDb
            || !CapturePlansFor(serverCapturePlans))
        {
            return ProcedureStatsPlanFetchMode.Off;
        }

        var value = _procedureStatsDeferredPlanFetch();
        if (!ProcedureStatsPlanFetchModes.TryParse(value, out var mode))
        {
            if (!string.Equals(_warnedProcedureStatsPlanFetchValue, value, StringComparison.Ordinal))
            {
                _warnedProcedureStatsPlanFetchValue = value;
                _logger?.LogWarning(
                    "procedureStatsDeferredPlanFetch is '{Value}', which is not off, shadow or on; procedure_stats keeps its inline plan capture (#5158).",
                    value);
            }

            return ProcedureStatsPlanFetchMode.Off;
        }

        return mode;
    }

    /// <summary>
    /// The instance side of the #2862 cadence: advances this (server, collector) cycle counter and asks the pure policy. Returns
    /// true for every collector except <see cref="PlanCadenceGatedCollector"/>, whose counter is the only one allocated.
    /// </summary>
    private bool ShouldCapturePlanForCollector(string collectorName, int serverId)
    {
        if (!string.Equals(collectorName, PlanCadenceGatedCollector, StringComparison.Ordinal))
        {
            return true;
        }

        var interval = _procedureStatsPlanCycleInterval();
        if (interval <= 1)
        {
            return true;
        }

        /* AddOrUpdate returns the STORED value, so the first cycle for a (server, collector) is ordinal 0
           and each later cycle is one more. Concurrent sweeps of the same server do not overlap for one
           collector, but the dictionary is concurrent because different servers are swept in parallel. */
        var ordinal = _planCadenceCycles.AddOrUpdate((serverId, collectorName), 0L, static (_, previous) => previous + 1);
        return ShouldCapturePlanThisCycle(ordinal, serverId, interval);
    }

    private RepeatLogGate? _repeatLog;

    /// <summary>#7067: the gate for warnings repeated every cycle. The worker gives the runner its own, so both share one
    /// clock and one memory of what was logged; created on first use otherwise.</summary>
    internal RepeatLogGate RepeatLog
    {
        get => LazyInitializer.EnsureInitialized(ref _repeatLog, static () => new RepeatLogGate());
        set => _repeatLog = value;
    }

    /// <summary>
    /// #7067: the "failed in all N database(s)" line that precedes the surfaced first failure. When the fault is one the worker's
    /// warning gates (an extension that is not created, a grant that is not given), this line is gated too, on its own channel of
    /// the shared gate. Its key is the worker's fault identity (status, SqlState and explanation) plus the database count, so a
    /// changed cause or count logs at once and an unchanged one repeats once a day. The worker clears the gate when the collector
    /// succeeds. Any other fault is logged by the worker every cycle, so this line is too.
    /// </summary>
    internal void LogFailedInAllDatabases(ServerRuntime server, string collector, int count, Exception? firstFailure)
    {
        var name = server.Config.DisplayName;
        if (_logger is null
            || (GatedPostgresFaultKey(server, collector, firstFailure) is { } faultKey
                && !RepeatLog.ShouldLog(name, collector, RepeatLogChannel.FailedInAllDatabases, $"{faultKey}|failed in all {count} database(s)")))
        {
            return;
        }

        _logger.LogWarning("{Collector} failed in all {Count} database(s) on '{Server}'; surfacing the first failure",
            collector, count, name);
    }

    /// <summary>The worker's gate key for this fault (<c>status|sqlState|explanation</c>, as <see cref="DarlingWorker.LogPostgresFault"/>
    /// builds it) when the worker logs it through that method (a classified PostgreSQL fault other than a lock-timeout yield),
    /// the one warning that repeats only once a day. Null for every other fault.</summary>
    private static string? GatedPostgresFaultKey(ServerRuntime server, string collector, Exception? fault)
    {
        if (fault is not PostgresException pg)
        {
            return null;
        }

        var (status, explanation) = DarlingWorker.PostgresFaultOutcome(
            pg, collector, CollectorFaultDatabase.For(pg, server.ConnectedDatabase), server.PgStatStatementsExtension, server.Target.IsAurora, server.Target.IsAzurePostgres, server.Target.IsAwsRds);
        return status is "ERROR" or "YIELDED" ? null : $"{status}|{pg.SqlState}|{explanation}";
    }

    /// <param name="capturePlans">
    /// Live provider for the plan-capture flag; null defaults to always-on. The worker passes <c>() =&gt; config.CapturePlans</c>
    /// so a store reload takes effect next cycle.
    /// </param>
    /// <param name="collectSchemaChanges">
    /// Live provider for the schema-change (Object DDL) collection flag; null defaults to on. The worker passes
    /// <c>() =&gt; config.CollectSchemaChangeEvents</c> so a box can suppress the default-trace Object:Created/Deleted flood.
    /// </param>
    /// <param name="procedureStatsPlanCycleInterval">
    /// Live provider for the #2862 procedure_stats plan-capture cadence; null defaults to 1, which is every cycle.
    /// </param>
    public DarlingCollectorRunner(NpgsqlDataSource postgres, CollectorDeltaCalculator deltas, ILogger? logger = null, Func<bool>? capturePlans = null, Func<bool>? collectSchemaChanges = null, Func<int>? textBudgetMb = null, Func<bool>? compressPlanContent = null, Func<int>? procedureStatsPlanCycleInterval = null, Func<string, int, IReadOnlyList<string>>? databaseScope = null, PgLogHashKey? logHashKey = null, QueryStoreWriteFence? queryStoreWriteFence = null, Func<ServerRuntime, IReadOnlyList<string>>? separatelyMonitoredDatabases = null, Func<string?>? installId = null, Func<bool>? queryStatsDeferredPlanFetch = null, Func<string?>? procedureStatsDeferredPlanFetch = null, Func<int>? queryStoreFetchTopN = null, int? xeRingBufferMaxEvents = null, Func<string, int, int>? collectorFrequencyMinutes = null, Func<string, int, bool>? collectorEnabled = null, Func<int>? schemaFullReadDays = null)
    {
        RingBufferMaxEvents = RingBufferTarget.Clamp(xeRingBufferMaxEvents);
        _queryStoreFetchTopN = queryStoreFetchTopN ?? (() => 0);
        _schemaFullReadDays = schemaFullReadDays ?? (() => 0);
        _postgres = postgres ?? throw new ArgumentNullException(nameof(postgres));
        QueryTagSightings = new QueryTagSightingBuffer(postgres, logger);
        _queryStoreWriteFence = queryStoreWriteFence;
        _deltas = deltas ?? throw new ArgumentNullException(nameof(deltas));
        _logger = logger;
        _queryStoreWatermarkReader = new QueryStoreWatermarkReader(logger);
        _capturePlans = capturePlans ?? (() => true);
        /* Null provider = keep the collector's own compile-time budget (what Lite and every test does). */
        _textBudgetMb = textBudgetMb ?? (() => 0);
        _collectSchemaChanges = collectSchemaChanges ?? (() => true);
        /* #2171: plan_xml_compression provider — true = gzip into query_plan_gz (the default),
           false = 'none': plain text into query_plan_xml so direct-SQL consumers read it bare.
           The worker passes () => config.PlanXmlCompression == "gzip"; tests pass a constant. */
        _compressPlanContent = compressPlanContent ?? (() => true);
        _queryStoreIntervalLatest = new QueryStoreIntervalLatest(logger);
        _queryStoreIntervalWide = new QueryStoreIntervalWide(logger);
        /* Null provider = 1 = capture a plan on every cycle, i.e. the pre-#2862 behaviour. */
        _procedureStatsPlanCycleInterval = procedureStatsPlanCycleInterval ?? (() => 1);
        /* Null provider = the deferred plan fetch is on, the shipped default (#5158). */
        _queryStatsDeferredPlanFetch = queryStatsDeferredPlanFetch ?? (() => true);
        /* Null provider = procedure_stats keeps its inline plan capture, the shipped default (#5158). */
        _procedureStatsDeferredPlanFetch = procedureStatsDeferredPlanFetch ?? (() => ProcedureStatsPlanFetchModes.DefaultValue);
        /* Null provider = no scope for any collector = every database the server enumerates, which is
           what Lite's twin and every pre-#3477 test constructs. */
        _databaseScope = databaseScope ?? ((_, _) => Array.Empty<string>());
        /* #7643: null provider = every collector's shipped cadence (what the worker schedules by when no override is stored). */
        _collectorFrequencyMinutes = collectorFrequencyMinutes ?? ((name, _) => CollectorScheduleDefaults.All[name].FrequencyMinutes);
        /* #8798: null provider = every collector's shipped default (what the worker dispatches by when no override is stored). */
        _collectorEnabled = collectorEnabled ?? ((name, _) => CollectorScheduleDefaults.All[name].DefaultEnabled);
        _separatelyMonitoredDatabases = separatelyMonitoredDatabases ?? (_ => Array.Empty<string>());
        /* #4961: null provider = no install id, so no long-query session can be named (what a test that builds a runner
           without one gets). The worker passes the id it made at start. */
        _installId = installId ?? (() => null);
        _awsRoles = new Targets.AwsRoleCredentialCache(installId: () => _installId(), logger: logger);
        /* #4004: the store's log-hash key, loaded once by the worker at start and shared by every run that hashes log
           text (pg_log_events on both transports). Null = none could be used: those runs refuse, with the reason. */
        _logHashKey = logHashKey;
    }
}
