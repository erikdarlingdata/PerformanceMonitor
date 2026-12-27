/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Wait events by the query that waited, from <c>pg_wait_sampling</c> (#2603). <c>Activity</c> (idle background loops)
/// is excluded from the ranked set, and <c>is_idle_class</c> lets a read explain a quiet server.
/// <para><c>count</c> is SAMPLES, not milliseconds: a reader multiplies by the period. Cumulative since start or
/// reset, so a counter that goes backwards is a reset.</para>
/// <para>Cluster-wide with no <c>database_name</c>, as the profile has no database column (#2599,
/// <see cref="RunsPerDatabase"/> is false). <c>backend_count</c> is not a current count (#7428).</para>
/// <para>Two arms, one table (#3604). Without the extension the collector polls <c>pg_stat_activity</c>:
/// <see cref="SamplerSnapshotsPerCycle"/> one-second snapshots per cycle as one multi-statement command, accumulated in
/// <see cref="TallyStateKey"/>. It writes only changed series, the whole tally at <see cref="SamplerFullAtStateKey"/>
/// intervals, and a heartbeat row when nothing moved (#12233). The arm that ran is in <see cref="InstrumentStateKey"/>.
/// It is one definition because one collector writes one table.</para>
/// <para>The sampler is a 10% duty cycle, so short rare waits are under-counted. The 30 s window fits
/// <c>SweepPressureClassifier</c>'s body budget. Rows carry <c>sampled_ms</c> (#3691) so rate reads can correct it.</para>
/// <para>Each snapshot is its own statement after <c>pg_stat_clear_snapshot()</c>, because <c>pg_stat_activity</c> is
/// snapshotted once per transaction.</para>
/// <para>The sampler excludes its own backend and this service's other connections (by <c>application_name</c>).
/// A running backend is <c>CPU</c>/<c>Running</c>. <c>query_id</c> needs PostgreSQL 14+.</para>
/// <para>Aurora always takes the sampler arm, as it cannot preload <c>pg_wait_sampling</c> (#12055,
/// <see cref="UsesExtensionArm"/>). The two sources are never added together.</para>
/// </summary>
public sealed class PgWaitSamplingCollector : PostgresCollectorDefinitionBase<PgWaitSamplingCollector.Row>
{
    public static readonly PgWaitSamplingCollector Instance = new();

    private PgWaitSamplingCollector()
    {
    }

    /// <param name="EventType">Wait-event class. <c>Activity</c> never reaches here. Not waiting is
    /// <c>CPU</c>/<c>Running</c>.</param>
    /// <param name="QueryId">Joins <c>pg_statement_stats.queryid</c>. Zero means a background process. NULL means the
    /// target reports none (PostgreSQL 10 to 13 sampler arm, #6836).</param>
    /// <param name="SampleCount">A tally of observations, NOT a duration.</param>
    /// <param name="ProfilePeriodMs">Sampling period of the counts.</param>
    /// <param name="BackendCount">Distinct backends that contributed.</param>
    /// <param name="SampledMs">Observation this collection added (#3691). NULL on the extension arm. See
    /// <see cref="PayloadColumns"/>.</param>
    public readonly record struct Row(
        string? EventType,
        string? Event,
        long? QueryId,
        long SampleCount,
        int ProfilePeriodMs,
        int BackendCount,
        int? SampledMs);

    /* profile_period is read with the missing_ok form and defaulted rather than assumed: it is the
       module's own GUC, so it exists whenever the module is loaded, but a version that renamed it would
       otherwise take the whole collection down instead of degrading one column.

       Activity is excluded HERE rather than in the read, because a row that must never be ranked should not
       be stored and then remembered about. See the type header for the measurement behind that.

       queryid is NOT filtered. Unattributed waits are real waits, and dropping them would make the stored
       profile disagree with the server's own totals for no gain. */
    /* #2630: the SAME exclusion set the Aurora sibling applies, spliced from its single definition rather
       than restated. Excluding only 'Activity' here was measurably wrong the first time a target with real
       clients was profiled: ClientRead was 2,717,290 of 2,717,989 samples - 100.0% - and every real event
       rounded to zero. Client is the application idling on its socket and Timeout is a deliberate sleep;
       neither is the database doing anything, and both need a CLIENT to be idle before they dominate,
       which is why no container or CI run ever surfaced it.

       Quoted from a C# set rather than hardcoded so the two collectors cannot drift on what counts as a
       wait - they answer the same question from different sources, and #2625 tells operators to read this
       one INSTEAD of that one on stock PostgreSQL.

       coalesce FIRST, so a NULL event_type - a backend on CPU, this collector's distinctive signal -
       becomes 'CPU' and survives a filter that would otherwise be NULL and discard it. That is the same
       trap `IS DISTINCT FROM` was written for, one step further along. */
    private static readonly string IgnoredTypeList =
        string.Join(", ", PgWaitStatsCollector.IgnoredWaitTypes.OrderBy(t => t, StringComparer.Ordinal).Select(t => $"'{t}'"));

    /// <summary>AlloyDB workers with nothing to do: the cache prewarm worker between rounds (#13292) and a log replay worker waiting for
    /// its leader (#13296). Their types also hold real waits, so <see cref="IgnoredTypeList"/> does not cover them.</summary>
    private const string IdleWorkerEvents = "'BGUltraFastCachePrewarmPause', 'WalReplayWorkerWaitForLeader'";

    /// <summary>The state key under which the arm that ran records its <see cref="PgWaitInstrument"/> token
    /// (#3604), per server, every cycle — what the reads disclose as <c>instrument</c>.</summary>
    public const string InstrumentStateKey = "instrument";

    /// <summary>The state key holding the sampler arm's cumulative tally between cycles (#3604): one line per
    /// (event_type, event, query_id), tab-separated, count last. Text because <c>collector_state</c> is text;
    /// lines rather than JSON so the parser is a split and a bad line is one lost key rather than a lost
    /// tally. Capped at <see cref="SamplerTallyCap"/> keys.</summary>
    public const string TallyStateKey = "sampler_tally";

    /// <summary>The state key holding the time of the sampler arm's last whole-tally capture (#12233), round-trip UTC text.
    /// Set only by a capture that wrote the whole tally, and saved with the tally once the rows are written.</summary>
    public const string SamplerFullAtStateKey = "sampler_full_at";

    /// <summary>Minutes after which the sampler arm writes every key of its tally again (#12233). Between full captures a
    /// capture writes only the series its window moved, so a series that stays flat still has a row at least this often.</summary>
    public const int SamplerFullCaptureMinutes = 60;

    /// <summary>One-second snapshots per cycle on the sampler arm — the window is this many seconds. See the
    /// type header for why thirty and not the whole cycle.</summary>
    public const int SamplerSnapshotsPerCycle = 30;

    /// <summary>The sampler's period, stored in every row it writes as <c>profile_period_ms</c> so the read's
    /// samples-times-period estimate is right for this arm too.</summary>
    public const int SamplerPeriodMs = 1000;

    /// <summary>Most keys the tally keeps — the same 500 the extension arm's <c>LIMIT</c> ships. Past it the
    /// least-sampled keys are dropped; a dropped key seen again starts over, which the read shows as that
    /// one series resetting rather than as anything wrong with the others.</summary>
    public const int SamplerTallyCap = 500;

    /// <summary>The <c>application_name</c> this service's monitoring connections present, excluded from the
    /// sampler so the tool does not count its own collectors as the server's workload. Pinned equal to the
    /// connector's literal by test; this assembly cannot reference the service project.</summary>
    public const string ServiceApplicationName = "PerformanceMonitorDarling";

    /// <summary>The remediation connections' <c>application_name</c>, excluded for the same reason.</summary>
    public const string ServiceRemediationApplicationName = "PerformanceMonitorDarling-Remediation";

    /// <summary>
    /// One <c>pg_stat_activity</c> snapshot: a row per backend waiting on a counted wait or on CPU. Drops the generic
    /// <c>Extension</c>/<c>Extension</c> wait of non-client backends (#8916). Without <paramref name="hasQueryId"/> (before
    /// PostgreSQL 14) <c>query_id</c> is NULL, "not reported", not the 0 that means no statement (#6836).
    /// </summary>
    public static string SamplerSnapshotSql(bool hasQueryId) => @"
SELECT
    coalesce(a.wait_event_type, 'CPU')::text AS event_type,
    coalesce(a.wait_event, 'Running')::text  AS event,
    " + (hasQueryId ? "coalesce(a.query_id, 0)::bigint" : "NULL::bigint") + @"                AS query_id,
    a.pid::int                               AS pid
FROM pg_stat_activity AS a
WHERE a.pid <> pg_backend_pid()
  AND coalesce(a.application_name, '') NOT IN ('" + ServiceApplicationName + "', '" + ServiceRemediationApplicationName + @"')
  AND (a.wait_event_type IS NOT NULL OR a.state = 'active')
  AND coalesce(a.wait_event_type, 'CPU') NOT IN (" + IgnoredTypeList + @")
  AND coalesce(a.wait_event, '') NOT IN (" + IdleWorkerEvents + @")
  AND NOT (a.wait_event_type IS NOT DISTINCT FROM 'Extension' AND a.wait_event IS NOT DISTINCT FROM 'Extension'
           AND coalesce(a.backend_type, 'client backend') <> 'client backend')";

    /// <summary>
    /// The one-period sleep statement the sampler sends between snapshots. The batch builder and the log pipeline's
    /// slow-statement filter (<see cref="SamplerSleepLoggedText"/>) both read it (#12086).
    /// <para>InvariantCulture: StringBuilder.Append(double) uses the host culture, and a comma-decimal host would emit
    /// pg_sleep(0,5).</para>
    /// </summary>
    public static string SamplerSleepSql { get; } =
        SamplerSleepPrefix + (SamplerPeriodMs / 1000.0).ToString(System.Globalization.CultureInfo.InvariantCulture) + ")";

    private const string SamplerSleepPrefix = "SELECT pg_sleep(";

    /// <summary>
    /// The sleep statement as <c>pg_stat_statements</c> stores it (#12088): the period replaced by <c>$1</c>, the marker
    /// after one space. The store keeps the first call's whitespace, so a read compares with whitespace runs collapsed.
    /// Built from the same parts as <see cref="SamplerSleepSql"/> and <see cref="SamplerSleepLoggedText"/>.
    /// </summary>
    public static string SamplerSleepStoredText { get; } = SamplerSleepPrefix + "$1) " + PgOwnStatement.Marker;

    /// <summary>
    /// The sleep statement as an entry created before the own-statement marker stored it (#12088, #7681). The sampler calls
    /// the sleep 29 times a minute, so that entry is never evicted and stays on a server monitored before #7567 until the
    /// statistics are reset.
    /// </summary>
    public static string SamplerSleepUnmarkedStoredText { get; } = SamplerSleepPrefix + "$1)";

    /// <summary>
    /// The sleep statement as the target's log writes it (#12086): <see cref="SamplerSleepSql"/> carrying the own-statement
    /// marker. A <c>log_min_duration_statement</c> line with exactly this text is the service's own sleep.
    /// </summary>
    public static string SamplerSleepLoggedText { get; } = PgOwnStatement.Mark(SamplerSleepSql);

    /// <summary>
    /// SQL predicate, true when the row aliased <paramref name="statsAlias"/> is NOT the sampler's own sleep (#12088): an
    /// own entry whose stored text is <see cref="SamplerSleepStoredText"/> or <see cref="SamplerSleepUnmarkedStoredText"/>
    /// (#7567, #7681). An application's own <c>pg_sleep($1)</c> stays. The text test is the only text-store restriction so
    /// the planner anti-joins, and two cheap quals guard the regexp. <c>$</c> is <c>chr(36)</c> so no parameter scanner
    /// reads it as a bind.
    /// </summary>
    public static string NotSamplerSleepOnStats(string statsAlias)
    {
        System.ArgumentException.ThrowIfNullOrWhiteSpace(statsAlias);
        return "NOT EXISTS (SELECT 1 FROM collect.pg_statement_text AS slp WHERE slp.server_id = " + statsAlias + ".server_id "
            + "AND slp.queryid = " + statsAlias + ".queryid "
            + "AND slp.own_entries IS NOT NULL "
            + "AND left(slp.query_text, " + SamplerSleepPrefix.Length.ToString(System.Globalization.CultureInfo.InvariantCulture) + ") = '" + SamplerSleepPrefix + "' "
            + "AND regexp_replace(slp.query_text, '\\s+', ' ', 'g') IN ("
            + StoredTextLiteral(SamplerSleepStoredText) + ", " + StoredTextLiteral(SamplerSleepUnmarkedStoredText) + ") "
            + "AND jsonb_contains(slp.own_entries, "
            + "jsonb_build_array(jsonb_build_object('u', " + statsAlias + ".user_id, 'd', " + statsAlias + ".database_id))))";
    }

    private static string StoredTextLiteral(string text) =>
        "'" + text.Replace("$", "' || chr(36) || '", System.StringComparison.Ordinal) + "'";

    /// <summary>
    /// The sampler arm's whole cycle as ONE command: snapshot, then (sleep one period, clear the backend snapshot cache,
    /// snapshot) repeated <see cref="SamplerSnapshotsPerCycle"/> − 1 times. Statements in a batch run in order. Public so a
    /// test can count its statements against the constant.
    /// </summary>
    public static string SamplerBatchSql(bool hasQueryId)
    {
        var snapshot = SamplerSnapshotSql(hasQueryId);
        var statements = new System.Collections.Generic.List<string> { snapshot };
        for (var i = 1; i < SamplerSnapshotsPerCycle; i++)
        {
            statements.Add(SamplerSleepSql);
            statements.Add("SELECT pg_stat_clear_snapshot()");
            statements.Add(snapshot);
        }

        /* #7567: pg_stat_statements stores each statement of a batch on its own, so each carries its own marker
           (PgOwnStatement.Marker, trailing: a leading comment is cut from the stored text). Without it the sampler's
           pg_sleep is the top row of the view on a quiet server and Analysis reads it as the application's. */
        return PgOwnStatement.MarkBatch(statements);
    }

    private static string QueryText => @"
SELECT
    " + /* A NULL wait event means the backend was NOT waiting - it was on CPU. That is PostgreSQL's own
       convention (pg_stat_activity.wait_event_type is NULL for a running backend) and it is real signal
       worth keeping, but stored raw it renders as a BLANK row sitting near the top of a grid sorted by
       count. Measured on the live rig: 23 samples across 11 backends arrived exactly that way. Labelled
       here so the row says what it is; 'CPU' is not a wait_event_type PostgreSQL itself emits, so it
       cannot collide with a real one. */ @"
    coalesce(p.event_type, 'CPU')::text                      AS event_type,
    coalesce(p.event, 'Running')::text                       AS event,
    p.queryid::bigint                                        AS query_id,
    sum(p.count)::bigint                                     AS sample_count,
    coalesce(
        nullif(regexp_replace(
            coalesce(current_setting('pg_wait_sampling.profile_period', true), '10'),
            '[^0-9]', '', 'g'), '')::int,
        10)                                                  AS profile_period_ms,
    count(DISTINCT p.pid)::int                               AS backend_count
FROM pg_wait_sampling_profile AS p
WHERE coalesce(p.event_type, 'CPU') NOT IN (" + IgnoredTypeList + @")
  AND coalesce(p.event, '') NOT IN (" + IdleWorkerEvents + @")
GROUP BY coalesce(p.event_type, 'CPU'), coalesce(p.event, 'Running'), p.queryid
ORDER BY sum(p.count) DESC, coalesce(p.event_type, 'CPU'), coalesce(p.event, 'Running')
LIMIT " + SamplerTallyCap;

    public override string Name => "pg_wait_sampling";

    public override string TargetTable => "pg_wait_sampling";

    /// <summary>
    /// Any PostgreSQL target (13+, no version gate). A module never loaded raises <c>42P01</c>, recorded as
    /// <c>EXTENSION_MISSING</c> (#3240). Aurora is included: it takes the sampler arm (#12055,
    /// <see cref="UsesExtensionArm"/>).
    /// </summary>
    public override bool AppliesTo(CollectorTargetInfo target) => true;

    /// <summary>
    /// #12055: the extension arm only where the extension is created AND the target is not Aurora. Aurora cannot preload the
    /// module, so a stale <see cref="CollectorTargetInfo.HasPgWaitSamplingExtension"/> cannot send it to a table it cannot read.
    /// </summary>
    internal static bool UsesExtensionArm(CollectorTargetInfo target) =>
        target.HasPgWaitSamplingExtension && !target.IsAurora;

    /// <summary>
    /// Cluster-wide. The profile has no database column, so running per database would collect the same rows once per
    /// database and invite the false attribution #2599 removed elsewhere.
    /// </summary>
    public override bool RunsPerDatabase(CollectorTargetInfo target) => false;

    /// <summary>
    /// Preload needs a restart. <c>PgExtensionAvailabilityCollector</c>'s roster omits this dependency. Only the extension
    /// arm needs it (#3604), and it stays because the README pins it and a module dropped mid-connection raises
    /// <c>42P01</c>, classified <c>EXTENSION_MISSING</c>.
    /// </summary>
    public override IReadOnlyList<PgExtensionDependency> RequiredPgExtensions { get; } = new[]
    {
        new PgExtensionDependency("pg_wait_sampling", PgExtensionInstallKind.SharedPreloadLibraries),
    };

    /// <summary>
    /// #6888: only the extension arm reads pg_wait_sampling. The sampler arm (connect probe found the extension absent)
    /// runs without it, so a missing extension must not stop that run.
    /// </summary>
    public override bool ReadsPgExtension(PgExtensionDependency extension, CollectorContext context)
        => UsesExtensionArm(context.Target);

    /// <summary>
    /// The arm (#3604): the extension's profile when the connect probe found <c>pg_wait_sampling</c> created in this
    /// database, the service sampler's batch when it did not. Decided off <see cref="CollectorContext.Target"/>, the
    /// connect-time fact.
    /// </summary>
    public override CollectorQuery BuildQuery(CollectorContext context) =>
        UsesExtensionArm(context.Target)
            ? new CollectorQuery(QueryText.Replace(
                "FROM pg_wait_sampling_profile AS p",
                /* #6143: named by the extension's own schema; the monitoring connection's search_path is pg_catalog. */
                "FROM " + context.PgExtensionSchema("pg_wait_sampling") + ".pg_wait_sampling_profile AS p",
                StringComparison.Ordinal))
            : new CollectorQuery(SamplerBatchSql(HasQueryIdColumn(context.Target)));

    /// <summary>
    /// The sampler batch holds <see cref="SamplerSnapshotsPerCycle"/> − 1 seconds of deliberate sleep and the server buffers
    /// its results until the batch ends. 120 s leaves headroom for a loaded cluster where a snapshot can run long. It also
    /// applies to the extension arm, where the longer ceiling costs nothing.
    /// </summary>
    public override int? CommandTimeoutSecondsOverride => 120;

    /// <summary>
    /// Both arms record which instrument ran (<see cref="InstrumentStateKey"/>), and the sampler arm carries its cumulative
    /// tally between cycles (<see cref="TallyStateKey"/>). Declared so the host loads and persists them (#1962), because
    /// a MAX() over the table cannot recover a tally the table holds only as its last written value.
    /// </summary>
    public override IReadOnlyList<string> StateKeys { get; } = new[] { InstrumentStateKey, TallyStateKey, SamplerFullAtStateKey };

    /// <summary><c>pg_stat_activity.query_id</c> arrived in PostgreSQL 14. 0 is "unknown", which every gate
    /// here reads as newest.</summary>
    private static bool HasQueryIdColumn(CollectorTargetInfo target) =>
        target.PostgresMajorVersion == 0 || target.PostgresMajorVersion >= 14;

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("event_type", CollectorColumnType.Varchar),
        new CollectorColumn("event", CollectorColumnType.Varchar),
        /* BigInt, not Integer: queryid is a 64-bit hash and the measured values here run to nineteen
           digits (4654506383535020975 on the live rig). */
        new CollectorColumn("query_id", CollectorColumnType.BigInt),
        new CollectorColumn("sample_count", CollectorColumnType.BigInt),
        new CollectorColumn("profile_period_ms", CollectorColumnType.Integer),
        new CollectorColumn("backend_count", CollectorColumnType.Integer),
        /* V133 (#3691): how many milliseconds of the interval this collection actually WATCHED. The sampler
           arm stores profile_period_ms = 1000 and a cumulative tally, but it observes only
           SamplerSnapshotsPerCycle one-second snapshots (30 s) of each 300 s cycle, so a reader's natural
           "delta samples x period / interval" understates its wait rate by the duty cycle - roughly 10x - and
           nothing in the ROW said so (the instrument token is in collector_state, which the analysis reads
           cannot join). This is the denominator that read must use instead of the interval: snapshots
           actually read x SamplerPeriodMs, per row, every row of a collection carrying the same figure like
           profile_period_ms does. The extension arm writes NULL - the module samples in-engine for the whole
           interval, so the interval IS the observed time - and NULL means exactly today's arithmetic.

           Per row rather than a cumulative in state, deliberately: the observed window of one collection is a
           fact only that collection knows, a per-row value survives a tally reset or a cap-drop without a
           second counter to keep in step with the first, and a consumer wanting a window's total sums one
           value per collection_time between its endpoints. Appended LAST because an ALTER on an existing
           store can only append and the writer is positional. Written from this rung; read by nothing yet. */
        new CollectorColumn("sampled_ms", CollectorColumnType.Integer),
    };

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        if (!UsesExtensionArm(context.Target))
        {
            return await ReadSamplerAsync(reader, context, cancellationToken);
        }

        /* The arm that ran, recorded every cycle rather than once: a target that gains or loses the extension
           changes arm at its next connect, and the reads must follow on the next cycle, not the next restart. */
        context.PendingState[InstrumentStateKey] = PgWaitInstrument.ExtensionSampled;

        /* And the sampler's tally CLEARED, every cycle this arm runs (#3645 review). The host persists only
           the keys in PendingState, so an extension-arm cycle that left this key alone would leave the last
           sampler tally sitting in collector_state for as long as the extension stayed installed — and a
           target that later fell back to the sampler arm (extension dropped, a reconnect) would resume
           accumulating from a months-old baseline. Usually that reads as an honest counter_reset (the stale
           tally is smaller than the extension's cumulative counts); but if the extension's own profile had
           just been reset before the fallback, a stale-but-larger tally would look like continued monotonic
           growth with no reset flag, splicing two unrelated eras into one series. An empty tally is what
           ParseTally reads as "start over", so the fallback starts at zero and the read reports the reset. */
        context.PendingState[TallyStateKey] = string.Empty;

        var rows = new List<Row>();

        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new Row(
                EventType: reader.IsDBNull(0) ? null : reader.GetString(0),
                Event: reader.IsDBNull(1) ? null : reader.GetString(1),
                QueryId: reader.IsDBNull(2) ? 0 : reader.GetInt64(2),
                SampleCount: reader.IsDBNull(3) ? 0 : reader.GetInt64(3),
                /* Defaulted to the module's own default rather than 0: a zero period would make any
                   reader's count-to-time inference divide the workload into nothing. */
                ProfilePeriodMs: reader.IsDBNull(4) ? 10 : reader.GetInt32(4),
                BackendCount: reader.IsDBNull(5) ? 0 : reader.GetInt32(5),
                /* The extension observed the whole interval; there is no duty cycle to store (V133). */
                SampledMs: null));
        }

        return rows;
    }

    /// <summary>
    /// The sampler arm's read (#3604): tallies the four-column snapshot rows by (event_type, event, query_id), folds the
    /// window into the previous tally and emits CUMULATIVE values. It emits the moved series, the whole tally every
    /// <see cref="SamplerFullCaptureMinutes"/> or after another arm ran, or a heartbeat (#12233). One-column result sets
    /// (sleep, clear snapshot) are drained, so shape beats position. backend_count is the window's distinct pids, since
    /// pids recycle. <c>sampled_ms</c> is snapshots actually read × <see cref="SamplerPeriodMs"/> (#3691).
    /// </summary>
    internal static async ValueTask<List<Row>> ReadSamplerAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var window = new Dictionary<(string Type, string Event, long? QueryId), (long Samples, HashSet<int> Pids)>();
        var snapshots = 0;

        do
        {
            if (reader.FieldCount == 4)
            {
                snapshots++;
                while (await reader.ReadAsync(cancellationToken))
                {
                    var key = (
                        reader.IsDBNull(0) ? "CPU" : reader.GetString(0),
                        reader.IsDBNull(1) ? "Running" : reader.GetString(1),
                        reader.IsDBNull(2) ? (long?)null : reader.GetInt64(2));
                    var pid = reader.IsDBNull(3) ? 0 : reader.GetInt32(3);

                    if (!window.TryGetValue(key, out var seen))
                    {
                        seen = (0, new HashSet<int>());
                    }

                    seen.Pids.Add(pid);
                    window[key] = (seen.Samples + 1, seen.Pids);
                }
            }
            else
            {
                while (await reader.ReadAsync(cancellationToken))
                {
                }
            }
        }
        while (await reader.NextResultAsync(cancellationToken));

        var tally = ParseTally(context.State.TryGetValue(TallyStateKey, out var carried) ? carried : null);
        /* A series of an event the snapshot leaves out never moves again, and every full capture would write it. */
        foreach (var key in tally.Keys.Where(k => IdleWorkerEvents.Contains($"'{k.Event}'", StringComparison.Ordinal)).ToList())
        {
            tally.Remove(key);
        }

        /* #6836: a tally carried from a build that stored 0 for "not reported" on a target without the column.
           Fold those series into the NULL ones so the cumulative counts continue as one series rather than
           freezing at the old key and being written unchanged at every full capture. */
        if (!HasQueryIdColumn(context.Target))
        {
            foreach (var (key, count) in tally.Where(kv => kv.Key.QueryId == 0).ToList())
            {
                tally.Remove(key);
                var folded = (key.Type, key.Event, (long?)null);
                tally[folded] = tally.TryGetValue(folded, out var existing) ? existing + count : count;
            }
        }
        else
        {
            /* #6849: a target upgraded in place from PostgreSQL 13 to 14 now samples coalesce(query_id, 0), so a
               carried NULL series would stop growing and be written frozen at every full capture. Every reader differences
               this table per (type, event, query_id), so two cumulative counts are never added. A NULL key whose 0
               key already exists is DROPPED: that NULL series is frozen on a target with the column, so nothing a
               reader differences is lost, and adding its whole total to the live 0 series would read as waits
               observed in one window. A NULL key with no 0 key is renamed to the 0 key, so the series continues. */
            foreach (var (key, count) in tally.Where(kv => kv.Key.QueryId == null).ToList())
            {
                tally.Remove(key);
                var folded = (key.Type, key.Event, (long?)0);
                if (!tally.ContainsKey(folded))
                {
                    tally[folded] = count;
                }
            }

            /* The window holds increments, not a cumulative series, so a NULL key there (the version crossed 14
               between building the query and reading it) is added to the 0 key of the same type and event. */
            foreach (var (key, seen) in window.Where(kv => kv.Key.QueryId == null).ToList())
            {
                window.Remove(key);
                var folded = (key.Type, key.Event, (long?)0);
                if (window.TryGetValue(folded, out var into))
                {
                    into.Pids.UnionWith(seen.Pids);
                    window[folded] = (into.Samples + seen.Samples, into.Pids);
                }
                else
                {
                    window[folded] = seen;
                }
            }
        }

        foreach (var (key, seen) in window)
        {
            tally[key] = tally.TryGetValue(key, out var prior) ? prior + seen.Samples : seen.Samples;
        }

        var moved = ParseLastMoved(carried);
        var now = new DateTimeOffset(DateTime.SpecifyKind(context.CollectionTime, DateTimeKind.Utc)).ToUnixTimeSeconds();
        foreach (var key in window.Keys)
        {
            moved[key] = now;
        }

        /* The tally holds the 500 series that moved last (#13411): a lifetime count never ages, so ranking on it alone keeps every new series out.
           A series this window moved is written in this capture even when the cap then drops it. */
        var dropped = new List<KeyValuePair<(string Type, string Event, long? QueryId), long>>();
        if (tally.Count > SamplerTallyCap)
        {
            foreach (var victim in tally.OrderBy(kv => moved.GetValueOrDefault(kv.Key)).ThenBy(kv => kv.Value).ThenBy(kv => kv.Key.Type, StringComparer.Ordinal)
                         .ThenBy(kv => kv.Key.Event, StringComparer.Ordinal).ThenBy(kv => kv.Key.QueryId)
                         .Take(tally.Count - SamplerTallyCap).Select(kv => kv.Key).ToList())
            {
                if (window.ContainsKey(victim))
                {
                    dropped.Add(new(victim, tally[victim]));
                }

                tally.Remove(victim);
            }
        }

        context.PendingState[TallyStateKey] = SerializeTally(tally, moved);
        context.PendingState[InstrumentStateKey] = PgWaitInstrument.ServiceSampled;

        /* #12233: a series is written when this window moved it. The tally keeps every key; a capture whose full-capture
           hour has run out writes the whole tally and stamps the time with the tally, and the host saves both only once
           the rows are written. A capture where nothing moved writes the heaviest key, so no capture is empty. */
        var full = SamplerFullCaptureDue(context.State, context.CollectionTime);
        if (full)
        {
            context.PendingState[SamplerFullAtStateKey] = FormatFullAt(context.CollectionTime);
        }

        var emitted = SamplerRowOrder((full ? tally : tally.Where(kv => window.ContainsKey(kv.Key))).Concat(dropped)).ToList();
        if (emitted.Count == 0 && tally.Count > 0)
        {
            emitted.Add(SamplerRowOrder(tally).First());
        }

        return emitted
            .Select(kv => new Row(
                EventType: kv.Key.Type,
                Event: kv.Key.Event,
                QueryId: kv.Key.QueryId,
                SampleCount: kv.Value,
                ProfilePeriodMs: SamplerPeriodMs,
                BackendCount: window.TryGetValue(kv.Key, out var seen) ? seen.Pids.Count : 0,
                SampledMs: snapshots * SamplerPeriodMs))
            .ToList();
    }

    /// <summary>Largest tally first, ties by type, event and query id, so the heartbeat key is the same one every time.</summary>
    private static IOrderedEnumerable<KeyValuePair<(string Type, string Event, long? QueryId), long>> SamplerRowOrder(
        IEnumerable<KeyValuePair<(string Type, string Event, long? QueryId), long>> keys) =>
        keys.OrderByDescending(kv => kv.Value)
            .ThenBy(kv => kv.Key.Type, StringComparer.Ordinal)
            .ThenBy(kv => kv.Key.Event, StringComparer.Ordinal)
            .ThenBy(kv => kv.Key.QueryId);

    /// <summary>
    /// True when the capture at <paramref name="captureTime"/> writes the whole tally (#12233): the carried instrument is not
    /// the service sampler, no full capture is recorded, the recorded time does not parse or is after this capture, or
    /// <see cref="SamplerFullCaptureMinutes"/> or more have passed. The clock is the host's collection time.
    /// </summary>
    internal static bool SamplerFullCaptureDue(IReadOnlyDictionary<string, string> state, DateTime captureTime)
    {
        if (!state.TryGetValue(InstrumentStateKey, out var instrument)
            || instrument != PgWaitInstrument.ServiceSampled
            || !state.TryGetValue(SamplerFullAtStateKey, out var text)
            || !DateTime.TryParse(
                text,
                System.Globalization.CultureInfo.InvariantCulture,
                System.Globalization.DateTimeStyles.AssumeUniversal | System.Globalization.DateTimeStyles.AdjustToUniversal,
                out var last))
        {
            return true;
        }

        var age = DateTime.SpecifyKind(captureTime, DateTimeKind.Utc) - last;
        return age < TimeSpan.Zero || age >= TimeSpan.FromMinutes(SamplerFullCaptureMinutes);
    }

    private static string FormatFullAt(DateTime captureTime) =>
        DateTime.SpecifyKind(captureTime, DateTimeKind.Utc).ToString("O", System.Globalization.CultureInfo.InvariantCulture);

    /// <summary>When each carried series last moved, in Unix seconds (#13411), from the optional fifth field of <see cref="ParseTally"/>'s lines.
    /// A series without one ranks as the longest quiet.</summary>
    private static Dictionary<(string Type, string Event, long? QueryId), long> ParseLastMoved(string? text)
    {
        var moved = new Dictionary<(string Type, string Event, long? QueryId), long>();
        foreach (var line in (text ?? string.Empty).Split('\n', StringSplitOptions.RemoveEmptyEntries))
        {
            var parts = line.Split('\t');
            if (parts.Length == 5
                && long.TryParse(parts[4], System.Globalization.NumberStyles.Integer, System.Globalization.CultureInfo.InvariantCulture, out var at))
            {
                moved[(parts[0], parts[1],
                    long.TryParse(parts[2], System.Globalization.NumberStyles.Integer, System.Globalization.CultureInfo.InvariantCulture, out var id) ? id : null)] = at;
            }
        }

        return moved;
    }

    /// <summary>The tally's text form: one <c>type\tevent\tquery_id\tcount\tlast_moved</c> line per key, the last field optional. Tabs because
    /// no wait event name carries one; a line that does not parse is skipped rather than failing the cycle.</summary>
    public static Dictionary<(string Type, string Event, long? QueryId), long> ParseTally(string? text)
    {
        var tally = new Dictionary<(string, string, long?), long>();
        if (string.IsNullOrEmpty(text))
        {
            return tally;
        }

        foreach (var line in text.Split('\n', StringSplitOptions.RemoveEmptyEntries))
        {
            var parts = line.Split('\t');
            if (parts.Length is not (4 or 5)
                || !long.TryParse(parts[3], System.Globalization.NumberStyles.Integer, System.Globalization.CultureInfo.InvariantCulture, out var count))
            {
                continue;
            }

            /* An empty query_id field is NULL ("not reported", #6836). */
            long? queryId = null;
            if (parts[2].Length > 0)
            {
                if (!long.TryParse(parts[2], System.Globalization.NumberStyles.Integer, System.Globalization.CultureInfo.InvariantCulture, out var parsedId))
                {
                    continue;
                }

                queryId = parsedId;
            }

            tally[(parts[0], parts[1], queryId)] = count;
        }

        return tally;
    }

    public static string SerializeTally(
        Dictionary<(string Type, string Event, long? QueryId), long> tally,
        IReadOnlyDictionary<(string Type, string Event, long? QueryId), long>? lastMoved = null)
    {
        var sb = new System.Text.StringBuilder();
        foreach (var (key, count) in tally.OrderByDescending(kv => kv.Value).ThenBy(kv => kv.Key.Type, StringComparer.Ordinal).ThenBy(kv => kv.Key.Event, StringComparer.Ordinal))
        {
            sb.Append(key.Type).Append('\t').Append(key.Event).Append('\t')
              .Append(key.QueryId?.ToString(System.Globalization.CultureInfo.InvariantCulture)).Append('\t')
              .Append(count.ToString(System.Globalization.CultureInfo.InvariantCulture));
            if (lastMoved is not null && lastMoved.TryGetValue(key, out var at))
            {
                sb.Append('\t').Append(at.ToString(System.Globalization.CultureInfo.InvariantCulture));
            }

            sb.Append('\n');
        }

        return sb.ToString();
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        /* No deltas here. The profile is CUMULATIVE and is stored that way on purpose: a reset or a restart
           makes the counter go backwards, and a delta computed in the collector would publish a large
           negative wait at exactly the moment someone reset the profile to investigate something. The read
           owns that subtraction and can recognise the reset. The sampler arm hands this writer a row for a series
           its window moved, for every key at a full capture and for one heartbeat key when nothing moved (#12233);
           a series without a row in a capture is unchanged since its last one. */
        writer
            .Value(row.EventType)
            .Value(row.Event)
            .Value(row.QueryId)
            .Value(row.SampleCount)
            .Value(row.ProfilePeriodMs)
            .Value(row.BackendCount)
            .Value(row.SampledMs);
    }
}
