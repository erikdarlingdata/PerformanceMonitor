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
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Cumulative wait statistics for an Amazon Aurora PostgreSQL target, the counterpart of <see cref="WaitStatsCollector"/>:
/// cumulative counters in, deltas computed on read, noise filtered out.
/// <para>Core PostgreSQL has no cumulative wait accounting (only the instantaneous <c>pg_stat_activity.wait_event</c>), and
/// Aurora cannot preload the sampling extensions, so this built-in function is the only source there. It gates on
/// <see cref="CollectorTargetInfo.IsAurora"/> and not a version: stock PostgreSQL has nothing to read.</para>
/// <para>A wait event with zero NEW waits since the last cycle is not shipped. <c>wait_time</c> is cumulative since
/// instance start with no reset function in the Aurora API, so <c>WHERE w.wait_time &gt; 0</c> matches an event forever and
/// would re-ship the same row every cycle (the shape <see cref="PgStatementStatsCollector"/> had before #2691).</para>
/// <para>The delta on WAITS decides it, computed once in <see cref="ReadAsync"/> and not <c>WritePayload</c>, because the
/// write loop starts the binary-import row before <c>WritePayload</c> runs (<c>DarlingCollectorRunner</c>). A real interval
/// with zero new waits means the event did not fire, and <c>wait_time</c> advances only when a wait completes, so it is
/// unchanged too. interval == 0 covers first sight, reset and gap re-baseline, which all still ship.</para>
/// <para>The wait-time delta series is computed for every row, skipped ones included, because
/// <see cref="CollectorDeltaCalculator"/> refreshes a series' cached timestamp only when called. Skipping it would let the
/// next active cycle exceed <see cref="CollectorDeltaCalculator.DefaultMaxGapSeconds"/> and report a false reset.</para>
/// <para>Also its own identity-epoch carrier (#3653 A5). These counters live in instance memory: a restart or failover
/// zeroes or replaces them. The statements carrier's epoch (<c>pg_stat_statements_info.stats_reset</c>) does not move on a
/// clean restart, so it cannot guard them. The reset branch catches readings that FELL but not ones that ROSE (a failover
/// onto a busier instance). So the query carries <c>pg_postmaster_start_time()</c> as a trailing column, and
/// <see cref="ReadAsync"/> hands it to <see cref="ServerEpoch.ObservePostmaster"/> off the FIRST row and BEFORE that row's
/// subtraction. On an epoch only this family's groups are forgotten (<c>pg_wait_stats_waits</c>, <c>pg_wait_stats_time</c>).
/// <c>pg_statement_stats</c> keeps its own epoch, and the other PostgreSQL collectors store raw counters that their readers
/// difference against the view's own <c>stats_reset</c>, so none of them needs a carrier.</para>
/// </summary>
public sealed class PgWaitStatsCollector : PostgresCollectorDefinitionBase<PgWaitStatsCollector.Row>
{
    public static PgWaitStatsCollector Instance { get; } = new();

    private PgWaitStatsCollector()
    {
    }

    public readonly record struct Row(
        int TypeId,
        long EventId,
        string? TypeName,
        string? EventName,
        long Waits,
        long WaitTimeMicroseconds,
        /* Computed in ReadAsync, not WritePayload — see the class remarks on why the delta decides
           whether this row ships at all, which means it must exist before the row is (or is not)
           added to the list WritePayload will later be called once per. */
        long DeltaWaits,
        long DeltaWaitTime,
        /* #3540 (Darling V128): the measured seconds the two deltas accrued over — the minimum over the
           row's two groups, so 0 means "no delta in this row is knowable". Computed beside the deltas in
           ReadAsync because that is where the calculator is called. */
        int SampleIntervalSeconds);

    /* Wait TYPES whose events are never a finding. Filtered by type rather than by event name so a
       new background worker in a future Aurora release is excluded automatically instead of arriving
       as a spike.

         Activity — the server process is idle. Every event here is a background sleep loop
           (WalWriterMain, CheckpointerMain, AutoVacuumMain, AuroraServerlessMonitoringMain, ...) with
           a fixed cycle, so wait_time grows at ~1 second per second of uptime forever. Measured on a
           prod cluster: AuroraRuntimeMain alone at 8,563,569 seconds over 8,562,216 seconds of
           uptime. Left in, it is 99%+ of the chart.
         Client — waiting on the application's socket. ClientRead measured at 565,758,023 seconds on
           one prod writer and 1,674,540,998 on another: that is idle connections, i.e. the app, not
           the database.
         Timeout — deliberate sleeps, including VacuumDelay (autovacuum's own cost-limit pause).

       Compared with the SQL Server side this is a type-level list, not the per-name
       IgnoredWaitDefaults set, because Postgres wait types partition much more cleanly by intent. */
    /* Case-insensitive on purpose: Aurora renamed events between majors without changing their ids
       (AutoVacuumMain on 16.11, AutovacuumMain on 17.7), so an ordinal set would filter on one major
       and quietly stop filtering on the other. Deltas key on the numeric event_id for the same reason. */
    /// <summary>
    /// The wait TYPES neither PostgreSQL wait collector reports (#2630). One definition of what counts as a wait has to hold
    /// for both sources or the same server answers differently by flavor. With only <c>Activity</c> excluded, <c>ClientRead</c>
    /// was 100% of the profile on a target with real clients.
    /// </summary>
    public static readonly IReadOnlySet<string> IgnoredWaitTypes =
        new HashSet<string>(StringComparer.OrdinalIgnoreCase) { "Activity", "Client", "Timeout" };

    /* Signatures below are VERIFIED against live Aurora 16.11 and 17.7, not taken from the AWS
       reference, which is wrong about one of them:

         aurora_stat_system_waits() -> (type_id, event_id, waits, wait_time)
         aurora_stat_wait_type()    -> (type_id, type_name)
         aurora_stat_wait_event()   -> (type_id, event_id, event_name)   <- THREE columns

       The AWS docs describe aurora_stat_wait_event() as returning four columns including type_name.
       It returns three, and type_id comes first. Getting that wrong does not error: the alias binds
       event_id to type_id, the join matches nothing, and every event_name comes back NULL. That is
       exactly how this was discovered.

       LEFT JOIN, never NATURAL JOIN (which the AWS example uses): the documented wait-type list omits
       type 2, Aurora Limitless adds type 12, and an inner join silently drops any event whose type is
       not in the lookup. A wait we cannot name is still a wait we must record.

       Explicit casts pin the reader's types. Without them the mapping depends on whether Aurora
       returns int4 or int8 for a given column, and Npgsql's type checking is strict — GetInt64 on an
       int4 column throws.

       No delta computed in SQL: wait_time is cumulative since instance start with NO reset function
       anywhere in the Aurora API, so the only way to get an interval is snapshot-and-subtract, which
       is what the shared delta machinery already does for SQL Server. A counter that went backwards
       means the instance restarted — and one that went FORWARDS past its baseline after a failover means
       it too, which is what the trailing postmaster_start_time column exists to catch (#3653 A5, the class
       remarks). An uncorrelated scalar subquery, so the planner evaluates it once per statement as an
       InitPlan (the shape #3694 proved for stats_reset), not once per row; the same value on every row, and
       ReadAsync reads it off the first. Trailing, at ordinal 6, so the six payload ordinals above are what
       they were. Not a payload column: PayloadColumns and WritePayload are untouched. */
    private const string QueryText = @"
SELECT
    w.type_id::int          AS type_id,
    w.event_id::bigint      AS event_id,
    t.type_name             AS type_name,
    e.event_name            AS event_name,
    w.waits::bigint         AS waits,
    w.wait_time::bigint     AS wait_time_us,
    (SELECT pg_postmaster_start_time()) AS postmaster_start_time
FROM aurora_stat_system_waits() AS w(type_id, event_id, waits, wait_time)
LEFT JOIN aurora_stat_wait_type() AS t(type_id, type_name)
       ON t.type_id = w.type_id
LEFT JOIN aurora_stat_wait_event() AS e(type_id, event_id, event_name)
       " + /* BOTH ids. event_id is unique across types today because Aurora packs the type into its high byte
          (event_id >> 24 = type_id), so joining on event_id alone happens to be correct — but that is an
          undocumented encoding, the function hands us type_id right there, and adding it costs nothing.
          Without it, a future Aurora that reuses an event_id under a different type would silently produce a
          row-multiplying join and double every wait figure for the affected events. */ @"
       ON  e.event_id = w.event_id
       AND e.type_id  = w.type_id
WHERE w.wait_time > 0";

    public override string Name => "pg_wait_stats";

    public override string TargetTable => "pg_wait_stats";

    /// <summary>
    /// Aurora only. The wait functions are Aurora built-ins; stock PostgreSQL has no cumulative wait
    /// source at all, so there is nothing for this collector to read there.
    /// </summary>
    public override bool AppliesTo(CollectorTargetInfo target) => target.IsAurora;

    /// <summary>#6143: the host reads the schema of each Aurora wait function before it builds the query.</summary>
    public override bool ReadsAuroraFunctions => true;

    /* #6143: each Aurora function named by the schema the host found it in (pg_catalog, or pg_stat_statements' schema). */
    public override CollectorQuery BuildQuery(CollectorContext context) => new(QueryText
        .Replace("FROM aurora_stat_system_waits()", "FROM " + context.PgFunctionSchema("aurora_stat_system_waits") + ".aurora_stat_system_waits()", StringComparison.Ordinal)
        .Replace("JOIN aurora_stat_wait_type()", "JOIN " + context.PgFunctionSchema("aurora_stat_wait_type") + ".aurora_stat_wait_type()", StringComparison.Ordinal)
        .Replace("JOIN aurora_stat_wait_event()", "JOIN " + context.PgFunctionSchema("aurora_stat_wait_event") + ".aurora_stat_wait_event()", StringComparison.Ordinal));

    /// <summary>
    /// The postmaster epoch persisted per server (#3653 A5): <c>pg_postmaster_start_time()</c> as last observed, and the value
    /// the latest change replaced (written only on an epoch). Declared for the generic host wiring (#1962).
    /// </summary>
    public override IReadOnlyList<string> StateKeys { get; } = new[]
    {
        ServerEpoch.PostmasterStateKey,
        ServerEpoch.PostmasterPreviousStateKey,
    };

    /// <summary>
    /// The delta groups this collector subtracts under, spelled once for the epoch forget. The two
    /// <c>CalculateDeltaWithInterval</c> calls keep their literals because <c>DeltaFamilySeedingCensusTests</c> reads the groups
    /// off those call sites, and <c>ServerEpochTests.PgWaitStats_ForgetsItsOwnGroupsBeforeItsFirstSubtraction</c> asserts the
    /// forgotten groups equal the subtracted ones.
    /// </summary>
    internal static readonly string[] DeltaGroups = { "pg_wait_stats_waits", "pg_wait_stats_time" };

    public override IReadOnlyList<CollectorColumn> PayloadColumns { get; } = new[]
    {
        new CollectorColumn("wait_type_id", CollectorColumnType.Integer),
        new CollectorColumn("wait_event_id", CollectorColumnType.BigInt),
        new CollectorColumn("wait_type", CollectorColumnType.Varchar),
        new CollectorColumn("wait_event", CollectorColumnType.Varchar),
        new CollectorColumn("waits", CollectorColumnType.BigInt),
        new CollectorColumn("wait_time_us", CollectorColumnType.BigInt),
        new CollectorColumn("delta_waits", CollectorColumnType.BigInt),
        new CollectorColumn("delta_wait_time_us", CollectorColumnType.BigInt),
        /* Appended (Darling V128, #3540): the measured seconds the row's two deltas accrued over, or 0
           when no delta was knowable. Appended at the END because the COPY writer is positional — the
           same rule GoldenCollectorSchema's header states for every column a numbered migration adds by
           ALTER TABLE. Until V128 this collector asked the calculator for the interval only to decide
           the idle-row skip and stored nothing, so every row it DID ship with interval 0 (first sighting,
           reset, gap re-baseline — the three cases the skip deliberately lets through) carried a delta 0
           that read as a measured idle interval. */
        new CollectorColumn("sample_interval_seconds", CollectorColumnType.Integer),
    };

    public override async ValueTask<List<Row>> ReadAsync(DbDataReader reader, CollectorContext context, CancellationToken cancellationToken)
    {
        var rows = new DeltaBaselineRollbackRows<Row>(context, DeltaGroups);
        var epochObserved = false;

        try
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                /* #3653 A5: the epoch first, off the FIRST row and BEFORE that row's own subtraction — and before
                   the type filter below, since an ignored first row carries the same scalar as every other and
                   the forget must not wait for a row this pass happens to keep. The forget it may trigger is
                   what makes THIS pass's rows honest; forgotten after the loop, every row would already have been
                   subtracted from the dead baseline and stored. A pass that returns no rows (nothing has waited yet
                   on a freshly started instance, `wait_time > 0` matching nothing) observes nothing and catches up
                   on the first pass with a row, where the reset branch would have marked those rows (0, 0) anyway. */
                if (!epochObserved)
                {
                    epochObserved = true;
                    ServerEpoch.ObservePostmaster(
                        context,
                        reader.IsDBNull(6) ? null : reader.GetDateTime(6),
                        DeltaGroups);
                }

                var typeName = reader.IsDBNull(2) ? null : reader.GetString(2);

                /* Filter by type name, case-insensitively and on our own list rather than
                   context.IgnoredWaitTypes, which holds SQL Server wait-type names. An undecodable type
                   (NULL type_name) is deliberately KEPT: it means the lookup did not know the type, and
                   dropping it would hide exactly the new-wait-type case worth seeing. */
                if (typeName is not null && IgnoredWaitTypes.Contains(typeName))
                {
                    continue;
                }

                var eventId = reader.GetInt64(1);
                var waits = reader.GetInt64(4);
                var waitTimeMicroseconds = reader.GetInt64(5);

                /* Delta key is the numeric event_id, NOT the event name. Wait-event NAME CASING DIFFERS
                   BETWEEN AURORA MAJORS — 16.11 emits AutoVacuumMain and BgWriterMain where 17.7 emits
                   AutovacuumMain and BgwriterMain — so a name-keyed delta would break its own history the
                   moment a cluster is upgraded, reading as one series ending and another beginning. The id
                   is stable, and event_id >> 24 == type_id holds (verified on every event on two clusters),
                   so the id also carries the type. */
                var key = eventId.ToString(System.Globalization.CultureInfo.InvariantCulture);

                /* Captured before the first delta call of the run for this key, so a store write that fails before the rows are
                   stored can hand the baseline back (DeltaBaselineRollbackRows). */
                rows.CaptureKey(key);

                var deltaWaits = context.Deltas.CalculateDeltaWithInterval(
                    context.ServerId, "pg_wait_stats_waits", key, waits, out var waitsIntervalSeconds,
                    collectionTime: context.CollectionTime, maxGapSeconds: CollectorDeltaCalculator.DefaultMaxGapSeconds);
                /* Computed unconditionally, even on a row this pass goes on to skip — see the class remarks
                   on why the wait-time series' baseline must stay fresh regardless. With the interval (#3540,
                   V128): the stored interval is the MINIMUM over the row's two groups (the V127 rule,
                   WaitStatsCollector), so a reader never divides one group's reset 0 by the other's real span. */
                var deltaWaitTime = context.Deltas.CalculateDeltaWithInterval(
                    context.ServerId, "pg_wait_stats_time", key, waitTimeMicroseconds, out var timeIntervalSeconds,
                    collectionTime: context.CollectionTime, maxGapSeconds: CollectorDeltaCalculator.DefaultMaxGapSeconds);
                var sampleIntervalSeconds = Math.Min(waitsIntervalSeconds, timeIntervalSeconds);

                /* The skip: a REAL interval (this is not a first sighting, a counter reset, or a gap this
                   pass just re-baselined) with zero new waits means the event demonstrably did not fire,
                   and Aurora only advances wait_time when a wait completes — so nothing on this row changed
                   and there is nothing new to write. See the class remarks for the full reasoning. */
                if (waitsIntervalSeconds > 0 && deltaWaits == 0)
                {
                    continue;
                }

                rows.Add(new Row(
                    TypeId: reader.GetInt32(0),
                    EventId: eventId,
                    TypeName: typeName,
                    EventName: reader.IsDBNull(3) ? null : reader.GetString(3),
                    Waits: waits,
                    WaitTimeMicroseconds: waitTimeMicroseconds,
                    DeltaWaits: deltaWaits,
                    DeltaWaitTime: deltaWaitTime,
                    SampleIntervalSeconds: sampleIntervalSeconds));
            }
        }
        catch
        {
            /* A read that fails after it has differenced a row (a stop, a transport fault, the host's time budget) has advanced
               baselines for rows no run stores, and the host sees the rows only once the read returns, so they hand their
               baselines back here before the exception leaves. */
            rows.RollBackBaselines();
            throw;
        }

        return rows;
    }

    public override void WritePayload(Row row, ICollectorRowWriter writer, CollectorContext context)
    {
        writer
            .Value(row.TypeId)                  /* wait_type_id INTEGER */
            .Value(row.EventId)                 /* wait_event_id BIGINT */
            .Value(row.TypeName)                /* wait_type VARCHAR */
            .Value(row.EventName)               /* wait_event VARCHAR */
            .Value(row.Waits)                   /* waits BIGINT */
            .Value(row.WaitTimeMicroseconds)    /* wait_time_us BIGINT */
            .Value(row.DeltaWaits)              /* delta_waits BIGINT */
            .Value(row.DeltaWaitTime)           /* delta_wait_time_us BIGINT */
            .Value(row.SampleIntervalSeconds);  /* sample_interval_seconds INTEGER — measured, 0 = unknowable */
    }
}
