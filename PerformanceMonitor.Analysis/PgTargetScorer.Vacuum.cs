/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// <c>pg_vacuum</c>: autovacuum backlog, wraparound trend, xmin hold (#3542). Wraparound and xmin bars are the
/// <see cref="PostgresOutagePredictorThresholds"/> symbols the Tier-0 alert grades on, never retyped (a source pin holds
/// this). Backlog and disabled-table facts carry <c>threshold_lineage = 1</c>.
///
/// <para><c>CONFIG_PG_AUTOVACUUM_DISABLED</c> has no amplifier arm, since the backlog fact already boosts "reloption off"
/// and a second boost would count it twice.</para>
///
/// <para>The metadata keys below are the whole contract with <c>PgTargetFactCollector.Vacuum.cs</c>. A missing key reads
/// as 0, which means "does not fire".</para>
/// </summary>
public static partial class PgTargetScorer
{
    /* ── PG_AUTOVACUUM_BACKLOG ── */

    /// <summary>
    /// Consecutive hourly <c>pg_autovacuum_stats</c> samples past the trigger line before a backlog is a finding. The collector
    /// binds it as the persistence gate. measured: about the fleet p90 of each server's longest run past the line (#3691).
    /// Aurora population, stock PostgreSQL is not yet measured.
    /// </summary>
    public const int BacklogPersistenceSamples = 3;

    /// <summary>
    /// Backlog ratio at which a persistent backlog grades 1.0. The concerning bar is engine-defined (ratio 1.0 is the table's
    /// own autovacuum trigger line). This critical multiple is measured: about p99.4 of per-server hourly maximum ratios
    /// (#3691). Aurora population, stock PostgreSQL is not yet measured. Facts graded through it carry
    /// <c>threshold_lineage = 1</c>.
    /// </summary>
    public const double BacklogCriticalRatio = 10.0;

    /// <summary>Metadata key: the worse of the two engine arms, dead/threshold or inserts/insert-threshold.</summary>
    public const string BacklogRatioKey = "backlog_ratio";
    /// <summary>Metadata key: 0 = the dead-tuple arm won, 1 = the append-only insert arm won.</summary>
    public const string BacklogArmIsInsertKey = "backlog_arm_is_insert";
    /// <summary>Metadata key: hourly samples the table sat past its line, counted back from the latest.</summary>
    public const string BacklogTrailingSamplesKey = "trailing_samples_past_line";
    /// <summary>Metadata key: hourly samples the window held for the table.</summary>
    public const string BacklogSamplesInWindowKey = "samples_in_window";
    /// <summary>Metadata key: dead tuples per hour over the trailing backlog run (gauge differenced across
    /// samples; a level, so differencing is honest). Absent when not computable.</summary>
    public const string BacklogSlopePerHourKey = "dead_tuple_slope_per_hour";
    /// <summary>Metadata key: 1 when the slope key is present, 0 when the run's span was too short to divide.</summary>
    public const string BacklogSlopeComputableKey = "slope_computable";
    /// <summary>Metadata key: autovacuum runs on the table during the backlog run — the CUMULATIVE
    /// <c>autovacuum_count</c> differenced (never summed). Absent when the counter went backwards (a stats
    /// reset), and <see cref="BacklogRunsComputableKey"/> says so.</summary>
    public const string BacklogAutovacuumRunsKey = "autovacuum_runs_in_backlog";
    /// <summary>Metadata key: 1 when <see cref="BacklogAutovacuumRunsKey"/> could be differenced.</summary>
    public const string BacklogRunsComputableKey = "autovacuum_runs_computable";
    /// <summary>Metadata key: 1 when the table's <c>autovacuum_enabled</c> reloption is off.</summary>
    public const string BacklogTableAutovacuumDisabledKey = "autovacuum_disabled";
    /// <summary>Metadata key: how many tables were persistently past their line (the fact names the worst).</summary>
    public const string BacklogTablesKey = "tables_in_backlog";
    public const string BacklogDeadTuplesKey = "dead_tuples";
    public const string BacklogVacuumThresholdKey = "vacuum_threshold";
    public const string BacklogLiveTuplesKey = "live_tuples";
    public const string BacklogInsertsSinceVacuumKey = "inserts_since_vacuum";
    public const string BacklogInsertThresholdKey = "insert_vacuum_threshold";
    public const string BacklogHoursKey = "backlog_hours";
    public const string BacklogTotalBytesKey = "total_bytes";
    /// <summary>Metadata key: hours from the table's <c>last_autovacuum</c> stamp to the window end; absent
    /// when the table has never been autovacuumed.</summary>
    public const string BacklogHoursSinceLastAutovacuumKey = "hours_since_last_autovacuum";

    /// <summary>
    /// Tables persistently past their line that read as too few <c>autovacuum_max_workers</c>, not one table's shape.
    /// measured: above the fleet maximum of tables past their line at once (#3691). Aurora population, stock PostgreSQL is not
    /// yet measured.
    /// </summary>
    public const int BacklogManyTables = 5;

    /* ── PG_STALE_STATISTICS (#12135) ──
       The analyze arm of the same pg_autovacuum_stats read. The persistence gate is BacklogPersistenceSamples
       and the shared vocabulary (live_tuples, total_bytes, backlog_hours, trailing and in-window sample counts,
       the autovacuum_disabled reloption) rides under the backlog key names, so one reader knows both facts. */

    /// <summary>Metadata key: <c>n_mod_since_analyze</c> over the table's own analyze threshold in the newest
    /// sample. A table with rows and no analyze recorded since the counters began (no reset in the window explains
    /// it, #12135) whose line cannot say whether autoanalyze should have run (the line is unknown or autovacuum is off
    /// for the table, #12212) reads at least 1.0, as bad as sitting on its trigger line. With a known line and
    /// autovacuum on, only the ratio to the line counts.</summary>
    public const string StaleStatsRatioKey = "stale_stats_ratio";
    /// <summary>Metadata key: modifications since the last ANALYZE in the newest sample.</summary>
    public const string StaleStatsModsKey = "mods_since_analyze";
    /// <summary>Metadata key: the table's own analyze trigger line
    /// (<c>autovacuum_analyze_threshold + autovacuum_analyze_scale_factor × reltuples</c>, reloptions honoured).</summary>
    public const string StaleStatsThresholdKey = "analyze_threshold";
    /// <summary>Metadata keys (#12154): the server's own <c>autovacuum_vacuum_threshold</c>, <c>autovacuum_analyze_threshold</c> and
    /// <c>autovacuum_vacuum_insert_threshold</c> from the newest <c>pg_server_config</c> snapshot, the fixed base each trigger line
    /// starts from. Absent when the snapshot holds no value: the advice then uses the engine default and names it as the default.</summary>
    public const string AutovacuumVacuumBaseKey = "autovacuum_vacuum_threshold_setting";
    public const string AutovacuumAnalyzeBaseKey = "autovacuum_analyze_threshold_setting";
    public const string AutovacuumInsertBaseKey = "autovacuum_vacuum_insert_threshold_setting";
    /// <summary>The server's <c>autovacuum_vacuum_max_threshold</c>, carried only from PostgreSQL 18, where the setting exists.</summary>
    public const string AutovacuumVacuumMaxKey = "autovacuum_vacuum_max_threshold_setting";
    /// <summary>Metadata key: modifications past the trigger line, floored at 0. The rank the read orders by.</summary>
    public const string StaleStatsExcessKey = "mods_past_threshold";
    /// <summary>Metadata key: 1 when the table holds rows and has no <c>last_analyze</c> and no <c>last_autoanalyze</c>.</summary>
    public const string StaleStatsNeverAnalyzedKey = "never_analyzed";
    /// <summary>Metadata key: how many tables met the gate (the fact names the worst and the top three in
    /// <see cref="Fact.Ranked"/>).</summary>
    public const string StaleStatsTablesKey = "stale_tables";
    /// <summary>Metadata key: hours from the table's latest ANALYZE (manual or auto) to the window end. Absent
    /// when it was never analyzed.</summary>
    public const string StaleStatsHoursSinceAnalyzeKey = "hours_since_last_analyze";
    /// <summary>Metadata key (#12135, partitioned parents): the sum of the leaf partitions' live tuples in the newest sample.</summary>
    public const string StalePartitionLiveRowsKey = "partition_live_rows";
    /// <summary>Metadata key (#12135, partitioned parents): the parent's <c>reltuples</c>, the estimate its last ANALYZE left
    /// (-1 when it was never analyzed).</summary>
    public const string StaleParentReltuplesKey = "parent_reltuples";

    /* ── CONFIG_PG_AUTOVACUUM_DISABLED (#3691 step 22, design §3.1) ── */

    /// <summary>
    /// Base severity for a table with <c>autovacuum_enabled</c> off that stayed past its own line for
    /// <see cref="BacklogPersistenceSamples"/> samples. engine-defined: the advisory base raised into the incident band because
    /// the workload co-fire is built into the emission. Below 1.0 because <c>PG_AUTOVACUUM_BACKLOG</c> roots the story.
    /// Carries <c>threshold_lineage = 1</c>.
    /// </summary>
    public const double AutovacuumDisabledBaseSeverity = 0.9;

    /// <summary>Metadata key: how many tables with <c>autovacuum_enabled = off</c> met the persistence gate
    /// this pass (the fact names the worst by ratio in <see cref="Fact.ObjectName"/> and the top three in
    /// <see cref="Fact.Ranked"/>; any beyond those are <c>get_pg_autovacuum_health</c>'s).</summary>
    public const string AutovacuumDisabledTablesKey = "disabled_tables_in_backlog";

    /// <summary>Metadata key: 1 when <c>CONFIG_PG_AUTOVACUUM_OFF</c> also reads off this pass (the launcher is
    /// off server-wide, so the per-table reloption is moot until it is back on), else 0. Stamped by the collector
    /// off the config fact emitted earlier in the same pass (emission order: Config before Vacuum).</summary>
    public const string AutovacuumDisabledServerOffKey = "server_autovacuum_off";

    /* Ranks 2 and 3 used to ride here as disabled_rank_{n}_ratio / _hours — numbers without names, because
       Fact.Metadata is doubles-only, so the advice could state their shape ("3.1× for 5 h") and not which table.
       #3691 lane 43 moved them onto Fact.Ranked, where an entry carries its NAME with the same two figures
       under BacklogRatioKey / BacklogHoursKey; the two key builders are gone rather than kept beside it,
       because two places to read the same rank is how a card ends up disagreeing with itself. */

    /* ── PG_WRAPAROUND_TREND ── */

    public const string WraparoundXidAgeKey = "xid_age";
    public const string WraparoundMultiXactAgeKey = "multixact_age";
    public const string WraparoundFreezeMaxAgeKey = "freeze_max_age";
    public const string WraparoundMultiXactFreezeMaxAgeKey = "multixact_freeze_max_age";
    public const string WraparoundXidPeakKey = "xid_window_peak";
    public const string WraparoundMultiXactPeakKey = "multixact_window_peak";
    /// <summary>Metadata key: 1 when the counter came DOWN from its window peak (the healthy sawtooth), 0 when
    /// its latest reading IS the peak — the #2689 gate on the relative Warning arm.</summary>
    public const string WraparoundXidKeepingUpKey = "xid_keeping_up";
    public const string WraparoundMultiXactKeepingUpKey = "multixact_keeping_up";
    /// <summary>Metadata key (#10136): minutes the counter's current run at or over its setting has lasted, from
    /// the first sample over the line after the last sample under it to the latest sample. 0 when the counter is
    /// not in a run. The relative Warning arm needs <see cref="PostgresOutagePredictorThresholds.WraparoundWarningSustainedMinutes"/>.</summary>
    public const string WraparoundXidOverLineMinutesKey = "xid_over_line_minutes";
    public const string WraparoundMultiXactOverLineMinutesKey = "multixact_over_line_minutes";
    /// <summary>Metadata key: 1 when the MultiXact counter is the relatively-worse one and the fact's Value is its age.</summary>
    public const string WraparoundCounterIsMultiXactKey = "counter_is_multixact";
    public const string WraparoundXidsRemainingKey = "xids_remaining";
    public const string WraparoundMultiXidsRemainingKey = "multixids_remaining";
    /// <summary>Metadata key: the worst counter's age change per hour across the window (first reading to
    /// latest). Negative or zero when autovacuum clawed it back.</summary>
    public const string WraparoundSlopePerHourKey = "age_slope_per_hour";
    /// <summary>Metadata key: hours until the worst counter reaches the 2^31 wall at the window's slope. Present
    /// ONLY when the slope is positive — <see cref="WraparoundTimeToWallComputableKey"/> carries the branch.</summary>
    public const string WraparoundHoursToWallKey = "hours_to_wall";
    public const string WraparoundTimeToWallComputableKey = "time_to_wall_computable";
    public const string WraparoundDatabasesKey = "databases_in_window";
    public const string WraparoundDatabasesGradedKey = "databases_graded";
    /// <summary>Metadata key (#4761): 1 when the fact's database was GONE by the window's end — its last row older than twice
    /// the table's cadence before it (a dropped database) — so the fact describes the past and grades nothing.</summary>
    public const string WraparoundDatabaseGoneKey = "database_gone";
    /// <summary>Metadata key (#4761): minutes from the fact's database's last row to the window's end.</summary>
    public const string WraparoundMinutesSinceLastSeenKey = "minutes_since_last_seen";
    public const string WraparoundSamplesKey = "samples_in_window";
    /// <summary>Metadata key: the arm that graded the worst counter — 0 none, 1 relative Warning (at the
    /// setting, not recovering), 2 ceiling Warning (half the space), 3 relative Critical (2× the setting),
    /// 4 ceiling Critical (past <c>vacuum_failsafe_age</c>).</summary>
    public const string WraparoundArmKey = "graded_arm";

    /* ── PG_XMIN_HOLD ── */

    /// <summary>Metadata key: the LATEST capture's winning age — the horizon as it stands now, and the fact's
    /// <see cref="Fact.Value"/>. The GRADED age is <see cref="XminHorizonFloorAgeKey"/>: what the horizon stayed
    /// at or above for the whole held run.</summary>
    public const string XminAgeKey = "xmin_age";
    /// <summary>Metadata key: the holder kind that won at least <see cref="XminHolderDominanceShare"/> of the run's captures
    /// (<see cref="PgTargetAdvice.HolderSourceCode"/>). 0 means none did, and consumers keyed on a kind must not pick one.
    /// </summary>
    public const string XminHolderSourceKey = "holder_source";
    /// <summary>Metadata key: the kind that won the LATEST capture, encoded the same way. Attribution detail,
    /// never a gate: under alternation the latest winner is one of several and naming it as THE holder is the
    /// defect #3691 step 40 removed.</summary>
    public const string XminLatestHolderSourceKey = "latest_holder_source";
    /// <summary>Metadata key: distinct collections in the window that recorded ANY holder — the persistence
    /// denominator (the alert's <c>observations_total</c>). The collector writes nothing when the horizon is
    /// unheld, so a capture with rows is a capture where something held it.</summary>
    public const string XminObservationsTotalKey = "observations_total";
    /// <summary>Metadata key: the longest run of CONSECUTIVE captures whose winning age sat at or above the
    /// shared warning bar, holder ignored — the horizon's persistence, and the graded numerator. This is the
    /// count v1 carried as <c>observations_above_threshold</c> and declined to grade.</summary>
    public const string XminHeldCapturesKey = "held_captures";
    /// <summary>Metadata key: <see cref="XminHeldCapturesKey"/> over <see cref="XminObservationsTotalKey"/> — a
    /// fraction of holder-bearing captures, NOT of the collector's capture log (that denominator lives in
    /// <c>collection_log</c>, which an analysis read may not name; #3642).</summary>
    public const string XminHeldFractionKey = "held_fraction";
    /// <summary>Metadata key: the LOWEST winning age inside the held run — what the horizon stayed at or above
    /// for every capture of it, and therefore the age the severity ramp reads. A floor is the honest number for
    /// a persistence claim; the peaks are moments.</summary>
    public const string XminHorizonFloorAgeKey = "horizon_floor_age";
    /// <summary>Metadata key: the highest winning age inside the held run.</summary>
    public const string XminHorizonRunPeakAgeKey = "horizon_run_peak_age";
    /// <summary>Metadata key: 1 when the horizon's persistence arm held (a run of at least the minimum
    /// observations, a majority of the window's holder-bearing captures, the run's floor at or above the age
    /// bar). Named for what it grades: the horizon, not an identity.</summary>
    public const string XminPersistenceArmKey = "persistence_arm";
    /// <summary>Metadata key: distinct (source, holder) pairs that won a capture of the held run. 5 is the
    /// lane-36 shape — five equally-old transactions taking turns on one pinned horizon.</summary>
    public const string XminDistinctHoldersKey = "distinct_holders";
    /// <summary>Metadata keys: the share of the held run's captures won by each holder KIND. The four are
    /// disjoint and cover the collector's whole source vocabulary (both slot branches fold into the slot
    /// share), so they sum to 1 over any run the collector wrote.</summary>
    public const string XminWinnerBackendShareKey = "winner_source_backend_share";
    public const string XminWinnerSlotShareKey = "winner_source_slot_share";
    public const string XminWinnerStandbyShareKey = "winner_source_standby_share";
    public const string XminWinnerPreparedShareKey = "winner_source_prepared_share";
    /// <summary>Metadata key: captures of the held run won by the modal (source, holder) pair.</summary>
    public const string XminModalHolderCapturesKey = "modal_holder_captures";
    /// <summary>Metadata key: that pair's share of the held run.</summary>
    public const string XminModalHolderShareKey = "modal_holder_share";
    /// <summary>Metadata key: the modal SOURCE's share of the held run.</summary>
    public const string XminDominantSourceShareKey = "dominant_source_share";
    /// <summary>Metadata key: 1 when one holder's share reached <see cref="XminHolderDominanceShare"/> and the
    /// fact therefore names it; 0 when holders alternated and the fact names none.</summary>
    public const string XminHolderAttributedKey = "holder_attributed";
    /// <summary>Metadata key: the highest winning age anywhere in the window, held run or not.</summary>
    public const string XminPeakWinningAgeKey = "peak_winning_age";
    public const string XminMinutesSinceLastHolderKey = "minutes_since_last_holder";
    /// <summary>Metadata key: the server's <c>autovacuum_freeze_max_age</c> when the wraparound read supplied
    /// one — the engine-defined critical bar for a held horizon (below).</summary>
    public const string XminFreezeMaxAgeKey = "freeze_max_age";

    /// <summary>
    /// Share of a held run's captures one holder or kind must win before the fact names it.
    /// <para>unmeasured: chosen, the same half the alert's persistence fraction uses.</para>
    /// <para>It gates attribution only, never the grade.</para>
    /// </summary>
    public const double XminHolderDominanceShare = 0.5;

    /// <summary>
    /// Layer-1 base severity for the vacuum family. One arm per key; an unknown key under this source is 0.
    /// </summary>
    private static partial double ScoreVacuumFact(Fact fact) => fact.Key switch
    {
        PgTargetFactKeys.AutovacuumBacklog => ScoreAutovacuumBacklog(fact),
        PgTargetFactKeys.WraparoundTrend => ScoreWraparoundTrend(fact),
        PgTargetFactKeys.XminHold => ScoreXminHold(fact),
        /* #3691 step 22: a CONFIG_PG_ key under the pg_vacuum SOURCE — the base dispatcher routes by source, so
           this arm (not lane 2's ScoreConfigFact) grades it; the per-table reloption is read from
           pg_autovacuum_stats, not pg_settings. */
        PgTargetFactKeys.ConfigAutovacuumDisabled => ScoreAutovacuumDisabled(fact),
        PgTargetFactKeys.StaleStatistics or PgTargetFactKeys.StalePartitionedStatistics => ScoreStaleStatistics(fact),
        PgTargetFactKeys.AutovacuumWorkersSaturated => ScoreWorkersSaturated(fact),
        PgTargetFactKeys.AutovacuumLongRun => ScoreAutovacuumLongRun(fact),
        _ => 0.0,
    };

    /// <summary>
    /// <c>PG_STALE_STATISTICS</c> (#12135): ramp on modifications since the last ANALYZE over the table's analyze line. The
    /// critical multiple is borrowed from the backlog's and not measured here, so no <c>threshold_lineage</c>.
    /// </summary>
    private static double ScoreStaleStatistics(Fact fact)
    {
        if (fact.Metadata.GetValueOrDefault(BacklogTrailingSamplesKey) < BacklogPersistenceSamples)
            return 0.0;

        var ratio = fact.Metadata.GetValueOrDefault(StaleStatsRatioKey, fact.Value);
        if (ratio < 1.0)
            return 0.0;

        /* unmeasured: the critical multiple is the backlog's (BacklogCriticalRatio); calibrate against
           pg_autovacuum_stats mods_since_analyze before the next release. */
        return FactScorer.ApplyThresholdFormula(ratio, 1.0, BacklogCriticalRatio);
    }

    /// <summary>
    /// <c>CONFIG_PG_AUTOVACUUM_DISABLED</c>: flat severity once the persistence gate (re-checked so a hand-built fact scores 0)
    /// and the trigger line are met. No ramp, because the backlog fact already grades the ratio.
    /// </summary>
    private static double ScoreAutovacuumDisabled(Fact fact)
    {
        if (fact.Metadata.GetValueOrDefault(BacklogTrailingSamplesKey) < BacklogPersistenceSamples)
            return 0.0;

        /* engine-defined: 1.0 is the table's own autovacuum trigger line (threshold + scale_factor × live tuples,
           reloptions honoured by the collector) — the same line the backlog fact's concerning bar sits on. The
           persistence gate above is BacklogPersistenceSamples by name (measured, 2026-09-19); so lineage 1. */
        if (fact.Metadata.GetValueOrDefault(BacklogRatioKey, fact.Value) < 1.0)
            return 0.0;

        fact.Metadata["threshold_lineage"] = 1;
        return AutovacuumDisabledBaseSeverity;
    }

    /// <summary>
    /// The collector emits the fact only for a table past its line for <see cref="BacklogPersistenceSamples"/>
    /// consecutive samples, so the ratio is at least 1 and the base at least 0.5: a persistent backlog roots a story
    /// on its own (D3). Slope, per-table disable and the xmin hold are amplifiers, because the base answers how far
    /// past its own line and the amplifiers answer why it is not clearing.
    /// </summary>
    private static double ScoreAutovacuumBacklog(Fact fact)
    {
        var ratio = fact.Metadata.GetValueOrDefault(BacklogRatioKey, fact.Value);
        if (fact.Metadata.GetValueOrDefault(BacklogTrailingSamplesKey) < BacklogPersistenceSamples)
            return 0.0;

        /* Concerning = 1.0 is engine-defined: the table's own autovacuum trigger line (threshold +
           scale_factor × live tuples, reloptions honoured by the collector). Critical is the measured multiple
           above (2026-09-19), as is the persistence gate — so the fact carries threshold_lineage = 1: every bar
           it was graded on is engine-defined or measured. */
        fact.Metadata["threshold_lineage"] = 1;
        return FactScorer.ApplyThresholdFormula(ratio, 1.0, BacklogCriticalRatio);
    }

    /// <summary>
    /// Wraparound grade per counter, the same arms in the same order as <c>PostgresAlertEvaluator.Grade</c>
    /// (<c>PgTargetVacuumTests</c> pins them across a grid). The collector uses it to pick the database and counter.
    /// </summary>
    /// <returns>Severity on the 0 to 1 base scale (0 = not graded) and the arm that produced it (the
    /// <see cref="WraparoundArmKey"/> encoding).</returns>
    /// <param name="overLineMinutes">#10136: length of the counter's current run at or over its setting. The relative Warning
    /// needs <see cref="PostgresOutagePredictorThresholds.WraparoundWarningSustainedMinutes"/>, because the first sample over
    /// the line is the routine forced vacuum starting.</param>
    public static (double Severity, int Arm) GradeWraparoundCounter(
        long age, long setting, bool freezingIsKeepingUp, double overLineMinutes)
    {
        if (setting <= 0 || age <= 0)
            return (0.0, 0);

        /* engine-defined: every bar below is a PostgresOutagePredictorThresholds symbol — vacuum_failsafe_age's
           share of the 2^31 space, half that space, and 1.0× / 2.0× autovacuum_freeze_max_age. */
        var ceilingCriticalAt = (long)(PostgresOutagePredictorThresholds.WraparoundCeiling * PostgresOutagePredictorThresholds.WraparoundCriticalFractionOfCeiling);
        var ceilingWarnAt = (long)(PostgresOutagePredictorThresholds.WraparoundCeiling * PostgresOutagePredictorThresholds.WraparoundWarningFractionOfCeiling);
        var criticalAt = (long)(setting * PostgresOutagePredictorThresholds.WraparoundCriticalMultipleOfFreezeMaxAge);
        var warnAt = (long)(setting * PostgresOutagePredictorThresholds.WraparoundWarningFractionOfFreezeMaxAge);

        if (age >= ceilingCriticalAt)
            return (1.0, 4);
        if (age >= criticalAt)
            return (1.0, 3);

        /* Warning arms ramp from 0.5 at the bar toward 1.0 at the critical bar of the SAME kind, so a database
           at 1.9× its setting outranks one at 1.1× the way the alert's message would read them. engine-defined:
           both ends of each ramp are the shared symbols above. */
        if (age >= ceilingWarnAt)
        {
            var ramp = (double)(age - ceilingWarnAt) / Math.Max(1, ceilingCriticalAt - ceilingWarnAt);
            return (0.5 + 0.5 * Math.Clamp(ramp, 0.0, 1.0), 2);
        }

        if (age >= warnAt && !freezingIsKeepingUp
            && overLineMinutes >= PostgresOutagePredictorThresholds.WraparoundWarningSustainedMinutes)
        {
            var ramp = (double)(age - warnAt) / Math.Max(1, criticalAt - warnAt);
            return (0.5 + 0.5 * Math.Clamp(ramp, 0.0, 1.0), 1);
        }

        return (0.0, 0);
    }

    /// <summary>
    /// One fact per server, carrying the relatively-worst (database, counter), graded per counter through
    /// <see cref="GradeWraparoundCounter"/> with the worse grade taken, never the counters collapsed (they have
    /// different governing settings). A database whose sawtooth is healthy scores 0 and stays visible as context.
    /// </summary>
    private static double ScoreWraparoundTrend(Fact fact)
    {
        /* #4761: a dropped database's last reading is not a wall the server is heading for. */
        if (fact.Metadata.GetValueOrDefault(WraparoundDatabaseGoneKey) >= 1)
            return 0.0;

        var xid = GradeWraparoundCounter(
            (long)fact.Metadata.GetValueOrDefault(WraparoundXidAgeKey),
            (long)fact.Metadata.GetValueOrDefault(WraparoundFreezeMaxAgeKey),
            fact.Metadata.GetValueOrDefault(WraparoundXidKeepingUpKey) >= 1,
            fact.Metadata.GetValueOrDefault(WraparoundXidOverLineMinutesKey));
        var multi = GradeWraparoundCounter(
            (long)fact.Metadata.GetValueOrDefault(WraparoundMultiXactAgeKey),
            (long)fact.Metadata.GetValueOrDefault(WraparoundMultiXactFreezeMaxAgeKey),
            fact.Metadata.GetValueOrDefault(WraparoundMultiXactKeepingUpKey) >= 1,
            fact.Metadata.GetValueOrDefault(WraparoundMultiXactOverLineMinutesKey));

        return Math.Max(xid.Severity, multi.Severity);
    }

    /// <summary>
    /// Horizon persistence on the shared bars: the winning age, whoever held it, stayed at or above the warning age for enough
    /// consecutive captures that form a majority of holder-bearing captures. Ramps to 1.0 at
    /// <c>autovacuum_freeze_max_age</c> (flat 0.5 without it), where the anti-wraparound vacuum cannot advance either.
    ///
    /// <para>Gates read the age across captures, not one holder's win count, so alternating holders still grade (#3691). The
    /// ramp reads the run's floor age, else the latest.</para>
    /// </summary>
    private static double ScoreXminHold(Fact fact)
    {
        var latestAge = (long)fact.Metadata.GetValueOrDefault(XminAgeKey, fact.Value);
        var floorAge = (long)fact.Metadata.GetValueOrDefault(XminHorizonFloorAgeKey, latestAge);
        var total = fact.Metadata.GetValueOrDefault(XminObservationsTotalKey);
        var heldCaptures = fact.Metadata.GetValueOrDefault(XminHeldCapturesKey);

        /* engine-defined: the three gates are the shared PostgresOutagePredictorThresholds symbols the alert
           applies (age bar, majority fraction, minimum observations) — same symbols, same values, now read
           against the horizon's consecutive-capture run instead of one holder's win count. */
        var persistenceArm = floorAge >= PostgresOutagePredictorThresholds.XminAgeWarningThreshold
            && heldCaptures >= PostgresOutagePredictorThresholds.XminMinimumObservations
            && total > 0
            && heldCaptures / total >= PostgresOutagePredictorThresholds.XminPersistenceFraction;

        fact.Metadata[XminPersistenceArmKey] = persistenceArm ? 1 : 0;
        if (!persistenceArm)
            return 0.0;

        /* engine-defined: concerning = the shared xmin warning age; critical = the server's own
           autovacuum_freeze_max_age when known and above it. Flat 0.5 (the alert's Warning) otherwise. */
        var freezeMaxAge = fact.Metadata.GetValueOrDefault(XminFreezeMaxAgeKey);
        if (freezeMaxAge <= PostgresOutagePredictorThresholds.XminAgeWarningThreshold)
            return 0.5;

        return FactScorer.ApplyThresholdFormula(floorAge, PostgresOutagePredictorThresholds.XminAgeWarningThreshold, freezeMaxAge);
    }

    /* ── PG_AUTOVACUUM_WORKERS_SATURATED, PG_AUTOVACUUM_LONG_RUN (#12132) ── */

    /// <summary>Consecutive readable per-minute samples with every worker slot busy before the saturation is a finding and not one
    /// busy minute. unmeasured: chosen, not measured. Ten samples is ten minutes at the default cadence, ten naptimes of the launcher.
    /// The collector binds it into the read and the scorer re-checks it, so a hand-built fact under the gate scores 0.</summary>
    public const int SaturationMinSamples = 10;

    /// <summary>Boost when the worker busy-share anomaly fired in the window (#12132): the saturation is also unusual for this hour of the
    /// week. unmeasured: chosen, not measured (threshold_lineage 0); calibrate against co-fire rates before the next release.</summary>
    public const double WorkersShapeShiftCoFireBoost = 0.2;

    /// <summary>Saturation grades 0.5 at this many minutes of one unbroken run. unmeasured: chosen, not measured (threshold_lineage = 0).</summary>
    public const double SaturationConcerningMinutes = 30.0;

    /// <summary>Saturation grades 1.0 at this many minutes of one unbroken run. unmeasured: chosen, not measured (threshold_lineage = 0).</summary>
    public const double SaturationCriticalMinutes = 240.0;

    /// <summary>A worker still running on one relation grades 0.5 after this many hours. unmeasured: chosen, not measured (threshold_lineage = 0).
    /// The collector binds it as the read's floor, so no worker under it is a fact.</summary>
    public const double LongRunConcerningHours = 1.0;

    /// <summary>A worker still running on one relation grades 1.0 after this many hours. unmeasured: chosen, not measured (threshold_lineage = 0).</summary>
    public const double LongRunCriticalHours = 12.0;

    public const string WorkersRunSamplesKey = "run_samples";
    public const string WorkersRunMinutesKey = "run_minutes";
    public const string WorkersRunOngoingKey = "run_ongoing";
    public const string WorkersMinutesSinceRunKey = "minutes_since_run";
    public const string WorkersSaturatedShareKey = "saturated_share";
    public const string WorkersSaturatedSamplesKey = "saturated_samples";
    public const string WorkersMeasuredSamplesKey = "measured_samples";
    public const string WorkersUnreadableSamplesKey = "unreadable_samples";
    public const string WorkersMaxWorkersKey = "max_workers";
    public const string WorkersPeakWorkersKey = "peak_workers";
    /// <summary>Metadata key, present only when the newest config snapshot had it: <c>autovacuum_max_workers</c> as the server runs it.</summary>
    public const string WorkersConfigMaxWorkersKey = "config_max_workers";
    /// <summary>Metadata key, present only when the snapshot had it: the cost limit autovacuum runs with (<c>autovacuum_vacuum_cost_limit</c>, or <c>vacuum_cost_limit</c> when that is -1).</summary>
    public const string WorkersConfigCostLimitKey = "config_cost_limit";
    /// <summary>Metadata key, present only when the snapshot had it: <c>autovacuum_vacuum_cost_delay</c> in milliseconds (-1 means it follows <c>vacuum_cost_delay</c>).</summary>
    public const string WorkersConfigCostDelayMsKey = "config_cost_delay_ms";

    public const string LongRunHoursKey = "run_hours";
    public const string LongRunWraparoundKey = "to_prevent_wraparound";
    public const string LongRunRunsOnRelationKey = "runs_on_relation";
    public const string LongRunPhaseKey = "phase_code";
    public const string LongRunProgressKey = "scanned_share";
    public const string LongRunIndexPassesKey = "index_vacuum_count";
    public const string LongRunPidKey = "pid";
    public const string LongRunAnalyzeKey = "is_analyze";

    /// <summary>The phases <c>pg_stat_progress_vacuum.phase</c> reports, in the order a vacuum walks them; the index + 1 is the code a fact carries (0 is none or unknown).</summary>
    private static readonly string[] s_vacuumPhases =
    [
        "initializing", "scanning heap", "vacuuming indexes", "vacuuming heap", "cleaning up indexes", "truncating heap", "performing final cleanup",
    ];

    public static double PhaseCode(string? phase)
    {
        var at = phase is null ? -1 : Array.IndexOf(s_vacuumPhases, phase);
        return at < 0 ? 0.0 : at + 1;
    }

    public static string PhaseName(double code) =>
        code >= 1 && code <= s_vacuumPhases.Length ? s_vacuumPhases[(int)code - 1] : "an unknown phase";

    /// <summary>
    /// The longest unbroken run of every slot busy, graded on its span in minutes. Fewer than
    /// <see cref="SaturationMinSamples"/> samples in the run scores 0, since one busy minute is the pool working. The
    /// collector counts only readable samples, so an unreadable stretch neither adds to a run nor reads as idle.
    /// </summary>
    private static double ScoreWorkersSaturated(Fact fact)
    {
        if (fact.Metadata.GetValueOrDefault(WorkersRunSamplesKey) < SaturationMinSamples)
            return 0.0;

        fact.Metadata["threshold_lineage"] = 0;
        return FactScorer.ApplyThresholdFormula(fact.Metadata.GetValueOrDefault(WorkersRunMinutesKey, fact.Value), SaturationConcerningMinutes, SaturationCriticalMinutes);
    }

    /// <summary>One worker still running on one relation, graded on hours since its own transaction started.</summary>
    private static double ScoreAutovacuumLongRun(Fact fact)
    {
        var hours = fact.Metadata.GetValueOrDefault(LongRunHoursKey, fact.Value);
        if (hours < LongRunConcerningHours)
            return 0.0;

        fact.Metadata["threshold_lineage"] = 0;
        return FactScorer.ApplyThresholdFormula(hours, LongRunConcerningHours, LongRunCriticalHours);
    }

    /// <summary>
    /// Vacuum-family amplifiers, each a co-fire read from the fact set. Boost values are unmeasured: chosen.
    ///
    /// <para>Predicates read a sibling's <see cref="Fact.BaseSeverity"/>, never <see cref="Fact.Severity"/>, which is assigned
    /// one fact at a time and so depends on emission order.</para>
    /// </summary>
    private static partial List<AmplifierDefinition> VacuumAmplifiers(string key) => key switch
    {
        PgTargetFactKeys.AutovacuumBacklog => AutovacuumBacklogAmplifiers(),
        PgTargetFactKeys.WraparoundTrend => WraparoundTrendAmplifiers(),
        PgTargetFactKeys.XminHold => XminHoldAmplifiers(),
        PgTargetFactKeys.ConfigAutovacuumOff or PgTargetFactKeys.ConfigMaintWorkMem => VacuumConfigCoFireAmplifiers(),
        PgTargetFactKeys.AutovacuumWorkersSaturated =>
        [
            new()
            {
                Description = "ANOMALY_PG_MAINTENANCE_SHAPE_SHIFT co-fired: the share of busy autovacuum workers this window is unusual against this hour of the week's own routine, so the saturation is a change and not the server's normal",
                /* unmeasured: WorkersShapeShiftCoFireBoost (see the constant). */
                Boost = WorkersShapeShiftCoFireBoost,
                Predicate = facts => facts.TryGetValue(PgTargetFactKeys.MaintenanceShapeShift, out var anomaly) && anomaly.BaseSeverity > 0,
            },
        ],
        _ => [],
    };

    private static List<AmplifierDefinition> AutovacuumBacklogAmplifiers() =>
    [
        new()
        {
            Description = "Dead tuples are RISING through the backlog while autovacuum ran on the table: it is running and losing, not merely late",
            /* unmeasured: chosen, not measured — calibrate against pg_autovacuum_stats before the next release. */
            Boost = 0.3,
            Predicate = facts => facts.TryGetValue(PgTargetFactKeys.AutovacuumBacklog, out var f)
                && f.Metadata.GetValueOrDefault(BacklogSlopePerHourKey) > 0
                && f.Metadata.GetValueOrDefault(BacklogAutovacuumRunsKey) > 0,
        },
        new()
        {
            Description = "autovacuum_enabled is OFF on this table (reloption): the engine will never clear it; only a manual VACUUM can",
            /* unmeasured: chosen, not measured — calibrate against pg_autovacuum_stats before the next release. */
            Boost = 0.5,
            Predicate = facts => facts.TryGetValue(PgTargetFactKeys.AutovacuumBacklog, out var f)
                && f.Metadata.GetValueOrDefault(BacklogTableAutovacuumDisabledKey) >= 1,
        },
        new()
        {
            Description = "PG_XMIN_HOLD co-fired: a held xmin horizon makes these dead tuples unremovable, so vacuuming cannot clear the backlog",
            /* unmeasured: chosen, not measured — calibrate against the dogfood PostgreSQL fleet before the next release. */
            Boost = 0.3,
            Predicate = facts => facts.TryGetValue(PgTargetFactKeys.XminHold, out var f) && f.BaseSeverity > 0,
        },
        new()
        {
            Description = "CONFIG_PG_AUTOVACUUM_OFF co-fired: autovacuum is off server-wide, so the backlog is by configuration, not by load",
            /* unmeasured: chosen, not measured — calibrate against the dogfood PostgreSQL fleet before the next release. */
            Boost = 0.5,
            Predicate = facts => facts.TryGetValue(PgTargetFactKeys.ConfigAutovacuumOff, out var f) && f.BaseSeverity > 0,
        },
        new()
        {
            Description = "Many tables are persistently past their line: the worker pool, not this table's shape, is the bottleneck",
            /* The gate is BacklogManyTables above (measured, 2026-09-19); the boost itself is unmeasured: chosen,
               not measured — calibrate against the dogfood PostgreSQL fleet before the next release. */
            Boost = 0.2,
            Predicate = facts => facts.TryGetValue(PgTargetFactKeys.AutovacuumBacklog, out var f)
                && f.Metadata.GetValueOrDefault(BacklogTablesKey) >= BacklogManyTables,
        },
    ];

    private static List<AmplifierDefinition> WraparoundTrendAmplifiers() =>
    [
        new()
        {
            Description = "PG_XMIN_HOLD co-fired: a held horizon stops freezing outright; the forced vacuum cannot advance relfrozenxid past it",
            /* unmeasured: chosen, not measured — calibrate against the dogfood PostgreSQL fleet before the next release. */
            Boost = 0.5,
            Predicate = facts => facts.TryGetValue(PgTargetFactKeys.XminHold, out var f) && f.BaseSeverity > 0,
        },
        new()
        {
            Description = "PG_AUTOVACUUM_BACKLOG co-fired: the anti-wraparound vacuum queues behind tables autovacuum is already failing to clear",
            /* unmeasured: chosen, not measured — calibrate against the dogfood PostgreSQL fleet before the next release. */
            Boost = 0.3,
            Predicate = facts => facts.TryGetValue(PgTargetFactKeys.AutovacuumBacklog, out var f) && f.BaseSeverity > 0,
        },
    ];

    private static List<AmplifierDefinition> XminHoldAmplifiers() =>
    [
        new()
        {
            Description = "PG_WRAPAROUND_TREND co-fired: the held horizon is already showing as a freeze age autovacuum cannot bring down",
            /* unmeasured: chosen, not measured — calibrate against the dogfood PostgreSQL fleet before the next release. */
            Boost = 0.5,
            Predicate = facts => facts.TryGetValue(PgTargetFactKeys.WraparoundTrend, out var f) && f.BaseSeverity > 0,
        },
        new()
        {
            Description = "PG_AUTOVACUUM_BACKLOG co-fired, tables are past their trigger line and staying there: the damage the hold is doing",
            /* unmeasured: chosen, not measured — calibrate against the dogfood PostgreSQL fleet before the next release. */
            Boost = 0.3,
            Predicate = facts => facts.TryGetValue(PgTargetFactKeys.AutovacuumBacklog, out var f) && f.BaseSeverity > 0,
        },
    ];

    /// <summary>
    /// D5 for the two vacuum-side config keys: a setting alone is a convention card (or, for
    /// <c>maintenance_work_mem</c>, nothing, since it is not an advisory root), and the backlog co-fire upgrades it.
    /// The base for both is <c>ScoreConfigFact</c> (their source is <c>pg_config</c>), and this boost is the vacuum
    /// family's half of the contract.
    /// </summary>
    private static List<AmplifierDefinition> VacuumConfigCoFireAmplifiers() =>
    [
        new()
        {
            Description = "PG_AUTOVACUUM_BACKLOG co-fired: tables are persistently past their own trigger line, so this setting has measured consequences",
            /* unmeasured: chosen, not measured — calibrate against the dogfood PostgreSQL fleet before the next release. */
            Boost = 0.5,
            Predicate = facts => facts.TryGetValue(PgTargetFactKeys.AutovacuumBacklog, out var f) && f.BaseSeverity > 0,
        },
    ];
}
