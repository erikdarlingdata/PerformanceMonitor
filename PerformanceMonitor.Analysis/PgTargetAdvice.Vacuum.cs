/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Text;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// Advice for the vacuum family: dead tuple ratios, wraparound headroom and the xmin holder per
/// <c>holder_source</c>. The causes of a held horizon look alike and need different fixes.
/// </summary>
/// <remarks>
/// Every number comes from the fact and every recommendation names its counter-objective. Never advise switching
/// autovacuum off. Past <c>autovacuum_freeze_max_age</c> the engine is defending itself, and past
/// <c>vacuum_failsafe_age</c> or twice the setting it is a manual VACUUM now. No <c>CREATE INDEX</c>. Per-table
/// <c>ALTER TABLE</c> stays in the prose, since the viewer renders <see cref="AdviceBlock.RemediationTsql"/> as T-SQL.
/// </remarks>
public static partial class PgTargetAdvice
{
    /// <summary>
    /// The <c>pg_xmin_horizon.source</c> vocabulary as numbers, because <see cref="Fact.Metadata"/> is doubles. The
    /// collector encodes with <see cref="HolderSourceCode"/> and the advice decodes with <see cref="HolderSourceName"/>.
    /// Order is persisted only in metadata, never in a key or story path, so it may grow.
    /// </summary>
    private static readonly string[] s_holderSources =
    [
        "unknown",
        "session",
        "replication_slot",
        "replication_slot_catalog",
        "standby_feedback",
        "prepared_transaction",
    ];

    /// <summary>Encodes a <c>pg_xmin_horizon.source</c> value; anything unrecognised is 0 ("unknown").</summary>
    public static int HolderSourceCode(string? source)
    {
        if (string.IsNullOrWhiteSpace(source)) return 0;
        var index = Array.IndexOf(s_holderSources, source.Trim().ToLowerInvariant());
        return index < 0 ? 0 : index;
    }

    /// <summary>Decodes <see cref="HolderSourceCode"/>; an out-of-range code reads as "unknown".</summary>
    public static string HolderSourceName(double code)
    {
        var index = (int)code;
        return index >= 0 && index < s_holderSources.Length ? s_holderSources[index] : s_holderSources[0];
    }

    private static partial AdviceBlock? ComposeVacuum(string key, IReadOnlyDictionary<string, Fact> factsByKey) => key switch
    {
        PgTargetFactKeys.AutovacuumBacklog => ComposeAutovacuumBacklog(factsByKey),
        PgTargetFactKeys.WraparoundTrend => ComposeWraparoundTrend(factsByKey),
        PgTargetFactKeys.XminHold => ComposeXminHold(factsByKey),
        PgTargetFactKeys.ConfigAutovacuumOff => ComposeConfigAutovacuumOff(factsByKey),
        PgTargetFactKeys.ConfigMaintWorkMem => ComposeConfigMaintWorkMem(factsByKey),
        PgTargetFactKeys.ConfigAutovacuumDisabled => ComposeConfigAutovacuumDisabled(factsByKey),
        PgTargetFactKeys.StaleStatistics => ComposeStaleStatistics(factsByKey),
        PgTargetFactKeys.StalePartitionedStatistics => ComposeStalePartitionedStatistics(factsByKey),
        PgTargetFactKeys.AutovacuumWorkersSaturated => ComposeWorkersSaturated(factsByKey),
        PgTargetFactKeys.AutovacuumLongRun => ComposeAutovacuumLongRun(factsByKey),
        _ => null,
    };

    /* ── PG_AUTOVACUUM_BACKLOG ── */

    private static readonly AdviceBlock s_backlogStatic = new(
        Headline: "A table has sat past its own autovacuum trigger line for consecutive samples",
        Investigation:
            "PostgreSQL's autovacuum fires on a table when n_dead_tup exceeds autovacuum_vacuum_threshold + " +
            "autovacuum_vacuum_scale_factor × n_live_tup (per-table reloptions honoured), or on PostgreSQL 13+ when " +
            "inserts since the last vacuum exceed the insert threshold. The collector stores each table's own line " +
            "hourly; this finding is a table past it in at least three consecutive samples, ranked by the RATIO to " +
            "its own threshold rather than the raw count, so a small hot table fifty times past its line outranks a " +
            "large one that is merely busy. The slope of dead tuples across the run and the differenced " +
            "autovacuum_count say whether autovacuum is running and losing or never reaching the table.",
        Remediation:
            "Do not turn autovacuum off to quiet it: an unvacuumed table becomes bloat and, unfrozen, a wraparound " +
            "shutdown. If autovacuum ran and lost, give it more work per second on that table (ALTER TABLE … SET " +
            "(autovacuum_vacuum_cost_limit = …, autovacuum_vacuum_cost_delay = …)) at the cost of more I/O while it " +
            "runs; if it never reached the table, the workers are busy elsewhere: raise autovacuum_max_workers " +
            "(restart) or lower the biggest tables' scale factor so the small hot ones get a turn. Check PG_XMIN_HOLD: " +
            "a held horizon makes dead tuples unremovable and no tuning helps until it is released.");

    /// <summary>The most PostgreSQL accepts for <c>autovacuum_vacuum_cost_limit</c>.</summary>
    private const double CostLimitMax = 10_000;

    private static AdviceBlock ComposeAutovacuumBacklog(IReadOnlyDictionary<string, Fact> facts)
    {
        if (!facts.TryGetValue(PgTargetFactKeys.AutovacuumBacklog, out var f))
            return s_backlogStatic;

        var m = f.Metadata;
        var table = string.IsNullOrEmpty(f.ObjectName) ? "A table" : f.ObjectName;
        var target = CommandTable(f);
        var db = string.IsNullOrEmpty(f.DatabaseName) ? string.Empty : $" in {f.DatabaseName}";
        var ratio = m.GetValueOrDefault(PgTargetScorer.BacklogRatioKey, f.Value);
        var insertArm = m.GetValueOrDefault(PgTargetScorer.BacklogArmIsInsertKey) >= 1;
        var trailing = m.GetValueOrDefault(PgTargetScorer.BacklogTrailingSamplesKey);
        var hours = m.GetValueOrDefault(PgTargetScorer.BacklogHoursKey);
        var dead = m.GetValueOrDefault(PgTargetScorer.BacklogDeadTuplesKey);
        var threshold = m.GetValueOrDefault(PgTargetScorer.BacklogVacuumThresholdKey);
        var live = m.GetValueOrDefault(PgTargetScorer.BacklogLiveTuplesKey);
        var inserts = m.GetValueOrDefault(PgTargetScorer.BacklogInsertsSinceVacuumKey);
        var insertThreshold = m.GetValueOrDefault(PgTargetScorer.BacklogInsertThresholdKey);
        var disabled = m.GetValueOrDefault(PgTargetScorer.BacklogTableAutovacuumDisabledKey) >= 1;
        var others = Math.Max(0, m.GetValueOrDefault(PgTargetScorer.BacklogTablesKey) - 1);
        var version18 = m.TryGetValue(PgTargetScorer.AutovacuumVacuumMaxKey, out var cap);
        var capped = !insertArm && LineIsTheCap(threshold, m);
        var slopeComputable = m.GetValueOrDefault(PgTargetScorer.BacklogSlopeComputableKey) >= 1;
        var slope = m.GetValueOrDefault(PgTargetScorer.BacklogSlopePerHourKey);
        var runsComputable = m.GetValueOrDefault(PgTargetScorer.BacklogRunsComputableKey) >= 1;
        var runs = m.GetValueOrDefault(PgTargetScorer.BacklogAutovacuumRunsKey);
        var xminHeld = facts.TryGetValue(PgTargetFactKeys.XminHold, out var xmin) && xmin.Severity > 0;
        var autovacuumOff = facts.TryGetValue(PgTargetFactKeys.ConfigAutovacuumOff, out var off) && off.BaseSeverity > 0;
        var openTransaction = xminHeld || insertArm ? null : TransactionOpenForTheRun(f, hours, facts);
        /* Several finished runs per sample and no rise: a faster run would have removed no more. */
        var runsRemovedLittle = !xminHeld && !insertArm && openTransaction is null && runsComputable && runs >= 3 * trailing
            && slopeComputable && slope <= 0;

        var headline = insertArm
            ? $"{table}{db} has taken {Fmt(inserts)} inserts since its last vacuum, {FactAdvice.RatioText(ratio)}× its insert-vacuum threshold, for {trailing:0} consecutive samples"
            : $"{table}{db} carries {Fmt(dead)} dead tuples, {FactAdvice.RatioText(ratio)}× its own autovacuum trigger line, for {trailing:0} consecutive samples";

        var inv = new StringBuilder();
        if (insertArm)
        {
            inv.Append($"The append-only arm: {Fmt(inserts)} rows inserted since the last vacuum against a per-table insert threshold of {Fmt(insertThreshold)} ({InsertLineFormula(version18, live)}). ");
            inv.Append("An append-only table has no dead tuples for the dead-tuple rule to see, and a table that is never vacuumed is never frozen: this is the classic wraparound route, which is why the insert arm exists. ");
        }
        else
        {
            inv.Append($"{Fmt(dead)} dead tuples against this table's own trigger line of {Fmt(threshold)} ({DeadLineFormula(capped, live)}, reloptions honoured)");
            if (live > 0 && threshold > 0)
                inv.Append($": the line sits at {PercentText.Of(threshold / live, 1)} of the table");
            inv.Append(". ");
        }

        /* #3691 lane 43 (M3): the next two persistently-backlogged tables BY NAME, with each one's own ratio and
           slope. Before it, the read stopped at one row and the card could only COUNT the others
           (tables_in_backlog) — an operator who read "4 other tables are past their line too" had to call
           get_pg_autovacuum_health to learn which, and the collector had thrown the rows away. The clause rides on the
           subject's persistence sentence because Ranked[0] IS the subject, so "and two more" means "besides this
           table"; empty on a server with one backlogged table, which is the byte-identity arm. */
        var rest = FactAdvice.NameTheRest(f, o =>
        {
            var oRatio = o.Figures?.GetValueOrDefault(PgTargetScorer.BacklogRatioKey) ?? o.Value;
            var oHours = o.Figures?.GetValueOrDefault(PgTargetScorer.BacklogHoursKey) ?? 0;
            var oSlope = o.Figures is not null && o.Figures.TryGetValue(PgTargetScorer.BacklogSlopePerHourKey, out var s)
                ? $", {Fmt(Math.Abs(s))}/h {(s > 0 ? "and rising" : s < 0 ? "and falling" : "and flat")}"
                : string.Empty;
            return $"{FactAdvice.RatioText(oRatio)}× for {FmtHours(oHours)}{oSlope}";
        });

        inv.Append($"The table has been past its line for {trailing:0} consecutive samples spanning {hours:#,##0.#} h{rest}. ");

        if (slopeComputable)
        {
            var verb = slope > 0 ? "rose" : slope < 0 ? "fell" : "held flat";
            inv.Append($"Across that run the {(insertArm ? "insert" : "dead-tuple")} count {verb} at {Fmt(Math.Abs(slope))} per hour (the stored hourly gauge, differenced between samples, a level, not a counter). ");
        }
        else
        {
            inv.Append("The slope across the run is not computable: the run's samples do not span enough time to divide. ");
        }

        if (runsComputable)
        {
            if (runs > 0)
            {
                inv.Append($"autovacuum ran on the table {runs:0} time{(runs == 1 ? string.Empty : "s")} during the run (the cumulative autovacuum_count, differenced, never summed)");
                inv.Append(slope > 0
                    ? ", and the backlog still grew: it is running and LOSING, not merely late. "
                    : ", and did not bring the count under the line. ");
            }
            else
            {
                inv.Append("autovacuum did not run on the table at all during the run (autovacuum_count unchanged): the launcher never reached it. ");
            }
        }
        else
        {
            inv.Append("Whether autovacuum ran during the run cannot be read: autovacuum_count went backwards across the window, which is a statistics reset, not a run count. ");
        }

        if (m.TryGetValue(PgTargetScorer.BacklogHoursSinceLastAutovacuumKey, out var sinceLast))
            inv.Append($"last_autovacuum was {sinceLast:#,##0.#} h before the window end. ");
        else
            inv.Append("The table has no last_autovacuum stamp: it has never been autovacuumed since its statistics were last reset. ");

        if (disabled)
            inv.Append("autovacuum_enabled is OFF on this table (a reloption), so the engine will never clear it. ");
        if (xminHeld)
            inv.Append("PG_XMIN_HOLD co-fired: the xmin horizon is held back, so dead tuples newer than it are not removable by any vacuum, this backlog cannot clear until the holder is released. ");
        if (openTransaction is not null)
            inv.Append($"A session of {(string.IsNullOrEmpty(openTransaction.ObjectName) ? "an unnamed application" : openTransaction.ObjectName)} in the same database held an xid or xmin in one transaction for {FormatDuration(openTransaction.Metadata.GetValueOrDefault(PgTargetScorer.IdleInTransactionHorizonHoldMsKey))}, at least as long as this run, and was last seen holding at most ten minutes before the window's end. VACUUM cannot remove a row that died after that hold began, so more or faster runs do not clear those rows. The two are measured apart, so this can be what keeps them, not proof that it is. ");
        if (autovacuumOff)
            inv.Append("CONFIG_PG_AUTOVACUUM_OFF co-fired: autovacuum is off server-wide, so this backlog is by configuration. ");
        /* The POPULATION, a different number from the named list above: every table that met the gate, which can
           exceed the three rows the read returns. So the count stays and so does the pointer to the tool. */
        if (others > 0)
            inv.Append($"{others:0} other table{(others == 1 ? " is" : "s are")} persistently past their line too: get_pg_autovacuum_health lists them all by ratio. ");

        var rem = new StringBuilder();
        rem.Append("Never switch autovacuum off to make this quiet: the backlog becomes bloat, and an unfrozen table becomes a wraparound shutdown. ");
        if (xminHeld)
        {
            rem.Append("Resolve PG_XMIN_HOLD first, while the horizon is pinned, no VACUUM (manual or automatic) can remove these tuples, and any tuning below only burns I/O. ");
        }

        if (openTransaction is not null)
        {
            rem.Append($"First confirm on the server that the same transaction is still open: in pg_stat_activity, a session of this database whose state is 'idle in transaction' must have an xact_start at least {FormatDuration(openTransaction.Metadata.GetValueOrDefault(PgTargetScorer.IdleInTransactionHorizonHoldMsKey))} ago and a backend_xid or backend_xmin that is not null. A session without either keeps no rows, and a pooled connection can already be in another transaction. Then end it: commit it or roll it back in the application, or run pg_terminate_backend on its pid, which rolls its work back. The next VACUUM of this table, automatic or by hand, can then clear the rows it kept. ");
        }

        if (autovacuumOff)
        {
            rem.Append("Turn autovacuum back on (autovacuum = on in postgresql.conf, then pg_reload_conf(); on a managed service, set it " + ManagedSettings + ", which applies it); until it is, run VACUUM (ANALYZE) on this table by hand. ");
        }
        else if (disabled)
        {
            rem.Append($"Re-enable it for this table: ALTER TABLE {target} SET (autovacuum_enabled = true);, or, if it was disabled for a bulk load still in progress, schedule a manual VACUUM when the load ends. Counter-objective: autovacuum I/O returns to this table. ");
        }
        else if (openTransaction is not null)
        {
            /* Ending the transaction is the whole remedy: tuning cannot remove rows it keeps. */
        }
        else if (runsComputable && runs > 0)
        {
            rem.Append(runsRemovedLittle
                ? $"autovacuum finished {runs:0} runs on this table and the count is still past its line without having risen, so its speed is hardly the limit. Look first for what keeps the rows: get_pg_xmin_horizon shows whether an open transaction, a prepared transaction, a replication slot or a standby holds the horizon. Tune only when nothing does, and then let it work unthrottled HERE rather than server-wide: "
                : "autovacuum is reaching this table and losing, so let it work unthrottled HERE rather than server-wide: ");
            rem.Append($"ALTER TABLE {target} SET (autovacuum_vacuum_cost_delay = 0);, 0 is the engine's own 'no throttling' value (the server default is a 2 ms delay per 200 cost units); a per-table reloption applies at the next run without a restart. Counter-objective: more read and write I/O from autovacuum while it runs on this table. ");
            if (capped)
                rem.Append($"If the line itself is the problem, {Fmt(threshold)} dead rows before a run starts, lower this table's own cap on it: ALTER TABLE {target} SET (autovacuum_vacuum_max_threshold = {Math.Floor(cap / 2):0});, that halves the line. Counter-objective: more frequent, smaller vacuums. ");
            else if (!insertArm && SuggestScaleFactor(threshold, live, BaseOf(m, PgTargetScorer.AutovacuumVacuumBaseKey, DefaultVacuumBase)) is { } lower)
                rem.Append($"If the line itself is the problem, {Fmt(threshold)} dead rows before a run starts, lower this table's own scale factor so runs start earlier and each does less: ALTER TABLE {target} SET (autovacuum_vacuum_scale_factor = {CommandNumber(lower.Suggested)});, that halves the scale factor from about {PercentText.Of(lower.Current, 1)} of the table{BaseNote(BaseOf(m, PgTargetScorer.AutovacuumVacuumBaseKey, DefaultVacuumBase), "autovacuum_vacuum_threshold")}. Counter-objective: more frequent, smaller vacuums. ");
        }
        else if (capped)
        {
            rem.Append($"autovacuum is not reaching this table. With {others + 1:0} table{(others == 0 ? string.Empty : "s")} persistently past their line, the worker pool is the likelier limit: autovacuum_max_workers (default 3, restart to change) or a lower cap on this table's line so long-running vacuums on it do not monopolise the workers. The line is the cap, so a scale factor does not move it: ALTER TABLE {target} SET (autovacuum_vacuum_max_threshold = {Math.Floor(cap / 2):0}); halves it. Counter-objective: more concurrent autovacuum I/O and more frequent vacuums of this table. Confirm nothing is blocking a worker (pg_stat_progress_vacuum, pg_locks). ");
        }
        else
        {
            rem.Append($"autovacuum is not reaching this table. With {others + 1:0} table{(others == 0 ? string.Empty : "s")} persistently past their line, the worker pool is the likelier limit: autovacuum_max_workers (default 3, restart to change) or the biggest tables' scale factor (ALTER TABLE … SET (autovacuum_vacuum_scale_factor = …)) so long-running vacuums on them do not monopolise the workers. Counter-objective: more concurrent autovacuum I/O. Confirm nothing is blocking a worker (pg_stat_progress_vacuum, pg_locks). ");
        }

        if (version18 && !insertArm && !capped && rem.ToString().Contains("autovacuum_vacuum_scale_factor", StringComparison.Ordinal))
            rem.Append(OwnCapSentence);

        if (insertArm && version18 && insertThreshold > 0)
            rem.Append($"For an append-only table the point is freezing: its insert line is {Fmt(insertThreshold)} rows. From PostgreSQL 18 the insert scale factor counts only the part of the table that is not frozen, so it cannot be worked out from the line. Set a fixed line at half of it: ALTER TABLE {target} SET (autovacuum_vacuum_insert_scale_factor = 0, autovacuum_vacuum_insert_threshold = {Math.Floor(insertThreshold / 2):0}); so autovacuum visits after fewer inserts and freezes the new pages in smaller batches. Counter-objective: more frequent vacuum passes, and this table's line no longer grows with it. ");
        else if (insertArm && SuggestScaleFactor(insertThreshold, live, BaseOf(m, PgTargetScorer.AutovacuumInsertBaseKey, DefaultInsertBase)) is { } lowerInsert)
            rem.Append($"For an append-only table the point is freezing: its insert line is {Fmt(insertThreshold)} rows, a scale factor of about {PercentText.Of(lowerInsert.Current, 1)} of the table{BaseNote(BaseOf(m, PgTargetScorer.AutovacuumInsertBaseKey, DefaultInsertBase), "autovacuum_vacuum_insert_threshold")}; ALTER TABLE {target} SET (autovacuum_vacuum_insert_scale_factor = {CommandNumber(lowerInsert.Suggested)}); halves it so autovacuum visits after fewer inserts and freezes the new pages in smaller batches. Counter-objective: a vacuum pass on the table twice as often. ");

        return new AdviceBlock(headline, inv.ToString().TrimEnd(), rem.ToString().TrimEnd());
    }

    /// <summary>A hold last seen longer than this before the window's end counts as over.</summary>
    private const double HoldStillOpenSeconds = 600;

    /// <summary>The idle in transaction fact when its session can be what keeps this table's dead rows: same database, one transaction
    /// that held an xid or xmin at least as long as the run, and seen holding near the window's end. Null otherwise.</summary>
    private static Fact? TransactionOpenForTheRun(Fact backlog, double runHours, IReadOnlyDictionary<string, Fact> facts) =>
        facts.TryGetValue(PgTargetFactKeys.IdleInTransaction, out var idle)
        && idle.Severity > 0
        && !string.IsNullOrEmpty(backlog.DatabaseName)
        && string.Equals(idle.DatabaseName, backlog.DatabaseName, StringComparison.Ordinal)
        && idle.Metadata.TryGetValue(PgTargetScorer.IdleInTransactionHorizonHoldMsKey, out var holdMs)
        && holdMs >= runHours * 3_600_000
        && idle.Metadata.TryGetValue(PgTargetScorer.IdleInTransactionHorizonHoldLastSeenAgeKey, out var lastSeenAge)
        && lastSeenAge <= HoldStillOpenSeconds
            ? idle
            : null;

    /* PostgreSQL 18 added autovacuum_vacuum_max_threshold, so its value on a fact (-1 included) says the version 18 rules apply. */

    /// <summary>Added to scale factor advice on PostgreSQL 18 for a dead row line that is not the server cap: a table's own cap is not stored.</summary>
    internal const string OwnCapSentence = "If the table has its own autovacuum_vacuum_max_threshold, that cap can be what sets the line, and then the cap is the option to change. ";

    private static bool LineIsTheCap(double threshold, Dictionary<string, double> m) =>
        m.TryGetValue(PgTargetScorer.AutovacuumVacuumMaxKey, out var cap) && LineIsTheCap(threshold, cap);

    /// <summary>The stored line is the cap itself. A cap of -1 is off.</summary>
    internal static bool LineIsTheCap(double threshold, double cap) => cap > 0 && Math.Abs(threshold - cap) < 0.5;

    private static string DeadLineFormula(bool capped, double live) => capped
        ? "autovacuum_vacuum_max_threshold, which caps the line"
        : $"autovacuum_vacuum_threshold + autovacuum_vacuum_scale_factor × {Fmt(live)} live tuples";

    private static string InsertLineFormula(bool version18, double live) =>
        "autovacuum_vacuum_insert_threshold + autovacuum_vacuum_insert_scale_factor × "
        + (version18 ? $"the part of {Fmt(live)} live tuples that is not frozen" : $"{Fmt(live)} live tuples");

    /// <summary>The engine defaults of the three fixed bases a trigger line starts from
    /// (<c>autovacuum_vacuum_threshold</c>, <c>autovacuum_analyze_threshold</c>, <c>autovacuum_vacuum_insert_threshold</c>).
    /// The store keeps only each table's effective line (base + scale × rows, reloptions honoured), so the scale factor
    /// is the line less the base (#12135). The base is the config snapshot's value when the fact carries it (#12154),
    /// else these defaults. A reloption override of the base is invisible in the stored line and reads a little off, and
    /// the text names the base it used.</summary>
    private const double DefaultVacuumBase = 50, DefaultAnalyzeBase = 50, DefaultInsertBase = 1000;

    /// <summary>A fixed base above this share of the line means the line is mostly the base, not the scale
    /// factor: halving the factor then barely moves the line and a small table would be told to raise it.</summary>
    private const double MaxBaseShareOfLine = 0.1;

    private readonly record struct ScaleChange(double Current, double Suggested);

    /// <summary>The table's own scale factor worked out from its effective line, and half of it (floored where
    /// it is already tiny). Null when the base dominates the line, or the halved value would not be lower than
    /// the current one: a change is only suggested when it moves in the stated direction (#12135).</summary>
    private static ScaleChange? SuggestScaleFactor(double threshold, double live, AutovacuumBase baseThreshold)
    {
        if (live <= 0 || threshold <= 0 || BaseDominatesLine(threshold, baseThreshold))
            return null;

        var current = (threshold - baseThreshold.Value) / live;
        var suggested = Math.Max(0.001, Math.Round(current / 2, 3, MidpointRounding.AwayFromZero));
        return suggested < current ? new ScaleChange(current, suggested) : null;
    }

    private static bool BaseDominatesLine(double threshold, AutovacuumBase baseThreshold) =>
        baseThreshold.Value > threshold * MaxBaseShareOfLine;

    private static string BaseNote(AutovacuumBase baseThreshold, string setting) =>
        $" (the line less {(baseThreshold.FromServer ? "this server's" : "the default")} {setting} of {Fmt(baseThreshold.Value)} rows, over the live rows)";

    /// <summary>A fixed base and where it came from: the server's own setting from the config snapshot, or the engine default
    /// when the fact carries none (#12154).</summary>
    private readonly record struct AutovacuumBase(double Value, bool FromServer);

    private static AutovacuumBase BaseOf(Dictionary<string, double> m, string key, double engineDefault) =>
        m.TryGetValue(key, out var value) ? new AutovacuumBase(value, true) : new AutovacuumBase(engineDefault, false);

    /* ── PG_WRAPAROUND_TREND ── */

    private static readonly AdviceBlock s_wraparoundStatic = new(
        Headline: "A database's transaction-ID or MultiXact age has reached the engine's own freeze line and is not coming down",
        Investigation:
            "PostgreSQL's 32-bit transaction counter wraps; when a database's oldest unfrozen XID (datfrozenxid) or " +
            "MultiXact ages past autovacuum_freeze_max_age, autovacuum force-starts a wraparound-prevention vacuum " +
            "whether or not the table is otherwise due: reaching that age is ROUTINE (the healthy sawtooth), staying " +
            "at or above it is the finding. Each counter is graded against its OWN setting (the MultiXact default is " +
            "twice the XID one), and the same bars the wraparound alert pages on decide the severity here. The window's " +
            "slope of the age gives a time-to-wall estimate when the age is climbing; when it fell or held, none is stated.",
        Remediation:
            "ROUTINE (at the setting, not recovering): confirm the forced vacuum is running and winning, " +
            "pg_stat_progress_vacuum, and the age falling between collections; find the oldest tables with " +
            "age(relfrozenxid) and check nothing holds the xmin horizon (PG_XMIN_HOLD). EMERGENCY (past twice the " +
            "setting, or past vacuum_failsafe_age at 74.5% of the 2^31 space): run VACUUM (FREEZE) on the oldest " +
            "tables now from a session with vacuum_cost_delay = 0, and keep the database's connections; at the wall " +
            "the server stops accepting writes and the remedy is hours of single-user-mode vacuuming. Never disable " +
            "autovacuum to stop the forced vacuum: it is the only thing standing between the counter and the wall.");

    private static AdviceBlock ComposeWraparoundTrend(IReadOnlyDictionary<string, Fact> facts)
    {
        if (!facts.TryGetValue(PgTargetFactKeys.WraparoundTrend, out var f))
            return s_wraparoundStatic;

        var m = f.Metadata;
        var db = string.IsNullOrEmpty(f.DatabaseName) ? "a database" : f.DatabaseName;
        var multi = m.GetValueOrDefault(PgTargetScorer.WraparoundCounterIsMultiXactKey) >= 1;
        var counter = multi ? "MultiXact" : "XID";
        var settingName = multi ? "autovacuum_multixact_freeze_max_age" : "autovacuum_freeze_max_age";
        var age = multi ? m.GetValueOrDefault(PgTargetScorer.WraparoundMultiXactAgeKey) : m.GetValueOrDefault(PgTargetScorer.WraparoundXidAgeKey);
        var setting = multi ? m.GetValueOrDefault(PgTargetScorer.WraparoundMultiXactFreezeMaxAgeKey) : m.GetValueOrDefault(PgTargetScorer.WraparoundFreezeMaxAgeKey);
        var peak = multi ? m.GetValueOrDefault(PgTargetScorer.WraparoundMultiXactPeakKey) : m.GetValueOrDefault(PgTargetScorer.WraparoundXidPeakKey);
        var keepingUp = (multi ? m.GetValueOrDefault(PgTargetScorer.WraparoundMultiXactKeepingUpKey) : m.GetValueOrDefault(PgTargetScorer.WraparoundXidKeepingUpKey)) >= 1;
        var remaining = multi ? m.GetValueOrDefault(PgTargetScorer.WraparoundMultiXidsRemainingKey) : m.GetValueOrDefault(PgTargetScorer.WraparoundXidsRemainingKey);
        var slope = m.GetValueOrDefault(PgTargetScorer.WraparoundSlopePerHourKey);
        var wallComputable = m.GetValueOrDefault(PgTargetScorer.WraparoundTimeToWallComputableKey) >= 1;
        var hoursToWall = m.GetValueOrDefault(PgTargetScorer.WraparoundHoursToWallKey);
        var arm = (int)m.GetValueOrDefault(PgTargetScorer.WraparoundArmKey);
        var pctOfCeiling = age / PostgresOutagePredictorThresholds.WraparoundCeiling;
        var fractionOfSetting = setting > 0 ? age / setting : 0;
        var xminHeld = facts.TryGetValue(PgTargetFactKeys.XminHold, out var xmin) && xmin.Severity > 0;
        var backlog = facts.TryGetValue(PgTargetFactKeys.AutovacuumBacklog, out var bl) && bl.Severity > 0;
        var emergency = arm is 3 or 4;
        /* #4761: a database whose rows stopped well before the window's end was dropped (or is no longer read); its
           figures are the state it was last seen in, not a reading now — the wording the slot advice uses for a
           dropped slot. A live database's text below is untouched. */
        var gone = m.GetValueOrDefault(PgTargetScorer.WraparoundDatabaseGoneKey) >= 1;
        var sinceLastSeen = FmtHours(m.GetValueOrDefault(PgTargetScorer.WraparoundMinutesSinceLastSeenKey) / 60.0);

        var headline = gone
            ? $"{counter} age in {db} was {Fmt(age)} when last seen {sinceLastSeen} before the window ended: no longer reported (dropped?); not graded"
            : arm switch
        {
            4 => $"{counter} age {Fmt(age)} in {db} is {PercentText.Of(pctOfCeiling, 1)} of the wraparound space: past vacuum_failsafe_age; EMERGENCY",
            3 => $"{counter} age {Fmt(age)} in {db} is past twice {settingName} ({Fmt(setting)}): autovacuum's own defence is losing; EMERGENCY",
            2 => $"{counter} age {Fmt(age)} in {db} is {PercentText.Of(pctOfCeiling, 1)} of the wraparound space: far past this cluster's routine freeze point",
            1 => $"{counter} age {Fmt(age)} in {db} has reached {settingName} ({Fmt(setting)}) and has not come back down",
            _ => $"{counter} age {Fmt(age)} in {db} is {PercentText.Of(fractionOfSetting)} of {settingName}, under the engine's freeze line",
        };

        var inv = new StringBuilder();
        if (gone)
            inv.Append($"This database stopped being reported {sinceLastSeen} before the window ended (dropped, or the collector stopped reading it), so these figures are the state it was last seen in, not a reading of the counter now; it is not graded. ");
        inv.Append(gone
            ? $"{db}: {counter} age was {Fmt(age)}, {PercentText.Of(fractionOfSetting)} of its own {settingName} ({Fmt(setting)}) and {PercentText.Of(pctOfCeiling, 1)} of the 2^31 space; {Fmt(remaining)} {(multi ? "MultiXacts" : "transactions")} remained before the wall. "
            : $"{db}: {counter} age {Fmt(age)}, {PercentText.Of(fractionOfSetting)} of its own {settingName} ({Fmt(setting)}) and {PercentText.Of(pctOfCeiling, 1)} of the 2^31 space; {Fmt(remaining)} {(multi ? "MultiXacts" : "transactions")} remain before the wall. ");
        if (keepingUp)
            inv.Append(gone
                ? $"The counter had come DOWN from its window peak of {Fmt(peak)}: autovacuum's freeze cycle was winning (the routine sawtooth). "
                : $"The counter has come DOWN from its window peak of {Fmt(peak)}: autovacuum's freeze cycle is winning (the routine sawtooth). ");
        else
            inv.Append(gone
                ? $"The last reading WAS the window peak ({Fmt(peak)}): the counter had never been lower inside the window, so the forced anti-wraparound vacuum was not (yet) winning. "
                : $"The latest reading IS the window peak ({Fmt(peak)}): the counter has never been lower inside the window, so the forced anti-wraparound vacuum is not (yet) winning. ");
        inv.Append(wallComputable
            ? gone
                ? $"At the window's slope of {Fmt(slope)} per hour the wall was roughly {FmtHours(hoursToWall)} away at the last reading; that straight-line estimate is moot if the database was dropped. "
                : $"At the window's slope of {Fmt(slope)} per hour the wall is roughly {FmtHours(hoursToWall)} away; the estimate is a straight line through the window, and a workload change moves it. "
            : slope <= 0
                ? "Time-to-wall is not computable: the age fell or held across the window, so a straight line never reaches it. "
                : "Time-to-wall is not computable from this window. ");
        inv.Append(gone
            ? "The other counter's last reading rides in the fact's metadata beside this one; the two are never collapsed. "
            : "The other counter is graded against its own setting separately and rides in the fact's metadata; the two are never collapsed. ");
        if (xminHeld)
            inv.Append("PG_XMIN_HOLD co-fired: a held horizon stops freezing outright, VACUUM can freeze only tuples older than the horizon, so relfrozenxid cannot advance past the holder. ");
        if (backlog)
            inv.Append("PG_AUTOVACUUM_BACKLOG co-fired: the forced freeze vacuum is queuing behind tables autovacuum is already failing to clear. ");

        var rem = new StringBuilder();
        if (gone)
        {
            /* #4761: a database that may no longer exist is not told to VACUUM: every instruction waits for the
               operator to confirm it is still there, and the last-seen grade only says how urgent it is if so. */
            rem.Append("Confirm the database still exists before acting on this (SELECT datname, age(datfrozenxid), mxid_age(datminmxid) FROM pg_database): if it was dropped there is nothing to vacuum and this reading is history. ");
            if (emergency)
                rem.Append($"If it still exists, its last reading was in the EMERGENCY range: read its current age, and if it is still that high find its oldest tables in {db} (SELECT relname, age(relfrozenxid) FROM pg_class WHERE relkind IN ('r','m','t') ORDER BY 2 DESC) and run VACUUM (FREEZE, VERBOSE) on them now from a session with vacuum_cost_delay = 0; if a manual VACUUM cannot advance the age, something holds the horizon (PG_XMIN_HOLD names it) and that must be released first. Then find out why the collector stopped reading it. ");
            else if (arm is 1 or 2)
                rem.Append($"If it still exists and its current age is still past {settingName}, confirm the wraparound-prevention vacuum is running (pg_stat_progress_vacuum) and that the age falls; if it keeps climbing, run VACUUM (FREEZE) on its oldest tables by hand off-peak. Do NOT raise {settingName} to make the crossing go away. Then find out why the collector stopped reading it. ");
            else
                rem.Append($"If it still exists, its age was under {settingName} when it was last seen, so there is nothing to do beyond finding out why the collector stopped reading it. ");
        }
        else if (emergency)
        {
            rem.Append($"EMERGENCY, not routine. Find the oldest tables in {db} (SELECT relname, age(relfrozenxid) FROM pg_class WHERE relkind IN ('r','m','t') ORDER BY 2 DESC) and run VACUUM (FREEZE, VERBOSE) on them now from a session with vacuum_cost_delay = 0: do not wait for autovacuum, whose per-run cost limits are why it fell behind. ");
            if (arm == 4)
                rem.Append("The engine is already past vacuum_failsafe_age and vacuuming without cost limits or index cleanup; that is the last automatic defence. ");
            rem.Append("If a manual VACUUM cannot advance the age, something holds the horizon: an idle transaction, a replication slot, a prepared transaction (PG_XMIN_HOLD names it), and that must be released first. Counter-objective: a freeze vacuum reads every page of the table and is I/O-heavy while it runs; at the wall the alternative is a write-refusing server and hours in single-user mode. ");
        }
        else if (arm is 1 or 2)
        {
            rem.Append($"ROUTINE crossing that has not resolved. autovacuum force-started a wraparound-prevention vacuum when the age reached {settingName}; confirm it is running (pg_stat_progress_vacuum) and that the age falls at the next collections. If it is running and the age still climbs, the oldest tables are large enough that the forced vacuum cannot outrun the workload: raise autovacuum_vacuum_cost_limit (reload) or run VACUUM (FREEZE) on them by hand off-peak. Counter-objective: more autovacuum I/O. Do NOT raise {settingName} to make the crossing go away: it only moves the line closer to the wall. ");
        }
        else
        {
            rem.Append($"Nothing to do: the age is under {settingName} and the freeze cycle is behaving. This fact is context for the vacuum chain. ");
        }

        rem.Append("Never disable autovacuum to stop the forced vacuum: it is the only thing between the counter and the wall.");
        return new AdviceBlock(headline, inv.ToString().TrimEnd(), rem.ToString().TrimEnd());
    }

    /* ── PG_XMIN_HOLD ── */

    private static readonly AdviceBlock s_xminStatic = new(
        Headline: "The xmin horizon stayed pinned across a majority of the window's consecutive captures",
        Investigation:
            "VACUUM can remove only tuples older than the cluster's oldest active snapshot (the xmin horizon). " +
            "Four unrelated causes hold it back and look identical by symptom (dead tuples accumulate, autovacuum " +
            "reports success, nothing shrinks), so the collector attributes each capture to its source: a session " +
            "(idle in transaction or a long query), a replication slot's xmin or catalog_xmin, a standby's " +
            "hot_standby_feedback, or a prepared transaction. Persistence is measured on the HORIZON: the winning " +
            "age, whoever won, staying at or above the same bar the xmin alert pages on for a run of consecutive " +
            "captures, because equally old transactions taking turns as the winner pin the horizon exactly as hard " +
            "as one transaction does. Who held it is reported beside that as shares per kind and a distinct-holder " +
            "count, and named only when one holder won most of the run. A horizon that reached the bar once (a query " +
            "that ran long and finished) is context, not a finding.",
        Remediation:
            "The fix differs completely by holder kind: end an idle-in-transaction session (pg_terminate_backend) and " +
            "find why the application left it open; drop an inactive replication slot whose consumer is gone " +
            "(pg_drop_replication_slot) or fix the consumer; disable hot_standby_feedback or end the long replica query; " +
            "COMMIT PREPARED or ROLLBACK PREPARED an orphaned prepared transaction. Each has a counter-objective: a " +
            "killed transaction, a re-synced replica, a CDC pipeline that must resnapshot, which is why the holder is named.");

    private static AdviceBlock ComposeXminHold(IReadOnlyDictionary<string, Fact> facts)
    {
        if (!facts.TryGetValue(PgTargetFactKeys.XminHold, out var f))
            return s_xminStatic;

        var m = f.Metadata;
        var subject = string.IsNullOrEmpty(f.ObjectName) ? null : f.ObjectName;
        var source = HolderSourceName(m.GetValueOrDefault(PgTargetScorer.XminHolderSourceKey));
        var latestSource = HolderSourceName(m.GetValueOrDefault(PgTargetScorer.XminLatestHolderSourceKey, m.GetValueOrDefault(PgTargetScorer.XminHolderSourceKey)));
        var age = m.GetValueOrDefault(PgTargetScorer.XminAgeKey, f.Value);
        var floor = m.GetValueOrDefault(PgTargetScorer.XminHorizonFloorAgeKey, age);
        var runPeak = m.GetValueOrDefault(PgTargetScorer.XminHorizonRunPeakAgeKey, floor);
        var total = m.GetValueOrDefault(PgTargetScorer.XminObservationsTotalKey);
        var heldCaptures = m.GetValueOrDefault(PgTargetScorer.XminHeldCapturesKey);
        var distinctHolders = m.GetValueOrDefault(PgTargetScorer.XminDistinctHoldersKey);
        var modalShare = m.GetValueOrDefault(PgTargetScorer.XminModalHolderShareKey);
        var dominantSourceShare = m.GetValueOrDefault(PgTargetScorer.XminDominantSourceShareKey);
        var attributed = m.GetValueOrDefault(PgTargetScorer.XminHolderAttributedKey) >= 1;
        var persistenceArm = m.GetValueOrDefault(PgTargetScorer.XminPersistenceArmKey) >= 1;
        var freezeMaxAge = m.GetValueOrDefault(PgTargetScorer.XminFreezeMaxAgeKey);
        var sinceLast = m.GetValueOrDefault(PgTargetScorer.XminMinutesSinceLastHolderKey);
        var backlog = facts.TryGetValue(PgTargetFactKeys.AutovacuumBacklog, out var bl) && bl.Severity > 0;
        var wraparound = facts.TryGetValue(PgTargetFactKeys.WraparoundTrend, out var wa) && wa.Severity > 0;

        /* Sources ALTERNATED: something dominated the run's captures but no KIND reached the dominance share, so
           there is no remedy to lead with. Distinguished from an unrecognised source name (which does reach the
           share, and reads as "unknown") by the share itself — the two would otherwise both arrive as code 0. */
        var sourcesAlternated = heldCaptures > 0
            && dominantSourceShare > 0
            && dominantSourceShare < PgTargetScorer.XminHolderDominanceShare;

        var kind = KindPhrase(source);
        var holder = subject ?? (sourcesAlternated || !attributed ? "no single holder" : "an unidentified holder");

        var headline = persistenceArm
            ? attributed
                ? $"The xmin horizon sat at least {Fmt(floor)} transactions back for {heldCaptures:0} of {total:0} consecutive captures, held by {holder} ({kind})"
                : $"The xmin horizon sat at least {Fmt(floor)} transactions back for {heldCaptures:0} of {total:0} consecutive captures: {distinctHolders:0} holders took turns holding it"
            : $"The xmin horizon reached {Fmt(age)} transactions back but did not stay there ({heldCaptures:0} of {total:0} captures): a transient hold, not a pinned horizon";

        var inv = new StringBuilder();
        inv.Append($"Persistence is measured on the HORIZON: the winning age, whoever won, stayed at or above the shared warning bar ({Fmt(PostgresOutagePredictorThresholds.XminAgeWarningThreshold)}) for {heldCaptures:0} consecutive captures of the {total:0} in the window that recorded any holder ({PercentText.Of((total > 0 ? heldCaptures / total : 0))}; the alert's majority standard is {PercentText.Of(PostgresOutagePredictorThresholds.XminPersistenceFraction)} over at least {PostgresOutagePredictorThresholds.XminMinimumObservations} observations). ");
        if (heldCaptures > 0)
            inv.Append($"Across that run the horizon never came nearer than {Fmt(floor)} transactions and reached {Fmt(runPeak)}; the severity is graded on the floor, because that is the age it held for every capture of the run. ");
        inv.Append(persistenceArm
            ? "That is the pinned-horizon shape the xmin alert pages on, graded on the same bars, and it is graded on the AGE rather than on one holder's identity, because equally old transactions taking turns as the winner hold the horizon exactly as hard as one transaction does (the shape an older reading scored as 0). "
            : "That does not meet the pinned-horizon standard (a query that ran long and finished looks like this), so it is context, not a finding, exactly as the alert would decline to page it. ");
        if (heldCaptures > 0)
        {
            inv.Append($"Attribution, separately: {CountText.Plural((long)distinctHolders, "distinct holder")} won captures of the run, client backends {HolderShare(m.GetValueOrDefault(PgTargetScorer.XminWinnerBackendShareKey))}, replication slots {HolderShare(m.GetValueOrDefault(PgTargetScorer.XminWinnerSlotShareKey))}, standby feedback {HolderShare(m.GetValueOrDefault(PgTargetScorer.XminWinnerStandbyShareKey))}, prepared transactions {HolderShare(m.GetValueOrDefault(PgTargetScorer.XminWinnerPreparedShareKey))}. ");
            inv.Append(attributed
                ? $"{holder} won {PercentText.Of(modalShare)} of the run, at or past the {PercentText.Of(PgTargetScorer.XminHolderDominanceShare)} share this finding needs before it names a holder, so the remedy below is its kind's. The share gates only the name, never the grade. "
                : $"No holder reached the {PercentText.Of(PgTargetScorer.XminHolderDominanceShare)} share this finding needs before naming one. The largest won {PercentText.Of(modalShare)}, so the fact names none. The share gates only the name, never the grade. ");
        }
        inv.Append($"The latest capture's winner was {(latestSource == "unknown" ? "not attributable to a kind" : KindPhrase(latestSource))}, {Fmt(age)} transactions back, {sinceLast:0} min before the window end. ");
        if (freezeMaxAge > 0)
            inv.Append($"Held past this server's autovacuum_freeze_max_age ({Fmt(freezeMaxAge)}) the hold would also stop the anti-wraparound vacuum advancing relfrozenxid; the severity ramps toward critical as the held age approaches it. ");
        if (backlog)
            inv.Append("PG_AUTOVACUUM_BACKLOG co-fired: tables are past their trigger line and staying there, the damage this hold is doing, since dead tuples newer than the horizon cannot be removed. ");
        if (wraparound)
            inv.Append("PG_WRAPAROUND_TREND co-fired: the freeze age is already climbing past the engine's line. ");

        var rem = sourcesAlternated
            ? "Holders of SEVERAL KINDS took turns pinning the horizon, so there is no one remedy: read the shares above, then take the set in order of share, pg_stat_activity (backend_xmin, backend_xid) for backends, pg_replication_slots (xmin, catalog_xmin) for slots, pg_stat_replication for standby feedback, pg_prepared_xacts for prepared transactions. Counter-objective: each release has a different cost (a rolled-back transaction, a consumer that must re-initialise, an irreversible two-phase resolution), which is why the kinds are not treated as one."
            : source switch
        {
            "session" =>
                $"A backend is holding a snapshot: idle in transaction, or a query running for hours. Identify it (pg_stat_activity WHERE backend_xmin IS NOT NULL ORDER BY age(backend_xmin) DESC; the holder text names the pid) and end it with pg_terminate_backend(pid) if it is idle in transaction; then find why the application left the transaction open (a missing COMMIT on an error path, a pooler in transaction mode holding a dead client). Set idle_in_transaction_session_timeout so the next one cannot pin the cluster for hours. Counter-objective: the terminated transaction's work is rolled back.",
            "replication_slot" =>
                $"A replication slot's xmin is pinning the horizon: its consumer has stopped confirming. If the consumer is gone for good, drop the slot (SELECT pg_drop_replication_slot('…'); the holder text names it); if it is merely behind, restart or fix the consumer so it advances. Counter-objective: a dropped slot's consumer must re-initialise from a fresh base copy.",
            "replication_slot_catalog" =>
                $"A logical slot's catalog_xmin is pinning the horizon: the logical decoding consumer (CDC, logical replication subscriber) is not confirming. Check its pipeline; if it is abandoned, drop the slot. Counter-objective: an abandoned CDC pipeline that is later revived must resnapshot.",
            "standby_feedback" =>
                $"A standby with hot_standby_feedback = on is exporting its longest-running query's snapshot to the primary. End the replica query, or set hot_standby_feedback = off on that standby and accept query cancellations there instead (max_standby_streaming_delay). Counter-objective: replica queries may be cancelled by conflicting cleanup.",
            "prepared_transaction" =>
                $"An orphaned prepared transaction (pg_prepared_xacts) is pinning the horizon; its XA coordinator never finished it. COMMIT PREPARED or ROLLBACK PREPARED it by gid: the right choice depends on what the coordinator believes happened. Counter-objective: whichever way it resolves is irreversible.",
            _ =>
                "The holder kind is not one the collector recognises: read pg_stat_activity (backend_xmin), pg_replication_slots (xmin, catalog_xmin) and pg_prepared_xacts directly to find what is pinning the horizon. Counter-objective: none until the holder is identified, every release has a cost only its kind can name.",
        };

        /* Same-kind alternation (five client backends taking turns) keeps the kind's remedy — it is the right
           remedy — but not the promise that one release fixes it: the horizon moves to the next holder. */
        if (heldCaptures > 0 && !attributed && !sourcesAlternated)
            rem = $"{distinctHolders:0} equally old holders took turns holding the horizon: resolving one moves the horizon to the next, not back; look at the SET, not the latest winner. " + rem;

        if (!persistenceArm)
            rem = "No action on this evidence alone, a transient hold is normal; if it recurs: " + rem;

        return new AdviceBlock(headline, inv.ToString().TrimEnd(), rem);
    }

    /// <summary>The <c>pg_xmin_horizon.source</c> vocabulary as English, one phrase per kind.</summary>
    private static string KindPhrase(string source) => source switch
    {
        "session" => "a session",
        "replication_slot" => "a replication slot's xmin",
        "replication_slot_catalog" => "a logical slot's catalog_xmin",
        "standby_feedback" => "a standby's hot_standby_feedback",
        "prepared_transaction" => "a prepared transaction",
        _ => "an unrecognised holder kind",
    };

    /// <summary>A share of the held run as a whole percent for the attribution sentence (0 when the metadata carried
    /// none), spelled the way the same paragraph spells its other shares — no space before the sign — so
    /// "client backends 100%" and "won 76%" read as one voice.</summary>
    private static string HolderShare(double share)
    {
        return string.Format(CultureInfo.InvariantCulture, "{0:0}%", share * 100);
    }

    /* ── CONFIG_PG_AUTOVACUUM_OFF / CONFIG_PG_MAINT_WORK_MEM (collected and base-scored by the config lane;
          the vacuum family owns their advice and their backlog co-fire) ── */

    private static readonly AdviceBlock s_autovacuumOffStatic = new(
        Headline: "autovacuum is OFF server-wide",
        Investigation:
            "autovacuum = off in pg_settings disables the launcher entirely: no table is vacuumed or analysed " +
            "unless someone runs VACUUM by hand, and only the wraparound-prevention vacuum still fires (the engine " +
            "refuses to let that one be disabled). A convention check on its own; when PG_AUTOVACUUM_BACKLOG " +
            "co-fires the consequence is measured.",
        Remediation:
            "Turn it back on: autovacuum = on in postgresql.conf and SELECT pg_reload_conf(); (no restart), or on a managed service, set it " + ManagedSettings + ", which applies it. If it was " +
            "switched off because a run hurt a workload, the answer is per-table cost settings or a lower scale factor " +
            "on that table, never the global switch. Counter-objective: autovacuum's I/O returns.");

    private static AdviceBlock ComposeConfigAutovacuumOff(IReadOnlyDictionary<string, Fact> facts)
    {
        if (!facts.TryGetValue(PgTargetFactKeys.ConfigAutovacuumOff, out var setting))
            return s_autovacuumOffStatic;

        /* #7447: the fact's Value is 1 when autovacuum is off and 0 when it is on. The block above is written for
           the off case, so a read that reaches it with the setting on (audit_config renders every CONFIG_PG_* fact,
           fired or not) must not say the launcher is stopped. */
        if (setting.Value <= 0)
        {
            return new AdviceBlock(
                Headline: "autovacuum is on",
                Investigation: "autovacuum = on in pg_settings, so the launcher is running and tables are vacuumed and analysed when they pass their own trigger line.",
                Remediation: "Nothing to change for this setting.");
        }

        if (facts.TryGetValue(PgTargetFactKeys.AutovacuumBacklog, out var bl) && bl.Severity > 0)
        {
            var table = string.IsNullOrEmpty(bl.ObjectName) ? "a table" : bl.ObjectName;
            var ratio = bl.Metadata.GetValueOrDefault(PgTargetScorer.BacklogRatioKey, bl.Value);
            return s_autovacuumOffStatic with
            {
                Headline = $"autovacuum is OFF server-wide, and {table} is {FactAdvice.RatioText(ratio)}× past its own trigger line because of it",
                Investigation = s_autovacuumOffStatic.Investigation +
                    $" Here it has: {table} has sat past the line autovacuum would have fired at for {bl.Metadata.GetValueOrDefault(PgTargetScorer.BacklogTrailingSamplesKey):0} consecutive samples (PG_AUTOVACUUM_BACKLOG).",
            };
        }

        return s_autovacuumOffStatic;
    }

    private static readonly AdviceBlock s_maintWorkMemStatic = new(
        Headline: "maintenance_work_mem bounds how much of a table each autovacuum pass can clean",
        Investigation:
            "Each autovacuum worker collects dead-tuple identifiers into memory bounded by autovacuum_work_mem " +
            "(which defaults to maintenance_work_mem); when the space fills mid-table the run stops to scan every " +
            "index, then resumes, on PostgreSQL 16 and earlier that is six bytes per dead tuple, capped at 1 GB, so a " +
            "table with tens of millions of dead tuples costs several index passes per vacuum. PostgreSQL 17 replaced " +
            "the array with a radix-tree TID store and the limit stops binding in practice. This setting " +
            "means something only beside PG_AUTOVACUUM_BACKLOG.",
        Remediation:
            "Raise autovacuum_work_mem (reload, not restart) rather than maintenance_work_mem, so manual index builds " +
            "are not affected; size it to the largest backlog's dead-tuple count × 6 bytes on PG ≤ 16. Counter-objective: " +
            "every autovacuum worker may take that much memory at once.");

    private static AdviceBlock ComposeConfigMaintWorkMem(IReadOnlyDictionary<string, Fact> facts)
    {
        if (!facts.TryGetValue(PgTargetFactKeys.ConfigMaintWorkMem, out var setting))
            return s_maintWorkMemStatic;

        var suggested = SizingSentence(facts, PgTargetFactKeys.ConfigMaintWorkMem);
        /* The sentence can also be the reason a raise is blocked, and that helps no index build. */
        if (suggested is not null && PgConfigSizing.Suggest(facts)[PgTargetFactKeys.ConfigMaintWorkMem].Text is not null)
            suggested += " That helps index builds and manual vacuums.";
        if (setting.Metadata.GetValueOrDefault(PgTargetScorer.MaintWorkMemServerMajorKey) is var major && major > PgTargetScorer.LastMajorWithDeadTupleArray)
        {
            return new AdviceBlock(
                Headline: $"maintenance_work_mem does not hold autovacuum back on PostgreSQL {major:0}",
                Investigation: "PostgreSQL 17 and later keep dead-tuple identifiers in a compact store, so the memory limit rarely forces a vacuum to scan the indexes more than once.",
                Remediation: suggested is null
                    ? "Nothing to change for autovacuum. Look at the backlogged table's own settings and at what blocks its vacuum."
                    : suggested + " For the autovacuum backlog, look at the table's own settings and at what blocks its vacuum.");
        }

        double? limit = setting.Metadata.TryGetValue(PgTargetScorer.MaintWorkMemAutovacuumBytesKey, out var autovacuumBytes) ? autovacuumBytes : null;
        /* A sized maintenance_work_mem does not reach autovacuum when autovacuum_work_mem has its own value. */
        var ownLimit = limit is { } own && setting.Metadata.TryGetValue("bytes", out var maintBytes) && own != maintBytes;

        /* A sized value, or the reason a raise is blocked, replaces the advice to raise autovacuum_work_mem. */
        var block = s_maintWorkMemStatic with
        {
            Remediation = suggested is { } sized
                ? sized + (ownLimit
                    ? " It does not reach autovacuum, which uses autovacuum_work_mem here. If a vacuum needs more than one index pass, raise autovacuum_work_mem " +
                      "(a reload is enough) to the largest backlog's dead-tuple count × 6 bytes on PostgreSQL 16 and earlier. Every autovacuum worker may take that much memory at once."
                    : " Autovacuum workers use this setting unless autovacuum_work_mem is set.")
                : Join(s_maintWorkMemStatic.Remediation, NoMemorySentence(facts, PgTargetFactKeys.ConfigMaintWorkMem)),
        };

        if (facts.TryGetValue(PgTargetFactKeys.AutovacuumBacklog, out var bl) && bl.Severity > 0)
        {
            /* The table that needs the most memory, which can differ from the backlog card's own table. */
            var most = setting.Ranked.Count > 0 ? setting.Ranked[0] : null;
            var table = most?.ObjectName ?? (string.IsNullOrEmpty(bl.ObjectName) ? "the backlogged table" : bl.ObjectName);
            var dead = most?.Value ?? bl.Metadata.GetValueOrDefault(PgTargetScorer.BacklogDeadTuplesKey);
            var bytesNeeded = dead * PgTargetScorer.DeadTupleIdBytes;
            var limitText = limit is { } allowed ? $" Autovacuum may use {FmtBytes(allowed)} per worker here." : string.Empty;
            if (limit is { } max && (bytesNeeded <= max || max >= PgTargetScorer.DeadTupleArrayMaxBytes))
            {
                var fits = bytesNeeded <= Math.Min(max, PgTargetScorer.DeadTupleArrayMaxBytes);
                return new AdviceBlock(
                    Headline: fits
                        ? $"maintenance_work_mem is large enough for {table}'s {Fmt(dead)} dead tuples"
                        : $"{table}'s {Fmt(dead)} dead tuples need more than the 1 GB PostgreSQL 16 and earlier can use",
                    Investigation: $"{table} (PG_AUTOVACUUM_BACKLOG) needs about {FmtBytes(bytesNeeded)} to collect its dead tuples in one index pass on PostgreSQL 16 and earlier.{limitText}",
                    Remediation: (suggested, fits) switch
                    {
                        (null, true) => "Nothing to change for this setting. More memory does not shorten this vacuum.",
                        (null, false) => "Do not raise this setting: more memory is not used. Vacuum the table more often, with a lower autovacuum_vacuum_scale_factor on it.",
                        (_, true) => suggested + " More memory does not shorten this autovacuum.",
                        (_, false) => suggested + " For this table, vacuum more often, with a lower autovacuum_vacuum_scale_factor on it.",
                    });
            }

            return block with
            {
                Headline = $"maintenance_work_mem is being tested by {table}'s {Fmt(dead)} dead tuples",
                Investigation = s_maintWorkMemStatic.Investigation +
                    $" Here: {table} carries {Fmt(dead)} dead tuples (PG_AUTOVACUUM_BACKLOG), which on PostgreSQL 16 and earlier needs about {FmtBytes(bytesNeeded)} to collect in one index pass.{limitText}",
            };
        }

        return block;
    }

    /* ── CONFIG_PG_AUTOVACUUM_DISABLED (#3691 step 22, design §3.1): a table that turned autovacuum off and fell
          behind. Collected and scored in this family (source pg_vacuum — the reloption is per table, read from
          pg_autovacuum_stats); the card is the NAMED CAUSE beside the backlog fact, which carries the grade. ── */

    private static readonly AdviceBlock s_autovacuumDisabledStatic = new(
        Headline: "A table with autovacuum_enabled = off has sat past its own autovacuum trigger line",
        Investigation:
            "ALTER TABLE … SET (autovacuum_enabled = off) tells the launcher to skip one table; PostgreSQL still " +
            "computes that table's trigger line (autovacuum_vacuum_threshold + autovacuum_vacuum_scale_factor × " +
            "n_live_tup, or the insert line on 13+) and the collector stores it hourly, so this finding is a table " +
            "the engine WOULD have vacuumed, in at least three consecutive samples, if it had been allowed to. A " +
            "disabled table with no backlog is not reported (someone may be vacuuming it by hand on a schedule), so " +
            "the fact exists only when the reloption has a measured consequence. The one exception the engine " +
            "keeps: the wraparound-prevention vacuum ignores the reloption and will still run at " +
            "autovacuum_freeze_max_age.",
        Remediation:
            "Re-enable it: ALTER TABLE … SET (autovacuum_enabled = true); takes effect at the launcher's next look, " +
            "no restart, at the cost of the vacuum I/O whoever disabled it was avoiding; if a run hurt the workload, " +
            "a per-table cost delay or a lower scale factor is the lever, not the switch. Or keep it off and " +
            "schedule VACUUM (ANALYZE) on the table yourself, accepting that a manual vacuum reads every page and " +
            "holds SHARE UPDATE EXCLUSIVE while it runs (reads and writes continue; DDL and other vacuums wait). " +
            "Never VACUUM FULL as the first lever: it takes ACCESS EXCLUSIVE and rewrites the table.");

    private static AdviceBlock ComposeConfigAutovacuumDisabled(IReadOnlyDictionary<string, Fact> facts)
    {
        if (!facts.TryGetValue(PgTargetFactKeys.ConfigAutovacuumDisabled, out var f))
            return s_autovacuumDisabledStatic;

        var m = f.Metadata;
        var table = string.IsNullOrEmpty(f.ObjectName) ? "A table" : f.ObjectName;
        var target = CommandTable(f);
        var db = string.IsNullOrEmpty(f.DatabaseName) ? string.Empty : $" in {f.DatabaseName}";
        var ratio = m.GetValueOrDefault(PgTargetScorer.BacklogRatioKey, f.Value);
        var insertArm = m.GetValueOrDefault(PgTargetScorer.BacklogArmIsInsertKey) >= 1;
        var hours = m.GetValueOrDefault(PgTargetScorer.BacklogHoursKey);
        var trailing = m.GetValueOrDefault(PgTargetScorer.BacklogTrailingSamplesKey);
        var dead = m.GetValueOrDefault(PgTargetScorer.BacklogDeadTuplesKey);
        var threshold = m.GetValueOrDefault(PgTargetScorer.BacklogVacuumThresholdKey);
        var live = m.GetValueOrDefault(PgTargetScorer.BacklogLiveTuplesKey);
        var inserts = m.GetValueOrDefault(PgTargetScorer.BacklogInsertsSinceVacuumKey);
        var insertThreshold = m.GetValueOrDefault(PgTargetScorer.BacklogInsertThresholdKey);
        var totalBytes = m.GetValueOrDefault(PgTargetScorer.BacklogTotalBytesKey);
        var others = Math.Max(0, m.GetValueOrDefault(PgTargetScorer.AutovacuumDisabledTablesKey) - 1);
        var version18 = m.TryGetValue(PgTargetScorer.AutovacuumVacuumMaxKey, out var cap);
        var capped = !insertArm && LineIsTheCap(threshold, m);
        var serverOff = m.GetValueOrDefault(PgTargetScorer.AutovacuumDisabledServerOffKey) >= 1
            || (facts.TryGetValue(PgTargetFactKeys.ConfigAutovacuumOff, out var off) && off.BaseSeverity > 0);
        var hasLastAutovacuum = m.TryGetValue(PgTargetScorer.BacklogHoursSinceLastAutovacuumKey, out var sinceLast);

        var headline = $"{table}{db} has autovacuum_enabled = off and sits at {FactAdvice.RatioText(ratio)}× its own {(insertArm ? "insert-vacuum" : "autovacuum trigger")} line for {FmtHours(hours)}";

        /* #3691 lane 43: the ranked tables BY NAME, appended to the sentence that states the subject's own ratio
           and hours — because Ranked[0] IS the subject, so "and two more" means "besides the table just
           described" and cannot be misread against the population count below. They used to ride as
           disabled_rank_{n}_ratio / _hours: the same two figures with no name attached, so this card could state
           their shape and not which table. Empty string when the read found only the subject, which is the
           byte-identity arm for every single-disabled-table server. */
        var rest = FactAdvice.NameTheRest(f, o =>
            $"{FactAdvice.RatioText(o.Figures?.GetValueOrDefault(PgTargetScorer.BacklogRatioKey) ?? o.Value)}× for {FmtHours(o.Figures?.GetValueOrDefault(PgTargetScorer.BacklogHoursKey) ?? 0)}");

        var inv = new StringBuilder();
        inv.Append(insertArm
            ? $"The reloption is off on {table}, and the table has taken {Fmt(inserts)} inserts since its last vacuum against its own insert line of {Fmt(insertThreshold)} ({InsertLineFormula(version18, live)}): {ratio:#,##0.#}× the line, for {trailing:0} consecutive samples spanning {FmtHours(hours)}{rest}. "
            : $"The reloption is off on {table}, and the table carries {Fmt(dead)} dead tuples against its own trigger line of {Fmt(threshold)} ({DeadLineFormula(capped, live)}, reloptions honoured): {ratio:#,##0.#}× the line, for {trailing:0} consecutive samples spanning {FmtHours(hours)}{rest}. ");
        inv.Append("The engine computed that line and would have fired; the reloption is the only reason it did not. ");
        if (hasLastAutovacuum)
            inv.Append($"autovacuum last ran on this table {FmtHours(sinceLast)} before the window end. ");
        else
            inv.Append("autovacuum has never run on this table as far as the statistics go (last_autovacuum is null). ");
        if (totalBytes > 0)
            inv.Append($"The table is {FmtBytes(totalBytes)} on disk. ");
        if (serverOff)
            inv.Append("CONFIG_PG_AUTOVACUUM_OFF also fired: the launcher is off server-wide, so the per-table reloption is moot until autovacuum = on, the server setting subsumes this card. ");
        /* The POPULATION, which is a different number from the ranked list: every disabled table that met the
           gate, however many the read returned (the read stops at FactRanked.MaxObjects). So this sentence keeps
           its count and sends the reader to the tool for the tail the card cannot name. */
        if (others > 0)
            inv.Append($"{others:0} more disabled table{(others == 1 ? " has" : "s have")} met the same gate: get_pg_autovacuum_health names them all, disabled tables first. ");
        if (facts.TryGetValue(PgTargetFactKeys.AutovacuumBacklog, out var bl) && bl.Severity > 0)
            inv.Append("PG_AUTOVACUUM_BACKLOG carries the grade (ratio, slope, tables in backlog); this card names the cause. ");

        var rem = new StringBuilder();
        if (serverOff)
            rem.Append("Turn autovacuum back on server-wide first (autovacuum = on in postgresql.conf, then pg_reload_conf(); on a managed service, set it " + ManagedSettings + ", which applies it); the per-table reloption below only matters once the launcher runs. ");
        rem.Append($"Two levers, each with its cost. (1) Re-enable autovacuum on this table: ALTER TABLE {target} SET (autovacuum_enabled = true);, no restart; the launcher picks it up at its next autovacuum_naptime pass and will vacuum it at once because it is already past its line. Counter-objective: the autovacuum I/O whoever disabled it was avoiding returns to this table; if a run was hurting the workload, pair it with ALTER TABLE {target} SET (autovacuum_vacuum_cost_delay = 2); (the server default; the reloption exists so ONE table can be throttled without touching the rest) rather than leaving it off. ");
        /* #11520: the target's platform is not among the facts, so the note carries its own condition. */
        rem.Append($"On a Windows server a delay below the timer tick (about 16 ms) sleeps one whole tick, 12 to 16 ms, so a 2 ms delay throttles harder there than it says. On a Windows server use ALTER TABLE {target} SET ({WindowsVacuumTick.CostDelaySetting} = {WindowsVacuumTick.CostDelayMsText}, {WindowsVacuumTick.CostLimitSetting} = {WindowsVacuumTick.CostLimitValue}); for the same nominal rate as the default. ");
        rem.Append($"(2) Keep it off and schedule the vacuum yourself: VACUUM (ANALYZE) {target}; off-peak, then on a cadence that beats the {(insertArm ? "insert" : "dead-tuple")} rate. Counter-objective: a manual VACUUM reads every page of the table{(totalBytes > 0 ? $" ({FmtBytes(totalBytes)})" : string.Empty)} and holds SHARE UPDATE EXCLUSIVE while it runs (reads and writes continue, DDL and other vacuums wait), and a schedule that slips becomes this finding again. ");
        rem.Append("Never VACUUM FULL as the first lever: it takes ACCESS EXCLUSIVE, rewrites the whole table and blocks every reader and writer for the duration; it is for reclaiming space AFTER the backlog is under control, if ever. ");
        if (capped)
            rem.Append($"If the table was disabled because its runs were too big, re-enable it with a lower cap so each run is smaller: ALTER TABLE {target} SET (autovacuum_vacuum_max_threshold = {Math.Floor(cap / 2):0}); halves the line. Counter-objective: more frequent, smaller vacuums. ");
        else if (!insertArm && SuggestScaleFactor(threshold, live, BaseOf(m, PgTargetScorer.AutovacuumVacuumBaseKey, DefaultVacuumBase)) is { } lower)
        {
            rem.Append($"If the table was disabled because its runs were too big, re-enable it with a lower line so each run is smaller: ALTER TABLE {target} SET (autovacuum_vacuum_scale_factor = {CommandNumber(lower.Suggested)}); halves the scale factor from about {PercentText.Of(lower.Current, 1)} of the table{BaseNote(BaseOf(m, PgTargetScorer.AutovacuumVacuumBaseKey, DefaultVacuumBase), "autovacuum_vacuum_threshold")}. Counter-objective: more frequent, smaller vacuums. ");
            if (version18)
                rem.Append(OwnCapSentence);
        }

        return new AdviceBlock(headline, inv.ToString().TrimEnd(), rem.ToString().TrimEnd());
    }

    /* ── PG_STALE_STATISTICS (#12135) ── */

    private static readonly AdviceBlock s_staleStatisticsStatic = new(
        Headline: "A table's planner statistics are stale",
        Investigation:
            "The planner estimates row counts from the statistics ANALYZE gathers. Autovacuum re-analyzes a table when " +
            "n_mod_since_analyze exceeds autovacuum_analyze_threshold + autovacuum_analyze_scale_factor × reltuples " +
            "(per-table reloptions honoured). The collector stores each table's own line hourly, so this finding is a " +
            "table past it in at least three consecutive samples, or a table that holds rows and has no analyze " +
            "recorded since the statistics counters began and is named only when its analyze line is not known or autovacuum is off for it, ranked by the modifications past the line. After a bulk load or a restore every vacuum signal can " +
            "read green while the plans go bad on wrong row estimates.",
        Remediation:
            "Run ANALYZE on the table. It samples a bounded number of rows (about 300 × default_statistics_target), so " +
            "it is cheap even on a large table, and it takes SHARE UPDATE EXCLUSIVE, which does not block reads or " +
            "writes (DDL and other vacuums on that table wait). For a large table whose line sits too high to be reached, " +
            "lower its scale factor so autoanalyze fires sooner: ALTER TABLE … SET (autovacuum_analyze_scale_factor = …), " +
            "at the cost of more frequent, small analyze runs.");

    private static AdviceBlock ComposeStaleStatistics(IReadOnlyDictionary<string, Fact> facts)
    {
        if (!facts.TryGetValue(PgTargetFactKeys.StaleStatistics, out var f))
            return s_staleStatisticsStatic;

        var m = f.Metadata;
        var table = string.IsNullOrEmpty(f.ObjectName) ? "A table" : f.ObjectName;
        var target = CommandTable(f);
        var db = string.IsNullOrEmpty(f.DatabaseName) ? string.Empty : $" in {f.DatabaseName}";
        var mods = m.GetValueOrDefault(PgTargetScorer.StaleStatsModsKey);
        var threshold = m.GetValueOrDefault(PgTargetScorer.StaleStatsThresholdKey);
        var excess = m.GetValueOrDefault(PgTargetScorer.StaleStatsExcessKey);
        var never = m.GetValueOrDefault(PgTargetScorer.StaleStatsNeverAnalyzedKey) >= 1;
        var live = m.GetValueOrDefault(PgTargetScorer.BacklogLiveTuplesKey);
        var trailing = m.GetValueOrDefault(PgTargetScorer.BacklogTrailingSamplesKey);
        var hours = m.GetValueOrDefault(PgTargetScorer.BacklogHoursKey);
        var totalBytes = m.GetValueOrDefault(PgTargetScorer.BacklogTotalBytesKey);
        var disabled = m.GetValueOrDefault(PgTargetScorer.BacklogTableAutovacuumDisabledKey) >= 1;
        var others = Math.Max(0, m.GetValueOrDefault(PgTargetScorer.StaleStatsTablesKey) - 1);
        var hasLast = m.TryGetValue(PgTargetScorer.StaleStatsHoursSinceAnalyzeKey, out var sinceLast);
        var pastLine = threshold >= 0 && mods > threshold;

        var headline = never && !pastLine
            ? $"{table}{db} holds {Fmt(live)} rows and has no analyze recorded since its statistics counters began"
            : $"{table}{db} has {Fmt(mods)} modifications since its last ANALYZE, {Fmt(excess)} past its own analyze line of {Fmt(threshold)}";

        /* #12212: only a table past a known line has an excess to state, so a never-analyzed table with no excess is
           named without a figure. */
        var rest = FactAdvice.NameTheRest(f, o =>
        {
            var oExcess = o.Figures?.GetValueOrDefault(PgTargetScorer.StaleStatsExcessKey) ?? 0;
            return oExcess > 0 ? $"{Fmt(oExcess)} past the line" : string.Empty;
        });

        var inv = new StringBuilder();
        if (pastLine)
            inv.Append($"{table} has taken {Fmt(mods)} modifications since it was last analyzed against its own trigger line of {Fmt(threshold)} (autovacuum_analyze_threshold + autovacuum_analyze_scale_factor × the table's reltuples, reloptions honoured), for {trailing:0} consecutive samples spanning {FmtHours(hours)}{rest}. ");
        else
        {
            /* #12212: a never-analyzed table is named only when its line cannot say whether autoanalyze should have
               run, so the text gives that case instead of a duration autoanalyze had no reason to cut short. */
            inv.Append($"{table} holds {Fmt(live)} live rows and has no last_analyze and no last_autoanalyze, for {trailing:0} consecutive samples spanning {FmtHours(hours)}{rest}, in the cumulative statistics (pg_stat_user_tables). That view starts empty after pg_stat_reset(), a crash or a standby promotion, and no reset showed in this window's stored samples. The stamps do not show whether the planner has statistics for the table, because pg_statistic can still hold them. ");
            if (threshold < 0)
                inv.Append("Its analyze line is not known, so the samples cannot say whether autoanalyze should have reached it. ");
            if (disabled)
                inv.Append("autovacuum_enabled is off on this table, so autoanalyze does not run on it and there is no line for it to have reached. ");
        }
        if (never && pastLine)
            inv.Append("It also has no analyze recorded since the statistics counters began (no last_analyze and no last_autoanalyze). ");
        else if (hasLast)
            inv.Append($"The table was last analyzed {FmtHours(sinceLast)} before the window end. ");
        if (totalBytes > 0)
            inv.Append($"The table is {FmtBytes(totalBytes)} on disk. ");
        if (disabled && pastLine)
            inv.Append("autovacuum_enabled is off on this table, so autoanalyze will not run on it either. ");
        if (others > 0)
            inv.Append($"{others:0} more table{(others == 1 ? " has" : "s have")} met the same gate: get_pg_autovacuum_health lists the modifications since analyze per table. ");

        var rem = new StringBuilder();
        rem.Append($"Run: ANALYZE {target}; It reads a bounded sample of rows rather than the whole table{(totalBytes > 0 ? $" ({FmtBytes(totalBytes)})" : string.Empty)} and takes SHARE UPDATE EXCLUSIVE, so reads and writes continue and only DDL and vacuums on that table wait. ");
        if (disabled)
            rem.Append($"Autoanalyze is off for this table: re-enable it with ALTER TABLE {target} SET (autovacuum_enabled = true); (no restart, at the cost of the vacuum work it was switched off to avoid) or schedule ANALYZE yourself. ");
        if (!never && live > 0 && threshold > 0)
        {
            var analyzeBase = BaseOf(m, PgTargetScorer.AutovacuumAnalyzeBaseKey, DefaultAnalyzeBase);
            if (SuggestScaleFactor(threshold, live, analyzeBase) is { } lower)
                rem.Append($"The line is {Fmt(threshold)} modifications, a scale factor of about {PercentText.Of(lower.Current, 1)} of the table{BaseNote(analyzeBase, "autovacuum_analyze_threshold")}, which on a large table takes many modifications to reach: ALTER TABLE {target} SET (autovacuum_analyze_scale_factor = {CommandNumber(lower.Suggested)}); halves it so autoanalyze fires sooner, at the cost of more frequent, small analyze runs. ");
            else if (BaseDominatesLine(threshold, analyzeBase))
                rem.Append($"No per-table scale-factor change is indicated: {Fmt(threshold)} modifications is mostly the fixed autovacuum_analyze_threshold ({(analyzeBase.FromServer ? "this server's" : "default")} {Fmt(analyzeBase.Value)}) on a table this small, and a lower scale factor would barely move it. ");
        }

        return new AdviceBlock(headline, inv.ToString().TrimEnd(), rem.ToString().TrimEnd());
    }

    private static readonly AdviceBlock s_stalePartitionedStatic = new(
        Headline: "A partitioned table's own planner statistics are stale",
        Investigation:
            "Autovacuum never analyzes a partitioned parent table (pg_class.relkind = 'p'): it analyzes the partitions, " +
            "and the parent's own statistics, which the planner reads for queries on the parent, stay at whatever the last " +
            "manual ANALYZE left. The collector stores each parent hourly with the sum of its partitions' live rows and the " +
            "row estimate its last ANALYZE left, so this finding is a parent never analyzed while its partitions hold rows, " +
            "or one whose partitions' rows sit past the analyze line away from that estimate, in at least three consecutive samples.",
        Remediation:
            "Run ANALYZE <schema>.<parent>; on the parent. It samples rows from the partitions rather than reading them all " +
            "and takes SHARE UPDATE EXCLUSIVE on the parent and each partition, so reads and writes continue and DDL and " +
            "vacuums on them wait. Autovacuum will not repeat it, so schedule it: with pg_cron, " +
            "SELECT cron.schedule('analyze-<schema>.<parent>', '0 3 * * *', 'ANALYZE <schema>.<parent>'); (the extension must be " +
            "installed in the database that holds the table), or from the job runner you already use.");

    /// <summary>
    /// <c>PG_STALE_PARTITIONED_STATISTICS</c> (#12135): the arm for a partitioned parent, which autovacuum never analyzes,
    /// so no per-table scale-factor advice applies and the fix is a scheduled manual ANALYZE of the parent.
    /// </summary>
    private static AdviceBlock ComposeStalePartitionedStatistics(IReadOnlyDictionary<string, Fact> facts)
    {
        if (!facts.TryGetValue(PgTargetFactKeys.StalePartitionedStatistics, out var f))
            return s_stalePartitionedStatic;

        var m = f.Metadata;
        var parent = string.IsNullOrEmpty(f.ObjectName) ? "A partitioned table" : f.ObjectName;
        var target = CommandTable(f);
        var db = string.IsNullOrEmpty(f.DatabaseName) ? string.Empty : $" in {f.DatabaseName}";
        var live = m.GetValueOrDefault(PgTargetScorer.StalePartitionLiveRowsKey);
        var planner = m.GetValueOrDefault(PgTargetScorer.StaleParentReltuplesKey, -1);
        var threshold = m.GetValueOrDefault(PgTargetScorer.StaleStatsThresholdKey);
        var never = m.GetValueOrDefault(PgTargetScorer.StaleStatsNeverAnalyzedKey) >= 1;
        var trailing = m.GetValueOrDefault(PgTargetScorer.BacklogTrailingSamplesKey);
        var hasLast = m.TryGetValue(PgTargetScorer.StaleStatsHoursSinceAnalyzeKey, out var sinceLast);
        var others = Math.Max(0, m.GetValueOrDefault(PgTargetScorer.StaleStatsTablesKey) - 1);

        var headline = never
            ? $"{parent}{db} is a partitioned table whose partitions hold {Fmt(live)} rows and it has never been analyzed"
            : $"{parent}{db} is a partitioned table whose partitions hold {Fmt(live)} rows against the {Fmt(planner)} its last ANALYZE saw";

        var rest = FactAdvice.NameTheRest(f, o => $"{(o.Figures?.GetValueOrDefault(PgTargetScorer.StaleStatsRatioKey) ?? 0):0.#} times its line");

        var inv = new StringBuilder();
        inv.Append(never
            ? $"{parent} has no last_analyze and no last_autoanalyze while its partitions hold {Fmt(live)} live rows, for {trailing:0} consecutive samples{rest}. "
            : $"The partitions of {parent} hold {Fmt(live)} live rows now and its last ANALYZE left an estimate of {Fmt(planner)}, {Fmt(Math.Abs(live - planner))} apart against an analyze line of {Fmt(threshold)}, for {trailing:0} consecutive samples{rest}. ");
        inv.Append("Autovacuum never analyzes a partitioned parent, so its own statistics stay at the last manual ANALYZE and the planner uses them for queries on the parent. ");
        if (!never && hasLast)
            inv.Append($"The parent was last analyzed {FmtHours(sinceLast)} before the window end. ");
        if (others > 0)
            inv.Append($"{others:0} more partitioned table{(others == 1 ? " has" : "s have")} met the same gate. ");

        var rem = $"Run: ANALYZE {target}; It samples rows from the partitions rather than reading them all and takes SHARE UPDATE EXCLUSIVE on the parent and each partition, so reads and writes continue and DDL and vacuums on them wait. " +
            "Autovacuum will not repeat it, so schedule it: if pg_cron is installed in this database, " +
            $"SELECT cron.schedule({Literal("analyze-" + target)}, '0 3 * * *', {Literal("ANALYZE " + target)}); runs it daily (cron.schedule needs the pg_cron extension, which get_pg_extensions shows), otherwise run it from the job runner you already use.";

        return new AdviceBlock(headline, inv.ToString().TrimEnd(), rem);
    }

    /* ── PG_AUTOVACUUM_WORKERS_SATURATED, PG_AUTOVACUUM_LONG_RUN (#12132) ── */

    private static readonly AdviceBlock s_workersSaturatedStatic = new(
        Headline: "Every autovacuum worker slot has been busy for consecutive samples",
        Investigation:
            "The collector counts the autovacuum workers running once a minute against autovacuum_max_workers. This finding is every slot " +
            "busy in a run of consecutive samples, so a table that needs a vacuum may be waiting for a free worker. Samples taken by a login " +
            "that cannot see other backends are left out, not counted as idle. get_pg_autovacuum_workers names the table each worker is on.",
        Remediation:
            "Find out whether one huge table holds the slots (a long run on one relation: per-table cost settings and autovacuum_work_mem) " +
            "or the pool is simply too small for the number of busy tables (raise autovacuum_max_workers and the shared cost limit together, " +
            "because the cost budget is split across the workers, so more workers alone each run slower). autovacuum_max_workers needs a " +
            "restart before PostgreSQL 18. Counter-objective: more vacuum I/O while it runs.");

    private static AdviceBlock ComposeWorkersSaturated(IReadOnlyDictionary<string, Fact> facts)
    {
        if (!facts.TryGetValue(PgTargetFactKeys.AutovacuumWorkersSaturated, out var f))
            return s_workersSaturatedStatic;

        var m = f.Metadata;
        var maxWorkers = m.GetValueOrDefault(PgTargetScorer.WorkersMaxWorkersKey);
        var samples = m.GetValueOrDefault(PgTargetScorer.WorkersRunSamplesKey);
        var minutes = m.GetValueOrDefault(PgTargetScorer.WorkersRunMinutesKey, f.Value);
        var share = m.GetValueOrDefault(PgTargetScorer.WorkersSaturatedShareKey);
        var measured = m.GetValueOrDefault(PgTargetScorer.WorkersMeasuredSamplesKey);
        var unreadable = m.GetValueOrDefault(PgTargetScorer.WorkersUnreadableSamplesKey);
        var ongoing = m.GetValueOrDefault(PgTargetScorer.WorkersRunOngoingKey) >= 1;
        var ago = m.GetValueOrDefault(PgTargetScorer.WorkersMinutesSinceRunKey);
        var slots = maxWorkers > 0 ? $"All {maxWorkers:0} autovacuum workers" : "Every autovacuum worker";

        var headline = $"{slots} were busy for {Fmt(samples)} consecutive samples ({FmtHours(minutes / 60.0)}), {(ongoing ? "and still are" : $"ending {FmtHours(ago / 60.0)} ago")}";

        var inv = new StringBuilder();
        inv.Append($"Over the window {share:P0} of the {Fmt(measured)} readable samples had every slot busy, and the longest unbroken run is {Fmt(samples)} samples. ");
        if (unreadable > 0)
            inv.Append($"{Fmt(unreadable)} sample{(unreadable == 1 ? " was" : "s were")} taken by a login that could not see other backends and {(unreadable == 1 ? "is" : "are")} not counted either way: grant it pg_monitor. ");
        var longRun = facts.TryGetValue(PgTargetFactKeys.AutovacuumLongRun, out var lr) && lr.BaseSeverity > 0 ? lr : null;
        if (longRun is not null)
        {
            var table = string.IsNullOrEmpty(longRun.ObjectName) ? "one relation" : longRun.ObjectName;
            inv.Append($"One worker has been on {table} for {FmtHours(longRun.Metadata.GetValueOrDefault(PgTargetScorer.LongRunHoursKey, longRun.Value))} (PG_AUTOVACUUM_LONG_RUN), so a single big table is holding a slot. ");
        }
        else
            inv.Append("No single worker stands out as the cause, so the pool is likely too small for the number of tables that need work. ");
        inv.Append("A finding needs 10 samples and is graded 0.5 at 30 minutes and 1.0 at 4 hours. get_pg_autovacuum_workers lists each worker with its table, phase and progress.");

        var rem = new StringBuilder();
        var major = facts.TryGetValue(PgTargetFactKeys.ServerMajorVersion, out var reg) && reg.Value >= 1 ? reg.Value : 0;
        var restart = major >= 18
            ? "from PostgreSQL 18 a reload applies it, up to autovacuum_worker_slots"
            : major >= 1 ? "it needs a restart on this PostgreSQL major" : "it needs a restart before PostgreSQL 18, a reload from 18";
        var haveWorkers = m.TryGetValue(PgTargetScorer.WorkersConfigMaxWorkersKey, out var cfgWorkers);
        var haveCost = m.TryGetValue(PgTargetScorer.WorkersConfigCostLimitKey, out var cost);
        var lines = new StringBuilder();
        if (longRun is null)
        {
            rem.Append("Cost: more concurrent vacuum I/O and memory (each worker may use autovacuum_work_mem). Do not raise the worker count and leave the cost limit, that only slows each worker. ");
            if (haveWorkers)
            {
                var want = Math.Max(cfgWorkers + 2, cfgWorkers * 2);
                rem.Append($"autovacuum_max_workers is {cfgWorkers:0} now. Raise it to {want:0}: ALTER SYSTEM SET autovacuum_max_workers = {want:0}; ({restart}). ");
                lines.Append($"ALTER SYSTEM SET autovacuum_max_workers = {want:0};");
            }
            else
                rem.Append($"The current autovacuum_max_workers is not in a config snapshot yet (SHOW autovacuum_max_workers;), so no line is given. Raising it needs a restart before PostgreSQL 18. ");
            if (!haveCost)
                rem.Append("The cost limit in force is not in a config snapshot yet (SHOW autovacuum_vacuum_cost_limit; and, when that is -1, SHOW vacuum_cost_limit;), so no line is given for it. ");
            else if (cost >= CostLimitMax)
                rem.Append($"The cost limit the workers share is {cost:0}, the highest value PostgreSQL takes, so it cannot be raised with the pool. ");
            else
            {
                var want = Math.Min(Math.Max(cost * 2, 400), CostLimitMax);
                rem.Append($"The cost limit the workers share is {cost:0}, which is split across running workers, so more workers each get a smaller slice: raise it with the pool, ALTER SYSTEM SET autovacuum_vacuum_cost_limit = {want:0}; then SELECT pg_reload_conf(); (no restart). ");
                lines.Append($"{(lines.Length > 0 ? "\n" : string.Empty)}ALTER SYSTEM SET autovacuum_vacuum_cost_limit = {want:0};");
            }
        }
        else
        {
            rem.Append("A slot is held by one long run, so adding workers helps the other tables but not that one: see PG_AUTOVACUUM_LONG_RUN for what to do about it. ");
            if (haveWorkers)
                rem.Append($"autovacuum_max_workers is {cfgWorkers:0} now, so a smaller pool is the cost of leaving it as it is ({restart}).");
        }

        return new AdviceBlock(headline, inv.ToString().TrimEnd(), rem.ToString().TrimEnd(), lines.Length > 0 ? lines.ToString() : null);
    }

    private static readonly AdviceBlock s_autovacuumLongRunStatic = new(
        Headline: "An autovacuum worker has been running on one relation for a long time",
        Investigation:
            "The collector reads pg_stat_activity and pg_stat_progress_vacuum once a minute. This finding is one worker, one transaction, " +
            "still running at the newest sample, started at least an hour earlier. The phase and the heap blocks scanned say how far it has got, " +
            "and an index_vacuum_count above 1 means the dead tuple list filled more than once (autovacuum_work_mem too small).",
        Remediation:
            "Do not cancel an anti-wraparound run. Otherwise let it finish unless it is blocking DDL, and give it more work per second on that " +
            "table with per-table cost settings. Check PG_XMIN_HOLD: a held horizon keeps the run from removing what it finds. " +
            "get_pg_autovacuum_workers shows the worker now. Counter-objective: more vacuum I/O while it runs.");

    private static readonly AdviceBlock s_maintenanceShapeStatic = new(
        Headline: "The autovacuum workers were busier than this hour of the week usually sees",
        Investigation:
            "The share of autovacuum_max_workers slots busy per readable one-minute sample was well above its own hour-of-week norm over the past " +
            "30 days, in the peak and in the window's mean. Samples taken by a login that cannot see other backends are left out of the window and " +
            "of the baseline, not counted as idle. A server whose workers are idle on both sides never fires, and a share under half the slots " +
            "is ordinary vacuum traffic.",
        Remediation:
            "Find what changed. More tables past their own trigger line (get_pg_autovacuum_health), a bulk load or a large delete that left dead " +
            "tuples behind, or a setting change (autovacuum_max_workers, the cost limit and delay, a table's reloptions) each shift the busy share. " +
            "get_pg_autovacuum_workers names the table each worker is on and how long it has run. A deviation that is the new normal after a " +
            "planned change is not a fault; one with a long run on a single relation points at that table's cost settings.");

    private static AdviceBlock? ComposeMaintenanceShapeAnomaly(IReadOnlyDictionary<string, Fact> facts)
    {
        var fallback = s_maintenanceShapeStatic;
        if (!facts.TryGetValue(PgTargetFactKeys.MaintenanceShapeShift, out var fact))
            return fallback;

        var block = ComposeDeviation(fact, fallback, "Busy autovacuum worker share", "peak_busy_share", v => (v * 100).ToString("0", CultureInfo.InvariantCulture) + " % of slots");
        if (ReferenceEquals(block, fallback)) return block;

        var mean = KnobMeta(fact, "avg_busy_share");
        if (mean is null) return block;
        var samples = KnobMeta(fact, "window_samples") ?? 0;
        return block with
        {
            Investigation = block.Investigation + " The window's mean share was " + (mean.Value * 100).ToString("0", CultureInfo.InvariantCulture)
                + " % over " + KnobNum(samples) + " readable sample" + (samples == 1 ? string.Empty : "s")
                + ". get_pg_autovacuum_workers and get_pg_autovacuum_health say which tables the workers were on and which are waiting.",
        };
    }

    private static AdviceBlock ComposeAutovacuumLongRun(IReadOnlyDictionary<string, Fact> facts)
    {
        if (!facts.TryGetValue(PgTargetFactKeys.AutovacuumLongRun, out var f))
            return s_autovacuumLongRunStatic;

        var m = f.Metadata;
        var hours = m.GetValueOrDefault(PgTargetScorer.LongRunHoursKey, f.Value);
        var table = string.IsNullOrEmpty(f.ObjectName) ? "one relation" : f.ObjectName;
        var db = string.IsNullOrEmpty(f.DatabaseName) ? string.Empty : $" in {f.DatabaseName}";
        if (m.GetValueOrDefault(PgTargetScorer.LongRunPhaseKey) == PgTargetScorer.PhaseCode(PgAutovacuumPhase.BrinSummarize))
            return ComposeBrinSummarizeLongRun(table, db, hours, m);

        var toast = IsToastTable(f.ObjectName);
        var named = toast ? CommandName(null, f.ToastOwner) : CommandName(f.ObjectName, f.Relation);
        var wrap = m.GetValueOrDefault(PgTargetScorer.LongRunWraparoundKey) >= 1;
        var analyze = m.GetValueOrDefault(PgTargetScorer.LongRunAnalyzeKey) >= 1;
        var passes = m.GetValueOrDefault(PgTargetScorer.LongRunIndexPassesKey);
        var runs = m.GetValueOrDefault(PgTargetScorer.LongRunRunsOnRelationKey);
        var phase = PgTargetScorer.PhaseName(m.GetValueOrDefault(PgTargetScorer.LongRunPhaseKey));
        var kind = analyze ? "ANALYZE" : wrap ? "anti-wraparound vacuum" : "vacuum";

        var headline = $"An autovacuum {kind} has been running on {table}{db} for {FmtHours(hours)}";

        var inv = new StringBuilder();
        inv.Append($"One worker (pid {m.GetValueOrDefault(PgTargetScorer.LongRunPidKey):0}) has been in the same transaction for {FmtHours(hours)} and was still running at the newest sample. ");
        if (toast)
            inv.Append(named is null
                ? "It is on a TOAST table, which holds the long values of another table. "
                : $"It is on the TOAST table of {named}, which holds that table's long values. ");
        if (!analyze)
        {
            inv.Append(m.TryGetValue(PgTargetScorer.LongRunProgressKey, out var scanned)
                ? $"It is {phase} with {scanned:P0} of the heap scanned. "
                : $"It is {phase}. ");
            if (passes > 1)
                inv.Append($"It has made {Fmt(passes)} index vacuum passes, so the dead tuple list filled {Fmt(passes)} times: autovacuum_work_mem is too small for this table. ");
        }
        if (wrap)
            inv.Append("It is an anti-wraparound run: the engine started it because the table's oldest unfrozen transaction age passed autovacuum_freeze_max_age, and it does not give way to conflicting locks. ");
        if (runs > 1)
            inv.Append($"The window holds {Fmt(runs)} runs on this relation{(wrap ? ", so the vacuum restarted and the earlier work was repeated" : string.Empty)}. ");
        inv.Append("The run is graded 0.5 at 1 hour and 1.0 at 12 hours.");

        var rem = new StringBuilder();
        var lines = new StringBuilder();
        var haveDelay = m.TryGetValue(PgTargetScorer.WorkersConfigCostDelayMsKey, out var delay);
        var haveCost = m.TryGetValue(PgTargetScorer.WorkersConfigCostLimitKey, out var cost);
        if (wrap)
            rem.Append("Do not cancel it: an anti-wraparound run is the engine protecting the database from a transaction ID shutdown, and a cancelled one starts over. Let it finish and make sure nothing holds the xmin horizon (PG_XMIN_HOLD, get_pg_xmin_horizon). ");
        else if (analyze)
            rem.Append("An ANALYZE this long is reading a very large table. It holds no lock that blocks reads or writes, so let it finish. ");
        else
            rem.Append("It will finish on its own. If it is slow, the usual cause is the cost throttle. ");
        if (!analyze)
        {
            if (haveDelay && delay > 0 && IsSystemCatalog(f.ObjectName))
                rem.Append($"autovacuum_vacuum_cost_delay is {CommandNumber(delay)} ms now. This is a system catalog, which takes no settings of its own, so only the server-wide autovacuum_vacuum_cost_delay applies. Lowering it (a reload, no restart) speeds up every autovacuum on the server, at the cost of more I/O. ");
            else if (haveDelay && delay > 0)
            {
                var command = $"ALTER TABLE {named ?? "<schema>.<table>"} SET ({(toast ? "toast." : string.Empty)}autovacuum_vacuum_cost_delay = 0);";
                rem.Append($"autovacuum_vacuum_cost_delay is {CommandNumber(delay)} ms now. Let it work unthrottled on this {(toast ? "TOAST table" : "table")} only: {command} (no restart, takes effect on the next run), at the cost of more I/O while it runs. ");
                if (toast)
                    rem.Append("The setting is made on the table that owns the TOAST table. ");
                if (named is not null)
                    lines.Append(command);
                else if (toast)
                    rem.Append($"To find that table, run this in the same database: SELECT c.oid::regclass FROM pg_catalog.pg_class AS c JOIN pg_catalog.pg_class AS t ON t.oid = c.reltoastrelid WHERE t.relname = {Literal(f.ObjectName!["pg_toast.".Length..])}; ");
            }
            else if (haveDelay)
                rem.Append("autovacuum_vacuum_cost_delay is already 0 here, so the throttle is not the limit: the table is simply large, or the run is waiting on I/O. ");
            else
                rem.Append("The current autovacuum_vacuum_cost_delay is not in a config snapshot yet (SHOW autovacuum_vacuum_cost_delay;), so no line is given. ");
            if (haveCost && !haveDelay)
                rem.Append($"The shared cost limit is {cost:0}. ");
            if (passes > 1)
                rem.Append("Raise autovacuum_work_mem (reload, not restart) so one pass holds the whole dead tuple list: it is allocated per worker, so size it against memory.");
        }

        return new AdviceBlock(headline, inv.ToString().TrimEnd(), rem.ToString().TrimEnd(), lines.Length > 0 ? lines.ToString() : null);
    }

    /// <summary>A worker on a BRIN summarize work item. Its relation is an index, which takes none of the vacuum settings, so there is no command (#13475).</summary>
    private static AdviceBlock ComposeBrinSummarizeLongRun(string index, string db, double hours, IReadOnlyDictionary<string, double> m) => new(
        $"An autovacuum worker has been summarizing the BRIN index {index}{db} for {FmtHours(hours)}",
        $"One worker (pid {m.GetValueOrDefault(PgTargetScorer.LongRunPidKey):0}) has been in the same transaction for {FmtHours(hours)} and was still running at the newest sample. " +
        "It is adding new block ranges to the index, work that the index's autosummarize setting asks for. It is not vacuuming a table. " +
        "The run is graded 0.5 at 1 hour and 1.0 at 12 hours.",
        "Let it finish. It does not block reads or writes of the index's table. A schema change or a manual vacuum of that table that waits for its lock cancels it after deadlock_timeout, because it is not an anti-wraparound run. " +
        "The autovacuum cost settings belong to a table and not to an index, so there is no setting to change here. " +
        "If it does not end, see what the worker waits for (get_pg_blocking, get_pg_wait_stats).");

    /* ── formatting ── */

    private static string Fmt(double value) => value.ToString("N0", CultureInfo.InvariantCulture);

    private static string FmtHours(double hours) => hours switch
    {
        < 1 => $"{hours * 60:0} minutes",
        < 48 => $"{hours:#,##0.#} hours",
        _ => $"{hours / 24:#,##0.#} days",
    };

    private static string FmtBytes(double bytes) => bytes switch
    {
        >= 1024d * 1024 * 1024 => $"{bytes / (1024d * 1024 * 1024):#,##0.#} GB",
        >= 1024d * 1024 => $"{bytes / (1024d * 1024):#,##0.#} MB",
        _ => $"{bytes / 1024d:#,##0.#} kB",
    };
}
