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
using System.Linq;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// #12362 part A: the vacuum advice <c>get_pg_autovacuum_health</c> carries. Pure, and advice only: the product never runs a
/// statement it prints.
/// <para>A table gets advice only when it fell behind in at least <see cref="MinBehindSamples"/> samples and has at least
/// <see cref="MinLiveTuples"/> live rows. A per-table setting is printed only when it starts autovacuum earlier than the current
/// trigger, since on small tables the server default already triggers sooner.</para>
/// <para>unmeasured: the sizing constants are the issue's rulings and have not been checked on very large tables.</para>
/// </summary>
public static class PgVacuumRecommendations
{
    /// <summary>A table below this many live rows gets no advice.</summary>
    public const long MinLiveTuples = 10_000;

    /// <summary>Samples above the trigger point that make a table "behind".</summary>
    public const int MinBehindSamples = 3;

    /// <summary>The floor of the sized trigger, in dead rows.</summary>
    public const double TriggerFloorRows = 10_000;

    /// <summary>The sized trigger as a share of live rows.</summary>
    public const double TriggerShareOfLive = 0.01;

    public const double ScaleFactorMin = 0.001;
    public const double ScaleFactorMax = 0.2;
    public const long SizedThreshold = 1000;

    /// <summary>Inserts since the last vacuum over this multiple of the dead rows makes a table insert-heavy.</summary>
    public const double InsertHeavyMultiple = 10;

    public const int WorkersRaiseBy = 2;
    public const long CostLimitTarget = 2000;
    public const long CostLimitRaiseBelow = 1000;

    /// <summary>Samples of one table's vacuum needed before "index phase dominates" is said, and the share of them in an index phase.</summary>
    public const int MinIndexPhaseSamples = 3;

    public const double IndexPhaseShare = 0.5;

    public const string TablesBasis = "statistics views only";

    private const string OpenTransactionBasisText = "statistics views plus the sampled sessions";

    /// <summary>
    /// #12362 part B: autovacuum log runs of one table in the window at or above this count make it "vacuumed often". Unmeasured: a ruling, not a
    /// field figure. A table behind on its statistics that autovacuum nevertheless visited this often is not short of runs.
    /// </summary>
    public const int OftenRuns = 10;

    /// <summary>Runs that reported their tuples removed, needed before the log says what a run removes (a run with no tuples clause says nothing).</summary>
    public const int MinRunsWithTuples = 3;

    /// <summary>
    /// Mean tuples removed per run, as a share of the table's current dead-tuple trigger, under which a run "removes few". A run that fires at the
    /// trigger removes about the trigger's worth of dead rows, so a tenth of it means the runs do not find what the trigger counted.
    /// </summary>
    public const double FewTuplesShareOfTrigger = 0.1;

    /// <summary>The same share at or over which a run "removes many": each run clears real work, so starting it earlier is the lever.</summary>
    public const double ManyTuplesShareOfTrigger = 0.5;

    /// <summary>How far the raised trigger goes past the current one. Unmeasured: one doubling, so the effect shows in the next windows and is easy to undo.</summary>
    public const double RaiseMultiple = 2;

    /// <summary>The vacuum runs kept per table, newest first. The read asks for one more: a table with more than this ran at least this often in the window (#12362).</summary>
    public const int LogRunsReadPerTable = 100;

    /// <summary>Why the advice has no log runs behind it when at least one table meets the bar for table advice. One reason: the store cannot tell a log that is not read from a logging threshold that no run reached.</summary>
    public const string NoLogRunsReason =
        "No automatic vacuum log run is stored for the tables read in this window: the server log is not being read, log_autovacuum_min_duration is off or higher than every run, or none of them was vacuumed";

    /// <summary>#12504: the limit sentence when the store did not answer the log read for the tables read. That is not "no run is stored", so it names the failure and that a later read can try again.</summary>
    public const string LogReadFailedReason =
        "The automatic vacuum log runs of the tables read in this window could not be read, so the advice has no log runs behind it. A later read can try again";

    /// <summary>#12485: the basis sentence when no table meets the bar for table advice (<see cref="MinBehindSamples"/> samples over the trigger, <see cref="MinLiveTuples"/> live rows). The log is read for those tables only, so an empty list says nothing about the log.</summary>
    public static readonly string NoBehindTablesNote = string.Create(CultureInfo.InvariantCulture,
        $"No table was over its dead-tuple trigger in {MinBehindSamples} or more samples with {MinLiveTuples:N0} or more live rows at the newest sample, the bar for table advice, so no vacuum log runs were read for the trigger advice");

    /// <summary>The server settings the advice names (worker count, cost limit) are read from the newest stored snapshot, also on a read of an earlier window (<c>as_of</c>).</summary>
    public const string ConfigNote = "The server settings named here are the current ones, not the ones in force at the time of the window";

    public const string LargeTableCaveat =
        "These thresholds have not been checked on very large tables. Treat the sizing as a starting point, change one table at a time and watch Dead Tuples in get_pg_autovacuum_health afterwards.";

    /// <summary>One automatic vacuum or analyze run from the server log (<c>pg_log_events</c>, family autovacuum). A null figure was not in the line.</summary>
    public sealed record LogRun(bool IsAnalyze, long? DurationMs, long? TuplesRemoved, long? WalBytes);

    /// <summary>What a table's automatic vacuum runs in the window say. Means are over the runs that carried the figure.</summary>
    /// <param name="VacuumRuns">Automatic vacuum runs (analyze runs are not counted).</param>
    /// <param name="AtCap">The table had more vacuum runs than <see cref="LogRunsReadPerTable"/>: only the newest that many are summarized, and it ran at least that often.</param>
    public sealed record LogRunSummary(
        int VacuumRuns, int RunsWithTuples, double? MeanDurationMs, double? MeanTuplesRemoved, double? MeanWalBytes, bool AtCap);

    /// <summary>The summary of the vacuum runs among <paramref name="runs"/>, or null when there are none.</summary>
    public static LogRunSummary? SummarizeVacuumLogRuns(IReadOnlyList<LogRun>? runs)
    {
        if (runs is null)
            return null;

        var vacuums = runs.Where(r => !r.IsAnalyze).ToList();
        if (vacuums.Count == 0)
            return null;

        /* The read hands over one run more than the cap, newest first: that extra run is how the cap is told from an exact count. */
        var atCap = vacuums.Count > LogRunsReadPerTable;
        if (atCap)
            vacuums = vacuums.Take(LogRunsReadPerTable).ToList();

        static double? AverageOfPresent(IEnumerable<long?> values)
        {
            var present = values.Where(v => v.HasValue).Select(v => v!.Value).ToList();
            return present.Count == 0 ? null : present.Average();
        }

        return new LogRunSummary(
            vacuums.Count, vacuums.Count(r => r.TuplesRemoved.HasValue), AverageOfPresent(vacuums.Select(r => r.DurationMs)),
            AverageOfPresent(vacuums.Select(r => r.TuplesRemoved)), AverageOfPresent(vacuums.Select(r => r.WalBytes)), atCap);
    }

    /// <param name="Samples">Stored samples of the table in the window.</param>
    /// <param name="BehindSamples">Samples above the table's own trigger point (<c>vacuum_threshold</c>, which holds any reloptions
    /// override).</param>
    /// <param name="AutovacuumDisabled">Newest sample says autovacuum is off: switch-back advice and no trigger sizing.</param>
    /// <param name="VacuumThreshold">Newest sample's trigger point in dead tuples, or -1 when not computed.</param>
    /// <param name="InsertVacuumThreshold">Newest sample's insert trigger point, or -1 without one (before PostgreSQL 13).</param>
    /// <param name="LogRuns">The table's runs from the server log in the window (#12362 part B), or null when none were read.</param>
    /// <param name="VacuumMaxThreshold">The server's <c>autovacuum_vacuum_max_threshold</c> (PostgreSQL 18, -1 is off), or null when not
    /// stored. A table's own option is not stored.</param>
    /// <param name="BehindSinceUtc">First sample of the newest run above the trigger point, or null when that run has fewer than <see cref="MinBehindSamples"/>.
    /// A capture of the table's database without a row for the table ends a run, a missed capture does not (#14612).</param>
    /// <param name="OpenTransaction">The oldest open transaction of the table's own database that can keep dead rows, or null when none was read (#14569).</param>
    public sealed record TableBasis(
        string? Database, string? Schema, string? Table, long LiveTuples, long DeadTuples, long VacuumThreshold,
        long InsertsSinceVacuum, long InsertVacuumThreshold, int Samples, int BehindSamples, bool AutovacuumDisabled = false,
        IReadOnlyList<LogRun>? LogRuns = null, long? VacuumMaxThreshold = null,
        DateTime? BehindSinceUtc = null, OpenTransactionBasis? OpenTransaction = null);

    /// <summary>A transaction that held an xid or xmin when it was last sampled. The role stays out: the advice text is not masked for a token without login names.</summary>
    /// <param name="DurationMs">How long it had been open at that sample.</param>
    public sealed record OpenTransactionBasis(int Pid, string? Application, string? State, long DurationMs, DateTime StartedAtUtc);

    /// <param name="Relation">The relation the age belongs to. A TOAST table (relkind t) is advised through its owner.</param>
    /// <param name="XidAge">The relation's own <c>age(relfrozenxid)</c> from <c>pg_wraparound_tables</c>, not the database's age.</param>
    /// <param name="FreezeMaxAge">The database's <c>autovacuum_freeze_max_age</c> from the stored wraparound sample.</param>
    /// <param name="SampledAtUtc">When the capture the age comes from was taken.</param>
    /// <param name="LastVacuumRunUtc">The newest automatic vacuum run of the relation (its owner for a TOAST table) the server log holds in the window, or null when none was read (#12430).</param>
    public sealed record WraparoundBasis(
        string? Database, string? Schema, string? Relation, string? RelKind, string? OwnerSchema, string? OwnerTable,
        long XidAge, long FreezeMaxAge, bool IsTemp, DateTime? SampledAtUtc = null, DateTime? LastVacuumRunUtc = null);

    /// <summary>A database's own age from the stored wraparound sample (<c>get_pg_wraparound_risk</c>'s <c>frozen_xid_age</c>), to be explained by the per-relation list (#12430).</summary>
    /// <param name="ListCapturedAtUtc">When the per-relation list was captured, or null when the database has no row in it.</param>
    public sealed record DatabaseAgeBasis(string Database, long XidAge, long FreezeMaxAge, DateTime MeasuredAtUtc, DateTime? ListCapturedAtUtc);

    /// <param name="MeasuredSamples">Readable worker samples in the window.</param>
    /// <param name="SaturatedSamples">Samples where every worker slot was busy.</param>
    /// <param name="LongestBusyRun">The most of those samples in a row, as the saturation finding counts them (#13482).</param>
    /// <param name="MaxWorkers">The current <c>autovacuum_max_workers</c>, or null when no config snapshot is stored.</param>
    /// <param name="CostLimit">The current <c>autovacuum_vacuum_cost_limit</c> (-1 means "inherit vacuum_cost_limit"), or null when not stored.</param>
    /// <param name="VacuumCostLimit">The current <c>vacuum_cost_limit</c>, in force when <paramref name="CostLimit"/> is -1 (#13420), or null when not stored.</param>
    public sealed record ServerBasis(
        int MeasuredSamples, int SaturatedSamples, int LongestBusyRun, long? MaxWorkers, long? CostLimit, long? VacuumCostLimit);

    /// <param name="Relation">The worker's relation as <c>schema.table</c>.</param>
    /// <param name="IndexPhaseSamples">Of the samples that showed this table's vacuum, those in "vacuuming indexes" or "cleaning up indexes".</param>
    public sealed record IndexPhaseBasis(string? Database, string? Relation, int Samples, int IndexPhaseSamples);

    /// <param name="Kind">per_table_trigger, per_table_trigger_raise, per_table_trigger_already_low, per_table_open_transaction, autovacuum_disabled, freeze_now, workers, cost_limit or index_phase.</param>
    /// <param name="Sql">The statement to run, or null when the advice is a parameter-group change or a review.</param>
    /// <param name="Basis">Where the numbers came from.</param>
    /// <param name="Numbers">The figures the recommendation used.</param>
    public sealed record Recommendation(
        string Kind, string Scope, string? Database, string? Target, string Summary, string? Sql, string Basis,
        IReadOnlyDictionary<string, double> Numbers);

    /// <param name="ProgressCollected">False when the worker progress samples are not stored: the index phase flag is then left out.</param>
    /// <param name="FreezeListNote">One sentence per database whose age is past <c>autovacuum_freeze_max_age</c> while no relation in the stored per-relation list is (#12430), or null. It names the list's oldest relation as the holder of the age.</param>
    /// <param name="Limits">What the advice is missing (#12836): no worker progress samples, or no log runs for a table that is behind. Null when nothing is.</param>
    public sealed record Result(IReadOnlyList<Recommendation> Items, string Basis, bool ProgressCollected, string LargeTableNote, string? FreezeListNote = null, string? Limits = null);

    public static Result Build(
        IEnumerable<TableBasis> tables, IEnumerable<WraparoundBasis> wraparound, ServerBasis? server,
        IEnumerable<IndexPhaseBasis>? indexPhase, bool managedEngine, Func<string?, string?, string> qualify,
        IEnumerable<DatabaseAgeBasis>? databaseAges = null, bool logReadFailed = false)
    {
        ArgumentNullException.ThrowIfNull(tables);
        ArgumentNullException.ThrowIfNull(wraparound);
        ArgumentNullException.ThrowIfNull(qualify);

        var items = new List<Recommendation>();
        var logRuns = 0;
        var behindTables = 0;
        foreach (var table in tables)
        {
            logRuns += SummarizeVacuumLogRuns(table.LogRuns)?.VacuumRuns ?? 0;
            if (IsBehind(table))
                behindTables++;
            var item = ForTable(table, qualify);
            if (item is not null)
                items.Add(item);
        }

        /* #12406: a table and its TOAST table are one VACUUM target, and its age is the larger of the two. The stored rows are ordered by the older of the
           XID and MultiXact ages, so the larger XID age is not necessarily first: pick it here. */
        var frozen = new Dictionary<string, Recommendation>(StringComparer.Ordinal);
        var frozenAge = new Dictionary<string, long>(StringComparer.Ordinal);
        var wraparoundList = wraparound.ToList();
        foreach (var w in wraparoundList)
        {
            var item = ForWraparound(w, qualify);
            if (item is null)
                continue;

            var key = item.Database + "|" + item.Target;
            if (!frozenAge.TryGetValue(key, out var seen) || w.XidAge > seen)
            {
                frozen[key] = item;
                frozenAge[key] = w.XidAge;
            }
        }

        items.AddRange(frozen.Values);

        if (server is not null)
            items.AddRange(ForServer(server, managedEngine));

        var progressCollected = indexPhase is not null;
        if (indexPhase is not null)
        {
            foreach (var phase in indexPhase)
            {
                var item = ForIndexPhase(phase);
                if (item is not null)
                    items.Add(item);
            }
        }

        var basis = (logRuns > 0
            ? string.Create(CultureInfo.InvariantCulture, $"statistics views plus {logRuns:N0} automatic vacuum {(logRuns == 1 ? "run" : "runs")} from the server log (log_autovacuum_min_duration lines)")
            : TablesBasis) + (progressCollected
            ? ", plus the stored autovacuum worker progress samples for the index phase flag"
            : string.Empty);
        basis += ". " + ConfigNote + ".";
        var limits = new List<string>();
        if (!progressCollected)
            limits.Add("Autovacuum worker progress samples are not stored for this window, so no index phase flag is given.");
        if (logRuns == 0 && behindTables == 0)
            basis += " " + NoBehindTablesNote + ".";
        else if (logRuns == 0)
            limits.Add((logReadFailed ? LogReadFailedReason : NoLogRunsReason) + ".");
        return new Result(items, basis, progressCollected, LargeTableCaveat, FreezeListNote(databaseAges, wraparoundList),
            limits.Count == 0 ? null : string.Join(" ", limits));
    }

    /// <summary>
    /// #12430: a database whose age is past <c>autovacuum_freeze_max_age</c> (the rule behind <c>freeze_not_due</c>) while no
    /// relation in the stored per-relation list has reached it has no freeze item to explain it. The list's oldest relation holds
    /// the database's age, shown at its age from the older list capture. One sentence per such database, or null.
    /// </summary>
    internal static string? FreezeListNote(IEnumerable<DatabaseAgeBasis>? databaseAges, IReadOnlyList<WraparoundBasis> list)
    {
        if (databaseAges is null)
            return null;

        var sentences = new List<string>();
        foreach (var d in databaseAges.OrderBy(x => x.Database, StringComparer.Ordinal))
        {
            if (!PgFreezeState.IsDue(d.XidAge, d.FreezeMaxAge))
                continue;

            var rows = list.Where(w => string.Equals(w.Database, d.Database, StringComparison.Ordinal)).ToList();
            if (rows.Any(w => PgFreezeState.IsDue(w.XidAge, d.FreezeMaxAge)))
                continue;

            if (rows.Count == 0)
            {
                /* The collector keeps the top relations of every database it reads, so a database with no row was not read at all. */
                sentences.Add(string.Create(CultureInfo.InvariantCulture,
                    $"The age of database {d.Database} ({d.XidAge:N0}, sampled {d.MeasuredAtUtc:yyyy-MM-dd HH:mm} UTC) is past autovacuum_freeze_max_age ({d.FreezeMaxAge:N0}) but the per-relation list was not captured for this database, so no freeze item names the relation that holds that age."));
                continue;
            }

            /* The list keeps the oldest relations by age, and the relation that sets the database's age is always the oldest, so it is rank 1 here. Its
               listed age is from the list capture and the database age is from the newer sample, which is why the two differ. */
            var oldest = rows
                .OrderByDescending(w => w.XidAge)
                .ThenBy(w => w.Schema, StringComparer.Ordinal)
                .ThenBy(w => w.Relation, StringComparer.Ordinal)
                .First();
            var relation = oldest.Relation ?? "(unnamed relation)";
            var name = string.IsNullOrEmpty(oldest.Schema) ? relation : oldest.Schema + "." + relation;
            if (string.Equals(oldest.RelKind, "t", StringComparison.Ordinal) && !string.IsNullOrEmpty(oldest.OwnerTable))
                name += " (the TOAST table of " + (string.IsNullOrEmpty(oldest.OwnerSchema) ? oldest.OwnerTable : oldest.OwnerSchema + "." + oldest.OwnerTable) + ")";

            var capturedAt = d.ListCapturedAtUtc ?? oldest.SampledAtUtc;
            var captured = capturedAt is { } c
                ? string.Create(CultureInfo.InvariantCulture, $"the list capture at {c:yyyy-MM-dd HH:mm} UTC")
                : "the list capture";
            var lag = oldest.XidAge < d.XidAge * 0.9
                ? " Its age is well below the database age, so datfrozenxid can also lag: it stays where it was after the oldest relation is dropped, until the next vacuum in that database."
                : "";
            sentences.Add(string.Create(CultureInfo.InvariantCulture,
                $"The age of database {d.Database} ({d.XidAge:N0}, sampled {d.MeasuredAtUtc:yyyy-MM-dd HH:mm} UTC) is past autovacuum_freeze_max_age ({d.FreezeMaxAge:N0}) but no relation in the stored per-relation list is. {name} is the relation that holds the database's age, and the {oldest.XidAge:N0} listed for it is its age at {captured}, not at the age sample. See get_pg_wraparound_tables after the next capture for its current age.{lag}"));
        }

        return sentences.Count == 0 ? null : string.Join(" ", sentences);
    }

    private static bool IsBehind(TableBasis t) =>
        t.LiveTuples >= MinLiveTuples && t.BehindSamples >= MinBehindSamples && !string.IsNullOrEmpty(t.Table);

    internal static Recommendation? ForTable(TableBasis t, Func<string?, string?, string> qualify)
    {
        if (!IsBehind(t))
            return null;

        var qualified = qualify(t.Schema, t.Table);

        /* #12362: autovacuum is off on this table, so no trigger would ever fire. Sizing one is the wrong lever: the advice is to turn it back on. */
        if (t.AutovacuumDisabled)
        {
            return new Recommendation("autovacuum_disabled", "table", t.Database, qualified,
                string.Create(CultureInfo.InvariantCulture,
                    $"{qualified} has autovacuum switched off (autovacuum_enabled = false) and carried dead tuples above its own trigger point in {t.BehindSamples} of {t.Samples} samples ({t.LiveTuples:N0} live rows, {t.DeadTuples:N0} dead now). Turn it back on if that is not deliberate. Cost: none beyond autovacuum starting to work on the table. No trigger sizing is given while it is off."),
                $"ALTER TABLE {qualified} SET (autovacuum_enabled = true);", TablesBasis,
                new Dictionary<string, double>(StringComparer.Ordinal)
                {
                    ["live_tuples"] = t.LiveTuples,
                    ["dead_tuples"] = t.DeadTuples,
                    ["samples"] = t.Samples,
                    ["samples_past_trigger"] = t.BehindSamples,
                });
        }

        var live = (double)t.LiveTuples;
        var target = Math.Max(TriggerFloorRows, TriggerShareOfLive * live);
        var scale = Math.Clamp(Math.Round(target / live, 4, MidpointRounding.AwayFromZero), ScaleFactorMin, ScaleFactorMax);
        var resulting = SizedThreshold + scale * live;

        var insertHeavy = t.InsertVacuumThreshold >= 0 && t.InsertsSinceVacuum > InsertHeavyMultiple * t.DeadTuples;
        var current = insertHeavy ? t.InsertVacuumThreshold : t.VacuumThreshold;
        var scaleName = insertHeavy ? "autovacuum_vacuum_insert_scale_factor" : "autovacuum_vacuum_scale_factor";
        var thresholdName = insertHeavy ? "autovacuum_vacuum_insert_threshold" : "autovacuum_vacuum_threshold";

        var numbers = new Dictionary<string, double>(StringComparer.Ordinal)
        {
            ["live_tuples"] = t.LiveTuples,
            ["dead_tuples"] = t.DeadTuples,
            ["inserts_since_vacuum"] = t.InsertsSinceVacuum,
            ["samples"] = t.Samples,
            ["samples_past_trigger"] = t.BehindSamples,
            ["current_trigger_rows"] = current,
            ["sized_trigger_rows"] = Math.Round(resulting),
            ["scale_factor"] = scale,
            ["threshold"] = SizedThreshold,
        };

        var behind = string.Create(CultureInfo.InvariantCulture,
            $"{qualified} had dead tuples above its own autovacuum trigger in {t.BehindSamples} of {t.Samples} samples ({t.LiveTuples:N0} live rows, {t.DeadTuples:N0} dead now). ");

        /* #14569: no trigger size removes rows an open transaction keeps. Inserts are not dead rows, so an insert-heavy table keeps its sizing. */
        if (!insertHeavy && t.OpenTransaction is { } open && t.BehindSinceUtc is { } behindSince && open.StartedAtUtc <= behindSince)
        {
            var duration = PgTargetAdvice.FormatDuration(open.DurationMs);
            var started = open.StartedAtUtc.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
            var application = string.IsNullOrEmpty(open.Application) ? "an unnamed application" : open.Application;
            var state = string.IsNullOrEmpty(open.State) ? string.Empty : $" (state {open.State})";
            return new Recommendation("per_table_open_transaction", "table", t.Database, qualified,
                behind
                + $"The session with pid {open.Pid} of {application} in this database{state} had one transaction open for {duration} and held an xid or xmin when it was last sampled. That transaction began before the table's newest run of samples past its trigger. "
                + "VACUUM cannot remove a row that died after that hold began, so an earlier trigger adds runs that do not remove those rows. The two are measured apart, so this can be what keeps them, not proof that it is. "
                + $"First confirm on the server that the same transaction is still open: in pg_stat_activity, pid {open.Pid} must still have an xact_start of about {started} UTC and a backend_xid or backend_xmin that is not null. If it does not, it keeps no rows now, so end nothing. "
                + "If it does, commit it or roll it back in the application, or run pg_terminate_backend on that pid, which rolls its work back. Look at this advice again after the next VACUUM of the table.",
                null, OpenTransactionBasisText,
                new Dictionary<string, double>(StringComparer.Ordinal)
                {
                    ["live_tuples"] = t.LiveTuples,
                    ["dead_tuples"] = t.DeadTuples,
                    ["samples"] = t.Samples,
                    ["samples_past_trigger"] = t.BehindSamples,
                    ["current_trigger_rows"] = current,
                    ["open_transaction_ms"] = open.DurationMs,
                });
        }

        /* PostgreSQL 18, a dead row trigger that is not the server cap: the table's own cap is not stored, so scale factor advice names it. */
        var ownCapNote = !insertHeavy && t.VacuumMaxThreshold is { } serverCap && !PgTargetAdvice.LineIsTheCap(current, serverCap)
            ? " " + PgTargetAdvice.OwnCapSentence.TrimEnd()
            : string.Empty;

        var log = SummarizeVacuumLogRuns(t.LogRuns);
        var logBasis = TablesBasis;
        var meanTuples = log is { RunsWithTuples: >= MinRunsWithTuples } ? log.MeanTuplesRemoved : null;
        /* #12362 part B: the dead-tuple trigger is what a run is measured against (the insert trigger counts a different thing). */
        var reference = t.VacuumThreshold > 0 ? (double)t.VacuumThreshold : TriggerFloorRows;
        string? logSentence = null;
        if (log is not null)
        {
            logBasis = string.Create(CultureInfo.InvariantCulture,
                $"statistics views plus {log.VacuumRuns:N0} automatic vacuum {(log.VacuumRuns == 1 ? "run" : "runs")} of this table from the server log");
            numbers["log_vacuum_runs"] = log.VacuumRuns;
            if (log.MeanDurationMs is { } ms)
                numbers["log_mean_duration_ms"] = Math.Round(ms);
            if (meanTuples is { } mean)
                numbers["log_mean_tuples_removed"] = Math.Round(mean);
            if (log.MeanWalBytes is { } wal)
                numbers["log_mean_wal_bytes"] = Math.Round(wal);

            logSentence = FormattableString.Invariant(
                    $"The server log holds {(log.AtCap ? "at least " : string.Empty)}{log.VacuumRuns:N0} automatic vacuum {(log.VacuumRuns == 1 ? "run" : "runs")} of it in the window")
                + (meanTuples is { } m ? FormattableString.Invariant($", removing {m:N0} dead tuples each on average") : string.Empty)
                + (log.MeanDurationMs is { } d ? FormattableString.Invariant($", {d / 1000:0.#} seconds each on average") : string.Empty)
                + (log.MeanWalBytes is { } w ? FormattableString.Invariant($", {w:N0} bytes of WAL each on average") : string.Empty) + ". ";
        }

        /* #12362 part B: autovacuum already visits this table often and each run removes little. Starting it earlier would only add runs that find
           little, so the trigger is RAISED (or, when it cannot go higher, left alone with the reason), where the statistics views alone would lower it.
           Only a table whose advice sits on the dead-tuple trigger: a run started by the insert trigger finds few dead tuples by design, so few tuples
           per run says nothing about an insert-heavy table. */
        if (log is not null && !insertHeavy && current > 0 && log.VacuumRuns >= OftenRuns && meanTuples is { } few && few < FewTuplesShareOfTrigger * reference)
        {
            var raised = Math.Clamp(Math.Round((RaiseMultiple * current - SizedThreshold) / live, 4, MidpointRounding.AwayFromZero), ScaleFactorMin, ScaleFactorMax);
            var raisedTrigger = SizedThreshold + raised * live;
            var why = string.Create(CultureInfo.InvariantCulture,
                $"{logSentence}That is under {FewTuplesShareOfTrigger:P0} of its dead-tuple trigger ({current:N0} rows), so these runs are not short of triggers and a lower setting would only add more of them. ");
            /* PostgreSQL 18: a line that is the cap does not move with the scale factor, so the cap is what to raise. */
            if (t.VacuumMaxThreshold is { } cap && PgTargetAdvice.LineIsTheCap(current, cap))
            {
                var newCap = (long)Math.Min(RaiseMultiple * current, int.MaxValue);
                var capNumbers = new Dictionary<string, double>(numbers, StringComparer.Ordinal)
                {
                    ["sized_trigger_rows"] = newCap,
                    ["max_threshold"] = newCap,
                };
                capNumbers.Remove("scale_factor");
                capNumbers.Remove("threshold");
                return new Recommendation("per_table_trigger_raise", "table", t.Database, qualified,
                    behind + why + string.Create(CultureInfo.InvariantCulture,
                        $"The trigger is the cap (autovacuum_vacuum_max_threshold), so a higher scale factor does not move it. Raise the cap on this table to {newCap:N0}: the trigger then rises to that, or to the table's scale factor line if that is lower. Cost: fewer, larger vacuum runs, so dead rows wait longer between runs, and the ALTER TABLE takes a brief SHARE UPDATE EXCLUSIVE lock. Runs that remove little while the table stays behind often mean something holds back cleanup, so check that first (get_pg_xmin_horizon)."),
                    string.Create(CultureInfo.InvariantCulture,
                        $"ALTER TABLE {qualified} SET (autovacuum_vacuum_max_threshold = {newCap});"),
                    logBasis, capNumbers);
            }

            if (raisedTrigger > current)
            {
                /* The server cap also stops a raise that would pass it. A line already above it has a cap of its own, which the note below names. */
                var stop = t.VacuumMaxThreshold is { } max && max > current && raisedTrigger > max ? max : (long?)null;
                var stopNote = stop is null ? string.Empty : " The server's autovacuum_vacuum_max_threshold stops it there.";
                raisedTrigger = stop ?? raisedTrigger;
                var raiseNumbers = new Dictionary<string, double>(numbers, StringComparer.Ordinal)
                {
                    ["scale_factor"] = raised,
                    ["sized_trigger_rows"] = Math.Round(raisedTrigger),
                };
                return new Recommendation("per_table_trigger_raise", "table", t.Database, qualified,
                    behind + why + string.Create(CultureInfo.InvariantCulture,
                        $"Raise the trigger to about {raisedTrigger:N0} dead rows instead of {current:N0}.{stopNote} Cost: fewer, larger vacuum runs, so dead rows wait longer between runs, and the ALTER TABLE takes a brief SHARE UPDATE EXCLUSIVE lock. Runs that remove little while the table stays behind often mean something holds back cleanup, so check that first (get_pg_xmin_horizon).") + ownCapNote,
                    string.Create(CultureInfo.InvariantCulture,
                        $"ALTER TABLE {qualified} SET ({scaleName} = {raised.ToString("0.####", CultureInfo.InvariantCulture)}, {thresholdName} = {SizedThreshold});"),
                    logBasis, raiseNumbers);
            }

            return new Recommendation("per_table_trigger_already_low", "table", t.Database, qualified,
                behind + why + "The trigger is already at the top of the range this advice sizes, so there is no setting to raise here. Look at what holds back cleanup (get_pg_xmin_horizon).",
                null, logBasis, numbers);
        }

        /* Only an advice that starts autovacuum earlier is printed: a trigger already at or under the sized one is not the lever. */
        if (current > 0 && resulting >= current)
        {
            return new Recommendation("per_table_trigger_already_low", "table", t.Database, qualified,
                behind + string.Create(CultureInfo.InvariantCulture,
                    $"Its {(insertHeavy ? "insert " : string.Empty)}trigger is already {current:N0} rows, at or under the {resulting:N0} the sizing gives, so a lower setting is not the fix. Look at worker saturation and the cost limit (the server-level items), and at what holds back cleanup (get_pg_xmin_horizon)."),
                null, logBasis, numbers);
        }

        var sql = string.Create(CultureInfo.InvariantCulture,
            $"ALTER TABLE {qualified} SET ({scaleName} = {scale.ToString("0.####", CultureInfo.InvariantCulture)}, {thresholdName} = {SizedThreshold});");
        var summary = behind + string.Create(CultureInfo.InvariantCulture,
            $"{(insertHeavy ? "It is insert-heavy (inserts since its last vacuum are over 10 times its dead rows), so the insert trigger is sized. " : string.Empty)}Start autovacuum at about {resulting:N0} {(insertHeavy ? "inserted" : "dead")} rows instead of {(current > 0 ? current.ToString("N0", CultureInfo.InvariantCulture) : "the current trigger")}. Cost: more frequent, smaller vacuum runs on this table, and the ALTER TABLE takes a brief SHARE UPDATE EXCLUSIVE lock.");
        /* #12362 part B: runs that each remove a real share of the trigger and a table that is still behind: the log confirms the statistics views.
           Measured against the dead-tuple trigger, so an insert-heavy table (sized on the insert trigger) keeps its advice as it was. */
        if (!insertHeavy && meanTuples is { } many && many >= ManyTuplesShareOfTrigger * reference)
        {
            summary += string.Create(CultureInfo.InvariantCulture,
                $" {logSentence}Each run removes at least {ManyTuplesShareOfTrigger:P0} of the trigger and the table is still behind, so the log confirms that earlier runs are the lever.");
        }

        return new Recommendation("per_table_trigger", "table", t.Database, qualified, summary + ownCapNote, sql, logBasis, numbers);
    }

    /// <summary>
    /// #12406: a freeze item for a table whose own age has reached <c>autovacuum_freeze_max_age</c>, judged by <see cref="PgFreezeState.IsDue"/>, the rule
    /// <c>get_pg_wraparound_risk</c> uses for <c>freeze_not_due</c>. A table under that age gets none, so the two reads cannot call one age different things.
    /// </summary>
    internal static Recommendation? ForWraparound(WraparoundBasis w, Func<string?, string?, string> qualify)
    {
        if (w.IsTemp || !PgFreezeState.IsDue(w.XidAge, w.FreezeMaxAge))
            return null;

        /* #12430: autovacuum ran on this table after the age was sampled, so the sampled age is older than that run and a hand freeze of it is not
           advised from it. The next capture shows whether the run froze it. */
        if (w.SampledAtUtc is { } sampled && w.LastVacuumRunUtc is { } ran && ran > sampled)
            return null;

        var toast = string.Equals(w.RelKind, "t", StringComparison.Ordinal) && !string.IsNullOrEmpty(w.OwnerTable);
        var schema = toast ? w.OwnerSchema : w.Schema;
        var name = toast ? w.OwnerTable : w.Relation;
        if (string.IsNullOrEmpty(name))
            return null;

        var qualified = qualify(schema, name);
        var share = (double)w.XidAge / w.FreezeMaxAge;
        var past = w.XidAge - w.FreezeMaxAge;
        var numbers = new Dictionary<string, double>(StringComparer.Ordinal)
        {
            ["xid_age"] = w.XidAge,
            ["autovacuum_freeze_max_age"] = w.FreezeMaxAge,
            ["share_of_freeze_max_age"] = Math.Round(share, 3),
            ["xids_past_freeze_max_age"] = past,
        };
        var summary = string.Create(CultureInfo.InvariantCulture,
            $"{qualified} has an unfrozen transaction id age of {w.XidAge:N0}, {share:P0} of autovacuum_freeze_max_age ({w.FreezeMaxAge:N0}), {past:N0} past it. That is the point where PostgreSQL forces an anti-wraparound vacuum, so a freeze is due and the same age reads freeze due in get_pg_wraparound_risk. If autovacuum has not frozen it yet, check what holds back cleanup (get_pg_xmin_horizon), then freeze it by hand. Cost: a full read of the table{(toast ? " and its TOAST table" : string.Empty)} and the I/O and WAL that come with it. autovacuum_freeze_max_age is not changed.");
        return new Recommendation("freeze_now", "table", w.Database, qualified, summary,
            $"VACUUM (FREEZE, VERBOSE) {qualified};", "wraparound ages (pg_wraparound_tables, each relation's own age) against the database's autovacuum_freeze_max_age", numbers);
    }

    internal static IEnumerable<Recommendation> ForServer(ServerBasis s, bool managed)
    {
        if (s.LongestBusyRun < PgTargetScorerFloor)
            yield break;

        var numbers = new Dictionary<string, double>(StringComparer.Ordinal)
        {
            ["measured_samples"] = s.MeasuredSamples,
            ["saturated_samples"] = s.SaturatedSamples,
            ["longest_busy_run_samples"] = s.LongestBusyRun,
        };
        var basis = "autovacuum worker samples (pg_autovacuum_workers): every worker slot was busy at "
            + s.SaturatedSamples.ToString(CultureInfo.InvariantCulture) + " of " + s.MeasuredSamples.ToString(CultureInfo.InvariantCulture) + " readable samples, "
            + s.LongestBusyRun.ToString(CultureInfo.InvariantCulture) + " of them in a row";

        if (s.MaxWorkers is { } workers)
        {
            var raised = workers + WorkersRaiseBy;
            numbers["autovacuum_max_workers"] = workers;
            numbers["autovacuum_max_workers_advised"] = raised;
            yield return new Recommendation("workers", "server", null, "autovacuum_max_workers",
                string.Create(CultureInfo.InvariantCulture,
                    $"Every autovacuum worker was busy in {s.SaturatedSamples:N0} of {s.MeasuredSamples:N0} samples, {s.LongestBusyRun:N0} of them in a row. Raise autovacuum_max_workers from {workers} to {raised}. It needs a restart (before PostgreSQL 18). Cost: more concurrent vacuum I/O and memory, and the cost limit is shared across workers, so see the cost limit item.")
                + (managed ? " Set it " + PgTargetAdvice.ManagedSettings + "." : string.Empty),
                managed ? null : string.Create(CultureInfo.InvariantCulture, $"ALTER SYSTEM SET autovacuum_max_workers = {raised};"),
                basis, new Dictionary<string, double>(numbers, StringComparer.Ordinal));
        }

        if (s.CostLimit is not { } cost)
            yield break;

        if (cost == -1 && s.VacuumCostLimit is null)
        {
            yield return new Recommendation("cost_limit", "server", null, "autovacuum_vacuum_cost_limit",
                "autovacuum_vacuum_cost_limit is -1, so vacuum_cost_limit is in force, and its value is not known here. Check it with SHOW vacuum_cost_limit; before you change the cost limit."
                + (managed ? " Set it " + PgTargetAdvice.ManagedSettings + "." : string.Empty),
                null, basis, new Dictionary<string, double>(numbers, StringComparer.Ordinal) { ["autovacuum_vacuum_cost_limit"] = cost });
            yield break;
        }

        if (cost == -1 ? s.VacuumCostLimit < CostLimitTarget : cost < CostLimitRaiseBelow)
        {
            var costNumbers = new Dictionary<string, double>(numbers, StringComparer.Ordinal)
            {
                ["autovacuum_vacuum_cost_limit"] = cost,
                ["autovacuum_vacuum_cost_limit_advised"] = CostLimitTarget,
            };
            if (cost == -1)
                costNumbers["vacuum_cost_limit"] = s.VacuumCostLimit!.Value;
            yield return new Recommendation("cost_limit", "server", null, "autovacuum_vacuum_cost_limit",
                string.Create(CultureInfo.InvariantCulture,
                    $"autovacuum_vacuum_cost_limit is {cost} ({(cost == -1 ? $"it follows vacuum_cost_limit, which is {s.VacuumCostLimit}" : "low")}) and the workers shared it while saturated. Set it to {CostLimitTarget}. A reload applies it. Cost: vacuum runs faster and uses more I/O while it runs.")
                + (managed ? " Set it " + PgTargetAdvice.ManagedSettings + "." : string.Empty),
                managed ? null : string.Create(CultureInfo.InvariantCulture, $"ALTER SYSTEM SET autovacuum_vacuum_cost_limit = {CostLimitTarget}; SELECT pg_reload_conf();"),
                basis, costNumbers);
        }
    }

    /// <summary>The sample floor the saturation finding uses (<see cref="PgTargetScorer.SaturationMinSamples"/>), so a server flagged here is one that finding would flag.</summary>
    private const int PgTargetScorerFloor = PgTargetScorer.SaturationMinSamples;

    internal static Recommendation? ForIndexPhase(IndexPhaseBasis p)
    {
        if (string.IsNullOrEmpty(p.Relation) || p.Samples < MinIndexPhaseSamples || p.IndexPhaseSamples <= IndexPhaseShare * p.Samples)
            return null;

        var numbers = new Dictionary<string, double>(StringComparer.Ordinal)
        {
            ["samples"] = p.Samples,
            ["index_phase_samples"] = p.IndexPhaseSamples,
        };
        return new Recommendation("index_phase", "table", p.Database, p.Relation,
            string.Create(CultureInfo.InvariantCulture,
                $"Index phase dominates the vacuum of {p.Relation}: {p.IndexPhaseSamples} of {p.Samples} progress samples were in an index vacuuming phase. Review its unused indexes (get_pg_index_usage), since every index is scanned on every vacuum pass."),
            null, "autovacuum worker progress samples (pg_autovacuum_workers)", numbers);
    }

}
