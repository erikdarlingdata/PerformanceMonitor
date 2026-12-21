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
/// #12362 part A: the vacuum advice <c>get_pg_autovacuum_health</c> carries, built from data the store already holds (the table samples, the
/// wraparound ages, the autovacuum worker samples). Pure: rows in, recommendations out, so every rule is testable without a store.
/// Advice only. The product never runs a statement it prints, and each recommendation that has a statement carries its text.
/// <para>A table gets advice only when it fell behind (dead tuples above its own trigger point in at least <see cref="MinBehindSamples"/> samples)
/// and holds at least <see cref="MinLiveTuples"/> live rows. The per-table setting is sized from the live rows, and is printed only when it
/// would make autovacuum start EARLIER than the table's current trigger: on a table of 10,000 to about 50,000 rows the server default
/// already triggers below the sized target, and printing the target there would slow autovacuum down on a table that is already behind.</para>
/// <para>unmeasured: the sizing constants are the issue's rulings, not measured, and have not been checked on very large tables.</para>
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

    /// <summary>The server settings the advice names (worker count, cost limit) are read from the newest stored snapshot, also on a read of an earlier window (<c>as_of</c>).</summary>
    public const string ConfigNote = "The server settings named here are the current ones, not the ones in force at the time of the window";

    public const string LargeTableCaveat =
        "These thresholds have not been checked on very large tables. Treat the sizing as a starting point, change one table at a time and watch dead_tuples in get_pg_autovacuum_health afterwards.";

    /// <param name="Samples">Stored samples of the table in the window.</param>
    /// <param name="BehindSamples">Of those, the samples whose dead tuples were above the table's own trigger point (<c>vacuum_threshold</c>, which already holds a per-table reloptions override).</param>
    /// <param name="AutovacuumDisabled">The newest sample says autovacuum is off on the table (<c>autovacuum_enabled = false</c>): it gets the switch-back advice and no trigger sizing.</param>
    /// <param name="VacuumThreshold">The newest sample's trigger point in dead tuples, or -1 when the collector could not compute it.</param>
    /// <param name="InsertVacuumThreshold">The newest sample's insert trigger point, or -1 on a server without one (before PostgreSQL 13).</param>
    public sealed record TableBasis(
        string? Database, string? Schema, string? Table, long LiveTuples, long DeadTuples, long VacuumThreshold,
        long InsertsSinceVacuum, long InsertVacuumThreshold, int Samples, int BehindSamples, bool AutovacuumDisabled = false);

    /// <param name="Relation">The relation the age belongs to. A TOAST table (relkind t) is advised through its owner.</param>
    /// <param name="XidAge">The relation's own <c>age(relfrozenxid)</c> from <c>pg_wraparound_tables</c>, not the database's age.</param>
    /// <param name="FreezeMaxAge">The database's <c>autovacuum_freeze_max_age</c> from the stored wraparound sample.</param>
    public sealed record WraparoundBasis(
        string? Database, string? Schema, string? Relation, string? RelKind, string? OwnerSchema, string? OwnerTable,
        long XidAge, long FreezeMaxAge, bool IsTemp);

    /// <param name="MeasuredSamples">Readable worker samples in the window.</param>
    /// <param name="SaturatedSamples">Samples where every worker slot was busy.</param>
    /// <param name="MaxWorkers">The current <c>autovacuum_max_workers</c>, or null when no config snapshot is stored.</param>
    /// <param name="CostLimit">The current <c>autovacuum_vacuum_cost_limit</c> (-1 means "inherit vacuum_cost_limit"), or null when not stored.</param>
    public sealed record ServerBasis(int MeasuredSamples, int SaturatedSamples, long? MaxWorkers, long? CostLimit);

    /// <param name="Relation">The worker's relation as <c>schema.table</c>.</param>
    /// <param name="IndexPhaseSamples">Of the samples that showed this table's vacuum, those in "vacuuming indexes" or "cleaning up indexes".</param>
    public sealed record IndexPhaseBasis(string? Database, string? Relation, int Samples, int IndexPhaseSamples);

    /// <param name="Kind">per_table_trigger, per_table_trigger_already_low, autovacuum_disabled, freeze_now, workers, cost_limit or index_phase.</param>
    /// <param name="Sql">The statement to run, or null when the advice is a parameter-group change or a review.</param>
    /// <param name="Basis">Where the numbers came from.</param>
    /// <param name="Numbers">The figures the recommendation used.</param>
    public sealed record Recommendation(
        string Kind, string Scope, string? Database, string? Target, string Summary, string? Sql, string Basis,
        IReadOnlyDictionary<string, double> Numbers);

    /// <param name="ProgressCollected">False when the worker progress samples are not stored: the index phase flag is then left out.</param>
    public sealed record Result(IReadOnlyList<Recommendation> Items, string Basis, bool ProgressCollected, string LargeTableNote);

    public static Result Build(
        IEnumerable<TableBasis> tables, IEnumerable<WraparoundBasis> wraparound, ServerBasis? server,
        IEnumerable<IndexPhaseBasis>? indexPhase, bool managedEngine, Func<string?, string?, string> qualify)
    {
        ArgumentNullException.ThrowIfNull(tables);
        ArgumentNullException.ThrowIfNull(wraparound);
        ArgumentNullException.ThrowIfNull(qualify);

        var items = new List<Recommendation>();
        foreach (var table in tables)
        {
            var item = ForTable(table, qualify);
            if (item is not null)
                items.Add(item);
        }

        /* #12406: a table and its TOAST table are one VACUUM target, and its age is the larger of the two. The stored rows are ordered by the older of the
           XID and MultiXact ages, so the larger XID age is not necessarily first: pick it here. */
        var frozen = new Dictionary<string, Recommendation>(StringComparer.Ordinal);
        var frozenAge = new Dictionary<string, long>(StringComparer.Ordinal);
        foreach (var w in wraparound)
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

        var basis = TablesBasis + (progressCollected
            ? ", plus the stored autovacuum worker progress samples for the index phase flag"
            : ". Autovacuum worker progress samples are not stored for this window, so no index phase flag is given");
        basis += ". " + ConfigNote + ".";
        return new Result(items, basis, progressCollected, LargeTableCaveat);
    }

    internal static Recommendation? ForTable(TableBasis t, Func<string?, string?, string> qualify)
    {
        if (t.LiveTuples < MinLiveTuples || t.BehindSamples < MinBehindSamples || string.IsNullOrEmpty(t.Table))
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

        /* Only an advice that starts autovacuum earlier is printed: a trigger already at or under the sized one is not the lever. */
        if (current > 0 && resulting >= current)
        {
            return new Recommendation("per_table_trigger_already_low", "table", t.Database, qualified,
                behind + string.Create(CultureInfo.InvariantCulture,
                    $"Its {(insertHeavy ? "insert " : string.Empty)}trigger is already {current:N0} rows, at or under the {resulting:N0} the sizing gives, so a lower setting is not the fix. Look at worker saturation and the cost limit (the server-level items), and at what holds back cleanup (get_pg_xmin_horizon)."),
                null, TablesBasis, numbers);
        }

        var sql = string.Create(CultureInfo.InvariantCulture,
            $"ALTER TABLE {qualified} SET ({scaleName} = {scale.ToString("0.####", CultureInfo.InvariantCulture)}, {thresholdName} = {SizedThreshold});");
        var summary = behind + string.Create(CultureInfo.InvariantCulture,
            $"{(insertHeavy ? "It is insert-heavy (inserts since its last vacuum are over 10 times its dead rows), so the insert trigger is sized. " : string.Empty)}Start autovacuum at about {resulting:N0} {(insertHeavy ? "inserted" : "dead")} rows instead of {(current > 0 ? current.ToString("N0", CultureInfo.InvariantCulture) : "the current trigger")}. Cost: more frequent, smaller vacuum runs on this table, and the ALTER TABLE takes a brief SHARE UPDATE EXCLUSIVE lock.");
        return new Recommendation("per_table_trigger", "table", t.Database, qualified, summary, sql, TablesBasis, numbers);
    }

    /// <summary>
    /// #12406: a freeze item for a table whose own age has reached <c>autovacuum_freeze_max_age</c>, judged by <see cref="PgFreezeState.IsDue"/>, the rule
    /// <c>get_pg_wraparound_risk</c> uses for <c>freeze_not_due</c>. A table under that age gets none, so the two reads cannot call one age different things.
    /// </summary>
    internal static Recommendation? ForWraparound(WraparoundBasis w, Func<string?, string?, string> qualify)
    {
        if (w.IsTemp || !PgFreezeState.IsDue(w.XidAge, w.FreezeMaxAge))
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
        if (s.SaturatedSamples <= 0 || s.SaturatedSamples < PgTargetScorerFloor)
            yield break;

        var numbers = new Dictionary<string, double>(StringComparer.Ordinal)
        {
            ["measured_samples"] = s.MeasuredSamples,
            ["saturated_samples"] = s.SaturatedSamples,
        };
        var basis = "autovacuum worker samples (pg_autovacuum_workers): every worker slot was busy at "
            + s.SaturatedSamples.ToString(CultureInfo.InvariantCulture) + " of " + s.MeasuredSamples.ToString(CultureInfo.InvariantCulture) + " readable samples";

        if (s.MaxWorkers is { } workers)
        {
            var raised = workers + WorkersRaiseBy;
            numbers["autovacuum_max_workers"] = workers;
            numbers["autovacuum_max_workers_advised"] = raised;
            yield return new Recommendation("workers", "server", null, "autovacuum_max_workers",
                string.Create(CultureInfo.InvariantCulture,
                    $"Every autovacuum worker was busy in {s.SaturatedSamples:N0} of {s.MeasuredSamples:N0} samples. Raise autovacuum_max_workers from {workers} to {raised}. It needs a restart (before PostgreSQL 18). Cost: more concurrent vacuum I/O and memory, and the cost limit is shared across workers, so see the cost limit item.")
                + (managed ? " Set it in the parameter group / server parameters." : string.Empty),
                managed ? null : string.Create(CultureInfo.InvariantCulture, $"ALTER SYSTEM SET autovacuum_max_workers = {raised};"),
                basis, new Dictionary<string, double>(numbers, StringComparer.Ordinal));
        }

        if (s.CostLimit is { } cost && (cost == -1 || cost < CostLimitRaiseBelow))
        {
            var costNumbers = new Dictionary<string, double>(numbers, StringComparer.Ordinal)
            {
                ["autovacuum_vacuum_cost_limit"] = cost,
                ["autovacuum_vacuum_cost_limit_advised"] = CostLimitTarget,
            };
            yield return new Recommendation("cost_limit", "server", null, "autovacuum_vacuum_cost_limit",
                string.Create(CultureInfo.InvariantCulture,
                    $"autovacuum_vacuum_cost_limit is {cost} ({(cost == -1 ? "it follows vacuum_cost_limit" : "low")}) and the workers shared it while saturated. Set it to {CostLimitTarget}. A reload applies it. Cost: vacuum runs faster and uses more I/O while it runs.")
                + (managed ? " Set it in the parameter group / server parameters." : string.Empty),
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
