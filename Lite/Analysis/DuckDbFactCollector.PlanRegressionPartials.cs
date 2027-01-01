using System;
using System.Collections.Generic;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Analysis;

/// <summary>
/// #9994: what the compare's read by day (<see cref="ReadPlanRegressionPairByDaysAsync"/>) shares: the partial row (one plan_agg contribution
/// of a day or an interval group, kept as numerators and counts that merge exactly), the statement that ranks the merged partials, the merge,
/// the partial rows' string pool and the store's generation.
/// </summary>
public partial class DuckDbFactCollector
{
    /// <summary>The most distinct strings a store's pool holds for its partial rows; a pool that reaches it starts again, which costs only the sharing.</summary>
    private const int PartialStringPoolMax = 200_000;

    /// <summary>
    /// A test's gate ahead of each hold of a compare's read by day, with the hold's number in the compare (1 for hold 1), before the hold
    /// takes the store's read lock: the store can change between two holds.
    /// </summary>
    internal Func<int, CancellationToken, Task>? BucketCompareBetweenHoldsForTests { get; set; }

    /// <summary>The values a statement binds beside its server ($1): each is added once and named by its position, so no value is written into the text.</summary>
    private sealed class SqlParams
    {
        internal readonly List<object> Values = [];

        internal string Add(object value)
        {
            Values.Add(value);
            return "$" + (Values.Count + 1).ToString(CultureInfo.InvariantCulture);
        }
    }

    /// <summary>One merged plan_agg contribution: the numerators and counts of the statement's plan_agg step.</summary>
    internal readonly record struct BucketPartial(
        string Db, long QueryId, string? Role, string? QueryHash, long? PlanId, string? PlanHash,
        long? Execs, double? CpuNum, double? DurNum, DateTime? LastExec, bool? Forced, long? Fail, long? TextId, long RcCount, long N, double? RcNum);

    /// <summary>What one store keeps for the read by day: its generation and the pool of its partial rows' strings.</summary>
    internal sealed class PlanRegressionStoreState
    {
        /// <summary>True from <see cref="PlanRegressionStore.Stop"/> until <see cref="PlanRegressionStore.Resume"/>. Guarded by the state's lock.</summary>
        internal bool Stopped;

        /// <summary>
        /// The store's generation: bumped when a stop begins (a reset, the archive restore or a close) and when the store resumes (after its
        /// files were replaced). A read by day reads it when it begins and checks it at the top of every hold. Guarded by the state's lock.
        /// </summary>
        internal long Generation;

        /// <summary>The strings of the store's partial rows (database name, role, query hash, plan hash), one instance for each distinct value. Guarded by its own lock.</summary>
        internal readonly Dictionary<string, string> Strings = new(StringComparer.Ordinal);
    }

    internal static class PlanRegressionStore
    {
        private static readonly ConditionalWeakTable<DuckDbInitializer, PlanRegressionStoreState> s_byStore = new();

        internal static PlanRegressionStoreState State(DuckDbInitializer store) => s_byStore.GetValue(store, static _ => new());

        /// <summary>The store's generation now.</summary>
        internal static long GenerationOf(PlanRegressionStoreState state)
        {
            lock (state) return state.Generation;
        }

        /// <summary>The store's one instance of <paramref name="value"/>: two partial rows with equal strings share it.</summary>
        internal static string? Intern(PlanRegressionStoreState state, string? value)
        {
            if (value is null) return null;
            lock (state.Strings)
            {
                if (state.Strings.TryGetValue(value, out var known)) return known;
                if (state.Strings.Count >= PartialStringPoolMax) state.Strings.Clear();
                state.Strings[value] = value;
                return value;
            }
        }

        /// <summary>
        /// A reset, the archive restore or a close is about to replace or end the store's files: the generation is bumped, so a read by day
        /// that is between two holds ends at its next one and the keyed read answers. A closed store is never resumed.
        /// </summary>
        internal static void Stop(DuckDbInitializer store)
        {
            var state = State(store);
            lock (state)
            {
                state.Stopped = true;
                state.Generation++;
            }
        }

        /// <summary>After a reset: the store's files are new, so the generation is bumped again and the string pool starts empty. A store that was not stopped is left as it is.</summary>
        internal static void Resume(DuckDbInitializer store)
        {
            var state = State(store);
            lock (state)
            {
                if (!state.Stopped) return;
                state.Generation++;
                state.Stopped = false;
            }

            lock (state.Strings) state.Strings.Clear();
        }
    }

    private static readonly string s_mergedSql = BuildMergedSql();

    /// <summary>The ranking over the merged partials, with the two windows' starts written as constants: its two steps bind different parameters.</summary>
    private static string MergedSql(DateTime firstStart, DateTime secondStart)
    {
        static string Constant(DateTime at) => "TIMESTAMP '" + at.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture) + "'";
        return s_mergedSql.Replace(PairWindowStartSql,
            $"(CASE win WHEN 0 THEN {Constant(firstStart)} ELSE {Constant(secondStart)} END)", StringComparison.Ordinal);
    }

    private static string BuildMergedSql()
    {
        var text = BuildPlanRegressionCostSql(pair: true, overlapPass: false);
        var start = text.IndexOf("WITH multi_plan AS", StringComparison.Ordinal);
        var end = Regex.Match(text, @"(?m)^moving AS\s*\(").Index;
        /* #11408: the partials keep the statement hash in their grain, and the pick is taken here, over all of a key's rows after the merge. */
        const string merge = @"WITH plan_agg AS
(
    SELECT database_name, query_id, plan_id, replica_role, win, query_plan_hash,
           CASE WHEN COUNT(query_hash) = COUNT(*) AND MIN(query_hash) = MAX(query_hash) THEN MIN(query_hash) END AS query_hash,
           SUM(execs) AS execs,
           SUM(cpu_num)::DOUBLE PRECISION / NULLIF(SUM(execs), 0) AS cpu_per_exec,
           SUM(dur_num)::DOUBLE PRECISION / NULLIF(SUM(execs), 0) AS dur_per_exec,
           MAX(last_exec) AS last_exec,
           bool_or(forced) AS is_forced_plan,
           MAX(fail) AS force_failure_count,
           MAX(text_id) AS text_collection_id,
           CASE WHEN SUM(rc_count) < SUM(n) THEN NULL
                ELSE SUM(rc_num)::DOUBLE PRECISION / NULLIF(SUM(execs), 0)
           END AS rows_per_exec
    FROM e2p
    GROUP BY win, database_name, query_id, plan_id, replica_role, query_plan_hash
),
";
        return text[..start] + merge + text[end..];
    }

    /// <summary>One partial row of a reader. With a <paramref name="pool"/> the row's strings are the store's shared instances.</summary>
    private static BucketPartial ReadPartial(System.Data.Common.DbDataReader r, PlanRegressionStoreState? pool = null, int keysAt = 1, int valuesAt = 7)
    {
        static long? L(System.Data.Common.DbDataReader x, int i) => x.IsDBNull(i) ? null : Convert.ToInt64(x.GetValue(i), CultureInfo.InvariantCulture);
        static double? D(System.Data.Common.DbDataReader x, int i) => x.IsDBNull(i) ? null : Convert.ToDouble(x.GetValue(i), CultureInfo.InvariantCulture);
        string? S(System.Data.Common.DbDataReader x, int i)
        {
            if (x.IsDBNull(i)) return null;
            var text = x.GetString(i);
            return pool is null ? text : PlanRegressionStore.Intern(pool, text);
        }

        /* The keys are six columns from keysAt (database, query id, role, query hash, plan id, plan hash) and the sums ten from valuesAt (execs to rc_num). */
        var v = valuesAt;
        return new BucketPartial(
            S(r, keysAt)!, Convert.ToInt64(r.GetValue(keysAt + 1), CultureInfo.InvariantCulture), S(r, keysAt + 2), S(r, keysAt + 3), L(r, keysAt + 4), S(r, keysAt + 5),
            L(r, v), D(r, v + 1), D(r, v + 2), r.IsDBNull(v + 3) ? null : Convert.ToDateTime(r.GetValue(v + 3), CultureInfo.InvariantCulture), r.IsDBNull(v + 4) ? null : Convert.ToBoolean(r.GetValue(v + 4)),
            L(r, v + 5), L(r, v + 6), L(r, v + 7) ?? 0, L(r, v + 8) ?? 0, D(r, v + 9));
    }

    private static void AppendS(IDuckDBAppenderRow row, string? v) { if (v is null) row.AppendNullValue(); else row.AppendValue(v); }
    private static void AppendL(IDuckDBAppenderRow row, long? v) { if (v is { } x) row.AppendValue(x); else row.AppendNullValue(); }
    private static void AppendD(IDuckDBAppenderRow row, double? v) { if (v is { } x) row.AppendValue(x); else row.AppendNullValue(); }
    private static void AppendT(IDuckDBAppenderRow row, DateTime? v) { if (v is { } x) row.AppendValue(DateTime.SpecifyKind(x, DateTimeKind.Unspecified)); else row.AppendNullValue(); }
    private static void AppendB(IDuckDBAppenderRow row, bool? v) { if (v is { } x) row.AppendValue(x); else row.AppendNullValue(); }

    private static void AppendPartial(IDuckDBAppenderRow row, int win, BucketPartial p)
    {
        row.AppendValue(win);
        row.AppendValue(p.Db);
        row.AppendValue(p.QueryId);
        AppendS(row, p.Role);
        AppendS(row, p.QueryHash);
        AppendL(row, p.PlanId);
        AppendS(row, p.PlanHash);
        AppendL(row, p.Execs);
        AppendD(row, p.CpuNum);
        AppendD(row, p.DurNum);
        AppendT(row, p.LastExec);
        AppendB(row, p.Forced);
        AppendL(row, p.Fail);
        AppendL(row, p.TextId);
        row.AppendValue(p.RcCount);
        row.AppendValue(p.N);
        AppendD(row, p.RcNum);
        row.EndRow();
    }

    /// <summary>Folds partial rows into <paramref name="map"/> by the plan_agg key; the aggregates are associative, so any grouping of the rows folds to the same row.</summary>
    internal static void MergeInto(Dictionary<(string, long, string?, long?, string?, string?), BucketPartial> map, List<BucketPartial> rows)
    {
        static long? SumL(long? a, long? b) => a is null ? b : b is null ? a : a + b;
        static double? SumD(double? a, double? b) => a is null ? b : b is null ? a : a + b;
        static long? MaxL(long? a, long? b) => a is null ? b : b is null ? a : Math.Max(a.Value, b.Value);
        static DateTime? MaxT(DateTime? a, DateTime? b) => a is null ? b : b is null ? a : (a.Value >= b.Value ? a : b);
        static bool? Or(bool? a, bool? b) => a is null ? b : b is null ? a : (a.Value || b.Value);

        foreach (var p in rows)
        {
            var key = (p.Db, p.QueryId, p.QueryHash, p.PlanId, p.Role, p.PlanHash);
            if (!map.TryGetValue(key, out var a))
            {
                map[key] = p;
                continue;
            }

            map[key] = new BucketPartial(
                p.Db, p.QueryId, p.Role, p.QueryHash, p.PlanId, p.PlanHash,
                SumL(a.Execs, p.Execs), SumD(a.CpuNum, p.CpuNum), SumD(a.DurNum, p.DurNum), MaxT(a.LastExec, p.LastExec), Or(a.Forced, p.Forced),
                MaxL(a.Fail, p.Fail), MaxL(a.TextId, p.TextId), a.RcCount + p.RcCount, a.N + p.N, SumD(a.RcNum, p.RcNum));
        }
    }
}
