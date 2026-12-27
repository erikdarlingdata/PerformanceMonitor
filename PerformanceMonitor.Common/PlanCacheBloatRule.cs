/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;

namespace PerformanceMonitor.Common
{
    /// <summary>The plan type that holds most of the single-use memory. Unknown: no type was stored, or another type or a tie holds it.</summary>
    public enum PlanCacheSingleUseType
    {
        Unknown,
        AdHoc,
        Prepared
    }

    /// <summary>The compiled single-use memory by plan type, and whether <c>optimize for ad hoc workloads</c> is on (null: not stored).</summary>
    public readonly record struct PlanCacheSingleUseSplit(long AdHocMb, long PreparedMb, long OtherMb, bool? OptimizeForAdHocOn = null)
    {
        /// <summary>The largest part, <see cref="PlanCacheSingleUseType.Unknown"/> when neither ad hoc nor prepared is the largest.</summary>
        public PlanCacheSingleUseType Dominant =>
            AdHocMb > PreparedMb && AdHocMb > OtherMb ? PlanCacheSingleUseType.AdHoc :
            PreparedMb > AdHocMb && PreparedMb > OtherMb ? PlanCacheSingleUseType.Prepared :
            PlanCacheSingleUseType.Unknown;
    }

    /// <summary>
    /// The plan-cache single-use bloat verdict (#7445), shared by the Darling MCP tool, web tile and Viewer badge and Lite's
    /// badge and MCP tool. Compiled plans only, and single-use totals under <see cref="SingleUseFloorMb"/> are not bloat.
    /// The PLAN_CACHE_BLOAT card uses the same floor and bands (<see cref="LevelFor"/>).
    /// </summary>
    public static class PlanCacheBloatRule
    {
        /// <summary>The server setting that caches a stub for an ad hoc batch, as <c>sys.configurations</c> names it.</summary>
        public const string OptimizeForAdHocSetting = "optimize for ad hoc workloads";

        /// <summary>The <c>objtype</c> values the advice depends on (#13736).</summary>
        public const string AdHocObjType = "Adhoc";

        /// <summary>The <c>objtype</c> of a statement that came with parameters.</summary>
        public const string PreparedObjType = "Prepared";

        /// <summary>What to do about single-use plans of the type that holds most of their memory (#13736). The setting stubs ad hoc batches
        /// only, and neither it nor Forced Parameterization changes a statement that already has parameters.</summary>
        public static string Advice(PlanCacheSingleUseSplit split) => split.Dominant switch
        {
            PlanCacheSingleUseType.AdHoc => AdHocAdvice(split.OptimizeForAdHocOn),
            PlanCacheSingleUseType.Prepared => "Most of the single-use memory is in prepared plans, which optimize for ad hoc workloads and Forced Parameterization do not change. " + PreparedAdvice,
            _ => "The plan types do not show ad hoc or prepared plans holding most of the single-use memory. For ad hoc batches: "
                 + AdHocAdvice(split.OptimizeForAdHocOn) + ". For prepared plans that setting does not help: " + PreparedAdvice
        };

        private const string PreparedAdvice =
            "Look for parameter types or lengths that change from call to call, and for statement text that varies, such as IN lists of different lengths";

        private static string AdHocAdvice(bool? settingOn) => settingOn == true
            ? "Optimize for ad hoc workloads is already on, so check for unparameterized queries and consider Forced Parameterization, which is a database-wide change"
            : "Optimize for ad hoc workloads is the low-risk first step: the server then caches only a small stub for a plan's first execution. "
              + "If single-use plans stay high after that, check for unparameterized queries and consider Forced Parameterization, which is a database-wide change";

        /// <summary>
        /// Compiled single-use plans smaller than this in total are not bloat, whatever the ratio. A judgment, not a measurement.
        /// <c>FactScorer</c> reads it for the PLAN_CACHE_BLOAT card, so the live badge and the scored recommendation share one floor.
        /// </summary>
        public const long SingleUseFloorMb = 100;

        /// <summary>The cacheobjtype values that are not compiled plans: view and statement parse trees, and
        /// extended procedures.</summary>
        public const string NonCompiledCacheTypesSql = "'Parse Tree', 'Extended Proc'";

        /// <summary>A SQL boolean over a <c>cacheobjtype</c> column that is true for a compiled plan, for the
        /// stores to filter on. A NULL type counts as compiled, as <see cref="IsCompiled"/> does.</summary>
        public const string CompiledPredicateSql = "COALESCE(cacheobjtype, '') NOT IN (" + NonCompiledCacheTypesSql + ")";

        /// <summary>True when the cache type is a compiled plan rather than a parse tree or an extended
        /// procedure.</summary>
        public static bool IsCompiled(string? cacheObjType) =>
            !string.Equals(cacheObjType, "Parse Tree", StringComparison.OrdinalIgnoreCase)
            && !string.Equals(cacheObjType, "Extended Proc", StringComparison.OrdinalIgnoreCase);

        /// <summary>The band for a compiled single-use percentage, once the floor is met: &gt; 50 CRITICAL,
        /// &gt; 30 HIGH, &gt; 20 MEDIUM, else NORMAL.</summary>
        public static string LevelFor(double compiledSingleUsePercent) =>
            compiledSingleUsePercent > 50 ? "CRITICAL" :
            compiledSingleUsePercent > 30 ? "HIGH" :
            compiledSingleUsePercent > 20 ? "MEDIUM" :
            "NORMAL";

        /// <summary>
        /// Banded level and the paired recommendation. <paramref name="totalPlans"/> and <paramref name="totalSizeMb"/> are the
        /// whole cache: they say whether the cache is too small to judge, and size the below-floor text. The other three are over
        /// compiled plans only. The recommendation is <see cref="Advice"/> for <paramref name="split"/>.
        /// </summary>
        public static (string Level, string Recommendation) Classify(
            long totalPlans, long totalSizeMb, long compiledPlans, long compiledSingleUsePlans, long compiledSingleUseSizeMb,
            PlanCacheSingleUseSplit split = default)
        {
            if (compiledSingleUseSizeMb < SingleUseFloorMb)
            {
                // Two different cases sit under the floor. A cache whose WHOLE size is under the floor could not
                // reach it even if every plan were single use, so it is too small to judge. A big cache with little
                // single-use memory is the normal state of a well-parameterized server (or an ad hoc stub cache), and
                // it is judged: there is just nothing to act on. Calling it "too small" was wrong (#7445 review).
                var text = totalSizeMb < SingleUseFloorMb
                    ? string.Format(
                        CultureInfo.InvariantCulture,
                        "Plan cache is too small to judge: {0:N0} plans using {1:N0} MB, with {2:N0} MB in single-use compiled plans (the floor is {3:N0} MB)",
                        totalPlans, totalSizeMb, compiledSingleUseSizeMb, SingleUseFloorMb)
                    : string.Format(
                        CultureInfo.InvariantCulture,
                        "Single-use compiled plans take {0:N0} MB of the {1:N0} MB plan cache ({2:N0} plans), under the {3:N0} MB bloat floor, so no action is needed",
                        compiledSingleUseSizeMb, totalSizeMb, totalPlans, SingleUseFloorMb);
                return ("NORMAL", text);
            }

            double singleUsePercent = compiledPlans > 0 ? compiledSingleUsePlans * 100.0 / compiledPlans : 0.0;

            var level = LevelFor(singleUsePercent);

            var recommendation = singleUsePercent > 20
                ? Advice(split)
                : "Plan cache composition is healthy";

            return (level, recommendation);
        }
    }
}
