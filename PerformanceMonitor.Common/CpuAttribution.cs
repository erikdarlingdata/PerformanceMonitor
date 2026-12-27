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
    /// <summary>
    /// The CPU denominator for the top-queries/procedures MCP reads (#2320): one computation for both SKUs' tools, which return
    /// numerator, denominator and ratio. The denominator is measured (average SQL CPU% times core count times window seconds),
    /// and the ratio is OMITTED, never invented, when a piece is missing or CPU samples cover too little of the window.
    /// <para>On Azure SQL Database <c>cpu_count</c> counts visible schedulers, not the CPU given, so <c>vcore_count</c> is used.
    /// DTU objectives and elastic pools name no vCores: ratio omitted with <see cref="CoreCountNotApplicableNote"/>.
    /// <see cref="ServerHardwareScope.OwnCpuCount"/> holds the rule, applied by the engine-edition overload.</para>
    /// </summary>
    public static class CpuAttribution
    {
        /// <summary>The CPU series must span at least this fraction of the requested window for the
        /// denominator to be honest — below it a server added (or monitoring resumed) mid-window would
        /// deflate measured CPU-seconds and inflate the ratio.</summary>
        public const double MinimumCoverageFraction = 0.9;

        /// <summary>Below this ratio the result carries the "not the whole story" note — the #2235 history
        /// says real post-fix rankings explain roughly a third, so half is a generous line between "normal
        /// plan-cache attribution loss" and "worth saying out loud".</summary>
        public const double LowRatioThreshold = 0.5;

        /// <summary>Above this ratio the returned rows claim more CPU than the process measurably consumed —
        /// the impossible-claim marker (137% is how the Datadog comparison died). Slack above 1.0 covers
        /// sampling noise between the two series.</summary>
        public const double OverAttributionThreshold = 1.1;

        /// <summary>The note when no <c>server_properties</c> row gave a core count at all.</summary>
        public const string CoreCountUnavailableNote =
            "core count unavailable (no server_properties snapshot), so measured CPU-seconds cannot be computed; ratio omitted rather than invented";

        /// <summary>The note when the read behind the denominator failed.</summary>
        public const string NotReadNote =
            "the server's measured CPU could not be read, so the ratio is not known; the rows are complete";

        /// <summary>The answer when the read behind the denominator failed: the rows' own CPU, and nothing else (#13660).</summary>
        public static Result NotRead(double rankedCpuSeconds) => new(Math.Round(rankedCpuSeconds, 1), null, null, NotReadNote);

        /// <summary>The note on an Azure SQL Database whose service objective names no vCores: the stored CPU count is the
        /// schedulers the database can see, not the CPU it is given, so there is no core count to multiply by. The ratio is
        /// omitted, not estimated.</summary>
        public const string CoreCountNotApplicableNote =
            "core count not applicable: on an Azure SQL Database the stored CPU count is the schedulers the database can see, not the CPU it is given, and its service objective names no vCores (a DTU-model objective or an elastic pool), so measured CPU-seconds cannot be computed; ratio omitted rather than invented";

        /// <summary>
        /// A null <see cref="AttributedCpuRatio"/> always comes with a <see cref="Note"/> saying why.
        /// <see cref="SqlCpuSecondsInWindow"/> is usually null alongside it, EXCEPT the measured-zero case, where the zero is
        /// reported and only the ratio is omitted. When the ratio is present the note is null unless the ratio is low or
        /// impossible.
        /// </summary>
        public sealed record Result(
            double RankedCpuSeconds,
            double? SqlCpuSecondsInWindow,
            double? AttributedCpuRatio,
            string? Note);

        /// <summary>
        /// <paramref name="rankedCpuSeconds"/> is the summed windowed CPU of the rows the tool RETURNS (post top-N, post
        /// filters): the ratio answers "what does the caller-visible ranking explain". The sample aggregate (count / first /
        /// last / <paramref name="avgSqlCpuPercent"/>) comes from the cpu_utilization series windowed on the SAME
        /// collection_time bounds as the ranking, so numerator and denominator share gaps.
        /// </summary>
        public static Result Compute(
            double rankedCpuSeconds,
            DateTime windowStartUtc,
            DateTime windowEndUtc,
            int sampleCount,
            DateTime? firstSampleUtc,
            DateTime? lastSampleUtc,
            double? avgSqlCpuPercent,
            int cpuCount) =>
            ComputeCore(rankedCpuSeconds, windowStartUtc, windowEndUtc, sampleCount, firstSampleUtc, lastSampleUtc,
                avgSqlCpuPercent, cpuCount, CoreCountUnavailableNote);

        /// <summary>
        /// The overload above with the core count resolved by <see cref="ServerHardwareScope.OwnCpuCount"/>: <paramref name="cpuCount"/>
        /// off Azure SQL Database (or with a null <paramref name="engineEdition"/>), else <paramref name="vcoreCount"/>, and no ratio
        /// (<see cref="CoreCountNotApplicableNote"/>) when there is none.
        /// </summary>
        public static Result Compute(
            double rankedCpuSeconds,
            DateTime windowStartUtc,
            DateTime windowEndUtc,
            int sampleCount,
            DateTime? firstSampleUtc,
            DateTime? lastSampleUtc,
            double? avgSqlCpuPercent,
            int? engineEdition,
            int cpuCount,
            int? vcoreCount)
        {
            if (!ServerHardwareScope.HardwareIsTheHosts(engineEdition))
            {
                return Compute(rankedCpuSeconds, windowStartUtc, windowEndUtc, sampleCount, firstSampleUtc, lastSampleUtc,
                    avgSqlCpuPercent, cpuCount);
            }

            var own = ServerHardwareScope.OwnCpuCount(engineEdition, cpuCount, vcoreCount);
            return ComputeCore(rankedCpuSeconds, windowStartUtc, windowEndUtc, sampleCount, firstSampleUtc, lastSampleUtc,
                avgSqlCpuPercent, own ?? 0, CoreCountNotApplicableNote);
        }

        private static Result ComputeCore(
            double rankedCpuSeconds,
            DateTime windowStartUtc,
            DateTime windowEndUtc,
            int sampleCount,
            DateTime? firstSampleUtc,
            DateTime? lastSampleUtc,
            double? avgSqlCpuPercent,
            int cpuCount,
            string noCoreCountNote)
        {
            var ranked = Math.Round(rankedCpuSeconds, 1);
            var windowSeconds = (windowEndUtc - windowStartUtc).TotalSeconds;

            if (windowSeconds <= 0)
            {
                return new Result(ranked, null, null,
                    "the requested window is empty; ratio omitted");
            }

            if (sampleCount == 0 || avgSqlCpuPercent is null || firstSampleUtc is null || lastSampleUtc is null)
            {
                return new Result(ranked, null, null,
                    "no cpu_utilization samples in the window, so measured CPU-seconds cannot be computed; ratio omitted rather than invented");
            }

            if (cpuCount <= 0)
            {
                return new Result(ranked, null, null, noCoreCountNote);
            }

            var coverageStart = firstSampleUtc.Value > windowStartUtc ? firstSampleUtc.Value : windowStartUtc;
            var coverageEnd = lastSampleUtc.Value < windowEndUtc ? lastSampleUtc.Value : windowEndUtc;
            var coverageFraction = Math.Max(0, (coverageEnd - coverageStart).TotalSeconds) / windowSeconds;
            if (coverageFraction < MinimumCoverageFraction)
            {
                return new Result(ranked, null, null,
                    $"cpu_utilization covers only {Math.Round(coverageFraction * 100).ToString(CultureInfo.InvariantCulture)}% of the window; ratio omitted rather than computed against a partial denominator");
            }

            var sqlCpuSeconds = avgSqlCpuPercent.Value / 100.0 * cpuCount * windowSeconds;
            if (sqlCpuSeconds <= 0)
            {
                return new Result(ranked, Math.Round(sqlCpuSeconds, 1), null,
                    "the SQL process's measured CPU in the window is zero; ratio omitted");
            }

            var ratio = rankedCpuSeconds / sqlCpuSeconds;
            var pct = Math.Round(ratio * 100).ToString(CultureInfo.InvariantCulture);

            string? note = null;
            if (ratio > OverAttributionThreshold)
            {
                note = $"the returned rows' CPU is {pct}% of the SQL process's measured CPU-seconds: more than the process consumed. Treat this as an impossible-claim marker: suspect double-counted deltas, clock skew between the two series, or a CPU-series gap before trusting the ranking's absolute numbers.";
            }
            else if (ratio < LowRatioThreshold)
            {
                note = $"the returned rows explain {pct}% of the SQL process's measured CPU-seconds in this window. The remainder is plans evicted between snapshots, statements outside the top-N, the filters or the size limit, zero-cost rows, and non-query CPU. A low ratio means the visible ranking is not the whole story.";
            }

            return new Result(ranked, Math.Round(sqlCpuSeconds, 1), Math.Round(ratio, 3), note);
        }
    }
}
