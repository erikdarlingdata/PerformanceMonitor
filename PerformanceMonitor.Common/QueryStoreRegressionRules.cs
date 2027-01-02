/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;

namespace PerformanceMonitor.Common;

/// <summary>
/// Thresholds of get_query_store_regressions, shared by Darling's and Lite's reads so both flag the same rows (#5506, #6268).
/// COST: Regular CPU per execution rose more than <see cref="CostGatePercent"/>% above baseline and the rise times recent runs
/// adds at least <see cref="CostMinAddedCpuMs"/> ms (#6781, <see cref="CostTestSql"/>).
/// TIMEOUTS (Aborted) or ERRORS (Exception): the recent per-hour rate is at least <see cref="FailureRateMultiple"/> times the
/// baseline's, or any where the baseline had none, with at least <see cref="FailureMinRecentRuns"/> such runs.
/// </summary>
public static class QueryStoreRegressionRules
{
    /// <summary>A query qualifies for <c>cost</c> when its Regular CPU per execution is more than this percent above its baseline.</summary>
    public const int CostGatePercent = 25;

    /// <summary>
    /// #6781: minimum added CPU over the recent window (recent Regular runs times the rise per run) for <c>cost</c>. CPU, not
    /// duration: a parallel plan raises CPU while elapsed time falls. A total, not a rate, so a rarely run job still passes.
    /// The tools' and Viewer's text spell it "1 s" by hand, as they do <see cref="CostGatePercent"/>.
    /// </summary>
    public const int CostMinAddedCpuMs = 1_000;

    /// <summary>
    /// #6781: the cost test as one SQL boolean for Darling's read and Lite's, over a row with <c>base_cpu_ms</c>,
    /// <c>recent_cpu_ms</c> (ms per run) and <c>recent_execs</c> under <paramref name="alias"/>. True when Regular CPU per run
    /// is more than <see cref="CostGatePercent"/>% above the baseline AND at least <see cref="CostMinAddedCpuMs"/> ms of CPU
    /// were added over the window. A baseline with no CPU (no ratio) is false.
    /// </summary>
    public static string CostTestSql(string alias) =>
        $"COALESCE(({alias}.recent_cpu_ms - {alias}.base_cpu_ms) * 100.0 / NULLIF({alias}.base_cpu_ms, 0) > {CostGatePercent}"
        + $" AND ({alias}.recent_cpu_ms - {alias}.base_cpu_ms) * {alias}.recent_execs >= {CostMinAddedCpuMs}, false)";

    /// <summary>
    /// #7592: a cost row ranks LOW, whatever its percent, when it added less than this many milliseconds of duration over the
    /// window (its recent runs times the rise in duration per run) AND less than <see cref="GradeMinAddedPerRunMs"/> per run.
    /// 162 runs of a 13 ms query that was 5 ms (+168%) add 1.3 s and would read CRITICAL on a quiet server. The row stays
    /// listed, because the percent is true. Spelled "1 minute" in the tools' text, by hand.
    /// </summary>
    public const int GradeMinAddedDurationMs = 60_000;

    /// <summary>
    /// #7592: the per-run half of the grade floor. A row under <see cref="GradeMinAddedDurationMs"/> in total keeps its percent
    /// bands when each run got at least this many milliseconds slower: 4 runs from 0.12 ms to 3,263 ms add 13 s in total but
    /// are a real slowdown. Spelled "1 second" in the tools' text.
    /// </summary>
    public const int GradeMinAddedPerRunMs = 1_000;

    /// <summary>
    /// #7592: true for a cost row too small to grade above LOW: under <see cref="GradeMinAddedDurationMs"/> of added duration
    /// over the window AND under <see cref="GradeMinAddedPerRunMs"/> per run. One text for Darling's read and Lite's, over a
    /// row with <c>base_dur_ms</c>, <c>recent_dur_ms</c> (ms per run) and <c>recent_execs</c> under <paramref name="alias"/>.
    /// A NULL figure is false, so the percent bands decide.
    /// </summary>
    public static string GradeFloorSql(string alias) =>
        $"COALESCE(({alias}.recent_dur_ms - {alias}.base_dur_ms) * {alias}.recent_execs < {GradeMinAddedDurationMs}"
        + $" AND ({alias}.recent_dur_ms - {alias}.base_dur_ms) < {GradeMinAddedPerRunMs}, false)";

    /// <summary>The closing sentence of the regressions read's <c>truncation_note</c> when the window starts at <c>baseline_start</c>
    /// and the store holds only part of the baseline. One definition for Darling's and Lite's reads, and the text the web page's
    /// <c>plain-text.js</c> rewrites, so a reword here breaks the web test instead of leaving a field name on the page (#6649).</summary>
    public const string BaselineWindowTail =
        "Here the window starts at baseline_start, so the baseline holds only the part from effective_start to baseline_end.";

    /// <summary>The closing sentence of <c>truncation_note</c> when the store starts at or after <c>baseline_end</c> (#6750): the
    /// baseline holds no hours, so <see cref="BaselineWindowTail"/> would name an empty or backwards span. It says what can
    /// still be flagged: timeouts and errors on recent runs alone, and cost only from an interval that ran before
    /// <c>baseline_end</c> and was collected after it. Both products keep baseline rows on their last run time (#7875), so such
    /// an interval can enter it. Chosen by <see cref="TailFor"/>, and rewritten by the web page's <c>plain-text.js</c> as
    /// <see cref="BaselineWindowTail"/> is.</summary>
    public const string EmptyBaselineTail =
        "Here effective_start is at or after baseline_end, so the baseline holds no hours: timeouts and errors are flagged on recent runs alone, and a cost flag can come only from an interval that ran before baseline_end and was collected after it.";

    /// <summary>The sentence that follows <see cref="EmptyBaselineTail"/> when the store starts after <c>baseline_end</c>, the
    /// recent window's start (#6750): the recent window is cut as well. It names only keys both
    /// payloads carry (Darling's also names that instant <c>recent_window_start</c>, Lite's does not).</summary>
    public const string RecentCutTail =
        "effective_start is also after baseline_end, so the recent window holds only the part from effective_start.";

    /// <summary>The sentence that follows <see cref="RecentCutTail"/> (#6750): both products divide each recent per-hour rate by the
    /// hours the recent window holds, from the instant the store's data starts, on every read path.</summary>
    public const string RecentHoursHeldTail =
        "Its per-hour rates divide by the hours it holds.";

    /// <summary>
    /// #11924: how far past <c>baseline_start</c> the data may start before the regressions read calls its window truncated, for
    /// Darling and Lite, live and <c>as_of</c>, whatever <c>hours_back</c> is. The baseline is a fixed span compared per hour and
    /// its coarsest source is an hourly rollup, whose first complete bucket starts at most one hour after a mid-hour start. A gap
    /// past one hour is missing baseline, and the note names it (<see cref="GapSentence"/>).
    /// </summary>
    public static readonly TimeSpan WindowFloorSlack = TimeSpan.FromHours(1);

    /// <summary>
    /// #11924: the sentence a truncated regressions note carries to name the gap: how much of the baseline, from its start, holds no data.
    /// </summary>
    public static string GapSentence(DateTime effectiveStart, DateTime baselineStart)
    {
        var gap = effectiveStart - baselineStart;
        if (gap < TimeSpan.Zero)
        {
            gap = TimeSpan.Zero;
        }

        var minutes = (long)Math.Round(gap.TotalMinutes);
        var text = minutes < 120
            ? $"{minutes} minutes"
            : minutes < 48 * 60
                ? $"{minutes / 60} hours {minutes % 60} minutes"
                : $"{minutes / (24 * 60)} days {minutes % (24 * 60) / 60} hours";
        return $"The data starts {text} after baseline_start, so the baseline is that much shorter than the window it names.";
    }

    /// <summary>
    /// The closing sentence(s) of the regressions read's <c>truncation_note</c> for a store whose data starts at
    /// <paramref name="effectiveStart"/> (#6750). <paramref name="baselineEnd"/> is the recent window's start, where the
    /// baseline ends. Before it: <see cref="BaselineWindowTail"/>. At or after it: <see cref="EmptyBaselineTail"/>, and
    /// strictly after it the recent window is cut too (<see cref="RecentCutTail"/>, then <see cref="RecentHoursHeldTail"/>).
    /// </summary>
    public static string TailFor(DateTime effectiveStart, DateTime baselineEnd)
    {
        if (effectiveStart < baselineEnd)
        {
            return BaselineWindowTail;
        }

        if (effectiveStart == baselineEnd)
        {
            return EmptyBaselineTail;
        }

        return EmptyBaselineTail + " " + RecentCutTail + " " + RecentHoursHeldTail;
    }

    /// <summary>A rise in timeouts or errors qualifies when the recent per-hour rate is at least this many times the baseline's.
    /// A nonzero recent rate where the baseline had none qualifies whatever the multiple.</summary>
    public const int FailureRateMultiple = 2;

    /// <summary>A rise in timeouts or errors needs at least this many such runs in the recent window, so one stray timeout on a
    /// quiet query does not flag it.</summary>
    public const int FailureMinRecentRuns = 3;

    /// <summary>A timeouts-only or errors-only row is HIGH when its rate is at least this many times the baseline's (or the baseline
    /// had none), MEDIUM otherwise. Cost rows keep the duration bands; a failure row never gets CRITICAL.</summary>
    public const int FailureHighMultiple = 5;

    /// <summary>Rows with no cost rise (timeouts or errors only) may take at most this share of the row cap, as
    /// <c>cap / FailureShareDivisor</c>, so a flood of error rows cannot push every cost row past the cap.</summary>
    public const int FailureShareDivisor = 3;

    /// <summary>#14517: how many databases <see cref="DatabasesNotComparedSentence"/> names before it counts the rest.</summary>
    public const int MaxDatabasesNamedInText = 5;

    /// <summary>#14517: the claim after the all-clear's factual sentence when a database that ran in the window has no baseline.</summary>
    public const string LimitedAllClearClaim =
        ", in the databases that have a baseline. This is not an all-clear for the databases without one.";

    /// <summary>#14517: Darling's read of one query's plans. Lite has none.</summary>
    public const string QueryHistoryRead = "get_query_store_query_history";

    /// <summary>#14517: what the cost comparison can and cannot show, and <paramref name="plansRead"/>, the read that shows one query's plans
    /// (null names none).</summary>
    public static string ComparedSentence(int baselineDays, string? plansRead = QueryHistoryRead) =>
        $"Cost compares a query's average CPU per run in this window with its average over the {CountText.Plural(baselineDays, "day")} before it, so a query that was already slow, or that switches between a fast and a slow plan, is not listed."
        + (plansRead is null ? "" : $" {plansRead} shows one query's plans.");

    /// <summary>#14517: the queries that ran in the window with no Regular run in the baseline, or empty at 0.</summary>
    public static string QueriesWithoutBaselineSentence(long queries) => queries <= 0
        ? ""
        : $"{CountText.Plural(queries, "query", "queries")} that ran in this window had no completed run in the baseline, so {(queries == 1 ? "its" : "their")} cost was not compared, however slow. get_query_store_top lists the window's queries by cost.";

    /// <summary>#14517: the databases that ran in the window and have no baseline, the first few by name, or empty when there are none.</summary>
    public static string DatabasesNotComparedSentence(IReadOnlyList<string> databases)
    {
        ArgumentNullException.ThrowIfNull(databases);
        if (databases.Count == 0)
        {
            return "";
        }

        return $"{CountText.Plural(databases.Count, "database")} ran queries in this window but {(databases.Count == 1 ? "has" : "have")} no baseline, so nothing in {(databases.Count == 1 ? "it" : "them")} was compared: "
            + CountText.Names(databases, MaxDatabasesNamedInText) + ".";
    }

    /// <summary>#14517: the sentences after the all-clear, each with its leading space: the gaps first, then what is compared.</summary>
    public static string AllClearTail(IReadOnlyList<string> databasesNotCompared, long queriesWithoutBaseline, int baselineDays, string? plansRead = QueryHistoryRead) =>
        string.Concat(new[]
        {
            DatabasesNotComparedSentence(databasesNotCompared),
            QueriesWithoutBaselineSentence(queriesWithoutBaseline),
            ComparedSentence(baselineDays, plansRead),
        }.Where(sentence => sentence.Length > 0).Select(sentence => " " + sentence));

    /// <summary>#14517: said after the all-clear when the read of what was not compared failed.</summary>
    public const string NotComparedUnreadSentence =
        "Which queries and databases had no baseline could not be read, so any that had none were not compared and are not named here.";

    /// <summary>#14517: the hint, true, that goes with <see cref="NotComparedUnreadSentence"/> in place of the count and the database list.</summary>
    public const string NotComparedUnreadHint = "not_compared_unread";

    /// <summary>#14517: <see cref="AllClearTail"/> when the read of what was not compared failed.</summary>
    public static string UnreadAllClearTail(int baselineDays, string? plansRead = QueryHistoryRead) =>
        " " + NotComparedUnreadSentence + " " + ComparedSentence(baselineDays, plansRead);

    /// <summary>#14517: the <c>unavailable</c> text when every database that ran in the window has no baseline.</summary>
    public static string NothingComparedMessage(string serverName, IReadOnlyList<string> databasesNotCompared, long queriesWithoutBaseline) =>
        $"No query on {serverName} could be compared, so this is NOT a clean bill of health. {DatabasesNotComparedSentence(databasesNotCompared)} {QueriesWithoutBaselineSentence(queriesWithoutBaseline)}";
}
