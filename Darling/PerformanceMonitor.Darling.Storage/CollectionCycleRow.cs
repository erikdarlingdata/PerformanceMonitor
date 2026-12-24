using System.Collections.Generic;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The one spelling of the <c>collection_log</c> row for collection slots a server's loop stepped over (#5735, Lite twin
/// <c>CollectionCycleSkip</c> #5643). Not a collector run, with a real <c>server_id</c>. Run counts, rates, streaks and
/// existence tests leave it out via <see cref="NotCycleRowSql"/>. "Last collected" reads take
/// <see cref="CollectionRunSql.SuccessfulCollectorRun"/> (#8464). Raw log reads show it on purpose.
/// </summary>
public static class CollectionCycleRow
{
    /// <summary>The <c>collection_log.collector_name</c> of a skipped-slots row.</summary>
    public const string CollectorName = CollectionRunSql.CycleRowCollectorName;

    /// <summary>The <c>collection_log.status</c> of a skipped-slots row.</summary>
    public const string Status = "SKIPPED";

    /// <summary>The predicate that leaves the rows that are not collector runs out of a read of <c>collection_log</c> or
    /// <c>v_collection_log</c>: the skipped-slots row and, since #5824, the scheduled analysis pass's row
    /// (<see cref="AnalysisPassRow"/>): <c>collector_name NOT IN ('collection_cycle', 'analysis_pass')</c>. A row's
    /// collector_name is NOT NULL.</summary>
    public const string NotCycleRowSql = "collector_name NOT IN ('" + CollectorName + "', '" + AnalysisPassRow.CollectorName + "')";

    /// <summary>#5824: <see cref="NotCycleRowSql"/>'s twin for a count made in C# over a page already read (the
    /// <c>run_count</c> of <c>get_collection_log</c>): true for a row a collector wrote, false for the skipped-slots row and
    /// the analysis pass's row. The census grades SQL text and cannot see a C# count, so every such count goes through
    /// this one predicate rather than its own comparison.</summary>
    public static bool IsCollectorRun(string collectorName) =>
        collectorName != CollectorName && collectorName != AnalysisPassRow.CollectorName;
}

/// <summary>
/// The <c>collection_log</c> row each server's scheduled analysis pass writes (#5824), the only record of its cost. Not a
/// collector run: <see cref="CollectionCycleRow.NotCycleRowSql"/> leaves it out of run counts. Its status is never
/// <c>SUCCESS</c>, so <c>status = 'SUCCESS'</c> reads never count it.
/// </summary>
public static class AnalysisPassRow
{
    /// <summary>The <c>collection_log.collector_name</c> of an analysis-pass row.</summary>
    public const string CollectorName = CollectionRunSql.AnalysisPassCollectorName;

    /// <summary>The status of a pass that finished (with findings, none, or too little data to analyze).</summary>
    public const string Analyzed = "ANALYZED";

    /// <summary>The status of a pass that ran past its budget: the collectors' word for a run past its deadline.</summary>
    public const string Abandoned = "ABANDONED";

    /// <summary>The status of a pass that failed.</summary>
    public const string Error = "ERROR";

    /// <summary>The status of a pass that did not run (the previous one still in flight, or the service stopping).</summary>
    public const string Skipped = "SKIPPED";

    /// <summary>
    /// Darling's <c>get_collection_log</c> status vocabulary: the shared one (<c>EnumeratedCollectorDriver.CollectionLogStatuses</c>, passed in
    /// because this assembly does not reference it) plus <see cref="Analyzed"/>, which only Darling writes. Lite's tool keeps the shared set.
    /// </summary>
    public static IReadOnlyList<string> WithAnalysisPassStatuses(IReadOnlyList<string> shared)
    {
        var all = new List<string>(shared);
        if (!all.Contains(Analyzed))
        {
            all.Insert(1, Analyzed);
        }

        return all;
    }
}
