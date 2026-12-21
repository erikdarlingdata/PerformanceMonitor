using System.Collections.Generic;
using System.Linq;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// Helpers for turning a fact list into a keyed lookup.
/// </summary>
public static class FactCollectionExtensions
{
    /// <summary>
    /// Builds a <c>Key → Fact</c> lookup keeping the first fact per key. A raw <c>ToDictionary(f =&gt; f.Key)</c> throws
    /// on a duplicate key, which aborts the whole analysis for that server and blanks every finding for the run. Fix the
    /// duplicate at the collector, this is the backstop.
    /// </summary>
    public static Dictionary<string, Fact> ToFactLookup(this IEnumerable<Fact> facts) =>
        facts.GroupBy(f => f.Key).ToDictionary(g => g.Key, g => g.First());
}
