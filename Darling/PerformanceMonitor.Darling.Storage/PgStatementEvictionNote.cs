using System.Globalization;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #4677: the one place the pg_stat_statements eviction caveat is worded, so the MCP tool, the web dashboard and the Viewer agree.
/// Null passes means unknown, never 0: 0 means the counter was read and no pass happened.
/// </summary>
public static class PgStatementEvictionNote
{
    /// <summary>
    /// The caveat for a window: the unknown sentence when the counter was never observed, null when it was read and
    /// no pass happened, otherwise the passes sentence (with the current max when present).
    /// </summary>
    public static string? Build(DarlingPgStatementReader.PgEvictionInfo? info)
    {
        if (info is null || !info.Known || info.EvictionPasses is null)
        {
            /* With no successful run nothing was read, so no cause on the server is known. */
            if (info is { CollectorRan: false })
            {
                return "Eviction count unknown: no statement collection run succeeded in this window.";
            }

            /* #8075: on Aurora the collector reads aurora_stat_statements(), which needs no extension, so the counter's
               view is what a missing extension costs there. The reader sets the flag only when the registry says Aurora
               and the extension inventory shows pg_stat_statements created in no database it saw; everywhere else the
               view's own two preconditions are the causes left. */
            if (info is { AuroraWithoutExtension: true })
            {
                return "Eviction count unknown for this server. The pg_stat_statements extension is not created in the collector's database. "
                     + "Aurora's aurora_stat_statements() serves the statements without it, but the eviction counter lives in "
                     + "the extension's pg_stat_statements_info; CREATE EXTENSION pg_stat_statements in that database to read it.";
            }

            return "Eviction count unknown for this server. The pg_stat_statements_info view is absent: PostgreSQL before 14, "
                 + "or the extension is below 1.9 (ALTER EXTENSION pg_stat_statements UPDATE adds it).";
        }

        var passes = info.EvictionPasses.Value;
        if (passes <= 0)
        {
            return null;
        }

        var current = info.MaxEntries is { } max ? ", currently " + max.ToString(CultureInfo.InvariantCulture) : "";
        return "pg_stat_statements evicted entries " + CountText.Plural(passes, "time")
             + " in this window, so the totals here can under-report. "
             + "Each pass drops about 5% of pg_stat_statements.max" + current
             + ", so a rarely-run statement may be missing and a statement re-admitted after an eviction counts only from then. Raising pg_stat_statements.max (a postmaster setting, restart required) reduces this.";
    }
}
