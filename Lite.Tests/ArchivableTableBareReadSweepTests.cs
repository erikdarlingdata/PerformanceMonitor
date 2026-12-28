using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Text.RegularExpressions;
using Darling.Tests;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// Every table ArchiveService archives keeps only part of its history in the hot table: ordinary archival moves
/// rows older than 7 days to Parquet, and the 512 MB reset moves all of them. A reader that asks about a window
/// or about history must read the table's v_ view, which unions the hot table with the archive. This sweep finds
/// every literal FROM or JOIN on an archivable table's bare name in Lite's source, skipping comments with the shared
/// <see cref="CSharpSourceWalker"/>, and fails when a file reads a table bare more often than the list below allows.
/// A new bare read fails here until it moves to v_ or joins the list with its reason.
/// <para>Some reads are not seen. Reads that build the table name at run time do not match, by design: the
/// collectors' watermark and archive paths, Overview's hot-then-archive read, and the database-state reads, which
/// pick the hot table or v_database_states per read. The pattern also sees only FROM or JOIN directly before the
/// name, so it misses a comma join (<c>FROM a, query_stats</c>), a quoted name (<c>FROM "query_stats"</c>) and a
/// name that starts the next literal (<c>"FROM " + "query_stats"</c>). None of those three is in Lite today.</para>
/// </summary>
[Trait("Stage", "Guard")] // #5798: walks the repo tree, so the guard stage runs it
public class ArchivableTableBareReadSweepTests
{
    /* (file, table) -> the number of bare reads that file makes on purpose, and why. */
    private static readonly Dictionary<(string File, string Table), int> BareOnPurpose = new()
    {
        /* A DELETE of exact duplicate rows at start: only the hot table can be deleted from, and the subquery that
           picks the rows reads the same table. A copy that was already archived stays until the archive ages out. */
        [("DeadlockDuplicateCleanup.cs", "deadlocks")] = 2,

        /* Delta seeding: runs once at service start and wants each key's newest stored row inside the seed
           cutoff. The 512 MB reset does not restart the service, so the in-memory baselines carry over; a restart
           onto an empty table seeds nothing, and the first delta is then 0, not a spike. The SQL is mirrored
           verbatim with Darling's seeder and pinned there. */
        [("DeltaCalculator.cs", "wait_stats")] = 2,
        [("DeltaCalculator.cs", "file_io_stats")] = 2,
        [("DeltaCalculator.cs", "perfmon_stats")] = 2,
        [("DeltaCalculator.cs", "memory_grant_stats")] = 2,
        [("DeltaCalculator.cs", "latch_stats")] = 2,
        [("DeltaCalculator.cs", "spinlock_stats")] = 2,
        [("DeltaCalculator.cs", "procedure_stats")] = 1,
        [("DeltaCalculator.cs", "query_stats")] = 1,

        /* Dismiss bookkeeping: the UPDATE marks live rows, the sidecar table covers archived ones, and these
           reads tell the two apart or verify the UPDATE. The alert history itself reads v_config_alert_log. */
        [("LocalDataService.AlertHistory.cs", "config_alert_log")] = 6,

        /* #7014: the hot half of the idle-coverage oldest-sample check. The hot table answers "a row at or before the cutoff"
           first, and a server it does not decide goes to the bounded LIMIT 1 probes over v_query_stats, so an archived oldest
           sample still counts. */
        [("LocalDataService.FinOps.Recommendations.cs", "query_stats")] = 1,

        /* #7216: the probe that picks the relation for the "newest server_properties row with an offset" reads. A hot row with a
           non-NULL utc_offset_minutes proves the newest such row is hot (archival moves only older rows), so the read skips the
           archive; no such row sends the read to v_server_properties. The probe itself must be on the hot table. */
        [("LocalDataService.FinOps.Utilization.cs", "server_properties")] = 1,

        /* #10353: hot-first short-circuit for the retention-truncation probe in find_hotspots / analyze_window.
           If the hot table already has a row at or before windowStartUtc, retention covers the window without
           opening Parquet archives; otherwise GetHotspotEarliestTimeAsync falls back to v_tempdb_stats /
           v_query_snapshots so archived history still counts. */
        [("LocalDataService.Hotspots.cs", "tempdb_stats")] = 1,
        [("LocalDataService.Hotspots.cs", "query_snapshots")] = 1,

        /* The newest AG snapshot. The alert path skips a snapshot that is not fresh, so an empty hot table right
           after a reset reads as "no data yet", not as healthy. */
        [("LocalDataService.AgTopology.cs", "ag_replica_states")] = 2,
        [("LocalDataService.AgTopology.cs", "ag_database_replica_states")] = 2,
        [("LocalDataService.AvailabilityGroups.cs", "ag_replica_states")] = 2,
        [("LocalDataService.AvailabilityGroups.cs", "ag_database_replica_states")] = 2,
        /* #12342: the newest distributed AG link snapshot, read the same way and skipped when it is not fresh. */
        [("LocalDataService.DagAlerts.cs", "dag_link_states")] = 1,
        [("LocalDataService.DagAlerts.cs", "dag_link_db_states")] = 1,

        /* #12342: the distributed AG link tab's newest snapshot, the same shape and the same reason as the ordinary AG reads above. */
        [("LocalDataService.DagLinks.cs", "dag_link_states")] = 2,
        [("LocalDataService.DagLinks.cs", "dag_link_db_states")] = 2,

        /* #9596: the object usage chain's pending-database listing: the newest hot snapshot of each database against its chain. A database's
           newest snapshot is always hot, because archival moves only rows older than a week, so the hot table answers "is there a snapshot the
           chain has not folded" without opening the archive. The builder's raw reads of the snapshots themselves go through v_index_object_stats. */
        [("ObjectUsageChainBuilder.cs", "index_object_stats")] = 1,

        /* Not a table read: "deadlocks" there is a CTE over v_deadlocks. */
        [("LocalDataService.DailySummary.cs", "deadlocks")] = 2,

        /* #11500: the Daily Summary's unique-queries arm reads the hot table beside a read_parquet over only the archive files that can
           hold the window (DailyQueriesSource), in place of the view that binds every file. The archive arm is the cut list, so the
           hot table is read on purpose. */
        [("LocalDataService.DailySummary.cs", "query_stats")] = 2,

        /* A current-state read: the collector's last run and the server's last and first collection are read
           together from one table, so they never come from different sources. */
        [("LocalDataService.RuntimePrecondition.cs", "collection_log")] = 4,

        /* #7386: the server's first collection for the charts' X axis, read only after the archive span probe proved the archive
           holds nothing at or after the window start. Every row of the window is then hot, so the hot oldest row is the oldest
           row the window can show: it is either before the start (the axis stays at the start) or the first row inside it. An
           archive that may hold rows in the window, or an unknown span, never reaches this read, and the answer is null. */
        [("LocalDataService.ServerDataStart.cs", "collection_log")] = 1,

        /* #12948: the start of the run log is the older of two values: the oldest archived run, which the archive span probe
           already gave, and this hot read. An unknown span, or a move to the archive between the two, reads the view instead. */
        [("LocalDataService.WatchedRange.cs", "collection_log")] = 1,

        /* Collector path. The backfill's candidate databases share one rule with Darling's; its orphan prune
           compares against MAX(collection_time), which is NULL on an empty table, so it deletes nothing then.
           HasPriorCollectorSuccessAsync counts the live log first and v_collection_log when that is 0. */
        /* #9352: the other two are the copy guard that runs right after a backfill slice writes. It deletes from the hot table the slice
           just wrote to and compares each row with an earlier hot row of the same key and measurements. Rows already archived are not
           compared: the guard only cleans what the slice just wrote, and the read-side dedup covers an archived twin. */
        [("RemoteCollectorService.QueryStoreBackfill.cs", "query_store_stats")] = 3,

        /* #9994 part 2: the newest-row tables are a hot-store structure, so their reads are of the hot table on purpose. The backfill copy removal
           deletes the pending rows whose hot row it just deleted (one existence check against the hot table), and the two table statements
           copy query_store_stats's column types from an empty read of it. */
        [("QueryStoreIntervalNewest.cs", "query_store_stats")] = 1,
        /* The hot half of get_object_usage's newest collection_time; the archive half is the view's cached maximum (#12496). */
        [("LocalDataService.ObjectUsageDaySums.cs", "query_store_stats")] = 1,
        [("Schema.cs", "query_store_stats")] = 2,

        /* #9994: a hot day file is built from the hot table's rows of a closed day, and its name carries a fingerprint of those rows (count, newest id,
           newest time, executions). The fingerprint is read from the hot table on purpose: the archive holds none of those rows. */
        [("QueryStoreHotDayFiles.cs", "query_store_stats")] = 1,

        /* #9994 part 2: the reduced cost source reads the hot table in its hot parts (the raw rows of a store whose newest table is not
           ready, and the raw rows of the intervals a window cuts through) and takes an empty read of it for the column types of the raw
           archive files. The archive's rows come from its own derived and raw file reads, in the same source. #11245: the regressions source reads
           the hot table whole, every execution type, the one more read (the newest table holds Regular rows only), and the recent-plan source reads it whole the same way.
           #11734: the failures source reads the hot table whole for the rows that are not Regular, the one more read, beside the archive's derived and raw file reads. */
        [("QueryStoreReducedSource.cs", "query_store_stats")] = 6,

        /* #11757: the hot probe of the kept Query Store by Duration answer: the server's newest hot row (id and time) and its hot row count. It
           is of the hot table on purpose. Only the hot table changes between two Refreshes (an archive pass raises the archive view generation,
           which the same probe compares, and the picked archive files are compared by name, length and last write), and a hot delete that keeps
           the newest row lowers the count. The rows of the answer itself come from the read's own relation, which reads the archive too. */
        [("LocalDataService.QueryStoreKeptAnswer.cs", "query_store_stats")] = 1,

        /* #11484: the compare's read by day counts the hot table's rows by hour in its first hold, to price the holds. The archive's hours are
           known from each derived file's day map, so only the hot table is counted here, on purpose. The rows the holds fold come from the
           reduced source, which reads the archive. */
        [("DuckDbFactCollector.PlanRegressionDays.cs", "query_store_stats")] = 1,
        [("RemoteCollectorService.QueryStoreBackfill.cs", "database_states")] = 3,
        /* The second is the newest Query Store run (#13932). A run only the archive holds counts as no run, which can lengthen a
           recorded hole and never loses one. */
        [("RemoteCollectorService.cs", "collection_log")] = 2,

        /* #4938: the start-up read of each daily collector's last run, so a restart does not make it due again. It
           reads the live log within the longest daily interval plus a day: a collector whose last run is older than
           that is due anyway, and the run it makes is then a live row. */
        [("RemoteCollectorService.RunTime.cs", "collection_log")] = 1,

        /* #12953: the object usage day groups read the hot table live beside the kept rows of the archive files, and an empty arm of it gives
           the listed files the table's columns. The archive arm is the kept rows and the listed files. */
        [("DuckDbInitializer.ArchiveDayRows.cs", "query_store_stats")] = 2,

        /* #11244: the hot half of the last system_health capture. The hot table answers first, and the archive view is read when the hot
           table holds nothing, when the archive's span says it may hold a newer row, or when that span is unknown. */
        [("LocalDataService.SystemEvents.cs", "system_health_events")] = 1,

        /* #9425: the build history's last sighting of the previous run, read once at start. The newest collection row is in the live
           log unless Lite was off longer than the archive age, and then the previous run's last housekeeping entry stands in. Reading
           the parquet archive for one maximum would cost every start. */
        [("BuildHistory.cs", "collection_log")] = 1,
    };

    private static readonly List<string> Tables = ArchiveService.ArchivableTables.Select(t => t.Table)
        .Distinct(StringComparer.Ordinal).OrderByDescending(t => t.Length).ToList();

    private static readonly Regex Bare = new(@"\b(?:FROM|JOIN)\s+(?:main\.)?(" + string.Join("|", Tables) + @")\b",
        RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);

    /// <summary>
    /// The bare reads in one file's source, as (table, line). Comments name these tables in prose, so only code and
    /// string-literal text are read; a comment is blanked to spaces. Every character keeps its offset, so line
    /// numbers match the file, and a FROM on one line with the table on the next is still one match.
    /// </summary>
    private static List<(string Table, int Line)> BareReads(string source)
    {
        source = source.Replace("\r\n", "\n");
        var keep = CSharpSourceWalker.CodeMask(source);
        foreach (var (start, body) in CSharpSourceWalker.StringLiteralBodies(source))
        {
            Array.Fill(keep, true, start, body.Length);
        }

        var text = new string(source.Select((c, i) => keep[i] || c == '\n' ? c : ' ').ToArray());
        return Bare.Matches(text)
            .Select(m => (Table: m.Groups[1].Value.ToLowerInvariant(), Line: text.AsSpan(0, m.Index).Count('\n') + 1))
            .ToList();
    }

    [Fact]
    public void EveryBareReadOfAnArchivableTable_IsOnTheBareOnPurposeList()
    {
        var found = new Dictionary<(string File, string Table), List<int>>();
        foreach (var path in Directory.EnumerateFiles(Path.Combine(RepoRoot(), "Lite"), "*.cs", SearchOption.AllDirectories))
        {
            if (path.Contains(Path.DirectorySeparatorChar + "obj" + Path.DirectorySeparatorChar, StringComparison.Ordinal)
                || path.Contains(Path.DirectorySeparatorChar + "bin" + Path.DirectorySeparatorChar, StringComparison.Ordinal))
                continue;

            foreach (var (table, line) in BareReads(File.ReadAllText(path)))
            {
                var key = (Path.GetFileName(path), table);
                if (!found.TryGetValue(key, out var lines))
                    found[key] = lines = new List<int>();
                lines.Add(line);
            }
        }

        /* At most, not exactly: a change that moves a listed read to an archive view needs no list edit in the same
           merge, and a new bare read still fails. */
        var problems = found
            .Where(f => f.Value.Count > (BareOnPurpose.TryGetValue(f.Key, out var allowed) ? allowed : 0))
            .Select(f => $"{f.Key.File} reads {f.Key.Table} bare {f.Value.Count} time(s) at line(s) {string.Join(", ", f.Value)}; "
                + $"the list allows {(BareOnPurpose.TryGetValue(f.Key, out var n) ? n : 0)}")
            .ToList();

        Assert.True(problems.Count == 0, string.Join(Environment.NewLine, problems));
    }

    /* The sweep passes when it finds nothing, so a mask or a pattern that stopped matching would pass it too. This
       runs the sweep's own reading over fixed source and checks the exact result. The real count has no lower
       bound on purpose: a change that moves a read to an archive view lowers it, in any merge order. */
    [Fact]
    public void TheSweepsReading_FindsSqlReads_AndSkipsCommentsAndViews()
    {
        const string source = """
            class Sample
            {
                const string Reads = @"
            SELECT * FROM wait_stats
            JOIN query_stats ON 1 = 1
            JOIN main.file_io_stats ON 1 = 1";
                // SELECT * FROM wait_stats
                /* SELECT * FROM wait_stats JOIN query_stats */
                const string Views = "SELECT * FROM v_wait_stats JOIN v_query_stats ON 1 = 1";
            }
            """;

        var expected = new List<(string Table, int Line)>
        {
            ("wait_stats", 4), ("query_stats", 5), ("file_io_stats", 6),
        };
        Assert.Equal(expected, BareReads(source));
    }

    private static string RepoRoot([CallerFilePath] string thisFile = "")
    {
        for (var dir = new DirectoryInfo(Path.GetDirectoryName(thisFile)!); dir is not null; dir = dir.Parent)
        {
            if (Directory.Exists(Path.Combine(dir.FullName, "PerformanceMonitor.Collectors")))
            {
                return dir.FullName;
            }
        }

        throw new InvalidOperationException("Could not find the repository root from " + thisFile);
    }
}
