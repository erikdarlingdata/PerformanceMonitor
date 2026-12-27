/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Data;
using System.Linq;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;
using static Darling.Tests.McpServerClockTestSupport;

namespace Darling.Tests;

/// <summary>
/// #4793: the blocked-process readers no longer subtract the ONE newest offset in SQL. The six transaction and
/// batch stamps come back as the server's own wall clock and are converted in C# with the server's
/// <see cref="ServerClock"/>, so a stamp on either side of a daylight saving change lands at its real UTC time.
/// <c>event_time</c> is already UTC on both arms and is left alone. US Eastern springs forward on 2026-03-08
/// and falls back on 2026-11-01.
/// </summary>
public sealed class DarlingBlockingReaderServerClockTests
{
    /* The XE select has event_time first, the six server-local stamps at 25..30, the row's store key at 35 and 36 (collection_time, blocked_report_id; #5236) and the report's own head open transaction count last (37; #7497). */
    private static readonly int[] XeStamps = [25, 26, 27, 28, 29, 30];

    /* The DMV select has event_time first, the two transaction stamps at 18 and 19, then (#5632) the head blocker's sign-in
       time and last request end time at 20 and 21 (both server-local), its open transaction count at 22 and its log bytes at 23. */
    private static readonly int[] DmvStamps = [18, 19, 20, 21];

    private static DataTable XeTable() => Table(40, [0, .. XeStamps]);

    private static DataTable DmvTable() => Table(26, [0, .. DmvStamps]);

    private static DarlingBlockingReader.BlockedProcessReadRow ReadXe(DataTable table, ServerClock clock)
    {
        using var reader = table.CreateDataReader();
        Assert.True(reader.Read());
        return DarlingBlockingReader.MapXeRow(reader, clock);
    }

    private static DarlingBlockingReader.BlockedProcessReadRow ReadDmv(DataTable table, ServerClock clock)
    {
        using var reader = table.CreateDataReader();
        Assert.True(reader.Read());
        return DarlingBlockingReader.MapDmvRow(reader, clock);
    }

    /// <summary>#13737: a snapshot row does not collect these four figures, a report that says 0 keeps its 0.</summary>
    [Fact]
    public void LogAndTransactionCount_AreNullOnASnapshotRow_AndZeroOnAReportThatSaysZero()
    {
        var dmv = DmvTable();
        AddRow(dmv, (0, Naive(2026, 6, 1, 15)));
        var service = ReadDmv(dmv, Eastern(snapshotOffsetMinutes: -240));
        Assert.Null((object?)service.BlockedLogUsed);
        Assert.Null((object?)service.BlockedTransactionCount);
        Assert.Null((object?)service.BlockedPriority);
        Assert.Null((object?)service.BlockingPriority);

        var viewerTable = ViewerBlockingHeadColumnsTests.DmvTable();
        var values = viewerTable.NewRow();
        values[0] = Naive(2026, 6, 1, 15);
        viewerTable.Rows.Add(values);
        using var reader = viewerTable.CreateDataReader();
        Assert.True(reader.Read());
        var viewer = PerformanceMonitor.Darling.Viewer.ViewerDataService.MapDmvRow(reader);
        Assert.Null((object?)viewer.BlockedLogUsed);
        Assert.Null((object?)viewer.BlockedTransactionCount);
        Assert.Null((object?)viewer.BlockedPriority);
        Assert.Null((object?)viewer.BlockingPriority);

        var xe = XeTable();
        xe.Columns[11].DataType = typeof(long);
        xe.Columns[12].DataType = typeof(int);
        xe.Columns[31].DataType = typeof(int);
        xe.Columns[32].DataType = typeof(int);
        AddRow(xe, (0, Naive(2026, 6, 1, 15)), (11, 0L), (12, 0), (31, 0));
        var report = ReadXe(xe, Eastern(snapshotOffsetMinutes: -240));
        Assert.Equal(0L, report.BlockedLogUsed);
        Assert.Equal(0, report.BlockedTransactionCount);
        Assert.Equal(0, report.BlockedPriority);
        Assert.Null((object?)report.BlockingPriority);
    }

    /// <summary>A report row whose six stamps are stored at 08:01 to 08:13 server-local on the given day.</summary>
    private static DataTable XeRowOn(int year, int month, int day)
    {
        var table = XeTable();
        AddRow(table,
            (0, Naive(year, month, day, 15)),
            (25, Naive(year, month, day, 8, 1)), (26, Naive(year, month, day, 8, 11)),
            (27, Naive(year, month, day, 8, 2)), (28, Naive(year, month, day, 8, 12)),
            (29, Naive(year, month, day, 8, 3)), (30, Naive(year, month, day, 8, 13)));
        return table;
    }

    [Theory]
    [InlineData(2026, 3, 7, 13)]   // standard time (-5 h), before the spring forward
    [InlineData(2026, 3, 9, 12)]   // daylight time (-4 h), after it
    [InlineData(2026, 10, 31, 12)] // daylight time, before the fall back
    [InlineData(2026, 11, 2, 13)]  // standard time, after it
    public void ABlockedProcessReport_WithStampsOnEachSideOfAChange_LandsAtTheRightUtcTimes(
        int year, int month, int day, int expectedUtcHour)
    {
        /* The newest snapshot says -240 (daylight time). One subtracted offset puts the two winter days an
           hour off; the zone gets all four right. */
        var row = ReadXe(XeRowOn(year, month, day), Eastern(snapshotOffsetMinutes: -240));

        Assert.Equal(Naive(year, month, day, expectedUtcHour, 1), row.BlockedLastTranStartedUtc);
        Assert.Equal(Naive(year, month, day, expectedUtcHour, 11), row.BlockingLastTranStartedUtc);
        Assert.Equal(Naive(year, month, day, expectedUtcHour, 2), row.BlockedLastBatchStartedUtc);
        Assert.Equal(Naive(year, month, day, expectedUtcHour, 12), row.BlockingLastBatchStartedUtc);
        Assert.Equal(Naive(year, month, day, expectedUtcHour, 3), row.BlockedLastBatchCompletedUtc);
        Assert.Equal(Naive(year, month, day, expectedUtcHour, 13), row.BlockingLastBatchCompletedUtc);
    }

    [Theory]
    [InlineData(2026, 3, 7, 13)]
    [InlineData(2026, 3, 9, 12)]
    [InlineData(2026, 10, 31, 12)]
    [InlineData(2026, 11, 2, 13)]
    public void ADmvBlockingSnapshot_WithStampsOnEachSideOfAChange_LandsAtTheRightUtcTimes(
        int year, int month, int day, int expectedUtcHour)
    {
        var table = DmvTable();
        AddRow(table,
            (0, Naive(year, month, day, 15)),
            (18, Naive(year, month, day, 8, 1)), (19, Naive(year, month, day, 8, 11)));

        var row = ReadDmv(table, Eastern(snapshotOffsetMinutes: -300));

        Assert.Equal(Naive(year, month, day, expectedUtcHour, 1), row.BlockedLastTranStartedUtc);
        Assert.Equal(Naive(year, month, day, expectedUtcHour, 11), row.BlockingLastTranStartedUtc);
    }

    /// <summary>
    /// #5632: the head blocker's four evidence values map from ordinals 20 to 23. The two stamps are the server's local clock and
    /// leave as UTC through the server's clock (a New York winter value is five hours behind UTC); the count and the exact byte
    /// total pass through untouched, and a NULL stays NULL (a session with no transaction row is not a transaction that wrote 0).
    /// </summary>
    [Fact]
    public void ADmvBlockingSnapshot_MapsTheHeadBlockersEvidence_StampsToUtc_CountAndBytesAsStored()
    {
        var table = DmvTable();
        table.Columns[22].DataType = typeof(int);
        table.Columns[23].DataType = typeof(long);
        AddRow(table,
            (0, Naive(2026, 11, 2, 15)),
            (20, Naive(2026, 11, 2, 8, 0)), (21, Naive(2026, 11, 2, 9, 30)),
            (22, 2), (23, 123456789012L));

        var row = ReadDmv(table, Eastern(snapshotOffsetMinutes: -240));

        Assert.Equal(Naive(2026, 11, 2, 13, 0), row.BlockingLoginTimeUtc);
        Assert.Equal(Naive(2026, 11, 2, 14, 30), row.BlockingLastRequestEndTimeUtc);
        Assert.Equal(2, row.BlockingOpenTransactionCount);
        Assert.Equal(123456789012L, row.BlockingTranLogBytesUsed);

        var empty = DmvTable();
        empty.Columns[22].DataType = typeof(int);
        empty.Columns[23].DataType = typeof(long);
        AddRow(empty, (0, Naive(2026, 11, 2, 15)));
        var none = ReadDmv(empty, Eastern());
        Assert.Null(none.BlockingLoginTimeUtc);
        Assert.Null(none.BlockingLastRequestEndTimeUtc);
        Assert.Null(none.BlockingOpenTransactionCount);
        Assert.Null(none.BlockingTranLogBytesUsed);
    }

    /// <summary>
    /// #5236: the XE select's LAST two columns (ordinals 35 and 36) are the row's store key, <c>collection_time</c> then
    /// <c>blocked_report_id</c>, and map to <c>CollectionTime</c> / <c>BlockedReportId</c>. The plan flags are NOT in the list
    /// read, so they stay false; a NULL key reads null, and a DMV-snapshot row (its select has no key) leaves both null.
    /// </summary>
    [Fact]
    public void MapXeRow_ReadsTheStoreKey_AtOrdinals35And36_AndLeavesThePlanFlagsFalse()
    {
        static DataTable Keyed(params (int Ordinal, object Value)[] values)
        {
            var table = Table(35, [0, .. XeStamps]);
            table.Columns.Add("c35", typeof(DateTime));
            table.Columns.Add("c36", typeof(long));
            table.Columns.Add("c37", typeof(int));
            table.Columns.Add("c38", typeof(bool));
            table.Columns.Add("c39", typeof(string));
            AddRow(table, [(0, Naive(2026, 11, 2, 15)), .. values]);
            return table;
        }

        var keyed = ReadXe(Keyed((35, Naive(2026, 11, 2, 15, 1)), (36, 4242L)), Eastern());
        Assert.Equal(Naive(2026, 11, 2, 15, 1), keyed.CollectionTime);
        Assert.Equal(4242L, keyed.BlockedReportId);
        Assert.False(keyed.HasBlockedPlan);
        Assert.False(keyed.HasBlockingPlan);

        var nulls = ReadXe(Keyed(), Eastern());
        Assert.Null(nulls.CollectionTime);
        Assert.Null(nulls.BlockedReportId);

        var dmvTable = DmvTable();
        AddRow(dmvTable, (0, Naive(2026, 3, 9, 15)));
        var dmv = ReadDmv(dmvTable, Eastern());
        Assert.Null(dmv.CollectionTime);
        Assert.Null(dmv.BlockedReportId);
        Assert.False(dmv.HasBlockedPlan);
        Assert.False(dmv.HasBlockingPlan);
    }

    /// <summary>
    /// #7497: the XE select's last column (ordinal 37) is the report's own <c>blocking_open_transaction_count</c>. A stored value maps
    /// through, a NULL (a row stored before V241, or a report with no trancount) stays null and is not folded into 0, and the DMV select
    /// (which carries the count at its own ordinal 22) is unaffected.
    /// </summary>
    [Fact]
    public void MapXeRow_ReadsTheReportsOwnHeadOpenTransactionCount_AtOrdinal37_AndKeepsNullNull()
    {
        static DataTable Counted(params (int Ordinal, object Value)[] values)
        {
            var table = Table(37, [0, .. XeStamps]);
            table.Columns.Add("c37", typeof(int));
            table.Columns.Add("c38", typeof(bool));
            table.Columns.Add("c39", typeof(string));
            AddRow(table, [(0, Naive(2026, 11, 2, 15)), .. values]);
            return table;
        }

        Assert.Equal(1, ReadXe(Counted((37, 1)), Eastern()).BlockingOpenTransactionCount);
        Assert.Equal(0, ReadXe(Counted((37, 0)), Eastern()).BlockingOpenTransactionCount);
        Assert.Null(ReadXe(Counted(), Eastern()).BlockingOpenTransactionCount);
    }

    /// <summary>
    /// #7497: a report row that carries its own head open transaction count and last transaction start keeps them when a covering DMV
    /// row is folded in, and a report row without them takes the DMV row's. A DMV row with no value does not erase a report's.
    /// </summary>
    [Fact]
    public void DroppedDmvRow_FillsTheOpenTransactionCountAndLastTranStartOnlyWhereTheReportRowHasNone()
    {
        var t = Naive(2026, 11, 2, 15, 1);
        var own = new DarlingBlockingReader.BlockedProcessReadRow
        {
            EventTime = t, BlockedSpid = 51, BlockingSpid = 60, BlockingOpenTransactionCount = 1, BlockingLastTranStartedUtc = t.AddHours(-1),
        };
        var bare = new DarlingBlockingReader.BlockedProcessReadRow { EventTime = t, BlockedSpid = 52, BlockingSpid = 61 };
        DarlingBlockingReader.BlockedProcessReadRow Dmv(int blocked, int blocking, int? count) => new()
        {
            EventTime = t.AddSeconds(20), BlockedSpid = blocked, BlockingSpid = blocking, Source = PerformanceMonitor.Alerting.BlockedProcessAlertRow.DmvSnapshotSource,
            BlockingOpenTransactionCount = count, BlockingLastTranStartedUtc = t.AddHours(-3),
        };
        var items = new System.Collections.Generic.List<DarlingBlockingReader.BlockedProcessReadRow> { own, bare };

        PerformanceMonitor.Alerting.BlockedProcessReportMerge.AppendDmvFallbackRows(items,
            new System.Collections.Generic.List<DarlingBlockingReader.BlockedProcessReadRow> { Dmv(51, 60, 5), Dmv(52, 61, 3) });

        Assert.Equal(1, own.BlockingOpenTransactionCount);
        Assert.Equal(t.AddHours(-1), own.BlockingLastTranStartedUtc);
        Assert.Equal(3, bare.BlockingOpenTransactionCount);
        Assert.Equal(t.AddHours(-3), bare.BlockingLastTranStartedUtc);
    }

    /// <summary>
    /// #5236: the flag read answers per (collection_time, blocked_report_id) pair and the rows take their own pair's answer. A
    /// row with no entry (purged between the two statements) and a row with no key (a DMV snapshot) keep both flags false.
    /// </summary>
    [Fact]
    public void ApplyBlockedPlanFlags_GivesEachRowItsOwnPairsAnswer()
    {
        static DarlingBlockingReader.BlockedProcessReadRow Row(DateTime? time, long? id) => new() { CollectionTime = time, BlockedReportId = id };

        var t1 = Naive(2026, 11, 2, 15, 1);
        var t2 = Naive(2026, 11, 2, 15, 2);
        var both = Row(t1, 1);
        var blockedOnly = Row(t1, 2);
        var blockingOnly = Row(t2, 1);
        var neither = Row(t2, 2);
        var purged = Row(t2, 3);
        var dmv = Row(null, null);

        DarlingBlockingReader.ApplyBlockedPlanFlags(
            [both, blockedOnly, blockingOnly, neither, purged, dmv],
            new System.Collections.Generic.Dictionary<(DateTime Time, long Id), (bool Blocked, bool Blocking)>
            {
                [(t1, 1)] = (true, true),
                [(t1, 2)] = (true, false),
                [(t2, 1)] = (false, true),
                [(t2, 2)] = (false, false),
            });

        Assert.True(both.HasBlockedPlan);
        Assert.True(both.HasBlockingPlan);
        Assert.True(blockedOnly.HasBlockedPlan);
        Assert.False(blockedOnly.HasBlockingPlan);
        Assert.False(blockingOnly.HasBlockedPlan);
        Assert.True(blockingOnly.HasBlockingPlan);
        Assert.False(neither.HasBlockedPlan);
        Assert.False(neither.HasBlockingPlan);
        Assert.False(purged.HasBlockedPlan);
        Assert.False(purged.HasBlockingPlan);
        Assert.False(dmv.HasBlockedPlan);
        Assert.False(dmv.HasBlockingPlan);
    }

    /// <summary>#5236: the deadlock page's victim-plan flag, keyed the same way.</summary>
    [Fact]
    public void ApplyVictimPlanFlags_GivesEachRowItsOwnPairsAnswer()
    {
        var t1 = Naive(2026, 11, 2, 15, 1);
        var withPlan = new DarlingBlockingReader.DeadlockReadRow { CollectionTime = t1, DeadlockId = 7 };
        var withoutPlan = new DarlingBlockingReader.DeadlockReadRow { CollectionTime = t1, DeadlockId = 8 };
        var purged = new DarlingBlockingReader.DeadlockReadRow { CollectionTime = t1, DeadlockId = 9 };
        var unkeyed = new DarlingBlockingReader.DeadlockReadRow { CollectionTime = t1 };

        DarlingBlockingReader.ApplyVictimPlanFlags(
            [withPlan, withoutPlan, purged, unkeyed],
            new System.Collections.Generic.Dictionary<(DateTime Time, long Id), bool> { [(t1, 7)] = true, [(t1, 8)] = false });

        Assert.True(withPlan.HasVictimPlan);
        Assert.False(withoutPlan.HasVictimPlan);
        Assert.False(purged.HasVictimPlan);
        Assert.False(unkeyed.HasVictimPlan);
    }

    [Fact]
    public void TheEventTime_IsAlreadyUtcOnBothArms_AndIsNotConverted()
    {
        var xe = ReadXe(XeRowOn(2026, 11, 2), Eastern());
        Assert.Equal(Naive(2026, 11, 2, 15), xe.EventTime);

        var table = DmvTable();
        AddRow(table, (0, Naive(2026, 3, 9, 15)));
        Assert.Equal(Naive(2026, 3, 9, 15), ReadDmv(table, Eastern()).EventTime);
    }

    [Fact]
    public void AStampThatIsNull_StaysNull()
    {
        var xeTable = XeTable();
        AddRow(xeTable, (0, Naive(2026, 11, 2, 15)));
        var xe = ReadXe(xeTable, Eastern());

        Assert.Null(xe.BlockedLastTranStartedUtc);
        Assert.Null(xe.BlockingLastTranStartedUtc);
        Assert.Null(xe.BlockedLastBatchStartedUtc);
        Assert.Null(xe.BlockingLastBatchStartedUtc);
        Assert.Null(xe.BlockedLastBatchCompletedUtc);
        Assert.Null(xe.BlockingLastBatchCompletedUtc);

        var dmvTable = DmvTable();
        AddRow(dmvTable, (0, Naive(2026, 11, 2, 15)));
        var dmv = ReadDmv(dmvTable, Eastern());

        Assert.Null(dmv.BlockedLastTranStartedUtc);
        Assert.Null(dmv.BlockingLastTranStartedUtc);
    }

    [Fact]
    public void AStampInASkippedOrRepeatedLocalHour_DoesNotThrow()
    {
        var table = XeTable();
        AddRow(table,
            (0, Naive(2026, 3, 8, 12)),
            (25, Naive(2026, 3, 8, 2, 30)),   // skipped by the spring forward
            (26, Naive(2026, 11, 1, 1, 30))); // repeated by the fall back

        var row = ReadXe(table, Eastern());

        /* A skipped time moves forward by the gap (03:30 daylight time); a repeated time takes the first
           occurrence (the daylight offset). */
        Assert.Equal(Naive(2026, 3, 8, 7, 30), row.BlockedLastTranStartedUtc);
        Assert.Equal(Naive(2026, 11, 1, 5, 30), row.BlockingLastTranStartedUtc);
    }

    [Fact]
    public void AFixedOffsetServerAndAUtcServer_ConvertWithoutAZone()
    {
        var fixedRow = ReadXe(XeRowOn(2026, 11, 2), ServerClock.FixedOffset(-240));
        Assert.Equal(Naive(2026, 11, 2, 12, 1), fixedRow.BlockedLastTranStartedUtc);

        var utcRow = ReadXe(XeRowOn(2026, 11, 2), ServerClock.Utc);
        Assert.Equal(Naive(2026, 11, 2, 8, 1), utcRow.BlockedLastTranStartedUtc);
    }

    /// <summary>
    /// The SQL hands the local stamps back untouched. A stamp subtracted by the newest offset in SQL is the
    /// defect; the conversion lives in C# where the zone can follow a change. None of these reads windows on a
    /// stamp (the window is the naive-UTC <c>collection_time</c>), so nothing in them needs the offset at all.
    /// </summary>
    [Theory]
    [InlineData("xe")]
    [InlineData("xe-with-xml")]
    [InlineData("dmv")]
    public void TheSql_ReturnsTheRawLocalStamps_AndReadsNoOffset(string read)
    {
        var (sql, stamps) = read switch
        {
            "xe" => (DarlingBlockingReader.BlockedProcessReportsSql, XeStampNames),
            "xe-with-xml" => (DarlingBlockingReader.BlockedProcessReportsWithXmlSql, XeStampNames),
            _ => (DarlingBlockingReader.DmvBlockingSnapshotsSql, DmvStampNames),
        };

        Assert.DoesNotContain("make_interval", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("utc_offset_minutes", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("offset_minutes", sql, StringComparison.Ordinal);

        var projected = sql.Split('\n').Select(static l => l.Trim().TrimEnd(',')).ToHashSet(StringComparer.Ordinal);
        foreach (var stamp in stamps)
        {
            Assert.Contains(stamp, projected);
        }
    }

    private static readonly string[] XeStampNames =
    [
        "blocked_last_tran_started", "blocking_last_tran_started",
        "blocked_last_batch_started", "blocking_last_batch_started",
        "blocked_last_batch_completed", "blocking_last_batch_completed",
    ];

    /// <summary>The report XML has no head-blocker session facts, so a DMV row dropped because a report row covers its pair and minute
    /// hands them over (get_blocking showed them null on the normal case); a report row with no covering DMV row keeps nulls, and a
    /// value the report row already has is kept.</summary>
    [Fact]
    public void DroppedDmvRow_HandsItsHeadEvidenceToTheCoveringReportRow_AndAReportRowWithNoDmvRowKeepsNulls()
    {
        var t = Naive(2026, 11, 2, 15, 1);
        var covered = new DarlingBlockingReader.BlockedProcessReadRow { EventTime = t, BlockedSpid = 51, BlockingSpid = 60 };
        var alone = new DarlingBlockingReader.BlockedProcessReadRow { EventTime = t.AddSeconds(5), BlockedSpid = 52, BlockingSpid = 61 };
        var dmv = new DarlingBlockingReader.BlockedProcessReadRow
        {
            EventTime = t.AddSeconds(20), BlockedSpid = 51, BlockingSpid = 60, Source = PerformanceMonitor.Alerting.BlockedProcessAlertRow.DmvSnapshotSource,
            BlockingLoginTimeUtc = t.AddHours(-3), BlockingLastRequestEndTimeUtc = t.AddMinutes(-9), BlockingOpenTransactionCount = 2, BlockingTranLogBytesUsed = 8192,
        };
        var items = new System.Collections.Generic.List<DarlingBlockingReader.BlockedProcessReadRow> { covered, alone };

        PerformanceMonitor.Alerting.BlockedProcessReportMerge.AppendDmvFallbackRows(items, new System.Collections.Generic.List<DarlingBlockingReader.BlockedProcessReadRow> { dmv });

        Assert.Equal(t.AddHours(-3), covered.BlockingLoginTimeUtc);
        Assert.Equal(t.AddMinutes(-9), covered.BlockingLastRequestEndTimeUtc);
        Assert.Equal(2, covered.BlockingOpenTransactionCount);
        Assert.Equal(8192, covered.BlockingTranLogBytesUsed);
        Assert.Null(alone.BlockingLoginTimeUtc);
        Assert.Null(alone.BlockingLastRequestEndTimeUtc);
        Assert.Null(alone.BlockingOpenTransactionCount);
        Assert.Null(alone.BlockingTranLogBytesUsed);
    }

    private static readonly string[] DmvStampNames =
        ["blocked_last_tran_started", "blocking_last_tran_started", "blocking_login_time", "blocking_last_request_end_time"];
}
