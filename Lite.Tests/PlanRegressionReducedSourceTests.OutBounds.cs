using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using PerformanceMonitorLite.Database;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #9994: the bounds of a derived file decide, to the microsecond, whether the file is read at all (<c>AllOut</c>) and whether it is read
/// key by key (<c>MayStraddle</c>). The statement compares a row's times with window bounds cut to the microsecond, so the bounds' tests
/// cut the window's the same way, and a time equal to a window's edge is inside it.
/// </summary>
public sealed partial class PlanRegressionReducedSourceTests
{
    private const long OneHour = TimeSpan.TicksPerHour;

    /// <summary>
    /// <c>AllOut</c> for one window. The window starts at <c>S</c> (a whole second) plus <paramref name="startTicks"/> and ends at <c>E</c>
    /// plus <paramref name="endTicks"/>. The file's newest <c>last_execution_time</c> is <c>S</c> plus <paramref name="maxLet"/> (none when
    /// null) and its lowest <c>first_ct</c> is <c>E</c> plus <paramref name="firstCt"/> (none when null), both in 100 ns ticks, ten to the
    /// microsecond. Equality at an edge is inside, a microsecond past it is outside, and a window bound with sub-microsecond ticks is cut.
    /// </summary>
    [Theory]
    [InlineData("max_let a microsecond before the start", -10L, 0L, false, -OneHour, 0L, true)]
    [InlineData("max_let a tick before the start", -1L, 0L, false, -OneHour, 0L, true)]
    [InlineData("max_let at the start", 0L, 0L, false, -OneHour, 0L, false)]
    [InlineData("max_let a tick after the start", 1L, 0L, false, -OneHour, 0L, false)]
    [InlineData("max_let a microsecond after the start", 10L, 0L, false, -OneHour, 0L, false)]
    [InlineData("max_let at a start one tick past it", 0L, 1L, false, -OneHour, 0L, false)]
    [InlineData("max_let at a start nine ticks past it", 0L, 9L, false, -OneHour, 0L, false)]
    [InlineData("max_let a microsecond before a start nine ticks past it", -10L, 9L, false, -OneHour, 0L, true)]
    [InlineData("max_let at a start a microsecond past it", 0L, 10L, false, -OneHour, 0L, true)]
    [InlineData("max_let at a start a microsecond and a half past it", 0L, 15L, false, -OneHour, 0L, true)]
    [InlineData("a NULL max_let in the file, the newest before the start", -10L, 0L, true, -OneHour, 0L, false)]
    [InlineData("no max_let and no first_ct", null, 0L, false, null, 0L, false)]
    [InlineData("first_ct a microsecond after the end", OneHour, 0L, false, 10L, 0L, true)]
    [InlineData("first_ct a tick after the end", OneHour, 0L, false, 1L, 0L, true)]
    [InlineData("first_ct at the end", OneHour, 0L, false, 0L, 0L, false)]
    [InlineData("first_ct a tick before the end", OneHour, 0L, false, -1L, 0L, false)]
    [InlineData("first_ct at an end nine ticks past it", OneHour, 0L, false, 0L, 9L, false)]
    [InlineData("first_ct a microsecond after an end nine ticks past it", OneHour, 0L, false, 10L, 9L, true)]
    [InlineData("first_ct five ticks after the end", OneHour, 0L, false, 5L, 0L, true)]
    [InlineData("first_ct nine ticks after the end", OneHour, 0L, false, 9L, 0L, true)]
    [InlineData("first_ct at an end five ticks past it, five ticks after the end", OneHour, 0L, false, 5L, 5L, true)]
    [InlineData("first_ct at an end nine ticks past it, nine ticks after the end", OneHour, 0L, false, 9L, 9L, true)]
    [InlineData("first_ct after the end, a NULL max_let in the file", OneHour, 0L, true, 10L, 0L, true)]
    [InlineData("first_ct inside, a NULL max_let in the file", OneHour, 0L, true, -OneHour, 0L, false)]
    [InlineData("max_let before the start and first_ct after the end", -10L, 0L, false, 10L, 0L, true)]
    public void ADerivedFilesBounds_SayWhetherNoRowOfItPassesAWindow_ToTheMicrosecond(
        string shape, long? maxLet, long startTicks, bool anyNullMaxLet, long? firstCt, long endTicks, bool allOut)
    {
        var start = Now.AddDays(-14);
        var end = Now.AddHours(-1);
        var bounds = new QueryStoreReducedSource.DerivedBounds(
            firstCt is { } first ? end.AddTicks(first) : null, end, start.AddHours(1), false,
            maxLet is { } newest ? start.AddTicks(newest) : null, anyNullMaxLet);

        Assert.True(
            allOut == bounds.AllOut(new QueryStoreReducedSource.Window(start.AddTicks(startTicks), end.AddTicks(endTicks))),
            $"AllOut should be {allOut} for: {shape}");
    }

    /// <summary>
    /// One query regressed against a baseline whose rows were all last executed at <paramref name="start"/>: the file holding them has no
    /// newer <c>last_execution_time</c>, and the baseline is the only history the costly plan is compared with.
    /// </summary>
    private List<Row> BaselineLastExecutedAt(long q, DateTime start)
    {
        var rows = new List<Row>();
        for (var interval = 0; interval < 2; interval++)
        {
            rows.Add(new Row(_nextId++, start.AddMinutes(1 + interval * 10), 30, q, q * 10 + 1, "0xCHEAP" + q, 20_000, 1 + interval, start));
            rows.Add(new Row(_nextId++, start.AddMinutes(2 + interval * 10), 60, q, q * 10 + 1, "0xCHEAP" + q, 20_000, 1 + interval, start));
            var hotLast = Recent.AddMinutes(interval * 10);
            rows.Add(new Row(_nextId++, hotLast.AddMinutes(1), 30, q, q * 10 + 2, "0xCOSTLY" + q, 200_000, 11 + interval, hotLast));
            rows.Add(new Row(_nextId++, hotLast.AddMinutes(2), 60, q, q * 10 + 2, "0xCOSTLY" + q, 200_000, 11 + interval, hotLast));
        }

        return rows;
    }

    /// <summary>
    /// A file whose newest <c>last_execution_time</c> equals the window's start to the microsecond is read: the statement keeps those
    /// rows, and they are the baseline the costly plan regresses from, so the reduced read returns the full read's rows. The window's
    /// bounds carry no sub-microsecond ticks, or one tick (the window's start is a tick past the file's time and cuts back to it). The
    /// read is one statement or one statement per database: each statement carries a database list, and the file's bounds cover every
    /// database, so the list does not change whether the file is read.
    /// </summary>
    [Theory]
    [InlineData(0L, false)]
    [InlineData(1L, false)]
    [InlineData(0L, true)]
    [InlineData(1L, true)]
    public async Task AFileWhoseNewestLastExecutionIsTheWindowStart_IsRead_AndTheRowsAreTheFullReads(long endTicks, bool batched)
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        SeedBase(rows);
        var windowStart = Now.AddHours(-4).AddDays(-14);
        rows.AddRange(BaselineLastExecutedAt(41, windowStart));
        Publish(store, rows);
        await RefreshAsync(store);
        /* The first file holds the baseline alone (collected a day after the window start at the latest), the second the older rows. */
        await ArchiveBeforeAsync(store, windowStart.AddDays(1), "20260101_000000_query_store_stats.parquet");
        await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260102_000000_query_store_stats.parquet");
        await ReconcileAsync(store);

        var tally = QueryStoreReducedSource.TallyForTests();
        var (full, reduced) = await ReadSingleAsync(store, batched, plan: null, end: Now.AddTicks(endTicks));

        /* Not vacuous: the full read holds the query whose baseline is the file's rows (five regressed queries). */
        AssertSame(full, reduced, 5);
        Assert.Equal(0, tally.OutsideFilesSkipped);
    }

    /// <summary>
    /// A file wholly outside one window and inside the other is read: every row of the second archive file is collected after the first
    /// window ends, so the first window's filter passes none of them and the second window's passes them all. The pair read returns the
    /// full read's rows, which hold the second window's regressions, in one statement or in one statement per database.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AFileWhollyOutsideOneWindowAndInsideTheOther_IsRead_AndTheRowsAreTheFullReads(bool batched)
    {
        var store = await NewStoreAsync();
        var rows = new List<Row>();
        SeedBase(rows);
        Publish(store, rows);
        await RefreshAsync(store);
        await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260101_000000_query_store_stats.parquet");
        await ArchiveBeforeAsync(store, Now.AddDays(1), "20260102_000000_query_store_stats.parquet");
        await ReconcileAsync(store);

        var pair = await ReadPairInTheListHoldAsync(store, batched ? TimeSpan.Zero : TimeSpan.FromHours(1));

        Assert.Equal(pair.Full, pair.Rows);
        Assert.Contains(pair.Rows, r => r.Window == 1);
        Assert.Equal(0, pair.Tally.OutsideFilesSkipped);
    }
}
