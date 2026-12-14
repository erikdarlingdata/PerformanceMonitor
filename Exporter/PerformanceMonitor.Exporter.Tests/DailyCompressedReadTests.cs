using PerformanceMonitor.Exporter;
using Xunit;

namespace PerformanceMonitor.Exporter.Tests;

/// <summary>
/// A Daily-grain table's snapshot of day D reads the lookback before D 00:00Z. A window exported after about D+1 01:00Z
/// (after an outage) reads a chunk Timescale has already compressed, the guard refuses it, the table lands in
/// failed_optional, and the scheduler counts exit 3 as success: the day is gone. The daily read passes the guard; no other read does.
/// </summary>
public class DailyCompressedReadTests
{
    [Fact]
    public void Every_daily_window_table_passes_the_compressed_chunk_check_for_its_snapshot_read()
    {
        var daily = OptionalTables.All.Where(t => t.Grain == ExportGrain.Daily && t.Kind == OptionalTableKind.Window).ToList();

        Assert.NotEmpty(daily);
        Assert.All(daily, t => Assert.True(OptionalTableRunner.AllowsCompressedDailyRead(t), t.Name));
        // The four tables the review named, with a one-day lookback.
        foreach (var name in new[] { "index_object_stats", "pg_column_stats", "pg_index_bloat", "pg_index_usage_stats" })
        {
            Assert.Equal(24, OptionalTables.TryGet(name)!.DailyLookbackHours);
            Assert.True(OptionalTableRunner.AllowsCompressedDailyRead(OptionalTables.TryGet(name)!), name);
        }
    }

    [Fact]
    public void No_other_read_passes_the_compressed_chunk_check_by_itself()
    {
        var others = OptionalTables.All.Where(t => !(t.Grain == ExportGrain.Daily && t.Kind == OptionalTableKind.Window)).ToList();

        Assert.NotEmpty(others);
        Assert.All(others, t => Assert.False(OptionalTableRunner.AllowsCompressedDailyRead(t), t.Name));
    }

    [Fact]
    public void A_daily_table_with_a_longer_lookback_than_a_day_does_not_pass()
    {
        var wide = new OptionalTable("t", "collect", "collection_time", OptionalTableKind.Window, [], "7c", OptionalTableStatus.Candidate, "test")
        {
            Grain = ExportGrain.Daily,
            DailyLookbackHours = 72,
        };

        Assert.False(OptionalTableRunner.AllowsCompressedDailyRead(wide));
    }
}
