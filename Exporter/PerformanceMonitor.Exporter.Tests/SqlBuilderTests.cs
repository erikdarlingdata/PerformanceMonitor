using PerformanceMonitor.Exporter;
using Xunit;

namespace PerformanceMonitor.Exporter.Tests;

public class SqlBuilderTests
{
    [Fact]
    public void BuildRawSelect_throws_for_an_empty_column_list()
    {
        Assert.Throws<ArgumentException>(() => SqlBuilder.BuildRawSelect("perfmon_stats", []));
    }

    [Fact]
    public void TimeColumn_is_hour_for_hourly_tables_and_collection_time_for_raw()
    {
        Assert.Equal("hour", SqlBuilder.TimeColumn(HourlyTables.QueryStatsHourly));
        Assert.Equal("hour", SqlBuilder.TimeColumn(HourlyTables.ProcedureStatsHourly));
        Assert.Equal("collection_time", SqlBuilder.TimeColumn("perfmon_stats"));
    }

    [Fact]
    public void QuoteIdentifier_doubles_embedded_quotes()
    {
        Assert.Equal("\"weird\"\"name\"", SqlBuilder.QuoteIdentifier("weird\"name"));
    }

    public static TheoryData<string, string, string[]> StatementsTheRealRunSends => new()
    {
        { DimensionTables.ProcedurePlan, DimensionOrigins.Both, [SqlBuilder.ProcedureStatsWindowSql, SqlBuilder.PlanDimRoutedBatchSql, SqlBuilder.PlanDimBatchSql] },
        { HourlyTables.ProcedureStatsHourly, DimensionOrigins.Both, [SqlBuilder.ProcedureStatsWindowSql] },
        { HourlyTables.QueryStatsHourly, DimensionOrigins.Both, [SqlBuilder.QueryStatsWindowSql] },
        { DimensionTables.PlanShape, DimensionOrigins.QueryStore, [SqlBuilder.QueryStoreStatsRawSql, SqlBuilder.QueryStorePlanMapBatchSql] },
        { DimensionTables.QueryText, DimensionOrigins.Both, [SqlBuilder.QueryStatsWindowSql, SqlBuilder.QueryStoreStatsRawSql, SqlBuilder.QueryStoreTextBatchSql, SqlBuilder.QueryTextDimBatchSql] },
    };

    [Theory]
    [MemberData(nameof(StatementsTheRealRunSends))]
    public async Task The_dry_run_prints_the_statements_the_real_run_sends(string table, string origin, string[] statements)
    {
        var from = new DateTime(2026, 9, 26, 8, 0, 0, DateTimeKind.Utc);
        var options = new ExportOptions
        {
            Store = "s", FromUtc = from, ToUtc = from.AddHours(1), OutDir = "unused", Tables = [table], DimensionOrigin = origin, DryRun = true,
        };
        var output = new StringWriter();

        Assert.Equal(0, await ExportRunner.RunAsync(options, output, TestContext.Current.CancellationToken));

        Assert.All(statements, statement => Assert.Contains(statement, output.ToString()));
        Assert.Equal(statements.Contains(SqlBuilder.QueryStatsWindowSql), output.ToString().Contains(SqlBuilder.QueryStatsWindowSql));
    }

    private static async Task<string> DryRunAsync(string origin, params string[] tables)
    {
        var from = new DateTime(2026, 9, 26, 8, 0, 0, DateTimeKind.Utc);
        var options = new ExportOptions
        {
            Store = "s", FromUtc = from, ToUtc = from.AddHours(1), OutDir = "unused", Tables = tables, DimensionOrigin = origin, DryRun = true,
        };
        var output = new StringWriter();
        Assert.Equal(0, await ExportRunner.RunAsync(options, output, TestContext.Current.CancellationToken));
        return output.ToString();
    }

    private static int Count(string text, string part) => text.Split(part).Length - 1;

    [Fact]
    public async Task The_dry_run_prints_a_shared_window_read_once_under_the_first_table_that_needs_it()
    {
        var text = await DryRunAsync(DimensionOrigins.Both,
            DimensionTables.PlanShape, SystemHealthTables.All[0], HourlyTables.QueryStatsHourly, QueryStoreTables.QueryStoreStats,
            DimensionTables.QueryText, DimensionTables.ProcedurePlan, HourlyTables.ProcedureStatsHourly, SystemHealthTables.All[1]);

        Assert.All(
            [SqlBuilder.QueryStatsWindowSql, SqlBuilder.QueryStoreStatsRawSql, SqlBuilder.ProcedureStatsWindowSql, SystemHealthExporter.WindowSql],
            window => Assert.Equal(1, Count(text, window)));
        Assert.StartsWith($"-- {SystemHealthTables.All[0]}, {SystemHealthTables.All[1]}", text);
        Assert.Equal(2, Count(text, "-- the query_stats window is not read again, the run shares the read printed under plan_shape"));
        Assert.Equal(2, Count(text, "-- the query_store_stats window is not read again, the run shares the read printed under plan_shape"));
        Assert.Equal(1, Count(text, "-- the procedure_stats window is not read again, the run shares the read printed under procedure_plan"));
    }

    [Theory]
    [InlineData(DimensionTables.PlanShape)]
    [InlineData(DimensionTables.QueryText)]
    public async Task The_dry_run_prints_the_Query_Store_check_before_the_reads_that_depend_on_it(string table)
    {
        var text = await DryRunAsync(DimensionOrigins.Both, table);

        var check = text.IndexOf("darling-export:capability.query_store_stats", StringComparison.Ordinal);
        var condition = text.IndexOf("-- the Query Store reads, sent only when collect.query_store_stats exists:", StringComparison.Ordinal);
        Assert.InRange(check, text.IndexOf(SqlBuilder.QueryStatsWindowSql, StringComparison.Ordinal), condition);
        Assert.InRange(condition, check, text.IndexOf(SqlBuilder.QueryStoreStatsRawSql, StringComparison.Ordinal));
        Assert.DoesNotContain("capability.query_store_stats", await DryRunAsync(DimensionOrigins.QueryStats, table));
    }
}
