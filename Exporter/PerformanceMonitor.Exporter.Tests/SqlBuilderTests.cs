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
}
