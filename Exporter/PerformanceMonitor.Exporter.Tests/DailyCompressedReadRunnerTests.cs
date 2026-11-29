using PerformanceMonitor.Exporter;
using Xunit;

namespace PerformanceMonitor.Exporter.Tests;

/// <summary>
/// The daily read of a Daily-grain table passes the compressed-chunk guard; every other read still meets it. Drives
/// <see cref="OptionalTableRunner.RunAsync"/> against a throwaway PostgreSQL (Docker) whose chunk catalog reports one
/// compressed chunk for each table, so a run that stops passing `allowCompressed` on the daily read fails here. With no
/// Docker each test returns without asserting, like the other Docker-backed suites.
/// </summary>
[Trait("Category", "Slow")]
public sealed class DailyCompressedReadRunnerTests : IClassFixture<DailyCompressedReadRunnerTests.StoreFixture>
{
    private static readonly DateTime Midnight = new(2026, 10, 22, 0, 0, 0, DateTimeKind.Utc);

    public sealed class StoreFixture : IDisposable
    {
        public GenericRawTableEquivalenceTests.GenericPgFixture Pg { get; } = new();
        public string Root { get; } = Directory.CreateTempSubdirectory("darling-export-daily-compressed-").FullName;

        public StoreFixture()
        {
            if (Pg.Builder is null) { return; }
            // The chunk catalog is a stand-in for TimescaleDB's: one compressed chunk covering the whole test period
            // for a daily table and for a plain window table.
            var result = Pg.Psql("""
                CREATE TABLE collect.pg_database_size_stats (server_name text, collection_time timestamp, database_name text, size_bytes bigint);
                INSERT INTO collect.pg_database_size_stats VALUES ('srv1', '2026-10-21 23:00:00', 'db1', 100), ('srv1', '2026-10-21 23:30:00', 'db1', 110);
                CREATE TABLE collect.analysis_findings (server_name text, collection_time timestamp, analysis_time timestamp, finding_id bigint, severity text);
                INSERT INTO collect.analysis_findings VALUES ('srv1', '2026-10-01 01:30:00', '2026-10-01 01:30:00', 1, 'high');
                CREATE SCHEMA timescaledb_information;
                CREATE VIEW timescaledb_information.chunks AS
                  SELECT 'compressed_chunk_1'::text AS chunk_name, true AS is_compressed, 'collect'::text AS hypertable_schema,
                         t.name::text AS hypertable_name, timestamp '2026-09-01' AS range_start, timestamp '2026-12-01' AS range_end
                  FROM (VALUES ('pg_database_size_stats'), ('analysis_findings')) t(name);
                """);
            Assert.True(result.code == 0, result.output);
        }

        public void Dispose()
        {
            Pg.Dispose();
            try { Directory.Delete(Root, recursive: true); } catch (IOException) { }
        }
    }

    private readonly StoreFixture _store;

    public DailyCompressedReadRunnerTests(StoreFixture store) => _store = store;

    private Task<OptionalRunResult> RunAsync(DateTime fromUtc, string table) =>
        OptionalTableRunner.RunAsync(
            _store.Pg.Builder!,
            new ExportOptions
            {
                Store = "store_a",
                FromUtc = fromUtc,
                ToUtc = fromUtc.AddHours(1),
                OutDir = Directory.CreateTempSubdirectory("darling-export-daily-compressed-out-").FullName,
                Tables = [],
                StateDir = Path.Combine(_store.Root, "state"),
            },
            [OptionalTables.TryGet(table)!], [], TextWriter.Null, CancellationToken.None, darlingSchemaVersion: 150);

    [Fact]
    public async Task A_daily_table_whose_lookback_chunk_is_compressed_is_still_exported()
    {
        if (_store.Pg.Builder is null) { return; }

        var result = await RunAsync(Midnight.AddHours(1), "pg_database_size_stats");

        Assert.Empty(result.Failed);
        var entry = Assert.Single(result.Entries);
        Assert.Equal("pg_database_size_stats", entry.Table);
        Assert.Equal(1, entry.RowCount); // the last complete collection cycle
    }

    [Fact]
    public async Task A_plain_window_table_over_a_compressed_chunk_still_fails_into_failed_optional()
    {
        if (_store.Pg.Builder is null) { return; }

        var result = await RunAsync(new DateTime(2026, 10, 1, 1, 0, 0, DateTimeKind.Utc), "analysis_findings");

        Assert.Empty(result.Entries);
        var failed = Assert.Single(result.Failed);
        Assert.Equal("analysis_findings", failed.Table);
        Assert.Contains("compressed", failed.Error, StringComparison.OrdinalIgnoreCase);
    }
}
