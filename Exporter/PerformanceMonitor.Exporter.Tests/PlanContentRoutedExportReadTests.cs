using System.Globalization;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Exporter;
using Xunit;

namespace PerformanceMonitor.Exporter.Tests;

/// <summary>
/// The plan_shape content read (#11516) against a real store in Docker, the container fixture the other store-read tests use. A store
/// in the routed layout reads each digest from the one place its stamp names, so a superseded copy in an older day partition and a
/// legacy copy behind a routed stamp are never read; a store without the routed layout reads <c>collect.query_plan_dim</c> as before.
/// With no Docker each test returns without asserting, like the other Docker-backed suites.
/// </summary>
[Trait("Category", "Slow")]
public sealed class PlanContentRoutedExportReadTests : IClassFixture<PlanContentRoutedExportReadTests.Stores>
{
    /// <summary>One container with a fully migrated store and a store that only has the legacy plan table.</summary>
    public sealed class Stores : IDisposable
    {
        private readonly GenericRawTableEquivalenceTests.GenericPgFixture pg = new();

        public NpgsqlConnectionStringBuilder? Routed { get; }

        public NpgsqlConnectionStringBuilder? Legacy { get; }

        public Stores()
        {
            if (pg.Builder is null) { return; }

            var created = pg.Psql("CREATE DATABASE routed_store; CREATE DATABASE legacy_store;");
            Assert.True(created.code == 0, created.output);

            var routed = new NpgsqlConnectionStringBuilder(pg.Builder.ConnectionString) { Database = "routed_store" };
            using (var connection = new NpgsqlConnection(routed.ConnectionString))
            {
                connection.Open();
                PgMigrations.MigrateAsync(connection).GetAwaiter().GetResult();
                Exec(connection, SeedRoutedSql);
            }

            var legacy = new NpgsqlConnectionStringBuilder(pg.Builder.ConnectionString) { Database = "legacy_store" };
            using (var connection = new NpgsqlConnection(legacy.ConnectionString))
            {
                connection.Open();
                Exec(connection, SeedLegacySql);
            }

            Routed = routed;
            Legacy = legacy;
        }

        public void Dispose() => pg.Dispose();
    }

    private static string Dg(int n) => $"decode('{n.ToString("x32", CultureInfo.InvariantCulture)}', 'hex')";

    private static byte[] Digest(int n) => Convert.FromHexString(n.ToString("x32", CultureInfo.InvariantCulture));

    private static void Exec(NpgsqlConnection connection, string sql)
    {
        using var command = new NpgsqlCommand(sql, connection);
        command.ExecuteNonQuery();
    }

    /* Digest 1: its stamp routes to 2026-03-10, which holds the current copy; 2026-03-09 holds a superseded copy.
       Digest 2: a NULL-routed stamp, so the legacy row is the content.
       Digest 3: its stamp routes to a day that holds no copy of it, and the legacy table still has a row that must not be read.
       Digest 4: no stamp and no row anywhere. */
    private static readonly string SeedRoutedSql =
        PlanContentPartitions.CreateDaySql(new DateOnly(2026, 3, 9)) +
        PlanContentPartitions.CreateDaySql(new DateOnly(2026, 3, 10)) +
        PlanContentPartitions.CreateDaySql(new DateOnly(2026, 3, 11)) +
        $@"INSERT INTO collect.query_plan_dim (digest, query_plan_xml, last_seen) VALUES
               ({Dg(2)}, 'legacy-2', timestamp '2026-03-10 00:00:00'),
               ({Dg(3)}, 'legacy-3', timestamp '2026-03-10 00:00:00');
           INSERT INTO collect.query_plan_dim_seen (digest, last_seen, content_day) VALUES
               ({Dg(1)}, timestamp '2026-03-10 00:00:00', DATE '2026-03-10'),
               ({Dg(2)}, timestamp '2026-03-10 00:00:00', NULL),
               ({Dg(3)}, timestamp '2026-03-10 00:00:00', DATE '2026-03-11')
           ON CONFLICT (digest) DO UPDATE SET content_day = EXCLUDED.content_day;
           INSERT INTO collect.plan_content (digest, query_plan_gz, day) VALUES
               ({Dg(1)}, decode('0a0a', 'hex'), DATE '2026-03-09'),
               ({Dg(1)}, decode('0b0b', 'hex'), DATE '2026-03-10');";

    private const string SeedLegacySql = @"
        CREATE SCHEMA collect;
        CREATE TABLE collect.query_plan_dim (digest bytea PRIMARY KEY, query_plan_xml text, query_plan_gz bytea, last_seen timestamp);
        CREATE TABLE collect.query_plan_dim_seen (digest bytea PRIMARY KEY, last_seen timestamp);
        INSERT INTO collect.query_plan_dim (digest, query_plan_xml) VALUES
            (decode('00000000000000000000000000000002', 'hex'), 'legacy-2');
        INSERT INTO collect.query_plan_dim (digest, query_plan_gz) VALUES
            (decode('00000000000000000000000000000001', 'hex'), decode('0b0b', 'hex'));";

    private readonly Stores _stores;

    public PlanContentRoutedExportReadTests(Stores stores) => _stores = stores;

    private static string Show(Dictionary<string, (string? Xml, byte[]? Gz)> content, int n)
    {
        if (!content.TryGetValue(DimensionContent.ToHexDigest(Digest(n)), out var found))
        {
            return "none";
        }

        return (found.Xml ?? "-") + "|" + (found.Gz is null ? "-" : Convert.ToHexString(found.Gz).ToLowerInvariant());
    }

    [Fact]
    public async Task ARoutedStore_ReadsEachDigestWhereItsStampRoutesIt()
    {
        if (_stores.Routed is null) { return; }
        var ct = TestContext.Current.CancellationToken;

        await using var connection = new NpgsqlConnection(_stores.Routed.ConnectionString);
        await connection.OpenAsync(ct);

        Assert.True(await DimensionTableExporter.HasRoutedPlanContentAsync(connection, ct));

        var content = await DimensionTableExporter.FetchPlanContentAsync(connection, [Digest(1), Digest(2), Digest(3), Digest(4)], ct);

        Assert.Equal("-|0b0b", Show(content, 1)); // the routed day's copy, not the superseded one
        Assert.Equal("legacy-2|-", Show(content, 2)); // a NULL-routed stamp reads the legacy row
        Assert.Equal("-|-", Show(content, 3)); // a routed day with no copy: no content, not the legacy row
        Assert.True(Show(content, 4) is "none" or "-|-"); // no stamp, no row: no content
    }

    [Fact]
    public async Task AStoreWithoutTheRoutedLayout_ReadsTheLegacyPlanTable()
    {
        if (_stores.Legacy is null) { return; }
        var ct = TestContext.Current.CancellationToken;

        await using var connection = new NpgsqlConnection(_stores.Legacy.ConnectionString);
        await connection.OpenAsync(ct);

        Assert.False(await DimensionTableExporter.HasRoutedPlanContentAsync(connection, ct));

        var content = await DimensionTableExporter.FetchPlanContentAsync(connection, [Digest(1), Digest(2), Digest(4)], ct);

        Assert.Equal("-|0b0b", Show(content, 1));
        Assert.Equal("legacy-2|-", Show(content, 2));
        Assert.Equal("none", Show(content, 4));
    }
}
