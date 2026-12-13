using System.Globalization;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Exporter;
using Xunit;

namespace PerformanceMonitor.Exporter.Tests;

/// <summary>
/// The plan_shape content read (#11516) against a real store in Docker, the container fixture the other store-read tests use. A store
/// in the routed layout reads each digest from the one place its stamp names, so a superseded copy in an older day partition and a
/// legacy copy behind a routed stamp are never read; a store without the routed layout reads <c>collect.query_plan_dim</c> as before.
/// A digest with no content is absent from the result, as it is in the legacy read, and a login that cannot read the routed tables is
/// refused with an error rather than served the legacy table. With no Docker each test returns without asserting, like the other
/// Docker-backed suites.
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

        /// <summary>The server's superuser connection when the tests use DARLING_TEST_PG instead of a Docker container, else null.</summary>
        private readonly NpgsqlConnectionStringBuilder? shared;

        private readonly string routedName = "routed_store_" + Guid.NewGuid().ToString("N")[..8];

        private readonly string legacyName = "legacy_store_" + Guid.NewGuid().ToString("N")[..8];

        public Stores()
        {
            // Without Docker, the PostgreSQL server DARLING_TEST_PG names is used (#11571), so the class asserts where Docker is missing.
            var env = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
            if (pg.Builder is null && !string.IsNullOrWhiteSpace(env))
            {
                shared = new NpgsqlConnectionStringBuilder(env) { Pooling = false };
            }

            var admin = pg.Builder ?? shared;
            if (admin is null) { return; }

            if (shared is not null)
            {
                using var connection = new NpgsqlConnection(shared.ConnectionString);
                connection.Open();
                Exec(connection, $"CREATE DATABASE {routedName}");
                Exec(connection, $"CREATE DATABASE {legacyName}");
            }
            else
            {
                var created = pg.Psql($"CREATE DATABASE {routedName}; CREATE DATABASE {legacyName};");
                Assert.True(created.code == 0, created.output);
            }

            var routed = new NpgsqlConnectionStringBuilder(admin.ConnectionString) { Database = routedName };
            using (var connection = new NpgsqlConnection(routed.ConnectionString))
            {
                connection.Open();
                PgMigrations.MigrateAsync(connection).GetAwaiter().GetResult();
                Exec(connection, SeedRoutedSql);
            }

            var legacy = new NpgsqlConnectionStringBuilder(admin.ConnectionString) { Database = legacyName };
            using (var connection = new NpgsqlConnection(legacy.ConnectionString))
            {
                connection.Open();
                Exec(connection, SeedLegacySql);
            }

            Routed = routed;
            Legacy = legacy;
        }

        public void Dispose()
        {
            if (shared is not null)
            {
                using var connection = new NpgsqlConnection(shared.ConnectionString);
                connection.Open();
                Exec(connection, $"DROP DATABASE IF EXISTS {routedName} WITH (FORCE)");
                Exec(connection, $"DROP DATABASE IF EXISTS {legacyName} WITH (FORCE)");
            }

            pg.Dispose();
        }
    }

    private static string Dg(int n) => $"decode('{n.ToString("x32", CultureInfo.InvariantCulture)}', 'hex')";

    private static byte[] Digest(int n) => Convert.FromHexString(n.ToString("x32", CultureInfo.InvariantCulture));

    private static void Exec(NpgsqlConnection connection, string sql)
    {
        using var command = new NpgsqlCommand(sql, connection);
        command.ExecuteNonQuery();
    }

    /// <summary>The day that has no partition of its own, so its rows sit in the DEFAULT partition.</summary>
    private static readonly DateOnly DefaultPartitionDay = new(2090, 6, 1);

    /* Digest 1: its stamp routes to 2026-03-10, which holds the current copy; 2026-03-09 holds a superseded copy.
       Digest 2: a NULL-routed stamp, so the legacy row is the content.
       Digest 3: its stamp routes to a day that holds no copy of it, and the legacy table still has a row that must not be read.
       Digest 4: no stamp and no row anywhere.
       Digest 5: a NULL-routed stamp and no legacy row, the state after the legacy table is truncated.
       Digest 6: a routed stamp whose content is in both the legacy table and its day partition, the state after the drain and before the truncate.
       Digest 7: a routed stamp whose day has no partition of its own, so the row is in the DEFAULT partition.
       Digest 8: no stamp and no row anywhere. */
    private static readonly string SeedRoutedSql =
        PlanContentPartitions.CreateDaySql(new DateOnly(2026, 3, 9)) +
        PlanContentPartitions.CreateDaySql(new DateOnly(2026, 3, 10)) +
        PlanContentPartitions.CreateDaySql(new DateOnly(2026, 3, 11)) +
        PlanContentPartitions.CreateDefaultSql +
        $@"INSERT INTO collect.query_plan_dim (digest, query_plan_xml, last_seen) VALUES
               ({Dg(2)}, 'legacy-2', timestamp '2026-03-10 00:00:00'),
               ({Dg(3)}, 'legacy-3', timestamp '2026-03-10 00:00:00'),
               ({Dg(6)}, 'legacy-6', timestamp '2026-03-10 00:00:00');
           INSERT INTO collect.query_plan_dim_seen (digest, last_seen, content_day) VALUES
               ({Dg(1)}, timestamp '2026-03-10 00:00:00', DATE '2026-03-10'),
               ({Dg(2)}, timestamp '2026-03-10 00:00:00', NULL),
               ({Dg(3)}, timestamp '2026-03-10 00:00:00', DATE '2026-03-11'),
               ({Dg(5)}, timestamp '2026-03-10 00:00:00', NULL),
               ({Dg(6)}, timestamp '2026-03-10 00:00:00', DATE '2026-03-10'),
               ({Dg(7)}, timestamp '2026-03-10 00:00:00', DATE '{DefaultPartitionDay:yyyy-MM-dd}')
           ON CONFLICT (digest) DO UPDATE SET content_day = EXCLUDED.content_day;
           INSERT INTO collect.plan_content (digest, query_plan_gz, day) VALUES
               ({Dg(1)}, decode('0a0a', 'hex'), DATE '2026-03-09'),
               ({Dg(1)}, decode('0b0b', 'hex'), DATE '2026-03-10'),
               ({Dg(6)}, decode('0c0c', 'hex'), DATE '2026-03-10'),
               ({Dg(7)}, decode('0d0d', 'hex'), DATE '{DefaultPartitionDay:yyyy-MM-dd}');";

    private const string SeedLegacySql = @"
        CREATE SCHEMA collect;
        CREATE TABLE collect.query_plan_dim (digest bytea PRIMARY KEY, query_plan_xml text, query_plan_gz bytea, last_seen timestamp);
        CREATE TABLE collect.query_plan_dim_seen (digest bytea PRIMARY KEY, last_seen timestamp);
        INSERT INTO collect.query_plan_dim (digest, query_plan_xml) VALUES
            (decode('00000000000000000000000000000002', 'hex'), 'legacy-2');
        INSERT INTO collect.query_plan_dim (digest, query_plan_gz) VALUES
            (decode('00000000000000000000000000000001', 'hex'), decode('0b0b', 'hex'));";

    private static readonly List<byte[]> AllRoutedDigests = [.. Enumerable.Range(1, 8).Select(Digest)];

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

    private async Task<NpgsqlConnection> OpenRoutedAsync(CancellationToken ct)
    {
        var connection = new NpgsqlConnection(_stores.Routed!.ConnectionString);
        await connection.OpenAsync(ct);
        return connection;
    }

    /// <summary>The digests (by their last byte) the routed batch statement returns a row for, one entry per row.</summary>
    private static async Task<List<int>> RawRoutedRowsAsync(NpgsqlConnection connection, List<byte[]> digests, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(SqlBuilder.PlanDimRoutedBatchSql, connection);
        command.Parameters.Add(new NpgsqlParameter("digests", NpgsqlDbType.Array | NpgsqlDbType.Bytea) { Value = digests });

        var rows = new List<int>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(((byte[])reader.GetValue(0))[^1]);
        }

        rows.Sort();
        return rows;
    }

    [Fact]
    public async Task ARoutedStore_ReadsEachDigestWhereItsStampRoutesIt()
    {
        if (_stores.Routed is null) { return; }
        var ct = TestContext.Current.CancellationToken;

        await using var connection = await OpenRoutedAsync(ct);

        Assert.True(await DimensionTableExporter.HasRoutedPlanContentAsync(connection, ct));

        var content = await DimensionTableExporter.FetchPlanContentAsync(connection, [Digest(1), Digest(2), Digest(3), Digest(4)], ct);

        Assert.Equal("-|0b0b", Show(content, 1)); // the routed day's copy, not the superseded one
        Assert.Equal("legacy-2|-", Show(content, 2)); // a NULL-routed stamp reads the legacy row
        Assert.Equal("none", Show(content, 3)); // a routed day with no copy: no content, not the legacy row
        Assert.Equal("none", Show(content, 4)); // no stamp, no row: no content
    }

    [Fact]
    public async Task ARoutedStore_ReturnsOneRowPerDigestThatHasContent_AndNoneForTheRest()
    {
        if (_stores.Routed is null) { return; }
        var ct = TestContext.Current.CancellationToken;

        await using var connection = await OpenRoutedAsync(ct);

        var rows = await RawRoutedRowsAsync(connection, AllRoutedDigests, ct);

        // Digests 1, 2, 6 and 7 have content, once each. 3, 4, 5 and 8 have none and so have no row, which is what the legacy read returns
        // and what the manifest's content rows fetched counts.
        Assert.Equal(new List<int> { 1, 2, 6, 7 }, rows);
    }

    [Fact]
    public async Task ARoutedStore_ANullRoutedStampWithNoLegacyRow_HasNoContent()
    {
        if (_stores.Routed is null) { return; }
        var ct = TestContext.Current.CancellationToken;

        await using var connection = await OpenRoutedAsync(ct);

        var content = await DimensionTableExporter.FetchPlanContentAsync(connection, [Digest(5)], ct);

        Assert.Equal("none", Show(content, 5));
        Assert.Empty(content);
    }

    [Fact]
    public async Task ARoutedStore_AStampWhoseContentIsInBothTables_ReadsThePartitionCopyOnce()
    {
        if (_stores.Routed is null) { return; }
        var ct = TestContext.Current.CancellationToken;

        await using var connection = await OpenRoutedAsync(ct);

        var content = await DimensionTableExporter.FetchPlanContentAsync(connection, [Digest(6)], ct);
        var rows = await RawRoutedRowsAsync(connection, [Digest(6)], ct);

        Assert.Equal("-|0c0c", Show(content, 6)); // the partition's copy, not the legacy 'legacy-6'
        Assert.Equal(new List<int> { 6 }, rows);
    }

    [Fact]
    public async Task ARoutedStore_ADayWithoutItsOwnPartition_ReadsTheRowFromTheDefaultPartition()
    {
        if (_stores.Routed is null) { return; }
        var ct = TestContext.Current.CancellationToken;

        await using var connection = await OpenRoutedAsync(ct);

        // The seed puts the row in the DEFAULT partition because no partition covers the day.
        await using (var inDefault = new NpgsqlCommand($"SELECT count(*) FROM collect.{PlanContentPartitions.DefaultPartitionName} WHERE digest = {Dg(7)}", connection))
        {
            Assert.Equal(1L, (long)(await inDefault.ExecuteScalarAsync(ct))!);
        }

        var content = await DimensionTableExporter.FetchPlanContentAsync(connection, [Digest(7)], ct);

        Assert.Equal("-|0d0d", Show(content, 7));
    }

    [Fact]
    public async Task ARoutedStore_TheExportersContentIsTheContentTheStoresRoutedReadReturns()
    {
        if (_stores.Routed is null) { return; }
        var ct = TestContext.Current.CancellationToken;

        await using var connection = await OpenRoutedAsync(ct);

        var exported = await DimensionTableExporter.FetchPlanContentAsync(connection, AllRoutedDigests, ct);

        // The store's own routed read (PayloadDimensions.RoutedPlanContentLateral) over the same digests. It returns a row for every
        // digest (its content join is a LEFT JOIN), so a digest with no content shows NULL content and is left out of the map.
        var stored = new Dictionary<string, (string?, byte[]?)>();
        var sql = "SELECT u.digest, c.query_plan_xml, c.query_plan_gz FROM unnest(@digests) AS u(digest)"
            + PayloadDimensions.RoutedPlanContentLateral("s", "u.digest");
        await using (var command = new NpgsqlCommand(sql, connection))
        {
            command.Parameters.Add(new NpgsqlParameter("digests", NpgsqlDbType.Array | NpgsqlDbType.Bytea) { Value = AllRoutedDigests });
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                var xml = reader.IsDBNull(1) ? null : reader.GetString(1);
                var gz = reader.IsDBNull(2) ? null : (byte[])reader.GetValue(2);
                if (xml is not null || gz is not null)
                {
                    stored[DimensionContent.ToHexDigest((byte[])reader.GetValue(0))] = (xml, gz);
                }
            }
        }

        Assert.NotEmpty(stored);
        Assert.Equal(Describe(stored), Describe(exported));
    }

    private static List<string> Describe(Dictionary<string, (string? Xml, byte[]? Gz)> content) =>
        [.. content
            .Select(pair => pair.Key + "=" + (pair.Value.Xml ?? "-") + "|" + (pair.Value.Gz is null ? "-" : Convert.ToHexString(pair.Value.Gz).ToLowerInvariant()))
            .OrderBy(line => line, StringComparer.Ordinal)];

    /// <summary>
    /// Runs <paramref name="body"/> on a connection of a new non-superuser login that holds SELECT on the legacy plan table (and on the
    /// tables named in <paramref name="grantedTables"/>) and USAGE on the collect schema, then drops the login.
    /// </summary>
    private Task WithLoginAsync(string[] grantedTables, Func<NpgsqlConnection, Task> body, CancellationToken ct) =>
        WithGrantsAsync(role => grantedTables.Length == 0 ? "" : $"GRANT SELECT ON {string.Join(", ", grantedTables)} TO {role};", body, ct);

    /// <summary>
    /// Runs <paramref name="body"/> on a connection of a new non-superuser login with USAGE on the collect schema, table-level SELECT on
    /// the legacy plan table, and the grants <paramref name="grantSql"/> returns for the login (a column-level grant, for one).
    /// </summary>
    private async Task WithGrantsAsync(Func<string, string> grantSql, Func<NpgsqlConnection, Task> body, CancellationToken ct)
    {
        var role = "export_login_" + Guid.NewGuid().ToString("N")[..10];
        await using var admin = await OpenRoutedAsync(ct);
        await using (var create = new NpgsqlCommand(
            $"CREATE ROLE {role} LOGIN NOSUPERUSER PASSWORD 'pw'; GRANT USAGE ON SCHEMA collect TO {role}; GRANT SELECT ON collect.query_plan_dim TO {role}; {grantSql(role)}", admin))
        {
            await create.ExecuteNonQueryAsync(ct);
        }

        try
        {
            var login = new NpgsqlConnectionStringBuilder(_stores.Routed!.ConnectionString) { Username = role, Password = "pw", Pooling = false };
            await using var connection = new NpgsqlConnection(login.ConnectionString);
            await connection.OpenAsync(ct);
            await body(connection);
        }
        finally
        {
            await using var drop = new NpgsqlCommand($"DROP OWNED BY {role}; DROP ROLE {role};", admin);
            await drop.ExecuteNonQueryAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task ARoutedStore_ALoginWithoutSelectOnTheRoutedTables_FailsTheFetchNamingBoth_AndNeverReadsTheLegacyTable()
    {
        if (_stores.Routed is null) { return; }
        var ct = TestContext.Current.CancellationToken;

        // The login can read collect.query_plan_dim, so a fall back to the legacy read would return 'legacy-2' for digest 2.
        await WithLoginAsync([], async connection =>
        {
            var error = await Assert.ThrowsAsync<InvalidOperationException>(
                () => DimensionTableExporter.FetchPlanContentAsync(connection, [Digest(2)], ct));

            Assert.Contains("collect.query_plan_dim_seen", error.Message);
            Assert.Contains("collect.plan_content", error.Message);
        }, ct);
    }

    [Fact]
    public async Task ARoutedStore_ALoginMissingSelectOnOneRoutedTable_FailsTheFetch()
    {
        if (_stores.Routed is null) { return; }
        var ct = TestContext.Current.CancellationToken;

        await WithLoginAsync(["collect.query_plan_dim_seen"], async connection =>
        {
            var error = await Assert.ThrowsAsync<InvalidOperationException>(
                () => DimensionTableExporter.FetchPlanContentAsync(connection, [Digest(1)], ct));

            Assert.Contains("collect.plan_content", error.Message);
            Assert.DoesNotContain("collect.query_plan_dim_seen", error.Message); // only the table that is missing is named
        }, ct);
    }

    [Fact]
    public async Task ARoutedStore_ALoginWithSelectOnBothRoutedTables_ReadsTheContent()
    {
        if (_stores.Routed is null) { return; }
        var ct = TestContext.Current.CancellationToken;

        await WithLoginAsync(["collect.query_plan_dim_seen", "collect.plan_content"], async connection =>
        {
            var content = await DimensionTableExporter.FetchPlanContentAsync(connection, [Digest(1), Digest(2)], ct);

            Assert.Equal("-|0b0b", Show(content, 1));
            Assert.Equal("legacy-2|-", Show(content, 2));
        }, ct);
    }

    private const string SeenColumns = "digest, content_day";

    private const string ContentColumns = "digest, day, query_plan_xml, query_plan_gz";

    [Fact]
    public async Task ARoutedStore_ALoginWithColumnGrantsOnExactlyTheColumnsTheReadUses_ReadsTheContent()
    {
        if (_stores.Routed is null) { return; }
        var ct = TestContext.Current.CancellationToken;

        // #11571: no table-level SELECT on either routed table, only the columns the routed read touches.
        await WithGrantsAsync(role =>
            $"GRANT SELECT ({SeenColumns}) ON collect.query_plan_dim_seen TO {role}; GRANT SELECT ({ContentColumns}) ON collect.plan_content TO {role};",
            async connection =>
        {
            var content = await DimensionTableExporter.FetchPlanContentAsync(connection, [Digest(1), Digest(2)], ct);

            Assert.Equal("-|0b0b", Show(content, 1));
            Assert.Equal("legacy-2|-", Show(content, 2));
        }, ct);
    }

    [Theory]
    [InlineData("collect.query_plan_dim_seen", "content_day")]
    [InlineData("collect.query_plan_dim_seen", "digest")]
    [InlineData("collect.plan_content", "digest")]
    [InlineData("collect.plan_content", "day")]
    [InlineData("collect.plan_content", "query_plan_xml")]
    [InlineData("collect.plan_content", "query_plan_gz")]
    public async Task ARoutedStore_ALoginMissingOneColumnTheReadUses_FailsTheFetchNamingThatTable(string table, string missingColumn)
    {
        if (_stores.Routed is null) { return; }
        var ct = TestContext.Current.CancellationToken;

        string Columns(string name, string all) =>
            name != table ? all : string.Join(", ", all.Split(", ").Where(column => column != missingColumn));

        await WithGrantsAsync(role =>
            $"GRANT SELECT ({Columns("collect.query_plan_dim_seen", SeenColumns)}) ON collect.query_plan_dim_seen TO {role}; " +
            $"GRANT SELECT ({Columns("collect.plan_content", ContentColumns)}) ON collect.plan_content TO {role};",
            async connection =>
        {
            var error = await Assert.ThrowsAsync<InvalidOperationException>(
                () => DimensionTableExporter.FetchPlanContentAsync(connection, [Digest(1)], ct));

            Assert.Contains(table, error.Message);
            var other = table == "collect.plan_content" ? "collect.query_plan_dim_seen" : "collect.plan_content";
            Assert.DoesNotContain(other, error.Message);
        }, ct);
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
