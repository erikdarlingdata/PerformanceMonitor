using Npgsql;
using Xunit;

namespace PerformanceMonitor.Exporter.Tests;

/// <summary>
/// Core `plan_shape` and `query_snapshots` share one key space (`plan_keys`/`feature_digests`), and the file contract
/// writes a key once. The core phase records its keys only after the optional phase and the uploads succeed, so
/// until then they sit in <see cref="PendingKeyRecorder"/>: `query_snapshots` in the same run must treat them as
/// already written. Runs the real `query_snapshots` read against a throwaway PostgreSQL (Docker); with no Docker each
/// test returns without asserting, like the other Docker-backed suites.
/// </summary>
[Trait("Category", "Slow")]
public sealed class QuerySnapshotsSharedPlanTests : IClassFixture<QuerySnapshotsSharedPlanTests.StoreFixture>
{
    private const string Plan = "<ShowPlanXML><StmtSimple QueryPlanHash=\"0xabc123\" /></ShowPlanXML>";
    private static readonly string[] Columns = ["collection_time", "server_name", "session_id"];

    /// <summary>One store with one query_snapshots row carrying a plan, built once for the class.</summary>
    public sealed class StoreFixture : IDisposable
    {
        public GenericRawTableEquivalenceTests.GenericPgFixture Pg { get; } = new();

        public StoreFixture()
        {
            if (Pg.Builder is null) { return; }
            var r = Pg.Psql(
                "CREATE SCHEMA IF NOT EXISTS collect;" +
                // The chunk guard reads the TimescaleDB catalog view, which a plain PostgreSQL lacks: an empty stand-in.
                "CREATE SCHEMA timescaledb_information;" +
                "CREATE VIEW timescaledb_information.chunks AS SELECT NULL::text AS chunk_name, NULL::boolean AS is_compressed, " +
                "NULL::text AS hypertable_schema, NULL::text AS hypertable_name, NULL::timestamp AS range_start, NULL::timestamp AS range_end WHERE false;" +
                "CREATE TABLE collect.query_snapshots (server_name text, collection_time timestamp, session_id int, query_plan text, live_query_plan text);" +
                $"INSERT INTO collect.query_snapshots VALUES ('srv1', '2026-10-22 11:30:00', 7, '{Plan}', NULL);");
            Assert.True(r.code == 0, r.output);
        }

        public void Dispose() => Pg.Dispose();
    }

    private readonly GenericRawTableEquivalenceTests.GenericPgFixture _pg;

    public QuerySnapshotsSharedPlanTests(StoreFixture store) => _pg = store.Pg;

    private static ExportOptions Options(string store, string root) => ExportOptions.Validate(
        store, "2026-10-22T11:00:00Z", "2026-10-22T12:00:00Z", Path.Combine(root, "out"), null,
        "127.0.0.1", 5641, "darling", "darling", null, 600, false, false, new DateTime(2026, 10, 22, 15, 0, 0, DateTimeKind.Utc),
        stateDir: Path.Combine(root, "state"), alsoCsv: "query_snapshots");

    private async Task<QuerySnapshotsExportResult> RunAsync(string store)
    {
        var root = Path.Combine(Path.GetTempPath(), "qs-shared-" + Guid.NewGuid().ToString("N"));
        try
        {
            return await QuerySnapshotsExporter.ExportAsync(_pg.Builder!, Options(store, root), Columns, CancellationToken.None);
        }
        finally
        {
            try { Directory.Delete(root, recursive: true); } catch (IOException) { }
        }
    }

    private static string DigestOfPlan() => DimensionContent.ToHexDigest(QuerySnapshotsExporter.DarlingDigest(Plan));

    [Fact]
    public async Task A_plan_with_no_pending_core_key_is_written_with_its_features()
    {
        if (_pg.Builder is null) { return; }

        var result = await RunAsync("shared_none");

        Assert.Equal(1, result.FactRowCount);
        Assert.Equal(1, result.PlanRowCount);
        Assert.Equal([("srv1", "0xABC123")], result.NewPlanKeys!.Select(k => (k.ServerName, k.QueryPlanHash)));
        Assert.Single(result.NewFeatureDigests!);
    }

    [Fact]
    public async Task A_plan_key_the_core_phase_wrote_and_has_not_recorded_yet_is_not_written_again()
    {
        if (_pg.Builder is null) { return; }
        const string store = "shared_key";
        PendingKeyRecorder.PendingPlanKeys[store] = [("srv1", "0xABC123")];
        PendingKeyRecorder.AddPendingFeatureDigests(store, [(DigestOfPlan(), PlanFeatureExtractor.FeatureVersion)]);
        try
        {
            var result = await RunAsync(store);

            Assert.Equal(1, result.FactRowCount);   // the fact row is still exported
            Assert.Equal(0, result.PlanRowCount);   // the plan was written by the core phase
            Assert.Equal(0, result.FeatureRowCount);
            Assert.Empty(result.NewPlanKeys!);
            Assert.Empty(result.NewFeatureDigests!);
        }
        finally
        {
            PendingKeyRecorder.PendingPlanKeys.Remove(store);
            PendingKeyRecorder.PendingFeatureDigests.Remove(store);
        }
    }

    [Fact]
    public async Task A_feature_digest_the_core_phase_parsed_is_not_parsed_again_but_the_new_plan_key_is_written()
    {
        if (_pg.Builder is null) { return; }
        const string store = "shared_digest";
        PendingKeyRecorder.AddPendingFeatureDigests(store, [(DigestOfPlan(), PlanFeatureExtractor.FeatureVersion)]);
        try
        {
            var result = await RunAsync(store);

            Assert.Equal(1, result.PlanRowCount);
            Assert.Equal(0, result.FeatureRowCount);
            Assert.Empty(result.NewFeatureDigests!);
        }
        finally
        {
            PendingKeyRecorder.PendingFeatureDigests.Remove(store);
        }
    }

    [Fact]
    public async Task A_pending_key_of_another_store_does_not_hide_the_plan()
    {
        if (_pg.Builder is null) { return; }
        PendingKeyRecorder.PendingPlanKeys["shared_other_a"] = [("srv1", "0xABC123")];
        try
        {
            Assert.Equal(1, (await RunAsync("shared_other_b")).PlanRowCount);
        }
        finally
        {
            PendingKeyRecorder.PendingPlanKeys.Remove("shared_other_a");
        }
    }
}
