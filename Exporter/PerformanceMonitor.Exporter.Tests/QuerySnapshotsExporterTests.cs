using System.Security.Cryptography;
using System.Text;
using PerformanceMonitor.Exporter;
using DuckDB.NET.Data;
using Xunit;

namespace PerformanceMonitor.Exporter.Tests;

/// <summary>
/// Unit tests for lane O5's query_snapshots exporter (docs/optional-tables.md §7, roadmap item 7 group 7b).
/// </summary>
public class QuerySnapshotsExporterTests
{
    /// <summary>
    /// Darling's own digest recipe (PayloadDimensions.Digest + PgCollectorRowWriter.StripEmbeddedNuls),
    /// copied here as an independent oracle: SHA-256 of the UTF-8 bytes of the payload with embedded NULs
    /// stripped, and nothing else. If QuerySnapshotsExporter.DarlingDigest ever drifts from this, the
    /// coordinator's decision 2 (§7 digests) is broken and `query_snapshots` rows would no longer be
    /// comparable to a real `query_plan_dim.digest`.
    /// </summary>
    private static byte[] OracleDigest(string payload) =>
        SHA256.HashData(Encoding.UTF8.GetBytes(payload.Replace("\0", string.Empty)));

    [Fact]
    public void DarlingDigest_matches_the_oracle_recipe_for_plain_xml()
    {
        const string xml = "<ShowPlanXML><BatchSequence><Batch><Statements/></Batch></BatchSequence></ShowPlanXML>";

        var actual = QuerySnapshotsExporter.DarlingDigest(xml);
        var expected = OracleDigest(xml);

        Assert.Equal(expected, actual);
    }

    [Fact]
    public void DarlingDigest_strips_embedded_nuls_before_hashing()
    {
        var withNuls = "<ShowPlanXML>\0\0plan\0</ShowPlanXML>";
        var withoutNuls = "<ShowPlanXML>plan</ShowPlanXML>";

        var actual = QuerySnapshotsExporter.DarlingDigest(withNuls);
        var expected = OracleDigest(withoutNuls);

        Assert.Equal(expected, actual);
        // And it must NOT equal a naive hash of the un-stripped bytes -- proves stripping actually ran.
        Assert.NotEqual(SHA256.HashData(Encoding.UTF8.GetBytes(withNuls)), actual);
    }

    [Theory]
    [InlineData("<ShowPlanXML><Param>a\u0001b</Param><StmtSimple QueryPlanHash=\"0xabc123\" /></ShowPlanXML>")]
    [InlineData("<ShowPlanXML><Param>a\0b</Param><StmtSimple QueryPlanHash=\"0xabc123\" /></ShowPlanXML>")]
    [InlineData("<ShowPlanXML><Param>a\u001fb</Param><StmtSimple QueryPlanHash=\"0xabc123\" /></ShowPlanXML>")]
    public void ExtractQueryPlanHash_keeps_the_key_when_the_plan_carries_control_characters(string xml)
    {
        Assert.Equal("0xABC123", QuerySnapshotsExporter.ExtractQueryPlanHash(xml));
    }

    [Fact]
    public void ExtractQueryPlanHash_is_still_null_for_xml_that_is_not_well_formed()
    {
        Assert.Null(QuerySnapshotsExporter.ExtractQueryPlanHash("<ShowPlanXML><StmtSimple QueryPlanHash=\"0xabc123\""));
        Assert.Null(QuerySnapshotsExporter.ExtractQueryPlanHash("<ShowPlanXML><StmtSimple /></ShowPlanXML>"));
    }

    [Fact]
    public void Plan_shape_first_seen_and_last_seen_are_the_min_and_max_collection_time_per_key_and_the_part_is_sorted_by_key()
    {
        var t = new DateTime(2026, 9, 26, 8, 0, 0, DateTimeKind.Unspecified);
        var ranges = new QuerySnapshotsExporter.PlanSeenRanges();
        // Rows arrive out of order, for two keys, one of them on a NULL server.
        ranges.Track(("srv_b", "0xBBB"), t.AddMinutes(30));
        ranges.Track((null, "0xAAA"), t.AddMinutes(10));
        ranges.Track(("srv_b", "0xBBB"), t.AddMinutes(5));
        ranges.Track(("srv_b", "0xBBB"), t.AddMinutes(50));
        ranges.Track((null, "0xAAA"), t.AddMinutes(10));

        var dir = Directory.CreateTempSubdirectory("darling-export-qsnap-").FullName;
        var output = Path.Combine(dir, "plan_shape.parquet");
        try
        {
            using (var writer = new ChunkedParquetWriter(Path.Combine(dir, "t.duckdb"), "plan_shape", [
                new("server_name", "VARCHAR"), new("query_plan_hash", "VARCHAR"),
                new("first_seen", "TIMESTAMP"), new("last_seen", "TIMESTAMP"), new("plan_xml", "VARCHAR")]))
            {
                // Written in arrival order, with the first row's time as first_seen and last_seen.
                foreach (var (server, hash, time) in new (string?, string, DateTime)[] { ("srv_b", "0xBBB", t.AddMinutes(30)), (null, "0xAAA", t.AddMinutes(10)) })
                {
                    var row = writer.Appender.CreateRow();
                    if (server is null) row.AppendNullValue(); else row.AppendValue(server);
                    row.AppendValue(hash);
                    row.AppendValue(time);
                    row.AppendValue(time);
                    row.AppendValue("<plan/>");
                    row.EndRow();
                    writer.RowAppended();
                }

                QuerySnapshotsExporter.CompletePlanShape(writer, output, ranges);
            }

            using var connection = new DuckDBConnection("Data Source=:memory:");
            connection.Open();
            using var command = connection.CreateCommand();
            command.CommandText = $"SELECT server_name, query_plan_hash, first_seen, last_seen, plan_xml FROM read_parquet('{output}')";
            var rows = new List<(string?, string, DateTime, DateTime, string)>();
            using (var reader = command.ExecuteReader())
            {
                while (reader.Read())
                {
                    rows.Add((reader.IsDBNull(0) ? null : reader.GetString(0), reader.GetString(1), reader.GetDateTime(2), reader.GetDateTime(3), reader.GetString(4)));
                }
            }

            // Sorted by (server_name, hash), NULL server last.
            Assert.Equal(2, rows.Count);
            var nullServer = rows.Single(r => r.Item1 is null);
            var named = rows.Single(r => r.Item1 == "srv_b");
            Assert.Equal((t.AddMinutes(10), t.AddMinutes(10)), (nullServer.Item3, nullServer.Item4));
            Assert.Equal((t.AddMinutes(5), t.AddMinutes(50)), (named.Item3, named.Item4));
            Assert.Equal("<plan/>", named.Item5);
            Assert.Equal(["0xBBB", "0xAAA"], rows.Select(r => r.Item2).ToArray());
        }
        finally
        {
            Directory.Delete(dir, recursive: true);
        }
    }

    [Fact]
    public void DarlingDigest_is_stable_and_content_sensitive()
    {
        var a = QuerySnapshotsExporter.DarlingDigest("<ShowPlanXML>A</ShowPlanXML>");
        var aAgain = QuerySnapshotsExporter.DarlingDigest("<ShowPlanXML>A</ShowPlanXML>");
        var b = QuerySnapshotsExporter.DarlingDigest("<ShowPlanXML>B</ShowPlanXML>");

        Assert.Equal(a, aAgain);
        Assert.NotEqual(a, b);
    }

}
