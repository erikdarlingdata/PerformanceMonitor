/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10533: each listed ceilings consumer's links to the findings the store holds for it, on a live scratch store through the tool. A query
/// with a forced plan, an automatic tuning recommendation and a spill in the lookback gets all three, newest first, as the tool and
/// arguments that read each. A query with none, a finding whose Query Store text has no hash, one outside the lookback and a row that did
/// not run give no link. A links read that fails or times out lists the consumers with null links and a note. Links count in the
/// section's bytes and never change the order.
/// </summary>
[Collection("live-postgres")]
public sealed class HeadroomCeilingsLinksLiveTests
{
    private static readonly int BoxId = HeadroomCeilingsReadLiveTests.BoxId;
    private const string BoxServer = HeadroomCeilingsReadLiveTests.BoxServer;
    private static readonly DateTime AsOf = HeadroomCeilingsReadLiveTests.AsOf;

    /// <summary>The newest crossing-hour row of query 0x02 (Wednesday 11-25 14:30) is the spill.</summary>
    private static readonly DateTime SpillRow = new(2026, 11, 25, 14, 30, 0, DateTimeKind.Utc);

    private static async Task SeedAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await HeadroomCeilingsReadLiveTests.CpuAsync(c, ct, BoxId, BoxServer, 95);
        await HeadroomCeilingsReadLiveTests.ConsumersAsync(c, ct, HeadroomCeilingsReadLiveTests.CoveringScale);

        /* Query Store statements: 101 is 0x02, 102 is 0x01, 103 has no hash yet, 104 is a hash the section does not list. */
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.query_store_text (server_id, database_name, query_id, query_sql_text, query_hash, last_seen)
VALUES ($1, 'db', 101, 'SELECT 2', '0x02', $2), ($1, 'db', 102, 'SELECT 1', '0x01', $2), ($1, 'db', 103, 'SELECT 3', NULL, $2), ($1, 'db', 104, 'SELECT 7', '0x77', $2)",
            BoxId, DarlingMcpTestData.Naive(AsOf));

        /* Forced plans: 0x02's an hour before as_of, 0x01's a day before the lookback starts, and one each for 103 and 104. */
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.query_store_forced_plans (collection_id, collection_time, server_id, server_name, database_name, plan_id, query_id)
VALUES (1, $3::timestamp - interval '1 hour', $1, $2, 'db', 11, 101),
       (2, $3::timestamp - interval '22 days', $1, $2, 'db', 12, 102),
       (3, $3::timestamp - interval '1 hour', $1, $2, 'db', 13, 103),
       (4, $3::timestamp - interval '1 hour', $1, $2, 'db', 14, 104)",
            BoxId, BoxServer, DarlingMcpTestData.Naive(AsOf));

        /* An automatic tuning recommendation for 0x02 two hours before as_of, and a database state row with no query or recommendation. */
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.plan_correction (collection_id, collection_time, server_id, server_name, database_name, query_id, recommendation_name)
VALUES (1, $3::timestamp - interval '2 hours', $1, $2, 'db', 101, 'PR_101'), (2, $3::timestamp - interval '2 hours', $1, $2, 'db', NULL, NULL)",
            BoxId, BoxServer, DarlingMcpTestData.Naive(AsOf));

        /* 0x02 spilled on its newest crossing-hour row. 0x01 spilled on a row that ran nothing, which QUERY_SPILLS does not count. */
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"UPDATE collect.query_stats SET delta_spills = 8 WHERE server_id = $1 AND query_hash = '0x02' AND collection_time = $2",
            BoxId, DarlingMcpTestData.Naive(SpillRow));
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, delta_spills, sample_interval_seconds)
VALUES (987654321, $3::timestamp - interval '3 hours', $1, $2, 'db', '0x01', '0x0F', NULL, NULL, 0, 16, 3600)",
            BoxId, BoxServer, DarlingMcpTestData.Naive(AsOf));

        /* #11159: every row of the two listed queries stores a plan that asks for no index, so neither has a missing_index link and the
           links_note counts no query without a stored plan. */
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"UPDATE collect.query_stats SET query_plan_xml = $2 WHERE server_id = $1 AND query_hash IN ('0x01', '0x02')",
            BoxId, Plan());
    }

    /// <summary>A one-statement plan holding one missing-index group per request, each an equality column on its table plus an
    /// inequality and an included column, at its impact. No request gives a plan that asks for no index.</summary>
    internal static string Plan(params (string Table, double Impact)[] requests) =>
        "<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\" Version=\"1.564\" Build=\"16.0.4215.2\">"
        + "<BatchSequence><Batch><Statements>"
        + "<StmtSimple StatementText=\"SELECT * FROM dbo.t WHERE c = 1\" StatementId=\"1\" StatementCompId=\"1\" StatementType=\"SELECT\" "
        + "StatementSubTreeCost=\"5\" StatementOptmLevel=\"FULL\"><QueryPlan CachedPlanSize=\"16\" CompileTime=\"1\" CompileCPU=\"1\" CompileMemory=\"104\">"
        + (requests.Length == 0 ? "" : "<MissingIndexes>" + string.Concat(requests.Select(r =>
            "<MissingIndexGroup Impact=\"" + r.Impact.ToString(CultureInfo.InvariantCulture) + "\">"
            + "<MissingIndex Database=\"[db]\" Schema=\"[dbo]\" Table=\"[" + r.Table + "]\">"
            + "<ColumnGroup Usage=\"EQUALITY\"><Column Name=\"[" + r.Table + "_eq]\" ColumnId=\"1\"/></ColumnGroup>"
            + "<ColumnGroup Usage=\"INEQUALITY\"><Column Name=\"[" + r.Table + "_range]\" ColumnId=\"2\"/></ColumnGroup>"
            + "<ColumnGroup Usage=\"INCLUDE\"><Column Name=\"[" + r.Table + "_inc]\" ColumnId=\"3\"/></ColumnGroup>"
            + "</MissingIndex></MissingIndexGroup>")) + "</MissingIndexes>")
        + "<RelOp NodeId=\"0\" PhysicalOp=\"Table Scan\" LogicalOp=\"Table Scan\" EstimateRows=\"100\" EstimateIO=\"1\" EstimateCPU=\"0.1\" AvgRowSize=\"9\" "
        + "EstimatedTotalSubtreeCost=\"5\" TableCardinality=\"100\" Parallel=\"0\" EstimateRebinds=\"0\" EstimateRewinds=\"0\" EstimatedExecutionMode=\"Row\">"
        + "<OutputList/><TableScan Ordered=\"0\" ForcedIndex=\"0\" ForceScan=\"0\" NoExpandHint=\"0\" Storage=\"RowStore\"><DefinedValues/>"
        + "<Object Database=\"[db]\" Schema=\"[dbo]\" Table=\"[t]\" IndexKind=\"Heap\" Storage=\"RowStore\"/>"
        + "</TableScan></RelOp></QueryPlan></StmtSimple>"
        + "</Statements></Batch></BatchSequence></ShowPlanXML>";

    /// <summary>Stores <paramref name="xml"/> as gzip bytes in the plan dimension and points 0x01's row at <paramref name="at"/> to it, its
    /// own text column empty, as plans written since V54 are stored.</summary>
    private static async Task GzipPlanAsync(NpgsqlConnection c, CancellationToken ct, DateTime at, string xml)
    {
        var digest = PayloadDimensions.Digest(xml);
        await using (var dim = new NpgsqlCommand("INSERT INTO collect.query_plan_dim (digest, query_plan_gz, last_seen) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING", c))
        {
            dim.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Bytea, Value = digest });
            dim.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Bytea, Value = PayloadDimensions.CompressContent(xml) });
            dim.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, DarlingMcpTestData.Naive(at));
            await dim.ExecuteNonQueryAsync(ct);
        }

        await using var row = new NpgsqlCommand(
            "UPDATE collect.query_stats SET query_plan_xml = NULL, query_plan_digest = $3 WHERE server_id = $1 AND query_hash = '0x01' AND collection_time = $2", c);
        row.Parameters.AddWithValue(BoxId);
        row.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, DarlingMcpTestData.Naive(at));
        row.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Bytea, Value = digest });
        Assert.Equal(1, await row.ExecuteNonQueryAsync(ct));
    }

    private static List<JsonElement> Consumers(JsonElement ceilings) => ceilings.GetProperty("consumers").EnumerateArray().ToList();

    private static string Iso(DateTime utc) => DateTime.SpecifyKind(utc, DateTimeKind.Utc).ToString("o", CultureInfo.InvariantCulture);

    /// <summary>Whether any object under <paramref name="node"/> carries query_id <paramref name="queryId"/>.</summary>
    private static bool HoldsQueryId(JsonElement node, long queryId) => node.ValueKind switch
    {
        JsonValueKind.Object => node.EnumerateObject().Any(p =>
            (p.Name == "query_id" && p.Value.ValueKind == JsonValueKind.Number && p.Value.GetInt64() == queryId) || HoldsQueryId(p.Value, queryId)),
        JsonValueKind.Array => node.EnumerateArray().Any(e => HoldsQueryId(e, queryId)),
        _ => false,
    };

    /// <summary>Whether any object under <paramref name="node"/> carries <paramref name="name"/> as a number above zero.</summary>
    private static bool HoldsPositive(JsonElement node, string name) => node.ValueKind switch
    {
        JsonValueKind.Object => node.EnumerateObject().Any(p =>
            (p.Name == name && p.Value.ValueKind == JsonValueKind.Number && p.Value.GetDouble() > 0) || HoldsPositive(p.Value, name)),
        JsonValueKind.Array => node.EnumerateArray().Any(e => HoldsPositive(e, name)),
        _ => false,
    };

    /// <summary>Calls the link's tool with exactly the link's args, through the tool's public entry point.</summary>
    private static Task<string> CallAsync(NpgsqlDataSource postgres, JsonElement link, CancellationToken ct)
    {
        var a = link.GetProperty("args");
        string? Text(string name) => a.TryGetProperty(name, out var v) ? v.GetString() : null;
        int Int(string name) => a.GetProperty(name).GetInt32();
        return link.GetProperty("tool").GetString() switch
        {
            "get_forced_plans" => DarlingMcpForcedPlanTools.GetForcedPlans(postgres, Text("server_name"), hours_back: Int("hours_back"), as_of: Text("as_of"),
                database_name: Text("database_name"), query_id: a.GetProperty("query_id").GetInt64(), cancellationToken: ct),
            "get_plan_corrections" => DarlingMcpPlanCorrectionTools.GetPlanCorrections(postgres, Text("server_name"), hours_back: Int("hours_back"),
                limit: a.TryGetProperty("limit", out var limit) ? limit.GetInt32() : 25, as_of: Text("as_of"), database_name: Text("database_name"),
                query_id: a.TryGetProperty("query_id", out var queryId) ? queryId.GetInt64() : null, cancellationToken: ct),
            "get_query_trend" => DarlingMcpTrendTools.GetQueryTrend(postgres, Text("query_hash")!, Text("database_name")!, Text("server_name"),
                hours_back: Int("hours_back"), as_of: Text("as_of"), cancellationToken: ct),
            "analyze_query_plan" => DarlingMcpPlanTools.AnalyzeQueryPlan(postgres, Text("query_hash")!, Text("server_name"), Text("database_name"), cancellationToken: ct),
            var other => throw new InvalidOperationException($"no tool {other}"),
        };
    }

    /// <summary>#11159: the ceilings section as a call without as_of gets it. That call's window ends at its own now, past every collected
    /// row, and its section reads with replay false, so the section is read here with replay false and the window ending at
    /// <paramref name="end"/> (AsOf when null), past every row the test seeds, on the projection the tool computes at AsOf.</summary>
    private static async Task<JsonElement> WithoutAsOfAsync(NpgsqlDataSource postgres, CancellationToken ct, DateTime? end = null)
    {
        var answer = await DarlingMcpHeadroomTools.ComputeProjectionAsync(postgres, BoxServer, 21, 28, 1.0, null, HeadroomCeilingsReadLiveTests.AsOfText, NameClash.StoredNameWins, ct);
        var computed = Assert.IsType<DarlingMcpHeadroomTools.HeadroomComputation>(answer.Computation);
        var section = await DarlingMcpHeadroomCeilings.ReadSectionAsync(
            postgres, BoxId, computed.Server.DisplayName, end ?? computed.WindowEnd, 21, 28, computed.Projection, DarlingMcpHeadroomCeilings.ReadSeconds, null, ct,
            computed.Read.EngineEdition, computed.Server.ServerName, cpuCounts: computed.Request.CpuCounts, replay: false);
        return JsonSerializer.SerializeToElement(section.Node, McpHelpers.JsonOptions);
    }

    private static JsonElement MissingIndexLink(JsonElement consumer) =>
        Assert.Single(consumer.GetProperty("links").EnumerateArray(), l => l.GetProperty("source").GetString() == "missing_index");

    /// <summary>Asserts <paramref name="link"/>'s table and column lists are the costliest entry of what analyze_query_plan returns when
    /// called with the link's own args, and that it shows <paramref name="requests"/> requests.</summary>
    private static async Task AssertMatchesTheToolAsync(NpgsqlDataSource postgres, JsonElement link, string table, int requests, CancellationToken ct)
    {
        var json = await CallAsync(postgres, link, ct);
        Assert.False(McpHelpers.IsErrorEnvelope(json), json);
        using var doc = JsonDocument.Parse(json);
        var shown = MissingIndexes(doc.RootElement).ToList();
        Assert.Equal(requests, shown.Count);
        var costliest = shown.OrderByDescending(m => m.GetProperty("impact").GetDouble()).First();
        Assert.Contains(table, costliest.GetProperty("table").GetString(), StringComparison.Ordinal);
        Assert.Equal(costliest.GetProperty("table").GetString(), link.GetProperty("table").GetString());
        foreach (var name in new[] { "equality_columns", "inequality_columns", "include_columns" })
        {
            Assert.NotEmpty(Texts(costliest.GetProperty(name)));
            Assert.Equal(Texts(costliest.GetProperty(name)), Texts(link.GetProperty(name)));
        }
    }

    /// <summary>The bot's r1 thread and review-bot's four should-fixes: on a store with two targets, every link of every source is a call its
    /// tool accepts, and the tool's answer holds the finding the link names. 0x01's force and recommendation sit 10 days back, inside the
    /// 21-day lookback but past the 168 hours get_forced_plans and get_plan_corrections accept, and 30 other open recommendations with higher
    /// scores are re-captured around it, more than the tool's default page of 25. Two query ids of 0x01 (other SET options) hold
    /// recommendations, and each gives its own link naming its query id (#10845). 0x02's spill 105.5 hours back is read through
    /// get_query_trend.</summary>
    [Fact]
    public async Task OnATwoTargetStore_EveryLinkIsACallItsToolAccepts_WhoseAnswerHoldsTheFinding()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await SeedAsync(c, ct);
            await DarlingMcpTestData.RegisterServerAsync(c, BoxId + 101, "second-target", ct);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.query_store_text (server_id, database_name, query_id, query_sql_text, query_hash, last_seen)
VALUES ($1, 'db', 105, 'SELECT 1 /* other SET options */', '0x01', $2)",
                BoxId, DarlingMcpTestData.Naive(AsOf));
            /* Query 102 (0x01): a force with its capture's marker row, 10 days before as_of, and the marker of 101's capture an hour before
               as_of, as the collector writes one with every capture. */
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.query_store_forced_plans (collection_id, collection_time, server_id, server_name, database_name, plan_id, query_id)
VALUES (5, $3::timestamp - interval '10 days', $1, $2, 'db', 15, 102), (6, $3::timestamp - interval '10 days', $1, $2, 'db', NULL, NULL),
       (7, $3::timestamp - interval '1 hour', $1, $2, 'db', NULL, NULL)",
                BoxId, BoxServer, DarlingMcpTestData.Naive(AsOf));
            /* Recommendations for 102 and 105 (score 1), and 30 others (score 90) re-captured at three captures up to the same instant. */
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.plan_correction (collection_id, collection_time, server_id, server_name, database_name, query_id, recommendation_name, score)
SELECT 100 + q, $3::timestamp - interval '10 days', $1, $2, 'db', q, 'PR_' || q, 1 FROM unnest(ARRAY[102, 105]) AS q
UNION ALL
SELECT 1000 + q * 10 + k, $3::timestamp - interval '10 days' - k * interval '15 minutes', $1, $2, 'db', q, 'PR_' || q, 90
FROM generate_series(201, 230) AS q CROSS JOIN generate_series(0, 2) AS k",
                BoxId, BoxServer, DarlingMcpTestData.Naive(AsOf));
        }, async (postgres, ct) =>
        {
            var ceilings = (await HeadroomCeilingsReadLiveTests.ProjectAsync(postgres, BoxServer, ct)).GetProperty("ceilings");
            Assert.Equal(JsonValueKind.Null, ceilings.GetProperty("links_note").ValueKind);
            var consumers = Consumers(ceilings);
            var small = Assert.Single(consumers, x => x.GetProperty("key").GetString() == "0x01");
            var smallLinks = small.GetProperty("links").EnumerateArray().ToList();
            Assert.Equal(new[] { "forced_plan", "plan_correction", "plan_correction" }, smallLinks.Select(l => l.GetProperty("source").GetString()).ToArray());
            Assert.Equal(new[] { 102L, 102L, 105L }, smallLinks.Select(l => l.GetProperty("args").GetProperty("query_id").GetInt64()).ToArray());
            var big = Assert.Single(consumers, x => x.GetProperty("key").GetString() == "0x02");
            var bigLinks = big.GetProperty("links").EnumerateArray().ToList();
            Assert.Equal(new[] { "forced_plan", "plan_correction", "spill" }, bigLinks.Select(l => l.GetProperty("source").GetString()).ToArray());

            foreach (var (link, queryId) in new[] { (smallLinks[0], 102L), (smallLinks[1], 102L), (smallLinks[2], 105L), (bigLinks[0], 101L), (bigLinks[1], 101L) })
            {
                var json = await CallAsync(postgres, link, ct);
                using var doc = JsonDocument.Parse(json);
                Assert.False(doc.RootElement.TryGetProperty("error", out _), json);
                var holder = link.GetProperty("tool").GetString() == "get_plan_corrections" ? doc.RootElement.GetProperty("recommendations") : doc.RootElement;
                Assert.True(HoldsQueryId(holder, queryId), json);
            }

            var trendJson = await CallAsync(postgres, bigLinks[2], ct);
            using var trend = JsonDocument.Parse(trendJson);
            Assert.False(trend.RootElement.TryGetProperty("error", out _), trendJson);
            Assert.True(HoldsPositive(trend.RootElement, "spills"), trendJson);
        });
    }

    /// <summary>#10845: a database with more open recommendations in the hour than one budget-cut page holds, the consumer's row sorting
    /// last (80 others with a higher score at the same capture). The plan correction link's own args, called through the tool, return the
    /// consumer's row, since the link names its query id.</summary>
    [Fact]
    public async Task APlanCorrectionLinkInADatabaseWithMoreRecommendationsThanOnePageHolds_ReturnsTheConsumersRow()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await SeedAsync(c, ct);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"UPDATE collect.plan_correction SET score = 1 WHERE server_id = $1 AND query_id = 101",
                BoxId);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.plan_correction (collection_id, collection_time, server_id, server_name, database_name, query_id, recommendation_name, score, recommendation_state)
SELECT 5000 + q, $3::timestamp - interval '2 hours', $1, $2, 'db', q, 'PR_' || q, 90, 'Active'
FROM generate_series(301, 380) AS q",
                BoxId, BoxServer, DarlingMcpTestData.Naive(AsOf));
        }, async (postgres, ct) =>
        {
            var ceilings = (await HeadroomCeilingsReadLiveTests.ProjectAsync(postgres, BoxServer, ct)).GetProperty("ceilings");
            var big = Assert.Single(Consumers(ceilings), x => x.GetProperty("key").GetString() == "0x02");
            var link = Assert.Single(big.GetProperty("links").EnumerateArray(), l => l.GetProperty("source").GetString() == "plan_correction");

            var json = await CallAsync(postgres, link, ct);
            using var doc = JsonDocument.Parse(json);
            Assert.False(McpHelpers.IsErrorEnvelope(json), json);
            Assert.True(HoldsQueryId(doc.RootElement.GetProperty("recommendations"), 101), json);
        });
    }

    /// <summary>The bot's r1 coverage gap and review-bot's spill-tier finding: spills read raw query_stats only, and get_query_trend serves a
    /// window older than its raw boundary from the hourly tier, which carries no spills. On a store with rollups links_note names the spill
    /// reach once for the section, and a spill past it is not linked. A plain store gives no note (the first test).</summary>
    [Fact]
    public async Task AStoreWhoseRawQueryTierIsShorterThanTheLookback_NamesTheSpillReachInLinksNote()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(SeedAsync, async (postgres, ct) =>
        {
            var coverage = new RollupCoverage(
                new Dictionary<string, DateTime>(StringComparer.Ordinal),
                new Dictionary<string, DateTime>(StringComparer.Ordinal) { ["query_stats"] = DarlingMcpTestData.Naive(AsOf.AddDays(-4)) },
                RollupAvailability.All);
            DarlingMcpHeadroomCeilings.TestOnlyRollupsOf.Value = (_, _) => ValueTask.FromResult((RollupAvailability.All, coverage));
            try
            {
                var ceilings = (await HeadroomCeilingsReadLiveTests.ProjectAsync(postgres, BoxServer, ct)).GetProperty("ceilings");
                Assert.Equal("ceilings", ceilings.GetProperty("state").GetString());
                /* as_of is fixed in the past, more than four days before any clock this test runs on, so the trend's raw boundary is past
                   the section's end and the reach covers none of it. */
                var note = ceilings.GetProperty("links_note").GetString();
                Assert.StartsWith("Spill links reach back only to ", note);
                Assert.Matches(@"^Spill links reach back only to \d\d-\d\d \d\d:\d\d UTC, the oldest raw query statistics row", note);
                Assert.EndsWith(", the oldest raw query statistics row get_query_trend still shows a spill from on this store. That is at or after as_of, so no spill row is in reach at this as_of, and no spill in the section's 504 hours is linked. A consumer's empty links then means no forced plan or plan correction in the whole lookback.", note);
                Assert.DoesNotContain("the last 0", note, StringComparison.Ordinal);
                var big = Assert.Single(Consumers(ceilings), x => x.GetProperty("key").GetString() == "0x02");
                Assert.Equal(new[] { "forced_plan", "plan_correction" },
                    big.GetProperty("links").EnumerateArray().Select(l => l.GetProperty("source").GetString()).ToArray());
            }
            finally
            {
                DarlingMcpHeadroomCeilings.TestOnlyRollupsOf.Value = null;
            }
        });
    }

    /// <summary>#11073: a spill reach under an hour before as_of covers part of one hour, so the note says under an hour, not the last 0.</summary>
    [Fact]
    public void ASpillReachUnderAnHourBeforeAsOf_SaysUnderAnHour()
    {
        var end = new DateTime(2026, 11, 30, 0, 0, 0, DateTimeKind.Utc);
        var note = DarlingMcpHeadroomCeilings.SpillReachNote(end.AddMinutes(-20), end.AddDays(-21), end);

        Assert.NotNull(note);
        Assert.EndsWith(", so they cover under an hour of the section's 504 hours. A consumer's empty links then means no spill in that reach, and no forced plan or plan correction in the whole lookback.", note, StringComparison.Ordinal);
        Assert.DoesNotContain("the last 0", note, StringComparison.Ordinal);
    }

    /// <summary>#11073: a spill reach hours before as_of gives the whole hours it covers, floored.</summary>
    [Fact]
    public void ASpillReachHoursBeforeAsOf_GivesTheWholeHoursCovered()
    {
        var end = new DateTime(2026, 11, 30, 0, 0, 0, DateTimeKind.Utc);
        var note = DarlingMcpHeadroomCeilings.SpillReachNote(end.AddHours(-5).AddMinutes(-10), end.AddDays(-21), end);

        Assert.NotNull(note);
        Assert.EndsWith(", so they cover the last 5 of the section's 504 hours. A consumer's empty links then means no spill in that reach, and no forced plan or plan correction in the whole lookback.", note, StringComparison.Ordinal);
    }

    /// <summary>The spill reach on its own clock: the measured raw floor decides when the trend's raw boundary is older, the boundary
    /// decides when a paused purge kept raw rows past it, and a store with no rollups has no floor.</summary>
    [Fact]
    public void TheSpillReachIsTheLaterOfTheRawRowsAndTheTrendsRawBoundary()
    {
        var now = new DateTime(2026, 12, 1, 0, 0, 0, DateTimeKind.Utc);
        var start = now.AddDays(-21);
        RollupCoverage Raw(DateTime oldest) => new(
            new Dictionary<string, DateTime>(StringComparer.Ordinal),
            new Dictionary<string, DateTime>(StringComparer.Ordinal) { ["query_stats"] = DarlingMcpTestData.Naive(oldest) },
            RollupAvailability.All);
        var boundary = now - TimescaleSupport.RawRetentionSpan + DurationTrendRouting.RawTierMargin + TimeSpan.FromHours(1);

        Assert.Equal(now.AddHours(-30), DarlingHeadroomReader.SpillReachFloor(RollupAvailability.All, Raw(now.AddHours(-30)), start, now));
        Assert.Equal(boundary, DarlingHeadroomReader.SpillReachFloor(RollupAvailability.All, Raw(now.AddDays(-20)), start, now));
        Assert.Null(DarlingHeadroomReader.SpillReachFloor(RollupAvailability.None, Raw(now.AddHours(-30)), start, now));
        Assert.Equal(94, (int)(now - boundary).TotalHours);
    }

    [Fact]
    public async Task AListedQueryGetsItsFindingsNewestFirst_AndOneWithNoneGetsAnEmptyArray()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(SeedAsync, async (postgres, ct) =>
        {
            var ceilings = (await HeadroomCeilingsReadLiveTests.ProjectAsync(postgres, BoxServer, ct)).GetProperty("ceilings");
            Assert.Equal("ceilings", ceilings.GetProperty("state").GetString());
            Assert.Equal(JsonValueKind.Null, ceilings.GetProperty("links_note").ValueKind);
            var consumers = Consumers(ceilings);

            var big = Assert.Single(consumers, x => x.GetProperty("key").GetString() == "0x02");
            var links = big.GetProperty("links").EnumerateArray().ToList();
            Assert.Equal(new[] { "forced_plan", "plan_correction", "spill" }, links.Select(l => l.GetProperty("source").GetString()).ToArray());
            Assert.Equal(new[] { "get_forced_plans", "get_plan_corrections", "get_query_trend" }, links.Select(l => l.GetProperty("tool").GetString()).ToArray());
            Assert.Equal(0, big.GetProperty("links_left_off").GetInt32());

            var forced = links[0].GetProperty("args");
            Assert.Equal("db", forced.GetProperty("database_name").GetString());
            Assert.Equal(101, forced.GetProperty("query_id").GetInt64());
            /* The two capture reads end at the sighting itself, one hour back. */
            Assert.Equal(1, forced.GetProperty("hours_back").GetInt32());
            Assert.Equal(Iso(AsOf.AddHours(-1)), forced.GetProperty("as_of").GetString());
            var correction = links[1].GetProperty("args");
            Assert.Equal("db", correction.GetProperty("database_name").GetString());
            Assert.Equal(1, correction.GetProperty("hours_back").GetInt32());
            Assert.Equal(Iso(AsOf.AddHours(-2)), correction.GetProperty("as_of").GetString());
            Assert.Equal(101, correction.GetProperty("query_id").GetInt64());
            var spill = links[2].GetProperty("args");
            Assert.Equal("0x02", spill.GetProperty("query_hash").GetString());
            Assert.Equal("db", spill.GetProperty("database_name").GetString());
            /* 11-25 14:30 is 105.5 hours before as_of: 105 whole hours and one more, so a window that leaves its start out holds it. */
            Assert.Equal(106, spill.GetProperty("hours_back").GetInt32());
            /* The trend ends at the section's end, so an as_of replay reads the window the section read. */
            Assert.Equal(HeadroomCeilingsReadLiveTests.AsOfText, spill.GetProperty("as_of").GetString());
            /* Every link names its server, and the plan correction link reads the tool's default page of its query id. */
            Assert.All(links, l => Assert.Equal(BoxServer, l.GetProperty("args").GetProperty("server_name").GetString()));
            Assert.False(correction.TryGetProperty("limit", out _));

            var small = Assert.Single(consumers, x => x.GetProperty("key").GetString() == "0x01");
            Assert.Equal(0, small.GetProperty("links").GetArrayLength());
            Assert.Equal(0, small.GetProperty("links_left_off").GetInt32());
            foreach (var procedure in consumers.Where(x => x.GetProperty("kind").GetString() == "procedure"))
            {
                Assert.Equal(0, procedure.GetProperty("links").GetArrayLength());
            }
        });
    }

    /// <summary>#14238: a forced plan or recommendation older than the first compile of the stored statement is not linked to its hash.</summary>
    [Fact]
    public async Task AFindingOfAnEarlierStatement_IsNotLinkedToTheHashThatTookItsId()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await SeedAsync(c, ct);
            /* Query 102 gets the same two findings as 101. 101 was given to another statement after them, 102 long before. */
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.query_store_forced_plans (collection_id, collection_time, server_id, server_name, database_name, plan_id, query_id)
VALUES (5, $3::timestamp - interval '1 hour', $1, $2, 'db', 12, 102)",
                BoxId, BoxServer, DarlingMcpTestData.Naive(AsOf));
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.plan_correction (collection_id, collection_time, server_id, server_name, database_name, query_id, recommendation_name)
VALUES (3, $3::timestamp - interval '2 hours', $1, $2, 'db', 102, 'PR_102')",
                BoxId, BoxServer, DarlingMcpTestData.Naive(AsOf));
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"UPDATE collect.query_store_text
SET first_compiled = CASE query_id WHEN 101 THEN $2::timestamp - interval '30 minutes' ELSE $2::timestamp - interval '10 days' END
WHERE server_id = $1",
                BoxId, DarlingMcpTestData.Naive(AsOf));
        }, async (postgres, ct) =>
        {
            var consumers = Consumers((await HeadroomCeilingsReadLiveTests.ProjectAsync(postgres, BoxServer, ct)).GetProperty("ceilings"));
            string?[] Sources(string hash) => Assert.Single(consumers, x => x.GetProperty("key").GetString() == hash)
                .GetProperty("links").EnumerateArray().Select(l => l.GetProperty("source").GetString()).ToArray();

            Assert.Equal(["spill"], Sources("0x02"));
            Assert.Equal(["forced_plan", "plan_correction"], Sources("0x01"));
        });
    }

    /// <summary>#11026: the section's window end is as_of cut to the microsecond, so an as_of one tick past the hour gives the spill link
    /// the as_of on the hour, the instant the section read up to, and the same hours_back.</summary>
    [Fact]
    public async Task AnAsOfOneTickPastTheHour_GivesTheSpillLinkTheAsOfOnTheHour()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(SeedAsync, async (postgres, ct) =>
        {
            var ceilings = (await HeadroomCeilingsReadLiveTests.ProjectAsync(postgres, BoxServer, ct, Iso(AsOf.AddTicks(1)))).GetProperty("ceilings");
            Assert.Equal("ceilings", ceilings.GetProperty("state").GetString());
            var big = Assert.Single(Consumers(ceilings), x => x.GetProperty("key").GetString() == "0x02");
            var spill = Assert.Single(big.GetProperty("links").EnumerateArray(), l => l.GetProperty("source").GetString() == "spill").GetProperty("args");
            Assert.Equal(HeadroomCeilingsReadLiveTests.AsOfText, spill.GetProperty("as_of").GetString());
            Assert.Equal(106, spill.GetProperty("hours_back").GetInt32());
        });
    }

    [Fact]
    public async Task AFailedLinksReadListsTheConsumersWithNullLinksAndANote()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await SeedAsync(c, ct);
            await DarlingMcpTestData.ExecAsync(c, ct, "ALTER TABLE collect.plan_correction RENAME TO plan_correction_gone");
        }, async (postgres, ct) =>
        {
            var ceilings = (await HeadroomCeilingsReadLiveTests.ProjectAsync(postgres, BoxServer, ct)).GetProperty("ceilings");
            Assert.Equal("ceilings", ceilings.GetProperty("state").GetString());
            var consumers = Consumers(ceilings);
            Assert.Equal(4, consumers.Count);
            Assert.All(consumers, x =>
            {
                Assert.Equal(JsonValueKind.Null, x.GetProperty("links").ValueKind);
                Assert.Equal(JsonValueKind.Null, x.GetProperty("links_left_off").ValueKind);
            });
            Assert.Equal("The findings read failed (PostgresException), so links is null on every consumer. The consumers are complete.",
                ceilings.GetProperty("links_note").GetString());
        });
    }

    [Fact]
    public async Task ATimedOutLinksReadListsTheConsumersWithNullLinks_AndACancelPropagates()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(SeedAsync, async (postgres, ct) =>
        {
            var answer = await DarlingMcpHeadroomTools.ComputeProjectionAsync(postgres, BoxServer, 21, 28, 1.0, null, HeadroomCeilingsReadLiveTests.AsOfText, NameClash.StoredNameWins, ct);
            var computed = Assert.IsType<DarlingMcpHeadroomTools.HeadroomComputation>(answer.Computation);

            /* The links read waits past the section's deadline, which cancels it. */
            DarlingMcpHeadroomCeilings.TestOnlyBeforeLinksRead.Value = token => Task.Delay(Timeout.Infinite, token);
            try
            {
                var node = JsonSerializer.SerializeToElement(await DarlingMcpHeadroomCeilings.ReadAsync(
                    postgres, BoxId, BoxServer, computed.WindowEnd, 21, 28, computed.Projection, 5, null, ct), McpHelpers.JsonOptions);
                Assert.Equal("ceilings", node.GetProperty("state").GetString());
                Assert.Equal(4, node.GetProperty("consumers").GetArrayLength());
                Assert.All(node.GetProperty("consumers").EnumerateArray(), x => Assert.Equal(JsonValueKind.Null, x.GetProperty("links").ValueKind));
                Assert.Equal("The findings read timed out inside the section's 5 s, so links is null on every consumer. The consumers are complete.",
                    node.GetProperty("links_note").GetString());

                using var cancelled = new CancellationTokenSource();
                DarlingMcpHeadroomCeilings.TestOnlyBeforeLinksRead.Value = async token =>
                {
                    await cancelled.CancelAsync();
                    await Task.Delay(Timeout.Infinite, token);
                };
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => DarlingMcpHeadroomCeilings.ReadAsync(
                    postgres, BoxId, BoxServer, computed.WindowEnd, 21, 28, computed.Projection, 30, null, cancelled.Token));
            }
            finally
            {
                DarlingMcpHeadroomCeilings.TestOnlyBeforeLinksRead.Value = null;
            }
        });
    }

    /// <summary>Every missing_indexes[] row under <paramref name="node"/>.</summary>
    private static IEnumerable<JsonElement> MissingIndexes(JsonElement node) => node.ValueKind switch
    {
        JsonValueKind.Object => node.EnumerateObject().SelectMany(p => p.Name == "missing_indexes" && p.Value.ValueKind == JsonValueKind.Array
            ? p.Value.EnumerateArray()
            : MissingIndexes(p.Value)),
        JsonValueKind.Array => node.EnumerateArray().SelectMany(MissingIndexes),
        _ => [],
    };

    private static string?[] Texts(JsonElement array) => array.EnumerateArray().Select(e => e.GetString()).ToArray();

    private static string[] Sources(JsonElement consumer) =>
        consumer.GetProperty("links").EnumerateArray().Select(l => l.GetProperty("source").GetString()!).ToArray();

    /// <summary>#11159: on a call without as_of, a listed query whose newest stored plan in the window asks for an index gets one
    /// missing_index link per database: the costliest request by impact, with the table and column lists exactly as analyze_query_plan's
    /// missing_indexes[] shows them when called with the link's own args, the count of the plan's requests, and the shared caveat byte for
    /// byte. 0x02's plan is stored as text on its own row and 0x01's as gzip bytes in the plan dimension. The section carries no
    /// create_statement and no CREATE INDEX. 0x02 then has four kinds, so its oldest sighting, the spill, is the one links_left_off
    /// counts.</summary>
    [Fact]
    public async Task AConsumerWhosePlanAsksForAnIndex_GetsAMissingIndexLink()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await SeedAsync(c, ct);
            /* 0x02's newest row, half an hour before as_of in an hour that is not a crossing hour, stores a plan with two requests. */
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds, query_plan_xml)
VALUES (987654322, $3::timestamp - interval '30 minutes', $1, $2, 'db', '0x02', '0x0E', NULL, NULL, 0, 3600, $4)",
                BoxId, BoxServer, DarlingMcpTestData.Naive(AsOf), Plan(("orders", 40), ("lines", 91.5)));
            /* 0x01's newest row, three hours before as_of, points at a gzip plan with one request. */
            await GzipPlanAsync(c, ct, AsOf.AddHours(-3), Plan(("users", 62.25)));
        }, async (postgres, ct) =>
        {
            var ceilings = await WithoutAsOfAsync(postgres, ct);
            var reply = ceilings.GetRawText();
            Assert.DoesNotContain("create_statement", reply, StringComparison.Ordinal);
            Assert.DoesNotContain("CREATE INDEX", reply, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("tool_note", reply, StringComparison.Ordinal);
            Assert.Equal(JsonValueKind.Null, ceilings.GetProperty("links_note").ValueKind);

            var big = Assert.Single(Consumers(ceilings), x => x.GetProperty("key").GetString() == "0x02");
            Assert.Equal(new[] { "missing_index", "forced_plan", "plan_correction" }, Sources(big));
            Assert.Equal(1, big.GetProperty("links_left_off").GetInt32());
            var small = Assert.Single(Consumers(ceilings), x => x.GetProperty("key").GetString() == "0x01");
            Assert.Equal(new[] { "missing_index" }, Sources(small));

            foreach (var (consumer, table, requests) in new[] { (big, "lines", 2), (small, "users", 1) })
            {
                var link = MissingIndexLink(consumer);
                Assert.Equal("analyze_query_plan", link.GetProperty("tool").GetString());
                var args = link.GetProperty("args");
                Assert.Equal(new[] { "database_name", "query_hash", "server_name" },
                    args.EnumerateObject().Select(p => p.Name).OrderBy(n => n, StringComparer.Ordinal).ToArray());
                Assert.Equal(consumer.GetProperty("key").GetString(), args.GetProperty("query_hash").GetString());
                Assert.Equal("db", args.GetProperty("database_name").GetString());
                Assert.Equal(BoxServer, args.GetProperty("server_name").GetString());
                Assert.Equal(PerformanceMonitor.PlanAnalysis.McpPlanAnalysisFormatter.MissingIndexCaveat, link.GetProperty("caveat").GetString());
                Assert.Equal(requests, link.GetProperty("requests").GetInt32());

                /* The request as analyze_query_plan shows it, called with the link's own args: the costliest of its missing_indexes[]. */
                await AssertMatchesTheToolAsync(postgres, link, table, requests, ct);
            }
        });
    }

    /// <summary>#11159: on an as_of replay, 0x02's newest plan before as_of asks for an index on lines, and half an hour after as_of the
    /// query recompiled to a plan that asks for none, which is the plan analyze_query_plan reads. The link keeps the request of the plan
    /// before as_of, its requests, caveat and change_class, and names no tool or args, its tool_note saying why. The same seed on a call
    /// without as_of, whose window ends past the newer plan, has no missing_index link: the newest plan decides.</summary>
    [Fact]
    public async Task OnAnAsOfReplay_TheMissingIndexLinkKeepsTheRequestBeforeAsOf_AndNamesNoTool()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await SeedAsync(c, ct);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds, query_plan_xml)
VALUES (987654322, $3::timestamp - interval '30 minutes', $1, $2, 'db', '0x02', '0x0E', NULL, NULL, 0, 3600, $4),
       (987654323, $3::timestamp + interval '30 minutes', $1, $2, 'db', '0x02', '0x0E', NULL, NULL, 0, 3600, $5)",
                BoxId, BoxServer, DarlingMcpTestData.Naive(AsOf), Plan(("orders", 40), ("lines", 91.5)), Plan());
        }, async (postgres, ct) =>
        {
            var ceilings = (await HeadroomCeilingsReadLiveTests.ProjectAsync(postgres, BoxServer, ct)).GetProperty("ceilings");
            var big = Assert.Single(Consumers(ceilings), x => x.GetProperty("key").GetString() == "0x02");
            Assert.Equal(new[] { "missing_index", "forced_plan", "plan_correction" }, Sources(big));
            var link = MissingIndexLink(big);
            Assert.Contains("lines", link.GetProperty("table").GetString(), StringComparison.Ordinal);
            Assert.Contains("lines_eq", Assert.Single(Texts(link.GetProperty("equality_columns"))), StringComparison.Ordinal);
            Assert.Equal(2, link.GetProperty("requests").GetInt32());
            Assert.Equal("index", link.GetProperty("change_class").GetString());
            Assert.Equal(PerformanceMonitor.PlanAnalysis.McpPlanAnalysisFormatter.MissingIndexCaveat, link.GetProperty("caveat").GetString());
            Assert.False(link.TryGetProperty("tool", out _), link.GetRawText());
            Assert.False(link.TryGetProperty("args", out _), link.GetRawText());
            Assert.Equal(DarlingMcpHeadroomCeilings.MissingIndexReplayToolNote, link.GetProperty("tool_note").GetString());

            var withoutAsOf = await WithoutAsOfAsync(postgres, ct, AsOf.AddHours(1));
            var later = Assert.Single(Consumers(withoutAsOf), x => x.GetProperty("key").GetString() == "0x02");
            Assert.DoesNotContain("missing_index", Sources(later));
        });
    }

    /// <summary>#11159: 0x01's newest row in the window names a plan digest whose plan dimension row is gone, and an older row in the window
    /// stores a plan that asks for an index on users. The read takes the older plan, as analyze_query_plan falls back past the pruned row,
    /// so the link shows its request, matching what analyze_query_plan returns for the link's own args, and links_note counts no query
    /// without a stored plan.</summary>
    [Fact]
    public async Task ANewestRowWhosePlanWasPruned_LinksTheOlderPlanInTheWindow()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await SeedAsync(c, ct);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds, query_plan_xml)
VALUES (987654324, $3::timestamp - interval '4 hours', $1, $2, 'db', '0x01', '0x0F', NULL, NULL, 0, 3600, $4)",
                BoxId, BoxServer, DarlingMcpTestData.Naive(AsOf), Plan(("users", 62.25)));
            /* The newest row, three hours before as_of, keeps only a digest, and no dimension row holds it. */
            await using var row = new NpgsqlCommand(
                "UPDATE collect.query_stats SET query_plan_xml = NULL, query_plan_digest = $3 WHERE server_id = $1 AND query_hash = '0x01' AND collection_time = $2", c);
            row.Parameters.AddWithValue(BoxId);
            row.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, DarlingMcpTestData.Naive(AsOf.AddHours(-3)));
            row.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Bytea, Value = PayloadDimensions.Digest(Plan(("pruned", 99))) });
            Assert.Equal(1, await row.ExecuteNonQueryAsync(ct));
        }, async (postgres, ct) =>
        {
            var ceilings = await WithoutAsOfAsync(postgres, ct);
            Assert.Equal(JsonValueKind.Null, ceilings.GetProperty("links_note").ValueKind);
            var small = Assert.Single(Consumers(ceilings), x => x.GetProperty("key").GetString() == "0x01");
            Assert.Equal(new[] { "missing_index" }, Sources(small));
            var link = MissingIndexLink(small);
            Assert.Equal(1, link.GetProperty("requests").GetInt32());
            await AssertMatchesTheToolAsync(postgres, link, "users", 1, ct);
        });
    }

    /// <summary>#11159: in one database 0x01's newest row in the window names a digest whose dimension row is gone, an older row names a
    /// second digest whose gzip plan asks for an index on users, and an inline-plan row older still asks for one on orders. The newest row
    /// whose plan resolves decides, so the link reads the second digest's plan, matching what analyze_query_plan returns for its args.</summary>
    [Fact]
    public async Task APrunedNewestDigest_GivesWayToAnOlderResolvingDigest_BeforeAnOlderInlinePlan()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await SeedAsync(c, ct);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds, query_plan_xml)
VALUES (987654325, $3::timestamp - interval '4 hours', $1, $2, 'db', '0x01', '0x0F', NULL, NULL, 0, 3600, $4),
       (987654326, $3::timestamp - interval '5 hours', $1, $2, 'db', '0x01', '0x0F', NULL, NULL, 0, 3600, $5)",
                BoxId, BoxServer, DarlingMcpTestData.Naive(AsOf), Plan(), Plan(("orders", 30)));
            /* The row four hours back keeps only the second digest, its plan as gzip bytes in the dimension. */
            await GzipPlanAsync(c, ct, AsOf.AddHours(-4), Plan(("users", 62.25)));
            /* The newest row, three hours back, keeps only a digest no dimension row holds. */
            await using var row = new NpgsqlCommand(
                "UPDATE collect.query_stats SET query_plan_xml = NULL, query_plan_digest = $3 WHERE server_id = $1 AND query_hash = '0x01' AND collection_time = $2", c);
            row.Parameters.AddWithValue(BoxId);
            row.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, DarlingMcpTestData.Naive(AsOf.AddHours(-3)));
            row.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Bytea, Value = PayloadDimensions.Digest(Plan(("pruned", 99))) });
            Assert.Equal(1, await row.ExecuteNonQueryAsync(ct));
        }, async (postgres, ct) =>
        {
            var ceilings = await WithoutAsOfAsync(postgres, ct);
            Assert.Equal(JsonValueKind.Null, ceilings.GetProperty("links_note").ValueKind);
            var small = Assert.Single(Consumers(ceilings), x => x.GetProperty("key").GetString() == "0x01");
            var link = MissingIndexLink(small);
            Assert.Contains("users", link.GetProperty("table").GetString(), StringComparison.Ordinal);
            Assert.Equal(1, link.GetProperty("requests").GetInt32());
            await AssertMatchesTheToolAsync(postgres, link, "users", 1, ct);
        });
    }

    /// <summary>0x02's newest plan, half an hour before as_of, asks for indexes on orders and lines.</summary>
    private static async Task SeedWithAMissingIndexAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await SeedAsync(c, ct);
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds, query_plan_xml)
VALUES (987654322, $3::timestamp - interval '30 minutes', $1, $2, 'db', '0x02', '0x0E', NULL, NULL, 0, 3600, $4)",
            BoxId, BoxServer, DarlingMcpTestData.Naive(AsOf), Plan(("orders", 40), ("lines", 91.5)));
    }

    /// <summary>The section without as_of on the projection the tool computes at AsOf, under a 30 s section deadline.</summary>
    private static async Task<JsonElement> SectionAsync(NpgsqlDataSource postgres, CancellationToken ct)
    {
        var answer = await DarlingMcpHeadroomTools.ComputeProjectionAsync(postgres, BoxServer, 21, 28, 1.0, null, HeadroomCeilingsReadLiveTests.AsOfText, NameClash.StoredNameWins, ct);
        var computed = Assert.IsType<DarlingMcpHeadroomTools.HeadroomComputation>(answer.Computation);
        return JsonSerializer.SerializeToElement(await DarlingMcpHeadroomCeilings.ReadAsync(
            postgres, BoxId, BoxServer, computed.WindowEnd, 21, 28, computed.Projection, 30, null, ct), McpHelpers.JsonOptions);
    }

    /// <summary>#11159: the missing_index read throws. The store links stand on every consumer, no consumer shows a missing_index link, and
    /// links_note says the missing_index read failed. The same seed without the throw gives 0x02 its missing_index link.</summary>
    [Fact]
    public async Task AFailedMissingIndexRead_KeepsTheStoreLinks_AndTheNoteSaysSo()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(SeedWithAMissingIndexAsync, async (postgres, ct) =>
        {
            var control = await SectionAsync(postgres, ct);
            Assert.Equal(new[] { "missing_index", "forced_plan", "plan_correction" },
                Sources(Assert.Single(Consumers(control), x => x.GetProperty("key").GetString() == "0x02")));

            DarlingMcpHeadroomCeilings.TestOnlyBeforeMissingIndexRead.Value = _ => throw new InvalidOperationException("the missing_index read fails");
            try
            {
                var node = await SectionAsync(postgres, ct);
                Assert.Equal("ceilings", node.GetProperty("state").GetString());
                var big = Assert.Single(Consumers(node), x => x.GetProperty("key").GetString() == "0x02");
                Assert.Equal(new[] { "forced_plan", "plan_correction", "spill" }, Sources(big));
                Assert.All(Consumers(node), x => Assert.DoesNotContain("missing_index", Sources(x)));
                Assert.Equal(DarlingMcpHeadroomCeilings.MissingIndexFailedNote(new InvalidOperationException()), node.GetProperty("links_note").GetString());
                Assert.Contains("(InvalidOperationException)", node.GetProperty("links_note").GetString(), StringComparison.Ordinal);
            }
            finally
            {
                DarlingMcpHeadroomCeilings.TestOnlyBeforeMissingIndexRead.Value = null;
            }
        });
    }

    /// <summary>#14205: the store links read and the missing_index read each wait until the other has started, so the section lists both
    /// kinds of link only when they run at the same time.</summary>
    [Fact]
    public async Task TheStoreLinksAndTheMissingIndexRead_RunAtTheSameTime()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(SeedWithAMissingIndexAsync, async (postgres, ct) =>
        {
            var linksStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var missingIndexStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            DarlingMcpHeadroomCeilings.TestOnlyBeforeLinksRead.Value = async token =>
            {
                linksStarted.TrySetResult();
                await missingIndexStarted.Task.WaitAsync(TimeSpan.FromSeconds(3), token);
            };
            DarlingMcpHeadroomCeilings.TestOnlyBeforeMissingIndexRead.Value = async token =>
            {
                missingIndexStarted.TrySetResult();
                await linksStarted.Task.WaitAsync(token);
            };
            try
            {
                var node = await SectionAsync(postgres, ct);
                Assert.Equal(new[] { "missing_index", "forced_plan", "plan_correction" },
                    Sources(Assert.Single(Consumers(node), x => x.GetProperty("key").GetString() == "0x02")));
            }
            finally
            {
                DarlingMcpHeadroomCeilings.TestOnlyBeforeLinksRead.Value = null;
                DarlingMcpHeadroomCeilings.TestOnlyBeforeMissingIndexRead.Value = null;
            }
        });
    }

    /// <summary>#14205: the store links read fails while the missing_index read is held, whose own bound is a minute. The held read is
    /// cancelled, and the answer is the failed links read's: null links and its note.</summary>
    [Fact]
    public async Task AFailedLinksRead_EndsTheMissingIndexReadBesideIt()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(SeedWithAMissingIndexAsync, async (postgres, ct) =>
        {
            var held = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var ended = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            DarlingMcpHeadroomCeilings.TestOnlyMissingIndexBound.Value = TimeSpan.FromMinutes(1);
            DarlingMcpHeadroomCeilings.TestOnlyBeforeMissingIndexRead.Value = async token =>
            {
                held.TrySetResult();
                try
                {
                    await Task.Delay(Timeout.Infinite, token);
                }
                finally
                {
                    ended.TrySetResult(token.IsCancellationRequested);
                }
            };
            DarlingMcpHeadroomCeilings.TestOnlyBeforeLinksRead.Value = async token =>
            {
                await held.Task.WaitAsync(TimeSpan.FromSeconds(3), token);
                throw new InvalidOperationException("the links read fails");
            };
            try
            {
                var node = await SectionAsync(postgres, ct);
                Assert.Equal("The findings read failed (InvalidOperationException), so links is null on every consumer. The consumers are complete.",
                    node.GetProperty("links_note").GetString());
                Assert.All(Consumers(node), x => Assert.Equal(JsonValueKind.Null, x.GetProperty("links").ValueKind));
                Assert.True(await ended.Task.WaitAsync(TimeSpan.FromSeconds(3), ct));
            }
            finally
            {
                DarlingMcpHeadroomCeilings.TestOnlyBeforeLinksRead.Value = null;
                DarlingMcpHeadroomCeilings.TestOnlyBeforeMissingIndexRead.Value = null;
                DarlingMcpHeadroomCeilings.TestOnlyMissingIndexBound.Value = null;
            }
        });
    }

    /// <summary>#11159: the missing_index read waits until its own bound (shortened here) cancels it, inside a 30 s section deadline. The
    /// store links stand, no consumer shows a missing_index link, links_note says the read timed out, and the class rank read after it
    /// still runs on a token the section's deadline has not cancelled, so the consumers are judged (ranked_lower false, not null).</summary>
    [Fact]
    public async Task ATimedOutMissingIndexRead_KeepsTheStoreLinks_AndTheClassRankStillRuns()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(SeedWithAMissingIndexAsync, async (postgres, ct) =>
        {
            bool? classReadTokenLive = null;
            DarlingMcpHeadroomCeilings.TestOnlyMissingIndexBound.Value = TimeSpan.FromMilliseconds(200);
            DarlingMcpHeadroomCeilings.TestOnlyBeforeMissingIndexRead.Value = token => Task.Delay(Timeout.Infinite, token);
            DarlingMcpHeadroomCeilings.TestOnlyBeforeClassRead.Value = token =>
            {
                classReadTokenLive = !token.IsCancellationRequested;
                return Task.CompletedTask;
            };
            try
            {
                var node = await SectionAsync(postgres, ct);
                Assert.Equal("ceilings", node.GetProperty("state").GetString());
                var big = Assert.Single(Consumers(node), x => x.GetProperty("key").GetString() == "0x02");
                Assert.Equal(new[] { "forced_plan", "plan_correction", "spill" }, Sources(big));
                Assert.All(Consumers(node), x => Assert.DoesNotContain("missing_index", Sources(x)));
                Assert.Equal(DarlingMcpHeadroomCeilings.MissingIndexTimedOutNote, node.GetProperty("links_note").GetString());
                Assert.True(classReadTokenLive, "the class rank read did not run, or ran on a cancelled token");
                Assert.False(big.GetProperty("ranked_lower").GetBoolean());
                Assert.Equal(JsonValueKind.Null, node.GetProperty("class_rank_note").ValueKind);
            }
            finally
            {
                DarlingMcpHeadroomCeilings.TestOnlyMissingIndexBound.Value = null;
                DarlingMcpHeadroomCeilings.TestOnlyBeforeMissingIndexRead.Value = null;
                DarlingMcpHeadroomCeilings.TestOnlyBeforeClassRead.Value = null;
            }
        });
    }

    /// <summary>#11159: the newest stored plan decides. 0x02's oldest crossing-hour row in the lookback (Wednesday 11-11 14:30) stored a
    /// plan that asked for an index, and every newer row's plan asks for none, as after a recompile with the index in place, so no
    /// missing_index link is given.</summary>
    [Fact]
    public async Task ANewerPlanWithoutTheRequest_EndsTheLink()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await SeedAsync(c, ct);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"UPDATE collect.query_stats SET query_plan_xml = $3 WHERE server_id = $1 AND query_hash = '0x02' AND collection_time = $2",
                BoxId, DarlingMcpTestData.Naive(new DateTime(2026, 11, 11, 14, 30, 0, DateTimeKind.Utc)), Plan(("orders", 80)));
        }, async (postgres, ct) =>
        {
            var ceilings = (await HeadroomCeilingsReadLiveTests.ProjectAsync(postgres, BoxServer, ct)).GetProperty("ceilings");
            Assert.Equal(JsonValueKind.Null, ceilings.GetProperty("links_note").ValueKind);
            var big = Assert.Single(Consumers(ceilings), x => x.GetProperty("key").GetString() == "0x02");
            Assert.Equal(new[] { "forced_plan", "plan_correction", "spill" }, Sources(big));
            Assert.Equal(0, big.GetProperty("links_left_off").GetInt32());
        });
    }

    /// <summary>#11159: a listed query with no stored plan in the window has no missing_index link, and links_note counts it in one
    /// sentence, so its absent link is not read as a plan that asks for nothing. With both listed queries' plans gone, it counts two.</summary>
    [Fact]
    public async Task AConsumerWithNoStoredPlan_HasNoLink_AndTheNoteCountsIt()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await SeedAsync(c, ct);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"UPDATE collect.query_stats SET query_plan_xml = NULL WHERE server_id = $1 AND query_hash = '0x01'", BoxId);
        }, async (postgres, ct) =>
        {
            var ceilings = (await HeadroomCeilingsReadLiveTests.ProjectAsync(postgres, BoxServer, ct)).GetProperty("ceilings");
            Assert.Equal(
                "1 listed query has no stored plan in the section's window, so it cannot show a missing_index link, and the lack of one does not mean its plan asks for no index.",
                ceilings.GetProperty("links_note").GetString());
            var small = Assert.Single(Consumers(ceilings), x => x.GetProperty("key").GetString() == "0x01");
            Assert.Empty(Sources(small));

            await using (var clear = postgres.CreateCommand("UPDATE collect.query_stats SET query_plan_xml = NULL WHERE query_hash = '0x02'"))
            {
                await clear.ExecuteNonQueryAsync(ct);
            }

            var both = (await HeadroomCeilingsReadLiveTests.ProjectAsync(postgres, BoxServer, ct)).GetProperty("ceilings");
            Assert.Equal(
                "2 listed queries have no stored plan in the section's window, so they cannot show a missing_index link, and the lack of one does not mean their plans ask for no index.",
                both.GetProperty("links_note").GetString());
            Assert.All(Consumers(both), x => Assert.DoesNotContain("missing_index", Sources(x)));
        });
    }

    /// <summary>#14205: 0x01's newest row holds only the size of a plan over the capture cap, above an older stored plan that asks for an index. It shows no
    /// missing_index link, and links_note says the plan is too large to store, not that the window holds none.</summary>
    [Fact]
    public async Task AConsumerWhoseNewestPlanIsOverTheCap_HasNoLink_AndTheNoteSaysItIsTooLarge()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await SeedAsync(c, ct);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds, query_plan_xml_bytes)
VALUES (987654399, $3::timestamp - interval '5 minutes', $1, $2, 'db', '0x01', '0x0F', NULL, NULL, 0, 3600, 524289)",
                BoxId, BoxServer, DarlingMcpTestData.Naive(AsOf));
            await DarlingMcpTestData.ExecAsync(c, ct,
                "UPDATE collect.query_stats SET query_plan_xml = $2 WHERE server_id = $1 AND query_hash = '0x01' AND query_plan_xml IS NOT NULL",
                BoxId, Plan(("orders", 40)));
        }, async (postgres, ct) =>
        {
            var ceilings = (await HeadroomCeilingsReadLiveTests.ProjectAsync(postgres, BoxServer, ct)).GetProperty("ceilings");
            Assert.Empty(Sources(Assert.Single(Consumers(ceilings), x => x.GetProperty("key").GetString() == "0x01")));
            Assert.Equal(DarlingMcpHeadroomCeilings.PlanTooLargeNote(1), ceilings.GetProperty("links_note").GetString());

            /* The byte cut leaves 0x01 off the list, so the note no longer counts it. */
            var answer = await DarlingMcpHeadroomTools.ComputeProjectionAsync(postgres, BoxServer, 21, 28, 1.0, null, HeadroomCeilingsReadLiveTests.AsOfText, NameClash.StoredNameWins, ct);
            var computed = Assert.IsType<DarlingMcpHeadroomTools.HeadroomComputation>(answer.Computation);
            var section = await DarlingMcpHeadroomCeilings.ReadSectionAsync(postgres, BoxId, BoxServer, computed.WindowEnd, 21, 28, computed.Projection, 30, null, ct);
            var cut = JsonSerializer.SerializeToElement(
                DarlingMcpHeadroomCeilings.Fitted(Assert.IsType<DarlingMcpHeadroomCeilings.CeilingsFit>(section.Result), 0), McpHelpers.JsonOptions);
            Assert.NotEqual("0x01", Assert.Single(Consumers(cut)).GetProperty("key").GetString());
            Assert.Equal(JsonValueKind.Null, cut.GetProperty("links_note").ValueKind);
        });
    }

    /// <summary>#11159: the stored plans of every listed query are read in one statement, the same one for 1 listed query as for 10, not
    /// one per consumer. A control command counted once first, so a counter that cannot see the text fails loudly instead of counting 0.</summary>
    [Fact]
    public async Task TheLinksReadSendsOneStatementForEveryConsumer()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(SeedAsync, async (postgres, ct) =>
        {
            var database = new NpgsqlConnectionStringBuilder(postgres.ConnectionString).Database!;
            using (var control = new NpgsqlCommandCounter(database, "l11159_links_control"))
            {
                await using var command = postgres.CreateCommand("SELECT 1 AS l11159_links_control");
                await command.ExecuteScalarAsync(ct);
                Assert.Equal(1, control.Count);
            }

            var hashes = new[] { "0x02" }.Concat(Enumerable.Range(0, 9).Select(i => "0x" + (0x30 + i).ToString("X2", CultureInfo.InvariantCulture))).ToList();
            foreach (var listed in new[] { 1, 10 })
            {
                using var counter = new NpgsqlCommandCounter(database, "DISTINCT ON (c.query_hash, c.database_name)", "query_plan_dim");
                var read = await DarlingHeadroomReader.ReadCeilingsMissingIndexLinksAsync(
                    postgres, BoxId, HeadroomCeilingsReadLiveTests.From, AsOf, hashes.Take(listed).ToList(), 30, ct);
                Assert.Equal(1, counter.Count);
                /* 0x02 stores a plan, and the other nine are hashes with no row. */
                Assert.Equal(listed - 1, read.WithoutPlan);
            }
        });
    }

    private static CeilingsResult TenQueries(out List<ConsumerCeiling> consumers)
    {
        var label = new string('é', DarlingHeadroomReader.CeilingsLabelLength);
        consumers = Enumerable.Range(0, 10)
            .Select(i => new ConsumerCeiling(
                "query", "0x" + i.ToString("X16", CultureInfo.InvariantCulture), label, 1000.0 - i, 10.0, null, true,
                "If this query cost nothing and the rest of the hour kept its shape, the limit is not reached within 4 weeks, from 12-02 14:00 UTC."))
            .ToList();
        return new CeilingsResult("ceilings", false, HeadroomCeilingsReadLiveTests.AsOf, 3, 0, "The limit is first reached at 12-02 14:00 UTC.", null, consumers, 2);
    }

    /// <summary>Five links per consumer, the later consumers' sighted later, with a long database name.</summary>
    private static Dictionary<string, IReadOnlyList<CeilingConsumerLink>> FiveLinksEach(IEnumerable<ConsumerCeiling> consumers) =>
        consumers.Select((c, i) => (c.Key, Links: (IReadOnlyList<CeilingConsumerLink>)Enumerable.Range(0, 5)
                .Select(n => new CeilingConsumerLink(DarlingHeadroomReader.ForcedPlanLinkSource, new string('d', 64), 1000 + n, AsOf.AddHours(i - n), n + 1))
                .ToList()))
            .ToDictionary(p => p.Key, p => p.Links, StringComparer.Ordinal);

    [Fact]
    public void LinksCountInTheSectionsBytes_TheCutCountsRight_AndListsFewerDownToTheFloor()
    {
        var result = TenQueries(out var consumers);
        var fit = new DarlingMcpHeadroomCeilings.CeilingsFit(result, FiveLinksEach(consumers));

        var withLinks = JsonSerializer.SerializeToElement(DarlingMcpHeadroomCeilings.Fitted(fit, DarlingMcpHeadroomCeilings.SectionBytes), McpHelpers.JsonOptions);
        Assert.True(JsonSerializer.SerializeToUtf8Bytes(withLinks, McpHelpers.JsonOptions).Length <= DarlingMcpHeadroomCeilings.SectionBytes);
        int shown = withLinks.GetProperty("consumers").GetArrayLength();
        int shownWithout = JsonSerializer.SerializeToElement(DarlingMcpHeadroomCeilings.Fitted(result, DarlingMcpHeadroomCeilings.SectionBytes), McpHelpers.JsonOptions)
            .GetProperty("consumers").GetArrayLength();
        Assert.InRange(shown, 1, shownWithout - 1);
        Assert.Equal(2 + 10 - shown, withLinks.GetProperty("consumers_left_off").GetInt32());
        Assert.Contains(FormattableString.Invariant($"listed {shown} of the 10 consumers"), withLinks.GetProperty("consumers_note").GetString(), StringComparison.Ordinal);
        Assert.All(withLinks.GetProperty("consumers").EnumerateArray(), x =>
        {
            Assert.Equal(DarlingMcpHeadroomCeilings.LinksPerConsumer, x.GetProperty("links").GetArrayLength());
            Assert.Equal(5 - DarlingMcpHeadroomCeilings.LinksPerConsumer, x.GetProperty("links_left_off").GetInt32());
        });

        var floor = JsonSerializer.SerializeToElement(DarlingMcpHeadroomCeilings.Fitted(fit, 0), McpHelpers.JsonOptions);
        Assert.Equal(1, floor.GetProperty("consumers").GetArrayLength());
        Assert.Equal(2 + 9, floor.GetProperty("consumers_left_off").GetInt32());
        var none = JsonSerializer.SerializeToElement(DarlingMcpHeadroomCeilings.Fitted(fit, 0, floor: 0), McpHelpers.JsonOptions);
        Assert.Equal(0, none.GetProperty("consumers").GetArrayLength());
        Assert.Equal(12, none.GetProperty("consumers_left_off").GetInt32());
    }

    [Fact]
    public void LinksNeverChangeTheOrder_WhichStaysByCeiling()
    {
        var result = TenQueries(out var consumers);
        var fit = new DarlingMcpHeadroomCeilings.CeilingsFit(result, FiveLinksEach(consumers));
        var node = JsonSerializer.SerializeToElement(DarlingMcpHeadroomCeilings.Fitted(fit, int.MaxValue), McpHelpers.JsonOptions);
        Assert.Equal(consumers.Select(c => c.Key).ToArray(),
            node.GetProperty("consumers").EnumerateArray().Select(x => x.GetProperty("key").GetString()).ToArray());

        /* Each consumer's links are its own, newest sighting first as the read gave them. */
        var first = node.GetProperty("consumers")[0].GetProperty("links").EnumerateArray().Select(l => l.GetProperty("args").GetProperty("query_id").GetInt64()).ToArray();
        Assert.Equal(new long[] { 1000, 1001, 1002 }, first);
    }

    /// <summary>#10845: plan correction links are one per database and query id, so a consumer with four of them, each sighted after its
    /// spill, still lists the spill. Each source kind keeps its newest link, the other slots go to the newest of the rest, and
    /// links_left_off counts the two left off.</summary>
    [Fact]
    public void FourPlanCorrectionLinksSightedAfterASpill_LeaveTheSpillItsLink()
    {
        var result = TenQueries(out var consumers);
        var links = consumers.ToDictionary(c => c.Key, c => (IReadOnlyList<CeilingConsumerLink>)Enumerable.Range(0, 4)
                .Select(n => new CeilingConsumerLink(DarlingHeadroomReader.PlanCorrectionLinkSource, "db", 2000 + n, AsOf.AddHours(-1 - n), n + 2))
                .Append(new CeilingConsumerLink(DarlingHeadroomReader.SpillLinkSource, "db", null, AsOf.AddHours(-10), 11))
                .ToList(), StringComparer.Ordinal);
        var node = JsonSerializer.SerializeToElement(
            DarlingMcpHeadroomCeilings.Fitted(new DarlingMcpHeadroomCeilings.CeilingsFit(result, links), int.MaxValue), McpHelpers.JsonOptions);

        var consumer = node.GetProperty("consumers")[0];
        var listed = consumer.GetProperty("links").EnumerateArray().ToList();
        Assert.Equal(new[] { "plan_correction", "plan_correction", "spill" }, listed.Select(l => l.GetProperty("source").GetString()).ToArray());
        Assert.Equal(new long[] { 2000, 2001 }, listed.Take(2).Select(l => l.GetProperty("args").GetProperty("query_id").GetInt64()).ToArray());
        Assert.Equal(consumer.GetProperty("key").GetString(), listed[2].GetProperty("args").GetProperty("query_hash").GetString());
        Assert.Equal(2, consumer.GetProperty("links_left_off").GetInt32());
    }
}
