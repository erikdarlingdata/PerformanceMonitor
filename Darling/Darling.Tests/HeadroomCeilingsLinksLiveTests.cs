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

        /* An automatic tuning recommendation for 0x02 two hours before as_of, and a database state row with no query. */
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.plan_correction (collection_id, collection_time, server_id, server_name, database_name, query_id)
VALUES (1, $3::timestamp - interval '2 hours', $1, $2, 'db', 101), (2, $3::timestamp - interval '2 hours', $1, $2, 'db', NULL)",
            BoxId, BoxServer, DarlingMcpTestData.Naive(AsOf));

        /* 0x02 spilled on its newest crossing-hour row. 0x01 spilled on a row that ran nothing, which QUERY_SPILLS does not count. */
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"UPDATE collect.query_stats SET delta_spills = 8 WHERE server_id = $1 AND query_hash = '0x02' AND collection_time = $2",
            BoxId, DarlingMcpTestData.Naive(SpillRow));
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, delta_spills, sample_interval_seconds)
VALUES (987654321, $3::timestamp - interval '3 hours', $1, $2, 'db', '0x01', '0x0F', NULL, NULL, 0, 16, 3600)",
            BoxId, BoxServer, DarlingMcpTestData.Naive(AsOf));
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

    /// <summary>The bot's r1 thread: a force and a recommendation 10 days back sit inside the 21-day lookback but past the 168 hours
    /// get_forced_plans and get_plan_corrections accept. Each link must be a call its tool accepts, and the tool's answer to it must hold the
    /// finding the link names.</summary>
    [Fact]
    public async Task AForceAndACorrectionTenDaysBack_LinkToACallTheirToolAccepts_WhoseAnswerHoldsTheFinding()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await SeedAsync(c, ct);
            /* Query 102 (0x01): a force with its capture's marker row, and a recommendation, both 10 days before as_of. */
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.query_store_forced_plans (collection_id, collection_time, server_id, server_name, database_name, plan_id, query_id)
VALUES (5, $3::timestamp - interval '10 days', $1, $2, 'db', 15, 102), (6, $3::timestamp - interval '10 days', $1, $2, 'db', NULL, NULL)",
                BoxId, BoxServer, DarlingMcpTestData.Naive(AsOf));
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.plan_correction (collection_id, collection_time, server_id, server_name, database_name, query_id)
VALUES (3, $3::timestamp - interval '10 days', $1, $2, 'db', 102)",
                BoxId, BoxServer, DarlingMcpTestData.Naive(AsOf));
        }, async (postgres, ct) =>
        {
            var ceilings = (await HeadroomCeilingsReadLiveTests.ProjectAsync(postgres, BoxServer, ct)).GetProperty("ceilings");
            var small = Assert.Single(Consumers(ceilings), x => x.GetProperty("key").GetString() == "0x01");
            var links = small.GetProperty("links").EnumerateArray().ToList();
            Assert.Equal(new[] { "forced_plan", "plan_correction" }, links.Select(l => l.GetProperty("source").GetString()).ToArray());

            var forced = links[0].GetProperty("args");
            var forcedJson = await DarlingMcpForcedPlanTools.GetForcedPlans(
                postgres, BoxServer, hours_back: forced.GetProperty("hours_back").GetInt32(), as_of: forced.GetProperty("as_of").GetString(),
                database_name: forced.GetProperty("database_name").GetString(), query_id: forced.GetProperty("query_id").GetInt64(), cancellationToken: ct);
            using (var doc = JsonDocument.Parse(forcedJson))
            {
                Assert.False(doc.RootElement.TryGetProperty("error", out _), forcedJson);
                Assert.True(HoldsQueryId(doc.RootElement, 102), forcedJson);
            }

            var correction = links[1].GetProperty("args");
            var correctionJson = await DarlingMcpPlanCorrectionTools.GetPlanCorrections(
                postgres, BoxServer, hours_back: correction.GetProperty("hours_back").GetInt32(), as_of: correction.GetProperty("as_of").GetString(),
                database_name: correction.GetProperty("database_name").GetString(), cancellationToken: ct);
            using (var doc = JsonDocument.Parse(correctionJson))
            {
                Assert.False(doc.RootElement.TryGetProperty("error", out _), correctionJson);
                Assert.True(HoldsQueryId(doc.RootElement.GetProperty("recommendations"), 102), correctionJson);
            }
        });
    }

    /// <summary>The bot's r1 coverage gap: spills read raw query_stats only, so on a store whose raw tier holds 4 days of the 21-day lookback,
    /// links_note names the spill reach once for the section. A plain store gives no note (the first test).</summary>
    [Fact]
    public async Task AStoreWhoseRawQueryTierIsShorterThanTheLookback_NamesTheSpillReachInLinksNote()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(SeedAsync, async (postgres, ct) =>
        {
            var rawFloor = AsOf.AddDays(-4);
            var coverage = new RollupCoverage(
                new Dictionary<string, DateTime>(StringComparer.Ordinal),
                new Dictionary<string, DateTime>(StringComparer.Ordinal) { ["query_stats"] = DarlingMcpTestData.Naive(rawFloor) },
                RollupAvailability.All);
            DarlingMcpHeadroomCeilings.TestOnlyRollupsOf.Value = (_, _) => ValueTask.FromResult((RollupAvailability.All, coverage));
            try
            {
                var ceilings = (await HeadroomCeilingsReadLiveTests.ProjectAsync(postgres, BoxServer, ct)).GetProperty("ceilings");
                Assert.Equal("ceilings", ceilings.GetProperty("state").GetString());
                Assert.Equal(
                    $"Spill links read raw query_stats, which this store holds from {Iso(rawFloor)}, so they cover the last 96 of the section's 504 hours. A consumer's empty links then means no spill in that reach, and no forced plan or plan correction in the whole lookback.",
                    ceilings.GetProperty("links_note").GetString());
                /* The spill 105.5 hours back is past that reach, and the links stay listed. */
                var big = Assert.Single(Consumers(ceilings), x => x.GetProperty("key").GetString() == "0x02");
                Assert.Equal(3, big.GetProperty("links").GetArrayLength());
            }
            finally
            {
                DarlingMcpHeadroomCeilings.TestOnlyRollupsOf.Value = null;
            }
        });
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
            Assert.False(correction.TryGetProperty("query_id", out _));
            var spill = links[2].GetProperty("args");
            Assert.Equal("0x02", spill.GetProperty("query_hash").GetString());
            Assert.Equal("db", spill.GetProperty("database_name").GetString());
            /* 11-25 14:30 is 105.5 hours before as_of: 105 whole hours and one more, so a window that leaves its start out holds it. */
            Assert.Equal(106, spill.GetProperty("hours_back").GetInt32());
            /* The trend ends at the section's end, so an as_of replay reads the window the section read. */
            Assert.Equal(HeadroomCeilingsReadLiveTests.AsOfText, spill.GetProperty("as_of").GetString());

            var small = Assert.Single(consumers, x => x.GetProperty("key").GetString() == "0x01");
            Assert.Equal(0, small.GetProperty("links").GetArrayLength());
            Assert.Equal(0, small.GetProperty("links_left_off").GetInt32());
            foreach (var procedure in consumers.Where(x => x.GetProperty("kind").GetString() == "procedure"))
            {
                Assert.Equal(0, procedure.GetProperty("links").GetArrayLength());
            }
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
}
