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
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10536: the ceilings section ranks a listed query consumer lower when every link it has maps to a change class whose applied-change
/// record on the store is far below its ceilings, on a live scratch store through the tool. Query 0x02 has the largest query ceiling and
/// 0x01 the smaller one, and the procedures have no link. A ranked-lower consumer keeps its ceiling, crossing and clears, a link names the
/// class its source maps to, a failed class read keeps the ceiling order with a note, and the byte cut drops the ranked-lower consumer
/// first.
/// </summary>
[Collection("live-postgres")]
public sealed class HeadroomCeilingsClassRankLiveTests
{
    private static readonly int BoxId = HeadroomCeilingsReadLiveTests.BoxId;
    private const string BoxServer = HeadroomCeilingsReadLiveTests.BoxServer;
    private static readonly DateTime AsOf = HeadroomCeilingsReadLiveTests.AsOf;

    /// <summary>A crossing-hour row of both queries (Wednesday 11-25 14:30), where a spill is set.</summary>
    private static readonly DateTime SpillRow = new(2026, 11, 25, 14, 30, 0, DateTimeKind.Utc);

    [Flags]
    private enum Link
    {
        None = 0,
        BigForced = 1,
        BigCorrection = 2,
        BigSpill = 4,
        SmallSpill = 8,
        BigMissingIndex = 16,
    }

    /// <summary>The ceilings fixture, with Query Store statement 101 for 0x02 and only the links <paramref name="links"/> names.</summary>
    private static Func<NpgsqlConnection, CancellationToken, Task> Seed(Link links) => async (c, ct) =>
    {
        await HeadroomCeilingsReadLiveTests.CpuAsync(c, ct, BoxId, BoxServer, 95);
        await HeadroomCeilingsReadLiveTests.ConsumersAsync(c, ct, HeadroomCeilingsReadLiveTests.CoveringScale);
        /* The applied-change rows name the box, so it is a registered server, as every recorded change's server is. */
        await DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO config.config_monitored_servers (server_id, name, host) VALUES ($1, $2, 'h1') ON CONFLICT DO NOTHING", BoxId, BoxServer);
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.query_store_text (server_id, database_name, query_id, query_sql_text, query_hash, last_seen)
VALUES ($1, 'db', 101, 'SELECT 2', '0x02', $2)",
            BoxId, DarlingMcpTestData.Naive(AsOf));
        if (links.HasFlag(Link.BigForced))
        {
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.query_store_forced_plans (collection_id, collection_time, server_id, server_name, database_name, plan_id, query_id)
VALUES (1, $3::timestamp - interval '1 hour', $1, $2, 'db', 11, 101)",
                BoxId, BoxServer, DarlingMcpTestData.Naive(AsOf));
        }

        if (links.HasFlag(Link.BigCorrection))
        {
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.plan_correction (collection_id, collection_time, server_id, server_name, database_name, query_id, recommendation_name)
VALUES (1, $3::timestamp - interval '2 hours', $1, $2, 'db', 101, 'PR_101')",
                BoxId, BoxServer, DarlingMcpTestData.Naive(AsOf));
        }

        foreach (var (flag, hash) in new[] { (Link.BigSpill, "0x02"), (Link.SmallSpill, "0x01") })
        {
            if (links.HasFlag(flag))
            {
                await DarlingMcpTestData.ExecAsync(c, ct,
                    "UPDATE collect.query_stats SET delta_spills = 8 WHERE server_id = $1 AND query_hash = $2 AND collection_time = $3",
                    BoxId, hash, DarlingMcpTestData.Naive(SpillRow));
            }
        }

        /* #11159: every 0x02 row stores a plan that asks for an index, so its newest stored plan gives it a missing_index link. */
        if (links.HasFlag(Link.BigMissingIndex))
        {
            await DarlingMcpTestData.ExecAsync(c, ct,
                "UPDATE collect.query_stats SET query_plan_xml = $2 WHERE server_id = $1 AND query_hash = '0x02'",
                BoxId, HeadroomCeilingsLinksLiveTests.Plan(("orders", 80)));
        }
    };

    /// <summary>Measured rows of <paramref name="changeClass"/> on the box, each with a 2-core ceiling and an effect that delivers its
    /// fraction of it (effect_cores = -fraction x 2), so each counts with a ceiling and an effect number.</summary>
    private static async Task MeasuredAsync(NpgsqlDataSource postgres, CancellationToken ct, string changeClass, params double[] delivered)
    {
        await using var c = await postgres.OpenConnectionAsync(ct);
        for (var i = 0; i < delivered.Length; i++)
        {
            var at = DarlingMcpTestData.Naive(AsOf.AddDays(-10).AddHours(-i));
            string result = "{\"effect_cores\": " + (-delivered[i] * 2.0).ToString("R", CultureInfo.InvariantCulture) + "}";
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO config.perfcast_applied_changes (server_id, change_class, consumer_kind, consumer_key, applied_at, recorded_at, recorded_by, state, ceiling_cores, control_server_ids, controls_chosen_at, measured_at, result) " +
                "VALUES ($1, $2, 'none', NULL, $3, $3, 'mcp:test', 'measured', 2.0, ARRAY[$1]::integer[], $3, $3, $4::jsonb)",
                BoxId, changeClass, at, result);
        }
    }

    private static async Task<JsonElement> CeilingsAsync(NpgsqlDataSource postgres, CancellationToken ct) =>
        (await HeadroomCeilingsReadLiveTests.ProjectAsync(postgres, BoxServer, ct)).GetProperty("ceilings");

    private static List<JsonElement> Consumers(JsonElement ceilings) => ceilings.GetProperty("consumers").EnumerateArray().ToList();

    private static string[] Keys(JsonElement ceilings) => Consumers(ceilings).Select(x => x.GetProperty("key").GetString()!).ToArray();

    private static JsonElement ConsumerOf(JsonElement ceilings, string key) => Assert.Single(Consumers(ceilings), x => x.GetProperty("key").GetString() == key);

    private static string? RankedLower(JsonElement consumer) => consumer.GetProperty("ranked_lower").ValueKind switch
    {
        JsonValueKind.True => "true",
        JsonValueKind.False => "false",
        JsonValueKind.Null => null,
        var other => other.ToString(),
    };

    [Fact]
    public async Task AConsumerWhoseOnlyLinkClassIsFarBelow_ListsAfterEveryUnflaggedConsumer_ItsCeilingUnchanged()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(Seed(Link.BigForced | Link.SmallSpill), async (postgres, ct) =>
        {
            var before = await CeilingsAsync(postgres, ct);
            Assert.Equal("ceilings", before.GetProperty("state").GetString());
            var engineOrder = Keys(before);
            Assert.Equal(4, engineOrder.Length);
            Assert.NotEqual("0x02", engineOrder[^1]);
            Assert.True(Array.IndexOf(engineOrder, "0x02") < Array.IndexOf(engineOrder, "0x01"));
            Assert.All(Consumers(before), x => Assert.Equal("false", RankedLower(x)));
            Assert.Equal(JsonValueKind.Null, before.GetProperty("class_rank_note").ValueKind);

            await MeasuredAsync(postgres, ct, "plan_force", 0.10, 0.12, 0.30);
            var after = await CeilingsAsync(postgres, ct);

            Assert.Equal(engineOrder.Where(k => k != "0x02").Append("0x02").ToArray(), Keys(after));
            var was = ConsumerOf(before, "0x02");
            var now = ConsumerOf(after, "0x02");
            Assert.Equal("true", RankedLower(now));
            Assert.Equal(was.GetProperty("cpu_ms").GetDouble(), now.GetProperty("cpu_ms").GetDouble());
            Assert.Equal(was.GetProperty("crossing_utc").ToString(), now.GetProperty("crossing_utc").ToString());
            Assert.Equal(was.GetProperty("clears").GetBoolean(), now.GetProperty("clears").GetBoolean());
            Assert.Equal(was.GetProperty("share_of_kind_cpu_percent").GetDouble(), now.GetProperty("share_of_kind_cpu_percent").GetDouble());
            Assert.All(Consumers(after).Where(x => x.GetProperty("key").GetString() != "0x02"), x => Assert.Equal("false", RankedLower(x)));
            Assert.Equal(before.GetProperty("crossing_utc").ToString(), after.GetProperty("crossing_utc").ToString());
            Assert.Equal(before.GetProperty("sentence").GetString(), after.GetProperty("sentence").GetString());

            string note = after.GetProperty("class_rank_note").GetString()!;
            Assert.StartsWith("1 consumer is listed after the others because every link it has is a plan_force change", note, StringComparison.Ordinal);
            Assert.Contains("plan_force changes here deliver a median 12% of their ceiling (3 measured).", note, StringComparison.Ordinal);
            Assert.EndsWith("Its ceiling is unchanged.", note, StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task AConsumerWithAFarBelowLinkAndAnUnflaggedOne_KeepsItsPlace()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(Seed(Link.BigForced | Link.BigSpill), async (postgres, ct) =>
        {
            var engineOrder = Keys(await CeilingsAsync(postgres, ct));
            await MeasuredAsync(postgres, ct, "plan_force", 0.10, 0.12, 0.30);
            await MeasuredAsync(postgres, ct, "query_change", 0.60, 0.70, 0.80);

            var after = await CeilingsAsync(postgres, ct);
            Assert.Equal(engineOrder, Keys(after));
            var big = ConsumerOf(after, "0x02");
            Assert.Equal(new[] { "forced_plan", "spill" }, big.GetProperty("links").EnumerateArray().Select(l => l.GetProperty("source").GetString()).ToArray());
            Assert.Equal("false", RankedLower(big));
            Assert.All(Consumers(after), x => Assert.Equal("false", RankedLower(x)));
            Assert.Equal(JsonValueKind.Null, after.GetProperty("class_rank_note").ValueKind);
        });
    }

    [Fact]
    public async Task TwoMeasuredRows_MoveNoConsumer()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(Seed(Link.BigForced), async (postgres, ct) =>
        {
            var engineOrder = Keys(await CeilingsAsync(postgres, ct));
            await MeasuredAsync(postgres, ct, "plan_force", 0.10, 0.12);

            var after = await CeilingsAsync(postgres, ct);
            Assert.Equal(engineOrder, Keys(after));
            Assert.All(Consumers(after), x => Assert.Equal("false", RankedLower(x)));
            Assert.Equal(JsonValueKind.Null, after.GetProperty("class_rank_note").ValueKind);
        });
    }

    [Fact]
    public async Task EachLinkNamesTheChangeClassItsSourceMapsTo()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(Seed(Link.BigForced | Link.BigCorrection | Link.BigSpill), async (postgres, ct) =>
        {
            var links = ConsumerOf(await CeilingsAsync(postgres, ct), "0x02").GetProperty("links").EnumerateArray()
                .Select(l => (l.GetProperty("source").GetString(), l.GetProperty("change_class").GetString()))
                .ToArray();
            Assert.Equal(new (string?, string?)[] { ("forced_plan", "plan_force"), ("plan_correction", "plan_force"), ("spill", "query_change") }, links);
        });
    }

    private static string[] Sources(JsonElement consumer) =>
        consumer.GetProperty("links").EnumerateArray().Select(l => l.GetProperty("source").GetString()!).ToArray();

    /// <summary>#11159: a missing index request's fix is an index, so a consumer whose only link is missing_index, on a store whose index
    /// record is far below (3 measured with a ceiling, median 12%), is listed after every consumer with no such link, and the note names
    /// the index class.</summary>
    [Fact]
    public async Task AConsumerWhoseOnlyLinkIsAMissingIndex_ListsLast_WhenTheIndexClassIsFarBelow()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(Seed(Link.BigMissingIndex), async (postgres, ct) =>
        {
            var before = await CeilingsAsync(postgres, ct);
            var engineOrder = Keys(before);
            Assert.Equal(4, engineOrder.Length);
            Assert.NotEqual("0x02", engineOrder[^1]);
            Assert.Equal(new[] { "missing_index" }, Sources(ConsumerOf(before, "0x02")));
            Assert.All(Consumers(before), x => Assert.Equal("false", RankedLower(x)));

            await MeasuredAsync(postgres, ct, "index", 0.10, 0.12, 0.30);
            var after = await CeilingsAsync(postgres, ct);

            Assert.Equal(engineOrder.Where(k => k != "0x02").Append("0x02").ToArray(), Keys(after));
            Assert.Equal("true", RankedLower(ConsumerOf(after, "0x02")));
            Assert.All(Consumers(after).Where(x => x.GetProperty("key").GetString() != "0x02"), x => Assert.Equal("false", RankedLower(x)));
            string note = after.GetProperty("class_rank_note").GetString()!;
            Assert.StartsWith("1 consumer is listed after the others because every link it has is an index change", note, StringComparison.Ordinal);
            Assert.Contains("index changes here deliver a median 12% of their ceiling (3 measured).", note, StringComparison.Ordinal);
        });
    }

    /// <summary>#11159: a consumer with a missing_index link and a forced plan link keeps its place while only the index class is far
    /// below, as the plan_force record (3 measured, median 70%) is not.</summary>
    [Fact]
    public async Task AConsumerWithAMissingIndexLinkAndALinkNotFarBelow_KeepsItsPlace()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(Seed(Link.BigMissingIndex | Link.BigForced), async (postgres, ct) =>
        {
            var engineOrder = Keys(await CeilingsAsync(postgres, ct));
            await MeasuredAsync(postgres, ct, "index", 0.10, 0.12, 0.30);
            await MeasuredAsync(postgres, ct, "plan_force", 0.60, 0.70, 0.80);

            var after = await CeilingsAsync(postgres, ct);
            Assert.Equal(engineOrder, Keys(after));
            var big = ConsumerOf(after, "0x02");
            Assert.Equal(new[] { "forced_plan", "missing_index" }, Sources(big).Order(StringComparer.Ordinal).ToArray());
            Assert.All(Consumers(after), x => Assert.Equal("false", RankedLower(x)));
            Assert.Equal(JsonValueKind.Null, after.GetProperty("class_rank_note").ValueKind);
        });
    }

    /// <summary>#11159: the missing_index link names its change class, index, as every other link names its own.</summary>
    [Fact]
    public async Task AMissingIndexLinkNamesTheIndexClass()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(Seed(Link.BigMissingIndex), async (postgres, ct) =>
        {
            var link = Assert.Single(ConsumerOf(await CeilingsAsync(postgres, ct), "0x02").GetProperty("links").EnumerateArray());
            Assert.Equal("missing_index", link.GetProperty("source").GetString());
            Assert.Equal("index", link.GetProperty("change_class").GetString());
        });
    }

    [Fact]
    public async Task AFailedClassRead_ListsInCeilingOrder_WithTheNote()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(Seed(Link.BigForced | Link.SmallSpill), async (postgres, ct) =>
        {
            var engineOrder = Keys(await CeilingsAsync(postgres, ct));
            await MeasuredAsync(postgres, ct, "plan_force", 0.10, 0.12, 0.30);
            Assert.Equal("0x02", Keys(await CeilingsAsync(postgres, ct))[^1]);

            DarlingMcpHeadroomCeilings.TestOnlyBeforeClassRead.Value = _ => throw new InvalidOperationException("class read refused");
            try
            {
                var root = await HeadroomCeilingsReadLiveTests.ProjectAsync(postgres, BoxServer, ct);
                var ceilings = root.GetProperty("ceilings");
                Assert.Equal("ceilings", ceilings.GetProperty("state").GetString());
                Assert.Equal(engineOrder, Keys(ceilings));
                Assert.All(Consumers(ceilings), x => Assert.Null(RankedLower(x)));
                Assert.All(Consumers(ceilings), x => Assert.Equal(JsonValueKind.Array, x.GetProperty("links").ValueKind));
                Assert.Equal(DarlingMcpHeadroomCeilings.ClassRecordNotReadNote, ceilings.GetProperty("class_rank_note").GetString());
                Assert.Equal("The applied-change class record was not read, so the consumers are in ceiling order.", ceilings.GetProperty("class_rank_note").GetString());
                /* The CPU answer is complete. */
                Assert.Equal(JsonValueKind.Object, root.GetProperty("cpu").ValueKind);
                Assert.Equal(JsonValueKind.Object, root.GetProperty("cpu").GetProperty("headroom").ValueKind);
            }
            finally
            {
                DarlingMcpHeadroomCeilings.TestOnlyBeforeClassRead.Value = null;
            }
        });
    }

    [Fact]
    public async Task TheByteCutDropsTheRankedLowerConsumerFirst()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(Seed(Link.BigForced | Link.SmallSpill), async (postgres, ct) =>
        {
            await MeasuredAsync(postgres, ct, "plan_force", 0.10, 0.12, 0.30);
            var answer = await DarlingMcpHeadroomTools.ComputeProjectionAsync(postgres, BoxServer, 21, 28, 1.0, null, HeadroomCeilingsReadLiveTests.AsOfText, NameClash.StoredNameWins, ct);
            var computed = Assert.IsType<DarlingMcpHeadroomTools.HeadroomComputation>(answer.Computation);
            var section = await DarlingMcpHeadroomCeilings.ReadSectionAsync(
                postgres, BoxId, BoxServer, computed.WindowEnd, 21, 28, computed.Projection, DarlingMcpHeadroomCeilings.ReadSeconds, null, ct);
            var fit = Assert.IsType<DarlingMcpHeadroomCeilings.CeilingsFit>(section.Result);

            var whole = JsonSerializer.SerializeToElement(DarlingMcpHeadroomCeilings.Fitted(fit, int.MaxValue), McpHelpers.JsonOptions);
            var wholeKeys = Keys(whole);
            Assert.Equal(4, wholeKeys.Length);
            Assert.Equal("0x02", wholeKeys[^1]);
            int bytes = JsonSerializer.SerializeToUtf8Bytes(DarlingMcpHeadroomCeilings.Fitted(fit, int.MaxValue), McpHelpers.JsonOptions).Length;

            var cut = JsonSerializer.SerializeToElement(DarlingMcpHeadroomCeilings.Fitted(fit, bytes - 1), McpHelpers.JsonOptions);
            Assert.Equal(wholeKeys[..^1], Keys(cut));
            Assert.DoesNotContain("0x02", Keys(cut));
            Assert.Contains("0x01", Keys(cut));
            Assert.Equal(1, cut.GetProperty("consumers_left_off").GetInt32());
            Assert.StartsWith("1 consumer is listed after the others", whole.GetProperty("class_rank_note").GetString(), StringComparison.Ordinal);
            /* #11179: the cut left no ranked-lower consumer listed, so there is no note to give. */
            Assert.Equal(JsonValueKind.Null, cut.GetProperty("class_rank_note").ValueKind);
        });
    }

    /// <summary>#11179: with two consumers ranked lower, a cut that drops the later one leaves a note that counts and names only the one
    /// still listed.</summary>
    [Fact]
    public async Task ACutThatDropsOneOfTwoRankedLowerConsumers_CountsAndNamesOnlyTheOneStillListed()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(Seed(Link.BigForced | Link.SmallSpill), async (postgres, ct) =>
        {
            await MeasuredAsync(postgres, ct, "plan_force", 0.10, 0.12, 0.30);
            await MeasuredAsync(postgres, ct, "query_change", 0.10, 0.12, 0.30);
            var answer = await DarlingMcpHeadroomTools.ComputeProjectionAsync(postgres, BoxServer, 21, 28, 1.0, null, HeadroomCeilingsReadLiveTests.AsOfText, NameClash.StoredNameWins, ct);
            var computed = Assert.IsType<DarlingMcpHeadroomTools.HeadroomComputation>(answer.Computation);
            var section = await DarlingMcpHeadroomCeilings.ReadSectionAsync(
                postgres, BoxId, BoxServer, computed.WindowEnd, 21, 28, computed.Projection, DarlingMcpHeadroomCeilings.ReadSeconds, null, ct);
            var fit = Assert.IsType<DarlingMcpHeadroomCeilings.CeilingsFit>(section.Result);

            var whole = JsonSerializer.SerializeToElement(DarlingMcpHeadroomCeilings.Fitted(fit, int.MaxValue), McpHelpers.JsonOptions);
            var wholeKeys = Keys(whole);
            Assert.Equal(new[] { "0x02", "0x01" }, wholeKeys[^2..]);
            string wholeNote = whole.GetProperty("class_rank_note").GetString()!;
            Assert.StartsWith("2 consumers are listed after the others because every link they have is a plan_force or query_change change", wholeNote, StringComparison.Ordinal);

            int bytes = JsonSerializer.SerializeToUtf8Bytes(DarlingMcpHeadroomCeilings.Fitted(fit, int.MaxValue), McpHelpers.JsonOptions).Length;
            var cut = JsonSerializer.SerializeToElement(DarlingMcpHeadroomCeilings.Fitted(fit, bytes - 1), McpHelpers.JsonOptions);
            Assert.Equal(wholeKeys[..^1], Keys(cut));
            string note = cut.GetProperty("class_rank_note").GetString()!;
            Assert.StartsWith("1 consumer is listed after the others because every link it has is a plan_force change, and that class delivers far below its ceilings here.", note, StringComparison.Ordinal);
            Assert.DoesNotContain("query_change", note, StringComparison.Ordinal);
            Assert.EndsWith("Its ceiling is unchanged.", note, StringComparison.Ordinal);
        });
    }
}
