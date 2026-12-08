/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10977: save_perfcast_projection keeps the plan_risk section as get_headroom_projection answers it at the save's as_of, in
/// detail.plan_risk, and get_saved_perfcast_projections with projection_id answers it from the save in the live section's shape. A plan_risk
/// read that fails at save keeps plan_risk_note and the save succeeds, and a projection saved with neither answers plan_risk_not_saved.
/// </summary>
[Collection("live-postgres")]
public sealed class PerfCastSavedPlanRiskLiveTests
{
    private static int BoxId => HeadroomCeilingsReadLiveTests.BoxId;
    private const string BoxServer = HeadroomCeilingsReadLiveTests.BoxServer;
    private static DateTime AsOf => HeadroomCeilingsReadLiveTests.AsOf;

    /// <summary>A Wednesday inside the 21-day lookback, where the candidate row is collected.</summary>
    private static readonly DateTime Matched = new(2026, 11, 25, 14, 0, 0, DateTimeKind.Utc);

    /// <summary>The whole lookback's CPU, and one query_stats row whose stored plan crosses at 1.3x, so plan_risk lists one query.</summary>
    private static async Task SeedAsync(NpgsqlConnection c, CancellationToken ct)
    {
        /* A saved projection's header references the server's registry row, as on a service-run store. */
        await DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO config.config_monitored_servers (server_id, name, host) VALUES ($1, $2, 'h1')", BoxId, BoxServer);
        await HeadroomCeilingsReadLiveTests.CpuAsync(c, ct, BoxId, BoxServer, 60);
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds, query_plan_xml, max_grant_kb)
VALUES (1, $3, $1, $2, 'db', '0xE01', '0xE01', 50000000, 50000000, 10, 3600, $4, 2048)",
            BoxId, BoxServer, DarlingMcpTestData.Naive(Matched.AddMinutes(30)), HeadroomPlanRiskReadLiveTests.CrossingPlanXml);
    }

    private static JsonElement Parse(string json) => JsonDocument.Parse(json).RootElement;

    /// <summary>A save at 1x as of <see cref="AsOf"/>, asserted saved with the whole reply as the failure text.</summary>
    private static async Task<JsonElement> SaveAsync(NpgsqlDataSource postgres, CancellationToken ct, CapturingTestLogger? logger = null)
    {
        var json = await DarlingMcpPerfCastSaveTools.SavePerfCastProjectionAsync(postgres, BoxServer, null, 21, 28, 1.0, null, AsOf, logger, ct);
        var root = Parse(json);
        Assert.True(root.TryGetProperty("status", out var status) && status.GetString() == "saved", json);
        return root;
    }

    private static async Task<JsonElement> SavedDetailAsync(NpgsqlDataSource postgres, long id, CancellationToken ct)
    {
        await using var command = postgres.CreateCommand("SELECT detail::text FROM config.perfcast_saved_projections WHERE projection_id = $1");
        command.Parameters.AddWithValue(id);
        return Parse((string)(await command.ExecuteScalarAsync(ct))!);
    }

    /// <summary>The one-projection saved read, asserted to carry plan_risk with the whole reply as the failure text.</summary>
    private static async Task<JsonElement> SavedReadAsync(NpgsqlDataSource postgres, long id, CancellationToken ct)
    {
        var json = await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(postgres, BoxServer, id, AsOf, ct);
        var root = Parse(json);
        Assert.True(root.TryGetProperty("plan_risk", out _), json);
        return root;
    }

    /// <summary>The JSON with every object's properties in ordinal order: jsonb keeps its own key order, so equal sections are compared
    /// this way.</summary>
    private static string Canonical(JsonElement element) => Sorted(JsonNode.Parse(element.GetRawText()))?.ToJsonString() ?? "null";

    private static JsonNode? Sorted(JsonNode? node) => node switch
    {
        JsonObject o => new JsonObject(o.OrderBy(p => p.Key, StringComparer.Ordinal).Select(p => new System.Collections.Generic.KeyValuePair<string, JsonNode?>(p.Key, Sorted(p.Value)))),
        JsonArray a => new JsonArray(a.Select(Sorted).ToArray()),
        null => null,
        _ => JsonNode.Parse(node.ToJsonString()),
    };

    [Fact]
    public async Task ASaveKeepsPlanRiskAsLiveAnswersIt_AndTheSavedReadAnswersItInTheLiveShape()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(SeedAsync, async (postgres, ct) =>
        {
            var live = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 21, as_of: HeadroomCeilingsReadLiveTests.AsOfText, cancellationToken: ct))
                .GetProperty("plan_risk");
            Assert.Equal("plan_risk", live.GetProperty("state").GetString());

            var saved = await SaveAsync(postgres, ct);
            Assert.Equal("saved", saved.GetProperty("status").GetString());
            Assert.Equal(JsonValueKind.Null, saved.GetProperty("plan_risk_note").ValueKind);
            long id = saved.GetProperty("projection_id").GetInt64();

            var detail = await SavedDetailAsync(postgres, id, ct);
            Assert.True(detail.TryGetProperty("plan_risk", out var planRisk), detail.GetRawText());
            Assert.Equal(JsonValueKind.Null, detail.GetProperty("plan_risk_note").ValueKind);
            var query = Assert.Single(planRisk.GetProperty("queries").EnumerateArray());
            Assert.Equal("0xE01", query.GetProperty("query_hash").GetString());
            Assert.Equal(1.3m, query.GetProperty("crossing_multiplier").GetDecimal());
            Assert.Equal("crosses_with_growth", query.GetProperty("state").GetString());
            Assert.Equal(52428, query.GetProperty("line").GetProperty("kb").GetInt64());
            Assert.Equal(0, planRisk.GetProperty("queries_left_off").GetInt32());
            Assert.Equal(Canonical(live), Canonical(planRisk));

            /* The saved read answers the saved section in the live shape, and the listed detail does not carry it twice. */
            var read = await SavedReadAsync(postgres, id, ct);
            Assert.Equal(Canonical(live), Canonical(read.GetProperty("plan_risk")));
            Assert.False(read.GetProperty("projection").GetProperty("detail").TryGetProperty("plan_risk", out _));
        });
    }

    [Fact]
    public async Task ASaveWhoseSpillsWereNotRead_KeepsSpillsReadFalse_AndTheSavedReadAnswersItAsLive()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(SeedAsync, async (postgres, ct) =>
        {
            /* #11039: the spills read holds until its own 1 s deadline trips, at the live read and at the save alike. */
            DarlingMcpHeadroomPlanRisk.TestOnlyBeforeSpillsRead.Value = token => new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously).Task.WaitAsync(token);
            DarlingMcpHeadroomPlanRisk.TestOnlySpillsReadDeadline.Value = TimeSpan.FromSeconds(1);
            try
            {
                var live = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, BoxServer, lookback_days: 21, as_of: HeadroomCeilingsReadLiveTests.AsOfText, cancellationToken: ct))
                    .GetProperty("plan_risk");
                Assert.Equal("plan_risk", live.GetProperty("state").GetString());
                Assert.False(live.GetProperty("spills_read").GetBoolean());

                var saved = await SaveAsync(postgres, ct);
                long id = saved.GetProperty("projection_id").GetInt64();
                var planRisk = (await SavedDetailAsync(postgres, id, ct)).GetProperty("plan_risk");
                Assert.False(planRisk.GetProperty("spills_read").GetBoolean());
                Assert.Contains(planRisk.GetProperty("assumptions").EnumerateArray(), a => a.GetProperty("key").GetString() == "spills_not_read");

                var read = (await SavedReadAsync(postgres, id, ct)).GetProperty("plan_risk");
                Assert.False(read.GetProperty("spills_read").GetBoolean());
                Assert.Equal(Canonical(live), Canonical(read));
            }
            finally
            {
                DarlingMcpHeadroomPlanRisk.TestOnlyBeforeSpillsRead.Value = null;
                DarlingMcpHeadroomPlanRisk.TestOnlySpillsReadDeadline.Value = null;
            }
        });
    }

    [Fact]
    public async Task APlanRiskReadThatFailsAtSave_SavesTheNote_AndTheSaveSucceeds_AndTheSavedReadSaysFailedAtSave()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(SeedAsync, async (postgres, ct) =>
        {
            JsonElement saved;
            var logger = new CapturingTestLogger();
            DarlingMcpHeadroomPlanRisk.TestOnlyBeforePlanParse.Value = _ => Task.FromException(new InvalidOperationException("seam"));
            try
            {
                saved = await SaveAsync(postgres, ct, logger);
            }
            finally
            {
                DarlingMcpHeadroomPlanRisk.TestOnlyBeforePlanParse.Value = null;
            }

            /* The failure's warning line names the tool that read the section, the save, not get_headroom_projection. */
            var warning = Assert.Single(logger.Lines, l => l.Contains("the plan risk read", StringComparison.Ordinal));
            Assert.StartsWith("Warning: save_perfcast_projection: the plan risk read for server ", warning, StringComparison.Ordinal);

            const string note = "Saved with no plan_risk, because its read failed or ran past its time: The plan risk read failed (InvalidOperationException), so no plan risks are given. The CPU answer is complete.";
            Assert.Equal("saved", saved.GetProperty("status").GetString());
            Assert.Equal(note, saved.GetProperty("plan_risk_note").GetString());
            long id = saved.GetProperty("projection_id").GetInt64();

            var detail = await SavedDetailAsync(postgres, id, ct);
            Assert.Equal(note, detail.GetProperty("plan_risk_note").GetString());
            Assert.Equal(JsonValueKind.Null, detail.GetProperty("plan_risk").ValueKind);

            var section = (await SavedReadAsync(postgres, id, ct)).GetProperty("plan_risk");
            Assert.Equal(DarlingMcpSavedPlanRisk.StateFailedAtSave, section.GetProperty("state").GetString());
            Assert.Equal(note, section.GetProperty("sentence").GetString());
            Assert.Equal(0, section.GetProperty("queries").GetArrayLength());
        });
    }

    [Fact]
    public async Task AProjectionSavedBeforeSavesKeptPlanRisk_AnswersPlanRiskNotSaved()
    {
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(SeedAsync, async (postgres, ct) =>
        {
            long id = (await SaveAsync(postgres, ct)).GetProperty("projection_id").GetInt64();
            /* A save from before this change: its detail holds neither key. */
            await using (var command = postgres.CreateCommand("UPDATE config.perfcast_saved_projections SET detail = detail - 'plan_risk' - 'plan_risk_note' WHERE projection_id = $1"))
            {
                command.Parameters.AddWithValue(id);
                Assert.Equal(1, await command.ExecuteNonQueryAsync(ct));
            }

            var section = (await SavedReadAsync(postgres, id, ct)).GetProperty("plan_risk");
            Assert.Equal(DarlingMcpSavedPlanRisk.StatePlanRiskNotSaved, section.GetProperty("state").GetString());
            Assert.Contains("saved before saves kept the plan_risk section", section.GetProperty("sentence").GetString(), StringComparison.Ordinal);
            Assert.Equal(0, section.GetProperty("queries").GetArrayLength());
            Assert.Equal(0, section.GetProperty("queries_left_off").GetInt32());
        });
    }
}
