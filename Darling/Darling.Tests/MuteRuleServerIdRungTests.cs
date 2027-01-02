/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json.Nodes;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>The mute rule's store server id against a live store, split out so only this one test serializes
/// with the other classes that write the shared store: the production mute-rule store round-trips the column.</summary>
[Collection("live-postgres")]
public sealed class MuteRuleServerIdLivePostgresTests
{
    /// <summary>Two people save the same opened rule at once: one save lands and the other is a 409. A repeat with the stored values lands.</summary>
    [Fact]
    public async Task TwoSavesOfTheSameOpenedRule_OneIsRefused()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live mute-rule save test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(connectionString!);
        var store = new PgMuteRuleStore(postgres);
        var rule = new MuteRule
        {
            Id = "mute-opened-" + Guid.NewGuid().ToString("N"), ServerName = "opened-host", MetricName = "High CPU", CreatedAtUtc = DateTime.UtcNow,
            ExpiresAtUtc = DateTime.UtcNow.AddDays(1), RecurDays = null, RecurStartTime = new TimeOnly(1, 0), RecurEndTime = new TimeOnly(2, 0), RecurTimeZone = "UTC",
        };

        async Task<int> SaveAsync(MuteRule opened, string reason)
        {
            var body = new JsonObject { ["reason"] = reason, ["opened"] = DarlingMcpAlertTools.BuildMuteRuleWithState(opened, DateTime.UtcNow) };
            return DarlingWebEndpoints.MuteRuleEnvelopeStatus(await DarlingMcpAlertTools.UpdateOpenedMuteRuleAsync(postgres, rule.Id, body.ToJsonString()));
        }

        try
        {
            await store.InsertAsync(rule);
            var opened = (await DarlingMcpAlertTools.FindRuleAsync(store, rule.Id))!;

            var answers = await Task.WhenAll(SaveAsync(opened, "first"), SaveAsync(opened, "second"));
            Assert.Equal([200, 409], answers.Order());

            var stored = (await DarlingMcpAlertTools.FindRuleAsync(store, rule.Id))!;
            await store.SetEnabledAsync(rule.Id, false);
            Assert.Equal(200, await SaveAsync(stored, "third"));
            Assert.Equal("third", (await DarlingMcpAlertTools.FindRuleAsync(store, rule.Id))!.Reason);
        }
        finally
        {
            await store.DeleteAsync(rule.Id);
        }
    }

    /// <summary>Live round trip through the production store: an id-keyed rule reads back its id, a name-keyed rule
    /// reads back null, and an UPDATE can set and clear it.</summary>
    [Fact]
    public async Task PgMuteRuleStore_RoundTripsServerId_AndNullForALegacyRule()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live mute-rule server_id round trip.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(connectionString!);
        var store = new PgMuteRuleStore(postgres);

        var keyed = new MuteRule { Id = "mute-sid-" + Guid.NewGuid().ToString("N"), ServerId = 42, ServerName = "label-only", Reason = "sid round-trip" };
        var legacy = new MuteRule { Id = "mute-sid-" + Guid.NewGuid().ToString("N"), ServerName = "label-only", Reason = "sid round-trip" };

        var bodySucceeded = false;
        try
        {
            await store.InsertAsync(keyed);
            await store.InsertAsync(legacy);

            var loaded = await store.LoadAllAsync();
            Assert.Equal(42, loaded.Single(r => r.Id == keyed.Id).ServerId);
            Assert.Null(loaded.Single(r => r.Id == legacy.Id).ServerId);

            keyed.ServerId = null;
            legacy.ServerId = 7;
            await store.UpdateAsync(keyed);
            await store.UpdateAsync(legacy);
            loaded = await store.LoadAllAsync();
            Assert.Null(loaded.Single(r => r.Id == keyed.Id).ServerId);
            Assert.Equal(7, loaded.Single(r => r.Id == legacy.Id).ServerId);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunOwnedAsync(bodySucceeded, async () =>
            {
                await store.DeleteAsync(keyed.Id);
                await store.DeleteAsync(legacy.Id);
            });
        }
    }
}

/// <summary>The MCP surface of the id-keyed mute rule: the payload carries <c>server_id</c>, create takes an optional
/// one that must be a monitored server's id, and update can move it.</summary>
public sealed class MuteRuleServerIdMcpTests
{
    private static Task<string?> Known(int id) => Task.FromResult<string?>(id == 7 ? "Display Seven" : null);

    private static Task<string> Create(FakeMuteRuleStore store, string? serverName, int? serverId) =>
        DarlingMcpAlertTools.CreateMuteRuleOver(store, serverName, null, null, null, null, null, "r", null, serverId, Known);

    [Fact]
    public async Task Create_WithAKnownServerId_StoresIt_AndLabelsTheRuleWithTheDisplayName()
    {
        var store = new FakeMuteRuleStore();
        var result = await Create(store, null, 7);

        Assert.Equal("created", DarlingMcpTestData.StatusOf(result));
        var payload = JsonNode.Parse(result)!["mute_rule"]!;
        Assert.Equal(7, (int)payload["server_id"]!);
        Assert.Equal("Display Seven", (string)payload["server_name"]!);
        Assert.Equal(7, store.Row((string)payload["id"]!)!.ServerId);
    }

    [Fact]
    public async Task Create_WithAServerIdAndAnotherLabel_StoresTheRegisteredName()
    {
        var store = new FakeMuteRuleStore();
        var result = await Create(store, "my label", 7);

        var payload = JsonNode.Parse(result)!["mute_rule"]!;
        Assert.Equal(7, (int)payload["server_id"]!);
        Assert.Equal("Display Seven", (string)payload["server_name"]!);
    }

    [Fact]
    public async Task ARuleWithAnId_NeverHoldsAnotherServersName()
    {
        static Task<string?> Names(int id) => Task.FromResult(id switch { 7 => "Display Seven", 8 => "Display Eight", _ => null });
        static Task<int?> Ids(string name, int own) => Task.FromResult<int?>(name switch { "Display Seven" => 7, "Display Eight" => 8, _ => null });
        var store = new FakeMuteRuleStore().Seed(new MuteRule { Id = "r1", ServerId = 7, ServerName = "Display Seven", CreatedAtUtc = DateTime.UtcNow });

        var tool = await DarlingMcpAlertTools.CreateMuteRuleOver(store, "Display Eight", null, null, null, null, null, "r", null, 7, Names, serverIdLookup: Ids);
        var web = await DarlingMcpAlertTools.CreateMuteRuleCore(store, "{\"server_id\":7,\"server_name\":\"Display Eight\"}", Names, Ids);
        var update = await DarlingMcpAlertTools.UpdateMuteRuleCore(store, "r1", "{\"server_id\":7,\"server_name\":\"Display Eight\"}", Names, Ids);
        Assert.All(new[] { tool, web, update }, answer => Assert.Equal("invalid", DarlingMcpTestData.StatusOf(answer)));
        Assert.Equal(1, store.Count);

        var moved = await DarlingMcpAlertTools.UpdateMuteRuleCore(store, "r1", "{\"server_id\":8}", Names, Ids);
        Assert.Equal((8, "Display Eight"), (store.Row("r1")!.ServerId, store.Row("r1")!.ServerName));

        var undo = (string)JsonNode.Parse(moved)!["undo"]!["arguments"]!["changes_json"]!;
        await DarlingMcpAlertTools.UpdateMuteRuleCore(store, "r1", undo, Names, Ids);
        Assert.Equal((7, "Display Seven"), (store.Row("r1")!.ServerId, store.Row("r1")!.ServerName));

        await DarlingMcpAlertTools.UpdateMuteRuleCore(store, "r1", "{\"server_name\":\"Display Eight\"}", Names, Ids);
        Assert.Equal((8, "Display Eight"), (store.Row("r1")!.ServerId, store.Row("r1")!.ServerName));
    }

    [Fact]
    public async Task Create_WithAnUnknownServerId_IsRefused_AndWritesNothing()
    {
        var store = new FakeMuteRuleStore();
        var result = await Create(store, null, 999);

        Assert.Equal("invalid", DarlingMcpTestData.StatusOf(result));
        Assert.Equal(0, store.Count);
    }

    [Fact]
    public async Task Create_WithoutAServerId_LeavesItNull_AndIsStillNameKeyed()
    {
        var store = new FakeMuteRuleStore();
        var result = await Create(store, "legacy-name", null);

        var payload = JsonNode.Parse(result)!["mute_rule"]!;
        Assert.Null(payload["server_id"]);
        Assert.Equal("legacy-name", (string)payload["server_name"]!);
    }

    [Fact]
    public async Task Update_CanSetAndClearServerId()
    {
        var seed = new MuteRule { Id = "r1", ServerName = "n", CreatedAtUtc = DateTime.UtcNow };
        var store = new FakeMuteRuleStore().Seed(seed);

        var set = await DarlingMcpAlertTools.UpdateMuteRuleCore(store, "r1", "{\"server_id\":7}", Known);
        Assert.Equal("updated", DarlingMcpTestData.StatusOf(set));
        Assert.Equal(7, store.Row("r1")!.ServerId);

        var same = await DarlingMcpAlertTools.UpdateMuteRuleCore(store, "r1", "{\"server_id\":7}", Known);
        Assert.Equal("unchanged", DarlingMcpTestData.StatusOf(same));

        var cleared = await DarlingMcpAlertTools.UpdateMuteRuleCore(store, "r1", "{\"server_id\":null}");
        Assert.Equal("updated", DarlingMcpTestData.StatusOf(cleared));
        Assert.Null(store.Row("r1")!.ServerId);

        var bad = await DarlingMcpAlertTools.UpdateMuteRuleCore(store, "r1", "{\"server_id\":\"seven\"}");
        Assert.Equal("invalid", DarlingMcpTestData.StatusOf(bad));
    }

    [Fact]
    public async Task UpdateCore_AnUnknownServerId_IsRefused_AndTheRuleIsUnchanged()
    {
        var seed = new MuteRule { Id = "r1", ServerName = "n", CreatedAtUtc = DateTime.UtcNow };
        var store = new FakeMuteRuleStore().Seed(seed);

        var result = await DarlingMcpAlertTools.UpdateMuteRuleCore(store, "r1", "{\"server_id\":99}", Known);

        Assert.Equal("invalid", DarlingMcpTestData.StatusOf(result));
        Assert.Null(store.Row("r1")!.ServerId);
    }

    [Fact]
    public async Task CreateCore_TheWebBody_RefusesAnUnknownServerId_AndLabelsAKnownOneFromTheRegistry()
    {
        /* The web route's create runs this Core over a JSON body, so a server_id there is held to the same
           rule as the MCP tool's: a rule keyed on an id no server has would mute nothing. */
        var store = new FakeMuteRuleStore();

        var unknown = await DarlingMcpAlertTools.CreateMuteRuleCore(store, "{\"server_id\":99}", Known);
        Assert.Equal("invalid", DarlingMcpTestData.StatusOf(unknown));
        Assert.Equal(0, store.Count);

        var known = await DarlingMcpAlertTools.CreateMuteRuleCore(store, "{\"server_id\":7}", Known);
        Assert.Equal("created", DarlingMcpTestData.StatusOf(known));
        var payload = JsonNode.Parse(known)!["mute_rule"]!;
        var row = store.Row((string)payload["id"]!)!;
        Assert.Equal(7, row.ServerId);
        Assert.Equal("Display Seven", row.ServerName);
    }


    [Fact]
    public async Task ARepeatedCreate_WithADifferentServerId_IsADifferentRule()
    {
        var store = new FakeMuteRuleStore();
        await DarlingMcpAlertTools.CreateMuteRuleOver(store, "same", null, null, null, null, null, "r", null, 7, Known);
        var other = await DarlingMcpAlertTools.CreateMuteRuleOver(store, "same", null, null, null, null, null, "r", null, null, Known);

        Assert.Equal("created", DarlingMcpTestData.StatusOf(other));
        Assert.Equal(2, store.Count);
    }
}
