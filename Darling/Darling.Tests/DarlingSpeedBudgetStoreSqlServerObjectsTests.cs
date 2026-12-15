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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the class reads the seed the shared DarlingSpeedBudgetSeedFixture builds (its own database on the DARLING_TEST_PG cluster,
   dropped through LiveStoreCleanup.RunOwnedAsync). #11715 phase 2, part F3b. */

/// <summary>The tag, schema history, finding and known pattern reads the first-call pass times answer with data on the seeded store, not an empty read.</summary>
public sealed class DarlingSpeedBudgetStoreSqlServerObjectsTests : IClassFixture<DarlingSpeedBudgetSeedFixture>
{
    private static readonly string[] HollowStatuses = ["empty", "unavailable", "not_collected", "precondition", "error", "invalid"];

    private static readonly CancellationToken Ct = CancellationToken.None;

    private readonly DarlingSpeedBudgetSeedFixture _fixture;

    public DarlingSpeedBudgetStoreSqlServerObjectsTests(DarlingSpeedBudgetSeedFixture fixture) => _fixture = fixture;

    private DarlingSeeded Seeded
    {
        get
        {
            Assert.SkipWhen(_fixture.Seeded is null, "Set DARLING_TEST_PG to a Postgres connection string to run the speed-budget seed tests.");
            return _fixture.Seeded!;
        }
    }

    private static void AssertData(string tool, string json)
    {
        using var document = JsonDocument.Parse(json);
        var status = document.RootElement.ValueKind == JsonValueKind.Object && document.RootElement.TryGetProperty("status", out var s) ? s.GetString() : null;
        Assert.True(status is null || Array.IndexOf(HollowStatuses, status) < 0, $"{tool} answered {status}: {json[..Math.Min(json.Length, 300)]}");
    }

    private static async Task<long> CountAsync(NpgsqlDataSource dataSource, string sql)
    {
        await using var command = dataSource.CreateCommand(sql);
        return Convert.ToInt64(await command.ExecuteScalarAsync(Ct) ?? 0L, System.Globalization.CultureInfo.InvariantCulture);
    }

    [Fact]
    public async Task TheTagRollupAndTheTagRuleDryRun_AnswerWithData_AndTheSightingsAreOfHashesTheQueryFamiliesHold()
    {
        var seeded = Seeded;
        await using var dataSource = NpgsqlDataSource.Create(seeded.ConnectionString);
        var busy = seeded.Servers.First(s => s.Kind == DarlingSeededServerKind.Busy);

        AssertData("get_resource_use_by_tag", await DarlingMcpQueryTagRollupTools.GetResourceUseByTag(dataSource, busy.ServerName, 24, cancellationToken: Ct));
        var dryRun = await DarlingMcpQueryTagRuleTools.TestQueryTagRule(dataSource, field: "text_tag", server_id: busy.ServerId, cancellationToken: Ct);
        AssertData("test_query_tag_rule", dryRun);
        using (var document = JsonDocument.Parse(dryRun))
        {
            /* A dry run over sightings no tag comment names answers ok with no match, which times a read that found nothing to tag. */
            Assert.True(document.RootElement.GetProperty("keys_matched").GetInt32() > 0, dryRun[..Math.Min(dryRun.Length, 300)]);
        }

        /* A sighting that names no hash the query families hold would tag nothing the rollup reads. */
        var joined = await CountAsync(dataSource,
            $"SELECT count(*) FROM collect.query_tag_sightings AS t WHERE t.server_id = {busy.ServerId} AND t.key_kind = 'hash' "
            + $"AND EXISTS (SELECT 1 FROM collect.query_stats AS q WHERE q.server_id = {busy.ServerId} AND q.query_hash = t.key)");
        Assert.True(joined > 0, "No tag sighting of the busy server matches a query_stats hash.");
    }

    [Fact]
    public async Task TheSchemaChangesAndTheObjectDefinitionReads_AnswerWithData_ForTheGenericAndTheInventoryNames()
    {
        var seeded = Seeded;
        await using var dataSource = NpgsqlDataSource.Create(seeded.ConnectionString);
        var busy = seeded.Servers.First(s => s.Kind == DarlingSeededServerKind.Busy);

        AssertData("get_schema_changes", await DarlingMcpSchemaTools.GetSchemaChanges(dataSource, server_name: busy.ServerName, hours_back: 24, cancellationToken: Ct));
        AssertData("get_schema_changes (7d)", await DarlingMcpSchemaTools.GetSchemaChanges(dataSource, server_name: busy.ServerName, hours_back: 168, cancellationToken: Ct));

        /* The generic object names are what a read keyed on the busiest object name asks for, and the inventory names are what the harness picks first. */
        foreach (var objectName in new[] { "object_name_22", "Orders1" })
        {
            AssertData("get_object_definition " + objectName, await DarlingMcpSchemaTools.GetObjectDefinition(dataSource, "SeedDb000", objectName, busy.ServerName, cancellationToken: Ct));
        }
    }

    [Fact]
    public async Task TheFindingsAndTheKnownPatternReads_FindRowsInTheShapeTheyFilterOn()
    {
        var seeded = Seeded;
        await using var dataSource = NpgsqlDataSource.Create(seeded.ConnectionString);
        AssertData("get_known_patterns", await DarlingMcpKnownPatternTools.GetKnownPatterns(dataSource, cancellationToken: Ct));

        foreach (var server in seeded.Servers.Where(s => s.Kind != DarlingSeededServerKind.PostgreSql))
        {
            var recent = await CountAsync(dataSource,
                $"SELECT count(*) FROM analysis_findings WHERE server_id = {server.ServerId} AND analysis_time > now() AT TIME ZONE 'UTC' - INTERVAL '24 hours'");
            Assert.True(recent > 0, $"{server.ServerName} holds no finding from the last day.");
        }
    }
}
