/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Darling web click-through, FinOps on a PostgreSQL target, run under Node (<c>finops-postgres-target-harness.mjs</c>): a
/// bare FinOps visit opens on the first SQL Server target in the sidebar's order, the server list says which targets are
/// PostgreSQL, and a panel that does not apply to a PostgreSQL target says one short line instead of the gate paragraph (a
/// SQL Server target keeps the server's own sentence). Node is skipped when it is not installed.
/// </summary>
public sealed class FinOpsPostgresTargetTests
{
    private const string Gate = "Collector query_stats is not collected for PostgreSQL targets; this server uses pg_stat_statements instead, which has none of these figures and is read on the PostgreSQL pages.";

    private static readonly string Registry = JsonSerializer.Serialize(new object[]
    {
        new { server_name = "AA-PG", display_name = "AA-PG", engine_kind = "postgres" },
        new { server_name = "BB-AURORA", display_name = "BB-AURORA", engine_kind = "aurora-postgres" },
        new { server_name = "CC-SQL", display_name = "CC-SQL", engine_kind = "sqlserver" },
        new { server_name = "DD-SQL", display_name = "DD-SQL", engine_kind = (string?)null },
        new { server_name = "10.0.0.9", display_name = "DD-SQL", engine_kind = (string?)null },
    });

    private static readonly string OnlyPostgres = JsonSerializer.Serialize(new object[]
    {
        new { server_name = "AA-PG", display_name = "AA-PG", engine_kind = "postgres" },
        new { server_name = "ZZ-PG", display_name = "ZZ-PG", engine_kind = "postgres" },
    });

    private static readonly string OnlyPostgresAndAurora = JsonSerializer.Serialize(new object[]
    {
        new { server_name = "AA-PG", display_name = "AA-PG", engine_kind = "postgres" },
        new { server_name = "BB-AURORA", display_name = "BB-AURORA", engine_kind = "aurora-postgres" },
    });

    private static readonly object Refused = new { status = "not_collected", message = Gate };

    private static readonly string PanelReads = JsonSerializer.Serialize(new Dictionary<string, object>
    {
        ["get_finops"] = Refused,
        ["get_finops_recommendations"] = Refused,
    });

    private static readonly object RefusedSection = new { status = "not_collected", message = Gate, rows = Array.Empty<object>() };

    private static readonly string OptimizationReads = JsonSerializer.Serialize(new Dictionary<string, object>
    {
        ["get_finops"] = new
        {
            idle_databases = RefusedSection, tempdb_pressure = RefusedSection, wait_categories = RefusedSection,
            expensive_queries = RefusedSection, memory_grant_efficiency = RefusedSection,
        },
    });

    private static readonly string OutlineReads = JsonSerializer.Serialize(new Dictionary<string, object> { ["get_finops"] = Refused });

    private const string NoInventory = "No configured server has a collected server_properties snapshot yet, so there is no inventory to show.";

    private static readonly string InventoryReads = JsonSerializer.Serialize(
        new Dictionary<string, object> { ["get_finops_inventory"] = new { status = "empty", message = NoInventory } });

    private static readonly string UtilizationAndLockingReads = JsonSerializer.Serialize(new Dictionary<string, object>
    {
        ["get_finops"] = Refused,
        ["get_cpu_utilization"] = Refused,
        ["get_memory_stats"] = Refused,
        ["get_database_sizes"] = Refused,
        ["get_object_locking"] = Refused,
    });

    private const string ScopedSession = """{"can_edit":false,"scoped":true}""";
    private const string UnscopedSession = """{"can_edit":false,"scoped":false}""";

    private static readonly string[] PanelTabs =
        ["high-impact", "application-connections", "database-resources", "database-sizes", "recommendations", "index-analysis"];

    /* Every page the tests ask Run for. A page missing here fails its test. */
    private static readonly NodeScenarios Pages = new("finops-postgres-target-harness.mjs",
    [
        Page("open", Registry),
        Page("open", OnlyPostgres),
        Page("strips", "[]", tab: "utilization", session: ScopedSession),
        Page("strips", "[]", tab: "utilization", session: UnscopedSession),
        .. PanelTabs.SelectMany(tab => new[] { "AA-PG", "CC-SQL" }.Select(server => Page("strips", Registry, PanelReads, server, tab))),
        Page("strips", Registry, OptimizationReads, "AA-PG", "optimization"),
        Page("strips", Registry, OptimizationReads, "CC-SQL", "optimization"),
        Page("outline", Registry, OutlineReads, "AA-PG", "utilization"),
        Page("strips", OnlyPostgresAndAurora, InventoryReads, "AA-PG", "server-inventory"),
        Page("strips", Registry, InventoryReads, "CC-SQL", "server-inventory"),
        Page("strips", Registry, UtilizationAndLockingReads, "AA-PG", "utilization"),
        Page("strips", Registry, UtilizationAndLockingReads, "AA-PG", "locking"),
    ]);

    private static string Page(string scenario, string registry, string reads = "{}", string server = "", string tab = "", string? session = null)
        => $$"""{"scenario":"{{scenario}}","registry":{{registry}},"reads":{{reads}},"server":"{{server}}","tab":"{{tab}}","session":{{session ?? "null"}}}""";

    private static JsonElement Run(string scenario, string registry, string reads = "{}", string server = "", string tab = "", string? session = null)
    {
        using var doc = JsonDocument.Parse(Pages.Output(Page(scenario, registry, reads, server, tab, session)));
        var result = doc.RootElement.Clone();
        Assert.Empty(result.GetProperty("rejections").EnumerateArray());
        return result;
    }

    private static string[] Strings(JsonElement e) => e.EnumerateArray().Select(x => x.GetString()!).ToArray();

    [Fact]
    public void ABareFinOpsVisit_OpensOnTheFirstSqlServerTarget_AndTheListNamesThePostgresOnes()
    {
        var r = Run("open", Registry);

        Assert.Equal("CC-SQL", r.GetProperty("selected").GetString());
        Assert.Equal(["AA-PG (PostgreSQL)", "BB-AURORA (PostgreSQL)", "CC-SQL", "DD-SQL", "DD-SQL (10.0.0.9)"], Strings(r.GetProperty("options")));
    }

    /// <summary>#7988: an empty server list is a scoped session's grant and any other session's registry, and the page says which.
    /// A scoped reader whose tags map to no server is not told the store has no servers.</summary>
    [Theory]
    [InlineData(ScopedSession, "No servers are in this token's scope.")]
    [InlineData(UnscopedSession, "No servers are registered yet.")]
    public void AnEmptyServerList_NamesTheScopeForAScopedSession_AndTheRegistryForAnyOther(string session, string sentence)
    {
        var strips = Strings(Run("strips", "[]", tab: "utilization", session: session).GetProperty("strips"));

        Assert.Equal([sentence], strips);
    }

    [Fact]
    public void ABareFinOpsVisit_WithOnlyPostgresTargets_StillOpensOnTheFirstOne()
    {
        Assert.Equal("AA-PG", Run("open", OnlyPostgres).GetProperty("selected").GetString());
    }

    [Theory]
    [InlineData("high-impact")]
    [InlineData("application-connections")]
    [InlineData("database-resources")]
    [InlineData("database-sizes")]
    [InlineData("recommendations")]
    [InlineData("index-analysis")]
    public void APanelThatDoesNotApplyToAPostgresTarget_SaysOneShortLine(string tab)
    {
        var pg = Strings(Run("strips", Registry, PanelReads, "AA-PG", tab).GetProperty("strips"));
        Assert.Contains("Not collected for PostgreSQL", pg);
        Assert.DoesNotContain(pg, s => s.Contains("pg_stat_statements"));

        // The same answer for a SQL Server target keeps the server's own sentence.
        var sql = Strings(Run("strips", Registry, PanelReads, "CC-SQL", tab).GetProperty("strips"));
        Assert.Contains(Gate, sql);
        Assert.DoesNotContain("Not collected for PostgreSQL", sql);
    }

    [Fact]
    public void TheSectionsOfOptimization_OnAPostgresTarget_SayOneShortLineEach()
    {
        var pg = Strings(Run("strips", Registry, OptimizationReads, "AA-PG", "optimization").GetProperty("strips"));
        Assert.DoesNotContain(pg, s => s.Contains("pg_stat_statements"));
        Assert.True(pg.Count(s => s == "Not collected for PostgreSQL") >= 5, string.Join(" | ", pg));

        var sql = Strings(Run("strips", Registry, OptimizationReads, "CC-SQL", "optimization").GetProperty("strips"));
        Assert.True(sql.Count(s => s == Gate) >= 5, string.Join(" | ", sql));
    }

    /// <summary>#8555: the strip a Utilization section draws for a PostgreSQL target sits under that section's own heading.</summary>
    [Fact]
    public void TheUtilizationStrips_OnAPostgresTarget_CarryTheirPanelTitles()
    {
        var nodes = Strings(Run("outline", Registry, OutlineReads, "AA-PG", "utilization").GetProperty("nodes"));

        foreach (var title in new[] { "h3: Utilization Efficiency", "h3: Top Databases by Total CPU" })
        {
            var at = Array.IndexOf(nodes, title);
            Assert.True(at >= 0, title + " is missing: " + string.Join(" | ", nodes));
            Assert.Equal("strip: Not collected for PostgreSQL", nodes[at + 1]);
        }
    }

    /// <summary>#8555: Server Inventory on a store with only PostgreSQL targets says "Not collected for PostgreSQL", not "yet": no snapshot is coming.</summary>
    [Fact]
    public void ServerInventory_OnAStoreWithOnlyPostgresTargets_DoesNotPromiseASnapshot()
    {
        var pg = Strings(Run("strips", OnlyPostgresAndAurora, InventoryReads, "AA-PG", "server-inventory").GetProperty("strips"));
        Assert.Contains("Not collected for PostgreSQL", pg);
        Assert.DoesNotContain(pg, s => s.Contains("yet"));

        // A store with a SQL Server target could still have a snapshot to come, so it keeps the sentence.
        var mixed = Strings(Run("strips", Registry, InventoryReads, "CC-SQL", "server-inventory").GetProperty("strips"));
        Assert.Contains(NoInventory, mixed);
    }

    [Fact]
    public void ThePanelsOfUtilizationAndLocking_OnAPostgresTarget_SayOneShortLine()
    {
        foreach (var tab in new[] { "utilization", "locking" })
        {
            var pg = Strings(Run("strips", Registry, UtilizationAndLockingReads, "AA-PG", tab).GetProperty("strips"));
            Assert.DoesNotContain(pg, s => s.Contains("pg_stat_statements"));
            Assert.Contains("Not collected for PostgreSQL", pg);
        }
    }
}
