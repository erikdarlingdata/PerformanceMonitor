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
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10279, live: the same-answer comparison of <see cref="ComposeResolvedServerIdsLiveTests"/> over the two statement shapes that
/// comparison does not run. The map-first module CTE (<c>m_last</c> scoped by id on the registry rows, the lazily bound names on
/// <c>collect.module_map</c>, the <c>m_unreg</c> arm) and its window-ranking fallback, and the Query Store stamp arms (the rollup, stale
/// and tail arms scoped on the registry join <c>s</c>, and the ledger probe scoped on <c>b</c>). Each shape is compiled twice, once with
/// the registry sub-select scope and once with the resolved ids, both run through the product's own read
/// (<see cref="ComposePanelRunner.RunComposedQueryAsync"/>, which resolves the ids inside its read-only transaction), over one server,
/// the fleet, one server plus a name the registry does not hold, and a name two registry rows hold. The two answers must be the same
/// rows, and the answer must not be empty. A second test per shape binds the resolved ids with one id dropped and shows the comparison
/// fails on it.
/// </summary>
[Collection("live-postgres")]
public sealed class ComposeResolvedServerIdsShapesLiveTests
{
    private const int IdA = -10279101;
    private const int IdB = -10279102;
    private const int IdTwinOne = -10279103;
    private const int IdTwinTwo = -10279104;
    private const int IdGhost = -10279109;
    private const int IdExtraFirst = -10279120;
    private const string NameA = "s10279-mod-a";
    private const string NameB = "s10279-mod-b";
    private const string NameTwin = "s10279-mod-twin";
    private const string GhostName = "s10279-mod-ghost";

    private const string SkipReason = "Set DARLING_TEST_PG to a Postgres connection string to run the live resolved-ids shape tests.";

    /// <summary>The module shape's clock: every row and the window are fixed instants, so no host clock moves a row out of the window or the overlay.</summary>
    private static readonly DateTime Anchor = new(2026, 1, 5, 12, 37, 21, DateTimeKind.Utc);

    /// <summary>A module-joined panel: the group by <c>object_name</c> reads the module CTE, the group by <c>server</c> shows which server's handle each name came from.</summary>
    private const string ModulePanel =
        "{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"topN\":50,\"groupBy\":[\"server\",\"object_name\"],\"viz\":\"table\"}";

    /// <summary>A Query Store panel the stamp route serves: a decomposable sum grouped by a column the rollup keeps.</summary>
    private const string StampPanel =
        "{\"source\":\"query_store_stats\",\"measure\":\"qs_executions\",\"aggregate\":\"sum\",\"topN\":50,\"groupBy\":[\"module_name\"],\"viz\":\"bar\"}";

    private static long s_id = 10279_000;

    private static string At(DateTime value) => ComposeStampLiveSupport.At(value);

    /// <summary>The scopes of the issue over the module shape's registry: the names the run scopes to and the part of them the registry does not hold.</summary>
    private static IEnumerable<(string Label, string[]? Servers, string[]? Unregistered)> ModuleScopes()
    {
        yield return ("one server", [NameA], null);
        yield return ("the fleet", null, null);
        yield return ("one server plus an unregistered name", [NameA, GhostName], [GhostName]);
        yield return ("a name two registry rows hold", [NameTwin], null);
    }

    /// <summary>The same scopes over the stamp shape's registry: server 1, and server 2 whose name a second registry row also holds.</summary>
    private static IEnumerable<(string Label, string[]? Servers, string[]? Unregistered)> StampScopes()
    {
        yield return ("one server", ["srv1"], null);
        yield return ("the fleet", null, null);
        yield return ("one server plus an unregistered name", ["srv1", GhostName], [GhostName]);
        yield return ("a name two registry rows hold", ["srv2"], null);
    }

    private static ComposeCompiled Compile(string panelJson, ComposeRunContext context)
    {
        var (plan, planError) = ComposeSpec.TryParsePanel((JsonObject)JsonNode.Parse(panelJson)!, []);
        Assert.True(planError is null, planError);
        var (compiled, error) = ComposeCompiler.Compile(plan!, context);
        Assert.True(error is null, error);
        return compiled!;
    }

    /// <summary>
    /// The module statement over a scope: with <paramref name="mapMissing"/> false the map-first CTE (a watermark inside the window binds
    /// the overlay floor), with it true the window-ranking CTE. The delegate takes whether the ids are resolved and checks the shape it
    /// compiled, so a context that quietly compiles the other shape fails here.
    /// </summary>
    private static Func<bool, ComposeCompiled> ModuleCompile(IReadOnlyList<string>? servers, IReadOnlyList<string>? unregistered, bool mapMissing) =>
        resolve =>
        {
            var context = new ComposeRunContext(
                servers, Anchor.AddHours(-24), Anchor, ComposeRunContext.NoVariables, RollupAvailability.None, Anchor, RollupCoverage.Unknown,
                ModuleMapThrough: Anchor.AddMinutes(-1), UnregisteredServers: unregistered, ModuleMapMissing: mapMissing, ScopeByResolvedIds: resolve);
            var compiled = Compile(ModulePanel, context);
            var mapFirst = compiled.Sql.Contains("m_last AS MATERIALIZED", StringComparison.Ordinal);
            Assert.True(mapFirst != mapMissing, mapMissing ? "the window-ranking CTE is the shape under test" : "the map-first CTE is the shape under test");
            return compiled;
        };

    private static DateTime StampStart(DateTime hourNow) => hourNow.AddHours(-28).AddMinutes(17);

    private static DateTime StampEnd(DateTime hourNow) => hourNow.AddMinutes(-40);

    /// <summary>The stamp statement over a scope: the Query Store wide route with the runner's StampThrough, so the three arms and the ledger probe are in the text.</summary>
    private static Func<bool, ComposeCompiled> StampCompile(DateTime hourNow, DateTime through, IReadOnlyList<string>? servers, IReadOnlyList<string>? unregistered) =>
        resolve =>
        {
            var context = new ComposeRunContext(
                servers, StampStart(hourNow), StampEnd(hourNow), ComposeRunContext.NoVariables, RollupAvailability.None, StampEnd(hourNow), RollupCoverage.Unknown,
                QueryStoreWideEligible: true, UnregisteredServers: unregistered, QueryStoreGroupMembers: 1_000, QueryStoreStampThrough: through, ScopeByResolvedIds: resolve);
            var compiled = Compile(StampPanel, context);
            Assert.Contains("query_store_compose_stamp", compiled.Sql, StringComparison.Ordinal);
            return compiled;
        };

    /// <summary>The rows of a compiled statement through the product's own read (which resolves the statement's ids inside its read-only
    /// transaction), as sorted JSON lines so an order that ties does not matter.</summary>
    private static async Task<List<string>> RowsAsync(NpgsqlDataSource source, ComposeCompiled compiled, CancellationToken ct)
    {
        var rows = await ComposePanelRunner.RunComposedQueryAsync(source, compiled, 30, ct);
        return rows.Select(row => row!.ToJsonString()).OrderBy(row => row, StringComparer.Ordinal).ToList();
    }

    /// <summary>The one comparison every same-answer check and its red proof use.</summary>
    private static void AssertSameRows(string label, List<string> expected, List<string> actual)
    {
        Assert.True(
            expected.SequenceEqual(actual, StringComparer.Ordinal),
            $"{label}: the resolved scope read {actual.Count} rows, the sub-select scope {expected.Count}.");
    }

    /// <summary>
    /// The one compile-and-compare: the statement with the registry sub-select scope and the same statement with the resolved ids, each
    /// compiled fresh (a compiled statement runs once) and run through the product's read. With <paramref name="dropOneId"/> the resolved
    /// statement carries the ids the product's lookup answers less the first, bound before the run; without it the run resolves them itself.
    /// </summary>
    private static async Task<(List<string> Expected, List<string> Actual)> CompareAsync(
        NpgsqlConnection connection, NpgsqlDataSource source, IReadOnlyList<string>? servers, Func<bool, ComposeCompiled> compile, bool dropOneId, CancellationToken ct)
    {
        var expected = await RowsAsync(source, compile(false), ct);
        var resolved = compile(true);
        if (dropOneId)
        {
            var ids = await ComposePanelRunner.ResolveServerIdsAsync(connection, servers!, ct);
            ComposePanelRunner.BindServerIds(resolved, ids.Skip(1).ToArray());
        }

        return (expected, await RowsAsync(source, resolved, ct));
    }

    /// <summary>The same-answer check of one scope: the answer is not empty, and the resolved statement reads the sub-select statement's rows.</summary>
    private static async Task<List<string>> AssertSameAnswerAsync(
        NpgsqlConnection connection, NpgsqlDataSource source, string label, IReadOnlyList<string>? servers, Func<bool, ComposeCompiled> compile, CancellationToken ct)
    {
        var (expected, actual) = await CompareAsync(connection, source, servers, compile, dropOneId: false, ct);
        Assert.True(expected.Count > 0, $"{label}: the seed holds rows in this scope, so an empty answer is not the same answer");
        AssertSameRows(label, expected, actual);
        return expected;
    }

    /// <summary>The red proof of one scope: with one resolved id dropped the answer is another set of rows, and the comparison fails on it.</summary>
    private static async Task AssertDroppedIdIsCaughtAsync(
        NpgsqlConnection connection, NpgsqlDataSource source, string label, IReadOnlyList<string> servers, Func<bool, ComposeCompiled> compile, CancellationToken ct)
    {
        var (expected, broken) = await CompareAsync(connection, source, servers, compile, dropOneId: true, ct);
        Assert.True(expected.Count > 0, $"{label}: the seed holds rows in this scope");
        Assert.False(expected.SequenceEqual(broken, StringComparer.Ordinal), $"{label}: one id fewer reads other rows");
        Assert.ThrowsAny<Xunit.Sdk.XunitException>(() => AssertSameRows($"{label}, one id dropped", expected, broken));
    }

    private static void AssertNames(string label, List<string> rows, string[] present, string[] absent)
    {
        foreach (var name in present)
        {
            Assert.Contains(rows, row => row.Contains(name, StringComparison.Ordinal));
        }

        foreach (var name in absent)
        {
            Assert.DoesNotContain(rows, row => row.Contains(name, StringComparison.Ordinal));
        }

        Assert.True(rows.Count > 0, $"{label}: no rows");
    }

    /// <summary>The module names the map-first statement reads in each scope: the overlay's name wins over the map's, the map names a handle the overlay lacks, a name no registry row holds reads its stored rows.</summary>
    private static (string[] Present, string[] Absent) MapFirstNames(string scope) => scope switch
    {
        "one server" => (new[] { "usp_overlay_a", "usp_map_a4" }, new[] { "usp_map_a1", "usp_older_a", "usp_overlay_b" }),
        "the fleet" => (new[] { "usp_overlay_a", "usp_overlay_b", "usp_map_b2", "usp_t_two", "usp_ghost_map" }, new[] { "usp_map_a1", "usp_t_one" }),
        "one server plus an unregistered name" => (new[] { "usp_overlay_a", "usp_map_a4", "usp_ghost\"", "usp_ghost_map" }, new[] { "usp_map_a1", "usp_overlay_b" }),
        "a name two registry rows hold" => (new[] { "usp_t_two", "usp_t_two_only" }, new[] { "usp_t_one", "usp_overlay_a" }),
        _ => throw new ArgumentOutOfRangeException(nameof(scope), scope, "no names are pinned for this scope"),
    };

    private static async Task RegisterAsync(NpgsqlConnection connection, int serverId, string serverName, CancellationToken ct) =>
        await ComposeStampLiveSupport.ExecAsync(connection,
            $"INSERT INTO collect.servers (server_id, server_name, is_enabled) VALUES ({serverId}, '{serverName}', TRUE)", ct);

    private static async Task ProcAsync(NpgsqlConnection connection, int serverId, string serverName, string handle, string objectName, DateTime at, CancellationToken ct)
    {
        var id = Interlocked.Increment(ref s_id);
        await ComposeStampLiveSupport.ExecAsync(connection, $@"
INSERT INTO collect.procedure_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, sql_handle,
     delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
VALUES ({id}, TIMESTAMP '{At(at)}', {serverId}, '{serverName}', 'Db', 'dbo', '{objectName}', '{handle}', 1, 1, 1, 300)", ct);
    }

    private static async Task FactAsync(NpgsqlConnection connection, int serverId, string serverName, string? handle, long worker, DateTime at, CancellationToken ct)
    {
        var id = Interlocked.Increment(ref s_id);
        var handleSql = handle is null ? "NULL" : "'" + handle + "'";
        await ComposeStampLiveSupport.ExecAsync(connection, $@"
INSERT INTO collect.query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
     delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
VALUES ({id}, TIMESTAMP '{At(at)}', {serverId}, '{serverName}', 'Db', 'H{id}', {handleSql}, {worker}, {worker * 3}, 1, 300)", ct);
    }

    private static async Task MapAsync(NpgsqlConnection connection, string serverName, string handle, string objectName, DateTime lastSeen, CancellationToken ct) =>
        await ComposeStampLiveSupport.ExecAsync(connection, $@"
INSERT INTO collect.module_map (server_name, sql_handle, database_name, schema_name, object_name, last_seen)
VALUES ('{serverName}', '{handle}', 'Db', 'dbo', '{objectName}', TIMESTAMP '{At(lastSeen)}')", ct);

    /// <summary>
    /// The module shape's data. The overlay floor is the watermark (a minute before the anchor) less the refresh slack, so a handle whose
    /// newest procedure_stats row is later than eleven minutes before the anchor is in the overlay, and an older one reads the map.
    /// <list type="bullet">
    /// <item>Server A: a handle in the overlay whose map name differs (the overlay's name wins), a handle with an older procedure_stats row and a map name (the map wins on the map-first text, the older row on the window-ranking text), an ad hoc handle, a NULL handle.</item>
    /// <item>Server B stopped collecting three hours before the anchor, so its overlay starts at its last collection: a handle in it, and a handle only the map names.</item>
    /// <item>Two registry rows hold one name: one handle on both with a different object name on each (the newer row wins), and a handle only the second one has.</item>
    /// <item>A name no registry row holds: a handle in procedure_stats (read by the unregistered arm) and a handle only the map names.</item>
    /// </list>
    /// </summary>
    private static async Task SeedModulesAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        Assert.True(await DarlingModuleMap.EnsureTableAsync(connection, null, ct), "the module map table must exist");
        await RegisterAsync(connection, IdA, NameA, ct);
        await RegisterAsync(connection, IdB, NameB, ct);
        await RegisterAsync(connection, IdTwinOne, NameTwin, ct);
        await RegisterAsync(connection, IdTwinTwo, NameTwin, ct);

        var factAt = Anchor.AddMinutes(-20);

        await ProcAsync(connection, IdA, NameA, "0xA1", "usp_older_a", Anchor.AddMinutes(-30), ct);
        await ProcAsync(connection, IdA, NameA, "0xA1", "usp_overlay_a", Anchor.AddMinutes(-5), ct);
        await ProcAsync(connection, IdA, NameA, "0xA4", "usp_aged_a", Anchor.AddMinutes(-40), ct);
        await MapAsync(connection, NameA, "0xA1", "usp_map_a1", Anchor.AddHours(-2), ct);
        await MapAsync(connection, NameA, "0xA4", "usp_map_a4", Anchor.AddMinutes(-40), ct);
        await FactAsync(connection, IdA, NameA, "0xA1", 4000, factAt, ct);
        await FactAsync(connection, IdA, NameA, "0xA4", 8000, factAt, ct);
        await FactAsync(connection, IdA, NameA, "0xA3", 1000, factAt, ct);
        await FactAsync(connection, IdA, NameA, null, 2000, factAt, ct);

        await ProcAsync(connection, IdB, NameB, "0xB1", "usp_overlay_b", Anchor.AddHours(-3), ct);
        await MapAsync(connection, NameB, "0xB1", "usp_map_b1", Anchor.AddHours(-5), ct);
        await MapAsync(connection, NameB, "0xB2", "usp_map_b2", Anchor.AddHours(-3), ct);
        await FactAsync(connection, IdB, NameB, "0xB1", 3000, Anchor.AddHours(-3), ct);
        await FactAsync(connection, IdB, NameB, "0xB2", 5000, Anchor.AddHours(-3), ct);

        await ProcAsync(connection, IdTwinOne, NameTwin, "0xT0", "usp_t_one", Anchor.AddMinutes(-6), ct);
        await ProcAsync(connection, IdTwinTwo, NameTwin, "0xT0", "usp_t_two", Anchor.AddMinutes(-5), ct);
        await ProcAsync(connection, IdTwinTwo, NameTwin, "0xT2", "usp_t_two_only", Anchor.AddMinutes(-7), ct);
        await FactAsync(connection, IdTwinOne, NameTwin, "0xT0", 6000, factAt, ct);
        await FactAsync(connection, IdTwinTwo, NameTwin, "0xT0", 7000, factAt, ct);
        await FactAsync(connection, IdTwinTwo, NameTwin, "0xT2", 9000, factAt, ct);

        await ProcAsync(connection, IdGhost, GhostName, "0xG1", "usp_ghost", Anchor.AddHours(-2), ct);
        await MapAsync(connection, GhostName, "0xG2", "usp_ghost_map", Anchor.AddHours(-2), ct);
        await FactAsync(connection, IdGhost, GhostName, "0xG1", 11000, Anchor.AddHours(-2), ct);
        await FactAsync(connection, IdGhost, GhostName, "0xG2", 12000, Anchor.AddHours(-2), ct);
    }

    /// <summary>
    /// The stamp shape's data, on the 30-hour seed (servers 1 to 3, srv1 to srv3): a second registry row holds server 2's name, with copies
    /// of server 2's wide rows, so a scope on that name resolves two ids. The hours are built, the newest two are put back to unbuilt (the
    /// tail arm reads them), and a late row into a built hour of server 2 and of the twin turns those pairs stale (the stale arm reads them
    /// and the ledger probe finds them). Returns the StampThrough the runner's lookup answers.
    /// </summary>
    private static async Task<DateTime> SeedStampAsync(NpgsqlConnection connection, NpgsqlDataSource source, DateTime hourNow, CancellationToken ct)
    {
        await ComposeStampLiveSupport.EnrollAsync(connection, IdTwinTwo, hourNow, ct);
        await ComposeStampLiveSupport.ExecAsync(connection, $"UPDATE collect.servers SET server_name = 'srv2' WHERE server_id = {IdTwinTwo}", ct);
        await ComposeStampLiveSupport.ExecAsync(connection, $@"
INSERT INTO collect.query_store_interval_wide
(collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
 module_name, query_hash, execution_count, avg_duration_us, avg_cpu_time_us, max_duration_us, max_cpu_time_us, replica_role,
 runtime_stats_interval_id, interval_start_time_utc)
SELECT collection_time, {IdTwinTwo}, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
       module_name, query_hash, execution_count, avg_duration_us, avg_cpu_time_us, max_duration_us, max_cpu_time_us, replica_role,
       runtime_stats_interval_id, interval_start_time_utc
FROM collect.query_store_interval_wide
WHERE server_id = 2", ct);
        await ComposeStampLiveSupport.BuildAllAsync(source, ct, ComposeStampLiveSupport.ClockWithin(hourNow));
        await ComposeStampLiveSupport.UnbuildNewestTwoAsync(connection, hourNow, ct);
        var through = await ComposeStampLiveSupport.StampThroughAsync(connection, StampStart(hourNow), StampEnd(hourNow), ct)
            ?? throw new InvalidOperationException("the stamp lookup answered no StampThrough for the window");

        await ComposeStampLiveSupport.InsertRowAsync(connection, 2, hourNow.AddHours(-6).AddMinutes(10), 10279_001, ct);
        await ComposeStampLiveSupport.InsertRowAsync(connection, IdTwinTwo, hourNow.AddHours(-6).AddMinutes(10), 10279_002, ct);
        Assert.True(
            await ComposeStampLiveSupport.CountAsync(connection, "SELECT count(*) FROM collect.query_store_compose_stamp_built WHERE built_seq IS DISTINCT FROM late_seq", ct) >= 2,
            "the late rows must make the pairs stale");
        return through;
    }

    /// <summary>The map-first module CTE and the window-ranking CTE return the sub-select scope's rows over one server, the fleet, one server plus an unregistered name, and a name two registry rows hold.</summary>
    [Fact]
    public async Task TheResolvedScope_ReturnsTheSubSelectRows_OverTheMapFirstModuleCteAndTheWindowRankingCte_OverEveryScope()
    {
        var ct = TestContext.Current.CancellationToken;
        var cs = ComposeStampLiveSupport.BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), SkipReason);
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);

        var bodySucceeded = false;
        try
        {
            await SeedModulesAsync(connection, ct);

            var compared = 0;
            foreach (var mapMissing in new[] { false, true })
            {
                foreach (var (scopeLabel, servers, unregistered) in ModuleScopes())
                {
                    var label = $"{(mapMissing ? "window ranking" : "map first")}, {scopeLabel}";
                    var rows = await AssertSameAnswerAsync(connection, source, label, servers, ModuleCompile(servers, unregistered, mapMissing), ct);
                    if (!mapMissing)
                    {
                        var (present, absent) = MapFirstNames(scopeLabel);
                        AssertNames(label, rows, present, absent);
                    }

                    compared++;
                }
            }

            Assert.Equal(8, compared);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => { });
        }
    }

    /// <summary>Red proof for the module shapes: a resolution that loses an id changes the figures and the names, and the comparison fails on it, on both CTEs and every scope that carries ids.</summary>
    [Fact]
    public async Task DroppingOneResolvedId_ChangesTheModuleCteRows_AndTheSameAnswerComparisonFailsOnIt()
    {
        var ct = TestContext.Current.CancellationToken;
        var cs = ComposeStampLiveSupport.BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), SkipReason);
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);

        var bodySucceeded = false;
        try
        {
            await SeedModulesAsync(connection, ct);

            var caught = 0;
            foreach (var mapMissing in new[] { false, true })
            {
                foreach (var (scopeLabel, servers, unregistered) in ModuleScopes().Where(scope => scope.Servers is not null))
                {
                    var label = $"{(mapMissing ? "window ranking" : "map first")}, {scopeLabel}";
                    await AssertDroppedIdIsCaughtAsync(connection, source, label, servers!, ModuleCompile(servers, unregistered, mapMissing), ct);
                    caught++;
                }
            }

            Assert.Equal(6, caught);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => { });
        }
    }

    /// <summary>The stamp arms and the ledger probe return the sub-select scope's rows over one server, the fleet, one server plus an unregistered name, a name two registry rows hold, a scope of twelve ids, and a scope of names the registry holds none of (an empty array, no rows).</summary>
    [Fact]
    public async Task TheResolvedScope_ReturnsTheSubSelectRows_OverTheStampArmsAndTheLedgerProbe_OverEveryScope()
    {
        var ct = TestContext.Current.CancellationToken;
        Assert.SkipWhen(string.IsNullOrEmpty(ComposeStampLiveSupport.BaseConnectionString), SkipReason);
        var (scratch, connection, source, hourNow) = await ComposeStampLiveSupport.ArrangeAsync(ct, build: false);
        var bodySucceeded = false;
        try
        {
            var through = await SeedStampAsync(connection, source, hourNow, ct);

            var compared = 0;
            foreach (var (scopeLabel, servers, unregistered) in StampScopes())
            {
                var rows = await AssertSameAnswerAsync(connection, source, scopeLabel, servers, StampCompile(hourNow, through, servers, unregistered), ct);

                /* The stale arm reads the late rows (module modX) of server 2 and of the twin, so the scopes that hold either name show them and server 1's scope does not. */
                if (servers is null || servers.Contains("srv2"))
                {
                    Assert.Contains(rows, row => row.Contains("modX", StringComparison.Ordinal));
                }
                else
                {
                    Assert.DoesNotContain(rows, row => row.Contains("modX", StringComparison.Ordinal));
                }

                compared++;
            }

            Assert.Equal(4, compared);

            /* A scope of twelve ids: srv1 to srv3 (srv2 is two registry rows) and eight registered names that hold no rows, so the bound
               array is long enough that the planner's guess for an array of unknown length no longer reads it as short. */
            var extraNames = Enumerable.Range(1, 8).Select(n => $"s10279-stamp-extra-{n:D2}").ToArray();
            for (var n = 0; n < extraNames.Length; n++)
            {
                await DarlingMcpTestData.RegisterServerAsync(connection, IdExtraFirst - n, extraNames[n], ct);
            }

            string[] wide = ["srv1", "srv2", "srv3", .. extraNames];
            Assert.Equal(12, (await ComposePanelRunner.ResolveServerIdsAsync(connection, wide, ct)).Length);
            var wideRows = await AssertSameAnswerAsync(connection, source, "a scope of twelve ids", wide, StampCompile(hourNow, through, wide, null), ct);
            Assert.Contains(wideRows, row => row.Contains("modX", StringComparison.Ordinal));

            /* A scope of names the registry holds none of: the resolved array is empty, and the answer is the sub-select scope's, no rows. */
            string[] ghostOnly = [GhostName];
            Assert.Empty(await ComposePanelRunner.ResolveServerIdsAsync(connection, ghostOnly, ct));
            var (ghostExpected, ghostActual) = await CompareAsync(connection, source, ghostOnly, StampCompile(hourNow, through, ghostOnly, ghostOnly), dropOneId: false, ct);
            AssertSameRows("an all-unregistered scope", ghostExpected, ghostActual);
            Assert.True(ghostExpected.Count == 0, $"an all-unregistered scope reads no stamp rows under the sub-select scope; it read {ghostExpected.Count}");
            bodySucceeded = true;
        }
        finally
        {
            await ComposeStampLiveSupport.CleanupAsync(scratch, connection, source, bodySucceeded);
        }
    }

    /// <summary>Red proof for the stamp shape: a resolution that loses an id changes the figures, and the comparison fails on it, on every scope that carries ids.</summary>
    [Fact]
    public async Task DroppingOneResolvedId_ChangesTheStampRows_AndTheSameAnswerComparisonFailsOnIt()
    {
        var ct = TestContext.Current.CancellationToken;
        Assert.SkipWhen(string.IsNullOrEmpty(ComposeStampLiveSupport.BaseConnectionString), SkipReason);
        var (scratch, connection, source, hourNow) = await ComposeStampLiveSupport.ArrangeAsync(ct, build: false);
        var bodySucceeded = false;
        try
        {
            var through = await SeedStampAsync(connection, source, hourNow, ct);

            var caught = 0;
            foreach (var (scopeLabel, servers, unregistered) in StampScopes().Where(scope => scope.Servers is not null))
            {
                await AssertDroppedIdIsCaughtAsync(connection, source, scopeLabel, servers!, StampCompile(hourNow, through, servers, unregistered), ct);
                caught++;
            }

            Assert.Equal(3, caught);
            bodySucceeded = true;
        }
        finally
        {
            await ComposeStampLiveSupport.CleanupAsync(scratch, connection, source, bodySucceeded);
        }
    }
}
