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
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10279: a run that resolves its scoped names to registry ids (<see cref="ComposeRunContext.ScopeByResolvedIds"/>) scopes every fact
/// read as <c>server_id = ANY($ids)</c> on a bound <c>int[]</c>, where the default scopes it with a sub-select on the registry whose ids
/// come from an InitPlan the planner cannot see when it plans the fact scan. These tests render the statements of every emitter and
/// check the scope text, the one parameter the runner binds, the default that stays as it was, and the count guard's spelling.
/// </summary>
public sealed class ComposeResolvedServerIdsTests
{
    private static readonly DateTime Start = new(2026, 7, 23, 0, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime End = new(2026, 7, 23, 12, 0, 0, DateTimeKind.Utc);
    private static readonly string[] TwoServers = ["SERVER-A", "SERVER-B"];

    private const string WaitPanel =
        "{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"topN\":5,\"groupBy\":[\"wait_type\"],\"includeOther\":true,\"viz\":\"line\"}";

    private const string QueryStorePanel =
        "{\"source\":\"query_store_stats\",\"measure\":\"qs_executions\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\"}";

    private const string EdgePanel =
        "{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"topN\":10,\"groupBy\":[\"database_name\",\"object_name\"],\"viz\":\"table\"}";

    private static PanelPlan Plan(string json)
    {
        var (plan, error) = ComposeSpec.TryParsePanel((JsonObject)JsonNode.Parse(json)!, []);
        Assert.True(error is null, error);
        return plan!;
    }

    private static ComposeRunContext Context(IReadOnlyList<string>? servers, RollupAvailability rollups, IReadOnlyList<string>? unregistered, bool resolve) =>
        new(servers, Start, End, ComposeRunContext.NoVariables, rollups, End, RollupCoverage.Unknown,
            UnregisteredServers: unregistered, ScopeByResolvedIds: resolve);

    private static ComposeCompiled Compile(PanelPlan plan, ComposeRunContext context)
    {
        var (compiled, error) = ComposeCompiler.Compile(plan, context);
        Assert.True(error is null, error);
        return compiled!;
    }

    /// <summary>One compiled statement per place the compiler emits the server scope: the raw fact read (ranked, with both passes), the
    /// Query Store dedupe, a rollup route, the hourly-raw-edges route with its module map overlay, the annotation queries and the server
    /// clock read.</summary>
    private static IEnumerable<(string Label, ComposeCompiled Compiled)> ScopedStatements(IReadOnlyList<string>? unregistered, bool resolve)
    {
        yield return ("raw wait_stats, ranked time series", Compile(Plan(WaitPanel), Context(TwoServers, RollupAvailability.None, unregistered, resolve)));
        yield return ("raw query_store_stats dedupe", Compile(Plan(QueryStorePanel), Context(TwoServers, RollupAvailability.None, unregistered, resolve)));

        var caggPlan = Plan("{\"source\":\"query_store_stats\",\"ratio\":\"qs_avg_duration_us\",\"timeBucket\":\"day\",\"viz\":\"line\"}");
        var cagg = new ComposeRunContext(
            TwoServers, End.AddDays(-120), End.AddDays(-119), ComposeRunContext.NoVariables, RollupAvailability.All, End, RollupCoverage.Unknown,
            UnregisteredServers: unregistered, ScopeByResolvedIds: resolve);
        var caggCompiled = Compile(caggPlan, cagg);
        Assert.Contains("collect.query_store_stats_corrected_daily AS f", caggCompiled.Sql, StringComparison.Ordinal);
        yield return ("rollup route", caggCompiled);

        var edgePlan = Plan(EdgePanel);
        var coverage = new RollupCoverage(
            new Dictionary<string, DateTime>(StringComparer.Ordinal) { [TimescaleSupport.QueryStatsIntervalHourlyView] = End.AddDays(-3) },
            new Dictionary<string, DateTime>(StringComparer.Ordinal),
            RollupAvailability.All,
            new Dictionary<string, DateTime>(StringComparer.Ordinal) { [TimescaleSupport.QueryStatsIntervalHourlyView] = End.AddMinutes(-20) });
        var edgeStart = End.AddHours(-24);
        var candidate = ComposeSourceRouter.HourlyRawEdgesCandidate(edgePlan, End, edgeStart, End, RollupAvailability.All, coverage);
        Assert.NotNull(candidate);
        var edge = new ComposeRunContext(
            TwoServers, edgeStart, End, ComposeRunContext.NoVariables, RollupAvailability.All, End, coverage,
            HourlyEdges: new ComposeHourlyEdgesVerdict(candidate!.SourceTable, candidate.HourStartUtc, candidate.HourEndUtc, TwoServers),
            ModuleMapThrough: End.AddMinutes(-30), UnregisteredServers: unregistered, ScopeByResolvedIds: resolve);
        yield return ("hourly raw edges with module map overlay", Compile(edgePlan, edge));

        var annotated = Plan("{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\",\"annotations\":[\"deadlocks\"]}");
        foreach (var (name, compiled) in ComposeCompiler.CompileAnnotations(annotated, Context(TwoServers, RollupAvailability.None, unregistered, resolve), ComposeCompiler.NoServerClocks))
        {
            yield return ($"annotation {name}", compiled);
        }

        yield return ("server clock read", ComposeCompiler.CompileServerClockRead(Context(TwoServers, RollupAvailability.None, unregistered, resolve)));
    }

    /// <summary>The placeholder of the statement's ids parameter, <c>$n</c> by its place in the parameter list.</summary>
    private static string IdsPlaceholder(ComposeCompiled compiled)
    {
        Assert.NotNull(compiled.ServerIdsParameter);
        var at = compiled.Parameters.ToList().IndexOf(compiled.ServerIdsParameter!);
        Assert.True(at >= 0, "the ids parameter is one of the statement's parameters");
        return "$" + (at + 1);
    }

    /// <summary>Every emitter scopes by the one bound id array, with no registry sub-select left, and the array is a parameter the runner
    /// binds: it has no value when the statement leaves the compiler. A scoped name with no registry row keeps its stored-name arm on
    /// every scope.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void EveryEmitter_ScopesByTheBoundIdArray_WithNoRegistrySubSelect(bool withUnregisteredName)
    {
        string[]? unregistered = withUnregisteredName ? ["GHOST"] : null;
        var statements = ScopedStatements(unregistered, resolve: true).ToList();
        Assert.True(statements.Count >= 6, "the sweep must reach every emitter: " + string.Join(", ", statements.Select(s => s.Label)));

        foreach (var (label, compiled) in statements)
        {
            var ids = IdsPlaceholder(compiled);
            var scope = "server_id = ANY(" + ids + ")";
            var scopes = Regex.Matches(compiled.Sql, Regex.Escape(scope)).Count;
            Assert.True(scopes > 0, $"{label}: no scope by the id array {ids}");
            Assert.DoesNotContain("AS reg", compiled.Sql, StringComparison.Ordinal);
            Assert.DoesNotContain("reg.server_id", compiled.Sql, StringComparison.Ordinal);
            Assert.Equal(TwoServers, compiled.ServerScopeNames);
            Assert.Null(compiled.ServerIdsParameter!.Value);
            Assert.Equal(NpgsqlTypes.NpgsqlDbType.Array | NpgsqlTypes.NpgsqlDbType.Integer, compiled.ServerIdsParameter.NpgsqlDbType);

            /* With a name no registry row carries, EVERY id scope is OR'd with the stored-name arm, as every sub-select scope was. */
            var armed = Regex.Matches(compiled.Sql, @"\(\w*\.?" + Regex.Escape(scope) + @" OR [\w.]*server_name = ANY\(\$\d+\)\)").Count;
            Assert.Equal(withUnregisteredName ? scopes : 0, armed);
        }
    }

    /// <summary>The default is the text every compile had before: the registry sub-select, and no ids parameter for the runner to bind.</summary>
    [Fact]
    public void WithoutTheFlag_EveryEmitter_KeepsTheRegistrySubSelect_AndBindsNoIds()
    {
        foreach (var (label, compiled) in ScopedStatements(["GHOST"], resolve: false))
        {
            Assert.Null(compiled.ServerIdsParameter);
            Assert.Null(compiled.ServerScopeNames);
            Assert.Contains("server_id = ANY(ARRAY(SELECT reg.server_id FROM collect.servers AS reg WHERE reg.server_name = ANY($", compiled.Sql, StringComparison.Ordinal);
            Assert.True(compiled.Parameters.All(p => p.Value is not null), $"{label}: every parameter of the default text carries its value");
        }
    }

    /// <summary>A fleet run names no server, so there is nothing to resolve: no ids parameter, no scope, and the same parameters as the default.</summary>
    [Fact]
    public void AFleetRun_BindsNoIdsParameter_EvenWhenTheRunnerResolves()
    {
        var resolved = Compile(Plan(WaitPanel), Context(null, RollupAvailability.None, ["GHOST"], resolve: true));
        var plain = Compile(Plan(WaitPanel), Context(null, RollupAvailability.None, ["GHOST"], resolve: false));
        Assert.Null(resolved.ServerIdsParameter);
        Assert.Null(resolved.ServerScopeNames);
        Assert.DoesNotContain("server_id = ANY", resolved.Sql, StringComparison.Ordinal);
        Assert.Equal(plain.Sql, resolved.Sql);
        Assert.Equal(plain.Parameters.Count, resolved.Parameters.Count);
    }

    /// <summary>The ids parameter sits after the name list and the unregistered list, so the parameters the other emitters read keep their
    /// numbers up to it, and the registry lookup that binds it is the one the sub-select spelled out.</summary>
    [Fact]
    public void TheIdsParameter_FollowsTheNamesAndTheUnregisteredList_AndTheLookupIsTheSubSelectsRead()
    {
        var plain = Compile(Plan(WaitPanel), Context(TwoServers, RollupAvailability.None, ["GHOST"], resolve: false));
        var resolved = Compile(Plan(WaitPanel), Context(TwoServers, RollupAvailability.None, ["GHOST"], resolve: true));
        Assert.Equal(plain.Parameters.Count + 1, resolved.Parameters.Count);
        Assert.Equal("$5", IdsPlaceholder(resolved));
        Assert.Equal(TwoServers, (string[])resolved.Parameters[2].Value!);
        Assert.Equal(new[] { "GHOST" }, (string[])resolved.Parameters[3].Value!);

        Assert.Equal("SELECT reg.server_id FROM collect.servers AS reg WHERE reg.server_name = ANY($1) ORDER BY reg.server_id", ServerScopeSql.ResolveIdsSql);
        Assert.Equal("f.server_id = ANY($5)", ServerScopeSql.ResolvedPredicate("f.", "$5", null));
        Assert.Equal("(f.server_id = ANY($5) OR f.server_name = ANY($4))", ServerScopeSql.ResolvedPredicate("f.", "$5", "$4"));
        Assert.Equal(ServerScopeSql.ResolvedPredicate("f.", "$5", "$4"), ComposeCompiler.ServerScope("f.", "$3", "$4", null, "$5"));
        Assert.Equal(ServerScopeSql.Predicate("f.", "$3", "$4"), ComposeCompiler.ServerScope("f.", "$3", "$4"));
    }

    /// <summary>The count guard spells the same scope on both of its sides: the id array on <c>$3</c> (NULL for every server) in place of the
    /// names, the unregistered arm on <c>$4</c> as before, and no registry read left in the statement.</summary>
    [Theory]
    [InlineData("query_stats", false, false, 2)]
    [InlineData("query_stats", true, false, 2)]
    [InlineData("procedure_stats", false, false, 2)]
    [InlineData("query_stats", false, true, 4)]
    [InlineData("procedure_stats", true, true, 4)]
    public void TheCountGuard_ScopesEverySide_ByTheSameIdArray_WhenItIsGivenIds(string source, bool withUnregistered, bool withSampleCounts, int sides)
    {
        var sql = IntervalRollupCountGuard.SqlFor(source, withUnregistered, withSampleCounts, byResolvedIds: true);
        var scope = withUnregistered ? "(server_id = ANY($3) OR server_name = ANY($4))" : "server_id = ANY($3)";
        Assert.Equal(sides, Regex.Matches(sql, Regex.Escape("$3::int[] IS NULL OR " + scope)).Count);
        Assert.DoesNotContain("collect.servers", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("text[]", sql, StringComparison.Ordinal);
        Assert.Equal(withUnregistered, sql.Contains("$4", StringComparison.Ordinal));

        /* The names form is unchanged, and is what the guard runs when the run did not resolve. */
        var names = IntervalRollupCountGuard.SqlFor(source, withUnregistered, withSampleCounts);
        Assert.Equal(names, IntervalRollupCountGuard.SqlFor(source, withUnregistered, withSampleCounts, byResolvedIds: false));
        Assert.Equal(sides, Regex.Matches(names, Regex.Escape("$3::text[] IS NULL OR ")).Count);
        Assert.Contains("collect.servers AS reg", names, StringComparison.Ordinal);
    }
}

/// <summary>
/// #10279, live: the resolved scope returns the rows the sub-select scope returns, over the composer's readers and three scopes (one
/// server, the fleet, one server plus a name the registry does not hold), and each way the resolution could go wrong changes the answer
/// or fails the statement: an id dropped, an empty set, an ids parameter nobody bound.
/// </summary>
[Collection("live-postgres")]
public sealed class ComposeResolvedServerIdsLiveTests
{
    private const int IdA = -10279001;
    private const int IdB = -10279002;
    private const int IdC = -10279003;
    private const int IdGhost = -10279009;
    private const string NameA = "s10279-a";
    private const string NameB = "s10279-b";
    private const string NameC = "s10279-c";
    private const string GhostName = "s10279-ghost";

    private const string WaitPanel =
        "{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"topN\":20,\"groupBy\":[\"server\",\"wait_type\"],\"viz\":\"bar\"}";

    private const string QueryStorePanel =
        "{\"source\":\"query_store_stats\",\"measure\":\"qs_executions\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\"}";

    private const string AnnotatedPanel =
        "{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\",\"annotations\":[\"deadlocks\"]}";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    /// <summary>The three scopes of the issue: the names the run scopes to and the part of them the registry does not hold.</summary>
    private static IEnumerable<(string Label, string[]? Servers, string[]? Unregistered)> Scopes()
    {
        yield return ("one server", [NameA], null);
        yield return ("the fleet", null, null);
        yield return ("one server plus an unregistered name", [NameA, GhostName], [GhostName]);
    }

    private static PanelPlan Plan(string json)
    {
        var (plan, error) = ComposeSpec.TryParsePanel((JsonObject)JsonNode.Parse(json)!, []);
        Assert.True(error is null, error);
        return plan!;
    }

    private static ComposeRunContext Context(IReadOnlyList<string>? servers, IReadOnlyList<string>? unregistered, DateTime end, bool resolve) =>
        new(servers, end.AddHours(-3), end, ComposeRunContext.NoVariables, RollupAvailability.None, end, RollupCoverage.Unknown,
            UnregisteredServers: unregistered, ScopeByResolvedIds: resolve);

    /// <summary>The composer's readers over one scope: the raw fact read, the Query Store dedupe, each annotation query and the server clock read.</summary>
    private static IEnumerable<(string Label, ComposeCompiled Compiled)> Readers(IReadOnlyList<string>? servers, IReadOnlyList<string>? unregistered, DateTime end, bool resolve)
    {
        var context = Context(servers, unregistered, end, resolve);
        var (waitCompiled, waitError) = ComposeCompiler.Compile(Plan(WaitPanel), context);
        Assert.True(waitError is null, waitError);
        yield return ("raw wait_stats ranked series", waitCompiled!);

        var (qsCompiled, qsError) = ComposeCompiler.Compile(Plan(QueryStorePanel), context);
        Assert.True(qsError is null, qsError);
        yield return ("raw query_store_stats dedupe", qsCompiled!);

        foreach (var (name, compiled) in ComposeCompiler.CompileAnnotations(Plan(AnnotatedPanel), context, ComposeCompiler.NoServerClocks))
        {
            yield return ($"annotation {name}", compiled);
        }

        yield return ("server clock read", ComposeCompiler.CompileServerClockRead(context));
    }

    /// <summary>The rows of a compiled statement through the product's own read (<see cref="ComposePanelRunner.RunComposedQueryAsync"/>, which
    /// resolves the statement's ids inside its read-only transaction), as sorted JSON lines so an order that ties does not matter.</summary>
    private static async Task<List<string>> RowsAsync(NpgsqlDataSource source, ComposeCompiled compiled, CancellationToken ct)
    {
        var rows = await ComposePanelRunner.RunComposedQueryAsync(source, compiled, 30, ct);
        return rows.Select(row => row!.ToJsonString()).OrderBy(row => row, StringComparer.Ordinal).ToList();
    }

    /// <summary>The one comparison every same-answer check and its red proofs use.</summary>
    private static void AssertSameRows(string label, List<string> expected, List<string> actual)
    {
        Assert.True(
            expected.SequenceEqual(actual, StringComparer.Ordinal),
            $"{label}: the resolved scope read {actual.Count} rows, the sub-select scope {expected.Count}.");
    }

    private static (NpgsqlConnection Connection, DateTime End) Skip(out string? cs)
    {
        cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live resolved-ids test.");
        return (new NpgsqlConnection(cs), new DateTime(DateTime.UtcNow.Ticks / TimeSpan.TicksPerSecond * TimeSpan.TicksPerSecond, DateTimeKind.Utc));
    }

    private static async Task SeedAsync(NpgsqlConnection connection, DateTime end, CancellationToken ct)
    {
        await CleanAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, IdA, NameA, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, IdB, NameB, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, IdC, NameC, ct);
        var t = end.AddHours(-1);
        await InsertAsync(connection, t, IdA, NameA, "CXPACKET", 100, ct);
        await InsertAsync(connection, t, IdA, NameA, "WRITELOG", 7, ct);
        await InsertAsync(connection, t, IdB, NameB, "CXPACKET", 200, ct);
        await InsertAsync(connection, t, IdB, NameB, "LCK_M_X", 11, ct);
        await InsertAsync(connection, t, IdC, NameC, "CXPACKET", 400, ct);
        await InsertAsync(connection, t, IdGhost, GhostName, "GHOSTWAIT", 33, ct);
    }

    private static async Task InsertAsync(
        NpgsqlConnection connection, DateTime time, int serverId, string serverName, string waitType, long ms, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(@"
INSERT INTO collect.wait_stats
    (collection_id, collection_time, server_id, server_name, wait_type, waiting_tasks_count, wait_time_ms, signal_wait_time_ms,
     delta_waiting_tasks, delta_wait_time_ms, delta_signal_wait_time_ms)
VALUES (1, $1, $2, $3, $4, 1, $5, 0, 1, $5, 0)", connection);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(time, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(serverName);
        command.Parameters.AddWithValue(waitType);
        command.Parameters.AddWithValue(ms);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task CleanAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        foreach (var table in new[] { "wait_stats", "servers" })
        {
            await using var command = new NpgsqlCommand($"DELETE FROM collect.{table} WHERE server_id = ANY($1)", connection);
            command.Parameters.AddWithValue(new[] { IdA, IdB, IdC, IdGhost });
            await command.ExecuteNonQueryAsync(ct);
        }
    }

    [Fact]
    public async Task TheResolvedScope_ReturnsTheRowsOfTheSubSelectScope_OverEveryReaderAndEveryScope()
    {
        var ct = TestContext.Current.CancellationToken;
        var (connection, end) = Skip(out var cs);
        await using var _ = connection;
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var bodySucceeded = false;
        try
        {
            await SeedAsync(connection, end, ct);
            await using var source = NpgsqlDataSource.Create(cs!);

            var compared = 0;
            foreach (var (scopeLabel, servers, unregistered) in Scopes())
            {
                var subSelect = Readers(servers, unregistered, end, resolve: false).ToList();
                var resolved = Readers(servers, unregistered, end, resolve: true).ToList();
                Assert.Equal(subSelect.Select(r => r.Label), resolved.Select(r => r.Label));
                for (var i = 0; i < subSelect.Count; i++)
                {
                    var label = $"{scopeLabel}, {subSelect[i].Label}";
                    Assert.Null(subSelect[i].Compiled.ServerIdsParameter);
                    Assert.Equal(servers is not null, resolved[i].Compiled.ServerIdsParameter is not null);

                    var expected = await RowsAsync(source, subSelect[i].Compiled, ct);
                    var actual = await RowsAsync(source, resolved[i].Compiled, ct);
                    AssertSameRows(label, expected, actual);

                    /* The statement carries the ids it read with: the ids of the registry rows that hold the scoped names. */
                    if (servers is not null)
                    {
                        Assert.Equal(new[] { IdA }, (int[])resolved[i].Compiled.ServerIdsParameter!.Value!);
                    }

                    compared++;
                }
            }

            Assert.True(compared >= 12, "three scopes over at least four readers");

            /* The raw fact read has rows to compare in each scope: the one server reads its own two waits, the fleet reads every server, and the
               unregistered name adds the rows stored under it. */
            var wait = await RowsAsync(source, Readers([NameA], null, end, resolve: true).First().Compiled, ct);
            Assert.Equal(2, wait.Count);
            Assert.All(wait, row => Assert.Contains(NameA, row, StringComparison.Ordinal));
            var fleet = await RowsAsync(source, Readers(null, null, end, resolve: true).First().Compiled, ct);
            Assert.Contains(fleet, row => row.Contains(NameB, StringComparison.Ordinal));
            Assert.Contains(fleet, row => row.Contains(NameC, StringComparison.Ordinal));
            var plusGhost = await RowsAsync(source, Readers([NameA, GhostName], [GhostName], end, resolve: true).First().Compiled, ct);
            Assert.Equal(3, plusGhost.Count);
            Assert.Contains(plusGhost, row => row.Contains("GHOSTWAIT", StringComparison.Ordinal));
            Assert.DoesNotContain(plusGhost, row => row.Contains(NameB, StringComparison.Ordinal));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await CleanAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>Red proof 1: a resolution that loses an id changes the figures, and the comparison above fails on it.</summary>
    [Fact]
    public async Task DroppingOneResolvedId_ChangesTheFigures_AndTheSameAnswerComparisonFailsOnIt()
    {
        var ct = TestContext.Current.CancellationToken;
        var (connection, end) = Skip(out var cs);
        await using var _ = connection;
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var bodySucceeded = false;
        try
        {
            await SeedAsync(connection, end, ct);
            await using var source = NpgsqlDataSource.Create(cs!);
            string[] servers = [NameA, NameB];

            var expected = await RowsAsync(source, Readers(servers, null, end, resolve: false).First().Compiled, ct);
            var intact = Readers(servers, null, end, resolve: true).First().Compiled;
            var ids = await ComposePanelRunner.ResolveServerIdsAsync(connection, servers, ct);
            Assert.Equal(new[] { IdA, IdB }, ids.OrderByDescending(id => id).ToArray());

            ComposePanelRunner.BindServerIds(intact, ids);
            AssertSameRows("both ids", expected, await RowsAsync(source, intact, ct));

            var broken = Readers(servers, null, end, resolve: true).First().Compiled;
            ComposePanelRunner.BindServerIds(broken, ids.Skip(1).ToArray());
            var brokenRows = await RowsAsync(source, broken, ct);
            Assert.NotEqual(expected.Count, brokenRows.Count);
            Assert.ThrowsAny<Xunit.Sdk.XunitException>(() => AssertSameRows("one id dropped", expected, brokenRows));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await CleanAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>An empty resolved set reads no registered row, never the fleet: the one named server resolves to nothing here, so only the
    /// unregistered name's own rows come back.</summary>
    [Fact]
    public async Task AnEmptyResolvedSet_ReadsNoRegisteredRows_NotTheFleet()
    {
        var ct = TestContext.Current.CancellationToken;
        var (connection, end) = Skip(out var cs);
        await using var _ = connection;
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var bodySucceeded = false;
        try
        {
            await SeedAsync(connection, end, ct);
            await using var source = NpgsqlDataSource.Create(cs!);

            var onlyRegistered = Readers([NameA], null, end, resolve: true).First().Compiled;
            ComposePanelRunner.BindServerIds(onlyRegistered, Array.Empty<int>());
            Assert.Empty(await RowsAsync(source, onlyRegistered, ct));

            var withGhost = Readers([NameA, GhostName], [GhostName], end, resolve: true).First().Compiled;
            ComposePanelRunner.BindServerIds(withGhost, Array.Empty<int>());
            var rows = await RowsAsync(source, withGhost, ct);
            Assert.Single(rows);
            Assert.Contains("GHOSTWAIT", rows[0], StringComparison.Ordinal);

            /* A name the registry does not hold resolves to no id on the product's own lookup. */
            Assert.Empty(await ComposePanelRunner.ResolveServerIdsAsync(connection, [GhostName], ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await CleanAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>Red proof 2: a statement that reaches the store with its ids parameter unbound fails in the driver. It never reads as an
    /// empty set or as the fleet.</summary>
    [Fact]
    public async Task AStatementRunWithItsIdsUnbound_FailsInTheDriver_InsteadOfReadingNothing()
    {
        var ct = TestContext.Current.CancellationToken;
        var (connection, end) = Skip(out var cs);
        await using var _ = connection;
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var bodySucceeded = false;
        try
        {
            await SeedAsync(connection, end, ct);
            var compiled = Readers([NameA], null, end, resolve: true).First().Compiled;
            Assert.Null(compiled.ServerIdsParameter!.Value);

            await using var command = new NpgsqlCommand(compiled.Sql, connection);
            foreach (var parameter in compiled.Parameters)
            {
                command.Parameters.Add(parameter);
            }

            await Assert.ThrowsAnyAsync<Exception>(async () =>
            {
                await using var reader = await command.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                }
            });
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await CleanAsync(cleanup, cleanupCt));
        }
    }
}
