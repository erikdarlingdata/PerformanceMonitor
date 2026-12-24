/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #10842: each get_query_store_regressions row carries compiled_parameters (parameter name to the plan's ParameterCompiledValue text,
/// as the plan writes it) and compiled_parameters_plan_id, from the plan the (database, query_id) group ran under last in the recent
/// window, with a tie going to the higher plan_id. The field is null when the plan has no parameter list or no plan text is stored,
/// and mcp.dataDetail replaces the values (maskLiterals) or withholds them (metadataOnly) and keeps the names. Darling's twin is
/// DarlingQueryStoreRegressionCompiledParametersTests.
///
/// Lite stores no Query Store plan text, so a row whose recent plan has none gets its values from the monitored instance, live, inside one
/// 3 s budget for the call. The tests give the live fetch through its seam (no server is reached): a row with no stored text gets its
/// values from it, a fetch that fails or runs out of budget leaves the field null and keeps the rows and the plan id with the reason, and
/// metadataOnly makes no live call.
/// </summary>
public sealed class QueryStoreRegressionCompiledParametersTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const string ServerName = "CompiledParamsSrv";
    private const string Db = "AppDb";

    private readonly DuckDbInitializer _duckDb;
    private readonly string _configDir;
    private readonly ServerManager _serverManager;
    private readonly int _serverId;
    private DuckDBConnection? _seedConn;
    private long _nextId = 1;
    private long _nextInterval = 1;
    private string _db = Db;
    private string? _planHash = "0xAAAA";

    public QueryStoreRegressionCompiledParametersTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;

        _configDir = Path.Combine(Path.GetTempPath(), "pmlite-compiledparams-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(_configDir);
        _serverManager = new ServerManager(_configDir);

        var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = ServerName, IsEnabled = true };
        _serverManager.AddServer(server);
        _serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
    }

    public void Dispose()
    {
        _seedConn?.Dispose();
        try { Directory.Delete(_configDir, recursive: true); } catch (IOException) { /* temp dir */ }
    }

    private static string PlanWith(params (string Name, string Value)[] parameters) =>
        "<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\"><BatchSequence><Batch><Statements><StmtSimple><QueryPlan>"
        + (parameters.Length == 0
            ? ""
            : "<ParameterList>" + string.Concat(parameters.Select(p =>
                $"<ColumnReference Column=\"{p.Name}\" ParameterCompiledValue=\"{p.Value.Replace("'", "&apos;", StringComparison.Ordinal)}\" />")) + "</ParameterList>")
        + "</QueryPlan></StmtSimple></Statements></Batch></BatchSequence></ShowPlanXML>";

    /// <summary>Seeds a query that regressed: a baseline run 40 hours back and a slower recent run, so the gate lists it.</summary>
    private async Task SeedRegressedAsync(long queryId, params (long PlanId, int HoursBack, string? PlanText)[] recentPlans)
    {
        var now = Truncate(DateTime.UtcNow);
        await SeedAsync(now.AddHours(-40), queryId, 9, 100, 1000, null);
        foreach (var (planId, hoursBack, planText) in recentPlans)
            await SeedAsync(now.AddHours(-hoursBack), queryId, planId, 1000, 4000, planText);
    }

    [Fact]
    public async Task AParameterizedQuery_CarriesTheCompiledValuesOfThePlanThatRanLast_AndItsId()
    {
        /* Plan 21 ran earlier in the window with other values: only plan 22, the last to run, speaks for the query. */
        await SeedRegressedAsync(11,
            (21, 3, PlanWith(("@p1", "(7)"))),
            (22, 1, PlanWith(("@p1", "(42)"), ("@name", "N'abc'"))));
        /* Two plans ran at the same instant: the higher plan_id wins, so the answer is stable. */
        await SeedRegressedAsync(12,
            (31, 2, PlanWith(("@p1", "(1)"))),
            (32, 2, PlanWith(("@p1", "(2)"))));

        var rows = await ReadRowsAsync();

        var last = Row(rows, 11);
        Assert.Equal(22, last.GetProperty("compiled_parameters_plan_id").GetInt64());
        var values = last.GetProperty("compiled_parameters");
        Assert.Equal("(42)", values.GetProperty("@p1").GetString());
        Assert.Equal("N'abc'", values.GetProperty("@name").GetString());

        var tied = Row(rows, 12);
        Assert.Equal(32, tied.GetProperty("compiled_parameters_plan_id").GetInt64());
        Assert.Equal("(2)", tied.GetProperty("compiled_parameters").GetProperty("@p1").GetString());
    }

    [Fact]
    public async Task AQueryWithNoParameterList_OrADoubledParameter_CarriesNone()
    {
        await SeedRegressedAsync(13, (41, 1, PlanWith()));
        /* One parameter listed twice with two values: the reader's rule gives no value. */
        await SeedRegressedAsync(15, (61, 1, PlanWith(("@p1", "(1)"), ("@p1", "(2)"))));

        var rows = await ReadRowsAsync();

        /* #10861 item A: the plan exists, so its id is named even though no values came out of it. */
        foreach (var (id, planId) in new[] { (13L, 41L), (15L, 61L) })
        {
            var row = Row(rows, id);
            Assert.Equal(JsonValueKind.Null, row.GetProperty("compiled_parameters").ValueKind);
            Assert.Equal(planId, row.GetProperty("compiled_parameters_plan_id").GetInt64());
        }
    }

    [Fact]
    public async Task ARowWithNoStoredPlanText_GetsItsValuesFromTheLiveFetch_OneFetchForThePage()
    {
        await SeedRegressedAsync(14, (51, 1, null));
        /* A second database, and a row whose plan text is stored: the stored one is not asked for. */
        _db = "OtherDb";
        await SeedRegressedAsync(17, (52, 1, null));
        await SeedRegressedAsync(18, (53, 1, PlanWith(("@p1", "(5)"))));
        var calls = new List<IReadOnlyDictionary<string, IReadOnlyList<long>>>();

        var json = await ReadAsync(McpDataDetail.Full, (ids, budget, ct) =>
        {
            calls.Add(ids);
            return Task.FromResult(new LiveQueryStorePlans(
                new Dictionary<(string DatabaseName, long PlanId), string>
                {
                    [(Db, 51)] = PlanWith(("@p1", "(42)"), ("@name", "N'abc'")),
                    [("OtherDb", 52)] = PlanWith(("@p1", "(7)")),
                },
                new Dictionary<string, string>()));
        });

        var call = Assert.Single(calls);
        Assert.Equal(new[] { Db, "OtherDb" }, call.Keys.OrderBy(k => k, StringComparer.Ordinal));
        Assert.Equal(new long[] { 51 }, call[Db]);
        Assert.Equal(new long[] { 52 }, call["OtherDb"]);

        var rows = Rows(json);
        var live = Row(rows, 14);
        Assert.Equal(51, live.GetProperty("compiled_parameters_plan_id").GetInt64());
        Assert.Equal("(42)", live.GetProperty("compiled_parameters").GetProperty("@p1").GetString());
        Assert.Equal("N'abc'", live.GetProperty("compiled_parameters").GetProperty("@name").GetString());
        Assert.Equal("(7)", Row(rows, 17).GetProperty("compiled_parameters").GetProperty("@p1").GetString());
        Assert.Equal("(5)", Row(rows, 18).GetProperty("compiled_parameters").GetProperty("@p1").GetString());
        Assert.Equal(JsonValueKind.Null, JsonDocument.Parse(json).RootElement.GetProperty("compiled_parameters_note").ValueKind);
    }

    [Fact]
    public async Task AFetchThatThrows_ARunOfTheBudget_OrADatabaseItCouldNotRead_LeavesTheFieldNull_KeepsTheRowsAndGivesTheReason()
    {
        await SeedRegressedAsync(14, (51, 1, null));
        await SeedRegressedAsync(19, (54, 1, null));

        var failures = new (string Name, LiveQueryStorePlanFetch Fetch, TimeSpan Budget, string Reason)[]
        {
            ("throws", (_, _, _) => throw new InvalidOperationException("server unreachable"), TimeSpan.FromSeconds(3), "server unreachable"),
            ("budget", async (_, _, ct) => { await Task.Delay(Timeout.Infinite, ct); return null!; }, TimeSpan.FromMilliseconds(150), "150 ms budget ran out"),
            ("database", (_, _, _) => Task.FromResult(new LiveQueryStorePlans(
                new Dictionary<(string DatabaseName, long PlanId), string>(),
                new Dictionary<string, string> { [Db] = "Query Store is off there" })), TimeSpan.FromSeconds(3), "Query Store is off there"),
        };

        foreach (var (name, fetch, budget, reason) in failures)
        {
            var json = await ReadAsync(McpDataDetail.Full, fetch, budget);

            var rows = Rows(json);
            Assert.Equal(2, rows.Length);
            foreach (var (id, planId) in new[] { (14L, 51L), (19L, 54L) })
            {
                var row = Row(rows, id);
                Assert.True(row.GetProperty("compiled_parameters").ValueKind == JsonValueKind.Null, name);
                Assert.True(row.GetProperty("compiled_parameters_plan_id").GetInt64() == planId, name);
            }

            var note = JsonDocument.Parse(json).RootElement.GetProperty("compiled_parameters_note").GetString();
            Assert.True(note is not null && note.Contains(reason, StringComparison.Ordinal), $"{name}: {note}");
        }
    }

    [Fact]
    public async Task MetadataOnly_MakesNoLiveCall_ButFullDoes()
    {
        await SeedRegressedAsync(14, (51, 1, null));
        var calls = 0;
        LiveQueryStorePlanFetch fetch = (_, _, _) =>
        {
            calls++;
            return Task.FromResult(new LiveQueryStorePlans(
                new Dictionary<(string DatabaseName, long PlanId), string> { [(Db, 51)] = PlanWith(("@p1", "(42)")) },
                new Dictionary<string, string>()));
        };

        var withheld = await ReadAsync(McpDataDetail.MetadataOnly, fetch);

        Assert.Equal(0, calls);
        var row = Row(Rows(withheld), 14);
        Assert.Equal(JsonValueKind.Null, row.GetProperty("compiled_parameters").ValueKind);
        Assert.Equal(51, row.GetProperty("compiled_parameters_plan_id").GetInt64());
        Assert.Contains("metadataOnly", JsonDocument.Parse(withheld).RootElement.GetProperty("compiled_parameters_note").GetString(), StringComparison.Ordinal);

        await ReadAsync(McpDataDetail.Full, fetch);
        Assert.Equal(1, calls);
    }

    [Fact]
    public async Task MaskLiteralsReplacesTheValues_AndMetadataOnlyWithholdsThem_BothKeepingTheNames()
    {
        await SeedRegressedAsync(16, (71, 1, PlanWith(("@p1", "(42)"), ("@customer_name", "N'abc'"))));
        var json = await McpQueryTools.GetQueryStoreRegressions(new LocalDataService(_duckDb), _serverManager, ServerName, 24);

        foreach (var mode in new[] { McpDataDetail.MaskLiterals, McpDataDetail.MetadataOnly })
        {
            var masked = Row(JsonDocument.Parse(McpDataDetailMasker.MaskJson(json, mode)).RootElement
                .GetProperty("regressions").EnumerateArray().ToArray(), 16);
            var values = masked.GetProperty("compiled_parameters");
            Assert.True(values.TryGetProperty("@p1", out var p1), mode.ToString());
            Assert.True(values.TryGetProperty("@customer_name", out var name), mode.ToString());
            foreach (var value in new[] { p1.GetString()!, name.GetString()! })
            {
                Assert.DoesNotContain("42", value, StringComparison.Ordinal);
                Assert.DoesNotContain("abc", value, StringComparison.Ordinal);
            }

            Assert.Equal(71, masked.GetProperty("compiled_parameters_plan_id").GetInt64());
        }

        /* Full leaves the values as the plan wrote them. */
        var full = Row(JsonDocument.Parse(McpDataDetailMasker.MaskJson(json, McpDataDetail.Full)).RootElement
            .GetProperty("regressions").EnumerateArray().ToArray(), 16);
        Assert.Equal("(42)", full.GetProperty("compiled_parameters").GetProperty("@p1").GetString());
    }

    [Fact]
    public async Task AFailedFetchsErrorText_InTheNote_IsMaskedUnderMaskLiterals_AndWithheldUnderMetadataOnly()
    {
        await SeedRegressedAsync(14, (51, 1, null));
        LiveQueryStorePlanFetch fetch = (_, _, _) => throw new InvalidOperationException("Login failed for user 'secret_login'.");

        var json = await ReadAsync(McpDataDetail.Full, fetch);

        /* The note quotes what the monitored server said, as an error envelope does, so it takes the error text's treatment. */
        Assert.Contains("'secret_login'", JsonDocument.Parse(json).RootElement.GetProperty("compiled_parameters_note").GetString(), StringComparison.Ordinal);
        foreach (var mode in new[] { McpDataDetail.MaskLiterals, McpDataDetail.MetadataOnly })
        {
            var note = JsonDocument.Parse(McpDataDetailMasker.MaskJson(json, mode)).RootElement.GetProperty("compiled_parameters_note").GetString();
            Assert.DoesNotContain("secret_login", note, StringComparison.Ordinal);
        }
    }

    /// <summary>#11245: a fetch that answers every plan id it is asked for with one parameter whose value names the id, and records each ask.</summary>
    private static LiveQueryStorePlanFetch Serving(List<long> asked) => (ids, _, _) =>
    {
        var plans = new Dictionary<(string DatabaseName, long PlanId), string>();
        foreach (var (database, planIds) in ids)
            foreach (var planId in planIds)
            {
                asked.Add(planId);
                plans[(database, planId)] = PlanWith(("@p1", "(" + planId + ")"));
            }
        return Task.FromResult(new LiveQueryStorePlans(plans, new Dictionary<string, string>()));
    };

    [Fact]
    public async Task ASecondCallForTheSameRows_MakesNoFetch_AndGivesTheSameValues()
    {
        await SeedRegressedAsync(14, (51, 1, null));
        await SeedRegressedAsync(17, (52, 1, null));
        var asked = new List<long>();
        var cache = new LivePlanValueCache(LivePlanValueCache.MaxBytes);

        var first = await ReadAsync(McpDataDetail.Full, Serving(asked), cache: cache);
        var second = await ReadAsync(McpDataDetail.Full, Serving(asked), cache: cache);

        Assert.Equal(new long[] { 51, 52 }, asked.OrderBy(i => i));
        Assert.Equal("(51)", Row(Rows(second), 14).GetProperty("compiled_parameters").GetProperty("@p1").GetString());
        Assert.Equal("(52)", Row(Rows(second), 17).GetProperty("compiled_parameters").GetProperty("@p1").GetString());
        Assert.Equal(JsonDocument.Parse(first).RootElement.GetProperty("regressions").GetRawText(),
            JsonDocument.Parse(second).RootElement.GetProperty("regressions").GetRawText());
    }

    [Fact]
    public async Task ASecondCallWithOneNewPlanId_FetchesOnlyThatId()
    {
        await SeedRegressedAsync(14, (51, 1, null));
        var asked = new List<long>();
        var cache = new LivePlanValueCache(LivePlanValueCache.MaxBytes);
        await ReadAsync(McpDataDetail.Full, Serving(asked), cache: cache);
        asked.Clear();

        await SeedRegressedAsync(17, (52, 1, null));
        var json = await ReadAsync(McpDataDetail.Full, Serving(asked), cache: cache);

        Assert.Equal(new long[] { 52 }, asked);
        Assert.Equal("(51)", Row(Rows(json), 14).GetProperty("compiled_parameters").GetProperty("@p1").GetString());
        Assert.Equal("(52)", Row(Rows(json), 17).GetProperty("compiled_parameters").GetProperty("@p1").GetString());
    }

    [Fact]
    public async Task AFetchThatFailedOrCouldNotReadTheDatabase_IsNotCached_TheNextCallFetchesAgain()
    {
        await SeedRegressedAsync(14, (51, 1, null));
        var cache = new LivePlanValueCache(LivePlanValueCache.MaxBytes);
        var failing = new LiveQueryStorePlanFetch[]
        {
            (_, _, _) => throw new InvalidOperationException("server unreachable"),
            (_, _, _) => Task.FromResult(new LiveQueryStorePlans(
                new Dictionary<(string DatabaseName, long PlanId), string>(),
                new Dictionary<string, string> { [Db] = "Query Store is off there" })),
        };

        foreach (var fetch in failing)
        {
            var failed = await ReadAsync(McpDataDetail.Full, fetch, cache: cache);
            Assert.Equal(JsonValueKind.Null, Row(Rows(failed), 14).GetProperty("compiled_parameters").ValueKind);
            Assert.Equal(0, cache.Count);
        }

        var asked = new List<long>();
        var json = await ReadAsync(McpDataDetail.Full, Serving(asked), cache: cache);

        Assert.Equal(new long[] { 51 }, asked);
        Assert.Equal("(51)", Row(Rows(json), 14).GetProperty("compiled_parameters").GetProperty("@p1").GetString());
        Assert.Equal(JsonValueKind.Null, JsonDocument.Parse(json).RootElement.GetProperty("compiled_parameters_note").ValueKind);
    }

    /// <summary>#11245: a plan the statement filter withheld whole (it could not finish in its time, or named the plan) gives this call no
    /// values, as before, and is not cached: the next call fetches it again instead of losing its values for the life of the process.
    /// A plan that does not parse and holds a named statement is withheld whole.</summary>
    [Fact]
    public async Task APlanTheFilterWithheldWhole_IsNotCached_TheNextCallFetchesItAgain()
    {
        await SeedRegressedAsync(14, (51, 1, null));
        var cache = new LivePlanValueCache(LivePlanValueCache.MaxBytes);
        var asked = new List<long>();
        LiveQueryStorePlanFetch withheld = (ids, _, _) =>
        {
            asked.AddRange(ids.Values.SelectMany(i => i));
            var plans = ids.SelectMany(kv => kv.Value.Select(id => (kv.Key, id)))
                .ToDictionary(p => p, _ => "<ShowPlanXML><StmtSimple StatementText=\"CREATE LOGIN [canary_ssf] WITH PASSWORD = N'x'\" ");
            return Task.FromResult(new LiveQueryStorePlans(plans, new Dictionary<string, string>()));
        };

        var first = await ReadAsync(McpDataDetail.Full, withheld, cache: cache);

        Assert.True(SensitiveStatements.IsWithheldPlan(McpPlanTools.FilterStoredPlan(
            "<ShowPlanXML><StmtSimple StatementText=\"CREATE LOGIN [canary_ssf] WITH PASSWORD = N'x'\" ")));
        Assert.Equal(JsonValueKind.Null, Row(Rows(first), 14).GetProperty("compiled_parameters").ValueKind);
        Assert.Equal(0, cache.Count);

        var json = await ReadAsync(McpDataDetail.Full, Serving(asked), cache: cache);

        Assert.Equal(new long[] { 51, 51 }, asked);
        Assert.Equal("(51)", Row(Rows(json), 14).GetProperty("compiled_parameters").GetProperty("@p1").GetString());
        Assert.Equal(1, cache.Count);
    }

    /// <summary>#11245: a database restored over under the same name brings its own plan_id sequence, so the same (server, database,
    /// plan_id) with another query_plan_hash is another plan and is fetched, while the unchanged plan keeps coming from memory.</summary>
    [Fact]
    public async Task TheSamePlanIdWithAnotherPlanHash_IsAnotherPlan_AndIsFetched()
    {
        await SeedRegressedAsync(14, (51, 1, null));
        var asked = new List<long>();
        var cache = new LivePlanValueCache(LivePlanValueCache.MaxBytes);
        await ReadAsync(McpDataDetail.Full, Serving(asked), cache: cache);
        asked.Clear();

        await ReadAsync(McpDataDetail.Full, Serving(asked), cache: cache);
        Assert.Empty(asked);

        _planHash = "0xBBBB";
        await SeedRegressedAsync(17, (51, 1, null));
        var json = await ReadAsync(McpDataDetail.Full, Serving(asked), cache: cache);

        Assert.Equal(new long[] { 51 }, asked);
        Assert.Equal("(51)", Row(Rows(json), 17).GetProperty("compiled_parameters").GetProperty("@p1").GetString());
        Assert.Equal(2, cache.Count);
    }

    [Fact]
    public async Task ARowWithNoPlanHash_HasNoIdentity_AndIsNeitherReadFromNorKeptInTheCache()
    {
        _planHash = null;
        await SeedRegressedAsync(14, (51, 1, null));
        var asked = new List<long>();
        var cache = new LivePlanValueCache(LivePlanValueCache.MaxBytes);

        await ReadAsync(McpDataDetail.Full, Serving(asked), cache: cache);
        var json = await ReadAsync(McpDataDetail.Full, Serving(asked), cache: cache);

        Assert.Equal(new long[] { 51, 51 }, asked);
        Assert.Equal("(51)", Row(Rows(json), 14).GetProperty("compiled_parameters").GetProperty("@p1").GetString());
        Assert.Equal(0, cache.Count);
    }

    [Fact]
    public void TheCacheBound_DropsTheOldestEntries_AndKeepsTheNewest()
    {
        var values = new[] { new KeyValuePair<string, string?>("@p1", new string('v', 100)) };
        var probe = new LivePlanValueCache(long.MaxValue);
        probe.Add("S", "D", 1, "H", values);
        var one = probe.Bytes;

        /* Room for three entries of this size: the fourth pushes the first out, and so on, oldest first. */
        var cache = new LivePlanValueCache(one * 3);
        for (long planId = 1; planId <= 5; planId++)
            cache.Add("S", "D", planId, "H", values);

        Assert.Equal(3, cache.Count);
        Assert.True(cache.Bytes <= one * 3);
        Assert.False(cache.TryGet("S", "D", 1, "H", out _));
        Assert.False(cache.TryGet("S", "D", 2, "H", out _));
        Assert.True(cache.TryGet("S", "D", 3, "H", out _));
        Assert.True(cache.TryGet("S", "D", 5, "H", out var kept));
        Assert.Equal("@p1", Assert.Single(kept).Key);

        /* One entry bigger than the whole bound is not kept, and does not push the others out. */
        cache.Add("S", "D", 9, "H", new[] { new KeyValuePair<string, string?>("@p1", new string('v', 10_000)) });
        Assert.False(cache.TryGet("S", "D", 9, "H", out _));
        Assert.Equal(3, cache.Count);
    }

    /// <summary>#11245: a stand-in for the first live connection, which records when it is disposed.</summary>
    private sealed class FakeLiveConnection : IDisposable
    {
        public TaskCompletionSource Disposed { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public void Dispose() => Disposed.TrySetResult();
    }

    /// <summary>
    /// #11245: runs the tool with no test fetch, the early connection from <paramref name="open"/>, and a recent-plan read that is
    /// <paramref name="storeRead"/> (the store read the open must overlap), answering the plans with the early connection's fetch.
    /// </summary>
    private Task<string> ReadWithEarlyOpenAsync(
        Func<Task<FakeLiveConnection>> open, Func<Task>? storeRead = null, McpDataDetail mode = McpDataDetail.Full,
        Action<EarlyLivePlanFetch>? started = null) =>
        McpQueryTools.GetQueryStoreRegressionsAsync(
            new LocalDataService(_duckDb), _serverManager, ServerName, 24, null, 30, false, null, mode, fetch: null, TimeSpan.FromSeconds(3),
            readRecentPlans: storeRead is null
                ? null
                : async () =>
                {
                    await storeRead();
                    return await new LocalDataService(_duckDb).GetQueryStoreRecentPlansAsync(
                        _serverId, new List<(string, long)> { (Db, 14) }, 24, DateTime.UtcNow);
                },
            livePlanCache: new LivePlanValueCache(LivePlanValueCache.MaxBytes),
            startEarlyFetch: () =>
            {
                var early = EarlyLivePlanFetch.Start(
                    open,
                    (_, _, _, _) => Task.FromResult(new LiveQueryStorePlans(
                        new Dictionary<(string DatabaseName, long PlanId), string> { [(Db, 51)] = PlanWith(("@p1", "(42)")) },
                        new Dictionary<string, string>())));
                started?.Invoke(early);
                return early;
            });

    [Fact]
    public async Task TheSlowReadLine_SaysTheFetchWaitedForTheConnection_OnlyWhenAFetchRan()
    {
        /* Plan 51 has no stored text, so the call fetches: the line reports the open and the wait. */
        await SeedRegressedAsync(14, (51, 1, null));
        EarlyLivePlanFetch? fetched = null;
        await ReadWithEarlyOpenAsync(open: () => Task.FromResult(new FakeLiveConnection()), started: e => fetched = e);
        var fetchedLine = fetched!.Describe();
        Assert.Contains("first connection open", fetchedLine, StringComparison.Ordinal);
        Assert.Contains("waited", fetchedLine, StringComparison.Ordinal);
        Assert.DoesNotContain("no fetch used it", fetchedLine, StringComparison.Ordinal);
    }

    [Fact]
    public async Task TheSlowReadLine_SaysNoFetchUsedTheConnection_WhenTheCallNeededNone()
    {
        /* The recent plan's text is stored, so the call makes no fetch and nothing waited on the connection. */
        await SeedRegressedAsync(14, (51, 1, PlanWith(("@p1", "(7)"))));
        EarlyLivePlanFetch? idle = null;
        await ReadWithEarlyOpenAsync(open: () => Task.FromResult(new FakeLiveConnection()), started: e => idle = e);
        var idleLine = idle!.Describe();
        Assert.Contains("first connection open", idleLine, StringComparison.Ordinal);
        Assert.Contains("no fetch used it", idleLine, StringComparison.Ordinal);
        Assert.DoesNotContain("waited", idleLine, StringComparison.Ordinal);
    }

    [Fact]
    public async Task TheFirstLiveConnection_StartsOpening_WhileTheStoreRead_IsStillRunning_AndIsDisposedAfterTheFetch()
    {
        await SeedRegressedAsync(14, (51, 1, null));
        var openStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var connection = new FakeLiveConnection();
        var openedBeforeReadEnded = false;

        var json = await ReadWithEarlyOpenAsync(
            open: async () =>
            {
                openStarted.TrySetResult();
                await Task.Delay(100);
                return connection;
            },
            storeRead: async () =>
            {
                /* The store read gives the open up to 2 s to start. A call that opens only after its reads never does. */
                await Task.WhenAny(openStarted.Task, Task.Delay(TimeSpan.FromSeconds(2)));
                openedBeforeReadEnded = openStarted.Task.IsCompleted;
            });

        Assert.True(openedBeforeReadEnded);
        Assert.Equal("(42)", Row(Rows(json), 14).GetProperty("compiled_parameters").GetProperty("@p1").GetString());
        await connection.Disposed.Task.WaitAsync(TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task AnEarlyConnection_ACallNeverFetchedWith_IsDisposedUnused()
    {
        /* The recent plan's text is stored, so every plan is known and the call makes no live fetch. */
        await SeedRegressedAsync(14, (51, 1, PlanWith(("@p1", "(7)"))));
        var connection = new FakeLiveConnection();

        var json = await ReadWithEarlyOpenAsync(open: () => Task.FromResult(connection));

        Assert.Equal("(7)", Row(Rows(json), 14).GetProperty("compiled_parameters").GetProperty("@p1").GetString());
        await connection.Disposed.Task.WaitAsync(TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task AnEarlyConnection_ThatCannotOpen_FailsTheFetchWithTheNote_AndKeepsTheRows()
    {
        await SeedRegressedAsync(14, (51, 1, null));

        var json = await ReadWithEarlyOpenAsync(open: () => throw new InvalidOperationException("no route to the monitored instance"));

        var row = Row(Rows(json), 14);
        Assert.Equal(JsonValueKind.Null, row.GetProperty("compiled_parameters").ValueKind);
        Assert.Equal(51, row.GetProperty("compiled_parameters_plan_id").GetInt64());
        var note = JsonDocument.Parse(json).RootElement.GetProperty("compiled_parameters_note").GetString();
        Assert.Contains("the monitored instance could not be read (no route to the monitored instance)", note, StringComparison.Ordinal);
    }

    private Task<string> ReadAsync(McpDataDetail mode, LiveQueryStorePlanFetch fetch, TimeSpan? budget = null, LivePlanValueCache? cache = null) =>
        McpQueryTools.GetQueryStoreRegressionsAsync(
            new LocalDataService(_duckDb), _serverManager, ServerName, 24, null, 30, false, null, mode, fetch, budget ?? TimeSpan.FromSeconds(3),
            livePlanCache: cache);

    private static JsonElement[] Rows(string json) =>
        JsonDocument.Parse(json).RootElement.GetProperty("regressions").EnumerateArray().ToArray();

    private async Task<JsonElement[]> ReadRowsAsync()
    {
        var json = await McpQueryTools.GetQueryStoreRegressions(new LocalDataService(_duckDb), _serverManager, ServerName, 24);
        return JsonDocument.Parse(json).RootElement.GetProperty("regressions").EnumerateArray().ToArray();
    }

    private static JsonElement Row(JsonElement[] rows, long queryId) =>
        rows.Single(r => r.GetProperty("query_id").GetInt64() == queryId);

    private static DateTime Truncate(DateTime value) =>
        DateTime.SpecifyKind(new DateTime(value.Ticks - (value.Ticks % TimeSpan.TicksPerSecond)), DateTimeKind.Unspecified);

    private async Task SeedAsync(DateTime collectionTime, long queryId, long planId, long executions, long avgCpuUs, string? planText)
    {
        using var readLock = _duckDb.AcquireReadLock();
        _seedConn ??= await OpenSeedAsync();
        using var cmd = _seedConn.CreateCommand();
        cmd.CommandText = @"
INSERT INTO query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id,
     execution_type_desc, execution_count, avg_duration_us, avg_cpu_time_us, avg_logical_io_reads,
     runtime_stats_interval_id, query_text, query_plan_text, last_execution_time, query_plan_hash)
VALUES ($1, $2, $3, $4, $5, $6, $7, 'Regular', $8, $9, $10, 100, $11, $12, $13, $14, $15)";
        cmd.Parameters.Add(new DuckDBParameter { Value = _nextId++ });
        cmd.Parameters.Add(new DuckDBParameter { Value = collectionTime });
        cmd.Parameters.Add(new DuckDBParameter { Value = _serverId });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerName });
        cmd.Parameters.Add(new DuckDBParameter { Value = _db });
        cmd.Parameters.Add(new DuckDBParameter { Value = queryId });
        cmd.Parameters.Add(new DuckDBParameter { Value = planId });
        cmd.Parameters.Add(new DuckDBParameter { Value = executions });
        cmd.Parameters.Add(new DuckDBParameter { Value = avgCpuUs });
        cmd.Parameters.Add(new DuckDBParameter { Value = avgCpuUs });
        cmd.Parameters.Add(new DuckDBParameter { Value = _nextInterval++ });
        cmd.Parameters.Add(new DuckDBParameter { Value = "(@p1 int)SELECT * FROM dbo.Widgets WHERE Id = @p1" });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)planText ?? DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = collectionTime });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)_planHash ?? DBNull.Value });
        await cmd.ExecuteNonQueryAsync();
    }

    private async Task<DuckDBConnection> OpenSeedAsync()
    {
        var connection = _duckDb.CreateConnection();
        await connection.OpenAsync();
        return connection;
    }
}
