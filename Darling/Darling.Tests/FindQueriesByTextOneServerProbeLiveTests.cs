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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every test creates its own scratch database through ScratchPostgres and
   works entirely inside it, so it cannot race live collection. Each test builds the trigram index on its own tracker, never the process-wide one. */
/// <summary>
/// #8570: with the plan-cache text index <c>Ready</c>, the one-server scope of <c>find_queries_by_text</c> reads the matched digests while the Query Store
/// source runs, and each span reads the server's samples by them (<c>sample_read</c> <c>probe</c>, <c>matched_texts</c> the count). More texts than
/// <see cref="DarlingMcpFindQueriesByTextTools.ProbeDigestCap"/>, or a match read that runs out of its own timeout, take the span read
/// (<c>sample_read</c> <c>plain</c>). Either way the rows are the span read's rows in its order, and with the index not ready the reply carries
/// neither field. The fixture is <see cref="FindQueriesByTextIndexScopeLiveTests.OpenScratchAsync"/>: 3000 texts, server ix-a with a sample for
/// almost every text in Sales, server ix-b with two samples in Hr.
/// </summary>
[Collection("darling-config-env")]
public sealed class FindQueriesByTextOneServerProbeLiveTests
{
    /// <summary>One text: dbo.Orders_77.</summary>
    private const string RarePattern = "orders_77 where";

    /// <summary>111 texts: dbo.Orders_12, _120 to _129 and _1200 to _1299.</summary>
    private const string HundredPattern = "orders_12";

    /// <summary>Every one of the 3000 texts, more than the probe takes.</summary>
    private const string CommonPattern = "dbo.Orders_";

    private const int ExpectedCommonMatches = 3000;

    /// <summary>A budget, and a match-read timeout, no read here comes near: these tests are about which read serves the search and what it lists,
    /// so a slow or busy runner cannot stop a source part way or send the probe to the span read. The run-out test sets its own short match
    /// timeout on top of it.</summary>
    private static readonly DarlingMcpFindQueriesByTextTools.SourceBudget Roomy = new(60_000) { MatchMilliseconds = 60_000 };

    private static async Task<JsonElement> PlanCacheAsync(
        NpgsqlDataSource data, string pattern, string server, string? database, int limit, QueryTextTrigramIndexTracker tracker, CancellationToken ct,
        DarlingMcpFindQueriesByTextTools.SourceBudget? budget = null) =>
        (await ReplyAsync(data, pattern, server, database, limit, tracker, ct, budget)).GetProperty("sources").GetProperty("plan_cache");

    private static async Task<JsonElement> ReplyAsync(
        NpgsqlDataSource data, string pattern, string server, string? database, int limit, QueryTextTrigramIndexTracker tracker, CancellationToken ct,
        DarlingMcpFindQueriesByTextTools.SourceBudget? budget = null)
    {
        var reply = JsonDocument.Parse(await DarlingMcpFindQueriesByTextTools.FindQueriesByText(
            data, pattern, server, database, limit, McpDataDetail.Full,
            Roomy, budget ?? Roomy, ct, tracker)).RootElement;
        Assert.Equal("one_server", reply.GetProperty("scope").GetString());
        return reply;
    }

    /// <summary>The rows of the plan-cache source, in reply order, as <c>query_hash@database</c>.</summary>
    private static string[] Keys(JsonElement planCache) =>
        planCache.GetProperty("rows").EnumerateArray()
            .Select(r => r.GetProperty("query_hash").GetString() + "@" + r.GetProperty("database_name").GetString())
            .ToArray();

    /// <summary>A budget that records, for every sample statement the search runs, the type of its third parameter: the matched digests
    /// (<c>bytea[]</c>) on the probe, the pattern (<c>text</c>) on the span read.</summary>
    private static DarlingMcpFindQueriesByTextTools.SourceBudget Recording(List<NpgsqlDbType> bound, DarlingMcpFindQueriesByTextTools.SourceBudget? from = null) =>
        (from ?? Roomy) with { StatementBound = (_, p) => bound.Add(p[2].NpgsqlDbType) };

    private const NpgsqlDbType Digests = NpgsqlDbType.Array | NpgsqlDbType.Bytea;

    /// <summary>The probe and the span read list the same rows, field for field, in the same order, with the same status and page.</summary>
    private static void AssertSameRows(JsonElement probe, JsonElement plain)
    {
        Assert.Equal(plain.GetProperty("status").GetString(), probe.GetProperty("status").GetString());
        Assert.Equal(Keys(plain), Keys(probe));
        Assert.Equal(plain.GetProperty("rows").GetRawText(), probe.GetProperty("rows").GetRawText());
        Assert.Equal(plain.GetProperty("returned").GetInt32(), probe.GetProperty("returned").GetInt32());
        Assert.Equal(plain.GetProperty("truncated").GetBoolean(), probe.GetProperty("truncated").GetBoolean());
    }

    [Fact]
    public async Task IndexReady_ARarePattern_ReadsTheMatchedTextsFirst()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await FindQueriesByTextIndexScopeLiveTests.OpenScratchAsync(ct);
        await using var data = NpgsqlDataSource.Create(scratch.ConnectionString);
        var tracker = await FindQueriesByTextIndexScopeLiveTests.BuildIndexAsync(data, ct);
        var bound = new List<NpgsqlDbType>();

        var planCache = await PlanCacheAsync(data, RarePattern, "ix-a", null, 20, tracker, ct, Recording(bound));

        Assert.Equal("ok", planCache.GetProperty("status").GetString());
        Assert.Equal(DarlingMcpFindQueriesByTextTools.SampleReadProbe, planCache.GetProperty("sample_read").GetString());
        Assert.Equal(1, planCache.GetProperty("matched_texts").GetInt32());
        Assert.Equal(["0xA001@Sales"], Keys(planCache));
        Assert.NotEmpty(bound);
        Assert.All(bound, type => Assert.Equal(Digests, type));
    }

    [Theory]
    [InlineData(RarePattern, "ix-a", null, 20)]
    [InlineData(RarePattern, "ix-b", null, 20)]
    [InlineData("orders_123", "ix-a", null, 50)]
    [InlineData(HundredPattern, "ix-a", null, 50)]
    [InlineData(HundredPattern, "ix-a", "Sales", 50)]
    [InlineData(HundredPattern, "ix-b", null, 20)]
    [InlineData(HundredPattern, "ix-a", "Hr", 20)]
    public async Task IndexReady_TheProbeListsWhatTheSpanReadLists(string pattern, string server, string? database, int limit)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await FindQueriesByTextIndexScopeLiveTests.OpenScratchAsync(ct);
        await using var data = NpgsqlDataSource.Create(scratch.ConnectionString);
        var tracker = await FindQueriesByTextIndexScopeLiveTests.BuildIndexAsync(data, ct);

        var probe = await PlanCacheAsync(data, pattern, server, database, limit, tracker, ct);
        var plain = await PlanCacheAsync(data, pattern, server, database, limit, new QueryTextTrigramIndexTracker(), ct);

        Assert.Equal(DarlingMcpFindQueriesByTextTools.SampleReadProbe, probe.GetProperty("sample_read").GetString());
        AssertSameRows(probe, plain);
    }

    /// <summary>Spans are read newest first, a statement an earlier span found is not listed again from an older one, and the page stops at the
    /// limit across spans, as on the span read.</summary>
    [Fact]
    public async Task IndexReady_SpansNewestFirst_AStatementANewerSpanFoundIsNotListedAgain()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await FindQueriesByTextIndexScopeLiveTests.OpenScratchAsync(ct);
        await using var data = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using (var c = await data.OpenConnectionAsync(ct))
        {
            async Task Stat(string database, string hash, TimeSpan age) =>
                await DarlingMcpTestData.ExecAsync(c, ct,
                    @"INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_text_digest)
                      VALUES ($1,$2,1,'ix-a',$3,$4,sha256('77'::text::bytea))",
                    CollectionIdGenerator.Next(), LiveClock.AnchoredEnd() - age, database, hash);

            await Stat("Sales", "0xA001", TimeSpan.FromDays(2));
            await Stat("Sales", "0xA00F", TimeSpan.FromDays(2));
            await Stat("Ops", "0xA00E", TimeSpan.FromDays(2.5));
        }

        var tracker = await FindQueriesByTextIndexScopeLiveTests.BuildIndexAsync(data, ct);
        var bound = new List<NpgsqlDbType>();

        var probe = await PlanCacheAsync(data, RarePattern, "ix-a", null, 20, tracker, ct, Recording(bound));
        var plain = await PlanCacheAsync(data, RarePattern, "ix-a", null, 20, new QueryTextTrigramIndexTracker(), ct);

        Assert.Equal(["0xA001@Sales", "0xA00F@Sales", "0xA00E@Ops"], Keys(probe));
        AssertSameRows(probe, plain);
        Assert.True(bound.Count > 1, "the rows sit in more than one span, so the search ran more than one sample statement");
        Assert.All(bound, type => Assert.Equal(Digests, type));

        var probePage = await PlanCacheAsync(data, RarePattern, "ix-a", null, 2, tracker, ct);
        var plainPage = await PlanCacheAsync(data, RarePattern, "ix-a", null, 2, new QueryTextTrigramIndexTracker(), ct);

        Assert.Equal(["0xA001@Sales", "0xA00F@Sales"], Keys(probePage));
        Assert.True(probePage.GetProperty("truncated").GetBoolean());
        AssertSameRows(probePage, plainPage);
    }

    [Fact]
    public async Task IndexReady_MoreTextsThanTheProbeTakesMatch_TakesTheSpanRead()
    {
        Assert.True(ExpectedCommonMatches > DarlingMcpFindQueriesByTextTools.ProbeDigestCap, "the common pattern must match more texts than the probe takes");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await FindQueriesByTextIndexScopeLiveTests.OpenScratchAsync(ct);
        await using var data = NpgsqlDataSource.Create(scratch.ConnectionString);
        var tracker = await FindQueriesByTextIndexScopeLiveTests.BuildIndexAsync(data, ct);
        var bound = new List<NpgsqlDbType>();

        var planCache = await PlanCacheAsync(data, CommonPattern, "ix-a", null, 20, tracker, ct, Recording(bound));
        var plain = await PlanCacheAsync(data, CommonPattern, "ix-a", null, 20, new QueryTextTrigramIndexTracker(), ct);

        Assert.Equal(DarlingMcpFindQueriesByTextTools.SampleReadPlain, planCache.GetProperty("sample_read").GetString());
        Assert.Equal(JsonValueKind.Null, planCache.GetProperty("matched_texts").ValueKind);
        Assert.Equal(20, planCache.GetProperty("returned").GetInt32());
        AssertSameRows(planCache, plain);
        Assert.NotEmpty(bound);
        Assert.All(bound, type => Assert.Equal(NpgsqlDbType.Text, type));
    }

    /// <summary>The match read runs out of its own timeout (a sleep inside it, past a 100 ms timeout): the search takes the span read.</summary>
    [Fact]
    public async Task IndexReady_TheMatchReadRunsOut_TakesTheSpanRead()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await FindQueriesByTextIndexScopeLiveTests.OpenScratchAsync(ct);
        await using var data = NpgsqlDataSource.Create(scratch.ConnectionString);
        var tracker = await FindQueriesByTextIndexScopeLiveTests.BuildIndexAsync(data, ct);
        var bound = new List<NpgsqlDbType>();
        var slowMatch = Roomy with { MatchMilliseconds = 100, MatchTestDelaySeconds = 5 };

        var planCache = await PlanCacheAsync(data, RarePattern, "ix-a", null, 20, tracker, ct, Recording(bound, slowMatch));
        var plain = await PlanCacheAsync(data, RarePattern, "ix-a", null, 20, new QueryTextTrigramIndexTracker(), ct);

        Assert.True(planCache.GetProperty("status").GetString() == "ok", planCache.GetProperty("message").ToString());
        Assert.Equal(DarlingMcpFindQueriesByTextTools.SampleReadPlain, planCache.GetProperty("sample_read").GetString());
        Assert.Equal(JsonValueKind.Null, planCache.GetProperty("matched_texts").ValueKind);
        Assert.Equal(["0xA001@Sales"], Keys(planCache));
        AssertSameRows(planCache, plain);
        Assert.All(bound, type => Assert.Equal(NpgsqlDbType.Text, type));
    }

    /// <summary>#9150: a match read that is slow but inside the source's budget (a sleep of 1.5 s inside it, past the 1 s the one-server search once
    /// gave it) still serves the search by the digests, as the all-servers search's match read does. The budget is the tool's own default for the
    /// match read; the rest of it is roomy so the sample read cannot run out.</summary>
    [Fact]
    public async Task IndexReady_ASlowButInBudgetMatchRead_StillTakesTheProbe()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await FindQueriesByTextIndexScopeLiveTests.OpenScratchAsync(ct);
        await using var data = NpgsqlDataSource.Create(scratch.ConnectionString);
        var tracker = await FindQueriesByTextIndexScopeLiveTests.BuildIndexAsync(data, ct);
        var slowMatch = new DarlingMcpFindQueriesByTextTools.SourceBudget(60_000) { MatchTestDelaySeconds = 1.5 };

        var planCache = await PlanCacheAsync(data, RarePattern, "ix-a", null, 20, tracker, ct, slowMatch);

        Assert.True(planCache.GetProperty("status").GetString() == "ok", planCache.GetProperty("message").ToString());
        Assert.Equal(DarlingMcpFindQueriesByTextTools.SampleReadProbe, planCache.GetProperty("sample_read").GetString());
        Assert.Equal(1, planCache.GetProperty("matched_texts").GetInt32());
        Assert.Equal(["0xA001@Sales"], Keys(planCache));
    }

    /// <summary>#9150: a finished one-server search says its page is the exact answer for the whole raw window of the server it was asked about.</summary>
    [Fact]
    public async Task AFinishedSearch_SaysItSearchedTheServersWholeWindow()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await FindQueriesByTextIndexScopeLiveTests.OpenScratchAsync(ct);
        await using var data = NpgsqlDataSource.Create(scratch.ConnectionString);

        var searched = (await PlanCacheAsync(data, RarePattern, "ix-a", null, 20, new QueryTextTrigramIndexTracker(), ct)).GetProperty("searched");

        Assert.Equal(["ix-a"], searched.GetProperty("servers").EnumerateArray().Select(s => s.GetString()).ToArray());
        Assert.True(searched.GetProperty("complete").GetBoolean());
        Assert.Equal(searched.GetProperty("window_from").GetString(), searched.GetProperty("searched_from").GetString());
        Assert.Equal(searched.GetProperty("window_to").GetString(), searched.GetProperty("searched_to").GetString());
    }

    /// <summary>The match read runs while the Query Store source does: the Query Store statement is held until the match read has started, which it
    /// can do only if it does not wait for that source to finish. The hold gives up after 30 s, so a match read that waits fails the test rather
    /// than hanging it.</summary>
    [Fact]
    public async Task IndexReady_TheMatchReadRunsWhileTheQueryStoreSourceDoes()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await FindQueriesByTextIndexScopeLiveTests.OpenScratchAsync(ct);
        await using var data = NpgsqlDataSource.Create(scratch.ConnectionString);
        var tracker = await FindQueriesByTextIndexScopeLiveTests.BuildIndexAsync(data, ct);
        var matchStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var matchStartedFirst = false;
        var queryStoreBudget = Roomy with
        {
            BeforeStatement = async (_, _, token) =>
                matchStartedFirst = await Task.WhenAny(matchStarted.Task, Task.Delay(TimeSpan.FromSeconds(30), token)) == matchStarted.Task,
        };
        var planCacheBudget = Roomy with { MatchStarting = () => matchStarted.TrySetResult() };

        var reply = JsonDocument.Parse(await DarlingMcpFindQueriesByTextTools.FindQueriesByText(
            data, RarePattern, "ix-a", null, 20, McpDataDetail.Full, queryStoreBudget, planCacheBudget, ct, tracker)).RootElement;
        var planCache = reply.GetProperty("sources").GetProperty("plan_cache");

        Assert.True(matchStartedFirst, "the Query Store statement ran before the match read started, so the match read waited for that source");
        Assert.Equal("ok", planCache.GetProperty("status").GetString());
        Assert.Equal(DarlingMcpFindQueriesByTextTools.SampleReadProbe, planCache.GetProperty("sample_read").GetString());
        Assert.Equal(1, planCache.GetProperty("matched_texts").GetInt32());
        Assert.Equal(["0xA001@Sales"], Keys(planCache));
    }

    /// <summary>#10916: a match read held past its head start (a sleep inside it of an hour, under a timeout of a minute) does not hold the plan-cache
    /// source: the spans start beside it and test their texts, the source ends with the span read's rows, and the held match read is cancelled. A
    /// source that waited for the match read would wait the minute, so the call is given 30 s and a wait fails the test rather than hanging it.</summary>
    [Fact]
    public async Task IndexReady_AMatchReadHeldPastItsHeadStart_DoesNotHoldTheSource()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await FindQueriesByTextIndexScopeLiveTests.OpenScratchAsync(ct);
        await using var data = NpgsqlDataSource.Create(scratch.ConnectionString);
        var tracker = await FindQueriesByTextIndexScopeLiveTests.BuildIndexAsync(data, ct);
        var bound = new List<NpgsqlDbType>();
        var matchStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var spansRanBesideTheMatchRead = false;
        var held = Recording(bound, Roomy with
        {
            MatchMilliseconds = 60_000,
            MatchTestDelaySeconds = 3600,
            MatchHeadStartMilliseconds = 0,
            MatchStarting = () => matchStarted.TrySetResult(),
            BeforeStatement = async (_, _, token) =>
                spansRanBesideTheMatchRead |= await Task.WhenAny(matchStarted.Task, Task.Delay(TimeSpan.FromSeconds(10), token)) == matchStarted.Task,
        });

        var planCache = await PlanCacheAsync(data, HundredPattern, "ix-a", null, 50, tracker, ct, held).WaitAsync(TimeSpan.FromSeconds(30), ct);
        var plain = await PlanCacheAsync(data, HundredPattern, "ix-a", null, 50, new QueryTextTrigramIndexTracker(), ct);

        Assert.True(spansRanBesideTheMatchRead, "no span ran once the match read had started, so the spans did not run beside it");
        Assert.True(planCache.GetProperty("status").GetString() == "ok", planCache.GetProperty("message").ToString());
        Assert.Equal(DarlingMcpFindQueriesByTextTools.SampleReadPlain, planCache.GetProperty("sample_read").GetString());
        Assert.Equal(JsonValueKind.Null, planCache.GetProperty("matched_texts").ValueKind);
        Assert.True(planCache.GetProperty("searched").GetProperty("complete").GetBoolean());
        AssertSameRows(planCache, plain);
        Assert.NotEmpty(bound);
        Assert.All(bound, type => Assert.Equal(NpgsqlDbType.Text, type));
    }

    /// <summary>#10916 with #9150: a rare pattern whose match read is slow (a sleep of 1 s inside it) but comes back within the head start the first
    /// span gives it (the default, an eighth of a roomy budget) is served by the probe, and no span tests a text: the spans wait for a match read
    /// that is in time, they do not race it.</summary>
    [Fact]
    public async Task IndexReady_ASlowMatchReadInsideTheHeadStart_ServesARarePatternByTheProbe()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await FindQueriesByTextIndexScopeLiveTests.OpenScratchAsync(ct);
        await using var data = NpgsqlDataSource.Create(scratch.ConnectionString);
        var tracker = await FindQueriesByTextIndexScopeLiveTests.BuildIndexAsync(data, ct);
        var bound = new List<NpgsqlDbType>();
        var slowMatch = Recording(bound, Roomy with { MatchTestDelaySeconds = 1 });

        var planCache = await PlanCacheAsync(data, RarePattern, "ix-a", null, 20, tracker, ct, slowMatch);

        Assert.True(planCache.GetProperty("status").GetString() == "ok", planCache.GetProperty("message").ToString());
        Assert.Equal(DarlingMcpFindQueriesByTextTools.SampleReadProbe, planCache.GetProperty("sample_read").GetString());
        Assert.Equal(1, planCache.GetProperty("matched_texts").GetInt32());
        Assert.Equal(["0xA001@Sales"], Keys(planCache));
        Assert.NotEmpty(bound);
        Assert.All(bound, type => Assert.Equal(Digests, type));
    }

    /// <summary>#10916: the plan-cache source runs while the Query Store source does, so the call ends within one budget and not two. Each source's
    /// first statement is held until the other source's first statement has started (a two-way barrier), which both can pass only if neither waits
    /// for the other to finish, so either order run one after the other fails it. Each hold gives up after 30 s, so a source that waits fails the
    /// test rather than hanging it.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ThePlanCacheSourceRunsWhileTheQueryStoreSourceDoes(bool indexReady)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await FindQueriesByTextIndexScopeLiveTests.OpenScratchAsync(ct);
        await using var data = NpgsqlDataSource.Create(scratch.ConnectionString);
        var tracker = indexReady ? await FindQueriesByTextIndexScopeLiveTests.BuildIndexAsync(data, ct) : new QueryTextTrigramIndexTracker();
        var queryStoreStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var planCacheStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        bool? queryStoreSawPlanCache = null;
        bool? planCacheSawQueryStore = null;

        /* The first statement of a source says it has started and waits for the other's; the statements after it pass. */
        static async Task<bool?> Barrier(bool? seen, TaskCompletionSource mine, TaskCompletionSource theirs, CancellationToken token)
        {
            if (seen is not null)
            {
                return seen;
            }

            mine.TrySetResult();
            return await Task.WhenAny(theirs.Task, Task.Delay(TimeSpan.FromSeconds(30), token)) == theirs.Task;
        }

        var queryStoreBudget = Roomy with
        {
            BeforeStatement = async (_, _, token) =>
                queryStoreSawPlanCache = await Barrier(queryStoreSawPlanCache, queryStoreStarted, planCacheStarted, token),
        };
        var planCacheBudget = Roomy with
        {
            BeforeStatement = async (_, _, token) =>
                planCacheSawQueryStore = await Barrier(planCacheSawQueryStore, planCacheStarted, queryStoreStarted, token),
        };

        var reply = JsonDocument.Parse(await DarlingMcpFindQueriesByTextTools.FindQueriesByText(
            data, RarePattern, "ix-a", null, 20, McpDataDetail.Full, queryStoreBudget, planCacheBudget, ct, tracker)).RootElement;
        var planCache = reply.GetProperty("sources").GetProperty("plan_cache");

        Assert.True(queryStoreSawPlanCache == true, "the Query Store statement ran before the plan-cache source started, so that source waited for it");
        Assert.True(planCacheSawQueryStore == true, "the plan-cache source ran before the Query Store source started, so that source waited for it");
        Assert.Equal("ok", planCache.GetProperty("status").GetString());
        Assert.Equal(["0xA001@Sales"], Keys(planCache));
    }

    /// <summary>#10916: a budget whose match read is held until the first span's statement is bound, so that span tests its texts. Just before that
    /// statement runs, the hold is let go and the span waits for the match read to have come back (30 s at most, so a match read that never does
    /// fails the test rather than hanging it), then runs <paramref name="atFirstSpan"/>. Every span after the first therefore finds the match read's
    /// answer in: no timing decides which read a span takes.</summary>
    private static DarlingMcpFindQueriesByTextTools.SourceBudget HeldUntilTheFirstSpan(
        DarlingMcpFindQueriesByTextTools.SourceBudget budget, Func<Task>? atFirstSpan = null)
    {
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Task? matchRead = null;
        var statements = 0;
        return budget with
        {
            MatchHeld = token => release.Task.WaitAsync(token),
            MatchReadStarted = task => matchRead = task,
            BeforeStatement = async (_, _, token) =>
            {
                if (statements++ > 0)
                {
                    return;
                }

                release.TrySetResult();
                Assert.NotNull(matchRead);
                await matchRead.WaitAsync(TimeSpan.FromSeconds(30), token);
                if (atFirstSpan is not null)
                {
                    await atFirstSpan();
                }
            },
        };
    }

    /// <summary>#10916: the newest-hour sample of 0xA001 (its fixture samples are older), and two statements of the same text in older spans, so the
    /// rare pattern matches in more than one span and the newest span finds a row.</summary>
    private static async Task SeedAcrossSpansAsync(NpgsqlDataSource data, CancellationToken ct)
    {
        await using var c = await data.OpenConnectionAsync(ct);
        var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        async Task Stat(string database, string hash, DateTime at) =>
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_text_digest)
                  VALUES ($1,$2,1,'ix-a',$3,$4,sha256('77'::text::bytea))",
                CollectionIdGenerator.Next(), at, database, hash);

        await Stat("Sales", "0xA001", now - TimeSpan.FromMinutes(10));
        await Stat("Sales", "0xA00F", now - TimeSpan.FromDays(2));
        await Stat("Ops", "0xA00E", now - TimeSpan.FromDays(2.5));
    }

    /// <summary>#10916: the match read comes back with the matching text after the first span, and the budget is spent before the next span can
    /// start (the clock is moved past it as the first span runs), so no span was read by the digests: the reply says plain with matched_texts
    /// null, not probe with a count.</summary>
    [Fact]
    public async Task IndexReady_AMatchReadBackOnceTheBudgetIsSpent_SaysPlain()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await FindQueriesByTextIndexScopeLiveTests.OpenScratchAsync(ct);
        await using var data = NpgsqlDataSource.Create(scratch.ConnectionString);
        var tracker = await FindQueriesByTextIndexScopeLiveTests.BuildIndexAsync(data, ct);
        var bound = new List<NpgsqlDbType>();
        var clock = TimeSpan.Zero;
        var budget = Recording(bound, HeldUntilTheFirstSpan(
            Roomy with { MatchHeadStartMilliseconds = 0, ElapsedClock = () => clock },
            () =>
            {
                clock = TimeSpan.FromMilliseconds(Roomy.Milliseconds + 1);
                return Task.CompletedTask;
            }));

        var planCache = await PlanCacheAsync(data, RarePattern, "ix-a", null, 20, tracker, ct, budget).WaitAsync(TimeSpan.FromSeconds(60), ct);

        Assert.Equal("stopped", planCache.GetProperty("status").GetString());
        Assert.Equal(DarlingMcpFindQueriesByTextTools.SampleReadPlain, planCache.GetProperty("sample_read").GetString());
        Assert.Equal(JsonValueKind.Null, planCache.GetProperty("matched_texts").ValueKind);
        Assert.Equal(NpgsqlDbType.Text, Assert.Single(bound));
    }

    /// <summary>#10916: the match read finds no text, the text arrives after it read the store and before the first span runs, and that span finds
    /// a row by testing its texts. The zero-match end would stop there beside that row. #10937: the spans left are read by the probe with no
    /// digests bound, whose own pattern match finds the text, so the reply says probe with matched_texts 0 and lists what the index-off read
    /// lists, an older span's row included.</summary>
    [Fact]
    public async Task IndexReady_NoMatchedTextAfterASpanFoundARow_TheSpansLeftTakeTheProbe()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await FindQueriesByTextIndexScopeLiveTests.OpenScratchAsync(ct);
        await using var data = NpgsqlDataSource.Create(scratch.ConnectionString);
        var tracker = await FindQueriesByTextIndexScopeLiveTests.BuildIndexAsync(data, ct);
        var bound = new List<NpgsqlDbType>();
        const string pattern = "late_arrival_marker";

        async Task TheTextArrives()
        {
            await using var c = await data.OpenConnectionAsync(ct);
            var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.query_text_dim (digest, query_text, last_seen)
                  VALUES (sha256('late-arrival'::bytea), 'SELECT * FROM dbo.Late_Arrival_Marker WHERE Id = @p', timezone('UTC', now()))");
            foreach (var (hash, at) in new[] { ("0xC001", now - TimeSpan.FromMinutes(10)), ("0xC002", now - TimeSpan.FromDays(2)) })
            {
                await DarlingMcpTestData.ExecAsync(c, ct,
                    @"INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_text_digest)
                      VALUES ($1,$2,1,'ix-a','Sales',$3,sha256('late-arrival'::bytea))",
                    CollectionIdGenerator.Next(), at, hash);
            }
        }

        var budget = Recording(bound, HeldUntilTheFirstSpan(Roomy with { MatchHeadStartMilliseconds = 0 }, TheTextArrives));

        var planCache = await PlanCacheAsync(data, pattern, "ix-a", null, 20, tracker, ct, budget).WaitAsync(TimeSpan.FromSeconds(60), ct);
        var plain = await PlanCacheAsync(data, pattern, "ix-a", null, 20, new QueryTextTrigramIndexTracker(), ct);

        Assert.True(planCache.GetProperty("status").GetString() == "ok", planCache.GetProperty("message").ToString());
        Assert.Equal(["0xC001@Sales", "0xC002@Sales"], Keys(planCache));
        AssertSameRows(planCache, plain);
        AssertTheSpansLeftTookTheProbeWithNoDigests(planCache, bound);
    }

    /// <summary>#10937: the match read came back with no text once the newest span had been read by testing its texts: every span after it was
    /// read by the probe statement, bound with the digests type, and the reply says probe with matched_texts 0.</summary>
    private static void AssertTheSpansLeftTookTheProbeWithNoDigests(JsonElement planCache, List<NpgsqlDbType> bound)
    {
        Assert.Equal(DarlingMcpFindQueriesByTextTools.SampleReadProbe, planCache.GetProperty("sample_read").GetString());
        Assert.Equal(0, planCache.GetProperty("matched_texts").GetInt32());
        Assert.True(bound.Count > 1, "the newest span tests its texts and the spans after it are read by the probe");
        Assert.Equal(NpgsqlDbType.Text, bound[0]);
        Assert.All(bound.Skip(1), type => Assert.Equal(Digests, type));
    }

    /// <summary>The handover the two tests below drive: the newest span tests its texts, every span after it is read by the digests, and the page is
    /// the index-off read's, a statement the newest span found and older spans hold too listed once.</summary>
    private static void AssertHandedOverAfterTheNewestSpan(JsonElement planCache, JsonElement plain, List<NpgsqlDbType> bound)
    {
        Assert.True(planCache.GetProperty("status").GetString() == "ok", planCache.GetProperty("message").ToString());
        Assert.Equal(["0xA001@Sales", "0xA00F@Sales", "0xA00E@Ops"], Keys(planCache));
        AssertSameRows(planCache, plain);
        Assert.Equal(DarlingMcpFindQueriesByTextTools.SampleReadProbe, planCache.GetProperty("sample_read").GetString());
        Assert.Equal(1, planCache.GetProperty("matched_texts").GetInt32());
        Assert.True(bound.Count > 1, "the rows sit in more than one span, so the search ran more than one sample statement");
        Assert.Equal(NpgsqlDbType.Text, bound[0]);
        Assert.All(bound.Skip(1), type => Assert.Equal(Digests, type));
    }

    /// <summary>#10916: a match read that comes back in the middle of the spans hands the spans not yet read to the probe. The spans start at once
    /// (head start 0) and the match read is held until the newest span has started, so that span tests its texts and the next one finds the
    /// matched digests in.</summary>
    [Fact]
    public async Task IndexReady_AMatchReadBackBetweenSpans_HandsTheSpansLeftToTheProbe()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await FindQueriesByTextIndexScopeLiveTests.OpenScratchAsync(ct);
        await using var data = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedAcrossSpansAsync(data, ct);
        var tracker = await FindQueriesByTextIndexScopeLiveTests.BuildIndexAsync(data, ct);
        var bound = new List<NpgsqlDbType>();
        var budget = Recording(bound, HeldUntilTheFirstSpan(Roomy with { MatchHeadStartMilliseconds = 0 }));

        var planCache = await PlanCacheAsync(data, RarePattern, "ix-a", null, 20, tracker, ct, budget).WaitAsync(TimeSpan.FromSeconds(60), ct);
        var plain = await PlanCacheAsync(data, RarePattern, "ix-a", null, 20, new QueryTextTrigramIndexTracker(), ct);

        AssertHandedOverAfterTheNewestSpan(planCache, plain, bound);
    }

    /// <summary>#10916 with #9150, at the tool's own budget and the head start it gives (an eighth of it): a match read held past the head start
    /// leaves the newest span to the span read, and once it is back, after that span has started, the spans left take the probe. The clock the
    /// budget is spent against stays at zero, so the budget never decides the result; the head start runs out on the held match read.</summary>
    [Fact]
    public async Task IndexReady_AtTheToolsBudget_AMatchReadPastTheHeadStartHandsTheSpansLeftToTheProbe()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await FindQueriesByTextIndexScopeLiveTests.OpenScratchAsync(ct);
        await using var data = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedAcrossSpansAsync(data, ct);
        var tracker = await FindQueriesByTextIndexScopeLiveTests.BuildIndexAsync(data, ct);
        var bound = new List<NpgsqlDbType>();
        var budget = Recording(bound, HeldUntilTheFirstSpan(DarlingMcpFindQueriesByTextTools.SourceBudget.Default with { ElapsedClock = () => TimeSpan.Zero }));

        var planCache = await PlanCacheAsync(data, RarePattern, "ix-a", null, 20, tracker, ct, budget).WaitAsync(TimeSpan.FromSeconds(60), ct);
        var plain = await PlanCacheAsync(data, RarePattern, "ix-a", null, 20, new QueryTextTrigramIndexTracker(), ct);

        AssertHandedOverAfterTheNewestSpan(planCache, plain, bound);
    }

    /// <summary>#10933: a text stored once the match read is back, with its samples in an older span only. The match read is held until the newest
    /// span starts, and the text is stored as that span starts, so the newest span finds no row of it.</summary>
    private static Func<Task> ALateText(NpgsqlDataSource data, string key, string text, string hash, CancellationToken ct) => async () =>
    {
        await using var c = await data.OpenConnectionAsync(ct);
        var at = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified) - TimeSpan.FromDays(2.5);
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.query_text_dim (digest, query_text, last_seen)
              VALUES (sha256($1::text::bytea), $2, timezone('UTC', now()))",
            key, text);
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_text_digest)
              VALUES ($1,$2,1,'ix-a','Sales',$3,sha256($4::text::bytea))",
            CollectionIdGenerator.Next(), at, hash, key);
    };

    /// <summary>#10933: the match read is not held, and the head start waits for it, so the newest span is read by the digests. Once the match read is
    /// back (30 s fail-safe), and before the newest span's statement runs, <paramref name="atFirstSpan"/> runs.</summary>
    private static DarlingMcpFindQueriesByTextTools.SourceBudget BackBeforeTheFirstSpan(Func<Task> atFirstSpan)
    {
        Task? matchRead = null;
        var statements = 0;
        return Roomy with
        {
            MatchHeadStartMilliseconds = 60_000,
            MatchReadStarted = task => matchRead = task,
            BeforeStatement = async (_, _, token) =>
            {
                if (statements++ > 0)
                {
                    return;
                }

                Assert.NotNull(matchRead);
                await matchRead.WaitAsync(TimeSpan.FromSeconds(30), token);
                await atFirstSpan();
            },
        };
    }

    /// <summary>#10933: a past time from the store's clock, a second before the search starts, for the batch's rows to carry. No read under test
    /// reads it: the batch is found by its commit after the match read, whatever time it carries.</summary>
    private static async Task<DateTime> BeforeTheSearchAsync(NpgsqlDataSource data, CancellationToken ct)
    {
        await using var c = await data.OpenConnectionAsync(ct);
        await using var clock = new NpgsqlCommand("SELECT timezone('UTC', now()) - interval '1 second'", c);
        return (DateTime)(await clock.ExecuteScalarAsync(ct))!;
    }

    /// <summary>#10933: the shape the collector writes for a batch in flight as the match read runs: the text row and its sample, in one
    /// transaction, carry the one collection time the batch took, <paramref name="collected"/>, and the batch commits once the match read is back.
    /// What the tests show is a batch committed after the match read, whatever time it carries.</summary>
    private static Func<Task> ABatchInFlight(
        NpgsqlDataSource data, DateTime collected, string key, string text, string hash, CancellationToken ct) => async () =>
    {
        await using var c = await data.OpenConnectionAsync(ct);
        await using var batch = await c.BeginTransactionAsync(ct);
        await using (var dim = new NpgsqlCommand(
            "INSERT INTO collect.query_text_dim (digest, query_text, last_seen) VALUES (sha256($1::text::bytea), $2, $3)", c, batch))
        {
            dim.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = key });
            dim.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = text });
            dim.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = collected });
            await dim.ExecuteNonQueryAsync(ct);
        }

        await using (var sample = new NpgsqlCommand(
            @"INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_text_digest)
              VALUES ($1,$2,1,'ix-a','Sales',$3,sha256($4::text::bytea))", c, batch))
        {
            sample.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = CollectionIdGenerator.Next() });
            sample.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = collected });
            sample.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = hash });
            sample.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = key });
            await sample.ExecuteNonQueryAsync(ct);
        }

        await batch.CommitAsync(ct);
    };

    /// <summary>#10933, the collector's shape: a matching text's batch commits after the match read, so the match read does not hold it, whatever
    /// time its rows carry. The newest span is read by the digests and lists it, because each probe span matches the pattern again in its own
    /// statement, and the reply equals the index-off read.</summary>
    [Fact]
    public async Task IndexReady_AMatchingTextCollectedBeforeTheMatchReadAndStoredAfterIt_TheNewestSpanListsIt()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await FindQueriesByTextIndexScopeLiveTests.OpenScratchAsync(ct);
        await using var data = NpgsqlDataSource.Create(scratch.ConnectionString);
        var tracker = await FindQueriesByTextIndexScopeLiveTests.BuildIndexAsync(data, ct);
        var collected = await BeforeTheSearchAsync(data, ct);
        var bound = new List<NpgsqlDbType>();
        var budget = Recording(bound, BackBeforeTheFirstSpan(
            ABatchInFlight(data, collected, "in-flight-77", "SELECT * FROM dbo.Orders_77 WHERE InFlight = @p", "0xE177", ct)));

        var planCache = await PlanCacheAsync(data, RarePattern, "ix-a", null, 20, tracker, ct, budget).WaitAsync(TimeSpan.FromSeconds(60), ct);
        var plain = await PlanCacheAsync(data, RarePattern, "ix-a", null, 20, new QueryTextTrigramIndexTracker(), ct);

        Assert.True(planCache.GetProperty("status").GetString() == "ok", planCache.GetProperty("message").ToString());
        Assert.Contains("0xE177@Sales", Keys(planCache));
        AssertSameRows(planCache, plain);
        Assert.Equal(DarlingMcpFindQueriesByTextTools.SampleReadProbe, planCache.GetProperty("sample_read").GetString());
        Assert.Equal(1, planCache.GetProperty("matched_texts").GetInt32());
        Assert.NotEmpty(bound);
        Assert.All(bound, type => Assert.Equal(Digests, type));
    }

    /// <summary>#10933: the same batch in flight with a text the pattern does not match, the reply equal to the index-off read. A guard on the
    /// probe span's pattern test: no read lists a text the pattern does not match, so it passes without the per-span rerun too, and fails only
    /// on a rerun that takes every text stored since.</summary>
    [Fact]
    public async Task IndexReady_ANonMatchingTextStoredAfterTheMatchRead_IsNotListed()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await FindQueriesByTextIndexScopeLiveTests.OpenScratchAsync(ct);
        await using var data = NpgsqlDataSource.Create(scratch.ConnectionString);
        var tracker = await FindQueriesByTextIndexScopeLiveTests.BuildIndexAsync(data, ct);
        var collected = await BeforeTheSearchAsync(data, ct);
        var bound = new List<NpgsqlDbType>();
        var budget = Recording(bound, BackBeforeTheFirstSpan(
            ABatchInFlight(data, collected, "in-flight-other", "SELECT * FROM dbo.Invoices_9 WHERE InFlight = @p", "0xE178", ct)));

        var planCache = await PlanCacheAsync(data, RarePattern, "ix-a", null, 20, tracker, ct, budget).WaitAsync(TimeSpan.FromSeconds(60), ct);
        var plain = await PlanCacheAsync(data, RarePattern, "ix-a", null, 20, new QueryTextTrigramIndexTracker(), ct);

        Assert.True(planCache.GetProperty("status").GetString() == "ok", planCache.GetProperty("message").ToString());
        Assert.Equal(["0xA001@Sales"], Keys(planCache));
        AssertSameRows(planCache, plain);
        Assert.Equal(DarlingMcpFindQueriesByTextTools.SampleReadProbe, planCache.GetProperty("sample_read").GetString());
        Assert.NotEmpty(bound);
        Assert.All(bound, type => Assert.Equal(Digests, type));
    }

    /// <summary>#10933: the match read finds the rare pattern's text, and a second matching text is stored once it is back, its samples in an older
    /// span. The spans after the newest are read by the digests, which do not hold the second text, and by the matching texts each span's statement
    /// matches again, so the reply lists the second text's row and equals the index-off read.</summary>
    [Fact]
    public async Task IndexReady_AMatchingTextStoredAfterTheMatchRead_TheProbeSpansListIt()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await FindQueriesByTextIndexScopeLiveTests.OpenScratchAsync(ct);
        await using var data = NpgsqlDataSource.Create(scratch.ConnectionString);
        var tracker = await FindQueriesByTextIndexScopeLiveTests.BuildIndexAsync(data, ct);
        var bound = new List<NpgsqlDbType>();
        var budget = Recording(bound, HeldUntilTheFirstSpan(
            Roomy with { MatchHeadStartMilliseconds = 0 },
            ALateText(data, "late-77", "SELECT * FROM dbo.Orders_77 WHERE Late = @p", "0xE077", ct)));

        var planCache = await PlanCacheAsync(data, RarePattern, "ix-a", null, 20, tracker, ct, budget).WaitAsync(TimeSpan.FromSeconds(60), ct);
        var plain = await PlanCacheAsync(data, RarePattern, "ix-a", null, 20, new QueryTextTrigramIndexTracker(), ct);

        Assert.True(planCache.GetProperty("status").GetString() == "ok", planCache.GetProperty("message").ToString());
        Assert.Contains("0xE077@Sales", Keys(planCache));
        AssertSameRows(planCache, plain);
        Assert.Equal(DarlingMcpFindQueriesByTextTools.SampleReadProbe, planCache.GetProperty("sample_read").GetString());
        Assert.Equal(1, planCache.GetProperty("matched_texts").GetInt32());
        Assert.True(bound.Count > 1, "the newest span tests its texts and the spans after it are read by the digests");
        Assert.Equal(NpgsqlDbType.Text, bound[0]);
        Assert.All(bound.Skip(1), type => Assert.Equal(Digests, type));
    }

    /// <summary>#10933: the match read finds no text, and the matching text is stored once it is back, its samples in an older span only, so the
    /// newest span finds no row. The zero-match end is taken only before any span is read. #10937: the spans left are read by the probe with no
    /// digests bound, whose own pattern match finds the text, so the reply lists the text's row, as the index-off read does.</summary>
    [Fact]
    public async Task IndexReady_NoMatchedTextAndALateTextInAnOlderSpan_TheSpansLeftListIt()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await FindQueriesByTextIndexScopeLiveTests.OpenScratchAsync(ct);
        await using var data = NpgsqlDataSource.Create(scratch.ConnectionString);
        var tracker = await FindQueriesByTextIndexScopeLiveTests.BuildIndexAsync(data, ct);
        var bound = new List<NpgsqlDbType>();
        const string pattern = "late_older_marker";
        var budget = Recording(bound, HeldUntilTheFirstSpan(
            Roomy with { MatchHeadStartMilliseconds = 0 },
            ALateText(data, "late-older", "SELECT * FROM dbo.Late_Older_Marker WHERE Id = @p", "0xC101", ct)));

        var planCache = await PlanCacheAsync(data, pattern, "ix-a", null, 20, tracker, ct, budget).WaitAsync(TimeSpan.FromSeconds(60), ct);
        var plain = await PlanCacheAsync(data, pattern, "ix-a", null, 20, new QueryTextTrigramIndexTracker(), ct);

        Assert.True(planCache.GetProperty("status").GetString() == "ok", planCache.GetProperty("message").ToString());
        Assert.Equal(["0xC101@Sales"], Keys(planCache));
        AssertSameRows(planCache, plain);
        AssertTheSpansLeftTookTheProbeWithNoDigests(planCache, bound);
    }

    /// <summary>#10937: the match read finds no text and comes back once the newest span has been read by testing its texts, and no text is stored
    /// later. Every span left is read by the probe with no digests bound, and the reply is empty and complete, as the index-off read is.</summary>
    [Fact]
    public async Task IndexReady_NoMatchedTextOnceASpanWasRead_IsEmptyAndTheSpansLeftTakeTheProbe()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await FindQueriesByTextIndexScopeLiveTests.OpenScratchAsync(ct);
        await using var data = NpgsqlDataSource.Create(scratch.ConnectionString);
        var tracker = await FindQueriesByTextIndexScopeLiveTests.BuildIndexAsync(data, ct);
        var bound = new List<NpgsqlDbType>();
        const string pattern = "no_such_table_anywhere";
        var budget = Recording(bound, HeldUntilTheFirstSpan(Roomy with { MatchHeadStartMilliseconds = 0 }));

        var planCache = await PlanCacheAsync(data, pattern, "ix-a", null, 20, tracker, ct, budget).WaitAsync(TimeSpan.FromSeconds(60), ct);
        var plain = await PlanCacheAsync(data, pattern, "ix-a", null, 20, new QueryTextTrigramIndexTracker(), ct);

        Assert.True(planCache.GetProperty("status").GetString() == "empty", planCache.GetProperty("message").ToString());
        Assert.True(planCache.GetProperty("searched").GetProperty("complete").GetBoolean());
        Assert.True(plain.GetProperty("searched").GetProperty("complete").GetBoolean());
        Assert.Empty(Keys(planCache));
        AssertSameRows(planCache, plain);
        AssertTheSpansLeftTookTheProbeWithNoDigests(planCache, bound);
    }

    /// <summary>The SHA-256 digest the fixtures store for a text key.</summary>
    private static byte[] DigestOf(string key) => System.Security.Cryptography.SHA256.HashData(System.Text.Encoding.UTF8.GetBytes(key));

    /// <summary>#10916: two query_hash and database keys, each sighted with two matching texts at the same time. Both reads list the text with the
    /// lower digest, so the excerpt is the same whichever read a span takes. #10933: 0xD001's higher digest (tie-b) is stored first. #10940: 0xD002's
    /// lower digest is stored first, so a read that picks the first row it meets in either storage order lists the higher digest for one of them.</summary>
    [Fact]
    public async Task TwoTextsTiedOnTheirNewestSighting_BothReadsListTheLowerDigest()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await FindQueriesByTextIndexScopeLiveTests.OpenScratchAsync(ct);
        await using var data = NpgsqlDataSource.Create(scratch.ConnectionString);
        const string pattern = "tie_break_marker";
        var texts = new[] { ("tie-b", "Tie_Second"), ("tie-a", "Tie_First") };
        Assert.True(DigestOf(texts[0].Item1).AsSpan().SequenceCompareTo(DigestOf(texts[1].Item1)) > 0, "0xD001's text stored first has the higher digest");
        var second = new[] { ("tie-c", "Tie_Third"), ("tie-d", "Tie_Fourth") }.OrderBy(t => DigestOf(t.Item1), ByteOrder.Instance).ToArray();
        await using (var c = await data.OpenConnectionAsync(ct))
        {
            var at = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified) - TimeSpan.FromMinutes(10);
            foreach (var (hash, set) in new[] { ("0xD001", texts), ("0xD002", second) })
            {
                foreach (var (key, table) in set)
                {
                    await DarlingMcpTestData.ExecAsync(c, ct,
                        @"INSERT INTO collect.query_text_dim (digest, query_text, last_seen)
                          VALUES (sha256($1::text::bytea), 'SELECT tie_break_marker FROM dbo.' || $2, timezone('UTC', now()))",
                        key, table);
                    await DarlingMcpTestData.ExecAsync(c, ct,
                        @"INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_text_digest)
                          VALUES ($1,$2,1,'ix-a','Sales',$3,sha256($4::text::bytea))",
                        CollectionIdGenerator.Next(), at, hash, key);
                }
            }
        }

        var lower = texts.OrderBy(t => DigestOf(t.Item1), ByteOrder.Instance).First().Item2;
        var tracker = await FindQueriesByTextIndexScopeLiveTests.BuildIndexAsync(data, ct);

        var probe = await PlanCacheAsync(data, pattern, "ix-a", null, 20, tracker, ct);
        var plain = await PlanCacheAsync(data, pattern, "ix-a", null, 20, new QueryTextTrigramIndexTracker(), ct);

        Assert.Equal(DarlingMcpFindQueriesByTextTools.SampleReadProbe, probe.GetProperty("sample_read").GetString());
        Assert.Equal(4, probe.GetProperty("matched_texts").GetInt32());
        Assert.Equal(["0xD001@Sales", "0xD002@Sales"], Keys(probe));
        foreach (var read in new[] { probe, plain })
        {
            Assert.Contains("dbo." + lower, read.GetProperty("rows")[0].GetProperty("excerpt").GetString());
            Assert.Contains("dbo." + second[0].Item2, read.GetProperty("rows")[1].GetProperty("excerpt").GetString());
        }

        AssertSameRows(probe, plain);
    }

    /// <summary>#10937: the tie across the probe's two arms. One query_hash and database sighted with two matching texts at the same time: the
    /// higher digest (tie-b) is stored before the search, so the match read finds it and the first arm reads its sample, and the lower one (tie-a)
    /// is stored once the match read is back, so only the statement's own pattern match finds it and the second arm reads its sample. #10940: a
    /// second key, 0xD002, has its lower digest in the first arm and its higher one in the second, so a read that keeps the row of whichever arm it
    /// meets first lists the higher digest for one of the two keys. The reply lists each key's lower digest's text, as the index-off read does.</summary>
    [Fact]
    public async Task TwoTextsTiedOnTheirNewestSighting_TheLowerDigestStoredAfterTheMatchRead_IsListed()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await FindQueriesByTextIndexScopeLiveTests.OpenScratchAsync(ct);
        await using var data = NpgsqlDataSource.Create(scratch.ConnectionString);
        const string pattern = "tie_break_marker";
        Assert.True(DigestOf("tie-b").AsSpan().SequenceCompareTo(DigestOf("tie-a")) > 0, "the text the match read finds has the higher digest");
        var second = new[] { ("tie-c", "Tie_Third"), ("tie-d", "Tie_Fourth") }.OrderBy(t => DigestOf(t.Item1), ByteOrder.Instance).ToArray();
        var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        var at = new DateTime(now.Year, now.Month, now.Day, now.Hour, now.Minute, now.Second, DateTimeKind.Unspecified) - TimeSpan.FromMinutes(10);

        async Task StoreAsync(string hash, string key, string table)
        {
            await using var c = await data.OpenConnectionAsync(ct);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.query_text_dim (digest, query_text, last_seen)
                  VALUES (sha256($1::text::bytea), 'SELECT tie_break_marker FROM dbo.' || $2, timezone('UTC', now()))",
                key, table);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_text_digest)
                  VALUES ($1,$2,1,'ix-a','Sales',$3,sha256($4::text::bytea))",
                CollectionIdGenerator.Next(), at, hash, key);
        }

        await StoreAsync("0xD001", "tie-b", "Tie_Second");
        await StoreAsync("0xD002", second[0].Item1, second[0].Item2);
        var tracker = await FindQueriesByTextIndexScopeLiveTests.BuildIndexAsync(data, ct);
        var bound = new List<NpgsqlDbType>();
        var budget = Recording(bound, BackBeforeTheFirstSpan(async () =>
        {
            await StoreAsync("0xD001", "tie-a", "Tie_First");
            await StoreAsync("0xD002", second[1].Item1, second[1].Item2);
        }));

        var probe = await PlanCacheAsync(data, pattern, "ix-a", null, 20, tracker, ct, budget).WaitAsync(TimeSpan.FromSeconds(60), ct);
        var plain = await PlanCacheAsync(data, pattern, "ix-a", null, 20, new QueryTextTrigramIndexTracker(), ct);

        Assert.Equal(DarlingMcpFindQueriesByTextTools.SampleReadProbe, probe.GetProperty("sample_read").GetString());
        Assert.Equal(2, probe.GetProperty("matched_texts").GetInt32());
        Assert.NotEmpty(bound);
        Assert.All(bound, type => Assert.Equal(Digests, type));
        Assert.Equal(["0xD001@Sales", "0xD002@Sales"], Keys(probe));
        Assert.Contains("dbo.Tie_First", probe.GetProperty("rows")[0].GetProperty("excerpt").GetString());
        Assert.Contains("dbo." + second[0].Item2, probe.GetProperty("rows")[1].GetProperty("excerpt").GetString());
        AssertSameRows(probe, plain);
    }

    /// <summary>bytea order: byte by byte, unsigned.</summary>
    private sealed class ByteOrder : IComparer<byte[]>
    {
        public static ByteOrder Instance { get; } = new();

        public int Compare(byte[]? x, byte[]? y) => x.AsSpan().SequenceCompareTo(y);
    }

    /// <summary>#10940: a rare pattern with no letter or digit, <c>)=(</c>, which gives the text index no trigram to narrow by. No match read runs,
    /// every span takes the span read, and the reply says plain and equals the index-off read.</summary>
    [Fact]
    public async Task IndexReady_APatternWithNoTrigram_RunsNoMatchReadAndTakesTheSpanRead()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await FindQueriesByTextIndexScopeLiveTests.OpenScratchAsync(ct);
        await using var data = NpgsqlDataSource.Create(scratch.ConnectionString);
        await ALateText(data, "no-trigram", "SELECT a FROM dbo.Pairs WHERE (a)=(b)", "0xE301", ct)();
        var tracker = await FindQueriesByTextIndexScopeLiveTests.BuildIndexAsync(data, ct);
        const string pattern = ")=(";
        Assert.False(DarlingMcpFindQueriesByTextTools.PatternHasTrigram(pattern));
        var bound = new List<NpgsqlDbType>();
        var matchReads = 0;
        var budget = Recording(bound) with { MatchStarting = () => Interlocked.Increment(ref matchReads) };

        var planCache = await PlanCacheAsync(data, pattern, "ix-a", null, 20, tracker, ct, budget);
        var plain = await PlanCacheAsync(data, pattern, "ix-a", null, 20, new QueryTextTrigramIndexTracker(), ct);

        Assert.True(planCache.GetProperty("status").GetString() == "ok", planCache.GetProperty("message").ToString());
        Assert.Equal(["0xE301@Sales"], Keys(planCache));
        AssertSameRows(planCache, plain);
        Assert.Equal(0, Volatile.Read(ref matchReads));
        Assert.Equal(DarlingMcpFindQueriesByTextTools.SampleReadPlain, planCache.GetProperty("sample_read").GetString());
        Assert.Equal(JsonValueKind.Null, planCache.GetProperty("matched_texts").ValueKind);
        Assert.NotEmpty(bound);
        Assert.All(bound, type => Assert.Equal(NpgsqlDbType.Text, type));
    }

    /// <summary>#10940: the digest cap lowered to 2. The match read finds the rare pattern's one text, and three more matching texts are stored once it
    /// is back, one with its sample in the newest span. The newest span's late finds more texts than the cap, so that span lists no row and it and
    /// the spans left take the span read. The reply says plain and equals the index-off read.</summary>
    [Fact]
    public async Task IndexReady_LateFindsMoreTextsThanTheCap_TheSpansLeftTakeTheSpanRead()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await FindQueriesByTextIndexScopeLiveTests.OpenScratchAsync(ct);
        await using var data = NpgsqlDataSource.Create(scratch.ConnectionString);
        var tracker = await FindQueriesByTextIndexScopeLiveTests.BuildIndexAsync(data, ct);
        var collected = await BeforeTheSearchAsync(data, ct);
        var inFlight = ABatchInFlight(data, collected, "over-1", "SELECT * FROM dbo.Orders_77 WHERE Over1 = @p", "0xE201", ct);
        var older2 = ALateText(data, "over-2", "SELECT * FROM dbo.Orders_77 WHERE Over2 = @p", "0xE202", ct);
        var older3 = ALateText(data, "over-3", "SELECT * FROM dbo.Orders_77 WHERE Over3 = @p", "0xE203", ct);
        var bound = new List<NpgsqlDbType>();
        var budget = Recording(bound, BackBeforeTheFirstSpan(async () =>
        {
            await inFlight();
            await older2();
            await older3();
        }) with { DigestCap = 2 });

        var planCache = await PlanCacheAsync(data, RarePattern, "ix-a", null, 20, tracker, ct, budget).WaitAsync(TimeSpan.FromSeconds(60), ct);
        var plain = await PlanCacheAsync(data, RarePattern, "ix-a", null, 20, new QueryTextTrigramIndexTracker(), ct);

        Assert.True(planCache.GetProperty("status").GetString() == "ok", planCache.GetProperty("message").ToString());
        Assert.Equal(["0xA001@Sales", "0xE201@Sales", "0xE202@Sales", "0xE203@Sales"], Keys(planCache).Order().ToArray());
        AssertSameRows(planCache, plain);
        Assert.True(planCache.GetProperty("searched").GetProperty("complete").GetBoolean());
        Assert.Equal(
            planCache.GetProperty("searched").GetProperty("window_from").GetString(),
            planCache.GetProperty("searched").GetProperty("searched_from").GetString());
        Assert.Equal(DarlingMcpFindQueriesByTextTools.SampleReadPlain, planCache.GetProperty("sample_read").GetString());
        Assert.Equal(JsonValueKind.Null, planCache.GetProperty("matched_texts").ValueKind);
        Assert.True(bound.Count > 2, "the newest span is read by the digests, then again by the span read, and the spans left by the span read");
        Assert.Equal(Digests, bound[0]);
        Assert.All(bound.Skip(1), type => Assert.Equal(NpgsqlDbType.Text, type));
    }

    /// <summary>#10940: the same setup, and the budget is spent as the newest span's digest read runs (the clock is moved past it once that statement
    /// is bound), so the span read that would take the span again never starts. The over span listed no row and searched no part, so the reply says
    /// stopped with nothing searched: the message ends "not an answer: nothing was searched", not "the matches in the part searched", and
    /// searched has no part to name.</summary>
    [Fact]
    public async Task IndexReady_LateOverTheCapThenTheBudgetOutOnTheRedo_SaysNothingWasSearched()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await FindQueriesByTextIndexScopeLiveTests.OpenScratchAsync(ct);
        await using var data = NpgsqlDataSource.Create(scratch.ConnectionString);
        var tracker = await FindQueriesByTextIndexScopeLiveTests.BuildIndexAsync(data, ct);
        var collected = await BeforeTheSearchAsync(data, ct);
        var inFlight = ABatchInFlight(data, collected, "over-1", "SELECT * FROM dbo.Orders_77 WHERE Over1 = @p", "0xE201", ct);
        var older2 = ALateText(data, "over-2", "SELECT * FROM dbo.Orders_77 WHERE Over2 = @p", "0xE202", ct);
        var older3 = ALateText(data, "over-3", "SELECT * FROM dbo.Orders_77 WHERE Over3 = @p", "0xE203", ct);
        var clock = TimeSpan.Zero;
        var bound = new List<NpgsqlDbType>();
        var budget = Recording(bound, BackBeforeTheFirstSpan(async () =>
        {
            await inFlight();
            await older2();
            await older3();
            clock = TimeSpan.FromMilliseconds(Roomy.Milliseconds + 1);
        }) with { DigestCap = 2, ElapsedClock = () => clock });

        var planCache = await PlanCacheAsync(data, RarePattern, "ix-a", null, 20, tracker, ct, budget).WaitAsync(TimeSpan.FromSeconds(60), ct);

        var message = planCache.GetProperty("message").GetString();
        Assert.Equal("stopped", planCache.GetProperty("status").GetString());
        Assert.Contains("not an answer: nothing was searched", message);
        Assert.DoesNotContain("the matches in the part searched", message);
        Assert.Contains("rows below (none)", message);
        Assert.Equal(0, planCache.GetProperty("returned").GetInt32());
        Assert.Equal(Digests, Assert.Single(bound));
        Assert.False(planCache.GetProperty("searched").GetProperty("complete").GetBoolean());
    }

    [Fact]
    public async Task IndexReady_NothingMatches_IsEmptyAndRunsNoSampleStatement()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await FindQueriesByTextIndexScopeLiveTests.OpenScratchAsync(ct);
        await using var data = NpgsqlDataSource.Create(scratch.ConnectionString);
        var tracker = await FindQueriesByTextIndexScopeLiveTests.BuildIndexAsync(data, ct);
        var bound = new List<NpgsqlDbType>();

        var reply = await ReplyAsync(data, "no_such_table_anywhere", "ix-a", null, 20, tracker, ct, Recording(bound));
        var planCache = reply.GetProperty("sources").GetProperty("plan_cache");

        Assert.Equal("empty", planCache.GetProperty("status").GetString());
        Assert.Equal(DarlingMcpFindQueriesByTextTools.SampleReadProbe, planCache.GetProperty("sample_read").GetString());
        Assert.Equal(0, planCache.GetProperty("matched_texts").GetInt32());
        Assert.Equal(0, planCache.GetProperty("returned").GetInt32());
        Assert.Empty(bound);
        Assert.Equal("empty", reply.GetProperty("sources").GetProperty("query_store").GetProperty("status").GetString());
    }

    /// <summary>The option unset, off, or on with the index not built yet: the span read serves the search and the reply carries neither field.</summary>
    [Theory]
    [InlineData("unset")]
    [InlineData("off")]
    [InlineData("on, not built")]
    public async Task IndexNotReady_TheReplyCarriesNeitherField(string option)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await FindQueriesByTextIndexScopeLiveTests.OpenScratchAsync(ct);
        await using var data = NpgsqlDataSource.Create(scratch.ConnectionString);
        var tracker = new QueryTextTrigramIndexTracker();
        if (option != "unset")
        {
            tracker.Configure(option != "off");
        }

        var bound = new List<NpgsqlDbType>();
        var planCache = await PlanCacheAsync(data, RarePattern, "ix-a", null, 20, tracker, ct, Recording(bound));

        Assert.Equal("ok", planCache.GetProperty("status").GetString());
        Assert.Equal(["0xA001@Sales"], Keys(planCache));
        Assert.False(planCache.TryGetProperty("sample_read", out _));
        Assert.False(planCache.TryGetProperty("matched_texts", out _));
        Assert.All(bound, type => Assert.Equal(NpgsqlDbType.Text, type));
    }
}
