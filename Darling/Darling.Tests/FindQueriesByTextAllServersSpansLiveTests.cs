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
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Each test creates its own scratch database through ScratchPostgres and
   works entirely inside it, so it cannot race live collection. */
/// <summary>
/// #8570: the all-servers plan-cache probe of <c>find_queries_by_text</c> searches the raw tier newest first, in the spans the one-server
/// search uses, inside its one budget, so a budget that runs out hands back the newest matches and says how much of the window was searched,
/// and every server, query_hash and database is listed once, with its newest sighting. The budget is spent through the source's test clock, so
/// where it runs out is a fixed point, not a race: the clock reads zero until the first span's statement has run and past the budget after it.
/// #9605: the newest samples are read first, in a lookup span, and the matched texts only when that leaves the page short, on a
/// connection of their own (#14120); every lookup span is sized by a row count and by nothing else, so a store of fewer samples than the first
/// span reads is searched whole by the first statement. The seeds here hold a handful of samples, so the tests that follow a search past its
/// first statement read two samples a span (<see cref="SmallSpanRows"/>). A search that finishes lists what the whole-window join lists.
/// </summary>
public sealed class FindQueriesByTextAllServersSpansLiveTests
{
    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private const string SkipReason = "Set DARLING_TEST_PG to a Postgres connection string to run the find_queries_by_text all-servers span live tests.";

    /// <summary>The samples a lookup span reads for each of its parts in the tests that need more than one span of a seed of six or seven
    /// samples: the newest span then holds the samples of half an hour ago and the rest of the window is left to the statements after it.</summary>
    private const int SmallSpanRows = 2;

    private const string LedgerHash = "0xAA01";
    private const string CountHash = "0xBB02";
    private const string OtherHash = "0xDD04";

    /// <summary>Two texts that name dbo.Ledger and one that does not, on two servers. The ledger statement ran on span-a half an hour ago, two hours
    /// ago and three days ago, and on span-b, with the same query_hash and database, three days and an hour ago; the count statement ran on
    /// span-a three days and a half hour ago; the other statement ran on span-a half an hour ago. Only span-a's ledger and other statements sit in
    /// the newest span.</summary>
    private static async Task<(ScratchPostgres Scratch, DateTime NewestSample)> OpenScratchAsync(CancellationToken ct)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var c = new NpgsqlConnection(scratch.ConnectionString);
        await c.OpenAsync(ct);
        await PgMigrations.MigrateAsync(c, ct);
        await DarlingMcpTestData.RegisterServerAsync(c, 1, "span-a", ct);
        await DarlingMcpTestData.RegisterServerAsync(c, 2, "span-b", ct);
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.query_text_dim (digest, query_text, last_seen)
              VALUES (sha256('ledger'::text::bytea), 'SELECT * FROM dbo.Ledger WHERE LedgerId = @p', timezone('UTC', now())),
                     (sha256('count'::text::bytea), 'SELECT COUNT(*) FROM dbo.Ledger', timezone('UTC', now())),
                     (sha256('other'::text::bytea), 'SELECT 1 FROM dbo.Other', timezone('UTC', now()))");

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        async Task Stat(int server, string name, string hash, string text, TimeSpan age) =>
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_text_digest)
                  VALUES ($1,$2,$3,$4,'Books',$5,sha256($6::text::bytea))",
                CollectionIdGenerator.Next(), now - age, server, name, hash, text);

        await Stat(1, "span-a", LedgerHash, "ledger", TimeSpan.FromMinutes(30));
        await Stat(1, "span-a", LedgerHash, "ledger", TimeSpan.FromHours(2));
        await Stat(1, "span-a", LedgerHash, "ledger", TimeSpan.FromDays(3));
        await Stat(2, "span-b", LedgerHash, "ledger", TimeSpan.FromDays(3) + TimeSpan.FromHours(1));
        await Stat(1, "span-a", CountHash, "count", TimeSpan.FromDays(3) + TimeSpan.FromMinutes(30));
        await Stat(1, "span-a", OtherHash, "other", TimeSpan.FromMinutes(30));

        await DarlingMcpTestData.ExecAsync(c, ct, "CREATE EXTENSION IF NOT EXISTS pg_trgm");
        await DarlingMcpTestData.ExecAsync(c, ct,
            "CREATE INDEX IF NOT EXISTS " + FindQueriesByTextIndexScopeLiveTests.IndexShortName + " ON collect.query_text_dim USING gin (query_text gin_trgm_ops)");
        return (scratch, now - TimeSpan.FromMinutes(30));
    }

    private static QueryTextTrigramIndexTracker ReadyTracker()
    {
        var tracker = new QueryTextTrigramIndexTracker();
        tracker.Configure(true);
        return tracker;
    }

    private static async Task<JsonElement> PlanCacheAsync(
        string connectionString, string pattern, DarlingMcpFindQueriesByTextTools.SourceBudget planCache, int limit, CancellationToken ct)
    {
        await using var data = NpgsqlDataSource.Create(connectionString);
        return await PlanCacheAsync(data, pattern, planCache, limit, ct);
    }

    private static async Task<JsonElement> PlanCacheAsync(
        NpgsqlDataSource data, string pattern, DarlingMcpFindQueriesByTextTools.SourceBudget planCache, int limit, CancellationToken ct)
    {
        var reply = await DarlingMcpFindQueriesByTextTools.FindQueriesByText(
            data, pattern, null, null, limit, McpDataDetail.Full,
            DarlingMcpFindQueriesByTextTools.SourceBudget.Default, planCache, ct, ReadyTracker());
        return JsonDocument.Parse(reply).RootElement.GetProperty("sources").GetProperty("plan_cache");
    }

    private static string[] Keys(JsonElement planCache) =>
        planCache.GetProperty("rows").EnumerateArray()
            .Select(r => r.GetProperty("server").GetString() + "@" + r.GetProperty("query_hash").GetString() + "@" + r.GetProperty("database_name").GetString())
            .ToArray();

    /// <summary>How many statements an uncut search runs: one per span of the raw window.</summary>
    private static int SpanCount()
    {
        var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        return DarlingMcpFindQueriesByTextTools.RawTierSpans(now - TimescaleSupport.RawRetentionSpan, now).Count;
    }

    private static string Stamp(DateTime naiveUtc) => DateTime.SpecifyKind(naiveUtc, DateTimeKind.Utc).ToString("o", CultureInfo.InvariantCulture);

    /// <summary>The whole budget, counting the statements the source runs, with spans of <see cref="SmallSpanRows"/> samples a part.</summary>
    private static DarlingMcpFindQueriesByTextTools.SourceBudget Counting(Action counted) =>
        new(DarlingMcpFindQueriesByTextTools.BudgetMilliseconds)
        {
            SpanRows = SmallSpanRows,
            BeforeStatement = (_, _, _) => { counted(); return Task.CompletedTask; },
        };

    [Fact]
    public async Task ABudgetThatRunsOutAfterTheNewestSpan_KeepsThatSpansRows_AndSaysHowMuchWasSearched()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, newestSample) = await OpenScratchAsync(ct);
        await using var _ = scratch;

        var statements = 0;
        var budget = new DarlingMcpFindQueriesByTextTools.SourceBudget(DarlingMcpFindQueriesByTextTools.BudgetMilliseconds)
        {
            SpanRows = SmallSpanRows,
            ElapsedClock = () => statements >= 1 ? TimeSpan.FromMilliseconds(DarlingMcpFindQueriesByTextTools.BudgetMilliseconds + 1) : TimeSpan.Zero,
            BeforeStatement = (_, _, _) => { statements++; return Task.CompletedTask; },
        };

        var planCache = await PlanCacheAsync(scratch.ConnectionString, "dbo.Ledger", budget, 20, ct);

        Assert.Equal("stopped", planCache.GetProperty("status").GetString());
        Assert.Equal("lookup", planCache.GetProperty("sample_read").GetString());
        Assert.Equal(JsonValueKind.Null, planCache.GetProperty("matched_texts").ValueKind);
        Assert.Equal(["span-a@" + LedgerHash + "@Books"], Keys(planCache));
        Assert.Equal(Stamp(newestSample), planCache.GetProperty("rows")[0].GetProperty("last_collected_at").GetString());
        Assert.False(planCache.GetProperty("truncated").GetBoolean());

        /* The newest span ends at its second sample, which is the newest one's tie half an hour back, so that is the part searched. */
        var days = ((int)TimescaleSupport.RawRetentionSpan.TotalDays).ToString(CultureInfo.InvariantCulture);
        var message = planCache.GetProperty("message").GetString()!;
        Assert.Contains($"after the newest 0.5 hours of the {days}-day raw tier had been searched, newest first", message, StringComparison.Ordinal);
        Assert.Contains("the matches in the part searched and not a complete answer", message, StringComparison.Ordinal);
        Assert.Equal(1, statements);

        /* #9150: the reply names the servers and the part of the window it read: the newest span, from the sample it was cut at to now. */
        var searchedWindow = planCache.GetProperty("searched");
        Assert.Equal("every enabled server", searchedWindow.GetProperty("servers").GetString());
        Assert.False(searchedWindow.GetProperty("complete").GetBoolean());
        Assert.Equal(Stamp(newestSample), searchedWindow.GetProperty("searched_from").GetString());
        Assert.Equal(searchedWindow.GetProperty("window_to").GetString(), searchedWindow.GetProperty("searched_to").GetString());
    }

    [Fact]
    public async Task ABudgetThatRunsOutBeforeAnySpan_IsStopped_AndSaysNothingWasSearched()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, _) = await OpenScratchAsync(ct);
        await using var _s = scratch;

        var budget = new DarlingMcpFindQueriesByTextTools.SourceBudget(DarlingMcpFindQueriesByTextTools.BudgetMilliseconds)
        {
            ElapsedClock = () => TimeSpan.FromMilliseconds(DarlingMcpFindQueriesByTextTools.BudgetMilliseconds + 1),
        };

        var planCache = await PlanCacheAsync(scratch.ConnectionString, "dbo.Ledger", budget, 20, ct);

        Assert.Equal("stopped", planCache.GetProperty("status").GetString());
        Assert.Equal(0, planCache.GetProperty("returned").GetInt32());
        var message = planCache.GetProperty("message").GetString()!;
        Assert.Contains("before the newest span of the", message, StringComparison.Ordinal);
        Assert.Contains("(none)", message, StringComparison.Ordinal);
    }

    /// <summary>The ledger statement on span-a is found in the newest span and is not listed again by the span that holds its three-day-old
    /// sighting; the same query_hash and database on span-b is its own row; the other statement lists nowhere. Every span runs, each one told
    /// the server ids found before it, and the rows are the window join's rows in its order. The statements are the newest lookup span, then the
    /// probe: what that span left of the newest fixed span, and each fixed span after it.</summary>
    [Fact]
    public async Task TheWholeBudget_ListsEachServerHashAndDatabaseOnce_WithItsNewestSighting_AsTheJoinDoes()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, newestSample) = await OpenScratchAsync(ct);
        await using var _ = scratch;

        var carried = new List<int[]>();
        var budget = new DarlingMcpFindQueriesByTextTools.SourceBudget(DarlingMcpFindQueriesByTextTools.BudgetMilliseconds)
        {
            SpanRows = SmallSpanRows,
            StatementBound = (_, parameters) =>
            {
                var ids = parameters.Cast<NpgsqlParameter>().Single(p => p.NpgsqlDbType == (NpgsqlDbType.Array | NpgsqlDbType.Integer));
                carried.Add((int[])ids.Value!);
            },
        };

        var planCache = await PlanCacheAsync(scratch.ConnectionString, "dbo.Ledger", budget, 20, ct);

        Assert.Equal("ok", planCache.GetProperty("status").GetString());
        Assert.Equal("probe", planCache.GetProperty("sample_read").GetString());
        string[] expected = ["span-a@" + LedgerHash + "@Books", "span-a@" + CountHash + "@Books", "span-b@" + LedgerHash + "@Books"];
        Assert.Equal(expected, Keys(planCache));
        Assert.Equal(Stamp(newestSample), planCache.GetProperty("rows")[0].GetProperty("last_collected_at").GetString());
        Assert.Equal(Stamp(newestSample - TimeSpan.FromDays(3) - TimeSpan.FromMinutes(30)), planCache.GetProperty("rows")[2].GetProperty("last_collected_at").GetString());
        Assert.False(planCache.GetProperty("truncated").GetBoolean());

        Assert.Equal(SpanCount() + 1, carried.Count);
        Assert.Empty(carried[0]);
        Assert.Equal(new[] { 1 }, carried[1]);
        Assert.Equal(new[] { 1, 1, 2 }, carried[^1].Order());

        Assert.Equal(expected, await JoinKeysAsync(scratch.ConnectionString, "dbo.Ledger", 20, ct));
    }

    [Fact]
    public async Task ALimitBelowTheMatches_IsTruncated_KeepsTheNewestRow_AndStopsAtTheSpanThatFilledIt()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, _) = await OpenScratchAsync(ct);
        await using var _s = scratch;

        var statements = 0;
        var budget = Counting(() => statements++);

        var planCache = await PlanCacheAsync(scratch.ConnectionString, "dbo.Ledger", budget, 1, ct);

        Assert.Equal("ok", planCache.GetProperty("status").GetString());
        Assert.True(planCache.GetProperty("truncated").GetBoolean());
        Assert.Equal(["span-a@" + LedgerHash + "@Books"], Keys(planCache));
        Assert.InRange(statements, 2, SpanCount() - 1);
    }

    /// <summary>#9150: a page that fills in the newest span stops the search there (one statement), and the reply says the page is the whole-window
    /// answer: <c>complete</c> is true and <c>searched_from</c> is the window's start, because spans run newest first and the older ones could not
    /// change a full page. <c>truncated</c> says more matches exist. A count statement on span-b twenty minutes ago makes the newest span hold two rows.</summary>
    [Fact]
    public async Task APageThatFillsInTheNewestSpan_IsTheWholeWindowAnswer_AndIsTruncated()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, _) = await OpenScratchAsync(ct);
        await using var _s = scratch;
        await using (var c = new NpgsqlConnection(scratch.ConnectionString))
        {
            await c.OpenAsync(ct);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_text_digest)
                  VALUES ($1,$2,2,'span-b','Books',$3,sha256('count'::text::bytea))",
                CollectionIdGenerator.Next(), DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow) - TimeSpan.FromMinutes(20), CountHash);
        }

        var statements = 0;
        var planCache = await PlanCacheAsync(scratch.ConnectionString, "dbo.Ledger", Counting(() => statements++), 1, ct);

        Assert.Equal("ok", planCache.GetProperty("status").GetString());
        Assert.True(planCache.GetProperty("truncated").GetBoolean());
        Assert.Equal(1, statements);
        var searchedWindow = planCache.GetProperty("searched");
        Assert.True(searchedWindow.GetProperty("complete").GetBoolean());
        Assert.Equal(searchedWindow.GetProperty("window_from").GetString(), searchedWindow.GetProperty("searched_from").GetString());
        Assert.Equal(searchedWindow.GetProperty("window_to").GetString(), searchedWindow.GetProperty("searched_to").GetString());
    }

    private const string CommonHash = "0xC001";
    private const string SecondCommonHash = "0xC002";
    private const string NullDatabaseHash = "0xC003";

    /// <summary>A pattern more texts contain than the probe takes (1,100 filler texts name dbo.Common), so the search joins the window in spans. Server
    /// span-a ran the first statement half an hour ago and two and a half days ago, and the third statement, with no database, half an hour ago and three days
    /// ago; span-b ran the first statement, with the same query_hash and database, two and a half days ago; span-a ran the second statement three and
    /// a half days ago; a statement that does not name dbo.Common ran half an hour ago. Only the first and third span-a statements sit in the newest span.</summary>
    private static async Task<(ScratchPostgres Scratch, DateTime NewestSample)> OpenCommonScratchAsync(CancellationToken ct)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var c = new NpgsqlConnection(scratch.ConnectionString);
        await c.OpenAsync(ct);
        await PgMigrations.MigrateAsync(c, ct);
        await DarlingMcpTestData.RegisterServerAsync(c, 1, "span-a", ct);
        await DarlingMcpTestData.RegisterServerAsync(c, 2, "span-b", ct);
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.query_text_dim (digest, query_text, last_seen)
              SELECT sha256(('filler' || i)::text::bytea), 'SELECT ' || i || ' FROM dbo.Common', timezone('UTC', now())
              FROM generate_series(1, 1100) AS i");
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.query_text_dim (digest, query_text, last_seen)
              VALUES (sha256('first'::text::bytea), 'SELECT * FROM dbo.Common WHERE Id = @p', timezone('UTC', now())),
                     (sha256('second'::text::bytea), 'SELECT COUNT(*) FROM dbo.Common', timezone('UTC', now())),
                     (sha256('third'::text::bytea), 'UPDATE dbo.Common SET X = 1', timezone('UTC', now())),
                     (sha256('other'::text::bytea), 'SELECT 1 FROM dbo.Other', timezone('UTC', now()))");

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        async Task Stat(int server, string name, string? database, string hash, string text, TimeSpan age) =>
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_text_digest)
                  VALUES ($1,$2,$3,$4,$5,$6,sha256($7::text::bytea))",
                CollectionIdGenerator.Next(), now - age, server, name, (object?)database ?? DBNull.Value, hash, text);

        await Stat(1, "span-a", "Books", CommonHash, "first", TimeSpan.FromMinutes(30));
        await Stat(1, "span-a", "Books", CommonHash, "first", TimeSpan.FromDays(2.5));
        await Stat(2, "span-b", "Books", CommonHash, "first", TimeSpan.FromDays(2.5));
        await Stat(1, "span-a", "Books", SecondCommonHash, "second", TimeSpan.FromDays(3.5));
        await Stat(1, "span-a", null, NullDatabaseHash, "third", TimeSpan.FromMinutes(30));
        await Stat(1, "span-a", null, NullDatabaseHash, "third", TimeSpan.FromDays(3));
        await Stat(1, "span-a", "Books", OtherHash, "other", TimeSpan.FromMinutes(30));

        await DarlingMcpTestData.ExecAsync(c, ct, "CREATE EXTENSION IF NOT EXISTS pg_trgm");
        await DarlingMcpTestData.ExecAsync(c, ct,
            "CREATE INDEX IF NOT EXISTS " + FindQueriesByTextIndexScopeLiveTests.IndexShortName + " ON collect.query_text_dim USING gin (query_text gin_trgm_ops)");
        return (scratch, now - TimeSpan.FromMinutes(30));
    }

    /// <summary>#9150: a pattern more texts contain than the probe takes is joined to the window in spans, newest first. An uncut search runs every
    /// span and lists what the whole-window join lists, in its order: each server, query_hash and database once, at its newest sighting, a database
    /// that is NULL included (a span does not list it again), and the same query_hash on the other server as its own row. The seven samples
    /// are three spans at two samples a part: the three that share the newest time, the two of two and a half days ago, and the rest.</summary>
    [Fact]
    public async Task ACommonPattern_JoinsTheWindowInSpans_AndListsWhatTheWholeWindowJoinLists()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, newestSample) = await OpenCommonScratchAsync(ct);
        await using var _ = scratch;

        var statements = 0;
        var planCache = await PlanCacheAsync(scratch.ConnectionString, "dbo.Common", Counting(() => statements++), 20, ct);

        Assert.Equal("ok", planCache.GetProperty("status").GetString());
        Assert.Equal("join", planCache.GetProperty("sample_read").GetString());
        Assert.Equal(JsonValueKind.Null, planCache.GetProperty("matched_texts").ValueKind);
        Assert.Equal(3, statements);
        string[] expected =
        [
            "span-a@" + CommonHash + "@Books", "span-a@" + NullDatabaseHash + "@",
            "span-b@" + CommonHash + "@Books", "span-a@" + SecondCommonHash + "@Books",
        ];
        Assert.Equal(expected, Keys(planCache));
        Assert.Equal(await JoinKeysAsync(scratch.ConnectionString, "dbo.Common", 20, ct), Keys(planCache));
        Assert.Equal(Stamp(newestSample), planCache.GetProperty("rows")[0].GetProperty("last_collected_at").GetString());
        Assert.True(planCache.GetProperty("searched").GetProperty("complete").GetBoolean());
    }

    /// <summary>#9150: a budget that runs out after the newest span of the join keeps that span's rows, and <c>searched</c> names that span. Before this
    /// the join was one statement, and a cut in it returned no rows and said none of the window had been read.</summary>
    [Fact]
    public async Task ACommonPatternWhoseJoinIsCutAfterTheNewestSpan_KeepsThatSpansRows_AndSaysHowMuchWasSearched()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, newestSample) = await OpenCommonScratchAsync(ct);
        await using var _ = scratch;

        var statements = 0;
        var budget = new DarlingMcpFindQueriesByTextTools.SourceBudget(DarlingMcpFindQueriesByTextTools.BudgetMilliseconds)
        {
            SpanRows = SmallSpanRows,
            ElapsedClock = () => statements >= 1 ? TimeSpan.FromMilliseconds(DarlingMcpFindQueriesByTextTools.BudgetMilliseconds + 1) : TimeSpan.Zero,
            BeforeStatement = (_, _, _) => { statements++; return Task.CompletedTask; },
        };

        var planCache = await PlanCacheAsync(scratch.ConnectionString, "dbo.Common", budget, 20, ct);

        Assert.Equal("stopped", planCache.GetProperty("status").GetString());
        Assert.Equal("lookup", planCache.GetProperty("sample_read").GetString());
        Assert.Equal(["span-a@" + CommonHash + "@Books", "span-a@" + NullDatabaseHash + "@"], Keys(planCache));
        Assert.Equal(Stamp(newestSample), planCache.GetProperty("rows")[0].GetProperty("last_collected_at").GetString());
        Assert.Equal(1, statements);

        /* The newest span ends at the sample it was cut at, half an hour back, and that is where the part searched starts. */
        var searchedWindow = planCache.GetProperty("searched");
        Assert.False(searchedWindow.GetProperty("complete").GetBoolean());
        Assert.Equal(Stamp(newestSample), searchedWindow.GetProperty("searched_from").GetString());
        Assert.Equal(searchedWindow.GetProperty("window_to").GetString(), searchedWindow.GetProperty("searched_to").GetString());
    }

    /// <summary>A budget gone before the join's first span is stopped, and the reply names no part of the window as searched.</summary>
    [Fact]
    public async Task ACommonPatternWhoseBudgetIsGoneBeforeTheFirstSpan_IsStopped_AndSaysNothingWasSearched()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, _) = await OpenCommonScratchAsync(ct);
        await using var _s = scratch;

        var spent = new DarlingMcpFindQueriesByTextTools.SourceBudget(DarlingMcpFindQueriesByTextTools.BudgetMilliseconds)
        {
            ElapsedClock = () => TimeSpan.FromMilliseconds(DarlingMcpFindQueriesByTextTools.BudgetMilliseconds + 1),
        };
        var stopped = await PlanCacheAsync(scratch.ConnectionString, "dbo.Common", spent, 20, ct);

        Assert.Equal("stopped", stopped.GetProperty("status").GetString());
        Assert.Equal("lookup", stopped.GetProperty("sample_read").GetString());
        Assert.Equal(0, stopped.GetProperty("returned").GetInt32());
        var searchedWindow = stopped.GetProperty("searched");
        Assert.False(searchedWindow.GetProperty("complete").GetBoolean());
        Assert.Equal(JsonValueKind.Null, searchedWindow.GetProperty("searched_from").ValueKind);
        Assert.Equal(JsonValueKind.Null, searchedWindow.GetProperty("searched_to").ValueKind);
        Assert.NotEqual(JsonValueKind.Null, searchedWindow.GetProperty("window_from").ValueKind);
        Assert.True(searchedWindow.GetProperty("server_count").GetInt32() > 0);
    }

    /// <summary>#9605: a pattern many texts contain fills the page from the newest samples, in the first statement, and the reply says so:
    /// <c>sample_read</c> is <c>lookup</c> and <c>matched_texts</c> is null, because the matched texts were never read. The page is the whole-window
    /// join's.</summary>
    [Fact]
    public async Task ACommonPatternThatFillsThePageFromTheNewestSamples_SaysLookup_AndCountsNoMatchedTexts()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, _) = await OpenCommonScratchAsync(ct);
        await using var _s = scratch;

        var statements = 0;
        var planCache = await PlanCacheAsync(scratch.ConnectionString, "dbo.Common", Counting(() => statements++), 1, ct);

        Assert.Equal("ok", planCache.GetProperty("status").GetString());
        Assert.Equal("lookup", planCache.GetProperty("sample_read").GetString());
        Assert.Equal(JsonValueKind.Null, planCache.GetProperty("matched_texts").ValueKind);
        Assert.True(planCache.GetProperty("truncated").GetBoolean());
        Assert.True(planCache.GetProperty("searched").GetProperty("complete").GetBoolean());
        Assert.Equal(1, statements);
        Assert.Equal(await JoinKeysAsync(scratch.ConnectionString, "dbo.Common", 1, ct), Keys(planCache));
    }

    /// <summary>The search waits 50 ms for its match read, which is held for five seconds, so the wait ends first.</summary>
    private static DarlingMcpFindQueriesByTextTools.SourceBudget MatchReadRunsOut(Action? counted = null) =>
        new(DarlingMcpFindQueriesByTextTools.BudgetMilliseconds)
        {
            SpanRows = SmallSpanRows,
            AllServersMatchMilliseconds = 50,
            MatchTestDelaySeconds = 5,
            BeforeStatement = (_, _, _) => { counted?.Invoke(); return Task.CompletedTask; },
        };

    /// <summary>#9605: a match read that takes longer than the search waits for it leaves the search going on in lookup spans: the rows the newest span found are kept, every span runs (three of them on either seed, at two samples a part), and
    /// the page is the whole-window join's, for a pattern many texts contain and for one two texts contain. The matched texts were never
    /// counted, so the word is <c>lookup</c>.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AMatchReadThatRunsOutOfItsTimeout_KeepsTheRowsFound_AndSearchesOnInLookupSpans(bool common)
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, newestSample) = common ? await OpenCommonScratchAsync(ct) : await OpenScratchAsync(ct);
        await using var _ = scratch;
        var pattern = common ? "dbo.Common" : "dbo.Ledger";

        var statements = 0;
        var planCache = await PlanCacheAsync(scratch.ConnectionString, pattern, MatchReadRunsOut(() => statements++), 20, ct);

        Assert.Equal("ok", planCache.GetProperty("status").GetString());
        Assert.Equal("lookup", planCache.GetProperty("sample_read").GetString());
        Assert.Equal(JsonValueKind.Null, planCache.GetProperty("matched_texts").ValueKind);
        Assert.Equal(3, statements);
        Assert.Equal(common ? 4 : 3, planCache.GetProperty("returned").GetInt32());
        Assert.Equal(await JoinKeysAsync(scratch.ConnectionString, pattern, 20, ct), Keys(planCache));
        Assert.Equal(Stamp(newestSample), planCache.GetProperty("rows")[0].GetProperty("last_collected_at").GetString());
        Assert.True(planCache.GetProperty("searched").GetProperty("complete").GetBoolean());
    }

    /// <summary>#14120: a search that stops while its match read still runs leaves the match running and says so. The same search then answers
    /// complete by the kept texts, with no match of its own, and it finds a text stored after that match as well.</summary>
    [Fact]
    public async Task ASearchThatStopsBeforeItsMatch_LeavesItRunning_AndTheNextSearchReadsByItsTexts()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, newestSample) = await OpenScratchAsync(ct);
        await using var _ = scratch;
        await using var data = NpgsqlDataSource.Create(scratch.ConnectionString);

        var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var matches = 0;
        var statements = 0;
        var first = await PlanCacheAsync(data, "dbo.Ledger", HeldMatch(hold, () => matches++, () => statements++) with
        {
            ElapsedClock = () => statements >= 1 ? TimeSpan.FromMilliseconds(DarlingMcpFindQueriesByTextTools.BudgetMilliseconds - 2100 + (statements * 1100)) : TimeSpan.Zero,
        }, 20, ct);
        Assert.Equal("stopped", first.GetProperty("status").GetString());
        Assert.True(first.GetProperty("text_match_running").GetBoolean());

        hold.SetResult();
        await QueryTextMatchReads.WhenIdleAsync(data);
        await using (var c = await data.OpenConnectionAsync(ct))
        {
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO collect.query_text_dim (digest, query_text, last_seen) VALUES (sha256('late'::text::bytea), 'SELECT MAX(LedgerId) FROM dbo.Ledger', timezone('UTC', now()))");
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_text_digest)
                  VALUES ($1,$2,2,'span-b','Books','0xEE05',sha256('late'::text::bytea))",
                CollectionIdGenerator.Next(), newestSample - TimeSpan.FromHours(1));
        }

        var second = await PlanCacheAsync(data, "dbo.Ledger", HeldMatch(hold, () => matches++), 20, ct);
        Assert.Equal("ok", second.GetProperty("status").GetString());
        Assert.Equal("probe", second.GetProperty("sample_read").GetString());
        Assert.False(second.GetProperty("text_match_running").GetBoolean());
        Assert.Equal(3, second.GetProperty("matched_texts").GetInt32());
        Assert.Contains("span-b@0xEE05@Books", Keys(second));
        Assert.Equal(await JoinKeysAsync(scratch.ConnectionString, "dbo.Ledger", 20, ct), Keys(second));
        Assert.Equal(1, matches);
    }

    /// <summary>#14133: a match that ends after the search's last look at it is kept, so the search that stops says to repeat it, and the
    /// repeated one answers by those texts.</summary>
    [Fact]
    public async Task ASearchThatStopsAsItsMatchEnds_SaysToRepeatIt()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, _) = await OpenScratchAsync(ct);
        await using var _s = scratch;
        await using var data = NpgsqlDataSource.Create(scratch.ConnectionString);

        var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var matches = 0;
        var statements = 0;
        var first = await PlanCacheAsync(data, "dbo.Ledger", HeldMatch(hold, () => matches++) with
        {
            BeforeStatement = async (_, _, _) =>
            {
                if (++statements < 2) return;
                hold.TrySetResult();
                await QueryTextMatchReads.WhenIdleAsync(data);
            },
            ElapsedClock = () => statements >= 1 ? TimeSpan.FromMilliseconds(DarlingMcpFindQueriesByTextTools.BudgetMilliseconds - 2100 + (statements * 1100)) : TimeSpan.Zero,
        }, 20, ct);
        Assert.Equal("stopped", first.GetProperty("status").GetString());
        Assert.False(first.GetProperty("text_match_running").GetBoolean());
        Assert.Contains("Repeat", first.GetProperty("message").GetString(), StringComparison.Ordinal);

        var second = await PlanCacheAsync(data, "dbo.Ledger", HeldMatch(hold, () => matches++), 20, ct);
        Assert.Equal("ok", second.GetProperty("status").GetString());
        Assert.Equal("probe", second.GetProperty("sample_read").GetString());
        Assert.Equal(1, matches);
    }

    /// <summary>#14133: a search that took up its match and found more texts than the sample read takes does not say to repeat it: each repeat
    /// ends the same way.</summary>
    [Fact]
    public async Task ASearchWhoseTextsOutgrewTheSampleRead_DoesNotSayToRepeatIt()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, _) = await OpenScratchAsync(ct);
        await using var _s = scratch;
        await using var data = NpgsqlDataSource.Create(scratch.ConnectionString);
        async Task TextsAsync(int from, int to)
        {
            await using var c = await data.OpenConnectionAsync(ct);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.query_text_dim (digest, query_text, last_seen)
                  SELECT sha256(('more' || i)::bytea), 'SELECT ' || i || ' FROM dbo.Ledger', timezone('UTC', now()) FROM generate_series($1::integer, $2::integer) AS i", from, to);
        }

        await TextsAsync(3, DarlingMcpFindQueriesByTextTools.ProbeDigestCap);
        var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var matches = 0;
        var statements = 0;
        DarlingMcpFindQueriesByTextTools.SourceBudget Stopping() => HeldMatch(hold, () => matches++, () => statements++) with
        {
            ElapsedClock = () => statements >= 1 ? TimeSpan.FromMilliseconds(DarlingMcpFindQueriesByTextTools.BudgetMilliseconds - 2100 + (statements * 1100)) : TimeSpan.Zero,
        };
        var first = await PlanCacheAsync(data, "dbo.Ledger", Stopping(), 20, ct);
        Assert.True(first.GetProperty("text_match_running").GetBoolean());
        hold.SetResult();
        await QueryTextMatchReads.WhenIdleAsync(data);
        await TextsAsync(DarlingMcpFindQueriesByTextTools.ProbeDigestCap + 1, DarlingMcpFindQueriesByTextTools.ProbeDigestCap + 1);

        statements = 0;
        var second = await PlanCacheAsync(data, "dbo.Ledger", Stopping(), 20, ct);
        Assert.Equal("stopped", second.GetProperty("status").GetString());
        Assert.Equal("join", second.GetProperty("sample_read").GetString());
        Assert.DoesNotContain("Repeat", second.GetProperty("message").GetString(), StringComparison.Ordinal);
        Assert.Equal(1, matches);
    }

    /// <summary>#14133: a store keeps the newest matches up to the limit, also when each call keeps its own after it ended.</summary>
    [Fact]
    public async Task KeptMatches_StayWithinTheLimit()
    {
        await using var data = NpgsqlDataSource.Create("Host=127.0.0.1");
        var reads = new List<string>();
        async Task SearchAsync(string pattern)
        {
            var match = QueryTextMatchReads.Join(data, pattern, _ => { reads.Add(pattern); return Task.FromResult(new List<byte[]>()); });
            await match.Task;
            QueryTextMatchReads.KeepForNextCall(data, match);
            QueryTextMatchReads.Leave(data, pattern, match);
        }

        var patterns = Enumerable.Range(0, QueryTextMatchReads.KeepPatterns + 1).Select(i => $"pattern {i}").ToArray();
        foreach (var pattern in patterns) await SearchAsync(pattern);
        Assert.Equal(patterns, reads);

        await SearchAsync(patterns[^1]);
        await SearchAsync(patterns[1]);
        Assert.Equal(patterns.Length, reads.Count);

        await SearchAsync(patterns[0]);
        Assert.Equal(patterns.Length + 1, reads.Count);
    }

    /// <summary>#14120: one match runs on at a time, so a second pattern's search that stops says its own does not, a search that finishes
    /// without its match cancels it, and a service stop ends the one that runs on.</summary>
    [Fact]
    public async Task WhileOneMatchRunsOn_AnotherPatternsMatchDoesNot_AndAStopEndsIt()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, _) = await OpenScratchAsync(ct);
        await using var _s = scratch;
        await using var data = NpgsqlDataSource.Create(scratch.ConnectionString);

        var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var tokens = new System.Collections.Concurrent.ConcurrentQueue<CancellationToken>();
        async Task<JsonElement> SearchAsync(string pattern, bool stops)
        {
            var statements = 0;
            var budget = HeldMatch(hold, () => { }, () => statements++) with
            {
                MatchHeld = token => { tokens.Enqueue(token); return hold.Task.WaitAsync(token); },
            };
            return await PlanCacheAsync(data, pattern, !stops ? budget : budget with
            {
                ElapsedClock = () => statements >= 1 ? TimeSpan.FromMilliseconds(DarlingMcpFindQueriesByTextTools.BudgetMilliseconds - 2100 + (statements * 1100)) : TimeSpan.Zero,
            }, 20, ct);
        }

        var kept = await SearchAsync("dbo.Ledger", stops: true);
        var other = await SearchAsync("dbo.Other", stops: true);
        var finished = await SearchAsync("COUNT(*)", stops: false);
        var whileItRuns = tokens.Select(t => t.IsCancellationRequested).ToArray();
        await QueryTextMatchReads.StopAsync(data);

        Assert.True(kept.GetProperty("text_match_running").GetBoolean());
        Assert.Equal("stopped", other.GetProperty("status").GetString());
        Assert.False(other.GetProperty("text_match_running").GetBoolean());
        Assert.True(finished.GetProperty("searched").GetProperty("complete").GetBoolean());
        Assert.Equal([false, true, true], whileItRuns);
        Assert.All(tokens, t => Assert.True(t.IsCancellationRequested));
    }

    /// <summary>#14120: a match that fails, or that reaches its time limit, is no answer that nothing matches. The search says it stopped, and
    /// the next one still finds the rows. Only the match that reached the limit is not started again at once.</summary>
    [Theory]
    [InlineData("57014", 1)]
    [InlineData("57P01", 2)]
    public async Task AMatchThatEndsWithoutItsTexts_IsNeverReadAsNoTexts(string sqlState, int matchesStarted)
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, _) = await OpenScratchAsync(ct);
        await using var _s = scratch;
        await using var data = NpgsqlDataSource.Create(scratch.ConnectionString);

        var matches = 0;
        var statements = 0;
        var budget = new DarlingMcpFindQueriesByTextTools.SourceBudget(DarlingMcpFindQueriesByTextTools.BudgetMilliseconds)
        {
            SpanRows = SmallSpanRows,
            AllServersMatchMilliseconds = 60_000,
            MatchHeld = _ => { matches++; throw new PostgresException("ended by the test", "ERROR", "ERROR", sqlState); },
        };
        var first = await PlanCacheAsync(data, "dbo.Ledger", budget with
        {
            BeforeStatement = (_, _, _) => { statements++; return Task.CompletedTask; },
            ElapsedClock = () => statements >= 1 ? TimeSpan.FromMilliseconds(DarlingMcpFindQueriesByTextTools.BudgetMilliseconds - 2100 + (statements * 1100)) : TimeSpan.Zero,
        }, 20, ct);
        Assert.Equal("stopped", first.GetProperty("status").GetString());
        Assert.False(first.GetProperty("text_match_running").GetBoolean());

        var second = await PlanCacheAsync(data, "dbo.Ledger", budget, 20, ct);
        Assert.Equal("ok", second.GetProperty("status").GetString());
        Assert.Equal("lookup", second.GetProperty("sample_read").GetString());
        Assert.Equal(await JoinKeysAsync(scratch.ConnectionString, "dbo.Ledger", 20, ct), Keys(second));
        Assert.Equal(matchesStarted, matches);
    }

    /// <summary>Two samples a span, and a match read that waits for <paramref name="hold"/>, which the search gives a second.</summary>
    private static DarlingMcpFindQueriesByTextTools.SourceBudget HeldMatch(TaskCompletionSource hold, Action matched, Action? counted = null) =>
        new(DarlingMcpFindQueriesByTextTools.BudgetMilliseconds)
        {
            SpanRows = SmallSpanRows,
            AllServersMatchMilliseconds = hold.Task.IsCompleted ? 60_000 : 1_000,
            MatchHeld = token => { matched(); return hold.Task.WaitAsync(token); },
            BeforeStatement = (_, _, _) => { counted?.Invoke(); return Task.CompletedTask; },
        };

    /// <summary>#9605: a budget that ends after the match read ran out stops with the rows of the spans searched and names that part: it never
    /// reads "nothing was searched" once the newest span is done. The clock reads zero until the second lookup span has run and past the budget
    /// after it, so the stop is at a fixed point. The second span is cut at its second sample, which is span-b's sighting two and a half days
    /// ago, so that row is found and the part searched starts there.</summary>
    [Fact]
    public async Task ABudgetThatEndsAfterTheMatchReadRanOut_IsStoppedWithTheRowsFound_AndNamesThePartSearched()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, newestSample) = await OpenCommonScratchAsync(ct);
        await using var _ = scratch;

        var statements = 0;
        var budget = MatchReadRunsOut(() => statements++) with
        {
            ElapsedClock = () => statements >= 2 ? TimeSpan.FromMilliseconds(DarlingMcpFindQueriesByTextTools.BudgetMilliseconds + 1) : TimeSpan.Zero,
        };

        var planCache = await PlanCacheAsync(scratch.ConnectionString, "dbo.Common", budget, 20, ct);

        Assert.Equal("stopped", planCache.GetProperty("status").GetString());
        Assert.Equal("lookup", planCache.GetProperty("sample_read").GetString());
        Assert.Equal(["span-a@" + CommonHash + "@Books", "span-a@" + NullDatabaseHash + "@", "span-b@" + CommonHash + "@Books"], Keys(planCache));
        Assert.Equal(Stamp(newestSample), planCache.GetProperty("rows")[0].GetProperty("last_collected_at").GetString());
        Assert.Equal(2, statements);
        var message = planCache.GetProperty("message").GetString()!;
        Assert.Contains("the matches in the part searched and not a complete answer", message, StringComparison.Ordinal);
        Assert.DoesNotContain("nothing was searched", message, StringComparison.Ordinal);

        var searchedWindow = planCache.GetProperty("searched");
        Assert.False(searchedWindow.GetProperty("complete").GetBoolean());
        Assert.Equal(
            Stamp(newestSample + TimeSpan.FromMinutes(30) - TimeSpan.FromDays(2.5)), searchedWindow.GetProperty("searched_from").GetString());
    }

    /// <summary>#9605: a lookup span is sized by rows alone, so a store whose window holds fewer samples than the first span reads is searched
    /// whole by the first statement: its bound span starts at the window's floor, the search is complete after it with every match of the
    /// window in the whole-window join's order, and the matched texts are never read (<c>lookup</c>, <c>matched_texts</c> null), for a pattern
    /// past the probe's cap and for one under it. The statements are counted as the source binds them.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AStoreOfFewerSamplesThanTheFirstSpanReads_AnswersCompleteInOneStatement(bool common)
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, newestSample) = common ? await OpenCommonScratchAsync(ct) : await OpenScratchAsync(ct);
        await using var _ = scratch;
        var pattern = common ? "dbo.Common" : "dbo.Ledger";

        var read = new List<(DateTime Floor, DateTime Ceiling)>();
        var budget = new DarlingMcpFindQueriesByTextTools.SourceBudget(DarlingMcpFindQueriesByTextTools.BudgetMilliseconds)
        {
            StatementBound = (_, parameters) => read.Add(((DateTime)parameters[2].Value!, (DateTime)parameters[3].Value!)),
        };

        var planCache = await PlanCacheAsync(scratch.ConnectionString, pattern, budget, 20, ct);

        Assert.Equal("ok", planCache.GetProperty("status").GetString());
        Assert.Equal("lookup", planCache.GetProperty("sample_read").GetString());
        Assert.Equal(JsonValueKind.Null, planCache.GetProperty("matched_texts").ValueKind);
        var statement = Assert.Single(read);
        var searchedWindow = planCache.GetProperty("searched");
        Assert.True(searchedWindow.GetProperty("complete").GetBoolean());
        Assert.Equal(searchedWindow.GetProperty("window_from").GetString(), Stamp(statement.Floor));
        Assert.Equal(common ? 4 : 3, planCache.GetProperty("returned").GetInt32());
        Assert.False(planCache.GetProperty("truncated").GetBoolean());
        Assert.Equal(await JoinKeysAsync(scratch.ConnectionString, pattern, 20, ct), Keys(planCache));
        Assert.Equal(Stamp(newestSample), planCache.GetProperty("rows")[0].GetProperty("last_collected_at").GetString());
    }

    /// <summary>The samples of one time grid: 350 of them, three at each collection time (47 minutes apart, back to about 3.8 days), on two
    /// servers, five query_hashes and a database that is NULL for every third sample: twenty statements, each sampled in many spans, so a
    /// span meets statements the spans before it found, and three statements share each collection time. 1,100 filler texts name dbo.Common (past the probe's cap); a sample's text is one of
    /// 50 of them, or one of seven that also name dbo.Rare (every fifth sample), or one that names neither (every eleventh).</summary>
    private static async Task<ScratchPostgres> OpenGridScratchAsync(CancellationToken ct)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using var c = new NpgsqlConnection(scratch.ConnectionString);
        await c.OpenAsync(ct);
        await PgMigrations.MigrateAsync(c, ct);
        await DarlingMcpTestData.RegisterServerAsync(c, 1, "span-a", ct);
        await DarlingMcpTestData.RegisterServerAsync(c, 2, "span-b", ct);
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.query_text_dim (digest, query_text, last_seen)
              SELECT sha256(('filler' || i)::text::bytea), 'SELECT ' || i || ' FROM dbo.Common', timezone('UTC', now())
              FROM generate_series(1, 1100) AS i
              UNION ALL
              SELECT sha256(('rare' || i)::text::bytea), 'SELECT ' || i || ' FROM dbo.Common JOIN dbo.Rare ON 1 = 1', timezone('UTC', now())
              FROM generate_series(0, 6) AS i
              UNION ALL
              SELECT sha256('other'::text::bytea), 'SELECT 1 FROM dbo.Other', timezone('UTC', now())");
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_text_digest)
              SELECT $1 + i, $2 - (i / 3) * interval '47 minutes', (i % 2) + 1, CASE i % 2 WHEN 0 THEN 'span-a' ELSE 'span-b' END,
                     CASE WHEN i % 3 = 0 THEN NULL ELSE 'Books' END, '0xK' || (i % 5),
                     sha256((CASE WHEN i % 11 = 0 THEN 'other' WHEN i % 5 = 0 THEN 'rare' || (i % 7) ELSE 'filler' || (i % 50 + 1) END)::text::bytea)
              FROM generate_series(0, 349) AS i",
            CollectionIdGenerator.Next(), DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow));

        await DarlingMcpTestData.ExecAsync(c, ct, "CREATE EXTENSION IF NOT EXISTS pg_trgm");
        await DarlingMcpTestData.ExecAsync(c, ct,
            "CREATE INDEX IF NOT EXISTS " + FindQueriesByTextIndexScopeLiveTests.IndexShortName + " ON collect.query_text_dim USING gin (query_text gin_trgm_ops)");
        return scratch;
    }

    /// <summary>The rows of a source as <c>server@query_hash@database@last_collected_at</c>, in reply order.</summary>
    private static string[] KeysAndTimes(JsonElement planCache) =>
        planCache.GetProperty("rows").EnumerateArray()
            .Select(r => r.GetProperty("server").GetString() + "@" + r.GetProperty("query_hash").GetString() + "@" + r.GetProperty("database_name").GetString()
                + "@" + r.GetProperty("last_collected_at").GetString())
            .ToArray();

    /// <summary>#9605: with every lookup span cut at a few rows (three for each of its parts, so the search is many short statements), a
    /// finished search lists the whole-window join's rows, each with the join's newest sighting, in the join's order: ties on the collection time
    /// fall in server, query_hash and database order, and a server, query_hash and database an earlier span found is not listed again. A pattern
    /// past the probe's cap is read in lookup spans from end to end; one under it by the probe, from where the newest lookup span ended.</summary>
    [Theory]
    [InlineData("dbo.Common", 50, "join", false)]
    [InlineData("dbo.Common", 7, "join", true)]
    [InlineData("dbo.Rare", 50, "probe", false)]
    [InlineData("dbo.Rare", 2, "probe", true)]
    public async Task SpansCutAtAFewRows_ListTheWholeWindowJoinsRows_WithItsSightingsAndOrder(string pattern, int limit, string sampleRead, bool truncated)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await OpenGridScratchAsync(ct);

        var budget = new DarlingMcpFindQueriesByTextTools.SourceBudget(DarlingMcpFindQueriesByTextTools.BudgetMilliseconds) { SpanRows = 3 };
        var planCache = await PlanCacheAsync(scratch.ConnectionString, pattern, budget, limit, ct);

        Assert.Equal("ok", planCache.GetProperty("status").GetString());
        Assert.Equal(sampleRead, planCache.GetProperty("sample_read").GetString());
        var expected = await JoinKeysAsync(scratch.ConnectionString, pattern, limit, ct, withTimes: true);
        Assert.InRange(expected.Length, 2, limit);
        Assert.Equal(expected, KeysAndTimes(planCache));
        Assert.Equal(truncated, planCache.GetProperty("truncated").GetBoolean());
        Assert.Equal(truncated, expected.Length == limit);
    }

    /// <summary>#9605: no statement of a search over a pattern past the probe's cap reads more than its allotment of samples, whatever the
    /// window holds: each reads at most <c>SpanRows</c> samples for each of its parts, up to four, and the samples that tie with the last of
    /// them (two more on this grid). The samples in each statement's span are counted from its bound floor and ceiling.</summary>
    [Fact]
    public async Task EveryStatementOfACommonPattern_ReadsABoundedNumberOfSamples()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await OpenGridScratchAsync(ct);

        var read = new List<(DateTime Floor, DateTime Ceiling)>();
        var budget = new DarlingMcpFindQueriesByTextTools.SourceBudget(DarlingMcpFindQueriesByTextTools.BudgetMilliseconds)
        {
            SpanRows = 3,
            StatementBound = (_, parameters) => read.Add(((DateTime)parameters[2].Value!, (DateTime)parameters[3].Value!)),
        };
        var planCache = await PlanCacheAsync(scratch.ConnectionString, "dbo.Common", budget, 50, ct);

        Assert.Equal("ok", planCache.GetProperty("status").GetString());
        Assert.Equal("join", planCache.GetProperty("sample_read").GetString());
        await using var c = new NpgsqlConnection(scratch.ConnectionString);
        await c.OpenAsync(ct);
        var most = 0L;
        foreach (var (spanFloor, spanCeiling) in read)
        {
            await using var count = new NpgsqlCommand("SELECT count(*) FROM collect.query_stats WHERE collection_time >= $1 AND collection_time < $2", c);
            count.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = spanFloor });
            count.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = spanCeiling });
            most = Math.Max(most, (long)(await count.ExecuteScalarAsync(ct))!);
        }

        Assert.True(read.Count > SpanCount(), $"{read.Count} statements read the window");
        Assert.InRange(most, 1, 3 * 4 + 2);
    }

    /// <summary>The window join run directly with the tool's own parameters, its rows in its order as <c>server@query_hash@database</c> (and
    /// the sighting's time, when asked for), the row past the page dropped as the tool drops it.</summary>
    private static async Task<string[]> JoinKeysAsync(string connectionString, string pattern, int limit, CancellationToken ct, bool withTimes = false)
    {
        await using var data = NpgsqlDataSource.Create(connectionString);
        await using var c = await data.OpenConnectionAsync(ct);
        var names = new Dictionary<int, string>();
        await using (var servers = new NpgsqlCommand("SELECT server_id, COALESCE(display_name, server_name) FROM collect.servers", c))
        await using (var reader = await servers.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                names[reader.GetInt32(0)] = reader.GetString(1);
            }
        }

        await using var join = new NpgsqlCommand(DarlingMcpFindQueriesByTextTools.PlanCacheAllServersSql, c);
        join.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = DarlingMcpFindQueriesByTextTools.EscapeLike(pattern) });
        join.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = limit + 1 });
        join.Parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlDbType.Timestamp,
            Value = DateTime.SpecifyKind(DateTime.UtcNow - TimescaleSupport.RawRetentionSpan, DateTimeKind.Unspecified),
        });
        var rows = new List<string>();
        await using (var reader = await join.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                rows.Add(names[reader.GetInt32(0)] + "@" + reader.GetString(1) + "@" + (reader.IsDBNull(2) ? string.Empty : reader.GetString(2))
                    + (withTimes ? "@" + Stamp(reader.GetDateTime(3)) : string.Empty));
            }
        }

        if (rows.Count > limit) rows.RemoveAt(rows.Count - 1);
        return rows.ToArray();
    }
}
