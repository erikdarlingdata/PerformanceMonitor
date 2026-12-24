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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Each test creates its own scratch database through ScratchPostgres and
   works entirely inside it, so it cannot race live collection. */
/// <summary>
/// #11371: the one-server plan-cache source of <c>find_queries_by_text</c>, with the text index Ready and its match read held past the head
/// start. A match that comes back empty after a span was read ends the search with a complete answer, and a match that finds texts stored since
/// reads the spans left by them: neither runs a probe per span. A source that ends on its budget marks its read as left out for time.
/// </summary>
public sealed class FindQueriesByTextPlanCacheStopLiveTests
{
    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private const string SkipReason = "Set DARLING_TEST_PG to a Postgres connection string to run the find_queries_by_text plan-cache stop live tests.";

    private const string Server = "stop-a";

    /// <summary>One server with samples of texts that never name the searched patterns, in several spans of the raw tier (20 minutes, 5 hours,
    /// 1 day and 3 days ago), and the trigram index on the text table, so the plan-cache text index is Ready.</summary>
    private static async Task<ScratchPostgres> OpenScratchAsync(CancellationToken ct)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        try
        {
            await using var c = new NpgsqlConnection(scratch.ConnectionString);
            await c.OpenAsync(ct);
            await PgMigrations.MigrateAsync(c, ct);
            await DarlingMcpTestData.RegisterServerAsync(c, 1, Server, ct);
            var ages = new[] { TimeSpan.FromMinutes(20), TimeSpan.FromHours(5), TimeSpan.FromDays(1), TimeSpan.FromDays(3) };
            for (var i = 0; i < ages.Length; i++)
            {
                await StoreSampleAsync(c, "SELECT * FROM dbo.Orders WHERE k = " + i, ages[i], ct);
            }

            await DarlingMcpTestData.ExecAsync(c, ct, "CREATE EXTENSION IF NOT EXISTS pg_trgm");
            await DarlingMcpTestData.ExecAsync(c, ct,
                "CREATE INDEX IF NOT EXISTS " + FindQueriesByTextIndexScopeLiveTests.IndexShortName + " ON collect.query_text_dim USING gin (query_text gin_trgm_ops)");
            await DarlingMcpTestData.ExecAsync(c, ct, "ANALYZE collect.query_text_dim");
            return scratch;
        }
        catch
        {
            await scratch.DisposeAsync();
            throw;
        }
    }

    private static async Task StoreSampleAsync(NpgsqlConnection c, string text, TimeSpan age, CancellationToken ct)
    {
        await DarlingMcpTestData.ExecAsync(c, ct,
            "INSERT INTO collect.query_text_dim (digest, query_text, last_seen) VALUES (sha256($1::text::bytea), $1, timezone('UTC', now())) ON CONFLICT DO NOTHING", text);
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_text_digest)
              VALUES ($1,$2,1,$3,'Books',$4,sha256($5::text::bytea))",
            CollectionIdGenerator.Next(), DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow) - age, Server, "0x" + Math.Abs(text.GetHashCode()).ToString("X", System.Globalization.CultureInfo.InvariantCulture), text);
    }

    private static QueryTextTrigramIndexTracker ReadyTracker()
    {
        var tracker = new QueryTextTrigramIndexTracker();
        tracker.Configure(true);
        return tracker;
    }

    /// <summary>A budget that holds the match read past the head start, then lets it go as the first span's statement is about to run and waits
    /// for it to come back, so the second span looks at an answer that is in. <paramref name="whileHeld"/> runs once the match read is back, the
    /// moment a text can be stored that the match read did not see. Every statement the source binds is counted in <paramref name="bound"/>.</summary>
    private static DarlingMcpFindQueriesByTextTools.SourceBudget HeldMatchBudget(List<int> bound, Func<Task>? whileHeld = null)
    {
        var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Task? match = null;
        return new DarlingMcpFindQueriesByTextTools.SourceBudget(20000)
        {
            MatchHeadStartMilliseconds = 0,
            MatchHeld = token => hold.Task.WaitAsync(token),
            MatchReadStarted = task => match = task,
            StatementBound = (step, _) => bound.Add(step),
            BeforeStatement = async (_, _, token) =>
            {
                if (bound.Count == 1)
                {
                    hold.TrySetResult();
                    await match!.WaitAsync(token);
                    if (whileHeld is not null)
                    {
                        await whileHeld();
                    }
                }
            },
        };
    }

    private static async Task<JsonElement> PlanCacheAsync(
        string connectionString, string pattern, DarlingMcpFindQueriesByTextTools.SourceBudget planCache, CancellationToken ct, string? database = null)
    {
        await using var data = NpgsqlDataSource.Create(connectionString);
        var reply = await DarlingMcpFindQueriesByTextTools.FindQueriesByText(
            data, pattern, Server, database, 20, McpDataDetail.Full, DarlingMcpFindQueriesByTextTools.SourceBudget.Default, planCache, ct, ReadyTracker());
        return JsonDocument.Parse(reply).RootElement.GetProperty("sources").GetProperty("plan_cache");
    }

    /// <summary>A pattern that matches no text, with the match read held past the head start: the first span runs plain, the match read then
    /// answers with nothing, and the one more match for the spans left finds nothing too, so the search ends there with a complete empty
    /// answer. It binds one statement (the first span), not a probe for each of the spans left.</summary>
    [Fact]
    public async Task APatternThatMatchesNothing_WithTheMatchReadHeldPastTheHeadStart_EndsComplete_WithNoProbePerSpan()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await OpenScratchAsync(ct);
        var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        Assert.True(DarlingMcpFindQueriesByTextTools.RawTierSpans(now - TimescaleSupport.RawRetentionSpan, now).Count > 2, "the raw window must hold several spans");

        var bound = new List<int>();
        var planCache = await PlanCacheAsync(scratch.ConnectionString, "dbo.NotThereAnywhere", HeldMatchBudget(bound), ct);

        Assert.Equal("empty", planCache.GetProperty("status").GetString());
        Assert.True(planCache.GetProperty("searched").GetProperty("complete").GetBoolean());
        Assert.Equal(0, planCache.GetProperty("returned").GetInt32());
        Assert.Equal("probe", planCache.GetProperty("sample_read").GetString());
        Assert.Equal(0, planCache.GetProperty("matched_texts").GetInt32());
        Assert.Equal([0], bound);
    }

    /// <summary>The same hold, with a matching text stored after the match read came back empty (in a span the first one did not cover): the
    /// one more match finds it, and the spans left read by its digest and list its row.</summary>
    [Fact]
    public async Task ATextStoredSinceTheFirstMatch_IsFoundByTheMatchForTheSpansLeft()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await OpenScratchAsync(ct);

        var bound = new List<int>();
        var budget = HeldMatchBudget(bound, async () =>
        {
            await using var c = new NpgsqlConnection(scratch.ConnectionString);
            await c.OpenAsync(ct);
            await StoreSampleAsync(c, "SELECT * FROM dbo.LateArrival WHERE k = 1", TimeSpan.FromDays(2), ct);
        });
        var planCache = await PlanCacheAsync(scratch.ConnectionString, "dbo.LateArrival", budget, ct);

        Assert.Equal("ok", planCache.GetProperty("status").GetString());
        Assert.Equal(1, planCache.GetProperty("returned").GetInt32());
        Assert.Equal("probe", planCache.GetProperty("sample_read").GetString());
        Assert.Equal(1, planCache.GetProperty("matched_texts").GetInt32());
    }

    /// <summary>A long pattern no text contains, so only the stop's advice differs between the two tests below.</summary>
    private const string LongPattern = "SELECT * FROM dbo.NotThereAnywhere WHERE k = 9";

    /// <summary>#11371: the match read ends on its own timeout (100 ms, a held sleep of 5 s behind it) well inside the source's budget, and the
    /// source then stops on its budget (its first statement waits behind a sleep past it). The match read is under way with no answer, so the
    /// stop names the pattern's common pieces and not only the time budget. Before the fix the advice looked only at a match read still running,
    /// and this one had ended.</summary>
    [Fact]
    public async Task ASourceThatStopsOnItsBudget_AfterTheMatchReadRanOutOfItsTimeout_NamesTheCommonPieces()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await OpenScratchAsync(ct);

        var budget = new DarlingMcpFindQueriesByTextTools.SourceBudget(1500, TestDelaySeconds: 3)
        {
            MatchMilliseconds = 100,
            MatchTestDelaySeconds = 5,
        };
        var planCache = await PlanCacheAsync(scratch.ConnectionString, LongPattern, budget, ct, "Books");

        Assert.Equal("stopped", planCache.GetProperty("status").GetString());
        var message = planCache.GetProperty("message").GetString()!;
        Assert.Contains("common pieces", message, StringComparison.Ordinal);
    }

    /// <summary>#11371: a long pattern that matches more texts than the digest cap (two here, against the four stored) and then stops on its
    /// budget is told so, with the count and the advice to use a more specific pattern, not the general time budget wording. The clock reads
    /// zero until the first span's statement is bound and past the budget after it, so the stop comes after the match read's answer is in.</summary>
    [Fact]
    public async Task ALongPatternThatMatchesMoreTextsThanTheCap_AndStopsOnItsBudget_SaysSoAndAsksForAMoreSpecificPattern()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await OpenScratchAsync(ct);

        var statements = 0;
        var budget = new DarlingMcpFindQueriesByTextTools.SourceBudget(20000)
        {
            DigestCap = 2,
            MatchHeadStartMilliseconds = 10000,
            StatementBound = (_, _) => statements++,
            ElapsedClock = () => statements >= 1 ? TimeSpan.FromMilliseconds(20001) : TimeSpan.Zero,
        };
        var planCache = await PlanCacheAsync(scratch.ConnectionString, "SELECT * FROM dbo.Orders WHERE k = ", budget, ct, "Books");

        Assert.Equal("stopped", planCache.GetProperty("status").GetString());
        var message = planCache.GetProperty("message").GetString()!;
        Assert.Contains("matches more than 2 texts", message, StringComparison.Ordinal);
        Assert.Contains("more specific pattern", message, StringComparison.Ordinal);
        Assert.DoesNotContain("common pieces", message, StringComparison.Ordinal);
    }

    /// <summary>#11371: the match read is held past the head start, so the first span's statement is bound beside it. The match read then answers
    /// over the cap while that statement is running, and the budget stops that same statement (the statement waits behind a sleep past the budget
    /// the source armed). No span is bound after the answer, so the stop is the only place that sees it, and it still says the pattern matches more
    /// texts than the cap, not the general time budget wording.</summary>
    [Fact]
    public async Task AMatchReadThatAnswersOverTheCap_WhileASpanStatementRuns_AndTheBudgetStopsThatStatement_SaysSo()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await OpenScratchAsync(ct);

        var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Task? match = null;
        var statements = 0;
        var budget = new DarlingMcpFindQueriesByTextTools.SourceBudget(1500)
        {
            DigestCap = 2,
            MatchHeadStartMilliseconds = 0,
            MatchHeld = token => hold.Task.WaitAsync(token),
            MatchReadStarted = task => match = task,
            StatementBound = (_, _) => statements++,
            BeforeStatement = async (connection, transaction, token) =>
            {
                hold.TrySetResult();
                await match!.WaitAsync(token);
                await using var sleep = new NpgsqlCommand("SELECT pg_sleep(5)", connection, transaction);
                await sleep.ExecuteNonQueryAsync(token);
            },
        };
        var planCache = await PlanCacheAsync(scratch.ConnectionString, "SELECT * FROM dbo.Orders WHERE k = ", budget, ct, "Books");

        Assert.Equal(1, statements);
        Assert.Equal("stopped", planCache.GetProperty("status").GetString());
        var message = planCache.GetProperty("message").GetString()!;
        Assert.Contains("matches more than 2 texts", message, StringComparison.Ordinal);
        Assert.DoesNotContain("common pieces", message, StringComparison.Ordinal);
    }

    /// <summary>#11371 part 3: a source that ends on its budget marks the read as left out for time, so the slow-read log keeps it whatever its
    /// length, and a source that finishes does not.</summary>
    [Fact]
    public async Task ASourceThatStopsOnItsBudget_MarksTheReadLeftOutForTime_AndOneThatFinishesDoesNot()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await OpenScratchAsync(ct);
        await using var data = NpgsqlDataSource.Create(scratch.ConnectionString);
        var log = new SlowReadLog();

        using (var opened = ReadScope.Open(null))
        {
            var reply = await DarlingMcpFindQueriesByTextTools.FindQueriesByText(
                data, "dbo.Orders", Server, null, 20, McpDataDetail.Full,
                DarlingMcpFindQueriesByTextTools.SourceBudget.Default, DarlingMcpFindQueriesByTextTools.SourceBudget.Default, ct, ReadyTracker());
            Assert.DoesNotContain("\"status\":\"stopped\"", reply, StringComparison.Ordinal);
            Assert.False(opened.Scope.LeftOutForTime);
            Assert.False(log.ShouldRecord(ReadOutcome.Ok, 40, opened.Scope));
        }

        using (var opened = ReadScope.Open(null))
        {
            /* The Query Store source's statement waits behind a sleep longer than its budget, so its timeout ends it. */
            var stopping = new DarlingMcpFindQueriesByTextTools.SourceBudget(300, TestDelaySeconds: 3);
            var reply = await DarlingMcpFindQueriesByTextTools.FindQueriesByText(
                data, "dbo.Orders", Server, null, 20, McpDataDetail.Full, stopping, DarlingMcpFindQueriesByTextTools.SourceBudget.Default, ct, ReadyTracker());
            Assert.Contains("\"status\":\"stopped\"", reply, StringComparison.Ordinal);
            Assert.True(opened.Scope.LeftOutForTime);
            Assert.True(log.ShouldRecord(ReadOutcome.Ok, 40, opened.Scope));
        }
    }
}
