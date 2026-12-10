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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each live test seeds its own scratch database, so nothing here shares rows with another test. */
/// <summary>
/// #7610: <c>find_queries_by_text</c> searches statement text on one server, in Query Store text and in the raw tier's plan-cache text.
/// The refusals need no store; the rest are gated on DARLING_TEST_PG.
/// </summary>
public sealed class FindQueriesByTextTests
{
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string to run the find_queries_by_text live tests.";

    private static JsonElement Parse(string reply)
    {
        var root = JsonDocument.Parse(reply).RootElement;
        Assert.True(root.TryGetProperty("sources", out _), reply);
        return root;
    }

    private static Task<string> Run(NpgsqlDataSource? postgres, string? pattern, string? server, string? database = null, int limit = 20,
        McpDataDetail detail = McpDataDetail.Full, DarlingMcpFindQueriesByTextTools.SourceBudget? queryStore = null, DarlingMcpFindQueriesByTextTools.SourceBudget? planCache = null) =>
        DarlingMcpFindQueriesByTextTools.FindQueriesByText(
            postgres!, pattern, server, database, limit, detail,
            queryStore ?? DarlingMcpFindQueriesByTextTools.SourceBudget.Default, planCache ?? DarlingMcpFindQueriesByTextTools.SourceBudget.Default,
            TestContext.Current.CancellationToken);

    [Theory]
    [InlineData(McpDataDetail.MaskLiterals, "maskLiterals")]
    [InlineData(McpDataDetail.MetadataOnly, "metadataOnly")]
    public async Task AtALevelThatHidesText_TheToolRefusesAndNamesTheLevel(McpDataDetail detail, string word)
    {
        var reply = JsonDocument.Parse(await Run(null, "dbo.Orders", "srv", detail: detail)).RootElement;
        Assert.Equal("invalid", reply.GetProperty("status").GetString());
        Assert.Contains(word, reply.GetProperty("message").GetString(), StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("ab", "srv", "pattern")]
    [InlineData("   ", "srv", "pattern")]
    public async Task ShortPatternOrMissingServer_IsRefused(string pattern, string? server, string parameter)
    {
        var reply = JsonDocument.Parse(await Run(null, pattern, server)).RootElement;
        Assert.Equal("invalid", reply.GetProperty("status").GetString());
        Assert.Equal(parameter, reply.GetProperty("hints").GetProperty("parameter").GetString());
    }

    [Fact]
    public async Task LimitOutsideTheRange_IsRefused()
    {
        foreach (var limit in new[] { 0, 51 })
        {
            var raw = await Run(null, "dbo.Orders", "srv", limit: limit);
            var reply = JsonDocument.Parse(raw).RootElement;
            Assert.Equal("limit", reply.GetProperty("hints").GetProperty("parameter").GetString());
            /* The shared validator's own sentence with this tool's ceiling, so the refusal is not a clamp and not a private wording. */
            Assert.Equal(McpHelpers.ErrorMessageOf(McpHelpers.ValidateTop(limit, DarlingMcpFindQueriesByTextTools.MaxLimit)!), reply.GetProperty("message").GetString());
        }
    }

    [Fact]
    public async Task LimitAtEachEndOfTheRange_IsAccepted()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, source) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _d = source;

        foreach (var limit in new[] { 1, DarlingMcpFindQueriesByTextTools.MaxLimit })
        {
            var reply = Parse(await Run(source, "dbo.Orders", "fq-a", limit: limit));
            Assert.Equal(limit, reply.GetProperty("limit").GetInt32());
            Assert.False(reply.TryGetProperty("hints", out _));
        }
    }

    [Fact]
    public void EscapeLike_EscapesTheBackslashThePercentAndTheUnderscore() =>
        Assert.Equal(@"a\\b\%c\_d", DarlingMcpFindQueriesByTextTools.EscapeLike(@"a\b%c_d"));

    /// <summary>#10940: pg_trgm takes a trigram from a word of the pattern that has three characters once padded: two spaces in front when a
    /// character comes before it, one behind when one comes after it. Punctuation, a space, <c>_</c> and <c>%</c> end a word, and a non-ASCII
    /// letter counts as a letter.</summary>
    [Theory]
    [InlineData("orders", true)]
    [InlineData("123", true)]
    [InlineData("a1b", true)]
    [InlineData("@p1", true)]
    [InlineData("' = 'k", true)]
    [InlineData("zq.", true)]
    [InlineData("zq w", true)]
    [InlineData("ab_cd", true)]
    [InlineData("ab%cd", true)]
    [InlineData(")=(", false)]
    [InlineData("','", false)]
    [InlineData("((()))", false)]
    [InlineData("a)=(", false)]
    [InlineData("1 = (", false)]
    [InlineData("élè", true)]
    [InlineData("名前表", true)]
    [InlineData("é)=(", false)]
    [InlineData("(é)", true)]
    [InlineData("ⅠⅡⅢ", true)]
    [InlineData("Ⅰ)=(", false)]
    public void PatternHasTrigram_IsAWordOfThreeCharactersOncePadded(string pattern, bool expected) =>
        Assert.Equal(expected, DarlingMcpFindQueriesByTextTools.PatternHasTrigram(pattern));

    /// <summary>A raw window whose floor was taken two seconds before <c>now</c>: the Query Store source runs between the two readings of the
    /// clock, so the window the spans tile is always a hair longer than the raw tier.</summary>
    private static (DateTime Floor, DateTime Now) RawWindow(TimeSpan length)
    {
        var now = new DateTime(2026, 11, 9, 12, 0, 2, DateTimeKind.Unspecified);
        return (now.AddSeconds(-2) - length, now);
    }

    [Fact]
    public void RawTierSpans_TileTheWindowNewestFirst_HalfOpenAndContiguous()
    {
        var (floor, now) = RawWindow(TimescaleSupport.RawRetentionSpan);
        var spans = DarlingMcpFindQueriesByTextTools.RawTierSpans(floor, now);

        Assert.Equal(now.AddDays(1), spans[0].Ceiling);
        Assert.Equal(floor, spans[^1].Floor);
        for (var i = 1; i < spans.Count; i++)
        {
            Assert.Equal(spans[i - 1].Floor, spans[i].Ceiling);
            Assert.True(spans[i].Floor < spans[i].Ceiling);
        }
    }

    /// <summary>#9219: the first span is a small slice of the newest data and each span after it is no narrower, up to a cap, so a search starts
    /// with a statement that is cheap on any store and widens while its budget lasts. The spans still tile the window.</summary>
    [Fact]
    public void RawTierSpans_StartWithANewestSlice_AndWidenWithoutShrinking()
    {
        var (floor, now) = RawWindow(TimescaleSupport.RawRetentionSpan);
        var spans = DarlingMcpFindQueriesByTextTools.RawTierSpans(floor, now);
        var lengths = spans.Select((s, i) => (i == 0 ? now - s.Floor : s.Ceiling - s.Floor)).ToList();

        Assert.True(lengths[0] <= (now - floor) / 90, "the first span must be a small slice of the window");
        for (var i = 1; i < lengths.Count - 1; i++)
        {
            Assert.True(lengths[i] >= lengths[i - 1], "a span after the first is no narrower than the one before it");
        }

        Assert.True(lengths[^2] <= (now - floor) / 6, "no span but the oldest outgrows a sixth of the window");
    }

    /// <summary>Completed spans of a window are the newest part of it, from the oldest completed span's floor. Eight parts of a 288-hour window
    /// are a day and a hair once the Query Store source's time is in the window, so the number renders "1" and the word has to follow the rendered
    /// number.</summary>
    [Theory]
    [InlineData(96, 1, "1 hour")]
    [InlineData(96, 4, "8 hours")]
    [InlineData(96, 6, "1.2 days")]
    [InlineData(288, 4, "1 day")]
    public void DescribeSearched_RendersTheNumber_ThenPicksTheUnitsWordFromIt(int windowHours, int completedSpans, string expected)
    {
        var (floor, now) = RawWindow(TimeSpan.FromHours(windowHours));
        Assert.Equal(expected, DarlingMcpFindQueriesByTextTools.DescribeSearched(completedSpans, floor, now));
    }

    [Fact]
    public void DescribeSearched_EverySpan_IsTheWholeRawTier()
    {
        var (floor, now) = RawWindow(TimescaleSupport.RawRetentionSpan);
        var spans = DarlingMcpFindQueriesByTextTools.RawTierSpans(floor, now);
        Assert.Equal("4 days", DarlingMcpFindQueriesByTextTools.DescribeSearched(spans.Count, floor, now));
    }

    /// <summary>T15 names this whole (a bcp, then a -P value), but the piece 100 characters before the secret holds no bcp, so a cut taken before the judge shows the secret.</summary>
    private const string Secret = "hunter2secret";

    private static readonly string WithheldBySecretText =
        "EXEC xp_cmdshell 'bcp Sales.dbo.Ledger out c:\\x.dat -c " + new string('x', 200) + " -P " + Secret + "'";

    /// <summary>The match is at the head and the secret is past the 300 characters the excerpt would hold: the judge still has to see all of it.</summary>
    private static readonly string WithheldByLateSecretText =
        "SELECT * FROM dbo.EarlyMarker " + new string('y', 500) + " EXEC xp_cmdshell 'bcp t out x.dat -P " + Secret + "late'";

    private static async Task SeedAsync(NpgsqlConnection c, CancellationToken ct)
    {
        foreach (var (id, name) in new[] { (1, "fq-a"), (2, "fq-b") })
        {
            await DarlingMcpTestData.RegisterServerAsync(c, id, name, ct);
        }

        var now = DarlingMcpTestData.Naive(DateTime.UtcNow);
        async Task QueryStore(int server, string database, long id, string text, string? hash = null) =>
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO query_store_text (server_id, database_name, query_id, query_sql_text, query_hash, last_seen) VALUES ($1,$2,$3,$4,$5,$6)",
                server, database, id, text, hash, now);

        await QueryStore(1, "Sales", 1, "SELECT * FROM dbo.Orders WHERE OrderId = 1", "0xAAAA");
        await QueryStore(1, "Sales", 2, "select * from DBO.ORDERS o join dbo.Customers c on c.id = o.cid");
        await QueryStore(1, "Hr", 3, "SELECT * FROM dbo.Orders");
        await QueryStore(1, "Sales", 4, "SELECT 50% off, a_b FROM dbo.Promo");
        await QueryStore(1, "Sales", 5, "SELECT 505 off, aXb FROM dbo.Promo");
        await QueryStore(2, "Sales", 6, "SELECT * FROM dbo.Orders /* other server */");
        await QueryStore(1, "Sales", 7, new string('x', 400) + " NEEDLE_TEXT " + new string('y', 3000));
        /* Two hits per source for "qqcapprobe", so the cap tests can ask for exactly the hit count, one fewer and one more. */
        await QueryStore(1, "Sales", 20, "SELECT * FROM dbo.QqCapProbeOne");
        await QueryStore(1, "Sales", 21, "SELECT * FROM dbo.QqCapProbeTwo");
        /* Stored before the pattern named these (or by a collector that did not judge): the secret sits well past the 100 characters
           before it, and past the bcp that gives the rule its anchor. */
        await QueryStore(1, "Sales", 30, WithheldBySecretText);
        await QueryStore(1, "Sales", 31, WithheldByLateSecretText);

        /* The plan cache: text lives in query_text_dim behind a digest. Two samples of one hash, so the read must return the hash once. */
        async Task Dim(byte[] digest, string text) =>
            await DarlingMcpTestData.ExecAsync(c, ct, "INSERT INTO query_text_dim (digest, query_text, last_seen) VALUES ($1,$2,$3)", digest, text, now);
        async Task Stat(int server, string name, string database, string hash, byte[] digest, TimeSpan age) =>
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_text_digest) VALUES ($1,$2,$3,$4,$5,$6,$7)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(DateTime.UtcNow - age), server, name, database, hash, digest);

        var d1 = new byte[] { 1, 1, 1, 1 };
        var d2 = new byte[] { 2, 2, 2, 2 };
        var d3 = new byte[] { 3, 3, 3, 3 };
        await Dim(d1, "SELECT * FROM dbo.Orders WHERE OrderId = @p");
        await Dim(d2, "UPDATE dbo.Widgets SET n = 1");
        await Dim(d3, "SELECT 1 FROM dbo.Orders");
        var d4 = new byte[] { 4, 4, 4, 4 };
        var d5 = new byte[] { 5, 5, 5, 5 };
        var d6 = new byte[] { 6, 6, 6, 6 };
        var d7 = new byte[] { 7, 7, 7, 7 };
        await Dim(d4, "SELECT * FROM dbo.QqCapProbeOne");
        await Dim(d5, "SELECT * FROM dbo.QqCapProbeTwo");
        await Dim(d6, WithheldBySecretText);
        await Dim(d7, WithheldByLateSecretText);
        await Stat(1, "fq-a", "Sales", "0xAAAA", d1, TimeSpan.FromHours(3));
        await Stat(1, "fq-a", "Sales", "0xAAAA", d1, TimeSpan.FromHours(1));
        await Stat(1, "fq-a", "Sales", "0xBBBB", d2, TimeSpan.FromHours(1));
        await Stat(2, "fq-b", "Sales", "0xCCCC", d3, TimeSpan.FromHours(1));
        await Stat(1, "fq-a", "Sales", "0xDD01", d4, TimeSpan.FromHours(1));
        await Stat(1, "fq-a", "Sales", "0xDD02", d5, TimeSpan.FromHours(2));
        await Stat(1, "fq-a", "Sales", "0xEE01", d6, TimeSpan.FromHours(1));
        await Stat(1, "fq-a", "Sales", "0xEE02", d7, TimeSpan.FromHours(1));
    }

    private static async Task<(ScratchPostgres Scratch, NpgsqlDataSource Source)> OpenAsync(CancellationToken ct)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), Skip);
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using (var c = new NpgsqlConnection(scratch.ConnectionString))
        {
            await c.OpenAsync(ct);
            await PgMigrations.MigrateAsync(c, ct);
            await SeedAsync(c, ct);
        }

        return (scratch, NpgsqlDataSource.Create(scratch.ConnectionString));
    }

    [Fact]
    public async Task SearchesOneServer_CaseBlind_WithAnExcerptAndEachSourcesHorizon()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, source) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _d = source;

        var reply = Parse(await Run(source, "dbo.orders", "fq-a"));
        var qs = reply.GetProperty("sources").GetProperty("query_store");
        Assert.Equal("ok", qs.GetProperty("status").GetString());
        Assert.Equal(new long[] { 3, 1, 2 }, qs.GetProperty("rows").EnumerateArray().Select(r => r.GetProperty("query_id").GetInt64()).ToArray());
        Assert.DoesNotContain("other server", qs.GetRawText(), StringComparison.Ordinal);
        Assert.Contains("query_store_text", qs.GetProperty("horizon").GetString(), StringComparison.Ordinal);
        Assert.Equal("0xAAAA", qs.GetProperty("rows").EnumerateArray().First(r => r.GetProperty("query_id").GetInt64() == 1).GetProperty("query_hash").GetString());

        var pc = reply.GetProperty("sources").GetProperty("plan_cache");
        Assert.Equal(new[] { "0xAAAA" }, pc.GetProperty("rows").EnumerateArray().Select(r => r.GetProperty("query_hash").GetString()).ToArray());
        Assert.Contains("4 days", pc.GetProperty("horizon").GetString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task DatabaseFilter_NarrowsBothSources_AndTheCapSaysTruncated()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, source) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _d = source;

        var hr = Parse(await Run(source, "dbo.Orders", "fq-a", "Hr")).GetProperty("sources");
        Assert.Equal(new long[] { 3 }, hr.GetProperty("query_store").GetProperty("rows").EnumerateArray().Select(r => r.GetProperty("query_id").GetInt64()).ToArray());
        Assert.Equal("empty", hr.GetProperty("plan_cache").GetProperty("status").GetString());

        var capped = Parse(await Run(source, "dbo.Orders", "fq-a", limit: 2)).GetProperty("sources").GetProperty("query_store");
        Assert.Equal(2, capped.GetProperty("returned").GetInt32());
        Assert.True(capped.GetProperty("truncated").GetBoolean());
    }

    [Fact]
    public async Task PercentAndUnderscore_MatchOnlyThemselves()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, source) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _d = source;

        var percent = Parse(await Run(source, "50% off", "fq-a")).GetProperty("sources").GetProperty("query_store");
        Assert.Equal(new long[] { 4 }, percent.GetProperty("rows").EnumerateArray().Select(r => r.GetProperty("query_id").GetInt64()).ToArray());

        var underscore = Parse(await Run(source, "a_b", "fq-a")).GetProperty("sources").GetProperty("query_store");
        Assert.Equal(new long[] { 4 }, underscore.GetProperty("rows").EnumerateArray().Select(r => r.GetProperty("query_id").GetInt64()).ToArray());
    }

    [Fact]
    public async Task TheExcerpt_IsAboutThreeHundredCharactersAroundTheFirstMatch_NeverTheWholeText()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, source) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _d = source;

        var row = Parse(await Run(source, "needle_text", "fq-a")).GetProperty("sources").GetProperty("query_store")
            .GetProperty("rows").EnumerateArray().Single();
        var excerpt = row.GetProperty("excerpt").GetString()!;
        Assert.Equal(DarlingMcpFindQueriesByTextTools.ExcerptLength, excerpt.Length);
        Assert.Contains("NEEDLE_TEXT", excerpt, StringComparison.Ordinal);
        Assert.Equal(DarlingMcpFindQueriesByTextTools.ExcerptLead, excerpt.IndexOf("NEEDLE_TEXT", StringComparison.Ordinal));
        Assert.Equal(400 + " NEEDLE_TEXT ".Length + 3000, row.GetProperty("text_length").GetInt32());
    }

    [Fact]
    public async Task TheCapSaysTruncated_OnlyWhenAnotherHitWaitsPastIt()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, source) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _d = source;

        /* Two hits per source. limit 2 is EXACTLY the hit count: nothing waits, so not truncated. limit 1 leaves one waiting: truncated.
           limit 3 is more than the hits: not truncated. */
        foreach (var (limit, returned, truncated) in new[] { (1, 1, true), (2, 2, false), (3, 2, false) })
        {
            var sources = Parse(await Run(source, "qqcapprobe", "fq-a", limit: limit)).GetProperty("sources");
            foreach (var name in new[] { "query_store", "plan_cache" })
            {
                var one = sources.GetProperty(name);
                Assert.True(returned == one.GetProperty("returned").GetInt32(), $"{name} limit {limit}: returned");
                Assert.True(truncated == one.GetProperty("truncated").GetBoolean(), $"{name} limit {limit}: truncated");
            }
        }
    }

    [Fact]
    public async Task AStatementTheJudgeWithholds_IsListedWithTheMarkerOnly_InBothSources()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, source) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _d = source;

        var sources = Parse(await Run(source, Secret, "fq-a")).GetProperty("sources");

        /* The reply echoes the caller's own pattern at the top level, so the secret is looked for in the sources only. */
        var raw = sources.GetRawText();
        foreach (var piece in new[] { "hunter2", "bcp", "xp_cmdshell", "xxxxxxxxxx" })
        {
            Assert.DoesNotContain(piece, raw, StringComparison.OrdinalIgnoreCase);
        }

        var queryStore = sources.GetProperty("query_store").GetProperty("rows").EnumerateArray().ToArray();
        Assert.Equal(new long[] { 30, 31 }, queryStore.Select(r => r.GetProperty("query_id").GetInt64()).ToArray());
        var planCache = sources.GetProperty("plan_cache").GetProperty("rows").EnumerateArray().ToArray();
        Assert.Equal(new[] { "0xEE01", "0xEE02" }, planCache.Select(r => r.GetProperty("query_hash").GetString()!).OrderBy(h => h, StringComparer.Ordinal).ToArray());

        /* A withheld row says what a withheld statement says anywhere else: the marker, and no length and no piece of the text. */
        foreach (var row in queryStore.Concat(planCache))
        {
            Assert.Equal(SensitiveStatements.PlaceholderText, row.GetProperty("excerpt").GetString());
            Assert.Equal(JsonValueKind.Null, row.GetProperty("text_length").ValueKind);
        }
    }

    [Fact]
    public async Task AStatementWhoseSecretLiesPastTheExcerpt_IsStillJudgedWhole()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, source) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _d = source;

        /* The match is at the head and the first 300 characters are plain; the named part is 500 characters later. A judge that saw only the
           excerpt would call it clean and show the yyyy run. */
        var sources = Parse(await Run(source, "EarlyMarker", "fq-a")).GetProperty("sources");
        foreach (var name in new[] { "query_store", "plan_cache" })
        {
            var row = sources.GetProperty(name).GetProperty("rows").EnumerateArray().Single();
            Assert.Equal(SensitiveStatements.PlaceholderText, row.GetProperty("excerpt").GetString());
        }

        Assert.DoesNotContain("yyyyyyyyyy", sources.GetRawText(), StringComparison.Ordinal);
    }

    [Fact]
    public void Shape_CutsAroundTheMatch_AndNeverSplitsASurrogatePair()
    {
        /* The excerpt starts 100 characters before the match, which here is the pair's low half (index 11). */
        var text = new string('c', 10) + "\uD83D\uDE00" + new string('a', 99) + "needle" + new string('b', 400);
        var (length, excerpt) = DarlingMcpFindQueriesByTextTools.Shape(text, "needle");
        Assert.Equal(text.Length, length);
        Assert.StartsWith("\uD83D\uDE00", excerpt, StringComparison.Ordinal);
        Assert.Equal(DarlingMcpFindQueriesByTextTools.ExcerptLength, excerpt!.Length);

        /* A match the C# search cannot find again still gives an excerpt from the head, not a failure. */
        var (headLength, head) = DarlingMcpFindQueriesByTextTools.Shape("SELECT 1", "zzz");
        Assert.Equal(8, headLength);
        Assert.Equal("SELECT 1", head);
    }

    [Fact]
    public async Task ASourceThatRunsOutOfTime_IsStopped_AndTheOtherSourceStillAnswers()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, source) = await OpenAsync(ct);
        await using var _s = scratch;
        await using var _d = source;

        var slow = new DarlingMcpFindQueriesByTextTools.SourceBudget(100, TestDelaySeconds: 2);
        var reply = Parse(await Run(source, "dbo.Orders", "fq-a", queryStore: slow)).GetProperty("sources");
        var qs = reply.GetProperty("query_store");
        Assert.Equal("stopped", qs.GetProperty("status").GetString());
        Assert.Contains("database_name", qs.GetProperty("message").GetString(), StringComparison.Ordinal);
        Assert.Equal(0, qs.GetProperty("returned").GetInt32());
        Assert.Equal("ok", reply.GetProperty("plan_cache").GetProperty("status").GetString());
        Assert.Single(reply.GetProperty("plan_cache").GetProperty("rows").EnumerateArray());
    }
}
