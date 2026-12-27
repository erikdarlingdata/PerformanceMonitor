/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Text.Json.Nodes;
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

/// <summary>
/// The server page's Waiting Tasks grid over a store (#4966): a server added two days ago, read over 7 days, answers
/// with where its data starts; a server collected for a month whose first waiting task comes late in the window
/// answers with nothing, because the store covered the whole window. The answer is the tool's own payload, so the
/// notice is added to rows the tool really returned.
///
/// <para>The grid lists the newest 30 rows, so a window with more than that is cut by the row cap, not by the store,
/// and the note names the oldest row the read returned, covered range or not. The two coverage cases therefore seed
/// fewer than 30 rows (the read is not capped); the capped cases seed more.</para>
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every test here reaches DARLING_TEST_PG only to CREATE
   and DROP its own database through ScratchPostgres, then works entirely inside it. */
[Trait("Cost", "Slow")]
public sealed class WebDataStartNoteLiveTests
{
    private const int NewServerId = -496601;
    private const string NewServerName = "web-data-start-added-two-days-ago";
    private const int QuietServerId = -496602;
    private const string QuietServerName = "web-data-start-quiet-start";
    private const int CappedServerId = -496603;
    private const string CappedServerName = "web-data-start-capped-list";
    private const int CoveredServerId = -496604;
    private const string CoveredServerName = "web-data-start-capped-covered";
    private const int AggregateServerId = -496605;
    private const string AggregateServerName = "web-data-start-capped-aggregate";

    /// <summary>The page's row cap for the grid: the newest 30 rows.</summary>
    private const int PageCap = 30;

    private static DateTime ParseUtc(JsonNode? node) =>
        DateTime.Parse(node!.GetValue<string>(), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind);

    [Fact]
    public async Task AServerAddedTwoDaysAgo_GetsANoteThatNamesItsFirstCollection_AgainstDevPostgres()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);
        var added = store.End.AddDays(-2);
        /* Hourly rows from a day back: 25, under the cap, so the store, not the cap, is what cuts the window. */
        await store.SeedAsync(NewServerId, NewServerName, added, firstRow: store.End.AddDays(-1), stepMinutes: 60, ct);

        var answer = await store.AskAsync(NewServerName, hours: 168, ct);

        Assert.False(answer["truncated"]?.GetValue<bool>());
        Assert.True(answer["window_truncated"]?.GetValue<bool>());
        var effectiveStart = DateTime.Parse(answer["effective_start"]!.GetValue<string>(), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind);
        Assert.True(Math.Abs((effectiveStart - added).TotalSeconds) < 1, "the data starts at the server's first collection, not its first row");
        var note = answer["truncation_note"]!.GetValue<string>();
        Assert.StartsWith("partial window:", note, StringComparison.Ordinal);
        Assert.Contains(added.ToString("yyyy-MM-dd HH:mm", CultureInfo.InvariantCulture) + " UTC", note, StringComparison.Ordinal);
        Assert.NotNull(answer["tasks"]);

        /* The same instants as fields (#4966): the page composes the note from them in the browser's zone. The data start
           is the one effective_start names, the window is the 168 hours asked for, and none of them is a capped list's. */
        Assert.Equal(effectiveStart.Ticks, ParseUtc(answer["data_start_utc"]).Ticks);
        var windowStart = ParseUtc(answer["window_start_utc"]);
        var windowEnd = ParseUtc(answer["window_end_utc"]);
        Assert.Equal(TimeSpan.FromHours(168), windowEnd - windowStart);
        Assert.True(Math.Abs((windowEnd - DateTime.UtcNow).TotalSeconds) < 120, "the window ends when the grid was asked");
        Assert.EndsWith("Z", answer["data_start_utc"]!.GetValue<string>(), StringComparison.Ordinal);
        Assert.Null(answer["oldest_shown_utc"]);
    }

    [Fact]
    public async Task AWindowTheStoreCovered_GetsNoNote_WhenTheFirstRowComesLate_AgainstDevPostgres()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);
        /* One row every six hours from six days back: 25, under the cap. */
        await store.SeedAsync(QuietServerId, QuietServerName, store.End.AddDays(-30), firstRow: store.End.AddDays(-6), stepMinutes: 360, ct);

        var week = await store.AskAsync(QuietServerName, hours: 168, ct);
        var threeDays = await store.AskAsync(QuietServerName, hours: 72, ct);

        Assert.False(week["truncated"]?.GetValue<bool>());
        /* The tool's own keys (#4966) say covered: false and no note. The web adds nothing of its own, and the page draws
           a note only for true. */
        Assert.NotEqual(true, week["window_truncated"]?.GetValue<bool>());
        Assert.Null(week["truncation_note"]);
        Assert.Null(week["data_start_utc"]);
        Assert.NotNull(week["tasks"]);
        Assert.NotEqual(true, threeDays["window_truncated"]?.GetValue<bool>());
        Assert.Null(threeDays["data_start_utc"]);
    }

    /// <summary>A read that hit its cap lists the newest rows only, so the note names the oldest row it returned, not
    /// where the table starts (the server was added two days ago, and the rows run a day back at 30 minutes: 49 rows,
    /// the newest 30 reach 14.5 hours).</summary>
    [Fact]
    public async Task ACappedRead_NamesTheOldestRowItReturned_NotWhereTheTableStarts_AgainstDevPostgres()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);
        var added = store.End.AddDays(-2);
        await store.SeedAsync(CappedServerId, CappedServerName, added, firstRow: store.End.AddDays(-1), stepMinutes: 30, ct);

        var answer = await store.AskAsync(CappedServerName, hours: 168, ct);

        var oldestShown = store.End.AddMinutes(-(PageCap - 1) * 30);
        Assert.True(answer["truncated"]?.GetValue<bool>());
        Assert.True(answer["window_truncated"]?.GetValue<bool>());
        Assert.True(Math.Abs((ParseUtc(answer["effective_start"]) - oldestShown).TotalSeconds) < 1, "the grid starts at the oldest row the read returned");
        var note = answer["truncation_note"]!.GetValue<string>();
        Assert.StartsWith("partial window: this grid shows only the newest rows, back to " + oldestShown.ToString("yyyy-MM-dd HH:mm", CultureInfo.InvariantCulture) + " UTC", note, StringComparison.Ordinal);
        Assert.DoesNotContain(added.ToString("yyyy-MM-dd HH:mm", CultureInfo.InvariantCulture), note, StringComparison.Ordinal);
        Assert.Equal(PageCap, answer["tasks"]!.AsArray().Count);

        /* The capped note's instants as fields (#4966): the oldest row shown, never where the table starts. */
        Assert.True(Math.Abs((ParseUtc(answer["oldest_shown_utc"]) - oldestShown).TotalSeconds) < 1);
        Assert.Equal(TimeSpan.FromHours(168), ParseUtc(answer["window_end_utc"]) - ParseUtc(answer["window_start_utc"]));
        Assert.Null(answer["data_start_utc"]);
    }

    /// <summary>The same cap over a range the store covered: the server has been collected for a month and its rows
    /// run six days back (289 at 30 minutes). Nothing is missing from the store, and the grid still stops 14.5
    /// hours back, so the note is there.</summary>
    [Fact]
    public async Task ACappedRead_OverARangeTheStoreCovered_StillNamesTheOldestRowItReturned_AgainstDevPostgres()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);
        await store.SeedAsync(CoveredServerId, CoveredServerName, store.End.AddDays(-30), firstRow: store.End.AddDays(-6), stepMinutes: 30, ct);

        var week = await store.AskAsync(CoveredServerName, hours: 168, ct);

        var oldestShown = store.End.AddMinutes(-(PageCap - 1) * 30);
        Assert.True(week["truncated"]?.GetValue<bool>());
        Assert.True(week["window_truncated"]?.GetValue<bool>());
        Assert.True(Math.Abs((ParseUtc(week["effective_start"]) - oldestShown).TotalSeconds) < 1);
        Assert.StartsWith("partial window: this grid shows only the newest rows, back to " + oldestShown.ToString("yyyy-MM-dd HH:mm", CultureInfo.InvariantCulture) + " UTC", week["truncation_note"]!.GetValue<string>(), StringComparison.Ordinal);
    }

    /// <summary>A capped aggregate read keeps today's rule. The latch read keeps its top classes of the whole window,
    /// so its cap hides no time range: its answer carries the same cap fields, and the note still names where the
    /// table starts (the server's first collection), not the field's time.</summary>
    [Fact]
    public async Task ACappedAggregateRead_KeepsTheCoverageRule_AgainstDevPostgres()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);
        var added = store.End.AddDays(-2);
        await store.SeedAsync(AggregateServerId, AggregateServerName, added, firstRow: store.End.AddDays(-1), stepMinutes: 60, ct);
        var oldestShown = store.End.AddMinutes(-(PageCap - 1) * 30);
        var payload = new JsonObject
        {
            ["server"] = AggregateServerName,
            ["truncated"] = true,
            ["oldest_returned_collection_time"] = oldestShown.ToString("o", CultureInfo.InvariantCulture),
            ["latches"] = new JsonArray(new JsonObject { ["latch_class"] = "BUFFER" }),
        };

        var answered = await WebDataStartNote.AddAsync(
            store.DataSource, "get_latch_stats", AggregateServerName, 168, null, payload.ToJsonString(), null, ct);

        var answer = Assert.IsType<JsonObject>(JsonNode.Parse(answered));
        Assert.True(answer["window_truncated"]?.GetValue<bool>());
        Assert.True(Math.Abs((ParseUtc(answer["effective_start"]) - added).TotalSeconds) < 1, "the table starts at the server's first collection, not at the cap fields' time");
        Assert.StartsWith("partial window: this panel's data starts at", answer["truncation_note"]!.GetValue<string>(), StringComparison.Ordinal);
    }

    /// <summary>The Memory Grant Pressure read over its own snapshot table (#4966): a server added two days ago whose
    /// snapshots start a day back is asked for 7 days, through the real tool, so the note is added to rows the tool
    /// returned. The data starts between the server's first collection and its first snapshot, as for the other
    /// snapshot tables; the same server asked for a window its snapshots cover (rows from eight days back) gets none.</summary>
    [Fact]
    public async Task TheMemoryGrantsRead_WhoseSnapshotsStartInsideTheRange_GetsANoteNamingWhereItsDataStarts_AgainstDevPostgres()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);
        var added = store.End.AddDays(-2);
        var firstRow = store.End.AddDays(-1);
        await store.SeedTableAsync("memory_grant_stats", -496630, "web-data-start-memory-grants", added, firstRow, ct);

        var payload = await DarlingMcpMemoryGrantTools.GetMemoryGrants(store.DataSource, "web-data-start-memory-grants", 168, null, cancellationToken: ct);
        var answered = await WebDataStartNote.AddAsync(store.DataSource, "get_memory_grants", "web-data-start-memory-grants", 168, null, payload, null, ct);

        var answer = Assert.IsType<JsonObject>(JsonNode.Parse(answered));
        Assert.NotNull(answer["window"]);
        Assert.True(answer["window_truncated"]?.GetValue<bool>(), "the tool returned rows and the read gets its note");
        var start = ParseUtc(answer["effective_start"]);
        Assert.True(start >= added.AddSeconds(-1) && start <= firstRow.AddSeconds(1), "the data starts between the first collection and the first snapshot, got " + start.ToString("o", CultureInfo.InvariantCulture));
        Assert.StartsWith("partial window: this panel's data starts at", answer["truncation_note"]!.GetValue<string>(), StringComparison.Ordinal);
        Assert.Equal(start.Ticks, ParseUtc(answer["data_start_utc"]).Ticks);
        Assert.Equal(TimeSpan.FromHours(168), ParseUtc(answer["window_end_utc"]) - ParseUtc(answer["window_start_utc"]));

        await store.SeedTableAsync("memory_grant_stats", -496631, "web-data-start-memory-grants-covered", store.End.AddDays(-30), firstRow: store.End.AddDays(-8), ct);
        var covered = await DarlingMcpMemoryGrantTools.GetMemoryGrants(store.DataSource, "web-data-start-memory-grants-covered", 168, null, cancellationToken: ct);
        /* #7010: the tool now writes the three MCP window-floor keys itself (UTC). A covered range gets no web note, and the page never reads
           the tool's own verdict (#4966), so the answer is the tool's body without those keys: not the same string, but no note, no second
           note and every other key as the tool wrote it. */
        var coveredAnswer = Assert.IsType<JsonObject>(JsonNode.Parse(await WebDataStartNote.AddAsync(store.DataSource, "get_memory_grants", "web-data-start-memory-grants-covered", 168, null, covered, null, ct)));
        var coveredOwn = Assert.IsType<JsonObject>(JsonNode.Parse(covered));
        Assert.False(coveredOwn["window_truncated"]?.GetValue<bool>(), "the tool's own answer over a covered range says not truncated");
        foreach (var key in new[] { "window_truncated", "effective_start", "truncation_note", "data_start_utc", "window_start_utc", "window_end_utc" })
        {
            Assert.False(coveredAnswer.ContainsKey(key), $"a covered range carries no `{key}` on the web route");
            coveredOwn.Remove(key);
        }

        /* #13244: the web read says that its coverage check found the start held. */
        coveredOwn["range_start_held"] = true;
        Assert.Equal(coveredOwn.ToJsonString(), coveredAnswer.ToJsonString());
    }

    /// <summary>The autovacuum tool's own note names answer fields and its table. The web route replaces it with the page's sentence.</summary>
    [Fact]
    public async Task TheAutovacuumWorkersRead_GetsThePagesSentenceInPlaceOfTheToolsNote_AgainstDevPostgres()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);
        const string name = "web-data-start-autovacuum";
        await store.SeedTableAsync("pg_autovacuum_workers", -496640, name, store.End.AddDays(-2), store.End.AddDays(-1), ct);

        var payload = await DarlingMcpPgAutovacuumWorkersTools.GetPgAutovacuumWorkers(store.DataSource, name, 168, cancellationToken: ct);
        var answered = await WebDataStartNote.AddAsync(store.DataSource, "get_pg_autovacuum_workers", name, 168, null, payload, null, ct);

        var answer = Assert.IsType<JsonObject>(JsonNode.Parse(answered));
        Assert.StartsWith("partial window: this panel's data starts at", answer["truncation_note"]!.GetValue<string>(), StringComparison.Ordinal);
        Assert.NotNull(answer["data_start_utc"]);
    }

    /// <summary>#13244: the PostgreSQL compare page over the tools' real replies, each through the web read's wrapper. Both periods hold rows whose
    /// figures are 0. Only a period whose start was checked and held gets the quiet sentence.</summary>
    [Theory]
    [InlineData("held", true)]
    [InlineData("cut", false)]
    [InlineData("late", false)]
    [InlineData("gap", false)]
    [InlineData("failed", false)]
    [InlineData("short", false)]
    public async Task TwoPeriodsOfZeroes_AreQuietOnThePage_OnlyWhenTheirStartWasChecked_AgainstDevPostgres(string state, bool quiet)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);
        const int id = -496770;
        const string name = "web-data-start-compare";
        /* "late": an hour into the earlier period, which is too little for a note and too much for a proof. */
        var firstRow = state switch { "cut" => store.End.AddHours(-9), "late" => store.End.AddHours(-11), _ => store.End.AddDays(-8) };
        var added = state is "cut" or "late" ? firstRow : store.End.AddDays(-30);
        await store.SeedTableAsync("pg_io_stats", id, name, added, firstRow, ct);
        await store.SeedTableAsync("pg_write_stats", id, name, added, firstRow, ct);
        foreach (var sql in new[]
        {
            "UPDATE collect.servers SET engine_kind = '" + MonitoredEngineKind.AuroraPostgres + "' WHERE server_id = $1",
            "UPDATE collect.pg_io_stats SET reads = 0, read_time_ms = 0, hits = extract(epoch FROM collection_time)::bigint WHERE server_id = $1",
            "UPDATE collect.pg_write_stats SET num_timed = extract(epoch FROM collection_time)::bigint, num_requested = 0, buffers_clean = 5 WHERE server_id = $1",
        })
        {
            await using var set = store.DataSource.CreateCommand(sql);
            set.Parameters.AddWithValue(id);
            await set.ExecuteNonQueryAsync(ct);
        }

        if (state == "gap")
        {
            /* Old samples exist, but the earlier period's first four hours have none, and the write read says so itself. */
            await store.CutAsync("pg_write_stats", id, store.End.AddHours(-13), store.End.AddHours(-8), ct);
        }

        await using var broken = NpgsqlDataSource.Create("Host=127.0.0.1;Port=9;Username=x;Database=x;Timeout=15;Pooling=false");
        async Task<string> Ask(string read, DateTime end)
        {
            var asOf = end.ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture);
            var reply = read == "get_pg_io_stats"
                ? await DarlingMcpPgIoTools.GetPgIoStats(store.DataSource, name, 6, 100, asOf, cancellationToken: ct)
                : await DarlingMcpPgServerStateTools.GetPgWriteStats(store.DataSource, name, 6, asOf, cancellationToken: ct);
            return await WebDataStartNote.AddAsync(state == "failed" ? broken : store.DataSource, read, name, state == "short" ? 1 : 6, asOf, reply, null, ct);
        }

        var replies = new Dictionary<string, (string Earlier, string Later)>();
        foreach (var read in new[] { "get_pg_io_stats", "get_pg_write_stats" })
        {
            replies[read] = (await Ask(read, store.End.AddHours(-6)), await Ask(read, store.End));
        }

        Assert.NotEmpty(JsonNode.Parse(replies["get_pg_io_stats"].Earlier)!["combinations"]!.AsArray());
        var text = PgCompareWebBehaviourTests.RunServed(replies);

        Assert.Equal(quiet || state == "gap", text["io"].Contains("No reads from storage were recorded in either period.", StringComparison.Ordinal));
        Assert.Equal(quiet, text["writes"].Contains("No buffers written by the background writer were recorded in either period.", StringComparison.Ordinal));
        Assert.Contains("On Aurora", text["writes"], StringComparison.Ordinal);
        Assert.All(text.Where(s => s.Key is "io" or "writes"), s => Assert.DoesNotContain("No rows.", s.Value, StringComparison.Ordinal));
    }

    /// <summary>#13250: one steady rate, with the earlier period held for the last part of its 6 hours, over the tools' real replies through the web
    /// read's wrapper. <paramref name="older"/>: the store holds samples from before the period too (#13455). An hour is too little for a window note.</summary>
    [Theory]
    [InlineData(3, 0, false)]
    [InlineData(3, 0, true)]
    [InlineData(1, 0, true)]
    [InlineData(0, 3, true)]
    [InlineData(2, 1, true)]
    [InlineData(0, 1, true)]
    public async Task ASteadyLoad_IsAboutTheSameOnTheComparePage_WhenTheEarlierPeriodIsHeldInPart_AgainstDevPostgres(int lateHours, int earlyHours, bool older)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);
        const int id = -496772;
        const string name = "web-data-start-compare-part";
        var missingHours = lateHours + earlyHours;
        var held = store.End.AddHours(-12 + lateHours);
        var firstRow = older ? store.End.AddDays(-3) : held;
        /* Aurora has measured waits. A stock server has sampled ones, whose count grows from sample to sample. */
        var measured = missingHours == 3;
        var firstDifference = "CASE WHEN collection_time = timestamp '" + held.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture) + "' THEN 0 ELSE 3600 END";
        var tables = new List<(string Table, string Set, string? Second)>
        {
            ("pg_database_stats", "xact_commit = extract(epoch FROM collection_time)::bigint, xact_rollback = 0", null),
            ("pg_io_stats", "reads = extract(epoch FROM collection_time)::bigint", null),
            ("pg_write_stats", "buffers_clean = extract(epoch FROM collection_time)::bigint", null),
        };
        tables.AddRange(measured
            ?
            [
                ("pg_statement_stats", "queryid = 1, calls = 1000000, delta_calls = " + firstDifference + ", delta_total_exec_time_ms = " + firstDifference, "\"queryid\": 2"),
                ("pg_wait_stats", "wait_type = 'IO', wait_event = 'DataFileRead', delta_waits = " + firstDifference + ", delta_wait_time_us = 1000 * " + firstDifference, "\"wait_event\": \"WALWrite\""),
            ]
            : [("pg_wait_sampling", "event_type = 'IO', event = 'DataFileRead', profile_period_ms = 10, sample_count = extract(epoch FROM collection_time)::bigint", null)]);
        foreach (var (table, set, second) in tables)
        {
            await store.SeedTableAsync(table, id, name, firstRow, firstRow, ct, runsCollector: CollectorCatalog.All.First(c => c.TargetTable == table).Name);
            await using var update = store.DataSource.CreateCommand("UPDATE collect." + table + " SET " + set + " WHERE server_id = $1");
            update.Parameters.AddWithValue(id);
            await update.ExecuteNonQueryAsync(ct);
            if (second is not null)
            {
                /* A second statement or wait that is in the later period only. */
                await using var copy = store.DataSource.CreateCommand(
                    "INSERT INTO collect." + table + " SELECT (jsonb_populate_record(r, '{" + second + "}')).* FROM collect." + table + " AS r WHERE server_id = $1 AND collection_time > $2");
                copy.Parameters.AddWithValue(id);
                copy.Parameters.AddWithValue(DateTime.SpecifyKind(store.End.AddHours(-6), DateTimeKind.Unspecified));
                await copy.ExecuteNonQueryAsync(ct);
            }

            if (older && lateHours > 0)
            {
                await store.CutAsync(table, id, store.End.AddHours(-12), held.AddMinutes(-1), ct);
            }

            if (earlyHours > 0)
            {
                /* #13575: the row where the later period starts stays, and the earlier period is asked to end just before it. */
                await store.CutAsync(table, id, store.End.AddHours(-6 - earlyHours).AddMinutes(1), store.End.AddHours(-6).AddMinutes(-1), ct);
            }
        }

        await using (var kind = store.DataSource.CreateCommand("UPDATE collect.servers SET engine_kind = $1 WHERE server_id = $2"))
        {
            kind.Parameters.AddWithValue(measured ? MonitoredEngineKind.AuroraPostgres : MonitoredEngineKind.Postgres);
            kind.Parameters.AddWithValue(id);
            await kind.ExecuteNonQueryAsync(ct);
        }

        var replies = new Dictionary<string, (string Earlier, string Later)>();
        foreach (var read in new[] { "get_pg_database_stats", "get_pg_io_stats", "get_pg_write_stats", "get_pg_top_queries", "get_pg_wait_stats", "get_pg_wait_sampling" })
        {
            replies[read] = (
                (await store.AskWebAsync(read, name, 6, store.End.AddHours(-6).AddSeconds(earlyHours > 0 ? -1 : 0), ct)).ToJsonString(),
                (await store.AskWebAsync(read, name, 6, store.End, ct)).ToJsonString());
        }

        var text = PgCompareWebBehaviourTests.RunServed(replies, hours: 6);

        foreach (var section in measured ? new[] { "activity", "io", "writes", "queries", "waits" } : ["activity", "io", "writes", "waits"])
        {
            if (measured || section != "waits")
            {
                Assert.Contains("21,600", text[section], StringComparison.Ordinal);
                Assert.Contains(((6 - missingHours) * 3600).ToString("N0", CultureInfo.InvariantCulture), text[section], StringComparison.Ordinal);
            }

            Assert.Contains("about the same", text[section], StringComparison.Ordinal);
            Assert.DoesNotContain("+100%", text[section], StringComparison.Ordinal);
            Assert.Contains("only part of the earlier period: its data " + (lateHours > 0 ? "starts at" : "ends at"), text[section], StringComparison.Ordinal);
            Assert.Equal(earlyHours > 0, text[section].Contains("ends at", StringComparison.Ordinal));
        }

        foreach (var (read, (earlier, _)) in replies.Where(r => r.Value.Earlier.Contains("data_start_utc", StringComparison.Ordinal) || r.Value.Earlier.Contains("first_sample_utc", StringComparison.Ordinal)))
        {
            Assert.False(JsonNode.Parse(earlier)!.AsObject().ContainsKey("range_start_held"), read);
        }

        if (measured)
        {
            Assert.All(new[] { "queries", "waits" }, section => Assert.Contains("no full history before", text[section], StringComparison.Ordinal));
            Assert.All(new[] { "queries", "waits" }, section => Assert.DoesNotMatch(@"\bnew\b", text[section]));
        }
    }

    /// <summary>#13455: a read of stored differences, by the collector's runs around the start of the earlier period of Compare. The first difference
    /// covers a gap of up to an hour since the run before it, also one from before the period. Rows in the gap say that only the log is short.</summary>
    [Theory]
    [InlineData(6, 0, 0.5, false, false)]
    [InlineData(6, 0, 1.5, false, true)]
    [InlineData(6, 1, 0.5, false, true)]
    [InlineData(1, 0, 0.5, false, false)]
    [InlineData(1, 1, 0.5, false, true)]
    [InlineData(6, 0, 3, true, false)]
    [InlineData(6, 1, 0.5, true, false)]
    public async Task ALateFirstRun_IsNamed_OnlyWhenTheStoredDifferencesMissTheGap_AgainstDevPostgres(
        int periodHours, double offBeforeHours, double lateHours, bool onlyTheLog, bool named)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);
        const int id = -496773;
        const string name = "web-data-start-late-run";
        var start = store.End.AddHours(-2 * periodHours);
        await store.SeedTableAsync("pg_statement_stats", id, name, store.End.AddDays(-3), store.End.AddDays(-3), ct, runsCollector: "pg_statement_stats");
        foreach (var sql in new[]
        {
            "UPDATE collect.pg_statement_stats SET queryid = 1, delta_calls = 1, delta_total_exec_time_ms = 5 WHERE server_id = $1 AND $2::timestamp < $3",
            "DELETE FROM collect.collection_log WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3",
            onlyTheLog ? "SELECT $1::int, $2::timestamp, $3::timestamp" : "DELETE FROM collect.pg_statement_stats WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3",
        })
        {
            await using var set = store.DataSource.CreateCommand(sql);
            set.Parameters.AddWithValue(id);
            set.Parameters.AddWithValue(DateTime.SpecifyKind(start.AddHours(-offBeforeHours), DateTimeKind.Unspecified));
            set.Parameters.AddWithValue(DateTime.SpecifyKind(start.AddHours(lateHours), DateTimeKind.Unspecified));
            await set.ExecuteNonQueryAsync(ct);
        }

        var answer = (await store.AskWebAsync("get_pg_top_queries", name, periodHours, start.AddHours(periodHours), ct)).AsObject();
        var later = await store.AskWebAsync("get_pg_top_queries", name, periodHours, store.End, ct);
        var text = PgCompareWebBehaviourTests.RunServed(new() { ["get_pg_top_queries"] = (answer.ToJsonString(), later.ToJsonString()) }, periodHours)["queries"];

        Assert.NotEmpty(answer["queries"]!.AsArray());
        Assert.Equal(named, answer.ContainsKey("first_sample_utc"));
        Assert.Equal(named, text.Contains("only part of the earlier period: its data starts at", StringComparison.Ordinal));
        /* An hour is too short for the check that the range is held. */
        Assert.Equal(!named && periodHours > 1, answer["range_start_held"]?.GetValue<bool>() == true);
        Assert.Null(answer["window_truncated"]);
    }

    /// <summary>#13575: the last sample is named when it is older than two of the collector's intervals and a twentieth of the period. The rows are
    /// hourly and the range of 6 hours ends <paramref name="minutesAfter"/> after one of them.</summary>
    [Theory]
    [InlineData(2, null, false)]
    [InlineData(40, null, true)]
    [InlineData(40, 60, false)]
    public async Task AnOldLastSample_IsNamed_ByTheCollectorsOwnInterval_AgainstDevPostgres(int minutesAfter, int? everyMinutes, bool named)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);
        const int id = -496774;
        const string name = "web-data-start-early-end";
        var last = store.End.AddHours(-2);
        await store.SeedTableAsync("pg_database_stats", id, name, store.End.AddDays(-3), store.End.AddDays(-3), ct, lastRow: last);
        await using (var load = store.DataSource.CreateCommand(
            "UPDATE collect.pg_database_stats SET xact_commit = extract(epoch FROM collection_time)::bigint WHERE server_id = $1"))
        {
            load.Parameters.AddWithValue(id);
            await load.ExecuteNonQueryAsync(ct);
        }
        if (everyMinutes is int minutes)
        {
            await using var set = store.DataSource.CreateCommand(
                "INSERT INTO config.config_collector_schedules (server_id, collector_name, frequency_minutes) VALUES ($1, 'pg_database_stats', $2)");
            set.Parameters.AddWithValue(id);
            set.Parameters.AddWithValue(minutes);
            await set.ExecuteNonQueryAsync(ct);
        }

        var answer = (await store.AskWebAsync("get_pg_database_stats", name, 6, last.AddMinutes(minutesAfter), ct)).AsObject();

        Assert.NotEmpty(answer["databases"]!.AsArray());
        Assert.Equal(named, answer.ContainsKey("last_sample_utc"));
    }

    /// <summary>#13625: the plan and autovacuum reads name the end of a period whose collector stopped 3 hours before it. Then the page says neither that
    /// no plan changed nor that a table seen only in the other period ran for 0. A plan capture that finds nothing still counts as watching.
    /// A period that holds only estimates, stored by runs that could not read the log, does not.</summary>
    [Theory]
    [InlineData("get_pg_plans", true, true, true)]
    [InlineData("get_pg_plans", false, true, false)]
    [InlineData("get_pg_plans", false, false, false)]
    [InlineData("get_pg_plans", false, false, false, true)]
    [InlineData("get_pg_autovacuum_workers", true, true, true)]
    [InlineData("get_pg_autovacuum_workers", false, false, false)]
    public async Task AStoppedPlanOrAutovacuumCollector_IsNamed_AndProvesNothing_AgainstDevPostgres(string read, bool runsStop, bool rowsStop, bool named, bool logUnread = false)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);
        const int id = -496776;
        const string name = "web-data-start-stopped-lookup";
        var plans = read == "get_pg_plans";
        var table = plans ? "pg_plan_capture" : "pg_autovacuum_workers";
        /* The last run before the end of the earlier period is 2 minutes old when nothing stopped. */
        var end = store.End.AddHours(-6).AddMinutes(2);
        await store.SeedTableAsync(table, id, name, store.End.AddDays(-3), store.End.AddDays(-3), ct, runsCollector: table);

        async Task Execute(string sql, params DateTime[] times)
        {
            await using var command = store.DataSource.CreateCommand(sql);
            command.Parameters.AddWithValue(id);
            foreach (var time in times)
            {
                command.Parameters.AddWithValue(DateTime.SpecifyKind(time, DateTimeKind.Unspecified));
            }

            await command.ExecuteNonQueryAsync(ct);
        }

        if (plans)
        {
            await Execute("UPDATE collect.pg_plan_capture SET query_id = 1, plan_hash = 'h1', plan_json = '{}' WHERE server_id = $1");
        }
        else
        {
            /* A row every 10 minutes, and one table that is vacuumed in the later period only. */
            await Execute("INSERT INTO collect.pg_autovacuum_workers SELECT (jsonb_populate_record(r, jsonb_build_object('collection_time', r.collection_time + m * interval '1 minute'))).*"
                + " FROM collect.pg_autovacuum_workers AS r CROSS JOIN generate_series(10, 50, 10) AS m WHERE r.server_id = $1");
            await Execute("UPDATE collect.pg_autovacuum_workers SET pid = 7, datname = 'app', relation = CASE WHEN collection_time > $2 THEN 'public.late' ELSE 'public.seen' END,"
                + " xact_start = $2 - interval '12 hours', workers_running = 1, max_workers = 3, autovacuum_on = true, readable = true WHERE server_id = $1", end);
        }

        if (rowsStop)
        {
            await Execute($"DELETE FROM collect.{table} WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3", end.AddHours(-3), end);
        }

        if (runsStop)
        {
            await Execute($"DELETE FROM collect.collection_log WHERE server_id = $1 AND collector_name = '{table}' AND collection_time > $2 AND collection_time <= $3", end.AddHours(-3), end);
        }

        if (logUnread)
        {
            await Execute("UPDATE collect.pg_plan_capture SET plan_source = 'generic' WHERE server_id = $1 AND collection_time <= $2", end);
            await Execute("UPDATE collect.collection_log SET status = 'PERMISSIONS' WHERE server_id = $1 AND collector_name = 'pg_plan_capture' AND collection_time >= $2 AND collection_time <= $3", end.AddHours(-6), end);
        }

        var earlier = (await store.AskWebAsync(read, name, 6, end, ct)).AsObject();
        var later = (await store.AskWebAsync(read, name, 6, store.End, ct)).AsObject();
        var text = PgCompareWebBehaviourTests.RunServed(new() { [read] = (earlier.ToJsonString(), later.ToJsonString()) }, hours: 6)[plans ? "plans" : "vacuum"];

        Assert.True(earlier.ContainsKey(plans ? "plans" : "window"), "the earlier period has rows");
        Assert.Equal(named, earlier.ContainsKey("last_sample_utc"));
        Assert.False(later.ContainsKey("last_sample_utc"));
        Assert.Equal(named, text.Contains("ends at", StringComparison.Ordinal));
        if (plans)
        {
            Assert.Equal(!named && !logUnread, text.Contains("No changed plan was captured", StringComparison.Ordinal));
        }
        else
        {
            Assert.Contains("public.late", text, StringComparison.Ordinal);
            Assert.Equal(!named, System.Text.RegularExpressions.Regex.IsMatch(text, @"public\.late\s*0(?![.\d])"));
        }
    }

    /// <summary>#13625: an answer with nothing in it, from a collector that stopped 4 hours before the period's end, does not say that the period was watched.</summary>
    [Theory]
    [InlineData("get_pg_plans", "pg_plan_capture")]
    [InlineData("get_pg_autovacuum_workers", "pg_autovacuum_workers")]
    public async Task AnEmptyAnswer_OfAStoppedCollector_IsNotWatched_AgainstDevPostgres(string read, string table)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);
        const int id = -496777;
        const string name = "web-data-start-stopped-empty";
        await store.SeedTableAsync(table, id, name, store.End.AddDays(-3), store.End.AddDays(-3), ct, runsCollector: table);
        foreach (var sql in new[]
        {
            read == "get_pg_plans"
                ? "DELETE FROM collect.pg_plan_capture WHERE server_id = $1 AND $2::timestamp IS NOT NULL"
                : "UPDATE collect.pg_autovacuum_workers SET workers_running = 0, max_workers = 3, autovacuum_on = true, readable = true WHERE server_id = $1 AND $2::timestamp IS NOT NULL",
            $"DELETE FROM collect.{table} WHERE server_id = $1 AND collection_time > $2",
            $"DELETE FROM collect.collection_log WHERE server_id = $1 AND collector_name = '{table}' AND collection_time > $2",
        })
        {
            await using var command = store.DataSource.CreateCommand(sql);
            command.Parameters.AddWithValue(id);
            command.Parameters.AddWithValue(DateTime.SpecifyKind(store.End.AddHours(-4), DateTimeKind.Unspecified));
            await command.ExecuteNonQueryAsync(ct);
        }

        var answer = (await store.AskWebAsync(read, name, 6, store.End, ct)).AsObject();

        Assert.NotNull(answer["status"]);
        Assert.False(answer["status"]!.GetValue<string>() == "empty" && answer["hints"]?["window_truncated"]?.GetValue<bool>() == false, answer.ToJsonString());
    }

    /// <summary>#13575: the read of the window's end fails by itself, over a view that refuses a newest-first read, and the late start stays named.</summary>
    [Fact]
    public async Task AFailedReadOfTheEnd_KeepsTheStartNote_AgainstDevPostgres()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);
        const int id = -496775;
        const string name = "web-data-start-failed-end";
        await store.SeedTableAsync("pg_database_stats", id, name, store.End.AddDays(-3), store.End.AddHours(-5), ct);
        await using (var load = store.DataSource.CreateCommand(
            "UPDATE collect.pg_database_stats SET xact_commit = extract(epoch FROM collection_time)::bigint WHERE server_id = $1"))
        {
            load.Parameters.AddWithValue(id);
            await load.ExecuteNonQueryAsync(ct);
        }

        var answer = (await store.AskWebAsync("get_pg_database_stats", name, 6, store.End, ct, async () =>
        {
            await using var refuse = store.DataSource.CreateCommand(@"
ALTER TABLE collect.pg_database_stats RENAME TO pg_database_stats_kept;
CREATE FUNCTION collect.refuse_newest_first() RETURNS boolean LANGUAGE plpgsql VOLATILE AS
$$ BEGIN IF current_query() LIKE '%DESC LIMIT 1%' THEN RAISE EXCEPTION 'refused'; END IF; RETURN true; END $$;
CREATE VIEW collect.pg_database_stats AS SELECT * FROM collect.pg_database_stats_kept WHERE collect.refuse_newest_first();");
            await refuse.ExecuteNonQueryAsync(ct);
        })).AsObject();

        /* An hour late: too little for the tool's own note, so only the start read says it. */
        Assert.NotNull(answer["first_sample_utc"]);
        Assert.Null(answer["last_sample_utc"]);
    }

    /// <summary>#13455: a month asked of a server added three days ago, over each listed read that takes one: the note names that start.</summary>
    [Fact]
    public async Task AMonthOverAFewDaysOfData_GetsANote_AgainstDevPostgres()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);
        var added = store.End.AddDays(-3);
        var reads = WebDataStartNote.TableByRead.Keys.Where(read => WebReadReach.All[read].MaxHours > McpHelpers.MaxHoursBack)
            .Concat(["get_pg_autovacuum_workers", "get_pg_disk_usage", "get_pg_standby_stats"]).ToList();
        Assert.Contains("get_pg_connection_trend", reads);
        var servers = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var read in reads)
        {
            var table = WebDataStartNote.TableByRead[read];
            if (!servers.TryGetValue(table, out var name))
            {
                servers[table] = name = "web-data-start-month-" + table;
                await store.SeedTableAsync(table, -496800 - servers.Count, name, added, added, ct);
            }

            var answer = JsonNode.Parse(await WebDataStartNote.AddAsync(store.DataSource, read, name, 720, null, RowsOf(read), null, ct))!.AsObject();
            Assert.True(answer["window_truncated"]?.GetValue<bool>() == true, read + " gives a note");
            Assert.InRange(ParseUtc(answer["data_start_utc"]), added.AddSeconds(-1), added.AddSeconds(1));
        }
    }

    /// <summary>#13455: a range picked by its two ends, through the web route. One that starts before the first statement sample is dated like the
    /// same hours asked for with <c>hours</c>, and one inside the data has no note.</summary>
    [Fact]
    public async Task APickedRange_ThatStartsBeforeTheStatements_GetsTheNote_AgainstDevPostgres()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);
        const int id = -496790;
        const string name = "web-data-start-picked-range";
        var added = store.End.AddDays(-2);
        await store.SeedTableAsync("pg_statement_stats", id, name, added, added, ct);
        await using (var spent = store.DataSource.CreateCommand("UPDATE collect.pg_statement_stats SET queryid = 1, delta_calls = 1, delta_total_exec_time_ms = 5 WHERE server_id = $1"))
        {
            spent.Parameters.AddWithValue(id);
            await spent.ExecuteNonQueryAsync(ct);
        }

        async Task<JsonObject> Ask(DateTime from, DateTime to)
        {
            var (_, body) = await FinOpsWebReadParityLiveTests.GetAsync(
                store.DataSource,
                "/api/read/get_pg_top_queries?server=" + name + "&window_start=" + WebDataStartNote.FormatWindowEnd(from) + "&window_end=" + WebDataStartNote.FormatWindowEnd(to), ct);
            return JsonNode.Parse(body)!.AsObject();
        }

        var partly = await Ask(store.End.AddDays(-4), store.End.AddDays(-1));
        Assert.NotEmpty(partly["queries"]!.AsArray());
        Assert.True(partly["window_truncated"]?.GetValue<bool>());
        Assert.InRange(ParseUtc(partly["data_start_utc"]), added.AddSeconds(-1), added.AddSeconds(1));
        Assert.Equal(TimeSpan.FromDays(3), ParseUtc(partly["window_end_utc"]) - ParseUtc(partly["window_start_utc"]));

        var held = await Ask(store.End.AddHours(-30), store.End.AddHours(-20));
        Assert.NotEmpty(held["queries"]!.AsArray());
        Assert.Null(held["window_truncated"]);
        Assert.Null(held["truncation_note"]);
    }

    /// <summary>#13244: a period that ends before the panel's data starts is dated on the compare page, over the tool's own long answer.</summary>
    [Fact]
    public async Task APeriodBeforeTheWorkersData_IsDatedOnTheComparePage_AgainstDevPostgres()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);
        const string name = "web-data-start-compare-early";
        const string read = "get_pg_autovacuum_workers";
        var firstRow = store.End.AddHours(-5);
        await store.SeedTableAsync("pg_autovacuum_workers", -496771, name, firstRow, firstRow, ct, runsCollector: "pg_autovacuum_workers");
        async Task<string> Ask(DateTime end)
        {
            var asOf = end.ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture);
            return await WebDataStartNote.AddAsync(
                store.DataSource, read, name, 6, asOf, await DarlingMcpPgAutovacuumWorkersTools.GetPgAutovacuumWorkers(store.DataSource, name, 6, as_of: asOf, cancellationToken: ct), null, ct);
        }

        var text = PgCompareWebBehaviourTests.RunServed(new() { [read] = (await Ask(store.End.AddHours(-6)), await Ask(store.End)) })["vacuum"];

        /* The later period was watched in part, so only the earlier one has a date to give. */
        Assert.Contains("Earlier period: This panel's data starts at", text, StringComparison.Ordinal);
    }

    /// <summary>#13244: a week, or an hour less for the one table kept for 7 days: its purge edge moves past a full week's start while the test runs.</summary>
    private static int KeptWeek(string read) => read == "get_pg_progress" ? 167 : 168;

    /// <summary>#13244: a checked range whose start is held: the reply as it came, and the one field that says so.</summary>
    private static void AssertHeld(string sent, string answered)
    {
        var answer = JsonNode.Parse(answered)!.AsObject();
        Assert.True(answer["range_start_held"]?.GetValue<bool>());
        answer.Remove("range_start_held");
        Assert.True(JsonNode.DeepEquals(JsonNode.Parse(sent), answer), answered);
    }

    /// <summary>What a PostgreSQL grid's answer looks like to the note: rows, with no error or floor of its
    /// own. The note reads the store, not the rows, so a stand-in keeps these tests on the table each read lists.</summary>
    private const string StandInRows = "{\"server\":\"pg01\",\"rows\":[{\"n\":1}]}";

    /* #12897: the stand-in carries the status word the read's rows really answer with. The indexer throws for a listed
       read that declares none, so a new read says what its rows carry. */
    private static string RowsOf(string read) =>
        WebDataStartNote.RowStatusByRead[read] is string word
            ? "{\"server\":\"pg01\",\"status\":\"" + word + "\",\"rows\":[{\"n\":1}]}"
            : StandInRows;

    /// <summary>#12897: the real tools' row answers, over their own tables, get the note: each of these says <c>ok</c>.</summary>
    [Theory]
    [InlineData("get_pg_connections", "pg_connection_stats")]
    [InlineData("get_pg_connection_trend", "pg_connection_stats")]
    [InlineData("get_pg_server_trend", "pg_database_stats")]
    [InlineData("get_pg_checkpoint_trend", "pg_write_stats")]
    [InlineData("get_pg_wait_load_trend", "pg_wait_sampling")]
    [InlineData("get_pg_query_detail", "pg_statement_stats")]
    public async Task TheRealRowAnswer_OfAReadThatSaysOk_GetsANote_AgainstDevPostgres(string read, string table)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);
        var name = "web-data-start-real-" + read.Replace('_', '-');
        await store.SeedTableAsync(table, -496750, name, store.End.AddDays(-2), store.End.AddDays(-1), ct);
        var data = store.DataSource;
        if (table == "pg_connection_stats")
        {
            /* The totals row every capture writes. With no group rows, the breakdown is the zero-groups answer. */
            await using var totals = data.CreateCommand("UPDATE collect.pg_connection_stats SET is_total = true, total_connections = 3, groups_total = 0 WHERE server_id = -496750");
            await totals.ExecuteNonQueryAsync(ct);
        }

        if (table == "pg_statement_stats")
        {
            /* The statistics read keeps a statement only when it has execution time in the window. */
            await using var spent = data.CreateCommand("UPDATE collect.pg_statement_stats SET queryid = 1, delta_calls = 1, delta_total_exec_time_ms = 5 WHERE server_id = -496750");
            await spent.ExecuteNonQueryAsync(ct);
        }

        var payload = read switch
        {
            "get_pg_connections" => await DarlingMcpPgConnectionTools.GetPgConnections(data, name, 168, cancellationToken: ct),
            "get_pg_connection_trend" => await DarlingMcpPgConnectionTools.GetPgConnectionTrend(data, name, 168, cancellationToken: ct),
            "get_pg_server_trend" => await DarlingMcpPgTrendTools.GetPgServerTrend(data, name, 168, cancellationToken: ct),
            "get_pg_checkpoint_trend" => await DarlingMcpPgTrendTools.GetPgCheckpointTrend(data, name, 168, cancellationToken: ct),
            "get_pg_wait_load_trend" => await DarlingMcpPgTrendTools.GetPgWaitLoadTrend(data, name, 168, cancellationToken: ct),
            _ => await DarlingMcpPgStatementTools.GetPgQueryDetail(data, name, "1", hours_back: 168, cancellationToken: ct),
        };
        Assert.Contains("\"status\":\"ok\"", payload.Replace(" ", "", StringComparison.Ordinal), StringComparison.Ordinal);

        var answered = await WebDataStartNote.AddAsync(data, read, name, 168, null, payload, null, ct);

        var answer = Assert.IsType<JsonObject>(JsonNode.Parse(answered));
        Assert.True(answer["window_truncated"]?.GetValue<bool>(), read + " gives a note");
        Assert.NotNull(answer["data_start_utc"]);
    }

    /// <summary>#13022: the wait trends are served from the engine's counters on Aurora and from the sampler elsewhere, and the note
    /// names the start of the table that answered. Only that table holds rows here, so a probe of the other one finds no start.</summary>
    [Theory]
    [InlineData(MonitoredEngineKind.AuroraPostgres, "pg_wait_stats")]
    [InlineData(MonitoredEngineKind.Postgres, "pg_wait_sampling")]
    public async Task AWaitTrend_NamesTheStartOfTheTableThatServedIt_AgainstDevPostgres(string engineKind, string table)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);
        const int id = -496760;
        const string name = "web-data-start-wait-arm";
        var added = store.End.AddDays(-2);
        var firstRow = store.End.AddDays(-1);
        await store.SeedTableAsync(table, id, name, added, firstRow, ct);
        await using (var kind = store.DataSource.CreateCommand("UPDATE collect.servers SET engine_kind = $1 WHERE server_id = $2"))
        {
            kind.Parameters.AddWithValue(engineKind);
            kind.Parameters.AddWithValue(id);
            await kind.ExecuteNonQueryAsync(ct);
        }

        foreach (var read in new[] { "get_pg_wait_trend", "get_pg_wait_load_trend" })
        {
            var answer = JsonNode.Parse(await WebDataStartNote.AddAsync(store.DataSource, read, name, 168, null, RowsOf(read), null, ct))!.AsObject();
            Assert.True(answer["window_truncated"]?.GetValue<bool>(), read + " gives a note on " + engineKind);
            Assert.InRange(ParseUtc(answer["effective_start"]), added.AddSeconds(-1), firstRow.AddSeconds(1));
        }
    }

    private static readonly string[] PostgresReads =
        [.. WebDataStartNote.TableByRead.Keys.Where(k => k.StartsWith("get_pg_", StringComparison.Ordinal) && !WebDataStartNote.EventTimeByRead.ContainsKey(k)).OrderBy(k => k, StringComparer.Ordinal)];

    /// <summary>Each PostgreSQL read (the configuration changes, the window aggregates, the trend grids, Captured Plans and the vacuum, horizon, slot and write tiles among them, #4966), over its own table, for a server added two days ago whose rows
    /// start a day back: the data starts inside the 7-day range, so the note is there and names a start between the
    /// server's first collection and its first row. Which of the two a table reports depends on whether the schedule
    /// gives it a purge edge (the first collection) or not (the oldest row it holds), so the test holds the bounds the
    /// two rules share.</summary>
    [Fact]
    public async Task EachPostgresRead_WhoseRowsStartInsideTheRange_GetsANoteNamingWhereItsDataStarts_AgainstDevPostgres()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);
        Assert.NotEmpty(PostgresReads);

        for (var i = 0; i < PostgresReads.Length; i++)
        {
            var read = PostgresReads[i];
            var name = "web-data-start-" + read.Replace('_', '-');
            var added = store.End.AddDays(-2);
            var firstRow = store.End.AddDays(-1);
            /* The sparse reads are probed on their collector's runs, so their server logs them from the first collection. */
            await store.SeedTableAsync(
                WebDataStartNote.TableByRead[read], -496610 - i, name, added, firstRow, ct,
                runsCollector: WebDataStartNote.CollectorRunsByRead.GetValueOrDefault(read));

            var answered = await WebDataStartNote.AddAsync(store.DataSource, read, name, 168, null, RowsOf(read), null, ct);

            var answer = Assert.IsType<JsonObject>(JsonNode.Parse(answered));
            Assert.True(answer["window_truncated"]?.GetValue<bool>(), read + " gives a note");
            var start = ParseUtc(answer["effective_start"]);
            Assert.True(start >= added.AddSeconds(-1) && start <= firstRow.AddSeconds(1), read + " names a start between the server's first collection and its first row, got " + start.ToString("o", CultureInfo.InvariantCulture));
            Assert.StartsWith("partial window: this panel's data starts at " + start.ToString("yyyy-MM-dd HH:mm", CultureInfo.InvariantCulture) + " UTC", answer["truncation_note"]!.GetValue<string>(), StringComparison.Ordinal);
        }
    }

    /// <summary>The same reads for a server collected for a month whose rows reach back past the 7-day window's
    /// start (eight days): the store covered the range, so there is no note, over 7 days and over 3. (A quiet start,
    /// rows that begin late in a covered range, is the Waiting Tasks test above: a table the schedule gives no purge
    /// edge reports the oldest row it holds, so for those rows that begin late are a late start.)</summary>
    [Fact]
    public async Task EachPostgresRead_WhoseRowsReachBackPastTheRange_GetsNoNote_AgainstDevPostgres()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);

        for (var i = 0; i < PostgresReads.Length; i++)
        {
            var read = PostgresReads[i];
            var rows = RowsOf(read);
            var name = "web-data-start-covered-" + read.Replace('_', '-');
            await store.SeedTableAsync(
                WebDataStartNote.TableByRead[read], -496620 - i, name, store.End.AddDays(-30), firstRow: store.End.AddDays(-8), ct,
                runsCollector: read == "get_pg_plans" ? "pg_plan_capture" : WebDataStartNote.CollectorRunsByRead.GetValueOrDefault(read));

            AssertHeld(rows, await WebDataStartNote.AddAsync(store.DataSource, read, name, KeptWeek(read), null, rows, null, ct));
            AssertHeld(rows, await WebDataStartNote.AddAsync(store.DataSource, read, name, 72, null, rows, null, ct));
        }
    }

    /// <summary>The sparse reads store a row only when something exists,
    /// so their first row says nothing about when collection began. Each is probed on its collector's own logged runs.</summary>
    private static readonly (string Read, string Table, string Collector)[] SparseReads =
    [
        ("get_pg_blocking", "pg_blocking_edges", "pg_blocking"),
        ("get_pg_session_states", "pg_session_states", "pg_session_states"),
        ("get_pg_replication_stats", "pg_replication_stats", "pg_replication_stats"),
        ("get_pg_xmin_horizon", "pg_xmin_horizon", "pg_xmin_horizon"),
        ("get_pg_autovacuum_health", "pg_autovacuum_stats", "pg_autovacuum_stats"),
        ("get_pg_replication_slots", "pg_replication_slot_stats", "pg_replication_slots"),
        ("get_pg_cron_jobs", "pg_cron_job_runs", "pg_cron_job_runs"),
        ("get_pg_progress", "pg_progress", "pg_progress"),
        ("get_pg_subscriptions", "pg_subscription_stats", "pg_subscription_stats"),
    ];

    /// <summary>A server registered 30 days ago whose collector ran all week and stored ONE row a day back (the first blocking chain,
    /// the first long transaction, the first connected replica, the first horizon holder, the first table behind on vacuum, the first
    /// slot): the 7-day range was covered, so there is no note. Reading the
    /// oldest row instead would name yesterday as where the data starts.</summary>
    [Fact]
    public async Task ASparseRead_OnAnOldServer_WhoseFirstRowIsADayBack_GetsNoNote_AgainstDevPostgres()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);

        for (var i = 0; i < SparseReads.Length; i++)
        {
            var (read, table, collector) = SparseReads[i];
            var name = "web-data-start-sparse-old-" + read.Replace('_', '-');
            var oneDayBack = store.End.AddDays(-1);
            await store.SeedTableAsync(table, -496640 - i, name, store.End.AddDays(-30), oneDayBack, ct, runsCollector: collector, lastRow: oneDayBack);

            AssertHeld(StandInRows, await WebDataStartNote.AddAsync(store.DataSource, read, name, KeptWeek(read), null, StandInRows, null, ct));
        }
    }

    /// <summary>The other side: a server registered two days ago, its collector running since, has a 7-day range it cannot cover.</summary>
    [Fact]
    public async Task ASparseRead_OnAServerRegisteredTwoDaysAgo_GetsANote_AgainstDevPostgres()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);

        for (var i = 0; i < SparseReads.Length; i++)
        {
            var (read, table, collector) = SparseReads[i];
            var name = "web-data-start-sparse-new-" + read.Replace('_', '-');
            var added = store.End.AddDays(-2);
            var oneDayBack = store.End.AddDays(-1);
            await store.SeedTableAsync(table, -496650 - i, name, added, oneDayBack, ct, runsCollector: collector, lastRow: oneDayBack);

            var answer = Assert.IsType<JsonObject>(JsonNode.Parse(await WebDataStartNote.AddAsync(store.DataSource, read, name, 168, null, StandInRows, null, ct)));
            Assert.True(answer["window_truncated"]?.GetValue<bool>(), read + " gives a note");
            var start = ParseUtc(answer["effective_start"]);
            Assert.True(start >= added.AddSeconds(-1) && start <= added.AddHours(1), read + " names the first collection, not its first row, got " + start.ToString("o", CultureInfo.InvariantCulture));
        }
    }

    /// <summary>#12836: a server registered months before the read's first row, another collector logging since. That is a collector an
    /// upgrade added, and a table whose older rows are purged, so the sentence must not say collection had not started.</summary>
    [Theory]
    [InlineData("get_pg_connection_trend", "pg_connection_stats", null, true)]
    [InlineData("get_pg_connections", "pg_connection_stats", null, true)]
    [InlineData("get_pg_progress", "pg_progress", "pg_progress", false)]
    [InlineData("get_pg_autovacuum_workers", "pg_autovacuum_workers", null, false)]
    [InlineData("get_pg_disk_usage", "pg_disk_usage", "pg_disk_usage", false)]
    public async Task AWindowThatEndsBeforeTheData_SaysWhereTheDataStarts_AgainstDevPostgres(
        string read, string table, string? collector, bool notedWhenPartlyCovered)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);
        const string unavailable = "{\"status\":\"unavailable\",\"message\":\"x\"}";
        var started = store.End.AddDays(-1);
        var name = "web-data-start-later-" + read.Replace('_', '-');
        await store.SeedTableAsync(table, -496700, name, started, started, ct, runsCollector: collector);
        await store.AgeServerAsync(-496700, name, store.End.AddDays(-150), store.End.AddDays(-10), ct);
        var before = WebDataStartNote.FormatWindowEnd(store.End.AddDays(-3));

        var answer = Assert.IsType<JsonObject>(JsonNode.Parse(await WebDataStartNote.AddAsync(store.DataSource, read, name, 24, before, unavailable, null, ct)));
        var message = answer["message"]!.GetValue<string>();
        Assert.NotEqual("x", message);
        Assert.DoesNotContain("had not started", message, StringComparison.OrdinalIgnoreCase);
        Assert.True(ParseUtc(answer["hints"]!["effective_start"]) >= started.AddSeconds(-1), read + " names where its data starts");

        /* A window the data reaches keeps the read's own sentence. */
        Assert.Same(unavailable, await WebDataStartNote.AddAsync(store.DataSource, read, name, 24, null, unavailable, null, ct));

        /* A partly covered one keeps the data-start note of a read whose unavailable answer means it found nothing. */
        var partly = await WebDataStartNote.AddAsync(store.DataSource, read, name, 96, null, unavailable, null, ct);
        Assert.Equal(notedWhenPartlyCovered, JsonNode.Parse(partly)!["window_truncated"]?.GetValue<bool>() == true);
    }

    /// <summary>#13185: after the server was added and before the panel's first row, the answer names that row's time; a range between rows keeps the read's own answer.</summary>
    [Theory]
    [InlineData("get_memory_grants", "memory_grant_stats", "memory_grant_stats", "unavailable")]
    [InlineData("get_pg_database_stats", "pg_database_stats", "pg_database_stats", "unavailable")]
    [InlineData("get_memory_trend", "memory_stats", "memory_stats", "unavailable")]
    [InlineData("get_memory_trend", "memory_stats", "memory_stats", "empty")]
    [InlineData("get_file_io_trend", "file_io_stats", "file_io_stats", "unavailable")]
    [InlineData("get_file_io_trend", "file_io_stats", "file_io_stats", "empty")]
    [InlineData("get_lock_wait_trend", "wait_stats", "wait_stats", "unavailable")]
    [InlineData("get_lock_wait_trend", "wait_stats", "wait_stats", "empty")]
    [InlineData("get_wait_trend", "wait_stats", "wait_stats", "unavailable")]
    [InlineData("get_wait_trend", "wait_stats", "wait_stats", "empty")]
    [InlineData("get_perfmon_trend", "perfmon_stats", "perfmon_stats", "unavailable")]
    [InlineData("get_tempdb_trend", "tempdb_stats", "tempdb_stats", "unavailable")]
    public async Task ARangeAfterTheServerWasAdded_IsMeasuredAgainstThePanelsFirstRow_AgainstDevPostgres(string read, string table, string collector, string status)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);
        var own = "{\"status\":\"" + status + "\",\"message\":\"x\"}";
        var name = "web-range-first-row-" + read.Replace('_', '-');
        var started = store.End.AddDays(-10);
        await store.SeedTableAsync(table, -496720, name, started, started, ct, runsCollector: collector);
        /* Another collector's runs show the server was watched since it was added; pg_database_stats is that collector, so its own start stands. */
        var others = table == "pg_database_stats" ? started : store.End.AddDays(-30);
        await store.AgeServerAsync(-496720, name, store.End.AddDays(-30), others, ct);
        await store.CutAsync(table, -496720, store.End.AddDays(-5), store.End.AddDays(-2), ct);

        using var scope = ReadScope.Open(null);
        Assert.Null((await DarlingServerResolver.ResolveOrErrorAsync(store.DataSource, name, ct)).error);
        var added = scope.Scope.ServerAddedUtc;

        async Task<string> Ask(int daysBack) => await WebDataStartNote.AddAsync(
            store.DataSource, read, name, 24, WebDataStartNote.FormatWindowEnd(store.End.AddDays(-daysBack)), own, null, ct, added);

        var early = JsonNode.Parse(await Ask(15))!["hints"]!;
        Assert.InRange(ParseUtc(early["effective_start"]), started.AddSeconds(-1), started.AddHours(1));
        Assert.StartsWith("This panel's data starts at ", early["range_line"]!.GetValue<string>(), StringComparison.Ordinal);

        Assert.StartsWith("This server was added on ", JsonNode.Parse(await Ask(40))!["hints"]!["range_line"]!.GetValue<string>(), StringComparison.Ordinal);
        Assert.Equal(store.End.AddDays(-30), added);

        /* The gap asks the registry and the table once each, and never the run log. */
        var sent = new ConcurrentQueue<string>();
        using (store.Record(sent))
        {
            Assert.DoesNotContain("range_line", await Ask(3), StringComparison.Ordinal);
        }

        Assert.Single(sent, sql => sql.Contains("." + table + " ", StringComparison.Ordinal));
        Assert.Equal(sent.Distinct(StringComparer.Ordinal).Count(), sent.Count);
        Assert.DoesNotContain(sent, sql => sql.Contains("collection_log", StringComparison.Ordinal));
    }

    /// <summary>#13185: a collector that only failed since the range, with nothing stored, has no data start to name.</summary>
    [Theory]
    [InlineData("get_memory_grants", "memory_grant_stats", "memory_grant_stats", "unavailable")]
    [InlineData("get_memory_trend", "memory_stats", "memory_stats", "empty")]
    [InlineData("get_pg_disk_usage", "pg_disk_usage", "pg_disk_usage", "unavailable")]
    [InlineData("get_pg_blocking", "pg_blocking_edges", "pg_blocking", "empty")]
    public async Task OnlyFailedRunsAfterTheRange_NameNoDataStart_AgainstDevPostgres(string read, string table, string collector, string status)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);
        var own = "{\"status\":\"" + status + "\",\"message\":\"x\"}";
        var name = "web-range-failed-runs-" + read.Replace('_', '-');
        var failing = store.End.AddDays(-2);
        await store.SeedTableAsync(table, -496722, name, failing, store.End.AddDays(1), ct, runsCollector: collector);
        await using (var fail = store.DataSource.CreateCommand("UPDATE collect.collection_log SET status = 'ERROR' WHERE server_id = -496722"))
        {
            await fail.ExecuteNonQueryAsync(ct);
        }

        await store.AgeServerAsync(-496722, name, store.End.AddDays(-30), store.End.AddDays(-30), ct);

        Assert.Same(own, await WebDataStartNote.AddAsync(
            store.DataSource, read, name, 24, WebDataStartNote.FormatWindowEnd(store.End.AddDays(-4)), own, null, ct));
    }

    /// <summary>#13185: a table that gets a row only when something happens: its first row after an outage is not where the data starts, because good runs before the outage found nothing.</summary>
    [Theory]
    [InlineData("get_deadlocks", "deadlocks")]
    [InlineData("get_waiting_tasks", "waiting_tasks")]
    [InlineData("get_long_query_completions", "long_query_completions")]
    [InlineData("get_health_parser_severe_errors", "system_health_events")]
    [InlineData("get_plan_corrections", "plan_correction")]
    [InlineData("get_pg_log_events", "pg_log_events")]
    [InlineData("get_pg_lock_stats", "pg_lock_stats")]
    [InlineData("get_pg_plans", "pg_plan_capture")]
    [InlineData("get_pg_wait_sampling", "pg_wait_sampling")]
    [InlineData("get_pg_wait_trend", "pg_wait_sampling")]
    [InlineData("get_pg_column_stats", "pg_column_stats")]
    public async Task ARangeInAnOutage_BeforeTheFirstEvent_KeepsTheReadsOwnAnswer_AgainstDevPostgres(string read, string table)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);
        const string own = "{\"status\":\"unavailable\",\"message\":\"x\",\"hints\":{\"server_offline\":\"y\"}}";
        var name = "web-range-first-event-" + read.Replace('_', '-');
        var added = store.End.AddDays(-20);
        var collector = CollectorCatalog.All.First(c => c.TargetTable == table).Name;
        await store.SeedTableAsync(table, -496724, name, added, store.End.AddDays(-1), ct, runsCollector: collector);
        await store.CutAsync(table, -496724, store.End.AddDays(-5), store.End.AddDays(-2), ct);

        Assert.Same(own, await WebDataStartNote.AddAsync(
            store.DataSource, read, name, 24, WebDataStartNote.FormatWindowEnd(store.End.AddDays(-3)), own, null, ct));
    }

    /// <summary>#13245: what each panel shows for a range with nothing in it, from the real read to the drawn line: before the server was added,
    /// before the first run, in an outage, and in a range where the collector failed.</summary>
    [Theory]
    [InlineData("get_pg_top_functions", "pg_function_stats", "This panel's data starts at ")]
    [InlineData("get_pg_sequence_capacity", "pg_sequence_capacity", "This panel's data starts at ")]
    [InlineData("get_pg_wraparound_tables", "pg_wraparound_tables", "This panel's data starts at ")]
    [InlineData("get_pg_wait_sampling", "pg_wait_sampling", " collector did not run in this range")]
    [InlineData("get_pg_write_stats", "pg_write_stats", "This panel's data starts at ")]
    public async Task AnEmptyPostgresPanel_SaysWhyItsRangeIsEmpty_AgainstDevPostgres(string read, string collector, string beforeFirst)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);
        const int id = -496726;
        var name = "web-empty-reason-" + read.Replace('_', '-');
        var started = store.End.AddDays(-10);
        await store.SeedTableAsync(collector, id, name, started, started, ct, runsCollector: collector);
        await store.AgeServerAsync(id, name, store.End.AddDays(-30), started, ct);
        await store.CutAsync(collector, id, store.End.AddDays(-6), store.End.AddDays(-2), ct);
        await store.SetPostgresAsync(id, ct);

        var replies = new JsonObject
        {
            ["added"] = await store.AskWebAsync(read, name, 24, store.End.AddDays(-40), ct),
            ["first"] = await store.AskWebAsync(read, name, 24, store.End.AddDays(-15), ct),
            ["outage"] = await store.AskWebAsync(read, name, 24, store.End.AddDays(-3), ct),
        };
        await store.LogRunAsync(id, name, collector, store.End.AddDays(-3).AddHours(-2), "ERROR", null, ct);
        replies["failed"] = await store.AskWebAsync(read, name, 24, store.End.AddDays(-3), ct);
        var shown = DrawEmptyPanels(replies);

        Assert.StartsWith("This server was added on ", shown["added"], StringComparison.Ordinal);
        Assert.Contains(beforeFirst, shown["first"], StringComparison.Ordinal);
        Assert.Contains(" collector did not run in this range", shown["outage"], StringComparison.Ordinal);
        Assert.All(new[] { "added", "first", "outage" }, state => Assert.DoesNotContain("Collectors panel", shown[state], StringComparison.Ordinal));
        Assert.Contains("Collectors panel", shown["failed"], StringComparison.Ordinal);
    }

    /// <summary>#13245: a range between two runs of a slow collector names the interval of its schedule. A stopped collector and a run
    /// that stored nothing each have their own sentence.</summary>
    [Fact]
    public async Task ARangeOfASlowCollector_NamesItsSchedule_OnlyWhenNoRunWasDue_AgainstDevPostgres()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);
        const string read = "get_pg_sequence_capacity";
        const string collector = "pg_sequence_capacity";
        var replies = new JsonObject();
        async Task Case(string state, int id, double hoursAgo, long? rows, string status = "SUCCESS", int? everyMinutes = null, bool on = true, string askedRead = read, string ofCollector = collector)
        {
            var name = "web-empty-schedule-" + state;
            await store.AgeServerAsync(id, name, store.End.AddDays(-30), store.End.AddDays(-1), ct, register: true);
            await store.SetPostgresAsync(id, ct);
            await store.LogRunAsync(id, name, ofCollector, store.End.AddHours(-hoursAgo), status, rows, ct);
            if (everyMinutes is { } minutes)
            {
                await using var schedule = store.DataSource.CreateCommand(
                    "INSERT INTO config.config_collector_schedules (server_id, collector_name, frequency_minutes, enabled) VALUES ($1, $2, $3, $4)");
                schedule.Parameters.AddWithValue(id);
                schedule.Parameters.AddWithValue(collector);
                schedule.Parameters.AddWithValue(minutes);
                schedule.Parameters.AddWithValue(on);
                await schedule.ExecuteNonQueryAsync(ct);
            }

            replies[state] = await store.AskWebAsync(askedRead, name, 1, null, ct);
        }

        await Case("daily", -496731, 5, 4);
        await Case("six-hourly", -496732, 5, 4, everyMinutes: 360);
        await Case("stopped", -496733, 40, 4);
        await Case("no-sequence", -496734, 0.5, 0);
        await Case("off", -496735, 5, 4, everyMinutes: 1440, on: false);
        await Case("stopped-sampler", -496737, 40, 4, askedRead: "get_pg_wait_sampling", ofCollector: "pg_wait_sampling");
        await Case("failed", -496736, 0.5, null, "ERROR");
        var shown = DrawEmptyPanels(replies);

        Assert.Equal("Collected once a day, and no run falls in this range.", shown["daily"]);
        Assert.Equal("Collected every 6 hours, and no run falls in this range.", shown["six-hourly"]);
        /* The range ends now, so a collector that does not run is one to look into. */
        Assert.All(new[] { "stopped", "off", "stopped-sampler" }, state => Assert.EndsWith(
            " collector did not run in this range, so nothing was watched. Check the Collectors panel.", shown[state], StringComparison.Ordinal));
        Assert.Contains("ran in this range and stored no rows", shown["no-sequence"], StringComparison.Ordinal);
        Assert.Contains("Collectors panel", shown["failed"], StringComparison.Ordinal);
    }

    /// <summary>#13245: the run log is shorter than the sequence history. Sequences that were read and are all far from full keep that answer when
    /// no run of the range is logged any more.</summary>
    [Fact]
    public async Task SequencesFarFromFull_KeepTheirAnswer_WhenTheRunsOfTheRangeAreGone_AgainstDevPostgres()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);
        const int id = -496738;
        const string name = "web-empty-sequences-far-from-full";
        await store.SeedTableAsync("pg_sequence_capacity", id, name, store.End.AddDays(-80), store.End.AddDays(-70), ct, lastRow: store.End.AddDays(-69));
        await store.SetPostgresAsync(id, ct);
        await using (var values = store.DataSource.CreateCommand(@"
UPDATE collect.pg_sequence_capacity
SET database_name = 'WebDb', schema_name = 'public', sequence_name = 's', data_type = 'bigint',
    last_value = 1, min_value = 1, max_value = 1000, increment_by = 1, cycle = false, readable = true
WHERE server_id = $1"))
        {
            values.Parameters.AddWithValue(id);
            await values.ExecuteNonQueryAsync(ct);
        }

        var reply = await store.AskWebAsync("get_pg_sequence_capacity", name, 24, store.End.AddDays(-69), ct);

        Assert.Equal("empty", reply["status"]!.GetValue<string>());
        Assert.Contains("none is at or above 10 percent used", DrawEmptyPanels(new JsonObject { ["read"] = reply })["read"], StringComparison.Ordinal);
    }

    /// <summary>The visible line of the panel that the page's scripts draw for each reply (web-empty-reason-harness.mjs).</summary>
    private static Dictionary<string, string> DrawEmptyPanels(JsonObject replies)
    {
        var file = System.IO.Path.GetTempFileName();
        try
        {
            System.IO.File.WriteAllText(file, replies.ToJsonString());
            var start = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
            start.ArgumentList.Add(RepoFile.PathTo("Darling", "Darling.Tests", "web-empty-reason-harness.mjs"));
            start.ArgumentList.Add(RepoFile.PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js"));
            start.ArgumentList.Add(file);
            Process process;
            try
            {
                process = Process.Start(start)!;
            }
            catch (System.ComponentModel.Win32Exception)
            {
                Assert.Skip("Node is not installed, so the shipped panel script cannot be run.");
                throw;
            }

            using (process)
            {
                var error = process.StandardError.ReadToEndAsync();
                var output = process.StandardOutput.ReadToEnd();
                process.WaitForExit();
                Assert.True(process.ExitCode == 0, "the empty-reason harness failed: " + error.Result);
                return System.Text.Json.JsonSerializer.Deserialize<Dictionary<string, string>>(output)!;
            }
        }
        finally
        {
            System.IO.File.Delete(file);
        }
    }

    /// <summary>#13185: an Aurora wait trend is measured against the engine's counters: a gap in them keeps the read's own answer though the
    /// sampler starts later, and a range before them names their first row.</summary>
    [Theory]
    [InlineData("get_pg_wait_trend")]
    [InlineData("get_pg_wait_load_trend")]
    public async Task AnAuroraWaitTrend_IsMeasuredAgainstTheEnginesCounters_AgainstDevPostgres(string read)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);
        const string own = "{\"status\":\"unavailable\",\"message\":\"x\"}";
        const int id = -496723;
        const string name = "web-range-aurora-waits";
        var counters = store.End.AddDays(-20);
        await store.SeedTableAsync("pg_wait_stats", id, name, counters, counters, ct, runsCollector: "pg_wait_stats");
        await store.SeedTableAsync("pg_wait_sampling", id, name, counters, store.End.AddDays(-5), ct);
        await store.AgeServerAsync(id, name, store.End.AddDays(-30), store.End.AddDays(-30), ct);
        await store.CutAsync("pg_wait_stats", id, store.End.AddDays(-12), store.End.AddDays(-8), ct);
        await using (var kind = store.DataSource.CreateCommand("UPDATE collect.servers SET engine_kind = $1 WHERE server_id = $2"))
        {
            kind.Parameters.AddWithValue(MonitoredEngineKind.AuroraPostgres);
            kind.Parameters.AddWithValue(id);
            await kind.ExecuteNonQueryAsync(ct);
        }

        async Task<string> Ask(int daysBack) => await WebDataStartNote.AddAsync(
            store.DataSource, read, name, 24, WebDataStartNote.FormatWindowEnd(store.End.AddDays(-daysBack)), own, null, ct);

        Assert.Same(own, await Ask(10));
        Assert.InRange(ParseUtc(JsonNode.Parse(await Ask(25))!["hints"]!["effective_start"]), counters.AddSeconds(-1), counters.AddSeconds(1));
    }

    /// <summary>#12836: data on both sides of the window is a gap in the collector's history, so the read's own sentence stands.</summary>
    [Theory]
    [InlineData("get_pg_connection_trend", "pg_connection_stats", "pg_connection_stats", "unavailable")]
    [InlineData("get_pg_connections", "pg_connection_stats", "pg_connection_stats", "unavailable")]
    [InlineData("get_pg_progress", "pg_progress", "pg_progress", "unavailable")]
    [InlineData("get_pg_autovacuum_workers", "pg_autovacuum_workers", "pg_autovacuum_workers", "unavailable")]
    [InlineData("get_pg_disk_usage", "pg_disk_usage", "pg_disk_usage", "unavailable")]
    [InlineData("get_pg_replication_stats", "pg_replication_stats", "pg_replication_stats", "empty")]
    [InlineData("get_pg_autovacuum_health", "pg_autovacuum_stats", "pg_autovacuum_stats", "empty")]
    [InlineData("get_pg_replication_slots", "pg_replication_slot_stats", "pg_replication_slots", "empty")]
    [InlineData("get_pg_subscriptions", "pg_subscription_stats", "pg_subscription_stats", "empty")]
    [InlineData("get_pg_cron_jobs", "pg_cron_job_runs", "pg_cron_job_runs", "empty")]
    public async Task AWindowInAGapOfTheCollector_KeepsTheReadsOwnSentence_AgainstDevPostgres(string read, string table, string collector, string status)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);
        var answer = "{\"status\":\"" + status + "\",\"message\":\"x\"}";
        var name = "web-data-start-gap-" + read.Replace('_', '-');
        var added = store.End.AddDays(-20);
        await store.SeedTableAsync(table, -496710, name, added, added, ct, runsCollector: collector);
        await store.AgeServerAsync(-496710, name, added, added, ct);
        await store.CutAsync(table, -496710, store.End.AddDays(-5), store.End.AddDays(-2), ct);

        var inside = WebDataStartNote.FormatWindowEnd(store.End.AddDays(-3));
        Assert.Same(answer, await WebDataStartNote.AddAsync(store.DataSource, read, name, 24, inside, answer, null, ct));
    }

    /// <summary>#12836: Operation Progress keeps its rows for days and the log keeps the runs for weeks, so "nothing was running" over purged rows says where the data starts.</summary>
    [Fact]
    public async Task AnEmptyProgressWindow_BeforeTheRowsTheStoreKeeps_SaysWhereTheDataStarts_AgainstDevPostgres()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);
        const string empty = "{\"status\":\"empty\",\"message\":\"x\"}";
        const string name = "web-data-start-progress-purged";
        await store.SeedTableAsync("pg_progress", -496711, name, store.End.AddDays(-30), store.End.AddDays(-6), ct, runsCollector: "pg_progress");

        var purged = WebDataStartNote.FormatWindowEnd(store.End.AddDays(-10));
        var answer = Assert.IsType<JsonObject>(JsonNode.Parse(await WebDataStartNote.AddAsync(store.DataSource, "get_pg_progress", name, 24, purged, empty, null, ct)));
        Assert.NotEqual("x", answer["message"]!.GetValue<string>());
        Assert.InRange(ParseUtc(answer["hints"]!["effective_start"]), store.End.AddDays(-9), store.End.AddDays(-5));

        var kept = WebDataStartNote.FormatWindowEnd(store.End.AddDays(-1));
        Assert.Same(empty, await WebDataStartNote.AddAsync(store.DataSource, "get_pg_progress", name, 24, kept, empty, null, ct));
    }

    /// <summary>#12836: a window between two operations is quiet, not uncollected: the logged runs show the collector looked.</summary>
    [Fact]
    public async Task AQuietProgressWindow_BetweenTwoOperations_KeepsTheReadsOwnSentence_AgainstDevPostgres()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);
        const string empty = "{\"status\":\"empty\",\"message\":\"x\"}";
        const string name = "web-data-start-progress-quiet";
        var added = store.End.AddDays(-20);
        var first = store.End.AddDays(-4);
        var second = store.End.AddHours(-20);
        await store.SeedTableAsync("pg_progress", -496712, name, added, second, ct, runsCollector: "pg_progress", lastRow: second);

        var between = WebDataStartNote.FormatWindowEnd(store.End.AddDays(-2));
        Assert.Same(empty, await WebDataStartNote.AddAsync(store.DataSource, "get_pg_progress", name, 24, between, empty, null, ct));

        await store.SeedTableAsync("pg_progress", -496712, name, added, first, ct, lastRow: first);
        Assert.Same(empty, await WebDataStartNote.AddAsync(store.DataSource, "get_pg_progress", name, 24, between, empty, null, ct));
    }

    /// <summary>Each event read: table, the column that holds the event's own time, and the tool's rows key.</summary>
    private static readonly (string Read, string Table, string EventColumn)[] EventReads =
    [
        ("get_blocked_process_xml", "blocked_process_reports", "event_time"),
        ("get_long_query_completions", "long_query_completions", "event_time"),
        ("get_memory_pressure_events", "memory_pressure_events", "sample_time"),
        ("get_default_trace_events", "default_trace_events", "event_time"),

        /* PostgreSQL event logs, Blocking and Deadlocks (#4966). */
        ("get_pg_deadlocks", "pg_deadlocks", "occurred_at"),
        ("get_pg_deadlock_detail", "pg_deadlocks", "occurred_at"),
        ("get_pg_log_events", "pg_log_events", "occurred_at"),
        ("get_blocking", "blocked_process_reports", "event_time"),
        ("get_deadlocks", "deadlocks", "deadlock_time"),
        ("get_deadlock_detail", "deadlocks", "deadlock_time"),
    ];

    /// <summary>#12880: the collector logged runs for longer than the table keeps rows, so a run before the purge edge says nothing
    /// about them: a window that crosses the edge gets a note, one before it names the start, and a covered quiet one is plain.</summary>
    [Theory]
    [InlineData("get_pg_blocking", "pg_blocking_edges", "pg_blocking", 30)]
    [InlineData("get_pg_session_states", "pg_session_states", "pg_session_states", 30)]
    [InlineData("get_pg_replication_stats", "pg_replication_stats", "pg_replication_stats", 30)]
    [InlineData("get_pg_xmin_horizon", "pg_xmin_horizon", "pg_xmin_horizon", 30)]
    [InlineData("get_pg_cron_jobs", "pg_cron_job_runs", "pg_cron_job_runs", 30)]
    [InlineData("get_pg_progress", "pg_progress", "pg_progress", 7)]
    public async Task ASparseRead_PastTheRowsItsTableKeeps_SaysWhereTheDataStarts_AgainstDevPostgres(
        string read, string table, string collector, int keptDays)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);
        const string empty = "{\"status\":\"empty\",\"message\":\"x\"}";
        var name = "web-data-start-purged-" + read.Replace('_', '-');
        var recent = store.End.AddHours(-1);
        await store.SeedTableAsync(table, -496720, name, store.End.AddDays(-55), recent, ct, runsCollector: collector, lastRow: recent);
        var edge = store.End.AddDays(-keptDays);

        var across = WebDataStartNote.FormatWindowEnd(edge.AddDays(2));
        var partly = Assert.IsType<JsonObject>(JsonNode.Parse(await WebDataStartNote.AddAsync(store.DataSource, read, name, 168, across, StandInRows, null, ct)));
        Assert.True(partly["window_truncated"]?.GetValue<bool>(), read + " gives a note");
        Assert.InRange(ParseUtc(partly["effective_start"]), edge.AddHours(-1), edge.AddHours(1));

        var before = WebDataStartNote.FormatWindowEnd(edge.AddDays(-5));
        var gone = Assert.IsType<JsonObject>(JsonNode.Parse(await WebDataStartNote.AddAsync(store.DataSource, read, name, 24, before, empty, null, ct)));
        Assert.NotEqual("x", gone["message"]!.GetValue<string>());
        Assert.InRange(ParseUtc(gone["hints"]!["effective_start"]), edge.AddHours(-1), edge.AddHours(1));

        var covered = WebDataStartNote.FormatWindowEnd(store.End.AddDays(-1));
        Assert.Same(empty, await WebDataStartNote.AddAsync(store.DataSource, read, name, 72, covered, empty, null, ct));
        AssertHeld(StandInRows, await WebDataStartNote.AddAsync(store.DataSource, read, name, 72, null, StandInRows, null, ct));

        /* A whole chunk outlives the edge until the purge takes it, and its rows are still on screen. */
        var keptName = name + "-kept";
        var kept = edge.AddHours(-20);
        await store.SeedTableAsync(table, -496721, keptName, store.End.AddDays(-55), kept, ct, runsCollector: collector, lastRow: kept);
        var shown = Assert.IsType<JsonObject>(JsonNode.Parse(await WebDataStartNote.AddAsync(store.DataSource, read, keptName, 168, across, StandInRows, null, ct)));
        Assert.True(shown["window_truncated"]?.GetValue<bool>(), read + " gives a note over the kept row");
        Assert.True(ParseUtc(shown["effective_start"]) <= kept.AddSeconds(1), read + " names no start after a row it shows");

        /* A quiet window after that row and before the edge: the row proves the stretch is still stored. */
        var quiet = WebDataStartNote.FormatWindowEnd(edge.AddHours(-10));
        Assert.Same(empty, await WebDataStartNote.AddAsync(store.DataSource, read, keptName, 5, quiet, empty, null, ct));
    }

    /// <summary>#12880: these tables keep rows for longer than the log keeps runs, so the log's edge must not be named as where
    /// their data starts.</summary>
    [Theory]
    [InlineData("get_pg_autovacuum_health", "pg_autovacuum_stats", "pg_autovacuum_stats")]
    [InlineData("get_pg_replication_slots", "pg_replication_slot_stats", "pg_replication_slots")]
    [InlineData("get_pg_subscriptions", "pg_subscription_stats", "pg_subscription_stats")]
    public async Task ASparseRead_PastTheLogButWithinItsTable_GetsNoNote_AgainstDevPostgres(string read, string table, string collector)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);
        var name = "web-data-start-past-log-" + read.Replace('_', '-');
        var recent = store.End.AddHours(-1);
        await store.SeedTableAsync(table, -496730, name, store.End.AddDays(-100), recent, ct, runsCollector: collector, lastRow: recent);
        await store.CutAsync(table, -496730, store.End.AddDays(-100), store.End.AddDays(-60), ct);

        var across = WebDataStartNote.FormatWindowEnd(store.End.AddDays(-57));
        AssertHeld(StandInRows, await WebDataStartNote.AddAsync(store.DataSource, read, name, 168, across, StandInRows, null, ct));
    }

    /// <summary>A server added two days ago whose stored events carry times from before it (a first collection stores the
    /// server's event history): over 7 days the note names the earliest event shown, which is earlier than the coverage start
    /// and still after the window's start.</summary>
    [Fact]
    public async Task AnEventRead_WhoseHistoryReachesBeforeCoverage_NamesTheEarliestEvent_AgainstDevPostgres()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);
        var added = store.End.AddDays(-2);

        for (var i = 0; i < EventReads.Length; i++)
        {
            var (read, table, column) = EventReads[i];
            var name = "web-data-start-event-history-" + read.Replace('_', '-');
            await store.SeedTableAsync(table, -496700 - i, name, added, added, ct, eventColumn: column, eventShift: TimeSpan.FromDays(2), extraSet: ExtraSet(table));

            var answer = await store.AskEventReadAsync(read, name, 168, ct);

            Assert.True(answer["window_truncated"]?.GetValue<bool>(), read + " gives a note");
            var start = ParseUtc(answer["effective_start"]);
            var earliestEvent = added.AddDays(-2);
            Assert.True(Math.Abs((start - earliestEvent).TotalSeconds) < 1, read + " names the earliest event, got " + start.ToString("o", CultureInfo.InvariantCulture) + " vs " + earliestEvent.ToString("o", CultureInfo.InvariantCulture) + " " + answer.ToJsonString()[..Math.Min(500, answer.ToJsonString().Length)]);
            Assert.Equal(start.Ticks, ParseUtc(answer["data_start_utc"]).Ticks);
            Assert.StartsWith("partial window:", answer["truncation_note"]!.GetValue<string>(), StringComparison.Ordinal);
        }
    }

    /// <summary>The same server whose events reach the window's start: the page shows the whole range, so there is no note.</summary>
    [Fact]
    public async Task AnEventRead_WhoseHistoryReachesTheWindowsStart_GetsNoNote_AgainstDevPostgres()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);
        var added = store.End.AddDays(-2);

        for (var i = 0; i < EventReads.Length; i++)
        {
            var (read, table, column) = EventReads[i];
            var name = "web-data-start-event-reaches-" + read.Replace('_', '-');
            await store.SeedTableAsync(table, -496710 - i, name, added, added, ct, eventColumn: column, eventShift: TimeSpan.FromDays(5.5), extraSet: ExtraSet(table));

            var answer = await store.AskEventReadAsync(read, name, 168, ct);

            Assert.NotEqual(true, answer["window_truncated"]?.GetValue<bool>());
            Assert.Null(answer["data_start_utc"]);
            Assert.Null(answer["effective_start"]);
            Assert.Null(answer["truncation_note"]);
        }
    }

    /// <summary>Two of the nine system_health reads over one seeded <c>system_health_events</c> table (a server per read, every row the
    /// read's own event type): history reaching back before coverage names the earliest event; history reaching the window's start
    /// gives no note.</summary>
    [Theory]
    [InlineData(-496730, 2.0, true)]
    [InlineData(-496740, 5.5, false)]
    public async Task TheSystemHealthReads_FollowTheEventTimeRule_AgainstDevPostgres(int serverId, double shiftDays, bool expectNote)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);
        var added = store.End.AddDays(-2);

        var reads = new[] { ("get_health_parser_severe_errors", SystemHealthParser.ErrorReportedEvent, "error_reported.xml"), ("get_health_parser_system_health", SystemHealthParser.SpServerDiagnosticsEvent, "sp_server_diagnostics_system.xml") };
        for (var i = 0; i < reads.Length; i++)
        {
            var (read, eventType, fixture) = reads[i];
            var name = "web-data-start-health-" + (expectNote ? "before-" : "reaches-") + i;
            await store.SeedTableAsync("system_health_events", serverId - 100 * (i + 1), name, added, added, ct, eventColumn: "event_time", eventShift: TimeSpan.FromDays(shiftDays));
            await store.GiveHealthRowsTheirXmlAsync(serverId - 100 * (i + 1), eventType, fixture, ct);

            var answer = await store.AskHealthReadAsync(read, name, 168, ct);
            if (!expectNote)
            {
                Assert.NotEqual(true, answer["window_truncated"]?.GetValue<bool>());
                Assert.Null(answer["data_start_utc"]);
                continue;
            }

            Assert.True(answer["window_truncated"]?.GetValue<bool>(), read + " gives a note");
            var earliestEvent = added.AddDays(-2);
            Assert.True(Math.Abs((ParseUtc(answer["effective_start"]) - earliestEvent).TotalSeconds) < 1, read + " names the earliest event");
            Assert.StartsWith("partial window:", answer["truncation_note"]!.GetValue<string>(), StringComparison.Ordinal);
        }
    }

    /// <summary>The composite probe, proved: the XE table starts late inside the window (the page shows only XE rows), while the DMV
    /// snapshots reach back from before the window. The earlier start covers the window, so there is NO note; a probe of the XE table
    /// alone would name the late start and add one.</summary>
    [Fact]
    public async Task GetBlocking_WhenTheDmvSnapshotsCoverTheWindowButTheXeRowsStartLate_GivesNoNote_AgainstDevPostgres()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);
        const string server = "web-data-start-blocking-composite";

        /* DMV: hourly snapshots from 10 days back to the window end, so they cover the 7-day window from before its start. */
        await store.SeedTableAsync("dmv_blocking_snapshots", -496732, server, store.End.AddDays(-10), store.End.AddDays(-10), ct);
        /* XE: starts one day back, late inside the window; these are the rows the page shows. */
        await store.SeedTableAsync("blocked_process_reports", -496732, server, store.End.AddDays(-1), store.End.AddDays(-1), ct, eventColumn: "event_time", extraSet: ExtraSet("blocked_process_reports"));

        var answer = await store.AskEventReadAsync("get_blocking", server, 168, ct);
        Assert.True(answer["events_returned"]?.GetValue<int>() > 0, "the page shows the XE rows");
        Assert.True(answer["window_truncated"] is null, "the DMV snapshots cover the window, so no note: " + answer["truncation_note"]);
        Assert.Null(answer["truncation_note"]);
    }

    /// <summary>Each single-table server still gets the note from its own table's start (does not by itself prove the composite).</summary>
    [Fact]
    public async Task GetBlocking_OnRowsFromOneTableOnly_NamesThatTablesStart_AgainstDevPostgres()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);
        var added = store.End.AddDays(-2);

        await store.SeedTableAsync("dmv_blocking_snapshots", -496730, "web-data-start-blocking-dmv-only", added, added, ct);
        var dmv = await store.AskEventReadAsync("get_blocking", "web-data-start-blocking-dmv-only", 168, ct);
        Assert.True(dmv["window_truncated"]?.GetValue<bool>(), "the DMV-only server gives a note");
        Assert.True(Math.Abs((ParseUtc(dmv["effective_start"]) - added).TotalSeconds) < 1, "names the DMV table's start");

        await store.SeedTableAsync("blocked_process_reports", -496731, "web-data-start-blocking-xe-only", added, added, ct, extraSet: ExtraSet("blocked_process_reports"));
        var xe = await store.AskEventReadAsync("get_blocking", "web-data-start-blocking-xe-only", 168, ct);
        Assert.True(xe["window_truncated"]?.GetValue<bool>(), "the XE-only server gives a note");
        Assert.True(Math.Abs((ParseUtc(xe["effective_start"]) - added).TotalSeconds) < 1, "names the XE table's start");
    }

    /* The Blocked Process Reports read counts only rows that carry a report; the stand-in seed leaves that column null. */
    private static string? ExtraSet(string table) => table switch
    {
        "blocked_process_reports" => "blocked_process_report_xml = '<blocked-process-report/>'",
        "deadlocks" => "deadlock_graph_xml = '<deadlock/>'",
        "pg_deadlocks" => "deadlock_hash = 'x'",
        /* Medium pressure: rows below it read as "no pressure", and that reply names its own watched range (#13021). */
        "memory_pressure_events" => "memory_indicators_process = 2",
        "pg_log_events" => "raw_line_hash = 'x', severity = 'ERROR', family = 'error'",
        _ => null,
    };

    private sealed class Store : IAsyncDisposable
    {
        private readonly ScratchPostgres _scratch;

        private Store(ScratchPostgres scratch, NpgsqlDataSource dataSource, DateTime end)
        {
            _scratch = scratch;
            DataSource = dataSource;
            End = end;
        }

        public NpgsqlDataSource DataSource { get; }

        /// <summary>The minute the seeded history ends at, naive UTC.</summary>
        public DateTime End { get; }

        /// <summary>Collects the text of each statement sent to this store's own database until the result is disposed.</summary>
        public IDisposable Record(ConcurrentQueue<string> sent)
        {
            var database = new NpgsqlConnectionStringBuilder(_scratch.ConnectionString).Database!;
            var listener = new ActivityListener
            {
                ShouldListenTo = source => source.Name == "Npgsql",
                Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
                ActivityStopped = activity =>
                {
                    var values = activity.TagObjects.Select(tag => tag.Value).OfType<string>().ToList();
                    if (values.Contains(database) && values.Find(value => value.Contains("SELECT", StringComparison.OrdinalIgnoreCase)) is { } sql)
                    {
                        sent.Enqueue(sql);
                    }
                },
            };
            ActivitySource.AddActivityListener(listener);
            return listener;
        }

        public static async Task<Store> CreateAsync(CancellationToken ct)
        {
            var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
            Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
                "Set DARLING_TEST_PG to a Postgres connection string to run the live data-start tests.");

            var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
            try
            {
                await using var connection = new NpgsqlConnection(scratch.ConnectionString);
                await connection.OpenAsync(ct);
                await PgMigrations.MigrateAsync(connection, ct);

                var now = DateTime.UtcNow;
                var end = new DateTime(now.Year, now.Month, now.Day, now.Hour, now.Minute, 0, DateTimeKind.Utc);
                return new Store(scratch, NpgsqlDataSource.Create(scratch.ConnectionString), end);
            }
            catch
            {
                await scratch.DisposeAsync();
                throw;
            }
        }

        /// <summary>A server first collected at <paramref name="added"/> whose waiting tasks run from
        /// <paramref name="firstRow"/> to the end, one every <paramref name="stepMinutes"/> minutes; the waiting-task and
        /// latch collectors' runs are logged every 30 minutes from the first collection, whether or not anything
        /// waited.</summary>
        public async Task SeedAsync(int serverId, string serverName, DateTime added, DateTime firstRow, int stepMinutes, CancellationToken ct)
        {
            await using var connection = await DataSource.OpenConnectionAsync(ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, serverId, serverName, ct);

            await using (var update = new NpgsqlCommand("UPDATE collect.servers SET created_date = $2 WHERE server_id = $1", connection))
            {
                update.Parameters.AddWithValue(serverId);
                update.Parameters.AddWithValue(DateTime.SpecifyKind(added, DateTimeKind.Unspecified));
                await update.ExecuteNonQueryAsync(ct);
            }

            await using (var log = new NpgsqlCommand(@"
INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
SELECT row_number() OVER (), $1, $2, c.name, t, 12, 'SUCCESS', 0
FROM generate_series($3::timestamp, $4::timestamp, interval '30 minutes') AS t
CROSS JOIN (VALUES ('waiting_tasks'), ('latch_stats')) AS c(name)", connection))
            {
                log.Parameters.AddWithValue(serverId);
                log.Parameters.AddWithValue(serverName);
                log.Parameters.AddWithValue(DateTime.SpecifyKind(added, DateTimeKind.Unspecified));
                log.Parameters.AddWithValue(DateTime.SpecifyKind(End, DateTimeKind.Unspecified));
                await log.ExecuteNonQueryAsync(ct);
            }

            await using var insert = new NpgsqlCommand(@"
INSERT INTO collect.waiting_tasks (collection_id, collection_time, server_id, server_name, wait_type, wait_duration_ms, database_name)
SELECT row_number() OVER (), t, $1, $2, 'LCK_M_X', 250, 'WebDb'
FROM generate_series($3::timestamp, $4::timestamp, make_interval(mins => $5)) AS t", connection);
            insert.Parameters.AddWithValue(serverId);
            insert.Parameters.AddWithValue(serverName);
            insert.Parameters.AddWithValue(DateTime.SpecifyKind(firstRow, DateTimeKind.Unspecified));
            insert.Parameters.AddWithValue(DateTime.SpecifyKind(End, DateTimeKind.Unspecified));
            insert.Parameters.AddWithValue(stepMinutes);
            await insert.ExecuteNonQueryAsync(ct);
        }

        /// <summary>Registers the seeded server at <paramref name="added"/> and logs another collector's runs from <paramref name="from"/> to the end.</summary>
        public async Task AgeServerAsync(int serverId, string serverName, DateTime added, DateTime from, CancellationToken ct, bool register = false)
        {
            await using var connection = await DataSource.OpenConnectionAsync(ct);
            if (register)
            {
                await DarlingMcpTestData.RegisterServerAsync(connection, serverId, serverName, ct);
            }

            await using (var update = new NpgsqlCommand("UPDATE collect.servers SET created_date = $2 WHERE server_id = $1", connection))
            {
                update.Parameters.AddWithValue(serverId);
                update.Parameters.AddWithValue(DateTime.SpecifyKind(added, DateTimeKind.Unspecified));
                await update.ExecuteNonQueryAsync(ct);
            }

            await using var log = new NpgsqlCommand(@"
INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
SELECT $1::bigint * 1000000 - row_number() OVER (), $1, $2, 'pg_database_stats', t, 12, 'SUCCESS', 0
FROM generate_series($3::timestamp, $4::timestamp, interval '30 minutes') AS t", connection);
            log.Parameters.AddWithValue(serverId);
            log.Parameters.AddWithValue(serverName);
            log.Parameters.AddWithValue(DateTime.SpecifyKind(from, DateTimeKind.Unspecified));
            log.Parameters.AddWithValue(DateTime.SpecifyKind(End, DateTimeKind.Unspecified));
            await log.ExecuteNonQueryAsync(ct);
        }

        /// <summary>Makes the seeded server a stock PostgreSQL target.</summary>
        public async Task SetPostgresAsync(int serverId, CancellationToken ct)
        {
            await using var kind = DataSource.CreateCommand("UPDATE collect.servers SET engine_kind = $1 WHERE server_id = $2");
            kind.Parameters.AddWithValue(MonitoredEngineKind.Postgres);
            kind.Parameters.AddWithValue(serverId);
            await kind.ExecuteNonQueryAsync(ct);
        }

        /// <summary>Logs one run of a collector.</summary>
        public async Task LogRunAsync(int serverId, string serverName, string collector, DateTime at, string status, long? rows, CancellationToken ct)
        {
            await using var log = DataSource.CreateCommand(@"
INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
VALUES ($1::bigint * 2000000, $1, $2, $3, $4, 12, $5, $6::bigint)");
            log.Parameters.AddWithValue(serverId);
            log.Parameters.AddWithValue(serverName);
            log.Parameters.AddWithValue(collector);
            log.Parameters.AddWithValue(DateTime.SpecifyKind(at, DateTimeKind.Unspecified));
            log.Parameters.AddWithValue(status);
            log.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Bigint, Value = (object?)rows ?? DBNull.Value });
            await log.ExecuteNonQueryAsync(ct);
        }

        /// <summary>What the page's request answers: the web dispatch's own read, then the data-start note with the server's registration time.</summary>
        public async Task<JsonNode> AskWebAsync(string read, string server, int hours, DateTime? end, CancellationToken ct, Func<Task>? beforeTheNote = null)
        {
            var asOf = end is { } at ? WebDataStartNote.FormatWindowEnd(at) : null;
            var context = new Microsoft.AspNetCore.Http.DefaultHttpContext { RequestAborted = ct };
            context.Request.QueryString = new Microsoft.AspNetCore.Http.QueryString(
                "?server=" + Uri.EscapeDataString(server) + "&hours=" + hours.ToString(CultureInfo.InvariantCulture) + (asOf is null ? "" : "&as_of=" + Uri.EscapeDataString(asOf)));
            using var scope = ReadScope.Open(null);
            var own = await DarlingWebEndpoints.BuildReadDispatch()[read](context, DataSource, null!);
            if (beforeTheNote is not null)
            {
                await beforeTheNote();
            }

            return JsonNode.Parse(await WebDataStartNote.AddAsync(DataSource, read, server, hours, asOf, own, null, ct, scope.Scope.ServerAddedUtc))!;
        }

        /// <summary>Takes a collector's rows and logged runs away between two instants, as if it was switched off.</summary>
        public async Task CutAsync(string table, int serverId, DateTime from, DateTime to, CancellationToken ct)
        {
            var schema = CollectorCatalog.All.First(c => c.TargetTable == table);
            await using var connection = await DataSource.OpenConnectionAsync(ct);
            foreach (var sql in new[]
            {
                $"DELETE FROM collect.{table} WHERE server_id = $1 AND {schema.PrefixTimeColumnName} BETWEEN $2 AND $3",
                $"DELETE FROM collect.collection_log WHERE server_id = $1 AND collector_name = '{schema.Name}' AND collection_time BETWEEN $2 AND $3",
            })
            {
                await using var delete = new NpgsqlCommand(sql, connection);
                delete.Parameters.AddWithValue(serverId);
                delete.Parameters.AddWithValue(DateTime.SpecifyKind(from, DateTimeKind.Unspecified));
                delete.Parameters.AddWithValue(DateTime.SpecifyKind(to, DateTimeKind.Unspecified));
                await delete.ExecuteNonQueryAsync(ct);
            }
        }

        /// <summary>A server first collected at <paramref name="added"/> with one row an hour in <paramref name="table"/>
        /// from <paramref name="firstRow"/> to the end. Each column the table requires is filled with a stand-in by type:
        /// the note reads only that the server holds a row at a time.</summary>
        public async Task SeedTableAsync(
            string table, int serverId, string serverName, DateTime added, DateTime firstRow, CancellationToken ct,
            string? runsCollector = null, DateTime? lastRow = null, string? eventColumn = null, TimeSpan? eventShift = null, string? extraSet = null)
        {
            await using var connection = await DataSource.OpenConnectionAsync(ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, serverId, serverName, ct);

            await using (var update = new NpgsqlCommand("UPDATE collect.servers SET created_date = $2 WHERE server_id = $1", connection))
            {
                update.Parameters.AddWithValue(serverId);
                update.Parameters.AddWithValue(DateTime.SpecifyKind(added, DateTimeKind.Unspecified));
                await update.ExecuteNonQueryAsync(ct);
            }

            if (runsCollector is not null)
            {
                /* The collector's runs, logged every 30 minutes from the first collection to the end, whether or not a run stored a row. */
                await using var log = new NpgsqlCommand(@"
INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
SELECT COALESCE((SELECT max(log_id) FROM collect.collection_log WHERE server_id = $1), $1::bigint * 1000000) + row_number() OVER (), $1, $2, $5, t, 12, 'SUCCESS', 0
FROM generate_series($3::timestamp, $4::timestamp, interval '30 minutes') AS t", connection);
                log.Parameters.AddWithValue(serverId);
                log.Parameters.AddWithValue(serverName);
                log.Parameters.AddWithValue(DateTime.SpecifyKind(added, DateTimeKind.Unspecified));
                log.Parameters.AddWithValue(DateTime.SpecifyKind(End, DateTimeKind.Unspecified));
                log.Parameters.AddWithValue(runsCollector);
                await log.ExecuteNonQueryAsync(ct);
            }

            var time = CollectorCatalog.All.First(c => c.TargetTable == table).PrefixTimeColumnName;
            var columns = new List<string>();
            var values = new List<string>();
            await using (var required = new NpgsqlCommand(@"
SELECT column_name, data_type
FROM information_schema.columns
WHERE table_schema = 'collect' AND table_name = $1 AND is_nullable = 'NO' AND column_default IS NULL AND is_generated = 'NEVER'
ORDER BY ordinal_position", connection))
            {
                required.Parameters.AddWithValue(table);
                await using var reader = await required.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    var column = reader.GetString(0);
                    var type = reader.GetString(1);
                    columns.Add(column);
                    values.Add(column == time ? "t"
                        : column == "server_id" ? serverId.ToString(CultureInfo.InvariantCulture)
                        : column == "server_name" ? "'" + serverName + "'"
                        : column == "collection_id" ? "row_number() OVER ()"
                        : type switch
                        {
                            "integer" or "bigint" or "smallint" or "numeric" or "double precision" or "real" => "1",
                            "boolean" => "false",
                            "text" or "character varying" or "character" => "'x'",
                            "timestamp without time zone" => "t",
                            "timestamp with time zone" => "t::timestamptz",
                            "json" or "jsonb" => "'{}'",
                            "ARRAY" => "'{}'",
                            _ => throw new NotSupportedException(table + "." + column + " is " + type + ", which this stand-in seed does not fill"),
                        });
                }
            }

            await using var insert = new NpgsqlCommand(
                "INSERT INTO collect." + table + " (" + string.Join(", ", columns) + ") SELECT " + string.Join(", ", values)
                + " FROM generate_series($1::timestamp, $2::timestamp, interval '60 minutes') AS t", connection);
            insert.Parameters.AddWithValue(DateTime.SpecifyKind(firstRow, DateTimeKind.Unspecified));
            insert.Parameters.AddWithValue(DateTime.SpecifyKind(lastRow ?? End, DateTimeKind.Unspecified));
            await insert.ExecuteNonQueryAsync(ct);

            /* An event carries its own time, apart from the collection that stored it: stamp each row's event column that far
               before its collection_time, as a first collection stores the server's event history. */
            if (eventColumn is not null)
            {
                await using var stamp = new NpgsqlCommand(
                    "UPDATE collect." + table + " SET " + eventColumn + " = " + time + " - make_interval(secs => $2)" + (extraSet is null ? "" : ", " + extraSet) + " WHERE server_id = $1", connection);
                stamp.Parameters.AddWithValue(serverId);
                stamp.Parameters.AddWithValue((eventShift ?? TimeSpan.Zero).TotalSeconds);
                await stamp.ExecuteNonQueryAsync(ct);
            }
        }

        /// <summary>The tool's own payload for an event read over a window, then the data-start note: what the web mirror answers. The
        /// three reads the MCP server holds to its response budget are asked for whole rows, as their web routes ask.</summary>
        public async Task<JsonObject> AskEventReadAsync(string read, string server, int hours, CancellationToken ct)
        {
            var payload = read switch
            {
                "get_blocked_process_xml" => await DarlingMcpBlockingTools.GetBlockedProcessXml(DataSource, server_name: server, hours_back: hours, limit: 100, cancellationToken: ct),
                "get_long_query_completions" => await DarlingMcpLongQueryTools.GetLongQueryCompletions(DataSource, server, hours, 100, null, DatabaseFilter.All, null, ct, responseByteBudget: null),
                "get_memory_pressure_events" => await DarlingMcpMemoryGrantTools.GetMemoryPressureEvents(DataSource, server_name: server, hours_back: hours, cancellationToken: ct),
                "get_default_trace_events" => await DarlingMcpDefaultTraceTools.GetDefaultTraceEvents(DataSource, server_name: server, hours_back: hours, limit: 100, cancellationToken: ct),
                "get_pg_deadlocks" => await DarlingMcpPgDeadlockTools.GetPgDeadlocks(DataSource, server_name: server, hours_back: hours, limit: 100, cancellationToken: ct),
                "get_pg_deadlock_detail" => await DarlingMcpPgDeadlockTools.GetPgDeadlockDetail(DataSource, server_name: server, hours_back: hours, limit: 100, cancellationToken: ct),
                "get_pg_log_events" => await DarlingMcpPgLogEventTools.GetPgLogEvents(DataSource, server_name: server, hours_back: hours, limit: 100, cancellationToken: ct),
                "get_blocking" => await DarlingMcpBlockingTools.GetBlocking(DataSource, server, hours, 100, null, false, null, DatabaseFilter.All, DarlingMcpBlockingTools.WebSqlTextPreviewLength, cancellationToken: ct, responseByteBudget: null),
                "get_deadlocks" => await DarlingMcpBlockingTools.GetDeadlocks(DataSource, server, hours, 100, null, null, null, null, ct, responseByteBudget: null),
                "get_deadlock_detail" => await DarlingMcpBlockingTools.GetDeadlockDetail(DataSource, server_name: server, hours_back: hours, limit: 100, cancellationToken: ct),
                _ => throw new ArgumentOutOfRangeException(nameof(read), read, "not an event read"),
            };
            var answered = await WebDataStartNote.AddAsync(DataSource, read, server, hours, null, payload, null, ct);
            return Assert.IsType<JsonObject>(JsonNode.Parse(answered));
        }

        /// <summary>The stand-in seed leaves each row's event type and XML blank: make every row one event of this type, stamped with
        /// the row's own event time as a real capture has it.</summary>
        public async Task GiveHealthRowsTheirXmlAsync(int serverId, string eventType, string fixture, CancellationToken ct)
        {
            var xml = await System.IO.File.ReadAllTextAsync(System.IO.Path.Combine(AppContext.BaseDirectory, "Fixtures", "SystemHealth", fixture), ct);
            await using var connection = await DataSource.OpenConnectionAsync(ct);
            await using var update = new NpgsqlCommand(@"
UPDATE collect.system_health_events
SET event_type = $2,
    event_xml = regexp_replace($3, 'timestamp=""[^""]*""', 'timestamp=""' || to_char(event_time, 'YYYY-MM-DD""T""HH24:MI:SS.MS') || 'Z""')
WHERE server_id = $1", connection);
            update.Parameters.AddWithValue(serverId);
            update.Parameters.AddWithValue(eventType);
            update.Parameters.AddWithValue(xml);
            await update.ExecuteNonQueryAsync(ct);
        }

        /// <summary>The tool's own payload for a system_health read, then the data-start note.</summary>
        public async Task<JsonObject> AskHealthReadAsync(string read, string server, int hours, CancellationToken ct)
        {
            var payload = read switch
            {
                "get_health_parser_severe_errors" => await DarlingMcpHealthParserTools.GetSevereErrors(DataSource, server_name: server, hours_back: hours, limit: 100, cancellationToken: ct),
                "get_health_parser_system_health" => await DarlingMcpHealthParserTools.GetSystemHealth(DataSource, server_name: server, hours_back: hours, limit: 100, cancellationToken: ct),
                _ => throw new ArgumentOutOfRangeException(nameof(read), read, "not a seeded system_health read"),
            };
            var answered = await WebDataStartNote.AddAsync(DataSource, read, server, hours, null, payload, null, ct);
            return Assert.IsType<JsonObject>(JsonNode.Parse(answered));
        }

        /// <summary>What the web mirror answers for the grid: the tool's own payload, then the data-start note.</summary>
        public async Task<JsonObject> AskAsync(string server, int hours, CancellationToken ct)
        {
            var payload = await DarlingMcpSessionTools.GetWaitingTasks(DataSource, server, hours, PageCap, null, cancellationToken: ct);
            var answered = await WebDataStartNote.AddAsync(DataSource, "get_waiting_tasks", server, hours, null, payload, null, ct);
            return Assert.IsType<JsonObject>(JsonNode.Parse(answered));
        }

        public async ValueTask DisposeAsync()
        {
            await DataSource.DisposeAsync();
            await _scratch.DisposeAsync();
        }
    }
}
