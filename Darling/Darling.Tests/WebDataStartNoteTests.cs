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
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// The server page's grids say where the data starts (#4966). A grid over a window hides a short history, so the
/// web mirror adds <c>window_truncated</c>, <c>effective_start</c> and <c>truncation_note</c> to the grid reads
/// listed in <see cref="WebDataStartNote.TableByRead"/>, and the page draws the note above the rows. These cover what
/// needs no store: the list itself, every case that must come back untouched, the page code run under Node (the
/// shipped <c>util.js</c>, <c>panels.js</c> and <c>pages/server-tabs.js</c>), and pins on the wiring. The store's
/// side, rows that start inside the range and a quiet start, is <see cref="WebDataStartNoteLiveTests"/>.
/// </summary>
[Trait("Cost", "Slow")]
public sealed class WebDataStartNoteTests
{
    private const string Rows = "{\"server\":\"sql01\",\"hours_back\":168,\"waiting_tasks\":[{\"wait_type\":\"LCK_M_X\"}]}";

    private const string FloorNote = "partial window: this panel's data starts at 2026-01-02 00:00 UTC";

    /// <summary>What <c>get_waiting_tasks</c> answers when the window held more than its row cap: the newest rows,
    /// the page's 30, with the two fields that say the cap cut the list and where the shown rows end.</summary>
    private const string CappedTasks =
        "{\"server\":\"sql01\",\"hours_back\":48,\"tasks_returned\":30,\"truncated\":true,"
        + "\"oldest_returned_collection_time\":\"2026-01-02T12:30:00.0000000\",\"newest_returned_collection_time\":\"2026-01-03T00:00:00.0000000\","
        + "\"order\":\"collection_time_desc\",\"tasks\":[{\"wait_type\":\"LCK_M_X\"}]}";

    /// <summary>What <c>get_plan_corrections</c> answers when the window held more than its row cap: the newest
    /// recommendations, the page's limit, and the fields that say so (the tool writes the oldest time through
    /// <c>McpHelpers.FormatEffectiveStart</c>, so it ends in a Z).</summary>
    private const string CappedCorrections =
        "{\"server\":\"sql01\",\"hours_back\":48,\"recommendations_returned\":25,\"truncated\":true,"
        + "\"oldest_returned_collection_time\":\"2026-01-02T12:30:00.0000000Z\",\"newest_returned_collection_time\":\"2026-01-03T00:00:00.0000000Z\","
        + "\"order\":\"collection_time_desc\",\"automatic_tuning\":[],\"recommendations\":[{\"database_name\":\"db1\"}]}";

    private const string WindowEnd = "2026-01-03T00:00:00Z";

    private static string[] Strings(JsonElement node, string name) =>
        node.GetProperty(name).EnumerateArray().Select(e => e.GetString()!).ToArray();

    /// <summary>A data source that never connects (nothing listens on port 9) and a token that is already cancelled: the
    /// instrument for "this answer never asked the store". A read that does reach the store throws
    /// <see cref="OperationCanceledException"/>, because neither the resolver's fault sentence nor <c>AddAsync</c>'s
    /// own catch folds a cancellation (#4203). A null source cannot show that: its throw becomes a fault sentence, and
    /// the answer comes back untouched whether or not a guard held. Every use pairs with a control that does reach
    /// the store, so an instrument that stopped seeing a reach would fail loudly rather than pass every case.</summary>
    private static NpgsqlDataSource NeverConnects() =>
        NpgsqlDataSource.Create("Host=127.0.0.1;Port=9;Username=x;Database=x;Timeout=15;Pooling=false");

    private static readonly CancellationToken Cancelled = new(canceled: true);

    private static DateTime Utc(int year, int month, int day, int hour = 0, int minute = 0) =>
        new(year, month, day, hour, minute, 0, DateTimeKind.Utc);

    [Fact]
    public void EveryListedRead_IsServedByTheWebMirror_AsAGridThePageAsksAWindowOf_OverATableTheProbeCanRead()
    {
        var dispatch = DarlingWebEndpoints.BuildReadDispatch();

        foreach (var (read, table) in WebDataStartNote.TableByRead)
        {
            Assert.True(dispatch.ContainsKey(read), read + " is not a read the web mirror serves");
            Assert.True(
                WebDataStartNote.TryGetSource(table, out _),
                read + " names " + table + ", which the data-start probe cannot read by index");
        }

        Assert.Equal(WebDataStartNote.TableByRead.Count, WebDataStartNote.TableByRead.Keys.Distinct(StringComparer.Ordinal).Count());
    }

    /// <summary>The sparse reads are probed on their collector's logged runs (F1): every name in the map is a listed read, a
    /// collector the catalog lists, and a source that reads the collection log scoped to that collector. Every other listed
    /// read keeps the source of its table.</summary>
    [Fact]
    public void TheSparseReads_AreProbedOnTheirCollectorsRuns_AndEveryOtherReadKeepsItsTable()
    {
        Assert.Equal(
            [
                "get_pg_autovacuum_health", "get_pg_blocking", "get_pg_cron_jobs", "get_pg_progress", "get_pg_replication_slots",
                "get_pg_replication_stats", "get_pg_session_states", "get_pg_subscriptions", "get_pg_xmin_horizon",
            ],
            WebDataStartNote.CollectorRunsByRead.Keys.Order(StringComparer.Ordinal).ToArray());

        foreach (var (read, collector) in WebDataStartNote.CollectorRunsByRead)
        {
            Assert.Contains(read, WebDataStartNote.TableByRead.Keys);
            Assert.Contains(PerformanceMonitor.Collectors.CollectorCatalog.All, c => string.Equals(c.Name, collector, StringComparison.Ordinal));
            Assert.True(WebDataStartNote.TryGetReadSource(read, out var source));
            Assert.Equal("collection_log", source.Relation);
            Assert.NotNull(source.LogCollectorName);
            Assert.Equal(collector, source.LogCollectorName);
        }

        foreach (var (read, table) in WebDataStartNote.TableByRead.Where(kv => !WebDataStartNote.CollectorRunsByRead.ContainsKey(kv.Key)))
        {
            Assert.True(WebDataStartNote.TryGetReadSource(read, out var source));
            Assert.True(WebDataStartNote.TryGetSource(table, out var expected));
            Assert.Equal(expected.Relation, source.Relation);
            Assert.Null(source.LogCollectorName);
        }

        Assert.False(WebDataStartNote.TryGetReadSource("get_active_queries", out _));
    }

    /// <summary>The vacuum, horizon, slot and write tiles are listed over the table their tool reads. The freeze headroom and the
    /// checkpoint and WAL tables get a row every collection, so they keep the table's own start; the horizon holders, the autovacuum
    /// backlog and the slots store a row only while one exists, so they are probed on the collector's runs (the slot collector is
    /// named pg_replication_slots and writes pg_replication_slot_stats). The horizon read's nothing-found word is empty.</summary>
    [Fact]
    public void TheVacuumHorizonSlotAndWriteReads_AreListedOverTheirTables_AndTheSparseOnesAreProbedOnTheirCollectorsRuns()
    {
        var expected = new (string Read, string Table, string? Collector)[]
        {
            ("get_pg_wraparound_risk", "pg_wraparound_stats", null),
            ("get_pg_xmin_horizon", "pg_xmin_horizon", "pg_xmin_horizon"),
            ("get_pg_autovacuum_health", "pg_autovacuum_stats", "pg_autovacuum_stats"),
            ("get_pg_replication_slots", "pg_replication_slot_stats", "pg_replication_slots"),
            ("get_pg_write_stats", "pg_write_stats", null),
        };

        foreach (var (read, table, collector) in expected)
        {
            Assert.Equal(table, WebDataStartNote.TableByRead[read]);
            Assert.True(WebDataStartNote.TryGetReadSource(read, out var source));
            if (collector is null)
            {
                Assert.Equal(table, source.Relation);
                Assert.Null(source.LogCollectorName);
                Assert.DoesNotContain(read, WebDataStartNote.CollectorRunsByRead.Keys);
            }
            else
            {
                Assert.Equal("collection_log", source.Relation);
                Assert.Equal(collector, WebDataStartNote.CollectorRunsByRead[read]);
                Assert.Equal(collector, source.LogCollectorName);
            }
        }

        Assert.Equal("empty", WebDataStartNote.NothingFoundStatusByRead["get_pg_xmin_horizon"]);
        foreach (var read in new[] { "get_pg_wraparound_risk", "get_pg_autovacuum_health", "get_pg_replication_slots", "get_pg_write_stats" })
        {
            Assert.DoesNotContain(read, WebDataStartNote.NothingFoundStatusByRead.Keys);
        }
    }

    /// <summary>Index usage is listed over the table its tool reads (#4966), so the page draws the web's own note and the tool's UTC
    /// keys are stripped on every return. Its nothing-found word is <c>empty</c> (collection ran, every index under the size floor);
    /// <c>unavailable</c>, the word for one snapshot or none, is not admitted.</summary>
    [Fact]
    public void IndexUsage_IsListedOverItsTable_AndOnlyItsEmptyWordIsNothingFound()
    {
        Assert.Equal("pg_index_usage_stats", WebDataStartNote.TableByRead["get_pg_index_usage"]);
        Assert.DoesNotContain("get_pg_index_usage", WebDataStartNote.CollectorRunsByRead.Keys);
        Assert.True(WebDataStartNote.TryGetReadSource("get_pg_index_usage", out var source));
        Assert.Equal("pg_index_usage_stats", source.Relation);
        Assert.Equal("empty", WebDataStartNote.NothingFoundStatusByRead["get_pg_index_usage"]);
    }

    [Fact]
    public async Task ANewestCaptureRead_HasTheToolsWindowFloorKeysStripped_AndGetsNoNote_WithoutAskingTheStore()
    {
        await using var store = NeverConnects();
        const string withKeys = """{"server":"pg1","hours_back":24,"effective_start":"2026-01-01T00:00:00Z","window_truncated":true,"truncation_note":"UTC sentence","rows":[{"v":1}]}""";

        Assert.Equal(
            ["get_pg_extensions", "get_pg_index_candidates", "get_pg_index_gaps", "get_pg_wraparound_tables"],
            WebDataStartNote.StripOnlyReads.Order(StringComparer.Ordinal));
        foreach (var read in WebDataStartNote.StripOnlyReads)
        {
            Assert.DoesNotContain(read, WebDataStartNote.TableByRead.Keys);
            var answered = JsonNode.Parse(await WebDataStartNote.AddAsync(store, read, "pg1", 24, null, withKeys, null, Cancelled))!.AsObject();
            Assert.False(answered.ContainsKey("effective_start"));
            Assert.False(answered.ContainsKey("window_truncated"));
            Assert.False(answered.ContainsKey("truncation_note"));
            Assert.True(answered.ContainsKey("rows"));
        }
    }

    /// <summary>#13455: with no answer from the store, a tool that says its range was cut keeps that, in the fields the page writes its note from.
    /// A tool that says the range is covered sends no keys to the page.</summary>
    [Fact]
    public async Task AToolsOwnCut_StaysOnTheAnswer_WhenTheStoreGivesNone()
    {
        await using var broken = NpgsqlDataSource.Create("Host=127.0.0.1;Port=9;Username=x;Database=x;Timeout=15;Pooling=false");
        async Task<JsonObject> Run(string cut) => JsonNode.Parse(await WebDataStartNote.AddAsync(
            broken, "get_pg_write_stats", "pg1", 24, "2026-01-02T00:00:00Z",
            "{\"server\":\"pg1\",\"effective_start\":\"2026-01-01T06:00:00Z\",\"window_truncated\":" + cut + ",\"truncation_note\":\"UTC sentence\",\"wal_bytes\":1}",
            null, CancellationToken.None))!.AsObject();

        var kept = await Run("true");
        Assert.True(kept["window_truncated"]?.GetValue<bool>());
        Assert.Equal("2026-01-01T06:00:00.0000000Z", kept["data_start_utc"]?.GetValue<string>());
        Assert.Equal("2026-01-01T00:00:00.0000000Z", kept["window_start_utc"]?.GetValue<string>());
        Assert.NotEqual("UTC sentence", kept["truncation_note"]?.GetValue<string>());

        var covered = await Run("false");
        Assert.False(covered.ContainsKey("window_truncated"));
        Assert.False(covered.ContainsKey("effective_start"));
        Assert.True(covered.ContainsKey("wal_bytes"));
    }

    [Fact]
    public async Task AToolNamedInNeitherMap_CostsOnlyTheNotice()
    {
        await using var store = NeverConnects();
        var notice = await DarlingMcpWindowNotice.ReadForToolAsync(
            store, "get_not_a_tool", "pg1", DateTime.UtcNow.AddHours(-24), DateTime.UtcNow, false, null, CancellationToken.None);
        Assert.True(notice.IsUnavailable);
    }

    [Fact]
    public async Task AnyAnswerThatIsNotAGridReadOverAWindow_ComesBackUntouched_WithoutAskingTheStore()
    {
        await using var store = NeverConnects();

        /* None of these reach the store, and each one would if its guard were gone: that would throw
           OperationCanceledException here (NeverConnects), where a null source folded the throw into a fault
           sentence and handed back the same answer with or without the guard. */
        async Task<string> Run(string tool, string? server, int? hours, string payload) =>
            await WebDataStartNote.AddAsync(store, tool, server, hours, null, payload, null, Cancelled);

        // The control: a listed read with a server and a window does reach the store, and the instrument sees it.
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Run("get_waiting_tasks", "sql01", 168, Rows));

        // A read that is not on the list: a chart, a newest-snapshot read, an event surface.
        Assert.Same(Rows, await Run("get_cpu_utilization", "sql01", 168, Rows));
        /* get_deadlocks left this line when it joined the listed reads (#4966): WebDataStartNoteBlockingDeadlockTests holds it. */

        // A listed read with no server, no window, or a window of nothing.
        Assert.Same(Rows, await Run("get_waiting_tasks", null, 168, Rows));
        Assert.Same(Rows, await Run("get_waiting_tasks", "  ", 168, Rows));
        Assert.Same(Rows, await Run("get_waiting_tasks", "sql01", null, Rows));
        Assert.Same(Rows, await Run("get_waiting_tasks", "sql01", 0, Rows));

        // An envelope that keeps its own message (unavailable, not_collected), an error, text that is not an object, and a tool that
        // already reports its own floor (not on the listed reads any more: see below). The empty envelope is not here any more (#4966): it says the read looked and found nothing,
        // so it reaches the store like rows do (WebDataStartNoteConfigAndLogTests holds that, read by read).
        const string Empty = "{\"status\":\"unavailable\",\"message\":\"No waiting tasks in this window.\"}";
        const string NotCollected = "{\"status\":\"not_collected\",\"message\":\"This engine has no waiting tasks.\"}";
        const string Failed = "{\"error\":\"the store did not answer\"}";
        const string Own = "{\"window_truncated\":false,\"waiting_tasks\":[]}";
        Assert.Same(Empty, await Run("get_waiting_tasks", "sql01", 168, Empty));
        Assert.Same(NotCollected, await Run("get_waiting_tasks", "sql01", 168, NotCollected));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => Run("get_waiting_tasks", "sql01", 168, "{\"status\":\"empty\",\"message\":\"No waiting tasks captured in the specified time range.\"}"));
        Assert.Same(Failed, await Run("get_waiting_tasks", "sql01", 168, Failed));
        Assert.Same("[1,2]", await Run("get_waiting_tasks", "sql01", 168, "[1,2]"));
        Assert.Same("not json", await Run("get_waiting_tasks", "sql01", 168, "not json"));
        /* A tool's own window-floor keys on a LISTED read no longer end the web's decision (#4966: get_waiting_tasks writes them
           itself): they are stripped and the note is decided as if they were absent, so this answer reaches the store like rows do.
           A read outside the list is untouched whatever it carries. */
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Run("get_waiting_tasks", "sql01", 168, Own));
        Assert.Same(Own, await Run("get_query_store_top", "sql01", 168, Own));
    }

    /// <summary>
    /// A list that reads newest first under a row cap and hit it does not reach back to the window's start, whatever
    /// the store covers: the grid ends at the oldest row the read returned, so the note names that row. The answer
    /// already says where that is (<c>oldest_returned_collection_time</c>), so the note needs no probe: the null data
    /// source here would hand the answer back untouched if the note asked the store.
    /// </summary>
    [Fact]
    public async Task ACappedWaitingTasksRead_NamesTheOldestRowItReturned_WithoutAskingTheStore()
    {
        var ct = TestContext.Current.CancellationToken;

        var answered = await WebDataStartNote.AddAsync(null!, "get_waiting_tasks", "sql01", 48, WindowEnd, CappedTasks, null, ct);

        var answer = Assert.IsType<JsonObject>(JsonNode.Parse(answered));
        Assert.True(answer["window_truncated"]?.GetValue<bool>());
        Assert.Equal("2026-01-02T12:30:00.0000000", answer["effective_start"]?.GetValue<string>());
        Assert.Equal(
            "partial window: this grid shows only the newest rows, back to 2026-01-02 12:30 UTC, because it stops at its row limit. "
            + "The window started at 2026-01-01 00:00 UTC. The grid covers 2026-01-02 12:30 to 2026-01-03 00:00 UTC.",
            answer["truncation_note"]?.GetValue<string>());

        /* The same instants as fields (#4966): the page composes the note from these in the browser's zone, and the
           sentence above stays for any other reader. A capped list names the oldest row it shows, never a data start. */
        Assert.Equal("2026-01-02T12:30:00.0000000Z", answer["oldest_shown_utc"]?.GetValue<string>());
        Assert.Equal("2026-01-01T00:00:00.0000000Z", answer["window_start_utc"]?.GetValue<string>());
        Assert.Equal("2026-01-03T00:00:00.0000000Z", answer["window_end_utc"]?.GetValue<string>());
        Assert.Null(answer["data_start_utc"]);

        /* The tool's own fields and rows come through as they were. */
        Assert.True(answer["truncated"]?.GetValue<bool>());
        Assert.Equal(30, answer["tasks_returned"]?.GetValue<int>());
        Assert.Single(answer["tasks"]!.AsArray());
    }

    /// <summary>
    /// #4966: the tool writes its own <c>effective_start</c>, <c>window_truncated</c> and <c>truncation_note</c> after
    /// <c>hours_back</c> (the MCP dialect, in UTC). On a listed read the web still decides its note itself: a capped
    /// <c>get_waiting_tasks</c> payload that carries the tool's <c>window_truncated: false</c> gets the web's capped
    /// note, byte for byte what the same payload without the tool's keys gets.
    /// </summary>
    [Fact]
    public async Task ACappedWaitingTasksRead_ThatCarriesTheToolsOwnWindowKeys_StillGetsTheWebsCappedNote()
    {
        var ct = TestContext.Current.CancellationToken;
        var withKeys = CappedTasks.Replace(
            "\"hours_back\":48,",
            "\"hours_back\":48,\"effective_start\":\"2026-01-01T00:00:00.0000000Z\",\"window_truncated\":false,\"truncation_note\":null,",
            StringComparison.Ordinal);
        Assert.NotEqual(CappedTasks, withKeys);

        var plain = await WebDataStartNote.AddAsync(null!, "get_waiting_tasks", "sql01", 48, WindowEnd, CappedTasks, null, ct);
        var answered = await WebDataStartNote.AddAsync(null!, "get_waiting_tasks", "sql01", 48, WindowEnd, withKeys, null, ct);

        var answer = Assert.IsType<JsonObject>(JsonNode.Parse(answered));
        Assert.True(answer["window_truncated"]?.GetValue<bool>());
        Assert.Equal("2026-01-02T12:30:00.0000000", answer["effective_start"]?.GetValue<string>());
        Assert.StartsWith("partial window: this grid shows only the newest rows, back to 2026-01-02 12:30 UTC", answer["truncation_note"]?.GetValue<string>(), StringComparison.Ordinal);
        Assert.Equal("2026-01-02T12:30:00.0000000Z", answer["oldest_shown_utc"]?.GetValue<string>());
        Assert.Equal(1, answer.Count(p => p.Key == "window_truncated"));

        /* The same fields the plain payload got, with the same values (key order aside: the tool's keys sit earlier). */
        var plainAnswer = Assert.IsType<JsonObject>(JsonNode.Parse(plain));
        foreach (var (key, value) in plainAnswer)
        {
            Assert.Equal(value?.ToJsonString(), answer[key]?.ToJsonString());
        }
    }

    /// <summary>
    /// #4966: the active-queries panel is not in <see cref="WebDataStartNote.TableByRead"/>, so the page draws the tool's
    /// own <c>truncation_note</c> as it comes, through <c>windowFloorStrip</c> (a grid only, and only when
    /// <c>window_truncated</c> is true). That is safe without a page change: the note names no instant, so the page
    /// has no UTC time to convert and nothing in it mixes two clocks; <c>windowNoteText</c> hands a sentence with no
    /// matching instant back as sent.
    /// </summary>
    [Fact]
    public void AToolsOwnTruncationNote_OnAPanelOutsideTheList_NamesNoInstant_AndThePageDrawsItOnlyForATruncatedGrid()
    {
        Assert.DoesNotContain("get_active_queries", WebDataStartNote.TableByRead.Keys);
        var notices = new[]
        {
            DarlingMcpWindowNotice.Build(null, Utc(2026, 1, 1), "query_snapshots", emptyAnswer: true).TruncationNote!,
            DarlingMcpWindowNotice.Build(Utc(2026, 1, 3), Utc(2026, 1, 1), "query_snapshots").TruncationNote!,
        };
        foreach (var note in notices)
        {
            Assert.DoesNotMatch(@"\d{4}-\d{2}-\d{2}|\d{1,2}:\d{2}", note);
        }
    }

    /// <summary>
    /// #4966: the query heatmap and the Query Store regressions panels are grids (<c>tablePanel()</c> descriptors, no
    /// <c>noteKey</c>) and neither read is in <see cref="WebDataStartNote.TableByRead"/>, so the page draws the tool's own
    /// <c>truncation_note</c> above each, through <c>windowFloorStrip</c>, when the answer says <c>window_truncated: true</c>.
    /// It is the MCP sentence as sent: it names no instant (the regressions tail says "effective_start" and "baseline_end"
    /// as field names), so nothing in it mixes the server's UTC with the browser's zone. An <c>empty</c> envelope keeps the
    /// note under <c>hints</c>, which the page does not read, so it draws none there. No page change is needed.
    /// </summary>
    [Theory]
    [InlineData("get_query_heatmap", "Query Heatmap", "query_stats", false)]
    [InlineData("get_query_store_regressions", "Query Store Regressions", "query_store_stats", true)]
    public void TheHeatmapAndRegressionsPanels_DrawTheToolsOwnTruncationNote_AsSent(string read, string title, string table, bool baselineTail)
    {
        Assert.DoesNotContain(read, WebDataStartNote.TableByRead.Keys);

        var tabs = ReadRepoFile("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js", "pages", "server-tabs.js").ReplaceLineEndings("\n");
        string call;
        if (read == "get_query_heatmap")
        {
            /* #6293: the heatmap is a card of its own (pages/query-heatmap.js) that keeps `viz: "table"`, so windowFloorStrip still draws the note above its grid. */
            var heat = ReadRepoFile("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js", "pages", "query-heatmap.js").ReplaceLineEndings("\n");
            var start = heat.IndexOf("renderPanel({", StringComparison.Ordinal);
            Assert.True(start >= 0 && heat.IndexOf("read: \"" + read + "\"", start, StringComparison.Ordinal) > 0, read + " is no longer a panel on a server tab");
            call = heat[start..heat.IndexOf("});", start, StringComparison.Ordinal)];
            Assert.Contains("viz: \"table\"", call, StringComparison.Ordinal);
        }
        else
        {
            var open = tabs.IndexOf("tablePanel(\n        \"" + title + "\",\n        \"" + read + "\",", StringComparison.Ordinal);
            Assert.True(open >= 0, read + " is no longer a tablePanel() panel on a server tab");
            call = tabs[open..tabs.IndexOf("\n      ),", open, StringComparison.Ordinal)];
        }
        Assert.DoesNotContain("truncation_note", call, StringComparison.Ordinal);

        var note = DarlingMcpWindowNotice.Build(
            Utc(2026, 1, 3), Utc(2026, 1, 1), table,
            baselineTail ? PerformanceMonitor.Common.QueryStoreRegressionRules.BaselineWindowTail : null).TruncationNote!;
        Assert.DoesNotMatch(@"\d{4}-\d{2}-\d{2}|\d{1,2}:\d{2}", note);
        Assert.Contains("this server's raw " + table + " retains", note, StringComparison.Ordinal);
        Assert.Equal(baselineTail, note.EndsWith("baseline_end.", StringComparison.Ordinal));
    }

    /// <summary>
    /// The capped rule is for the one list ordered by time. A read that did not hit its cap, a capped answer with no
    /// usable oldest row, and every other listed read, whose cap keeps the top rows of an aggregate over the whole
    /// window (or of a list ranked by something other than time, <c>get_pg_predicate_stats</c>), stay on the
    /// coverage rule: the answer comes back through the probe, and the null data source makes the probe fail, so it
    /// is returned as it was. A capped read the old rule rewrote would not be the same instance.
    /// </summary>
    [Fact]
    public async Task OnlyTheNewestFirstListIsCutByItsCap_EveryOtherAnswerKeepsTheCoverageRule()
    {
        var ct = TestContext.Current.CancellationToken;

        async Task<string> Run(string tool, string payload) =>
            await WebDataStartNote.AddAsync(null!, tool, "sql01", 48, WindowEnd, payload, null, ct);

        // The list's cap was not reached.
        var uncapped = CappedTasks.Replace("\"truncated\":true", "\"truncated\":false", StringComparison.Ordinal);
        Assert.Same(uncapped, await Run("get_waiting_tasks", uncapped));

        // Capped, but the answer does not say where its rows end (or says it unreadably): nothing to name.
        const string NoOldest = "{\"server\":\"sql01\",\"truncated\":true,\"tasks\":[{\"wait_type\":\"LCK_M_X\"}]}";
        const string BadOldest = "{\"server\":\"sql01\",\"truncated\":true,\"oldest_returned_collection_time\":\"not a time\",\"tasks\":[{\"wait_type\":\"LCK_M_X\"}]}";
        Assert.Same(NoOldest, await Run("get_waiting_tasks", NoOldest));
        Assert.Same(BadOldest, await Run("get_waiting_tasks", BadOldest));

        // The plan corrections page is newest first too: a capped one names its oldest row, with no look at the store.
        var corrections = await Run("get_plan_corrections", CappedCorrections);
        var named = Assert.IsType<JsonObject>(JsonNode.Parse(corrections));
        Assert.True(named["window_truncated"]?.GetValue<bool>());
        Assert.Equal("2026-01-02T12:30:00.0000000Z", named["effective_start"]?.GetValue<string>());
        Assert.StartsWith("2026-01-02T12:30:00", named["oldest_shown_utc"]?.GetValue<string>(), StringComparison.Ordinal);
        Assert.Null(named["data_start_utc"]);

        // Every listed read the cap does not cut (the capped list names its own), with the same cap fields on its answer.
        foreach (var read in WebDataStartNote.TableByRead.Keys.Where(k => !WebDataStartNote.NewestFirstCappedReads.Contains(k)))
        {
            Assert.Same(CappedTasks, await Run(read, CappedTasks));
        }
    }

    /// <summary>
    /// The three SQL Server snapshot-table reads added with the page mechanism (#4966): each is served by the web mirror,
    /// asked a window by the page, and read over the table named here (the rows are stamped with the collection time).
    /// None answers a "nothing found" word but plan corrections: the memory reads say <c>unavailable</c> when the window
    /// held no snapshot (and <c>not_collected</c> where the engine has none), which keep their own message.
    /// </summary>
    [Fact]
    public async Task TheMemoryGrantAndPlanCorrectionReads_AreListed_OverTheirSnapshotTables_AndKeepTheirEnvelopes()
    {
        (string Read, string Table)[] added =
        [
            ("get_memory_grants", "memory_grant_stats"),
            ("get_resource_semaphore", "memory_grant_stats"),
            ("get_plan_corrections", "plan_correction"),
        ];
        var dispatch = DarlingWebEndpoints.BuildReadDispatch();
        await using var store = NeverConnects();

        foreach (var (read, table) in added)
        {
            Assert.Equal(table, WebDataStartNote.TableByRead[read]);
            Assert.True(dispatch.ContainsKey(read), read + " is not a read the web mirror serves");
            Assert.True(WebDataStartNote.TryGetSource(table, out var source), read + " names " + table + ", which the probe cannot read");
            Assert.Equal(table, source.Relation);

            // The control: rows reach the store.
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => WebDataStartNote.AddAsync(store, read, "sql01", 168, null, Rows, null, Cancelled));

            foreach (var status in new[] { "unavailable", "not_collected", "invalid" })
            {
                var envelope = "{\"status\":\"" + status + "\",\"message\":\"" + status + "\"}";
                Assert.Same(envelope, await WebDataStartNote.AddAsync(store, read, "sql01", 168, null, envelope, null, Cancelled));
            }
        }

        Assert.DoesNotContain("get_memory_grants", WebDataStartNote.NothingFoundStatusByRead.Keys);
        Assert.DoesNotContain("get_resource_semaphore", WebDataStartNote.NothingFoundStatusByRead.Keys);
        Assert.Equal("empty", WebDataStartNote.NothingFoundStatusByRead["get_plan_corrections"]);
        Assert.DoesNotContain("get_active_queries", WebDataStartNote.TableByRead.Keys);
    }

    [Fact]
    public void AGridWhoseTableStartsLate_ShowsWhereTheDataStarts()
    {
        if (!WebRangeKeptHistoryBehaviourTests.TryRun("floorTableTruncated", out var r)) return;

        var notice = Assert.Single(Strings(r, "notices"));
        Assert.StartsWith("Partial window: this panel's data starts at 2026-01-02 00:00 UTC", notice, StringComparison.Ordinal);
        Assert.Single(Strings(r, "fetches"));
        Assert.Empty(Strings(r, "errors"));
    }

    [Fact]
    public void AGridTheTableCovered_ShowsNoNotice()
    {
        if (!WebRangeKeptHistoryBehaviourTests.TryRun("floorTableCovered", out var r)) return;

        Assert.Empty(Strings(r, "notices"));
        Assert.Empty(Strings(r, "errors"));
    }

    [Fact]
    public void AChart_NeverDrawsTheNote_ItsAxisAlreadySpansTheRange()
    {
        if (!WebRangeKeptHistoryBehaviourTests.TryRun("floorChartIgnored", out var r)) return;

        Assert.Empty(Strings(r, "notices"));
    }

    [Fact]
    public void AGridThatRendersTruncationNoteItself_DrawsItOnce()
    {
        if (!WebRangeKeptHistoryBehaviourTests.TryRun("floorOwnNoteOnce", out var r)) return;

        Assert.StartsWith("Partial window:", Assert.Single(Strings(r, "notices")), StringComparison.Ordinal);
    }

    /// <summary>
    /// An empty grid is where a short history misleads most (#4966): "no changes" over a server added two days ago reads as
    /// quiet when it is only new. The server adds the note to the empty answer, and the page draws it above the empty message,
    /// composed in the browser's zone like the note over rows. An empty answer without the note fields (unavailable, or a
    /// covered window) draws only its message.
    /// </summary>
    [Fact]
    public void AnEmptyGrid_ShowsTheNoteAboveItsMessage_InTheBrowsersZone_AndWithoutTheFieldsOnlyTheMessage()
    {
        var answer = CoverageAnswer();
        answer.Remove("tasks");
        answer["status"] = "empty";
        answer["message"] = "No waiting tasks were captured in this window.";
        if (!WebRangeKeptHistoryBehaviourTests.TryRun("floorLocal:" + NewYork, out var r, answer.ToJsonString())) return;

        Assert.NotEqual(0, r.GetProperty("tzOffset").GetInt32());
        var notice = Assert.Single(Strings(r, "notices"));
        Assert.Equal(ThePagesSentence(answer, r.GetProperty("local")), notice);
        Assert.DoesNotContain("UTC", notice, StringComparison.Ordinal);
        Assert.Equal("No waiting tasks were captured in this window.", Assert.Single(Strings(r, "empties")));

        var plain = "{\"status\":\"unavailable\",\"message\":\"No latch statistics available in the requested time range.\"}";
        if (!WebRangeKeptHistoryBehaviourTests.TryRun("floorLocal:" + NewYork, out var p, plain)) return;
        Assert.Empty(Strings(p, "notices"));
        Assert.Equal("No latch statistics available in the requested time range.", Assert.Single(Strings(p, "empties")));
    }

    [Fact]
    public void TheWaitStatsGrid_ShowsTheNoteAboveItsRows()
    {
        if (!WebRangeKeptHistoryBehaviourTests.TryRun("floorWaitStats", out var r)) return;

        Assert.StartsWith("Partial window:", Assert.Single(Strings(r, "notices")), StringComparison.Ordinal);
    }

    [Fact]
    public void AStatTile_OverAWindowedRead_DrawsTheNote_LikeAGrid()
    {
        if (!WebRangeKeptHistoryBehaviourTests.TryRun("floorStatDraws", out var r)) return;

        Assert.StartsWith("Partial window:", Assert.Single(Strings(r, "notices")), StringComparison.Ordinal);
        Assert.Empty(Strings(r, "errors"));
    }

    [Fact]
    public void ASpecWithWindowNoteFalse_DrawsNoNote_OverAnAnswerThatCarriesOne()
    {
        if (!WebRangeKeptHistoryBehaviourTests.TryRun("floorOptOut", out var r)) return;

        Assert.Empty(Strings(r, "notices"));
        Assert.Empty(Strings(r, "errors"));
    }

    /// <summary>The PostgreSQL window reads (#4966), run under Node through the shipped <c>server-tabs.js</c>: one read
    /// answers the three note fields, and the panels that draw them are exactly the ones named. Every panel of these
    /// fanouts shows the window's figures (the stat tiles are window totals, the grids window aggregates or trend
    /// points), so none opts out and the stat tile draws beside its grid. The sibling reads on the same tab answer
    /// nothing and draw none. The four trend reads (#7394) are charts: this harness's stand-in chart trims no axis, and a
    /// chart with an untrimmed axis draws no data-start note (#13022), so they expect none.</summary>
    [Theory]
    [InlineData("activity", "get_pg_blocking", "Blocking Sampling|Blocking Chains|Lock Cycles")]
    [InlineData("activity", "get_pg_top_queries", "Statement Evictions|Top Query Shapes")]
    [InlineData("activity", "get_pg_database_stats", "Database Activity|By Database|Session Endings by Database")]
    [InlineData("vacuum", "get_pg_session_states", "Sessions Holding a Transaction Open|By Session")]
    [InlineData("io", "get_pg_io_stats", "I/O Summary|By Backend, Object and Context")]
    [InlineData("replication", "get_pg_replication_stats", "Connected Replicas")]
    [InlineData("activity", "get_pg_database_trend", "")]
    [InlineData("activity", "get_pg_query_duration_trend", "")]
    [InlineData("waits", "get_pg_wait_trend", "")]
    [InlineData("io", "get_pg_io_trend", "")]
    [InlineData("activity", "get_pg_plans", "Captured Plans")]
    [InlineData("overview", "get_pg_autovacuum_health", "Autovacuum Backlog")]
    [InlineData("vacuum", "get_pg_autovacuum_health", "Autovacuum Backlog|Tables Behind|Recommendations")]
    [InlineData("overview", "get_pg_replication_slots", "Replication Slots")]
    [InlineData("replication", "get_pg_replication_slots", "Slot Summary|Slots")]
    [InlineData("io", "get_pg_write_stats", "Checkpoints and WAL")]
    [InlineData("vacuum", "get_pg_xmin_horizon", "Horizon Holders")]
    [InlineData("vacuum", "get_pg_wraparound_risk", "Per-Database Headroom")]
    [InlineData("storage", "get_pg_index_usage", "Index Usage|By Index")]
    [InlineData("overview", "get_pg_xmin_horizon", "")]
    [InlineData("overview", "get_pg_wraparound_risk", "")]
    public void EveryPanelOfAPostgresWindowRead_DrawsTheNote_TheStatTilesBesideTheirGrids(string tab, string read, string panels)
    {
        if (!WebRangeKeptHistoryBehaviourTests.TryRun("floorPg:" + tab + "|" + read, out var r)) return;

        var expected = panels.Length == 0 ? [] : panels.Split('|');
        /* #12948: a stat panel with no value says the note as its own line, so the strip above it is not drawn twice. */
        var notices = Strings(r, "notices").Concat(Strings(r, "windowLines")).ToArray();
        Assert.Equal(expected.Length, notices.Length);
        foreach (var heading in expected)
        {
            var notice = Assert.Single(notices, n => n.StartsWith(heading, StringComparison.Ordinal));
            Assert.Contains("Partial window:", notice, StringComparison.Ordinal);
        }

        Assert.Empty(Strings(r, "errors"));
    }

    [Fact]
    public void ASpecWithAFloorKey_DrawsTheNestedNote_NotTheTopLevelOne()
    {
        if (!WebRangeKeptHistoryBehaviourTests.TryRun("floorNested", out var r)) return;

        var notice = Assert.Single(Strings(r, "notices"));
        Assert.Equal("nested: the raw tier starts later", notice);
    }

    /// <summary>The server tabs' own specs, run under Node (the shipped <c>server-tabs.js</c>): the windowed halves of
    /// the memory reads say where their data starts, and the newest-snapshot halves beside them, which share the one
    /// fetch, do not. A strip comes back prefixed with the heading of the panel that drew it.</summary>
    [Theory]
    [InlineData("floorMemoryGrants", "Memory Grant Pressure")]
    [InlineData("floorResourceSemaphore", "Resource Semaphore Pressure")]
    [InlineData("floorPlanCorrections", "Plan Corrections")]
    public void TheWindowedPanelOfAFanout_DrawsTheNote_AndItsSnapshotSiblingDoesNot(string scenario, string heading)
    {
        if (!WebRangeKeptHistoryBehaviourTests.TryRun(scenario, out var r)) return;

        var notice = Assert.Single(Strings(r, "notices"));
        Assert.StartsWith(heading, notice, StringComparison.Ordinal);
        Assert.Contains("Partial window:", notice, StringComparison.Ordinal);
        Assert.Empty(Strings(r, "errors"));
    }

    /// <summary>An <c>empty</c> Plan Corrections answer carries the note in its envelope: the recommendations panel draws it
    /// above the empty strip, and Automatic Tuning (<c>windowNote:false</c>) stays quiet. Without the flag, nothing draws.</summary>
    [Fact]
    public void AnEmptyPlanCorrectionsAnswer_DrawsTheNote_OnlyWhenTruncated_AndNotOnAutomaticTuning()
    {
        if (!WebRangeKeptHistoryBehaviourTests.TryRun("floorPlanCorrectionsEmpty", out var r)) return;
        var notice = Assert.Single(Strings(r, "notices"));
        Assert.StartsWith("Plan Corrections", notice, StringComparison.Ordinal);
        Assert.Contains("Partial window:", notice, StringComparison.Ordinal);
        Assert.DoesNotContain(Strings(r, "notices"), n => n.StartsWith("Automatic Tuning", StringComparison.Ordinal));

        if (!WebRangeKeptHistoryBehaviourTests.TryRun("floorPlanCorrectionsEmptyUntruncated", out var q)) return;
        Assert.Empty(Strings(q, "notices"));
    }

    [Fact]
    public void TheQueryStoreClutterTiles_DrawTheNestedWindowNote_OnTheGridAndTheOverheadGrid_ButNotOnTheClerkTile()
    {
        if (!WebRangeKeptHistoryBehaviourTests.TryRun("floorClutter", out var r)) return;

        var notices = Strings(r, "notices");
        Assert.Equal(2, notices.Length);
        Assert.Contains(notices, n => n.StartsWith("Query Store Clutter", StringComparison.Ordinal) && n.EndsWith("Plan churn covers only the last 4 days of the time range.", StringComparison.Ordinal));
        Assert.Contains(notices, n => n.StartsWith("Query Store Overhead", StringComparison.Ordinal) && n.EndsWith("The QDS wait table covers only the last 3 days of the time range.", StringComparison.Ordinal));
        Assert.DoesNotContain(notices, n => n.StartsWith("Query Store Memory Clerks", StringComparison.Ordinal));
    }

    /// <summary>The page wiring no Node test runs, in the source text: the strip's place in the descriptor panel's mount
    /// order, and that no line path asks for it. The paths that draw it are run under Node above.</summary>
    [Fact]
    public void TheNote_IsDrawnByEveryGridPath_AndByNoChartPath()
    {
        var panels = ReadRepoFile("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js", "panels.js");
        var tabs = ReadRepoFile("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js", "pages", "server-tabs.js");

        /* #4966: the empty envelope carries the note too, drawn above its message, and a read's answer is composed in the
           browser's zone for the envelope as it is for rows. #8577: a pinned read's window strip leads them. */
        Assert.Contains("mountLoaded(body, [kept, readPinStrip(desc, res), saysClaim(strip) ? null : windowFloorStrip(res.data, desc), leftOutStrip(res.data, desc), strip], desc, true);", panels, StringComparison.Ordinal);

        /* The strip is a grid's. No line path asks for it. */
        Assert.DoesNotContain("windowFloorStrip(trend", tabs, StringComparison.Ordinal);

        /* The coverage sentence the server builds opens the way the page's composer keeps it. (This line used to assert
           that the FloorNote constant was not empty: a constant, so it could not fail.) */
        Assert.StartsWith(FloorNote, ComposeStoreAvailability.BuildDataStartNotice(Utc(2026, 1, 2), Utc(2025, 12, 26), Utc(2026, 1, 3)), StringComparison.Ordinal);
    }

    /// <summary>
    /// A window no longer than the 90-minute slack can never be called cut by the store: the coverage rule needs a start
    /// more than the slack after the window's start, and the probe reports none at or after the window's end. So such an
    /// answer comes back without the registry read or the floor read (<see cref="NeverConnects"/>: asking would throw).
    /// The capped list does not use the probe, so a capped read over the same hour still gets its note.
    /// </summary>
    [Fact]
    public async Task AWindowNoLongerThanTheSlack_NeverAsksTheStoreForCoverage_ButACappedListStillGetsItsNote()
    {
        await using var store = NeverConnects();
        Task<string> Run(string tool, int hours, string payload) =>
            WebDataStartNote.AddAsync(store, tool, "sql01", hours, WindowEnd, payload, null, Cancelled);

        Assert.True(
            TimeSpan.FromHours(1) <= DurationTrendRouting.TruncationSlack && TimeSpan.FromHours(2) > DurationTrendRouting.TruncationSlack,
            "one hour is inside the slack, two hours is past it");

        // The control: two hours is past the slack, so the coverage read happens and the instrument sees it.
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Run("get_latch_stats", 2, Rows));
        // One hour is inside it: no read, the same answer back.
        Assert.Same(Rows, await Run("get_latch_stats", 1, Rows));

        // A capped list over that hour: its oldest row is inside the window, and the note names it.
        var capped = CappedTasks
            .Replace("\"hours_back\":48", "\"hours_back\":1", StringComparison.Ordinal)
            .Replace("2026-01-02T12:30:00.0000000", "2026-01-02T23:30:00.0000000", StringComparison.Ordinal);
        var answer = Assert.IsType<JsonObject>(JsonNode.Parse(await Run("get_waiting_tasks", 1, capped)));
        Assert.True(answer["window_truncated"]?.GetValue<bool>());
        Assert.Equal(
            "partial window: this grid shows only the newest rows, back to 2026-01-02 23:30 UTC, because it stops at its row limit. "
            + "The window started at 2026-01-02 23:00 UTC. The grid covers 2026-01-02 23:30 to 2026-01-03 00:00 UTC.",
            answer["truncation_note"]?.GetValue<string>());
    }

    private const string NewYork = "America/New_York";

    /// <summary>The page opens a sentence with a capital: the service writes "partial window:" in lowercase for an MCP client, and the
    /// notice strip draws "Partial window:" (#7416).</summary>
    private static string StartOfSentence(string sentence) =>
        sentence.StartsWith("partial window:", StringComparison.Ordinal) ? "Partial window:" + sentence["partial window:".Length..] : sentence;

    /// <summary>What the page draws when it composes the note again from the answer's instants, in the browser's zone (#7416:
    /// the page's wording, not the service's. The grid note names the window you asked for, the panel note names where the data starts).</summary>
    private static string ThePagesSentence(JsonObject answer, JsonElement local)
    {
        string At(string key) => local.GetProperty(answer[key]!.GetValue<string>()).GetString()!;
        return answer["oldest_shown_utc"] is not null
            ? "Newest rows only, back to " + At("oldest_shown_utc")
            : "Data starts " + At("data_start_utc");
    }

    /// <summary>What a coverage note's answer carries: the sentence the server builds, and the three instants as fields.</summary>
    private static JsonObject CoverageAnswer() => new()
    {
        ["tasks"] = new JsonArray(new JsonObject { ["wait_type"] = "LCK_M_X" }),
        ["window_truncated"] = true,
        ["effective_start"] = "2026-01-02T00:00:00.0000000",
        ["truncation_note"] = ComposeStoreAvailability.BuildDataStartNotice(Utc(2026, 1, 2), Utc(2025, 12, 26), Utc(2026, 1, 3)),
        ["data_start_utc"] = "2026-01-02T00:00:00.0000000Z",
        ["window_start_utc"] = "2025-12-26T00:00:00.0000000Z",
        ["window_end_utc"] = "2026-01-03T00:00:00.0000000Z",
    };

    /// <summary>
    /// The grids print their times in the browser's zone (<c>localTime</c>), so a note above one that named its instants
    /// in UTC mixed two clocks on one page. The page composes the note again from the instants the answer carries, with
    /// <c>localTime</c>, in the zone the browser is in (the harness runs it in New York): the same wording, the
    /// instants the grid's own times show, no "UTC" left in it.
    /// </summary>
    [Fact]
    public void ACoverageNote_IsComposedInTheBrowsersZone_FromTheFields_NotNamedInUtc()
    {
        var answer = CoverageAnswer();
        if (!WebRangeKeptHistoryBehaviourTests.TryRun("floorLocal:" + NewYork, out var r, answer.ToJsonString())) return;

        Assert.NotEqual(0, r.GetProperty("tzOffset").GetInt32());
        var notice = Assert.Single(Strings(r, "notices"));
        Assert.Equal(ThePagesSentence(answer, r.GetProperty("local")), notice);
        Assert.DoesNotContain("UTC", notice, StringComparison.Ordinal);
        Assert.Empty(Strings(r, "errors"));
    }

    [Fact]
    public async Task ACappedListNote_IsComposedInTheBrowsersZone_FromTheFields_NotNamedInUtc()
    {
        var ct = TestContext.Current.CancellationToken;
        var answered = await WebDataStartNote.AddAsync(null!, "get_waiting_tasks", "sql01", 48, WindowEnd, CappedTasks, null, ct);
        if (!WebRangeKeptHistoryBehaviourTests.TryRun("floorLocal:" + NewYork, out var r, answered)) return;

        var sentence = JsonNode.Parse(answered)!["truncation_note"]!.GetValue<string>();
        Assert.NotEqual(0, r.GetProperty("tzOffset").GetInt32());
        var notice = Assert.Single(Strings(r, "notices"));
        Assert.Equal(ThePagesSentence(JsonNode.Parse(answered)!.AsObject(), r.GetProperty("local")), notice);
        Assert.DoesNotContain("UTC", notice, StringComparison.Ordinal);
    }

    /// <summary>
    /// #4966: Darling's capped lists print where their rows stop as UTC with the Z (the shared formatter), where they used
    /// to print the store's naive form. The web reads either: the field is read as UTC both ways, so the note, the
    /// instants beside it and the page's composition in the browser's zone are what the naive answer gave, and
    /// <c>effective_start</c> keeps the tool's own text.
    /// </summary>
    [Fact]
    public async Task ACappedList_WhoseOldestRowIsStampedUtc_ReadsAsTheNaiveOneDid_OnTheServerAndOnThePage()
    {
        var ct = TestContext.Current.CancellationToken;
        var stamped = CappedTasks.Replace("2026-01-02T12:30:00.0000000\"", "2026-01-02T12:30:00.0000000Z\"", StringComparison.Ordinal);
        Assert.NotEqual(CappedTasks, stamped);

        var naiveAnswered = await WebDataStartNote.AddAsync(null!, "get_waiting_tasks", "sql01", 48, WindowEnd, CappedTasks, null, ct);
        var answered = await WebDataStartNote.AddAsync(null!, "get_waiting_tasks", "sql01", 48, WindowEnd, stamped, null, ct);

        var naive = Assert.IsType<JsonObject>(JsonNode.Parse(naiveAnswered));
        var answer = Assert.IsType<JsonObject>(JsonNode.Parse(answered));
        Assert.Equal("2026-01-02T12:30:00.0000000Z", answer["effective_start"]?.GetValue<string>());
        foreach (var key in new[] { "truncation_note", "oldest_shown_utc", "window_start_utc", "window_end_utc" })
        {
            Assert.Equal(naive[key]?.GetValue<string>(), answer[key]?.GetValue<string>());
        }

        if (!WebRangeKeptHistoryBehaviourTests.TryRun("floorLocal:" + NewYork, out var r, answered)) return;

        var sentence = answer["truncation_note"]!.GetValue<string>();
        var notice = Assert.Single(Strings(r, "notices"));
        Assert.Equal(ThePagesSentence(JsonNode.Parse(answered)!.AsObject(), r.GetProperty("local")), notice);
        Assert.DoesNotContain("UTC", notice, StringComparison.Ordinal);
    }

    /// <summary>A note whose answer lacks an instant (an older server, another reader), or carries one the page cannot
    /// read, is drawn as the server sent it: the sentence, in UTC. Better a note in UTC than none.</summary>
    [Fact]
    public void ANoteWithoutAllItsFields_IsDrawnAsTheServerSentIt()
    {
        var none = CoverageAnswer();
        none.Remove("data_start_utc");
        none.Remove("window_start_utc");
        none.Remove("window_end_utc");
        var partial = CoverageAnswer();
        partial.Remove("window_end_utc");
        var unreadable = CoverageAnswer();
        unreadable["data_start_utc"] = "not a time";

        foreach (var answer in new[] { none, partial, unreadable })
        {
            if (!WebRangeKeptHistoryBehaviourTests.TryRun("floorLocal:" + NewYork, out var r, answer.ToJsonString())) return;
            Assert.Equal(StartOfSentence(answer["truncation_note"]!.GetValue<string>()), Assert.Single(Strings(r, "notices")));
        }
    }

    /// <summary>
    /// The Queries tab's window notes (#4231) get the same clock. Two of the Queries reads word their note with no time in
    /// it; the Query Store note names the instant its history starts when the interval table served it, as the
    /// <c>effective_start</c> the answer carries. The page shows that instant in the browser's zone, on the descriptor grid
    /// and on the Top Queries composite, and the MCP answer's own text (in UTC) is not touched. The note is the one the
    /// tool serves (#4966), so the instant it names is the field's exact text, Z included: that is what the page finds.
    /// </summary>
    [Fact]
    public void TheQueryStoreNote_NamesItsInstantInTheBrowsersZone_OnTheGridAndOnTheTopQueriesComposite()
    {
        var effectiveStart = new DateTime(2026, 1, 2, 0, 0, 0, DateTimeKind.Unspecified);
        var stamp = PerformanceMonitor.Common.McpHelpers.FormatEffectiveStart(effectiveStart);
        var note = PerformanceMonitor.Darling.Service.Mcp.DarlingMcpDataTools.QueryStoreTableNote(effectiveStart, QueryStoreIntervalWide.WideStartBound.FilledSince);
        Assert.Contains(stamp, note, StringComparison.Ordinal);
        var answer = new JsonObject
        {
            ["queries"] = new JsonArray(new JsonObject { ["query_id"] = 1, ["query_text"] = "select 1" }),
            ["window_truncated"] = true,
            ["effective_start"] = stamp,
            ["truncation_note"] = note,
        };

        foreach (var scenario in new[] { "queryStoreLocal", "topQueriesLocal" })
        {
            if (!WebRangeKeptHistoryBehaviourTests.TryRun(scenario + ":" + NewYork, out var r, answer.ToJsonString())) return;

            var notice = Assert.Single(Strings(r, "notices"));
            Assert.Equal(note.Replace(stamp, r.GetProperty("local").GetProperty(stamp).GetString()!, StringComparison.Ordinal), notice);
            Assert.DoesNotContain(stamp, notice, StringComparison.Ordinal);
        }
    }

    [Fact]
    public void AQueriesNoteThatNamesNoInstant_IsDrawnAsSent()
    {
        const string Sent = "The window reaches further back than this server's raw query_stats retains (or this server has been monitored for less time than that), so the older part of it was not read.";
        /* #9116: the page says the raw statistics table in its own words (plain-text.js); the rest of the sentence is drawn as sent. */
        const string Note = "The window reaches further back than this server's raw query statistics retains (or this server has been monitored for less time than that), so the older part of it was not read.";
        var answer = new JsonObject
        {
            ["queries"] = new JsonArray(new JsonObject { ["query_id"] = 1, ["query_text"] = "select 1" }),
            ["window_truncated"] = true,
            ["effective_start"] = "2026-01-02T00:00:00.0000000",
            ["truncation_note"] = Sent,
        };

        foreach (var scenario in new[] { "queryStoreLocal", "topQueriesLocal" })
        {
            if (!WebRangeKeptHistoryBehaviourTests.TryRun(scenario + ":" + NewYork, out var r, answer.ToJsonString())) return;
            Assert.Equal("Older data in this range was not read.More detail" + Note, Assert.Single(Strings(r, "notices")));
        }
    }

    /// <summary>#13185: a past range that ends before the server was added says so for any read, listed here or not, and asks the store nothing.</summary>
    [Theory]
    [InlineData("get_blocking", "unavailable")]
    [InlineData("get_pg_column_stats", "empty")]
    [InlineData("get_a_read_nobody_listed", "empty")]
    public async Task ARangeBeforeTheServerWasAdded_NamesTheDate_AndKeepsTheReadsText(string read, string status)
    {
        await using var postgres = NeverConnects();
        var own = "{\"status\":\"" + status + "\",\"message\":\"The read's own text.\"}";

        var answer = JsonNode.Parse(await WebDataStartNote.AddAsync(
            postgres, read, "sql01", 24, WindowEnd, own, null, Cancelled, Utc(2026, 1, 4, 5)))!;

        var line = answer["hints"]!["range_line"]!.GetValue<string>();
        Assert.Contains("2026-01-04 05:00:00 UTC", line, StringComparison.Ordinal);
        Assert.StartsWith(line, answer["message"]!.GetValue<string>(), StringComparison.Ordinal);
        Assert.Contains("The read's own text.", answer["message"]!.GetValue<string>(), StringComparison.Ordinal);
        Assert.Equal("unavailable", answer["status"]!.GetValue<string>());
    }

    /// <summary>#13185: rows, a setup step, runs or samples in the range, an unknown date and a range that reaches the added date keep the read's own answer.</summary>
    [Theory]
    [InlineData("{\"server\":\"sql01\",\"rows\":[1]}", 4)]
    [InlineData("{\"status\":\"precondition\",\"message\":\"x\"}", 4)]
    [InlineData("{\"status\":\"unavailable\",\"message\":\"x\",\"hints\":{\"reason\":\"extension_missing\"}}", 4)]
    [InlineData("{\"status\":\"empty\",\"message\":\"x\",\"hints\":{\"window_state\":\"all_clear\"}}", 4)]
    [InlineData("{\"status\":\"empty\",\"message\":\"x\",\"hints\":{\"samples_in_window\":3}}", 4)]
    [InlineData("{\"status\":\"unavailable\",\"message\":\"x\"}", null)]
    [InlineData("{\"status\":\"unavailable\",\"message\":\"x\"}", 2)]
    public async Task AnAnswerWithAnotherReason_IsNotPutDownToTheAddedDate(string own, int? addedDay)
    {
        await using var postgres = NeverConnects();
        DateTime? added = addedDay is { } day ? Utc(2026, 1, day) : null;

        Assert.Same(own, await WebDataStartNote.AddAsync(postgres, "get_a_read_nobody_listed", "sql01", 24, WindowEnd, own, null, Cancelled, added));
    }

    /// <summary>#13185: a past range of a listed read that names another reason keeps its answer, and the store is not asked where the data starts.</summary>
    [Theory]
    [InlineData("\"reason\":\"extension_missing\"")]
    [InlineData("\"window_state\":\"every_run_failed\"")]
    [InlineData("\"samples_in_window\":3")]
    public async Task APastRangeWithAnotherReason_IsNotPutDownToTheDataStart(string hint)
    {
        await using var postgres = NeverConnects();
        var own = "{\"status\":\"unavailable\",\"message\":\"x\",\"hints\":{" + hint + "}}";

        Assert.Same(own, await WebDataStartNote.AddAsync(postgres, "get_memory_grants", "sql01", 1, WindowEnd, own, null, Cancelled));

        /* Without the reason the same range asks the store. */
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => WebDataStartNote.AddAsync(
            postgres, "get_memory_grants", "sql01", 1, WindowEnd, "{\"status\":\"unavailable\",\"message\":\"x\"}", null, Cancelled));
    }
}
