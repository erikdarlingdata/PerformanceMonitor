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
using System.Text.Json.Nodes;
using System.Threading.Tasks;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: reads only the scratch database McpEveryReadStore mints. */
/// <summary>
/// #14514: what the MCP server answers about a server nothing has been collected from for weeks. Every call is a <c>tools/call</c>, so it
/// passes the filters a client's call does.
/// </summary>
[Collection("gap-cache-serial")]
[Trait("Covers", "AllMcpTools")]
public sealed class McpOfflineServerAnswersLiveTests : IClassFixture<McpEveryReadStore>
{
    private static readonly (string Engine, string Tool)[] CollectedReads =
    [
        (McpEveryReadStore.SqlServer, "get_wait_stats"), (McpEveryReadStore.SqlServer, "get_memory_stats"),
        (McpEveryReadStore.SqlServer, "get_query_store_top"), (McpEveryReadStore.SqlServer, "get_object_locking"),
        (McpEveryReadStore.SqlServer, "get_trace_flags"), (McpEveryReadStore.SqlServer, "get_blocking"),
        (McpEveryReadStore.Postgres, "get_pg_database_stats"),
    ];

    /// <summary>Answers <c>unavailable</c> when the store's own settings row is missing, which no server's state explains.</summary>
    private const string StoreSettingsRead = "get_alert_settings";

    private readonly McpEveryReadStore _store;

    public McpOfflineServerAnswersLiveTests(McpEveryReadStore store) => _store = store;

    [Fact]
    public async Task AnOfflineServer_IsNamedOffline_ByEveryReadThatFoundNoCollectedData()
    {
        Assert.SkipWhen(!_store.Available, McpEveryReadStore.SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var servers = new Dictionary<string, string>();
        foreach (var engine in new[] { McpEveryReadStore.SqlServer, McpEveryReadStore.Postgres })
        {
            servers[engine] = await _store.AddServerLastCollectedAsync(engine, "gone", DateTime.UtcNow.AddDays(-20), ct);
        }

        foreach (var (engine, tool) in CollectedReads)
        {
            var answer = await CallAsync(tool, servers[engine]);
            Assert.True(SaysOffline(answer, servers[engine]), $"{tool}: {answer.ToJsonString()}");
        }

        var wrong = new List<string>();
        foreach (var tool in _store.Tools.Where(t => t.Takes("server_name") && t.Name != StoreSettingsRead))
        {
            foreach (var server in servers.Values)
            {
                var answer = await _store.CallAsync(tool.Name, _store.Arguments(tool, server, 24, DateTime.UtcNow));
                if (answer.Status == "unavailable" && !SaysOffline(JsonNode.Parse(answer.Text)!.AsObject(), server))
                {
                    wrong.Add($"{tool.Name}: {answer.Text[..Math.Min(300, answer.Text.Length)]}");
                }
            }
        }

        Assert.True(wrong.Count == 0, string.Join("\n", wrong));
    }

    [Fact]
    public async Task AnOfflineServer_KeepsEmpty_ForReadsOfSettingsAndTheStoresOwnRecords()
    {
        Assert.SkipWhen(!_store.Available, McpEveryReadStore.SkipReason);
        var server = await _store.AddServerLastCollectedAsync(
            McpEveryReadStore.SqlServer, "settings", DateTime.UtcNow.AddDays(-20), TestContext.Current.CancellationToken);

        foreach (var tool in new[] { "get_identity_capacity_exclusions", "get_maintenance_jobs", "get_agent_permissions", "get_agent_activity", "get_slow_reads" })
        {
            var answer = await CallAsync(tool, server);
            Assert.True((string?)answer["status"] == "empty" && !answer.ToJsonString().Contains("is offline", StringComparison.Ordinal), $"{tool}: {answer.ToJsonString()}");
        }
    }

    [Fact]
    public async Task ARangeInsideCollectedHistory_AndAnOnlineServer_KeepTheReadsOwnAnswer()
    {
        Assert.SkipWhen(!_store.Available, McpEveryReadStore.SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var lastRun = DateTime.UtcNow.AddDays(-5);
        var gone = await _store.AddServerLastCollectedAsync(McpEveryReadStore.SqlServer, "history", lastRun, ct);
        var online = await _store.AddServerLastCollectedAsync(McpEveryReadStore.SqlServer, "online", DateTime.UtcNow, ct);

        foreach (var tool in new[] { "get_wait_stats", "get_query_store_top", "get_blocking" })
        {
            var inside = await CallAsync(tool, gone, ("hours_back", 4), ("as_of", McpEveryReadStore.AsOfText(lastRun.AddHours(-2))));
            Assert.True((string?)inside["status"] is "empty" or "unavailable", $"{tool}: {inside.ToJsonString()}");
            Assert.DoesNotContain("offline", inside.ToJsonString(), StringComparison.Ordinal);

            /* The same call past the last collection, so the range is what decides. */
            var past = await CallAsync(tool, gone, ("hours_back", 4), ("as_of", McpEveryReadStore.AsOfText(lastRun.AddDays(2))));
            Assert.True(SaysOffline(past, gone), $"{tool}: {past.ToJsonString()}");
        }

        foreach (var (_, tool) in CollectedReads.Where(r => r.Engine == McpEveryReadStore.SqlServer))
        {
            var answer = await CallAsync(tool, online);
            Assert.True((string?)answer["status"] is "empty" or "unavailable", $"{tool}: {answer.ToJsonString()}");
            Assert.DoesNotContain("offline", answer.ToJsonString(), StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task AnEndTheCallNames_Decides_WhenTheReadNotesAWindowEndingNow()
    {
        Assert.SkipWhen(!_store.Available, McpEveryReadStore.SkipReason);
        var lastRun = DateTime.UtcNow.AddDays(-5);
        var gone = await _store.AddServerLastCollectedAsync(McpEveryReadStore.SqlServer, "trend", lastRun, TestContext.Current.CancellationToken);

        var inside = await CallAsync("get_pvs_stats", gone, ("trend_hours_back", 24), ("as_of", McpEveryReadStore.AsOfText(lastRun.AddHours(-2))));
        Assert.True((string?)inside["status"] is "empty" or "unavailable", inside.ToJsonString());
        Assert.DoesNotContain("offline", inside.ToJsonString(), StringComparison.Ordinal);

        var endsNow = await CallAsync("get_pvs_stats", gone, ("trend_hours_back", 24));
        Assert.True(SaysOffline(endsNow, gone), endsNow.ToJsonString());
    }

    [Fact]
    public async Task APastRangeOrInstant_InTheToolsOwnSpelling_KeepsTheReadsAnswer()
    {
        Assert.SkipWhen(!_store.Available, McpEveryReadStore.SkipReason);
        var lastRun = DateTime.UtcNow.AddDays(-5);
        var gone = await _store.AddServerLastCollectedAsync(McpEveryReadStore.SqlServer, "spelling", lastRun, TestContext.Current.CancellationToken);
        static string Spaced(DateTime at) => McpEveryReadStore.AsOfText(at).Replace('T', ' ');
        var instant = McpEveryReadStore.AsOfText(lastRun.AddHours(-2));

        var wrong = new List<string>();
        foreach (var (tool, also) in new (string, (string, object)[])[]
        {
            ("analyze_window", [("area", "tempdb"), ("start_utc", Spaced(lastRun.AddHours(-4))), ("end_utc", Spaced(lastRun.AddHours(-2)))]),
            ("get_active_queries", [("collection_time", instant)]),
            ("get_active_query_plan_xml", [("collection_time", instant), ("session_id", 51)]),
        })
        {
            var answer = await CallAsync(tool, gone, also);
            if ((string?)answer["status"] is not ("empty" or "unavailable") || answer.ToJsonString().Contains("offline", StringComparison.Ordinal))
            {
                wrong.Add($"{tool}: {answer.ToJsonString()}");
            }
        }

        Assert.True(wrong.Count == 0, string.Join("\n", wrong));
    }

    [Fact]
    public async Task AConnectThatFailedAfterTheRangeEnded_DoesNotMakeTheRangeOffline()
    {
        Assert.SkipWhen(!_store.Available, McpEveryReadStore.SkipReason);
        var lastRun = DateTime.UtcNow.AddHours(-2);
        var gone = await _store.AddServerLastCollectedAsync(
            McpEveryReadStore.SqlServer, "connect", lastRun, TestContext.Current.CancellationToken, connectDownSinceUtc: lastRun.AddMinutes(5));

        foreach (var tool in new[] { "get_wait_stats", "get_blocking", "get_ag_health" })
        {
            var before = await CallAsync(tool, gone, ("as_of", McpEveryReadStore.AsOfText(lastRun.AddMinutes(2))));
            Assert.True((string?)before["status"] is "empty" or "unavailable", $"{tool}: {before.ToJsonString()}");
            Assert.DoesNotContain("offline", before.ToJsonString(), StringComparison.Ordinal);

            /* Ten minutes after the last collection its age alone is not offline, so the failed connect is what decides. */
            var after = await CallAsync(tool, gone, ("as_of", McpEveryReadStore.AsOfText(lastRun.AddMinutes(10))));
            Assert.True(SaysOffline(after, gone), $"{tool}: {after.ToJsonString()}");

            var endsNow = await CallAsync(tool, gone);
            Assert.True(SaysOffline(endsNow, gone), $"{tool}: {endsNow.ToJsonString()}");
            Assert.Contains("cannot connect", (string?)endsNow["message"], StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task AnAnswerThatNamesRecordedRows_KeepsWhatItSays_BehindTheOfflineSentence()
    {
        Assert.SkipWhen(!_store.Available, McpEveryReadStore.SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var lastRun = DateTime.UtcNow.AddHours(-6);
        var earlier = DateTime.SpecifyKind(lastRun.AddHours(-2), DateTimeKind.Unspecified);
        var sql = await _store.AddServerLastCollectedAsync(McpEveryReadStore.SqlServer, "recorded", lastRun, ct);
        var pg = await _store.AddServerLastCollectedAsync(McpEveryReadStore.Postgres, "recorded", lastRun, ct);
        await _store.ExecuteAsync(@"
INSERT INTO collect.procedure_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, sql_handle, delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
SELECT 14514000 + n, $2, server_id, server_name, 'AppDb', 'dbo', 'Proc' || n, 'handle' || n, 1000, 1000, 5, 3600
FROM collect.servers CROSS JOIN generate_series(1, 3) AS n WHERE server_name = $1", ct, sql, earlier);
        await _store.ExecuteAsync(@"
INSERT INTO collect.pg_replication_slot_stats (collection_id, collection_time, server_id, server_name, slot_name, slot_type, plugin, database_name, is_active, is_temporary, two_phase, wal_status, safe_wal_size_bytes, retained_wal_bytes, conflicting)
SELECT 14514010, $2, server_id, server_name, 'abandoned', 'logical', 'pgoutput', 'appdb', FALSE, FALSE, FALSE, 'reserved', -1, 50000000000, FALSE
FROM collect.servers WHERE server_name = $1", ct, pg, earlier);
        await _store.ExecuteAsync(@"
INSERT INTO collect.pg_database_stats (collection_id, collection_time, server_id, server_name, database_name, xact_commit, xact_rollback, blks_read, blks_hit, temp_files, temp_bytes, deadlocks)
SELECT 14514020 + n, $2::timestamp + n * interval '1 hour', server_id, server_name, 'appdb', 100, 0, 100, 9000, 0, 0, n * 3
FROM collect.servers CROSS JOIN generate_series(0, 1) AS n WHERE server_name = $1", ct, pg, earlier);

        var page = await CallAsync("get_top_procedures_by_cpu", sql, ("offset", 50));
        var slots = await CallAsync("get_pg_replication_slots", pg);
        var deadlocks = await CallAsync("get_pg_deadlocks", pg);
        TestContext.Current.TestOutputHelper?.WriteLine(string.Join("\n", page.ToJsonString(), slots.ToJsonString(), deadlocks.ToJsonString()));

        foreach (var (answer, server) in new[] { (page, sql), (slots, pg), (deadlocks, pg) })
        {
            Assert.True(SaysOffline(answer, server), answer.ToJsonString());
            Assert.DoesNotContain("Nothing was recorded", answer.ToJsonString(), StringComparison.Ordinal);
        }

        Assert.EndsWith("the read answered: No procedures past offset 50: the window holds 3.", (string?)page["message"], StringComparison.Ordinal);
        Assert.StartsWith(lastRun.ToString("yyyy-MM-dd'T'HH:mm:ss", CultureInfo.InvariantCulture), (string?)page["collected_through"], StringComparison.Ordinal);

        Assert.Equal("abandoned", (string?)Assert.Single(slots["omitted_slots"]!.AsArray()));
        Assert.Contains("abandoned", (string?)slots["finding"], StringComparison.Ordinal);
        Assert.EndsWith(McpHelpers.MissingDataSentence, (string?)slots["message"], StringComparison.Ordinal);

        Assert.Contains($"The server counted 3 deadlocks on {pg}", (string?)deadlocks["message"], StringComparison.Ordinal);
        Assert.Contains("database appdb: 3; last rise seen at ", (string?)deadlocks["message"], StringComparison.Ordinal);

        /* The newest trace_flags run found none: a dated zero, which is a finding and not missing data. */
        var flags = await CallAsync("get_trace_flags", sql);
        Assert.True(SaysOffline(flags, sql), flags.ToJsonString());
        var own = ((string?)flags["message"])!.Split(McpHelpers.ReadAnsweredOpening);
        Assert.True(own.Length == 2 && own[1].Contains(lastRun.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture), StringComparison.Ordinal), flags.ToJsonString());
        Assert.DoesNotContain("missing data", flags.ToJsonString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task ARangeBeforeTheServerWasAdded_IsNotCalledOffline_WhenItsFirstCollectionFailed()
    {
        Assert.SkipWhen(!_store.Available, McpEveryReadStore.SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var now = DateTime.UtcNow;
        var server = await _store.AddServerLastCollectedAsync(McpEveryReadStore.SqlServer, "new", now, ct);
        await _store.ExecuteAsync("DELETE FROM collect.collection_log WHERE server_name = $1 AND collection_time < $2", ct,
            server, DateTime.SpecifyKind(now.AddMinutes(-30), DateTimeKind.Unspecified));
        await _store.ExecuteAsync("UPDATE collect.collection_log SET status = 'ERROR', error_message = 'login failed' WHERE server_name = $1", ct, server);
        await _store.ExecuteAsync("UPDATE collect.servers SET created_date = $2 WHERE server_name = $1", ct,
            server, DateTime.SpecifyKind(now.AddMinutes(-30), DateTimeKind.Unspecified));

        foreach (var tool in new[] { "get_wait_stats", "get_memory_trend", "get_cpu_scheduler_pressure" })
        {
            var yesterday = await CallAsync(tool, server, ("hours_back", 4), ("as_of", McpEveryReadStore.AsOfText(now.AddDays(-1))));
            Assert.True((string?)yesterday["status"] == "unavailable" && !yesterday.ToJsonString().Contains("offline", StringComparison.Ordinal), $"{tool}: {yesterday.ToJsonString()}");
            /* get_wait_stats has its own words for a range without data, so the time the server was added decides there. */
            Assert.True(tool == "get_wait_stats" || WatchedRange.IsAddedAfterRange((string?)yesterday["message"]), $"{tool}: {yesterday.ToJsonString()}");

            var today = await CallAsync(tool, server, ("hours_back", 4));
            Assert.True(SaysOffline(today, server), $"{tool}: {today.ToJsonString()}");
        }
    }

    [Fact]
    public async Task AnOnlineServersEmptyAnswer_NamesItsOwnCollectorsNewestRun_AndASentenceWhenTheRangeEndsLater()
    {
        Assert.SkipWhen(!_store.Available, McpEveryReadStore.SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var now = DateTime.UtcNow;
        var server = await _store.AddServerLastCollectedAsync(McpEveryReadStore.SqlServer, "hourly", now.AddMinutes(-1), ct);
        /* The hourly collector last ran 40 minutes ago. Every other collector ran a minute ago. */
        await _store.ExecuteAsync(
            "UPDATE collect.collection_log SET collection_time = collection_time - interval '39 minutes' WHERE server_name = $1 AND collector_name = 'server_config'", ct, server);
        await SeedOneConfigCaptureAsync(server, now.AddHours(-5), ct);

        var changes = await CallAsync("get_server_config_changes", server, ("hours_back", 4));
        var hourly = now.AddMinutes(-40).ToString("yyyy-MM-dd'T'HH:mm:ss", CultureInfo.InvariantCulture);
        Assert.Equal("empty", (string?)changes["status"]);
        Assert.StartsWith(hourly, (string?)changes["newest_collection_at"], StringComparison.Ordinal);
        Assert.EndsWith($" Activity after the last collection at {hourly}Z is not in this answer yet.", (string?)changes["message"], StringComparison.Ordinal);

        var timeouts = await CallAsync("get_client_timeouts", server, ("hours_back", 4));
        Assert.Equal("empty", (string?)timeouts["status"]);
        Assert.StartsWith(now.AddMinutes(-1).ToString("yyyy-MM-dd'T'HH:mm:ss", CultureInfo.InvariantCulture), (string?)timeouts["newest_collection_at"], StringComparison.Ordinal);

        var past = await CallAsync("get_server_config_changes", server, ("hours_back", 2), ("as_of", McpEveryReadStore.AsOfText(now.AddHours(-3))));
        Assert.Equal("empty", (string?)past["status"]);
        Assert.StartsWith(hourly, (string?)past["newest_collection_at"], StringComparison.Ordinal);
        Assert.DoesNotContain("not in this answer yet", (string?)past["message"], StringComparison.Ordinal);
    }

    [Fact]
    public async Task AnEmptyBlockingAnswer_IsDatedByTheNewerOfItsTwoFeeds()
    {
        Assert.SkipWhen(!_store.Available, McpEveryReadStore.SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var now = DateTime.UtcNow;
        var server = await _store.AddServerLastCollectedAsync(McpEveryReadStore.SqlServer, "twocollectors", now.AddMinutes(-1), ct);
        Task AgeAsync(string by) => _store.ExecuteAsync(
            $"UPDATE collect.collection_log SET collection_time = collection_time - interval '{by}' WHERE server_name = $1 AND collector_name = 'dmv_blocking_snapshot'", ct, server);
        async Task DatedAtAsync(DateTime at)
        {
            var second = at.ToString("yyyy-MM-dd'T'HH:mm:ss", CultureInfo.InvariantCulture);
            var blocking = await CallAsync("get_blocking", server, ("hours_back", 4));
            Assert.True((string?)blocking["status"] == "empty", blocking.ToJsonString());
            Assert.StartsWith(second, (string?)blocking["newest_collection_at"], StringComparison.Ordinal);
            Assert.EndsWith($" Activity after the last collection at {second}Z is not in this answer yet.", (string?)blocking["message"], StringComparison.Ordinal);
        }

        /* The reports ran to the end, and either collector shows blocking. */
        await AgeAsync("20 minutes");
        await DatedAtAsync(now.AddMinutes(-1));
        await AgeAsync("3 days");
        await DatedAtAsync(now.AddMinutes(-1));

        /* Stored findings are on analysis time: one newer than the newest wait sample is in the answer, so that sample does not date it. */
        await _store.ExecuteAsync(@"
INSERT INTO collect.analysis_findings (finding_id, analysis_time, server_id, server_name, database_name, severity, confidence, category, story_path, story_path_hash, story_text, root_fact_key, fact_count)
SELECT server_id::bigint * 1000000, $2, server_id, server_name, 'AppDb', 0.8, 0.6, 'queries', 'path', 'hash', 'story', 'LATER_FACT', 2
FROM collect.servers WHERE server_name = $1", ct, server, DateTime.SpecifyKind(now, DateTimeKind.Unspecified));
        var findings = await CallAsync("get_analysis_findings", server, ("hours_back", 4), ("root_fact", "NO_SUCH_FACT"));
        Assert.Contains("LATER_FACT", findings.ToJsonString(), StringComparison.Ordinal);
        foreach (var answer in new[] { findings, await CallAsync("get_alert_history", server, ("hours_back", 4)) })
        {
            Assert.True((string?)answer["status"] == "empty" && !answer.ContainsKey("newest_collection_at"), answer.ToJsonString());
            Assert.DoesNotContain("not in this answer yet", (string?)answer["message"], StringComparison.Ordinal);
        }

        /* The server went offline before the finding was written. */
        await _store.ExecuteAsync("UPDATE collect.collection_log SET collection_time = collection_time - interval '3 hours' WHERE server_name = $1", ct, server);
        findings = await CallAsync("get_analysis_findings", server, ("hours_back", 4), ("root_fact", "NO_SUCH_FACT"));
        Assert.Contains("LATER_FACT", findings.ToJsonString(), StringComparison.Ordinal);
        foreach (var answer in new[] { findings, await CallAsync("get_alert_history", server, ("hours_back", 4)) })
        {
            Assert.True(SaysOffline(answer, server), answer.ToJsonString());
            Assert.False(answer.ContainsKey("collected_through") || answer.ContainsKey("collected_through_note"), answer.ToJsonString());
        }
    }

    /// <summary>The collectors that hold these reads' data ran a minute ago, and every other one, which a read can ask to qualify it, three hours ago.</summary>
    [Fact]
    public async Task AnEmptyAnswer_IsDatedByTheCollectorThatHoldsItsData_NotByAnOlderSupportingOne()
    {
        Assert.SkipWhen(!_store.Available, McpEveryReadStore.SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var wrong = new List<string>();
        foreach (var (engine, holders, tools) in new (string, string[], string[])[]
        {
            (McpEveryReadStore.SqlServer,
                ["query_store", "query_stats", "procedure_stats", "plan_correction", "job_history", "index_object_stats", "default_trace_events"],
                ["get_query_store_top", "get_query_store_aborts", "get_query_store_duration_trend", "get_query_store_query_history", "get_top_queries_by_cpu",
                    "get_top_procedures_by_cpu", "get_plan_corrections", "get_job_history", "get_object_locking", "get_default_trace_events"]),
            (McpEveryReadStore.Postgres,
                ["pg_deadlocks", "pg_database_stats", "pg_io_stats", "pg_log_events", "pg_function_stats", "pg_column_stats", "pg_plan_capture", "pg_wait_sampling",
                    "pg_wait_insights", "pg_index_gaps", "pg_predicate_stats"],
                ["get_pg_deadlocks", "get_pg_io_stats", "get_pg_log_summary", "get_pg_top_functions", "get_pg_column_stats", "get_pg_plans", "get_pg_wait_sampling",
                    "get_pg_index_gaps", "get_pg_index_candidates"]),
        })
        {
            var now = DateTime.UtcNow;
            var server = await _store.AddServerLastCollectedAsync(engine, "supporting", now.AddMinutes(-1), ct);
            await _store.ExecuteAsync(
                "UPDATE collect.collection_log SET collection_time = collection_time - interval '3 hours' WHERE server_name = $1 AND collector_name <> ALL($2)", ct, server, holders);
            var expected = now.AddMinutes(-1).ToString("yyyy-MM-dd'T'HH:mm:ss", CultureInfo.InvariantCulture);
            foreach (var tool in _store.Tools.Where(t => tools.Contains(t.Name)))
            {
                var answer = JsonNode.Parse((await _store.CallAsync(tool.Name, _store.Arguments(tool, server, 24, DateTime.UtcNow))).Text)!.AsObject();
                if ((string?)answer["status"] != "empty" || (string?)answer["newest_collection_at"] is not { } at || !at.StartsWith(expected, StringComparison.Ordinal))
                {
                    wrong.Add($"{tool.Name}: {answer["newest_collection_at"]} {answer.ToJsonString()[..Math.Min(200, answer.ToJsonString().Length)]}");
                }
            }
        }

        Assert.True(wrong.Count == 0, string.Join("\n", wrong));
    }

    /// <summary>Every collector last ran at its own time. The answer is dated by the oldest of <paramref name="holders"/>, which is listed first,
    /// whether the other collectors ran later or earlier.</summary>
    [Theory]
    [InlineData(McpEveryReadStore.Postgres, "get_pg_query_detail", "pg_statement_stats", true, "queryid", "12345")]
    [InlineData(McpEveryReadStore.SqlServer, "get_query_store_clutter", "query_store_health,query_store", true, "database_name", "AppDb")]
    [InlineData(McpEveryReadStore.Postgres, "get_pg_index_gaps", "pg_index_gaps", false, "database_name", "AppDb")]
    [InlineData(McpEveryReadStore.Postgres, "get_pg_index_candidates", "pg_index_gaps,pg_predicate_stats", false, "database_name", "AppDb")]
    [InlineData(McpEveryReadStore.Postgres, "get_pg_top_functions", "pg_function_stats", false, "database_name", "AppDb")]
    [InlineData(McpEveryReadStore.SqlServer, "get_cpu_by_database", "query_stats", false, "hours_back", 4)]
    public async Task AnEmptyAnswer_IsDatedByTheCollectorsItIsAbout_WhenEveryCollectorRanAtItsOwnTime(
        string engine, string tool, string holders, bool othersRanLater, string argument, object value)
    {
        Assert.SkipWhen(!_store.Available, McpEveryReadStore.SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var newest = DateTime.UtcNow.AddMinutes(-1);
        var server = await _store.AddServerLastCollectedAsync(engine, "own-" + tool, newest, ct);
        var own = holders.Split(',');
        var others = CollectorCatalog.All.Select(c => c.Name).Except(own).ToArray();
        double OwnAge(int index) => (othersRanLater ? 1800 : 60) + 600 * (own.Length - 1 - index);
        await _store.ExecuteAsync(@"
UPDATE collect.collection_log AS l SET collection_time = l.collection_time - make_interval(secs => a.age)
FROM unnest($2::text[], $3::float8[]) AS a(name, age)
WHERE l.server_name = $1 AND l.collector_name = a.name", ct, server,
            own.Concat(others).ToArray(),
            own.Select((_, i) => OwnAge(i)).Concat(others.Select((_, i) => (othersRanLater ? 0 : 7200) + i * 5.0)).ToArray());

        var answer = await CallAsync(tool, server, (argument, value));

        Assert.True((string?)answer["status"] == "empty", answer.ToJsonString());
        Assert.StartsWith(newest.AddSeconds(-OwnAge(0)).ToString("yyyy-MM-dd'T'HH:mm:ss", CultureInfo.InvariantCulture),
            (string?)answer["newest_collection_at"], StringComparison.Ordinal);
    }

    /// <summary>A window past raw retention is read from the hourly rollup of <c>query_stats</c>, whose name has a word between the table's and <c>_hourly</c>.</summary>
    [Fact]
    public async Task AnEmptyAnswerReadFromAnHourlyRollup_IsDatedByTheRollupsCollector_AndOfflineOnAnOfflineServer()
    {
        Assert.SkipWhen(!_store.Available, McpEveryReadStore.SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var now = DateTime.UtcNow;
        static DateTime Naive(DateTime at) => DateTime.SpecifyKind(at, DateTimeKind.Unspecified);
        var store = new McpEveryReadStore { WithRollups = true };
        try
        {
            await store.InitializeAsync();
            /* Another server's rows put the rollups' first hour before the window. */
            await store.ExecuteAsync(@"
INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, sql_handle, plan_handle,
                                 query_text, delta_execution_count, delta_worker_time, delta_elapsed_time, sample_interval_seconds)
SELECT server_id::bigint * 1000000 + 900000, $2, server_id, server_name, 'AppDb', '0xA1', '0xPLAN', '0xH1', '0xP1', 'SELECT 1', 5, 1000, 2000, 300
FROM collect.servers WHERE server_name = $1", ct, McpEveryReadStore.ServerName(McpEveryReadStore.SqlServer, McpEveryReadStore.Full), Naive(now.AddDays(-10)));
            foreach (var view in new[] { "query_stats_hourly", "query_stats_io_hourly" })
            {
                await store.ExecuteAsync($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", ct, Naive(now.AddDays(-11)), Naive(now.AddHours(-1)));
            }

            async Task<(string Server, JsonObject Answer)> ReadAsync(string label, DateTime lastRun)
            {
                var server = await store.AddServerLastCollectedAsync(McpEveryReadStore.SqlServer, label, lastRun, ct);
                await store.ExecuteAsync("UPDATE collect.servers SET created_date = $2 WHERE server_name = $1", ct, server, Naive(now.AddDays(-20)));
                await store.ExecuteAsync(@"
INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
SELECT s.server_id::bigint * 1000000 - 500000 - row_number() OVER (), s.server_id, s.server_name, c.name, t.at, 100, 'SUCCESS', 0
FROM collect.servers s CROSS JOIN unnest(ARRAY['query_stats', 'procedure_stats']) c(name)
CROSS JOIN generate_series($2::timestamp - interval '10 days', $2::timestamp - interval '25 hours', interval '1 hour') t(at)
WHERE s.server_name = $1", ct, server, Naive(lastRun));
                await store.ExecuteAsync(
                    "DELETE FROM collect.collection_log WHERE server_name = $1 AND collector_name = 'query_stats' AND collection_time > $2", ct, server, Naive(lastRun.AddMinutes(-30)));
                var arguments = new Dictionary<string, object?> { ["server_name"] = server, ["hours_back"] = 168 };
                return (server, JsonNode.Parse((await store.CallAsync("get_cpu_by_database", arguments)).Text)!.AsObject());
            }

            var (_, online) = await ReadAsync("rollup-online", now.AddMinutes(-1));
            Assert.True((string?)online["status"] == "empty", online.ToJsonString());
            Assert.Equal("hourly", (string?)online["hints"]?["statements_window"]?["tier"]);
            Assert.True(((string?)online["newest_collection_at"])?.StartsWith(
                now.AddMinutes(-61).ToString("yyyy-MM-dd'T'HH:mm:ss", CultureInfo.InvariantCulture), StringComparison.Ordinal) == true, online.ToJsonString());

            var (gone, offline) = await ReadAsync("rollup-gone", now.AddDays(-2));
            Assert.True(SaysOffline(offline, gone), offline.ToJsonString());
        }
        finally
        {
            await store.DisposeAsync();
        }
    }

    [Theory]
    [InlineData("query_stats", "query_stats")]
    [InlineData("query_stats_host_hourly_built", "query_stats")]
    [InlineData("query_stats_io_daily_cnt", "query_stats")]
    [InlineData("procedure_stats_interval_hourly", "procedure_stats")]
    [InlineData("query_store_stats_corrected_daily", "query_store")]
    [InlineData("query_store_top_daily_built", "query_store")]
    [InlineData("query_store_clutter_plan_hourly", "query_store")]
    [InlineData("cpu_utilization_hourly", "cpu_utilization")]
    [InlineData("pg_cpu_utilization_hourly", "pg_cpu_utilization")]
    [InlineData("plan_regression_daily", "query_store")]
    [InlineData("query_heatmap_hourly", "query_stats")]
    [InlineData("pg_statement_fingerprint_hourly", "pg_statement_stats")]
    [InlineData("collection_log_hourly", null)]
    [InlineData("query_stats_extra", null)]
    public void ARollup_BelongsToTheCollectorOfTheDataItIsBuiltFrom(string relation, string? collector) =>
        Assert.Equal(collector is null ? [] : new[] { collector }, DarlingOfflineAnswerFilter.CollectorsOf(relation));

    [Fact]
    public async Task ConfigChanges_OnAnOfflineServerWithOneCapture_KeepsTheCountAndItsSentence()
    {
        Assert.SkipWhen(!_store.Available, McpEveryReadStore.SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var lastRun = DateTime.UtcNow.AddHours(-6);
        var server = await _store.AddServerLastCollectedAsync(McpEveryReadStore.SqlServer, "onecapture", lastRun, ct);
        await SeedOneConfigCaptureAsync(server, lastRun.AddHours(-1), ct);

        var changes = await CallAsync("get_server_config_changes", server);
        Assert.True(SaysOffline(changes, server), changes.ToJsonString());
        Assert.Equal(1, (int?)changes["hints"]?["snapshot_count"]);
        Assert.Contains("nothing to compare it with", (string?)changes["message"], StringComparison.Ordinal);
        Assert.False(changes.ContainsKey("newest_collection_at"), changes.ToJsonString());
    }

    [Fact]
    public async Task AnalysisFindings_OverARangeNoCollectorWatched_IsUnavailable()
    {
        Assert.SkipWhen(!_store.Available, McpEveryReadStore.SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var server = await _store.AddServerLastCollectedAsync(McpEveryReadStore.SqlServer, "findings", DateTime.UtcNow.AddMinutes(-1), ct);

        var watched = await CallAsync("get_analysis_findings", server, ("hours_back", 4));
        Assert.Equal("empty", (string?)watched["status"]);

        await _store.ExecuteAsync("DELETE FROM collect.collection_log WHERE server_name = $1 AND collector_name = 'wait_stats'", ct, server);
        var unwatched = await CallAsync("get_analysis_findings", server, ("hours_back", 4));
        Assert.Equal("unavailable", (string?)unwatched["status"]);
        Assert.Equal("not_watched", (string?)unwatched["hints"]?["window_state"]);
        Assert.False(unwatched.ContainsKey("newest_collection_at"), unwatched.ToJsonString());
    }

    private Task SeedOneConfigCaptureAsync(string server, DateTime capturedUtc, System.Threading.CancellationToken ct) =>
        _store.ExecuteAsync(@"
INSERT INTO collect.server_config (config_id, capture_time, server_id, server_name, configuration_name, value_configured, value_in_use, is_dynamic, is_advanced)
SELECT server_id::bigint * 1000000, $2, server_id, server_name, 'max degree of parallelism', 4, 4, TRUE, TRUE
FROM collect.servers WHERE server_name = $1", ct, server, DateTime.SpecifyKind(capturedUtc, DateTimeKind.Unspecified));

    /* #14556: a server's only attempt failed five minutes after it was added. A range that ends before it holds no failed collection. */
    [Fact]
    public async Task ARangeThatEndsBeforeTheFirstFailedAttempt_IsNotCalledOffline_AndOneThatEndsAfterItIs()
    {
        Assert.SkipWhen(!_store.Available, McpEveryReadStore.SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var attempt = DateTime.UtcNow.AddMinutes(-20);
        var added = DateTime.SpecifyKind(attempt.AddMinutes(-5), DateTimeKind.Unspecified);
        var server = await _store.AddServerLastCollectedAsync(McpEveryReadStore.SqlServer, "first-attempt", attempt, ct);
        await _store.ExecuteAsync("DELETE FROM collect.collection_log WHERE server_name = $1 AND collection_time < $2", ct, server, added);
        await _store.ExecuteAsync("UPDATE collect.collection_log SET status = 'ERROR', error_message = 'login failed' WHERE server_name = $1", ct, server);
        await _store.ExecuteAsync("UPDATE collect.servers SET created_date = $2 WHERE server_name = $1", ct, server, added);

        foreach (var tool in new[] { "get_wait_stats", "get_memory_trend", "get_cpu_scheduler_pressure" })
        {
            var before = await CallAsync(tool, server, ("hours_back", 4), ("as_of", McpEveryReadStore.AsOfText(attempt.AddMinutes(-3))));
            Assert.True((string?)before["status"] is "empty" or "unavailable", $"{tool}: {before.ToJsonString()}");
            Assert.DoesNotContain("offline", before.ToJsonString(), StringComparison.Ordinal);

            var after = await CallAsync(tool, server, ("hours_back", 4), ("as_of", McpEveryReadStore.AsOfText(attempt.AddMinutes(1))));
            Assert.True(SaysOffline(after, server), $"{tool}: {after.ToJsonString()}");
        }
    }

    private async Task<JsonObject> CallAsync(string tool, string server, params (string Name, object Value)[] also)
    {
        var arguments = new Dictionary<string, object?> { ["server_name"] = server };
        foreach (var (name, value) in also) arguments[name] = value;
        return JsonNode.Parse((await _store.CallAsync(tool, arguments)).Text)!.AsObject();
    }

    private static bool SaysOffline(JsonObject answer, string server) =>
        (string?)answer["status"] == "unavailable"
        && (string?)answer["message"] is { } message
        && message.StartsWith($"{server} is offline: ", StringComparison.Ordinal)
        && message.Split(" is offline: ").Length == 2
        && (bool?)answer["hints"]?["server_offline"] == true;
}
