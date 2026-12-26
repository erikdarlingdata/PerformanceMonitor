/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Tests;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// Behaviour pins through the MCP tool layer for the query tag work (#5992): the tag on the query reads, the filter's echo in each
/// payload, the tag-only empty message, the roll-up's fleet total under a tag and a known tag that matches nothing. Own class, own database.
/// </summary>
public sealed class LiteQueryTagMcpToolTests : IDisposable
{
    private const string ServerA = "TagToolServerA";
    private const string ServerB = "TagToolServerB";

    private readonly string _tempDir;
    private readonly DuckDbInitializer _duckDb;
    private readonly LocalDataService _service;
    private readonly ServerManager _serverManager;
    private readonly int _idA;
    private readonly int _idB;
    private readonly DateTime _now = DateTime.UtcNow;
    private long _nextId = 1;

    public LiteQueryTagMcpToolTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "QueryTagMcpTool_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "tool.duckdb"));
        _duckDb.InitializeFromTemplateAsync().GetAwaiter().GetResult();
        _service = new LocalDataService(_duckDb);
        _serverManager = new ServerManager(_tempDir);
        var a = new ServerConnection { ServerName = ServerA, DisplayName = ServerA };
        var b = new ServerConnection { ServerName = ServerB, DisplayName = ServerB };
        _serverManager.AddServer(a);
        _serverManager.AddServer(b);
        _idA = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(a));
        _idB = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(b));
    }

    public void Dispose()
    {
        _duckDb.Dispose();
        try { if (Directory.Exists(_tempDir)) Directory.Delete(_tempDir, recursive: true); }
        catch (IOException) { /* best-effort cleanup */ }
        catch (UnauthorizedAccessException) { /* best-effort cleanup */ }
    }

    private async Task ExecAsync(string sql, params object[] values)
    {
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        foreach (var v in values)
        {
            cmd.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = v });
        }

        await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    private DateTime Ago(int minutes) => _now.AddMinutes(-minutes);

    private Task MapAsync(int server, string kind, string key, int tagId) => ExecAsync(
        "INSERT INTO query_tag_map (server_id, key_kind, key, tag_id, source) VALUES ($1, $2, $3, $4, 'hand_hash')", server, kind, key, tagId);

    private Task PlanAsync(int server, string hash, long cpuUs) => ExecAsync(
        "INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, last_execution_time, delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_logical_writes) VALUES ($1, $2, $3, 'x', 'db1', $4, $2, 1, $5, $5, 10, 1)",
        _nextId++, Ago(30), server, hash, cpuUs);

    private Task SnapshotAsync(int server, int session, string hash, string? wait) => ExecAsync(
        "INSERT INTO query_snapshots (collection_id, collection_time, server_id, server_name, session_id, database_name, query_text, status, wait_type, wait_time_ms, query_hash) VALUES ($1, $2, $3, 'x', $4, 'db1', 'select 1', 'running', $5, 10, $6)",
        _nextId++, Ago(20), server, session, wait!, hash);

    private static JsonElement Parse(string json) => JsonDocument.Parse(json).RootElement;

    private async Task<string> CpuTagAsync(string name, int server, string hash)
    {
        var id = await _service.CreateQueryTagAsync(name, null);
        await MapAsync(server, "hash", hash, id);
        return name;
    }

    [Fact]
    public async Task ResourceUse_UnderATag_FleetTotalIsTheSumOfTheServersTaggedTotals()
    {
        var a = await _service.CreateQueryTagAsync("A", null);
        var other = await _service.CreateQueryTagAsync("Other", null);
        foreach (var server in new[] { _idA, _idB })
        {
            await PlanAsync(server, "0x01", 4_000_000);
            await PlanAsync(server, "0x02", 2_000_000);
            await PlanAsync(server, "0x03", 1_000_000);
            await MapAsync(server, "hash", "0x01", a);
            await MapAsync(server, "hash", "0x02", other);
        }

        var root = Parse(await McpQueryTagUsageTools.GetResourceUseByTag(_service, _serverManager, null, 24, "A"));
        var plan = root.GetProperty("sections").EnumerateArray().Single(s => s.GetProperty("section").GetString() == "plan_cache");

        var perServer = plan.GetProperty("servers").EnumerateArray().Select(s => s.GetProperty("total").GetProperty("cpu_ms").GetDouble()).ToArray();
        Assert.Equal([4000.0, 4000.0], perServer);
        Assert.Equal(8000.0, plan.GetProperty("fleet_total").GetProperty("cpu_ms").GetDouble());
    }

    /// <summary>#12948: good runs of every section's collector over the last day, so an empty answer is an all-clear.</summary>
    private Task WatchedAsync() => ExecAsync("""
        INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, status, rows_collected)
        SELECT 700000 + row_number() OVER (), $1, 'x', c.name, $2 - to_minutes(CAST(m.range AS BIGINT)), 'SUCCESS', 0
        FROM (VALUES ('query_stats'), ('query_store'), ('procedure_stats'), ('blocked_process_report'), ('dmv_blocking_snapshot'), ('deadlocks')) AS c (name), range(0, 1445, 5) AS m
        """, _idA, DateTime.UtcNow);

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ResourceUse_AKnownTagThatMatchesNothing_IsEmptyWithItsOwnMessage(bool deadlocksWatched)
    {
        await WatchedAsync();
        if (!deadlocksWatched)
        {
            await ExecAsync("DELETE FROM collection_log WHERE collector_name = 'deadlocks'");
        }

        await _service.CreateQueryTagAsync("Idle", null);
        await PlanAsync(_idA, "0x01", 1_000_000);

        var root = Parse(await McpQueryTagUsageTools.GetResourceUseByTag(_service, _serverManager, ServerA, 24, "Idle"));

        Assert.Equal(deadlocksWatched ? "empty" : "unavailable", root.GetProperty("status").GetString());
        var message = root.GetProperty("message").GetString()!;
        Assert.Contains("query tag 'Idle'", message, StringComparison.Ordinal);
        Assert.Equal(!deadlocksWatched, message.Contains("nothing was watched", StringComparison.Ordinal));
        Assert.DoesNotContain("No query tag is named", message, StringComparison.Ordinal);
        var plan = root.GetProperty("sections").EnumerateArray().Single(s => s.GetProperty("section").GetString() == "plan_cache");
        Assert.False(plan.TryGetProperty("untagged", out _), "a tag filter has no untagged row, even on an empty section");
    }

    [Fact]
    public async Task ResourceUse_AnUnknownTagName_IsStillARefusalNotTheEmptyAnswer()
    {
        var root = Parse(await McpQueryTagUsageTools.GetResourceUseByTag(_service, _serverManager, ServerA, 24, "Nope"));

        Assert.Contains("No query tag is named", root.GetRawText(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task ActiveQueries_TagAndWaitType_KeepsTheTaggedRowAndNamesTheTagInFiltersApplied()
    {
        await CpuTagAsync("Hot", _idA, "0x00000000000000AA");
        await SnapshotAsync(_idA, 51, "0x00000000000000AA", "PAGEIOLATCH_SH");
        await SnapshotAsync(_idA, 52, "0x00000000000000AA", "LCK_M_S");
        await SnapshotAsync(_idA, 53, "0x00000000000000BB", "PAGEIOLATCH_SH");

        var root = Parse(await McpSessionTools.GetActiveQueries(_service, _serverManager, ServerA, 1, wait_type: "PAGEIOLATCH_SH", tag: "hot"));

        var rows = root.GetProperty("queries").EnumerateArray().ToList();
        Assert.Equal([51], rows.Select(r => r.GetProperty("session_id").GetInt32()).ToArray());
        Assert.Equal("Hot", rows[0].GetProperty("tag").GetString());
        Assert.Equal("hot", root.GetProperty("filters_applied").GetProperty("tag").GetString());
    }

    /// <summary>#12948: good query_snapshots runs over the last hour, so a filter that matches nothing is a true negative.</summary>
    private Task SnapshotsWatchedAsync() => ExecAsync("""
        INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, status, rows_collected)
        SELECT 710000 + m.range, $1, 'x', 'query_snapshots', $2 - to_minutes(CAST(m.range AS BIGINT)), 'SUCCESS', 1 FROM range(0, 65, 5) AS m
        """, _idA, DateTime.UtcNow);

    [Fact]
    public async Task ActiveQueries_TagOnlyThatMatchesNothing_SaysWhichTagInTheEmptyMessage()
    {
        await SnapshotsWatchedAsync();
        await CpuTagAsync("Hot", _idA, "0x00000000000000AA");
        await SnapshotAsync(_idA, 53, "0x00000000000000BB", null);

        var root = Parse(await McpSessionTools.GetActiveQueries(_service, _serverManager, ServerA, 1, tag: "Hot"));

        Assert.Equal("empty", root.GetProperty("status").GetString());
        var message = root.GetProperty("message").GetString()!;
        Assert.Contains("(query tag 'Hot')", message, StringComparison.Ordinal);
        Assert.DoesNotContain("matched .", message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task TopProcedures_WithATag_CarriesTheTagColumnAndTheTagFilterOfAnObjectKey()
    {
        var tag = await _service.CreateQueryTagAsync("Procs", null);
        await MapAsync(_idA, "object", "db1.dbo.usp_Tagged", tag);
        foreach (var name in new[] { "usp_Tagged", "usp_Plain" })
        {
            await ExecAsync(
                "INSERT INTO procedure_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, last_execution_time, delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads) VALUES ($1, $2, $3, 'x', 'db1', 'dbo', $4, $2, 1, 1000, 1000, 5)",
                _nextId++, Ago(30), _idA, name);
        }

        var json = await McpQueryTools.GetTopProceduresByCpu(_service, _serverManager, ServerA, 24, 10, tag: "procs");
        var root = Parse(json);

        Assert.True(root.TryGetProperty("tag_filter", out _), json.Length > 300 ? json[..300] : json);
        Assert.Equal("procs", root.GetProperty("tag_filter").GetString());
        var rows = root.GetProperty("procedures").EnumerateArray().ToList();
        var only = Assert.Single(rows);
        Assert.EndsWith("usp_Tagged", only.GetProperty("full_name").GetString(), StringComparison.Ordinal);
        Assert.Equal("Procs", only.GetProperty("tag").GetString());
    }

    [Fact]
    public async Task TopProcedures_WithoutATag_HasNoTagFilterMember()
    {
        await ExecAsync(
            "INSERT INTO procedure_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, last_execution_time, delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads) VALUES ($1, $2, $3, 'x', 'db1', 'dbo', 'usp_Plain', $2, 1, 1000, 1000, 5)",
            _nextId++, Ago(30), _idA);

        var root = Parse(await McpQueryTools.GetTopProceduresByCpu(_service, _serverManager, ServerA, 24, 10));

        Assert.False(root.TryGetProperty("tag_filter", out _));
    }

    [Fact]
    public async Task LongQueryCompletions_WithATag_MatchesAHashStoredAsADecimal()
    {
        await CpuTagAsync("Dec", _idA, "0x00000000000000AA");
        foreach (var hash in new[] { "170", "187" })
        {
            await ExecAsync(
                "INSERT INTO long_query_completions (long_query_completion_id, collection_time, server_id, server_name, event_time, event_type, database_name, query_hash, statement_text, duration_microseconds) VALUES ($1, $2, $3, 'x', $2, 'rpc_completed', 'db1', $4, 'select 1', 5000000)",
                _nextId++, Ago(30), _idA, hash);
        }

        var root = Parse(await McpLongQueryTools.GetLongQueryCompletions(_service, _serverManager, ServerA, 24, 10, tag: "Dec"));

        Assert.Equal("Dec", root.GetProperty("tag_filter").GetString());
        var row = Assert.Single(root.GetProperty("completions").EnumerateArray().ToList());
        Assert.Equal("Dec", row.GetProperty("tag").GetString());
    }

    [Fact]
    public async Task LongQueryCompletions_WithATagAndNoRows_NeverRanAndOff_SaysTheCollectorIsOptIn_AndNamesTheTag()
    {
        await CpuTagAsync("Dec", _idA, "0x00000000000000AA");

        var root = Parse(await McpLongQueryTools.GetLongQueryCompletions(_service, _serverManager, ServerA, 24, 10, tag: "Dec"));

        /* #8571: the collector never ran for the server and no schedule says it is on, so the answer is not_collected with the enable step. */
        Assert.Equal("not_collected", root.GetProperty("status").GetString());
        var message = root.GetProperty("message").GetString()!;
        Assert.Contains("for query tag 'Dec'", message, StringComparison.Ordinal);
        Assert.Contains("It is off by default", message, StringComparison.Ordinal);
        Assert.DoesNotContain("carry query tag", message, StringComparison.Ordinal);
    }

    /// <summary>
    /// #8083: a store that defines no query tag answers empty with the reason and no sections, although the window holds work: every row would
    /// be untagged and every untagged figure would equal its total, so no section is read. An unknown tag name is still a refusal.
    /// </summary>
    [Fact]
    public async Task ResourceUse_WithNoQueryTagDefined_IsEmptyWithTheReason_AndCarriesNoSections()
    {
        await PlanAsync(_idA, "0x00000000000000AA", 5_000_000);

        foreach (var server in new[] { ServerA, null })
        {
            var root = Parse(await McpQueryTagUsageTools.GetResourceUseByTag(_service, _serverManager, server, 24));

            Assert.True(root.TryGetProperty("status", out var status), "the read carries no status: " + root.GetRawText());
            Assert.Equal("empty", status.GetString());
            Assert.Contains("No query tags are defined", root.GetProperty("message").GetString(), StringComparison.Ordinal);
            Assert.False(root.TryGetProperty("sections", out _), "no section is read on a store with no tag");
            // The answer keeps the shape of the tool's other empty answers (and of the Darling twin's): the scope and the resolved window.
            Assert.Equal(server is null ? "fleet" : "server", root.GetProperty("scope").GetString());
            Assert.Equal(server, root.GetProperty("server").GetString());
            Assert.Equal(24, root.GetProperty("hours_back").GetInt32());
            Assert.Equal(JsonValueKind.String, root.GetProperty("window_start").ValueKind);
            Assert.Equal(JsonValueKind.String, root.GetProperty("window_end").ValueKind);
            Assert.False(root.GetProperty("sections_additive").GetBoolean());
        }
    }

    [Fact]
    public async Task ResourceUse_OnAnAzureSqlDatabaseServerWithNoRows_IsEmptyWithItsSections_BecauseNoSourceCollectorSkipsThatEdition()
    {
        await WatchedAsync();
        /* #8083: the tool reads no section on a store that defines no tag, so one is defined; it maps nothing. */
        await _service.CreateQueryTagAsync("fixture", null);
        await ExecAsync(
            "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, product_version, product_level, engine_edition) VALUES ($1, $2, $3, 'x', 'Edition', '12.0.2000.8', 'RTM', 5)",
            _nextId++, Ago(5), _idA);

        var root = Parse(await McpQueryTagUsageTools.GetResourceUseByTag(_service, _serverManager, ServerA, 24));

        var sections = root.GetProperty("sections").EnumerateArray().ToDictionary(s => s.GetProperty("section").GetString()!);
        Assert.Equal("empty", root.GetProperty("status").GetString());
        Assert.Equal(6, sections.Count);
        Assert.All(sections.Values, s => Assert.Equal("empty", s.GetProperty("status").GetString()));
    }

    [Fact]
    public async Task ResourceUse_DeadlockSection_UnderATag_FleetTotalCountsOnlyTheGraphsWithAProcessUnderTheTag()
    {
        var a = await _service.CreateQueryTagAsync("A", null);
        foreach (var (server, apps) in new[] { (_idA, new[] { "appA", "other" }), (_idB, new[] { "other", "other2" }) })
        {
            await ExecAsync(
                "INSERT INTO deadlocks (deadlock_id, collection_time, server_id, server_name, deadlock_time, deadlock_graph_xml, database_name) VALUES ($1, $2, $3, 'x', $2, $4, 'db1')",
                _nextId++, Ago(15), server,
                "<deadlock><process-list>" + string.Concat(apps.Select((x, i) => $"<process id=\"p{i}\" clientapp=\"{x}\" loginname=\"lg\" hostname=\"h\" currentdbname=\"db1\" />")) + "</process-list></deadlock>");
        }

        await MapAsync(_idA, "caller", QueryTagRollup.CallerKey("appA", "lg", "h", "db1"), a);
        await MapAsync(_idB, "caller", QueryTagRollup.CallerKey("appA", "lg", "h", "db1"), a);

        var root = Parse(await McpQueryTagUsageTools.GetResourceUseByTag(_service, _serverManager, null, 24, "A"));
        var deadlocks = root.GetProperty("sections").EnumerateArray().Single(s => s.GetProperty("section").GetString() == "deadlocks");

        Assert.Equal(1.0, deadlocks.GetProperty("fleet_total").GetProperty("deadlocks").GetDouble());
        Assert.Equal(1.0, deadlocks.GetProperty("fleet_total").GetProperty("processes").GetDouble());
    }

    [Fact]
    public async Task QueryStoreTop_WithATag_KeepsOnlyTheTaggedQueryAndNamesTheFilter()
    {
        await CpuTagAsync("Qs", _idA, "0x00000000000000AA");
        var interval = 1L;
        foreach (var (hash, queryId) in new[] { ("0x00000000000000AA", 7L), ("0x00000000000000BB", 8L) })
        {
            await ExecAsync(
                "INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, query_hash, execution_type_desc, execution_count, avg_duration_us, last_execution_time, runtime_stats_interval_id, interval_start_time_utc) VALUES ($1, $2, $3, 'x', 'db1', $4, $4, $5, 'Regular', 3, 1000, $2, $6, $2)",
                _nextId++, Ago(30), _idA, queryId, hash, interval++);
        }

        var root = Parse(await McpQueryTools.GetQueryStoreTop(_service, _serverManager, ServerA, 24, 10, tag: "Qs"));

        Assert.Equal("Qs", root.GetProperty("tag_filter").GetString());
        var row = Assert.Single(root.GetProperty("queries").EnumerateArray().ToList());
        Assert.Equal(7, row.GetProperty("query_id").GetInt64());
        Assert.Equal("Qs", row.GetProperty("tag").GetString());
    }

    /// <summary>#8902: the averages are written to two places, as the other query reads write them, not as the weighted double.</summary>
    [Fact]
    public async Task QueryStoreTop_WritesTheAveragesToTwoPlaces()
    {
        /* Two intervals of one plan, 3 and 4 executions: the execution-weighted averages divide by 7 and do not end at two places. */
        foreach (var (queryId, interval, executions, durationUs, cpuUs, reads, writes, physical, rows) in new[]
        {
            (9L, 1L, 3L, 1000L, 900L, 100L, 0L, 10L, 1L), (9L, 2L, 4L, 1L, 1L, 1L, 1L, 1L, 2L),
            /* #13324: a second query, 1 read in 300 executions. */
            (10L, 1L, 1L, 1L, 1L, 1L, 0L, 1L, 1L), (10L, 2L, 299L, 1L, 1L, 0L, 0L, 0L, 1L),
        })
        {
            await ExecAsync(
                "INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, query_hash, execution_type_desc, execution_count, avg_duration_us, avg_cpu_time_us, avg_logical_io_reads, avg_logical_io_writes, avg_physical_io_reads, avg_rowcount, last_execution_time, runtime_stats_interval_id, interval_start_time_utc) VALUES ($1, $2, $3, 'x', 'db1', $12, $12, '0x00000000000000CC', 'Regular', $4, $5, $6, $7, $8, $9, $10, $2, $11, $2)",
                _nextId++, Ago(30 + (int)interval), _idA, executions, durationUs, cpuUs, reads, writes, physical, rows, interval, queryId);
        }

        var root = Parse(await McpQueryTools.GetQueryStoreTop(_service, _serverManager, ServerA, 24, 10));

        var row = Assert.Single(root.GetProperty("queries").EnumerateArray().ToList(), q => q.GetProperty("query_id").GetInt64() == 9);
        Assert.Equal(7, row.GetProperty("execution_count").GetInt64());
        Assert.Equal(0.43, row.GetProperty("avg_duration_ms").GetDouble(), 5);
        Assert.Equal(0.39, row.GetProperty("avg_cpu_ms").GetDouble(), 5);
        Assert.Equal(43.43, row.GetProperty("avg_logical_reads").GetDouble(), 5);
        Assert.Equal(0.57, row.GetProperty("avg_logical_writes").GetDouble(), 5);
        Assert.Equal(4.86, row.GetProperty("avg_physical_reads").GetDouble(), 5);
        Assert.Equal(1.57, row.GetProperty("avg_rowcount").GetDouble(), 5);
        var small = Assert.Single(root.GetProperty("queries").EnumerateArray().ToList(), q => q.GetProperty("query_id").GetInt64() == 10);
        Assert.Equal(0.0033, small.GetProperty("avg_logical_reads").GetDouble(), 9);
        Assert.Equal(0.0033, small.GetProperty("avg_physical_reads").GetDouble(), 9);
    }

    [Fact]
    public async Task TopQueriesByCpu_WithATag_NamesItInFilterApplied()
    {
        await CpuTagAsync("Cpu", _idA, "0x00000000000000AA");
        await PlanAsync(_idA, "0x00000000000000AA", 2_000_000);

        var root = Parse(await McpQueryTools.GetTopQueriesByCpu(_service, _serverManager, ServerA, 24, 10, tag: "Cpu"));

        Assert.Contains("query tag 'Cpu'", root.GetProperty("filter_applied").GetString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task ApplyingATagToAStatementWithNoToken_Throws_AndWithoutATagLeavesTheStatementAlone()
    {
        await CpuTagAsync("Tok", _idA, "0x00000000000000AA");
        var tagged = await _service.GetQueryTagReadScopeAsync(_idA, "Tok");
        var plain = await _service.GetQueryTagReadScopeAsync(_idA, null);

        var ex = Assert.Throws<InvalidOperationException>(() => tagged.Apply("SELECT 1 FROM v_query_stats", 7));

        Assert.Contains("SELECT 1 FROM v_query_stats", ex.Message, StringComparison.Ordinal);
        Assert.Equal("SELECT 1 FROM v_query_stats", plain.Apply("SELECT 1 FROM v_query_stats", 7));
    }
}
