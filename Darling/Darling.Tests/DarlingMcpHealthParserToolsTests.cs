/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Text.Json;
using System.Threading.Tasks;
using Microsoft.Extensions.DependencyInjection;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Pins the system_health parse-on-read MCP slice — the nine get_health_parser_* tools over Darling's raw
/// system_health_events, the same names the Dashboard exposes. Ungated: the exact nine-tool surface, each
/// tool's (server_name, hours_back, limit) contract, the event-xml + database-name read SQL pins (Postgres
/// dialect, event_time window, event_type filter), column parity against the generated collector DDL, the
/// Gemini-clean schema, and the two things that make this a faithful port — (1) the reuse of the shared
/// <see cref="SystemHealthParser"/> shred, and (2) <see cref="SystemHealthSignificance"/>, the
/// service-side twin of the viewer's <see cref="SystemEventSignificance"/> (asserted equal, so the twin
/// can't drift), producing the same SIGNIFICANT warning set.
/// </summary>
[Trait("Stage", "Guard")]
public sealed class DarlingMcpHealthParserToolsSurfaceAndSqlTests
{
    private static string LoadFixture(string name) =>
        File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Fixtures", "SystemHealth", name));

    private static readonly string[] HealthParserToolSurface =
    {
        "get_health_parser_cpu_tasks",
        "get_health_parser_io_issues",
        "get_health_parser_memory_broker",
        "get_health_parser_memory_conditions",
        "get_health_parser_memory_node_oom",
        "get_health_parser_scheduler_issues",
        "get_health_parser_severe_errors",
        "get_health_parser_significant_waits",
        "get_health_parser_system_health",
    };

    private static MethodInfo[] ToolMethods() => typeof(DarlingMcpHealthParserTools)
        .GetMethods(BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Static | BindingFlags.Instance)
        .Where(m => m.GetCustomAttribute<McpServerToolAttribute>() is not null)
        .ToArray();

    [Fact]
    public void ToolSurface_ExactlyTheNineHealthParserTools()
    {
        var names = ToolMethods()
            .Select(m => m.GetCustomAttribute<McpServerToolAttribute>()!.Name)
            .OrderBy(n => n, StringComparer.Ordinal)
            .ToArray();

        Assert.Equal(HealthParserToolSurface, names);
        Assert.NotNull(typeof(DarlingMcpHealthParserTools).GetCustomAttribute<McpServerToolTypeAttribute>());
        Assert.All(ToolMethods(), m => Assert.True(m.IsStatic, $"{m.Name} must be static"));
        Assert.All(ToolMethods(), m => Assert.True(m.ReturnType == typeof(Task<string>), $"{m.Name} must return Task<string>"));
    }

    [Fact]
    public void ParamContract_EveryTool_ServerNameHoursBackLimit_AllOptional()
    {
        foreach (var tool in HealthParserToolSurface)
        {
            var method = ToolMethods().Single(m => m.GetCustomAttribute<McpServerToolAttribute>()!.Name == tool);
            var p = method.GetParameters()
                .Where(x => x.GetCustomAttribute<DescriptionAttribute>() is not null)
                .Select(x => (x.Name!, x.HasDefaultValue))
                .ToArray();
            /* The two reads that return long texts take full_text. database_name is always last. */
            string[] expected = tool switch
            {
                "get_health_parser_severe_errors" => ["server_name", "hours_back", "limit", "as_of", "full_text", "database_name"],
                "get_health_parser_significant_waits" => ["server_name", "hours_back", "limit", "as_of", "full_text"],
                _ => ["server_name", "hours_back", "limit", "as_of"],
            };
            Assert.Equal(expected, p.Select(x => x.Item1).ToArray());
            Assert.All(p, x => Assert.True(x.Item2, $"{tool}.{x.Item1} must be optional"));
        }
    }

    [Fact]
    public void EventsByTypeSql_WindowsOnEventTime_ByServerAndType()
    {
        var sql = DarlingSystemHealthReader.SystemHealthEventsByTypeSql;
        Assert.Contains("FROM v_system_health_events", sql, StringComparison.Ordinal);
        Assert.Contains("event_xml", sql, StringComparison.Ordinal);
        Assert.Contains("WHERE server_id = $1", sql, StringComparison.Ordinal);
        /* Windows on event_time (the XE @timestamp — the event's real time), NOT collection_time, on the
           category's own event_type ($4), newest first — the viewer's choice. */
        Assert.Contains("event_time <= $3", sql, StringComparison.Ordinal);
        Assert.Contains("event_type = ANY($4)", sql, StringComparison.Ordinal);
        Assert.Contains("ORDER BY event_time DESC", sql, StringComparison.Ordinal);
    }

    /// <summary>
    /// #2484 → #3541 A12: the probes that let an empty parse-on-read answer say WHICH nothing it found must
    /// read the SAME source the read itself reads. A probe on the base table would report a server as
    /// captured for rows the view-backed read can never return -- picking the wrong branch in precisely the
    /// case the probe exists to get right. Both are windowless by design (a time bound would make them
    /// answer the same question the read just did) and both are a MAX over <c>collection_time</c>, so they
    /// say WHEN as well as whether — the message needs the when. The type-scoped one is scoped to
    /// event_type; the source witness deliberately is not, because it answers "has this server's ring
    /// buffer ever been read into the store", which is about the session, not the category. Neither is
    /// <c>collection_log</c>: the log records a SUCCESS for a run that read a dead session and stored
    /// nothing, which is exactly the shape being mis-reported.
    /// </summary>
    [Fact]
    public void TheWitnessProbes_ReadTheSameView_AreWindowless_AndSayWhen()
    {
        var source = DarlingSystemHealthReader.LastCaptureSql;
        Assert.Contains("SELECT MAX(collection_time)", source, StringComparison.Ordinal);
        Assert.Contains("FROM v_system_health_events", source, StringComparison.Ordinal);
        Assert.Contains("WHERE server_id = $1", source, StringComparison.Ordinal);
        Assert.Contains("event_xml IS NOT NULL", source, StringComparison.Ordinal);
        Assert.DoesNotContain("event_type", source, StringComparison.Ordinal);
        Assert.DoesNotContain("event_time", source, StringComparison.Ordinal);
        Assert.DoesNotContain("collection_log", source, StringComparison.Ordinal);

        var ofType = DarlingSystemHealthReader.LastCaptureOfTypeSql;
        Assert.Contains("SELECT MAX(collection_time)", ofType, StringComparison.Ordinal);
        Assert.Contains("FROM v_system_health_events", ofType, StringComparison.Ordinal);
        Assert.Contains("WHERE server_id = $1", ofType, StringComparison.Ordinal);
        Assert.Contains("event_type = ANY($2)", ofType, StringComparison.Ordinal);
        Assert.Contains("event_xml IS NOT NULL", ofType, StringComparison.Ordinal);
        Assert.DoesNotContain("event_time", ofType, StringComparison.Ordinal);
        Assert.DoesNotContain("collection_log", ofType, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(nameof(DarlingSystemHealthReader.SystemHealthEventsByTypeSql))]
    [InlineData(nameof(DarlingSystemHealthReader.LastCaptureSql))]
    [InlineData(nameof(DarlingSystemHealthReader.LastCaptureOfTypeSql))]
    public void Reads_ArePostgresDialect_PositionalParams(string sqlName)
    {
        var sql = (string)typeof(DarlingSystemHealthReader).GetField(sqlName)!.GetValue(null)!;
        Assert.DoesNotContain("@", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("now(", sql.ToLowerInvariant());
        Assert.DoesNotContain("getdate", sql.ToLowerInvariant());
        Assert.Contains("$1", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void ReadColumns_ExistInTheGeneratedCollectorTables()
    {
        var she = PgSchemaGenerator.CreateTable(SystemHealthEventsCollector.Instance);
        Assert.Equal("system_health_events", SystemHealthEventsCollector.Instance.TargetTable);
        foreach (var col in new[] { "event_xml", "event_type", "event_time", "collection_time", "server_id" })
            Assert.Contains(col, she, StringComparison.Ordinal);
        Assert.Contains("v_system_health_events", PgSchemaGenerator.AllPassthroughViews);

        var dss = PgSchemaGenerator.CreateTable(DatabaseSizeStatsCollector.Instance);
        Assert.Equal("database_size_stats", DatabaseSizeStatsCollector.Instance.TargetTable);
        foreach (var col in new[] { "database_id", "database_name", "collection_time", "server_id" })
            Assert.Contains(col, dss, StringComparison.Ordinal);
        Assert.Contains("v_database_size_stats", PgSchemaGenerator.AllPassthroughViews);
    }

    private static List<ModelContextProtocol.Protocol.Tool> BuildToolSchemas()
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(NpgsqlDataSource), _ => null!);
        services.AddMcpServer().WithGeminiCompatibleTools<DarlingMcpHealthParserTools>();
        using var provider = services.BuildServiceProvider();
        return provider.GetServices<McpServerTool>().Select(t => t.ProtocolTool).ToList();
    }

    [Fact]
    public void AdvertisedSchema_IsGeminiClean_NoRequiredParams()
    {
        var tools = BuildToolSchemas();
        /* Derived from the pinned name list rather than restated, so a ninth tool cannot land with this
           literal left describing eight. */
        Assert.Equal(HealthParserToolSurface.Length, tools.Count);
        var violations = tools.SelectMany(t => DarlingMcpSchemaAssert.Violations(t.Name, t.InputSchema)).ToList();
        Assert.True(violations.Count == 0, "Gemini-incompatible schema keywords leaked:\n" + string.Join("\n", violations));
        foreach (var t in tools)
            Assert.Empty(DarlingMcpSchemaAssert.RequiredOf(t.InputSchema));   /* server_name / hours_back / limit all default */
    }

    /* ---------------- significance predicates pinned on the ONE shared source (anti-drift) ----------------
       The sp_HealthParser per-category predicates now live once in SystemHealthSignificance (Common); the MCP
       tools and the viewer facade (SystemEventSignificance) both call it. The value assertions below pin the
       shared class to its canonical sp_HealthParser results; the facade-vs-shared equalities guard that the
       viewer entry point still delegates rather than growing an independent (drift-prone) copy. */

    [Fact]
    public void Significance_SchedulerIssue_MatchesViewer()
    {
        foreach (var (sqlCpu, other, mem) in new (int?, int?, int?)[] { (90, 0, 100), (89, 0, 100), (0, 50, 100), (0, 49, 100), (0, 0, 50), (0, 0, 51), (null, null, null) })
        {
            var r = new SchedulerIssueRecord { SqlCpuUtilization = sqlCpu, OtherProcessCpu = other, MemoryUtilization = mem };
            Assert.Equal(SystemEventSignificance.IsSignificant(r), SystemHealthSignificance.IsSignificant(r));
        }
        Assert.True(SystemHealthSignificance.IsSignificant(new SchedulerIssueRecord { SqlCpuUtilization = 90 }));
    }

    [Fact]
    public void Significance_SevereError_MatchesViewer_ByCutoffAndIgnoreList()
    {
        foreach (var (sev, num) in new[] { (24, 823), (19, 50000), (18, 50000), (16, 50000), (25, 17830), (20, 18056) })
        {
            var r = new SevereErrorRecord { Severity = sev, ErrorNumber = num };
            Assert.Equal(SystemEventSignificance.IsSignificant(r), SystemHealthSignificance.IsSignificant(r));
        }
        Assert.Equal(19, SystemHealthSignificance.SevereErrorMinSeverity);
        Assert.Contains(17830, SystemHealthSignificance.IgnoredSevereErrorNumbers);
        Assert.Contains(18056, SystemHealthSignificance.IgnoredSevereErrorNumbers);
    }

    [Fact]
    public void Significance_MemoryConditionsAndBroker_MatchViewer_LowOnly()
    {
        foreach (var note in new[] { "RESOURCE_MEMPHYSICAL_LOW", "RESOURCE_MEMPHYSICAL_HIGH", "SHRINK", "GROW", "STABLE", null })
        {
            var mc = new MemoryConditionsRecord { LastNotification = note };
            Assert.Equal(SystemEventSignificance.IsSignificant(mc), SystemHealthSignificance.IsSignificant(mc));
            var mb = new MemoryBrokerRecord { Notification = note };
            Assert.Equal(SystemEventSignificance.IsSignificant(mb), SystemHealthSignificance.IsSignificant(mb));
        }
    }

    [Fact]
    public void Significance_MemoryNodeOom_MatchesViewer_AlwaysSignificant()
    {
        var r = new MemoryNodeOomRecord();
        Assert.Equal(SystemEventSignificance.IsSignificant(r), SystemHealthSignificance.IsSignificant(r));
        Assert.True(SystemHealthSignificance.IsSignificant(r));
    }

    [Fact]
    public void Significance_CpuTasks_MatchesViewer_WarningAndPendingThreshold()
    {
        foreach (var (state, pending) in new (string?, int?)[] { ("WARNING", 10), ("WARNING", 15), ("WARNING", 9), ("WARNING", null), ("CLEAN", 100), (null, 100) })
        {
            var r = new CpuTasksRecord { State = state, PendingTasks = pending };
            Assert.Equal(SystemEventSignificance.IsSignificant(r), SystemHealthSignificance.IsSignificant(r));
        }
        Assert.Equal(10, SystemHealthSignificance.CpuTaskMinPendingTasks);
    }

    [Fact]
    public void Significance_IoIssues_MatchesViewer_WarningOnly()
    {
        foreach (var state in new[] { "WARNING", "CLEAN", "HAS_ISSUES", null })
        {
            var r = new IoIssuesRecord { State = state };
            Assert.Equal(SystemEventSignificance.IsSignificant(r), SystemHealthSignificance.IsSignificant(r));
        }
    }

    /// <summary>
    /// #2484: the ninth category. Its gate is the most selective of the family - four conditions, any one
    /// of which drops the row - which is exactly why an empty result has to distinguish "captured and none
    /// qualified" from "nothing captured". Pinned against the viewer facade like its eight siblings.
    /// </summary>
    [Fact]
    public void Significance_SignificantWait_MatchesViewer_OnAllFourConditions()
    {
        foreach (var (session, text, duration, waitType) in new (int?, string?, long?, string?)[]
        {
            (55, "SELECT 1", 500L, "LCK_M_X"),          /* the boundary: 500 is kept */
            (55, "SELECT 1", 499L, "LCK_M_X"),          /* one ms under, dropped */
            (0, "SELECT 1", 5000L, "LCK_M_X"),          /* system session, dropped */
            (55, null, 5000L, "LCK_M_X"),               /* no statement, dropped */
            (55, "BACKUP DATABASE test", 5000L, "LCK_M_X"), /* a backup waiting is its job, dropped */
            (55, "SELECT 1", 5000L, "LAZYWRITER_SLEEP"),    /* idle wait type, dropped */
        })
        {
            var r = new SignificantWaitRecord
            {
                SessionId = session,
                QueryText = text,
                DurationMs = duration,
                WaitType = waitType,
            };
            Assert.Equal(SystemEventSignificance.IsSignificant(r), SystemHealthSignificance.IsSignificant(r));
        }

        Assert.Equal(500, SystemHealthSignificance.SignificantWaitMinDurationMs);
        Assert.Contains("LAZYWRITER_SLEEP", SystemHealthSignificance.IgnoredWaitTypes);
    }

    /* ---------------- parsed-category round-trip: reuse SystemHealthParser + gate, over the shared fixtures ---------------- */

    [Fact]
    public void RoundTrip_ShredFixturesThenGate_KeepsOnlySignificantRows()
    {
        // The tools' pipeline: SystemHealthParser (Common, reused) shreds each fixture, then
        // SystemHealthSignificance keeps the significant rows. Assert the same significant set the
        // viewer's System Events tab surfaces.
        Assert.True(SystemHealthSignificance.IsSignificant(
            SystemHealthParser.ParseSchedulerIssue(LoadFixture("scheduler_monitor_high_sql_cpu.xml"))!));  // SQL CPU 94 >= 90
        Assert.True(SystemHealthSignificance.IsSignificant(
            SystemHealthParser.ParseSevereError(LoadFixture("error_reported.xml"))!));                  // severity 24
        Assert.True(SystemHealthSignificance.IsSignificant(
            SystemHealthParser.ParseMemoryNodeOom(LoadFixture("memory_node_oom.xml"))!));               // ungated
        Assert.True(SystemHealthSignificance.IsSignificant(
            SystemHealthParser.ParseCpuTasks(LoadFixture("sp_server_diagnostics_query_processing_warning.xml"))!)); // WARNING + 15 pending

        // The representative memory-conditions fixture is RESOURCE_MEMPHYSICAL_HIGH and the broker fixture is STABLE — dropped.
        Assert.False(SystemHealthSignificance.IsSignificant(
            SystemHealthParser.ParseMemoryConditions(LoadFixture("sp_server_diagnostics_resource.xml"))!));
        Assert.False(SystemHealthSignificance.IsSignificant(
            SystemHealthParser.ParseMemoryBroker(LoadFixture("memory_broker.xml"))!));
        // The clean QUERY_PROCESSING fixture is CLEAN / 0 pending — dropped.
        Assert.False(SystemHealthSignificance.IsSignificant(
            SystemHealthParser.ParseCpuTasks(LoadFixture("sp_server_diagnostics_query_processing.xml"))!));

        // I/O: both WARNING file rows are significant.
        var io = SystemHealthParser.ParseIoIssues(LoadFixture("sp_server_diagnostics_io_subsystem.xml"));
        Assert.Equal(2, io.Count(SystemHealthSignificance.IsSignificant));
    }

    [Fact]
    public void SystemHealth_IsUngated_KeptWhenEventTimePresent()
    {
        // get_health_parser_system_health has NO warnings-only filter — the tool keeps every SYSTEM snapshot
        // with a timestamp (the viewer's GetSystemHealthAsync contract), so the CLEAN fixture is a real row.
        var r = SystemHealthParser.ParseSystemHealth(LoadFixture("sp_server_diagnostics_system.xml"))!;
        Assert.Equal("CLEAN", r.State);
        Assert.True(r.EventTime.HasValue);
    }
}

/// <summary>
/// Gated (DARLING_TEST_PG) live round-trip for the health-parser tools. Plants raw system_health_events rows
/// (real captured-event fixtures) across the categories + a database_size_stats mapping row, then asserts each
/// tool shreds + gates + resolves and returns its data-bearing envelope with the source witness; a category
/// never captured on a live session is the healthy "empty"; an empty store is "unavailable" (#3541 A12).
/// </summary>
[Collection("live-postgres")]
public sealed class DarlingMcpHealthParserToolsLivePostgresTests
{
    private const string ServerName = "darling-mcp-health-e2e";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static string LoadFixture(string name) =>
        File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Fixtures", "SystemHealth", name));

    [Fact]
    public async Task HealthParserTools_ReadPlantedEvents_AgainstDevPostgres()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live health-parser-tools test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            var t = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddMinutes(-5);

            async Task PlantEvent(string eventType, string fixture) =>
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO system_health_events (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml)
VALUES ($1,$2,$3,$4,$5,$6,$7)",
                    CollectionIdGenerator.Next(), t, ServerId, ServerName, t, eventType, LoadFixture(fixture));

            await PlantEvent(SystemHealthParser.SchedulerMonitorEvent, "scheduler_monitor_high_sql_cpu.xml");
            await PlantEvent(SystemHealthParser.ErrorReportedEvent, "error_reported.xml");
            await PlantEvent(SystemHealthParser.SpServerDiagnosticsEvent, "sp_server_diagnostics_system.xml");
            await PlantEvent(SystemHealthParser.SpServerDiagnosticsEvent, "sp_server_diagnostics_query_processing_warning.xml");
            await PlantEvent(SystemHealthParser.SpServerDiagnosticsEvent, "sp_server_diagnostics_io_subsystem.xml");
            await PlantEvent(SystemHealthParser.MemoryNodeOomEvent, "memory_node_oom.xml");

            /* database_size_stats maps database_id 6 (the error_reported fixture's id) → a name for severe-error resolution.
               The snapshot is taken at the error's own time (the fixture's fixed timestamp, whatever today's date): the
               name history looks at most 14 days past the error for an id with no earlier snapshot (#5373). */
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO database_size_stats (collection_id, collection_time, server_id, server_name, database_name, database_id)
VALUES ($1,$2,$3,$4,$5,$6)", CollectionIdGenerator.Next(), new DateTime(2026, 7, 5, 12, 0, 5, 500, DateTimeKind.Utc), ServerId, ServerName, "ProdDb", 6);

            DarlingMcpTestData.AssertEnvelope(await DarlingMcpHealthParserTools.GetSchedulerIssues(postgres, ServerName), ServerName, "issues");

            var errors = await DarlingMcpHealthParserTools.GetSevereErrors(postgres, ServerName);
            DarlingMcpTestData.AssertEnvelope(errors, ServerName, "errors");
            Assert.Contains("ProdDb", errors, StringComparison.Ordinal);   /* database_id 6 resolved to its name */

            DarlingMcpTestData.AssertEnvelope(await DarlingMcpHealthParserTools.GetSystemHealth(postgres, ServerName), ServerName, "entries");
            DarlingMcpTestData.AssertEnvelope(await DarlingMcpHealthParserTools.GetCPUTasks(postgres, ServerName), ServerName, "events");
            DarlingMcpTestData.AssertEnvelope(await DarlingMcpHealthParserTools.GetIOIssues(postgres, ServerName), ServerName, "issues");
            DarlingMcpTestData.AssertEnvelope(await DarlingMcpHealthParserTools.GetMemoryNodeOOM(postgres, ServerName), ServerName, "events");

            /* memory_conditions has planted sp_server_diagnostics rows and none is LOW → rung 1 of the
               #3541 A12 ladder: "empty", captured and gated out, with the witness saying the source was
               observed. memory_broker's event type was never planted while OTHER types were → rung 3:
               still "empty" (the session IS being read; the engine recorded no broker event), never
               "unavailable". Both are the healthy answer and both must say so with the witness attached. */
            var conditions = JsonDocument.Parse(await DarlingMcpHealthParserTools.GetMemoryConditions(postgres, ServerName)).RootElement;
            Assert.Equal("empty", conditions.GetProperty("status").GetString());
            Assert.True(conditions.GetProperty("source_observed").GetBoolean());
            Assert.Equal(DateTime.SpecifyKind(t, DateTimeKind.Utc).ToString("o"), conditions.GetProperty("last_captured_at").GetString());
            Assert.True(conditions.GetProperty("events_in_window").GetInt32() > 0);
            /* #12948: the plant logs no run of the collector, so the healthy-answer claim gives way. #13036: the count of captured events stays. */
            Assert.StartsWith($"{conditions.GetProperty("events_in_window").GetInt32()} ", conditions.GetProperty("message").GetString()!, StringComparison.Ordinal);
            Assert.EndsWith(". The system_health_events collector did not run in this range, so nothing was watched.", conditions.GetProperty("message").GetString()!, StringComparison.Ordinal);

            await WindowFloorLiveHarness.SeedWatchedAsync(connection, ServerName, "system_health_events", DateTime.UtcNow.AddHours(-25), DateTime.UtcNow, ct);
            var broker = JsonDocument.Parse(await DarlingMcpHealthParserTools.GetMemoryBroker(postgres, ServerName)).RootElement;
            Assert.Equal("empty", broker.GetProperty("status").GetString());
            Assert.True(broker.GetProperty("source_observed").GetBoolean());
            Assert.Equal(0, broker.GetProperty("events_in_window").GetInt32());
            Assert.Equal(JsonValueKind.Null, broker.GetProperty("last_captured_of_type_at").ValueKind);
            Assert.Contains("the absence is a measurement", broker.GetProperty("message").GetString()!, StringComparison.Ordinal);

            /* The data envelope carries the same witness pair. */
            var schedulerJson = await DarlingMcpHealthParserTools.GetSchedulerIssues(postgres, ServerName);
            var scheduler = JsonDocument.Parse(schedulerJson).RootElement;
            Assert.True(scheduler.GetProperty("source_observed").GetBoolean());
            Assert.Equal(DateTime.SpecifyKind(t, DateTimeKind.Utc).ToString("o"), scheduler.GetProperty("last_captured_at").GetString());

            /* #4452: the utilization fields the planted high-CPU sample carries — SQL CPU pinned at 94,
               other-process CPU 4, idle 2, memory 100 — come back on the tool's own output text. This is
               the port's product-path pin: it asserts on the served JSON text (not typed properties) so it
               also compiles, unchanged, against the pre-port code, where these fields are null or absent. */
            Assert.Contains("\"sql_cpu_utilization\":94", schedulerJson, StringComparison.Ordinal);
            Assert.Contains("\"other_process_cpu\":4", schedulerJson, StringComparison.Ordinal);
            Assert.Contains("\"system_idle\":2", schedulerJson, StringComparison.Ordinal);
            Assert.Contains("\"memory_utilization\":100", schedulerJson, StringComparison.Ordinal);

            /* an unknown server resolves to the listing error. */
            Assert.StartsWith("Could not resolve server.", McpHelpers.ErrorMessageOf(await DarlingMcpHealthParserTools.GetSystemHealth(postgres, "darling-no-such-server")), StringComparison.Ordinal);

            /* An empty store is rung 4: nothing of any type was ever captured, so this is NOT a clean bill —
               "unavailable" with source_observed false (#3541 A12). It used to answer "empty", the same word
               the healthy branches above earn, which is the defect. */
            await DeleteRowsAsync(connection, ct, keepServer: true);
            var dead = JsonDocument.Parse(await DarlingMcpHealthParserTools.GetSchedulerIssues(postgres, ServerName)).RootElement;
            Assert.Equal("unavailable", dead.GetProperty("status").GetString());
            Assert.False(dead.GetProperty("source_observed").GetBoolean());
            Assert.Equal(JsonValueKind.Null, dead.GetProperty("last_captured_at").ValueKind);
            Assert.Contains("NOT an all-clear", dead.GetProperty("message").GetString()!, StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, System.Threading.CancellationToken ct, bool keepServer = false)
    {
        var sql = $"DELETE FROM system_health_events WHERE server_id = {ServerId}; DELETE FROM database_size_stats WHERE server_id = {ServerId}; DELETE FROM collection_log WHERE server_id = {ServerId};";
        if (!keepServer) sql += $" DELETE FROM servers WHERE server_id = {ServerId};";
        using var cleanup = new NpgsqlCommand(sql, connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }

    // ── the base filter, through the product's own read path (get_health_parser_severe_errors) ──

    private static string ErrorReportedXml(int severity, int errorNumber) =>
        $"<event name=\"error_reported\" package=\"sqlserver\" timestamp=\"2026-09-01T00:00:00.000Z\">" +
        $"<data name=\"error_number\"><value>{errorNumber}</value></data>" +
        $"<data name=\"severity\"><value>{severity}</value></data>" +
        $"<data name=\"state\"><value>1</value></data>" +
        $"<data name=\"message\"><value>base-filter probe</value></data>" +
        $"<action name=\"database_id\"><value>1</value></action>" +
        $"</event>";

    /// <summary>
    /// #10212, review: the collector's newest-run precondition answers only where the window holds no measured answer. Events of the asked type
    /// captured in the window are rung 1's measurement (the gate dropped them all), so a newest <c>PERMISSIONS</c> run does not replace the healthy
    /// answer with a <c>precondition</c>. A type never captured is a window that measured nothing, and the same run still answers it. Lite's twin is
    /// <c>McpZeroIsAMeasurementTests</c>.
    /// </summary>
    [Fact]
    public async Task ARungOneAnswer_IsKept_WhenTheNewestSystemHealthRunWasRefused()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live health-parser-tools test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            var t = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddMinutes(-5);

            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO system_health_events (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml)
VALUES ($1,$2,$3,$4,$5,$6,$7)",
                CollectionIdGenerator.Next(), t, ServerId, ServerName, t, SystemHealthParser.SpServerDiagnosticsEvent, LoadFixture("sp_server_diagnostics_system.xml"));
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message)
VALUES ($1,$2,$3,$4,$5,5,'PERMISSIONS','The user does not have permission to perform this action.')",
                CollectionIdGenerator.Next(), ServerId, ServerName, "system_health_events", DateTime.UtcNow.AddMinutes(-1));

            var conditions = JsonDocument.Parse(await DarlingMcpHealthParserTools.GetMemoryConditions(postgres, ServerName)).RootElement;
            Assert.Equal("empty", conditions.GetProperty("status").GetString());
            Assert.True(conditions.GetProperty("events_in_window").GetInt32() > 0);

            var broker = JsonDocument.Parse(await DarlingMcpHealthParserTools.GetMemoryBroker(postgres, ServerName)).RootElement;
            Assert.Equal("precondition", broker.GetProperty("status").GetString());

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// #10235: the collector's newest-run precondition answers ahead of the rung that only says the asked type was captured before the window. An event
    /// of the type from outside the window measures nothing about the window, so a newest <c>PERMISSIONS</c> run names the refused grant instead of the
    /// quiet-window answer. Before that run exists the same read answers the quiet-window rung, so the order is the only thing that changes the answer.
    /// Lite's twin is <c>McpZeroIsAMeasurementTests</c>.
    /// </summary>
    [Fact]
    public async Task ThePrecondition_AnswersAheadOfTheRung_ThatOnlySaysTheTypeWasCapturedBeforeTheWindow()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live health-parser-tools test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            var captured = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddHours(-48);

            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO system_health_events (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml)
VALUES ($1,$2,$3,$4,$5,$6,$7)",
                CollectionIdGenerator.Next(), captured, ServerId, ServerName, captured, SystemHealthParser.MemoryNodeOomEvent, LoadFixture("memory_node_oom.xml"));
            /* A success keeps the server online, so the newest run is what the rungs below it are asked about. */
            await InsertRunAsync(connection, ct, DateTime.UtcNow.AddMinutes(-10), "SUCCESS", null);

            var quiet = JsonDocument.Parse(await DarlingMcpHealthParserTools.GetMemoryNodeOOM(postgres, ServerName, hours_back: 1)).RootElement;
            Assert.Equal("empty", quiet.GetProperty("status").GetString());
            Assert.Equal(JsonValueKind.String, quiet.GetProperty("last_captured_of_type_at").ValueKind);

            await InsertRunAsync(connection, ct, DateTime.UtcNow.AddMinutes(-1), "PERMISSIONS", "The user does not have permission to perform this action.");

            var refused = JsonDocument.Parse(await DarlingMcpHealthParserTools.GetMemoryNodeOOM(postgres, ServerName, hours_back: 1)).RootElement;
            Assert.Equal("precondition", refused.GetProperty("status").GetString());

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    private static Task InsertRunAsync(NpgsqlConnection connection, System.Threading.CancellationToken ct, DateTime collectionTime, string status, string? errorMessage) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message)
VALUES ($1,$2,$3,$4,$5,5,$6,$7)",
            CollectionIdGenerator.Next(), ServerId, ServerName, "system_health_events", collectionTime, status, (object?)errorMessage ?? DBNull.Value);

    [Fact]
    public async Task GetSevereErrors_BaseFilter_DropsBelow16AndIgnoredNumbers_KeepsOnly19PlusSignificant()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live health-parser-tools test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            var t = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddMinutes(-5);

            async Task PlantErrorAsync(int severity, int errorNumber) =>
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO system_health_events (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml)
VALUES ($1,$2,$3,$4,$5,$6,$7)",
                    CollectionIdGenerator.Next(), t, ServerId, ServerName, t, SystemHealthParser.ErrorReportedEvent, ErrorReportedXml(severity, errorNumber));

            // sp_HealthParser's own base filter (@warnings_only = 0): severity < 16 is dropped always;
            // 18056/17830 are dropped always, whatever the severity. 16 and 20 both survive the base
            // filter (unfiltered), but only 20 clears the significant (warnings_only) floor of 19.
            await PlantErrorAsync(15, 50001);   // below the base floor -> dropped entirely
            await PlantErrorAsync(16, 50002);   // at the base floor -> kept, not significant
            await PlantErrorAsync(20, 50003);   // above significant floor -> kept and significant
            await PlantErrorAsync(20, 18056);   // severe but on the always-ignored list -> dropped entirely

            var json = await DarlingMcpHealthParserTools.GetSevereErrors(postgres, ServerName);
            using var doc = JsonDocument.Parse(json);
            var root = doc.RootElement;

            // GetSevereErrors gates on SystemHealthSignificance.IsSignificant, so only the severity-20/50003
            // row (>= 19, not ignored) is in the tool's own significant-only surface.
            Assert.Equal(1, root.GetProperty("error_count").GetInt32());
            var errors = root.GetProperty("errors");
            Assert.Equal(50003, errors[0].GetProperty("error_number").GetInt32());

            // The base-filter population itself (what ParseSevereError alone lets through, before
            // significance) is exactly the 16 and the 20 -- never the 15 or the 18056 -- proving the fix
            // through the parser directly, on the SAME planted rows the tool above just read.
            var xmls = await DarlingSystemHealthReader.ReadEventXmlAsync(
                postgres, ServerId, t.AddMinutes(-1), t.AddMinutes(1), SystemHealthParser.ErrorReportedEvent, ct);
            var baseFiltered = xmls.Select(SystemHealthParser.ParseSevereError).Where(r => r != null).Select(r => r!.ErrorNumber).OrderBy(n => n).ToArray();
            Assert.Equal(new int?[] { 50002, 50003 }, baseFiltered);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }
}
