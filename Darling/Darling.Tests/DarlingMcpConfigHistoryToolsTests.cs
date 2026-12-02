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
using System.Linq;
using System.Reflection;
using System.Threading.Tasks;
using Microsoft.Extensions.DependencyInjection;
using ModelContextProtocol.Server;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

using Reader = PerformanceMonitor.Darling.Service.Mcp.DarlingConfigHistoryReader;

namespace Darling.Tests;

/// <summary>
/// Pins the config / trace-flag diagnostic-depth MCP slice — get_server_config_changes,
/// get_database_config_changes, get_trace_flag_changes, and the latest-snapshot pair
/// get_database_scoped_config + get_query_store_health (#2319) over the Postgres store.
/// The Dashboard reads pre-materialized report.*_changes tables Darling does not have, so the change tools
/// diff the store's append-only config snapshots IN C#; the bulk of these tests exercise that diff directly
/// (no live PG). Also pins the tool surface, param contracts, snapshot-read SQL, the 27-setting database-config
/// column list, and the Gemini-clean advertised schema.
/// </summary>
[Trait("Stage", "Guard")]
public sealed class DarlingMcpConfigHistoryToolsSurfaceAndSqlTests
{
    private static readonly string[] ConfigToolSurface =
    {
        "get_database_config_changes",
        "get_database_scoped_config",
        "get_query_store_health",
        "get_server_config_changes",
        "get_trace_flag_changes",
    };

    private static MethodInfo[] ToolMethods() => typeof(DarlingMcpConfigHistoryTools)
        .GetMethods(BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Static | BindingFlags.Instance)
        .Where(m => m.GetCustomAttribute<McpServerToolAttribute>() is not null)
        .ToArray();

    [Fact]
    public void ToolSurface_ExactlyTheFiveConfigTools()
    {
        var toolMethods = ToolMethods();
        var names = toolMethods
            .Select(m => m.GetCustomAttribute<McpServerToolAttribute>()!.Name)
            .OrderBy(n => n, StringComparer.Ordinal)
            .ToArray();

        Assert.Equal(ConfigToolSurface, names);
        Assert.NotNull(typeof(DarlingMcpConfigHistoryTools).GetCustomAttribute<McpServerToolTypeAttribute>());
        Assert.All(toolMethods, m => Assert.True(m.IsStatic, $"{m.Name} must be static"));
        Assert.All(toolMethods, m => Assert.True(m.ReturnType == typeof(Task<string>), $"{m.Name} must return Task<string>"));
    }

    private static (string Name, bool Optional)[] McpParams(string toolName)
    {
        var method = ToolMethods().Single(m => m.GetCustomAttribute<McpServerToolAttribute>()!.Name == toolName);
        return method.GetParameters()
            .Where(p => p.GetCustomAttribute<DescriptionAttribute>() is not null)
            .Select(p => (p.Name!, p.HasDefaultValue))
            .ToArray();
    }

    [Theory]
    [InlineData("get_server_config_changes", "server_name,hours_back,as_of")]
    [InlineData("get_database_config_changes", "server_name,hours_back,as_of,database_name")]
    [InlineData("get_trace_flag_changes", "server_name,hours_back,as_of")]
    [InlineData("get_database_scoped_config", "server_name,database_name")]
    [InlineData("get_query_store_health", "server_name,database_name")]
    public void ParamContract_MatchesContract(string toolName, string expectedCsv)
    {
        Assert.Equal(expectedCsv.Split(','), McpParams(toolName).Select(p => p.Name).ToArray());
    }

    [Fact]
    public void ParamContract_ServerNameAlwaysOptional()
    {
        foreach (var tool in ConfigToolSurface)
            Assert.True(McpParams(tool).Single(x => x.Name == "server_name").Optional, $"{tool}.server_name must be optional");
    }

    /* ---------------- snapshot-read SQL pins ---------------- */

    [Fact]
    public void ServerConfigSnapshotsSql_ReadsView_OrderedForPerNameDiff()
    {
        var sql = Reader.ServerConfigSnapshotsSql;
        Assert.Contains("FROM v_server_config", sql, StringComparison.Ordinal);
        Assert.Contains("capture_time", sql, StringComparison.Ordinal);
        Assert.Contains("value_configured", sql, StringComparison.Ordinal);
        Assert.Contains("value_in_use", sql, StringComparison.Ordinal);
        Assert.Contains("ORDER BY configuration_name, capture_time", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void DatabaseConfigSnapshotsSql_ReadsView_CastsSettingsToText()
    {
        var sql = Reader.DatabaseConfigSnapshotsSql;
        Assert.Contains("FROM v_database_config", sql, StringComparison.Ordinal);
        Assert.Contains("is_read_committed_snapshot_on::text", sql, StringComparison.Ordinal);
        Assert.Contains("compatibility_level::text", sql, StringComparison.Ordinal);
        Assert.Contains("is_optimized_locking_on::text", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void TraceFlagSnapshotsSql_ReadsView()
    {
        var sql = Reader.TraceFlagSnapshotsSql;
        Assert.Contains("FROM v_trace_flags", sql, StringComparison.Ordinal);
        Assert.Contains("trace_flag", sql, StringComparison.Ordinal);
        Assert.Contains("is_global", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void DatabaseScopedConfigSql_LatestSnapshot()
    {
        var sql = Reader.DatabaseScopedConfigSql;
        Assert.Contains("FROM v_database_scoped_config", sql, StringComparison.Ordinal);
        Assert.Contains("value_for_secondary", sql, StringComparison.Ordinal);
        Assert.Contains("MAX(capture_time)", sql, StringComparison.Ordinal);
    }

    /// <summary>The read must be the same latest-snapshot shape as the scoped-config sibling, over the
    /// passthrough view, selecting the reader's twelve ordinals in the collector's payload order — the
    /// original nine, then the two V137 capture modes (#3796), then the <c>capture_time</c> stamp LAST, so the
    /// modes are ordinals 10 and 11 and the stamp is 12. The Viewer's twin read carries the same tail minus the
    /// stamp, and Lite's carries the identical twelve, so the three readers of this row cannot disagree about
    /// where the modes sit.</summary>
    [Fact]
    public void QueryStoreHealthSql_LatestSnapshot_SelectsPayloadOrder()
    {
        var sql = Reader.QueryStoreHealthSql;
        Assert.Contains("FROM v_query_store_health", sql, StringComparison.Ordinal);
        Assert.Contains("MAX(capture_time)", sql, StringComparison.Ordinal);
        Assert.Contains(
            "database_name, actual_state, desired_state, readonly_reason, current_storage_size_mb, max_storage_size_mb, size_based_cleanup_mode, stale_query_threshold_days, max_plans_per_query, interval_length_minutes, query_capture_mode, wait_stats_capture_mode, capture_time",
            sql, StringComparison.Ordinal);

        var viewer = PerformanceMonitor.Darling.Viewer.ViewerDataService.QueryStoreHealthSql;
        Assert.Contains(
            "stale_query_threshold_days, max_plans_per_query, interval_length_minutes, query_capture_mode, wait_stats_capture_mode",
            viewer, StringComparison.Ordinal);

        var lite = RepoFile.ReadRepoFile("Lite", "Services", "LocalDataService.Config.cs");
        Assert.Contains(
            "SELECT database_name, actual_state, desired_state, readonly_reason, current_storage_size_mb, max_storage_size_mb, size_based_cleanup_mode, stale_query_threshold_days, max_plans_per_query, interval_length_minutes, query_capture_mode, wait_stats_capture_mode, capture_time",
            lite, StringComparison.Ordinal);
    }

    /* ---------------- #3796: the two capture modes, published trailing on both SKUs ---------------- */

    private const string DarlingToolsFile = "Darling/PerformanceMonitor.Darling.Service/Mcp/DarlingMcpConfigHistoryTools.cs";
    private const string LiteToolsFile = "Lite/Mcp/McpConfigTools.cs";

    /// <summary>The source of one tool, from its <c>[McpServerTool(Name = "…")]</c> attribute to the next tool's
    /// (or the end of the file) — the <c>McpLatestSnapshotStampTests</c> slice, so the anchors below cannot
    /// match a neighbouring tool's payload.</summary>
    private static string ToolBody(string source, string toolName)
    {
        var marker = $"[McpServerTool(Name = \"{toolName}\")";
        var start = source.IndexOf(marker, StringComparison.Ordinal);
        Assert.True(start >= 0, $"no tool named {toolName} in the source");
        var next = source.IndexOf("[McpServerTool(", start + marker.Length, StringComparison.Ordinal);
        return next < 0 ? source[start..] : source[start..next];
    }

    /// <summary>
    /// Both SKUs' <c>get_query_store_health</c> payloads end each database row with <c>query_capture_mode</c>
    /// then <c>wait_stats_capture_mode</c> — TRAILING, so a client that indexed the row by position before the
    /// rung still finds its ten fields where they were, and in the collector's order. Anchored in source rather
    /// than executed because the Darling tool needs a live store; the live theory below executes the same
    /// shape against Postgres, and Lite's <c>QueryStoreHealthCaptureModePublishTests</c> executes it on DuckDB.
    /// Single-line anchors on the raw file, ordered by index: the wait-stats assignment is the LAST <c>= r.</c>
    /// projection before the row object closes.
    /// </summary>
    [Theory]
    [InlineData(DarlingToolsFile)]
    [InlineData(LiteToolsFile)]
    public void QueryStoreHealth_PublishesTheCaptureModes_AsTheTwoTrailingFields(string file)
    {
        var body = ToolBody(RepoFile.ReadRepoFile(file.Split('/')), "get_query_store_health");

        var interval = body.IndexOf("interval_length_minutes = r.IntervalLengthMinutes,", StringComparison.Ordinal);
        var capture = body.IndexOf("query_capture_mode = r.QueryCaptureMode,", StringComparison.Ordinal);
        var waits = body.IndexOf("wait_stats_capture_mode = r.WaitStatsCaptureMode,", StringComparison.Ordinal);
        var close = body.IndexOf("}).ToList();", StringComparison.Ordinal);

        Assert.True(interval >= 0, $"{file}: the row no longer projects interval_length_minutes");
        Assert.True(capture > interval, $"{file}: query_capture_mode must follow interval_length_minutes");
        Assert.True(waits > capture, $"{file}: wait_stats_capture_mode must follow query_capture_mode");
        Assert.True(close > waits, $"{file}: the row object must close after wait_stats_capture_mode");

        /* Nothing is projected after the wait-stats mode: the tail between it and the close carries no further
           `= r.` assignment, so the pair is trailing rather than merely present. */
        var tail = body[(waits + "wait_stats_capture_mode = r.WaitStatsCaptureMode,".Length)..close];
        Assert.DoesNotContain("= r.", tail, StringComparison.Ordinal);

        /* Published as the model's nullable string, never coalesced: a `?? ""` here would erase the pre-rung /
           2016 meaning the description spells out. */
        Assert.DoesNotContain("r.QueryCaptureMode ??", body, StringComparison.Ordinal);
        Assert.DoesNotContain("r.WaitStatsCaptureMode ??", body, StringComparison.Ordinal);
    }

    /// <summary>The Darling reader propagates NULL for the two modes (the record's last two parameters are the
    /// nullable strings) and reads the stamp at the ordinal AFTER them — the ordinals the SQL pin above fixes.</summary>
    [Fact]
    public void QueryStoreHealthReader_KeepsTheModesNullable_AndReadsTheStampAfterThem()
    {
        var parameters = typeof(Reader.QueryStoreHealthReadRow).GetConstructors().Single().GetParameters();
        Assert.Equal("QueryCaptureMode", parameters[^2].Name);
        Assert.Equal("WaitStatsCaptureMode", parameters[^1].Name);
        Assert.Equal(typeof(string), parameters[^2].ParameterType);
        Assert.Equal(typeof(string), parameters[^1].ParameterType);
        var nullability = new NullabilityInfoContext();
        Assert.Equal(NullabilityState.Nullable, nullability.Create(parameters[^2]).ReadState);
        Assert.Equal(NullabilityState.Nullable, nullability.Create(parameters[^1]).ReadState);

        var source = RepoFile.ReadRepoFile("Darling", "PerformanceMonitor.Darling.Service", "Mcp", "DarlingConfigHistoryReader.cs");
        Assert.Contains("reader.IsDBNull(10) ? null : reader.GetString(10),", source, StringComparison.Ordinal);
        Assert.Contains("reader.IsDBNull(11) ? null : reader.GetString(11)));", source, StringComparison.Ordinal);
        Assert.Contains("capturedAt ??= reader.GetDateTime(12);", source, StringComparison.Ordinal);

        /* The Lite twin reads the same ordinals and keeps the same nulls. */
        var lite = RepoFile.ReadRepoFile("Lite", "Services", "LocalDataService.Config.cs");
        Assert.Contains("QueryCaptureMode = reader.IsDBNull(10) ? null : reader.GetString(10),", lite, StringComparison.Ordinal);
        Assert.Contains("WaitStatsCaptureMode = reader.IsDBNull(11) ? null : reader.GetString(11),", lite, StringComparison.Ordinal);
        Assert.Contains("CaptureTime = reader.GetDateTime(12),", lite, StringComparison.Ordinal);
    }

    /// <summary>
    /// The tool's description carries the paragraph the issue asked for — what <c>ALL</c> / <c>AUTO</c> /
    /// <c>CUSTOM</c> / <c>NONE</c> mean for plan churn, what <c>wait_stats_capture_mode</c> costs, what the null
    /// means, and who consumes the fields — and says the same words on both SKUs. The Darling text is read off
    /// the attribute; Lite's is read off its source through the same anchored regex the stamp census uses, so
    /// a concatenated description (which that census cannot read) fails here first.
    /// </summary>
    [Fact]
    public void QueryStoreHealth_Description_ExplainsTheCaptureModes_IdenticallyOnBothSkus()
    {
        var darling = ToolMethods().Single(m => m.GetCustomAttribute<McpServerToolAttribute>()!.Name == "get_query_store_health")
            .GetCustomAttribute<DescriptionAttribute>()!.Description;

        var liteBody = ToolBody(RepoFile.ReadRepoFile(LiteToolsFile.Split('/')), "get_query_store_health");
        var liteAttribute = System.Text.RegularExpressions.Regex.Match(
            liteBody, @"\A\[McpServerTool\(Name = ""get_query_store_health""\), Description\(""((?:[^""\\]|\\.)*)""\)\]");
        Assert.True(liteAttribute.Success, "Lite's get_query_store_health description is not one string literal on its attribute");
        var lite = System.Text.RegularExpressions.Regex.Unescape(liteAttribute.Groups[1].Value);

        Assert.Equal(darling, lite);

        foreach (var sentence in new[]
        {
            "query_capture_mode and wait_stats_capture_mode",
            "the two trailing fields",
            "CAPTURE MODE IS THE PLAN-CHURN KNOB",
            "ALL captures every query the engine compiles, one-off ad hoc statements included",
            "each distinct text is a new query with a new plan",
            "AUTO skips insignificant queries",
            "default since SQL Server 2019",
            "CUSTOM (2019+) is AUTO with operator-set thresholds",
            "NONE stops capturing NEW queries",
            "wait_stats_capture_mode ON (the default) records per-plan wait statistics",
            "OFF saves both",
            "*_desc spelling verbatim",
            "null means the row was written by a build that did not record it or, for wait_stats_capture_mode, the engine is older than SQL Server 2017",
            "never OFF",
            "Consumed by the Viewer's Query Store grid",
            /* #3898 D4: the issue ref that used to sit after this tool name came off the wire (head and tail
               on both SKUs); the sentence it named a source for is otherwise unchanged. */
            "get_query_store_clutter as its churn",
            "renders no verdict on them",
            /* The sentences the tool already carried stay. */
            "desired READ_WRITE with actual READ_ONLY",
            "LATEST IS A TIME",
        })
        {
            Assert.Contains(sentence, darling, StringComparison.Ordinal);
        }

        /* The web catalogue row names the fields too, so a client reading that index rather than the tool list
           learns the row grew. The server instructions carry no per-tool row (#5779): the tool's own
           description is the one copy, pinned above. */
        Assert.DoesNotContain("`get_query_store_health` |", DarlingMcpInstructions.Text, StringComparison.Ordinal);
        Assert.DoesNotContain("`get_query_store_health` |", RepoFile.ReadRepoFile("Lite", "Mcp", "McpInstructions.cs"), StringComparison.Ordinal);
        Assert.Contains("[\"get_query_store_health\"] = R(CatConfig, \"Per-database Query Store health: actual vs desired state, readonly_reason, storage vs cap, and the two capture modes (query_capture_mode ALL / AUTO / CUSTOM / NONE, wait_stats_capture_mode ON / OFF; null on a pre-rung row or a pre-2017 engine).\"", RepoFile.ReadRepoFile("Darling", "PerformanceMonitor.Darling.Service", "DarlingWebEndpoints.cs"), StringComparison.Ordinal);
    }

    /// <summary>
    /// The three grids that render this row grew the same two trailing columns: the web tile's
    /// <c>QS_HEALTH_COLUMNS</c> ends with the two payload keys (formatless, so the renderer prints a null as
    /// the page's dash), and both WPF Query Store grids end with <c>Capture Mode</c>, <c>Wait Stats
    /// Capture</c> then <c>Collected</c> (#4966, bound to <c>CaptureTimeLocal</c>), bound to the display properties that render a null as the same glyph — and the two XAML
    /// grids carry the identical binding sequence, the way every twinned grid in the two front ends does.
    /// </summary>
    [Fact]
    public void QueryStoreHealth_EveryGrid_EndsWithTheTwoCaptureModeColumnsThenCollected()
    {
        var js = RepoFile.ReadRepoFile("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js", "pages", "server-tabs.js");
        var marker = "const QS_HEALTH_COLUMNS = [";
        var at = js.IndexOf(marker, StringComparison.Ordinal);
        Assert.True(at >= 0, "server-tabs.js no longer defines QS_HEALTH_COLUMNS");
        var end = js.IndexOf("];", at, StringComparison.Ordinal);
        var keys = System.Text.RegularExpressions.Regex.Matches(js[(at + marker.Length)..end], @"\{ key: ""([a-z_]+)""[^}]*\}")
            .Select(m => (Key: m.Groups[1].Value, Spec: m.Value))
            .ToList();
        Assert.True(keys.Count >= 12, $"only {keys.Count} QS_HEALTH_COLUMNS entries parsed — the scan is broken");
        Assert.Equal("query_capture_mode", keys[^2].Key);
        Assert.Equal("wait_stats_capture_mode", keys[^1].Key);
        Assert.DoesNotContain("format:", keys[^2].Spec, StringComparison.Ordinal);
        Assert.DoesNotContain("format:", keys[^1].Spec, StringComparison.Ordinal);

        var viewerBindings = GridBindings(RepoFile.ReadRepoFile("Darling", "PerformanceMonitor.Darling.Viewer", "ViewerServerTab.xaml"));
        var liteBindings = GridBindings(RepoFile.ReadRepoFile("Lite", "Controls", "ServerTab.xaml"));
        Assert.Equal(viewerBindings, liteBindings);
        Assert.Equal("CaptureModeDisplay", viewerBindings[^3]);
        Assert.Equal("WaitStatsCaptureModeDisplay", viewerBindings[^2]);
        Assert.Equal("CaptureTimeLocal", viewerBindings[^1]);

        foreach (var xaml in new[] { RepoFile.ReadRepoFile("Darling", "PerformanceMonitor.Darling.Viewer", "ViewerServerTab.xaml"), RepoFile.ReadRepoFile("Lite", "Controls", "ServerTab.xaml") })
        {
            var grid = QueryStoreHealthGrid(xaml);
            Assert.Contains("Tag=\"CaptureModeDisplay\"", grid, StringComparison.Ordinal);
            Assert.Contains("<TextBlock Text=\"Capture Mode\"", grid, StringComparison.Ordinal);
            Assert.Contains("Tag=\"WaitStatsCaptureModeDisplay\"", grid, StringComparison.Ordinal);
            Assert.Contains("<TextBlock Text=\"Wait Stats Capture\"", grid, StringComparison.Ordinal);
        }

        /* The display properties exist on both row classes and render the null as the dash, never as "" or OFF. */
        var viewerRow = new PerformanceMonitor.Darling.Viewer.QueryStoreHealthRow();
        Assert.Equal("\u2014", viewerRow.CaptureModeDisplay);
        Assert.Equal("\u2014", viewerRow.WaitStatsCaptureModeDisplay);
        viewerRow.QueryCaptureMode = "ALL";
        viewerRow.WaitStatsCaptureMode = "ON";
        Assert.Equal("ALL", viewerRow.CaptureModeDisplay);
        Assert.Equal("ON", viewerRow.WaitStatsCaptureModeDisplay);
        var liteRow = RepoFile.ReadRepoFile("Lite", "Services", "LocalDataService.Config.cs");
        Assert.Contains("public string CaptureModeDisplay => QueryCaptureMode ?? \"\u2014\";", liteRow, StringComparison.Ordinal);
        Assert.Contains("public string WaitStatsCaptureModeDisplay => WaitStatsCaptureMode ?? \"\u2014\";", liteRow, StringComparison.Ordinal);
    }

    /// <summary>The <c>QueryStoreHealthGrid</c> element of a server-tab XAML, from its opening tag to its closing one.</summary>
    private static string QueryStoreHealthGrid(string xaml)
    {
        var start = xaml.IndexOf("x:Name=\"QueryStoreHealthGrid\"", StringComparison.Ordinal);
        Assert.True(start >= 0, "no QueryStoreHealthGrid in the XAML");
        var end = xaml.IndexOf("</DataGrid>", start, StringComparison.Ordinal);
        Assert.True(end > start, "QueryStoreHealthGrid is unterminated");
        return xaml[start..end];
    }

    /// <summary>The binding paths of the grid's columns, in declaration (= render) order.</summary>
    private static string[] GridBindings(string xaml) =>
        System.Text.RegularExpressions.Regex.Matches(QueryStoreHealthGrid(xaml), @"Binding=""\{Binding ([A-Za-z]+)")
            .Select(m => m.Groups[1].Value)
            .ToArray();

    [Theory]
    [InlineData(nameof(Reader.ServerConfigSnapshotsSql))]
    [InlineData(nameof(Reader.DatabaseConfigSnapshotsSql))]
    [InlineData(nameof(Reader.TraceFlagSnapshotsSql))]
    [InlineData(nameof(Reader.DatabaseScopedConfigSql))]
    [InlineData(nameof(Reader.QueryStoreHealthSql))]
    public void Reads_ArePostgresDialect_NoTsqlIsms(string sqlName)
    {
        var sql = sqlName switch
        {
            nameof(Reader.ServerConfigSnapshotsSql) => Reader.ServerConfigSnapshotsSql,
            nameof(Reader.DatabaseConfigSnapshotsSql) => Reader.DatabaseConfigSnapshotsSql,
            nameof(Reader.TraceFlagSnapshotsSql) => Reader.TraceFlagSnapshotsSql,
            nameof(Reader.DatabaseScopedConfigSql) => Reader.DatabaseScopedConfigSql,
            _ => Reader.QueryStoreHealthSql,
        };
        var lower = sql.ToLowerInvariant();
        Assert.DoesNotContain("getdate", lower);
        Assert.DoesNotContain("convert(", lower);   /* ::text casts, not T-SQL CONVERT */
        Assert.DoesNotContain("top (", lower);
        Assert.DoesNotContain("isnull(", lower);
        Assert.DoesNotContain("N'", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("@", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void DatabaseConfigSettingNames_Match27CollectorColumns_InOrder()
    {
        var table = PgSchemaGenerator.CreateTable(DatabaseConfigCollector.Instance);
        Assert.Equal(27, ConfigChangeDiff.DatabaseConfigChangeSettingNames.Count);
        foreach (var name in ConfigChangeDiff.DatabaseConfigChangeSettingNames)
            Assert.Contains(name, table, StringComparison.Ordinal);

        /* The change-diff walks these positionally, so their order must match the SELECT's column order. */
        Assert.Equal("state_desc", ConfigChangeDiff.DatabaseConfigChangeSettingNames[0]);
        Assert.Equal("is_optimized_locking_on", ConfigChangeDiff.DatabaseConfigChangeSettingNames[^1]);
    }

    /* ---------------- C# snapshot-diff logic (no live PG) ---------------- */

    private static readonly DateTime T0 = new(2026, 7, 1, 0, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime T1 = new(2026, 7, 2, 0, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime T2 = new(2026, 7, 3, 0, 0, 0, DateTimeKind.Unspecified);

    [Fact]
    public void ServerConfigChanges_DetectsValueMove_NewestFirst()
    {
        var snapshots = new List<ConfigChangeDiff.ServerConfigSnapshot>
        {
            new(T0, "max degree of parallelism", 0, 0, true, true),
            new(T1, "max degree of parallelism", 4, 4, true, true),   /* changed */
            new(T0, "cost threshold for parallelism", 5, 5, true, true),
            new(T1, "cost threshold for parallelism", 5, 5, true, true), /* unchanged */
        };

        var changes = ConfigChangeDiff.DiffServerConfigChanges(snapshots, T0, DateTime.MaxValue);
        var change = Assert.Single(changes);
        Assert.Equal("max degree of parallelism", change.ConfigurationName);
        Assert.Equal(0L, change.OldValueConfigured);
        Assert.Equal(4L, change.NewValueConfigured);
        Assert.Equal(T1, change.ChangeTime);
    }

    [Fact]
    public void ServerConfigChanges_SingleSnapshot_YieldsNothing_AndWindowFilters()
    {
        var single = new List<ConfigChangeDiff.ServerConfigSnapshot> { new(T0, "max server memory (MB)", 8000, 8000, true, true) };
        Assert.Empty(ConfigChangeDiff.DiffServerConfigChanges(single, T0, DateTime.MaxValue));

        var twoOld = new List<ConfigChangeDiff.ServerConfigSnapshot>
        {
            new(T0, "max server memory (MB)", 8000, 8000, true, true),
            new(T1, "max server memory (MB)", 16000, 16000, true, true),
        };
        /* The change is at T1 — a window starting at T2 excludes it. */
        Assert.Empty(ConfigChangeDiff.DiffServerConfigChanges(twoOld, T2, DateTime.MaxValue));
        Assert.Single(ConfigChangeDiff.DiffServerConfigChanges(twoOld, T0, DateTime.MaxValue));
    }

    [Fact]
    public void TraceFlagChanges_DetectsEnableDisableModify()
    {
        var snapshots = new List<ConfigChangeDiff.TraceFlagSnapshot>
        {
            /* T0: 3226 global on. */
            new(T0, 3226, true, true, false),
            /* T1: 3226 still on, 1117 appears (enabled), 3226 scope unchanged. */
            new(T1, 3226, true, true, false),
            new(T1, 1117, true, true, false),
            /* T2: 1117 disappears (disabled), 3226 becomes session-scoped (modified). */
            new(T2, 3226, true, false, true),
        };

        var changes = ConfigChangeDiff.DiffTraceFlagChanges(snapshots, T0, DateTime.MaxValue);
        Assert.Equal(3, changes.Count);
        Assert.Contains(changes, c => c.TraceFlag == 1117 && c.ChangeType == "enabled" && c.ChangeTime == T1);
        Assert.Contains(changes, c => c.TraceFlag == 1117 && c.ChangeType == "disabled" && c.ChangeTime == T2);
        Assert.Contains(changes, c => c.TraceFlag == 3226 && c.ChangeType == "modified" && c.ChangeTime == T2);
    }

    [Fact]
    public void DatabaseConfigChanges_UnpivotsWideRow_NamesTheChangedColumn()
    {
        const int rcsiIndex = 10; /* is_read_committed_snapshot_on */
        Assert.Equal("is_read_committed_snapshot_on", ConfigChangeDiff.DatabaseConfigChangeSettingNames[rcsiIndex]);

        var snapshots = new List<ConfigChangeDiff.DatabaseConfigSnapshot>
        {
            new(T0, "StackOverflow", DbValues()),
            new(T1, "StackOverflow", DbValues((rcsiIndex, "true"))),  /* RCSI flipped on */
        };

        var changes = ConfigChangeDiff.DiffDatabaseConfigChanges(snapshots, T0, DateTime.MaxValue);
        var change = Assert.Single(changes);
        Assert.Equal("StackOverflow", change.DatabaseName);
        Assert.Equal("is_read_committed_snapshot_on", change.SettingName);
        Assert.Equal("false", change.OldValue);
        Assert.Equal("true", change.NewValue);
        Assert.Equal(T1, change.ChangeTime);
    }

    [Fact]
    public void DatabaseConfigChanges_OptimizedLocking_FirstReadIsNotAChange_ButAFlipIs()
    {
        var index = ConfigChangeDiff.DatabaseConfigChangeSettingNames.ToList().IndexOf("is_optimized_locking_on");
        Assert.True(index >= 0);

        var firstRead = new List<ConfigChangeDiff.DatabaseConfigSnapshot>
        {
            new(T0, "Sales", DbValues((index, null))),
            new(T1, "Sales", DbValues((index, "true"))),
        };
        Assert.Empty(ConfigChangeDiff.DiffDatabaseConfigChanges(firstRead, T0, DateTime.MaxValue));

        var flip = new List<ConfigChangeDiff.DatabaseConfigSnapshot>
        {
            new(T0, "Sales", DbValues((index, "true"))),
            new(T1, "Sales", DbValues((index, "false"))),
        };
        var change = Assert.Single(ConfigChangeDiff.DiffDatabaseConfigChanges(flip, T0, DateTime.MaxValue));
        Assert.Equal("is_optimized_locking_on", change.SettingName);
        Assert.Equal("true", change.OldValue);
        Assert.Equal("false", change.NewValue);

        /* Only this column: another setting going NULL to a value is still reported. */
        var other = new List<ConfigChangeDiff.DatabaseConfigSnapshot>
        {
            new(T0, "Sales", DbValues((3, null))),
            new(T1, "Sales", DbValues((3, "FULL"))),
        };
        Assert.Single(ConfigChangeDiff.DiffDatabaseConfigChanges(other, T0, DateTime.MaxValue));
    }

    [Fact]
    public void DatabaseConfigChanges_PerDatabase_UnchangedYieldsNothing()
    {
        var snapshots = new List<ConfigChangeDiff.DatabaseConfigSnapshot>
        {
            new(T0, "DbA", DbValues()),
            new(T1, "DbA", DbValues()),          /* no change */
            new(T0, "DbB", DbValues((3, "FULL"))),
            new(T1, "DbB", DbValues((3, "SIMPLE"))),  /* recovery_model changed */
        };

        var changes = ConfigChangeDiff.DiffDatabaseConfigChanges(snapshots, T0, DateTime.MaxValue);
        var change = Assert.Single(changes);
        Assert.Equal("DbB", change.DatabaseName);
        Assert.Equal("recovery_model", change.SettingName);
        Assert.Equal("FULL", change.OldValue);
        Assert.Equal("SIMPLE", change.NewValue);
    }

    private static string?[] DbValues(params (int Index, string? Value)[] overrides)
    {
        var values = new string?[ConfigChangeDiff.DatabaseConfigChangeSettingNames.Count];
        for (var i = 0; i < values.Length; i++)
            values[i] = "false";
        foreach (var (index, value) in overrides)
            values[index] = value;
        return values;
    }

    /* ---------------- advertised MCP schema ---------------- */

    private static List<ModelContextProtocol.Protocol.Tool> BuildToolSchemas()
    {
        var services = new ServiceCollection();
        services.AddSingleton(typeof(NpgsqlDataSource), _ => null!);
        services.AddMcpServer().WithGeminiCompatibleTools<DarlingMcpConfigHistoryTools>();
        using var provider = services.BuildServiceProvider();
        return provider.GetServices<McpServerTool>().Select(t => t.ProtocolTool).ToList();
    }

    [Fact]
    public void AdvertisedSchema_IsGeminiClean_ForAllFiveTools_NoRequiredParams()
    {
        var tools = BuildToolSchemas();
        Assert.Equal(5, tools.Count);
        var violations = tools.SelectMany(t => DarlingMcpSchemaAssert.Violations(t.Name, t.InputSchema)).ToList();
        Assert.True(violations.Count == 0, "Gemini-incompatible schema keywords leaked:\n" + string.Join("\n", violations));
        foreach (var t in tools)
            Assert.Empty(DarlingMcpSchemaAssert.RequiredOf(t.InputSchema));
    }
}

/// <summary>
/// Gated (DARLING_TEST_PG) live round-trips for the config tools. Plants two server_config snapshots (one
/// setting changed), two trace-flag snapshots (a flag disappears), a database_scoped_config snapshot, then
/// asserts the change tools surface the change and the scoped-config tool round-trips.
/// </summary>
[Collection("live-postgres")]
public sealed class DarlingMcpConfigHistoryToolsLivePostgresTests
{
    private const string ServerName = "darling-mcp-confighist-e2e";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private const string Db = "StackOverflow";
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task ConfigTools_ReadPlantedSnapshots_AgainstDevPostgres()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live config-tools test.");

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
            var older = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddHours(-2);
            var newer = older.AddHours(1);

            foreach (var (t, configured) in new[] { (older, 0L), (newer, 4L) })
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO server_config (config_id, capture_time, server_id, server_name, configuration_name, value_configured, value_in_use, is_dynamic, is_advanced)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)",
                    CollectionIdGenerator.Next(), t, ServerId, ServerName, "max degree of parallelism", configured, configured, true, true);

            /* Trace flag 1117 present at the older capture, absent at the newer → 'disabled'. */
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO trace_flags (config_id, capture_time, server_id, server_name, trace_flag, status, is_global, is_session)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8)",
                CollectionIdGenerator.Next(), older, ServerId, ServerName, 1117, true, true, false);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO trace_flags (config_id, capture_time, server_id, server_name, trace_flag, status, is_global, is_session)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8)",
                CollectionIdGenerator.Next(), newer, ServerId, ServerName, 3226, true, true, false);

            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO database_scoped_config (config_id, capture_time, server_id, server_name, database_name, configuration_name, value, value_for_secondary)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8)",
                CollectionIdGenerator.Next(), newer, ServerId, ServerName, Db, "MAXDOP", "8", null);

            /* Query Store health: the cap-hit shape the tool exists to surface — desired READ_WRITE,
               actual READ_ONLY, readonly_reason 65536 (storage cap reached) — on a database whose capture
               mode is the plan-churn factory (#3796: ALL, wait stats ON); beside it a 2016-shaped row (AUTO,
               wait stats NULL because the engine has no such column) and a pre-rung row that never had either
               column written, so the tool's three null/non-null combinations are all executed against the
               real store. */
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO query_store_health (config_id, capture_time, server_id, server_name, database_name, actual_state, desired_state, readonly_reason, current_storage_size_mb, max_storage_size_mb, size_based_cleanup_mode, stale_query_threshold_days, max_plans_per_query, interval_length_minutes, query_capture_mode, wait_stats_capture_mode)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)",
                CollectionIdGenerator.Next(), newer, ServerId, ServerName, Db, "READ_ONLY", "READ_WRITE", 65536, 1000L, 1000L, "AUTO", 30L, 200L, 60L, "ALL", "ON");
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO query_store_health (config_id, capture_time, server_id, server_name, database_name, actual_state, desired_state, readonly_reason, current_storage_size_mb, max_storage_size_mb, size_based_cleanup_mode, stale_query_threshold_days, max_plans_per_query, interval_length_minutes, query_capture_mode, wait_stats_capture_mode)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)",
                CollectionIdGenerator.Next(), newer, ServerId, ServerName, "legacy2016", "READ_WRITE", "READ_WRITE", 0, 100L, 1000L, "AUTO", 30L, 200L, 60L, "AUTO", null);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO query_store_health (config_id, capture_time, server_id, server_name, database_name, actual_state, desired_state, readonly_reason, current_storage_size_mb, max_storage_size_mb, size_based_cleanup_mode, stale_query_threshold_days, max_plans_per_query, interval_length_minutes)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)",
                CollectionIdGenerator.Next(), newer, ServerId, ServerName, "prerung", "READ_WRITE", "READ_WRITE", 0, 50L, 1000L, "AUTO", 30L, 200L, 60L);

            var serverChanges = await DarlingMcpConfigHistoryTools.GetServerConfigChanges(postgres, ServerName);
            DarlingMcpTestData.AssertEnvelope(serverChanges, ServerName, "changes");
            Assert.Contains("max degree of parallelism", serverChanges, StringComparison.Ordinal);

            var tfChanges = await DarlingMcpConfigHistoryTools.GetTraceFlagChanges(postgres, ServerName);
            DarlingMcpTestData.AssertEnvelope(tfChanges, ServerName, "changes");
            Assert.Contains("disabled", tfChanges, StringComparison.Ordinal);

            var scoped = await DarlingMcpConfigHistoryTools.GetDatabaseScopedConfig(postgres, ServerName);
            DarlingMcpTestData.AssertEnvelope(scoped, ServerName, "databases");
            Assert.Contains("MAXDOP", scoped, StringComparison.Ordinal);

            var qsh = await DarlingMcpConfigHistoryTools.GetQueryStoreHealth(postgres, ServerName);
            DarlingMcpTestData.AssertEnvelope(qsh, ServerName, "databases");
            JsonAssert.Contains("\"state_matches_desired\": false", qsh);
            Assert.Contains("storage cap reached", qsh, StringComparison.Ordinal);
            JsonAssert.Contains("\"pct_of_cap\": 100", qsh);

            /* #3796: the two capture modes come back verbatim where the store has them, null where it does not
               (the 2016 row's wait stats; both on the pre-rung row), and they are the LAST two keys of every
               database object — trailing on the wire, not merely present. */
            using (var doc = System.Text.Json.JsonDocument.Parse(qsh))
            {
                var databases = doc.RootElement.GetProperty("databases").EnumerateArray()
                    .ToDictionary(d => d.GetProperty("database_name").GetString()!, d => d, StringComparer.Ordinal);
                Assert.Equal(3, databases.Count);

                Assert.Equal("ALL", databases[Db].GetProperty("query_capture_mode").GetString());
                Assert.Equal("ON", databases[Db].GetProperty("wait_stats_capture_mode").GetString());
                Assert.Equal("AUTO", databases["legacy2016"].GetProperty("query_capture_mode").GetString());
                Assert.Equal(System.Text.Json.JsonValueKind.Null, databases["legacy2016"].GetProperty("wait_stats_capture_mode").ValueKind);
                Assert.Equal(System.Text.Json.JsonValueKind.Null, databases["prerung"].GetProperty("query_capture_mode").ValueKind);
                Assert.Equal(System.Text.Json.JsonValueKind.Null, databases["prerung"].GetProperty("wait_stats_capture_mode").ValueKind);

                foreach (var row in databases.Values)
                {
                    var keys = row.EnumerateObject().Select(p => p.Name).ToArray();
                    Assert.Equal("query_capture_mode", keys[^2]);
                    Assert.Equal("wait_stats_capture_mode", keys[^1]);
                    Assert.Equal("database_name", keys[0]);
                }
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /* #4966 window-floor cases for the three change tools. The coverage probe measures the purge edge from the store's own clock,
       so the anchor is the current minute and every seeded instant is an offset from it. */
    private static DateTime AnchorNow()
    {
        var now = DateTime.UtcNow;
        return new DateTime(now.Year, now.Month, now.Day, now.Hour, now.Minute, 0, DateTimeKind.Utc);
    }

    private static readonly string[] WindowTools = ["get_server_config_changes", "get_database_config_changes", "get_trace_flag_changes"];

    private static string TableOf(string tool) => tool switch
    {
        "get_server_config_changes" => "server_config",
        "get_database_config_changes" => "database_config",
        _ => "trace_flags",
    };

    private static string WindowServerName(string tool, string window) => "darling-mcp-confighist-window-" + window + "-" + TableOf(tool);

    private static Task<string> CallAsync(NpgsqlDataSource postgres, string tool, string server, int hours, DateTime end)
    {
        var asOf = WebDataStartNote.FormatWindowEnd(end);
        return tool switch
        {
            "get_server_config_changes" => DarlingMcpConfigHistoryTools.GetServerConfigChanges(postgres, server, hours, asOf),
            "get_database_config_changes" => DarlingMcpConfigHistoryTools.GetDatabaseConfigChanges(postgres, server, hours, asOf),
            _ => DarlingMcpConfigHistoryTools.GetTraceFlagChanges(postgres, server, hours, asOf),
        };
    }

    /// <summary>A server registered at <paramref name="created"/>, its runs of the tool's collector logged every
    /// <paramref name="stepMinutes"/> minutes from <paramref name="runsFrom"/> to <paramref name="runsTo"/> (none when null), and one config snapshot
    /// at each of <paramref name="snapshots"/>, each differing from the one before it (so every snapshot after the first is a change).</summary>
    private static async Task SeedWindowServerAsync(
        NpgsqlConnection connection, string tool, string name, DateTime created, DateTime? runsFrom, DateTime runsTo, int stepMinutes, DateTime[] snapshots, System.Threading.CancellationToken ct, int runRows = 0, DateTime? otherCollectorRunAt = null)
    {
        var serverId = ServerIdHelper.GetDeterministicHashCode(name);
        await DeleteWindowServerAsync(connection, name, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, serverId, name, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET created_date = $2 WHERE server_id = $1", serverId, DarlingMcpTestData.Naive(created));

        if (runsFrom is DateTime from)
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
SELECT row_number() OVER (), $1, $2, $3, t, 12, 'SUCCESS', $7
FROM generate_series($4::timestamp, $5::timestamp, make_interval(mins => $6)) AS t",
                serverId, name, TableOf(tool), DarlingMcpTestData.Naive(from), DarlingMcpTestData.Naive(runsTo), stepMinutes, runRows);
        }

        /* #10250: a run of another collector keeps the server collecting now (#7167), so a window this tool's collector holds nothing in is that
           collector's alone: it is not a server the collector never ran for (unavailable) or an offline one. */
        if (otherCollectorRunAt is DateTime otherRun)
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
VALUES (900000001, $1, $2, 'wait_stats', $3, 12, 'SUCCESS', 0)",
                serverId, name, DarlingMcpTestData.Naive(otherRun));
        }

        for (var i = 0; i < snapshots.Length; i++)
        {
            var at = DarlingMcpTestData.Naive(snapshots[i]);
            switch (tool)
            {
                case "get_server_config_changes":
                    await DarlingMcpTestData.ExecAsync(connection, ct,
                        @"INSERT INTO server_config (config_id, capture_time, server_id, server_name, configuration_name, value_configured, value_in_use, is_dynamic, is_advanced)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)",
                        CollectionIdGenerator.Next(), at, serverId, name, "max degree of parallelism", (long)i, (long)i, true, true);
                    break;
                case "get_database_config_changes":
                    await DarlingMcpTestData.ExecAsync(connection, ct,
                        "INSERT INTO database_config (config_id, capture_time, server_id, server_name, database_name, recovery_model) VALUES ($1,$2,$3,$4,$5,$6)",
                        CollectionIdGenerator.Next(), at, serverId, name, Db, i % 2 == 0 ? "FULL" : "SIMPLE");
                    break;
                default:
                    await DarlingMcpTestData.ExecAsync(connection, ct,
                        @"INSERT INTO trace_flags (config_id, capture_time, server_id, server_name, trace_flag, status, is_global, is_session)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8)",
                        CollectionIdGenerator.Next(), at, serverId, name, 1000 + i, true, true, false);
                    break;
            }
        }
    }

    private static async Task DeleteWindowServerAsync(NpgsqlConnection connection, string name, System.Threading.CancellationToken ct)
    {
        var serverId = ServerIdHelper.GetDeterministicHashCode(name);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "DELETE FROM config_collector_schedules WHERE server_id = $1 AND collector_name IN ('server_config', 'database_config', 'trace_flags')", serverId);
        foreach (var table in new[] { "server_config", "database_config", "trace_flags", "collection_log", "servers" })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, $"DELETE FROM {table} WHERE server_id = $1", serverId);
        }
    }

    private async Task ForEachWindowToolAsync(
        string window, Func<NpgsqlConnection, NpgsqlDataSource, string, string, DateTime, Task> seedAndAssert)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live config-tools test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        /* A fleet-wide override row for one of the three collectors (another test's leftover on a shared store) moves the purge edge
           off the default these cases assume, so the fleet rows are set aside and put back in the finally. */
        var savedFleetRows = new List<(string Name, int? Frequency, int? Retention, bool Enabled, string[]? Databases)>();
        await using (var save = new NpgsqlCommand(
            "SELECT collector_name, frequency_minutes, retention_days, enabled, databases FROM config_collector_schedules WHERE server_id IS NULL AND lower(collector_name) IN ('server_config', 'database_config', 'trace_flags')", connection))
        await using (var saved = await save.ExecuteReaderAsync(ct))
        {
            while (await saved.ReadAsync(ct))
            {
                savedFleetRows.Add((saved.GetString(0),
                    saved.IsDBNull(1) ? null : saved.GetInt32(1),
                    saved.IsDBNull(2) ? null : saved.GetInt32(2),
                    saved.GetBoolean(3),
                    saved.IsDBNull(4) ? null : (string[])saved.GetValue(4)));
            }
        }

        await DarlingMcpTestData.ExecAsync(connection, ct,
            "DELETE FROM config_collector_schedules WHERE server_id IS NULL AND lower(collector_name) IN ('server_config', 'database_config', 'trace_flags')");

        var bodySucceeded = false;
        try
        {
            foreach (var tool in WindowTools)
            {
                await seedAndAssert(connection, postgres, tool, WindowServerName(tool, window), AnchorNow());
            }

            bodySucceeded = true;
        }
        finally
        {
            foreach (var row in savedFleetRows)
            {
                await DarlingMcpTestData.ExecAsync(connection, System.Threading.CancellationToken.None,
                    "INSERT INTO config_collector_schedules (server_id, collector_name, frequency_minutes, retention_days, enabled, databases) VALUES (NULL, $1, $2, $3, $4, $5) ON CONFLICT DO NOTHING",
                    row.Name, (object?)row.Frequency ?? DBNull.Value, (object?)row.Retention ?? DBNull.Value, row.Enabled, (object?)row.Databases ?? DBNull.Value);
            }

            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                foreach (var tool in WindowTools)
                {
                    await DeleteWindowServerAsync(cleanup, WindowServerName(tool, window), cleanupCt);
                }
            });
        }
    }

    private static System.Text.Json.JsonElement Parse(string json) => System.Text.Json.JsonDocument.Parse(json).RootElement.Clone();

    /// <summary>Collection starts inside the window: registered two days ago, read over 168 hours. The keys name where it starts and sit right after hours_back.</summary>
    [Fact]
    public async Task ADataAnswer_ForAServerAddedTwoDaysAgo_NamesWhereCoverageStarts_AgainstDevPostgres()
    {
        var ct = TestContext.Current.CancellationToken;
        await ForEachWindowToolAsync("added", async (connection, postgres, tool, name, end) =>
        {
            var added = end.AddDays(-2);
            await SeedWindowServerAsync(connection, tool, name, added, added, end, 30, [end.AddDays(-1), end.AddHours(-12)], ct);

            var root = Parse(await CallAsync(postgres, tool, name, 168, end));

            Assert.True(root.GetProperty("window_truncated").GetBoolean(), tool);
            Assert.Equal(McpHelpers.FormatEffectiveStart(added), root.GetProperty("effective_start").GetString());
            Assert.Equal(
                DarlingMcpWindowNotice.Build(added, end.AddHours(-168), TableOf(tool)).TruncationNote,
                root.GetProperty("truncation_note").GetString());
            Assert.True(root.GetProperty("change_count").GetInt32() > 0, tool);
            Assert.False(root.TryGetProperty("effective_hours_back", out _), tool);

            var names = root.EnumerateObject().Select(p => p.Name).ToList();
            var at = names.IndexOf("hours_back");
            /* #5244 PR6: get_database_config_changes echoes database_name (null for all) after the window notice. */
            Assert.Equal(
                tool == "get_database_config_changes"
                    ? ["effective_start", "window_truncated", "truncation_note", "database_name", "change_count"]
                    : ["effective_start", "window_truncated", "truncation_note", "change_count"],
                names.Skip(at + 1).Take(tool == "get_database_config_changes" ? 5 : 4));
        });
    }

    /// <summary>A quiet start: registered a month ago, its first snapshot two days into the window. The store covered the whole window: false, the asked start.</summary>
    [Fact]
    public async Task ADataAnswer_WhoseFirstSnapshotComesLate_IsCovered_AgainstDevPostgres()
    {
        var ct = TestContext.Current.CancellationToken;
        await ForEachWindowToolAsync("quiet", async (connection, postgres, tool, name, end) =>
        {
            await SeedWindowServerAsync(connection, tool, name, end.AddDays(-30), end.AddDays(-8), end, 60, [end.AddDays(-5), end.AddDays(-4)], ct);

            var root = Parse(await CallAsync(postgres, tool, name, 168, end));

            Assert.False(root.GetProperty("window_truncated").GetBoolean(), tool);
            Assert.Equal(System.Text.Json.JsonValueKind.Null, root.GetProperty("truncation_note").ValueKind);
            var effectiveStart = DateTime.Parse(root.GetProperty("effective_start").GetString()!, System.Globalization.CultureInfo.InvariantCulture, System.Globalization.DateTimeStyles.RoundtripKind);
            Assert.InRange((effectiveStart - end.AddHours(-168)).TotalSeconds, 0, 120);
        });
    }

    /// <summary>An empty one-hour window with no run and no snapshot: the hints say NOT covered, keep the existing keys, and add the three after them.</summary>
    [Fact]
    public async Task AnEmptyHour_WithNoRun_CarriesHintsThatSayTheStoreHoldsNoCollection_AgainstDevPostgres()
    {
        var ct = TestContext.Current.CancellationToken;
        await ForEachWindowToolAsync("norun", async (connection, postgres, tool, name, end) =>
        {
            /* #10250: the collector ran once, 20 days ago (a collector with no run at all answers unavailable), so the window holds no run. */
            await SeedWindowServerAsync(connection, tool, name, end.AddDays(-30), end.AddDays(-20), end.AddDays(-20), 30, [], ct, otherCollectorRunAt: end.AddMinutes(-1));

            var root = Parse(await CallAsync(postgres, tool, name, 1, end));

            Assert.Equal("empty", root.GetProperty("status").GetString());
            var hints = root.GetProperty("hints");
            Assert.True(hints.GetProperty("window_truncated").GetBoolean(), tool);
            Assert.Equal(System.Text.Json.JsonValueKind.Null, hints.GetProperty("effective_start").ValueKind);
            Assert.Contains("no collection of " + TableOf(tool), hints.GetProperty("truncation_note").GetString(), StringComparison.Ordinal);
            Assert.Equal(["server", "snapshot_count", "effective_start", "window_truncated", "truncation_note"], hints.EnumerateObject().Select(p => p.Name));
        });
    }

    /// <summary>A short window that answers data starts no probe: the answer is covered at the asked start whatever a probe would read.</summary>
    [Fact]
    public async Task AShortWindow_ThatAnswersData_StartsNoProbe_AgainstDevPostgres()
    {
        var ct = TestContext.Current.CancellationToken;
        await ForEachWindowToolAsync("short", async (connection, postgres, tool, name, end) =>
        {
            await SeedWindowServerAsync(connection, tool, name, end.AddDays(-30), end.AddDays(-8), end, 60, [end.AddMinutes(-50), end.AddMinutes(-20)], ct);

            var probes = 0;
            var bodySucceeded = false;
            DarlingMcpWindowNotice.TestOnlyProbe = () => { probes++; throw new TimeoutException("a short window must not probe"); };
            try
            {
                var root = Parse(await CallAsync(postgres, tool, name, 1, end));

                Assert.Equal(0, probes);
                Assert.True(root.GetProperty("change_count").GetInt32() > 0, tool);
                Assert.False(root.GetProperty("window_truncated").GetBoolean(), tool);
                Assert.Equal(McpHelpers.FormatEffectiveStart(end.AddHours(-1)), root.GetProperty("effective_start").GetString());
                bodySucceeded = true;
            }
            finally
            {
                await LiveStoreCleanup.RunOwnedAsync(bodySucceeded, () =>
                {
                    DarlingMcpWindowNotice.TestOnlyProbe = null;
                    return Task.CompletedTask;
                });
            }
        });
    }

    /// <summary>
    /// A snapshot BEFORE the window with no logged run inside it. The viewer and the web Config Changes notes do not count a
    /// pre-window snapshot as covered (config is captured on connect, so the last snapshot of a long-connected server predates
    /// every recent window), and the tools match them: the empty answer says the store holds no collection in the window. With a
    /// run logged in the window the same server is covered.
    /// </summary>
    [Fact]
    public async Task APreWindowSnapshot_IsNotCovered_UnlessARunIsLoggedInTheWindow_AgainstDevPostgres()
    {
        var ct = TestContext.Current.CancellationToken;
        await ForEachWindowToolAsync("prewindow", async (connection, postgres, tool, name, end) =>
        {
            /* #10250: the collector ran when it took the snapshot (3 days ago), so it has run, and no run falls inside the window. */
            await SeedWindowServerAsync(connection, tool, name, end.AddDays(-30), end.AddDays(-3), end.AddDays(-3), 30, [end.AddDays(-3)], ct,
                runRows: 1, otherCollectorRunAt: end.AddMinutes(-1));

            var hints = Parse(await CallAsync(postgres, tool, name, 1, end)).GetProperty("hints");
            Assert.True(hints.GetProperty("window_truncated").GetBoolean(), tool);
            Assert.Equal(System.Text.Json.JsonValueKind.Null, hints.GetProperty("effective_start").ValueKind);

            /* The same server with one run 35 minutes into the window. */
            var start = end.AddHours(-1);
            await SeedWindowServerAsync(connection, tool, name, end.AddDays(-30), start.AddMinutes(35), start.AddMinutes(35), 600, [end.AddDays(-3)], ct,
                /* #5633 item 19: a successful trace_flags run that stored ZERO rows is an empty snapshot, so it would turn the seeded flag
                   off inside the window and answer with that change instead of the covered empty answer this case is about. The run here
                   is one that stored a row; the other two collectors' runs do not read rows. */
                runRows: 1);

            var covered = Parse(await CallAsync(postgres, tool, name, 1, end)).GetProperty("hints");
            Assert.False(covered.GetProperty("window_truncated").GetBoolean(), tool);
            Assert.Equal(McpHelpers.FormatEffectiveStart(start), covered.GetProperty("effective_start").GetString());
        });
    }

    /// <summary>A coverage probe that throws costs the notice, never the answer: data comes back without the three keys, an empty answer without hints.</summary>
    [Fact]
    public async Task AFailedProbe_CostsTheNotice_NeverTheAnswer_AgainstDevPostgres()
    {
        var ct = TestContext.Current.CancellationToken;
        await ForEachWindowToolAsync("probefail", async (connection, postgres, tool, name, end) =>
        {
            await SeedWindowServerAsync(connection, tool, name, end.AddDays(-2), end.AddDays(-2), end, 30, [end.AddDays(-1), end.AddHours(-12)], ct);

            var bodySucceeded = false;
            DarlingMcpWindowNotice.TestOnlyProbe = () => throw new TimeoutException("the probe's deadline passed");
            try
            {
                var root = Parse(await CallAsync(postgres, tool, name, 168, end));

                Assert.False(root.TryGetProperty("status", out _), tool);
                Assert.False(root.TryGetProperty("error", out _), tool);
                Assert.True(root.GetProperty("change_count").GetInt32() > 0, tool);
                Assert.False(root.TryGetProperty("effective_start", out _), tool);
                Assert.False(root.TryGetProperty("window_truncated", out _), tool);
                Assert.False(root.TryGetProperty("truncation_note", out _), tool);

                var empty = Parse(await CallAsync(postgres, tool, name, 1, end.AddDays(-5)));
                Assert.Equal("empty", empty.GetProperty("status").GetString());
                Assert.True(empty.TryGetProperty("hints", out var hints), tool);
                Assert.False(hints.TryGetProperty("effective_start", out _), tool);
                Assert.False(hints.TryGetProperty("window_truncated", out _), tool);
                bodySucceeded = true;
            }
            finally
            {
                await LiveStoreCleanup.RunOwnedAsync(bodySucceeded, () =>
                {
                    DarlingMcpWindowNotice.TestOnlyProbe = null;
                    return Task.CompletedTask;
                });
            }
        });
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, System.Threading.CancellationToken ct)
    {
        var sql = string.Join(" ", new[] { "server_config", "database_config", "trace_flags", "database_scoped_config", "query_store_health" }
            .Select(tbl => $"DELETE FROM {tbl} WHERE server_id = {ServerId};"))
            + $" DELETE FROM servers WHERE server_id = {ServerId};";
        using var cleanup = new NpgsqlCommand(sql, connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
