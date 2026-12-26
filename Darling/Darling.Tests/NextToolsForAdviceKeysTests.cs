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
using System.Reflection;
using System.Text.Json;
using ModelContextProtocol.Server;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Service.Investigations;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #7449, Darling's half of Lite's <c>ToolRecommendationsTests</c> additions: <c>analyze_server</c>'s <c>next_tools</c> come
/// from <c>ToolRecommendations.GetForStoryPath</c>, and every root key FactAdvice writes a card for must reach at least one
/// tool, all of them tools this SKU serves. The memory-pressure card had <c>"next_tools":[]</c> and nowhere to send the reader
/// for the figures its advice promised.
/// </summary>
[Trait("Stage", "Guard")]
public sealed class NextToolsForAdviceKeysTests
{
    public static TheoryData<string> AdviceKeysThatWereMissingNextTools => new()
    {
        "ANOMALY_BLOCKING_SPIKE", "ANOMALY_CPU_SPIKE", "ANOMALY_DEADLOCK_SPIKE", "ANOMALY_OBJECT_CONTENTION", "ANOMALY_OBJECT_GROWTH",
        "ANOMALY_READ_LATENCY", "ANOMALY_WAIT_PROFILE", "ANOMALY_WRITE_LATENCY", "BLOCKING_CHAIN", "CONFIG_CTFP",
        "CONFIG_IFI_DISABLED", "CONFIG_LIGHTWEIGHT_POOLING", "CONFIG_LPIM_DISABLED", "CONFIG_MAXDOP", "CONFIG_MAX_MEMORY_MB",
        "CONFIG_MIN_MAX_MEMORY_NARROW", "CONFIG_PRIORITY_BOOST", "LCK_M_RIn_NL", "LCK_M_RIn_S", "LCK_M_RIn_U", "LCK_M_RIn_X",
        "LCK_M_RS_S", "LCK_M_RS_U", "LCK_M_RX_S", "LCK_M_RX_U", "LCK_M_RX_X", "MEMORY_CLERKS", "MEMORY_PRESSURE_EVENTS",
        "MISSING_INDEX", "PAGELATCH_EX", "PAGELATCH_UP", "PLAN_CACHE_BLOAT", "PLAN_WARNING", "RESOURCE_SEMAPHORE_QUERY_COMPILE",
        "RUNNABLE_TASKS", "SERVER_MEMORY_DUMPS", "THREADPOOL_BLOCKING", "THREADPOOL_MIXED", "THREADPOOL_PARALLEL",
    };

    /// <summary>#7608: a get_query_trend point where two plans both ran has a null query_plan_hash and plan_count 2, so the
    /// regression recommendation sends the reader to get_query_store_top to see the plans apart.</summary>
    [Fact]
    public void ThePlanRegressionQueryTrendReason_PointsAtQueryStoreTop_WhereThePlansAreFolded()
    {
        var json = JsonSerializer.Serialize(ToolRecommendations.GetForStoryPath(StoryKeys.OfPath("PLAN_REGRESSION")));
        var reason = JsonDocument.Parse(json).RootElement.EnumerateArray()
            .Single(e => e.GetProperty("tool").GetString() == "get_query_trend").GetProperty("reason").GetString();

        Assert.Contains("plan_count is above 1", reason, StringComparison.Ordinal);
        Assert.Contains("get_query_store_top", reason, StringComparison.Ordinal);
    }

    private static string[] ToolsFor(string factKey)
    {
        var json = JsonSerializer.Serialize(ToolRecommendations.GetForStoryPath(StoryKeys.OfPath(factKey)));
        return JsonDocument.Parse(json).RootElement.EnumerateArray().Select(e => e.GetProperty("tool").GetString()!).ToArray();
    }

    /// <summary>#13347: a finding read back from the store has only its rendered path, and an investigation still suggests the reads
    /// of its facts. A path with more segments than facts (a statement hash at its end) suggests the root's.</summary>
    [Theory]
    [InlineData("CXPACKET \u2192 SOS_SCHEDULER_YIELD", 2, 3, true, true)]
    [InlineData("CXPACKET \u2192 SOS_SCHEDULER_YIELD", 2, 5, true, false)]
    [InlineData("CXPACKET \u2192 0123456789ABCDEF", 1, 3, false, true)]
    public void InvestigationNextTools_ComeFromAStoredFinding(string storyPath, int factCount, int engineEdition, bool secondKey, bool audit)
    {
        var stored = new AnalysisFinding { RootFactKey = "CXPACKET", StoryPath = storyPath, FactCount = factCount };
        var tools = PgInvestigationBriefSourceReader.NextTools(stored, engineEdition).Select(c => c.Tool).ToList();
        Assert.Contains("get_wait_trend", tools);
        Assert.Equal(secondKey, tools.Contains("get_perfmon_trend"));
        Assert.Equal(audit, tools.Contains("audit_config"));
    }

    /// <summary>#13347: on an Azure SQL Database no key recommends a tool whose collector never runs there. Another edition
    /// gets the list an unknown one gets.</summary>
    [Theory]
    [InlineData(5, true)]
    [InlineData(3, false)]
    public void NextTools_NameOnlyToolsWithDataOnTheEngine(int engineEdition, bool azureSqlDatabase)
    {
        string Json(string key, int edition) => JsonSerializer.Serialize(ToolRecommendations.GetForStoryPath(StoryKeys.OfPath(key), edition));
        string[] Tools(string key, int edition) => JsonDocument.Parse(Json(key, edition)).RootElement.EnumerateArray()
            .Select(e => e.GetProperty("tool").GetString()!).ToArray();
        string[] withoutData =
        [
            "audit_config", "get_server_config", "get_server_config_changes", "get_running_jobs", "get_memory_pressure_events",
            "get_trace_flag_changes", "get_cpu_scheduler_pressure", "get_health_parser_severe_errors", "get_default_trace_events", "get_ag_health",
        ];

        Assert.NotEmpty(ToolRecommendations.FactKeys);
        foreach (var key in ToolRecommendations.FactKeys)
        {
            if (azureSqlDatabase)
                Assert.Empty(Tools(key, engineEdition).Intersect(withoutData));
            else
                Assert.Equal(Json(key, 0), Json(key, engineEdition));
        }

        var parallelism = Tools("CXPACKET", engineEdition);
        Assert.NotEmpty(parallelism);
        Assert.Equal(!azureSqlDatabase, parallelism.Contains("audit_config"));
    }

    private static HashSet<string> RegisteredToolNames() =>
        typeof(ToolRecommendations).Assembly.GetTypes()
            .SelectMany(t => t.GetMethods(BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Static | BindingFlags.Instance))
            .Select(m => m.GetCustomAttribute<McpServerToolAttribute>()?.Name)
            .Where(n => n is not null)
            .Select(n => n!)
            .ToHashSet(StringComparer.Ordinal);

    [Theory]
    [MemberData(nameof(AdviceKeysThatWereMissingNextTools))]
    public void EveryKeyTheAdviceCovers_ReachesAtLeastOneNextTool_ThatThisSkuServes(string factKey)
    {
        var tools = ToolsFor(factKey);

        Assert.NotEmpty(tools);
        var registered = RegisteredToolNames();
        Assert.All(tools, tool => Assert.Contains(tool, registered));
    }

    [Fact]
    public void MemoryPressureEvents_SendsTheReaderToItsOwnRead_ThenMemoryStatsAndClerks()
    {
        Assert.Equal(["get_memory_pressure_events", "get_memory_stats", "get_memory_clerks"], ToolsFor("MEMORY_PRESSURE_EVENTS"));
    }

    [Fact]
    public void ABlockingKey_NamesDarlingsBlockingRead_NotLitesBlockedProcessReports()
    {
        Assert.Contains("get_blocking", ToolsFor("BLOCKING_CHAIN"));
        Assert.DoesNotContain("get_blocked_process_reports", ToolsFor("BLOCKING_CHAIN"));
    }
}
