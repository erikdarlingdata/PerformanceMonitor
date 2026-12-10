/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Tests;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #10352 on Lite's DuckDB store: the <c>TEMPDB_LOG_USAGE</c> fact, #9247 gate, scorer, advice,
/// tool recommendations, and <c>tempdb_breakdown</c> drill-down log context.
/// </summary>
public sealed class TempDbLogUsageFactTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private readonly DuckDbInitializer _duckDb;
    private DuckDBConnection? _seedConn;
    private long _nextId = 103_520;

    public TempDbLogUsageFactTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
    }

    public void Dispose() => _seedConn?.Dispose();

    private static DateTime Clock(int minutesAgo)
    {
        var t = DateTime.UtcNow.AddMinutes(-minutesAgo);
        return DateTime.SpecifyKind(new DateTime(t.Ticks - (t.Ticks % TimeSpan.TicksPerSecond)), DateTimeKind.Unspecified);
    }

    private static AnalysisContext Context(int serverId) => new()
    {
        ServerId = serverId,
        ServerName = $"srv-{serverId}",
        TimeRangeStart = Clock(60),
        TimeRangeEnd = Clock(0),
    };

    private async Task InsertTempDbRowAsync(
        int serverId, DateTime at,
        double reservedMb, double unallocatedMb, double logTotalMb, double logUsedMb, double logUsedPct,
        string? logReuseWait, string? holdupReason, int? holderSpid, string? holderLogin, string? holderProgram,
        DateTime? holderBegin, long? holderLogBytesUsed)
    {
        if (_seedConn is null)
        {
            _seedConn = _duckDb.CreateConnection();
            await _seedConn.OpenAsync();
        }

        using var cmd = _seedConn.CreateCommand();
        cmd.CommandText = @"
INSERT INTO tempdb_stats
    (collection_id, collection_time, server_id, server_name,
     user_object_reserved_mb, internal_object_reserved_mb, version_store_reserved_mb,
     total_reserved_mb, unallocated_mb, max_size_mb,
     log_total_mb, log_used_mb, log_used_percent, log_reuse_wait_desc, log_truncation_holdup_reason,
     holder_session_id, holder_login_name, holder_program_name, holder_begin_time, holder_log_bytes_used)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20)";
        cmd.Parameters.Add(new DuckDBParameter { Value = _nextId++ });
        cmd.Parameters.Add(new DuckDBParameter { Value = at });
        cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
        cmd.Parameters.Add(new DuckDBParameter { Value = $"srv-{serverId}" });
        cmd.Parameters.Add(new DuckDBParameter { Value = reservedMb * 0.5 });
        cmd.Parameters.Add(new DuckDBParameter { Value = reservedMb * 0.3 });
        cmd.Parameters.Add(new DuckDBParameter { Value = reservedMb * 0.2 });
        cmd.Parameters.Add(new DuckDBParameter { Value = reservedMb });
        cmd.Parameters.Add(new DuckDBParameter { Value = unallocatedMb });
        cmd.Parameters.Add(new DuckDBParameter { Value = 8192.0 });
        cmd.Parameters.Add(new DuckDBParameter { Value = logTotalMb });
        cmd.Parameters.Add(new DuckDBParameter { Value = logUsedMb });
        cmd.Parameters.Add(new DuckDBParameter { Value = logUsedPct });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)logReuseWait ?? DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)holdupReason ?? DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)holderSpid ?? DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)holderLogin ?? DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)holderProgram ?? DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)holderBegin ?? DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)holderLogBytesUsed ?? DBNull.Value });
        await cmd.ExecuteNonQueryAsync();
    }

    [Fact]
    public async Task DuckDbFactCollector_StaysSilent_WhenLogReuseWaitIsNothingWithNoHolder()
    {
        const int serverId = 103_521;
        await InsertTempDbRowAsync(serverId, Clock(5), 100, 900, 64, 58, 90.6,
            "NOTHING", "NOTHING", null, null, null, null, null);

        var facts = await new DuckDbFactCollector(_duckDb).CollectFactsAsync(Context(serverId));

        Assert.DoesNotContain(facts, f => f.Key == "TEMPDB_LOG_USAGE");
    }

    [Fact]
    public async Task DuckDbFactCollector_EmitsTempDbLogUsage_OnActiveTransactionSpike_AndDrillsDown()
    {
        const int serverId = 103_522;
        /* Mixed noise row: higher log_used_percent and higher reserved space, but NOTHING with no holder (#9247). */
        await InsertTempDbRowAsync(serverId, Clock(4), 900, 100, 64, 61, 95.3,
            "NOTHING", "NOTHING", null, null, null, null, null);
        await InsertTempDbRowAsync(serverId, Clock(5), 500, 500, 1024, 896, 87.5,
            "ACTIVE_TRANSACTION", "ACTIVE_TRANSACTION", 72, "etl_writer", "BulkLoader", Clock(12), 500_000_000);

        var context = Context(serverId);
        var facts = await new DuckDbFactCollector(_duckDb).CollectFactsAsync(context);
        var logFact = Assert.Single(facts, f => f.Key == "TEMPDB_LOG_USAGE");
        Assert.Equal("tempdb", logFact.Source);
        Assert.Equal(0.875, logFact.Value, precision: 4);
        Assert.Equal(87.5, logFact.Metadata["max_log_used_percent"], precision: 2);
        Assert.Equal(1, logFact.Metadata["holder_samples"]);
        Assert.Equal(1, logFact.Metadata["known_held_samples"]);

        new FactScorer().ScoreAll(facts);
        Assert.True(logFact.BaseSeverity >= 0.5);

        var story = Assert.Single(new InferenceEngine(new RelationshipGraph()).BuildStories(facts), s => s.RootFactKey == "TEMPDB_LOG_USAGE");
        var advice = FactAdvice.Compose("TEMPDB_LOG_USAGE", facts.ToDictionary(f => f.Key));
        Assert.NotNull(advice);
        Assert.Contains("87.5%", advice!.Headline, StringComparison.Ordinal);

        Assert.Contains("TEMPDB_LOG_USAGE", ToolRecommendations.FactKeys);

        var finding = new AnalysisFinding
        {
            RootFactKey = story.RootFactKey,
            StoryPath = story.StoryPath,
            PathKeys = story.Path,
            Severity = story.Severity,
            DrillDown = new Dictionary<string, object>(),
        };
        await new DrillDownCollector(_duckDb).EnrichFindingsAsync(new List<AnalysisFinding> { finding }, context);
        Assert.NotNull(finding.DrillDown);
        var breakdown = JsonDocument.Parse(JsonSerializer.Serialize(finding.DrillDown!["tempdb_breakdown"])).RootElement;
        Assert.Equal(87.5, breakdown[0].GetProperty("log_used_percent").GetDouble(), precision: 2);
        Assert.Equal("ACTIVE_TRANSACTION", breakdown[0].GetProperty("log_reuse_wait_desc").GetString());
        Assert.Equal(72, breakdown[0].GetProperty("holder_session_id").GetInt32());

        /* Joint TEMPDB_USAGE + TEMPDB_LOG_USAGE story preserves held-log ordering so held-log evidence is not dropped. */
        var jointFinding = new AnalysisFinding
        {
            RootFactKey = "TEMPDB_LOG_USAGE",
            StoryPath = "TEMPDB_LOG_USAGE -> TEMPDB_USAGE",
            PathKeys = ["TEMPDB_LOG_USAGE", "TEMPDB_USAGE"],
            Severity = story.Severity,
            DrillDown = new Dictionary<string, object>(),
        };
        await new DrillDownCollector(_duckDb).EnrichFindingsAsync(new List<AnalysisFinding> { jointFinding }, context);
        Assert.NotNull(jointFinding.DrillDown);
        var jointBreakdown = JsonDocument.Parse(JsonSerializer.Serialize(jointFinding.DrillDown!["tempdb_breakdown"])).RootElement;
        Assert.Equal(87.5, jointBreakdown[0].GetProperty("log_used_percent").GetDouble(), precision: 2);
        Assert.Equal(72, jointBreakdown[0].GetProperty("holder_session_id").GetInt32());
    }

    [Fact]
    public async Task DuckDbFactCollector_EmitsTempDbLogUsage_WhenNothingHasCapturedHolder()
    {
        const int serverId = 103_523;
        await InsertTempDbRowAsync(serverId, Clock(5), 200, 800, 512, 420, 82.0,
            "NOTHING", "NOTHING", 91, "batch_job", "Worker", Clock(10), 120_000_000);

        var facts = await new DuckDbFactCollector(_duckDb).CollectFactsAsync(Context(serverId));

        var logFact = Assert.Single(facts, f => f.Key == "TEMPDB_LOG_USAGE");
        Assert.Equal(0.82, logFact.Value, precision: 4);
    }

    [Fact]
    public async Task DuckDbFactCollector_HandlesLowercaseNothing_AndNullReuseWait()
    {
        const int lowerNothingServer = 103_524;
        await InsertTempDbRowAsync(lowerNothingServer, Clock(5), 100, 900, 64, 58, 90.6,
            " nothing ", " nothing ", null, null, null, null, null);
        Assert.DoesNotContain(
            await new DuckDbFactCollector(_duckDb).CollectFactsAsync(Context(lowerNothingServer)),
            f => f.Key == "TEMPDB_LOG_USAGE");

        const int nullWaitServer = 103_525;
        await InsertTempDbRowAsync(nullWaitServer, Clock(5), 100, 900, 256, 220, 86.0,
            null, null, null, null, null, null, null);
        var logFact = Assert.Single(
            await new DuckDbFactCollector(_duckDb).CollectFactsAsync(Context(nullWaitServer)),
            f => f.Key == "TEMPDB_LOG_USAGE");
        Assert.Equal(0.86, logFact.Value, precision: 4);
        Assert.Equal(0, logFact.Metadata["known_held_samples"]);
        var advice = FactAdvice.Compose("TEMPDB_LOG_USAGE", new Dictionary<string, Fact> { ["TEMPDB_LOG_USAGE"] = logFact });
        Assert.NotNull(advice);
        Assert.Contains("86.0% used (220 MB of 256 MB) with no log_reuse_wait_desc recorded", advice!.Investigation, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("log reuse was held up", advice.Investigation, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task DuckDbFactCollector_TakesLogSizesFromPeakPercentRow_AfterAutogrow()
    {
        const int serverId = 103_526;
        await InsertTempDbRowAsync(serverId, Clock(10), 400, 600, 1000, 950, 95.0,
            "ACTIVE_TRANSACTION", "ACTIVE_TRANSACTION", 72, "etl_writer", "BulkLoader", Clock(15), 950_000_000);
        await InsertTempDbRowAsync(serverId, Clock(5), 400, 600, 2000, 1200, 60.0,
            "ACTIVE_TRANSACTION", "ACTIVE_TRANSACTION", 72, "etl_writer", "BulkLoader", Clock(15), 1_200_000_000);

        var facts = await new DuckDbFactCollector(_duckDb).CollectFactsAsync(Context(serverId));
        var logFact = Assert.Single(facts, f => f.Key == "TEMPDB_LOG_USAGE");
        Assert.Equal(95.0, logFact.Metadata["max_log_used_percent"], precision: 2);
        Assert.Equal(950.0, logFact.Metadata["max_log_used_mb"], precision: 2);
        Assert.Equal(1000.0, logFact.Metadata["max_log_total_mb"], precision: 2);
        Assert.Equal(2, logFact.Metadata["known_held_samples"]);

        var advice = FactAdvice.Compose("TEMPDB_LOG_USAGE", facts.ToDictionary(f => f.Key));
        Assert.NotNull(advice);
        Assert.Contains("95.0% used (950 MB of 1,000 MB)", advice!.Headline, StringComparison.Ordinal);
    }
}
