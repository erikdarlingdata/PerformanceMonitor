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
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: live tests mint their own scratch store database through ScratchPostgres. */

/// <summary>
/// #10352: the <c>TEMPDB_LOG_USAGE</c> analysis fact, scorer, relationship graph, advice, tool recommendations,
/// and <c>tempdb_breakdown</c> drill-down log context.
/// </summary>
public sealed class TempDbLogUsageFactTests
{
    private const int ServerId = -103520;

    private static DateTime Clock(int minutesAgo)
    {
        var raw = DateTime.UtcNow.AddMinutes(-minutesAgo);
        return DateTime.SpecifyKind(new DateTime(raw.Ticks - (raw.Ticks % TimeSpan.TicksPerSecond)), DateTimeKind.Unspecified);
    }

    private static AnalysisContext Context(int serverId) => new()
    {
        ServerId = serverId,
        ServerName = $"srv-{serverId}",
        TimeRangeStart = Clock(60),
        TimeRangeEnd = Clock(0),
    };

    [Fact]
    public void Scorer_ScoresTempDbLogUsage_OnThe75To90PercentCurve()
    {
        var low = new Fact { Source = "tempdb", Key = "TEMPDB_LOG_USAGE", Value = 0.50 };
        var concerning = new Fact { Source = "tempdb", Key = "TEMPDB_LOG_USAGE", Value = 0.75 };
        var critical = new Fact { Source = "tempdb", Key = "TEMPDB_LOG_USAGE", Value = 0.90 };

        var scorer = new FactScorer();
        scorer.ScoreAll(new List<Fact> { low, concerning, critical });

        Assert.True(low.BaseSeverity < 0.5);
        Assert.True(concerning.BaseSeverity >= 0.5);
        Assert.Equal(1.0, critical.BaseSeverity, precision: 4);
    }

    [Fact]
    public void AdviceReplicaScopeAndToolRecommendations_AreWiredForTempDbLogUsage()
    {
        var fact = new Fact
        {
            Source = "tempdb",
            Key = "TEMPDB_LOG_USAGE",
            Value = 0.88,
            Metadata = new Dictionary<string, double>
            {
                ["max_log_used_percent"] = 88.0,
                ["max_log_used_mb"] = 880.0,
                ["max_log_total_mb"] = 1000.0,
                ["held_log_samples"] = 3,
                ["holder_samples"] = 2,
            },
        };

        var composed = FactAdvice.Compose("TEMPDB_LOG_USAGE", new Dictionary<string, Fact> { ["TEMPDB_LOG_USAGE"] = fact });
        Assert.NotNull(composed);
        Assert.Contains("88.0%", composed!.Headline, StringComparison.Ordinal);
        Assert.Contains("880 MB of 1,000 MB", composed.Headline, StringComparison.Ordinal);
        Assert.Contains("2 samples", composed.Investigation, StringComparison.Ordinal);

        Assert.NotNull(FactAdvice.GetForFactKey("TEMPDB_LOG_USAGE"));
        Assert.Equal(FactReplicaKind.NodeLocal, FactReplicaScope.Of("TEMPDB_LOG_USAGE"));
        var toolsJson = JsonSerializer.Serialize(ToolRecommendations.GetForStoryPath(StoryKeys.OfPath("TEMPDB_LOG_USAGE")));
        Assert.Contains("\"get_tempdb_trend\"", toolsJson, StringComparison.Ordinal);
        Assert.Contains("\"get_active_queries\"", toolsJson, StringComparison.Ordinal);
        Assert.Contains("\"get_database_sizes\"", toolsJson, StringComparison.Ordinal);
    }

    [Fact]
    public void InferenceEngine_BuildsStory_AndLinksTempDbLogUsageWithTempDbUsage()
    {
        var logFact = new Fact { Source = "tempdb", Key = "TEMPDB_LOG_USAGE", Value = 0.92 };
        var spaceFact = new Fact { Source = "tempdb", Key = "TEMPDB_USAGE", Value = 0.82 };
        var facts = new List<Fact> { logFact, spaceFact };
        new FactScorer().ScoreAll(facts);

        var story = Assert.Single(new InferenceEngine(new RelationshipGraph()).BuildStories(facts));
        Assert.Equal("TEMPDB_LOG_USAGE", story.RootFactKey);
        Assert.Contains("TEMPDB_USAGE", story.Path);
    }

    [Fact]
    public void InferenceEngine_TempDbUsageRoot_PreservesQuerySpills_WhenTempDbLogUsageIsAlsoActive()
    {
        var spaceFact = new Fact { Source = "tempdb", Key = "TEMPDB_USAGE", Value = 0.90 };
        var logFact = new Fact { Source = "tempdb", Key = "TEMPDB_LOG_USAGE", Value = 0.80 };
        var spillFact = new Fact
        {
            Source = "queries",
            Key = "QUERY_SPILLS",
            Value = 35_000,
            Metadata = new Dictionary<string, double>
            {
                ["period_duration_ms"] = 3_600_000,
                ["coverage_fraction"] = 1.0,
            },
        };
        var facts = new List<Fact> { spaceFact, logFact, spillFact };
        new FactScorer().ScoreAll(facts);

        Assert.Equal(1.0, spaceFact.BaseSeverity, precision: 4);
        Assert.True(logFact.BaseSeverity > spillFact.BaseSeverity,
            $"Expected TEMPDB_LOG_USAGE ({logFact.BaseSeverity:F3}) to outrank QUERY_SPILLS ({spillFact.BaseSeverity:F3})");

        var stories = new InferenceEngine(new RelationshipGraph()).BuildStories(facts);
        var tempdbStory = Assert.Single(stories, s => s.RootFactKey == "TEMPDB_USAGE");
        Assert.Contains("QUERY_SPILLS", tempdbStory.Path);
        Assert.DoesNotContain("TEMPDB_LOG_USAGE", tempdbStory.Path);
    }

    [Fact]
    public void Advice_WhenReuseWaitUnknown_DoesNotClaimLogReuseHeldUp()
    {
        var unknownFact = new Fact
        {
            Source = "tempdb",
            Key = "TEMPDB_LOG_USAGE",
            Value = 0.86,
            Metadata = new Dictionary<string, double>
            {
                ["max_log_used_percent"] = 86.0,
                ["max_log_used_mb"] = 220.0,
                ["max_log_total_mb"] = 256.0,
                ["held_log_samples"] = 1,
                ["holder_samples"] = 0,
                ["known_held_samples"] = 0,
            },
        };

        var composed = FactAdvice.Compose("TEMPDB_LOG_USAGE", new Dictionary<string, Fact> { ["TEMPDB_LOG_USAGE"] = unknownFact });
        Assert.NotNull(composed);
        Assert.Contains("86.0% used (220 MB of 256 MB) with no log_reuse_wait_desc recorded", composed!.Investigation, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("log reuse was held up", composed.Investigation, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task LiveStore_TempDbLogUsageFact_FiresOnHeldLog_StaysSilentOnNothingWithNoHolder_AndDrillsDown()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the TEMPDB_LOG_USAGE live store test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);

        var collector = new PgFactCollector(dataSource);
        var drillDown = new PgDrillDownCollector(dataSource);

        /* Case 1: NOTHING with no holder — #9247 gate keeps TEMPDB_LOG_USAGE silent. */
        var quietServer = ServerId;
        await InsertTempDbRowAsync(connection, quietServer, Clock(5), 100, 900, 64, 58, 90.6, "NOTHING", "NOTHING", null, null, null, null, null, ct);
        var quietFacts = await collector.CollectFactsAsync(Context(quietServer));
        Assert.DoesNotContain(quietFacts, f => f.Key == "TEMPDB_LOG_USAGE");

        /* Case 2: ACTIVE_TRANSACTION spike mixed with higher-percent NOTHING/no-holder noise —
           TEMPDB_LOG_USAGE fires on the held row and drill-down ranks the held row first (#9247). */
        var activeServer = ServerId - 1;
        await InsertTempDbRowAsync(connection, activeServer, Clock(4), 900, 100, 64, 61, 95.3,
            "NOTHING", "NOTHING", null, null, null, null, null, ct);
        await InsertTempDbRowAsync(connection, activeServer, Clock(5), 500, 500, 1024, 896, 87.5,
            "ACTIVE_TRANSACTION", "ACTIVE_TRANSACTION", 72, "etl_writer", "BulkLoader", Clock(12), 500_000_000, ct);
        var activeContext = Context(activeServer);
        var activeFacts = await collector.CollectFactsAsync(activeContext);
        var logFact = Assert.Single(activeFacts, f => f.Key == "TEMPDB_LOG_USAGE");
        Assert.Equal("tempdb", logFact.Source);
        Assert.Equal(0.875, logFact.Value, precision: 4);
        Assert.Equal(87.5, logFact.Metadata["max_log_used_percent"], precision: 2);
        Assert.Equal(1, logFact.Metadata["holder_samples"]);
        Assert.Equal(1, logFact.Metadata["known_held_samples"]);

        new FactScorer().ScoreAll(activeFacts);
        Assert.True(logFact.BaseSeverity >= 0.5);

        /* Drill-down includes tempdb log context and ranks the held row ahead of NOTHING/no-holder noise. */
        var finding = new AnalysisFinding
        {
            RootFactKey = "TEMPDB_LOG_USAGE",
            StoryPath = "TEMPDB_LOG_USAGE",
            PathKeys = ["TEMPDB_LOG_USAGE"],
            Severity = logFact.BaseSeverity,
            DrillDown = new Dictionary<string, object>(),
        };
        await drillDown.EnrichFindingsAsync(new List<AnalysisFinding> { finding }, activeContext);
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
            Severity = logFact.BaseSeverity,
            DrillDown = new Dictionary<string, object>(),
        };
        await drillDown.EnrichFindingsAsync(new List<AnalysisFinding> { jointFinding }, activeContext);
        Assert.NotNull(jointFinding.DrillDown);
        var jointBreakdown = JsonDocument.Parse(JsonSerializer.Serialize(jointFinding.DrillDown!["tempdb_breakdown"])).RootElement;
        Assert.Equal(87.5, jointBreakdown[0].GetProperty("log_used_percent").GetDouble(), precision: 2);
        Assert.Equal(72, jointBreakdown[0].GetProperty("holder_session_id").GetInt32());

        /* Case 3: NOTHING with a captured holder — TEMPDB_LOG_USAGE fires. */
        var heldServer = ServerId - 2;
        await InsertTempDbRowAsync(connection, heldServer, Clock(5), 200, 800, 512, 420, 82.0,
            "NOTHING", "NOTHING", 91, "batch_job", "Worker", Clock(10), 120_000_000, ct);
        var heldFacts = await collector.CollectFactsAsync(Context(heldServer));
        var heldFact = Assert.Single(heldFacts, f => f.Key == "TEMPDB_LOG_USAGE");
        Assert.Equal(0.82, heldFact.Value, precision: 4);

        /* Case 4: lowercase/padded 'nothing' with no holder stays silent; NULL reuse wait (unknown) fires (#9247). */
        var lowerNothingServer = ServerId - 3;
        await InsertTempDbRowAsync(connection, lowerNothingServer, Clock(5), 100, 900, 64, 58, 90.6,
            " nothing ", " nothing ", null, null, null, null, null, ct);
        Assert.DoesNotContain(await collector.CollectFactsAsync(Context(lowerNothingServer)), f => f.Key == "TEMPDB_LOG_USAGE");

        var nullWaitServer = ServerId - 4;
        await InsertTempDbRowAsync(connection, nullWaitServer, Clock(5), 100, 900, 256, 220, 86.0,
            null, null, null, null, null, null, null, ct);
        var nullWaitFact = Assert.Single(await collector.CollectFactsAsync(Context(nullWaitServer)), f => f.Key == "TEMPDB_LOG_USAGE");
        Assert.Equal(0.86, nullWaitFact.Value, precision: 4);
        Assert.Equal(0, nullWaitFact.Metadata["known_held_samples"]);

        /* Case 5: autogrow later in the window — log_used_mb and log_total_mb must come from the
           peak-percent gated row (95% = 950 of 1,000 MB), not independent MAX() from the post-autogrow row. */
        var autogrowServer = ServerId - 5;
        await InsertTempDbRowAsync(connection, autogrowServer, Clock(10), 400, 600, 1000, 950, 95.0,
            "ACTIVE_TRANSACTION", "ACTIVE_TRANSACTION", 72, "etl_writer", "BulkLoader", Clock(15), 950_000_000, ct);
        await InsertTempDbRowAsync(connection, autogrowServer, Clock(5), 400, 600, 2000, 1200, 60.0,
            "ACTIVE_TRANSACTION", "ACTIVE_TRANSACTION", 72, "etl_writer", "BulkLoader", Clock(15), 1_200_000_000, ct);
        var autogrowFacts = await collector.CollectFactsAsync(Context(autogrowServer));
        var autogrowFact = Assert.Single(autogrowFacts, f => f.Key == "TEMPDB_LOG_USAGE");
        Assert.Equal(95.0, autogrowFact.Metadata["max_log_used_percent"], precision: 2);
        Assert.Equal(950.0, autogrowFact.Metadata["max_log_used_mb"], precision: 2);
        Assert.Equal(1000.0, autogrowFact.Metadata["max_log_total_mb"], precision: 2);
        var autogrowAdvice = FactAdvice.Compose("TEMPDB_LOG_USAGE", autogrowFacts.ToDictionary(f => f.Key));
        Assert.NotNull(autogrowAdvice);
        Assert.Contains("95.0% used (950 MB of 1,000 MB)", autogrowAdvice!.Headline, StringComparison.Ordinal);
    }

    private static Task InsertTempDbRowAsync(
        NpgsqlConnection connection, int serverId, DateTime at,
        double reservedMb, double unallocatedMb, double logTotalMb, double logUsedMb, double logUsedPct,
        string? logReuseWait, string? holdupReason, int? holderSpid, string? holderLogin, string? holderProgram,
        DateTime? holderBegin, long? holderLogBytesUsed, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO collect.tempdb_stats
                  (collection_id, collection_time, server_id, server_name,
                   user_object_reserved_mb, internal_object_reserved_mb, version_store_reserved_mb,
                   total_reserved_mb, unallocated_mb, max_size_mb,
                   log_total_mb, log_used_mb, log_used_percent, log_reuse_wait_desc, log_truncation_holdup_reason,
                   holder_session_id, holder_login_name, holder_program_name, holder_begin_time, holder_log_bytes_used)
              VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20)",
            CollectionIdGenerator.Next(), at, serverId, $"srv-{serverId}",
            reservedMb * 0.5, reservedMb * 0.3, reservedMb * 0.2, reservedMb, unallocatedMb, 8192.0,
            logTotalMb, logUsedMb, logUsedPct, logReuseWait, holdupReason,
            holderSpid, holderLogin, holderProgram, holderBegin, holderLogBytesUsed);
}
