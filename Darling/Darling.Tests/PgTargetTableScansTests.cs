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
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// <c>PG_TABLE_SCANS</c> (#14430): the hourly scan counters of a large table through the real collector and <c>analyze_server</c>, the
/// grade at its bars and beside the plan finding, and the facts the card states. Also the two other reads that difference the same table
/// counters, at a step to another node (#14438). The live tests are gated on <c>DARLING_TEST_PG</c>.
/// </summary>
[Collection("live-postgres")]
public sealed class PgTargetTableScansTests
{
    private const string ServerName = "darling-pg-target-table-scans-e2e";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private const long MiB = 1024L * 1024;
    private const long GiB = 1024 * MiB;

    [Fact]
    public Task HourlyScanCounters_NameTheLargeTablesReadWhole_AndLeaveOutTheRest() => RunLiveAsync(async (connection, postgres, windowEnd, ct) =>
    {
        var first = windowEnd.AddMinutes(-150);
        var second = windowEnd.AddMinutes(-90);
        var third = windowEnd.AddMinutes(-30);
        await PlantRunAsync(connection, second, ct);
        await PlantRunAsync(connection, third, ct);

        /* hot: 60 full reads across two hours, 30 an hour and 30 GB an hour, and far more index scans. */
        await PlantAsync(connection, first, "hot", 1024 * MiB, 1_000_000, 1_000_000_000, 5_000, 1_000_000, ct);
        await PlantAsync(connection, second, "hot", 1024 * MiB, 1_000_000, 1_030_000_000, 5_030, 2_000_000, ct);
        await PlantAsync(connection, third, "hot", 1024 * MiB, 1_000_000, 1_060_000_000, 5_060, 3_000_000, ct);
        /* late: samples cover only one hour of the window, so 20 reads are 20 an hour (40 GB) and not 5. */
        await PlantAsync(connection, second, "late", 2048 * MiB, 1_000_000, 0, 0, null, ct);
        await PlantAsync(connection, third, "late", 2048 * MiB, 1_000_000, 20_000_000, 20, null, ct);
        /* restarted: the counters fell between two samples, which leaves 15 reads in two hours. Read least often of the three, and the most bytes: 60 GB an hour. */
        await PlantAsync(connection, first, "restarted", 8192 * MiB, 1_000_000, 50_000_000, 50, 0, ct);
        await PlantAsync(connection, second, "restarted", 8192 * MiB, 1_000_000, 5_000_000, 5, 0, ct);
        await PlantAsync(connection, third, "restarted", 8192 * MiB, 1_000_000, 20_000_000, 20, 0, ct);
        /* report: the most bytes of all, 100 GB an hour, but one read an hour is not again and again. */
        await PlantAsync(connection, first, "report", 102_400 * MiB, 1_000_000, 0, 0, 0, ct);
        await PlantAsync(connection, third, "report", 102_400 * MiB, 1_000_000, 2_000_000, 2, 0, ct);
        /* stale: the row estimate is far too low, and five scans cannot be more than five reads. */
        await PlantAsync(connection, first, "stale", 300 * MiB, 10, 0, 0, 0, ct);
        await PlantAsync(connection, third, "stale", 300 * MiB, 10, 5_000_000, 5, 0, ct);
        /* None of these can be judged: too small, one sample, no counters, never analyzed, or gone at the newest run. */
        await PlantAsync(connection, second, "small", 100 * MiB, 1_000, 0, 0, 0, ct);
        await PlantAsync(connection, third, "small", 100 * MiB, 1_000, 1_000_000, 1_000, 0, ct);
        await PlantAsync(connection, third, "once", 512 * MiB, 1_000_000, 900_000_000, 900, 0, ct);
        await PlantAsync(connection, second, "uncounted", 512 * MiB, 1_000_000, null, null, null, ct);
        await PlantAsync(connection, third, "uncounted", 512 * MiB, 1_000_000, null, null, null, ct);
        await PlantAsync(connection, second, "unanalyzed", 512 * MiB, -1, 0, 0, 0, ct);
        await PlantAsync(connection, third, "unanalyzed", 512 * MiB, -1, 900_000_000, 900, 0, ct);
        await PlantAsync(connection, first, "dropped", 512 * MiB, 1_000_000, 0, 0, 0, ct);
        await PlantAsync(connection, second, "dropped", 512 * MiB, 1_000_000, 900_000_000, 900, 0, ct);

        var facts = await CollectAsync(postgres, windowEnd);
        var fact = Assert.Single(facts, f => f.Key == PgTargetFactKeys.TableScans);
        Assert.Equal("public.restarted", fact.ObjectName);
        Assert.Equal("appdb", fact.DatabaseName);
        Assert.Equal(60.0 * GiB, fact.Value, precision: 0);
        Assert.Equal(60.0 * GiB, fact.Metadata[PgTargetScorer.TableScansBytesPerHourKey], precision: 0);
        Assert.Equal(7.5, fact.Metadata[PgTargetScorer.TableScansReadsPerHourKey], precision: 6);
        Assert.Equal(15.0, fact.Metadata[PgTargetScorer.TableScansReadsKey], precision: 6);
        Assert.Equal(15_000_000.0, fact.Metadata[PgTargetScorer.TableScansRowsReadKey], precision: 6);
        Assert.Equal(2.0, fact.Metadata[PgTargetScorer.TableScansObservedHoursKey], precision: 6);
        Assert.Equal(8192 * MiB, fact.Metadata[PgTargetScorer.TableScansHeapBytesKey]);
        Assert.Equal(3, fact.Metadata[PgTargetScorer.TableScansTablesClearingKey]);

        Assert.Equal(["public.restarted", "public.late", "public.hot"], fact.Ranked.Select(r => r.ObjectName));
        Assert.Equal(["restarted", "late", "hot"], fact.Ranked.Select(r => r.Relation?.Name));
        Assert.Equal(40.0 * GiB, fact.Ranked[1].Value, precision: 0);
        Assert.DoesNotContain(PgTargetScorer.TableScansIndexScansKey, fact.Ranked[1].Figures!.Keys);
        Assert.Equal(30.0, fact.Ranked[2].Figures![PgTargetScorer.TableScansReadsPerHourKey], precision: 6);
        Assert.Equal(2_000_000, fact.Ranked[2].Figures![PgTargetScorer.TableScansIndexScansKey]);

        var service = new DarlingAnalysisService(postgres).WithNoStageBudgets();
        using (var doc = JsonDocument.Parse(await DarlingMcpTools.AnalyzeServer(service, postgres, ServerName, 4)))
        {
            var finding = Assert.Single(doc.RootElement.GetProperty("findings").EnumerateArray(),
                f => f.GetProperty("root_fact").GetProperty("key").GetString() == PgTargetFactKeys.TableScans);
            Assert.Contains("public.restarted", finding.GetProperty("advice").GetProperty("headline").GetString(), StringComparison.Ordinal);
            Assert.Contains("get_pg_top_queries", finding.GetProperty("next_tools").EnumerateArray().Select(t => t.GetProperty("tool").GetString()));
        }
    });

    /// <summary>The newest sample is from a postmaster that already ran at the sample before it (another node), or from one that started after it (a restart).</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public Task AStepToAnotherNode_CountsNeitherItsReadsNorItsHours(bool otherNode) => RunLiveAsync(async (connection, postgres, windowEnd, ct) =>
    {
        var first = windowEnd.AddMinutes(-150);
        var second = windowEnd.AddMinutes(-90);
        var third = windowEnd.AddMinutes(-30);
        await PlantRunAsync(connection, second, ct);
        await PlantRunAsync(connection, third, ct);
        await PlantStartAsync(connection, first, windowEnd.AddDays(-10), ct);
        await PlantStartAsync(connection, second, windowEnd.AddDays(-10), ct);
        await PlantStartAsync(connection, third, otherNode ? windowEnd.AddDays(-5) : windowEnd.AddMinutes(-60), ct);

        await PlantAsync(connection, first, "quiet", 8192 * MiB, 1_000_000, 1_000_000, 1, 0, ct);
        await PlantAsync(connection, second, "quiet", 8192 * MiB, 1_000_000, 1_000_000, 1, 0, ct);
        await PlantAsync(connection, third, "quiet", 8192 * MiB, 1_000_000, 39_001_000_000, 39_001, 0, ct);
        await PlantAsync(connection, first, "busy", 1024 * MiB, 1_000_000, 0, 0, 0, ct);
        await PlantAsync(connection, second, "busy", 1024 * MiB, 1_000_000, 30_000_000, 30, 10, ct);
        await PlantAsync(connection, third, "busy", 1024 * MiB, 1_000_000, 50_000_000, 50, 5_000, ct);

        var fact = Assert.Single(await CollectAsync(postgres, windowEnd), f => f.Key == PgTargetFactKeys.TableScans);
        Assert.Equal(otherNode ? ["public.busy"] : ["public.quiet", "public.busy"], fact.Ranked.Select(r => r.ObjectName));
        var busy = fact.Ranked[^1].Figures!;
        Assert.Equal(otherNode ? 1.0 : 2.0, busy[PgTargetScorer.TableScansObservedHoursKey], precision: 6);
        Assert.Equal(otherNode ? 30.0 : 25.0, busy[PgTargetScorer.TableScansReadsPerHourKey], precision: 6);
        Assert.Equal(otherNode ? 10.0 : 5_000.0, busy[PgTargetScorer.TableScansIndexScansKey], precision: 6);
    });

    /// <summary>The access counters of <c>get_pg_table_bloat</c>: a step to another node counts nothing, and a table with no other step has no figure.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public Task TableCounters_LeaveOutAStepToAnotherNode(bool otherNode) => RunLiveAsync(async (connection, postgres, windowEnd, ct) =>
    {
        await PlantNodeStepAsync(connection, windowEnd, otherNode, ct);

        var page = new[] { "steady", "pair" }.Select(table => new DarlingPgTableBloatReader.PgTableBloatRow(
            "appdb", "public", table, windowEnd, 0, 0, 0, 0, 0, 0, 0, null, 0, 0, 100, 0, 0, true, 8, false, 0, 0, windowEnd, 1)).ToList();
        var rows = await DarlingPgTableBloatReader.GetPgTableCountersAsync(postgres, ServerId, windowEnd.AddHours(-6), windowEnd, page, ct);

        var steady = Assert.Single(rows, r => r.TableName == "steady");
        long steps = otherNode ? 3 : 4;
        Assert.Equal(
            new long?[] { steps, steps * 2, steps * 3, steps * 4, steps * 5, steps * 6, steps * 7, steps * 8 },
            [steady.SeqScan, steady.SeqTupRead, steady.IdxScan, steady.IdxTupFetch, steady.TupIns, steady.TupUpd, steady.TupDel, steady.TupHotUpd]);

        var pair = Assert.Single(rows, r => r.TableName == "pair");
        Assert.Equal(otherNode ? null : 1L, pair.SeqScan);
        Assert.Equal(otherNode ? null : 5L, pair.TupIns);
    });

    /// <summary>The write rates of the index reads: a step to another node counts neither its rows nor its seconds.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public Task TableWriteRates_LeaveOutAStepToAnotherNode(bool otherNode) => RunLiveAsync(async (connection, postgres, windowEnd, ct) =>
    {
        await PlantNodeStepAsync(connection, windowEnd, otherNode, ct);

        var rates = await PgIndexCandidateRates.ReadAsync(postgres, ServerId, windowEnd, [("appdb", "public", "steady"), ("appdb", "public", "pair")], ct);

        long steps = otherNode ? 3 : 4;
        Assert.Equal(
            new PgIndexGapsFinding.TableRate(steps * 5, steps * 6, steps * 7, steps * 8, steps * 3600.0),
            rates[PgIndexGapsFinding.TableKey("appdb", "public", "steady")]);
        Assert.Equal(!otherNode, rates.ContainsKey(PgIndexGapsFinding.TableKey("appdb", "public", "pair")));
    });

    /// <summary>
    /// Five hourly samples of <c>steady</c>, and of <c>pair</c> only the second and the third. Counter k grows by k an hour. Before the third
    /// sample the server restarts and its counters go on, or another node answers, whose counters are far higher.
    /// </summary>
    private static async Task PlantNodeStepAsync(NpgsqlConnection connection, DateTime windowEnd, bool otherNode, CancellationToken ct)
    {
        for (var sample = 0; sample < 5; sample++)
        {
            var at = windowEnd.AddHours(sample - 5);
            var newStart = otherNode ? windowEnd.AddDays(-5) : windowEnd.AddMinutes(-210);
            await PlantStartAsync(connection, at, sample < 2 ? windowEnd.AddDays(-10) : newStart, ct);

            var level = 100 + sample + (otherNode && sample >= 2 ? 1_000_000 : 0);
            foreach (var table in sample is 1 or 2 ? new[] { "steady", "pair" } : ["steady"])
            {
                using var command = new NpgsqlCommand(@"
INSERT INTO pg_table_bloat_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name,
     heap_bytes, heap_pages, toast_bytes, index_bytes, live_tuples, dead_tuples, estimate_unavailable,
     seq_scan, seq_tup_read, idx_scan, idx_tup_fetch, n_tup_ins, n_tup_upd, n_tup_del, n_tup_hot_upd)
VALUES ($1, $2, $3, $4, 'appdb', 'public', $5, 8192000, 1000, 0, 0, 1000, 0, TRUE,
        $6, $6 * 2, $6 * 3, $6 * 4, $6 * 5, $6 * 6, $6 * 7, $6 * 8)", connection);
                command.Parameters.AddWithValue(CollectionIdGenerator.Next());
                command.Parameters.AddWithValue(at);
                command.Parameters.AddWithValue(ServerId);
                command.Parameters.AddWithValue(ServerName);
                command.Parameters.AddWithValue(table);
                command.Parameters.AddWithValue((long)level);
                await command.ExecuteNonQueryAsync(ct);
            }
        }
    }

    private static async Task RunLiveAsync(Func<NpgsqlConnection, NpgsqlDataSource, DateTime, CancellationToken, Task> body)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the table-scan e2e.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, ServerName, MonitoredEngineKind.Postgres, 18, ct);

            var now = DateTime.UtcNow;
            var windowEnd = DateTime.SpecifyKind(new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerMinute)), DateTimeKind.Unspecified).AddMinutes(-1);
            var windowStart = windowEnd.AddHours(-4);
            await PgTargetFactCollectorTests.PlantDatabaseStatsAsync(connection, ServerId, ServerName, windowEnd.AddHours(-25), ct);
            for (var minute = 0; minute <= 4 * 60 + 1; minute++)
                await PgTargetFactCollectorTests.PlantDatabaseStatsAsync(connection, ServerId, ServerName, windowStart.AddMinutes(minute - 1), ct);

            await body(connection, postgres, windowEnd, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    private static Task<List<Fact>> CollectAsync(NpgsqlDataSource postgres, DateTime windowEnd) =>
        new PgTargetFactCollector(postgres).CollectFactsAsync(new AnalysisContext
        {
            ServerId = ServerId,
            ServerName = ServerName,
            TimeRangeStart = windowEnd.AddHours(-4),
            TimeRangeEnd = windowEnd,
            ServerUtcOffset = TimeSpan.Zero,
        });

    [Theory]
    [InlineData(1, 19.9, 0.0)]
    [InlineData(1, 20.0, 0.5)]
    [InlineData(10, 11.0, 0.575)]
    [InlineData(10, 20.0, 0.65)]
    [InlineData(10, 50_000.0, 0.65)]
    [InlineData(100, 1.9, 0.0)]
    [InlineData(100, 2.0, 0.65)]
    public void TheGrade_FollowsTheBytesReadAnHour_AndNeedsTwoReads(int heapGiB, double perHour, double expected)
    {
        var fact = Scans(perHour, heapGiB * GiB);
        new FactScorer().ScoreAll([fact]);
        Assert.Equal(expected, fact.Severity, precision: 9);
        Assert.Equal(0, fact.Metadata["threshold_lineage"]);
    }

    [Theory]
    [InlineData("public", "orders", "appdb", 0.95, false)]
    [InlineData(null, "orders", null, 0.95, false)]
    [InlineData("public", "orders", "appdb", 0.10, true)]
    [InlineData("sales", "orders", "appdb", 0.95, true)]
    [InlineData("public", "orders", "otherdb", 0.95, true)]
    [InlineData("public", "events", "appdb", 0.95, true)]
    public void ThePlanFinding_TakesOverOnlyWhenItFiresOnTheSameTable(string? schema, string table, string? database, double selectivity, bool graded)
    {
        var scans = Scans(60, eventsPerHour: 2);
        new FactScorer().ScoreAll([scans, Advisory(schema, table, database, selectivity)]);
        Assert.Equal(graded, scans.Severity > 0);

        /* Graded by its second pair alone, the plan finding says nothing about the table its first pair names. */
        var byPairTwo = Advisory("public", "orders", "appdb", 0.10);
        byPairTwo.Metadata[PgTargetScorer.SeqScanPairsKey] = 2;
        byPairTwo.Metadata[PgTargetScorer.SeqScanPairKey(PgTargetScorer.SeqScanSelectivityKey, 2)] = 0.95;
        byPairTwo.Metadata[PgTargetScorer.SeqScanPairKey(PgTargetScorer.SeqScanHeapBytesKey, 2)] = 512 * MiB;
        byPairTwo.Metadata[PgTargetScorer.SeqScanPairKey(PgTargetScorer.SeqScanCapturesPerHourKey, 2)] = 6;
        var kept = Scans(60);
        new FactScorer().ScoreAll([kept, byPairTwo]);
        Assert.True(byPairTwo.Severity > 0);
        Assert.Equal(("public.orders", true), (kept.ObjectName, kept.Severity > 0));
    }

    [Theory]
    [InlineData(110.0, 0.575)]
    [InlineData(19.9, 0.0)]
    public void WhenThePlanFindingTakesTheFirstTable_TheFactMovesToTheNextOneOverTheBars(double eventsPerHour, double expected)
    {
        var scans = Scans(200, eventsPerHour: eventsPerHour);
        new FactScorer().ScoreAll([scans, Advisory("public", "orders", "appdb", 0.95)]);

        Assert.Equal(expected, scans.Severity, precision: 9);
        if (expected == 0)
            return;

        Assert.Equal("public.events", scans.ObjectName);
        Assert.Equal("salesdb", scans.DatabaseName);
        Assert.Equal("events", scans.Relation?.Name);
        Assert.Equal(eventsPerHour * GiB, scans.Value, precision: 0);
        Assert.Equal(eventsPerHour, scans.Metadata[PgTargetScorer.TableScansReadsPerHourKey], precision: 6);
        Assert.Equal(1, scans.Metadata[PgTargetScorer.TableScansTablesClearingKey]);
        Assert.DoesNotContain(PgTargetScorer.TableScansIndexScansKey, scans.Metadata.Keys);
        Assert.Equal(["public.events", "public.quiet"], scans.Ranked.Select(r => r.ObjectName));
    }

    private static Fact Advisory(string? schema, string table, string? database, double selectivity) => new()
    {
        Source = PgTargetSources.PlansSource,
        Key = PgTargetFactKeys.SeqScanAdvisory,
        ServerId = 1,
        DatabaseName = database,
        Relation = new PgRelationName(schema, table, "customer_id"),
        Metadata =
        {
            [PgTargetScorer.SeqScanPairsKey] = 1,
            [PgTargetScorer.SeqScanPairKey(PgTargetScorer.SeqScanSelectivityKey, 1)] = selectivity,
            [PgTargetScorer.SeqScanPairKey(PgTargetScorer.SeqScanHeapBytesKey, 1)] = 512 * MiB,
            [PgTargetScorer.SeqScanPairKey(PgTargetScorer.SeqScanCapturesPerHourKey, 1)] = 6,
        },
    };

    [Fact]
    public void TheCard_StatesTheTableItsReadsAndItsSize_AndWritesNoIndex()
    {
        var fact = Scans(30);
        var card = PgTargetAdvice.Compose(PgTargetFactKeys.TableScans, new[] { fact }.ToFactLookup())!;

        Assert.Contains("public.orders", card.Headline, StringComparison.Ordinal);
        Assert.Contains("appdb", card.Headline, StringComparison.Ordinal);
        Assert.Contains("60", card.Headline, StringComparison.Ordinal);
        Assert.Contains("(1 GB)", card.Headline, StringComparison.Ordinal);
        Assert.Contains("30 GB", card.Headline, StringComparison.Ordinal);
        Assert.Contains("public.events", card.Investigation, StringComparison.Ordinal);
        Assert.DoesNotContain("public.quiet", card.Investigation, StringComparison.Ordinal);
        Assert.Contains("get_pg_top_queries", card.Investigation, StringComparison.Ordinal);
        Assert.Contains("Seq Scan", card.Investigation, StringComparison.Ordinal);
        Assert.Contains("auto_explain", card.Investigation, StringComparison.Ordinal);
        Assert.DoesNotContain("CREATE INDEX", card.Investigation + card.Remediation, StringComparison.OrdinalIgnoreCase);

        /* 60 scans read 900 times the estimated rows: the card gives the scans and the rows, and claims no full reads. */
        Assert.Contains("read whole", card.Headline, StringComparison.Ordinal);
        Assert.DoesNotContain("up to 25 GB", card.Investigation, StringComparison.Ordinal);
        fact.Metadata[PgTargetScorer.TableScansRowsReadKey] = 900_000_000;
        fact.Ranked[1] = fact.Ranked[1] with { Figures = new Dictionary<string, double>(fact.Ranked[1].Figures!) { [PgTargetScorer.TableScansRowsReadKey] = 900_000_000 } };
        var capped = PgTargetAdvice.Compose(PgTargetFactKeys.TableScans, new[] { fact }.ToFactLookup())!;
        Assert.Contains("60", capped.Headline, StringComparison.Ordinal);
        Assert.DoesNotContain("read whole", capped.Headline, StringComparison.Ordinal);
        Assert.Contains("900,000,000", capped.Investigation, StringComparison.Ordinal);
        Assert.Contains("up to 25 GB", capped.Investigation, StringComparison.Ordinal);
    }

    /// <summary>Both cache cards open with a fully read 1 GB table that is larger than a quarter of the cache, and keep their own text after it.</summary>
    [Theory]
    [InlineData(PgTargetFactKeys.BufferCachePressure, 128, false, true)]
    [InlineData(PgTargetFactKeys.BufferCachePressure, 4000, false, true)]
    [InlineData(PgTargetFactKeys.BufferCachePressure, 4096, false, false)]
    [InlineData(PgTargetFactKeys.BufferCachePressure, 128, true, false)]
    [InlineData(PgTargetFactKeys.ConfigSharedBuffers, 128, false, true)]
    public void TheCacheCard_NamesTheScannedTableFirst_OnlyWhenTheScansFired(string card, double sharedBuffersMb, bool aurora, bool named)
    {
        var without = CacheRemediation(card, sharedBuffersMb, aurora, null);
        var quiet = CacheRemediation(card, sharedBuffersMb, aurora, Scans(2));
        var fired = CacheRemediation(card, sharedBuffersMb, aurora, Scans(30));

        Assert.DoesNotContain(PgTargetFactKeys.TableScans, without, StringComparison.Ordinal);
        Assert.Equal(without, quiet);
        if (!named)
        {
            Assert.Equal(without, fired);
            return;
        }

        Assert.EndsWith(without, fired, StringComparison.Ordinal);
        var opening = fired[..^without.Length];
        Assert.Contains("public.orders", opening, StringComparison.Ordinal);
        Assert.Contains("appdb", opening, StringComparison.Ordinal);
        Assert.Contains(PgTargetFactKeys.TableScans, opening, StringComparison.Ordinal);
        Assert.Contains("30 GB", opening, StringComparison.Ordinal);
    }

    private static string CacheRemediation(string card, double sharedBuffersMb, bool aurora, Fact? scans)
    {
        var knob = new Fact { Source = PgTargetSources.ConfigSource, Key = PgTargetFactKeys.ConfigSharedBuffers, Value = sharedBuffersMb, ServerId = 1 };
        if (aurora)
        {
            knob.Metadata["not_applicable"] = 1;
            knob.Metadata["not_applicable_on_aurora"] = 1;
        }

        var pressure = new Fact
        {
            Source = PgTargetSources.BufferSource,
            Key = PgTargetFactKeys.BufferCachePressure,
            Value = 0.3,
            ServerId = 1,
            Metadata =
            {
                ["hit_ratio_suppressed"] = aurora ? 1 : 0,
                ["block_requests_per_sec"] = 500,
                ["miss_share"] = 0.3,
                ["evictions_tracked"] = aurora ? 1 : 0,
                ["cache_turnovers_per_hour"] = 5,
                ["bgwriter_tracked"] = 0,
            },
        };
        List<Fact> facts = scans is null ? [knob, pressure] : [knob, pressure, scans];
        new FactScorer().ScoreAll(facts);
        return PgTargetAdvice.Compose(card, facts.ToFactLookup())!.Remediation;
    }

    /// <summary>orders is the subject, events the second table, quiet is under the bars. The last two have 1 GB and no index counter.</summary>
    private static Fact Scans(double perHour, long heapBytes = GiB, double eventsPerHour = 25)
    {
        var orders = Figures(perHour, heapBytes);
        orders[PgTargetScorer.TableScansIndexScansKey] = 7;
        return new Fact
        {
            Source = PgTargetSources.PlansSource,
            Key = PgTargetFactKeys.TableScans,
            Value = perHour * heapBytes,
            ServerId = 1,
            DatabaseName = "appdb",
            ObjectName = "public.orders",
            Relation = new PgRelationName("public", "orders"),
            Metadata = new Dictionary<string, double>(orders) { [PgTargetScorer.TableScansTablesClearingKey] = 2 },
            Ranked =
            [
                new RankedObject("public.orders", "appdb", perHour * heapBytes, orders, new PgRelationName("public", "orders")),
                new RankedObject("public.events", "salesdb", eventsPerHour * GiB, Figures(eventsPerHour, GiB), new PgRelationName("public", "events")),
                new RankedObject("public.quiet", "appdb", 2.0 * GiB, Figures(2, GiB), new PgRelationName("public", "quiet")),
            ],
        };
    }

    private static Dictionary<string, double> Figures(double perHour, long heapBytes) => new()
    {
        [PgTargetScorer.TableScansReadsPerHourKey] = perHour,
        [PgTargetScorer.TableScansBytesPerHourKey] = perHour * heapBytes,
        [PgTargetScorer.TableScansReadsKey] = perHour * 2,
        [PgTargetScorer.TableScansObservedHoursKey] = 2,
        [PgTargetScorer.TableScansHeapBytesKey] = heapBytes,
        [PgTargetScorer.TableScansLiveRowsKey] = 1_000_000,
        [PgTargetScorer.TableScansRowsReadKey] = perHour * 2 * 1_000_000,
        [PgTargetScorer.TableScansSamplesKey] = 3,
    };

    private static async Task PlantAsync(
        NpgsqlConnection connection, DateTime at, string table, long heapBytes, long liveRows, long? seqTupRead, long? seqScan, long? idxScan, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO pg_table_bloat_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name,
     heap_bytes, heap_pages, toast_bytes, index_bytes, live_tuples, dead_tuples, estimate_unavailable, seq_tup_read, seq_scan, idx_scan)
VALUES ($1, $2, $3, $4, 'appdb', 'public', $5, $6, $6 / 8192, 0, 0, $7, 0, TRUE, $8, $9, $10)", connection);
        command.Parameters.AddWithValue(CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(at);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(table);
        command.Parameters.AddWithValue(heapBytes);
        command.Parameters.AddWithValue(liveRows);
        foreach (var counter in new[] { seqTupRead, seqScan, idxScan })
            command.Parameters.Add(new NpgsqlParameter { Value = counter.HasValue ? counter.Value : DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Bigint });
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task PlantRunAsync(NpgsqlConnection connection, DateTime at, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected)
VALUES ($1, $2, $3, 'pg_table_bloat_stats', $4, 12, 'SUCCESS', NULL, 10)", connection);
        command.Parameters.AddWithValue(CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(at);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task PlantStartAsync(NpgsqlConnection connection, DateTime at, DateTime postmasterStart, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(
            "INSERT INTO pg_write_stats (collection_id, collection_time, server_id, server_name, postmaster_start_time) VALUES ($1, $2, $3, $4, $5)", connection);
        command.Parameters.AddWithValue(CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(at);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(postmasterStart);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var cleanup = new NpgsqlCommand(
            $"DELETE FROM pg_database_stats WHERE server_id = {ServerId}; " +
            $"DELETE FROM pg_table_bloat_stats WHERE server_id = {ServerId}; " +
            $"DELETE FROM pg_write_stats WHERE server_id = {ServerId}; " +
            $"DELETE FROM collection_log WHERE server_id = {ServerId}; " +
            $"DELETE FROM analysis_findings WHERE server_id = {ServerId}; " +
            $"DELETE FROM analysis_muted WHERE server_id = {ServerId}; " +
            $"DELETE FROM servers WHERE server_id = {ServerId};", connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
