using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// Tests the DuckDbFactCollector against seeded test data.
/// Verifies that facts are collected with correct values and metadata.
/// </summary>
public class FactCollectorTests : IClassFixture<SharedDuckDbFixture>
{
    private readonly DuckDbInitializer _duckDb;

    public FactCollectorTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
    }

    /// <summary>
    /// Seeds a scenario, collects facts, and returns them keyed by fact key.
    /// </summary>
    private async Task<Dictionary<string, Fact>> SeedAndCollectAsync(
        Func<TestDataSeeder, Task> seedScenario)
    {
        using var seeder = new TestDataSeeder(_duckDb);
        await seedScenario(seeder);

        var collector = new DuckDbFactCollector(_duckDb);
        var context = TestDataSeeder.CreateTestContext();
        var facts = await collector.CollectFactsAsync(context);
        return facts.ToDictionary(f => f.Key, f => f);
    }

    [Fact]
    public async Task CollectFacts_ConfigFacts_ComeInTheOrderOfTheSettingsNames()
    {
        using var seeder = new TestDataSeeder(_duckDb);
        await seeder.SeedServerConfigAsync();

        var facts = await new DuckDbFactCollector(_duckDb).CollectFactsAsync(TestDataSeeder.CreateTestContext());
        var settings = new[] { "CONFIG_CTFP", "CONFIG_MAXDOP", "CONFIG_MAX_MEMORY_MB", "CONFIG_MAX_WORKER_THREADS" };
        Assert.Equal(settings, facts.Select(f => f.Key).Where(settings.Contains));
    }

    [Fact]
    public async Task CollectFacts_MemoryStarvedServer_ReturnsWaitFacts()
    {
        using var seeder = new TestDataSeeder(_duckDb);
        await seeder.SeedMemoryStarvedServerAsync();

        var collector = new DuckDbFactCollector(_duckDb);
        var context = TestDataSeeder.CreateTestContext();
        var facts = await collector.CollectFactsAsync(context);

        Assert.NotEmpty(facts);
        Assert.Contains(facts, f => f.Source == "waits");
    }

    [Fact]
    public async Task CollectFacts_MemoryStarvedServer_PageioLatchHasCorrectFraction()
    {
        using var seeder = new TestDataSeeder(_duckDb);
        await seeder.SeedMemoryStarvedServerAsync();

        var collector = new DuckDbFactCollector(_duckDb);
        var context = TestDataSeeder.CreateTestContext();
        var facts = await collector.CollectFactsAsync(context);

        var pageioFact = facts.First(f => f.Key == "PAGEIOLATCH_SH");

        /* 10,000,000 ms / 14,400,000 ms ≈ 0.694 — and since #3538 A2 the divisor is the OBSERVED
           collection time, which for this fully collected series equals the window, so the figure the
           scenario documents is unchanged. That equality is the regression pin: a coverage witness that
           under-credited a full series (an off-by-one interval, a boundary excluded) would inflate every
           scenario's fractions and land here first. */
        Assert.InRange(pageioFact.Value, 0.68, 0.71);
        Assert.Equal(TestDataSeeder.TestServerId, pageioFact.ServerId);

        Assert.NotNull(context.Coverage);
        Assert.InRange(context.Coverage!.Fraction, 0.999, 1.0);
        Assert.False(context.Coverage.IsPartial);
        Assert.DoesNotContain(facts, f => f.Key == WindowCoverage.FactKey);
        Assert.InRange(pageioFact.Metadata["coverage_fraction"], 0.999, 1.0);
        Assert.Equal(TestDataSeeder.TestPeriodDurationMs, pageioFact.Metadata["period_duration_ms"]);
    }

    /* ═══════════════════════════════════════════════════════════════════
       #3538 A2: rates and fractions divide by the time the collector actually observed.
       The gap scenario is the memory-starved server at the SAME wait intensity with the
       collector down for three of the window's four hours; the honest figures are the
       memory-starved scenario's own, and the nominal division would have quartered them.
       ═══════════════════════════════════════════════════════════════════ */

    [Fact]
    public async Task CollectFacts_CollectorGap_FractionsDivideByObservedTime_NotTheNominalWindow()
    {
        using var seeder = new TestDataSeeder(_duckDb);
        await seeder.SeedCollectorGapServerAsync();

        var collector = new DuckDbFactCollector(_duckDb);
        var context = TestDataSeeder.CreateTestContext();
        var facts = await collector.CollectFactsAsync(context);

        var pageio = facts.First(f => f.Key == "PAGEIOLATCH_SH");

        /* 2,500,000 ms over the ONE observed hour = 0.694 — the memory-starved figure. Divided by the
           nominal four hours it would have read 0.174, under every PAGEIOLATCH bar. */
        Assert.InRange(pageio.Value, 0.68, 0.71);
        var nominalFraction = pageio.Metadata["wait_time_ms"] / context.PeriodDurationMs;
        Assert.InRange(pageio.Value / nominalFraction, 3.9, 4.1);
        Assert.InRange(pageio.Metadata["coverage_fraction"], 0.24, 0.26);

        /* The divisor is recoverable from the metadata exactly as documented on the fact. */
        var divisorMs = pageio.Metadata["period_duration_ms"] * pageio.Metadata["coverage_fraction"];
        Assert.InRange(pageio.Metadata["wait_time_ms"] / divisorMs, pageio.Value - 0.001, pageio.Value + 0.001);

        /* The grouped families sum their constituents' fractions, so they share the divisor too. */
        var cx = facts.First(f => f.Key == "CXPACKET");
        Assert.InRange(cx.Value, 0.10, 0.11); // 375,000 / 3,600,000
        Assert.InRange(cx.Metadata["coverage_fraction"], 0.24, 0.26);

        /* Blocking and deadlocks are per OBSERVED hour: 40 events and 8 deadlocks in the hour the
           collector was up are 40/hr and 8/hr, not the 10/hr and 2/hr the nominal window claimed. */
        var blocking = facts.First(f => f.Key == "BLOCKING_EVENTS");
        Assert.InRange(blocking.Value, 39.5, 40.5);
        Assert.InRange(blocking.Metadata["observed_hours"], 0.99, 1.01);
        Assert.Equal(4.0, blocking.Metadata["period_hours"], precision: 6);

        /* #3871's ≤4h degeneracy on this fixture too: a 4-hour window is one bucket under the
           window-start origin, and the peak divides by min(4, observed) = the one observed hour, so the
           graded value is exactly the 40/hr this pin has always asserted. */
        Assert.InRange(blocking.Metadata["events_per_hour_peak_4h"], 39.5, 40.5);
        Assert.Equal(40.0, blocking.Metadata["peak_4h_event_count"], precision: 6);

        var deadlocks = facts.First(f => f.Key == "DEADLOCKS");
        Assert.InRange(deadlocks.Value, 7.9, 8.1);
        Assert.InRange(deadlocks.Metadata["observed_hours"], 0.99, 1.01);
    }

    [Fact]
    public async Task CollectFacts_CollectorGap_EmitsTheCoverageFact_WithTheFractionAndTheLargestGap()
    {
        using var seeder = new TestDataSeeder(_duckDb);
        await seeder.SeedCollectorGapServerAsync();

        var collector = new DuckDbFactCollector(_duckDb);
        var context = TestDataSeeder.CreateTestContext();
        var facts = await collector.CollectFactsAsync(context);

        /* The stamp on the context: one observed hour of four, largest hole the three-hour tail. */
        var coverage = context.Coverage!;
        Assert.True(coverage.IsObserved);
        Assert.True(coverage.IsPartial);
        Assert.InRange(coverage.Fraction, 0.24, 0.26);
        Assert.InRange(coverage.ObservedMs, 3_599_000, 3_601_000);
        Assert.InRange(coverage.LargestGapMs, 10_799_000, 10_801_000);
        Assert.Equal(5, coverage.SampleCount); // the baseline reading plus four deltas

        /* The context fact beside the facts it qualifies: Value = the fraction, scored nothing. */
        var gap = Assert.Single(facts, f => f.Key == WindowCoverage.FactKey);
        Assert.Equal(WindowCoverage.FactSource, gap.Source);
        Assert.InRange(gap.Value, 0.24, 0.26);
        Assert.InRange(gap.Metadata["largest_gap_ms"], 10_799_000, 10_801_000);
        Assert.InRange(gap.Metadata["unobserved_ms"], 10_799_000, 10_801_000);
        Assert.Equal(TestDataSeeder.TestPeriodDurationMs, gap.Metadata["nominal_ms"]);

        new FactScorer().ScoreAll(facts);
        Assert.Equal(0, gap.Severity);
        Assert.Equal(0, gap.BaseSeverity);
    }

    [Fact]
    public async Task CollectFacts_UnobservedWindow_EmitsNoRateFacts_AndStampsZeroCoverage()
    {
        /* The dead-collector shape that still has SOMETHING in the window: a single reading with no
           predecessor. Its delta is unknowable (the calculator's first sighting), so is the time it
           stands for, and a fraction computed against it would be a number about nothing. */
        using var seeder = new TestDataSeeder(_duckDb);
        await seeder.ClearTestDataAsync();
        await seeder.SeedTestServerAsync();
        await seeder.SeedWaitStatsInRangeAsync(
            TestDataSeeder.TestPeriodStart.AddMinutes(30), TestDataSeeder.TestPeriodStart.AddMinutes(45),
            new Dictionary<string, (long waitTimeMs, long waitingTasks, long signalMs)>
            {
                ["PAGEIOLATCH_SH"] = (9_000_000, 1_000, 0)
            }, samples: 1);
        await seeder.SeedBlockingEventsAsync(40, avgWaitTimeMs: 20_000);
        await seeder.SeedDeadlocksAsync(8);
        await seeder.SeedServerConfigAsync(ctfp: 50, maxdop: 8, maxMemoryMb: 57344);

        var collector = new DuckDbFactCollector(_duckDb);
        var context = TestDataSeeder.CreateTestContext();
        var facts = await collector.CollectFactsAsync(context);

        Assert.NotNull(context.Coverage);
        Assert.False(context.Coverage!.IsObserved);
        Assert.Equal(0, context.ObservedDurationMs);
        Assert.Equal(1, context.Coverage.SampleCount);

        /* The largest SINGLE unobserved stretch, not the whole window: the orphan splits it into a
           30-minute lead-in and a 210-minute tail, and the tail is the figure — 12,600,000 ms. (The
           whole window is unobserved, but in two stretches; only a window with no rows at all reports
           the nominal length here.) */
        Assert.InRange(context.Coverage.LargestGapMs, 12_599_000, 12_601_000);

        /* No rate fact, no fabricated zero, no Infinity — and no gap fact either: "unobserved" is the
           service's unavailable envelope, not a partial reading. */
        Assert.DoesNotContain(facts, f => f.Source == "waits");
        Assert.DoesNotContain(facts, f => f.Key is "BLOCKING_EVENTS" or "DEADLOCKS");
        Assert.DoesNotContain(facts, f => f.Key == WindowCoverage.FactKey);
        Assert.All(facts, f => Assert.False(double.IsInfinity(f.Value) || double.IsNaN(f.Value)));

        /* The point-in-time facts still read: they are not measurements of the window. */
        Assert.Contains(facts, f => f.Source == "config");
    }

    [Fact]
    public async Task CollectFacts_EmptyWindow_StampsUnobservedCoverage()
    {
        using var seeder = new TestDataSeeder(_duckDb);
        await seeder.ClearTestDataAsync();
        await seeder.SeedTestServerAsync();

        var collector = new DuckDbFactCollector(_duckDb);
        var context = TestDataSeeder.CreateTestContext();
        await collector.CollectFactsAsync(context);

        Assert.NotNull(context.Coverage);
        Assert.False(context.Coverage!.IsObserved);
        Assert.Equal(0, context.Coverage.SampleCount);
        Assert.Equal(0, context.Coverage.Fraction);
    }

    [Fact]
    public async Task CollectFacts_MemoryStarvedServer_MetadataContainsRawValues()
    {
        using var seeder = new TestDataSeeder(_duckDb);
        await seeder.SeedMemoryStarvedServerAsync();

        var collector = new DuckDbFactCollector(_duckDb);
        var context = TestDataSeeder.CreateTestContext();
        var facts = await collector.CollectFactsAsync(context);

        var pageioFact = facts.First(f => f.Key == "PAGEIOLATCH_SH");

        Assert.True(pageioFact.Metadata.ContainsKey("wait_time_ms"));
        Assert.True(pageioFact.Metadata.ContainsKey("waiting_tasks_count"));
        Assert.True(pageioFact.Metadata.ContainsKey("signal_wait_time_ms"));
        Assert.True(pageioFact.Metadata.ContainsKey("avg_ms_per_wait"));

        /* Raw wait_time_ms should be close to 10,000,000 (integer division may lose some) */
        Assert.InRange(pageioFact.Metadata["wait_time_ms"], 9_900_000, 10_100_000);
    }

    [Fact]
    public async Task CollectFacts_MemoryStarvedServer_WaitsOrderedByValue()
    {
        using var seeder = new TestDataSeeder(_duckDb);
        await seeder.SeedMemoryStarvedServerAsync();

        var collector = new DuckDbFactCollector(_duckDb);
        var context = TestDataSeeder.CreateTestContext();
        var facts = await collector.CollectFactsAsync(context);

        /* PAGEIOLATCH_SH should be the highest wait */
        var waitFacts = facts.Where(f => f.Source == "waits").ToList();
        Assert.Equal("PAGEIOLATCH_SH", waitFacts[0].Key);
    }

    [Fact]
    public async Task CollectFacts_CleanServer_ReturnsLowFractions()
    {
        using var seeder = new TestDataSeeder(_duckDb);
        await seeder.SeedCleanServerAsync();

        var collector = new DuckDbFactCollector(_duckDb);
        var context = TestDataSeeder.CreateTestContext();
        var facts = await collector.CollectFactsAsync(context);

        /* All waits should be well below 5% of the period */
        var waitFacts = facts.Where(f => f.Source == "waits").ToList();
        Assert.All(waitFacts, f => Assert.True(f.Value < 0.05,
            $"{f.Key} fraction {f.Value:P1} should be < 5%"));
    }

    [Fact]
    public async Task CollectFacts_BadParallelism_CxPacketDominates()
    {
        using var seeder = new TestDataSeeder(_duckDb);
        await seeder.SeedBadParallelismServerAsync();

        var collector = new DuckDbFactCollector(_duckDb);
        var context = TestDataSeeder.CreateTestContext();
        var facts = await collector.CollectFactsAsync(context);

        var cxFact = facts.First(f => f.Key == "CXPACKET");
        var sosFact = facts.First(f => f.Key == "SOS_SCHEDULER_YIELD");

        /* CXPACKET should have highest fraction among wait facts (CXPACKET + CXCONSUMER combined) */
        var highest = facts.Where(f => f.Source == "waits").OrderByDescending(f => f.Value).First();
        Assert.Equal("CXPACKET", highest.Key);

        /* (8,000,000 + 2,000,000) / 14,400,000 ≈ 0.694 */
        Assert.InRange(cxFact.Value, 0.68, 0.71);
    }

    /* ── New Collector Tests ── */

    [Fact]
    public async Task CollectFacts_CpuUtilization_ReturnsAvgPercent()
    {
        var facts = await SeedAndCollectAsync(s => s.SeedEverythingOnFireServerAsync());

        Assert.True(facts.ContainsKey("CPU_SQL_PERCENT"), "CPU_SQL_PERCENT should be collected");
        var cpu = facts["CPU_SQL_PERCENT"];
        Assert.Equal("cpu", cpu.Source);
        Assert.Equal(95, cpu.Value, precision: 0);
        Assert.Equal(95, cpu.Metadata["avg_sql_cpu"], precision: 0);
        Assert.Equal(10, cpu.Metadata["avg_other_cpu"], precision: 0);
    }

    [Fact]
    public async Task CollectFacts_IoLatency_ReturnsReadAndWriteLatency()
    {
        var facts = await SeedAndCollectAsync(s => s.SeedEverythingOnFireServerAsync());

        Assert.True(facts.ContainsKey("IO_READ_LATENCY_MS"), "IO_READ_LATENCY_MS should be collected");
        Assert.True(facts.ContainsKey("IO_WRITE_LATENCY_MS"), "IO_WRITE_LATENCY_MS should be collected");

        // 100,000,000 stall / 2,000,000 reads = 50ms avg
        Assert.InRange(facts["IO_READ_LATENCY_MS"].Value, 45, 55);
        // 15,000,000 stall / 500,000 writes = 30ms avg
        Assert.InRange(facts["IO_WRITE_LATENCY_MS"].Value, 25, 35);

        // #6959: the user data file wrote 400,000 times at 250ms. An unfiltered sum would score
        // 115,000,000 / 900,000 = ~128ms, so the scored value above proves the fact filter. The data-file
        // figure rides along as metadata.
        Assert.Equal(30, facts["IO_WRITE_LATENCY_MS"].Metadata["avg_write_latency_ms"], precision: 0);
        Assert.Equal(500_000, facts["IO_WRITE_LATENCY_MS"].Metadata["total_writes"]);
        Assert.Equal(250, facts["IO_WRITE_LATENCY_MS"].Metadata["data_file_write_latency_ms"], precision: 0);
        Assert.Equal(400_000, facts["IO_WRITE_LATENCY_MS"].Metadata["data_file_writes"]);
    }

    [Fact]
    public async Task CollectFacts_TempDb_ReturnsUsageFraction()
    {
        var facts = await SeedAndCollectAsync(s => s.SeedEverythingOnFireServerAsync());

        Assert.True(facts.ContainsKey("TEMPDB_USAGE"), "TEMPDB_USAGE should be collected");
        var tempdb = facts["TEMPDB_USAGE"];
        Assert.Equal("tempdb", tempdb.Source);
        // 9000 / (9000 + 1000) = 0.9
        Assert.InRange(tempdb.Value, 0.85, 0.95);
    }

    [Fact]
    public async Task CollectFacts_MemoryGrants_ReturnsMaxWaiters()
    {
        var facts = await SeedAndCollectAsync(s => s.SeedEverythingOnFireServerAsync());

        Assert.True(facts.ContainsKey("MEMORY_GRANT_PENDING"), "MEMORY_GRANT_PENDING should be collected");
        var grant = facts["MEMORY_GRANT_PENDING"];
        Assert.Equal("memory", grant.Source);
        Assert.Equal(8, grant.Value); // max_waiters = 8
        Assert.True(grant.Metadata.ContainsKey("max_waiters"));
    }

    [Fact]
    public async Task CollectFacts_QueryStats_ReturnsSpillsAndHighDop()
    {
        var facts = await SeedAndCollectAsync(s => s.SeedEverythingOnFireServerAsync());

        Assert.True(facts.ContainsKey("QUERY_SPILLS"), "QUERY_SPILLS should be collected");
        Assert.True(facts.ContainsKey("QUERY_HIGH_DOP"), "QUERY_HIGH_DOP should be collected");

        Assert.True(facts["QUERY_SPILLS"].Value >= 4_000); // ~5000 total spills
        Assert.Equal(20, facts["QUERY_HIGH_DOP"].Value); // 20 high-DOP queries
    }

    [Fact]
    public async Task CollectFacts_Perfmon_ReturnsRateCounters()
    {
        var facts = await SeedAndCollectAsync(s => s.SeedEverythingOnFireServerAsync());

        Assert.True(facts.ContainsKey("PERFMON_BATCH_REQ_SEC"), "PERFMON_BATCH_REQ_SEC should be collected");

        /* #3527: the seeder plants delta 30000 over a measured 60s interval — the fact must be the
           per-second rate 500, not the raw per-interval delta. */
        var batch = facts["PERFMON_BATCH_REQ_SEC"];
        Assert.Equal(500.0, batch.Value);
        Assert.Equal(30000, batch.Metadata["delta_cntr_value"]);
        Assert.Equal(60, batch.Metadata["sample_interval_seconds"]);
    }

    /// <summary>
    /// #3527 fixture: delta 6000 over a measured 60s interval is 100 requests/sec — the fact value is
    /// the division, with the raw delta and the divisor preserved in metadata. Before the fix the fact
    /// carried the raw 6000 (60x truth at this cadence).
    /// </summary>
    [Fact]
    public async Task CollectFacts_Perfmon_DividesDeltaByMeasuredInterval()
    {
        var facts = await SeedAndCollectAsync(async s =>
        {
            await s.ClearTestDataAsync();
            await s.SeedTestServerAsync();
            await s.SeedPerfmonRawAsync("Batch Requests/sec", deltaValue: 6000, sampleIntervalSeconds: 60);
        });

        var batch = facts["PERFMON_BATCH_REQ_SEC"];
        Assert.Equal(100.0, batch.Value);
        Assert.Equal(6000, batch.Metadata["delta_cntr_value"]);
        Assert.Equal(60, batch.Metadata["sample_interval_seconds"]);
    }

    /// <summary>
    /// #3527: sample_interval_seconds = 0 means NO delta was knowable (first sighting, counter reset,
    /// gap past the delta policy) — such a row must never become a fact of 0 or of the raw delta. The
    /// newest usable row wins instead, and a counter with ONLY unusable rows emits no fact at all.
    /// </summary>
    [Fact]
    public async Task CollectFacts_Perfmon_SkipsIntervalZeroRows()
    {
        var facts = await SeedAndCollectAsync(async s =>
        {
            await s.ClearTestDataAsync();
            await s.SeedTestServerAsync();

            /* Older usable row, then a NEWER interval-0 row: the fact must come from the usable row. */
            await s.SeedPerfmonRawAsync("Batch Requests/sec", deltaValue: 6000, sampleIntervalSeconds: 60,
                collectionTime: TestDataSeeder.TestPeriodEnd.AddMinutes(-5));
            await s.SeedPerfmonRawAsync("Batch Requests/sec", deltaValue: 0, sampleIntervalSeconds: 0);

            /* A counter whose only row in the window is interval-0: no fact, not a fact of 0. */
            await s.SeedPerfmonRawAsync("SQL Re-Compilations/sec", deltaValue: 0, sampleIntervalSeconds: 0);
        });

        var batch = facts["PERFMON_BATCH_REQ_SEC"];
        Assert.Equal(100.0, batch.Value);
        Assert.Equal(60, batch.Metadata["sample_interval_seconds"]);

        Assert.False(facts.ContainsKey("PERFMON_RECOMPILATIONS_SEC"),
            "a counter with only interval-0 rows must emit no fact — 0 is not a knowable rate");
    }

    [Fact]
    public async Task CollectFacts_MemoryClerks_ReturnsTopClerks()
    {
        var facts = await SeedAndCollectAsync(s => s.SeedEverythingOnFireServerAsync());

        Assert.True(facts.ContainsKey("MEMORY_CLERKS"), "MEMORY_CLERKS should be collected");
        var clerks = facts["MEMORY_CLERKS"];
        Assert.True(clerks.Metadata.ContainsKey("MEMORYCLERK_SQLBUFFERPOOL"));
        Assert.Equal(50_000, clerks.Metadata["MEMORYCLERK_SQLBUFFERPOOL"]);
    }

    [Fact]
    public async Task CollectFacts_DatabaseConfig_ReturnsAggregatedCounts()
    {
        var facts = await SeedAndCollectAsync(s => s.SeedEverythingOnFireServerAsync());

        Assert.True(facts.ContainsKey("DB_CONFIG"), "DB_CONFIG should be collected");
        var dbConfig = facts["DB_CONFIG"];
        Assert.Equal("database_config", dbConfig.Source);
        Assert.Equal(3, dbConfig.Value); // 3 databases
        Assert.Equal(1, dbConfig.Metadata["auto_shrink_on_count"]); // AppDB1
        Assert.Equal(1, dbConfig.Metadata["auto_close_on_count"]); // AppDB2
        Assert.Equal(2, dbConfig.Metadata["rcsi_off_count"]); // AppDB1 + AppDB2
        Assert.Equal(1, dbConfig.Metadata["page_verify_not_checksum_count"]); // AppDB1 = NONE
    }

    [Fact]
    public async Task CollectFacts_ProcedureStats_ReturnsAggregate()
    {
        var facts = await SeedAndCollectAsync(s => s.SeedEverythingOnFireServerAsync());

        Assert.True(facts.ContainsKey("PROCEDURE_STATS"), "PROCEDURE_STATS should be collected");
        var procs = facts["PROCEDURE_STATS"];
        Assert.Equal("queries", procs.Source);
        Assert.Equal(25, procs.Metadata["distinct_procedures"]);
        Assert.True(procs.Metadata["total_executions"] > 0);
    }

    /// <summary>#11356: a procedure row with CPU and no completed execution is in the totals, as BAD_ACTOR counts it.</summary>
    [Fact]
    public async Task CollectFacts_ProcedureStats_CountsARowWithCpuAndNoCompletedExecution()
    {
        var facts = await SeedAndCollectAsync(async s =>
        {
            await s.SeedProcedureStatsAsync(distinctProcs: 1, totalExecs: 10, totalCpuUs: 1_000);
            await s.SeedProcedureStatsAsync(distinctProcs: 1, totalExecs: 0, totalCpuUs: 700);
        });

        var procs = facts["PROCEDURE_STATS"];
        Assert.Equal(10, procs.Metadata["total_executions"]);
        Assert.Equal(1_700, procs.Metadata["total_cpu_time_us"]);
        Assert.Equal(3_400, procs.Metadata["total_elapsed_time_us"]);
    }

    [Fact]
    public async Task CollectFacts_ActiveQueries_ReturnsLongRunningCount()
    {
        var facts = await SeedAndCollectAsync(s => s.SeedEverythingOnFireServerAsync());

        Assert.True(facts.ContainsKey("ACTIVE_QUERIES"), "ACTIVE_QUERIES should be collected");
        var aq = facts["ACTIVE_QUERIES"];
        Assert.Equal("queries", aq.Source);
        Assert.Equal(8, aq.Value); // 8 long-running queries
        Assert.Equal(5, aq.Metadata["blocked_count"]);
    }

    [Fact]
    public async Task CollectFacts_RunningJobs_ReturnsLongRunningCount()
    {
        var facts = await SeedAndCollectAsync(s => s.SeedEverythingOnFireServerAsync());

        Assert.True(facts.ContainsKey("RUNNING_JOBS"), "RUNNING_JOBS should be collected");
        var jobs = facts["RUNNING_JOBS"];
        Assert.Equal("jobs", jobs.Source);
        Assert.Equal(3, jobs.Value); // 3 running long

        /* #3653: the scenario's three long rows are IDENTICAL on percent_of_average (400) and on
           current_duration_seconds (10,800), so the name can only come from the final job_name tie-break —
           the ordinal-first of "Test Job 0/1/2". A collector that dropped that tie-break would pick
           whichever row the aggregate happened to see first, and this pin would flicker; the composed
           advice is frozen into the persisted finding, so a flickering pick rewrites findings. */
        Assert.Equal("Test Job 0", jobs.ObjectName);
    }

    /// <summary>
    /// #3653: the RUNNING_JOBS fact names the job furthest past its OWN history, chosen among the rows
    /// that were running long and by percent_of_average before duration. Three rows, planted so each
    /// ordering mistake picks a different name: the not-long row has the highest duration AND the
    /// highest percent (a FILTER dropped names it); the long row with the LONGER runtime has the lower
    /// percent (duration-first names it); the right answer is the long row at 400%. The counts and the
    /// window maxima keep their pre-#3653 per-row meaning over every running row — asserted so the
    /// change is provably the one column and not a quiet re-scoping of the figures beside it.
    /// </summary>
    [Fact]
    public async Task CollectFacts_RunningJobs_NamesTheJobFurthestPastItsOwnHistory_AmongTheLongRowsOnly()
    {
        var facts = await SeedAndCollectAsync(async s =>
        {
            await s.SeedTestServerAsync();
            await s.SeedRunningJobRowsAsync(
                ("Weekly CHECKDB", currentDurationSeconds: 9_000, isRunningLong: true, percentOfAverage: 250),
                ("Nightly Index Maintenance", currentDurationSeconds: 7_200, isRunningLong: true, percentOfAverage: 400),
                ("Long Steady ETL", currentDurationSeconds: 99_999, isRunningLong: false, percentOfAverage: 900));
        });

        var jobs = facts["RUNNING_JOBS"];
        Assert.Equal("Nightly Index Maintenance", jobs.ObjectName);

        Assert.Equal(2, jobs.Value);
        Assert.Equal(3, jobs.Metadata["running_count"]);
        Assert.Equal(2, jobs.Metadata["running_long_count"]);
        Assert.Equal(900, jobs.Metadata["max_percent_of_average"]);
        Assert.Equal(99_999, jobs.Metadata["max_duration_seconds"]);

        /* The name is a string in the string slot; Metadata stays doubles-only (the lane-7 #3542 lesson). */
        Assert.DoesNotContain(jobs.Metadata.Keys, k => k.Contains("name", StringComparison.OrdinalIgnoreCase));
    }

    /// <summary>
    /// #7883: running_jobs holds one row per running job per collection tick, so one Agent job that stays
    /// past its limit across five ticks wrote five rows. The counts are jobs, not rows (the advice reads
    /// "N Agent jobs" and the severity ramp saturates at three), so that one run must read as 1 in the
    /// fact's value, running_long_count and running_count.
    /// </summary>
    [Fact]
    public async Task CollectFacts_RunningJobs_OneLongJobAcrossManyTicks_CountsOnce()
    {
        var facts = await SeedAndCollectAsync(async s =>
        {
            await s.SeedTestServerAsync();
            await s.SeedRunningJobTicksAsync("Nightly Index Maintenance", "job-a", ticks: 5, isRunningLong: true);
        });

        var jobs = facts["RUNNING_JOBS"];
        Assert.Equal(1, jobs.Value);
        Assert.Equal(1, jobs.Metadata["running_long_count"]);
        Assert.Equal(1, jobs.Metadata["running_count"]);
        Assert.Equal("Nightly Index Maintenance", jobs.ObjectName);
    }

    /// <summary>
    /// #7883: two long jobs and one not-long job, each seen on several ticks, read as 2 long of 3 running.
    /// </summary>
    [Fact]
    public async Task CollectFacts_RunningJobs_TwoLongJobsAcrossManyTicks_CountTwo()
    {
        var facts = await SeedAndCollectAsync(async s =>
        {
            await s.SeedTestServerAsync();
            await s.SeedRunningJobTicksAsync("Nightly Index Maintenance", "job-a", ticks: 5, isRunningLong: true);
            await s.SeedRunningJobTicksAsync("Weekly CHECKDB", "job-b", ticks: 3, isRunningLong: true, percentOfAverage: 250);
            await s.SeedRunningJobTicksAsync("Log Backup", "job-c", ticks: 4, isRunningLong: false, percentOfAverage: 100);
        });

        var jobs = facts["RUNNING_JOBS"];
        Assert.Equal(2, jobs.Value);
        Assert.Equal(2, jobs.Metadata["running_long_count"]);
        Assert.Equal(3, jobs.Metadata["running_count"]);
    }

    /// <summary>
    /// #7883: the run key is the job id PLUS the run's start_time. The same job that finished and then ran
    /// again (same job_id, a later start_time) is two runs, each seen on several ticks, so running_count is 2
    /// and, with both runs long, so is running_long_count. Counting by job alone reads 1 and hides the second run.
    /// </summary>
    [Fact]
    public async Task CollectFacts_RunningJobs_SameJobRunsTwiceAcrossManyTicks_CountsTwoRuns()
    {
        var facts = await SeedAndCollectAsync(async s =>
        {
            await s.SeedTestServerAsync();
            // First run: three ticks that ended well before the second run began.
            await s.SeedRunningJobTicksAsync("Nightly Index Maintenance", "job-a", ticks: 3, isRunningLong: true,
                newestMinutesBeforePeriodEnd: 160);
            // Second run of the same job: a later start_time, five ticks up to the usual newest tick.
            await s.SeedRunningJobTicksAsync("Nightly Index Maintenance", "job-a", ticks: 5, isRunningLong: true);
        });

        var jobs = facts["RUNNING_JOBS"];
        Assert.Equal(2, jobs.Value);
        Assert.Equal(2, jobs.Metadata["running_long_count"]);
        Assert.Equal(2, jobs.Metadata["running_count"]);
    }

    [Fact]
    public async Task CollectFacts_SessionStats_ReturnsTotalConnections()
    {
        var facts = await SeedAndCollectAsync(s => s.SeedEverythingOnFireServerAsync());

        Assert.True(facts.ContainsKey("SESSION_STATS"), "SESSION_STATS should be collected");
        var sessions = facts["SESSION_STATS"];
        Assert.Equal("sessions", sessions.Source);
        Assert.Equal(260, sessions.Value); // 200 + 50 + 10
        Assert.Equal(3, sessions.Metadata["distinct_applications"]);
        Assert.Equal(200, sessions.Metadata["max_app_connections"]); // WebApp has most
    }

    [Fact]
    public async Task CollectFacts_TraceFlags_ReturnsFlagCount()
    {
        var facts = await SeedAndCollectAsync(s => s.SeedEverythingOnFireServerAsync());

        Assert.True(facts.ContainsKey("TRACE_FLAGS"), "TRACE_FLAGS should be collected");
        var tf = facts["TRACE_FLAGS"];
        Assert.Equal("config", tf.Source);
        Assert.Equal(3, tf.Value); // 1118, 3226, 2371
        Assert.Equal(1, tf.Metadata["TF_1118"]);
        Assert.Equal(1, tf.Metadata["TF_3226"]);
    }

    [Fact]
    public async Task CollectFacts_ServerProperties_ReturnsCpuCount()
    {
        var facts = await SeedAndCollectAsync(s => s.SeedEverythingOnFireServerAsync());

        Assert.True(facts.ContainsKey("SERVER_HARDWARE"), "SERVER_HARDWARE should be collected");
        var hw = facts["SERVER_HARDWARE"];
        Assert.Equal("config", hw.Source);
        Assert.Equal(16, hw.Value); // cpu_count
        Assert.Equal(65_536, hw.Metadata["physical_memory_mb"]);
    }

    [Fact]
    public async Task CollectFacts_DiskSpace_ReturnsMinFreePercent()
    {
        var facts = await SeedAndCollectAsync(s => s.SeedEverythingOnFireServerAsync());

        Assert.True(facts.ContainsKey("DISK_SPACE"), "DISK_SPACE should be collected");
        var disk = facts["DISK_SPACE"];
        Assert.Equal("disk", disk.Source);
        // C: = 35000/500000 = 7%, D: = 140000/2000000 = 7% → min = 7%
        Assert.InRange(disk.Value, 0.06, 0.08);
        Assert.Equal(2, disk.Metadata["volume_count"]);
    }

    [Fact]
    public async Task CollectFacts_CleanServer_CpuIsLow()
    {
        var facts = await SeedAndCollectAsync(s => s.SeedCleanServerAsync());

        Assert.True(facts.ContainsKey("CPU_SQL_PERCENT"));
        Assert.Equal(5, facts["CPU_SQL_PERCENT"].Value, precision: 0);
    }

    [Fact]
    public async Task CollectFacts_CleanServer_IoLatencyIsLow()
    {
        var facts = await SeedAndCollectAsync(s => s.SeedCleanServerAsync());

        Assert.True(facts.ContainsKey("IO_READ_LATENCY_MS"));
        // 500,000 stall / 500,000 reads = 1ms
        Assert.InRange(facts["IO_READ_LATENCY_MS"].Value, 0.8, 1.2);
    }

    [Fact]
    public async Task CollectFacts_CleanServer_DiskSpaceIsHealthy()
    {
        var facts = await SeedAndCollectAsync(s => s.SeedCleanServerAsync());

        Assert.True(facts.ContainsKey("DISK_SPACE"));
        // 900000/2000000 = 45%
        Assert.InRange(facts["DISK_SPACE"].Value, 0.40, 0.50);
    }

    [Fact]
    public async Task CollectFacts_MemoryStarved_HasCorroboratingContext()
    {
        var facts = await SeedAndCollectAsync(s => s.SeedMemoryStarvedServerAsync());

        // Memory-starved server should have corroborating evidence
        Assert.True(facts.ContainsKey("CPU_SQL_PERCENT"));
        Assert.True(facts.ContainsKey("IO_READ_LATENCY_MS"));
        Assert.True(facts.ContainsKey("MEMORY_CLERKS"));

        // CPU should be high (85%)
        Assert.True(facts["CPU_SQL_PERCENT"].Value > 80);
        // Read latency should be high (35ms)
        Assert.True(facts["IO_READ_LATENCY_MS"].Value > 30);
    }

    [Fact]
    public async Task CollectFacts_BadParallelism_HasHighDopQueries()
    {
        var facts = await SeedAndCollectAsync(s => s.SeedBadParallelismServerAsync());

        Assert.True(facts.ContainsKey("CPU_SQL_PERCENT"));
        Assert.True(facts.ContainsKey("QUERY_HIGH_DOP"));
        Assert.True(facts.ContainsKey("SERVER_HARDWARE"));

        Assert.Equal(90, facts["CPU_SQL_PERCENT"].Value, precision: 0);
        Assert.Equal(15, facts["QUERY_HIGH_DOP"].Value);
        Assert.Equal(32, facts["SERVER_HARDWARE"].Value); // 32 CPUs
    }

    [Fact]
    public async Task CollectFacts_ResourceSemaphoreCascade_HasGrantWaiters()
    {
        var facts = await SeedAndCollectAsync(s => s.SeedResourceSemaphoreCascadeServerAsync());

        Assert.True(facts.ContainsKey("MEMORY_GRANT_PENDING"));
        Assert.True(facts.ContainsKey("QUERY_SPILLS"));

        Assert.Equal(5, facts["MEMORY_GRANT_PENDING"].Value);
        Assert.True(facts["QUERY_SPILLS"].Value >= 1_500); // ~2000 spills
    }

    [Fact]
    public async Task CollectFacts_ReaderWriterBlocking_HasRcsiOffDatabases()
    {
        var facts = await SeedAndCollectAsync(s => s.SeedReaderWriterBlockingServerAsync());

        Assert.True(facts.ContainsKey("DB_CONFIG"), "DB_CONFIG should be collected");
        Assert.Equal(3, facts["DB_CONFIG"].Metadata["rcsi_off_count"]); // All 3 dbs have RCSI off
    }

    [Fact]
    public async Task CollectFacts_EverythingOnFire_AllNewCollectorsProduceFacts()
    {
        var facts = await SeedAndCollectAsync(s => s.SeedEverythingOnFireServerAsync());

        var output = TestContext.Current.TestOutputHelper!;
        output.WriteLine($"=== EVERYTHING ON FIRE: {facts.Count} total facts ===");

        var expectedKeys = new[]
        {
            "CPU_SQL_PERCENT", "IO_READ_LATENCY_MS", "IO_WRITE_LATENCY_MS",
            "TEMPDB_USAGE", "MEMORY_GRANT_PENDING", "QUERY_SPILLS", "QUERY_HIGH_DOP",
            "PERFMON_BATCH_REQ_SEC", "MEMORY_CLERKS", "DB_CONFIG",
            "PROCEDURE_STATS", "ACTIVE_QUERIES", "RUNNING_JOBS", "SESSION_STATS",
            "TRACE_FLAGS", "SERVER_HARDWARE", "DISK_SPACE"
        };

        foreach (var key in expectedKeys)
        {
            Assert.True(facts.ContainsKey(key), $"Missing expected fact: {key}");
            var f = facts[key];
            output.WriteLine($"  {key}: value={f.Value:F2} source={f.Source} metadata_keys={string.Join(",", f.Metadata.Keys)}");
        }
    }

    /* ── WS3: percent-autogrowth-on-large-files collector smoke test ── */

    // The Lite collector emits FILE_AUTOGROWTH_PERCENT ONLY for large (>= 10 GB) percent-growth
    // files in non-system databases. Small files, fixed-MB-growth files, and system databases
    // are excluded. This is the fact-emission smoke test that would have caught a dead fact.
    [Fact]
    public async Task CollectFacts_PercentAutogrowthOnLargeFiles_FiresForQualifyingFilesOnly()
    {
        var facts = await SeedAndCollectAsync(s => s.SeedPercentAutogrowthFilesAsync(
            ("AppDb",   "AppDb_log",  "LOG",  200000, true,  10),  // 200 GB %-growth  -> qualifies
            ("AppDb",   "AppDb_data", "ROWS",  60000, true,  10),  // 60 GB  %-growth  -> qualifies
            ("ReportDb", "Rep_data",  "ROWS",   5000, true,  25),  // 5 GB   %-growth  -> too small
            ("AppDb",   "AppDb_fix",  "ROWS",  50000, false, 0),   // 50 GB  fixed     -> excluded
            ("master",  "master",     "ROWS", 100000, true,  10))); // system DB       -> excluded

        Assert.True(facts.ContainsKey("FILE_AUTOGROWTH_PERCENT"),
            "FILE_AUTOGROWTH_PERCENT should be collected when a large percent-growth file exists");
        var fact = facts["FILE_AUTOGROWTH_PERCENT"];
        Assert.Equal("config", fact.Source);
        Assert.Equal(2, fact.Value);                              // the two qualifying AppDb files
        Assert.Equal(2, fact.Metadata["file_count"]);
        Assert.Equal(1, fact.Metadata["database_count"]);          // both qualifying files are in AppDb
    }

    // No qualifying file -> the fact is not emitted at all (collector returns before Add).
    [Fact]
    public async Task CollectFacts_PercentAutogrowthOnLargeFiles_AbsentWhenNoQualifyingFile()
    {
        var facts = await SeedAndCollectAsync(s => s.SeedPercentAutogrowthFilesAsync(
            ("AppDb", "AppDb_data", "ROWS", 5000, true,  10),   // too small
            ("AppDb", "AppDb_fix",  "ROWS", 80000, false, 0)));  // fixed growth

        Assert.False(facts.ContainsKey("FILE_AUTOGROWTH_PERCENT"),
            "FILE_AUTOGROWTH_PERCENT should not be emitted when no large percent-growth file exists");
    }

    /* ── Tier-2: plan-cache single-use bloat + ring-buffer memory-pressure collector round-trips ── */

    // The collector reads the LATEST plan_cache_stats snapshot and SUMs it into a PLAN_CACHE_BLOAT fact:
    // 6,000 single-use of 10,000 total = 60%, with the single-use size carried for the scorer's guard.
    [Fact]
    public async Task CollectFacts_PlanCacheBloat_EmitsPercentAndSizeMetadata()
    {
        var facts = await SeedAndCollectAsync(s => s.SeedPlanCacheStatsAsync(
            totalPlans: 10_000, singleUsePlans: 6_000, totalSizeMb: 1_300, singleUseSizeMb: 800));

        Assert.True(facts.ContainsKey("PLAN_CACHE_BLOAT"), "PLAN_CACHE_BLOAT should be collected");
        var bloat = facts["PLAN_CACHE_BLOAT"];
        Assert.Equal("memory", bloat.Source);
        Assert.Equal(60, bloat.Value, precision: 0);              // 6000 * 100 / 10000
        Assert.Equal(6_000, bloat.Metadata["single_use_plans"]);
        Assert.Equal(10_000, bloat.Metadata["total_plans"]);
        Assert.Equal(800, bloat.Metadata["single_use_size_mb"]);
        Assert.Equal(1_300, bloat.Metadata["total_size_mb"]);
    }

    // #7445: 1,000 compiled plans (100 single use, 150 MB) beside 4,000 single-use parse trees (40 MB). The card
    // used to sum every cache type: 4,100 of 5,000 = 82% on 190 MB scored a full-severity PLAN_CACHE_BLOAT card
    // while the badge, which leaves parse trees out, read NORMAL. Both now read the compiled plans only.
    [Fact]
    public async Task CollectFacts_PlanCacheBloat_ParseTreesDoNotMakeTheCardDisagreeWithTheBadge()
    {
        var facts = await SeedAndCollectAsync(async s =>
        {
            await s.SeedPlanCacheStatsAsync(totalPlans: 1_000, singleUsePlans: 100, totalSizeMb: 500, singleUseSizeMb: 150,
                cacheObjType: "Compiled Plan", objType: "Adhoc");
            await s.SeedPlanCacheStatsAsync(totalPlans: 4_000, singleUsePlans: 4_000, totalSizeMb: 40, singleUseSizeMb: 40,
                cacheObjType: "Parse Tree", objType: "View");
        });

        var bloat = facts["PLAN_CACHE_BLOAT"];
        Assert.Equal(10, bloat.Value, precision: 6);               // 100 * 100 / 1000, not 4100 * 100 / 5000
        Assert.Equal(1_000, bloat.Metadata["total_plans"]);
        Assert.Equal(100, bloat.Metadata["single_use_plans"]);
        Assert.Equal(150, bloat.Metadata["single_use_size_mb"]);
        Assert.Equal(540, bloat.Metadata["total_size_mb"]);        // the whole cache's size is unchanged

        new FactScorer().ScoreAll(facts.Values.ToList());
        Assert.Equal(0.0, bloat.Severity, precision: 4);           // the card stays quiet

        var summary = await new LocalDataService(_duckDb).GetPlanCacheSummaryAsync(TestDataSeeder.TestServerId, hoursBack: 72);
        Assert.Equal("NORMAL", LocalDataService.ClassifyPlanCacheBloat(summary).Level);   // and the badge agrees
    }

    // No plan_cache_stats snapshot -> the fact is not emitted (collector returns before Add).
    [Fact]
    public async Task CollectFacts_PlanCacheBloat_AbsentWhenNoSnapshot()
    {
        var facts = await SeedAndCollectAsync(s => s.SeedCleanServerAsync());

        Assert.False(facts.ContainsKey("PLAN_CACHE_BLOAT"),
            "PLAN_CACHE_BLOAT should not be emitted when no plan_cache_stats snapshot exists");
    }

    // A genuine HIGH pressure event (indicator 3) is classified: Value = the max indicator, with the
    // MEDIUM+ event count carried for the card.
    [Fact]
    public async Task CollectFacts_MemoryPressureEvents_EmitsMaxIndicator()
    {
        var facts = await SeedAndCollectAsync(s => s.SeedMemoryPressureEventsAsync(
            ("RESOURCE_MEMPHYSICAL_STEADY", 0, 0), // steady — ignored by the MEDIUM+ gate
            ("RESOURCE_MEMPHYSICAL_LOW", 3, 1)));   // real pressure — process indicator 3

        Assert.True(facts.ContainsKey("MEMORY_PRESSURE_EVENTS"), "MEMORY_PRESSURE_EVENTS should be collected");
        var mp = facts["MEMORY_PRESSURE_EVENTS"];
        Assert.Equal("memory", mp.Source);
        Assert.Equal(3, mp.Value);                                // max(process=3, system=1)
        Assert.Equal(3, mp.Metadata["max_process_indicator"]);
        Assert.Equal(1, mp.Metadata["max_system_indicator"]);
        Assert.Equal(1, mp.Metadata["event_count"]);              // only the indicator-3 row is MEDIUM+
    }

    // A steady ring buffer (indicators 0-1) is the healthy norm — the collector gates it out entirely.
    [Fact]
    public async Task CollectFacts_MemoryPressureEvents_AbsentWhenOnlySteady()
    {
        var facts = await SeedAndCollectAsync(s => s.SeedMemoryPressureEventsAsync(
            ("RESOURCE_MEMPHYSICAL_STEADY", 0, 0),
            ("RESOURCE_MEMPHYSICAL_HIGH", 1, 1)));  // indicator 1 — below the MEDIUM (>= 2) floor

        Assert.False(facts.ContainsKey("MEMORY_PRESSURE_EVENTS"),
            "MEMORY_PRESSURE_EVENTS should not be emitted when no MEDIUM+ indicator is present");
    }
}
