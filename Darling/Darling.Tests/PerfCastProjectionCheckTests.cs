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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;
using Xunit;

namespace Darling.Tests;

/// <summary>#10531: the rules that check a saved PerfCast projection, with no store: the tolerance, the outcome, the guardrail, the decision
/// a projection's detail carries, and the config setting.</summary>
public sealed class PerfCastProjectionCheckRulesTests
{
    private static PerfCastDecision Decision(bool crosses) =>
        new("cpu_p95", 80, crosses, new DateTime(2026, 12, 1, 0, 0, 0, DateTimeKind.Utc), "Tuesday", null);

    [Fact]
    public void AnActualOneAndAHalfPointsOutsideTheInnerBand_IsNotAMissAtTwo_AndIsAMissAtOne()
    {
        Assert.False(PerfCastProjectionCheckRules.IsMiss(71.5, 55, 70, 2));
        Assert.False(PerfCastProjectionCheckRules.IsMiss(53.5, 55, 70, 2));
        Assert.True(PerfCastProjectionCheckRules.IsMiss(71.5, 55, 70, 1));
        Assert.True(PerfCastProjectionCheckRules.IsMiss(53.5, 55, 70, 1));
        Assert.False(PerfCastProjectionCheckRules.IsMiss(70, 55, 70, 0));
    }

    [Fact]
    public void APeriodWithEveryBandColumnAtItsPoint_HasNoBand_AndOneColumnOffItDoes()
    {
        Assert.False(PerfCastProjectionCheckRules.HasBand(50, 50, 50, 50, 50));
        Assert.True(PerfCastProjectionCheckRules.HasBand(50, 45, 55, 35, 65));
        Assert.True(PerfCastProjectionCheckRules.HasBand(50, 50, 50, 50, 50.5));
    }

    [Fact]
    public void TheTolerance_IsReadFromThePerfCastBlock_AndOutOfRangeIsAProblem()
    {
        Assert.Equal(PerfCastProjectionCheckRules.DefaultToleranceCpuPoints, DarlingConfig.Parse("{}").PerfCast.GuardrailToleranceCpuPoints);
        Assert.Equal(1.0, DarlingConfig.Parse("{\"perfCast\":{\"guardrailToleranceCpuPoints\":1}}").PerfCast.GuardrailToleranceCpuPoints);
        Assert.Equal(PerfCastProjectionCheckRules.DefaultToleranceCpuPoints, DarlingConfig.Parse("{\"perfCast\":null}").PerfCast.GuardrailToleranceCpuPoints);
        Assert.Empty(PerfCastConfig.Validate(new PerfCastConfig { GuardrailToleranceCpuPoints = 0 }));
        Assert.Contains("perfCast.guardrailToleranceCpuPoints", Assert.Single(PerfCastConfig.Validate(new PerfCastConfig { GuardrailToleranceCpuPoints = 101 })), StringComparison.Ordinal);
        Assert.Single(PerfCastConfig.Validate(new PerfCastConfig { GuardrailToleranceCpuPoints = -1 }));
        Assert.Single(PerfCastConfig.Validate(new PerfCastConfig { GuardrailToleranceCpuPoints = double.NaN }));
    }

    [Fact]
    public void TheSavedBox_ScalesAnHoursPercentByItsCpuCountOverTheSavedCount()
    {
        Assert.Equal(50.0, PerfCastProjectionCheckRules.ToSavedBox(25, 16, 8));
        Assert.Equal(25.0, PerfCastProjectionCheckRules.ToSavedBox(25, null, 8));
        Assert.Equal(25.0, PerfCastProjectionCheckRules.ToSavedBox(25, 16, null));
    }

    [Fact]
    public void TheOutcome_CrossesRight_CrossesWrong_NoCrossRight_AndNotScoredUnderNinetyPercent()
    {
        Assert.True(PerfCastProjectionCheckRules.Outcome(Decision(crosses: true), 10, [50, 60, 80, 55, 50, 50, 50, 50, 50, 50]).CalledRight);
        Assert.False(PerfCastProjectionCheckRules.Outcome(Decision(crosses: true), 10, [50, 60, 79.9, 55, 50, 50, 50, 50, 50, 50]).CalledRight);
        Assert.True(PerfCastProjectionCheckRules.Outcome(Decision(crosses: false), 10, [50, 60, 79.9, 55, 50, 50, 50, 50, 50, 50]).CalledRight);
        Assert.False(PerfCastProjectionCheckRules.Outcome(Decision(crosses: false), 10, [50, 60, 80, 55, 50, 50, 50, 50, 50, 50]).CalledRight);

        /* 9 of 10 hours measured is 90%, scored. 8 of 10 is under it, not scored, even with a crossing among them. */
        Assert.True(PerfCastProjectionCheckRules.Outcome(Decision(crosses: true), 10, [50, 60, 80, 55, 50, 50, 50, 50, 50]).CalledRight);
        var under = PerfCastProjectionCheckRules.Outcome(Decision(crosses: true), 10, [50, 60, 80, 55, 50, 50, 50, 50]);
        Assert.Null(under.CalledRight);
        Assert.Equal(8, under.MeasuredHours);
        Assert.Null(PerfCastProjectionCheckRules.Outcome(Decision(crosses: true), 0, []).CalledRight);
    }

    /* A missing hour is not proof of no crossing (#10531). Of a 24-hour window, 23 low hours and 1 never measured score neither polarity, since
       the missing hour may have held the peak. 24 measured low hours score both: a "does not cross" right and a "crosses" wrong. A measured
       crossing among 23 hours is a crossing either way. */
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TwentyThreeLowHoursAndOneMissing_AreNotScored_AndTwentyFourLowHoursAre(bool crosses)
    {
        var low = Enumerable.Repeat(50.0, 23).ToList();
        var missingOne = PerfCastProjectionCheckRules.Outcome(Decision(crosses), 24, low);
        Assert.Null(missingOne.CalledRight);
        Assert.Equal((23, 24), (missingOne.MeasuredHours, missingOne.WindowHours));

        var all = PerfCastProjectionCheckRules.Outcome(Decision(crosses), 24, low.Append(50.0).ToList());
        Assert.Equal(!crosses, all.CalledRight);

        var crossedWithOneMissing = PerfCastProjectionCheckRules.Outcome(Decision(crosses), 24, low.Take(22).Append(85.0).ToList());
        Assert.Equal(crosses, crossedWithOneMissing.CalledRight);
    }

    [Fact]
    public void BandMeasured_IsFalseOnlyForAnExplicitFalse_AndCanMissKeepsTheThreeCasesApart()
    {
        Assert.True(PerfCastProjectionCheckRules.BandMeasured("{}"));
        Assert.True(PerfCastProjectionCheckRules.BandMeasured("{\"band_measured\": true}"));
        Assert.True(PerfCastProjectionCheckRules.BandMeasured(null));
        Assert.False(PerfCastProjectionCheckRules.BandMeasured("{\"band_measured\": false}"));

        Assert.True(PerfCastProjectionCheckRules.CanMiss("cpu_p95", bandMeasured: true, hasBand: false));
        Assert.False(PerfCastProjectionCheckRules.CanMiss("cpu_p95", bandMeasured: false, hasBand: true));
        Assert.False(PerfCastProjectionCheckRules.CanMiss("cpu_mean", bandMeasured: true, hasBand: true));
        Assert.True(PerfCastProjectionCheckRules.CanMiss("storage_used_mb:db:1", bandMeasured: true, hasBand: true));
        Assert.False(PerfCastProjectionCheckRules.CanMiss("storage_used_mb:db:1", bandMeasured: true, hasBand: false));
    }

    /* Newest first, M a miss and h a hit. Only the newest 6 count, so an older hit or miss changes nothing. */
    [Theory]
    [InlineData("MMMMMM", true, 6, 6, "The last 6 checked CPU hours all missed their saved projection's 80% band by more than 2 points, so this projection is low confidence.")]
    [InlineData("MMMMMMh", true, 6, 6, "The last 6 checked CPU hours all missed")]
    [InlineData("hMMMMMM", false, 5, 6, "5 of the last 6 checked CPU hours missed their saved projection's 80% band by more than 2 points. The guardrail trips when all 6 miss.")]
    [InlineData("MMhMMM", false, 5, 6, "5 of the last 6 checked CPU hours missed")]
    [InlineData("MMMMMhM", false, 5, 6, "5 of the last 6 checked CPU hours missed")]
    [InlineData("MMMMM", false, 5, 5, "5 CPU hours have been checked against this server's saved projections, under the 6 the guardrail reads, so it is not tripped.")]
    public void TheGuardrail_TripsOnlyWhenAllOfTheLastSixChecksMissed(string newestFirst, bool tripped, int missed, int checks, string sentence)
    {
        var result = PerfCastGuardrail.Evaluate(newestFirst.Select(c => c == 'M').ToList(), 2);
        Assert.Equal((tripped, missed, checks), (result.Tripped, result.Missed, result.Checks));
        Assert.StartsWith(sentence, result.Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void ATrippedGuardrail_NamesThe95PercentBand_OnlyWhenTheBandWasMeasured_InTheSentenceAndTheToolsNode()
    {
        /* #10653: thin history measures no band, so a trip then says no band is shown, never that the band is the 95% band. */
        var tripped = PerfCastGuardrail.Evaluate([true, true, true, true, true, true], 2);
        Assert.True(tripped.Tripped);
        Assert.DoesNotContain("95%", tripped.Sentence, StringComparison.Ordinal);

        var measured = PerfCastGuardrail.SentenceFor(tripped, bandMeasured: true);
        Assert.Equal(tripped.Sentence + " Its CPU band is the 95% band.", measured);
        var unmeasured = PerfCastGuardrail.SentenceFor(tripped, bandMeasured: false);
        Assert.StartsWith(tripped.Sentence, unmeasured, StringComparison.Ordinal);
        Assert.DoesNotContain("95%", unmeasured, StringComparison.Ordinal);
        Assert.Contains("no CPU band", unmeasured, StringComparison.Ordinal);

        /* get_headroom_projection's guardrail object says the same. */
        using var node = JsonDocument.Parse(JsonSerializer.Serialize(DarlingMcpPerfCastGuardrail.Node(tripped, bandMeasured: false)));
        Assert.Equal(unmeasured, node.RootElement.GetProperty("sentence").GetString());
        Assert.Equal("none (band_measured is false)", node.RootElement.GetProperty("band_shown").GetString());
        using var bandNode = JsonDocument.Parse(JsonSerializer.Serialize(DarlingMcpPerfCastGuardrail.Node(tripped, bandMeasured: true)));
        Assert.Equal(measured, bandNode.RootElement.GetProperty("sentence").GetString());
        Assert.Equal("95% only (lower_95, upper_95)", bandNode.RootElement.GetProperty("band_shown").GetString());

        /* A guardrail that did not trip keeps its own sentence. */
        var clear = PerfCastGuardrail.Evaluate([false, false, false, false, false, false], 2);
        Assert.Equal(clear.Sentence, PerfCastGuardrail.SentenceFor(clear, bandMeasured: false));
        Assert.Equal("80% and 95%", PerfCastGuardrail.BandShown(clear, bandMeasured: true));
        Assert.Equal("none (band_measured is false)", PerfCastGuardrail.BandShown(clear, bandMeasured: false));
    }

    [Fact]
    public void AProjectionWithNoDecision_OrAWhatIf_HasNoDecision()
    {
        const string decision = "\"decision\":{\"metric\":\"cpu_p95\",\"limit\":80,\"crosses\":true,\"by_utc\":\"2026-12-01T00:00:00Z\",\"weekday\":\"Tuesday\",\"sentence\":\"s\"}";
        var read = PerfCastDecision.FromDetail("{" + decision + "}");
        Assert.NotNull(read);
        Assert.Equal(new DateTime(2026, 12, 1, 0, 0, 0, DateTimeKind.Utc), read.ByUtc);
        Assert.Equal(DateTimeKind.Utc, read.ByUtc.Kind);
        Assert.Null(PerfCastDecision.FromDetail("{\"what_if\":true," + decision + "}"));
        Assert.Null(PerfCastDecision.FromDetail("{\"decision\":null,\"what_if\":true}"));
        Assert.Null(PerfCastDecision.FromDetail("{}"));
        Assert.Null(PerfCastDecision.FromDetail("{\"decision\":{\"metric\":\"cpu_p95\",\"crosses\":true,\"by_utc\":\"2026-12-01T00:00:00Z\"}}"));
    }

    [Fact]
    public void AStorageKey_CarriesTheEscapedDatabaseAndTheFileId_AndParsesBack()
    {
        var key = PerfCastSavedMetricKeys.StorageUsedMb("Sales Db:1", 3);
        Assert.Equal("storage_used_mb:Sales%20Db%3A1:3", key);
        Assert.True(PerfCastSavedMetricKeys.TryParseStorageUsedMb(key, out var database, out var fileId));
        Assert.Equal("Sales Db:1", database);
        Assert.Equal(3, fileId);
        Assert.False(PerfCastSavedMetricKeys.IsCpu(key));
        Assert.True(PerfCastSavedMetricKeys.IsCpu("cpu_mean"));
    }
}

/// <summary>
/// #10531: the hourly check pass and its reads over a real store. Each test mints its own scratch database through
/// <see cref="ScratchPostgres"/>, saves projections through <see cref="PerfCastSavedProjectionStore.SaveAsync"/> and runs
/// <see cref="PerfCastProjectionCheckStore.RunPassAsync"/> with a stated now, never the wall clock.
/// </summary>
[Collection("live-postgres")]
public sealed class PerfCastProjectionCheckLiveTests
{
    private const string Server = "darling-perfcast-checks";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(Server);

    /// <summary>The save instant. Its hours are S, S+1h, and on.</summary>
    private static readonly DateTime S = new(2026, 11, 20, 0, 0, 0, DateTimeKind.Utc);

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static async Task WithStoreAsync(Func<NpgsqlConnection, CancellationToken, Task> seed, Func<NpgsqlDataSource, CancellationToken, Task> body)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the PerfCast projection check live tests (they mint their own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await using (var probe = new NpgsqlCommand("SELECT to_regclass('collect." + TimescaleSupport.PerfmonIntervalBaselineView + "') IS NULL", connection))
            {
                if (await probe.ExecuteScalarAsync(ct) is true)
                {
                    await DarlingMcpTestData.ExecAsync(connection, ct, TimescaleSupport.CreateBaselineFallbackViewSql(TimescaleSupport.PerfmonIntervalBaselineView, TimescaleSupport.CreatePerfmonIntervalBaselineSql));
                }
            }

            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, Server, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO config.config_monitored_servers (server_id, name, host) VALUES ($1, $2, 'h1')", ServerId, Server);
            await seed(connection, ct);
        }

        var bodySucceeded = false;
        try
        {
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            await body(postgres, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>Minute CPU rows over [<paramref name="from"/>, <paramref name="to"/>), one per minute at <paramref name="percent"/>.</summary>
    private static Task MinutesAsync(NpgsqlConnection c, CancellationToken ct, DateTime from, DateTime to, int percent) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
SELECT (extract(epoch FROM t)::bigint / 60) * 1000 + ($1::bigint % 1000 + 1000) % 1000, t, $1, $2, t, $5, 0
FROM generate_series($3::timestamp, $4::timestamp - interval '1 minute', interval '1 minute') AS t",
            ServerId, Server, DarlingMcpTestData.Naive(from), DarlingMcpTestData.Naive(to), percent);

    /// <summary>A CPU count row every hour over [<paramref name="from"/>, <paramref name="to"/>).</summary>
    private static Task CountsAsync(NpgsqlConnection c, CancellationToken ct, DateTime from, DateTime to, int cpuCount) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.cpu_scheduler_stats
    (collection_id, collection_time, server_id, server_name, max_workers_count, scheduler_count, cpu_count,
     total_runnable_tasks_count, total_work_queue_count, total_current_workers_count, avg_runnable_tasks_count, runnable_percent)
SELECT extract(epoch FROM t)::bigint * 10, t, $1, $2, 960, $5, $5, 0, 0, 20, 0, 0
FROM generate_series($3::timestamp, $4::timestamp - interval '1 hour', interval '1 hour') AS t",
            ServerId, Server, DarlingMcpTestData.Naive(from), DarlingMcpTestData.Naive(to), cpuCount);

    private static int s_sizeId = 7000;

    /// <summary>One size row for one ROWS file at <paramref name="at"/>.</summary>
    private static Task SizeAsync(NpgsqlConnection c, CancellationToken ct, string database, int fileId, DateTime at, decimal usedMb) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.database_size_stats
    (collection_id, collection_time, server_id, server_name, database_name, file_id, file_name, file_type_desc,
     used_size_mb, total_size_mb, max_size_mb, volume_mount_point, volume_free_mb, auto_growth_mb)
VALUES ($1, $2, $3, $4, $5, $6, $5 || '_' || $6::text, 'ROWS', $7, $7 + 100, -1, 'D:\', 100000, 64)",
            (long)Interlocked.Increment(ref s_sizeId), DarlingMcpTestData.Naive(at), ServerId, Server, database, fileId, usedMb);

    private static string DecisionDetail(bool crosses, DateTime byUtc, double limit = 80, bool whatIf = false, bool? bandMeasured = null) =>
        "{\"cpu_count_changes\": [], " + (whatIf ? "\"what_if\": true, " : "") +
        (bandMeasured is { } measured ? "\"band_measured\": " + (measured ? "true" : "false") + ", " : "") +
        "\"decision\": {\"metric\": \"cpu_p95\", \"limit\": " + limit.ToString(CultureInfo.InvariantCulture) + ", \"crosses\": " + (crosses ? "true" : "false") +
        ", \"by_utc\": \"" + byUtc.ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture) + "\", \"weekday\": \"Friday\", \"sentence\": \"test decision\"}}";

    /// <summary>A projection saved at <see cref="S"/> (or <paramref name="savedAt"/>) for an 8-CPU box, with the given hours.</summary>
    private static Task<long> SaveAsync(NpgsqlDataSource postgres, CancellationToken ct, string detail, IEnumerable<PerfCastProjectionHour> hours, DateTime? savedAt = null) =>
        PerfCastSavedProjectionStore.SaveAsync(
            postgres, ServerId, savedAt ?? S, "mcp:test",
            new PerfCastProjectionInputs("hour_of_week_median", 28, 28, "keep_both", 1, 8, 65536, Detail: detail),
            hours.ToList(), [], [], 30, ct);

    private static IEnumerable<PerfCastProjectionHour> CpuHours(int count, double low = 45, double high = 55) =>
        Enumerable.Range(0, count).Select(i => new PerfCastProjectionHour("cpu_p95", S.AddHours(i), (low + high) / 2, low, high, low - 10, high + 10));

    private static Task<PerfCastCheckPassResult> PassAsync(NpgsqlDataSource postgres, DateTime now, CancellationToken ct, double tolerance = 2,
        Func<long, CancellationToken, Task>? afterProjection = null, TimeProvider? clock = null) =>
        PerfCastProjectionCheckStore.RunPassAsync(postgres, now, tolerance, TimeSpan.FromSeconds(60), clock ?? TimeProvider.System, NullLogger.Instance, ct, afterProjection);

    private static async Task<List<(string Metric, DateTime Period, double Actual, bool Missed)>> ChecksAsync(NpgsqlDataSource postgres, long projectionId, CancellationToken ct) =>
        (await PerfCastProjectionCheckStore.ReadChecksAsync(postgres, projectionId, 2, 30, ct)).Select(c => (c.Metric, c.PeriodStart, c.Actual, c.Missed)).ToList();

    private static async Task<(bool? CalledRight, DateTime? At)> OutcomeAsync(NpgsqlDataSource postgres, long projectionId, CancellationToken ct)
    {
        var facts = (await PerfCastProjectionCheckStore.ReadFactsAsync(postgres, [projectionId], 2, 30, ct))[projectionId];
        return (facts.OutcomeCalledRight, facts.OutcomeAt);
    }

    /// <summary>A clock a test moves by hand, so the pass's deadline is reached on a step, never on time.</summary>
    private sealed class HandClock : TimeProvider
    {
        private long _ticks;

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override long GetTimestamp() => Interlocked.Read(ref _ticks);

        public void Advance(TimeSpan by) => Interlocked.Add(ref _ticks, by.Ticks);
    }

    /* The box doubles from 8 to 16 CPUs after the save and does the same work: 25% of 16 CPUs is the 50% of 8 the projection said. In the
       saved box every hour lands inside its band, so nothing misses. */
    [Fact]
    public async Task AServerWhoseCpuCountDoublesAfterTheSave_WithTheSameWork_HasNoMisses()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, S, S.AddHours(6), 25);
            await CountsAsync(c, ct, S.AddHours(-2), S.AddHours(6), 16);
        }, async (postgres, ct) =>
        {
            var id = await SaveAsync(postgres, ct, DecisionDetail(crosses: false, S.AddDays(20)), CpuHours(6));
            var pass = await PassAsync(postgres, S.AddHours(8), ct);
            Assert.Equal(6, pass.Checked);
            Assert.Equal(0, pass.Failed);
            var checks = await ChecksAsync(postgres, id, ct);
            Assert.Equal(6, checks.Count);
            Assert.All(checks, k => Assert.Equal(50.0, k.Actual, 6));
            Assert.All(checks, k => Assert.False(k.Missed));
            Assert.Equal(0, pass.Missed);
        });
    }

    /* The box runs at 25% for 6 hours against a projection of 50%. The banded cpu_p95 hours (80% band 45 to 55) miss by 18 points past the
       tolerance. The cpu_mean hours, saved with every band column at the point, and the cpu_p95 hours of a second projection saved without a
       band, are checked with their actual and never missed, so checks_missed counts only the banded cpu_p95 hours (#10531). */
    [Fact]
    public async Task AnUnbandedHourOffItsPoint_IsCheckedAndNotAMiss_AndABandedHourOutsideItsBandStillIs()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, S, S.AddHours(6), 25);
            await CountsAsync(c, ct, S.AddHours(-2), S.AddHours(6), 8);
        }, async (postgres, ct) =>
        {
            var unbandedMean = Enumerable.Range(0, 6).Select(i => new PerfCastProjectionHour("cpu_mean", S.AddHours(i), 50, 50, 50, 50, 50));
            var banded = await SaveAsync(postgres, ct, DecisionDetail(crosses: false, S.AddDays(20)), CpuHours(6).Concat(unbandedMean));
            var unbanded = await SaveAsync(postgres, ct, DecisionDetail(crosses: false, S.AddDays(20), bandMeasured: false), CpuHours(6, low: 50, high: 50)
                .Select(h => h with { OuterLow = 50, OuterHigh = 50 }));
            var pass = await PassAsync(postgres, S.AddHours(8), ct);
            Assert.Equal(18, pass.Checked);
            Assert.Equal(0, pass.Failed);
            Assert.Equal(6, pass.Missed);

            var checks = await ChecksAsync(postgres, banded, ct);
            Assert.Equal(12, checks.Count);
            Assert.All(checks, k => Assert.Equal(25.0, k.Actual, 6));
            Assert.All(checks.Where(k => k.Metric == "cpu_p95"), k => Assert.True(k.Missed));
            Assert.All(checks.Where(k => k.Metric == "cpu_mean"), k => Assert.False(k.Missed));
            Assert.Equal(6, checks.Count(k => k.Metric == "cpu_mean"));
            var unbandedChecks = await ChecksAsync(postgres, unbanded, ct);
            Assert.Equal(6, unbandedChecks.Count);
            Assert.All(unbandedChecks, k => Assert.False(k.Missed));

            var facts = await PerfCastProjectionCheckStore.ReadFactsAsync(postgres, [banded, unbanded], 2, 30, ct);
            Assert.Equal((12, 6), (facts[banded].ChecksTotal, facts[banded].ChecksMissed));
            Assert.Equal((6, 0), (facts[unbanded].ChecksTotal, facts[unbanded].ChecksMissed));
            Assert.Equal(0.0, facts[banded].InnerCoverage);
            Assert.Null(facts[unbanded].InnerCoverage);
        });
    }

    /* A cpu_p95 band measured at zero width (inner and outer at the point, as a steady server's is) is a band (#10531). At 50%, a measured
       projection with 3 hours banded 45 to 55 (inside) and 3 zero-width hours at 60 misses the 3 at 60 by more than the tolerance and covers
       0.5. The same zero-width hours on a projection saved with band_measured false never miss and give no inner coverage. */
    [Fact]
    public async Task AMeasuredZeroWidthBand_CanMissAndCountsInInnerCoverage_AndAnUnmeasuredOneDoesNeither()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, S, S.AddHours(6), 50);
            await CountsAsync(c, ct, S.AddHours(-2), S.AddHours(6), 8);
        }, async (postgres, ct) =>
        {
            var zeroWidthAt60 = Enumerable.Range(3, 3).Select(i => new PerfCastProjectionHour("cpu_p95", S.AddHours(i), 60, 60, 60, 60, 60)).ToList();
            var measured = await SaveAsync(postgres, ct, DecisionDetail(crosses: false, S.AddDays(20), bandMeasured: true), CpuHours(3).Concat(zeroWidthAt60));
            var unmeasured = await SaveAsync(postgres, ct, DecisionDetail(crosses: false, S.AddDays(20), bandMeasured: false), zeroWidthAt60);
            var pass = await PassAsync(postgres, S.AddHours(8), ct);
            Assert.Equal(9, pass.Checked);
            Assert.Equal(3, pass.Missed);
            var facts = await PerfCastProjectionCheckStore.ReadFactsAsync(postgres, [measured, unmeasured], 2, 30, ct);
            Assert.Equal((6, 3), (facts[measured].ChecksTotal, facts[measured].ChecksMissed));
            Assert.Equal(0.5, facts[measured].InnerCoverage);
            Assert.Equal((3, 0), (facts[unmeasured].ChecksTotal, facts[unmeasured].ChecksMissed));
            Assert.Null(facts[unmeasured].InnerCoverage);
            Assert.Equal(3, (await ChecksAsync(postgres, measured, ct)).Count(k => k.Missed));
            Assert.All(await ChecksAsync(postgres, unmeasured, ct), k => Assert.False(k.Missed));
        });
    }

    /* The minutes of an hour land in one ring-buffer collection 75 minutes after the hour starts, after it ended. The pass reads up to its own
       now, so the hour is checked with its full value, not skipped for the rows collected after its end (#10531). */
    [Fact]
    public async Task AnHourWhoseMinutesAreCollectedAfterItEnds_IsCheckedWithItsFullValue()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sample_time_utc, sqlserver_cpu_utilization, other_process_cpu_utilization)
SELECT (extract(epoch FROM t)::bigint / 60) * 1000 + ($1::bigint % 1000 + 1000) % 1000, $5::timestamp, $1, $2, t, t, 50, 0
FROM generate_series($3::timestamp, $4::timestamp - interval '1 minute', interval '1 minute') AS t",
                ServerId, Server, DarlingMcpTestData.Naive(S), DarlingMcpTestData.Naive(S.AddHours(1)), DarlingMcpTestData.Naive(S.AddMinutes(75)));
            await CountsAsync(c, ct, S.AddHours(-2), S.AddHours(2), 8);
        }, async (postgres, ct) =>
        {
            var id = await SaveAsync(postgres, ct, DecisionDetail(crosses: false, S.AddDays(20)), CpuHours(1));
            var pass = await PassAsync(postgres, S.AddHours(3), ct);
            Assert.Equal(1, pass.Checked);
            var check = Assert.Single(await ChecksAsync(postgres, id, ct));
            Assert.Equal(50.0, check.Actual, 6);
        });
    }

    /* The outcome window runs through the hour a "crosses" decision names (#10531): by_utc there is the first projected hour at or over the
       limit, so a crossing in exactly that hour is called right and one an hour later is not. A "does not cross" decision's by_utc is the
       lookahead's end, and its window ends there: a crossing in a saved hour at by_utc is past the window and the call stays right. */
    [Theory]
    [InlineData(true, 3, 3, 6, true)]
    [InlineData(true, 3, 4, 6, false)]
    [InlineData(false, 6, 6, 7, true)]
    public async Task TheOutcomeWindow_HoldsTheHourACrossingNames_AndEndsAtTheLookaheadsEndOtherwise(
        bool crosses, int byHour, int hotHour, int savedHours, bool calledRight)
    {
        await WithStoreAsync(async (c, ct) =>
        {
            for (var i = 0; i <= savedHours; i++)
            {
                await MinutesAsync(c, ct, S.AddHours(i), S.AddHours(i + 1), i == hotHour ? 85 : 50);
            }

            await CountsAsync(c, ct, S.AddHours(-2), S.AddHours(savedHours + 1), 8);
        }, async (postgres, ct) =>
        {
            var id = await SaveAsync(postgres, ct, DecisionDetail(crosses, S.AddHours(byHour)), CpuHours(savedHours, 40, 90));
            var pass = await PassAsync(postgres, S.AddHours(savedHours + 3), ct);
            Assert.Equal(savedHours, pass.Checked);
            Assert.Equal(1, pass.Outcomes);
            Assert.Equal(((bool?)calledRight, (DateTime?)S.AddHours(savedHours + 3)), await OutcomeAsync(postgres, id, ct));
        });
    }

    /* A decision object the rules cannot read (a field missing) is a what-if in the list and in the success count alike, never counted as not
       decided yet (#10531). */
    [Fact]
    public async Task AnUnreadableDecision_IsAWhatIfInTheListAndInTheSuccessCount()
    {
        await WithStoreAsync(static (_, _) => Task.CompletedTask, async (postgres, ct) =>
        {
            var unreadable = await SaveAsync(postgres, ct, "{\"cpu_count_changes\": [], \"decision\": {\"metric\": \"cpu_p95\"}}", CpuHours(1));
            var pending = await SaveAsync(postgres, ct, DecisionDetail(crosses: false, S.AddDays(40)), CpuHours(1));
            Assert.Equal(new PerfCastSuccessCounts(2, 0, 0, 0, 1), await PerfCastProjectionCheckStore.ReadSuccessAsync(postgres, ServerId, 30, ct));

            var page = JsonDocument.Parse(await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(postgres, Server, null, S.AddDays(1), ct)).RootElement;
            var success = page.GetProperty("success");
            Assert.Equal(1, success.GetProperty("what_ifs").GetInt32());
            Assert.Equal(1, success.GetProperty("not_decided_yet").GetInt32());
            var byId = page.GetProperty("projections").EnumerateArray().ToDictionary(p => p.GetProperty("projection_id").GetInt64());
            Assert.True(byId[unreadable].GetProperty("what_if").GetBoolean());
            Assert.False(byId[pending].GetProperty("what_if").GetBoolean());
        });
    }

    /* At S+4h the first hour has settled and the second has only 20 sampled minutes. The third ends at S+3h, inside the 2-hour lag, so it has
       no row. The pass at S+5h writes it. The 20-minute hour never gets a row, not a 0. */
    [Fact]
    public async Task AnHourInsideTheSettleLag_GetsNoRow_UntilTheNextPassAfterIt_AndAnHourUnderThirtyMinutesNever()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, S, S.AddHours(1), 50);
            await MinutesAsync(c, ct, S.AddHours(1), S.AddHours(1).AddMinutes(20), 50);
            await MinutesAsync(c, ct, S.AddHours(2), S.AddHours(3), 50);
            await CountsAsync(c, ct, S.AddHours(-2), S.AddHours(3), 8);
        }, async (postgres, ct) =>
        {
            var id = await SaveAsync(postgres, ct, DecisionDetail(crosses: false, S.AddDays(20)), CpuHours(3));
            await PassAsync(postgres, S.AddHours(4), ct);
            Assert.Equal(new[] { S }, (await ChecksAsync(postgres, id, ct)).Select(k => k.Period).ToArray());

            await PassAsync(postgres, S.AddHours(5), ct);
            Assert.Equal(new[] { S, S.AddHours(2) }, (await ChecksAsync(postgres, id, ct)).Select(k => k.Period).ToArray());
        });
    }

    /* Pass A reads both projections' unchecked hours, writes the first's and is held. Pass B checks the second meanwhile. Released, A writes the
       second's hours too, and the conflict leaves one row each with nothing failed. Every hour misses (50% against a band of 10 to 20), and
       each pass counts only the misses it inserted, so A reports 3, not 6 (#10531). A plain rerun writes nothing. */
    [Fact]
    public async Task TwoPassesOverTheSameHours_LeaveOneRowEach()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, S, S.AddHours(3), 50);
            await CountsAsync(c, ct, S.AddHours(-2), S.AddHours(3), 8);
        }, async (postgres, ct) =>
        {
            var first = await SaveAsync(postgres, ct, DecisionDetail(crosses: false, S.AddDays(20)), CpuHours(3, 10, 20));
            var second = await SaveAsync(postgres, ct, DecisionDetail(crosses: false, S.AddDays(20)), CpuHours(3, 10, 20));
            var held = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var a = PassAsync(postgres, S.AddHours(6), ct, afterProjection: async (projectionId, _) =>
            {
                if (projectionId == first)
                {
                    held.SetResult();
                    await release.Task;
                }
            });
            await held.Task.WaitAsync(ct);
            var b = await PassAsync(postgres, S.AddHours(6), ct);
            Assert.Equal(3, b.Checked);
            Assert.Equal(3, b.Missed);
            release.SetResult();
            var passA = await a;
            Assert.Equal(0, passA.Failed);
            Assert.Equal(3, passA.Checked);
            Assert.Equal(3, passA.Missed);
            Assert.Equal(3, (await ChecksAsync(postgres, first, ct)).Count);
            Assert.Equal(3, (await ChecksAsync(postgres, second, ct)).Count);

            var rerun = await PassAsync(postgres, S.AddHours(6), ct);
            Assert.Equal(0, rerun.Checked);
            Assert.Equal(6, (await ChecksAsync(postgres, first, ct)).Count + (await ChecksAsync(postgres, second, ct)).Count);
        });
    }

    /* The hand clock passes the 60 s deadline after the first projection: the pass stops there and says so, and the next pass checks the rest. */
    [Fact]
    public async Task AHeldPassStopsAtItsDeadline_AndTheNextPassFinishesTheRest()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, S, S.AddHours(2), 50);
            await CountsAsync(c, ct, S.AddHours(-2), S.AddHours(2), 8);
        }, async (postgres, ct) =>
        {
            var ids = new List<long>();
            for (var i = 0; i < 3; i++)
            {
                ids.Add(await SaveAsync(postgres, ct, DecisionDetail(crosses: false, S.AddDays(20)), CpuHours(2)));
            }

            var clock = new HandClock();
            var cut = await PassAsync(postgres, S.AddHours(5), ct, clock: clock, afterProjection: (_, _) =>
            {
                clock.Advance(TimeSpan.FromSeconds(61));
                return Task.CompletedTask;
            });
            Assert.True(cut.DeadlineReached);
            Assert.Equal(2, cut.Deferred);
            Assert.Equal(2, cut.Checked);
            Assert.Equal(2, (await ChecksAsync(postgres, ids[0], ct)).Count);
            Assert.Empty(await ChecksAsync(postgres, ids[2], ct));

            var rest = await PassAsync(postgres, S.AddHours(5), ct);
            Assert.False(rest.DeadlineReached);
            Assert.Equal(4, rest.Checked);
            Assert.All(ids, id => Assert.Equal(2, ChecksAsync(postgres, id, ct).GetAwaiter().GetResult().Count));
        });
    }

    /* Two data files of one database, sized on day D and D+1. At D+1 12:00 day D is over with a collection after it: both files get a row,
       with no key collision. At D+2 01:00 day D+1 is over but the server has no size collection after it, so it gets no row. */
    [Fact]
    public async Task TwoFilesOfOneDatabase_BothLandOnTheSameDay_AndADayWithNoLaterCollectionGetsNoRow()
    {
        var day = S.Date;
        await WithStoreAsync(async (c, ct) =>
        {
            await SizeAsync(c, ct, "SalesDb", 1, day.AddHours(6), 1000m);
            await SizeAsync(c, ct, "SalesDb", 2, day.AddHours(6), 2000m);
            await SizeAsync(c, ct, "SalesDb", 1, day.AddDays(1).AddHours(6), 1010m);
            await SizeAsync(c, ct, "SalesDb", 2, day.AddDays(1).AddHours(6), 2020m);
        }, async (postgres, ct) =>
        {
            var one = PerfCastSavedMetricKeys.StorageUsedMb("SalesDb", 1);
            var two = PerfCastSavedMetricKeys.StorageUsedMb("SalesDb", 2);
            var id = await SaveAsync(postgres, ct, DecisionDetail(crosses: false, S.AddDays(20)),
            [
                new PerfCastProjectionHour(one, day, 1005, 990, 1020, 980, 1030),
                new PerfCastProjectionHour(two, day, 2005, 1990, 2020, 1980, 2030),
                new PerfCastProjectionHour(one, day.AddDays(1), 1015, 1000, 1030, 990, 1040),
                new PerfCastProjectionHour(two, day.AddDays(1), 2015, 2000, 2030, 1990, 2040),
            ]);

            await PassAsync(postgres, day.AddDays(1).AddHours(12), ct);
            var checks = await ChecksAsync(postgres, id, ct);
            Assert.Equal(2, checks.Count);
            Assert.Equal(1000.0, checks.Single(k => k.Metric == one).Actual);
            Assert.Equal(2000.0, checks.Single(k => k.Metric == two).Actual);
            Assert.All(checks, k => Assert.Equal(day, k.Period));

            await PassAsync(postgres, day.AddDays(2).AddHours(1), ct);
            Assert.Equal(2, (await ChecksAsync(postgres, id, ct)).Count);
        });
    }

    /// <summary>A database states snapshot at <paramref name="at"/> listing <paramref name="databases"/>, each ONLINE.</summary>
    private static async Task SnapshotAsync(NpgsqlConnection c, CancellationToken ct, DateTime at, params string[] databases)
    {
        foreach (var db in databases)
        {
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO collect.database_states (collection_id, collection_time, server_id, server_name, database_name, state_desc) VALUES ($1, $2, $3, $4, $5, 'ONLINE')",
                (long)Interlocked.Increment(ref s_sizeId), DarlingMcpTestData.Naive(at), ServerId, Server, db);
        }
    }

    /* #10793: a storage projection saved for SalesDb and OrdersDb, both dropped after the save: the newest database states snapshot, at
       D+2 22:00, lists only KeptDb. Each one's saved days D and D+1 are judged on its samples from before the drop, not left unchecked,
       and its D+2, with no sample, gets no row and no miss. KeptDb's collections carry the server past the end of D+2. */
    [Fact]
    public async Task ADatabaseDroppedAfterTheSave_IsJudgedOnItsSamplesBeforeTheDrop()
    {
        var day = S.Date;
        await WithStoreAsync(async (c, ct) =>
        {
            foreach (var db in new[] { "SalesDb", "OrdersDb" })
            {
                await SizeAsync(c, ct, db, 1, day.AddHours(6), 1000m);
                await SizeAsync(c, ct, db, 1, day.AddDays(1).AddHours(6), 1010m);
            }

            foreach (var at in new[] { day.AddHours(6), day.AddDays(1).AddHours(6), day.AddDays(2).AddHours(6), day.AddDays(3).AddMinutes(30) })
            {
                await SizeAsync(c, ct, "KeptDb", 1, at, 500m);
            }

            await SnapshotAsync(c, ct, day.AddDays(2).AddHours(22), "KeptDb");
        }, async (postgres, ct) =>
        {
            var sales = PerfCastSavedMetricKeys.StorageUsedMb("SalesDb", 1);
            var orders = PerfCastSavedMetricKeys.StorageUsedMb("OrdersDb", 1);
            var hours = new List<PerfCastProjectionHour>();
            foreach (var key in new[] { sales, orders })
            {
                hours.Add(new PerfCastProjectionHour(key, day, 1005, 990, 1020, 980, 1030));
                hours.Add(new PerfCastProjectionHour(key, day.AddDays(1), 1015, 1000, 1030, 990, 1040));
                hours.Add(new PerfCastProjectionHour(key, day.AddDays(2), 1020, 1005, 1035, 995, 1045));
            }

            var id = await SaveAsync(postgres, ct, DecisionDetail(crosses: false, S.AddDays(20)), hours);
            await PassAsync(postgres, day.AddDays(3).AddHours(1), ct);
            var checks = await ChecksAsync(postgres, id, ct);
            Assert.Equal(
                new[] { (orders, day, 1000.0, false), (orders, day.AddDays(1), 1010.0, false), (sales, day, 1000.0, false), (sales, day.AddDays(1), 1010.0, false) },
                checks.OrderBy(k => k.Metric, StringComparer.Ordinal).ThenBy(k => k.Period).ToArray());
        });
    }

    /* #10793: a file row collected with no database name, beside a snapshot that lists every named database, stays under its own label
       (""), as it does with no snapshot, and is never counted as a dropped database. The projected file filter does not match a NULL name,
       so the file is one of the other files, named as left out with no samples. */
    [Fact]
    public async Task AFileRowWithNoDatabaseName_StaysUnderItsOwnLabel_AndIsNotTakenForADroppedDatabase()
    {
        var day = S.Date;
        await WithStoreAsync(async (c, ct) =>
        {
            await SizeAsync(c, ct, "KeptDb", 1, day.AddHours(6), 500m);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.database_size_stats
    (collection_id, collection_time, server_id, server_name, database_name, file_id, file_name, file_type_desc,
     used_size_mb, total_size_mb, max_size_mb, volume_mount_point, volume_free_mb, auto_growth_mb)
VALUES ($1, $2, $3, $4, NULL, 1, 'nameless_1', 'ROWS', 700, 800, -1, 'D:\', 100000, 64)",
                (long)Interlocked.Increment(ref s_sizeId), DarlingMcpTestData.Naive(day.AddHours(6)), ServerId, Server);
            await SnapshotAsync(c, ct, day.AddHours(7), "KeptDb");
        }, async (postgres, ct) =>
        {
            var read = await DarlingPerfCastStorageReader.ReadFileSeriesAsync(postgres, ServerId, null, day.AddHours(8), 30, ct);
            Assert.Equal(new[] { "", "KeptDb" }, read.Series.Select(s => s.DatabaseName).ToArray());
            Assert.Equal(("nameless_1", 0), (read.Series[0].FileName, read.Series[0].Samples.Count));
            Assert.Equal(500m, Assert.Single(read.Series[1].Samples).UsedSizeMb);
            Assert.Empty(read.DroppedDatabases);
        });
    }

    /* A "crosses" decision by S+3h whose second hour reaches 85% on a limit of 80: at S+6h its window's hours, through the S+3h hour it
       names, are checked, so the outcome is written, right. At S+7h the later hour is checked too and the outcome stays as it was written. */
    [Fact]
    public async Task TheOutcome_IsWrittenOnce_AndASecondPassLeavesItUnchanged()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, S, S.AddHours(1), 50);
            await MinutesAsync(c, ct, S.AddHours(1), S.AddHours(2), 85);
            await MinutesAsync(c, ct, S.AddHours(2), S.AddHours(5), 50);
            await CountsAsync(c, ct, S.AddHours(-2), S.AddHours(5), 8);
        }, async (postgres, ct) =>
        {
            var id = await SaveAsync(postgres, ct, DecisionDetail(crosses: true, S.AddHours(3)), CpuHours(5, 40, 90));
            var first = await PassAsync(postgres, S.AddHours(6), ct);
            Assert.Equal(1, first.Outcomes);
            Assert.Equal(((bool?)true, (DateTime?)S.AddHours(6)), await OutcomeAsync(postgres, id, ct));

            var second = await PassAsync(postgres, S.AddHours(7), ct);
            Assert.Equal(1, second.Checked);
            Assert.Equal(0, second.Outcomes);
            Assert.Equal(((bool?)true, (DateTime?)S.AddHours(6)), await OutcomeAsync(postgres, id, ct));
        });
    }

    /* A what-if, with a decision object and what_if true, is never checked or scored, and the success count names it. */
    [Fact]
    public async Task AWhatIf_IsNeverCheckedOrScored()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, S, S.AddHours(3), 50);
            await CountsAsync(c, ct, S.AddHours(-2), S.AddHours(3), 8);
        }, async (postgres, ct) =>
        {
            var whatIf = await SaveAsync(postgres, ct, DecisionDetail(crosses: false, S.AddHours(2), whatIf: true), CpuHours(3));
            var noKey = await SaveAsync(postgres, ct, "{\"cpu_count_changes\": []}", CpuHours(3));
            var pass = await PassAsync(postgres, S.AddDays(5), ct);
            Assert.Equal(0, pass.Checked);
            Assert.Equal(0, pass.Outcomes);
            Assert.Empty(await ChecksAsync(postgres, whatIf, ct));
            Assert.Empty(await ChecksAsync(postgres, noKey, ct));
            Assert.Equal(((bool?)null, (DateTime?)null), await OutcomeAsync(postgres, whatIf, ct));
            var success = await PerfCastProjectionCheckStore.ReadSuccessAsync(postgres, ServerId, 30, ct);
            Assert.Equal(new PerfCastSuccessCounts(2, 0, 0, 0, 2), success);
        });
    }

    /* 12 projections over pages of a small budget: every page carries the same success count over all of them, and each listed projection
       its own outcome and check counts. */
    [Fact]
    public async Task TheSuccessCount_IsTheSameOnEveryPage_AndCountsEveryProjection()
    {
        await WithStoreAsync(static (_, _) => Task.CompletedTask, async (postgres, ct) =>
        {
            var ids = new List<long>();
            for (var i = 0; i < 10; i++)
            {
                ids.Add(await SaveAsync(postgres, ct, DecisionDetail(crosses: true, S.AddHours(1)), CpuHours(1)));
            }

            ids.Add(await SaveAsync(postgres, ct, DecisionDetail(crosses: true, S.AddHours(1), whatIf: true), CpuHours(1)));
            ids.Add(await SaveAsync(postgres, ct, DecisionDetail(crosses: true, S.AddDays(40)), CpuHours(1)));
            await using (var set = postgres.CreateCommand(
                "UPDATE config.perfcast_saved_projections SET outcome_at = $2, outcome_called_right = CASE WHEN projection_id = ANY($3) THEN true WHEN projection_id = ANY($4) THEN false ELSE NULL END WHERE projection_id = ANY($1)"))
            {
                set.Parameters.AddWithValue(ids.Take(10).ToArray());
                set.Parameters.AddWithValue(S.AddHours(3));
                set.Parameters.AddWithValue(ids.Take(6).ToArray());
                set.Parameters.AddWithValue(ids.Skip(6).Take(2).ToArray());
                await set.ExecuteNonQueryAsync(ct);
            }

            const string sentence = "Of 8 saved projections, 6 called the crossing right. 2 were not scored, with hours left unmeasured. 1 is a what-if, never scored.";
            var offset = 0;
            var listed = new List<JsonElement>();
            var pages = 0;
            while (true)
            {
                var page = JsonDocument.Parse(await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(postgres, Server, null, S.AddDays(1), ct, offset, 6000)).RootElement;
                pages++;
                var success = page.GetProperty("success");
                Assert.Equal(8, success.GetProperty("scored").GetInt32());
                Assert.Equal(6, success.GetProperty("called_right").GetInt32());
                Assert.Equal(2, success.GetProperty("not_scored").GetInt32());
                Assert.Equal(1, success.GetProperty("what_ifs").GetInt32());
                Assert.Equal(1, success.GetProperty("not_decided_yet").GetInt32());
                Assert.Equal(sentence, success.GetProperty("sentence").GetString());
                listed.AddRange(page.GetProperty("projections").EnumerateArray().Select(p => p.Clone()));
                if (!page.GetProperty("truncated").GetBoolean())
                {
                    break;
                }

                offset = page.GetProperty("next_offset").GetInt32();
                Assert.True(pages < 50, "the pages never ended");
            }

            Assert.True(pages > 1, "the budget held every projection on one page, so nothing was read across pages");
            Assert.Equal(12, listed.Count);
            var byId = listed.ToDictionary(p => p.GetProperty("projection_id").GetInt64());
            Assert.True(byId[ids[0]].GetProperty("outcome").GetProperty("called_right").GetBoolean());
            Assert.False(byId[ids[6]].GetProperty("outcome").GetProperty("called_right").GetBoolean());
            Assert.Equal(JsonValueKind.Null, byId[ids[8]].GetProperty("outcome").GetProperty("called_right").ValueKind);
            Assert.True(byId[ids[10]].GetProperty("what_if").GetBoolean());
            Assert.Equal(JsonValueKind.Null, byId[ids[10]].GetProperty("outcome").ValueKind);
            Assert.StartsWith("Not decided yet", byId[ids[11]].GetProperty("outcome").GetProperty("sentence").GetString(), StringComparison.Ordinal);
        });
    }

    /* A projection's detail lists its checks after its hours, with checks_total, and the 1-year purge takes the checks with the projection. */
    [Fact]
    public async Task TheDetailListsTheChecks_AndThePurgeTakesThemWithTheProjection()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, S, S.AddHours(2), 50);
            await CountsAsync(c, ct, S.AddHours(-2), S.AddHours(2), 8);
        }, async (postgres, ct) =>
        {
            var id = await SaveAsync(postgres, ct, DecisionDetail(crosses: false, S.AddDays(20)), CpuHours(2));
            await PassAsync(postgres, S.AddHours(5), ct);
            var detail = JsonDocument.Parse(await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(postgres, Server, id, S.AddHours(5), ct)).RootElement;
            Assert.Equal(2, detail.GetProperty("checks_total").GetInt32());
            Assert.Equal(2, detail.GetProperty("checks").GetArrayLength());
            Assert.Equal(2, detail.GetProperty("projection").GetProperty("checks_total").GetInt32());
            Assert.Equal(1.0, detail.GetProperty("projection").GetProperty("inner_coverage").GetDouble());

            await DarlingRetention.PurgeWithPacerAsync(postgres, timescaleAvailable: false, NullLogger.Instance, ct, nowUtc: S.AddDays(400));
            Assert.Null(await PerfCastSavedProjectionStore.GetAsync(postgres, ServerId, id, 30, ct));
            await using var count = postgres.CreateCommand("SELECT count(*) FROM config.perfcast_projection_checks");
            Assert.Equal(0L, (long)(await count.ExecuteScalarAsync(ct))!);
        });
    }

    /* 14 days of CPU at 50% give a measured band. With all of the last 6 checked cpu_p95 hours missed, get_headroom_projection is low confidence
       and shows the 95% band only. With 5 of 6 it is not tripped and the 80% band is back. */
    [Theory]
    [InlineData(6, true)]
    [InlineData(5, false)]
    public async Task TheGuardrail_OnGetHeadroomProjection_TripsWhenAllOfTheLastSixMissed(int misses, bool tripped)
    {
        var asOf = new DateTime(2026, 11, 30, 0, 0, 0, DateTimeKind.Utc);
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, asOf.AddDays(-14), asOf, 50);
            await CountsAsync(c, ct, asOf.AddDays(-14), asOf, 8);
        }, async (postgres, ct) =>
        {
            var id = await SaveAsync(postgres, ct, DecisionDetail(crosses: false, S.AddDays(20)), CpuHours(6));
            await using (var insert = postgres.CreateCommand(
                "INSERT INTO config.perfcast_projection_checks (projection_id, metric, period_start, actual, missed, checked_at) SELECT $1, 'cpu_p95', $2::timestamptz + g * interval '1 hour', CASE WHEN g < $3 THEN 90 ELSE 50 END, g < $3, $2 FROM generate_series(0, 5) AS g"))
            {
                insert.Parameters.AddWithValue(id);
                insert.Parameters.AddWithValue(S);
                insert.Parameters.AddWithValue(misses);
                await insert.ExecuteNonQueryAsync(ct);
            }

            var root = JsonDocument.Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(
                postgres, Server, lookback_days: 14, as_of: asOf.ToString("o", CultureInfo.InvariantCulture), cancellationToken: ct)).RootElement;
            var cpu = root.GetProperty("cpu");
            Assert.True(cpu.GetProperty("band_measured").GetBoolean(), root.ToString());
            var guardrail = cpu.GetProperty("guardrail");
            Assert.Equal(tripped, guardrail.GetProperty("tripped").GetBoolean());
            Assert.Equal(misses, guardrail.GetProperty("missed").GetInt32());
            Assert.Equal(PerfCastProjectionCheckRules.DefaultToleranceCpuPoints, guardrail.GetProperty("tolerance_cpu_points").GetDouble());
            var peak = cpu.GetProperty("days")[0].GetProperty("peak");
            Assert.Equal(JsonValueKind.Number, peak.GetProperty("lower_95").ValueKind);
            if (tripped)
            {
                Assert.True(cpu.GetProperty("low_confidence").GetBoolean());
                Assert.Equal(JsonValueKind.Null, peak.GetProperty("lower_80").ValueKind);
                Assert.Equal(JsonValueKind.Null, peak.GetProperty("upper_80").ValueKind);
                Assert.Equal(JsonValueKind.Null, cpu.GetProperty("quiet_sentence").ValueKind);
            }
            else
            {
                Assert.Equal(JsonValueKind.Number, peak.GetProperty("lower_80").ValueKind);
            }
        });
    }

    /* A projection saved without a measured band has an 80% band equal to its point, so it has no band to miss: its checked hours never
       feed the guardrail. Six of them missed leave get_headroom_projection untripped, with the 80% band shown. */
    [Fact]
    public async Task TheGuardrail_LeavesOutTheChecksOfAProjectionSavedWithoutAMeasuredBand()
    {
        var asOf = new DateTime(2026, 11, 30, 0, 0, 0, DateTimeKind.Utc);
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, asOf.AddDays(-14), asOf, 50);
            await CountsAsync(c, ct, asOf.AddDays(-14), asOf, 8);
        }, async (postgres, ct) =>
        {
            var detail = DecisionDetail(crosses: false, S.AddDays(20))
                .Replace("{\"cpu_count_changes\": [], ", "{\"cpu_count_changes\": [], \"band_measured\": false, ", StringComparison.Ordinal);
            Assert.Contains("\"band_measured\": false", detail, StringComparison.Ordinal);
            var id = await SaveAsync(postgres, ct, detail, CpuHours(6, 50, 50));
            await using (var insert = postgres.CreateCommand(
                "INSERT INTO config.perfcast_projection_checks (projection_id, metric, period_start, actual, missed, checked_at) SELECT $1, 'cpu_p95', $2::timestamptz + g * interval '1 hour', 60, true, $2 FROM generate_series(0, 5) AS g"))
            {
                insert.Parameters.AddWithValue(id);
                insert.Parameters.AddWithValue(S);
                await insert.ExecuteNonQueryAsync(ct);
            }

            var root = JsonDocument.Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(
                postgres, Server, lookback_days: 14, as_of: asOf.ToString("o", CultureInfo.InvariantCulture), cancellationToken: ct)).RootElement;
            var cpu = root.GetProperty("cpu");
            Assert.True(cpu.GetProperty("band_measured").GetBoolean(), root.ToString());
            Assert.False(cpu.GetProperty("guardrail").GetProperty("tripped").GetBoolean(), root.ToString());
            Assert.Equal(JsonValueKind.Number, cpu.GetProperty("days")[0].GetProperty("peak").GetProperty("lower_80").ValueKind);
        });
    }

    /// <summary>Check rows for <paramref name="projectionId"/>: cpu_p95 at S + each hour in <paramref name="hours"/>, written at <paramref name="checkedAt"/>.</summary>
    private static async Task InsertChecksAsync(NpgsqlDataSource postgres, CancellationToken ct, long projectionId, int[] hours, bool missed, DateTime checkedAt)
    {
        await using var insert = postgres.CreateCommand(
            "INSERT INTO config.perfcast_projection_checks (projection_id, metric, period_start, actual, missed, checked_at) SELECT $1, 'cpu_p95', $2::timestamptz + g * interval '1 hour', CASE WHEN $4 THEN 90 ELSE 50 END, $4, $5 FROM unnest($3::integer[]) AS g");
        insert.Parameters.AddWithValue(projectionId);
        insert.Parameters.AddWithValue(S);
        insert.Parameters.AddWithValue(hours);
        insert.Parameters.AddWithValue(missed);
        insert.Parameters.AddWithValue(checkedAt);
        await insert.ExecuteNonQueryAsync(ct);
    }

    private static async Task<JsonElement> HeadroomAsync(NpgsqlDataSource postgres, DateTime asOf, CancellationToken ct) =>
        JsonDocument.Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(
            postgres, Server, lookback_days: 14, as_of: asOf.ToString("o", CultureInfo.InvariantCulture), cancellationToken: ct)).RootElement.GetProperty("cpu");

    /* The guardrail is read as known at as_of (#10531). Six hours checked in band before as_of, then six later hours missed and written a
       day after as_of: the as_of answer reads the first six and is not tripped, as it was before the later checks were written. */
    [Fact]
    public async Task TheGuardrail_AsOf_IsNotMovedByACheckWrittenAfterIt()
    {
        var asOf = new DateTime(2026, 11, 30, 0, 0, 0, DateTimeKind.Utc);
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, asOf.AddDays(-14), asOf, 50);
            await CountsAsync(c, ct, asOf.AddDays(-14), asOf, 8);
        }, async (postgres, ct) =>
        {
            var id = await SaveAsync(postgres, ct, DecisionDetail(crosses: false, S.AddDays(20)), CpuHours(12));
            await InsertChecksAsync(postgres, ct, id, [0, 1, 2, 3, 4, 5], missed: false, S.AddHours(8));
            var before = (await HeadroomAsync(postgres, asOf, ct)).GetProperty("guardrail");
            await InsertChecksAsync(postgres, ct, id, [6, 7, 8, 9, 10, 11], missed: true, asOf.AddDays(1));
            var guardrail = (await HeadroomAsync(postgres, asOf, ct)).GetProperty("guardrail");
            Assert.Equal(before.ToString(), guardrail.ToString());
            Assert.False(guardrail.GetProperty("tripped").GetBoolean(), guardrail.ToString());
            Assert.Equal(0, guardrail.GetProperty("missed").GetInt32());
            Assert.Equal(6, guardrail.GetProperty("checks").GetInt32());
        });
    }

    /* Three projections overlap one hour that missed in each of them, after five hours in band. The guardrail counts the hour once, so 1 of the
       last 6 hours missed and it is not tripped (#10531). */
    [Fact]
    public async Task TheGuardrail_CountsAnHourCheckedByThreeProjectionsOnce()
    {
        var asOf = new DateTime(2026, 11, 30, 0, 0, 0, DateTimeKind.Utc);
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, asOf.AddDays(-14), asOf, 50);
            await CountsAsync(c, ct, asOf.AddDays(-14), asOf, 8);
        }, async (postgres, ct) =>
        {
            var first = await SaveAsync(postgres, ct, DecisionDetail(crosses: false, S.AddDays(20)), CpuHours(6));
            await InsertChecksAsync(postgres, ct, first, [0, 1, 2, 3, 4], missed: false, S.AddHours(8));
            await InsertChecksAsync(postgres, ct, first, [5], missed: true, S.AddHours(8));
            for (var i = 0; i < 2; i++)
            {
                var overlap = await SaveAsync(postgres, ct, DecisionDetail(crosses: false, S.AddDays(20)), CpuHours(6));
                await InsertChecksAsync(postgres, ct, overlap, [5], missed: true, S.AddHours(8));
            }

            var guardrail = (await HeadroomAsync(postgres, asOf, ct)).GetProperty("guardrail");
            Assert.False(guardrail.GetProperty("tripped").GetBoolean(), guardrail.ToString());
            Assert.Equal(1, guardrail.GetProperty("missed").GetInt32());
            Assert.Equal(6, guardrail.GetProperty("checks").GetInt32());
        });
    }

    /* A quiet server (14 days at 10% of 8 CPUs) answers quiet with no hours while the guardrail holds. Tripped, the answer is never quiet: it
       carries its hours with the 95% band only (#10531). */
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AQuietServer_IsQuietUntilTheGuardrailTrips_ThenCarriesItsHoursWithThe95Band(bool tripped)
    {
        var asOf = new DateTime(2026, 11, 30, 0, 0, 0, DateTimeKind.Utc);
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, asOf.AddDays(-14), asOf, 10);
            await CountsAsync(c, ct, asOf.AddDays(-14), asOf, 8);
        }, async (postgres, ct) =>
        {
            if (tripped)
            {
                var id = await SaveAsync(postgres, ct, DecisionDetail(crosses: false, S.AddDays(20)), CpuHours(6));
                await InsertChecksAsync(postgres, ct, id, [0, 1, 2, 3, 4, 5], missed: true, S.AddHours(8));
            }

            var cpu = await HeadroomAsync(postgres, asOf, ct);
            Assert.Equal(tripped, cpu.GetProperty("guardrail").GetProperty("tripped").GetBoolean());
            if (!tripped)
            {
                Assert.Equal("quiet", cpu.GetProperty("state").GetString());
                Assert.Equal(JsonValueKind.String, cpu.GetProperty("quiet_sentence").ValueKind);
                Assert.Equal(0, cpu.GetProperty("days").GetArrayLength());
                return;
            }

            Assert.NotEqual("quiet", cpu.GetProperty("state").GetString());
            Assert.Equal(JsonValueKind.Null, cpu.GetProperty("quiet_sentence").ValueKind);
            Assert.True(cpu.GetProperty("low_confidence").GetBoolean());
            var peak = cpu.GetProperty("days")[0].GetProperty("peak");
            Assert.Equal(JsonValueKind.Null, peak.GetProperty("lower_80").ValueKind);
            Assert.Equal(JsonValueKind.Number, peak.GetProperty("lower_95").ValueKind);
        });
    }

    /* save_perfcast_projection on a quiet server saves every projected hour and a not-crosses decision, so the projection is checked and
       scored like any other (#10531). */
    [Fact]
    public async Task AQuietServersSave_HasItsHoursAndANotCrossesDecision()
    {
        var asOf = new DateTime(2026, 11, 30, 0, 0, 0, DateTimeKind.Utc);
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, asOf.AddDays(-14), asOf, 10);
            await CountsAsync(c, ct, asOf.AddDays(-14), asOf, 8);
        }, async (postgres, ct) =>
        {
            Assert.Equal("quiet", (await HeadroomAsync(postgres, asOf, ct)).GetProperty("state").GetString());
            var saved = JsonDocument.Parse(await DarlingMcpPerfCastSaveTools.SavePerfCastProjectionAsync(
                postgres, Server, null, 14, 7, 1.0, null, asOf, null, ct)).RootElement;
            Assert.Equal("saved", saved.GetProperty("status").GetString());
            Assert.False(saved.GetProperty("what_if").GetBoolean());
            Assert.Equal(7 * 24 * 2, saved.GetProperty("rows").GetProperty("perfcast_projection_hours").GetInt32());
            var projection = await PerfCastSavedProjectionStore.GetAsync(postgres, ServerId, saved.GetProperty("projection_id").GetInt64(), 30, ct);
            Assert.Equal(7 * 24 * 2, projection!.Hours.Count);
            var decision = PerfCastDecision.FromDetail(projection.Header.Inputs.Detail);
            Assert.NotNull(decision);
            Assert.False(decision.Crosses);
            Assert.Equal(asOf.AddDays(7), decision.ByUtc);
        });
    }

    /* A quiet server saved at a constant 10% has a measured band of zero width (#10531). Six hours at 90% after the save
       miss it by far more than the tolerance: the pass counts 6 misses, inner_coverage is 0, and the guardrail trips. */
    [Fact]
    public async Task AQuietServersSave_ThenSixHoursAtNinety_MissesSix_AndTripsTheGuardrail()
    {
        var asOf = new DateTime(2026, 11, 30, 0, 0, 0, DateTimeKind.Utc);
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, asOf.AddDays(-14), asOf, 10);
            await MinutesAsync(c, ct, asOf, asOf.AddHours(6), 90);
            await CountsAsync(c, ct, asOf.AddDays(-14), asOf.AddHours(8), 8);
        }, async (postgres, ct) =>
        {
            var saved = JsonDocument.Parse(await DarlingMcpPerfCastSaveTools.SavePerfCastProjectionAsync(
                postgres, Server, null, 14, 7, 1.0, null, asOf, null, ct)).RootElement;
            Assert.Equal("saved", saved.GetProperty("status").GetString());
            var id = saved.GetProperty("projection_id").GetInt64();
            var projection = await PerfCastSavedProjectionStore.GetAsync(postgres, ServerId, id, 30, ct);
            Assert.True(PerfCastProjectionCheckRules.BandMeasured(projection!.Header.Inputs.Detail));
            Assert.Contains(projection.Hours, h => h.Metric == "cpu_p95" && h.InnerLow == h.Point && h.OuterHigh == h.Point);

            var now = asOf.AddHours(8);
            var pass = await PassAsync(postgres, now, ct);
            Assert.Equal(6, pass.Missed);
            var facts = (await PerfCastProjectionCheckStore.ReadFactsAsync(postgres, [id], 2, 30, ct))[id];
            Assert.Equal(6, facts.ChecksMissed);
            Assert.Equal(0.0, facts.InnerCoverage);
            var guardrail = await DarlingMcpPerfCastGuardrail.ReadAsync(postgres, ServerId, now, null, ct);
            Assert.True(guardrail.Tripped, guardrail.Sentence);
            Assert.Equal(6, guardrail.Missed);
        });
    }

    /* A save at 00:45 stores the 00:00 hour, whose first 15 minutes at 95% are from before the save (#10531). That hour is neither checked nor
       in the outcome's window, so the spike is no crossing and the "crosses" call over the 5 whole hours at 50% is wrong. A save exactly on
       the hour checks its first hour. */
    [Fact]
    public async Task ASpikeOnlyBeforeAMidHourSave_IsNotACheckOrACrossing_AndASaveOnTheHourChecksItsFirstHour()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, S, S.AddMinutes(15), 95);
            await MinutesAsync(c, ct, S.AddMinutes(15), S.AddHours(6), 50);
            await CountsAsync(c, ct, S.AddHours(-2), S.AddHours(6), 8);
        }, async (postgres, ct) =>
        {
            var midHour = await SaveAsync(postgres, ct, DecisionDetail(crosses: true, S.AddHours(5)), CpuHours(6, 40, 99), savedAt: S.AddMinutes(45));
            var onTheHour = await SaveAsync(postgres, ct, DecisionDetail(crosses: false, S.AddDays(20)), CpuHours(6, 40, 99));
            var pass = await PassAsync(postgres, S.AddHours(8), ct);
            Assert.Equal(0, pass.Failed);
            Assert.Equal(Enumerable.Range(1, 5).Select(i => S.AddHours(i)), (await ChecksAsync(postgres, midHour, ct)).Select(k => k.Period));
            Assert.Equal(Enumerable.Range(0, 6).Select(i => S.AddHours(i)), (await ChecksAsync(postgres, onTheHour, ct)).Select(k => k.Period));
            Assert.Equal(((bool?)false, (DateTime?)S.AddHours(8)), await OutcomeAsync(postgres, midHour, ct));
        });
    }

    /* A decision window of 24 hours with hour 12 never collected (#10531). The first pass checks the 23 others and waits for hour 12. Once it
       is given up, the outcome is written as not scored, for either polarity: 23 low hours are no proof CPU stayed under. */
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AWindowWithAnHourGivenUp_AndNoMeasuredCrossing_IsWrittenNotScored(bool crosses)
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, S, S.AddHours(12), 50);
            await MinutesAsync(c, ct, S.AddHours(13), S.AddHours(24), 50);
            await CountsAsync(c, ct, S.AddHours(-2), S.AddHours(24), 8);
        }, async (postgres, ct) =>
        {
            var id = await SaveAsync(postgres, ct, DecisionDetail(crosses, crosses ? S.AddHours(23) : S.AddHours(24)), CpuHours(24, 40, 60));
            var first = await PassAsync(postgres, S.AddHours(27), ct);
            Assert.Equal(23, first.Checked);
            Assert.Equal(0, first.Outcomes);
            var late = S.AddHours(24).AddDays(3).AddHours(1);
            var second = await PassAsync(postgres, late, ct);
            Assert.Equal(1, second.Outcomes);
            Assert.Equal(((bool?)null, (DateTime?)late), await OutcomeAsync(postgres, id, ct));
        });
    }

    /* Six checks written at tolerance 1 with 1.5-point misses (50% against an 80% band of 40 to 48.5), then read at tolerance 2 (#10531).
       Each reader judges the stored actual against the saved band at the tolerance in force: no miss, the guardrail does not trip, and the
       list's checks_missed is 0. The stored missed stays the pass's verdict. */
    [Fact]
    public async Task ChecksWrittenAtToleranceOne_ReadAtToleranceTwo_AreNoMisses_AndDoNotTripTheGuardrail()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await MinutesAsync(c, ct, S, S.AddHours(6), 50);
            await CountsAsync(c, ct, S.AddHours(-2), S.AddHours(6), 8);
        }, async (postgres, ct) =>
        {
            var id = await SaveAsync(postgres, ct, DecisionDetail(crosses: false, S.AddDays(20)), CpuHours(6, 40, 48.5));
            var now = S.AddHours(8);
            var pass = await PassAsync(postgres, now, ct, tolerance: 1);
            Assert.Equal((6, 6), (pass.Checked, pass.Missed));
            await using (var stored = postgres.CreateCommand("SELECT count(*) FILTER (WHERE missed)::integer FROM config.perfcast_projection_checks WHERE projection_id = $1"))
            {
                stored.Parameters.AddWithValue(id);
                Assert.Equal(6, await stored.ExecuteScalarAsync(ct));
            }

            var atTwo = await DarlingMcpPerfCastGuardrail.ReadAsync(postgres, ServerId, now, new PerfCastGuardrailSetting(2), ct);
            Assert.False(atTwo.Tripped, atTwo.Sentence);
            Assert.Equal((0, 6), (atTwo.Missed, atTwo.Checks));
            Assert.True((await DarlingMcpPerfCastGuardrail.ReadAsync(postgres, ServerId, now, new PerfCastGuardrailSetting(1), ct)).Tripped);
            Assert.Equal(0, (await PerfCastProjectionCheckStore.ReadFactsAsync(postgres, [id], 2, 30, ct))[id].ChecksMissed);
            Assert.All(await ChecksAsync(postgres, id, ct), k => Assert.False(k.Missed));

            var page = JsonDocument.Parse(await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(postgres, Server, null, now, ct, toleranceCpuPoints: 2)).RootElement;
            Assert.Equal(0, page.GetProperty("projections")[0].GetProperty("checks_missed").GetInt32());
        });
    }
}
