/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>The plan risk section's spills_known_from_utc, read from a store. The spill floor is counted back from the product's own clock,
/// so the seed is too.</summary>
[Collection("live-postgres")]
public sealed class HeadroomPlanRiskSpillReachLiveTests
{
    private static async Task<JsonElement> SectionAsync(NpgsqlDataSource postgres, DateTime asOf, CancellationToken ct) =>
        JsonSerializer.SerializeToElement((await DarlingMcpHeadroomPlanRisk.ReadSectionAsync(
            postgres, HeadroomCeilingsReadLiveTests.BoxId, HeadroomCeilingsReadLiveTests.BoxServer, "get_headroom_projection", asOf, 21, 30, null, ct)).Node, McpHelpers.JsonOptions);

    /// <summary>#13875: raw rows reach back about four days on a store with rollups, so a 21-day section names where its spills start. A
    /// store with no rollup keeps them all and names no time.</summary>
    [Fact]
    public async Task ASectionWhoseSpillsReachPartOfTheLookback_GivesTheTimeTheyAreKnownFrom()
    {
        var now = DateTime.UtcNow;
        var asOf = new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Utc);
        var ran = asOf.AddHours(-24);
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await HeadroomPlanRiskTestData.CpuHourAsync(c, ct, ran);
            await HeadroomPlanRiskTestData.FullRowAsync(c, ct, 1, ran.AddMinutes(30), "0xS01", 40_000_000, spills: 4);
        }, async (postgres, ct) =>
        {
            try
            {
                DarlingMcpHeadroomCeilings.TestOnlyRollupsOf.Value = HeadroomPlanRiskTestData.Rollups(RollupAvailability.All);
                var limited = await SectionAsync(postgres, asOf, ct);
                Assert.True(limited.GetProperty("spills_read").GetBoolean(), limited.GetRawText());
                Assert.True(limited.GetProperty("spills_known_from_utc").GetDateTime() is var from && from > asOf.AddDays(-21) && from < ran, limited.GetRawText());

                DarlingMcpHeadroomCeilings.TestOnlyRollupsOf.Value = HeadroomPlanRiskTestData.Rollups(RollupAvailability.None);
                var whole = await SectionAsync(postgres, asOf, ct);
                Assert.True(whole.GetProperty("spills_read").GetBoolean(), whole.GetRawText());
                Assert.Equal(JsonValueKind.Null, whole.GetProperty("spills_known_from_utc").ValueKind);
            }
            finally
            {
                HeadroomPlanRiskTestData.ClearSpillSeams();
            }
        });
    }

    /// <summary>#14461: ten queries whose large CPU only the hourly rollup still holds leave the list to a small one that ran while the raw
    /// samples, which carry the plans, are kept.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TheRanking_StartsWhereTheStoreStillHoldsPlans(bool callerHandsTheCpuHours)
    {
        var now = DateTime.UtcNow;
        var asOf = new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Utc);
        var old = asOf.AddDays(-10);
        /* Past the four days raw is kept: a day's rows go together, so the oldest can be older than that. */
        var ran = asOf.AddHours(-102);
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await HeadroomPlanRiskTestData.CpuHourAsync(c, ct, old);
            await HeadroomPlanRiskTestData.CpuHourAsync(c, ct, ran);
            for (var i = 0; i < DarlingHeadroomReader.PlanRiskCandidates; i++)
            {
                await HeadroomPlanRiskTestData.FullRowAsync(c, ct, 100 + i, old.AddMinutes(30), "0xOLD" + i, 500_000_000);
            }

            await HeadroomPlanRiskTestData.FullRowAsync(c, ct, 1, ran.AddMinutes(30), "0xNEW", 1_000_000, HeadroomPlanRiskTestData.CrossingPlanXml, maxGrantKb: 2048);
            await DarlingMcpTestData.ExecAsync(c, ct, HeadroomCeilingsReadLiveTests.MaterializedRollup(TimescaleSupport.CreateQueryStatsIoHourlySql));
            await DarlingMcpTestData.ExecAsync(c, ct, "DELETE FROM collect.query_stats WHERE collection_time < $1", DarlingMcpTestData.Naive(ran));
        }, async (postgres, ct) =>
        {
            var coverage = await HeadroomCeilingsReadLiveTests.CoverageOf(asOf.AddDays(-30), asOf.AddHours(-12), queryStatsOldest: ran.AddMinutes(30))(postgres, ct);
            var read = await DarlingPlanRiskRead.ComputeAsync(
                postgres, HeadroomCeilingsReadLiveTests.BoxId, asOf, 21, 30, (_, _) => ValueTask.FromResult((RollupAvailability.All, coverage)), null, ct,
                cpuSampleHours: callerHandsTheCpuHours ? [old, ran] : null);

            Assert.Equal("0xNEW", Assert.Single(read.Queries).QueryHash);
            Assert.Equal(1, read.QueriesChecked);
            Assert.Contains(PlanRiskEngine.Moment(ran), read.Sentence, StringComparison.Ordinal);
        });
    }

    /// <summary>#14461: a window that ends before the oldest raw sample is ranked over the whole lookback, also inside that sample's hour.</summary>
    [Theory]
    [InlineData(5 * 24 * 60)]
    [InlineData(35)]
    public async Task AWindowBeforeTheStoreHoldsPlans_IsRankedOverTheWholeLookback(int oldestMinutesPastTheEnd)
    {
        var now = DateTime.UtcNow;
        var asOf = new DateTime(now.Year, now.Month, now.Day, now.Hour, 15, 0, DateTimeKind.Utc).AddDays(-10);
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(async (c, ct) =>
        {
            await HeadroomPlanRiskTestData.CpuHourAsync(c, ct, asOf.AddDays(-15));
            await HeadroomPlanRiskTestData.CpuHourAsync(c, ct, asOf.AddHours(-24));
            await HeadroomPlanRiskTestData.FullRowAsync(c, ct, 1, asOf.AddDays(-15).AddMinutes(30), "0xE01", 50_000_000, HeadroomPlanRiskTestData.CrossingPlanXml, maxGrantKb: 2048);
            await HeadroomPlanRiskTestData.FullRowAsync(c, ct, 2, asOf.AddHours(-24).AddMinutes(30), "0xE02", 40_000_000, HeadroomPlanRiskTestData.CrossingPlanXml, maxGrantKb: 2048);
        }, async (postgres, ct) =>
        {
            async Task<PlanRiskResult> ReadAsync(RollupAvailability rollups, DateTime? oldest = null) => await DarlingPlanRiskRead.ComputeAsync(
                postgres, HeadroomCeilingsReadLiveTests.BoxId, asOf, 21, 30, HeadroomPlanRiskTestData.Rollups(rollups, oldest), null, ct);
            var allRaw = await ReadAsync(RollupAvailability.None);
            var pastFloor = await ReadAsync(RollupAvailability.All, asOf.AddMinutes(oldestMinutesPastTheEnd));

            Assert.Equal(2, pastFloor.QueriesChecked);
            Assert.Equal(allRaw.Queries.Select(q => (q.Rank, q.QueryHash, q.CpuMs)), pastFloor.Queries.Select(q => (q.Rank, q.QueryHash, q.CpuMs)));
            static string Checked(PlanRiskResult read) => Assert.Single(read.Assumptions, a => a.Key == "top_queries_only").Sentence;
            Assert.Equal(Checked(allRaw), Checked(pastFloor));
        });
    }
}
