/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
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
}
