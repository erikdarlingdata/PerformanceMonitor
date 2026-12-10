/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Text.Json;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Source and payload pins for the web PostgreSQL plan viewer (#5229). The page reads the row's own
/// <c>plan</c> from <c>get_pg_plans</c>; <see cref="PgPlanViewerBehaviourTests"/> runs the module.
/// </summary>
public sealed class WebPgPlanViewerPageTests
{
    private static List<DarlingPgPlanCaptureReader.PgPlanCaptureRow> Rows(string planJson) => new()
    {
        new DarlingPgPlanCaptureReader.PgPlanCaptureRow(
            QueryId: -8126435036642491494,
            PlanHash: "ABC123",
            TopNodeType: "Seq Scan",
            NodeCount: 3,
            Captures: 4,
            TotalDurationMs: 120.5,
            MaxDurationMs: 42.25,
            AvgDurationMs: 30.125,
            PlanJson: planJson,
            LastSeen: new DateTime(2026, 8, 25, 12, 0, 0, DateTimeKind.Utc)),
    };




    [Fact]
    public void GetPgPlans_EmitsTheThreeKeysThePageReads()
    {
        using var doc = JsonDocument.Parse(DarlingMcpPgPlanTools.BuildPlansJson("srv", 24, Rows("""{"Plan":{"Node Type":"Seq Scan"}}"""), 10));
        var row = doc.RootElement.GetProperty("plans")[0];
        Assert.Equal(JsonValueKind.Object, row.GetProperty("plan").ValueKind);
        Assert.Equal(JsonValueKind.String, row.GetProperty("queryid").ValueKind);
        Assert.True(row.TryGetProperty("plan_hash", out _));
    }

    [Fact]
    public void APlanThatDoesNotParse_ReachesThePageAsAString()
    {
        using var doc = JsonDocument.Parse(DarlingMcpPgPlanTools.BuildPlansJson("srv", 24, Rows("{\"Plan\": {\"Node Ty"), 10));
        Assert.Equal(JsonValueKind.String, doc.RootElement.GetProperty("plans")[0].GetProperty("plan").ValueKind);
    }

    [Fact]
    public void ThePlanJson_ComesFromGetPgPlans_NotARead_OfItsOwn()
    {
        Assert.True(DarlingWebEndpoints.CatalogDescriptors.ContainsKey("get_pg_plans"));
        Assert.DoesNotContain("get_pg_plan_json", DarlingWebEndpoints.CatalogDescriptors.Keys);
        Assert.DoesNotContain("get_pg_plan_detail", DarlingWebEndpoints.CatalogDescriptors.Keys);
    }
}
