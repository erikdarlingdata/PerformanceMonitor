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
using System.Threading.Tasks;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Helpers;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11777: the CPU right-sizing, memory right-sizing and VM right-sizing rules all read the same utilization efficiency, and
/// <see cref="LocalDataService.GetRecommendationsWithNoteAsync"/> ran that read once per rule. It runs it once per call, and a
/// read that fails is still reported under each of the three rule labels.
///
/// <para>The reads are counted through <see cref="QueryLogger.QueryStartedForTests"/>, which reports each timed read that starts
/// in this test's own async flow. The live-server rules get an empty connection string and fail inside their own try blocks, so
/// they take no part. The test shows the read count and the per-rule failure lines. It does not compare the rows the rules
/// produce, because none of the three rules writes to the row they share.</para>
///
/// <para>Collection <c>app-logger-statics</c>: the failure assertions drain the process-wide log buffer, which the other tests
/// that do the same share.</para>
/// </summary>
[Collection("app-logger-statics")]
public sealed class FinOpsUtilizationReadOnceTests : IClassFixture<SharedDuckDbFixture>
{
    private const string UtilizationContext = "GetUtilizationEfficiencyAsync";

    private readonly SharedDuckDbFixture _fixture;

    public FinOpsUtilizationReadOnceTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _fixture = fixture;
    }

    /// <summary>#13501: the checks that could not be read are named, and only those.</summary>
    [Fact]
    public async Task TheFailedChecks_AreNamed()
    {
        var read = await new LocalDataService(_fixture.DuckDb).GetRecommendationsWithNoteAsync(TestDataSeeder.TestServerId, "", "", 10000m);

        Assert.Contains("Compression", read.Failures.Names);
        Assert.DoesNotContain("Storage tier", read.Failures.Names);
        Assert.Contains("Compression", read.Failures.NoteWith(null), StringComparison.Ordinal);
    }

    [Fact]
    public async Task OneCall_ReadsTheUtilizationEfficiencyOnce_ForAllThreeRules()
    {
        var started = new List<string>();
        QueryLogger.QueryStartedForTests.Value = started.Add;
        try
        {
            await new LocalDataService(_fixture.DuckDb).GetRecommendationsAsync(TestDataSeeder.TestServerId, "", "", 10000m);
        }
        finally
        {
            QueryLogger.QueryStartedForTests.Value = null;
        }

        Assert.Equal(1, started.Count(context => context == UtilizationContext));
    }

    [Fact]
    public async Task AFailedUtilizationRead_IsReadOnce_AndReportsUnderEachOfTheThreeRules()
    {
        var started = new List<string>();
        QueryLogger.QueryStartedForTests.Value = context =>
        {
            started.Add(context);
            if (context == UtilizationContext)
                throw new InvalidOperationException("utilization read failed");
        };

        AppLogger.DrainBufferedLines();
        try
        {
            await new LocalDataService(_fixture.DuckDb).GetRecommendationsAsync(TestDataSeeder.TestServerId, "", "", 10000m);
        }
        finally
        {
            QueryLogger.QueryStartedForTests.Value = null;
        }

        var lines = AppLogger.DrainBufferedLines();
        Assert.Equal(1, started.Count(context => context == UtilizationContext));
        foreach (var label in new[] { "CPU right-sizing", "Memory right-sizing", "VM right-sizing" })
        {
            Assert.Single(lines, line => line.Contains($"Recommendation check failed ({label}): utilization read failed", StringComparison.Ordinal));
        }
    }
}
