/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// An Azure SQL Database logical server's <c>master</c> has no service objective to resize, so FinOps gives it no
/// right-sizing advice and no provisioning verdict.
/// </summary>
public sealed class NoServiceObjectiveToResizeTests
{
    [Theory]
    [InlineData(5, "Azure SQL Database (System)", true)]
    [InlineData(5, "Azure SQL Database (General Purpose)", false)]
    [InlineData(5, "Azure SQL Database (Hyperscale)", false)]
    [InlineData(5, null, false)]
    [InlineData(5, "System", false)]
    [InlineData(2, "Azure SQL Database (System)", false)]
    [InlineData(null, "Azure SQL Database (System)", false)]
    [InlineData(2, "Enterprise Edition (System)", false)]
    public void Predicate_IsTrueOnlyForEdition5WithTheSystemDatabaseEdition(int? engineEdition, string? edition, bool expected) =>
        Assert.Equal(expected, ServerHardwareScope.IsLogicalServerMaster(engineEdition, edition));

    [Fact]
    public void CpuRightSizingRecommendation_StandsDownForNotApplicable_AndAdvisesForOverProvisioned()
    {
        var row = new UtilizationEfficiencyRow
        {
            ProvisioningStatus = ProvisioningVerdict.NotApplicable,
            AvgCpuPct = 2m,
            MaxCpuPct = 10,
            P95CpuPct = 5m,
            CpuCount = 32,
            EngineEdition = 5,
        };
        Assert.Null(ViewerDataService.BuildCpuRightSizingRecommendation(row, 0m));

        row.ProvisioningStatus = ProvisioningVerdict.OverProvisioned;
        Assert.NotNull(ViewerDataService.BuildCpuRightSizingRecommendation(row, 0m));
    }

    [Fact]
    public void ProvisioningTrendRow_ShowsNotApplicableAsTheCardDoes()
    {
        Assert.Equal(ProvisioningVerdict.NotApplicableLabel, new ProvisioningTrendRow { Status = ProvisioningVerdict.NotApplicable }.StatusDisplay);
        Assert.Equal("OVER PROVISIONED", new ProvisioningTrendRow { Status = ProvisioningVerdict.OverProvisioned }.StatusDisplay);
    }


}
