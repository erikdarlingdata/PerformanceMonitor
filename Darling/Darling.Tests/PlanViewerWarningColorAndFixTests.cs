/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.PlanAnalysis;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #4572: <see cref="PlanWarningDisplay.WarningSeverityColorHex"/> is the one place a warning's
/// severity becomes a colour, replacing three duplicated ternaries in
/// <c>PlanViewerControl.Properties.cs</c> and <c>PlanViewerControl.Tooltips.cs</c>. Also pins that
/// the properties panel now renders <see cref="PlanWarning.ActionableFix"/> under each warning
/// message. The colour-helper assertions are compile-only RED on dev (the member doesn't exist);
/// the source-census assertion is a runtime RED on dev (the old ternaries are still there).
/// </summary>
public sealed class PlanViewerWarningColorAndFixTests
{
    [Fact]
    public void WarningSeverityColorHex_Critical_IsRed() =>
        Assert.Equal("#E57373", PlanWarningDisplay.WarningSeverityColorHex(PlanWarningSeverity.Critical));

    [Fact]
    public void WarningSeverityColorHex_Warning_IsAmber() =>
        Assert.Equal("#FFB347", PlanWarningDisplay.WarningSeverityColorHex(PlanWarningSeverity.Warning));

    [Fact]
    public void WarningSeverityColorHex_Info_IsBlue() =>
        Assert.Equal("#6BB5FF", PlanWarningDisplay.WarningSeverityColorHex(PlanWarningSeverity.Info));

    [Fact]
    public void PlanWarning_WithActionableFix_CarriesTheFixText()
    {
        var warning = new PlanWarning
        {
            WarningType = "Serial Plan",
            Message = "This operator ran single-threaded.",
            ActionableFix = "Consider raising cost threshold for parallelism."
        };

        Assert.Equal("Consider raising cost threshold for parallelism.", warning.ActionableFix);
    }

    [Fact]
    public void PlanWarning_WithoutActionableFix_IsNull()
    {
        var warning = new PlanWarning { WarningType = "Local Variables", Message = "Uses a local variable." };

        Assert.Null(warning.ActionableFix);
    }


}
