/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Linq;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10413: pins V336 (<c>collect.plan_correction.carried_from</c>): the rung's name at its version. The upgrade
/// path that builds the column through the ladder, and the fresh path that generates it, run in
/// <c>DarlingPlanCorrectionLiveMigrationTests</c>, and the writer's placement of the value is in Lite.Tests'
/// <c>PlanCorrectionCollectorDefinitionTests</c>.
/// </summary>
public sealed class PlanCorrectionCarriedFromRungTests
{
    [Fact]
    public void MigrationRung_IsRegisteredAtV336()
    {
        var rung = PgMigrations.Scripts.Single(m => m.Version == PlanCorrectionCarriedFrom.Version);
        Assert.Equal("plan-correction-carried-from", rung.Name);
    }
}
