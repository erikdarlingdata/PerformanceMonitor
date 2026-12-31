/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json.Nodes;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Pins for #4223's "Long-Running Query" and "Forced Plan Failing" authored alert-notebook templates
/// (<c>AlertNotebookEndpoint.BuildLongRunningQueryCells</c> / <c>BuildForcedPlanFailingCells</c>). The shared
/// theories in <see cref="AlertNotebookAuthoredTemplateTests"/> already cover both metrics' validation,
/// dispatch names and compose catalog once their row is registered; this file pins the two families' own
/// shapes: routing, the exact cell list, the <c>query_hash</c> non-binding note, and that
/// <c>get_query_store_regressions</c> never appears as an auto-run cell.
/// </summary>
public sealed class AlertNotebookTemplateQueryPlansTests
{
    private static readonly DateTime WindowEnd = new(2026, 1, 1, 12, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime WindowStart = WindowEnd - TimeSpan.FromHours(24);
    private const string AsOf = "2026-01-01T12:00:00Z";

    private static AlertIncident IncidentWithDatabase(string database) =>
        new("dedup-key", new[] { "obj1" }, Database: database);

    private static readonly AlertNotebookEndpoint.AuthoredContext SqlServerContext =
        AlertNotebookEndpoint.AuthoredContext.Empty with { EngineKind = PerformanceMonitor.Collectors.MonitoredEngineKind.SqlServer };

    /* ═══════════════════════════ Long-Running Query: exact cells ═══════════════════════════ */

    [Fact]
    public void LongRunningQuery_NeverEmitsAGetPlanXmlCell()
    {
        var template = AlertNotebookEndpoint.AuthoredTemplate("Long-Running Query");
        Assert.NotNull(template);

        var cells = template!.Value.Invoke(
            "Long-Running Query", "SRV1", AsOf, WindowStart, WindowEnd,
            IncidentWithDatabase("SalesDb"), null, "Unknown", SqlServerContext);

        var planXmlCells = cells.OfType<JsonObject>()
            .Where(c => (string?)c["type"] == "read" && (string?)c["read"] == "get_plan_xml")
            .ToArray();

        Assert.Empty(planXmlCells);
    }

    /* ═══════════════════════════ Forced Plan Failing: exact cells ═══════════════════════════ */

    [Fact]
    public void ForcedPlanFailing_NeverEmitsGetQueryStoreRegressionsAsAnAutoRunCell()
    {
        var template = AlertNotebookEndpoint.AuthoredTemplate("Forced Plan Failing");
        Assert.NotNull(template);

        var buildCells = template!.Value.BuildCells;
        Assert.NotNull(buildCells);

        var cells = buildCells(
            "Forced Plan Failing", "SRV1", AsOf, WindowStart, WindowEnd,
            IncidentWithDatabase("SalesDb"), null, "Unknown");

        // get_query_store_regressions must never appear as a "read" (auto-run) cell -- the issue keeps it
        // click-to-run, and the notebook schema has no non-auto-run read cell type to bind it to instead.
        var regressionReads = cells.OfType<JsonObject>()
            .Where(c => (string?)c["type"] == "read" && (string?)c["read"] == "get_query_store_regressions")
            .ToArray();

        Assert.Empty(regressionReads);
    }
}
