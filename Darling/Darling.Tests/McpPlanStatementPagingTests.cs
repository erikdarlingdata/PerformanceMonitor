/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Text.Json;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;
using Plans = Darling.Tests.McpPlanWarningGroupsTests;

namespace Darling.Tests;

/// <summary>#12847: statement_offset pages through every statement of a plan that is over the response budget.</summary>
public sealed class McpPlanStatementPagingTests
{
    [Fact]
    public void FollowingNextStatementOffset_ReturnsEveryStatementOnce_WithItsWarnings_AndWholePlanTotals()
    {
        /* The filter's time limit is measured on a clock that stands still, so a busy machine cannot run it out (#13212). */
        using var still = SensitiveStatements.UseReadClock(static () => TimeSpan.Zero);
        var longText = new string('x', 2400);
        var plan = Plans.Plan(Enumerable.Range(1, 40)
            .Select(i => Plans.Statement(i, $"SELECT {i} {longText}", i % 3 == 0 ? Plans.ComputeScalar(0, new[] { "fn_price" }, Plans.ConstantScan(1)) : Plans.ConstantScan(0)))
            .ToArray());

        var seen = new List<int>();
        var warnings = 0;
        var offset = 0;
        while (true)
        {
            var reply = DarlingMcpPlanTools.AnalyzePlanXml(plan, statement_offset: offset);
            Assert.True(Encoding.UTF8.GetByteCount(reply) <= McpResponseBudget.DefaultBytes);
            using var doc = JsonDocument.Parse(reply);
            var root = doc.RootElement;
            Assert.Equal(40, root.GetProperty("statement_count").GetInt32());
            Assert.Equal(13, root.GetProperty("total_warnings").GetInt32());

            var page = root.GetProperty("statements").EnumerateArray().ToList();
            var ordinals = page.Select(s => s.GetProperty("statement_ordinal").GetInt32()).ToList();
            Assert.NotEmpty(ordinals);
            Assert.Equal(ordinals.OrderBy(o => o), ordinals);
            seen.AddRange(ordinals);
            warnings += page.Sum(s => s.GetProperty("warnings").GetArrayLength());

            if (!root.TryGetProperty("next_statement_offset", out var next))
                break;
            Assert.Equal(offset + page.Count, next.GetInt32());
            offset = next.GetInt32();
        }

        Assert.Equal(Enumerable.Range(1, 40), seen.OrderBy(o => o));
        Assert.Equal(13, warnings);

        using var refused = JsonDocument.Parse(DarlingMcpPlanTools.AnalyzePlanXml(plan, statement_offset: -1));
        Assert.False(refused.RootElement.TryGetProperty("statements", out _));
    }

    [Fact]
    public void TwoStatementsOverTheBudgetTogether_ReturnEveryWarningGroupOnce_ByFollowingTheOffsets()
    {
        /* The filter's time limit is measured on a clock that stands still, so a busy machine cannot run it out (#13212). */
        using var still = SensitiveStatements.UseReadClock(static () => TimeSpan.Zero);
        /* Each statement has more than half the budget in warnings, and fits it alone. */
        var plan = Plans.Plan(Enumerable.Range(1, 2)
            .Select(i => Plans.Statement(i, $"SELECT {i}", Plans.ComputeScalar(0, Enumerable.Range(0, 45).Select(f => $"fn_{i}_{f:00}"), Plans.ConstantScan(1))))
            .ToArray());

        var statements = new List<int>();
        var groups = new List<string>();
        var total = 0;
        int? offset = 0;
        while (offset is { } at)
        {
            using var doc = JsonDocument.Parse(DarlingMcpPlanTools.AnalyzePlanXml(plan, statement_offset: at));
            total = doc.RootElement.GetProperty("total_warnings").GetInt32();
            foreach (var statement in doc.RootElement.GetProperty("statements").EnumerateArray())
            {
                statements.Add(statement.GetProperty("statement_ordinal").GetInt32());
                groups.AddRange(statement.GetProperty("warnings").EnumerateArray().Select(w => statements[^1] + w.GetProperty("message").GetString()));
            }

            offset = doc.RootElement.TryGetProperty("next_statement_offset", out var next) ? next.GetInt32() : null;
        }

        Assert.Equal(new[] { 1, 2 }, statements.OrderBy(s => s));
        Assert.Equal(total, groups.Distinct().Count());
        Assert.Equal(total, groups.Count);
    }
}
