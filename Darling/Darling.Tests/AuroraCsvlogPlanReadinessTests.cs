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
using System.Text.Json;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12048: on an Aurora target the plan capture readiness check said plan attribution was an engine limit with no step to take. From PostgreSQL 14
/// the step exists: <c>log_destination</c> is a dynamic parameter, and the plan reader takes the query id from the csvlog record's own column, so no
/// <c>%Q</c> in <c>log_line_prefix</c> is needed. The collector's statement runs on a real PostgreSQL with the settings it judges swapped for
/// literals, as <see cref="PgPlanAttributionAuroraEngineLimitTests"/> does, and the Aurora flag on the target.
///
/// <para>Every case swaps the version literal, the way <see cref="PgPlanCaptureReadinessStructuredLogLiveTests"/> does, so none depends on the test
/// server's own version: the first PostgreSQL 14 number for the 14-or-later cases and a PostgreSQL 13 number for the before-14 ones. The plan route itself is
/// covered without a server by <see cref="AuroraCsvlogPlanRouteTests"/>. The class skips without <c>DARLING_TEST_PG</c> and only reads settings
/// and catalogs.</para>
/// </summary>
[Collection("live-postgres")]
public sealed class AuroraCsvlogPlanReadinessTests
{
    private const string AuroraPrefix = "%t:%r:%u@%d:[%p]:";
    private const string UnreadablePrefix = "%u@%d ";
    private const string PgBefore14 = "130012";
    private const string Pg14 = "140000";
    private static readonly DateTime Now = new(2026, 12, 18, 12, 0, 0, DateTimeKind.Utc);

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static string Sql(string logDestination, string linePrefix, string versionNum)
    {
        var context = new CollectorContext
        {
            ServerId = 1,
            ServerName = "target-a",
            CollectionTime = new DateTime(2026, 12, 18, 1, 0, 0, DateTimeKind.Unspecified),
            Deltas = new CollectorDeltaCalculator(),
            Target = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, IsAurora = true },
        };

        var text = PgPlanCaptureReadinessCollector.Instance.BuildQuery(context).Text;
        var swaps = new List<(string From, string To)>
        {
            ("current_setting('shared_preload_libraries', true)", "'pg_stat_statements,auto_explain'::text"),
            ("current_setting('auto_explain.log_min_duration', true)", "'10'::text"),
            ("current_setting('auto_explain.log_format', true)", "'json'::text"),
            ("current_setting('log_line_prefix', true)", "'" + linePrefix + "'::text"),
            ("current_setting('log_destination', true)", "'" + logDestination + "'::text"),
            ("current_setting('lc_messages', true)", "'C'::text"),
            ("current_setting('server_version_num', true)", "'" + versionNum + "'::text"),
        };

        foreach (var (from, to) in swaps)
        {
            Assert.Contains(from, text, StringComparison.Ordinal);
            text = text.Replace(from, to, StringComparison.Ordinal);
        }

        return text;
    }

    private static async Task<List<DarlingPgPlanCaptureReadinessReader.PgPlanCaptureReadinessRow>> RunAsync(
        string logDestination, string linePrefix, string versionNum)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a throwaway PostgreSQL to run the live readiness test.");

        var ct = TestContext.Current.CancellationToken;
        await using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await using var command = new NpgsqlCommand(Sql(logDestination, linePrefix, versionNum), connection);
        await using var reader = await command.ExecuteReaderAsync(ct);

        var rows = new List<DarlingPgPlanCaptureReadinessReader.PgPlanCaptureReadinessRow>();
        while (await reader.ReadAsync(ct))
        {
            rows.Add(new(reader.GetString(0), reader.GetBoolean(1), reader.GetString(2), reader.GetString(3), Now));
        }

        return rows;
    }

    private static DarlingPgPlanCaptureReadinessReader.PgPlanCaptureReadinessRow PlanAttribution(
        List<DarlingPgPlanCaptureReadinessReader.PgPlanCaptureReadinessRow> rows) => rows.Single(r => r.Facet == "plan_attribution");

    [Theory]
    [InlineData(AuroraPrefix)]
    [InlineData("%m:%r:%u@%d:[%p]:%l:%e:%s:%v:%x:%c:%q%a:")]
    public async Task AnAuroraTargetOnStderr_FromPostgres14_IsToldToListCsvlog_NotToChangeTheLogLinePrefix(string prefix)
    {
        var row = PlanAttribution(await RunAsync("stderr", prefix, Pg14));

        Assert.False(row.IsSatisfied);
        Assert.Equal(prefix, row.Observed);
        Assert.StartsWith("Set log_destination to csvlog", row.Detail, StringComparison.Ordinal);
        Assert.Contains("twice the space", row.Detail, StringComparison.Ordinal);
        Assert.Contains("Nothing to change in log_line_prefix", row.Detail, StringComparison.Ordinal);
        Assert.DoesNotContain("Add %Q", row.Detail, StringComparison.Ordinal);
        Assert.DoesNotContain("Put %Q", row.Detail, StringComparison.Ordinal);
        Assert.DoesNotContain("Engine limit", row.Detail, StringComparison.Ordinal);
        Assert.False(row.IsEngineLimit);
    }

    [Theory]
    [InlineData("csvlog")]
    [InlineData("stderr,csvlog")]
    public async Task AnAuroraTargetThatListsCsvlog_FromPostgres14_IsMet_WhateverItsLogLinePrefixSays(string destination)
    {
        var row = PlanAttribution(await RunAsync(destination, UnreadablePrefix, Pg14));

        Assert.True(row.IsSatisfied);
        Assert.DoesNotContain("Engine limit", row.Detail, StringComparison.Ordinal);
        Assert.False(row.IsEngineLimit);
    }

    [Fact]
    public async Task AnAuroraTargetOnStderr_BeforePostgres14_StaysAnEngineLimit_AndNamesTheUpgrade()
    {
        var row = PlanAttribution(await RunAsync("stderr", AuroraPrefix, PgBefore14));

        Assert.False(row.IsSatisfied);
        Assert.StartsWith(PgPlanCaptureReadinessCollector.AuroraPlanAttributionLimitPrefix, row.Detail, StringComparison.Ordinal);
        Assert.Contains("PostgreSQL 14 or later", row.Detail, StringComparison.Ordinal);
        Assert.Contains("Nothing to change in log_line_prefix", row.Detail, StringComparison.Ordinal);
        Assert.True(row.IsEngineLimit);
    }

    [Fact]
    public async Task AnAuroraTargetThatListsCsvlog_BeforePostgres14_IsUnmet_AndItsStepIsAnUpgradeNotAPrefixChange()
    {
        var row = PlanAttribution(await RunAsync("csvlog", AuroraPrefix, PgBefore14));

        Assert.False(row.IsSatisfied);
        Assert.Contains("upgrade", row.Detail, StringComparison.Ordinal);
        Assert.DoesNotContain("%Q", row.Detail, StringComparison.Ordinal);
        Assert.DoesNotContain("log_line_prefix", row.Detail, StringComparison.Ordinal);
        Assert.False(row.IsEngineLimit);
    }

    /// <summary>The same statement result, read by every surface that shows readiness: the MCP readiness answer and the plan read's precondition
    /// message list it as a step to take, and the Viewer's grid row and panel note read "no" and "not ready", never "engine limit".</summary>
    [Fact]
    public async Task AnAuroraTargetOnStderr_FromPostgres14_ReadsAsAStepToTake_OnTheMcpAndViewerSurfaces()
    {
        var rows = await RunAsync("stderr", AuroraPrefix, Pg14);
        var row = PlanAttribution(rows);

        using (var doc = JsonDocument.Parse(DarlingMcpPgPlanTools.BuildReadinessJson("srv", 24, rows, 25)))
        {
            var root = doc.RootElement;
            Assert.Contains("plan_attribution", root.GetProperty("unsatisfied_facets").EnumerateArray().Select(f => f.GetString()));
            Assert.Empty(root.GetProperty("engine_limited_facets").EnumerateArray());

            var facet = root.GetProperty("facets").EnumerateArray().Single(f => f.GetProperty("facet").GetString() == "plan_attribution");
            Assert.False(facet.GetProperty("engine_limit").GetBoolean());
            Assert.Equal(row.Detail, facet.GetProperty("detail").GetString());
        }

        var limited = rows.Where(r => r.IsEngineLimit).Select(r => r.Facet).ToHashSet(StringComparer.Ordinal);
        Assert.Empty(limited);

        using (var doc = JsonDocument.Parse(DarlingMcpPgPlanTools.PlanCaptureNotReadyStatus(new[] { "plan_attribution = " + AuroraPrefix }, engineLimited: limited.Count > 0)))
        {
            var message = doc.RootElement.GetProperty("message").GetString()!;
            Assert.Equal("precondition", doc.RootElement.GetProperty("status").GetString());
            Assert.Contains("plan_attribution =", message, StringComparison.Ordinal);
            Assert.DoesNotContain("engine limit", message, StringComparison.Ordinal);
        }

        Assert.Equal("no", PgDisplay.PlanCapture(row).Satisfied);

        var note = ViewerServerTab.PlanCaptureReadinessNote(rows.Select(r => (r.Facet, r.IsSatisfied)).ToList(), limited);
        Assert.Contains("query ids in the log", note.Text, StringComparison.Ordinal);
        Assert.DoesNotContain("Aurora engine limit", note.Text, StringComparison.Ordinal);
    }
}
