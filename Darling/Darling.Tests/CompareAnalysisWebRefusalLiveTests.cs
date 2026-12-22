/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the fact seeds its own scratch database, so nothing here shares rows with another test. */

/// <summary>
/// #11950 (follow-up of #11942): the <c>baseline_hours_back</c> refusal of <c>compare_analysis</c> names <c>hours_back</c> in its sentence
/// ("hours_back can be at most 84"). A web caller that sent <c>hours</c> must read the parameter it sent, while <c>baseline_hours_back</c>
/// stays as it is, and a caller that sent <c>hours_back</c> keeps the tool's own wording. Driven through the real <c>/api/read/compare_analysis</c> route.
/// </summary>
public sealed class CompareAnalysisWebRefusalLiveTests
{
    private const string ServerName = "darling-compare-refusal-11950";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);

    private static async Task<(int Status, string Parameter, string Message)> ReadAsync(NpgsqlDataSource ds, string query, CancellationToken ct)
    {
        var builder = WebApplication.CreateBuilder(new WebApplicationOptions
        {
            ContentRootPath = Path.Combine(RepoFile.Root, "Darling", "PerformanceMonitor.Darling.Service"),
            WebRootPath = "wwwroot",
        });
        builder.WebHost.UseTestServer();
        builder.Logging.ClearProviders();
        builder.Services.AddSingleton(ds);
        await using var app = builder.Build();
        FixedJudgeSweep.UseForNextMapAll();
        DarlingWebEndpoints.MapAll(app, ds, new CollectorRuntimeState(), new CapturingTestLogger());
        await app.StartAsync(ct);
        using var server = app.GetTestServer();
        var context = await server.SendAsync(request =>
        {
            request.Request.Method = "GET";
            request.Request.Path = "/api/read/compare_analysis";
            request.Request.QueryString = new QueryString("?server=" + ServerName + "&" + query);
            request.Request.Headers.Host = "localhost";
        });
        using var reader = new StreamReader(context.Response.Body);
        var body = await reader.ReadToEndAsync(ct);
        using var doc = JsonDocument.Parse(body);
        Assert.Equal("invalid", doc.RootElement.GetProperty("status").GetString());
        return (context.Response.StatusCode, doc.RootElement.GetProperty("hints").GetProperty("parameter").GetString()!, doc.RootElement.GetProperty("message").GetString()!);
    }

    [Fact]
    public async Task BaselineRefusal_ForACallerWhoSentHours_NamesHours_AndKeepsBaselineHoursBack()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live compare_analysis refusal test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using (var c = new NpgsqlConnection(scratch.ConnectionString))
        {
            await c.OpenAsync(ct);
            await PgMigrations.MigrateAsync(c, ct);
            await DarlingMcpTestData.RegisterServerAsync(c, ServerId, ServerName, ct);
        }

        await using var ds = NpgsqlDataSource.Create(scratch.ConnectionString);

        /* A caller of the web's hours reads hours, and the parameter it got wrong stays baseline_hours_back. */
        var web = await ReadAsync(ds, "hours=4&baseline_hours_back=200", ct);
        Assert.Equal("baseline_hours_back", web.Parameter);
        Assert.Contains("baseline_hours_back value '200'", web.Message, StringComparison.Ordinal);
        Assert.Contains("so hours can be at most 84", web.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("hours_back can", web.Message, StringComparison.Ordinal);

        /* The overlap refusal names both windows: its hours_back reads hours too, its baseline_hours_back does not change. */
        var overlap = await ReadAsync(ds, "hours=100&baseline_hours_back=150", ct);
        Assert.Equal("baseline_hours_back", overlap.Parameter);
        Assert.Contains("baseline_hours_back 150", overlap.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("2 x hours_back", overlap.Message, StringComparison.Ordinal);

        /* #12397: each route the refusal advises (an hours, with the baseline it goes with or the caller's own 150) is accepted by the validation. */
        var routes = McpToolAudit5633L3Tests.AdvisedRoutesIn(overlap.Message, 100, 150, "hours");
        Assert.Empty(McpToolAudit5633L3Tests.AdviceClausesWithoutAFigure(overlap.Message, "hours"));
        Assert.NotEmpty(routes);
        foreach (var (advisedHours, advisedBaseline) in routes)
        {
            Assert.True(McpToolAudit5633L3Tests.NextCallAccepts(advisedHours, advisedBaseline), $"route {advisedHours}/{advisedBaseline} is refused");
            Assert.False(McpToolAudit5633L3Tests.NextCallAccepts(advisedHours + 1, advisedBaseline), $"route {advisedHours}/{advisedBaseline} is not the largest hours");
        }

        Assert.Contains(routes, r => r.HoursBack == 75 && r.Baseline == 150);

        /* #12425: a baseline shorter than the hours is refused under baseline_hours_back, carries the caller's baseline and names no hour below zero. */
        var shorter = await ReadAsync(ds, "hours=100&baseline_hours_back=7", ct);
        Assert.Equal("baseline_hours_back", shorter.Parameter);
        var shorterNumbers = McpToolAudit5633L3Tests.NumbersIn(shorter.Message);
        Assert.Contains(7, shorterNumbers);
        Assert.DoesNotContain(shorterNumbers, n => n < 0);
        AssertEveryRouteIsAcceptedAndLargest(shorter.Message, 100, 7, (3, 7), (84, 168));

        /* #12455: within the limit the advice goes through the web rename too: every route names hours, and the next call accepts it with one more hour refused. */
        var within = await ReadAsync(ds, "hours=4&baseline_hours_back=5", ct);
        Assert.Equal("baseline_hours_back", within.Parameter);
        AssertEveryRouteIsAcceptedAndLargest(within.Message, 4, 5, (4, 8), (2, 5));

        /* A caller that sent hours_back gets the tool's own wording. */
        var mcpStyle = await ReadAsync(ds, "hours_back=4&baseline_hours_back=200", ct);
        Assert.Contains("so hours_back can be at most 84", mcpStyle.Message, StringComparison.Ordinal);
    }

    /// <summary>The refusal's routes, read under the web name hours, are exactly <paramref name="expected"/>, each accepted by the next call and not the largest hours plus one.</summary>
    private static void AssertEveryRouteIsAcceptedAndLargest(string message, int hours, int baseline, params (int Hours, int Baseline)[] expected)
    {
        Assert.Empty(McpToolAudit5633L3Tests.AdviceClausesWithoutAFigure(message, "hours"));
        var routes = McpToolAudit5633L3Tests.AdvisedRoutesIn(message, hours, baseline, "hours");
        Assert.Equal(expected.Length, routes.Count);
        foreach (var (advisedHours, advisedBaseline) in expected)
        {
            Assert.Contains(routes, r => r.HoursBack == advisedHours && r.Baseline == advisedBaseline);
        }

        foreach (var (advisedHours, advisedBaseline) in routes)
        {
            Assert.True(McpToolAudit5633L3Tests.NextCallAccepts(advisedHours, advisedBaseline), $"route {advisedHours}/{advisedBaseline} is refused");
            Assert.False(McpToolAudit5633L3Tests.NextCallAccepts(advisedHours + 1, advisedBaseline), $"route {advisedHours}/{advisedBaseline} is not the largest hours");
        }
    }
}
