/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.ComponentModel;
using System.Diagnostics;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Hosting;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// The web's Database States and Collector Schedules editors (#12805): the shipped page is run by node
/// (<c>web-schedule-editors-harness.mjs</c>), and the write routes are asked as a read-only sign-in.
/// </summary>
public sealed class WebScheduleEditorsBehaviourTests
{
    private static JsonElement Run(string scenario)
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "web-schedule-editors-harness.mjs"));
        psi.ArgumentList.Add(PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js"));
        psi.ArgumentList.Add(scenario);
        Process proc;
        try
        {
            proc = Process.Start(psi)!;
        }
        catch (Win32Exception)
        {
            Assert.Skip("Node is not installed, so the shipped page script cannot be run.");
            return default;
        }

        using (proc)
        {
            var error = proc.StandardError.ReadToEndAsync();
            var output = proc.StandardOutput.ReadToEnd().Trim();
            if (!proc.WaitForExit(20000))
            {
                proc.Kill(entireProcessTree: true);
                Assert.Fail("the schedule editors harness did not finish in 20 s for scenario " + scenario);
            }

            Assert.True(proc.ExitCode == 0, "the schedule editors harness failed for scenario " + scenario + ": " + error.Result);
            using var doc = JsonDocument.Parse(output);
            return doc.RootElement.Clone();
        }
    }

    private static string[] Texts(JsonElement list) => list.EnumerateArray().Select(e => e.GetString()!).ToArray();

    [Fact]
    public void DatabaseStates_DrawsTheGrid_SavesTheChangedState_AndResets()
    {
        var page = Run("states");

        Assert.Equal(["Database", "Last Known State", "Expected State", "Source", ""], Texts(page.GetProperty("headers")));
        Assert.Equal(["Sales", "RESTORING"], Texts(page.GetProperty("cells")));
        Assert.Equal("ONLINE", page.GetProperty("expected").GetString());

        var sent = page.GetProperty("sent").EnumerateArray().ToArray();
        Assert.Equal(2, sent.Length);
        Assert.Equal("{\"server_name\":\"SRV1\",\"database_name\":\"Sales\",\"expected_state\":\"RESTORING\"}", sent[0].GetProperty("body").GetRawText());
        Assert.Equal("{\"server_name\":\"SRV1\",\"database_name\":\"Sales\",\"reset\":true}", sent[1].GetProperty("body").GetRawText());
    }

    [Fact]
    public void CollectorSchedules_SendsOnlyTheChangedCell_FiltersDisabled_AndAsksBeforeApplyingToAll()
    {
        var page = Run("schedules");

        Assert.Equal(["query_store"], Texts(page.GetProperty("shown")));
        var sent = page.GetProperty("sent").EnumerateArray().ToArray();
        Assert.Equal(2, sent.Length);
        Assert.Equal("{\"changes\":[{\"collector\":\"wait_stats\",\"frequency_minutes\":5}]}", sent[0].GetProperty("body").GetRawText());
        Assert.Equal("/api/collector-schedules/apply-default-to-all", sent[1].GetProperty("url").GetString());
        Assert.StartsWith("Reset EVERY server to the fleet-wide default schedule?", Assert.Single(Texts(page.GetProperty("asked"))), StringComparison.Ordinal);
    }

    [Fact]
    public async Task TheWriteRoutes_Answer403ToASignInWithoutTheAdminRole()
    {
        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseTestServer();
        builder.Logging.ClearProviders();
        await using var app = builder.Build();
        app.Use((context, next) =>
        {
            context.Items[DarlingWebSeat.HttpContextItemKey] = new DarlingWebSeat("vi", false);
            return next(context);
        });
        await using var unreachable = NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Username=none;Database=none");
        DarlingWebEndpoints.MapScheduleAndStateEditors(app, unreachable, NullLogger.Instance);
        await app.StartAsync(TestContext.Current.CancellationToken);
        using var client = app.GetTestClient();

        foreach (var (method, url) in new[]
        {
            (HttpMethod.Put, "/api/database-states"), (HttpMethod.Put, "/api/collector-schedules"),
            (HttpMethod.Post, "/api/collector-schedules/reset"), (HttpMethod.Post, "/api/collector-schedules/apply-default-to-all"),
        })
        {
            using var request = new HttpRequestMessage(method, url) { Content = new StringContent("{}", Encoding.UTF8, "application/json") };
            using var response = await client.SendAsync(request, TestContext.Current.CancellationToken);
            Assert.Equal(HttpStatusCode.Forbidden, response.StatusCode);
        }
    }
}
