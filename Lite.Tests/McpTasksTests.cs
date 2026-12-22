/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using ModelContextProtocol;
using ModelContextProtocol.Client;
using ModelContextProtocol.Extensions.Tasks;
using ModelContextProtocol.Protocol;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #9563, over real HTTP and Lite's REAL MCP registration: <c>analyze_server</c> is served as an MCP Task to a client that sends the Tasks
/// extension, with the payload the synchronous call returns, and a task is readable only by the caller that made it. The server holds no
/// history, so the call answers <c>insufficient_data</c> at once. The lifecycle (cancel, stop) is the shared code Darling's tests drive.
/// </summary>
public sealed class McpTasksTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(30);
    private readonly string _tempDir;
    private readonly SharedDuckDbFixture _fixture;
    private readonly ServerManager _serverManager;

    public McpTasksTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _fixture = fixture;
        _tempDir = Path.Combine(Path.GetTempPath(), "McpTasksTests_" + Guid.NewGuid().ToString("N")[..8]);
        var configDir = Path.Combine(_tempDir, "config");
        Directory.CreateDirectory(configDir);
        _serverManager = new ServerManager(configDir);
        _serverManager.AddServer(new ServerConnection { ServerName = "TestServer", DisplayName = "TestServer" });
    }

    public void Dispose()
    {
        try { if (Directory.Exists(_tempDir)) Directory.Delete(_tempDir, recursive: true); }
        catch { /* best-effort cleanup */ }
    }

    private async Task<WebApplication> StartHostAsync()
    {
        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        builder.Logging.ClearProviders();
        McpHostService.RegisterMcpServer(builder.Services, allowWrites: false);
        builder.Services.AddSingleton(new AnalysisService(_fixture.DuckDb));
        builder.Services.AddSingleton(_serverManager);
        var app = builder.Build();
        app.MapMcp();
        await app.StartAsync();
        return app;
    }

    private static Task<McpClient> ClientAsync(WebApplication app, string token, bool withTasks)
    {
        /* The default 5 s discover probe falls back to initialize on a busy machine, and that protocol version has no tasks:
           the call then answers in place, with no task handle. */
        var options = new McpClientOptions { DiscoverProbeTimeout = Timeout.InfiniteTimeSpan };
        if (withTasks)
        {
            options.Capabilities = new ClientCapabilities
            {
                Extensions = new Dictionary<string, object> { [TasksProtocol.ExtensionId] = new JsonObject() },
            };
        }

        return McpClient.CreateAsync(
            new HttpClientTransport(new HttpClientTransportOptions
            {
                Endpoint = new Uri(app.Urls.First()),
                AdditionalHeaders = new Dictionary<string, string> { ["Authorization"] = "Bearer " + token },
            }),
            options);
    }

    private static string TextOf(CallToolResult result) => Assert.IsType<TextContentBlock>(Assert.Single(result.Content)).Text;

    private static async Task<GetTaskResult> UntilFinishedAsync(McpClient client, string taskId)
    {
        using var timeout = new CancellationTokenSource(Limit);
        while (true)
        {
            var status = await client.GetTaskAsync(taskId, timeout.Token);
            if (status is not WorkingTaskResult)
            {
                return status;
            }

            await Task.Delay(20, timeout.Token);
        }
    }

    [Fact]
    public async Task AnalyzeServerAsATask_ReturnsThePayloadOfTheSynchronousCall()
    {
        await using var app = await StartHostAsync();
        await using var plain = await ClientAsync(app, "token-one", withTasks: false);
        await using var tasks = await ClientAsync(app, "token-one", withTasks: true);

        var synchronous = TextOf(await plain.CallToolAsync("analyze_server", cancellationToken: TestContext.Current.CancellationToken));
        Assert.Contains("insufficient_data", synchronous);

        var answer = await tasks.CallToolAsTaskAsync(new CallToolRequestParams { Name = "analyze_server" }, TestContext.Current.CancellationToken);
        Assert.True(answer.IsTask, "a client that sent the Tasks extension gets a task handle");
        Assert.Equal((int)McpTasks.PollInterval.TotalMilliseconds, answer.TaskCreated!.PollIntervalMs);

        var finished = Assert.IsType<CompletedTaskResult>(await UntilFinishedAsync(tasks, answer.TaskCreated!.TaskId));
        Assert.Equal(synchronous, TextOf(finished.Result.Deserialize<CallToolResult>(McpJsonUtilities.DefaultOptions)!));
    }

    /// <summary>
    /// compare_analysis is one of the three tools Lite serves as a task, as Darling does. Before it joined the list a task-mode call
    /// answered as a plain synchronous call, so the client got no task handle.
    /// </summary>
    [Fact]
    public async Task CompareAnalysisAsATask_IsAcceptedAsATaskAndFinishesWithTheSynchronousStatus()
    {
        await using var app = await StartHostAsync();
        await using var plain = await ClientAsync(app, "token-one", withTasks: false);
        await using var tasks = await ClientAsync(app, "token-one", withTasks: true);

        var synchronous = TextOf(await plain.CallToolAsync("compare_analysis", cancellationToken: TestContext.Current.CancellationToken));

        var answer = await tasks.CallToolAsTaskAsync(new CallToolRequestParams { Name = "compare_analysis" }, TestContext.Current.CancellationToken);
        Assert.True(answer.IsTask, "compare_analysis is served as a task to a client that sent the Tasks extension");

        var finished = Assert.IsType<CompletedTaskResult>(await UntilFinishedAsync(tasks, answer.TaskCreated!.TaskId));
        var taskText = TextOf(finished.Result.Deserialize<CallToolResult>(McpJsonUtilities.DefaultOptions)!);
        Assert.Equal(JsonNode.Parse(synchronous)!["status"]?.ToString(), JsonNode.Parse(taskText)!["status"]?.ToString());
    }

    [Fact]
    public async Task ATask_IsReadableOnlyByTheCallerThatMadeIt()
    {
        await using var app = await StartHostAsync();
        await using var owner = await ClientAsync(app, "token-one", withTasks: true);
        await using var other = await ClientAsync(app, "token-two", withTasks: true);

        var answer = await owner.CallToolAsTaskAsync(new CallToolRequestParams { Name = "analyze_server" }, TestContext.Current.CancellationToken);
        Assert.True(answer.IsTask);
        var taskId = answer.TaskCreated!.TaskId;

        var read = await Assert.ThrowsAsync<McpProtocolException>(async () => await other.GetTaskAsync(taskId, TestContext.Current.CancellationToken));
        Assert.Equal(McpErrorCode.InvalidParams, read.ErrorCode);
        await Assert.ThrowsAsync<McpProtocolException>(async () => await other.CancelTaskAsync(taskId, TestContext.Current.CancellationToken));

        Assert.IsType<CompletedTaskResult>(await UntilFinishedAsync(owner, taskId));
    }
}
