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
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using ModelContextProtocol;
using ModelContextProtocol.Client;
using ModelContextProtocol.Extensions.Tasks;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #9563, over real HTTP: the registration both hosts call (<c>McpTasks.WithOwnedTasks</c>) serves a long tool as an MCP Task to a client that
/// sends the Tasks extension and as a plain call to any other. The host is the SDK's own over Kestrel with the production registration, and the
/// tools are stand-ins, so what these tests judge is the task lifecycle: the handle, the result, cancellation, the caller scope and the stop.
/// </summary>
public sealed class McpTasksTests
{
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(30);
    private const string CallerHeader = "X-Test-Caller";
    private const string ProbeHeader = "X-Test-Probe";

    private sealed class TestHost : IAsyncDisposable
    {
        public required WebApplication App { get; init; }
        public required Uri Endpoint { get; init; }
        public async ValueTask DisposeAsync() => await App.DisposeAsync();
    }

    private static async Task<TestHost> StartHostAsync(bool pinContext = false, bool productionOwner = false, Action? beforePin = null)
    {
        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        builder.Logging.ClearProviders();
        builder.Services.AddHttpContextAccessor();
        if (productionOwner)
        {
            /* The level a request is served at, resolved per request the way the Darling host does (#7023). */
            DarlingMcpHostService.RegisterDataDetail(builder.Services, McpDataDetail.Full);
        }

        if (pinContext)
        {
            builder.Services.Replace(ServiceDescriptor.Singleton<IHttpContextAccessor, DarlingMcpTaskContext.PinnableHttpContextAccessor>());
        }

        /* The stand-in tools close over these: McpServerTool.Create binds a parameter as a client argument, not a service, unless it is told the host's services. */
        var signals = new TestHostSignals();
        builder.Services.AddSingleton(signals);
        IHttpContextAccessor? accessor = null;

        static string CallerOf(MessageContext context) =>
            context.Services?.GetService<IHttpContextAccessor>()?.HttpContext?.Request.Headers[CallerHeader].ToString() ?? "";

        builder.Services
            .AddMcpServer(options => options.ToolCollection =
            [
                /* Holds until the test releases it, and says when its token fired. The work of a long tool. */
                McpServerTool.Create(
                    async (CancellationToken cancellationToken) =>
                    {
                        signals.Started.TrySetResult();
                        try
                        {
                            await signals.Release.Task.WaitAsync(cancellationToken);
                        }
                        catch (OperationCanceledException)
                        {
                            signals.Stopped.TrySetResult();
                            throw;
                        }

                        return "held-result";
                    },
                    new McpServerToolCreateOptions { Name = "held" }),
                McpServerTool.Create(() => "quick-result", new McpServerToolCreateOptions { Name = "quick" }),
                /* Reads the caller's header through the accessor, after the test releases it: for a task, after the request that made it ended. */
                McpServerTool.Create(
                    async (CancellationToken cancellationToken) =>
                    {
                        signals.Started.TrySetResult();
                        await signals.Release.Task.WaitAsync(cancellationToken);
                        return "probe:" + (accessor!.HttpContext?.Request.Headers[ProbeHeader].ToString() ?? "no-context");
                    },
                    new McpServerToolCreateOptions { Name = "probe" }),
                /* Long, but not served as a task: a client that sends the Tasks extension still gets the plain answer. */
                McpServerTool.Create(() => "other-result", new McpServerToolCreateOptions { Name = "other" }),
            ])
            .WithHttpTransport(options => options.Stateless = true)
            .WithOwnedTasks(
                new HashSet<string>(StringComparer.Ordinal) { "held", "quick", "probe" },
                productionOwner ? DarlingMcpTaskContext.CallerOf : CallerOf,
                pinContext ? DarlingMcpTaskContext.Capture : null,
                pinContext
                    ? (request, captured) =>
                    {
                        beforePin?.Invoke();
                        return DarlingMcpTaskContext.Pin(request, captured);
                    }
                    : null);

        var app = builder.Build();
        accessor = app.Services.GetRequiredService<IHttpContextAccessor>();
        app.MapMcp();
        await app.StartAsync();

        return new TestHost { App = app, Endpoint = new Uri(app.Urls.First()) };
    }

    /// <summary>One shared set of signals per test host, resolved by the stand-in tools as a service.</summary>
    private sealed class TestHostSignals
    {
        public TaskCompletionSource Started { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Stopped { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private static TestHostSignals SignalsOf(TestHost host) => host.App.Services.GetRequiredService<TestHostSignals>();

    /// <summary>A client for <paramref name="caller"/>. With tasks it declares the Tasks extension in its session capabilities, the way a client that supports Tasks does.</summary>
    private static Task<McpClient> ClientAsync(TestHost host, string caller, bool withTasks, string? probe = null, string? detail = null)
    {
        var headers = new Dictionary<string, string> { [CallerHeader] = caller };
        if (detail is not null)
        {
            headers[DarlingMcpTokenSet.DataDetailHeader] = detail;
        }

        if (probe is not null)
        {
            headers[ProbeHeader] = probe;
        }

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
            new HttpClientTransport(new HttpClientTransportOptions { Endpoint = host.Endpoint, AdditionalHeaders = headers }), options);
    }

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

    private static string TextOf(CallToolResult result) => Assert.IsType<TextContentBlock>(Assert.Single(result.Content)).Text;

    private static string TextOf(CompletedTaskResult completed) =>
        TextOf(completed.Result.Deserialize<CallToolResult>(McpJsonUtilities.DefaultOptions)!);

    [Fact]
    public async Task ATaskResult_IsTheResultOfTheSynchronousCall()
    {
        await using var host = await StartHostAsync();
        await using var plain = await ClientAsync(host, "a", withTasks: false);
        await using var tasks = await ClientAsync(host, "a", withTasks: true);

        var synchronous = TextOf(await plain.CallToolAsync("quick", cancellationToken: TestContext.Current.CancellationToken));

        var answer = await tasks.CallToolAsTaskAsync(new CallToolRequestParams { Name = "quick" }, TestContext.Current.CancellationToken);
        Assert.True(answer.IsTask, "a client that sent the Tasks extension gets a task handle");
        Assert.Equal(McpTaskStatus.Working, answer.TaskCreated!.Status);
        Assert.Equal((TimeSpan?)McpTasks.FinishedResultLifetime, answer.TaskCreated.TimeToLive);
        Assert.Equal((int)McpTasks.PollInterval.TotalMilliseconds, answer.TaskCreated.PollIntervalMs);

        var finished = await UntilFinishedAsync(tasks, answer.TaskCreated.TaskId);
        Assert.Equal(synchronous, TextOf(Assert.IsType<CompletedTaskResult>(finished)));
    }

    [Fact]
    public async Task AClientWithoutTasks_GetsTheSynchronousResult_AndSoDoesAToolOutsideTheTaskSet()
    {
        await using var host = await StartHostAsync();
        await using var plain = await ClientAsync(host, "a", withTasks: false);
        await using var tasks = await ClientAsync(host, "a", withTasks: true);

        Assert.Equal("quick-result", TextOf(await plain.CallToolAsync("quick", cancellationToken: TestContext.Current.CancellationToken)));

        var other = await tasks.CallToolAsTaskAsync(new CallToolRequestParams { Name = "other" }, TestContext.Current.CancellationToken);
        Assert.False(other.IsTask, "a tool outside the task set answers in the call");
        Assert.Equal("other-result", TextOf(other.Result!));
    }

    [Fact]
    public async Task TasksCancel_CancelsTheToolsToken_AndTheWorkStops()
    {
        await using var host = await StartHostAsync();
        var signals = SignalsOf(host);
        await using var client = await ClientAsync(host, "a", withTasks: true);

        var answer = await client.CallToolAsTaskAsync(new CallToolRequestParams { Name = "held" }, TestContext.Current.CancellationToken);
        Assert.True(answer.IsTask);
        await signals.Started.Task.WaitAsync(Limit, TestContext.Current.CancellationToken);

        await client.CancelTaskAsync(answer.TaskCreated!.TaskId, TestContext.Current.CancellationToken);

        await signals.Stopped.Task.WaitAsync(Limit, TestContext.Current.CancellationToken);
        Assert.IsType<CancelledTaskResult>(await client.GetTaskAsync(answer.TaskCreated.TaskId, TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task AnotherCaller_CannotReadOrCancelATask_AndSeesItAsUnknown()
    {
        await using var host = await StartHostAsync();
        var signals = SignalsOf(host);
        await using var owner = await ClientAsync(host, "owner", withTasks: true);
        await using var other = await ClientAsync(host, "other", withTasks: true);

        var answer = await owner.CallToolAsTaskAsync(new CallToolRequestParams { Name = "held" }, TestContext.Current.CancellationToken);
        var taskId = answer.TaskCreated!.TaskId;
        await signals.Started.Task.WaitAsync(Limit, TestContext.Current.CancellationToken);

        var unknownId = Guid.NewGuid().ToString("N");
        var readOther = await Assert.ThrowsAsync<McpProtocolException>(async () => await other.GetTaskAsync(taskId, TestContext.Current.CancellationToken));
        var readUnknown = await Assert.ThrowsAsync<McpProtocolException>(async () => await other.GetTaskAsync(unknownId, TestContext.Current.CancellationToken));
        Assert.Equal(McpErrorCode.InvalidParams, readOther.ErrorCode);
        Assert.Equal(readUnknown.Message.Replace(unknownId, "<id>"), readOther.Message.Replace(taskId, "<id>"));

        /* The SDK answers a cancel of any id with success: here another caller's id, and an id no one holds, are both unknown. */
        await Assert.ThrowsAsync<McpProtocolException>(async () => await other.CancelTaskAsync(taskId, TestContext.Current.CancellationToken));
        await Assert.ThrowsAsync<McpProtocolException>(async () => await other.CancelTaskAsync(unknownId, TestContext.Current.CancellationToken));

        /* The refused cancel did not stop the owner's work, and the owner still reads it. */
        Assert.False(signals.Stopped.Task.IsCompleted);
        Assert.IsType<WorkingTaskResult>(await owner.GetTaskAsync(taskId, TestContext.Current.CancellationToken));

        signals.Release.TrySetResult();
        Assert.Equal("held-result", TextOf(Assert.IsType<CompletedTaskResult>(await UntilFinishedAsync(owner, taskId))));
    }

    [Fact]
    public async Task StoppingTheHost_CancelsARunningTask()
    {
        await using var host = await StartHostAsync();
        var signals = SignalsOf(host);
        await using var client = await ClientAsync(host, "a", withTasks: true);

        var answer = await client.CallToolAsTaskAsync(new CallToolRequestParams { Name = "held" }, TestContext.Current.CancellationToken);
        Assert.True(answer.IsTask);
        await signals.Started.Task.WaitAsync(Limit, TestContext.Current.CancellationToken);

        await host.App.StopAsync(TestContext.Current.CancellationToken);

        await signals.Stopped.Task.WaitAsync(Limit, TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task ATask_IsServedAsItsCaller_AfterItsRequestHasEnded()
    {
        await using var host = await StartHostAsync(pinContext: true);
        var signals = SignalsOf(host);
        await using var plain = await ClientAsync(host, "a", withTasks: false, probe: "caller-detail");
        await using var tasks = await ClientAsync(host, "a", withTasks: true, probe: "caller-detail");

        /* The task starts and waits. The test makes a second request, so the one that made the task has ended, then lets the tool read the
           caller's header: a task served with no context would read none. */
        var answer = await tasks.CallToolAsTaskAsync(new CallToolRequestParams { Name = "probe" }, TestContext.Current.CancellationToken);
        Assert.True(answer.IsTask);
        await signals.Started.Task.WaitAsync(Limit, TestContext.Current.CancellationToken);
        Assert.Equal("quick-result", TextOf(await plain.CallToolAsync("quick", cancellationToken: TestContext.Current.CancellationToken)));
        signals.Release.TrySetResult();
        var finished = await UntilFinishedAsync(tasks, answer.TaskCreated!.TaskId);

        var synchronous = TextOf(await plain.CallToolAsync("probe", cancellationToken: TestContext.Current.CancellationToken));
        Assert.Equal("probe:caller-detail", synchronous);
        Assert.Equal(synchronous, TextOf(Assert.IsType<CompletedTaskResult>(finished)));
    }

    [Fact]
    public async Task ATask_RunsAsItsCaller_WhenItsRequestEndsAsTheTaskStarts()
    {
        /* #13300: the task gets its request's context from the accessor just as the web host clears that context. */
        using var answered = new ManualResetEventSlim();
        IHttpContextAccessor? accessor = null;
        await using var host = await StartHostAsync(pinContext: true, beforePin: () =>
        {
            answered.Wait(Limit);
            var ended = new DefaultHttpContext();
            ended.Uninitialize();
            accessor!.HttpContext = ended;
        });
        accessor = host.App.Services.GetRequiredService<IHttpContextAccessor>();
        SignalsOf(host).Release.TrySetResult();
        await using var tasks = await ClientAsync(host, "a", withTasks: true, probe: "caller-detail");

        var answer = await tasks.CallToolAsTaskAsync(new CallToolRequestParams { Name = "probe" }, TestContext.Current.CancellationToken);
        Assert.True(answer.IsTask);
        answered.Set();

        var finished = await UntilFinishedAsync(tasks, answer.TaskCreated!.TaskId);
        Assert.Equal("probe:caller-detail", TextOf(Assert.IsType<CompletedTaskResult>(finished)));
    }

    [Fact]
    public async Task ATask_MadeAtFullDetail_IsUnknownToARequestServedAtMetadataOnly()
    {
        /* #9563: the owner key carries the served detail level, so the front door's narrowing header cannot read back a full-detail result. */
        await using var host = await StartHostAsync(productionOwner: true);
        var signals = SignalsOf(host);
        await using var full = await ClientAsync(host, "a", withTasks: true);
        await using var narrowed = await ClientAsync(host, "a", withTasks: true, detail: "metadataOnly");

        var answer = await full.CallToolAsTaskAsync(new CallToolRequestParams { Name = "held" }, TestContext.Current.CancellationToken);
        var taskId = answer.TaskCreated!.TaskId;
        await signals.Started.Task.WaitAsync(Limit, TestContext.Current.CancellationToken);
        signals.Release.TrySetResult();
        Assert.Equal("held-result", TextOf(Assert.IsType<CompletedTaskResult>(await UntilFinishedAsync(full, taskId))));

        var unknownId = Guid.NewGuid().ToString("N");
        var readNarrowed = await Assert.ThrowsAsync<McpProtocolException>(async () => await narrowed.GetTaskAsync(taskId, TestContext.Current.CancellationToken));
        var readUnknown = await Assert.ThrowsAsync<McpProtocolException>(async () => await narrowed.GetTaskAsync(unknownId, TestContext.Current.CancellationToken));
        Assert.Equal(readUnknown.ErrorCode, readNarrowed.ErrorCode);
        await Assert.ThrowsAsync<McpProtocolException>(async () => await narrowed.CancelTaskAsync(taskId, TestContext.Current.CancellationToken));
    }
}
