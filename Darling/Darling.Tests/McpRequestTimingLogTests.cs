/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Net;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/// <summary>
/// #10446: the two diagnostics that place a slow first byte. Each statement a slow read records carries its start as an offset from the
/// read's start, and the MCP request timing log writes one line per request through the real MCP pipeline when it is on.
/// </summary>
public sealed class McpRequestTimingLogTests
{
    private const string SourceName = "Darling.Tests.StatementStart10446";

    private static readonly ActivitySource s_source = new(SourceName);

    private static Activity StoppedStatement(string text, DateTime startUtc, TimeSpan duration)
    {
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == SourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
        };
        ActivitySource.AddActivityListener(listener);

        var activity = s_source.StartActivity("statement", ActivityKind.Client) ?? throw new InvalidOperationException("no activity");
        activity.SetStartTime(startUtc);
        activity.SetTag("db.query.text", text);
        activity.SetEndTime(startUtc + duration);
        activity.Stop();
        return activity;
    }

    [Fact]
    public void ARecordedSlowRead_CarriesEachStatementsStartOffset_InRunOrder()
    {
        var log = new SlowReadLog();
        using var opened = ReadScope.Open(null);
        var scope = opened.Scope;
        scope.CaptureStatements = true;
        ReadStatementCapture.Observe(scope, StoppedStatement("SELECT 1", scope.StartedUtc.AddMilliseconds(120), TimeSpan.FromMilliseconds(30)));
        ReadStatementCapture.Observe(scope, StoppedStatement("SELECT 2", scope.StartedUtc.AddMilliseconds(5310), TimeSpan.FromMilliseconds(1900)));

        log.Offer(scope, ReadSurface.Mcp, "route", ReadOutcome.Ok, 7300, null, null, null);
        Assert.True(log.TryRead(out var record));

        var stored = JsonNode.Parse(record!.StatementsJson)!.AsArray();
        Assert.Equal(120.0, (double)stored[0]!["start_ms"]!, 1);
        Assert.Equal(5310.0, (double)stored[1]!["start_ms"]!, 1);
        Assert.True((double)stored[0]!["start_ms"]! < (double)stored[1]!["start_ms"]!);

        /* get_slow_reads and the web page read the same shaped rows, so the field reaches them from here. */
        var shaped = DarlingMcpSlowReadTools.ShapeStatements(JsonNode.Parse(record.StatementsJson)!.AsArray(), fullDetail: true);
        var second = JsonNode.Parse(JsonSerializer.Serialize(shaped.Shown[1]))!;
        Assert.Equal(5310.0, (double)second["start_ms"]!, 1);
    }

    private static async Task<(TestServer Server, WebApplication App)> BuildServerAsync(McpRequestTimingLog? timingLog)
    {
        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseTestServer();
        builder.Logging.ClearProviders();

        var postgres = NpgsqlDataSource.Create("Host=localhost;Database=postgres;Username=darling");
        builder.Services.AddSingleton(postgres);
        builder.Services.AddSingleton(new PerformanceMonitor.Darling.Analysis.DarlingAnalysisService(
            postgres, planFetcher: null, logger: Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance,
            baselineCache: new PerformanceMonitor.Darling.Analysis.BaselineCache()));
        builder.Services.AddSingleton<ILogger>(Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance);
        DarlingMcpHostService.ConfigureMcpServices(builder.Services, DarlingPeerDirectory.Snapshot.Empty);

        var app = builder.Build();
        var host = new DarlingMcpHostService(
            Microsoft.Extensions.Logging.Abstractions.NullLogger<DarlingMcpHostService>.Instance,
            new McpRuntimeState(),
            new MonitoredServerRegistryState());
        host.ConfigurePipeline(
            app, networkMode: false, networkListenIp: null, allowedCidr: IPNetwork.Parse("127.0.0.0/8"), bearerToken: "",
            requestTimingLog: timingLog);
        await app.StartAsync();
        return (app.GetTestServer(), app);
    }

    private static async Task<int> PostAsync(TestServer server, string json)
    {
        var context = await server.SendAsync(c =>
        {
            c.Request.Method = "POST";
            c.Request.Path = "/";
            c.Request.Headers.Host = "localhost";
            c.Request.Headers.Accept = "application/json, text/event-stream";
            c.Request.ContentType = "application/json";
            var bytes = Encoding.UTF8.GetBytes(json);
            c.Request.Body = new MemoryStream(bytes);
            c.Request.ContentLength = bytes.Length;
            c.Connection.RemoteIpAddress = IPAddress.Loopback;
        });
        using var reader = new StreamReader(context.Response.Body);
        await reader.ReadToEndAsync();
        return context.Response.StatusCode;
    }

    private static string NewFolder() => Path.Combine(Path.GetTempPath(), "mcp-timing-10446-" + Guid.NewGuid().ToString("N"));

    [Fact]
    public async Task WhenOn_EachRequestWritesOneLine_WithArrivalFirstByteAndEndInOrder_AndNoArguments()
    {
        var folder = NewFolder();
        Directory.CreateDirectory(folder);
        try
        {
            var timingLog = new McpRequestTimingLog(folder, logger: null);
            var (server, app) = await BuildServerAsync(timingLog);
            using (server)
            {
                Assert.Equal(200, await PostAsync(server, "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/list\",\"params\":{}}"));
                Assert.Equal(200, await PostAsync(server,
                    "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/call\",\"params\":{\"name\":\"no_such_tool\",\"arguments\":{\"secret\":\"hunter2\"}}}"));
            }

            await app.StopAsync();
            await timingLog.DisposeAsync();

            var file = Assert.Single(Directory.GetFiles(folder, McpRequestTimingLog.FilePattern));
            var lines = File.ReadAllLines(file);
            Assert.Equal(2, lines.Length);

            static string Field(string line, string key) =>
                line.Split(' ').Single(p => p.StartsWith(key + "=", StringComparison.Ordinal))[(key.Length + 1)..];

            foreach (var line in lines)
            {
                Assert.Equal("200", Field(line, "status"));
                var first = double.Parse(Field(line, "first_byte_ms"), CultureInfo.InvariantCulture);
                var end = double.Parse(Field(line, "end_ms"), CultureInfo.InvariantCulture);
                Assert.InRange(first, 0, end);
                Assert.Equal("/", Field(line, "route"));
                Assert.EndsWith("Z", Field(line, "arrived"), StringComparison.Ordinal);
                Assert.DoesNotContain("hunter2", line, StringComparison.Ordinal);
            }

            Assert.Equal("tools/list", Field(lines[0], "method"));
            Assert.Equal("-", Field(lines[0], "tool"));
            Assert.Equal("tools/call", Field(lines[1], "method"));
            Assert.Equal("no_such_tool", Field(lines[1], "tool"));
        }
        finally
        {
            Directory.Delete(folder, recursive: true);
        }
    }

    [Fact]
    public async Task WhenOff_NothingIsWritten_AndNoFileIsCreated()
    {
        var folder = NewFolder();
        Directory.CreateDirectory(folder);
        try
        {
            var (server, app) = await BuildServerAsync(timingLog: null);
            using (server)
            {
                Assert.Equal(200, await PostAsync(server, "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/list\",\"params\":{}}"));
            }

            await app.StopAsync();
            Assert.Empty(Directory.GetFileSystemEntries(folder));
        }
        finally
        {
            Directory.Delete(folder, recursive: true);
        }
    }

    [Fact]
    public void TextTakenFromARequest_IsCutAndCleaned_SoItCannotAddALineOrAnArgument()
    {
        Assert.Equal("-", McpRequestTimingLog.Clean(null));
        Assert.Equal("tools/call", McpRequestTimingLog.Clean("tools/call"));
        Assert.Equal("a?b?c", McpRequestTimingLog.Clean("a\nb c"));
        Assert.Equal(McpRequestTimingLog.MaxTextLength, McpRequestTimingLog.Clean(new string('x', 500)).Length);

        McpRequestTimingLog.Scan("{\"params\":{\"arguments\":{\"name\":\"nope\"},\"name\":\"t1\"},\"method\":\"tools/call\"}"u8, out var method, out var tool);
        Assert.Equal("tools/call", method);
        Assert.Equal("t1", tool);

        McpRequestTimingLog.Scan("not json"u8, out method, out tool);
        Assert.Null(method);
        Assert.Null(tool);
    }

    private static async Task<DefaultHttpContext> RunAsync(
        McpRequestTimingLog log, byte[]? body, int statusAtEnd, bool passThroughPeek, bool setContentLength = true, Action<bool>? reached = null)
    {
        var context = new DefaultHttpContext();
        context.Request.Method = "POST";
        context.Request.Path = "/";
        context.Connection.Id = "conn-1";
        if (body is not null)
        {
            context.Request.Body = new MemoryStream(body);
            if (setContentLength)
            {
                context.Request.ContentLength = body.Length;
            }
        }

        RequestDelegate last = c =>
        {
            reached?.Invoke(true);
            c.Response.StatusCode = statusAtEnd;
            return Task.CompletedTask;
        };
        await log.InvokeAsync(context, passThroughPeek ? c => log.PeekAsync(c, last) : last);
        return context;
    }

    private static string[] LinesOf(string folder)
    {
        var file = Assert.Single(Directory.GetFiles(folder, McpRequestTimingLog.FilePattern));
        return File.ReadAllLines(file);
    }

    private static string Field(string line, string key) =>
        line.Split(' ').Single(p => p.StartsWith(key + "=", StringComparison.Ordinal))[(key.Length + 1)..];

    [Fact]
    public async Task ABodyWithInvalidUtf8InTheMethod_RecordsNoMethod_AndStillReachesTheEndpoint()
    {
        var body = Encoding.UTF8.GetBytes("{\"jsonrpc\":\"2.0\",\"method\":\"tools/list");
        var broken = body.Concat(new byte[] { 0xFF }).Concat(Encoding.UTF8.GetBytes("\"}")).ToArray();

        McpRequestTimingLog.Scan(broken, out var method, out var tool);
        Assert.Null(method);
        Assert.Null(tool);

        var folder = NewFolder();
        Directory.CreateDirectory(folder);
        try
        {
            var log = new McpRequestTimingLog(folder, logger: null);
            var reached = false;
            await RunAsync(log, broken, StatusCodes.Status400BadRequest, passThroughPeek: true, reached: _ => reached = true);
            await log.DisposeAsync();

            Assert.True(reached);
            var line = Assert.Single(LinesOf(folder));
            Assert.Equal("-", Field(line, "method"));
            Assert.Equal("400", Field(line, "status"));
        }
        finally
        {
            Directory.Delete(folder, recursive: true);
        }
    }

    [Fact]
    public async Task APostWithNoContentLength_RecordsNoMethod_AndStillReachesTheEndpoint()
    {
        var folder = NewFolder();
        Directory.CreateDirectory(folder);
        try
        {
            var log = new McpRequestTimingLog(folder, logger: null);
            var reached = false;
            await RunAsync(
                log, Encoding.UTF8.GetBytes("{\"method\":\"tools/list\"}"), StatusCodes.Status200OK, passThroughPeek: true,
                setContentLength: false, reached: _ => reached = true);
            await log.DisposeAsync();

            Assert.True(reached);
            Assert.Equal("-", Field(Assert.Single(LinesOf(folder)), "method"));
        }
        finally
        {
            Directory.Delete(folder, recursive: true);
        }
    }

    [Fact]
    public async Task RefusedRequests_AddToACounter_NotToTheFile_AndOneSummaryLineCarriesTheCount()
    {
        var folder = NewFolder();
        Directory.CreateDirectory(folder);
        try
        {
            var log = new McpRequestTimingLog(folder, logger: null);
            for (var i = 0; i < 50; i++)
            {
                await RunAsync(log, body: null, StatusCodes.Status403Forbidden, passThroughPeek: false);
            }

            await RunAsync(log, body: null, StatusCodes.Status401Unauthorized, passThroughPeek: false);

            /* A request that got past the gates keeps its own line whatever its status. */
            await RunAsync(log, Encoding.UTF8.GetBytes("{\"method\":\"tools/list\"}"), StatusCodes.Status403Forbidden, passThroughPeek: true);
            await log.DisposeAsync();

            var lines = LinesOf(folder);
            Assert.Single(lines, l => l.StartsWith("arrived=", StringComparison.Ordinal));
            Assert.Single(lines, l => l == "# refused status=403 n=50");
            Assert.Single(lines, l => l == "# refused status=401 n=1");
            Assert.Equal(3, lines.Length);
        }
        finally
        {
            Directory.Delete(folder, recursive: true);
        }
    }

    [Fact]
    public async Task RefusedSummary_IsStillWritten_AfterRequestLinesFillTheFile_ToItsCap()
    {
        /* #10446: a cap smaller than one request line stands for a file that real traffic already filled. Request lines are dropped
           behind one # stopped note, and the refused counts, which have no line of their own, must not vanish with them. */
        var folder = NewFolder();
        Directory.CreateDirectory(folder);
        try
        {
            var log = new McpRequestTimingLog(folder, logger: null, maxFileBytes: 16);
            for (var i = 0; i < 3; i++)
            {
                await RunAsync(log, Encoding.UTF8.GetBytes("{\"method\":\"tools/list\"}"), StatusCodes.Status200OK, passThroughPeek: true);
            }

            for (var i = 0; i < 4; i++)
            {
                await RunAsync(log, body: null, StatusCodes.Status403Forbidden, passThroughPeek: false);
            }

            await log.DisposeAsync();

            var lines = LinesOf(folder);
            var stopped = Array.FindIndex(lines, l => l.StartsWith("# stopped", StringComparison.Ordinal));
            var refused = Array.IndexOf(lines, "# refused status=403 n=4");
            Assert.True(stopped >= 0, "the cap note is missing");
            Assert.DoesNotContain(lines, l => l.StartsWith("arrived=", StringComparison.Ordinal));
            Assert.True(refused > stopped, "the refused summary is missing after the cap note");
        }
        finally
        {
            Directory.Delete(folder, recursive: true);
        }
    }

    [Fact]
    public async Task RefusedCounts_LandInTheDayTheyHappened_WhenTheDayRollsOverBeforeTheFlush()
    {
        var folder = NewFolder();
        Directory.CreateDirectory(folder);
        try
        {
            var now = new DateTime(2026, 5, 1, 23, 59, 30, DateTimeKind.Utc);
            var log = new McpRequestTimingLog(folder, logger: null, utcNow: () => now);
            for (var i = 0; i < 3; i++)
            {
                await RunAsync(log, body: null, StatusCodes.Status429TooManyRequests, passThroughPeek: false);
            }

            now = now.AddMinutes(2);
            await log.DisposeAsync();

            Assert.Equal(new[] { "# refused status=429 n=3" }, File.ReadAllLines(Path.Combine(folder, McpRequestTimingLog.FilePrefix + "20260501.log")));
            Assert.False(File.Exists(Path.Combine(folder, McpRequestTimingLog.FilePrefix + "20260502.log")));
        }
        finally
        {
            Directory.Delete(folder, recursive: true);
        }
    }

    [Fact]
    public async Task AResponseNobodyFlushed_ShowsItsFirstByteAtTheEnd_WhateverTheWriterReadsLater()
    {
        var folder = NewFolder();
        Directory.CreateDirectory(folder);
        try
        {
            var log = new McpRequestTimingLog(folder, logger: null);
            await RunAsync(log, Encoding.UTF8.GetBytes("{\"method\":\"notifications/initialized\"}"), StatusCodes.Status202Accepted, passThroughPeek: true);
            await log.DisposeAsync();

            var line = Assert.Single(LinesOf(folder));
            Assert.Equal("202", Field(line, "status"));
            Assert.Equal(Field(line, "end_ms"), Field(line, "first_byte_ms"));
        }
        finally
        {
            Directory.Delete(folder, recursive: true);
        }
    }

    [Fact]
    public async Task ARequestTheClientAbandonedBeforeAnyResponse_ShowsNoStatusAndNoFirstByte()
    {
        var folder = NewFolder();
        Directory.CreateDirectory(folder);
        try
        {
            var log = new McpRequestTimingLog(folder, logger: null);
            using var gone = new System.Threading.CancellationTokenSource();
            var context = new DefaultHttpContext { RequestAborted = gone.Token };
            context.Request.Method = "POST";
            context.Request.Path = "/";
            await Assert.ThrowsAsync<OperationCanceledException>(() => log.InvokeAsync(context, _ =>
            {
                gone.Cancel();
                throw new OperationCanceledException(gone.Token);
            }));
            await log.DisposeAsync();

            var line = Assert.Single(LinesOf(folder));
            Assert.Equal("-", Field(line, "status"));
            Assert.Equal("-", Field(line, "first_byte_ms"));
            Assert.Equal("1", Field(line, "aborted"));
        }
        finally
        {
            Directory.Delete(folder, recursive: true);
        }
    }

    [Fact]
    public async Task ABodylessResponseTheSdkNeverFlushes_ShowsItsFirstByteAtTheEnd()
    {
        var folder = NewFolder();
        Directory.CreateDirectory(folder);
        try
        {
            var timingLog = new McpRequestTimingLog(folder, logger: null);
            var (server, app) = await BuildServerAsync(timingLog);
            using (server)
            {
                Assert.Equal(202, await PostAsync(server, "{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}"));
            }

            await app.StopAsync();
            await timingLog.DisposeAsync();

            var line = Assert.Single(LinesOf(folder));
            Assert.Equal("202", Field(line, "status"));
            Assert.Equal("notifications/initialized", Field(line, "method"));
            Assert.Equal(Field(line, "end_ms"), Field(line, "first_byte_ms"));
        }
        finally
        {
            Directory.Delete(folder, recursive: true);
        }
    }
}
