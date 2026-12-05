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
}
