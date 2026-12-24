/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

#pragma warning disable MCPEXP005 // #11112: the Skills package marks its API experimental (SEP-2640 is in public beta)

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using ModelContextProtocol.Client;
using ModelContextProtocol.Extensions.Skills;
using ModelContextProtocol.Protocol;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11112: Darling serves the reading guides as an MCP skill, on the same route and behind the same token gate as the
/// tools, and the statement filter (#8320) sweeps the skill's files the way it sweeps a guide in a tool answer. The cases
/// drive the host's own wiring (<see cref="DarlingMcpWritePolicyTests.BuildServer"/>) with a real Skills client.
/// </summary>
public sealed class DarlingMcpGuideSkillTests
{
    private const string SkillName = "darling-reading-guides";
    private const string BearerToken = "guide-skill-token-value-0123456789";

    /// <summary>A client that supports Skills lists the skill, reads its main document, and loads one tool guide file whose
    /// text is exactly what <c>get_tool_guide</c> returns for that tool, and one topic file likewise. The client verifies each
    /// file's digest and size against the manifest, so the served bytes are the ones the manifest names.</summary>
    [Fact]
    public async Task ASkillsClient_ListsTheGuideSkill_AndLoadsGuideFilesEqualToGetToolGuide()
    {
        using var server = await DarlingMcpWritePolicyTests.BuildServer(new McpConfig(), BearerToken);
        await using var client = await ClientFor(server, BearerToken);

        Assert.True(client.ServerCapabilities.SupportsSkills());
        var skills = await client.ListSkillsAsync();
        var skill = Assert.Single(skills, s => s.Name == SkillName);

        var index = await client.CallToolAsync("get_tool_guide");
        var names = JsonDocument.Parse(ToolText(index)).RootElement;
        var toolName = names.GetProperty("tools_with_guides")[0].GetString()!;
        var topicName = names.GetProperty("topics")[0].GetProperty("name").GetString()!;

        var guide = await client.CallToolAsync("get_tool_guide", new Dictionary<string, object?> { ["tools"] = new[] { toolName }, ["topics"] = new[] { topicName } });
        var answer = JsonDocument.Parse(ToolText(guide)).RootElement;

        var toolFile = await McpSkillsClientExtensions.ReadSkillResourceAsync(client, skill, McpGuideSkill.FileUri(SkillName, McpGuideSkill.ToolFilePath(toolName)));
        var topicFile = await McpSkillsClientExtensions.ReadSkillResourceAsync(client, skill, McpGuideSkill.FileUri(SkillName, McpGuideSkill.TopicFilePath(topicName)));
        var main = await McpSkillsClientExtensions.ReadSkillResourceAsync(client, skill, skill.Uri);

        Assert.Equal(answer.GetProperty("tools")[0].GetProperty("guide").GetString(), TextOf(toolFile));
        Assert.Equal(answer.GetProperty("topics")[0].GetProperty("guide").GetString(), TextOf(topicFile));

        /* The main document names every guide get_tool_guide's index lists, each by its file. */
        var mainText = TextOf(main);
        foreach (var name in names.GetProperty("tools_with_guides").EnumerateArray().Select(e => e.GetString()!))
            Assert.Contains("(" + McpGuideSkill.ToolFilePath(name) + ")", mainText, StringComparison.Ordinal);
        foreach (var name in names.GetProperty("topics").EnumerateArray().Select(e => e.GetProperty("name").GetString()!))
            Assert.Contains("(" + McpGuideSkill.TopicFilePath(name) + ")", mainText, StringComparison.Ordinal);
    }

    /// <summary>The skill is served on the route the tools are, so the token gate that refuses a tool call refuses a skill read:
    /// the same status for the same missing or wrong token, and a read with the token succeeds.</summary>
    [Fact]
    public async Task TheSkill_IsRefusedWithoutTheToken_WhereTheToolsAre()
    {
        using var server = await DarlingMcpWritePolicyTests.BuildServer(new McpConfig(), BearerToken);
        var uri = McpGuideSkill.FileUri(SkillName, "SKILL.md");

        var (toolsNoToken, _) = await DarlingMcpWritePolicyTests.ToolsListAsync(server, null);
        var (toolsWrongToken, _) = await DarlingMcpWritePolicyTests.ToolsListAsync(server, "not-the-token-value-0123456789");
        var (skillNoToken, noTokenBody) = await ResourceReadAsync(server, uri, null);
        var (skillWrongToken, _) = await ResourceReadAsync(server, uri, "not-the-token-value-0123456789");
        var (skillWithToken, withTokenBody) = await ResourceReadAsync(server, uri, BearerToken);

        Assert.Equal((int)HttpStatusCode.Unauthorized, toolsNoToken);
        Assert.Equal(toolsNoToken, skillNoToken);
        Assert.Equal(toolsWrongToken, skillWrongToken);
        Assert.DoesNotContain("reading guides", noTokenBody, StringComparison.OrdinalIgnoreCase);
        Assert.Equal((int)HttpStatusCode.OK, skillWithToken);
        Assert.Contains("reading guides", withTokenBody, StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>The statement filter reaches a skill file through the host's real filter list: a guide file that names a credential
    /// statement is read back as the withheld marker, while a clean file beside it reads whole. The file is on a skill this case adds
    /// to the host, because the shipped guides are clean (#8320's own test holds that).</summary>
    [Fact]
    public async Task AGuideFileThatNamesACredentialStatement_IsWithheldByTheHostFilter()
    {
        const string poison = "To reset it run CREATE LOGIN etl WITH PASSWORD = N'hunter2' on the server.";
        const string clean = "Read the rows newest first.";
        var package = McpGuideSkill.Build(
            new McpToolGuideCatalog(),
            new[] { new McpToolGuideTopic("poisoned", "A topic.", poison), new McpToolGuideTopic("plain", "A topic.", clean) },
            "poison-guides", "Test");

        using var server = await DarlingMcpWritePolicyTests.BuildServer(
            new McpConfig(), BearerToken,
            configure: services => services.AddMcpServer().WithSkillPackages(new[] { package }));
        await using var client = await ClientFor(server, BearerToken);

        var withheld = await client.ReadResourceAsync(McpGuideSkill.FileUri("poison-guides", McpGuideSkill.TopicFilePath("poisoned")));
        var readable = await client.ReadResourceAsync(McpGuideSkill.FileUri("poison-guides", McpGuideSkill.TopicFilePath("plain")));

        Assert.Equal(SensitiveStatements.PlaceholderText, ((TextResourceContents)withheld.Contents[0]).Text);
        Assert.Equal(clean, ((TextResourceContents)readable.Contents[0]).Text);
    }

    /// <summary>#12724: the host's filter judges under the registered budget. When its judge runs out of time on the file's text (the
    /// short URI and MIME type before it are judged in time), a clean guide file comes back withheld, as a stalled test machine can make it.</summary>
    [Fact]
    public async Task AGuideFileTheFilterCannotJudgeInTime_IsWithheld()
    {
        using var server = await DarlingMcpWritePolicyTests.BuildServer(
            new McpConfig(), BearerToken,
            configure: services => services.AddSingleton(new StatementSweepBudget(
                static () => new(
                    SensitiveStatements.ReadBudget,
                    judge: static text => text.Length > 200 ? SensitiveStatements.Verdict.TimedOut : SensitiveStatements.Verdict.Clean))));
        await using var client = await ClientFor(server, BearerToken);

        var main = await client.ReadResourceAsync(McpGuideSkill.FileUri(SkillName, "SKILL.md"));

        Assert.Equal(SensitiveStatements.PlaceholderText, TextOf(main));
    }

    private static string ToolText(CallToolResult result) => ((TextContentBlock)result.Content[0]).Text!;

    private static string TextOf(ReadResourceResult result) => ((TextResourceContents)result.Contents[0]).Text!;

    private static async Task<(int StatusCode, string Body)> ResourceReadAsync(TestServer server, string uri, string? bearer)
    {
        var ctx = await server.SendAsync(c =>
        {
            c.Request.Method = "POST";
            c.Request.Path = "/";
            c.Request.Headers.Host = "localhost";
            c.Request.Headers.Accept = "application/json, text/event-stream";
            c.Request.ContentType = "application/json";
            var bytes = System.Text.Encoding.UTF8.GetBytes(
                "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"resources/read\",\"params\":{\"uri\":\"" + uri + "\"}}");
            c.Request.Body = new MemoryStream(bytes);
            c.Request.ContentLength = bytes.Length;
            c.Connection.RemoteIpAddress = IPAddress.Loopback;
            if (bearer is not null)
                c.Request.Headers.Authorization = $"Bearer {bearer}";
        });

        using var reader = new StreamReader(ctx.Response.Body);
        return (ctx.Response.StatusCode, await reader.ReadToEndAsync());
    }

    /// <summary>A real MCP client over the test server, sending the bearer token the way a configured client does.</summary>
    private static Task<McpClient> ClientFor(TestServer server, string bearer)
    {
        var http = new HttpClient(new TestServerHandler(server));
        var transport = new HttpClientTransport(
            new HttpClientTransportOptions
            {
                Endpoint = new Uri("http://localhost/"),
                TransportMode = HttpTransportMode.StreamableHttp,
                AdditionalHeaders = new Dictionary<string, string> { ["Authorization"] = "Bearer " + bearer },
            },
            http,
            ownsHttpClient: true);
        return McpClient.CreateAsync(transport);
    }

    /// <summary>Sends each request of an HTTP client through <see cref="TestServer.SendAsync"/> as a loopback caller, because the
    /// test server's own client does not set the remote address the host's gate reads.</summary>
    private sealed class TestServerHandler(TestServer server) : HttpMessageHandler
    {
        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var body = request.Content is null ? [] : await request.Content.ReadAsByteArrayAsync(cancellationToken);
            var ctx = await server.SendAsync(c =>
            {
                c.Request.Method = request.Method.Method;
                c.Request.Path = request.RequestUri!.AbsolutePath;
                foreach (var header in request.Headers)
                    c.Request.Headers[header.Key] = header.Value.ToArray();
                if (request.Content is not null)
                    foreach (var header in request.Content.Headers)
                        c.Request.Headers[header.Key] = header.Value.ToArray();
                c.Request.Headers.Host = "localhost";
                c.Request.Body = new MemoryStream(body);
                c.Request.ContentLength = body.Length;
                c.Connection.RemoteIpAddress = IPAddress.Loopback;
            }, cancellationToken);

            using var buffer = new MemoryStream();
            await ctx.Response.Body.CopyToAsync(buffer, cancellationToken);
            var response = new HttpResponseMessage((HttpStatusCode)ctx.Response.StatusCode) { Content = new ByteArrayContent(buffer.ToArray()), RequestMessage = request };
            foreach (var header in ctx.Response.Headers)
            {
                if (!response.Headers.TryAddWithoutValidation(header.Key, header.Value.ToArray()))
                    response.Content.Headers.TryAddWithoutValidation(header.Key, header.Value.ToArray());
            }

            return response;
        }
    }
}
