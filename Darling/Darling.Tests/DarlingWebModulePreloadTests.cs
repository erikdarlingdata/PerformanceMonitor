/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net;
using System.Text.RegularExpressions;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11848: the served page names every module in <c>js/app.js</c>'s static import graph (and <c>mcp-tool-names.js</c>) in a
/// <c>modulepreload</c> link, so a browser fetches the graph in one round instead of one per import level. The graph is walked
/// from the real files under <c>wwwroot/js</c> and the served page is read through the same <c>ConfigurePipeline</c> production calls.
/// </summary>
[Trait("Stage", "Guard")] // walks the repo tree
public sealed class DarlingWebModulePreloadTests
{
    private static readonly string WwwRoot = RepoFile.PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot");

    private static readonly Regex s_preloadLink = new(@"<link\s+rel=""modulepreload""\s+href=""([^""]+)""\s*/>", RegexOptions.CultureInvariant);

    private static async Task<TestServer> BuildServer()
    {
        var builder = WebApplication.CreateBuilder(new WebApplicationOptions
        {
            ContentRootPath = Path.Combine(RepoFile.Root, "Darling", "PerformanceMonitor.Darling.Service"),
            WebRootPath = "wwwroot",
        });
        builder.WebHost.UseTestServer();
        builder.Logging.ClearProviders();
        var postgres = NpgsqlDataSource.Create("Host=localhost;Database=postgres;Username=darling");
        builder.Services.AddSingleton(postgres);
        DarlingWebHostService.ConfigureResponseCompression(builder.Services);
        var app = builder.Build();
        var host = new DarlingWebHostService(
            NullLogger<DarlingWebHostService>.Instance, new WebRuntimeState(), new CollectorRuntimeState(), new WebTlsCertificateState(), new BaselineCache());
        host.ConfigurePipeline(app, postgres, networkMode: false, networkListenIp: null, allowedCidr: IPNetwork.Parse("127.0.0.1/32"), accessToken: "t", oidcClient: null);
        await app.StartAsync();
        return app.GetTestServer();
    }

    private static Task<HttpContext> Get(TestServer server, string path, string? ifNoneMatch = null)
    {
        return server.SendAsync(ctx =>
        {
            ctx.Request.Method = "GET";
            ctx.Request.Path = path;
            ctx.Request.Headers.Host = "localhost";
            ctx.Connection.RemoteIpAddress = IPAddress.Loopback;
            if (ifNoneMatch is not null)
            {
                ctx.Request.Headers.IfNoneMatch = ifNoneMatch;
            }
        });
    }

    private static async Task<string> BodyOf(HttpContext ctx)
    {
        using var reader = new StreamReader(ctx.Response.Body);
        return await reader.ReadToEndAsync(TestContext.Current.CancellationToken);
    }

    /// <summary>The static import graph of app.js read from the files, by a scan of its own (any <c>from "./x"</c> and any
    /// <c>import "./x"</c>), so a miss in the service's reader shows up as a difference.</summary>
    private static HashSet<string> GraphOnDisk()
    {
        var found = new HashSet<string>(StringComparer.Ordinal) { "js/app.js" };
        var queue = new Queue<string>(found);
        var specifier = new Regex(@"\bfrom\s*[""'](\.{1,2}/[^""']+)[""']|^\s*import\s*[""'](\.{1,2}/[^""']+)[""']", RegexOptions.Multiline | RegexOptions.CultureInvariant);
        while (queue.Count > 0)
        {
            var current = queue.Dequeue();
            var text = File.ReadAllText(Path.Combine(WwwRoot, current.Replace('/', Path.DirectorySeparatorChar)));
            foreach (Match m in specifier.Matches(text))
            {
                var spec = m.Groups[1].Success ? m.Groups[1].Value : m.Groups[2].Value;
                var target = new Uri(new Uri("http://x/" + current), spec).AbsolutePath.TrimStart('/');
                Assert.True(File.Exists(Path.Combine(WwwRoot, target.Replace('/', Path.DirectorySeparatorChar))), current + " imports " + spec + ", which is not under wwwroot");
                if (found.Add(target))
                {
                    queue.Enqueue(target);
                }
            }
        }

        return found;
    }

    [Theory]
    [InlineData("/")]
    [InlineData("/index.html")]
    public async Task ServedShell_PreloadsEveryModuleOfTheStaticGraph_AndTheToolNamesModule(string path)
    {
        using var server = await BuildServer();
        var ctx = await Get(server, path);

        Assert.Equal(StatusCodes.Status200OK, ctx.Response.StatusCode);
        Assert.StartsWith("text/html", ctx.Response.ContentType, StringComparison.Ordinal);
        var html = await BodyOf(ctx);
        var linked = s_preloadLink.Matches(html).Select(m => m.Groups[1].Value).ToList();

        var expected = GraphOnDisk();
        expected.Add("js/mcp-tool-names.js");
        Assert.True(expected.Count > 100, "the graph walk found only " + expected.Count + " modules");
        Assert.Equal(expected.OrderBy(x => x, StringComparer.Ordinal), linked.OrderBy(x => x, StringComparer.Ordinal));
        Assert.Equal(linked.Count, linked.Distinct().Count());
        // The rest of the shell is the file as shipped: the page's own module script is still there.
        Assert.Contains("<script type=\"module\" src=\"js/app.js\"></script>", html, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ServedShell_KeepsTheRevalidationPolicyAndThePolicyHeaders()
    {
        using var server = await BuildServer();
        var first = await Get(server, "/");

        Assert.Equal("no-cache", first.Response.Headers.CacheControl.ToString());
        var etag = first.Response.Headers.ETag.ToString();
        Assert.False(string.IsNullOrEmpty(etag));
        var csp = first.Response.Headers["Content-Security-Policy"].ToString();
        Assert.Contains("script-src 'self';", csp, StringComparison.Ordinal);
        Assert.DoesNotContain("sha256-", csp, StringComparison.Ordinal);

        var second = await Get(server, "/", ifNoneMatch: etag);
        Assert.Equal(StatusCodes.Status304NotModified, second.Response.StatusCode);
        Assert.Equal("no-cache", second.Response.Headers.CacheControl.ToString());
    }
}
