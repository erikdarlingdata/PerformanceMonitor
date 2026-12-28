/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Net.Http.Headers;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Hosting;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>#13894: how long the hosts that stop before the worker hold the service's stop.</summary>
[Collection("timing")]
public sealed class DarlingHostRequestDrainTests : IDisposable
{
    private readonly string _tokenFile = Path.Combine(Path.GetTempPath(), $"darling-drain-token-{Guid.NewGuid():N}.txt");

    public DarlingHostRequestDrainTests() => File.WriteAllText(_tokenFile, DarlingMetricsHostTests.GoodToken);

    public void Dispose() => File.Delete(_tokenFile);

    /// <summary>A clock that holds its caller, so a scrape stays running until the test releases it.</summary>
    private sealed class HeldClock(TaskCompletionSource entered, ManualResetEventSlim release) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow()
        {
            entered.TrySetResult();
            release.Wait();
            return base.GetUtcNow();
        }
    }

    /// <summary>#13894: a request that never finishes holds a stop for the hosts' own short limit, which the service's shutdown timeout
    /// counts, and not for the 30 second default. The metrics host and an application from the MCP host's builder stop at the same
    /// time, so the test waits once.</summary>
    [Fact]
    public async Task Stop_WithARequestThatNeverFinishes_EndsAtTheRequestDrainLimit()
    {
        var ct = TestContext.Current.CancellationToken;
        using var release = new ManualResetEventSlim();
        var scrapeEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var mcpEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var mcpRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var port = DarlingHealthHostTests.FreePort();
        await using var metrics = new DarlingMetricsHostService(
            new CollectorRuntimeState(), new ReadAdmission(), new MonitoredServerRegistryState(), NullLogger<DarlingMetricsHostService>.Instance,
            () => DarlingConfig.Parse(DarlingMetricsHostTests.MetricsOn(port, "file:" + _tokenFile)), inContainer: false,
            dataSourceOverride: _ => Task.FromResult<NpgsqlDataSource?>(null), time: new HeldClock(scrapeEntered, release));

        var builder = DarlingMcpHostService.CreateHostBuilder();
        builder.WebHost.ConfigureKestrel(options => options.Listen(IPAddress.Loopback, 0));
        await using var mcp = builder.Build();
        mcp.Run(_ =>
        {
            mcpEntered.TrySetResult();
            return mcpRelease.Task;
        });

        using var client = new HttpClient();
        var requests = new List<Task>();
        try
        {
            await metrics.StartAsync(ct);
            Assert.True(metrics.IsListening);
            await mcp.StartAsync(ct);

            using var scrape = new HttpRequestMessage(HttpMethod.Get, $"http://127.0.0.1:{port}/metrics");
            scrape.Headers.Authorization = new AuthenticationHeaderValue("Bearer", DarlingMetricsHostTests.GoodToken);
            requests.Add(client.SendAsync(scrape, ct));
            requests.Add(client.GetAsync(mcp.Urls.Single(), ct));
            await Task.WhenAll(scrapeEntered.Task, mcpEntered.Task).WaitAsync(TimeSpan.FromSeconds(30), ct);

            var elapsed = await Task.WhenAll(TimeStopAsync(metrics.StopAsync), TimeStopAsync(mcp.StopAsync));

            /* Halfway between the 10 second limit and the framework's 30, for a slow machine. */
            Assert.All(elapsed, e => Assert.InRange(e, TimeSpan.FromSeconds(9), TimeSpan.FromSeconds(20)));
        }
        finally
        {
            release.Set();
            mcpRelease.TrySetResult();
            foreach (var request in requests)
            {
                /* The stop aborts the connection, so the client's request fails. */
                await Record.ExceptionAsync(() => request);
            }
        }

        static async Task<TimeSpan> TimeStopAsync(Func<CancellationToken, Task> stop)
        {
            var watch = Stopwatch.StartNew();
            await Record.ExceptionAsync(() => stop(CancellationToken.None));
            return watch.Elapsed;
        }
    }
}
