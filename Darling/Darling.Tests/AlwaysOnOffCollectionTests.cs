/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#14704: a server with Always On off gets no Availability Group query. Nothing listens on the address, so a query would throw.</summary>
public sealed class AlwaysOnOffCollectionTests
{
    private static ServerRuntime Runtime(bool? isHadrEnabled, bool managedInstance = false) => new()
    {
        Config = new MonitoredServer { Name = "always-on-off", Host = "127.0.0.1" },
        ConnectionString = "Server=tcp:127.0.0.1,1;Initial Catalog=master;User ID=x;Password=x;Encrypt=False;Connect Timeout=2;ConnectRetryCount=0",
        Target = new CollectorTargetInfo { SqlMajorVersion = 16, IsAzureManagedInstance = managedInstance },
        StorageName = "always-on-off",
        ServerId = 14704,
        IsHadrEnabled = isHadrEnabled,
    };

    [Theory]
    [InlineData(false, false, true)]
    [InlineData(true, false, false)]
    [InlineData(null, false, false)]
    [InlineData(false, true, false)]
    public async Task OnlyAServerKnownToHaveAlwaysOnOff_IsSentNoQuery(bool? isHadrEnabled, bool managedInstance, bool skipped)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Database=none;Username=none;Timeout=1");
        var runner = new DarlingCollectorRunner(store, new CollectorDeltaCalculator());
        var server = Runtime(isHadrEnabled, managedInstance);

        foreach (var run in new Func<Task<CollectorRunResult>>[]
        {
            () => runner.RunAsync(AgReplicaStatesCollector.Instance, server, ct),
            () => runner.RunAsync(AgDatabaseReplicaStatesCollector.Instance, server, ct),
            () => runner.RunAsync(DagLinkStatesCollector.Instance, server, ct),
            () => runner.RunAsync(DagLinkDatabaseStatesCollector.Instance, server, ct),
        })
        {
            if (skipped)
            {
                Assert.Equal(0, (await run()).Rows);
            }
            else
            {
                await Assert.ThrowsAnyAsync<Exception>(run);
            }
        }

        await Assert.ThrowsAnyAsync<Exception>(() => runner.RunAsync(MemoryStatsCollector.Instance, server, ct));
    }

    /// <summary>The value follows the server after a restart, and a read that fails leaves it unknown, which collects.</summary>
    [Fact]
    public async Task ARestart_ReadsThePropertyAgain()
    {
        var ct = TestContext.Current.CancellationToken;
        var worker = new DarlingWorker(
            NullLogger<DarlingWorker>.Instance, NullLoggerFactory.Instance, new McpRuntimeState(), new WebRuntimeState(),
            new MonitoredServerRegistryState(), new CollectorRuntimeState(), new WebTlsCertificateState(), new BaselineCache(),
            new ReadLatencyAccumulator());
        var server = Runtime(isHadrEnabled: false);

        worker.ReadIsHadrEnabledOverride = (_, _) => Task.FromResult<bool?>(true);
        await worker.RefreshIsHadrEnabledAsync(server, ct);
        Assert.True(server.IsHadrEnabled);

        server.IsHadrEnabled = false;
        worker.ReadIsHadrEnabledOverride = (_, _) => throw new InvalidOperationException("no answer");
        await worker.RefreshIsHadrEnabledAsync(server, ct);
        Assert.Null(server.IsHadrEnabled);
    }
}
