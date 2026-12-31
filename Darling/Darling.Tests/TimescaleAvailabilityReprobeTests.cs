/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The hourly store-maintenance tick repairs what a failed start left behind: #3815 re-probes a TimescaleDB
/// availability latch that reads false, and a failed role provisioning is retried until it succeeds. Both run
/// on the real worker, with the store set through <see cref="DarlingWorker.StoreForTests"/>.
/// </summary>
/* #1776 own-store: the live test mints its own database through ScratchPostgres. */
public sealed class TimescaleAvailabilityReprobeTests
{
    [Fact]
    public async Task TheTickWithoutTimescaleDb_ReprobesAndRetriesAFailedRoleProvisioning_EveryTime()
    {
        Assert.SkipUnless(OperatingSystem.IsWindows(), "Role provisioning is retried on Windows only.");
        var logger = new CapturingLogger();
        var worker = MakeWorker(logger);
        /* The store closes every connection, so every step of the tick fails. */
        await using var unreachable = NpgsqlDataSource.Create(FastFailingStore.Endpoint + ";Username=nobody;Password=x;Database=none;Timeout=2");
        worker.StoreForTests = unreachable;
        var dataDirectory = Directory.CreateTempSubdirectory("darling-retry-");
        try
        {
            Field("_roleProvisioningRetryDirectory").SetValue(worker, Path.Combine(dataDirectory.FullName, "pg"));

            await InvokeAsync(worker, "RunStoreMaintenanceTickAsync");
            await InvokeAsync(worker, "RunStoreMaintenanceTickAsync");

            Assert.Equal(2, logger.Count("TimescaleDB re-probe could not run"));
            Assert.Equal(2, logger.Count("Least-privilege role provisioning retry failed"));
            Assert.NotNull(Field("_roleProvisioningRetryDirectory").GetValue(worker));
        }
        finally
        {
            dataDirectory.Delete(recursive: true);
        }

        /* #3575: a probe awaited ahead of the compression read finishes well inside that read's phase. */
        var budget = (TimeSpan)typeof(DarlingWorker).GetField("s_timescaleReprobeBudget", BindingFlags.Static | BindingFlags.NonPublic)!.GetValue(null)!;
        Assert.InRange(budget.TotalSeconds, 1, TimescaleSupport.CompressionCheckPhaseSeconds - 1);
    }

    [Fact]
    public async Task AReprobeThatFindsTimescaleDb_FlipsTheLatch_WithoutARestart()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the live re-probe test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using (var check = store.CreateCommand("SELECT count(*) FROM pg_available_extensions WHERE name = 'timescaledb'"))
        {
            Assert.SkipWhen((long)(await check.ExecuteScalarAsync(ct))! == 0, "This cluster has no TimescaleDB.");
        }

        var worker = MakeWorker(new CapturingLogger());
        worker.StoreForTests = store;
        Assert.False((bool)Field("_timescaleAvailable").GetValue(worker)!);

        await InvokeAsync(worker, "ReprobeTimescaleAvailabilityAsync");

        Assert.True((bool)Field("_timescaleAvailable").GetValue(worker)!);
    }

    private static DarlingWorker MakeWorker(ILogger<DarlingWorker> logger) => new(
        logger,
        NullLoggerFactory.Instance,
        new McpRuntimeState(),
        new WebRuntimeState(),
        new MonitoredServerRegistryState(),
        new CollectorRuntimeState(),
        new WebTlsCertificateState(),
        new BaselineCache(),
        new ReadLatencyAccumulator());

    private static FieldInfo Field(string name) =>
        typeof(DarlingWorker).GetField(name, BindingFlags.Instance | BindingFlags.NonPublic)!;

    private static Task InvokeAsync(DarlingWorker worker, string method) =>
        (Task)typeof(DarlingWorker).GetMethod(method, BindingFlags.Instance | BindingFlags.NonPublic)!
            .Invoke(worker, [TestContext.Current.CancellationToken])!;

    private sealed class CapturingLogger : ILogger<DarlingWorker>
    {
        private readonly System.Collections.Concurrent.ConcurrentQueue<string> _lines = new();

        public int Count(string text) => _lines.Count(line => line.Contains(text, StringComparison.Ordinal));

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            _lines.Enqueue(formatter(state, exception));
    }
}
