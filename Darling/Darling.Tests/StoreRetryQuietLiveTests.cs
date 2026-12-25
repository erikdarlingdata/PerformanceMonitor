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
using System.Net.Sockets;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Hosting;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the live fact mints its own scratch database through ScratchPostgres and never touches another
   test's rows. It is in darling-config-env because it points DARLING_CONFIG at a temp folder. */

/// <summary>
/// #11607: a plain <c>docker compose restart</c> starts the service and the store together, so the service can try the store before it
/// accepts connections. The first few failed attempts must say so at Information with no exception (no stack trace), so a restart that
/// recovers on the next attempt logs no Warning. A store that stays down past them still gets the Warning with the exception.
/// These tests run the worker's real collection loop against a store that refuses its connections or closes them.
/// </summary>
[Collection("darling-config-env")]
public sealed class StoreRetryQuietLiveTests
{
    private const string RetryLine = "Cannot reach or migrate the Postgres store yet";

    [Fact]
    public async Task AStoreThatRefusesTheFirstConnectAndAcceptsTheNext_LogsNoWarningAndNoExceptionForTheFirstAttempt()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live store-retry test.");

        var ct = TestContext.Current.CancellationToken;
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        using var forwarding = new CancellationTokenSource();
        TcpListener? listener = null;
        try
        {
            var real = new NpgsqlConnectionStringBuilder(scratch.ConnectionString);
            var proxyPort = FreeTcpPort();
            var viaProxy = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { Host = "127.0.0.1", Port = proxyPort };

            /* Nothing listens on the proxy's port until the worker has logged its first failed attempt: that attempt is refused, the next is
               accepted and forwarded to the real store, which is what a store a few seconds from accepting connections looks like. */
            var logger = new CapturingLogger(entry =>
            {
                if (entry.Message.Contains(RetryLine, StringComparison.Ordinal) && listener is null)
                {
                    listener = new TcpListener(IPAddress.Loopback, proxyPort);
                    listener.Start();
                    _ = ForwardAsync(listener, real.Host!, real.Port, forwarding.Token);
                }
            });

            await RunLoopAsync(viaProxy.ConnectionString, logger, "No monitored servers are configured yet", ct);

            var retries = logger.Entries.Where(e => e.Message.Contains(RetryLine, StringComparison.Ordinal)).ToList();
            Assert.NotEmpty(retries);
            Assert.All(retries, e => Assert.Equal(LogLevel.Information, e.Level));
            Assert.All(retries, e => Assert.Null(e.Exception));
            Assert.Contains(retries, e => e.Message.Contains("attempt 1 of", StringComparison.Ordinal));
            bodySucceeded = true;
        }
        finally
        {
            forwarding.Cancel();
            listener?.Stop();
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
            await scratch.DisposeAsync();
        }
    }

    [Fact]
    public async Task AStoreThatStaysDown_LogsTheFirstThreeAttemptsQuietly_AndTheFourthAsAWarningWithTheException()
    {
        var ct = TestContext.Current.CancellationToken;
        var logger = new CapturingLogger(_ => { });
        var connectionString = new NpgsqlConnectionStringBuilder
        {
            Host = "127.0.0.1",
            Port = FastFailingStore.Port,
            Database = "store_down",
            Username = "darling",
            Password = "unused",
        }.ConnectionString;

        await RunLoopAsync(connectionString, logger, RetryLine, ct, stopAt: e => e.Level >= LogLevel.Warning && e.Message.Contains(RetryLine, StringComparison.Ordinal));

        var retries = logger.Entries.Where(e => e.Message.Contains(RetryLine, StringComparison.Ordinal)).ToList();
        /* The loop can start one more attempt before the poll that watches the log stops it. */
        Assert.True(retries.Count > DarlingWorker.StoreRetryQuietAttempts, $"only {retries.Count} failed attempts were logged");
        foreach (var quiet in retries.Take(DarlingWorker.StoreRetryQuietAttempts))
        {
            Assert.Equal(LogLevel.Information, quiet.Level);
            Assert.Null(quiet.Exception);
        }

        var loud = retries[DarlingWorker.StoreRetryQuietAttempts];
        Assert.Equal(LogLevel.Warning, loud.Level);
        Assert.NotNull(loud.Exception);
        Assert.Contains("attempt 4 of", loud.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// Runs the collection loop the way <see cref="DarlingStartWithNoServersLiveTests"/> does, until <paramref name="stopAt"/> matches a logged
    /// entry (or, by default, one containing <paramref name="waitFor"/>), then stops it.
    /// </summary>
    private static async Task RunLoopAsync(
        string storeConnectionString, CapturingLogger logger, string waitFor, CancellationToken ct, Func<LogEntry, bool>? stopAt = null)
    {
        var configFolder = Directory.CreateTempSubdirectory("darling-store-retry-").FullName;
        var previousConfig = Environment.GetEnvironmentVariable("DARLING_CONFIG");
        try
        {
            var configPath = Path.Combine(configFolder, "darling.json");
            await File.WriteAllTextAsync(
                configPath,
                "{ \"postgres\": { \"managed\": false, \"connectionString\": \"" + storeConnectionString.Replace("\\", "\\\\") + "\" } }",
                ct);
            Environment.SetEnvironmentVariable("DARLING_CONFIG", configPath);
            var config = DarlingConfig.Load();

            var worker = new DarlingWorker(
                logger, NullLoggerFactory.Instance, new McpRuntimeState(), new WebRuntimeState(), new MonitoredServerRegistryState(),
                new CollectorRuntimeState(), new WebTlsCertificateState(), new BaselineCache(), new ReadLatencyAccumulator())
            {
                StoreRetryDelayForTests = TimeSpan.FromMilliseconds(100),
            };
            var loop = typeof(DarlingWorker).GetMethod("RunCollectionLoopAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;

            using var stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
            stop.CancelAfter(TimeSpan.FromMinutes(2));
            var task = (Task)loop.Invoke(worker, [config, storeConnectionString, null, null, null, null, false, null, null, null, stop.Token])!;

            Func<LogEntry, bool> matches = stopAt ?? (e => e.Message.Contains(waitFor, StringComparison.Ordinal));
            while (!logger.Entries.Any(matches) && !task.IsCompleted)
            {
                await Task.Delay(100, ct);
            }

            Assert.False(task.IsFaulted, "the loop failed: " + task.Exception?.GetBaseException().Message);
            Assert.True(logger.Entries.Any(matches), "the loop stopped before it logged the line this test waits for");
            stop.Cancel();
            try
            {
                await task;
            }
            catch (OperationCanceledException)
            {
            }
        }
        finally
        {
            Environment.SetEnvironmentVariable("DARLING_CONFIG", previousConfig);
            try
            {
                Directory.Delete(configFolder, recursive: true);
            }
            catch (IOException)
            {
            }
        }
    }

    private static int FreeTcpPort()
    {
        var probe = new TcpListener(IPAddress.Loopback, 0);
        probe.Start();
        var port = ((IPEndPoint)probe.LocalEndpoint).Port;
        probe.Stop();
        return port;
    }

    /// <summary>Copies bytes both ways between each client the listener accepts and the real store.</summary>
    private static async Task ForwardAsync(TcpListener listener, string host, int port, CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            TcpClient client;
            try
            {
                client = await listener.AcceptTcpClientAsync(ct);
            }
            catch (Exception ex) when (ex is OperationCanceledException or SocketException or ObjectDisposedException)
            {
                return;
            }

            _ = Task.Run(async () =>
            {
                try
                {
                    using (client)
                    using (var upstream = new TcpClient())
                    {
                        await upstream.ConnectAsync(host, port, ct);
                        var down = client.GetStream();
                        var up = upstream.GetStream();
                        await Task.WhenAny(down.CopyToAsync(up, ct), up.CopyToAsync(down, ct));
                    }
                }
                catch (Exception ex) when (ex is OperationCanceledException or IOException or SocketException or ObjectDisposedException)
                {
                }
            }, ct);
        }
    }

    private readonly record struct LogEntry(LogLevel Level, string Message, Exception? Exception);

    private sealed class CapturingLogger(Action<LogEntry> onEntry) : ILogger<DarlingWorker>
    {
        private readonly List<LogEntry> _entries = new();

        public IReadOnlyList<LogEntry> Entries
        {
            get
            {
                lock (_entries)
                {
                    return _entries.ToList();
                }
            }
        }

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            var entry = new LogEntry(logLevel, formatter(state, exception), exception);
            lock (_entries)
            {
                _entries.Add(entry);
            }

            onEntry(entry);
        }
    }
}
