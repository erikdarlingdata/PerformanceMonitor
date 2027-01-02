/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #14563: a Query Store read sends short statements (<c>SET TRANSACTION</c>, <c>SET LOCAL</c>) before its main one. A pick of another
/// tab ends the read while the store is silent on one of those, as it does on the main statement.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. The test works only inside the database ScratchPostgres creates. */
public sealed class ViewerReadScopeSetupStatementLiveTests
{
    private const int ServerId = -1456301;
    private static readonly DateTime WindowStart = new(2026, 9, 15, 0, 0, 0, DateTimeKind.Unspecified);
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(8);

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task APickOfAnotherTab_EndsAReadTheStoreHoldsOnASetupStatement()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the #14563 live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            await QueryStoreIntervalWideGridLiveTests.SeedGridAsync(
                new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator()), ServerId, WindowStart, ct);
            await using var covered = new NpgsqlCommand(
                "UPDATE collect.query_store_interval_wide_coverage SET filled_since = $1 WHERE server_id = $2", connection);
            covered.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = WindowStart.AddDays(-60) });
            covered.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
            await covered.ExecuteNonQueryAsync(ct);
        }

        var end = WindowStart.AddDays(3);
        const string ReadOnly = "SET TRANSACTION READ ONLY";
        (string Name, string Statement, Func<ViewerDataService, Task> Read)[] cases =
        [
            ("grid", ReadOnly, v => v.GetQueryStoreTopQueriesAsync(ServerId, WindowStart, end)),
            ("grid keys costs", "SET LOCAL parallel_setup_cost TO 0", v => v.GetQueryStoreTopQueriesAsync(ServerId, WindowStart, end)),
            ("grid fetch plan", "SET LOCAL parallel_setup_cost TO DEFAULT", v => v.GetQueryStoreTopQueriesAsync(ServerId, WindowStart, end)),
            ("slicer", ReadOnly, v => v.GetQueryStoreSlicerDataAsync(ServerId, WindowStart.AddDays(-22), WindowStart.AddDays(8))),
            ("regressions", ReadOnly, v => v.GetQueryStoreRegressionsAsync(ServerId, WindowStart, end)),
            ("regressions sort memory", "SET LOCAL work_mem", v => v.GetQueryStoreRegressionsAsync(ServerId, WindowStart, end)),
            ("comparison", ReadOnly, v => v.GetQueryStoreComparisonAsync(ServerId, WindowStart, end, WindowStart.AddDays(-7), end.AddDays(-7))),
            ("duration trend rollup probe", TimescaleSupport.RollupProbeSql[..60], v => v.GetQueryStoreDurationTrendAsync(ServerId, WindowStart, end)),
            ("history", ReadOnly, v => v.GetQueryStoreHistoryAsync(ServerId, "db", 1, WindowStart, end)),
        ];

        var failures = new List<string>();
        foreach (var (name, statement, read) in cases)
        {
            if (await RunAsync(scratch.ConnectionString, statement, read, ct) is { } failure)
            {
                failures.Add($"{name}: {failure}");
            }
        }

        Assert.True(failures.Count == 0, string.Join(" | ", failures));
    }

    private static async Task<string?> RunAsync(string store, string statement, Func<ViewerDataService, Task> read, CancellationToken ct)
    {
        using var proxy = new HoldingProxy(store, statement);
        await using var viewer = new ViewerDataService(proxy.ConnectionString);
        using var tab = new CancellationTokenSource();

        async Task ReadInScopeAsync()
        {
            ViewerReadScope.Enter(tab.Token);
            await read(viewer);
        }

        var running = ReadInScopeAsync();
        if (await Task.WhenAny(proxy.Held, running, Task.Delay(TimeSpan.FromSeconds(30), ct)) != proxy.Held)
        {
            return "the read never sent the statement" + (running.IsFaulted ? ": " + running.Exception!.GetBaseException().Message : "");
        }

        /* Npgsql drops a cancel that comes before it has read the answer to BEGIN, and nothing outside it shows when it has. */
        await Task.Delay(TimeSpan.FromSeconds(1), ct);
        await tab.CancelAsync();
        if (await Task.WhenAny(running, Task.Delay(Bound, ct)) != running)
        {
            proxy.Dispose();
            await Task.WhenAny(running, Task.Delay(Bound, ct));
            _ = running.Exception;
            return "the read did not end after the pick";
        }

        return running.IsCanceled ? null : "the read ended without a cancellation: " + running.Exception?.GetBaseException().Message;
    }

    /// <summary>A TCP proxy to the store that stops passing a connection's bytes on at the statement it is given.</summary>
    private sealed class HoldingProxy : IDisposable
    {
        private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
        private readonly List<TcpClient> _sockets = [];
        private readonly TaskCompletionSource _held = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly NpgsqlConnectionStringBuilder _target;
        private readonly string _statement;

        public HoldingProxy(string store, string statement)
        {
            _target = new NpgsqlConnectionStringBuilder(store);
            _statement = statement;
            _listener.Start();
            /* No TLS, so the proxy can read the statement text. */
            ConnectionString = new NpgsqlConnectionStringBuilder(store)
            {
                Host = "127.0.0.1",
                Port = ((IPEndPoint)_listener.LocalEndpoint).Port,
                SslMode = SslMode.Disable,
                CancellationTimeout = 1000,
            }.ConnectionString;
            _ = AcceptAsync();
        }

        public string ConnectionString { get; }

        public Task Held => _held.Task;

        public void Dispose()
        {
            _listener.Stop();
            lock (_sockets)
            {
                _sockets.ForEach(s => s.Dispose());
            }
        }

        private async Task AcceptAsync()
        {
            try
            {
                while (true)
                {
                    var client = await _listener.AcceptTcpClientAsync();
                    var upstream = new TcpClient();
                    lock (_sockets)
                    {
                        _sockets.Add(client);
                        _sockets.Add(upstream);
                    }

                    await upstream.ConnectAsync(_target.Host!, _target.Port);
                    _ = PumpAsync(client, upstream, _statement);
                    _ = PumpAsync(upstream, client, null);
                }
            }
            catch (Exception)
            {
                /* The listener is stopped. */
            }
        }

        private async Task PumpAsync(TcpClient from, TcpClient to, string? statement)
        {
            try
            {
                var buffer = new byte[65536];
                var source = from.GetStream();
                var sink = to.GetStream();
                int read;
                while ((read = await source.ReadAsync(buffer)) > 0)
                {
                    var at = statement is null ? -1 : Encoding.Latin1.GetString(buffer, 0, read).IndexOf(statement, StringComparison.Ordinal);
                    if (at >= 0)
                    {
                        /* Npgsql sends BEGIN in the same write, so what comes before the
                           statement's own Parse message (a type byte, four length bytes and an empty name) goes through. */
                        await sink.WriteAsync(buffer.AsMemory(0, Math.Max(0, at - 6)));
                        _held.TrySetResult();
                        return;
                    }

                    await sink.WriteAsync(buffer.AsMemory(0, read));
                }
            }
            catch (Exception)
            {
                /* A closed socket ends the pump. */
            }
        }
    }
}
