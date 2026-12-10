/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

#nullable enable

using System;
using System.Collections.Generic;
using System.IO;
using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11235: the plan risk read's semaphore and grant cap reads (the line) against a failure. A line read that fails while the plan read
/// runs beside it ends the plan read and answers failed then. A line read whose store open never finishes ends with the read's deadline,
/// on the side-by-side path and on the sequential one, not at the connection Timeout.
/// </summary>
[Collection("live-postgres")]
public sealed class HeadroomPlanRiskLineFailureLiveTests
{
    private const int StallTimeoutSeconds = 60;

    private static readonly TimeSpan AnswerBound = TimeSpan.FromSeconds(20);

    private static int BoxId => HeadroomCeilingsReadLiveTests.BoxId;
    private const string BoxServer = HeadroomCeilingsReadLiveTests.BoxServer;
    private static DateTime AsOf => HeadroomCeilingsReadLiveTests.AsOf;

    [Fact]
    public async Task ALineReadThatFailsWhileThePlanReadIsHeld_EndsThePlanRead_AndTheSectionAnswersFailedThen()
    {
        /* The semaphore hook waits for the plan read to be inside its hook, then throws. The plans hook has no release but its token: it
           ends only when the plan read is cancelled. Taken only after the plan read, the failure reaches the section at its deadline,
           and the section answers timed out, not the line's failure. */
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(HeadroomPlanRiskTestData.GrantAndSpillAsync, async (postgres, ct) =>
        {
            var plansEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var plansStopped = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            DarlingMcpHeadroomPlanRisk.TestOnlyBeforePlansRead.Value = async t =>
            {
                plansEntered.TrySetResult();
                try
                {
                    await Task.Delay(Timeout.Infinite, t);
                }
                catch (OperationCanceledException)
                {
                    plansStopped.TrySetResult();
                    throw;
                }
            };
            DarlingMcpHeadroomPlanRisk.TestOnlyBeforeSemaphoresRead.Value = async t =>
            {
                await plansEntered.Task.WaitAsync(t);
                throw new InvalidOperationException("the semaphore read failed");
            };
            try
            {
                var section = await DarlingMcpHeadroomPlanRisk.ReadSectionAsync(
                    postgres, BoxId, BoxServer, "get_headroom_projection", AsOf, 21, 30, null, ct, lineBesidePlans: true).WaitAsync(AnswerBound, ct);

                Assert.Null(section.Result);
                var node = JsonSerializer.SerializeToElement(section.Node);
                Assert.Equal(DarlingMcpHeadroomPlanRisk.StateFailed, node.GetProperty("state").GetString());
                Assert.Equal("The plan risk read failed (InvalidOperationException), so no plan risks are given. The CPU answer is complete.",
                    node.GetProperty("sentence").GetString());
                Assert.True(plansStopped.Task.IsCompleted, "the plan read was not cancelled when the line read failed");
            }
            finally
            {
                DarlingMcpHeadroomPlanRisk.TestOnlyBeforePlansRead.Value = null;
                DarlingMcpHeadroomPlanRisk.TestOnlyBeforeSemaphoresRead.Value = null;
            }
        });
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AStoreOpenThatNeverFinishesOnTheLineConnection_EndsTheReadAtItsDeadline(bool lineBesidePlans)
    {
        /* Every connection is forwarded to the live store except the first one opened after the semaphore hook marks it: that open is
           accepted and never answered, and Npgsql holds it to the 60 s connection Timeout whatever the token. The spills read and, beside,
           the plan read wait for that open to arrive before they open theirs, so the held open is the line's alone. The read's 2 s
           deadline starts when the line read does and the wait is 20 s: a read that waits for the open fails the wait, and one that holds
           its deadline ends far inside it. */
        await HeadroomCeilingsReadLiveTests.WithStoreAsync(HeadroomPlanRiskTestData.GrantAndSpillAsync, async (_, connectionString, ct) =>
        {
            await using var store = HoldingStore.Start(connectionString, ct);
            var through = store.DataSource();
            Func<CancellationToken, Task> untilHeld = t => store.Held.WaitAsync(t);
            using var deadline = CancellationTokenSource.CreateLinkedTokenSource(ct);

            var read = DarlingPlanRiskRead.ComputeAsync(
                through, BoxId, AsOf, 21, 30, HeadroomPlanRiskTestData.Rollups(RollupAvailability.None), null, deadline.Token,
                beforePlansRead: lineBesidePlans ? untilHeld : null, beforeSpillsRead: untilHeld,
                beforeSemaphoresRead: t =>
                {
                    deadline.CancelAfter(TimeSpan.FromSeconds(2));
                    store.HoldNextOpen();
                    return Task.CompletedTask;
                },
                lineBesidePlans: lineBesidePlans);

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => read.WaitAsync(AnswerBound, ct));
            Assert.True(store.Held.IsCompleted, "the line read never opened a connection to the held store");
        });
    }

    /// <summary>A listener in front of the live store. It forwards every connection to the store, except the one the test marks with
    /// <see cref="HoldNextOpen"/>, which it accepts and never answers, so a PostgreSQL open to it never finishes.</summary>
    private sealed class HoldingStore : IAsyncDisposable
    {
        private readonly TcpListener _listener;
        private readonly CancellationTokenSource _stop;
        private readonly NpgsqlConnectionStringBuilder _upstream;
        private readonly Task _loop;
        private readonly List<TcpClient> _open = [];
        private readonly TaskCompletionSource _held = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _holdNext;
        private NpgsqlDataSource? _dataSource;

        private HoldingStore(TcpListener listener, CancellationTokenSource stop, NpgsqlConnectionStringBuilder upstream)
        {
            _listener = listener;
            _stop = stop;
            _upstream = upstream;
            _loop = Task.Run(async () =>
            {
                while (!stop.IsCancellationRequested)
                {
                    var client = await listener.AcceptTcpClientAsync(stop.Token);
                    Track(client);
                    if (Interlocked.Exchange(ref _holdNext, 0) == 1)
                    {
                        _held.TrySetResult();
                    }
                    else
                    {
                        _ = ForwardAsync(client, stop.Token);
                    }
                }
            }, stop.Token);
        }

        /// <summary>Completes when the marked open has been accepted and is being held.</summary>
        internal Task Held => _held.Task;

        internal static HoldingStore Start(string connectionString, CancellationToken ct)
        {
            var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            return new HoldingStore(listener, CancellationTokenSource.CreateLinkedTokenSource(ct), new NpgsqlConnectionStringBuilder(connectionString));
        }

        /// <summary>The next connection opened through <see cref="DataSource"/> is the one held.</summary>
        internal void HoldNextOpen() => Volatile.Write(ref _holdNext, 1);

        /// <summary>The store through this listener with no pooling, so every command opens a connection of its own, and a connection
        /// Timeout far past the read's deadline.</summary>
        internal NpgsqlDataSource DataSource() => _dataSource ??= NpgsqlDataSource.Create(
            new NpgsqlConnectionStringBuilder(_upstream.ConnectionString)
            {
                Host = "127.0.0.1",
                Port = ((IPEndPoint)_listener.LocalEndpoint).Port,
                Pooling = false,
                Timeout = StallTimeoutSeconds,
            }.ConnectionString);

        private void Track(TcpClient client)
        {
            lock (_open)
            {
                _open.Add(client);
            }
        }

        private async Task ForwardAsync(TcpClient client, CancellationToken ct)
        {
            using var upstream = new TcpClient();
            Track(upstream);
            try
            {
                await upstream.ConnectAsync(_upstream.Host!, _upstream.Port, ct);
                var toStore = client.GetStream();
                var fromStore = upstream.GetStream();
                await Task.WhenAll(CopyAsync(toStore, fromStore, client, upstream, ct), CopyAsync(fromStore, toStore, client, upstream, ct));
            }
            catch (Exception)
            {
                /* The listener is stopping, or the store closed the connection. */
            }
            finally
            {
                client.Dispose();
            }
        }

        /// <summary>Copies one direction until it ends, then closes both sockets so the other direction ends too.</summary>
        private static async Task CopyAsync(Stream from, Stream to, TcpClient client, TcpClient upstream, CancellationToken ct)
        {
            try
            {
                await from.CopyToAsync(to, ct);
            }
            catch (Exception)
            {
                /* The other direction ended and closed the sockets, or the listener is stopping. */
            }
            finally
            {
                client.Dispose();
                upstream.Dispose();
            }
        }

        public async ValueTask DisposeAsync()
        {
            await _stop.CancelAsync();
            _listener.Stop();
            try
            {
                await _loop;
            }
            catch (Exception)
            {
                /* The loop ends on cancel or on the closed listener. */
            }

            /* The held sockets are closed first, so an open still waiting on one ends at once and the data source has nothing in flight. */
            lock (_open)
            {
                _open.ForEach(c => c.Dispose());
            }

            if (_dataSource is not null)
            {
                await _dataSource.DisposeAsync();
            }

            _stop.Dispose();
        }
    }
}
