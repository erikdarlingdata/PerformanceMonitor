/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: this class holds no test. It prepares databases of its own through ScratchPostgres and clones them. */

/// <summary>
/// A TimescaleDB store built once per process and cloned for each test, so tests that start from the same shape share its cost and
/// no rows. The build starts from a clone of <paramref name="parent"/>, or of the migrated template when there is none.
/// </summary>
internal sealed class PreparedStore(PreparedStore? parent, Func<NpgsqlConnection, string, CancellationToken, Task> build)
{
    /// <summary>Every hypertable and every aggregate with its real policy, no servers and no rows.</summary>
    internal static readonly PreparedStore Aggregates = new(parent: null, async (connection, _, ct) =>
    {
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
    });

    /// <summary><see cref="Aggregates"/> with no refresh policy, for tests that refresh by hand.</summary>
    internal static readonly PreparedStore AggregatesWithoutRefreshPolicies = new(Aggregates, async (connection, _, ct) =>
    {
        foreach (var (view, _, _, _, _) in TimescaleSupport.RollupViews)
        {
            await using var remove = new NpgsqlCommand($"SELECT remove_continuous_aggregate_policy('collect.{view}', if_exists => true)", connection);
            await remove.ExecuteNonQueryAsync(ct);
        }
    });

    /// <summary><see cref="Aggregates"/> with every aggregate's materialization at one-day chunks, as a store's start leaves it.</summary>
    internal static readonly PreparedStore OneDayAggregates = new(Aggregates, async (connection, _, ct) =>
        Assert.True(await TimescaleSupport.EnsureMaterializationChunkIntervalAsync(connection, null, ct) > 0));

    private sealed record Built(string DatabaseName, int[] ScheduledJobs);

    private readonly ConcurrentDictionary<string, Lazy<Task<Built>>> _built = new();

    /// <summary>A clone of the store with its TimescaleDB scheduler stopped. Skips the test when TimescaleDB is not available.</summary>
    internal async Task<ScratchPostgres> CloneAsync(string baseConnectionString, CancellationToken ct)
    {
        /* No caller's token: a cancelled test must not fail the others that wait for the build. */
        var pending = _built.GetOrAdd(baseConnectionString, cs => new Lazy<Task<Built>>(() => BuildAsync(cs)));
        Built built;
        try
        {
            built = await pending.Value.WaitAsync(ct);
        }
        catch when (pending.Value.IsFaulted)
        {
            _built.TryRemove(new KeyValuePair<string, Lazy<Task<Built>>>(baseConnectionString, pending));
            throw;
        }

        var testName = TestContext.Current.Test?.TestDisplayName ?? "prepared store";
        var clone = await ScratchPostgres.MintAsync(baseConnectionString, built.DatabaseName, testName, ct);
        try
        {
            await using var connection = await OpenAsync(Unpooled(clone.ConnectionString), ct);
            Assert.True(await ScratchPostgres.StopSchedulerAsync(connection, ct), $"No TimescaleDB launcher took the stop for {clone.DatabaseName}.");
            await using var schedule = new NpgsqlCommand("SELECT alter_job(id, scheduled => true) FROM unnest($1::int[]) AS id", connection);
            schedule.Parameters.AddWithValue(built.ScheduledJobs);
            await schedule.ExecuteNonQueryAsync(ct);
            return clone;
        }
        catch
        {
            await clone.DisposeAsync();
            throw;
        }
    }

    private async Task<Built> BuildAsync(string baseConnectionString)
    {
        var ct = CancellationToken.None;
        var scratch = parent is null
            ? await ScratchPostgres.CreateAsync(baseConnectionString, ct)
            : await parent.CloneAsync(baseConnectionString, ct);
        try
        {
            var jobs = new List<int>();
            var connectionString = Unpooled(scratch.ConnectionString);
            await using (var connection = await OpenAsync(connectionString, ct))
            {
                Assert.SkipWhen(!await LiveTimescaleProbe.TryEnableAsync(connectionString, ct), "This live test needs TimescaleDB.");
                await ScratchPostgres.StopSchedulerAsync(connection, ct);
                await build(connection, connectionString, ct);
                await ScratchPostgres.RevokeRoleGrantsAsync(connection);

                /* TimescaleDB's launcher can start a scheduler in a clone before CloneAsync stops it. With every job unscheduled
                   here, that scheduler has nothing to run. CloneAsync schedules the jobs again. */
                await using var unschedule = new NpgsqlCommand(
                    "SELECT j.job_id FROM timescaledb_information.jobs AS j CROSS JOIN LATERAL alter_job(j.job_id, scheduled => false) AS a WHERE j.scheduled",
                    connection);
                await using var reader = await unschedule.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    jobs.Add(reader.GetInt32(0));
                }
            }

            /* Closed as ScratchPostgres closes its template: the launcher skips the database and no session blocks a clone. */
            await using var admin = await OpenAsync(ScratchPostgres.UnpooledAdminConnectionString(baseConnectionString), ct);
            await using var close = new NpgsqlCommand($"ALTER DATABASE \"{scratch.DatabaseName}\" WITH ALLOW_CONNECTIONS false", admin);
            await close.ExecuteNonQueryAsync(ct);
            return new Built(scratch.DatabaseName, jobs.ToArray());
        }
        catch
        {
            await scratch.DisposeAsync();
            throw;
        }
    }

    private static async Task<NpgsqlConnection> OpenAsync(string connectionString, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(connectionString);
        try
        {
            await connection.OpenAsync(ct);
            return connection;
        }
        catch
        {
            await connection.DisposeAsync();
            throw;
        }
    }

    private static string Unpooled(string connectionString) =>
        new NpgsqlConnectionStringBuilder(connectionString) { Pooling = false }.ConnectionString;
}
