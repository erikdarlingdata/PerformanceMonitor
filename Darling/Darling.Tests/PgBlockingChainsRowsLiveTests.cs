/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>The order of the blocking chains, and the mark on a chain that is longer than the walk.</summary>
/* #1776 own-store: the test boots its own database through ScratchPostgres and works entirely inside it, so it is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class PgBlockingChainsRowsLiveTests
{
    private const int ServerId = 14673;
    private static readonly DateTime Start = new(2026, 7, 18, 12, 0, 0, DateTimeKind.Utc);

    [Fact]
    public async Task TheReads_RankByVictims_ThenDepth_ThenNewest_AndTheLimitKeepsTheWorst()
    {
        var edges = new List<(int Minute, int Blocked, int Blocking)>
        {
            (1, 51, 50), (1, 52, 50), (1, 53, 50), (1, 54, 50),
            (2, 21, 20), (2, 22, 21), (2, 23, 22),
            (3, 31, 30), (3, 32, 31), (3, 33, 32),
            (4, 11, 10), (4, 12, 10), (4, 13, 10),
            (5, 41, 40),
        };

        await ReadAsync(edges, async (postgres, ct) =>
        {
            var end = Start.AddHours(1);
            foreach (var (limit, expected) in new[] { (20, new[] { 50, 30, 20, 10, 40 }), (3, new[] { 50, 30, 20 }) })
            {
                var chains = await DarlingPgBlockingReader.GetPgBlockingChainsAsync(postgres, ServerId, Start, end, limit, ct);
                Assert.Equal(expected, chains.Select(c => c.RootPid));

                var perRoot = await DarlingPgBlockingReader.GetPgBlockingChainsDedupedByRootAsync(postgres, ServerId, Start, end, limit, ct);
                Assert.Equal(expected, perRoot.Select(c => c.RootPid));
            }
        });
    }

    [Fact]
    public async Task AChainLongerThanTheWalk_SaysItMayBeTruncated()
    {
        var edges = new List<(int Minute, int Blocked, int Blocking)>();
        edges.AddRange(Enumerable.Range(100, 33).Select(pid => (1, pid + 1, pid)));
        edges.AddRange(Enumerable.Range(200, 31).Select(pid => (1, pid + 1, pid)));

        await ReadAsync(edges, async (postgres, ct) =>
        {
            var chains = await DarlingPgBlockingReader.GetPgBlockingChainsAsync(postgres, ServerId, Start, Start.AddHours(1), 20, ct);
            Assert.Equal(
                new[] { (100, 32, 32, true), (200, 31, 31, false) },
                chains.Select(c => (c.RootPid, c.TotalVictims, c.MaxDepth, c.ChainMayBeTruncated)));
        });
    }

    private static async Task ReadAsync(
        List<(int Minute, int Blocked, int Blocking)> edges, Func<NpgsqlDataSource, CancellationToken, Task> assert)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run the live blocking chain read.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        foreach (var (minute, blocked, blocking) in edges)
        {
            await StoreRowSeed.InsertAsync(connection, "pg_blocking_edges", ServerId, "pm14673", Start.AddMinutes(minute), ct,
                ("blocked_pid", blocked), ("blocking_pid", blocking), ("blocking_backend_id", (long)blocking));
        }

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await assert(postgres, ct);
    }
}
