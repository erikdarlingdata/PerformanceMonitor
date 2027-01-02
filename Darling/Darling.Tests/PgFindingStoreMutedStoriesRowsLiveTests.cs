/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Analysis;
using Xunit;

namespace Darling.Tests;

/// <summary>Which muted findings a server sees.</summary>
/* #1776 own-store: each test boots its own database through ScratchPostgres and works entirely inside it, so it is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class PgFindingStoreMutedStoriesRowsLiveTests
{
    private const int ServerId = 14673;
    private const int OtherServerId = 14674;
    private static readonly DateTime Start = new(2026, 11, 13, 12, 0, 0, DateTimeKind.Unspecified);

    [Fact]
    public async Task AServer_SeesItsOwnMutes_AndTheOnesForEveryServer()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateAsync(ct);
        await using var connection = await OpenAsync(scratch, ct);
        foreach (var (id, server) in new (long, int?)[] { (1, ServerId), (2, null), (3, 0), (4, OtherServerId) })
        {
            await using var insert = new NpgsqlCommand("INSERT INTO analysis_muted (mute_id, server_id, story_path_hash, story_path, muted_date, reason) VALUES ($1, $2, $3, $4, $5, $6)", connection);
            insert.Parameters.AddWithValue(id);
            insert.Parameters.AddWithValue((object?)server ?? DBNull.Value);
            insert.Parameters.AddWithValue("hash" + id);
            insert.Parameters.AddWithValue("path" + id);
            insert.Parameters.AddWithValue(Start);
            insert.Parameters.AddWithValue("reason" + id);
            await insert.ExecuteNonQueryAsync(ct);
        }

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var stories = (await new PgFindingStore(postgres).GetMutedStoriesAsync(ServerId, ct)).OrderBy(s => s.MuteId).ToArray();

        var mutedAt = DateTime.SpecifyKind(Start, DateTimeKind.Utc);
        Assert.Equal(
            [
                new MutedStory(1, ServerId, "hash1", "path1", mutedAt, "reason1"),
                new MutedStory(2, null, "hash2", "path2", mutedAt, "reason2"),
                new MutedStory(3, 0, "hash3", "path3", mutedAt, "reason3"),
            ],
            stories);
    }

    private static async Task<ScratchPostgres> CreateAsync(CancellationToken ct)
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run the live viewer reads.");
        return await ScratchPostgres.CreateAsync(connectionString!, ct);
    }

    private static async Task<NpgsqlConnection> OpenAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        return connection;
    }
}
