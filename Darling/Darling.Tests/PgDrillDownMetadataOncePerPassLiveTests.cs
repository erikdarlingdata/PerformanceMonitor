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
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11353: one drill-down pass reads the server's metadata once per database name, not once per finding. Each bad actor's plan
/// analysis read it again from the store, as did the plan advisory (Lite's #11246). A read that failed is not kept.
/// </summary>
public sealed class PgDrillDownMetadataOncePerPassLiveTests
{
    private const int TestServerId = -1_135_300;
    private const string ServerName = "MetadataOncePerPassSrv";
    private const string DbA = "OncePerPassDbA";
    private const string DbB = "OncePerPassDbB";

    private const string EmptyPlan =
        "<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\" Version=\"1.564\" Build=\"16.0.4215.2\"><BatchSequence><Batch><Statements/></Batch></BatchSequence></ShowPlanXML>";

    private static async Task<ScratchPostgres> SeedAsync(CancellationToken ct)
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live #11353 test.");

        var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        for (var i = 0; i < 6; i++)
        {
            await using var stats = new NpgsqlCommand(@"
INSERT INTO query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, plan_handle,
     statement_start_offset, statement_end_offset, delta_worker_time)
VALUES ($1, $2, $3, $4, $5, $6, $7, 0, 100, 500000)", connection);
            stats.Parameters.AddWithValue(CollectionIdGenerator.Next());
            stats.Parameters.AddWithValue(now.AddMinutes(-10));
            stats.Parameters.AddWithValue(TestServerId);
            stats.Parameters.AddWithValue(ServerName);
            stats.Parameters.AddWithValue(i < 4 ? DbA : DbB);
            stats.Parameters.AddWithValue("0xH" + i);
            stats.Parameters.AddWithValue("0xPH" + i);
            await stats.ExecuteNonQueryAsync(ct);
        }

        await using (var props = new NpgsqlCommand(@"
INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition)
VALUES ($1, $2, $3, $4, 'Standard Edition (64-bit)')", connection))
        {
            props.Parameters.AddWithValue(CollectionIdGenerator.Next());
            props.Parameters.AddWithValue(now.AddMinutes(-5));
            props.Parameters.AddWithValue(TestServerId);
            props.Parameters.AddWithValue(ServerName);
            await props.ExecuteNonQueryAsync(ct);
        }

        return scratch;
    }

    private static AnalysisContext Context()
    {
        var end = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        return new AnalysisContext
        {
            ServerId = TestServerId,
            ServerName = ServerName,
            TimeRangeStart = end.AddHours(-4),
            TimeRangeEnd = end,
            ServerUtcOffset = TimeSpan.Zero,
        };
    }

    private static AnalysisFinding BadActor(int i) => new()
    {
        RootFactKey = "BAD_ACTOR_0xH" + i,
        StoryPath = "BAD_ACTOR_0xH" + i,
        PathKeys = ["BAD_ACTOR_0xH" + i],
        Severity = 1.0,
        DatabaseName = i < 4 ? DbA : DbB,
    };

    [Fact]
    public async Task SixBadActorsOnTwoDatabases_ReadTheServerMetadataTwice()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await SeedAsync(ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        var reads = new List<string?>();
        var collector = new PgDrillDownCollector(postgres, new Fetcher()) { ServerMetadataReadObserver = reads.Add };
        var findings = Enumerable.Range(0, 6).Select(BadActor).ToList();

        await collector.EnrichFindingsAsync(findings, Context());

        /* One read for each database name, not one for each of the six findings. */
        Assert.Equal([DbA, DbB], reads.OrderBy(r => r, StringComparer.Ordinal).ToList());
    }

    [Fact]
    public async Task FindingsRunningAtTheSameTime_AwaitOneRead()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await SeedAsync(ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        /* Both findings stand at the plan fetch before either goes on to the metadata read. */
        var fetcher = new Fetcher { WaitForCallers = 2 };
        var reads = new List<string?>();
        var collector = new PgDrillDownCollector(postgres, fetcher) { ServerMetadataReadObserver = reads.Add };
        var context = Context();

        await Task.WhenAll(
            collector.EnrichFindingsAsync([BadActor(0)], context),
            collector.EnrichFindingsAsync([BadActor(1)], context));

        Assert.Equal(2, fetcher.Calls);
        Assert.Equal([DbA], reads);
    }

    [Fact]
    public async Task AFailedRead_IsNotKept_SoTheNextFindingReadsAgain()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await SeedAsync(ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        /* The table the metadata read needs is out of reach while the first finding reads it, and back for the next. */
        async Task RenameAsync(string from, string to)
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await using var rename = new NpgsqlCommand($"ALTER TABLE {from} RENAME TO {to}", connection);
            await rename.ExecuteNonQueryAsync(ct);
        }

        var fetcher = new Fetcher();
        var reads = new List<string?>();
        var collector = new PgDrillDownCollector(postgres, fetcher) { ServerMetadataReadObserver = reads.Add };
        var context = Context();

        fetcher.OnFetch = async call =>
        {
            if (call == 1) await RenameAsync("server_properties", "server_properties_away");
            if (call == 2) await RenameAsync("server_properties_away", "server_properties");
        };

        await collector.EnrichFindingsAsync([BadActor(0), BadActor(1), BadActor(2)], context);

        /* The first read failed and was dropped, the second succeeded and the third finding used it. */
        Assert.Equal([DbA, DbA], reads);
    }

    private sealed class Fetcher : IPlanFetcher
    {
        private int _calls;
        private readonly TaskCompletionSource _all = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int WaitForCallers { get; init; }
        public Func<int, Task>? OnFetch { get; set; }
        public int Calls => Volatile.Read(ref _calls);

        public Task<string?> FetchPlanXmlAsync(int serverId, string planHandle, CancellationToken cancellationToken) =>
            FetchAsync();

        public Task<string?> FetchStatementPlanXmlAsync(
            int serverId, string planHandle, int statementStartOffset, int statementEndOffset, CancellationToken cancellationToken) =>
            FetchAsync();

        private async Task<string?> FetchAsync()
        {
            var call = Interlocked.Increment(ref _calls);
            if (OnFetch is { } hook)
                await hook(call);
            if (WaitForCallers > 0)
            {
                if (call >= WaitForCallers) _all.TrySetResult();
                await _all.Task;
            }

            return EmptyPlan;
        }
    }
}
