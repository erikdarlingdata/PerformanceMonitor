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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: a scratch database made through ScratchPostgres. */

/// <summary>
/// #12433: the reason for a null <c>checksum_failures</c> in get_pg_database_stats is read off the window's own samples, not off the major the registry
/// holds now. The collector writes NULL for the column on a capture made before the major was known, and those captures still count as filled samples.
/// </summary>
public sealed class PgChecksumNewestSampleLiveTests
{
    private const int ServerId = -124331;
    private const string ServerName = "pg-checksum-newest-sample";

    private static string? Pg => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    /// <summary>
    /// On a known stock server of PostgreSQL 12 or later, a window whose newest filled sample is still NULL reads as checksums off. A window whose
    /// older samples are NULL and whose newest carries a count reads the count when two samples carry one, and as a mixed window, never as off, when
    /// only the newest does. Two counted samples with a NULL one between them leave no difference to take, and read as a mixed window that says so.
    /// </summary>
    [Fact]
    public async Task TheNewestFilledSample_TellsChecksumsOff_FromAWindowThatMixesCapturesFromBeforeTheMajorWasKnown()
    {
        var ct = TestContext.Current.CancellationToken;
        Assert.SkipWhen(string.IsNullOrEmpty(Pg), "Set DARLING_TEST_PG to a Postgres connection string to run the live test.");

        await using var scratch = await ScratchPostgres.CreateAsync(Pg!, ct);
        var bodySucceeded = false;
        try
        {
            await using var store = new NpgsqlConnection(scratch.ConnectionString);
            await store.OpenAsync(ct);
            await RegisterAsync(store, 16, MonitoredEngineKind.Postgres, ct);

            var start = DateTime.UtcNow.AddHours(-4);
            await SeedSeriesAsync(store, ct, start, "off", [null, null, null]);
            await SeedSeriesAsync(store, ct, start, "counted", [null, null, 5, 9]);
            await SeedSeriesAsync(store, ct, start, "oneSince", [null, null, 5]);
            await SeedSeriesAsync(store, ct, start, "gap", [5, null, 7]);

            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            using var json = JsonDocument.Parse(await DarlingMcpPgDatabaseTools.GetPgDatabaseStats(dataSource, ServerName, 24, 20, null, null, ct));
            var databases = json.RootElement.GetProperty("databases").EnumerateArray().ToDictionary(d => d.GetProperty("database").GetString()!);

            var off = databases["off"];
            Assert.Equal(JsonValueKind.Null, off.GetProperty("checksum_failures").ValueKind);
            Assert.Equal(
                DarlingMcpPgDatabaseTools.ChecksumNullFinding(16, MonitoredEngineKind.Postgres, windowHadSamples: true),
                off.GetProperty("checksum_finding").GetString());

            var counted = databases["counted"];
            Assert.Equal(4L, counted.GetProperty("checksum_failures").GetInt64());
            Assert.NotEqual(off.GetProperty("checksum_finding").GetString(), counted.GetProperty("checksum_finding").GetString());

            var oneSince = databases["oneSince"];
            Assert.Equal(JsonValueKind.Null, oneSince.GetProperty("checksum_failures").ValueKind);
            Assert.Equal(
                DarlingMcpPgDatabaseTools.ChecksumNullFinding(16, MonitoredEngineKind.Postgres, windowHadSamples: true, newestChecksumIsNull: false, checksumSamples: 1),
                oneSince.GetProperty("checksum_finding").GetString());

            var gap = databases["gap"];
            Assert.Equal(JsonValueKind.Null, gap.GetProperty("checksum_failures").ValueKind);
            Assert.Equal(
                DarlingMcpPgDatabaseTools.ChecksumNullFinding(16, MonitoredEngineKind.Postgres, windowHadSamples: true, newestChecksumIsNull: false, checksumSamples: 2),
                gap.GetProperty("checksum_finding").GetString());
            Assert.NotEqual(oneSince.GetProperty("checksum_finding").GetString(), gap.GetProperty("checksum_finding").GetString());

            Assert.True(
                !json.RootElement.TryGetProperty("checksum_server_finding", out var serverFinding) || serverFinding.ValueKind == JsonValueKind.Null,
                "a known stock server of PostgreSQL 12 or later has no server-wide checksum reason");

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// The newest filled sample decides, read across the whole window. A counted sample followed by a newest sample with no count has no difference to
    /// take, and reads as checksums off, never as a mixed window. Two filled samples that share a collection_time are ordered by collection_id, so the
    /// one with the higher id is the newest. A reader that says off for every null counter passes the first series: its red proof is a copy of the
    /// statement without the window frame, which reads the newest sample up to the current row and reports a mixed window. The red proof of the
    /// second series is a copy of the statement ordered by collection_time alone.
    /// </summary>
    [Fact]
    public async Task TheNewestFilledSampleDecides_AcrossTheWholeWindow_AndByCollectionIdOnATiedCollectionTime()
    {
        var ct = TestContext.Current.CancellationToken;
        Assert.SkipWhen(string.IsNullOrEmpty(Pg), "Set DARLING_TEST_PG to a Postgres connection string to run the live test.");

        await using var scratch = await ScratchPostgres.CreateAsync(Pg!, ct);
        var bodySucceeded = false;
        try
        {
            await using var store = new NpgsqlConnection(scratch.ConnectionString);
            await store.OpenAsync(ct);
            await RegisterAsync(store, 16, MonitoredEngineKind.Postgres, ct);
            var start = DateTime.UtcNow.AddHours(-4);
            await SeedSeriesAsync(store, ct, start, "newestGone", [5, null]);
            await SeedTiedSamplesAsync(store, ct, start, "tied");

            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            using var json = JsonDocument.Parse(await DarlingMcpPgDatabaseTools.GetPgDatabaseStats(dataSource, ServerName, 24, 20, null, null, ct));
            var databases = json.RootElement.GetProperty("databases").EnumerateArray().ToDictionary(d => d.GetProperty("database").GetString()!);

            var newestGone = databases["newestGone"];
            Assert.Equal(JsonValueKind.Null, newestGone.GetProperty("checksum_failures").ValueKind);
            Assert.Equal(
                DarlingMcpPgDatabaseTools.ChecksumNullFinding(16, MonitoredEngineKind.Postgres, windowHadSamples: true, newestChecksumIsNull: true),
                newestGone.GetProperty("checksum_finding").GetString());

            var tied = databases["tied"];
            Assert.Equal(JsonValueKind.Null, tied.GetProperty("checksum_failures").ValueKind);
            Assert.Equal(
                DarlingMcpPgDatabaseTools.ChecksumNullFinding(16, MonitoredEngineKind.Postgres, windowHadSamples: true, newestChecksumIsNull: false, checksumSamples: 1),
                tied.GetProperty("checksum_finding").GetString());

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// An Amazon Aurora page names why the counter is null once, at the top level, and no row repeats it.
    /// </summary>
    [Fact]
    public async Task AnAuroraPage_CarriesItsChecksumReasonOnce_NotOnEveryRow()
    {
        var ct = TestContext.Current.CancellationToken;
        Assert.SkipWhen(string.IsNullOrEmpty(Pg), "Set DARLING_TEST_PG to a Postgres connection string to run the live test.");

        await using var scratch = await ScratchPostgres.CreateAsync(Pg!, ct);
        var bodySucceeded = false;
        try
        {
            await using var store = new NpgsqlConnection(scratch.ConnectionString);
            await store.OpenAsync(ct);
            await RegisterAsync(store, 16, MonitoredEngineKind.AuroraPostgres, ct);

            var start = DateTime.UtcNow.AddHours(-4);
            foreach (var database in new[] { "appdb", "reportdb", "auditdb" })
            {
                await SeedSeriesAsync(store, ct, start, database, [null, null, null]);
            }

            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            using var json = JsonDocument.Parse(await DarlingMcpPgDatabaseTools.GetPgDatabaseStats(dataSource, ServerName, 24, 20, null, null, ct));

            var reason = json.RootElement.GetProperty("checksum_server_finding").GetString();
            Assert.False(string.IsNullOrWhiteSpace(reason));

            var databases = json.RootElement.GetProperty("databases").EnumerateArray().ToList();
            Assert.Equal(3, databases.Count);
            foreach (var database in databases)
            {
                Assert.Equal(JsonValueKind.Null, database.GetProperty("checksum_failures").ValueKind);
                Assert.Equal(JsonValueKind.Null, database.GetProperty("checksum_finding").ValueKind);
            }

            Assert.Equal(1, CountStrings(json.RootElement, reason!));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>How many string values anywhere in the payload equal <paramref name="value"/>.</summary>
    private static int CountStrings(JsonElement element, string value) => element.ValueKind switch
    {
        JsonValueKind.String => string.Equals(element.GetString(), value, StringComparison.Ordinal) ? 1 : 0,
        JsonValueKind.Array => element.EnumerateArray().Sum(e => CountStrings(e, value)),
        JsonValueKind.Object => element.EnumerateObject().Sum(p => CountStrings(p.Value, value)),
        _ => 0,
    };

    private static async Task RegisterAsync(NpgsqlConnection store, int major, string engineKind, CancellationToken ct)
    {
        await DarlingMcpTestData.RegisterServerAsync(store, ServerId, ServerName, ct);
        await DarlingMcpTestData.ExecAsync(store, ct, "UPDATE servers SET created_date = $2 WHERE server_id = $1", ServerId, DarlingMcpTestData.Naive(DateTime.UtcNow.AddDays(-30)));
        await DarlingMcpTestData.ExecAsync(store, ct, "UPDATE servers SET engine_kind = $2, postgres_major_version = $3 WHERE server_id = $1", ServerId, engineKind, major);
    }

    /// <summary>One database, one filled sample every five minutes (tup_returned set on each, so each counts as filled), with the given checksum counts, oldest first.</summary>
    private static async Task SeedSeriesAsync(NpgsqlConnection store, CancellationToken ct, DateTime start, string database, IReadOnlyList<long?> checksums)
    {
        for (var i = 0; i < checksums.Count; i++)
        {
            await SeedSampleAsync(store, ct, database, start.AddMinutes(5 * i), CollectionIdGenerator.Next(), i, checksums[i]);
        }
    }

    /// <summary>
    /// A sample with no count, then two samples that share one collection_time. The one with the higher collection_id carries a count and is inserted
    /// first, so only collection_id puts it newest.
    /// </summary>
    private static async Task SeedTiedSamplesAsync(NpgsqlConnection store, CancellationToken ct, DateTime start, string database)
    {
        await SeedSampleAsync(store, ct, database, start, CollectionIdGenerator.Next(), 0, null);

        var tiedTime = start.AddMinutes(5);
        var lowerId = CollectionIdGenerator.Next();
        var higherId = CollectionIdGenerator.Next();
        await SeedSampleAsync(store, ct, database, tiedTime, higherId, 2, 5);
        await SeedSampleAsync(store, ct, database, tiedTime, lowerId, 1, null);
    }

    /// <summary>One filled sample (tup_returned set), its counters rising with <paramref name="ordinal"/>.</summary>
    private static async Task SeedSampleAsync(NpgsqlConnection store, CancellationToken ct, string database, DateTime time, long collectionId, int ordinal, long? checksum)
    {
        await DarlingMcpTestData.ExecAsync(store, ct, @"
INSERT INTO pg_database_stats
    (collection_id, collection_time, server_id, server_name, database_name,
     xact_commit, xact_rollback, blks_read, blks_hit, temp_files, temp_bytes, deadlocks, tup_returned, checksum_failures)
VALUES ($1, $2, $3, $4, $5, $6, 0, 0, 0, 0, 0, 0, $7, $8)",
            collectionId, DarlingMcpTestData.Naive(DarlingMcpTestData.TruncateToSeconds(time)), ServerId, ServerName, database,
            100L + 10 * ordinal, 1_000L + 100 * ordinal, checksum);
    }
}
