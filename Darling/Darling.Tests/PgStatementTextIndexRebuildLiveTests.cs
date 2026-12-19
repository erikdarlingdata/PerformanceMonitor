/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static Darling.Tests.QueryStoreIntervalRetentionTestKit;

namespace Darling.Tests;

/// <summary>
/// #12193: the one-time rebuild of the stored statement text table's indexes. The primary key is bloated the way the stamp bloats it (rows inserted, most
/// of them deleted, vacuumed), and a run rebuilds it only when every enabled server has its stamp key and no done marker exists, then writes the marker.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. It reaches DARLING_TEST_PG only to create and drop its own database. */
public sealed class PgStatementTextIndexRebuildLiveTests
{
    private const string PrimaryKey = "collect.pg_statement_text_pkey";

    /// <summary>The test threshold: the bloat the test builds is several times this.</summary>
    private const long TestThresholdBytes = 1024 * 1024;

    private static Task SeedServersAsync(NpgsqlConnection c, int count, CancellationToken ct) =>
        ExecAsync(c, FormattableString.Invariant($@"INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
SELECT g, 'pg-' || g, 'Server' || g, TRUE, 16, now() AT TIME ZONE 'UTC', now() AT TIME ZONE 'UTC' FROM generate_series(1, {count}) AS g"), ct);

    private static Task WriteStampKeyAsync(NpgsqlConnection c, int serverId, CancellationToken ct) =>
        ExecAsync(c, FormattableString.Invariant($@"INSERT INTO collect.collector_state (server_id, collector_name, state_key, state_value, updated_at)
VALUES ({serverId}, '{PgStatementText.CollectorName}', '{PgStatementText.StoredTextStampedStateKey}', '2026-11-18T03:00:00.0000000', TIMESTAMP '2026-11-18 03:00:00')"), ct);

    private static Task WriteDoneMarkerAsync(NpgsqlConnection c, CancellationToken ct) =>
        ExecAsync(c, FormattableString.Invariant($@"INSERT INTO collect.collector_state (server_id, collector_name, state_key, state_value, updated_at)
VALUES (0, '{PgStatementText.CollectorName}', '{PgStatementText.StoredTextIndexesRebuiltStateKey}', '2026-11-18T03:00:00.0000000', TIMESTAMP '2026-11-18 03:00:00')"), ct);

    private static Task<long> MarkersAsync(NpgsqlConnection c, CancellationToken ct) =>
        CountAsync(c, FormattableString.Invariant($"SELECT count(*) FROM collect.collector_state WHERE server_id = 0 AND collector_name = '{PgStatementText.CollectorName}' AND state_key = '{PgStatementText.StoredTextIndexesRebuiltStateKey}'"), ct);

    /* Inserts rows with growing keys, deletes fifteen sixteenths of them by hash (the hash is random, so every leaf page keeps a few), vacuums so the dead
       entries are reusable, and analyzes so the estimate sees the new row count. The index files keep their size: that is the bloat. */
    private static async Task BloatTheTextTableAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await ExecAsync(c, @"INSERT INTO collect.pg_statement_text (server_id, queryid, query_text, first_seen, last_seen)
SELECT 1, g, 'SELECT 1', timestamp '2026-01-01', timestamp '2026-01-01' + (g % 500) * interval '1 minute' FROM generate_series(1, 200000) AS g", ct);
        await ExecAsync(c, "DELETE FROM collect.pg_statement_text WHERE substr(md5(queryid::text), 1, 1) <> '0'", ct);
        await ExecAsync(c, "VACUUM collect.pg_statement_text", ct);
        await ExecAsync(c, "ANALYZE collect.pg_statement_text", ct);
    }

    private static Task<long> PrimaryKeyOidAsync(NpgsqlConnection c, CancellationToken ct) =>
        CountAsync(c, $"SELECT '{PrimaryKey}'::regclass::oid::bigint", ct);

    private static Task<long> PrimaryKeySizeAsync(NpgsqlConnection c, CancellationToken ct) =>
        CountAsync(c, $"SELECT pg_relation_size('{PrimaryKey}'::regclass)", ct);

    /// <summary>The oids of the table's indexes, as one text: a rebuild gives an index a new oid, so any rebuild changes it.</summary>
    private static async Task<string> IndexOidsAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT string_agg(indexrelid::text, ',' ORDER BY indexrelid) FROM pg_index WHERE indrelid = 'collect.pg_statement_text'::regclass", c);
        return Convert.ToString(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture) ?? string.Empty;
    }

    private static Task<long> InvalidIndexesAsync(NpgsqlConnection c, CancellationToken ct) =>
        CountAsync(c, "SELECT count(*) FROM pg_index WHERE indrelid = 'collect.pg_statement_text'::regclass AND NOT indisvalid", ct);

    /// <summary>One enabled server has no stamp key, so the stamp still has rows to write: the pass rebuilds nothing and writes no marker.</summary>
    [Fact]
    public async Task WhileAnEnabledServerHasNoStampKey_NothingIsRebuilt_AndNoMarkerIsWritten()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedServersAsync(store, 2, ct);
        await WriteStampKeyAsync(store, 1, ct);
        await BloatTheTextTableAsync(store, ct);
        var size = await PrimaryKeySizeAsync(store, ct);
        Assert.True(size > 4 * TestThresholdBytes, $"the loop should leave a bloated index, it holds {size} bytes");
        var oids = await IndexOidsAsync(store, ct);

        var result = await PgStatementTextIndexRebuild.RunOnceAsync(postgres, new ListLogger(), TestThresholdBytes, ct);

        Assert.Equal(PgStatementTextIndexRebuild.Outcome.NotReady, result.Outcome);
        Assert.Equal(oids, await IndexOidsAsync(store, ct));
        Assert.Equal(size, await PrimaryKeySizeAsync(store, ct));
        Assert.Equal(0, await MarkersAsync(store, ct));
    }

    /// <summary>Every enabled server has its stamp key and no marker exists: the bloated index is rebuilt, smaller and valid, and the marker is written.</summary>
    [Fact]
    public async Task WhenEveryEnabledServerHasItsStampKey_TheBloatedIndexIsRebuilt_AndTheMarkerIsWritten()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedServersAsync(store, 2, ct);
        await WriteStampKeyAsync(store, 1, ct);
        await WriteStampKeyAsync(store, 2, ct);
        await BloatTheTextTableAsync(store, ct);
        var sizeBefore = await PrimaryKeySizeAsync(store, ct);
        var oidBefore = await PrimaryKeyOidAsync(store, ct);
        Assert.True(sizeBefore > 4 * TestThresholdBytes, $"the loop should leave a bloated index, it holds {sizeBefore} bytes");

        var result = await PgStatementTextIndexRebuild.RunOnceAsync(postgres, new ListLogger(), TestThresholdBytes, ct);

        Assert.Equal(PgStatementTextIndexRebuild.Outcome.Finished, result.Outcome);
        Assert.True(result.Rebuild.Rebuilt >= 1, "the bloated primary key should have been rebuilt");
        Assert.Equal(0, result.Rebuild.Failed);
        Assert.NotEqual(oidBefore, await PrimaryKeyOidAsync(store, ct));
        var sizeAfter = await PrimaryKeySizeAsync(store, ct);
        Assert.True(sizeAfter < sizeBefore / 2, $"the rebuild should return the dead space: {sizeBefore} bytes before, {sizeAfter} after");
        Assert.Equal(0, await InvalidIndexesAsync(store, ct));
        Assert.Equal(1, await MarkersAsync(store, ct));
    }

    /// <summary>A disabled server that never got a stamp key does not hold the pass: the stamp walks enabled servers only.</summary>
    [Fact]
    public async Task ADisabledServerWithNoStampKey_DoesNotHoldTheRebuild()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedServersAsync(store, 2, ct);
        await ExecAsync(store, "UPDATE collect.servers SET is_enabled = FALSE WHERE server_id = 2", ct);
        await WriteStampKeyAsync(store, 1, ct);
        await BloatTheTextTableAsync(store, ct);
        var oidBefore = await PrimaryKeyOidAsync(store, ct);

        var result = await PgStatementTextIndexRebuild.RunOnceAsync(postgres, new ListLogger(), TestThresholdBytes, ct);

        Assert.Equal(PgStatementTextIndexRebuild.Outcome.Finished, result.Outcome);
        Assert.NotEqual(oidBefore, await PrimaryKeyOidAsync(store, ct));
        Assert.Equal(1, await MarkersAsync(store, ct));
    }

    /// <summary>The marker exists: the pass does nothing, though the index is bloated again.</summary>
    [Fact]
    public async Task WithTheMarkerInPlace_NothingIsRebuilt_EvenWhenAnIndexIsBloatedAgain()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedServersAsync(store, 1, ct);
        await WriteStampKeyAsync(store, 1, ct);
        await WriteDoneMarkerAsync(store, ct);
        await BloatTheTextTableAsync(store, ct);
        var size = await PrimaryKeySizeAsync(store, ct);
        Assert.True(size > 4 * TestThresholdBytes, $"the loop should leave a bloated index, it holds {size} bytes");
        var oids = await IndexOidsAsync(store, ct);

        var result = await PgStatementTextIndexRebuild.RunOnceAsync(postgres, new ListLogger(), TestThresholdBytes, ct);

        Assert.Equal(PgStatementTextIndexRebuild.Outcome.NotDue, result.Outcome);
        Assert.Equal(oids, await IndexOidsAsync(store, ct));
        Assert.Equal(size, await PrimaryKeySizeAsync(store, ct));
        Assert.Equal(1, await MarkersAsync(store, ct));
    }

    /// <summary>Every key is present and no index clears the pass's own threshold: nothing is rebuilt and the marker is written, so a small store is done at once.</summary>
    [Fact]
    public async Task WhenNoIndexClearsTheThreshold_NothingIsRebuilt_AndTheMarkerIsStillWritten()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedServersAsync(store, 1, ct);
        await WriteStampKeyAsync(store, 1, ct);
        await BloatTheTextTableAsync(store, ct);
        var size = await PrimaryKeySizeAsync(store, ct);
        Assert.True(size > 4 * TestThresholdBytes, $"the loop should leave a bloated index, it holds {size} bytes");
        var oids = await IndexOidsAsync(store, ct);

        var result = await PgStatementTextIndexRebuild.RunOnceAsync(postgres, new ListLogger(), ct);

        Assert.Equal(PgStatementTextIndexRebuild.Outcome.Finished, result.Outcome);
        Assert.Equal(0, result.Rebuild.Rebuilt);
        Assert.Equal(0, result.Rebuild.Failed);
        Assert.Equal(oids, await IndexOidsAsync(store, ct));
        Assert.Equal(1, await MarkersAsync(store, ct));
    }
}
