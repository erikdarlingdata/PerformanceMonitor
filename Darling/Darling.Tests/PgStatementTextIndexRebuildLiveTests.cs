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
/// #12193: the one-time rebuild of the stored statement text table's indexes. The three target indexes (the primary key and the two over last_seen) are
/// bloated the way the stamp bloats them (rows inserted, most of them deleted, vacuumed), and a run rebuilds them only when every enabled server has its
/// stamp key and no done marker exists, then writes the marker. The class also covers an invalid index copy that stays on the table (no marker, a retry,
/// then a finish once the lock is gone) and a store with no server row at all (#12208).
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. It reaches DARLING_TEST_PG only to create and drop its own database. */
public sealed class PgStatementTextIndexRebuildLiveTests
{
    private const string PrimaryKey = "collect.pg_statement_text_pkey";
    private const string LastSeenIndex = "collect.idx_pg_statement_text_last_seen";

    /// <summary>The three indexes the pass rebuilds: the primary key, the background build over (server_id, last_seen) and the older one over last_seen.</summary>
    private static readonly string[] TargetIndexes = [PrimaryKey, QueryStoreBackgroundIndexes.StatementTextServerLastSeenIndexName, LastSeenIndex];

    /// <summary>The test threshold: the bloat the test builds is several times this.</summary>
    private const long TestThresholdBytes = 1024 * 1024;

    /// <summary>The pass's own lock wait in the leftover test: a held lock fails the drop at once instead of waiting out the rebuild's long bound.</summary>
    private const string ShortLockTimeoutOptions = "-c lock_timeout=200";

    private static Task SeedServersAsync(NpgsqlConnection c, int count, CancellationToken ct) =>
        ExecAsync(c, FormattableString.Invariant($@"INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
SELECT g, 'pg-' || g, 'Server' || g, TRUE, 16, now() AT TIME ZONE 'UTC', now() AT TIME ZONE 'UTC' FROM generate_series(1, {count}) AS g"), ct);

    private static Task WriteStampKeyAsync(NpgsqlConnection c, int serverId, CancellationToken ct) =>
        ExecAsync(c, FormattableString.Invariant($@"INSERT INTO collect.collector_state (server_id, collector_name, state_key, state_value, updated_at)
VALUES ({serverId}, '{PgStatementText.CollectorName}', '{PgStatementText.StoredTextStampedStateKey}', '2026-11-18T03:00:00.0000000', TIMESTAMP '2026-11-18 03:00:00')"), ct);

    /* One stored statement of the server: the stamp lists only an enabled server that holds stored text. */
    private static Task SeedOneStoredTextAsync(NpgsqlConnection c, int serverId, CancellationToken ct) =>
        ExecAsync(c, FormattableString.Invariant($@"INSERT INTO collect.pg_statement_text (server_id, queryid, query_text, first_seen, last_seen)
VALUES ({serverId}, 1, 'SELECT 2', timestamp '2026-01-01', timestamp '2026-01-01')"), ct);

    private static Task WriteDoneMarkerAsync(NpgsqlConnection c, CancellationToken ct) =>
        ExecAsync(c, FormattableString.Invariant($@"INSERT INTO collect.collector_state (server_id, collector_name, state_key, state_value, updated_at)
VALUES (0, '{PgStatementText.CollectorName}', '{PgStatementText.StoredTextIndexesRebuiltStateKey}', '2026-11-18T03:00:00.0000000', TIMESTAMP '2026-11-18 03:00:00')"), ct);

    private static Task<long> MarkersAsync(NpgsqlConnection c, CancellationToken ct) =>
        CountAsync(c, FormattableString.Invariant($"SELECT count(*) FROM collect.collector_state WHERE server_id = 0 AND collector_name = '{PgStatementText.CollectorName}' AND state_key = '{PgStatementText.StoredTextIndexesRebuiltStateKey}'"), ct);

    /* Inserts rows with growing keys and growing last_seen values, deletes fifteen sixteenths of them by hash (the hash is random, so every leaf page of every
       index keeps a few), vacuums so the dead entries are reusable, and analyzes so the estimate sees the new row count. The index files keep their size: that
       is the bloat. */
    private static async Task BloatTheTextTableAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await ExecAsync(c, @"INSERT INTO collect.pg_statement_text (server_id, queryid, query_text, first_seen, last_seen)
SELECT 1, g, 'SELECT 1', timestamp '2026-01-01', timestamp '2026-01-01' + g * interval '1 second' FROM generate_series(1, 200000) AS g", ct);
        await ExecAsync(c, "DELETE FROM collect.pg_statement_text WHERE substr(md5(queryid::text), 1, 1) <> '0'", ct);
        await ExecAsync(c, "VACUUM collect.pg_statement_text", ct);
        await ExecAsync(c, "ANALYZE collect.pg_statement_text", ct);
    }

    private static Task<long> IndexOidAsync(NpgsqlConnection c, string index, CancellationToken ct) =>
        CountAsync(c, $"SELECT '{index}'::regclass::oid::bigint", ct);

    private static Task<long> PrimaryKeyOidAsync(NpgsqlConnection c, CancellationToken ct) => IndexOidAsync(c, PrimaryKey, ct);

    private static Task<long> ValidIndexCountAsync(NpgsqlConnection c, string index, CancellationToken ct) =>
        CountAsync(c, $"SELECT count(*) FROM pg_index WHERE indexrelid = '{index}'::regclass AND indisvalid", ct);

    /* A unique concurrent build over a column that repeats fails and leaves its index behind, invalid: the copy a failed concurrent rebuild leaves. */
    private static async Task LeaveAnInvalidCopyAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await ExecAsync(c, @"INSERT INTO collect.pg_statement_text (server_id, queryid, query_text, first_seen, last_seen)
VALUES (1, 1, 'SELECT 1', timestamp '2026-01-01', timestamp '2026-01-01'), (1, 2, 'SELECT 2', timestamp '2026-01-01', timestamp '2026-01-01')", ct);
        var ex = await Assert.ThrowsAsync<PostgresException>(() =>
            ExecAsync(c, "CREATE UNIQUE INDEX CONCURRENTLY pg_statement_text_pkey_ccnew ON collect.pg_statement_text (server_id)", ct));
        Assert.Equal(PostgresErrorCodes.UniqueViolation, ex.SqlState);
        Assert.Equal(1, await InvalidIndexesAsync(c, ct));
    }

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

    /// <summary>One enabled server holds stored text and has no stamp key, so the stamp still has rows to write: the pass rebuilds nothing and writes no marker.</summary>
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
        await SeedOneStoredTextAsync(store, 2, ct);
        var size = await PrimaryKeySizeAsync(store, ct);
        Assert.True(size > 4 * TestThresholdBytes, $"the loop should leave a bloated index, it holds {size} bytes");
        var oids = await IndexOidsAsync(store, ct);

        var result = await PgStatementTextIndexRebuild.RunOnceAsync(postgres, new ListLogger(), TestThresholdBytes, ct);

        Assert.Equal(PgStatementTextIndexRebuild.Outcome.NotReady, result.Outcome);
        Assert.Equal(oids, await IndexOidsAsync(store, ct));
        Assert.Equal(size, await PrimaryKeySizeAsync(store, ct));
        Assert.Equal(0, await MarkersAsync(store, ct));
    }

    /// <summary>
    /// Every enabled server has its stamp key and no marker exists: the table holds its three target indexes (the background one is built through the
    /// product's own ensure), each bloated by the same deletes, and each is rebuilt, smaller and valid. The marker is written.
    /// </summary>
    [Fact]
    public async Task WhenEveryEnabledServerHasItsStampKey_EachTargetIndexIsRebuilt_AndTheMarkerIsWritten()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedServersAsync(store, 2, ct);
        await WriteStampKeyAsync(store, 1, ct);
        await WriteStampKeyAsync(store, 2, ct);
        await QueryStoreBackgroundIndexes.EnsureAsync(store, QueryStoreBackgroundIndexes.StatementTextServerLastSeen, new ListLogger(), ct);
        await BloatTheTextTableAsync(store, ct);
        var sizeBefore = await PrimaryKeySizeAsync(store, ct);
        Assert.True(sizeBefore > 4 * TestThresholdBytes, $"the loop should leave a bloated index, it holds {sizeBefore} bytes");
        var oidsBefore = new long[TargetIndexes.Length];
        for (var i = 0; i < TargetIndexes.Length; i++)
        {
            oidsBefore[i] = await IndexOidAsync(store, TargetIndexes[i], ct);
        }

        var result = await PgStatementTextIndexRebuild.RunOnceAsync(postgres, new ListLogger(), TestThresholdBytes, ct);

        Assert.Equal(PgStatementTextIndexRebuild.Outcome.Finished, result.Outcome);
        Assert.Equal(TargetIndexes.Length, result.Rebuild.Rebuilt);
        Assert.Equal(0, result.Rebuild.Failed);
        for (var i = 0; i < TargetIndexes.Length; i++)
        {
            Assert.NotEqual(oidsBefore[i], await IndexOidAsync(store, TargetIndexes[i], ct));
            Assert.Equal(1, await ValidIndexCountAsync(store, TargetIndexes[i], ct));
        }

        var sizeAfter = await PrimaryKeySizeAsync(store, ct);
        Assert.True(sizeAfter < sizeBefore / 2, $"the rebuild should return the dead space: {sizeBefore} bytes before, {sizeAfter} after");
        Assert.Equal(0, await InvalidIndexesAsync(store, ct));
        Assert.Equal(1, await MarkersAsync(store, ct));
    }

    /// <summary>A disabled server that holds stored text and never got a stamp key does not hold the pass: the stamp walks enabled servers only.</summary>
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
        await SeedOneStoredTextAsync(store, 2, ct);
        var oidBefore = await PrimaryKeyOidAsync(store, ct);

        var result = await PgStatementTextIndexRebuild.RunOnceAsync(postgres, new ListLogger(), TestThresholdBytes, ct);

        Assert.Equal(PgStatementTextIndexRebuild.Outcome.Finished, result.Outcome);
        Assert.NotEqual(oidBefore, await PrimaryKeyOidAsync(store, ct));
        Assert.Equal(1, await MarkersAsync(store, ct));
    }

    /// <summary>An enabled server with no stored text and no stamp key does not hold the pass: the stamp has nothing to write for it.</summary>
    [Fact]
    public async Task AnEnabledServerWithNoStoredText_DoesNotHoldTheRebuild()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedServersAsync(store, 2, ct);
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

    /// <summary>A store with no server row at all (a fresh install) has nothing to wait for: the pass finishes and writes the marker.</summary>
    [Fact]
    public async Task OnAStoreWithNoServerRow_TheRunFinishes_AndTheMarkerIsWritten()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        Assert.Equal(0, await CountAsync(store, "SELECT count(*) FROM collect.servers", ct));

        var result = await PgStatementTextIndexRebuild.RunOnceAsync(postgres, new ListLogger(), ct);

        Assert.Equal(PgStatementTextIndexRebuild.Outcome.Finished, result.Outcome);
        Assert.Equal(0, result.Rebuild.Failed);
        Assert.Equal(1, await MarkersAsync(store, ct));
    }

    /// <summary>
    /// The rebuilds fail nowhere, but the drop of an invalid index copy fails because another session holds a lock on the table and the pass gives up on
    /// the lock: the copy stays, so no marker is written and the outcome is a retry. Once the lock is gone, the next run drops the copy, finishes and
    /// writes the marker.
    /// </summary>
    [Fact]
    public async Task WhenAnInvalidIndexCopyStaysOnTheTable_NoMarkerIsWritten_AndTheNextRunDropsItAndFinishes()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var store = await OpenStoreAsync(scratch, ct);
        await using var holder = new NpgsqlConnection(scratch.ConnectionString);
        await holder.OpenAsync(ct);
        await using var postgres = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { Options = ShortLockTimeoutOptions }.ConnectionString);
        await SeedServersAsync(store, 1, ct);
        await WriteStampKeyAsync(store, 1, ct);
        /* Autovacuum and autoanalyze stay away from the table, so the drop after the release cannot meet them (#12208). */
        await ExecAsync(store, "ALTER TABLE collect.pg_statement_text SET (autovacuum_enabled = false)", ct);
        await LeaveAnInvalidCopyAsync(store, ct);

        await using (var lockTransaction = await holder.BeginTransactionAsync(ct))
        {
            await ExecAsync(holder, "LOCK TABLE collect.pg_statement_text IN SHARE MODE", ct);

            var held = await PgStatementTextIndexRebuild.RunOnceAsync(postgres, new ListLogger(), ct);

            Assert.Equal(PgStatementTextIndexRebuild.Outcome.Retry, held.Outcome);
            Assert.Equal(0, held.Rebuild.Failed);
            Assert.StartsWith(PgStatementTextIndexRebuild.LeftoverStaysDetail, held.Rebuild.Detail, StringComparison.Ordinal);
            var step = PgStatementTextIndexRebuild.StepCountsFor(held);
            Assert.True(step.Failed >= 1, $"a retry over a leftover copy must record a failed count of at least 1, it recorded {step.Failed}");
            Assert.Equal(held.Rebuild.Detail, step.Detail);
            Assert.Equal(1, await InvalidIndexesAsync(store, ct));
            Assert.Equal(0, await MarkersAsync(store, ct));
            await lockTransaction.CommitAsync(ct);
        }

        var released = await PgStatementTextIndexRebuild.RunOnceAsync(postgres, new ListLogger(), ct);

        Assert.Equal(PgStatementTextIndexRebuild.Outcome.Finished, released.Outcome);
        Assert.Equal(1, released.Rebuild.Dropped);
        Assert.Equal(0, await InvalidIndexesAsync(store, ct));
        Assert.Equal(1, await MarkersAsync(store, ct));
    }
}
