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
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12130: the data corruption signals the store already holds. <c>PG_CHECKSUM_FAILURES</c> scores an increase of
/// <c>pg_database_stats.checksum_failures</c> inside the window at the CRITICAL band, and never reads a NULL counter, a
/// stats reset or a restart as failures. <c>PG_POSTURE_DATA_CHECKSUMS</c> scores <c>data_checksums = off</c> from the config
/// snapshot at the advisory band.
/// </summary>
[Collection("live-postgres")]
public sealed class PgTargetChecksumTests
{
    private const string FailuresServerName = "pgtarget-checksum-failures";
    private const string ResetsServerName = "pgtarget-checksum-resets";
    private const string PostureServerName = "pgtarget-checksum-posture";
    private const string AuroraServerName = "pgtarget-checksum-aurora";
    private const string CadenceServerName = "pgtarget-checksum-cadence";
    private static readonly int FailuresServerId = ServerIdHelper.GetDeterministicHashCode(FailuresServerName);
    private static readonly int ResetsServerId = ServerIdHelper.GetDeterministicHashCode(ResetsServerName);
    private static readonly int PostureServerId = ServerIdHelper.GetDeterministicHashCode(PostureServerName);
    private static readonly int AuroraServerId = ServerIdHelper.GetDeterministicHashCode(AuroraServerName);
    private static readonly int CadenceServerId = ServerIdHelper.GetDeterministicHashCode(CadenceServerName);

    [Fact]
    public async Task AnIncreaseInTheWindow_IsACriticalFinding_NamingTheCountAndTheDatabase()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the checksum failure test.");
        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, FailuresServerId, FailuresServerName, "postgres", 18, ct);
            var end = LiveClock.AnchoredEnd();
            var start = end.AddHours(-4);

            /* 7 failures in appdb at minute 100, 2 in the shared catalogs (NULL name) at minute 200, and a database whose
               counter is NULL throughout (checksums off): it adds nothing and is no error. */
            await PlantAsync(connection, FailuresServerId, FailuresServerName, start, "appdb", 1, "CASE WHEN n >= 100 THEN 7 ELSE 0 END", "NULL", ct);
            await PlantAsync(connection, FailuresServerId, FailuresServerName, start, null, 2, "CASE WHEN n >= 200 THEN 2 ELSE 0 END", "NULL", ct);
            await PlantAsync(connection, FailuresServerId, FailuresServerName, start, "nochecks", 3, "NULL", "NULL", ct);

            var facts = await CollectAsync(postgres, FailuresServerId, FailuresServerName, start, end);

            var fact = Assert.Single(facts, f => f.Key == PgTargetFactKeys.ChecksumFailures);
            Assert.Equal(9, fact.Value);
            Assert.Equal("appdb", fact.DatabaseName);
            Assert.Equal(2, fact.Metadata["databases_affected"]);
            Assert.Equal(7, fact.Metadata["top_database_count"]);
            Assert.Equal(4.0, fact.Metadata["window_hours"], precision: 6);
            Assert.Equal(PgTargetScorer.ChecksumFailuresBand, PgTargetScorer.ScoreBase(fact));

            var advice = PgTargetAdvice.Compose(PgTargetFactKeys.ChecksumFailures, new Dictionary<string, Fact> { [fact.Key] = fact });
            Assert.NotNull(advice);
            Assert.Contains("9 page checksum failures", advice!.Headline, StringComparison.Ordinal);
            Assert.Contains("appdb", advice.Headline, StringComparison.Ordinal);
            Assert.Contains("4-hour window", advice.Headline, StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task ACounterStoredOnOneCaptureInFifteen_StillFiresAcrossTheNullRowsBetween()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the checksum fill cadence test.");
        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, CadenceServerId, CadenceServerName, "postgres", 18, ct);
            var end = LiveClock.AnchoredEnd();
            var start = end.AddHours(-4);

            /* The collector's real shape (V367, #12053): the counter and tup_returned on every 15th minute, NULL on the 14 rows
               between, so a LAG over every row sees a NULL predecessor for each stored value. The counter reads 0, then 3 from
               minute 100 (first stored at 105), then 8 from minute 200 (first stored at 210): 8 failures in the window. */
            await PlantAsync(connection, CadenceServerId, CadenceServerName, start, "appdb", 1,
                "CASE WHEN n >= 200 THEN 8 WHEN n >= 100 THEN 3 ELSE 0 END", "NULL", ct);

            var facts = await CollectAsync(postgres, CadenceServerId, CadenceServerName, start, end);

            var fact = Assert.Single(facts, f => f.Key == PgTargetFactKeys.ChecksumFailures);
            Assert.Equal(8, fact.Value);
            Assert.Equal("appdb", fact.DatabaseName);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task AResetARestartOrANullCounter_IsNeverReadAsFailures()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the checksum reset test.");
        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, ResetsServerId, ResetsServerName, "postgres", 18, ct);
            var end = LiveClock.AnchoredEnd();
            var start = end.AddHours(-4);
            var resetAt = "TIMESTAMP '2000-01-01 00:00:00'";

            /* An explicit reset: 50 old failures, then a stats reset and 2 new ones. The counter falls. */
            await PlantAsync(connection, ResetsServerId, ResetsServerName, start, "fell", 1,
                "CASE WHEN n >= 100 THEN 2 ELSE 50 END", $"CASE WHEN n >= 100 THEN {resetAt} ELSE NULL END", ct);
            /* A reset where the counter climbs back PAST its old value inside one interval: 3 before, 9 after. A difference
               clamped to zero would read it as 6 failures. */
            await PlantAsync(connection, ResetsServerId, ResetsServerName, start, "climbed", 2,
                "CASE WHEN n >= 100 THEN 9 ELSE 3 END", $"CASE WHEN n >= 100 THEN {resetAt} ELSE NULL END", ct);
            /* A restart the timestamp cannot see: the counter falls and stats_reset is unchanged. */
            await PlantAsync(connection, ResetsServerId, ResetsServerName, start, "restarted", 3,
                "CASE WHEN n >= 100 THEN 2 ELSE 50 END", resetAt, ct);
            /* A counter that is NULL (PostgreSQL older than 12, or checksums off) on every sample. */
            await PlantAsync(connection, ResetsServerId, ResetsServerName, start, "nullcounter", 4, "NULL", "NULL", ct);

            var facts = await CollectAsync(postgres, ResetsServerId, ResetsServerName, start, end);
            Assert.DoesNotContain(facts, f => f.Key == PgTargetFactKeys.ChecksumFailures);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task DataChecksumsOff_IsAnAdvisoryPostureFact_AndOnAuroraIsPlatformManagedAndUngraded()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the data_checksums posture test.");
        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, PostureServerId, PostureServerName, "postgres", 17, ct);
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, AuroraServerId, AuroraServerName, "aurora-postgres", 17, ct);
            var end = LiveClock.AnchoredEnd();
            var start = end.AddHours(-4);
            await PlantAsync(connection, PostureServerId, PostureServerName, start, "appdb", 1, "NULL", "NULL", ct);
            await PlantAsync(connection, AuroraServerId, AuroraServerName, start, "appdb", 1, "NULL", "NULL", ct);
            await PlantConfigAsync(connection, PostureServerId, PostureServerName, end.AddMinutes(-40), "off", ct);
            await PlantConfigAsync(connection, AuroraServerId, AuroraServerName, end.AddMinutes(-40), "off", ct);

            var stock = (await CollectAsync(postgres, PostureServerId, PostureServerName, start, end))
                .Single(f => f.Key == PgTargetFactKeys.PostureDataChecksums);
            Assert.Equal(PgTargetSources.PostureSource, stock.Source);
            Assert.Equal(1, stock.Value);
            Assert.Equal(0, stock.Metadata["managed_by_platform"]);
            Assert.Equal(0, stock.Metadata["requires_restart"]);
            Assert.Equal(0.4, PgTargetScorer.ScoreBase(stock));

            var block = PgTargetAdvice.Compose(PgTargetFactKeys.PostureDataChecksums, new Dictionary<string, Fact> { [stock.Key] = stock });
            Assert.NotNull(block);
            Assert.Contains("data_checksums = off", block!.Investigation, StringComparison.Ordinal);
            Assert.Contains("pg_checksums --enable", block.Remediation, StringComparison.Ordinal);
            Assert.Contains("initdb --data-checksums", block.Remediation, StringComparison.Ordinal);
            Assert.Contains("PostgreSQL 18 initdb turns checksums on by default", block.Investigation, StringComparison.Ordinal);
            foreach (var word in PgTargetPostureTests.OptimisationVocabulary)
                Assert.DoesNotContain(word, block.Headline + block.Investigation + block.Remediation, StringComparison.OrdinalIgnoreCase);

            var aurora = (await CollectAsync(postgres, AuroraServerId, AuroraServerName, start, end))
                .Single(f => f.Key == PgTargetFactKeys.PostureDataChecksums);
            Assert.Equal(1, aurora.Metadata["managed_by_platform"]);
            Assert.Equal(0.0, PgTargetScorer.ScoreBase(aurora));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    private static async Task<IReadOnlyList<Fact>> CollectAsync(NpgsqlDataSource postgres, int serverId, string serverName, DateTime start, DateTime end)
    {
        var collector = new PgTargetFactCollector(postgres);
        var context = new AnalysisContext
        {
            ServerId = serverId,
            ServerName = serverName,
            TimeRangeStart = start,
            TimeRangeEnd = end,
            ServerUtcOffset = TimeSpan.Zero,
        };
        return await collector.CollectFactsAsync(context);
    }

    /// <summary>One database's minute-by-minute rows over the window (n = 0..240), shaped like the collector's (#12053, V367):
    /// <paramref name="checksumExpr"/> and <c>tup_returned</c> are stored on every 15th row (the collector's FillInterval) and are
    /// NULL on the rows between. <paramref name="checksumExpr"/> and <paramref name="resetExpr"/> are test-owned SQL over <c>n</c>
    /// (<paramref name="resetExpr"/> is stored on every row, as the collector stores stats_reset). <paramref name="series"/> keeps
    /// the collection ids apart.</summary>
    private static async Task PlantAsync(
        NpgsqlConnection connection, int serverId, string serverName, DateTime start, string? database, int series,
        string checksumExpr, string resetExpr, CancellationToken ct)
    {
        using var command = new NpgsqlCommand($@"
INSERT INTO pg_database_stats
    (collection_id, collection_time, server_id, server_name, database_name,
     xact_commit, xact_rollback, blks_read, blks_hit, temp_files, temp_bytes, deadlocks, stats_reset, tup_returned, checksum_failures)
SELECT $1 + n + $5 * 1000, $2 + (n * interval '1 minute'), $3, $4, $6::text,
       100 * n, 0, 0, 1000 * n, 0, 0, 0, {resetExpr},
       CASE WHEN n % 15 = 0 THEN 500 * n END,
       CASE WHEN n % 15 = 0 THEN CAST({checksumExpr} AS bigint) END
FROM generate_series(0, 240) AS n", connection) { CommandTimeout = 300 };
        command.Parameters.AddWithValue(CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(start);
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(serverName);
        command.Parameters.AddWithValue(series);
        command.Parameters.AddWithValue(database is null ? DBNull.Value : database);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task PlantConfigAsync(NpgsqlConnection connection, int serverId, string serverName, DateTime at, string setting, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO pg_server_config
    (collection_id, collection_time, server_id, server_name, name, setting, unit, category, context, vartype,
     source, boot_val, reset_val, sourcefile, sourceline, pending_restart, short_desc)
VALUES ($1, $2, $3, $4, 'data_checksums', $5, NULL, 'Preset Options', 'internal', 'bool', 'default', 'off', $5, NULL, NULL, false, NULL)", connection);
        command.Parameters.AddWithValue(CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(at);
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(serverName);
        command.Parameters.AddWithValue(setting);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var ids = $"{FailuresServerId}, {ResetsServerId}, {PostureServerId}, {AuroraServerId}, {CadenceServerId}";
        using var cleanup = new NpgsqlCommand(
            $"DELETE FROM pg_server_config WHERE server_id IN ({ids}); " +
            $"DELETE FROM pg_database_stats WHERE server_id IN ({ids}); " +
            $"DELETE FROM analysis_findings WHERE server_id IN ({ids}); " +
            $"DELETE FROM analysis_muted WHERE server_id IN ({ids}); " +
            $"DELETE FROM servers WHERE server_id IN ({ids});", connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
