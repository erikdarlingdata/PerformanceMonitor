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

/// <summary>#13335: healthy PostgreSQL states that raise no card, each through the real collector and scorer over a migrated store.</summary>
/* #1776 own-store: each test mints its own scratch database through ScratchPostgres. */
public sealed class PgAnalysisFalseCardsLiveTests
{
    private const int ServerId = 913335;
    private const string ServerName = "false-cards";
    private const long Gib = 1024L * 1024 * 1024;
    private static readonly DateTime s_end = DateTime.SpecifyKind(DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow), DateTimeKind.Unspecified);

    [Theory]
    [InlineData("alloydb-postgres", true)]
    [InlineData("cloudsql-postgres", false)]
    public async Task FsyncOff_IsGradedOnlyWhereTheOperatorOwnsIt(string engineKind, bool managed)
    {
        await using var store = await StoreAsync(engineKind, 16);
        foreach (var name in new[] { "fsync", "full_page_writes", "data_checksums", "synchronous_commit" })
            await store.SettingAsync(name, "off", null);

        var facts = await store.FactsAsync();

        foreach (var key in new[] { PgTargetFactKeys.PostureFsync, PgTargetFactKeys.PostureFullPageWrites, PgTargetFactKeys.PostureDataChecksums })
        {
            var fact = Assert.Single(facts, f => f.Key == key);
            Assert.Equal(managed, fact.Severity == 0);
            Assert.Equal(managed, PgTargetAdvice.Compose(key, facts.Where(f => f.Key == key).ToDictionary(f => f.Key))!.Headline.Contains("AlloyDB", StringComparison.Ordinal));
        }
        Assert.True(Assert.Single(facts, f => f.Key == PgTargetFactKeys.PostureSynchronousCommit).Severity > 0);
    }

    [Theory]
    [InlineData(16, "-1", 20_000_000, true)]
    [InlineData(17, "-1", 20_000_000, false)]
    [InlineData(16, "-1", 5_000, false)]
    [InlineData(16, "262144", 20_000_000, false)]
    [InlineData(16, "1048576", 400_000_000, false)]
    public async Task MaintenanceWorkMem_FiresOnlyWhenTheDeadTuplesDoNotFit(int major, string autovacuumWorkMemKb, long deadTuples, bool fires)
    {
        await using var store = await StoreAsync("postgres", major);
        await store.SettingAsync("maintenance_work_mem", "65536", "kB");
        await store.SettingAsync("autovacuum_work_mem", autovacuumWorkMemKb, "kB");
        for (var hour = 0; hour < 4; hour++)
        {
            await store.AutovacuumAsync(hour, dead: 10_000, inserts: 0, autovacuumCount: 1, table: "queue");
            await store.AutovacuumAsync(hour, dead: deadTuples, inserts: 0, autovacuumCount: 1, deadLine: deadTuples / 2);
        }

        var facts = await store.FactsAsync();

        var backlog = Assert.Single(facts, f => f.Key == PgTargetFactKeys.AutovacuumBacklog);
        Assert.True(backlog.Severity > 0);
        Assert.Equal("public.queue", backlog.ObjectName);
        Assert.Equal(fires, Assert.Single(facts, f => f.Key == PgTargetFactKeys.ConfigMaintWorkMem).Severity > 0);
        if (major == 16 && deadTuples > 10_000)
            Assert.Contains("public.events", PgTargetAdvice.Compose(PgTargetFactKeys.ConfigMaintWorkMem, facts.GroupBy(f => f.Key).ToDictionary(g => g.Key, g => g.First()))!.Headline, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ATablePastOnlyItsDeadLine_IsNotRatedByInsertsThatVacuumsKeepClearing()
    {
        await using var store = await StoreAsync("postgres", 16);
        for (var hour = 0; hour < 6; hour++)
            await store.AutovacuumAsync(hour, dead: 5_000, inserts: 50_000, autovacuumCount: 1_000 - hour * 18);

        var backlog = Assert.Single(await store.FactsAsync(), f => f.Key == PgTargetFactKeys.AutovacuumBacklog);

        Assert.Equal(5.0, backlog.Value);
        Assert.Equal(0, backlog.Metadata["backlog_arm_is_insert"]);
    }

    [Theory]
    [InlineData(18, false)]
    [InlineData(0, true)]
    public async Task ATableOverItsInsertLine_IsABacklogOnlyWhenNoVacuumFinishedBetweenSamples(long vacuumsPerHour, bool backlog)
    {
        await using var store = await StoreAsync("postgres", 16);
        for (var hour = 0; hour < 6; hour++)
            await store.AutovacuumAsync(hour, dead: 0, inserts: 5_000, autovacuumCount: 1_000 - hour * vacuumsPerHour);

        var facts = await store.FactsAsync();

        Assert.Equal(backlog, facts.Any(f => f.Key == PgTargetFactKeys.AutovacuumBacklog));
    }

    /// <summary>#13467: a manual VACUUM resets the insert count as an automatic one does.</summary>
    [Fact]
    public async Task AnInsertOnlyTableThatAScheduledVacuumKeepsClearing_IsNotABacklog()
    {
        await using var store = await StoreAsync("postgres", 16);
        for (var hour = 0; hour < 6; hour++)
            await store.AutovacuumAsync(hour, dead: 0, inserts: 5_000, autovacuumCount: 1_000, vacuumCount: 100 - hour);

        Assert.DoesNotContain(await store.FactsAsync(), f => f.Key == PgTargetFactKeys.AutovacuumBacklog);
    }

    /// <summary>#13467: only a newer capture of the table's own database says that the table has nothing pending.</summary>
    [Theory]
    [InlineData("appdb", false, false)]
    [InlineData("appdb", true, false)]
    [InlineData("otherdb", false, true)]
    [InlineData("otherdb", true, true)]
    public async Task ATableMissingFromTheNewestCaptureOfItsDatabase_HasNoBacklog(string newestCaptureOf, bool autovacuumDisabled, bool backlog)
    {
        await using var store = await StoreAsync("postgres", 16);
        for (var hour = 1; hour < 6; hour++)
            await store.AutovacuumAsync(hour, dead: 5_000, inserts: 0, autovacuumCount: 1_000, disabled: autovacuumDisabled);
        await store.AutovacuumAsync(0, dead: 1, inserts: 0, autovacuumCount: 1_000, table: "other", database: newestCaptureOf);

        var key = autovacuumDisabled ? PgTargetFactKeys.ConfigAutovacuumDisabled : PgTargetFactKeys.AutovacuumBacklog;

        Assert.Equal(backlog, (await store.FactsAsync()).Any(f => f.Key == key));
    }

    /// <summary>#13467: a newer capture that holds only a partitioned parent also says that the table has nothing pending.</summary>
    [Theory]
    [InlineData(PgTargetFactKeys.AutovacuumBacklog, false)]
    [InlineData(PgTargetFactKeys.AutovacuumBacklog, true)]
    [InlineData(PgTargetFactKeys.StaleStatistics, false)]
    [InlineData(PgTargetFactKeys.StaleStatistics, true)]
    public async Task ANewerCaptureWithOnlyAPartitionedParent_RetiresTheOlderTable(string key, bool newerCapture)
    {
        await using var store = await StoreAsync("postgres", 16);
        for (var hour = newerCapture ? 0 : 1; hour < 6; hour++)
            await store.AutovacuumAsync(hour, dead: 0, inserts: 0, autovacuumCount: 0, table: "parent", partitionedParent: true);
        for (var hour = 1; hour < 6; hour++)
            await store.AutovacuumAsync(hour, dead: 5_000, inserts: 0, autovacuumCount: 1_000, mods: 5_000);

        Assert.Equal(!newerCapture, (await store.FactsAsync()).Any(f => f.Key == key));
    }

    [Theory]
    [InlineData("8192", null, false)]
    [InlineData("4096", null, true)]
    [InlineData("4096", "1024", true)]
    [InlineData("4096", "2048", false)]
    [InlineData("0", "8192", false)]
    [InlineData("0", "4096", true)]
    [InlineData(null, null, true)]
    public async Task AWalDirectoryWithinWalKeepSize_IsNotAGrowth(string? walKeepMb, string? maxWalMb, bool fires)
    {
        await using var store = await StoreAsync("postgres", 16);
        if (walKeepMb is not null)
            await store.SettingAsync("wal_keep_size", walKeepMb, "MB");
        if (maxWalMb is not null)
            await store.SettingAsync("max_wal_size", maxWalMb, "MB");
        await store.WalDirectoryAsync(5, 2 * Gib);
        await store.WalDirectoryAsync(0.5, 6 * Gib);

        var fact = (await store.FactsAsync()).SingleOrDefault(f => f.Key == PgTargetFactKeys.WalDirectoryGrowth);

        Assert.Equal(fires, fact is not null);
        if (fact is not null)
            Assert.Equal(walKeepMb == "4096" ? 4 * Gib : 0, fact.Metadata.GetValueOrDefault("wal_keep_bytes"));
    }

    private static async Task<Store> StoreAsync(string engineKind, int major)
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the PostgreSQL false card live tests.");
        var ct = TestContext.Current.CancellationToken;
        var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var connection = await source.OpenConnectionAsync(ct);
        var store = new Store(scratch, source, connection, ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, ServerName, engineKind, major, ct);
        return store;
    }

    private sealed class Store(ScratchPostgres scratch, NpgsqlDataSource source, NpgsqlConnection connection, CancellationToken ct) : IAsyncDisposable
    {
        public async Task<List<Fact>> FactsAsync()
        {
            var facts = await new PgTargetFactCollector(source).CollectFactsAsync(new AnalysisContext
            {
                ServerId = ServerId,
                ServerName = ServerName,
                TimeRangeStart = s_end.AddHours(-12),
                TimeRangeEnd = s_end,
                ServerUtcOffset = TimeSpan.Zero,
            });
            new FactScorer().ScoreAll(facts);
            return facts;
        }

        public Task SettingAsync(string name, string setting, string? unit) => DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_server_config (collection_id, collection_time, server_id, server_name, name, setting, unit, context, source, boot_val, pending_restart)
VALUES ($1, $2, $3, $4, $5, $6, nullif($7, ''), 'sighup', 'configuration file', $6, false)",
            CollectionIdGenerator.Next(), s_end.AddMinutes(-40), ServerId, ServerName, name, setting, unit ?? string.Empty);

        public Task AutovacuumAsync(int hoursAgo, long dead, long inserts, long autovacuumCount, string table = "events", long deadLine = 1_000,
            long vacuumCount = 0, bool disabled = false, string database = "appdb", long mods = 0, bool partitionedParent = false) => DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_autovacuum_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name,
     live_tuples, dead_tuples, vacuum_threshold, mods_since_analyze, analyze_threshold,
     inserts_since_vacuum, insert_vacuum_threshold, autovacuum_disabled, total_bytes, autovacuum_count, vacuum_count, is_partitioned_parent)
VALUES ($1, $2, $3, $4, $12, 'public', $8, 10000, $5, $9, $13, 500, $6, 1000, $11, 1000000, $7, $10, $14)",
            CollectionIdGenerator.Next(), s_end.AddHours(-hoursAgo).AddMinutes(-5), ServerId, ServerName, dead, inserts, autovacuumCount, table, deadLine, vacuumCount, disabled, database, mods, partitionedParent);

        public Task WalDirectoryAsync(double hoursAgo, long bytes) => DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_disk_usage (collection_id, collection_time, server_id, server_name, archive_mode, wal_dir_bytes, wal_dir_files, wal_readable)
VALUES ($1, $2, $3, $4, 'off', $5, 100, true)",
            CollectionIdGenerator.Next(), s_end.AddHours(-hoursAgo), ServerId, ServerName, bytes);

        public async ValueTask DisposeAsync()
        {
            await connection.DisposeAsync();
            await source.DisposeAsync();
            await scratch.DisposeAsync();
        }
    }
}
