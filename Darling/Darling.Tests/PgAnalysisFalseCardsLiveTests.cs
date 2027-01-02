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

    /// <summary>#14612: a capture that read the table's database and found nothing pending on the table ends its run, so the hours count from the newer run.</summary>
    [Theory]
    [InlineData("appdb", false, 4)]
    [InlineData("appdb", true, 4)]
    [InlineData("empty run", false, 4)]
    [InlineData("otherdb", false, 9)]
    [InlineData("no capture", false, 9)]
    public async Task ACaptureWithoutTheTableBetweenTwoRuns_StartsTheBacklogAtTheNewerOne(string between, bool autovacuumDisabled, double hours)
    {
        await using var store = await StoreAsync("postgres", 16);
        foreach (var hour in new[] { 9, 8, 7, 6, 4, 3, 2, 1, 0 })
            await store.AutovacuumAsync(hour, dead: 5_000, inserts: 0, autovacuumCount: 1_000, disabled: autovacuumDisabled);
        if (between == "empty run")
            await store.EmptyAutovacuumRunAsync(5);
        else if (between != "no capture")
            await store.AutovacuumAsync(5, dead: 1, inserts: 0, autovacuumCount: 1_000, table: "other", database: between);

        var key = autovacuumDisabled ? PgTargetFactKeys.ConfigAutovacuumDisabled : PgTargetFactKeys.AutovacuumBacklog;

        Assert.Equal(hours, Assert.Single(await store.FactsAsync(), f => f.Key == key).Metadata[PgTargetScorer.BacklogHoursKey]);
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

    /// <summary>#13477: no lock_wait line is a measured zero only when the log was read deadlock_timeout or more after the last sampled blocking.</summary>
    [Theory]
    [InlineData(120, false, 1_000)]
    [InlineData(5, true, 1_000)]
    [InlineData(25, false, 600_000)]
    [InlineData(15, true, 600_000)]
    public async Task NoLockWaitLine_IsAMeasuredZero_OnlyAfterALogReadPastTheBlocking(int logReadMinutesAgo, bool measuredZero, int deadlockTimeoutMs)
    {
        await using var store = await StoreAsync("postgres", 16);
        await store.ObservedAsync();
        await store.SettingAsync("log_lock_waits", "on", null);
        await store.SettingAsync("deadlock_timeout", deadlockTimeoutMs.ToString(System.Globalization.CultureInfo.InvariantCulture), "ms");
        await store.BlockingAsync(minutesAgo: 60);
        await store.BlockingAsync(minutesAgo: 30);
        await store.LogReadAsync(logReadMinutesAgo);

        var fact = Assert.Single(await store.FactsAsync(), f => f.Key == PgTargetFactKeys.LockWaitEvents);

        Assert.Equal(measuredZero ? 1 : 0, fact.Metadata.GetValueOrDefault("no_events"));
        Assert.Equal(measuredZero ? 0 : 1, fact.Metadata.GetValueOrDefault("unavailable"));
        var readAt = s_end.AddMinutes(-logReadMinutesAgo).ToString("yyyy-MM-dd HH:mm:ss", System.Globalization.CultureInfo.InvariantCulture);
        var headline = PgTargetAdvice.Compose(fact.Key, new Dictionary<string, Fact> { [fact.Key] = fact })!.Headline;
        Assert.Equal(!measuredZero, headline.Contains(readAt, StringComparison.Ordinal));
    }

    /// <summary>#13617: a run in the window that left log lines out leaves the zero unknown, whatever a later clean run read. A run
    /// that was only behind, or did not look, has caught up by then, and a note about plans says nothing about lock waits.</summary>
    [Theory]
    [InlineData(PgServerLogTail.LogBytesSkippedNote, 20, true, false)]
    [InlineData(PgServerLogTail.RdsLogFilesSkippedNote, 20, true, false)]
    [InlineData("1.0 " + PgServerLogTail.AzureLogSkippedNoteWords + " 8 MB", 20, true, false)]
    [InlineData(PgServerLogTail.LogBytesSkippedNote, 45, true, false)]
    [InlineData(PgServerLogTail.GoogleLogBehindNoteWords, 20, true, true)]
    [InlineData(PgServerLogTail.GoogleLogBehindNoteWords, 20, false, false)]
    [InlineData(CollectorHealthClassifier.DidNotLookNoteWords, 45, true, true)]
    [InlineData(CollectorHealthClassifier.DidNotLookNoteWords, 20, false, false)]
    [InlineData(PgPlanCaptureCollector.UnreadablePlanNote, 20, true, true)]
    public async Task NoLockWaitLine_IsNotAMeasuredZero_WhenTheLogReadLeftLinesOut(string note, int noteMinutesAgo, bool cleanRunAfter, bool measuredZero)
    {
        await using var store = await StoreAsync("postgres", 16);
        await store.ObservedAsync();
        await store.SettingAsync("log_lock_waits", "on", null);
        await store.SettingAsync("deadlock_timeout", "1000", "ms");
        await store.BlockingAsync(minutesAgo: 60);
        await store.BlockingAsync(minutesAgo: 30);
        await store.LogReadAsync(noteMinutesAgo, "log_lines=3; " + note);
        if (cleanRunAfter)
            await store.LogReadAsync(5);

        var fact = Assert.Single(await store.FactsAsync(), f => f.Key == PgTargetFactKeys.LockWaitEvents);

        Assert.Equal(measuredZero ? 1 : 0, fact.Metadata.GetValueOrDefault("no_events"));
        Assert.Equal(measuredZero ? 0 : 1, fact.Metadata.GetValueOrDefault("unavailable"));
        Assert.Equal(measuredZero ? 0 : 1, fact.Metadata.GetValueOrDefault("reason_log_read_incomplete"));
    }

    /// <summary>#13478: the subject is the database that crossed the line, not the one that gained most, also when it is the smallest of five.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public async Task ADatabaseThatCrossedTheLine_IsTheGrowthSubject_NotTheLargestGainer(int largeDatabases)
    {
        await using var store = await StoreAsync("postgres", 16);
        for (var n = 0; n < largeDatabases; n++)
            await store.DatabaseSizesAsync($"large{n}", 2000 * Gib, (2100 + n) * Gib);
        await store.DatabaseSizesAsync("small", 10 * Gib, 15 * Gib);

        var fact = Assert.Single(await store.FactsAsync(), f => f.Key == PgTargetFactKeys.DatabaseGrowth);

        Assert.True(fact.BaseSeverity > 0);
        Assert.Equal("small", fact.ObjectName);
        Assert.Equal(5 * Gib, fact.Metadata[PgTargetScorer.GrowthBytesKey]);
        Assert.Contains($"large{largeDatabases - 1}", PgTargetScorer.GrowthNamedDatabases(fact));
    }

    /// <summary>#13478: a smaller database over the line does not push a larger gainer out of the names.</summary>
    [Fact]
    public async Task TheLargestGainers_AreAllNamedBesideTheGrowthSubject()
    {
        await using var store = await StoreAsync("postgres", 16);
        for (var n = 0; n < 3; n++)
            await store.DatabaseSizesAsync($"large{n}", 2000 * Gib, (2100 + n) * Gib);
        await store.DatabaseSizesAsync("small_a", 10 * Gib, 16 * Gib);
        await store.DatabaseSizesAsync("small_b", 10 * Gib, 15 * Gib);

        var fact = Assert.Single(await store.FactsAsync(), f => f.Key == PgTargetFactKeys.DatabaseGrowth);

        Assert.Equal("small_a", fact.ObjectName);
        Assert.Equal(["large0", "large1", "large2", "small_a"], PgTargetScorer.GrowthNamedDatabases(fact).Order(StringComparer.Ordinal).ToList());
    }

    /// <summary>#13479: a running worker whose errors stopped has recovered, and a failing one is named with its own figures.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ASubscriptionThatRecovered_IsNotStalled_AndLendsNoFiguresToTheOneThatIs(bool anotherFails)
    {
        await using var store = await StoreAsync("postgres", 16);
        await store.SubscriptionAsync("a_recovered", 0, 7, 7, 7, 7);
        if (anotherFails)
            await store.SubscriptionAsync("b_failing", 0, 0, 0, 1, 2);

        var fact = (await store.FactsAsync()).SingleOrDefault(f => f.Key == PgTargetFactKeys.SubscriptionStalled);

        Assert.Equal(anotherFails ? "b_failing" : null, fact?.ObjectName);
        if (fact is not null)
        {
            Assert.Equal(1, fact.Value);
            Assert.Equal(2, fact.Metadata[PgTargetAdvice.SubscriptionApplyErrorsKey]);
        }
    }

    /// <summary>#13479: an attempt that copies a large table runs for longer than 3 captures before it fails again, so a quiet stretch as long as
    /// the last one, or a copy that runs after a failed one, is no recovery. A stretch far longer than the last one is.</summary>
    [Theory]
    [InlineData(false, false, true)]
    [InlineData(false, true, false)]
    [InlineData(true, true, true)]
    public async Task ASubscriptionThatFailsSlowly_StaysStalled(bool copyRuns, bool longQuiet, bool stalled)
    {
        await using var store = await StoreAsync("postgres", 16);
        long[] counts = [0, 0, 1, 1, 1, 1, 1, 1, 2, 2, 2, 2, 2, 2];
        if (longQuiet)
            counts = [.. counts, .. Enumerable.Repeat(2L, 10)];
        await store.SubscriptionAsync("orders", counts);
        await store.CopyErrorsAsync("orders", copyRuns ? 1 : 0);

        Assert.Equal(stalled, (await store.FactsAsync()).Any(f => f.Key == PgTargetFactKeys.SubscriptionStalled));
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

        public Task EmptyAutovacuumRunAsync(int hoursAgo) => DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
VALUES ($1, $2, $3, 'pg_autovacuum_stats', $4, 5, 'SUCCESS', 0)",
            CollectionIdGenerator.Next(), ServerId, ServerName, s_end.AddHours(-hoursAgo).AddMinutes(-5));

        public Task WalDirectoryAsync(double hoursAgo, long bytes) => DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_disk_usage (collection_id, collection_time, server_id, server_name, archive_mode, wal_dir_bytes, wal_dir_files, wal_readable)
VALUES ($1, $2, $3, $4, 'off', $5, 100, true)",
            CollectionIdGenerator.Next(), s_end.AddHours(-hoursAgo), ServerId, ServerName, bytes);

        /// <summary>The samples the pass measures its observed time by: without them the blocking facts are not read.</summary>
        public async Task ObservedAsync()
        {
            foreach (var minutesAgo in new[] { 20, 15, 10 })
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO pg_database_stats (collection_id, collection_time, server_id, server_name, database_name, xact_commit, xact_rollback, blks_read, blks_hit, temp_files, temp_bytes, deadlocks, stats_reset) VALUES ($1, $2, $3, $4, 'appdb', 200, 0, 100, 9000, 0, 0, 0, NULL)",
                    CollectionIdGenerator.Next(), s_end.AddMinutes(-minutesAgo), ServerId, ServerName);
        }

        public Task BlockingAsync(int minutesAgo) => DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_blocking_edges
    (collection_id, collection_time, server_id, server_name, blocked_pid, blocking_pid, database_name,
     blocked_username, blocked_application_name, blocked_state, blocked_wait_event_type, blocked_wait_event, blocked_query,
     blocked_xact_duration_ms, blocked_query_duration_ms,
     blocking_username, blocking_application_name, blocking_state, blocking_query, blocking_xact_duration_ms, blocking_query_duration_ms,
     blocked_pid_count, blocking_is_idle_in_transaction, query_text_may_be_truncated, blocked_wait_ms)
VALUES ($1, $2, $3, $4, 101, 100, 'appdb', 'app', 'web', 'active', 'Lock', 'transactionid', 'SELECT 1', 45000, 45000,
        'app', 'worker', 'active', 'SELECT 2', 60000, 60000, 1, false, false, 45000)",
            CollectionIdGenerator.Next(), s_end.AddMinutes(-minutesAgo), ServerId, ServerName);

        public Task LogReadAsync(int minutesAgo, string? note = null) => DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected, sql_duration_ms, duckdb_duration_ms)
VALUES ($1, $2, $3, 'pg_log_events', $4, 120, 'SUCCESS', NULLIF($5, ''), 0, 90, 30)",
            CollectionIdGenerator.Next(), ServerId, ServerName, s_end.AddMinutes(-minutesAgo), note ?? "");

        public async Task DatabaseSizesAsync(string database, long first, long latest)
        {
            foreach (var (hoursAgo, bytes) in new[] { (240, first), (120, (first + latest) / 2), (1, latest) })
                await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_database_size_stats (collection_id, collection_time, server_id, server_name, database_name, size_bytes, total_bytes)
VALUES ($1, $2, $3, $4, $5, $6, NULL)",
                    CollectionIdGenerator.Next(), s_end.AddHours(-hoursAgo), ServerId, ServerName, database, bytes);
        }

        /// <summary>One capture every five minutes, the last one at the window's end, each with a running worker and the given apply error count.</summary>
        public async Task SubscriptionAsync(string name, params long[] applyErrorCounts)
        {
            for (var i = 0; i < applyErrorCounts.Length; i++)
                await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_subscription_stats (collection_id, collection_time, server_id, server_name, subscription_name, database_name, enabled, apply_pid, sync_worker_count, apply_error_count, sync_error_count)
VALUES ($1, $2, $3, $4, $5, 'appdb', true, 4242, 0, $6, 0)",
                    CollectionIdGenerator.Next(), s_end.AddMinutes(-5 * (applyErrorCounts.Length - i)), ServerId, ServerName, name, applyErrorCounts[i]);
        }

        public Task CopyErrorsAsync(string name, int copyWorkers) => DarlingMcpTestData.ExecAsync(connection, ct,
            "UPDATE pg_subscription_stats SET sync_error_count = apply_error_count, apply_error_count = 0, sync_worker_count = $3 WHERE server_id = $1 AND subscription_name = $2",
            ServerId, name, copyWorkers);

        public async ValueTask DisposeAsync()
        {
            await connection.DisposeAsync();
            await source.DisposeAsync();
            await scratch.DisposeAsync();
        }
    }
}
