/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12134: the lock table, background worker slot and prepared transaction headroom facts and the prepared transaction age fact. The decision is the newest capture's gauge
/// against the limit the newest config snapshot states, and the three states stay apart: "below the line" is no fact, and "no sample" and "limit not read" are no fact for
/// a different reason, which these tests pin by planting each.
/// </summary>
public sealed class PgLockWorkerPreparedHeadroomTests
{
    private static Dictionary<string, Fact> Lookup(Fact fact) => new(StringComparer.Ordinal) { [fact.Key] = fact };

    [Fact]
    public void TheLockTableLimit_IsTheMaxBackendsProduct_FallsBackToALowerBound_AndIsNotReadWhenASettingIsMissing()
    {
        var limits = new Dictionary<string, (long Limit, bool PendingRestart)>(StringComparer.Ordinal)
        {
            ["max_locks_per_transaction"] = (64, false),
            ["max_connections"] = (100, false),
            ["max_prepared_transactions"] = (0, true),
        };

        /* A term of MaxBackends is not in the snapshot: the documented product, flagged as a lower bound. */
        var bound = PgCapacityHeadroomFinding.LockTableLimit(limits)!.Value;
        Assert.Equal(6400, bound.Limit);
        Assert.True(bound.LowerBound);
        Assert.True(bound.PendingRestart);
        Assert.Equal(64, bound.LocksPerTransaction);

        /* The defaults, PostgreSQL 16: MaxBackends = 100 + 3 autovacuum workers + 1 launcher + 8 worker processes + 10 WAL senders = 122, so 64 x 122. */
        limits["autovacuum_max_workers"] = (3, false);
        limits["max_worker_processes"] = (8, false);
        limits["max_wal_senders"] = (10, false);
        var full = PgCapacityHeadroomFinding.LockTableLimit(limits, 16)!.Value;
        Assert.Equal(7808, full.Limit);
        Assert.False(full.LowerBound);

        /* From 17 the slot sync worker is a second special process, and 18 counts autovacuum_worker_slots in place of autovacuum_max_workers. */
        Assert.Equal(7872, PgCapacityHeadroomFinding.LockTableLimit(limits, 17)!.Value.Limit);
        limits["autovacuum_worker_slots"] = (16, false);
        Assert.Equal(64 * (100 + 16 + 2 + 8 + 10), PgCapacityHeadroomFinding.LockTableLimit(limits, 18)!.Value.Limit);

        limits.Remove("max_prepared_transactions");
        Assert.Null(PgCapacityHeadroomFinding.LockTableLimit(limits));
    }

    [Fact]
    public void ALockCountBetweenTheDocumentedAndTheRealLine_DoesNotFire_OnTheDefaults()
    {
        var limits = new Dictionary<string, (long Limit, bool PendingRestart)>(StringComparer.Ordinal)
        {
            ["max_locks_per_transaction"] = (64, false),
            ["max_connections"] = (100, false),
            ["max_prepared_transactions"] = (0, false),
            ["autovacuum_max_workers"] = (3, false),
            ["max_worker_processes"] = (8, false),
            ["max_wal_senders"] = (10, false),
        };
        var limit = PgCapacityHeadroomFinding.LockTableLimit(limits, 16)!.Value;

        /* 5800 entries: 0.91 of the 6400 the documentation's product gives, 0.74 of the 7808 PostgreSQL allocates. */
        Assert.Null(PgCapacityHeadroomFinding.ToFact(new(PgTargetFactKeys.LockTableHeadroom, 5800, 30, limit.Limit, false, limit.LocksPerTransaction, limit.LowerBound), 7, false));
        Assert.NotNull(PgCapacityHeadroomFinding.ToFact(new(PgTargetFactKeys.LockTableHeadroom, 6300, 30, limit.Limit, false, limit.LocksPerTransaction, limit.LowerBound), 7, false));
    }

    [Fact]
    public void TheLockTableAdvice_SaysAtLeast_WhenTheLimitIsALowerBound()
    {
        var fact = PgCapacityHeadroomFinding.ToFact(new(PgTargetFactKeys.LockTableHeadroom, 5800, 30, 6400, false, 64, LimitIsLowerBound: true), 7, false)!;
        var advice = PgTargetAdvice.Compose(PgTargetFactKeys.LockTableHeadroom, Lookup(fact))!;
        Assert.Contains("holds at least max_locks_per_transaction (64) x (max_connections + max_prepared_transactions) = 6400", advice.Investigation);
        Assert.Contains("upper bound", advice.Investigation);
    }

    [Fact]
    public void ThePreparedAgeFact_FiresAtTheWarningAge_AndRampsToTheCriticalAge()
    {
        Assert.Null(PgCapacityHeadroomFinding.ToPreparedAgeFact(null, null, 30, 7));
        Assert.Null(PgCapacityHeadroomFinding.ToPreparedAgeFact(3599, 1, 30, 7));

        var warning = PgCapacityHeadroomFinding.ToPreparedAgeFact(3600, 2, 30, 7)!;
        Assert.Equal(0.5, PgTargetScorer.ScoreBase(warning), 6);
        Assert.Equal(1.0, PgTargetScorer.ScoreBase(PgCapacityHeadroomFinding.ToPreparedAgeFact(86400, 2, 30, 7)!), 6);

        var advice = PgTargetAdvice.Compose(PgTargetFactKeys.PreparedTransactionAge, Lookup(warning))!;
        Assert.Contains("1 hours", advice.Headline);
        Assert.Contains("2 prepared transaction(s)", advice.Investigation);
        Assert.Contains("pg_prepared_xacts", advice.Remediation);
        Assert.Contains("COMMIT PREPARED", advice.Remediation);
        Assert.Contains("ROLLBACK PREPARED", advice.Remediation);
        Assert.Contains(PgTargetToolRecommendations.GetForKey(PgTargetFactKeys.PreparedTransactionAge)!, r => r.Tool == "get_pg_xmin_horizon");
    }

    [Fact]
    public void TheAdvice_NamesTheErrorTheSettingAndTheRestart_ForEachLimit()
    {
        static Fact Capacity(string key, long used, long limit, long settingValue = 0) =>
            PgCapacityHeadroomFinding.ToFact(new(key, used, 30, limit, false, settingValue), 7, false)!;

        var locks = PgTargetAdvice.Compose(PgTargetFactKeys.LockTableHeadroom, Lookup(Capacity(PgTargetFactKeys.LockTableHeadroom, 5800, 6400, 64)))!;
        Assert.Equal("5800 of 6400 shared lock table entries are in use (90.6 percent)", locks.Headline);
        Assert.Contains("out of shared memory", locks.Investigation);
        Assert.Contains("max_locks_per_transaction (64) x (max_connections + autovacuum workers + max_worker_processes + max_wal_senders + max_prepared_transactions, with the special worker processes) = 6400", locks.Investigation);
        Assert.Contains("ALTER SYSTEM SET max_locks_per_transaction = 128;", locks.Remediation);
        Assert.Contains("restart", locks.Remediation);

        var workers = PgTargetAdvice.Compose(PgTargetFactKeys.BackgroundWorkerHeadroom, Lookup(Capacity(PgTargetFactKeys.BackgroundWorkerHeadroom, 8, 8)))!;
        Assert.Contains("could not register background process", workers.Investigation);
        Assert.Contains("ALTER SYSTEM SET max_worker_processes = 16;", workers.Remediation);

        var prepared = PgTargetAdvice.Compose(PgTargetFactKeys.PreparedTransactionHeadroom, Lookup(Capacity(PgTargetFactKeys.PreparedTransactionHeadroom, 4, 5)))!;
        Assert.Contains("maximum number of prepared transactions reached", prepared.Investigation);
        Assert.Contains("ALTER SYSTEM SET max_prepared_transactions = 10;", prepared.Remediation);
    }
}

/// <summary>
/// #12134: the four facts through the collector against a real store, one arm after another on planted <c>pg_database_stats</c> rows. Each arm is read at the line and
/// well below it, and a newer capture whose gauge is NULL, a missing limit and no capture at all each emit nothing.
/// </summary>
/* #1776 own-store: the test mints its own scratch database through ScratchPostgres. */
public sealed class PgLockWorkerPreparedHeadroomLiveTests
{
    [Fact]
    public async Task EachArm_FiresNearTheLimit_NotBelowIt_AndNoSampleOrNoLimitIsNotClear()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the headroom live test.");

        var ct = TestContext.Current.CancellationToken;
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);

            const string name = "darling-pg-lock-worker-prepared-headroom";
            var serverId = ServerIdHelper.GetDeterministicHashCode(name);
            await PgTargetFactCollectorTests.RegisterServerAsync(connection, serverId, name, MonitoredEngineKind.Postgres, 17, ct);

            var windowEnd = DateTime.UtcNow.AddMinutes(-1);
            windowEnd = new DateTime(windowEnd.Year, windowEnd.Month, windowEnd.Day, windowEnd.Hour, windowEnd.Minute, 0, DateTimeKind.Utc);
            var naiveEnd = DateTime.SpecifyKind(windowEnd, DateTimeKind.Unspecified);

            async Task SettingAsync(string setting, string value) =>
                await ExecAsync(connection, ct,
                    "INSERT INTO pg_server_config (collection_id, collection_time, server_id, server_name, name, setting, unit, category, context, vartype, source, boot_val, reset_val, sourcefile, sourceline, pending_restart, short_desc) "
                    + "VALUES ($1, $2, $3, $4, $5, $6, NULL, 'Resource Usage', 'postmaster', 'integer', 'configuration file', $6, $6, NULL, 0, false, NULL)",
                    CollectionIdGenerator.Next(), naiveEnd.AddMinutes(-30), serverId, name, setting, value);

            /* The shared-objects row of one capture. A database row beside it carries NULL gauges, as the collector writes it. */
            async Task CaptureAsync(DateTime at, int? locks, int? workers, int? prepared, long? oldestSeconds)
            {
                await ExecAsync(connection, ct,
                    "INSERT INTO pg_database_stats (collection_id, collection_time, server_id, server_name, database_name, lock_table_entries, background_worker_count, prepared_xact_count, oldest_prepared_xact_seconds) "
                    + "VALUES ($1, $2, $3, $4, NULL, $5, $6, $7, $8)",
                    CollectionIdGenerator.Next(), at, serverId, name, (object?)locks ?? DBNull.Value, (object?)workers ?? DBNull.Value, (object?)prepared ?? DBNull.Value, (object?)oldestSeconds ?? DBNull.Value);
                await ExecAsync(connection, ct,
                    "INSERT INTO pg_database_stats (collection_id, collection_time, server_id, server_name, database_name) VALUES ($1, $2, $3, $4, 'appdb')",
                    CollectionIdGenerator.Next(), at, serverId, name);
            }

            var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            await using (postgres)
            {
                var collector = new PgTargetFactCollector(postgres);
                AnalysisContext Context(DateTime end) => new()
                {
                    ServerId = serverId, ServerName = name, TimeRangeStart = end.AddHours(-4), TimeRangeEnd = end, ServerUtcOffset = TimeSpan.Zero,
                };

                const string lockKey = PgTargetFactKeys.LockTableHeadroom;
                const string workerKey = PgTargetFactKeys.BackgroundWorkerHeadroom;
                const string preparedKey = PgTargetFactKeys.PreparedTransactionHeadroom;
                const string ageKey = PgTargetFactKeys.PreparedTransactionAge;
                async Task<List<Fact>> FactsAsync() => await collector.CollectFactsAsync(Context(windowEnd));

                /* No capture at all: nothing is read, so nothing is clear and nothing fires. */
                var none = await FactsAsync();
                Assert.DoesNotContain(none, f => f.Key is lockKey or workerKey or preparedKey or ageKey);

                /* A capture with gauges and no limits in any snapshot: the limit is not read, so no arm can fire however full. */
                await CaptureAsync(naiveEnd.AddMinutes(-3), 6000, 8, 5, 7200);
                var noLimits = await FactsAsync();
                Assert.DoesNotContain(noLimits, f => f.Key is lockKey or workerKey or preparedKey);
                /* The age arm has no limit to read: an hour is an hour on any server. */
                Assert.Equal(7200, Assert.Single(noLimits, f => f.Key == ageKey).Value, 6);

                await SettingAsync("max_locks_per_transaction", "64");
                await SettingAsync("max_connections", "100");
                await SettingAsync("max_prepared_transactions", "5");
                await SettingAsync("max_worker_processes", "8");

                /* Limits: locks 64 x (100 + 5) = 6720, workers 8, prepared 5. The capture holds 6000 (0.893), 8 (1.0), 5 (1.0) and a two hour age. */
                var full = await FactsAsync();
                var lockFact = Assert.Single(full, f => f.Key == lockKey);
                Assert.Equal(6000.0 / 6720.0, lockFact.Value, 6);
                Assert.Equal(6720, lockFact.Metadata[PgTargetAdvice.CapacityLimitKey]);
                Assert.Equal(64, lockFact.Metadata[PgTargetAdvice.CapacitySettingValueKey]);
                /* The snapshot holds no autovacuum, WAL sender term: the limit is the documented product and says so. */
                Assert.Equal(1, lockFact.Metadata[PgTargetAdvice.CapacityLimitLowerBoundKey]);
                Assert.Equal(1.0, Assert.Single(full, f => f.Key == workerKey).Value, 6);
                Assert.Equal(1.0, Assert.Single(full, f => f.Key == preparedKey).Value, 6);
                var age = Assert.Single(full, f => f.Key == ageKey);
                Assert.Equal(7200, age.Value, 6);
                Assert.Equal(5, age.Metadata[PgTargetAdvice.PreparedCountKey]);

                /* Well below the line: 5000 of 6720 is 0.74, 4 of 8 is 0.5, 3 of 5 is 0.6 and a ten minute age. None of the four fires. */
                await CaptureAsync(naiveEnd.AddMinutes(-2), 5000, 4, 3, 600);
                Assert.DoesNotContain(await FactsAsync(), f => f.Key is lockKey or workerKey or preparedKey or ageKey);

                /* The newest capture could not make its counts (NULL): not clear, and the older full capture does not stand in for it. */
                await CaptureAsync(naiveEnd.AddMinutes(-1), null, null, null, null);
                Assert.DoesNotContain(await FactsAsync(), f => f.Key is lockKey or workerKey or preparedKey or ageKey);

                /* At the line (0.8 of 6720 is 5376, 7 of 8 is 0.875, 4 of 5 is 0.8) the newest capture fires each headroom arm. */
                await CaptureAsync(naiveEnd, 5376, 7, 4, null);
                var atLine = await FactsAsync();
                Assert.Equal(0.8, Assert.Single(atLine, f => f.Key == lockKey).Value, 6);
                Assert.Equal(0.875, Assert.Single(atLine, f => f.Key == workerKey).Value, 6);
                Assert.Equal(0.8, Assert.Single(atLine, f => f.Key == preparedKey).Value, 6);
                Assert.DoesNotContain(atLine, f => f.Key == ageKey);

                /* Half an hour on, the newest capture is stale: the server's state is not known, so nothing fires. */
                Assert.DoesNotContain(await collector.CollectFactsAsync(Context(windowEnd.AddMinutes(30))), f => f.Key is lockKey or workerKey or preparedKey or ageKey);
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
            await scratch.DisposeAsync();
        }
    }

    /// <summary>
    /// #12134: the collector's own statement against the test server. The shared-objects row carries the three counts and the age, a database row carries NULL, and each count
    /// matches what the catalog says, with a lock held that takes a shared lock table entry (an advisory lock is never fast-path).
    /// </summary>
    [Fact]
    public async Task TheCollectorStatement_ReadsTheThreeCountsOnTheSharedObjectsRow()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the headroom live test.");

        var ct = TestContext.Current.CancellationToken;
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var holder = new NpgsqlConnection(scratch.ConnectionString);
            await holder.OpenAsync(ct);
            await ExecAsync(holder, ct, "SELECT pg_advisory_lock(12134)");

            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            int major;
            await using (var versionCmd = new NpgsqlCommand("SHOW server_version_num", connection))
                major = int.Parse((string)(await versionCmd.ExecuteScalarAsync(ct))!, System.Globalization.CultureInfo.InvariantCulture) / 10000;

            var shared = new Dictionary<string, object?>();
            var databaseRows = 0;
            await using (var cmd = new NpgsqlCommand(PgDatabaseStatsCollector.BuildQueryText(major), connection))
            await using (var reader = await cmd.ExecuteReaderAsync(ct))
            {
                while (await reader.ReadAsync(ct))
                {
                    var isShared = reader.IsDBNull(0);
                    var gauges = new[] { reader.IsDBNull(24), reader.IsDBNull(25), reader.IsDBNull(26), reader.IsDBNull(27) };
                    if (isShared)
                    {
                        shared["locks"] = reader.IsDBNull(24) ? null : reader.GetInt32(24);
                        shared["workers"] = reader.IsDBNull(25) ? null : reader.GetInt32(25);
                        shared["prepared"] = reader.IsDBNull(26) ? null : reader.GetInt32(26);
                        shared["age"] = reader.IsDBNull(27) ? null : reader.GetInt64(27);
                    }
                    else
                    {
                        databaseRows++;
                        Assert.All(gauges, isNull => Assert.True(isNull, "a database row carries a gauge"));
                    }
                }
            }

            Assert.True(databaseRows > 0);
            Assert.True(shared.Count > 0, "the shared-objects row is missing from the statement");
            Assert.True((int)shared["locks"]! >= 1, "the held advisory lock is not in lock_table_entries");
            Assert.NotNull(shared["workers"]);
            Assert.True((int)shared["workers"]! >= 0);

            var catalogPrepared = Convert.ToInt32(await ScalarAsync(connection, ct, "SELECT count(*) FROM pg_prepared_xacts"), System.Globalization.CultureInfo.InvariantCulture);
            Assert.Equal(catalogPrepared, (int)shared["prepared"]!);
            if (catalogPrepared == 0)
                Assert.Null(shared["age"]);
            else
                Assert.True((long)shared["age"]! >= 0);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
            await scratch.DisposeAsync();
        }
    }

    private static async Task ExecAsync(NpgsqlConnection connection, CancellationToken ct, string sql, params object[] args)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        foreach (var arg in args) command.Parameters.AddWithValue(arg);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<object?> ScalarAsync(NpgsqlConnection connection, CancellationToken ct, string sql)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return await command.ExecuteScalarAsync(ct);
    }
}
