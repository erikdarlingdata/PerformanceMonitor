/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Alerting;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Tests;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #2266: a skipped database-state maintenance cycle now says so, once per transition.
///
/// <para><b>What was silent.</b> <c>GetDatabaseStateDeviationsAsync</c> does its baseline seed, the #2189 heal,
/// the #2203 forget and the prune inside a block that opens the write connection with a 5-second lock
/// acquisition and, on <c>TimeoutException</c>, skips all of it while still running the deviation read. Skipping
/// is the right behaviour — the method's own comment makes the case that it is the only lossless option when
/// archival holds the lock — but it logged NOTHING, so a sustained window of write-lock contention meant
/// baselines quietly stopped being seeded and healed with no evidence anywhere.</para>
///
/// <para>That matters more than a typical missing log line: #2189 exists because an unhealed baseline inverts
/// the alert permanently, so the failure this maintenance prevents is itself invisible. Its absence has to be
/// visible instead.</para>
///
/// <para><b>Two kinds of test.</b> The Warn-on-skip and Info-on-recovery levels are pinned at the source, because the line's
/// level has no other reader here (the lock-timeout log tests check the skip line's text and count, not its level). The property
/// that is easy to break, that the READ still runs after a skipped maintenance block, runs against a real DuckDB store with the
/// lock held.</para>
/// </summary>
public sealed class SkippedMaintenanceIsReportedTests
{
    /// <summary>
    /// Warn on the way in, Info on the way out, and both keyed off a per-server latch so a standing contention
    /// window reports once rather than once per sweep.
    ///
    /// <para>Warn rather than Error is deliberate and worth pinning: one skipped cycle is the expected, benign
    /// outcome of colliding with archival and the next sweep re-runs everything. Logging it at Error would make
    /// a routine collision look like a fault, which is the fastest way to get the line filtered — and a filtered
    /// line restores the silence this closes.</para>
    /// </summary>
    [Fact]
    public void TheSkipIsWarnedOnce_AndTheRecoveryIsReported()
    {
        var source = ReadDatabaseStatesSource();

        Assert.Contains("AppLogger.Warn(nameof(GetDatabaseStateDeviationsAsync)", source, StringComparison.Ordinal);
        Assert.Contains("AppLogger.Info(nameof(GetDatabaseStateDeviationsAsync)", source, StringComparison.Ordinal);

        /* Not Error — see the summary. */
        Assert.DoesNotContain("AppLogger.Error(nameof(GetDatabaseStateDeviationsAsync)", source, StringComparison.Ordinal);
    }

    /// <summary>
    /// THE BEHAVIOURAL PROPERTY: a skipped maintenance block must NOT skip the deviation read.
    ///
    /// <para>The whole design rests on it: swallowing the read instead would report every database as recovered and clear the
    /// alert memory for all of them. The store holds one database that deviates in both of its snapshots. Another thread holds
    /// a read lock, so the sweep's write lock times out and the maintenance is skipped, and the sweep must still return that
    /// deviation (a null return, or an empty list, is the failure).</para>
    /// </summary>
    [Fact]
    public async Task ASkippedMaintenanceBlockStillRunsTheDeviationRead()
    {
        const int serverId = 10277;
        var dir = Path.Combine(Path.GetTempPath(), "LiteTests_10277_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(dir);
        var duckDb = new DuckDbInitializer(Path.Combine(dir, "test.duckdb"));
        try
        {
            await duckDb.InitializeFromTemplateAsync();
            var t1 = DateTime.SpecifyKind(DateTime.UtcNow.AddHours(-1), DateTimeKind.Unspecified);
            var t2 = t1.AddMinutes(1);
            using (var readLock = duckDb.AcquireReadLock())
            using (var connection = duckDb.CreateConnection())
            {
                await connection.OpenAsync(TestContext.Current.CancellationToken);
                var id = 0;
                foreach (var (when, db, state) in new[] { (t1, "DbA", "OFFLINE"), (t1, "DbB", "ONLINE"), (t2, "DbA", "OFFLINE"), (t2, "DbB", "ONLINE") })
                {
                    using var insert = connection.CreateCommand();
                    insert.CommandText = $"INSERT INTO database_states (collection_id, collection_time, server_id, server_name, database_name, database_id, state_desc, is_in_standby) VALUES ({++id}, TIMESTAMP '{when:yyyy-MM-dd HH:mm:ss}', {serverId}, 'S', '{db}', {id}, '{state}', false)";
                    await insert.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
                }

                foreach (var db in new[] { "DbA", "DbB" })
                {
                    using var baseline = connection.CreateCommand();
                    baseline.CommandText = $"INSERT INTO config_database_state_expected (server_id, database_name, expected_state, is_user_override, updated_at) VALUES ({serverId}, '{db}', 'ONLINE', false, TIMESTAMP '{t2:yyyy-MM-dd HH:mm:ss}')";
                    await baseline.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
                }
            }

            /* A short write-lock budget, so the held read makes the maintenance skip after 100 ms instead of five seconds. */
            var service = new LocalDataService(duckDb, TimeSpan.FromMilliseconds(100), TimeSpan.FromMilliseconds(100));
            var held = new ManualResetEventSlim(false);
            var release = new ManualResetEventSlim(false);
            var holder = new Thread(() =>
            {
                using (duckDb.AcquireReadLock())
                {
                    held.Set();
                    release.Wait(TimeSpan.FromSeconds(30));
                }
            })
            { IsBackground = true };
            holder.Start();

            List<DatabaseStateInfo>? deviations;
            try
            {
                Assert.True(held.Wait(TimeSpan.FromSeconds(10)), "the read never took the lock");
                deviations = await service.GetDatabaseStateDeviationsAsync(serverId);
            }
            finally
            {
                release.Set();
                holder.Join(TimeSpan.FromSeconds(10));
            }

            Assert.NotNull(deviations);
            var deviation = Assert.Single(deviations);
            Assert.Equal("DbA", deviation.DatabaseName);
            Assert.Equal("OFFLINE", deviation.StateDesc);
        }
        finally
        {
            duckDb.Dispose();
            try { Directory.Delete(dir, recursive: true); } catch { /* best effort */ }
        }
    }

    private static string ReadDatabaseStatesSource([CallerFilePath] string thisFile = "")
    {
        var dir = Path.GetDirectoryName(thisFile)!;
        var relative = Path.Combine("Lite", "Services", "LocalDataService.DatabaseStates.cs");
        while (dir is not null && !File.Exists(Path.Combine(dir, relative)))
        {
            dir = Path.GetDirectoryName(dir);
        }

        Assert.NotNull(dir);
        return File.ReadAllText(Path.Combine(dir!, relative));
    }
}
