// Copyright (c) 2026 Erik Darling, Darling Data LLC
//
// This file is part of the SQL Server Performance Monitor.
//
// Licensed under the MIT License. See LICENSE file in the project root for full license information.

using System;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10258: the interval floor warm-up's WAL flush commits with <c>synchronous_commit = local</c> so a store whose
/// <c>synchronous_standby_names</c> names a standby that is down does not hold the purge slot. The cluster is this class's own
/// (<see cref="PostgresKillLiveTests.ScramTlsCluster"/>, which skips without <c>DARLING_TEST_PG</c> and a
/// <c>DARLING_TEST_PGRUNTIME</c> runtime), because the setting is cluster-wide and the shared test cluster must keep committing
/// at once. It signs in with SCRAM-SHA-256, so the ordinary role the flush runs as also covers that method.
///
/// <para>The same transaction with <c>synchronous_commit = on</c> is run first to show the setup bites: it waits for the absent
/// standby until its command timeout. Then the product's own flush (<see cref="QueryStoreIntervalFloorWarmUp.FlushWalAsync"/>)
/// returns with no warning, where a flush that waited for the standby would end at <see cref="QueryStoreIntervalFloorWarmUp.FlushTimeoutSeconds"/>. The product's failure arm
/// has no hook that can make the flush time out, so the <c>on</c> arm is asserted on the statement itself.</para>
/// </summary>
/* #1776 own-store: the cluster is this class's own, and nothing here touches a ScratchPostgres store or any other class's database. */
[Collection("timing")]
public sealed class QueryStoreWarmUpFlushStandbyLiveTests(PostgresKillLiveTests.ScramTlsCluster target)
    : IClassFixture<PostgresKillLiveTests.ScramTlsCluster>
{
    /// <summary>The flush's transaction with the one setting the product changed: <c>on</c> waits for the standbys.</summary>
    private const string FlushWithSynchronousCommitOn =
        "BEGIN; SET LOCAL synchronous_commit = on; SELECT pg_catalog.pg_logical_emit_message(true, 'darling-warmup-test', ''); COMMIT";

    [Fact]
    public async Task WithAnAbsentSynchronousStandby_TheOnFlushWaitsForTheTimeout_ButTheProductsLocalFlushDoesNot()
    {
        Assert.SkipWhen(target.SkipReason is not null, target.SkipReason ?? "");
        var ct = TestContext.Current.CancellationToken;
        var role = "wuf_" + Guid.NewGuid().ToString("N")[..8];
        var password = "Aa1" + Guid.NewGuid().ToString("N");

        await using var admin = PerformanceMonitor.Darling.Storage.PostgresTlsChainPolicy.CreateConnection(target.SuperuserConnectionString);
        await admin.OpenAsync(ct);
        /* The role first: with the standby set, a default (on) commit of this cluster waits, CREATE ROLE's included. */
        await ExecAsync(admin, $"CREATE ROLE \"{role}\" LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD '{password}'", ct);
        try
        {
            await ExecAsync(admin, "ALTER SYSTEM SET synchronous_standby_names = 'absent_standby'", ct);
            await ExecAsync(admin, "SELECT pg_reload_conf()", ct);
            await TestWait.UntilAsync(
                async () =>
                {
                    await using var probe = PerformanceMonitor.Darling.Storage.PostgresTlsChainPolicy.CreateConnection(target.SuperuserConnectionString);
                    await probe.OpenAsync(ct);
                    await using var show = new NpgsqlCommand("SHOW synchronous_standby_names", probe);
                    return (string?)await show.ExecuteScalarAsync(ct) == "absent_standby";
                },
                "a new session to see synchronous_standby_names = 'absent_standby' after the reload",
                TimeSpan.FromSeconds(30),
                ct);

            var builder = new NpgsqlConnectionStringBuilder(target.ConnectionString(role, password)) { Pooling = true };
            await using var source = PerformanceMonitor.Darling.Storage.PostgresTlsChainPolicy.CreateDataSource(builder.ConnectionString);

            /* The premise: the same transaction with `on` waits for the absent standby, so it ends only when the command timeout cancels
               it. PostgreSQL answers that cancel by finishing the commit locally with a warning ("canceling wait for synchronous
               replication due to user request"), so the statement may return normally or Npgsql may report the timeout: either way
               it took the whole timeout. */
            await using (var connection = await source.OpenConnectionAsync(ct))
            {
                await using var command = new NpgsqlCommand(FlushWithSynchronousCommitOn, connection)
                {
                    CommandTimeout = QueryStoreIntervalFloorWarmUp.FlushTimeoutSeconds,
                };
                var waited = Stopwatch.StartNew();
                try
                {
                    await command.ExecuteNonQueryAsync(ct);
                }
                catch (NpgsqlException)
                {
                    /* The timeout reported as an error: the same wait. */
                }

                waited.Stop();
                Assert.True(
                    waited.Elapsed >= TimeSpan.FromSeconds(QueryStoreIntervalFloorWarmUp.FlushTimeoutSeconds - 0.5),
                    $"the synchronous_commit = on flush returned after {waited.Elapsed.TotalSeconds:0.0} s: the absent standby did not hold it");
            }

            /* The product's flush: local never waits on a standby, so it commits at once. It is timed because a flush at
               `on` would return normally after the whole timeout (see above) and log the same success line with no warning. */
            var log = new CapturingTestLogger();
            var flushed = Stopwatch.StartNew();
            await QueryStoreIntervalFloorWarmUp.FlushWalAsync(source, log, ct);
            flushed.Stop();

            Assert.True(
                flushed.Elapsed < TimeSpan.FromSeconds(QueryStoreIntervalFloorWarmUp.FlushTimeoutSeconds / 2.0),
                $"the product's flush took {flushed.Elapsed.TotalSeconds:0.0} s: it waited on the absent standby");
            Assert.Equal(0, log.CountAtLevel(LogLevel.Warning));
            Assert.Contains("flushed the WAL in", log.Joined, StringComparison.Ordinal);
        }
        finally
        {
            /* The cluster is this class's own, but the setting is cluster-wide: leave it as it was found. */
            await ExecAsync(admin, "ALTER SYSTEM RESET synchronous_standby_names", ct);
            await ExecAsync(admin, "SELECT pg_reload_conf()", ct);
        }
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }
}
