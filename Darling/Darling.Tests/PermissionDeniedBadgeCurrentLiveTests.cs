// Copyright (c) 2026 Erik Darling, Darling Data LLC
//
// This file is part of the SQL Server Performance Monitor.
//
// Licensed under the MIT License. See LICENSE file in the project root for full license information.

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #7241: the Collection Health tab header counts the collectors refused on their latest attempt after their last success
/// (<c>denied_since_last_success</c> in <c>get_collection_health</c>), not every collector refused at some point in the 7-day window.
/// </summary>
// #1776 own-store: the live tests mint their own scratch database through ScratchPostgres.
[Collection("live-postgres")]
public sealed class PermissionDeniedBadgeCurrentLiveTests
{
    private const int GrantedSinceServerId = -7241001;
    private const int NeverGrantedServerId = -7241002;
    private const int RevokedServerId = -7241003;

    private static readonly int[] ServerIds = [GrantedSinceServerId, NeverGrantedServerId, RevokedServerId];

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task TheHeaderCount_IsZeroForARefusedThenSuccessfulCollector_AndOneForOneRefusedOnEveryRunAndOneWhoseGrantWasRevoked_AgainstDevPostgres()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live permission badge test (it mints its own scratch database).");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, GrantedSinceServerId, "badge-granted-since", ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, NeverGrantedServerId, "badge-never-granted", ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, RevokedServerId, "badge-revoked", ct);

            var start = DateTime.SpecifyKind(LiveClock.Now(), DateTimeKind.Utc).AddMinutes(-150);

            /* Refused for its first three runs, then the grant was added and every run since succeeded. */
            for (var i = 0; i < 12; i++)
            {
                await SeedAsync(connection, ct, GrantedSinceServerId, "badge-granted-since", "agent_alerts", 1000 + i, start.AddMinutes(i * 5), i < 3 ? "PERMISSIONS" : "SUCCESS");
            }

            /* Refused on every run, the latest included, and never successful. */
            for (var i = 0; i < 12; i++)
            {
                await SeedAsync(connection, ct, NeverGrantedServerId, "badge-never-granted", "msdb_jobs", 2000 + i, start.AddMinutes(i * 5), "PERMISSIONS");
            }

            /* Succeeded for its first nine runs, then the grant was revoked and every run since was refused. */
            for (var i = 0; i < 12; i++)
            {
                await SeedAsync(connection, ct, RevokedServerId, "badge-revoked", "msdb_jobs", 3000 + i, start.AddMinutes(i * 5), i < 9 ? "SUCCESS" : "PERMISSIONS");
            }

            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            Assert.Equal(0, await viewer.GetPermissionDeniedCollectorCountAsync(GrantedSinceServerId, ct));
            Assert.Equal(1, await viewer.GetPermissionDeniedCollectorCountAsync(NeverGrantedServerId, ct));
            Assert.Equal(1, await viewer.GetPermissionDeniedCollectorCountAsync(RevokedServerId, ct));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, DeleteRowsAsync);
        }
    }

    /// <summary>
    /// #10111: the header count reads one server's rows, not the whole fleet's. Three servers on a store with the rollup, each with a week of
    /// hourly runs the rollup holds and a refusal pattern of its own, and the count of each must be its own: a read that kept another server's
    /// rows in would count them here. Each count is also checked against the fleet read's rows for the same server, so the one-server read and the
    /// fleet read stay the same answer. The raw log no longer holds the revoked server's refusals, so its count of 1 can only come from the rollup.
    /// </summary>
    [Fact]
    public Task TheHeaderCount_ReadsOnlyItsOwnServersRows_FromTheRollup_AndAgreesWithTheFleetRead_AgainstDevPostgres() =>
        ReadsOnlyItsOwnServerAsync(BadgeRoute.Rollup);

    /// <summary>The badge's composed route with a hole (#10111): the rollup is usable but one hour of it is missing below its watermark, so the read
    /// is the composed statement with that hour read from raw, and the server filter is the fourth parameter. Each server's count is its own
    /// and equals the fleet read's count for it, and the revoked server's is the rollup's answer (1), not the raw log's (0).</summary>
    [Fact]
    public Task TheHeaderCount_ReadsOnlyItsOwnServersRows_WithAHoleHourInTheRollup_AndAgreesWithTheFleetRead_AgainstDevPostgres() =>
        ReadsOnlyItsOwnServerAsync(BadgeRoute.HoleHour);

    /// <summary>The badge's raw route (#10111): more whole hours are missing than a repair covers, so the rollup is not used and the read is
    /// the raw statement over the whole window, with the server filter as the second parameter. Each server's count is its own and equals the
    /// fleet read's count for it, and the revoked server's is the raw log's answer (0), not the rollup's (1).</summary>
    [Fact]
    public Task TheHeaderCount_ReadsOnlyItsOwnServersRows_WhenTheRollupIsUnusable_AndAgreesWithTheFleetRead_AgainstDevPostgres() =>
        ReadsOnlyItsOwnServerAsync(BadgeRoute.RawWhenUnusable);

    private enum BadgeRoute { Rollup, HoleHour, RawWhenUnusable }

    private static async Task ReadsOnlyItsOwnServerAsync(BadgeRoute route)
    {
        var ct = TestContext.Current.CancellationToken;
        var store = await CollectionHealthAggregateTests.OpenStoreAsync(ct);
        Assert.SkipWhen(store is null, "Set DARLING_TEST_PG to a Postgres connection string with TimescaleDB to run the live permission badge test.");
        var (scratch, connection, jobId) = store!.Value;
        await using var _s = scratch;
        await using var _c = connection;

        var bodySucceeded = false;
        try
        {
            await DeleteRowsAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, GrantedSinceServerId, "badge-granted-since", ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, NeverGrantedServerId, "badge-never-granted", ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, RevokedServerId, "badge-revoked", ct);

            /* A run every hour from 8 days back to 20 minutes ago, so every whole hour of the 7-day window is in the rollup once it is built. */
            foreach (var (serverId, name, collector, status) in new[]
            {
                (GrantedSinceServerId, "badge-granted-since", "agent_alerts", "CASE WHEN t < (now() AT TIME ZONE 'UTC') - interval '6 days' THEN 'PERMISSIONS' ELSE 'SUCCESS' END"),
                (NeverGrantedServerId, "badge-never-granted", "msdb_jobs", "'PERMISSIONS'"),
                (RevokedServerId, "badge-revoked", "msdb_jobs", "CASE WHEN t < (now() AT TIME ZONE 'UTC') - interval '1 day' THEN 'SUCCESS' ELSE 'PERMISSIONS' END"),
            })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct, $@"
INSERT INTO collection_log
    (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected, sql_duration_ms, duckdb_duration_ms)
SELECT {-serverId} * 1000000::bigint + row_number() OVER (ORDER BY t), $1, $2, $3, t, 100, {status}, NULL, 5, 80, 20
FROM (SELECT (now() AT TIME ZONE 'UTC') - g * interval '1 hour' - interval '20 minutes' AS t FROM generate_series(0, 8 * 24) AS g) AS runs",
                    serverId, name, collector);
            }

            await CollectionHealthAggregateTests.RunPolicyAsync(connection, jobId, ct);

            /* The aggregate now holds the revoked collector's refusals, and the raw log stops holding them: with every PERMISSIONS row
               gone the raw statement counts no refusal and answers 0 for that server, while the rollup still answers 1. The two routes
               give different answers for it, so a badge that read the wrong statement fails the count below (#10111). Raw rows
               ageing out before the rollup's own retention does is this state in the field. */
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "DELETE FROM collection_log WHERE server_id = $1 AND status = 'PERMISSIONS'", RevokedServerId);

            /* The other two routes are made by deleting hours of the aggregate's materialization: one hour is a hole the read repairs from
               raw, and more than MaxRepairableHoleHours is too many holes to repair, so the rollup is not used at all. */
            if (route != BadgeRoute.Rollup)
            {
                string materialization;
                await using (var find = new NpgsqlCommand(
                    "SELECT format('%I.%I', materialization_hypertable_schema, materialization_hypertable_name) " +
                    "FROM timescaledb_information.continuous_aggregates WHERE view_schema = 'collect' AND view_name = '" +
                    TimescaleSupport.CollectionHealthHourlyView + "'", connection))
                {
                    materialization = (string)(await find.ExecuteScalarAsync(ct))!;
                }

                var hours = route == BadgeRoute.HoleHour ? 1 : CollectionHealthRollupSupport.MaxRepairableHoleHours + 1;
                var days = route == BadgeRoute.HoleHour ? 3 : 6;
                await using var wipe = new NpgsqlCommand(
                    $"DELETE FROM {materialization} WHERE bucket >= date_trunc('hour', (now() AT TIME ZONE 'UTC') - INTERVAL '{days} days') " +
                    $"AND bucket < date_trunc('hour', (now() AT TIME ZONE 'UTC') - INTERVAL '{days} days') + INTERVAL '{hours} hours'", connection);
                Assert.True(await wipe.ExecuteNonQueryAsync(ct) >= hours);
            }

            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            var headEnd = CollectionHealthRollupSupport.CeilingHour(DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified).AddDays(-7));
            var plan = await CollectionHealthRollupSupport.RollupPlanAsync(postgres, headEnd, ct);
            switch (route)
            {
                case BadgeRoute.Rollup:
                    Assert.True(plan.Usable, "the rollup is not usable, so the read below would be the raw one");
                    Assert.Empty(plan.HoleHours);
                    break;
                case BadgeRoute.HoleHour:
                    Assert.True(plan.Usable);
                    Assert.Single(plan.HoleHours);
                    break;
                default:
                    Assert.False(plan.Usable, "the rollup is still usable, so the read below would not be the raw one");
                    break;
            }

            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            var fleet = await viewer.GetFleetCollectionHealthByServerAsync(ct);
            /* The revoked server's answer is the rollup's (1) on the two rollup routes and the raw log's (0) on the raw route. */
            var revokedExpected = route == BadgeRoute.RawWhenUnusable ? 0 : 1;
            foreach (var (serverId, expected) in new[] { (GrantedSinceServerId, 0), (NeverGrantedServerId, 1), (RevokedServerId, revokedExpected) })
            {
                Assert.Equal(expected, await viewer.GetPermissionDeniedCollectorCountAsync(serverId, ct));
                Assert.Equal(expected, fleet[serverId].Count(row => !row.EngineGated && CollectorHealthClassifier.DeniedSinceLastSuccess(
                    row.PermissionDeniedCount, row.ErrorCount, row.LastSuccessTime, row.LastRunTime)));
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, DeleteRowsAsync);
        }
    }

    private static Task SeedAsync(NpgsqlConnection c, CancellationToken ct, int serverId, string serverName, string collector, long logId, DateTime atUtc, string status) =>
        DarlingMcpTestData.ExecAsync(c, ct, @"
INSERT INTO collection_log
    (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message,
     rows_collected, sql_duration_ms, duckdb_duration_ms)
VALUES ($1, $2, $3, $4, $5, 100, $6, NULL, 5, 80, 20)",
            logId, serverId, serverName, collector, DarlingMcpTestData.Naive(atUtc), status);

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        foreach (var serverId in ServerIds)
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collection_log WHERE server_id = $1", serverId);
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM servers WHERE server_id = $1", serverId);
        }
    }
}
