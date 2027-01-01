/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

/* #1776 own-store: each test mints its own scratch database through ScratchPostgres, so its seed is the only data the read sees. */

namespace Darling.Tests;

/// <summary>
/// #14436: the Forced Plan Failing alert reads the forced-plan captures, so it sees a force that always fails. Such a plan never
/// runs, so no test here seeds a <c>query_store_stats</c> row.
/// </summary>
public sealed class ForcedPlanAlertReadLiveTests
{
    private const int ServerId = -1443601;

    [Fact]
    public Task EachForcedPlan_AnswersWithItsNewestRise_WhileItIsStillForced() => WithStoreAsync(async (connection, postgres, ct) =>
    {
        /* The adapter takes its window from the real clock. Whole minutes survive the store's microseconds. */
        var now = DateTime.UtcNow;
        var third = new DateTime(now.Year, now.Month, now.Day, now.Hour, now.Minute, 0, DateTimeKind.Unspecified).AddMinutes(-2);
        /* The first two captures are older than the window of rises: they only give the count before the third. */
        var captures = new[] { third.AddMinutes(-130), third.AddMinutes(-125), third.AddMinutes(-10), third.AddMinutes(-5), third };

        /* The force count of each plan at each capture. Null: the capture does not list the plan. */
        var plans = new Dictionary<long, long?[]>
        {
            [1] = [110, 110, 110, 259, 408],
            [2] = [5, 5, 9, 9, 9],
            [3] = [5, 5, 9, 9, null],
            [4] = [50, 50, 50, 50, 3],
            [5] = [null, null, null, null, 700],
            /* Unforced and forced again: the rise belongs to the force that ended. */
            [6] = [0, 0, 1, null, 0],
            [7] = [5, 9, 9, 9, 9],
        };
        for (var i = 0; i < captures.Length; i++)
        {
            await InsertAsync(connection, captures[i], "Sales", null, null, ct);
            foreach (var (plan, counts) in plans)
            {
                if (counts[i] is { } count)
                {
                    await InsertAsync(connection, captures[i], "Sales", plan, count, ct);
                }
            }
        }

        /* Another database's older newest capture is judged on its own. */
        await InsertAsync(connection, captures[2], "Stock", null, null, ct);
        await InsertAsync(connection, captures[2], "Stock", 1, 1, ct);
        await InsertAsync(connection, captures[3], "Stock", null, null, ct);
        await InsertAsync(connection, captures[3], "Stock", 1, 4, ct);

        var failures = await new DarlingAlertReadAdapter(postgres)
            .GetForcePlanFailuresAsync(ServerId.ToString(CultureInfo.InvariantCulture), ct);

        Assert.Equal(
            [
                ("Sales", 1L, 149L, 408L, Utc(captures[4])),
                ("Sales", 2L, 4L, 9L, Utc(captures[2])),
                ("Stock", 1L, 3L, 4L, Utc(captures[3])),
            ],
            failures.Select(f => (f.DatabaseName, f.PlanId, f.FailureDelta, f.TotalFailures, f.ObservedAtUtc)));
        Assert.All(failures, f => Assert.Equal("NO_INDEX", f.FailureReason));
        Assert.All(failures, f => Assert.Equal("", f.ForcingType));
        Assert.All(failures, f => Assert.Equal(DateTimeKind.Utc, f.ObservedAtUtc!.Value.Kind));
    });

    /// <summary>The alert clears by the collector's own record of the databases it read, so that record exists.</summary>
    [Fact]
    public void TheForcedPlanCollector_RecordsTheDatabasesItRead()
    {
        var name = QueryStoreForcedPlansCollector.Instance.Name;
        var at = new DateTime(2026, 1, 5, 12, 0, 0, DateTimeKind.Unspecified);
        SnapshotPassReach.For(name)?.PassEnded(ServerId, ["Sales", "Stock"], ["Sales"], at, storedRows: true);

        var reads = Assert.Single(CollectorReads.Of(ServerId, [name], (_, _) => 5));
        Assert.Equal(at, reads.NewestRun);
        Assert.Equal(at, reads.DatabaseReads!["Sales"]);
        Assert.Null(reads.DatabaseReads["Stock"]);
    }

    /// <summary>Thirty days of captures of twelve servers: the read seeks its server and window in the table's own index.</summary>
    [Fact]
    public Task TheRead_SeeksItsServerAndWindow() => WithStoreAsync(async (connection, _, ct) =>
    {
        var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        using (var seed = new NpgsqlCommand(@"
INSERT INTO collect.query_store_forced_plans (collection_id, collection_time, server_id, server_name, database_name, plan_id, query_id, force_failure_count)
SELECT 1, $1 - c * interval '30 minutes', $2 - s, 'forced-plan-alert', 'Sales', NULLIF(p, 0), NULLIF(p, 0), CASE WHEN p > 0 THEN 2000 - c END
FROM generate_series(0, 1439) AS c CROSS JOIN generate_series(0, 11) AS s CROSS JOIN generate_series(0, 10) AS p", connection))
        {
            seed.Parameters.AddWithValue(now);
            seed.Parameters.AddWithValue(ServerId);
            await seed.ExecuteNonQueryAsync(ct);
        }

        using (var analyze = new NpgsqlCommand("VACUUM ANALYZE collect.query_store_forced_plans", connection))
        {
            await analyze.ExecuteNonQueryAsync(ct);
        }

        var lines = new List<string>();
        using (var explain = new NpgsqlCommand("EXPLAIN (ANALYZE, BUFFERS) " + DarlingAlertReadAdapter.ForcePlanFailuresSql, connection))
        {
            explain.Parameters.AddWithValue(ServerId);
            explain.Parameters.AddWithValue(now - DarlingAlertReadAdapter.ForcePlanFailureReadBack);
            explain.Parameters.AddWithValue(now - DarlingAlertReadAdapter.ForcePlanFailureWindow);
            await using var reader = await explain.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                lines.Add(reader.GetString(0));
            }
        }

        var plan = string.Join("\n", lines);
        TestContext.Current.TestOutputHelper?.WriteLine(plan);
        Assert.Contains("idx_query_store_forced_plans_time", plan, StringComparison.Ordinal);
        Assert.DoesNotContain("Seq Scan", plan, StringComparison.Ordinal);
    });

    private static DateTime? Utc(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Utc);

    private static async Task InsertAsync(NpgsqlConnection connection, DateTime at, string database, long? planId, long? failures, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO collect.query_store_forced_plans
    (collection_id, collection_time, server_id, server_name, database_name, plan_id, query_id, force_failure_count, last_force_failure_reason)
VALUES (1, $1, $2, 'forced-plan-alert', $3, $4, $4, $5, CASE WHEN $4 IS NOT NULL THEN 'NO_INDEX' END)", connection);
        command.Parameters.AddWithValue(at);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(database);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Bigint, Value = (object?)planId ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Bigint, Value = (object?)failures ?? DBNull.Value });
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task WithStoreAsync(Func<NpgsqlConnection, NpgsqlDataSource, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the forced-plan alert read tests (each mints its own scratch database).");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await body(connection, postgres, ct);
    }
}
