/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12133 against a real store: the wraparound alert's detail names the table that holds the database's freeze floor, from the newest
/// <c>pg_wraparound_tables</c> capture, and says the list is not collected yet when there is none. The age line that fires the alert is the same either way.
/// </summary>
[Collection("live-postgres")]
public sealed class PostgresWraparoundTopTableLiveTests
{
    private const long XidSetting = 200_000_000L;
    private const long MultiSetting = 400_000_000L;
    private const long OneMillion = 1_000_000L;

    private static async Task PlantTableAsync(
        NpgsqlConnection connection, int serverId, string serverName, DateTime at, string database, string schema, string relation, string relkind,
        string? ownerSchema, string? ownerTable, long xidAge, long multiAge, bool isTemp, CancellationToken ct)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO pg_wraparound_tables
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, relation_name, relkind, owner_schema, owner_table, xid_age, multixid_age, relpages, is_temp)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, 100, $13)", connection);
        command.Parameters.AddWithValue(CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(at);
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(serverName);
        command.Parameters.AddWithValue(database);
        command.Parameters.AddWithValue(schema);
        command.Parameters.AddWithValue(relation);
        command.Parameters.AddWithValue(relkind);
        command.Parameters.AddWithValue((object?)ownerSchema ?? DBNull.Value);
        command.Parameters.AddWithValue((object?)ownerTable ?? DBNull.Value);
        command.Parameters.AddWithValue(xidAge);
        command.Parameters.AddWithValue(multiAge);
        command.Parameters.AddWithValue(isTemp);
        await command.ExecuteNonQueryAsync(ct);
    }

    [Fact]
    public async Task TheAlertDetail_NamesTheOldestTableOfTheNewestCapture_OrSaysTheListIsNotCollectedYet()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the wraparound top table test.");

        var serverName = "darling-pg-wraparound-top-table";
        var serverId = ServerIdHelper.GetDeterministicHashCode(serverName);

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteAsync(connection, serverId, ct);

        await using var postgres = AgentIdentityLiveTests.PoolOfOne(cs!);

        var bodySucceeded = false;
        try
        {
            await PostgresWraparoundFirstCrossingTests.RegisterAsync(connection, serverId, serverName, ct);

            /* Three databases over the line for 80 minutes (a Warning each), the same shape as the sustained test's "stuck" database. */
            var newest = PostgresWraparoundFirstCrossingTests.NewestSample();
            foreach (var database in new[] { "dbtoast", "dbtemp", "dbplain" })
            {
                for (var k = 22; k >= 0; k--)
                {
                    var xid = k >= 17 ? XidSetting - OneMillion - (k - 17) * 100_000L : XidSetting + OneMillion + (16 - k) * 100_000L;
                    await PostgresWraparoundFirstCrossingTests.PlantAsync(
                        connection, serverId, serverName, newest.AddMinutes(-5 * k), database, xid, 1_000L, XidSetting, MultiSetting, ct);
                }
            }

            var adapter = new DarlingPostgresAlertReadAdapter(postgres);

            /* No capture yet: the finding is the same and its detail says so. */
            var before = PostgresAlertEvaluator.Evaluate(await adapter.GetWraparoundRiskAsync(serverId, ct), null, null)
                .ToDictionary(f => f.Subject);
            Assert.Equal(3, before.Count);
            Assert.All(before.Values, f => Assert.Contains("not collected yet", f.ShortMessage, StringComparison.Ordinal));

            /* An older capture whose rows a newer one must hide, then the newest capture. */
            var older = newest.AddHours(-1);
            await PlantTableAsync(connection, serverId, serverName, older, "dbplain", "stale", "from_the_older_capture", "r", null, null, 900_000_000L, 0, false, ct);
            var captured = newest.AddMinutes(-3);
            await PlantTableAsync(connection, serverId, serverName, captured, "dbtoast", "pg_toast", "pg_toast_16385", "t", "app", "orders", 210_000_000L, 5L, false, ct);
            await PlantTableAsync(connection, serverId, serverName, captured, "dbtoast", "app", "smaller", "r", null, null, 150_000_000L, 5L, false, ct);
            await PlantTableAsync(connection, serverId, serverName, captured, "dbtemp", "pg_temp_3", "scratch", "r", null, null, 205_000_000L, 5L, true, ct);
            await PlantTableAsync(connection, serverId, serverName, captured, "dbplain", "public", "events", "r", null, null, 1_000L, 207_000_000L, false, ct);

            var after = PostgresAlertEvaluator.Evaluate(await adapter.GetWraparoundRiskAsync(serverId, ct), null, null)
                .ToDictionary(f => f.Subject);

            /* Firing is untouched: the same databases, severity, age line and threshold text. */
            Assert.Equal(before.Keys.OrderBy(k => k, StringComparer.Ordinal), after.Keys.OrderBy(k => k, StringComparer.Ordinal));
            foreach (var (database, finding) in after)
            {
                Assert.Equal(before[database].Severity, finding.Severity);
                Assert.Equal(before[database].CurrentValue, finding.CurrentValue);
                Assert.Equal(before[database].ThresholdValue, finding.ThresholdValue);
                Assert.DoesNotContain("not collected yet", finding.ShortMessage, StringComparison.Ordinal);
            }

            var toast = after["dbtoast"].ShortMessage;
            Assert.Contains("Oldest table: pg_toast.pg_toast_16385 (XID age 210,000,000, MultiXact age 5)", toast, StringComparison.Ordinal);
            Assert.Contains("the TOAST table of app.orders", toast, StringComparison.Ordinal);
            Assert.DoesNotContain("temporary", toast, StringComparison.Ordinal);
            Assert.DoesNotContain("smaller", toast, StringComparison.Ordinal);

            var temp = after["dbtemp"].ShortMessage;
            Assert.Contains("Oldest table: pg_temp_3.scratch", temp, StringComparison.Ordinal);
            Assert.Contains("a temporary table", temp, StringComparison.Ordinal);

            /* The older counter ranks, and only the newest capture is read. */
            var plain = after["dbplain"].ShortMessage;
            Assert.Contains("Oldest table: public.events (XID age 1,000, MultiXact age 207,000,000)", plain, StringComparison.Ordinal);
            Assert.DoesNotContain("from_the_older_capture", plain, StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteAsync(cleanup, serverId, cleanupCt));
        }
    }

    /// <summary>
    /// #12133 review: an alert about one counter names the relation oldest by THAT counter. Two databases are over the line, one for XID and one for MultiXact, and in each the
    /// relation with the larger raw age is the holder of the OTHER counter. Ranking by the older of the two raw ages named it, so the DBA vacuumed the wrong table.
    /// </summary>
    [Fact]
    public async Task TheAlertDetail_NamesTheOldestTableOfTheCounterTheAlertIsAbout_NotTheLargerRawAge()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the wraparound top table test.");

        var serverName = "darling-pg-wraparound-top-table-counter";
        var serverId = ServerIdHelper.GetDeterministicHashCode(serverName);

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteAsync(connection, serverId, ct);

        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await PostgresWraparoundFirstCrossingTests.RegisterAsync(connection, serverId, serverName, ct);

            /* dbxid: the XID age sits over its 200M line for 80 minutes while the MultiXact age is far under its own. dbmulti: the reverse. */
            var newest = PostgresWraparoundFirstCrossingTests.NewestSample();
            for (var k = 22; k >= 0; k--)
            {
                var over = k >= 17 ? -OneMillion - (k - 17) * 100_000L : OneMillion + (16 - k) * 100_000L;
                await PostgresWraparoundFirstCrossingTests.PlantAsync(
                    connection, serverId, serverName, newest.AddMinutes(-5 * k), "dbxid", XidSetting + over, 1_000L, XidSetting, MultiSetting, ct);
                await PostgresWraparoundFirstCrossingTests.PlantAsync(
                    connection, serverId, serverName, newest.AddMinutes(-5 * k), "dbmulti", 1_000L, MultiSetting + over, XidSetting, MultiSetting, ct);
            }

            var captured = newest.AddMinutes(-3);
            /* dbxid: multi_holder has the larger raw age (300M against 205M) and is under the 400M MultiXact line. xid_holder is the oldest by XID. */
            await PlantTableAsync(connection, serverId, serverName, captured, "dbxid", "app", "xid_holder", "r", null, null, 205_000_000L, 5_000_000L, false, ct);
            await PlantTableAsync(connection, serverId, serverName, captured, "dbxid", "app", "multi_holder", "r", null, null, 100_000_000L, 300_000_000L, false, ct);
            /* dbmulti: xid_holder_2 has the larger raw age (450M against 420M) and is not what the MultiXact alert is about. */
            await PlantTableAsync(connection, serverId, serverName, captured, "dbmulti", "app", "xid_holder_2", "r", null, null, 450_000_000L, 10_000_000L, false, ct);
            await PlantTableAsync(connection, serverId, serverName, captured, "dbmulti", "app", "multi_holder_2", "r", null, null, 1_000_000L, 420_000_000L, false, ct);

            var adapter = new DarlingPostgresAlertReadAdapter(postgres);
            var rows = (await adapter.GetWraparoundRiskAsync(serverId, ct)).ToDictionary(r => r.DatabaseName);
            Assert.Equal("XID", rows["dbxid"].WorstCounter);
            Assert.Equal("MultiXact", rows["dbmulti"].WorstCounter);

            var findings = PostgresAlertEvaluator.Evaluate(rows.Values.ToList(), null, null).ToDictionary(f => f.Subject);
            var xid = findings["dbxid"].ShortMessage;
            Assert.Contains("Oldest table: app.xid_holder (XID age 205,000,000", xid, StringComparison.Ordinal);
            Assert.DoesNotContain("multi_holder", xid, StringComparison.Ordinal);

            var multi = findings["dbmulti"].ShortMessage;
            Assert.Contains("Oldest table: app.multi_holder_2 (XID age 1,000,000, MultiXact age 420,000,000)", multi, StringComparison.Ordinal);
            Assert.DoesNotContain("xid_holder_2", multi, StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteAsync(cleanup, serverId, cleanupCt));
        }
    }

    /// <summary>
    /// #12133 review: the top table read adds text only, so a statement that fails (a timeout, a missing relation) leaves the wraparound finding standing with no top table
    /// and is reported to the callback, instead of failing the whole alert read. The failure here is a renamed column in a scratch store, which the top table statement selects.
    /// </summary>
    [Fact]
    public async Task AFailedTopTableRead_StillReturnsTheWraparoundAlert_WithNoTopTable()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the wraparound top table test.");

        var ct = TestContext.Current.CancellationToken;
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);

            const string serverName = "darling-pg-wraparound-top-table-failure";
            var serverId = ServerIdHelper.GetDeterministicHashCode(serverName);
            await PostgresWraparoundFirstCrossingTests.RegisterAsync(connection, serverId, serverName, ct);

            var newest = PostgresWraparoundFirstCrossingTests.NewestSample();
            await PostgresWraparoundFirstCrossingTests.PlantAsync(connection, serverId, serverName, newest, "dbfail", XidSetting + OneMillion, 1_000L, XidSetting, MultiSetting, ct);
            await PlantTableAsync(connection, serverId, serverName, newest, "dbfail", "app", "orders", "r", null, null, 210_000_000L, 5L, false, ct);
            using (var rename = new NpgsqlCommand("ALTER TABLE pg_wraparound_tables RENAME COLUMN relation_name TO relation_name_renamed", connection))
                await rename.ExecuteNonQueryAsync(ct);

            var failures = new System.Collections.Generic.List<Exception>();
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            var adapter = new DarlingPostgresAlertReadAdapter(postgres, (ex, _) => failures.Add(ex));

            var rows = await adapter.GetWraparoundRiskAsync(serverId, ct);
            var row = Assert.Single(rows);
            Assert.Equal("dbfail", row.DatabaseName);
            Assert.Null(row.TopTable);
            Assert.Equal(XidSetting + OneMillion, row.XidAge);
            Assert.Single(failures);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
            await scratch.DisposeAsync();
        }
    }

    private static async Task DeleteAsync(NpgsqlConnection connection, int serverId, CancellationToken ct)
    {
        using var cleanup = new NpgsqlCommand($"DELETE FROM pg_wraparound_tables WHERE server_id = {serverId}", connection);
        await cleanup.ExecuteNonQueryAsync(ct);
        await PostgresWraparoundFirstCrossingTests.DeleteRowsAsync(connection, serverId, ct);
    }
}
