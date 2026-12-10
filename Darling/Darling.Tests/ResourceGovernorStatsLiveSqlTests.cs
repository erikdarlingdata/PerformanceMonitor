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
using Microsoft.Data.SqlClient;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Targets;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The resource_governor_stats collector's real statement against a live SQL Server (#10539): the rows it reads, a statistics reset and a
/// group created or re-created under a reused id between runs, and what a login without VIEW SERVER STATE gets. Runs only with
/// DARLING_TEST_SQL set, on a throwaway instance: it changes the instance's Resource Governor configuration and resets its statistics, and
/// it drops the groups it made and disables Resource Governor again when it was disabled before the test. The collector reads run as
/// DARLING_TEST_SQL_USER, the monitoring login, and the groups and the test login are made with the admin pair
/// (DARLING_TEST_SQL_ADMIN_USER and DARLING_TEST_SQL_ADMIN_PASSWORD) when it is set.
/// </summary>
[Trait("LiveSql", "leg")]
public sealed class ResourceGovernorStatsLiveSqlTests
{
    private const int GroupName = 1;
    private const int StatisticsStartTime = 3;
    private const int ResourceGovernorEnabled = 24;
    private const int Interval = 29;
    private const int GrantPercent = 30;

    private static bool AdminPairIsSet() => !string.IsNullOrEmpty(Environment.GetEnvironmentVariable("DARLING_TEST_SQL_ADMIN_USER"));

    private static SqlConnectionStringBuilder? Builder(string applicationName, bool admin = false)
    {
        var host = Environment.GetEnvironmentVariable("DARLING_TEST_SQL");
        if (string.IsNullOrEmpty(host))
        {
            return null;
        }

        var user = Environment.GetEnvironmentVariable("DARLING_TEST_SQL_USER");
        var password = Environment.GetEnvironmentVariable("DARLING_TEST_SQL_PASSWORD");
        if (admin && AdminPairIsSet())
        {
            user = Environment.GetEnvironmentVariable("DARLING_TEST_SQL_ADMIN_USER");
            password = Environment.GetEnvironmentVariable("DARLING_TEST_SQL_ADMIN_PASSWORD");
        }

        var builder = new SqlConnectionStringBuilder
        {
            DataSource = host,
            InitialCatalog = "master",
            TrustServerCertificate = true,
            Encrypt = SqlConnectionEncryptOption.Optional,
            ApplicationName = applicationName,
            IntegratedSecurity = string.IsNullOrEmpty(user),
        };

        if (!string.IsNullOrEmpty(user))
        {
            builder.UserID = user;
            builder.Password = password ?? string.Empty;
        }

        return builder;
    }

    private static async Task ExecuteAsync(string connectionString, string sql, CancellationToken ct)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await using var command = new SqlCommand(sql, connection) { CommandTimeout = 60 };
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>Whether Resource Governor is enabled, or null when the login cannot see <c>sys.resource_governor_configuration</c>.</summary>
    private static async Task<bool?> ResourceGovernorEnabledAsync(string connectionString, CancellationToken ct)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await using var command = new SqlCommand("SELECT c.is_enabled FROM sys.resource_governor_configuration AS c;", connection) { CommandTimeout = 60 };
        var value = await command.ExecuteScalarAsync(ct);
        return value is null || value is DBNull ? null : Convert.ToBoolean(value, System.Globalization.CultureInfo.InvariantCulture);
    }

    /// <summary>One collector run the way the host makes it: the real statement and read, then every row's write, under the given calculator.</summary>
    private static async Task<List<List<object?>>> RunAsync(string connectionString, ICollectorDeltaCalculator deltas, DateTime time, CancellationToken ct)
    {
        var definition = ResourceGovernorStatsCollector.Instance;
        var context = new CollectorContext
        {
            ServerId = 1,
            ServerName = "live-sql",
            CollectionTime = time,
            Deltas = deltas,
            Target = new CollectorTargetInfo(),
        };

        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(ct);

        /* #11042: the statement reads the numeric grant cap from SQL Server 2019 and later and Managed Instance, so the target carries the probed
           version and the live run takes the branch the host would. */
        await using (var probe = new SqlCommand("SELECT CONVERT(int, SERVERPROPERTY('ProductMajorVersion')), CONVERT(int, SERVERPROPERTY('EngineEdition'));", connection))
        await using (var versionReader = await probe.ExecuteReaderAsync(ct))
        {
            await versionReader.ReadAsync(ct);
            context = new CollectorContext
            {
                ServerId = context.ServerId,
                ServerName = context.ServerName,
                CollectionTime = context.CollectionTime,
                Deltas = context.Deltas,
                Target = new CollectorTargetInfo
                {
                    SqlMajorVersion = versionReader.IsDBNull(0) ? 0 : versionReader.GetInt32(0),
                    IsAzureManagedInstance = !versionReader.IsDBNull(1) && versionReader.GetInt32(1) == 8,
                },
            };
        }

        await using var command = SqlServerTargetProvider.Instance.CreateCommand(definition.BuildQuery(context), connection, 20);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var rows = await definition.ReadAsync(reader, context, ct);

        var written = new List<List<object?>>();
        foreach (var row in rows)
        {
            var writer = new ResourceGovernorRecordingWriter();
            definition.WritePayload(row, writer, context);
            written.Add(writer.Values);
        }

        return written;
    }

    private static List<object?> Named(List<List<object?>> rows, string name) => rows.Single(r => (string?)r[GroupName] == name);

    [Fact]
    public async Task AResetAndANewOrReCreatedGroupEachWriteABaselineAndTheRestCarryTheirInterval()
    {
        var builder = Builder("pm-10539-rg-live-test");
        Assert.SkipWhen(builder is null, "Set DARLING_TEST_SQL (and, for SQL auth, DARLING_TEST_SQL_USER / DARLING_TEST_SQL_PASSWORD) to run the live Resource Governor collector test.");
        var cs = builder!.ConnectionString;
        var adminCs = Builder("pm-10539-rg-live-test", admin: true)!.ConnectionString;
        var ct = TestContext.Current.CancellationToken;

        /* CREATE WORKLOAD GROUP and ALTER RESOURCE GOVERNOR RECONFIGURE turn Resource Governor on, so the state it had before the test is
           read first and put back at the end. */
        var wasEnabled = await ResourceGovernorEnabledAsync(adminCs, ct);
        try
        {
            var deltas = new CollectorDeltaCalculator();
            var t0 = DateTime.UtcNow;

            var first = await RunAsync(cs, deltas, t0, ct);
            Assert.All(first, r => Assert.Equal(0, r[Interval]));
            Assert.Equal(31, first[0].Count);
            /* #11042: every group carries its memory grant cap, a percent from 0 to 100. */
            Assert.All(first, r => Assert.InRange(Assert.IsType<double>(r[GrantPercent]), 0d, 100d));
            Assert.NotNull(Named(first, "internal"));
            Assert.NotNull(Named(first, "default"));

            var second = await RunAsync(cs, deltas, t0.AddMinutes(5), ct);
            Assert.All(second, r => Assert.Equal(300, r[Interval]));
            Assert.All(second, r => Assert.True((long)r[26]! >= 0 && (long)r[27]! >= 0 && (long)r[28]! >= 0));

            /* A group created between runs is a baseline, the others keep their interval. */
            await ExecuteAsync(adminCs, "CREATE WORKLOAD GROUP pm_10539_a; ALTER RESOURCE GOVERNOR RECONFIGURE;", ct);
            var third = await RunAsync(cs, deltas, t0.AddMinutes(10), ct);
            Assert.Equal(0, Named(third, "pm_10539_a")[Interval]);
            Assert.Equal(300, Named(third, "default")[Interval]);
            Assert.Equal(300, Named(third, "internal")[Interval]);

            /* The group dropped and another created in its place, which may take its freed id: a baseline either way. */
            await ExecuteAsync(adminCs, "DROP WORKLOAD GROUP pm_10539_a; ALTER RESOURCE GOVERNOR RECONFIGURE; CREATE WORKLOAD GROUP pm_10539_b; ALTER RESOURCE GOVERNOR RECONFIGURE;", ct);
            var fourth = await RunAsync(cs, deltas, t0.AddMinutes(15), ct);
            Assert.Equal(0, Named(fourth, "pm_10539_b")[Interval]);
            Assert.DoesNotContain(fourth, r => (string?)r[GroupName] == "pm_10539_a");
            Assert.Equal(300, Named(fourth, "default")[Interval]);

            /* ALTER RESOURCE GOVERNOR RESET STATISTICS moves every epoch, so every row is a baseline. */
            await ExecuteAsync(adminCs, "ALTER RESOURCE GOVERNOR RESET STATISTICS;", ct);
            var fifth = await RunAsync(cs, deltas, t0.AddMinutes(20), ct);
            Assert.All(fifth, r => Assert.Equal(0, r[Interval]));
            Assert.NotEqual(Named(fourth, "default")[StatisticsStartTime], Named(fifth, "default")[StatisticsStartTime]);

            var sixth = await RunAsync(cs, deltas, t0.AddMinutes(25), ct);
            Assert.All(sixth, r => Assert.Equal(300, r[Interval]));
        }
        finally
        {
            /* The DISABLE runs even when the drop and reconfigure batch throws, so a failed cleanup never leaves Resource Governor on. */
            try
            {
                await ExecuteAsync(
                    adminCs,
                    "IF EXISTS (SELECT 1 FROM sys.resource_governor_workload_groups WHERE name = N'pm_10539_a') DROP WORKLOAD GROUP pm_10539_a; "
                    + "IF EXISTS (SELECT 1 FROM sys.resource_governor_workload_groups WHERE name = N'pm_10539_b') DROP WORKLOAD GROUP pm_10539_b; "
                    + "ALTER RESOURCE GOVERNOR RECONFIGURE;",
                    CancellationToken.None);
            }
            finally
            {
                if (wasEnabled == false)
                {
                    await ExecuteAsync(adminCs, "ALTER RESOURCE GOVERNOR DISABLE;", CancellationToken.None);
                }
            }
        }
    }

    [Fact]
    public async Task ALoginWithoutViewServerStateIsAPermissionsFault()
    {
        var builder = Builder("pm-10539-rg-perm-test", admin: true);
        Assert.SkipWhen(builder is null, "Set DARLING_TEST_SQL (and, for SQL auth, DARLING_TEST_SQL_USER / DARLING_TEST_SQL_PASSWORD) to run the live Resource Governor permission test.");
        Assert.SkipWhen(builder!.IntegratedSecurity, "The permission test needs SQL auth to create its own login.");
        var cs = builder.ConnectionString;
        var ct = TestContext.Current.CancellationToken;
        var login = "pm_10539_" + Guid.NewGuid().ToString("N")[..8];
        var password = "Aa1!" + Guid.NewGuid().ToString("N");
        try
        {
            await ExecuteAsync(cs, $"CREATE LOGIN [{login}] WITH PASSWORD = N'{password}', CHECK_POLICY = OFF;", ct);
            var limited = new SqlConnectionStringBuilder(cs) { UserID = login, Password = password };

            var refused = await Assert.ThrowsAsync<SqlException>(() => RunAsync(limited.ConnectionString, new CollectorDeltaCalculator(), DateTime.UtcNow, ct));
            /* The worker's catch for a denial (the PERMISSIONS collection_log row) filters on this set. */
            Assert.True(SqlServerPermissionErrors.IsPermissionDenied(refused.Number), $"error {refused.Number} is not a permission denial: {refused.Message}");
            Assert.Equal(CollectorTargetFault.Permissions, SqlServerTargetProvider.Instance.Classify(refused, CollectorCatalog.YieldsOnLockTimeout("resource_governor_stats")));

            /* The same login with the permission the other server-state collectors take reads the rows. */
            await ExecuteAsync(cs, $"GRANT VIEW SERVER STATE TO [{login}];", ct);
            var granted = await RunAsync(limited.ConnectionString, new CollectorDeltaCalculator(), DateTime.UtcNow, ct);
            Assert.Contains(granted, r => (string?)r[GroupName] == "default");

            /* Without VIEW ANY DEFINITION the catalog view hides its row, so the OUTER APPLY keeps every group with the flag NULL. */
            Assert.All(granted, r => Assert.Null(r[ResourceGovernorEnabled]));

            /* With VIEW ANY DEFINITION the row is visible, and every group carries the instance's is_enabled as the admin reads it. */
            await ExecuteAsync(cs, $"GRANT VIEW ANY DEFINITION TO [{login}];", ct);
            var enabled = await ResourceGovernorEnabledAsync(cs, ct);
            Assert.NotNull(enabled);
            var defined = await RunAsync(limited.ConnectionString, new CollectorDeltaCalculator(), DateTime.UtcNow, ct);
            Assert.Contains(defined, r => (string?)r[GroupName] == "default");
            Assert.All(defined, r => Assert.Equal((object?)enabled, r[ResourceGovernorEnabled]));
        }
        finally
        {
            SqlConnection.ClearAllPools();
            await ExecuteAsync(cs, $"IF SUSER_ID(N'{login}') IS NOT NULL DROP LOGIN [{login}];", CancellationToken.None);
        }
    }
}
