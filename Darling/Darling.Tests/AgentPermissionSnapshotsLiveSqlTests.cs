/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */
using System;
using System.Linq;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace Darling.Tests;

/// <summary>#14039: the snapshot statement on a real SQL Server. It creates one database and one login, and drops both.</summary>
[Trait("LiveSql", "leg")]
public sealed class AgentPermissionSnapshotsSqlServerTests
{
    /* The statement under test reads over the main pair, which the nightly job sets to the monitoring login. The scratch database and
       login are scaffolding and take the admin pair when it is set, and the main pair when it is not. */
    private static string? ConnectionString(bool admin = false)
    {
        var host = Environment.GetEnvironmentVariable("DARLING_TEST_SQL");
        if (string.IsNullOrWhiteSpace(host) || Environment.GetEnvironmentVariable("DARLING_TEST_SQL_READONLY") == "1")
        {
            return null;
        }

        var user = Environment.GetEnvironmentVariable("DARLING_TEST_SQL_USER");
        var password = Environment.GetEnvironmentVariable("DARLING_TEST_SQL_PASSWORD");
        if (admin && !string.IsNullOrEmpty(Environment.GetEnvironmentVariable("DARLING_TEST_SQL_ADMIN_USER")))
        {
            user = Environment.GetEnvironmentVariable("DARLING_TEST_SQL_ADMIN_USER");
            password = Environment.GetEnvironmentVariable("DARLING_TEST_SQL_ADMIN_PASSWORD");
        }

        var builder = new SqlConnectionStringBuilder { DataSource = host, InitialCatalog = "master", TrustServerCertificate = true, IntegratedSecurity = string.IsNullOrEmpty(user) };
        if (!string.IsNullOrEmpty(user))
        {
            builder.UserID = user;
            builder.Password = password ?? string.Empty;
        }

        return builder.ConnectionString;
    }

    [Fact]
    public async Task AUserWhoseNameDiffersFromItsLogin_IsFoundBySid_WithItsGrantsResolved()
    {
        var connectionString = ConnectionString();
        Assert.SkipWhen(connectionString is null, "DARLING_TEST_SQL not set, or DARLING_TEST_SQL_READONLY=1");
        var ct = TestContext.Current.CancellationToken;

        await using var admin = new SqlConnection(ConnectionString(admin: true));
        await admin.OpenAsync(ct);
        var suffix = Guid.NewGuid().ToString("N")[..10];
        var (database, login) = ($"agent'db_{suffix}", $"agent_login_{suffix}");
        async Task ExecAsync(string sql)
        {
            await using var command = new SqlCommand(sql, admin);
            await command.ExecuteNonQueryAsync(ct);
        }

        try
        {
            await ExecAsync($"CREATE DATABASE [{database}]; CREATE LOGIN [{login}] WITH PASSWORD = N'{Guid.NewGuid():N}aA1!';");
            await ExecAsync($@"USE [{database}]; EXEC(N'CREATE TABLE dbo.orders (id integer NOT NULL, total integer NULL);');
CREATE USER [other_name] FOR LOGIN [{login}]; ALTER ROLE db_datareader ADD MEMBER [other_name]; GRANT UPDATE ON dbo.orders (total) TO [other_name];
CREATE ROLE [outer_role]; CREATE ROLE [inner_role]; ALTER ROLE [outer_role] ADD MEMBER [inner_role]; ALTER ROLE [inner_role] ADD MEMBER [other_name];
ALTER ROLE db_owner ADD MEMBER [outer_role]; GRANT DELETE ON dbo.orders TO [outer_role]; GRANT INSERT ON dbo.orders TO public; USE master;");

            var context = new CollectorContext
            {
                ServerId = 1, ServerName = "s", CollectionTime = DateTime.UtcNow, Deltas = new CollectorDeltaCalculator(),
                AgentIdentities = [new AgentIdentity(7, login, AgentIdentity.Login, null), new AgentIdentity(8, "no_such_login_" + suffix, AgentIdentity.Login, null)],
            };
            await using var connection = new SqlConnection(connectionString);
            await connection.OpenAsync(ct);
            await using var command = new SqlCommand(AgentPermissionSnapshotsCollector.Instance.BuildQuery(context).Text, connection);
            await using var reader = await command.ExecuteReaderAsync(ct);
            var rows = await AgentPermissionSnapshotsCollector.Instance.ReadAsync(reader, context, ct);

            var grants = rows.Where(r => r.Identity.IdentityId == 7 && r.Grant.DatabaseName == database).Select(r => r.Grant).ToList();
            Assert.Contains(grants, g => g is { RowType: AgentGrant.DatabaseUser, ObjectName: "other_name" });
            Assert.Contains(grants, g => g is { RowType: AgentGrant.DatabaseRole, ObjectName: "db_datareader" });
            Assert.Contains(grants, g => g is { PermissionName: "UPDATE", PermissionState: "GRANT", SchemaName: "dbo", ObjectName: "orders", ColumnName: "total" });
            Assert.Contains(grants, g => g.IsAdministrative && g.ObjectName == "db_owner");
            Assert.Contains(grants, g => g is { PermissionName: "DELETE", ObjectName: "orders" });
            Assert.Contains(grants, g => g is { PermissionName: "INSERT", ObjectName: "orders" });
            Assert.Contains(rows, r => r.Identity.IdentityId == 7 && r.Grant.RowType == AgentGrant.LoginEnabled);
            Assert.Contains(rows, r => r.Identity.IdentityId == 7 && r.Grant.RowType == AgentGrant.LoginName && r.Grant.ObjectName == login);
            Assert.Contains(rows, r => r.Identity.IdentityId == 8 && r.Grant.RowType == AgentGrant.NoDatabaseUser && r.Grant.DatabaseName == database);
            Assert.DoesNotContain(grants, g => g.IsScopeMarker);
            Assert.Contains(rows, r => r.Identity.IdentityId == 8 && r.Grant.RowType == AgentGrant.Absent);
        }
        finally
        {
            await ExecAsync($"USE master; IF DB_ID(N'{database.Replace("'", "''", StringComparison.Ordinal)}') IS NOT NULL DROP DATABASE [{database}]; IF SUSER_ID(N'{login}') IS NOT NULL DROP LOGIN [{login}];");
        }
    }
}
