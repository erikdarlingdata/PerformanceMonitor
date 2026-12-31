/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Security.Cryptography;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Targets;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10205: the grant SQL of #10202 (<see cref="AzureDatabaseGrantProbe"/> and the <c>no_view_definition</c> skip row of
/// <see cref="IdentityCapacityCollector"/>) run on a real SQL Server. The other tests feed canned readers, so nothing proved that
/// the probe's <c>HAS_PERMS_BY_NAME</c>, <c>USER_NAME()</c> and <c>DB_NAME()</c> answer the way the exception message assumes, or that a
/// user without VIEW DEFINITION really sees a filtered catalog with no error.
///
/// <para>On SQL Server a user with VIEW DATABASE STATE and no VIEW DEFINITION sees the same filtered catalog an Azure SQL Database
/// user does (<c>sys.objects</c> and <c>sys.indexes</c> hide the user objects and raise nothing), and the probe functions behave the same. So the
/// collectors' REAL Azure per-database batches (<c>BuildQuery</c> with <see cref="CollectorTargetInfo.IsAzureSqlDb"/> set) run here
/// unchanged, through the shipped command builder and each collector's own <c>ReadAsync</c>, as the restricted user.</para>
///
/// <para>Gated on <c>DARLING_TEST_SQL</c> (the SQL Server host, with <c>DARLING_TEST_SQL_USER</c> and <c>DARLING_TEST_SQL_PASSWORD</c> for SQL
/// auth) like <see cref="AttentionCollectorLiveSqlTests"/>, so it skips where there is no SQL Server. The connecting login needs CREATE ANY
/// DATABASE and ALTER ANY LOGIN (dbcreator plus securityadmin). Each test creates its own database, login and user under a random name and
/// drops all three in a finally block.</para>
/// </summary>
[Trait("LiveSql", "leg")]
public sealed class AzureDatabaseGrantLiveSqlTests
{
    private const string SkipMessage = "Set DARLING_TEST_SQL (and, for SQL auth, DARLING_TEST_SQL_USER / DARLING_TEST_SQL_PASSWORD) to run the live grant tests.";

    private static SqlConnectionStringBuilder? AdminBuilder(string database)
    {
        var host = Environment.GetEnvironmentVariable("DARLING_TEST_SQL");
        if (string.IsNullOrEmpty(host))
        {
            return null;
        }

        var user = Environment.GetEnvironmentVariable("DARLING_TEST_SQL_USER");
        var builder = new SqlConnectionStringBuilder
        {
            DataSource = host,
            InitialCatalog = database,
            TrustServerCertificate = true,
            Encrypt = SqlConnectionEncryptOption.Optional,
            ApplicationName = "pm-10205-grant-live-test",
            IntegratedSecurity = string.IsNullOrEmpty(user),
            /* No pooled connection may keep the database or the login in use when the finally block drops them. */
            Pooling = false,
        };

        if (!string.IsNullOrEmpty(user))
        {
            builder.UserID = user;
            builder.Password = Environment.GetEnvironmentVariable("DARLING_TEST_SQL_PASSWORD") ?? string.Empty;
        }

        return builder;
    }

    /// <summary>A random password that meets the default Windows policy: all four character classes, 40 characters.</summary>
    private static string RandomPassword()
    {
        var bytes = RandomNumberGenerator.GetBytes(18);
        return "Aa1!" + Convert.ToHexString(bytes);
    }

    private static async Task ExecuteAsync(SqlConnectionStringBuilder builder, string sql, CancellationToken ct)
    {
        await using var connection = new SqlConnection(builder.ConnectionString);
        await connection.OpenAsync(ct);
        await using var command = new SqlCommand(sql, connection) { CommandTimeout = 60 };
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>The throwaway database (a table with an index, and a view over it) and the restricted login and user.</summary>
    private sealed class Scratch
    {
        public required string Database { get; init; }
        public required string UserName { get; init; }
        public required SqlConnectionStringBuilder Admin { get; init; }
        public required SqlConnectionStringBuilder AdminInDatabase { get; init; }
        public required SqlConnectionStringBuilder Restricted { get; init; }
    }

    /// <summary>
    /// Creates the login, the database and the user. The names come from the caller, which drops them in its finally block whether or not
    /// this got as far as creating them (the drops are IF EXISTS).
    /// </summary>
    private static async Task<Scratch> CreateAsync(SqlConnectionStringBuilder master, string database, string login, CancellationToken ct)
    {
        var password = RandomPassword();

        /* VIEW SERVER STATE is the monitoring login's own server grant: since SQL Server 2022 the server-scoped DMVs the collectors' batches read
           refuse a user without it ("VIEW SERVER PERFORMANCE STATE permission was denied"), where an Azure SQL Database user holds them through
           VIEW DATABASE STATE. It is not a catalog grant: the user still has no VIEW DEFINITION and sees the same filtered catalog. */
        await ExecuteAsync(master, $"CREATE LOGIN [{login}] WITH PASSWORD = N'{password}', CHECK_POLICY = OFF; GRANT VIEW SERVER STATE TO [{login}];", ct);
        await ExecuteAsync(master, $"CREATE DATABASE [{database}];", ct);

        var adminInDb = new SqlConnectionStringBuilder(master.ConnectionString) { InitialCatalog = database };
        await ExecuteAsync(adminInDb, $@"
CREATE USER [{login}] FOR LOGIN [{login}];
GRANT VIEW DATABASE STATE TO [{login}];
CREATE TABLE dbo.grant_probe_t (id int IDENTITY(1,1) NOT NULL CONSTRAINT pk_grant_probe_t PRIMARY KEY, v int NOT NULL);
CREATE INDEX ix_grant_probe_t_v ON dbo.grant_probe_t (v);
INSERT dbo.grant_probe_t (v) VALUES (1), (2), (3);", ct);
        /* A view over the table: object_inventory lists it, and sys.sql_expression_dependencies holds its reference to the table. */
        await ExecuteAsync(adminInDb, "CREATE VIEW dbo.grant_probe_v AS SELECT id, v FROM dbo.grant_probe_t;", ct);

        return new Scratch
        {
            Database = database,
            UserName = login,
            Admin = master,
            AdminInDatabase = adminInDb,
            Restricted = new SqlConnectionStringBuilder(master.ConnectionString)
            {
                InitialCatalog = database,
                IntegratedSecurity = false,
                UserID = login,
                Password = password,
            },
        };
    }

    private static (string Database, string Login) NewNames()
    {
        var suffix = Guid.NewGuid().ToString("N")[..8];
        return ("pm10205_" + suffix, "pm10205_u_" + suffix);
    }

    private static async Task DropAsync(SqlConnectionStringBuilder master, string database, string login)
    {
        /* Each drop runs on its own so one failure never leaves the other behind. The user goes with the database. */
        try
        {
            await ExecuteAsync(master,
                $"IF DB_ID(N'{database}') IS NOT NULL BEGIN ALTER DATABASE [{database}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [{database}]; END;",
                CancellationToken.None);
        }
        catch (SqlException)
        {
        }

        try
        {
            await ExecuteAsync(master, $"IF SUSER_ID(N'{login}') IS NOT NULL DROP LOGIN [{login}];", CancellationToken.None);
        }
        catch (SqlException)
        {
        }
    }

    private static CollectorContext Context(bool azure, string database)
        => new()
        {
            ServerId = 1,
            ServerName = "live-sql",
            CollectionTime = DateTime.UtcNow,
            Deltas = null!,
            Target = new CollectorTargetInfo { IsAzureSqlDb = azure, SqlMajorVersion = azure ? 12 : 17 },
            CurrentDatabaseName = database,
        };

    /// <summary>Runs a collector's REAL Azure per-database batch and its REAL <c>ReadAsync</c> as the connecting user, the way the host does.</summary>
    private static async Task<List<TRow>> RunAzureAsync<TRow>(
        CollectorDefinitionBase<TRow> collector, Scratch scratch, CancellationToken ct)
    {
        var context = Context(azure: true, scratch.Database);
        var query = collector.BuildQuery(context);

        await using var connection = new SqlConnection(scratch.Restricted.ConnectionString);
        await connection.OpenAsync(ct);
        await using var command = SqlServerTargetProvider.Instance.CreateCommand(query, connection, 60);
        await using var reader = await command.ExecuteReaderAsync(ct);
        return await collector.ReadAsync(reader, context, ct);
    }

    private static async Task AssertGrantMissingAsync<TRow>(CollectorDefinitionBase<TRow> collector, Scratch scratch, CancellationToken ct)
    {
        var ex = await Assert.ThrowsAsync<AzureDatabaseGrantMissingException>(() => RunAzureAsync(collector, scratch, ct));
        Assert.Equal(scratch.Database, ex.DatabaseName);
        Assert.Contains("[" + scratch.UserName + "]", ex.Message, StringComparison.Ordinal);
        Assert.Contains("database [" + scratch.Database + "]", ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AzureBranch_WithoutViewDefinition_ThrowsNamingUserAndDatabase_ThenReturnsRowsOnceGranted()
    {
        var master = AdminBuilder("master");
        Assert.SkipWhen(master is null, SkipMessage);

        var ct = TestContext.Current.CancellationToken;
        var (database, login) = NewNames();
        try
        {
            var scratch = await CreateAsync(master!, database, login, ct);

            /* The user holds VIEW DATABASE STATE and no VIEW DEFINITION: the DMVs answer, the catalog joins come back empty. */
            await AssertGrantMissingAsync(IndexObjectStatsCollector.Instance, scratch, ct);
            await AssertGrantMissingAsync(ObjectInventoryCollector.Instance, scratch, ct);
            await AssertGrantMissingAsync(IdentityCapacityCollector.Instance, scratch, ct);

            /* object_dependencies: VIEW DEFINITION is the only failing grant. The view reference exists, but the user cannot see it. */
            await AssertGrantMissingAsync(ObjectDependenciesCollector.Instance, scratch, ct);

            await ExecuteAsync(scratch.AdminInDatabase, $"GRANT VIEW DEFINITION TO [{scratch.UserName}];", ct);

            /* VIEW DEFINITION granted, SELECT on sys.sql_expression_dependencies not: the documented "no rows stored for that database", with no error. */
            Assert.Empty(await RunAzureAsync(ObjectDependenciesCollector.Instance, scratch, ct));

            /* The two grants together lift every read. */
            await ExecuteAsync(scratch.AdminInDatabase, $"GRANT SELECT ON sys.sql_expression_dependencies TO [{scratch.UserName}];", ct);

            var indexRows = await RunAzureAsync(IndexObjectStatsCollector.Instance, scratch, ct);
            Assert.Contains(indexRows, r => r.TableName == "grant_probe_t");

            var inventoryRows = await RunAzureAsync(ObjectInventoryCollector.Instance, scratch, ct);
            Assert.NotEmpty(inventoryRows);

            var identityRows = await RunAzureAsync(IdentityCapacityCollector.Instance, scratch, ct);
            Assert.NotEmpty(identityRows);
            Assert.DoesNotContain(identityRows, r => r.IsSkip);

            var dependencyRows = await RunAzureAsync(ObjectDependenciesCollector.Instance, scratch, ct);
            Assert.Contains(dependencyRows, r => r.ReferencingName == "grant_probe_v");
        }
        finally
        {
            await DropAsync(master!, database, login);
        }
    }

    /// <summary>
    /// #13667: <c>sys.dm_exec_sessions</c> raises nothing for a user without the state grants and shows it only its own session.
    /// The Azure session counts of such a user are refused, not stored without the other sessions.
    /// </summary>
    [Fact]
    public async Task SessionCounts_OfAUserThatSeesOnlyItsOwnSession_AreRefused_AndAreWholeOnceGranted()
    {
        var master = AdminBuilder("master");
        Assert.SkipWhen(master is null, SkipMessage);

        const string OtherProgram = "pm-13667-other-session";
        var ct = TestContext.Current.CancellationToken;
        var (database, login) = NewNames();
        try
        {
            var scratch = await CreateAsync(master!, database, login, ct);
            await ExecuteAsync(scratch.Admin, $"REVOKE VIEW SERVER STATE FROM [{scratch.UserName}];", ct);
            await ExecuteAsync(scratch.AdminInDatabase, $"REVOKE VIEW DATABASE STATE FROM [{scratch.UserName}];", ct);

            await using var other = new SqlConnection(
                new SqlConnectionStringBuilder(scratch.AdminInDatabase.ConnectionString) { ApplicationName = OtherProgram }.ConnectionString);
            await other.OpenAsync(ct);

            await using (var restricted = new SqlConnection(scratch.Restricted.ConnectionString))
            {
                await restricted.OpenAsync(ct);
                await using var visible = new SqlCommand("SELECT COUNT(*) FROM sys.dm_exec_sessions WHERE session_id <> @@SPID;", restricted) { CommandTimeout = 60 };
                Assert.Equal(0, await visible.ExecuteScalarAsync(ct));
            }

            var programsRefused = await Assert.ThrowsAsync<SqlException>(() => RunAzureAsync(SessionStatsCollector.Instance, scratch, ct));
            Assert.True(SqlServerPermissionErrors.IsPermissionDenied(programsRefused.Number), $"error {programsRefused.Number}");
            var summaryRefused = await Assert.ThrowsAsync<SqlException>(() => RunAzureAsync(SessionSummaryStatsCollector.Instance, scratch, ct));
            Assert.True(SqlServerPermissionErrors.IsPermissionDenied(summaryRefused.Number), $"error {summaryRefused.Number}");

            await ExecuteAsync(scratch.Admin, $"GRANT VIEW SERVER STATE TO [{scratch.UserName}];", ct);
            await ExecuteAsync(scratch.AdminInDatabase, $"GRANT VIEW DATABASE STATE TO [{scratch.UserName}];", ct);

            Assert.Contains(await RunAzureAsync(SessionStatsCollector.Instance, scratch, ct), r => r.ProgramName == OtherProgram);
            var summary = Assert.Single(await RunAzureAsync(SessionSummaryStatsCollector.Instance, scratch, ct));
            Assert.Contains(summary.Programs, p => p.Name == OtherProgram);
        }
        finally
        {
            await DropAsync(master!, database, login);
        }
    }

    [Fact]
    public async Task OnPremIdentityCapacityBody_WithoutViewDefinition_ReturnsTheNoViewDefinitionSkipRow()
    {
        var master = AdminBuilder("master");
        Assert.SkipWhen(master is null, SkipMessage);

        var ct = TestContext.Current.CancellationToken;
        var (database, login) = NewNames();
        try
        {
            var scratch = await CreateAsync(master!, database, login, ct);

            Assert.Equal(IdentityCapacityCollector.SkipNoViewDefinition, await ReadOnPremSkipReasonAsync(scratch, ct));

            await ExecuteAsync(scratch.AdminInDatabase, $"GRANT VIEW DEFINITION TO [{scratch.UserName}];", ct);

            /* Granted: the same body answers with its marker row and no skip reason. */
            Assert.Null(await ReadOnPremSkipReasonAsync(scratch, ct));
        }
        finally
        {
            await DropAsync(master!, database, login);
        }
    }

    /// <summary>
    /// The on-prem per-database read: the collector's own per-item batch (the skip check, then the body inside
    /// <c>[db].sys.sp_executesql</c>) and its own <c>ReadItemAsync</c>, connected to master as the restricted login.
    /// Returns the skip reason of the stored skip row, or null when the database was scanned.
    /// </summary>
    private static async Task<string?> ReadOnPremSkipReasonAsync(Scratch scratch, CancellationToken ct)
    {
        var context = Context(azure: false, scratch.Database);
        var query = IdentityCapacityCollector.Instance.BuildPerItemQuery(scratch.Database, context);

        await using var connection = new SqlConnection(new SqlConnectionStringBuilder(scratch.Restricted.ConnectionString) { InitialCatalog = "master" }.ConnectionString);
        await connection.OpenAsync(ct);
        await using var command = SqlServerTargetProvider.Instance.CreateCommand(query, connection, 60);
        await using var reader = await command.ExecuteReaderAsync(ct);

        var rows = new List<IdentityCapacityCollector.Row>();
        await IdentityCapacityCollector.Instance.ReadItemAsync(scratch.Database, reader, rows, context, ct);
        Assert.NotEmpty(rows);
        return rows[0].SkipReason;
    }
}
