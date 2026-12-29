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
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>#14039: the comparison of two captures of an agent identity's grants.</summary>
public sealed class AgentPermissionDiffTests
{
    private static AgentGrant Select(string table, int id = 1) =>
        new(AgentGrant.DatabasePermission, "app", "SELECT", "GRANT", "OBJECT_OR_COLUMN", "dbo", table, MajorId: id);

    [Fact]
    public void TheHash_IgnoresRowOrderAndCatalogIds_AndChangesWhenAGrantMovesToAnotherTable()
    {
        var role = new AgentGrant(AgentGrant.DatabaseRole, "app", ObjectName: "db_datareader");
        var hash = AgentPermissionDiff.Hash([Select("a"), role]);

        Assert.Equal(hash, AgentPermissionDiff.Hash([role, Select("a", id: 99)]));
        Assert.NotEqual(hash, AgentPermissionDiff.Hash([Select("b"), role]));

        var changes = AgentPermissionDiff.Compare([Select("a"), role], [Select("b"), role]);
        Assert.Equal([(true, "b"), (false, "a")], changes.Select(c => (c.Appeared, c.Grant.ObjectName)));
    }

    [Fact]
    public void ADatabaseThatCannotBeRead_KeepsItsGrants_AndItsFirstReadIsABaseline()
    {
        AgentGrant[] before = [Select("a")];
        var unread = new AgentGrant(AgentGrant.Unread, "app");

        var carried = AgentPermissionDiff.CarryForward(before, [unread]);
        Assert.Empty(AgentPermissionDiff.Compare(before, carried));
        Assert.Equal("b", Assert.Single(AgentPermissionDiff.Compare(carried, [Select("a"), Select("b")])).Grant.ObjectName);

        var never = AgentPermissionDiff.CarryForward(null, [unread]);
        Assert.Empty(AgentPermissionDiff.Compare(never, [Select("a")]));
    }
}

/// <summary>#14039: the marks, the captures, the change rows and the alerts on a migrated store.</summary>
[Trait("Category", "LivePostgres")]
public sealed class AgentIdentityLiveTests
{
    /* #1776 own-store: the class makes its own database and never touches the shared store. */
    private const int ServerId = 140391;
    private const string ServerName = "agent-audit";
    private static readonly DateTime Start = new(2026, 3, 2, 12, 0, 0, DateTimeKind.Utc);
    private static readonly AgentGrant Login = new(AgentGrant.Principal, ClassDesc: "SQL_LOGIN", ObjectName: "0x01");
    private static readonly AgentGrant Reader = new(AgentGrant.DatabaseRole, "app", ObjectName: "db_datareader");

    private static async Task RunAsync(Func<NpgsqlDataSource, NpgsqlConnection, CancellationToken, Task> body)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrWhiteSpace(cs), "DARLING_TEST_PG not set");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var store = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = "collect,config,public" }.ConnectionString);
        await using var connection = await store.OpenConnectionAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        if (scratch.TimescaleEnabled)
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "SELECT _timescaledb_functions.stop_background_workers()");
        }

        await body(store, connection, ct);
    }

    /// <summary>One pass of the collector's store half, for the grants a read returned.</summary>
    private static async Task<int> CaptureAsync(NpgsqlConnection connection, AgentIdentity identity, DateTime at, CancellationToken ct, params AgentGrant[] grants)
    {
        var batch = await AgentPermissionGate.PrepareAsync(
            connection, ServerId, ServerName, grants.Select(g => new AgentPermissionSnapshotsCollector.Row(identity, g)).ToList(), at, 30, ct);
        await using var transaction = await connection.BeginTransactionAsync(ct);
        foreach (var row in batch.Rows)
        {
            var g = row.Grant;
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collect.agent_permission_snapshots
    (collection_id, collection_time, server_id, server_name, identity_id, principal_name, identity_kind, grant_set_hash, row_type, database_name,
     permission_name, permission_state, class_desc, schema_name, object_name, column_name, major_id, minor_id)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18)",
                CollectionIdGenerator.Next(), DateTime.SpecifyKind(at, DateTimeKind.Unspecified), ServerId, ServerName, identity.IdentityId, identity.PrincipalName, identity.Kind,
                row.GrantSetHash, g.RowType, g.DatabaseName, g.PermissionName, g.PermissionState, g.ClassDesc, g.SchemaName, g.ObjectName, g.ColumnName, g.MajorId, g.MinorId);
        }

        await batch.WriteChangesAsync(connection, transaction, ct);
        await transaction.CommitAsync(ct);
        return batch.Rows.Count;
    }

    [Fact]
    public Task EachAlert_FiresOnTheChangeThatDefinesIt() => RunAsync(async (store, connection, ct) =>
    {
        var id = await AgentIdentityStore.MarkAsync(store, null, "agent", AgentIdentity.Login, null, "test", null, 30, ct);
        Assert.Equal(id, await AgentIdentityStore.MarkAsync(store, null, "agent", AgentIdentity.Login, null, "test", "again", 30, ct));
        var identity = Assert.Single(await AgentIdentityStore.ReadForServerAsync(store, ServerId, 30, ct));
        var harness = new DarlingSelfAlertTests.Harness { Now = Start };
        var evaluator = harness.Build();
        async Task<List<AlertOutcome>> PassAsync(DateTime at)
        {
            var before = harness.Deliverer.Outcomes.Count;
            harness.Now = at;
            await evaluator.CheckAgentIdentitiesAsync(store, ServerId, ServerName, ct);
            return harness.Deliverer.Outcomes.Skip(before).ToList();
        }

        /* A first capture is a baseline. An unchanged set is not stored again until the capture is a day old. */
        Assert.Equal(2, await CaptureAsync(connection, identity, Start, ct, Login, Reader));
        Assert.Empty(await PassAsync(Start));
        Assert.Equal(0, await CaptureAsync(connection, identity, Start.AddHours(1), ct, Reader, Login));
        Assert.Equal(2, await CaptureAsync(connection, identity, Start.AddDays(1), ct, Reader, Login));

        /* A plain role is a Warning. */
        var writer = new AgentGrant(AgentGrant.DatabaseRole, "app", ObjectName: "db_datawriter");
        await CaptureAsync(connection, identity, Start.AddDays(2), ct, Login, Reader, writer);
        var plain = Assert.Single(await PassAsync(Start.AddDays(2)));
        Assert.Equal((DarlingSelfAlertEvaluator.AgentEscalationMetric, AlertSeverityLevel.Warning), (plain.MetricName, plain.Severity));
        Assert.Empty(await PassAsync(Start.AddDays(2.5)));

        /* An administrative role is Critical and also a standing grant, repeated after a week, across a restart. */
        var owner = new AgentGrant(AgentGrant.DatabaseRole, "app", ObjectName: "db_owner");
        await CaptureAsync(connection, identity, Start.AddDays(3), ct, Login, Reader, writer, owner);
        var fired = await PassAsync(Start.AddDays(3));
        Assert.Equal(AlertSeverityLevel.Critical, Assert.Single(fired, o => o.MetricName == DarlingSelfAlertEvaluator.AgentEscalationMetric).Severity);
        Assert.Single(fired, o => o.MetricName == DarlingSelfAlertEvaluator.AgentAdministrativeGrantMetric);
        evaluator = harness.Build();
        Assert.Empty(await PassAsync(Start.AddDays(9)));
        Assert.Equal(DarlingSelfAlertEvaluator.AgentAdministrativeGrantMetric, Assert.Single(await PassAsync(Start.AddDays(10))).MetricName);

        /* A login the catalog does not have. Its lost grants are not an escalation. */
        await CaptureAsync(connection, identity, Start.AddDays(11), ct, new AgentGrant(AgentGrant.Absent));
        var gone = Assert.Single(await PassAsync(Start.AddDays(11)));
        Assert.Equal(DarlingSelfAlertEvaluator.AgentIdentityChangedMetric, gone.MetricName);

        /* A new login with an agent-like program name, after the first day. A plain driver name is not one. */
        foreach (var (login, program) in new[] { ("bot", "mssql-mcp-server"), ("app", "pyodbc") })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO collect.query_snapshots (collection_id, collection_time, server_id, server_name, login_name, program_name) VALUES ($1, $2, $3, $4, $5, $6)",
                CollectionIdGenerator.Next(), DateTime.SpecifyKind(Start.AddDays(12), DateTimeKind.Unspecified), ServerId, ServerName, login, program);
        }

        var suggested = Assert.Single(await PassAsync(Start.AddDays(12).AddMinutes(1)));
        Assert.Equal(DarlingSelfAlertEvaluator.AgentIdentityChangedMetric, suggested.MetricName);
        Assert.Contains("bot", suggested.CurrentValue, StringComparison.Ordinal);
        Assert.Empty(await PassAsync(Start.AddDays(12).AddMinutes(50)));
    });

    [Fact]
    public Task TheTools_MarkListAndUnmark_AndAUserNeedsItsSid() => RunAsync(async (store, _, ct) =>
    {
        var refused = JsonNode.Parse(await DarlingMcpAgentIdentityTools.MarkAsync(store, "svc", AgentIdentity.UserWithoutLogin, null, null, null, "test", ct))!;
        Assert.Equal("invalid", (string?)refused["code"]);

        var marked = JsonNode.Parse(await DarlingMcpAgentIdentityTools.MarkAsync(store, "svc", AgentIdentity.UserWithoutLogin, null, "0x0A0B", "n", "test", ct))!;
        var row = Assert.Single(JsonNode.Parse(await DarlingMcpAgentIdentityTools.ListAsync(store, ct))!["identities"]!.AsArray())!;
        Assert.Equal(("0x0A0B", "test"), ((string?)row["sid"], (string?)row["marked_by"]));

        var id = (long)marked["identity_id"]!;
        Assert.Equal("unmarked", (string?)JsonNode.Parse(await DarlingMcpAgentIdentityTools.UnmarkAsync(store, id, ct))!["status"]);
        Assert.Equal("not_found", (string?)JsonNode.Parse(await DarlingMcpAgentIdentityTools.UnmarkAsync(store, id, ct))!["code"]);
    });
}

/// <summary>#14039: the snapshot statement on a real SQL Server. It creates one database and one login, and drops both.</summary>
[Trait("Category", "LiveSqlServer")]
public sealed class AgentPermissionSnapshotsSqlServerTests
{
    [Fact]
    public async Task AUserWhoseNameDiffersFromItsLogin_IsFoundBySid_WithItsGrantsResolved()
    {
        var host = Environment.GetEnvironmentVariable("DARLING_TEST_SQL");
        Assert.SkipWhen(string.IsNullOrWhiteSpace(host), "DARLING_TEST_SQL not set");
        Assert.SkipWhen(Environment.GetEnvironmentVariable("DARLING_TEST_SQL_READONLY") == "1", "The server is read-only for tests");
        var ct = TestContext.Current.CancellationToken;
        var user = Environment.GetEnvironmentVariable("DARLING_TEST_SQL_USER");
        var builder = new SqlConnectionStringBuilder { DataSource = host, InitialCatalog = "master", TrustServerCertificate = true, IntegratedSecurity = string.IsNullOrEmpty(user) };
        if (!string.IsNullOrEmpty(user))
        {
            builder.UserID = user;
            builder.Password = Environment.GetEnvironmentVariable("DARLING_TEST_SQL_PASSWORD");
        }

        await using var connection = new SqlConnection(builder.ConnectionString);
        await connection.OpenAsync(ct);
        var suffix = Guid.NewGuid().ToString("N")[..10];
        var (database, login) = ($"agent'db_{suffix}", $"agent_login_{suffix}");
        async Task ExecAsync(string sql)
        {
            await using var command = new SqlCommand(sql, connection);
            await command.ExecuteNonQueryAsync(ct);
        }

        try
        {
            await ExecAsync($"CREATE DATABASE [{database}]; CREATE LOGIN [{login}] WITH PASSWORD = N'{Guid.NewGuid():N}aA1!';");
            await ExecAsync($@"USE [{database}]; EXEC(N'CREATE TABLE dbo.orders (id integer NOT NULL, total integer NULL);');
CREATE USER [other_name] FOR LOGIN [{login}]; ALTER ROLE db_datareader ADD MEMBER [other_name]; GRANT UPDATE ON dbo.orders (total) TO [other_name]; USE master;");

            var context = new CollectorContext
            {
                ServerId = 1, ServerName = "s", CollectionTime = DateTime.UtcNow, Deltas = new CollectorDeltaCalculator(),
                AgentIdentities = [new AgentIdentity(7, login, AgentIdentity.Login, null), new AgentIdentity(8, "no_such_login_" + suffix, AgentIdentity.Login, null)],
            };
            await using var command = new SqlCommand(AgentPermissionSnapshotsCollector.Instance.BuildQuery(context).Text, connection);
            await using var reader = await command.ExecuteReaderAsync(ct);
            var rows = await AgentPermissionSnapshotsCollector.Instance.ReadAsync(reader, context, ct);

            var grants = rows.Where(r => r.Identity.IdentityId == 7 && r.Grant.DatabaseName == database).Select(r => r.Grant).ToList();
            Assert.Contains(grants, g => g is { RowType: AgentGrant.DatabaseUser, ObjectName: "other_name" });
            Assert.Contains(grants, g => g is { RowType: AgentGrant.DatabaseRole, ObjectName: "db_datareader" });
            Assert.Contains(grants, g => g is { PermissionName: "UPDATE", PermissionState: "GRANT", SchemaName: "dbo", ObjectName: "orders", ColumnName: "total" });
            Assert.Contains(rows, r => r.Identity.IdentityId == 7 && r.Grant.RowType == AgentGrant.LoginEnabled);
            Assert.Contains(rows, r => r.Identity.IdentityId == 8 && r.Grant.RowType == AgentGrant.Absent);
        }
        finally
        {
            await ExecAsync($"USE master; IF DB_ID(N'{database.Replace("'", "''", StringComparison.Ordinal)}') IS NOT NULL DROP DATABASE [{database}]; IF SUSER_ID(N'{login}') IS NOT NULL DROP LOGIN [{login}];");
        }
    }
}
