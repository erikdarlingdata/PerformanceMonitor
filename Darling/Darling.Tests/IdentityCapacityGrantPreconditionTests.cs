/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10202 for identity_capacity. Identity metadata is hidden, not refused, when the monitoring login has no VIEW DEFINITION, so the read's gate
/// returned no result set: the database read as "not scanned", the run was a SUCCESS and nothing named the grant. The gate now answers with a
/// skip row, on-premises that row is stored and <c>get_identity_capacity</c> answers <c>precondition</c> naming the grants, and on Azure SQL
/// Database the read of that database fails naming the grant so the run records PERMISSIONS. No database for the collector half: the batch's result
/// sets are faked.
/// </summary>
public sealed class IdentityCapacityGrantPreconditionTests
{
    private static CollectorContext Context(bool azure) => new()
    {
        ServerId = 1,
        ServerName = "s",
        CollectionTime = DateTime.UtcNow,
        Deltas = new CollectorDeltaCalculator(),
        Target = new CollectorTargetInfo { IsAzureSqlDb = azure },
        CurrentDatabaseName = "Sales",
    };

    /// <summary>What the body returns for a user without VIEW DEFINITION: one all-NULL row carrying the skip reason, then (Azure only) the probe.</summary>
    private static DataTableReader Batch(bool withProbe, int? hasViewDefinition = 0)
    {
        var set = new DataSet();
        var rows = set.Tables.Add("rows");
        rows.Columns.Add("schema_name", typeof(string));
        rows.Columns.Add("table_name", typeof(string));
        rows.Columns.Add("column_name", typeof(string));
        rows.Columns.Add("data_type", typeof(string));
        rows.Columns.Add("type_precision", typeof(int));
        rows.Columns.Add("last_value", typeof(string));
        rows.Columns.Add("seed_value", typeof(string));
        rows.Columns.Add("increment_value", typeof(string));
        rows.Columns.Add("skip_reason", typeof(string));
        var row = rows.NewRow();
        row["skip_reason"] = IdentityCapacityCollector.SkipNoViewDefinition;
        rows.Rows.Add(row);

        if (withProbe)
        {
            var probe = set.Tables.Add("probe");
            probe.Columns.Add("has_view_definition", typeof(int));
            probe.Columns.Add("database_user", typeof(string));
            probe.Columns.Add("database_name", typeof(string));
            probe.Columns.Add("login_name", typeof(string));
            probe.Rows.Add(hasViewDefinition is null ? DBNull.Value : hasViewDefinition.Value, "monitor_user", "Sales", "monitor_login");
        }

        return set.CreateDataReader();
    }

    [Fact]
    public async Task AnAzureDatabaseWithoutViewDefinition_IsAFailedDatabaseNamingTheGrant_NotANotScannedOne()
    {
        using var reader = Batch(withProbe: true, hasViewDefinition: 0);

        var ex = await Assert.ThrowsAsync<AzureDatabaseGrantMissingException>(
            async () => await IdentityCapacityCollector.Instance.ReadAsync(reader, Context(azure: true), CancellationToken.None));

        Assert.Equal("Sales", ex.DatabaseName);
        Assert.Contains("GRANT VIEW DEFINITION TO [monitor_user];", ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AnAzureProbeThatCannotDecide_LeavesTheStoredSkipRow()
    {
        using var reader = Batch(withProbe: true, hasViewDefinition: null);

        var rows = await IdentityCapacityCollector.Instance.ReadAsync(reader, Context(azure: true), CancellationToken.None);

        Assert.Equal(IdentityCapacityCollector.SkipNoViewDefinition, Assert.Single(rows).SkipReason);
    }

    [Fact]
    public async Task OnPremises_ADatabaseWithoutViewDefinition_IsStoredAsSkippedWithAReasonNamingTheGrants()
    {
        using var reader = Batch(withProbe: false);
        var rows = new List<IdentityCapacityCollector.Row>();

        await IdentityCapacityCollector.Instance.ReadItemAsync("Sales", reader, rows, Context(azure: false), CancellationToken.None);

        var row = Assert.Single(rows);
        Assert.True(row.IsSkip);
        Assert.False(row.IsMarker, "a database without the grant was not scanned, so it must not read as clean");
        var text = IdentityCapacityCollector.SkipReasonText(row.SkipReason);
        Assert.NotNull(text);
        Assert.Contains("GRANT VIEW ANY DEFINITION", text, StringComparison.Ordinal);
        Assert.Contains("GRANT VIEW DEFINITION", text, StringComparison.Ordinal);
    }
}

/// <summary>
/// #10202: <c>get_identity_capacity</c> over a store whose only rows are databases skipped for VIEW DEFINITION answers <c>precondition</c> and names
/// the grants, not an <c>unavailable</c> that sends the reader to collection health.
/// </summary>
[Collection("live-postgres")]
public sealed class IdentityCapacityGrantPreconditionLiveTests
{
    private const string Server = "darling-identity-grant";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(Server);

    [Fact]
    public async Task EveryDatabaseSkippedForViewDefinition_AnswersPrecondition_NamingTheGrants()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the identity capacity grant live test (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        /* #1776 own-store: a scratch database of its own. */
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, Server, ct);

        var bodySucceeded = false;
        var now = DateTime.UtcNow;
        try
        {
            foreach (var database in new[] { "Sales", "Hr" })
            {
                /* The reader lists a skipped database only when the server's database config capture names it. */
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO database_config (config_id, capture_time, server_id, server_name, database_name, state_desc) VALUES ($1,$2,$3,$4,$5,$6)",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(now.AddHours(-2)), ServerId, Server, database, "ONLINE");
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO collect.identity_capacity (collection_id, collection_time, server_id, server_name, database_name, skip_reason) VALUES ($1,$2,$3,$4,$5,$6)",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(now.AddHours(-1)), ServerId, Server, database,
                    IdentityCapacityCollector.SkipNoViewDefinition);
            }

            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            var root = JsonDocument.Parse(
                await DarlingMcpIdentityCapacityTools.GetIdentityCapacity(postgres, Server, 168, null, null, 200, null, ct)).RootElement;

            Assert.Equal("precondition", root.GetProperty("status").GetString());
            var message = root.GetProperty("message").GetString()!;
            Assert.Contains("GRANT VIEW ANY DEFINITION", message, StringComparison.Ordinal);
            Assert.Contains("GRANT VIEW DEFINITION", message, StringComparison.Ordinal);
            Assert.True(message.Contains("Sales", StringComparison.Ordinal) && message.Contains("Hr", StringComparison.Ordinal), message);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }
}
