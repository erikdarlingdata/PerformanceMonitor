/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Data;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10202 for object_inventory. On Azure SQL Database a user without VIEW DEFINITION sees no module or view in <c>sys.objects</c>, so the
/// inventory read came back empty with no error and the run was a SUCCESS with 0 rows. The read of that database is now a failure naming
/// the grant, the same one index_object_stats raises. No database: the batch's two result sets are faked.
/// </summary>
public sealed class ObjectInventoryGrantPreconditionTests
{
    private static CollectorContext AzureContext() => new()
    {
        ServerId = 1,
        ServerName = "s",
        CollectionTime = DateTime.UtcNow,
        Deltas = new CollectorDeltaCalculator(),
        Target = new CollectorTargetInfo { IsAzureSqlDb = true },
        CurrentDatabaseName = "Sales",
    };

    /// <summary>The batch as the Azure per-database read sees it: the inventory rows (none, or one), then the grant probe.</summary>
    private static DataTableReader AzureBatch(bool oneRow, int? hasViewDefinition)
    {
        var set = new DataSet();
        var rows = set.Tables.Add("rows");
        rows.Columns.Add("schema_name", typeof(string));
        rows.Columns.Add("object_name", typeof(string));
        rows.Columns.Add("object_id", typeof(int));
        rows.Columns.Add("type_desc", typeof(string));
        rows.Columns.Add("create_date", typeof(DateTime));
        rows.Columns.Add("modify_date", typeof(DateTime));
        rows.Columns.Add("is_natively_compiled", typeof(bool));
        if (oneRow)
        {
            rows.Rows.Add("dbo", "usp_a", 7, "SQL_STORED_PROCEDURE", DateTime.UtcNow, DateTime.UtcNow, false);
        }

        var probe = set.Tables.Add("probe");
        probe.Columns.Add("has_view_definition", typeof(int));
        probe.Columns.Add("database_user", typeof(string));
        probe.Columns.Add("database_name", typeof(string));
        probe.Columns.Add("login_name", typeof(string));
        probe.Rows.Add(hasViewDefinition is null ? DBNull.Value : hasViewDefinition.Value, "monitor_user", "Sales", "monitor_login");
        return set.CreateDataReader();
    }

    [Fact]
    public async Task AnAzureDatabaseWithoutViewDefinition_IsAFailedDatabaseNamingTheGrant_NotAnEmptyOne()
    {
        using var reader = AzureBatch(oneRow: false, hasViewDefinition: 0);

        var ex = await Assert.ThrowsAsync<AzureDatabaseGrantMissingException>(
            async () => await ObjectInventoryCollector.Instance.ReadAsync(reader, AzureContext(), CancellationToken.None));

        Assert.Equal("Sales", ex.DatabaseName);
        Assert.Contains("GRANT VIEW DEFINITION TO [monitor_user];", ex.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(null)]
    public async Task AnAzureDatabaseWithTheGrant_ThatHasNoModules_IsStillATrueEmpty(int? hasViewDefinition)
    {
        using var reader = AzureBatch(oneRow: false, hasViewDefinition);

        var rows = await ObjectInventoryCollector.Instance.ReadAsync(reader, AzureContext(), CancellationToken.None);

        Assert.Empty(rows);
    }

    [Fact]
    public async Task ADatabaseThatReturnedRows_IsLeftAlone_EvenWhenTheProbeSaysNoGrant()
    {
        using var reader = AzureBatch(oneRow: true, hasViewDefinition: 0);

        var rows = await ObjectInventoryCollector.Instance.ReadAsync(reader, AzureContext(), CancellationToken.None);

        var row = Assert.Single(rows);
        Assert.Equal("usp_a", row.ObjectName);
        Assert.Equal("Sales", row.DatabaseName);
    }
}
