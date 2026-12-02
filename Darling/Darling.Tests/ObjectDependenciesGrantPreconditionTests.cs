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
/// #10202 for object_dependencies. <c>sys.sql_expression_dependencies</c> needs VIEW DEFINITION in the database AND SELECT on the view, which only
/// db_owner has by default. Without SELECT the read's gate shipped nothing, and without VIEW DEFINITION the catalog joins return no rows and no error,
/// so both read as "this database has no dependencies". On Azure SQL Database each is now a failed database whose sentence names the grant. No
/// database: the batch's two result sets (the probe first, then the rows) are faked.
/// </summary>
public sealed class ObjectDependenciesGrantPreconditionTests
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

    private static DataTableReader AzureBatch(bool oneRow, int hasViewDefinition, int hasSelect)
    {
        var set = new DataSet();
        var probe = set.Tables.Add("probe");
        probe.Columns.Add("has_view_definition", typeof(int));
        probe.Columns.Add("database_user", typeof(string));
        probe.Columns.Add("database_name", typeof(string));
        probe.Columns.Add("login_name", typeof(string));
        probe.Columns.Add("has_select", typeof(int));
        probe.Rows.Add(hasViewDefinition, "monitor_user", "Sales", "monitor_login", hasSelect);

        var rows = set.Tables.Add("rows");
        rows.Columns.Add("referencing_schema", typeof(string));
        rows.Columns.Add("referencing_name", typeof(string));
        rows.Columns.Add("referencing_type", typeof(string));
        rows.Columns.Add("referenced_server", typeof(string));
        rows.Columns.Add("referenced_database", typeof(string));
        rows.Columns.Add("referenced_schema", typeof(string));
        rows.Columns.Add("referenced_name", typeof(string));
        rows.Columns.Add("is_bound", typeof(bool));
        rows.Columns.Add("is_caller_dependent", typeof(bool));
        rows.Columns.Add("is_ambiguous", typeof(bool));
        if (oneRow)
        {
            rows.Rows.Add("dbo", "vSales", "V", DBNull.Value, DBNull.Value, "dbo", "Orders", true, false, false);
        }

        return set.CreateDataReader();
    }

    [Fact]
    public async Task WithSelectButNoViewDefinition_TheCatalogIsHidden_AndTheDatabaseFailsNamingTheGrant()
    {
        using var reader = AzureBatch(oneRow: false, hasViewDefinition: 0, hasSelect: 1);

        var ex = await Assert.ThrowsAsync<AzureDatabaseGrantMissingException>(
            async () => await ObjectDependenciesCollector.Instance.ReadAsync(reader, Context(azure: true), CancellationToken.None));

        Assert.Equal("Sales", ex.DatabaseName);
        Assert.Contains("GRANT VIEW DEFINITION TO [monitor_user];", ex.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("GRANT SELECT ON sys.sql_expression_dependencies", ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task WithViewDefinitionButNoSelect_TheGateShippedNothing_AndTheDatabaseFailsNamingTheGrant()
    {
        using var reader = AzureBatch(oneRow: false, hasViewDefinition: 1, hasSelect: 0);

        var ex = await Assert.ThrowsAsync<AzureDatabaseGrantMissingException>(
            async () => await ObjectDependenciesCollector.Instance.ReadAsync(reader, Context(azure: true), CancellationToken.None));

        Assert.Contains("GRANT SELECT ON sys.sql_expression_dependencies TO [monitor_user];", ex.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("GRANT VIEW DEFINITION", ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task WithNeither_TheSentenceNamesBothGrants()
    {
        using var reader = AzureBatch(oneRow: false, hasViewDefinition: 0, hasSelect: 0);

        var ex = await Assert.ThrowsAsync<AzureDatabaseGrantMissingException>(
            async () => await ObjectDependenciesCollector.Instance.ReadAsync(reader, Context(azure: true), CancellationToken.None));

        Assert.Contains("GRANT VIEW DEFINITION TO [monitor_user];", ex.Message, StringComparison.Ordinal);
        Assert.Contains("GRANT SELECT ON sys.sql_expression_dependencies TO [monitor_user];", ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task WithBothGrants_ADatabaseWithNoDependencies_IsStillATrueEmpty()
    {
        using var reader = AzureBatch(oneRow: false, hasViewDefinition: 1, hasSelect: 1);

        var rows = await ObjectDependenciesCollector.Instance.ReadAsync(reader, Context(azure: true), CancellationToken.None);

        Assert.Empty(rows);
    }

    [Fact]
    public async Task ADatabaseThatReturnedRows_IsLeftAlone_EvenWhenTheProbeSaysAGrantIsMissing()
    {
        using var reader = AzureBatch(oneRow: true, hasViewDefinition: 0, hasSelect: 0);

        var rows = await ObjectDependenciesCollector.Instance.ReadAsync(reader, Context(azure: true), CancellationToken.None);

        var row = Assert.Single(rows);
        Assert.Equal("vSales", row.ReferencingName);
        Assert.Equal("Sales", row.DatabaseName);
    }
}
