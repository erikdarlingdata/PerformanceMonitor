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
using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Targets;

namespace Darling.Tests;

/// <summary>
/// An Azure SQL Database server for the runner: it builds real SQL Server connection strings, records each one it opens, and
/// answers every command in a database with that database's rows, then with its later result sets when the test gives any.
/// </summary>
internal sealed class FakeAzureTargetProvider(
    Func<string, bool> opens, Func<string, DataTable> rows, Func<string, DataTable[]>? laterResults = null) : ITargetProvider
{
    public List<SqlConnectionStringBuilder> Opened { get; } = new();

    public CollectorTargetEngine Engine => CollectorTargetEngine.SqlServer;

    public DbConnection CreateConnection(string connectionString) => new FakeConnection(this, connectionString);

    public DbCommand CreateCommand(CollectorQuery query, DbConnection connection, int commandTimeoutSeconds)
    {
        var database = new SqlConnectionStringBuilder(connection.ConnectionString).InitialCatalog;
        return new FakeCommand([rows(database), .. laterResults?.Invoke(database) ?? []]);
    }

    public CollectorTargetFault Classify(Exception exception, bool yieldsOnLockTimeout) => CollectorTargetFault.Unclassified;

    public string WithDatabase(string connectionString, string databaseName) =>
        SqlServerTargetProvider.Instance.WithDatabase(connectionString, databaseName);

    public string WithoutOpenRetry(string connectionString) =>
        SqlServerTargetProvider.Instance.WithoutOpenRetry(connectionString);

    public (string ConnectionString, CollectorQuery Query) BuildDatabaseListPlan(
        string connectionString, IReadOnlyList<string>? excludedDatabases, IReadOnlyList<string>? databaseScope) =>
        throw new NotSupportedException();

    private void Open(string connectionString)
    {
        var opened = new SqlConnectionStringBuilder(connectionString);
        Opened.Add(opened);
        if (!opens(opened.InitialCatalog))
        {
            throw new InvalidOperationException("the login may not open " + opened.InitialCatalog);
        }
    }

    private sealed class FakeConnection(FakeAzureTargetProvider owner, string connectionString) : DbConnection
    {
        private string _connectionString = connectionString;

        [AllowNull]
        public override string ConnectionString { get => _connectionString; set => _connectionString = value ?? string.Empty; }
        public override string Database => string.Empty;
        public override string DataSource => string.Empty;
        public override string ServerVersion => string.Empty;
        public override ConnectionState State => ConnectionState.Open;
        public override void ChangeDatabase(string databaseName) { }
        public override void Close() { }
        public override void Open() => owner.Open(_connectionString);
        public override Task OpenAsync(CancellationToken cancellationToken)
        {
            Open();
            return Task.CompletedTask;
        }

        protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel) => throw new NotSupportedException();
        protected override DbCommand CreateDbCommand() => throw new NotSupportedException();
    }

    private sealed class FakeCommand(DataTable[] results) : DbCommand
    {
        [AllowNull]
        public override string CommandText { get; set; } = string.Empty;
        public override int CommandTimeout { get; set; }
        public override CommandType CommandType { get; set; }
        public override bool DesignTimeVisible { get; set; }
        public override UpdateRowSource UpdatedRowSource { get; set; }
        protected override DbConnection? DbConnection { get; set; }
        protected override DbParameterCollection DbParameterCollection => throw new NotSupportedException();
        protected override DbTransaction? DbTransaction { get; set; }
        public override void Cancel() { }
        public override int ExecuteNonQuery() => throw new NotSupportedException();
        public override object? ExecuteScalar() => throw new NotSupportedException();
        public override void Prepare() { }
        protected override DbParameter CreateDbParameter() => throw new NotSupportedException();
        protected override DbDataReader ExecuteDbDataReader(CommandBehavior behavior) => new DataTableReader(results);
    }
}
