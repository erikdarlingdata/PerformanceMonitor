/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10354: pins V333 (<c>collect.database_states.log_reuse_wait_desc</c>) — rung registration,
/// idempotent DDL, generated table and COPY command column order, and the database-state read SQL.
/// </summary>
public sealed class DatabaseStateLogReuseWaitRungTests
{
    [Fact]
    public void MigrationRung_IsRegisteredAtV333_WithIdempotentAddColumnSql()
    {
        var rung = PgMigrations.Scripts.Single(m => m.Version == DatabaseStateLogReuseWait.Version);
        Assert.Equal("database-state-log-reuse-wait", rung.Name);
        Assert.Contains("ALTER TABLE collect.database_states ADD COLUMN IF NOT EXISTS log_reuse_wait_desc text;", rung.Sql, StringComparison.Ordinal);
    }

    [Fact]
    public void SchemaGeneratorAndCopyCommand_PlaceLogReuseWaitDescLast()
    {
        var ddl = PgSchemaGenerator.CreateTable(DatabaseStateCollector.Instance);
        Assert.EndsWith(",\n    log_reuse_wait_desc text\n);", ddl, StringComparison.Ordinal);

        var copy = PgCollectorRowWriter.CopyCommandFor(DatabaseStateCollector.Instance);
        Assert.EndsWith(", log_reuse_wait_desc) FROM STDIN (FORMAT BINARY)", copy, StringComparison.Ordinal);
    }

    [Fact]
    public void DatabaseStateExpectedStore_ReadSql_SelectsLogReuseWaitDesc()
    {
        Assert.Contains("ds.log_reuse_wait_desc", DatabaseStateExpectedStore.ReadSql, StringComparison.Ordinal);
        Assert.Contains("l.log_reuse_wait_desc", DatabaseStateExpectedStore.ReadSql, StringComparison.Ordinal);
    }
}
