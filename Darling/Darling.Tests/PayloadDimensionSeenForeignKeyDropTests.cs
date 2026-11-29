/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// V326 (#10025), the text of the rung. <see cref="PayloadDimensionSeenForeignKeyDrop"/> writes the stamp tables and their
/// foreign keys as constants, so the viewer's probe can be one. These hold the constants to the names
/// <see cref="PayloadDimensionSeen"/> gives every payload dimension, so a new dimension, or a renamed key, fails here.
/// </summary>
public sealed class PayloadDimensionSeenForeignKeyDropTests
{
    [Fact]
    public void TheDrop_HasOneStatementForEveryPayloadDimension_NamingItsStampTableAndItsForeignKey()
    {
        var statements = PayloadDimensionSeenForeignKeyDrop.DropSql.Split('\n');

        Assert.Equal(PayloadDimensions.DimTables.Count, statements.Length);
        foreach (var dimTable in PayloadDimensions.DimTables)
        {
            Assert.Contains(
                $"ALTER TABLE IF EXISTS {PayloadDimensionSeen.TableName(dimTable)} DROP CONSTRAINT IF EXISTS {PayloadDimensionSeen.ForeignKeyName(dimTable)};",
                statements);
        }
    }

    [Fact]
    public void TheRung_IsTheLaddersV326_AndSetsItsShortLockTimeoutBeforeTheDrops()
    {
        var rung = PgMigrations.Scripts.Single(script => script.Version == PayloadDimensionSeenForeignKeyDrop.Version);

        Assert.Equal(326, PayloadDimensionSeenForeignKeyDrop.Version);
        Assert.Equal(PayloadDimensionSeenForeignKeyDrop.MigrationSql, rung.Sql);
        Assert.Equal(
            "SET LOCAL lock_timeout = '" + PayloadDimensionSeenForeignKeyDrop.LockTimeoutSeconds + "s';\n" + PayloadDimensionSeenForeignKeyDrop.DropSql,
            PayloadDimensionSeenForeignKeyDrop.MigrationSql);
        Assert.InRange(PayloadDimensionSeenForeignKeyDrop.LockTimeoutSeconds, 1, 10);
    }

    [Fact]
    public void TheCatalogReads_NameEveryPayloadDimensionsStampTableAndForeignKey()
    {
        foreach (var dimTable in PayloadDimensions.DimTables)
        {
            var table = "to_regclass('" + PayloadDimensionSeen.TableName(dimTable) + "')";
            var key = "conname = '" + PayloadDimensionSeen.ForeignKeyName(dimTable) + "'";

            Assert.Contains("conrelid = " + table + " AND " + key, PayloadDimensionSeenForeignKeyDrop.ForeignKeyPresentSql, StringComparison.Ordinal);
            Assert.Contains(table + " IS NOT NULL", PayloadDimensionSeenForeignKeyDrop.ProbeSentinelSql, StringComparison.Ordinal);
            Assert.Contains("conrelid = " + table + " AND " + key, PayloadDimensionSeenForeignKeyDrop.ProbeSentinelSql, StringComparison.Ordinal);
        }
    }
}
