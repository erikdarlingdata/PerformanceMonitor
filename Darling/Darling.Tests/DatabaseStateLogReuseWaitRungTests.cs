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
/// the rung's name, and the generated table and COPY command column order. The read itself runs in
/// <c>DatabaseStateExpectationsMcpLiveTests</c> (#10375).
/// </summary>
public sealed class DatabaseStateLogReuseWaitRungTests
{
    [Fact]
    public void MigrationRung_IsRegisteredAtV333()
    {
        var rung = PgMigrations.Scripts.Single(m => m.Version == DatabaseStateLogReuseWait.Version);
        Assert.Equal("database-state-log-reuse-wait", rung.Name);
    }

    [Fact]
    public void SchemaGeneratorAndCopyCommand_PlaceLogReuseWaitDescLast()
    {
        var ddl = PgSchemaGenerator.CreateTable(DatabaseStateCollector.Instance);
        Assert.EndsWith(",\n    log_reuse_wait_desc text\n);", ddl, StringComparison.Ordinal);

        var copy = PgCollectorRowWriter.CopyCommandFor(DatabaseStateCollector.Instance);
        Assert.EndsWith(", log_reuse_wait_desc) FROM STDIN (FORMAT BINARY)", copy, StringComparison.Ordinal);
    }
}
