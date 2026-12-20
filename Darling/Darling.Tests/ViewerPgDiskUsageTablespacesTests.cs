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
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>#12190: the Disk Usage grid shows the same tablespace lines as before the base-backup element existed. A stored array holding only that element is a failed or denied sizing.</summary>
public sealed class ViewerPgDiskUsageTablespacesTests
{
    private static readonly DateTime s_now = new(2026, 12, 1, 12, 0, 0, DateTimeKind.Utc);

    private static DarlingPgDiskUsageReader.PgDiskUsageRow Row(string? tablespaces, DateTime? measuredAt) =>
        new(s_now, "on", 10, 0, s_now.AddMinutes(-1), "000000010000000000000001", s_now.AddMinutes(-30), null, 0, true,
            100, 6, true, 0, 0, true, 5, 1, true, true, tablespaces, true, measuredAt);

    [Fact]
    public void ABaseBackupElementAlone_ShowsTheSameTablespacesLineAsNull_AndAListedElementIsSkipped()
    {
        const string element = "{\"base_backup\":{\"readable\":true,\"name\":\"0000000100000000000000F0.00000028.backup\",\"modified\":\"2026-12-01T11:00:00Z\"}}";

        var asNull = ViewerPostgresDisplay.DiskUsage(new[] { Row(null, null) }).Where(r => r.Item.StartsWith("Tablespace", StringComparison.Ordinal)).ToList();
        var elementOnly = ViewerPostgresDisplay.DiskUsage(new[] { Row("[" + element + "]", null) }).Where(r => r.Item.StartsWith("Tablespace", StringComparison.Ordinal)).ToList();

        var line = Assert.Single(asNull);
        Assert.Equal("Tablespaces", line.Item);
        var same = Assert.Single(elementOnly);
        Assert.Equal(line.Item, same.Item);
        Assert.Equal(line.Detail, same.Detail);

        var listed = ViewerPostgresDisplay.DiskUsage(new[] { Row("[{\"name\":\"pg_default\",\"bytes\":1000}," + element + "]", s_now.AddMinutes(-20)) })
            .Where(r => r.Item.StartsWith("Tablespace", StringComparison.Ordinal)).ToList();
        Assert.Equal("Tablespace pg_default", Assert.Single(listed).Item);
    }
}
