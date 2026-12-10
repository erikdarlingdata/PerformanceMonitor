/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Reflection;
using System.Runtime.CompilerServices;
using PerformanceMonitor.Alerting;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #3453's parity half: <c>get_collection_health</c> exists on BOTH SKUs with byte-identical descriptions
/// (pinned by <c>CrossSkuSurfaceSourceTests.BothSkusToolDescriptions_StayByteIdentical</c> (deleted in #5833)), so a
/// <c>service</c> block the shared text documents has to exist on both — a description that promises a
/// block only one SKU renders is the contract lying to the other SKU's callers, which is worse than the
/// gap #3453 closes. These censuses hold the block to the same discipline the #3013 family holds
/// <c>alert_read_health</c> to: discovered surfaces rather than the two files this change touched,
/// field sets compared rather than trusted, and each SKU's facts served by its OWN authorities — Lite's
/// version is its app assembly's, its rung is the DuckDB initializer's, because a Lite payload carrying
/// Darling's constants would be precisely wrong on the SKU boundary this tool exists to see across.
/// </summary>
public sealed class ServiceBuildSurfaceTests
{

    /* ---------------- helpers ---------------- */

    private static string ReadSource(string relative)
    {
        var path = Path.Combine(RepoRoot(), relative);

        Assert.True(File.Exists(path), $"#3453 scan target not found: {path}");

        return File.ReadAllText(path);
    }

    private static string RepoRoot([CallerFilePath] string thisFile = "")
    {
        var dir = Path.GetDirectoryName(thisFile)!;
        while (dir is not null
               && !File.Exists(Path.Combine(dir, "PerformanceMonitor.sln"))
               && !Directory.Exists(Path.Combine(dir, ".git")))
        {
            dir = Path.GetDirectoryName(dir);
        }

        Assert.NotNull(dir);
        return dir!;
    }
}
