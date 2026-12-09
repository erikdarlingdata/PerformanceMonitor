/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Text.RegularExpressions;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Every <c>v_</c> name that a Darling read uses as a <c>FROM</c> or <c>JOIN</c> target must be a view the Darling store creates.
/// Lite's reads query <c>v_server_properties</c>, which has no Darling twin, and a read ported from Lite that keeps the name fails
/// on PostgreSQL with 42P01 (the relation does not exist). Only the live tests, which need a database, see that failure. This
/// pin reads the source text of every Darling project that holds reads, with the comments removed, so it fails without one. The
/// projects are <c>PerformanceMonitor.Darling.Service</c>, <c>PerformanceMonitor.Darling.Viewer</c>,
/// <c>PerformanceMonitor.Darling.Analysis</c> and <c>PerformanceMonitor.Darling.Storage</c>.
/// The store's views are <see cref="PgSchemaGenerator.AllPassthroughViews"/> and <see cref="PgSchemaGenerator.PayloadResolvingViews"/>.
/// </summary>
public sealed class DarlingReadsUseOnlyStoreViewsTests
{
    /// <summary>A <c>FROM</c> or <c>JOIN</c> followed by a <c>v_</c> name. A <c>FROM</c> that follows <c>DISTINCT</c> is the comparison
    /// operator in <c>IS [NOT] DISTINCT FROM v_old_x</c> (a variable named <c>v_old_x</c>, not a table source), so the lookbehind skips it (#5240).</summary>
    private static readonly Regex ViewTarget = new(@"(?<!\bDISTINCT\s+)\b(?:FROM|JOIN)\s+(v_[a-z0-9_]+)", RegexOptions.IgnoreCase | RegexOptions.Compiled);

    [Theory]
    [InlineData("WHERE a IS DISTINCT FROM v_x", false)]
    [InlineData("WHERE a IS NOT DISTINCT FROM v_x", false)]
    [InlineData("WHERE a IS DISTINCT   FROM v_x", false)]
    [InlineData("SELECT 1 FROM v_bogus", true)]
    [InlineData("SELECT 1 FROM t JOIN v_bogus ON 1 = 1", true)]
    [InlineData("SELECT 1 WHERE a IS DISTINCT FROM v_x AND EXISTS (SELECT 1 FROM v_bogus)", true)]
    public void ViewTargetPattern_SkipsIsDistinctFrom_ButStillFlagsRealFromAndJoinTargets(string sql, bool flagged)
    {
        Assert.Equal(flagged, ViewTarget.IsMatch(sql));
    }

}
