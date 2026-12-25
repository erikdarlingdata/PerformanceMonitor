/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>The desktop viewer's per-server Google resource name (#13213): the dialog turns its box into the value to store, or a refusal.</summary>
public sealed class ViewerGoogleResourceNameFieldsTests
{
    private const string CloudSql = "projects/test-project/instances/pg1";
    private const string AlloyDb = "projects/test-project/locations/us-central1/clusters/c1/instances/pg1";

    [Theory]
    [InlineData("  ", true, null, null)]
    [InlineData("", false, null, null)]
    [InlineData("  " + CloudSql + " ", true, CloudSql, null)]
    [InlineData(AlloyDb, true, AlloyDb, null)]
    [InlineData("not-a-name", true, null, GoogleResourceSettings.InvalidResourceNameMessage)]
    [InlineData(CloudSql, false, CloudSql, null)]
    [InlineData(AlloyDb, false, null, GoogleResourceSettings.AlloyDbNeedsPostgresMessage)]
    public void Resolve_GivesTheNameToStore_OrTheSharedRefusal(string text, bool isPostgres, string? name, string? error) =>
        Assert.Equal((name, error), AddServerDialog.ResolveGoogleResourceName(text, isPostgres));
}
