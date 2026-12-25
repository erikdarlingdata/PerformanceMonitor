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

/// <summary>The desktop viewer's Patroni addresses box (#12875).</summary>
public sealed class ViewerPatroniUrlsFieldsTests
{
    [Theory]
    [InlineData("  ", true, null, null)]
    [InlineData(" https://pg1:8008,https://pg2:8008 ", true, "https://pg1:8008, https://pg2:8008", null)]
    [InlineData("https://pg1:8008/x", true, null, PatroniUrlsSetting.InvalidMessage)]
    [InlineData("https://pg1:8008", false, null, PatroniUrlsSetting.NeedsPostgresMessage)]
    public void TheBox_BecomesTheValueToStore_OrTheSharedSentence(string text, bool isPostgres, string? urls, string? error)
    {
        Assert.Equal((urls, error), AddServerDialog.ResolvePatroniUrls(text, isPostgres));
    }
}
