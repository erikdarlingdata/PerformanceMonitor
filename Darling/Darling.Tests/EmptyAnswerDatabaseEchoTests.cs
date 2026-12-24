/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text.Json;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Common;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #5244 PR4 review L2 and L3: the empty answers of the tools that take <c>database_name</c> echo it the way their answers
/// with rows do (the name for one database, "the chosen databases" for two or more, null for all), and a long-query answer
/// that a filter emptied no longer sends the reader to the opt-in switch. The behaviour of the shared helper is run here, and
/// Lite's twin tests run the tools' empty paths.
/// </summary>
public sealed class EmptyAnswerDatabaseEchoTests
{
    [Theory]
    [InlineData(null)]
    [InlineData("DbA")]
    [InlineData("the chosen databases")]
    public void StatusForDatabase_WritesTheEchoBesideStatusAndMessage_NullIncluded(string? echo)
    {
        var root = JsonDocument.Parse(McpHelpers.StatusForDatabase("empty", "nothing here", echo)).RootElement;

        Assert.Equal("empty", root.GetProperty("status").GetString());
        Assert.Equal("nothing here", root.GetProperty("message").GetString());
        Assert.Equal(echo, root.GetProperty("database_name").ValueKind == JsonValueKind.Null ? null : root.GetProperty("database_name").GetString());
        Assert.False(root.TryGetProperty("hints", out _), "no hints argument, no hints key");
    }

    [Fact]
    public void StatusForDatabase_KeepsTheHints_AfterTheEcho()
    {
        var json = McpHelpers.StatusForDatabase("empty", "m", "DbA", new { effective_start = "2026-01-01" });

        Assert.Contains("\"database_name\":\"DbA\",\"hints\":{", json, StringComparison.Ordinal);
    }
}
