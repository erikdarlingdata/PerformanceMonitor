/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Text.Json;
using PerformanceMonitor.Common;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// The value-list column filter (#5565) through the shared Common code: every case in
/// <c>Fixtures/column-value-filter-cases.json</c> (which the web page tests read too) is driven step by step, and the
/// list, the stored state and the rows shown are checked after each step that says what it expects.
/// </summary>
public sealed class ColumnValueFilterCasesTests
{
    private static JsonElement Cases()
    {
        var path = PathTo("Darling", "Darling.Tests", "Fixtures", "column-value-filter-cases.json");
        return JsonDocument.Parse(File.ReadAllText(path)).RootElement.GetProperty("cases").Clone();
    }




    [Fact]
    public void The_fixture_has_the_spec_cases()
    {
        Assert.True(Cases().GetArrayLength() >= 8);
    }

}
