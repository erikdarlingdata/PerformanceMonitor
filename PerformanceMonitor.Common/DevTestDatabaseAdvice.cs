/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;

namespace PerformanceMonitor.Common;

/// <summary>The words of the dev/test database recommendation, one text for Lite, the Viewer, the web and MCP (#13799).</summary>
public static class DevTestDatabaseAdvice
{
    /// <summary>Developer, Evaluation and Express editions carry no license fee to save, so they get no row. An unknown edition does.</summary>
    public static bool Applies(string? edition) =>
        edition is null
        || !(edition.Contains("Developer", StringComparison.OrdinalIgnoreCase)
             || edition.Contains("Evaluation", StringComparison.OrdinalIgnoreCase)
             || edition.Contains("Express", StringComparison.OrdinalIgnoreCase));

    public static string Finding(int count) =>
        count == 1 ? "1 database has a dev or test name" : $"{CountText.Plural(count, "database")} have dev or test names";

    public static string Detail(IReadOnlyList<string> databaseNames) =>
        $"Database names that look like dev or test: {string.Join(", ", databaseNames.Take(10))}" +
        (databaseNames.Count > 10 ? $" and {databaseNames.Count - 10} more" : "") +
        ". If these databases are for development or testing, consider moving them to a lower-cost tier or a separate server.";
}
