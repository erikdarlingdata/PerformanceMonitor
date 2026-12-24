/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Text;
using System.Text.RegularExpressions;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// The text Lite searches to classify DuckDB open failures, read by the startup storage check and Import Data's classifier
/// (#7824). Built from messages only (outer, inner and aggregate exceptions), since <c>ToString()</c> adds stack text.
/// Double-quoted spans are blanked: DuckDB quotes the database file path, and a folder named after a phrase would decide
/// the class. Lower-cased.
/// </summary>
internal static class DuckDbFailureText
{
    private static readonly Regex QuotedSpan = new("\"[^\"]*\"", RegexOptions.Compiled | RegexOptions.CultureInvariant);

    public static string Of(Exception ex)
    {
        var text = new StringBuilder();
        var pending = new Stack<Exception>();
        pending.Push(ex);
        while (pending.Count > 0)
        {
            var current = pending.Pop();
            text.Append(current.Message).Append('\n');
            if (current is AggregateException aggregate)
            {
                foreach (var inner in aggregate.InnerExceptions)
                {
                    pending.Push(inner);
                }
            }
            else if (current.InnerException != null)
            {
                pending.Push(current.InnerException);
            }
        }

        return QuotedSpan.Replace(text.ToString(), "\"\"").ToLowerInvariant();
    }
}
