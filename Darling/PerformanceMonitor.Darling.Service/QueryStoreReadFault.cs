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
using Microsoft.Data.SqlClient;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// #10800: what a failed query_store per-database read says about itself. The stage rides on the exception's
/// <see cref="Exception.Data"/>, as <see cref="CollectorFaultDatabase"/> carries the database, so the exception keeps its type
/// and every classifier upstream reads it as before.
/// </summary>
internal static class QueryStoreReadFault
{
    /// <summary>True when any error the server sent for the read is a divide by zero.</summary>
    internal static bool IsDivideByZero(Exception exception) =>
        exception is SqlException sql && Errors(sql).Any(static e => e.Number == QueryStoreCollector.DivideByZeroErrorNumber);

    /// <summary>Records the stage of <paramref name="query"/> the server's error line falls in. Best-effort, as the database stamp is.</summary>
    internal static void StampStage(Exception exception, CollectorQuery query)
    {
        if (exception is not SqlException sql || QueryStoreCollector.FailedStage(query.Text, Errors(sql)) is not string stage)
        {
            return;
        }

        try
        {
            exception.Data[QueryStoreCollector.FailedStageDataKey] = stage;
        }
        catch
        {
            /* A read-only Data bag costs the line its stage and nothing else. */
        }
    }

    /// <summary>The stage <see cref="StampStage"/> recorded, or null.</summary>
    internal static string? Stage(Exception exception)
    {
        try
        {
            return exception.Data[QueryStoreCollector.FailedStageDataKey] as string;
        }
        catch
        {
            return null;
        }
    }

    private static IEnumerable<(int Number, int LineNumber)> Errors(SqlException sql) =>
        sql.Errors.Cast<SqlError>().Select(static e => (e.Number, e.LineNumber));
}
