/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>#13415: Query Store has physical I/O reads, log bytes and tempdb space from SQL Server 2017. The store holds 0 for them on a 2016
/// server, so a read that shows them gives NULL there. A server with no stored version keeps the stored figures.</summary>
public static class QueryStoreVersionFigures
{
    /// <summary>Goes before the figure's expression, in a statement whose $1 is the server_id. <see cref="End"/> closes it.</summary>
    public const string NullOn2016 = "CASE WHEN (SELECT sv.sql_major_version FROM servers AS sv WHERE sv.server_id = $1) = 13 THEN NULL ELSE ";

    public const string End = " END";
}
