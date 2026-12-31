/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Collectors;

/// <summary>Catalog filters for relations that an extension owns. A user cannot act on index advice for them (#13287).</summary>
internal static class PgExtensionMembers
{
    private const string NotOwnedStart =
        "AND   NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend AS dep WHERE dep.classid = 'pg_catalog.pg_class'::pg_catalog.regclass AND dep.objid = ";

    private const string NotOwnedEnd = ".oid AND dep.deptype = 'e')";

    /// <summary>For a query whose table is <c>pg_class AS t</c>.</summary>
    public const string TableTIsNotOwned = NotOwnedStart + "t" + NotOwnedEnd;

    /// <summary>For a query whose table is <c>pg_class AS c</c>.</summary>
    public const string TableCIsNotOwned = NotOwnedStart + "c" + NotOwnedEnd;
}
