/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// #12809: one catalog object as a pass read it or as the store holds it. <see cref="Definition"/> is null when only the hash was read.
/// <see cref="Schema"/> is empty for a role or a database.
/// </summary>
public sealed record PgSchemaObject(
    string Kind, long Oid, string Schema, string Name, long? ParentOid, string? ParentName, string Hash, string? Definition);

/// <summary>#12809: one row of the change log, without the pass's own columns.</summary>
public sealed record PgSchemaChange(
    string DatabaseName, string Kind, long Oid, string Schema, string Name, string? ParentName, string ChangeKind, string? PreviousName, string? Detail);

/// <summary>#12809: the key of a stored object within one database.</summary>
public readonly record struct PgSchemaObjectKey(string Kind, long Oid);

/// <summary>#12809: what one database's pass writes: the change rows, the stored objects to insert or replace, and the ones to delete.</summary>
public sealed record PgSchemaDiffResult(
    IReadOnlyList<PgSchemaChange> Changes, IReadOnlyList<PgSchemaObject> Upserts, IReadOnlyList<PgSchemaObjectKey> Deletes);

/// <summary>#12809: the catalog reads. Each statement returns the fields of <see cref="PgSchemaObject"/> in order.</summary>
public static class PgSchemaCatalogSql
{
    /// <summary>Every object of the connected database with its hash and a NULL definition.</summary>
    public static string DatabaseHashes(int majorVersion) => throw new NotImplementedException();

    /// <summary>The objects of one kind whose oid is in <c>$1</c> (<c>bigint[]</c>), with hash and definition.</summary>
    public static string DatabaseDefinitions(int majorVersion, string kind) => throw new NotImplementedException();

    /// <summary>Every role and database of the server with its hash and a NULL definition.</summary>
    public static string ServerHashes(int majorVersion) => throw new NotImplementedException();

    /// <summary>The roles or databases whose oid is in <c>$1</c> (<c>bigint[]</c>), with hash and definition.</summary>
    public static string ServerDefinitions(int majorVersion, string kind) => throw new NotImplementedException();
}
