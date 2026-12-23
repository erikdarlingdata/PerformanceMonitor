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

