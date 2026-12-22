/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Common;

/// <summary>
/// A name Query Store statements used as a table source over the window (#8784 part 2), with their executions. An empty
/// <paramref name="SchemaName"/> binds through the caller's default schema, so it matches the name under any schema.
/// </summary>
/// <param name="SchemaName">The schema as written, or empty when the statement gave none.</param>
/// <param name="ObjectName">The object name as written.</param>
/// <param name="Executions">Summed over the window. A statement that names it twice counts once.</param>
/// <param name="LastExecutionUtc">The newest execution of any such statement.</param>
/// <param name="TextMatched">A statement failed to parse and was word-searched, which can also match inside a comment or string.</param>
/// <param name="IsFunction">Named as a table-valued function (<c>FROM dbo.f(1)</c>), not a table or view.</param>
public sealed record ObjectReferenceTotals(
    string SchemaName, string ObjectName, long Executions, DateTime? LastExecutionUtc, bool TextMatched = false, bool IsFunction = false);

/// <summary>What the stored Query Store statement text says about the names it references over the window (#8784 part 2).</summary>
/// <param name="CoveredFromUtc">The oldest day of statement text for this database in the window, or null with none.</param>
/// <param name="CoveredToUtc">The end of the newest such day.</param>
/// <param name="DaysWithData">Window days holding statement text, or null where the read cannot say.</param>
/// <param name="Source">Where the references came from, a sentence the reply carries.</param>
/// <param name="References">One row per referenced name.</param>
/// <param name="Statements">Statements looked at (Darling summarises each day alone, so one on two days counts twice).</param>
/// <param name="StatementsWithoutText">Those with no stored text, so not looked at.</param>
/// <param name="StatementsUnparsed">Those that did not parse: searched as text for views where an object list is kept, else not looked
/// into.</param>
public sealed record ObjectReferenceWindow(
    DateTime? CoveredFromUtc,
    DateTime? CoveredToUtc,
    int? DaysWithData,
    string Source,
    IReadOnlyList<ObjectReferenceTotals> References,
    long Statements = 0,
    long StatementsWithoutText = 0,
    long StatementsUnparsed = 0);

/// <summary>
/// One edge of the database's dependency list (<c>sys.sql_expression_dependencies</c>, #8784 part 2), already filtered of rows
/// that never reference a user object (see <c>ObjectDependencyFilter</c>): a module, view or trigger that names another object.
/// </summary>
public sealed record ObjectDependency(
    string ReferencingSchema,
    string ReferencingName,
    string ReferencingType,
    string ReferencedSchema,
    string ReferencedName,
    bool IsBound,
    string? ReferencingDatabase = null);

/// <summary>The stored dependency list of one database, as of its newest capture (#8784 part 2).</summary>
/// <param name="CapturedAtUtc">When the list was captured.</param>
/// <param name="Dependencies">The edges.</param>
public sealed record ObjectDependencyList(DateTime CapturedAtUtc, IReadOnlyList<ObjectDependency> Dependencies);
