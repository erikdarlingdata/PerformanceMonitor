/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Collectors;

/// <summary>
/// A collected row whose plan XML exceeded <see cref="QueryPlanXmlCaptureLimits.MaxCapturedPlanXmlBytes"/>, with what a later
/// fetch needs to ask the server for it again (#3392).
/// <para>Cache coordinates, not a content key (a capped row ships NULL XML): re-issuing
/// <c>sys.dm_exec_text_query_plan</c> with them returns the measured document.</para>
/// <para>Both handles are required: no <see cref="PlanHandle"/> leaves nothing to fetch, and no <see cref="SqlHandle"/>
/// leaves no identity to dedupe on, so a partial observation would hold a backlog slot forever.</para>
/// </summary>
/// <param name="PlanHandle">The plan cache handle, in the <c>0x</c>-prefixed form the collector stores.</param>
/// <param name="SqlHandle">The batch text handle, same form. Part of the row identity, not of the fetch.</param>
/// <param name="StatementStartOffset">First argument the definition's plan fetch passes after the handle.</param>
/// <param name="StatementEndOffset">Second argument the definition's plan fetch passes after the handle.</param>
/// <param name="DatabaseName">The database the row was attributed to, for reading the backlog; may be null.</param>
/// <param name="QueryHash">
/// The key of this collector's stored-plan readers, or null when they key on the handles (<c>procedure_stats</c>:
/// <c>analyze_procedure_plan</c> takes the <c>sql_handle</c>). <c>query_stats</c> supplies it for <c>get_plan_xml</c> and
/// <c>analyze_query_plan</c>.
/// </param>
/// <param name="ObservedBytes">The measured <c>DATALENGTH</c> of the plan XML that was not captured.</param>
public readonly record struct OversizedPlanObservation(
    string PlanHandle,
    string SqlHandle,
    int StatementStartOffset,
    int StatementEndOffset,
    string? DatabaseName,
    string? QueryHash,
    long ObservedBytes);
