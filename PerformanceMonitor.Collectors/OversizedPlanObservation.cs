/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Collectors;

/// <summary>
/// One collected row whose cached-plan XML measured over <see cref="QueryPlanXmlCaptureLimits.MaxCapturedPlanXmlBytes"/>,
/// carrying what a later out-of-band fetch needs to ask the monitored server for that plan again (#3392).
///
/// <para>These are cache coordinates, not a content key: a capped row ships NULL XML, so it has no plan-dimension row.
/// <c>sys.dm_exec_text_query_plan(plan_handle, statement_start_offset, statement_end_offset)</c> is the call whose result
/// was measured, so re-issuing it with these values returns the same document. The offsets are whatever the definition's own
/// plan fetch passes: statement offsets for <c>query_stats</c>, module-grain literals for <c>procedure_stats</c>.</para>
///
/// <para>Both handles are required. Without <see cref="PlanHandle"/> there is nothing to fetch, and without
/// <see cref="SqlHandle"/> there is no row identity to dedupe sightings on, so a partial observation would hold a backlog
/// slot forever.</para>
/// </summary>
/// <param name="PlanHandle">The plan cache handle, in the <c>0x</c>-prefixed form the collector stores.</param>
/// <param name="SqlHandle">The batch text handle, same form. Part of the row identity, not of the fetch.</param>
/// <param name="StatementStartOffset">First argument the definition's plan fetch passes after the handle.</param>
/// <param name="StatementEndOffset">Second argument the definition's plan fetch passes after the handle.</param>
/// <param name="DatabaseName">The database the row was attributed to, for reading the backlog; may be null.</param>
/// <param name="QueryHash">
/// The hash-grained identity this collector's stored-plan readers key on, or null for a collector whose readers key on the
/// handles. <c>query_stats</c> supplies it and <c>procedure_stats</c> does not: <c>get_plan_xml</c> and
/// <c>analyze_query_plan</c> take a <c>query_hash</c>, while <c>analyze_procedure_plan</c> takes the <c>sql_handle</c> this
/// record already carries.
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
