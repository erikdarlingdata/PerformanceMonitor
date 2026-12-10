/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Analysis.PerfCast;

/// <summary>
/// #10535: what one stored plan says about its query's memory grant. <paramref name="SerialRequiredKb"/> and
/// <paramref name="SerialDesiredKb"/> are the statement's serial grant figures (the only grant figures an estimated plan holds).
/// <paramref name="ConsumerInputGrows"/> is true when a sort or hash (not a TopN Sort) in it reads a base object access of 1,000 or more
/// estimated rows. <paramref name="EstimatedAvailableKb"/> is the grant the optimizer assumed one query could get, null when the plan has
/// none. <paramref name="Actual"/> is true for an actual plan (a statement with MaxUsedMemory). <paramref name="MemoryOperators"/> are the
/// physical operators of its sorts and hashes, at most 3.
/// </summary>
public sealed record PlanRiskPlanFacts(
    long SerialRequiredKb, long SerialDesiredKb, bool ConsumerInputGrows, long? EstimatedAvailableKb, bool Actual,
    IReadOnlyList<string> MemoryOperators);

/// <summary>
/// One of the server's top queries by CPU (#10535). <paramref name="Plan"/> is null when no stored plan was read for it, and
/// <paramref name="PlanTooLarge"/> then says the store did not keep it for its size (or it passed the section's parse cap).
/// <paramref name="SpillExecutions"/>, <paramref name="LastSpillUtc"/> and <paramref name="Spills"/> are its spilling query_stats rows in
/// the spill reach: the executions of the intervals that spilled (not the executions that spilled), the newest such row, and the sum of
/// their delta_spills, which counts 8 KB pages spilled (query_stats total_spills), not spill events (#11084). They are null when the spills were not read (#11039), and the query is then judged on its grant alone.
/// <paramref name="DatabaseName"/> is the database with the most of the hash's CPU, whose plan <paramref name="Plan"/> is, and
/// <paramref name="OtherDatabases"/> counts the hash's other named databases with CPU in the lookback, which its CPU is summed across (#11115). A row with no database name is not counted (#11116), and the spills are not part of that sum.
/// <paramref name="UnnamedCpu"/> says rows with no database name held CPU above 0 for the hash in the lookback: their CPU is in
/// <paramref name="CpuMs"/>, and the sentence says so (#11150).
/// </summary>
public sealed record PlanRiskCandidate(
    string QueryHash, string? DatabaseName, double CpuMs, int Rank, PlanRiskPlanFacts? Plan, bool PlanTooLarge,
    long? SpillExecutions, DateTime? LastSpillUtc, long? Spills = 0, int OtherDatabases = 0, bool UnnamedCpu = false);

/// <summary>
/// The engine's input (#10535): the candidates, and <paramref name="StoreLineKb"/>, the per-query grant cap read from the store (null when
/// no resource semaphore row was read, so each plan's own EstimatedAvailableMemoryGrant is its line). <paramref name="LargestGrantGivenKb"/>
/// is the highest grant among the candidates' newest samples, context only, and never decides a listing. <paramref name="StoreLineSnapshotUtc"/>
/// is the collection time of the resource semaphore snapshot <paramref name="StoreLineKb"/> was read from. <paramref name="StoreSnapshotRead"/>
/// says a snapshot was read in the window, so a null <paramref name="StoreLineKb"/> means that snapshot had no default pool regular
/// semaphore row with a target above 0 rather than no snapshot at all (#10978). <paramref name="SpillsRead"/> is false when the spills read
/// did not finish within its own <paramref name="SpillsReadSeconds"/> (#11039): no query is judged on its spills, and no sentence says
/// one has none. <paramref name="SpillsOutOfReach"/> says the spills were not read because the spill floor is at or after the window end,
/// so no spill row is in reach (#11082), not because the read passed its deadline.
/// <paramref name="GrantCapPercent"/> is the default workload group's own request_max_memory_grant_percent as the store read it
/// (#11042), the share of the semaphore target <paramref name="StoreLineKb"/> was drawn at: null when the store holds none (an older row,
/// the collector not yet run) or one outside what the setting allows, and the line is then the Resource Governor default of 25%.
/// <paramref name="GrantCapSnapshotUtc"/> is the collection time of the stored row the cap was read from.
/// <paramref name="GrantCapZeroSnapshotUtc"/> is set when the newest stored cap is exactly 0 (SQL Server 2019 and later allow it): the group
/// then runs each query at the memory it requires, so no plan is judged against any line, the store's or its own, whatever
/// <paramref name="StoreLineKb"/> says. Spills are still judged. Its value is the collection time of that stored row.
/// </summary>
public sealed record PlanRiskRequest(
    IReadOnlyList<PlanRiskCandidate> Candidates, long? StoreLineKb, long? LargestGrantGivenKb = null, string? SpillReachNote = null,
    DateTime? StoreLineSnapshotUtc = null, bool StoreSnapshotRead = false, bool SpillsRead = true, int SpillsReadSeconds = 0,
    double? GrantCapPercent = null, DateTime? GrantCapSnapshotUtc = null, DateTime? GrantCapZeroSnapshotUtc = null,
    bool SpillsOutOfReach = false);

/// <summary>One listed query (#10535). The grant fields are null on a spills_today entry, the spill fields null on a grant entry.
/// <paramref name="SpillExecutions"/> counts the executions of the intervals that spilled and <paramref name="Spills"/> their 8 KB pages spilled, not spill events (#11084).
/// <paramref name="LineSnapshotUtc"/> is the resource semaphore snapshot's collection time when the line is the store's, else null.
/// <paramref name="OtherDatabases"/> is the candidate's (#11115): above 0, the sentence says its CPU is summed across them.</summary>
public sealed record PlanRiskEntry(
    string QueryHash, string? DatabaseName, double CpuMs, int Rank, string Signal, string State, decimal CrossingMultiplier,
    string LineKind, long? LineKb, string? LineSource, long? TodayKb, long? ProjectedKb, long? SpillExecutions, DateTime? LastSpillUtc,
    string PlanKind, IReadOnlyList<string> MemoryOperators, string Sentence, long? Spills = null, DateTime? LineSnapshotUtc = null,
    int OtherDatabases = 0);

/// <summary>A signal the section does not judge, and why.</summary>
public sealed record PlanRiskLeftOut(string Signal, string Reason);

/// <summary>One stated assumption of the section.</summary>
public sealed record PlanRiskAssumption(string Key, string Sentence);

/// <summary>The engine's answer (#10535). <paramref name="QueriesLeftOff"/> counts flagged queries past the display cap.
/// <paramref name="PlansParsed"/> counts the parsed plans with a line to judge against, a fixed grant included though its grant is never
/// compared with the line, and <paramref name="PlansWithoutLine"/> the parsed plans with no
/// line to judge against (no resource semaphore snapshot and no EstimatedAvailableMemoryGrant), which are not judged.
/// <paramref name="SpillsRead"/> is false when the spills were not read (#11039), so no query is listed for its spills.</summary>
public sealed record PlanRiskResult(
    string State, string Sentence, int QueriesChecked, int PlansParsed, int PlansMissing, int PlansTooLarge,
    IReadOnlyList<PlanRiskEntry> Queries, int QueriesLeftOff, IReadOnlyList<PlanRiskLeftOut> LeftOut,
    IReadOnlyList<PlanRiskAssumption> Assumptions, long? LargestGrantGivenKb, string? SpillReachNote, int PlansWithoutLine = 0,
    bool SpillsRead = true);
