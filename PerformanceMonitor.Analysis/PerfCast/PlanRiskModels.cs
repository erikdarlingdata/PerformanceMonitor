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
/// #10535: what one stored plan says about its query's memory grant. The serial figures are the only grant figures an estimated plan
/// holds. <paramref name="ConsumerInputGrows"/> is true when a sort or hash (not a TopN Sort) reads a base object access of 1,000 or more
/// estimated rows. <paramref name="EstimatedAvailableKb"/> is the grant the optimizer assumed one query could get, null when the plan has
/// none. <paramref name="Actual"/> is true for an actual plan. <paramref name="MemoryOperators"/> are its sorts' and hashes' physical operators.
/// </summary>
public sealed record PlanRiskPlanFacts(
    long SerialRequiredKb, long SerialDesiredKb, bool ConsumerInputGrows, long? EstimatedAvailableKb, bool Actual,
    IReadOnlyList<string> MemoryOperators);

/// <summary>
/// One of the server's top queries by CPU (#10535). <paramref name="Plan"/> is null when no stored plan was read, and
/// <paramref name="PlanTooLarge"/> then says the store did not keep it for its size (or it passed the parse cap).
/// <paramref name="SpillExecutions"/>, <paramref name="LastSpillUtc"/> and <paramref name="Spills"/> come from the hash's spilling
/// query_stats rows in <paramref name="DatabaseName"/>: executions of the spilling intervals, the newest such row, and the sum of delta_spills, which counts 8 KB
/// pages, not spill events (#11084). Null when spills were not read (#11039). <paramref name="DatabaseName"/> is the database with
/// most of the hash's CPU, whose plan <paramref name="Plan"/> is. <paramref name="OtherDatabases"/> counts its other named
/// databases with CPU in the ranked range (#11115, unnamed rows are not counted, #11116). <paramref name="UnnamedCpu"/> says unnamed
/// rows held CPU for the hash, included in <paramref name="CpuMs"/> (#11150). <paramref name="SpilledInOtherDatabases"/> counts the
/// other databases the hash spilled in, rows with no name as one (#13485).
/// </summary>
public sealed record PlanRiskCandidate(
    string QueryHash, string? DatabaseName, double CpuMs, int Rank, PlanRiskPlanFacts? Plan, bool PlanTooLarge,
    long? SpillExecutions, DateTime? LastSpillUtc, long? Spills = 0, int OtherDatabases = 0, bool UnnamedCpu = false,
    int SpilledInOtherDatabases = 0);

/// <summary>
/// The engine's input (#10535): the candidates and <paramref name="StoreLineKb"/>, the per-query grant cap read from the store
/// (null when no resource semaphore row was read, so each plan's own EstimatedAvailableMemoryGrant is its line).
/// <paramref name="LargestGrantGivenKb"/> is context only and never decides a listing. <paramref name="StoreSnapshotRead"/> says a
/// snapshot was read in the window, so a null <paramref name="StoreLineKb"/> then means no default pool regular semaphore row had
/// a target above 0 (#10978). <paramref name="SpillsRead"/> is false when the spills read did not finish within
/// <paramref name="SpillsReadSeconds"/> (#11039): no query is judged on spills and no sentence says one has none.
/// <paramref name="SpillsOutOfReach"/> says the spill floor is at or after the window end (#11082).
/// <paramref name="SpillsKnownFromUtc"/> is the spill floor when the spills were read and it is later than the lookback start (#13875).
/// <paramref name="RankedFromUtc"/> is the start of the ranking when it is later than the lookback start (#14461).
/// <paramref name="GrantCapPercent"/> is the default workload group's request_max_memory_grant_percent (#11042), null when the
/// store holds none or one the setting does not allow, and the line is then the Resource Governor default of 25%.
/// <paramref name="GrantCapZeroSnapshotUtc"/> is set when the newest stored cap is exactly 0 (SQL Server 2019 and later): each
/// query runs at the memory it requires, so no plan is judged against any line. Spills are still judged.
/// The <c>*SnapshotUtc</c> values are the collection times of the stored rows read.
/// </summary>
public sealed record PlanRiskRequest(
    IReadOnlyList<PlanRiskCandidate> Candidates, long? StoreLineKb, long? LargestGrantGivenKb = null, string? SpillReachNote = null,
    DateTime? StoreLineSnapshotUtc = null, bool StoreSnapshotRead = false, bool SpillsRead = true, int SpillsReadSeconds = 0,
    double? GrantCapPercent = null, DateTime? GrantCapSnapshotUtc = null, DateTime? GrantCapZeroSnapshotUtc = null,
    bool SpillsOutOfReach = false, DateTime? SpillsKnownFromUtc = null, DateTime? RankedFromUtc = null);

/// <summary>One listed query (#10535). The grant fields are null on a spills_today entry, the spill fields null on a grant entry.
/// <paramref name="SpillExecutions"/> counts the executions of the intervals that spilled and <paramref name="Spills"/> their 8 KB pages, not spill events (#11084).
/// <paramref name="LineSnapshotUtc"/> is the snapshot's collection time when the line is the store's, else null. Above 0, <paramref name="OtherDatabases"/> (#11115) makes the sentence say its CPU is summed.</summary>
public sealed record PlanRiskEntry(
    string QueryHash, string? DatabaseName, double CpuMs, int Rank, string Signal, string State, decimal CrossingMultiplier,
    string LineKind, long? LineKb, string? LineSource, long? TodayKb, long? ProjectedKb, long? SpillExecutions, DateTime? LastSpillUtc,
    string PlanKind, IReadOnlyList<string> MemoryOperators, string Sentence, long? Spills = null, DateTime? LineSnapshotUtc = null,
    int OtherDatabases = 0);

/// <summary>A signal the section does not judge, and why.</summary>
public sealed record PlanRiskLeftOut(string Signal, string Reason);

/// <summary>One stated assumption of the section.</summary>
public sealed record PlanRiskAssumption(string Key, string Sentence);

/// <summary>The engine's answer (#10535). <paramref name="QueriesLeftOff"/> counts flagged queries past the display cap. <paramref name="PlansParsed"/> counts parsed plans with a line to judge
/// against (a fixed grant included, though never compared with the line), <paramref name="PlansWithoutLine"/> those with none, which are not judged.
/// <paramref name="SpillsRead"/> is false when the spills were not read (#11039), so no query is listed for its spills.
/// <paramref name="SpillsKnownFromUtc"/> is <see cref="PlanRiskRequest.SpillsKnownFromUtc"/>, for a page to say in its own words.</summary>
public sealed record PlanRiskResult(
    string State, string Sentence, int QueriesChecked, int PlansParsed, int PlansMissing, int PlansTooLarge,
    IReadOnlyList<PlanRiskEntry> Queries, int QueriesLeftOff, IReadOnlyList<PlanRiskLeftOut> LeftOut,
    IReadOnlyList<PlanRiskAssumption> Assumptions, long? LargestGrantGivenKb, string? SpillReachNote, int PlansWithoutLine = 0,
    bool SpillsRead = true, DateTime? SpillsKnownFromUtc = null);
