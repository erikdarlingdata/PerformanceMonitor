/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Analysis.PerfCast;

/// <summary>
/// #10535: the plan risk engine, judging each top CPU query on two signals. A memory grant scales with rows when serial desired less
/// required is at least <see cref="ScalingPartMinimumKb"/> and a sort or hash reads a base object that grows with data. Its projected
/// grant at multiplier m is required + (desired - required) x m, listed at the smallest m in 0.1x steps strictly over the per-query
/// cap. A query that spills today is listed at 1.0x. Figures are integer tenths, so boundaries are exact. Sentences name a risk, never a
/// plan.
/// </summary>
public static class PlanRiskEngine
{
    /// <summary>At least one query is listed.</summary>
    public const string StatePlanRisk = "plan_risk";

    /// <summary>Every checked query crosses its line at no multiplier in range and none spills in reach. Only with the spills read.</summary>
    public const string StateNothingFlagged = "nothing_flagged";

    /// <summary>#11072: no query's grant is listed and the spills were not read (the read passed its own deadline, or the spill floor is at
    /// or after the window end, #11082), so a query that spills today is not known to be absent. The sentence says the spills were not read.</summary>
    public const string StateSpillsNotRead = "spills_not_read";

    /// <summary>No stored plan for any candidate and no spill, or no candidate at all: nothing is judged.</summary>
    public const string StateUnavailable = "unavailable";

    public const string SignalGrant = "grant_scales_with_rows";
    public const string SignalSpills = "spills_today";

    public const string EntryCrossesWithGrowth = "crosses_with_growth";
    public const string EntryCappedToday = "capped_today";
    public const string EntrySpillsToday = "spills_today";

    public const string LinePerQueryGrantCap = "per_query_grant_cap";
    public const string LineItsOwnGrant = "its_own_grant";

    /// <summary>The store line's source: the default workload group's request_max_memory_grant_percent (25% unless the store holds the group's own
    /// setting, #11042) of the default pool's regular resource semaphore target.</summary>
    public const string LineSourceSemaphore = "resource_semaphore_target_memory";

    /// <summary>The fallback line's source: the plan's own EstimatedAvailableMemoryGrant.</summary>
    public const string LineSourcePlan = "plan_estimated_available_memory_grant";

    /// <summary>The Resource Governor default request_max_memory_grant_percent, the share the line takes when the store holds no cap for the default
    /// workload group (#11042).</summary>
    public const double DefaultGrantCapPercent = 25;

    /// <summary>
    /// <paramref name="percent"/> when it can be a default workload group's request_max_memory_grant_percent (#11042), else null: finite,
    /// above 0 and at most 100. The setting allows 0, but the default group runs a query at the memory it requires when that is over its
    /// cap, so a 0 cap is no line a grant is judged against. A stored 0 is handled apart
    /// (<see cref="PlanRiskRequest.GrantCapZeroSnapshotUtc"/>), never as the 25% fallback.
    /// </summary>
    public static double? ValidGrantCapPercent(double? percent) =>
        percent is { } p && double.IsFinite(p) && p > 0 && p <= 100 ? p : null;

    /// <summary>The smallest row-dependent grant part, in KB, that counts as scaling with rows.</summary>
    public const long ScalingPartMinimumKb = 1024;

    /// <summary>The range in tenths: 1.1x to 10.0x.</summary>
    public const int FromTenths = 11;
    public const int ToTenths = 100;

    /// <summary>The most queries listed. queries_left_off counts the rest.</summary>
    public const int QueriesShown = 5;

    /// <summary>Why a top query can have no stored plan (#11073), in words rather than the setting's key. The request carries no
    /// retention, so the sentence names the period and not its days.</summary>
    public const string NoPlanKeptSentence =
        "The store keeps a plan only for the plan content retention period after it was last seen, so an older plan may have been purged.";

    /// <summary>Every listed sentence ends with this clause.</summary>
    public const string NotAForecastClause = "A risk to tune for before growth, not a forecast of the plan SQL Server will choose.";

    /// <summary>The sentence a listed query whose hash ran in <paramref name="others"/> other databases carries just before
    /// <see cref="NotAForecastClause"/> (#11115). Its database is the one with the most of its CPU, and its plan is that database's.</summary>
    public static string OtherDatabasesSentence(int others) => string.Create(Inv,
        $"Its CPU is summed across this database and {others} other {(others == 1 ? "database" : "databases")}.");

    /// <summary>The sentence a listed query whose hash spilled in <paramref name="others"/> other databases carries (#13485). Its own
    /// spill figures leave those spills out, because its plan is not theirs.</summary>
    public static string SpilledElsewhereSentence(int others) => string.Create(Inv,
        $"It also spilled in {others} other {(others == 1 ? "database" : "databases")}, not counted here.");

    /// <summary>The sentence a listed query carries just before <see cref="NotAForecastClause"/> when its CPU is summed across more than
    /// its picked database, or null when it is not (#11150). A null picked name means the rows with no database name hold the most CPU, so
    /// the sentence names the rows. A picked name with <paramref name="unnamedCpu"/> says its CPU also includes those rows.</summary>
    public static string? CpuSummedSentence(string? databaseName, int others, bool unnamedCpu)
    {
        string databases = others == 1 ? "database" : "databases";
        if (databaseName is null)
        {
            return others > 0 ? string.Create(Inv, $"Its CPU is summed across rows with no database name and {others} other {databases}.") : null;
        }

        if (unnamedCpu)
        {
            return others > 0
                ? string.Create(Inv, $"Its CPU is summed across this database, {others} other {databases} and rows with no database name.")
                : "Its CPU also includes rows with no database name.";
        }

        return others > 0 ? OtherDatabasesSentence(others) : null;
    }

    private static readonly CultureInfo Inv = CultureInfo.InvariantCulture;

    /// <summary>A stored instant the way the rest of the reply words one, month-day and minute in UTC (#11116), not the round-trip form
    /// with seven fractional digits.</summary>
    public static string Moment(DateTime utc) => string.Create(Inv, $"{utc:MM-dd HH:mm} UTC");

    /// <summary>The seek tipping point signal is not judged, always said.</summary>
    public static readonly PlanRiskLeftOut SeekTippingPointLeftOut = new(
        "seek_tipping_point",
        "A data multiplier scales a table and the rows a predicate matches alike, so a seek's share of its table stays the same at every multiplier, and nothing stored says which predicates match rows faster than their table grows. The plan also holds rows, not pages. Flagging it would be a forecast, so it is left out.");

    private static readonly IReadOnlyList<PlanRiskLeftOut> LeftOut = [SeekTippingPointLeftOut];

    /// <summary>
    /// The smallest multiplier in tenths from <see cref="FromTenths"/> to <see cref="ToTenths"/> at which
    /// required x 10 + (desired - required) x k is strictly over line x 10, or null when none is.
    /// </summary>
    public static int? CrossingTenths(long requiredKb, long desiredKb, long lineKb)
    {
        long part = desiredKb - requiredKb;
        for (int k = FromTenths; k <= ToTenths; k++)
        {
            if (requiredKb * 10 + part * k > lineKb * 10)
            {
                return k;
            }
        }

        return null;
    }

    /// <summary>The projected grant at <paramref name="tenths"/>, rounded up to the KB.</summary>
    public static long ProjectedKb(long requiredKb, long desiredKb, int tenths)
    {
        long t = requiredKb * 10 + (desiredKb - requiredKb) * tenths;
        return (t + 9) / 10;
    }

    /// <summary>Does the grant scale with rows (the rule in the class summary)?</summary>
    public static bool Scales(PlanRiskPlanFacts plan)
    {
        ArgumentNullException.ThrowIfNull(plan);
        return plan.SerialDesiredKb - plan.SerialRequiredKb >= ScalingPartMinimumKb && plan.ConsumerInputGrows;
    }

    private static string Mb(long kb) => (kb / 1024.0).ToString("0.0", Inv);

    public static PlanRiskResult Compute(PlanRiskRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);
        var candidates = request.Candidates;
        /* A parsed plan is judged only against a line: the store's, else its own EstimatedAvailableMemoryGrant. One with neither is
           counted apart and never in plans_parsed, so no sentence claims a comparison that did not happen. */
        bool zeroCap = request.GrantCapZeroSnapshotUtc is not null;
        long? storeLineKb = zeroCap ? null : request.StoreLineKb;
        int parsed = candidates.Count(c => c.Plan is not null && HasLine(c.Plan, storeLineKb, zeroCap));
        int withoutLine = candidates.Count(c => c.Plan is not null && !HasLine(c.Plan, storeLineKb, zeroCap));
        int tooLarge = candidates.Count(c => c.Plan is null && c.PlanTooLarge);
        int missing = candidates.Count(c => c.Plan is null && !c.PlanTooLarge);
        var assumptions = Assumptions(request, candidates);

        var flagged = new List<PlanRiskEntry>();
        foreach (var c in candidates)
        {
            if (Judge(c, storeLineKb, zeroCap) is { } judged)
            {
                /* The store's line names the snapshot its kb was read from. A plan's own line has no snapshot. */
                var entry = judged.LineSource == LineSourceSemaphore ? judged with { LineSnapshotUtc = request.StoreLineSnapshotUtc } : judged;
                if (c.SpilledInOtherDatabases > 0)
                {
                    entry = entry with
                    {
                        Sentence = entry.Sentence[..^NotAForecastClause.Length] + SpilledElsewhereSentence(c.SpilledInOtherDatabases) + " " + NotAForecastClause,
                    };
                }

                /* #11115: a hash run in more than one named database says its CPU is summed across the others, before the closing
                   clause, so every listed sentence still ends with NotAForecastClause. Every entry Judge builds ends with that clause. */
                flagged.Add(CpuSummedSentence(c.DatabaseName, c.OtherDatabases, c.UnnamedCpu) is { } summed
                    ? entry with
                    {
                        OtherDatabases = c.OtherDatabases,
                        Sentence = entry.Sentence[..^NotAForecastClause.Length] + summed + " " + NotAForecastClause,
                    }
                    : entry);
            }
        }

        var ordered = flagged
            .OrderBy(e => e.State == EntryCrossesWithGrowth ? 1 : 0)
            .ThenBy(e => e.CrossingMultiplier)
            .ThenByDescending(e => e.CpuMs)
            .ThenBy(e => e.QueryHash, StringComparer.Ordinal)
            .ToList();
        var shown = ordered.Take(QueriesShown).ToList();
        int leftOff = ordered.Count - shown.Count;

        string state;
        string sentence;
        if (candidates.Count == 0)
        {
            state = StateUnavailable;
            sentence = $"No query CPU was collected {RankedRange(request)}, so no plan risk is judged.";
        }
        else if (shown.Count > 0)
        {
            state = StatePlanRisk;
            sentence = string.Create(Inv,
                $"Of the {Queries(candidates.Count)} with the most CPU {RankedRange(request)}, {ordered.Count} {(ordered.Count == 1 ? "carries" : "carry")} a plan risk: a memory grant that passes the most one query can be granted by 10x data, or a spill today. Risks to tune for before growth, not a forecast of the plans SQL Server picks.");
        }
        else if (parsed == 0 && withoutLine > 0)
        {
            state = StateUnavailable;
            string unread = missing + tooLarge > 0
                ? string.Create(Inv, $", {missing + tooLarge} had no stored plan the section could read ({tooLarge} too large to read)")
                : "";
            sentence = string.Create(Inv,
                $"No plan of the {Queries(candidates.Count)} with the most CPU{RankedSince(request)} could be judged: {withoutLine} parsed with no line to judge against ({(zeroCap ? NoStoreLine(request) : NoStoreLine(request) + " and no estimated available memory grant in the plan")}){unread}, and {(request.SpillsRead ? (candidates.Count == 1 ? "it has no spill in reach" : "none spills in reach") : (candidates.Count == 1 ? "its spills were not read" : "their spills were not read"))}, so no plan risk is judged.");
        }
        else if (parsed == 0)
        {
            state = StateUnavailable;
            string noneHas = candidates.Count == 1
                ? $"The 1 query with the most CPU{RankedSince(request)} has no stored plan"
                : string.Create(Inv, $"None of the {candidates.Count} queries with the most CPU{RankedSince(request)} has a stored plan");
            sentence = tooLarge > 0
                ? string.Create(Inv, $"{noneHas} the section could read in its newest {RecentSamples} samples up to the end of the window ({tooLarge} too large to read), so no plan risk is judged.")
                : string.Create(Inv, $"{noneHas} the section could read in its newest {RecentSamples} samples up to the end of the window, so no plan risk is judged. {NoPlanKeptSentence}");
        }
        else
        {
            /* #11072: with the spills unread, a spilling query goes unlisted, so the state does not say nothing is flagged. */
            state = request.SpillsRead ? StateNothingFlagged : StateSpillsNotRead;
            /* A fixed grant, and a plan that asks for no grant (serial desired 0 KB, as a plan with no MemoryGrantInfo parses), has a line
               but Judge never compares it (it does not scale with rows), so the sentence counts only the plans it compared and names the
               others apart. */
            int noGrant = candidates.Count(c => c.Plan is { } p && HasLine(p, storeLineKb, zeroCap) && p.SerialDesiredKb == 0);
            int fixedGrants = candidates.Count(c => c.Plan is { } p && HasLine(p, storeLineKb, zeroCap) && p.SerialDesiredKb > 0 && !Scales(p));
            int compared = parsed - fixedGrants - noGrant;
            string nonePasses = compared switch
            {
                0 => "No query's grant was judged against a line",
                1 => "The 1 query whose plan was judged against a line does not pass the most one query can be granted by 10x data",
                _ => string.Create(Inv, $"None of the {compared} queries whose plan was judged against a line passes the most one query can be granted by 10x data"),
            };
            string noneSpills = candidates.Count == 1
                ? $", and the 1 query with the most CPU{RankedSince(request)} has no spill in reach"
                : string.Create(Inv, $", and none of the {candidates.Count} queries with the most CPU{RankedSince(request)} spills in reach");
            if (candidates.Any(c => c.SpilledInOtherDatabases > 0))
            {
                noneSpills += " in the database with the most of its CPU";
            }

            sentence = nonePasses + (request.SpillsRead ? noneSpills : "") + ". Not a forecast of the plans SQL Server picks.";
            if (fixedGrants > 0)
            {
                sentence += fixedGrants == 1
                    ? $" {OfRanked(candidates.Count, 1)} has a fixed grant that does not scale with rows, so it is not judged on its grant."
                    : $" {OfRanked(candidates.Count, fixedGrants)} have a fixed grant that does not scale with rows, so they are not judged on their grants.";
            }

            if (noGrant > 0)
            {
                sentence += noGrant == 1
                    ? $" {OfRanked(candidates.Count, 1)} asks for no memory grant, so it is not judged on a grant."
                    : $" {OfRanked(candidates.Count, noGrant)} ask for no memory grant, so they are not judged on a grant.";
            }
        }

        if (state != StateUnavailable && missing + tooLarge > 0)
        {
            int unreadPlans = missing + tooLarge;
            sentence += string.Create(Inv, $" {OfThem(candidates.Count, unreadPlans)} had no stored plan the section could read ({tooLarge} too large to read), {OnlySpills(request.SpillsRead, unreadPlans)}.");
        }

        if (state != StateUnavailable && withoutLine > 0)
        {
            string who = candidates.Count == 1 ? "It" : string.Create(Inv, $"{withoutLine}");
            sentence += string.Create(Inv, $" {who} parsed with no line to judge against, {OnlySpills(request.SpillsRead, withoutLine)}.");
        }

        if (candidates.Count > 0 && !request.SpillsRead)
        {
            sentence += " " + SpillsNotReadSentence(request);
        }

        /* #13485: a query with no signal in its own database is not listed, so the section names the ones that spill elsewhere. */
        var listed = flagged.Select(e => e.QueryHash).ToHashSet(StringComparer.Ordinal);
        var elsewhere = candidates.Where(c => c.SpilledInOtherDatabases > 0 && !listed.Contains(c.QueryHash)).Select(c => c.QueryHash).ToList();
        if (elsewhere.Count > 0)
        {
            sentence += $" {Queries(elsewhere.Count)} spilled only in a database other than the one with the most of the query's CPU, not judged here: {string.Join(", ", elsewhere)}.";
        }

        return new PlanRiskResult(state, sentence, candidates.Count, parsed, missing, tooLarge, shown, leftOff, LeftOut, assumptions,
            request.LargestGrantGivenKb, request.SpillReachNote, withoutLine, request.SpillsRead, request.SpillsKnownFromUtc);
    }

    /// <summary>A count of queries with its noun, "1 query" or "3 queries" (#11072).</summary>
    private static string Queries(int count) => CountText.Plural(count, "query", "queries");

    /// <summary>The subject of a clause about <paramref name="count"/> of the <paramref name="candidates"/> ranked queries: "It" when only one
    /// query is ranked, else "N of them" (#11072).</summary>
    private static string OfThem(int candidates, int count) =>
        candidates == 1 ? "It" : string.Create(Inv, $"{count} of them");

    /// <summary>The subject of a clause about <paramref name="count"/> plans not compared with their line: "It" when only one query is
    /// ranked, else "N of the ranked queries" (#11072).</summary>
    private static string OfRanked(int candidates, int count) =>
        candidates == 1 ? "It" : string.Create(Inv, $"{count} of the ranked queries");

    /// <summary>The clause that says how <paramref name="count"/> unjudged plans are judged, in the singular at 1 (#11072).</summary>
    private static string OnlySpills(bool spillsRead, int count) => (spillsRead, count == 1) switch
    {
        (true, true) => "so only its spills are judged",
        (true, false) => "so only their spills are judged",
        (false, true) => "and its spills were not read, so it is not judged",
        (false, false) => "and their spills were not read, so they are not judged",
    };

    /// <summary>The spills_not_read assumption's sentence (#11039), also the one the section's sentence ends with. It names why: the spill
    /// floor at or after the window end (#11082), else the read's own deadline.</summary>
    private static string SpillsNotReadSentence(PlanRiskRequest request) => request.SpillsOutOfReach
        ? "No spill row is in reach: the spill floor is at or after the window end, so no query's spills are shown and no query is judged on its spills."
        : string.Create(Inv,
            $"The spill read did not finish within its {request.SpillsReadSeconds} s, so no query's spills are shown and no query is judged on its spills.");

    /// <summary>How many of a query's newest samples the plan read looks at, as the sentences name it (the store reader's
    /// PlanRiskRecentRows).</summary>
    public const int RecentSamples = 100;

    /// <summary>Why the store gave no line (#10978): no resource semaphore snapshot in the window, or a snapshot whose default pool regular
    /// semaphore row is missing or has no target above 0.</summary>
    private static string NoStoreLine(PlanRiskRequest request) => request.GrantCapZeroSnapshotUtc is not null
        ? "the default workload group's grant cap is 0, so no grant is judged against a line"
        : request.StoreSnapshotRead
        ? "no default pool regular semaphore with a target above 0 in the newest resource semaphore snapshot"
        : "no resource semaphore snapshot in the window";

    /// <summary>Is there a line to judge <paramref name="plan"/> against: the store's, else its own EstimatedAvailableMemoryGrant? Never
    /// with a zero cap (#11042), where SQL Server holds no grant to any line.</summary>
    private static bool HasLine(PlanRiskPlanFacts plan, long? storeLineKb, bool zeroCap) =>
        !zeroCap && (storeLineKb is not null || plan.EstimatedAvailableKb is > 0);

    /// <summary>One candidate's entry, or null when neither signal lists it.</summary>
    private static PlanRiskEntry? Judge(PlanRiskCandidate c, long? storeLineKb, bool zeroCap)
    {
        var plan = c.Plan;
        string planKind = plan?.Actual == true ? "actual" : "estimated";
        var operators = plan?.MemoryOperators ?? [];
        if (c.SpillExecutions is > 0)
        {
            string text = operators.Count > 0
                ? "A sort or hash in this query spills to tempdb today: it already wants more memory than it gets, and more rows make that worse. "
                : plan is null
                ? "This query spills to tempdb today, and no stored plan of it was read, so the operator that spills is not named. More rows make it worse. "
                : "This query spills to tempdb today, and no sort or hash was found in its stored plan, so the spill may be an exchange's. More rows make it worse. ";
            return new PlanRiskEntry(c.QueryHash, c.DatabaseName, c.CpuMs, c.Rank, SignalSpills, EntrySpillsToday, 1.0m,
                LineItsOwnGrant, null, null, null, null, c.SpillExecutions, c.LastSpillUtc, planKind, operators, text + NotAForecastClause, c.Spills);
        }

        if (plan is null || !Scales(plan) || zeroCap)
        {
            return null;
        }

        var (lineKb, source) = storeLineKb is { } store ? (store, LineSourceSemaphore)
            : plan.EstimatedAvailableKb is { } available and > 0 ? (available, LineSourcePlan)
            : (0L, (string?)null);
        if (source is null)
        {
            return null;
        }

        if (plan.SerialDesiredKb > lineKb)
        {
            return new PlanRiskEntry(c.QueryHash, c.DatabaseName, c.CpuMs, c.Rank, SignalGrant, EntryCappedToday, 1.0m,
                LinePerQueryGrantCap, lineKb, source, plan.SerialDesiredKb, plan.SerialDesiredKb, null, null, planKind, operators,
                string.Create(Inv, $"This query's serial desired memory grant ({Mb(plan.SerialDesiredKb)} MB today, the serial grant being the one compared) already passes the {Mb(lineKb)} MB one query can be granted here, and more rows raise it. ") + NotAForecastClause);
        }

        if (CrossingTenths(plan.SerialRequiredKb, plan.SerialDesiredKb, lineKb) is not { } k)
        {
            return null;
        }

        decimal m = k / 10m;
        return new PlanRiskEntry(c.QueryHash, c.DatabaseName, c.CpuMs, c.Rank, SignalGrant, EntryCrossesWithGrowth, m,
            LinePerQueryGrantCap, lineKb, source, plan.SerialDesiredKb, ProjectedKb(plan.SerialRequiredKb, plan.SerialDesiredKb, k), null, null,
            planKind, operators,
            string.Create(Inv, $"At {m:0.0}x data, this query's serial desired memory grant ({Mb(plan.SerialDesiredKb)} MB today, the serial grant being the one compared) would pass the {Mb(lineKb)} MB one query can be granted here. ") + NotAForecastClause);
    }

    /// <summary>The range the queries were ranked over, in words.</summary>
    private static string RankedRange(PlanRiskRequest request) =>
        request.RankedFromUtc is { } ranked ? $"since {Moment(ranked)}" : "in the lookback";

    /// <summary>The same for a sentence that names no range when the whole lookback was ranked.</summary>
    private static string RankedSince(PlanRiskRequest request) => request.RankedFromUtc is null ? "" : " " + RankedRange(request);

    private static List<PlanRiskAssumption> Assumptions(PlanRiskRequest request, IReadOnlyList<PlanRiskCandidate> candidates)
    {
        var list = new List<PlanRiskAssumption>
        {
            new("selectivity_holds", "Every predicate keeps its selectivity as data grows, so a sort or hash reads rows in proportion to the data."),
            new("serial_grant_lower_bound", "The serial grant is projected for every plan: a parallel plan wants at least that at its DOP, so a crossing multiplier is the latest the risk can start."),
            new("estimated_plans", "Stored plans are estimated plans: the optimizer's row estimates, not what ran. Spills come from query_stats, never from plan XML."),
            new("newest_plan", string.Create(Inv, $"Each query's newest stored plan among its newest {RecentSamples} samples at or before as_of is judged, which may not be the plan that used the most CPU {RankedRange(request)}.")),
        };
        if (request.GrantCapZeroSnapshotUtc is { } zeroAt)
        {
            /* #11042: a stored 0 is kept apart from no row. The default group then runs each query at the memory it requires, so no grant is
               judged against any line, the store's or the plan's own. */
            list.Add(new("grant_cap_default_group_zero", string.Create(Inv,
                $"The default workload group's maximum memory grant percent setting is 0 in the snapshot at {Moment(zeroAt)}, so SQL Server runs each query in that group at the memory it requires. SQL Server's query statistics do not record a query's workload group, so no query's grant is judged against a line. A query classified into another workload group is held to that group's own cap, which is not checked here.")));
        }
        else if (request.StoreLineKb is null)
        {
            list.Add(new("grant_cap_from_plan", string.Create(Inv, $"There is {NoStoreLine(request)}, so each plan's own EstimatedAvailableMemoryGrant is its line.")));
        }
        else if (request.GrantCapPercent is { } cap)
        {
            /* #11042: the line is drawn at the percent the server's default workload group is set to. */
            string stored = request.GrantCapSnapshotUtc is { } at ? $", as stored at {Moment(at)}" : "";
            list.Add(new("grant_cap_default_group_percent", string.Create(Inv,
                $"The line is the share of the default pool's regular resource semaphore target that the default workload group's maximum memory grant percent setting lets one query take: {cap:0.####}%{stored}. SQL Server's query statistics do not record a query's workload group, so the default group is the one read, and a query classified into another workload group is held to that group's own cap.")));
        }
        else
        {
            list.Add(new("grant_cap_default_percent", "No usable stored default workload group setting is in the window, so the line is 25% of the default pool's regular resource semaphore target, the Resource Governor default request_max_memory_grant_percent. A server that lowered it crosses sooner, and a query classified into another workload group is held to that group's own cap."));
        }

        if (candidates.Count > 0 && !request.SpillsRead)
        {
            list.Add(new("spills_not_read", SpillsNotReadSentence(request)));
        }

        if (candidates.Count > 0)
        {
            string older = request.RankedFromUtc is null ? "" : " A query that last ran before then has no sample whose plan the store could still hold.";
            list.Add(new("top_queries_only", $"Only the {Queries(candidates.Count)} with the most CPU {RankedRange(request)} {(candidates.Count == 1 ? "is" : "are")} checked.{older}"));
        }

        return list;
    }
}
