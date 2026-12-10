/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;

namespace PerformanceMonitor.Analysis.PerfCast;

/// <summary>
/// One SQL Server or edition limit finding with the PerfCast summary it maps to (#10526), so a reader that lists summaries (the
/// get_headroom_projection limits section, the Viewer's limits table) keeps the finding's <paramref name="Untested"/> label beside the
/// summary's state. <paramref name="Untested"/> is the finding's own label, and also true for a crossing at growth while the CPU slice's
/// growth does not hold.
/// </summary>
public sealed record SqlLimitSummary(SqlLimitFinding Finding, PerfCastSummary Summary, bool Untested);

/// <summary>
/// Maps a <see cref="SqlLimitsResult"/> to one <see cref="PerfCastSummary"/> per finding, in the result's order (#10526). Pure.
/// </summary>
public static class SqlLimitsSummaries
{
    /// <summary>The growth unit of the server limits: the queries multiplier is the growth the projection offers them.</summary>
    public const string QueriesUnit = "queries";

    /// <summary>The growth unit of the file, database and identity column limits, which grow with data, not with queries.</summary>
    public const string DataUnit = "data";

    /// <summary>
    /// One summary per finding of <paramref name="result"/>, evaluated at <paramref name="multiplierApplied"/>, the queries multiplier the
    /// CPU slice applied (1 when its check fails).
    /// <list type="bullet">
    /// <item>Subject: "server" for worker threads, edition cores, sockets, memory and databases per instance, "file" for a file size,
    /// "database" for a database size and "column" for an identity column, named by the finding's subject.</item>
    /// <item>TodayUse is the finding's Used, Limit its limit, and the assumptions are the result's, mapped once and shared.</item>
    /// <item>Only worker threads and the cores needed are scaled by the multiplier. For them a crossing at a multiplier of 1 or under is
    /// ReachedAtToday (ReachedAtMultiplier 1, as the CPU slice gives it), and a crossing above 1 is ReachedWithGrowth with ReachedAtMultiplier
    /// the multiplier applied, unless the same limit is also crossed in <paramref name="today"/>, the result at today's queries, which makes
    /// it ReachedAtToday. That finding is returned with today's Used and a sentence that gives today's finding first, says today's queries
    /// already reach the limit, then gives the finding at the multiplier applied, so its Used, TodayUse and sentence agree with its state.
    /// Without <paramref name="today"/> a crossing above 1 reads as with growth. HighestMultiplierOffered is
    /// <paramref name="highestMultiplierOffered"/>, the CPU slice's.</item>
    /// <item>Every other limit is judged at today's use, which no multiplier moves: a crossing is ReachedAtToday, and HighestMultiplierOffered
    /// is 1, because no growth is offered for it. Its growth unit is "queries" for a server limit and "data" for a file, database or
    /// identity column limit.</item>
    /// <item>A finding whose use was not measured in its limit's unit (<see cref="SqlLimitFinding.UseUnknown"/>) is NoData with no
    /// TodayUse. One whose limit is withheld too (<see cref="SqlLimitFinding.LimitUnknown"/>, #11008) keeps the engine's cleared limit, a
    /// value of 0 that is not a limit, and each surface shows no limit amount for it from the finding's flag.</item>
    /// <item>A finding whose use was measured against a limit that may not be its own (<see cref="SqlLimitFinding.Unverified"/>) is
    /// NoDate, no verdict, with its use as TodayUse.</item>
    /// <item>A limit not crossed is NotReached. ReachedAtUtc is the finding's on every state: an identity column carries the date its own
    /// projection runs out, crossed or not, and every other finding none.</item>
    /// </list>
    /// Untested is never a state here: every finding is an evaluated limit, so its state says where it stands, and the finding's Untested
    /// label (a limit no lab window has scored, as worker threads) rides beside it in <see cref="SqlLimitSummary.Untested"/>. A crossing at
    /// growth is also labeled untested while <paramref name="growthHolds"/> is false (the CPU slice's queries check and its 95th percentile
    /// fit do not both hold), because the CPU slice then gives no reach with growth either. No summary is low confidence and none is quiet.
    /// </summary>
    public static IReadOnlyList<SqlLimitSummary> Map(
        SqlLimitsResult result, double multiplierApplied, double highestMultiplierOffered, bool growthHolds, SqlLimitsResult? today = null)
    {
        ArgumentNullException.ThrowIfNull(result);

        var assumptions = result.Assumptions.Select(a => new PerfCastAssumption(a.Key, a.Sentence)).ToList();
        var crossedToday = new Dictionary<(SqlLimitKind Kind, string Subject), SqlLimitFinding>();
        foreach (var t in today?.Findings ?? [])
        {
            if (t.Crossed)
            {
                crossedToday.TryAdd((t.Kind, t.Subject), t);
            }
        }

        var summaries = new List<SqlLimitSummary>(result.Findings.Count);
        foreach (var found in result.Findings)
        {
            var f = found;
            var scaled = IsScaled(f);
            var applied = scaled ? multiplierApplied : 1d;
            var unit = SubjectKind(f.Kind) == "server" ? QueriesUnit : DataUnit;
            PerfCastHeadroomState state;
            double? reachedAt = null;
            if (f.UseUnknown)
            {
                // No use was measured, so there is no verdict either.
                state = PerfCastHeadroomState.NoData;
            }
            else if (f.Unverified)
            {
                // The use was measured, but the limit may not be this database's (#10888), so the use is kept and no verdict is given.
                state = PerfCastHeadroomState.NoDate;
            }
            else if (!f.Crossed)
            {
                state = PerfCastHeadroomState.NotReached;
            }
            else if (applied <= 1d)
            {
                state = PerfCastHeadroomState.ReachedAtToday;
                reachedAt = 1d;
            }
            else if (crossedToday.TryGetValue((f.Kind, f.Subject), out var atToday))
            {
                // Crossed at today's queries too: the finding states today's use first and says so, then the use at the multiplier.
                state = PerfCastHeadroomState.ReachedAtToday;
                reachedAt = 1d;
                f = f with { Used = atToday.Used, UsedShown = atToday.UsedShown, Sentence = $"{atToday.Sentence} Today's queries already reach this limit. {f.Sentence}" };
            }
            else
            {
                state = PerfCastHeadroomState.ReachedWithGrowth;
                reachedAt = applied;
            }

            var headroom = new PerfCastHeadroom(
                state,
                unit,
                reachedAt,
                scaled ? Math.Max(1d, highestMultiplierOffered) : 1d,
                f.ReachedAtUtc,
                f.Sentence);
            var summary = new PerfCastSummary(
                new PerfCastSubject(SubjectKind(f.Kind), f.Subject),
                f.UseUnknown ? null : f.Used,
                new PerfCastLimit(f.Limit.Resource, f.Limit.Value, f.Limit.Unit, f.Limit.Basis),
                headroom,
                assumptions,
                LowConfidence: false,
                QuietSentence: null);
            var untested = f.Untested || (state == PerfCastHeadroomState.ReachedWithGrowth && !growthHolds);
            summaries.Add(new SqlLimitSummary(f, summary, untested));
        }

        return summaries;
    }

    /// <summary>The subject kind of a finding: "server", "file", "database" or "column".</summary>
    public static string SubjectKind(SqlLimitKind kind) => kind switch
    {
        SqlLimitKind.FileSize => "file",
        SqlLimitKind.DatabaseSize => "database",
        SqlLimitKind.IdentityColumn => "column",
        _ => "server",
    };

    /// <summary>True for the limits the queries multiplier scales: worker threads and the cores needed.</summary>
    public static bool IsScaled(SqlLimitFinding finding)
    {
        ArgumentNullException.ThrowIfNull(finding);
        return finding.Kind == SqlLimitKind.WorkerThreads
            || (finding.Kind == SqlLimitKind.EditionCores && string.Equals(finding.Subject, SqlLimitsEngine.CoresNeededSubject, StringComparison.Ordinal));
    }
}
