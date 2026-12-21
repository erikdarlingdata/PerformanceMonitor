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
/// One SQL Server or edition limit finding with its PerfCast summary (#10526). <paramref name="Untested"/> is the finding's own label,
/// and is also true for a crossing at growth while the CPU slice's growth does not hold.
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
    /// One summary per finding of <paramref name="result"/>, evaluated at <paramref name="multiplierApplied"/> (the CPU slice's queries
    /// multiplier, 1 when its check fails).
    /// <list type="bullet">
    /// <item>Worker threads and cores needed are scaled by the multiplier. A crossing above 1 is ReachedWithGrowth unless
    /// <paramref name="today"/> (the result at today's queries) also crosses the limit, which makes it ReachedAtToday with today's Used and
    /// a sentence that gives today's finding first. Without <paramref name="today"/> a crossing above 1 reads as with growth.</item>
    /// <item>Every other limit is judged at today's use: a crossing is ReachedAtToday and HighestMultiplierOffered is 1.</item>
    /// <item>A finding whose use was not measured in its limit's unit (<see cref="SqlLimitFinding.UseUnknown"/>) is NoData. When its limit
    /// is withheld too (<see cref="SqlLimitFinding.LimitUnknown"/>, #11008) the engine's cleared limit of 0 is kept and each surface
    /// shows no limit amount from the flag.</item>
    /// <item>A finding whose limit may not be its own (<see cref="SqlLimitFinding.Unverified"/>) is NoDate with its use as TodayUse.</item>
    /// <item>ReachedAtUtc is the finding's on every state: only an identity column carries a date.</item>
    /// </list>
    /// Untested is never a state here. The finding's Untested label rides beside it in <see cref="SqlLimitSummary.Untested"/>, and a
    /// crossing at growth is also labeled untested while <paramref name="growthHolds"/> is false.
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
