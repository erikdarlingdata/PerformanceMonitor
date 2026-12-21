/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #5226: what the web's Top Queries and Top Procedures lists rank by. The desktop ranks by duration, so a long query that used little CPU
/// (blocked, or waiting on I/O) must be reachable in the browser. <see cref="Cpu"/> is the default, with ties and NULL sums in a fixed
/// order (see <see cref="TopRankings"/>).
/// </summary>
public enum TopRanking
{
    /// <summary>Summed <c>delta_worker_time</c> — the tools' promise, and what every caller that names no choice gets.</summary>
    Cpu = 0,

    /// <summary>Summed <c>delta_elapsed_time</c> — the desktop's ranking.</summary>
    Duration = 1,

    /// <summary>Summed <c>delta_logical_reads</c>. The stitched hourly rollups carry no per-query or per-procedure reads (#5329: the io
    /// hourly rollups, <c>query_stats_io_hourly</c> and <c>procedure_stats_io_hourly</c>, do, once they reach the window's start or reach further back than raw).</summary>
    Reads = 2,

    /// <summary>Summed <c>delta_execution_count</c>.</summary>
    Executions = 3,
}

/// <summary>
/// The whitelist behind <see cref="TopRanking"/>: the wire spelling and the FIXED metric each choice maps to for each of the five top-N
/// statements. PostgreSQL cannot parameterize a sort expression, so the text is spliced from this file only: a request value is parsed to
/// the enum by <see cref="TryParse"/> (an unknown spelling is refused) and the enum picks a literal here. Request text never reaches SQL.
/// <para>Each const carries <see cref="RankAnchor"/> exactly once, in its ranking pass's select list as <c>$RANK$ AS rank_metric</c>, and every
/// <c>ORDER BY</c> sorts on the <c>rank_metric</c> and <c>rank_cpu</c> aliases with <c>NULLS LAST</c> and the group key at its end. So the
/// ranking choice is the one thing <see cref="Apply"/> varies. It throws when the anchor is missing or repeated, and it expands the CPU
/// default too: a const is never run as it stands.</para>
/// </summary>
public static class TopRankings
{
    /// <summary>The accepted spellings, for the refusal message.</summary>
    public const string Accepted = "cpu, duration, reads or executions";

    /// <summary>
    /// The one anchor each top-N const carries, replaced by the chosen ranking's sum (<c>SUM(delta_logical_reads)</c>, <c>SUM(elapsed_time_sum)</c>
    /// and so on). It sits in the select list of the pass that ranks, as <c>$RANK$ AS rank_metric</c>, and nowhere else.
    /// </summary>
    public const string RankAnchor = "$RANK$";

    /// <summary>
    /// Parses the wire value. Absent or blank is the default (<see cref="TopRanking.Cpu"/>); the match is
    /// case-insensitive. Returns false for anything else, so a caller refuses it rather than ranking by a guess.
    /// </summary>
    public static bool TryParse(string? value, out TopRanking ranking)
    {
        ranking = TopRanking.Cpu;
        if (string.IsNullOrWhiteSpace(value))
        {
            return true;
        }

        switch (value.Trim().ToLowerInvariant())
        {
            case "cpu":
                return true;
            case "duration":
                ranking = TopRanking.Duration;
                return true;
            case "reads":
                ranking = TopRanking.Reads;
                return true;
            case "executions":
                ranking = TopRanking.Executions;
                return true;
            default:
                return false;
        }
    }

    /// <summary>The wire spelling of a ranking.</summary>
    public static string WireName(TopRanking ranking) => ranking switch
    {
        TopRanking.Duration => "duration",
        TopRanking.Reads => "reads",
        TopRanking.Executions => "executions",
        _ => "cpu",
    };

    /// <summary>
    /// True when the hourly relation a read names carries the column the ranking sorts on. The stitched hourly rollups keep no logical reads
    /// (<c>s_stitchColumnsByLegacy</c> in <c>TimescaleSupport.cs</c>), so <see cref="TopRanking.Reads"/> reads the raw tier. #5329:
    /// <c>collect.query_stats_io_hourly</c> (<paramref name="io"/>) also keeps the three sums (<see cref="HourlyIoSums"/>), so every ranking has a column there.
    /// </summary>
    public static bool HourlyCarries(TopRanking ranking, bool io = false) => io || ranking != TopRanking.Reads;

    /// <summary>
    /// #5329: the projection of the three sums only <c>query_stats_io_hourly</c> keeps, under the names the page carries them. The stitched shape
    /// cannot name the columns, so <see cref="HourlyNoIoSums"/> projects typed NULLs under the same names.
    /// </summary>
    public const string HourlyIoSums =
        "CAST(SUM(logical_reads_sum) AS bigint) AS total_logical_reads, "
        + "CAST(SUM(physical_reads_sum) AS bigint) AS total_physical_reads, "
        + "CAST(SUM(logical_writes_sum) AS bigint) AS total_logical_writes";

    /// <summary>#10111: <see cref="HourlyIoSums"/> for the Top Queries hourly read, each column added up as double precision (see
    /// <see cref="FloatSum"/>) and cast back to bigint, under the same names, so the page keeps its column types.</summary>
    public const string HourlyIoFloatSums =
        "CAST(SUM(CAST(logical_reads_sum AS double precision)) AS bigint) AS total_logical_reads, "
        + "CAST(SUM(CAST(physical_reads_sum AS double precision)) AS bigint) AS total_physical_reads, "
        + "CAST(SUM(CAST(logical_writes_sum AS double precision)) AS bigint) AS total_logical_writes";

    /// <summary>The stitched shape's stand-in for <see cref="HourlyIoSums"/>: same names, no column to sum.</summary>
    public const string HourlyNoIoSums =
        "CAST(NULL AS bigint) AS total_logical_reads, "
        + "CAST(NULL AS bigint) AS total_physical_reads, "
        + "CAST(NULL AS bigint) AS total_logical_writes";

    /// <summary>
    /// Where a read ranked by <paramref name="ranking"/> goes when the tier is Hourly (#5329).
    /// <list type="bullet">
    /// <item><c>Io</c>: <c>query_stats_io_hourly</c> reaches the window's start (<paramref name="ioFloor"/> at or before
    /// <paramref name="startUtc"/>), so every ranking reads it. A null floor never covers.</item>
    /// <item>Otherwise a reads ranking cannot be answered whole from a rollup: raw when it reaches the start, else whichever of io (partial,
    /// with the hourly window notice) and raw (with its retention notice) reaches further back. A tie goes to raw, which carries the detail columns.</item>
    /// <item>Otherwise <c>Stitched</c>.</item>
    /// </list>
    /// </summary>
    public static HourlyRoute ChooseHourlyRoute(TopRanking ranking, DateTime startUtc, DateTime? ioFloor, DateTime? rawOldest)
    {
        if (ioFloor is DateTime floor && floor <= startUtc)
        {
            return HourlyRoute.Io;
        }

        if (ranking != TopRanking.Reads)
        {
            return HourlyRoute.Stitched;
        }

        if (rawOldest is DateTime raw && raw <= startUtc)
        {
            return HourlyRoute.Raw;
        }

        return ioFloor is DateTime partialIo && (rawOldest is null || partialIo < rawOldest.Value)
            ? HourlyRoute.Io
            : HourlyRoute.Raw;
    }

    /// <summary>
    /// Expands one of the top-N consts for the chosen ranking: replaces its single <see cref="RankAnchor"/> with the ranking's sum.
    /// <paramref name="hourly"/> names the shape: raw tables sum <c>delta_*</c> columns, hourly rollups sum <c>*_sum</c> ones. The CPU choice is
    /// expanded too. Throws <see cref="InvalidOperationException"/> when the anchor is absent or repeated, and for a reads ranking on the hourly
    /// shape unless <paramref name="io"/> (#5329).
    /// </summary>
    public static string Apply(string statement, TopRanking ranking, bool hourly, bool io = false, bool floatSums = false)
    {
        if (hourly && !HourlyCarries(ranking, io))
        {
            throw new InvalidOperationException($"The hourly rollups carry no column to rank by {WireName(ranking)}; the caller must read raw.");
        }

        var metric = hourly ? HourlyMetric(ranking) : RawMetric(ranking);
        return ReplaceOnce(statement, RankAnchor, hourly && floatSums ? FloatSum(metric) : metric);
    }

    /// <summary>
    /// #10111: <paramref name="metric"/> (a <c>SUM(column)</c> from <see cref="HourlyMetric"/>) added up as double precision, as the Viewer grid's
    /// hourly statement does, so the ranking pass keeps eight bytes of state per sum instead of an arbitrary-precision numeric. Exact up to 2^53
    /// (see <c>ViewerDataService.BuildTopQueriesHourlySql</c>).
    /// </summary>
    private static string FloatSum(string metric) => "SUM(CAST(" + metric["SUM(".Length..^1] + " AS double precision))";

    /// <summary>
    /// #9164: <see cref="Apply"/> for the host-hourly top-queries statement, whose ranking pass sums the rollup-shaped unit columns
    /// (<c>total_cpu_us</c> and the like) that hold the raw read's honest-row sums, so every ranking has a column, reads included.
    /// </summary>
    public static string ApplyHostHourly(string statement, TopRanking ranking) =>
        ReplaceOnce(statement, RankAnchor, ranking switch
        {
            TopRanking.Cpu => "SUM(total_cpu_us)",
            TopRanking.Duration => "SUM(total_elapsed_us)",
            TopRanking.Reads => "SUM(total_reads)",
            TopRanking.Executions => "SUM(total_executions)",
            _ => throw new ArgumentOutOfRangeException(nameof(ranking)),
        });

    private static string RawMetric(TopRanking ranking) => ranking switch
    {
        TopRanking.Cpu => "SUM(delta_worker_time)",
        TopRanking.Duration => "SUM(delta_elapsed_time)",
        TopRanking.Reads => "SUM(delta_logical_reads)",
        TopRanking.Executions => "SUM(delta_execution_count)",
        _ => throw new ArgumentOutOfRangeException(nameof(ranking)),
    };

    /* Reads is reachable here only through the io shape: Apply refuses it on the stitched one. */
    private static string HourlyMetric(TopRanking ranking) => ranking switch
    {
        TopRanking.Cpu => "SUM(worker_time_sum)",
        TopRanking.Duration => "SUM(elapsed_time_sum)",
        TopRanking.Reads => "SUM(logical_reads_sum)",
        TopRanking.Executions => "SUM(execution_count_sum)",
        _ => throw new ArgumentOutOfRangeException(nameof(ranking)),
    };

    private static string ReplaceOnce(string sql, string find, string replacement)
    {
        var at = sql.IndexOf(find, StringComparison.Ordinal);
        if (at < 0 || sql.IndexOf(find, at + find.Length, StringComparison.Ordinal) >= 0)
        {
            throw new InvalidOperationException($"Expected exactly one '{find}' in the top-N statement (#5226); the ranking swap would not land.");
        }

        return string.Concat(sql.AsSpan(0, at), replacement, sql.AsSpan(at + find.Length));
    }

    /// <summary>The choices the page offers, in the order it lists them. Wire value and label.</summary>
    public static IReadOnlyList<(string Value, string Label)> Choices { get; } = new[]
    {
        ("cpu", "CPU"),
        ("duration", "Duration"),
        ("reads", "Reads"),
        ("executions", "Executions"),
    };
}

/// <summary>#5329: the relation an Hourly-tier top-queries or top-procedures read names (see <see cref="TopRankings.ChooseHourlyRoute"/>).</summary>
public enum HourlyRoute
{
    /// <summary>The stitched interval-honest rollups (<c>RollupCoverage.StitchedRelationSql</c>), today's route.</summary>
    Stitched,

    /// <summary><c>collect.query_stats_io_hourly</c> or <c>collect.procedure_stats_io_hourly</c>: carries every ranking's column and the three reads sums.</summary>
    Io,

    /// <summary>The raw tier (a reads ranking no rollup answers whole, and raw reaches at least as far back).</summary>
    Raw,
}
