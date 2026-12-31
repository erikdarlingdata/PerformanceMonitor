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
using PerformanceMonitor.Darling.Analysis;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The rows of the Capacity Forecast and Database Growth grids (#12770), the web panel's twins. One row per thing forecast. The
/// unit differs by resource, so each value is formatted by its row's, and a missing value shows the dash.
/// </summary>
internal static class PgCapacityDisplay
{
    private const string Dash = PgDisplay.NotApplicableText;

    private enum Unit { Bytes, Ids, Percent, Count }

    internal sealed class ForecastRow
    {
        public string Resource { get; init; } = "";
        public string Name { get; init; } = Dash;
        public string RunsOut { get; init; } = Dash;
        public DateTime? DateUtc { get; init; }
        public string DaysLeft { get; init; } = Dash;
        public double? DaysLeftSort { get; init; }
        public string Used { get; init; } = Dash;
        public double? UsedSort { get; init; }
        public string Limit { get; init; } = Dash;
        public double? LimitSort { get; init; }
        public string GrowthPerDay { get; init; } = Dash;
        public double? GrowthPerDaySort { get; init; }
        public string Says { get; init; } = "";
    }

    internal sealed class GrowthRow
    {
        public string Database { get; init; } = Dash;
        public string Size { get; init; } = Dash;
        public double? SizeSort { get; init; }
        public string GrowthPerDay { get; init; } = Dash;
        public double? GrowthPerDaySort { get; init; }
        public string SizeIn90Days { get; init; } = Dash;
        public double? SizeIn90DaysSort { get; init; }
        public string Says { get; init; } = "";
    }

    internal static List<ForecastRow> Forecast(PgCapacityForecastResult result)
    {
        var rows = new List<ForecastRow>();
        foreach (var v in result.Disk.Volumes)
        {
            rows.Add(Row("disk", Unit.Bytes, v.Name, v.Reason, v.Sentence, v.DateUtc, v.DaysLeft, v.Used, v.Limit, v.GrowthPerDay));
        }

        if (result.Disk.Volumes.Count == 0)
        {
            rows.Add(Row("disk", Unit.Bytes, null, result.Disk.Reason, result.Disk.Sentence));
        }

        LeftOut(rows, "disk", result.Disk.VolumesLeftOut, "volume");
        foreach (var (resource, w) in new[] { ("transaction_ids", result.TransactionIds), ("multixacts", result.MultiXacts) })
        {
            rows.Add(Row(resource, Unit.Ids, w.OldestDatabase, w.Reason, w.Sentence, w.DateUtc, w.DaysLeft, w.OldestAge, w.OldestAge + w.IdsRemaining, w.BurnPerDay));
        }

        var dated = 0;
        foreach (var s in result.Sequences.Sequences)
        {
            if (s.DateUtc is not { } date) continue;
            dated++;
            var sentence = s.Reason == PgCapacityReasons.AtLimit ? "At the limit." : $"Runs out on {PgCapacityWords.Day(date)} at the current rate.";
            rows.Add(Row("sequences", Unit.Percent, $"{s.DatabaseName}.{s.SchemaName}.{s.SequenceName}", s.Reason, sentence, date, s.DaysLeft, s.PercentUsed, 100));
        }

        if (dated == 0)
        {
            rows.Add(Row("sequences", Unit.Percent, null, result.Sequences.Reason, result.Sequences.Sentence));
        }

        LeftOut(rows, "sequences", result.Sequences.SequencesLeftOut, "sequence");
        var c = result.Connections;
        rows.Add(Row("connections", Unit.Count, null, c.Reason, c.Sentence, c.DateUtc, c.DaysLeft, c.Used, c.Limit, c.GrowthPerDay));
        return rows;
    }

    internal static List<GrowthRow> Growth(PgCapacityForecastResult result)
    {
        var section = result.Databases;
        var rows = new List<GrowthRow>();
        foreach (var d in section.Databases)
        {
            rows.Add(new GrowthRow
            {
                Database = d.DatabaseName,
                Size = Amount(d.SizeBytes, Unit.Bytes),
                SizeSort = d.SizeBytes,
                GrowthPerDay = Amount(d.GrowthBytesPerDay, Unit.Bytes),
                GrowthPerDaySort = d.GrowthBytesPerDay,
                SizeIn90Days = Amount(d.SizeIn90DaysBytes, Unit.Bytes),
                SizeIn90DaysSort = d.SizeIn90DaysBytes,
                Says = d.Reason switch
                {
                    PgCapacityReasons.NoLimit => "Growing. A database has no limit of its own.",
                    PgCapacityReasons.NotGrowing => "Not growing.",
                    PgCapacityReasons.GrowthUneven => "Growth is uneven, so there is no size in 90 days.",
                    PgCapacityReasons.TooLittleHistory => "Too little history.",
                    PgCapacityReasons.Stale => "No sample in the last 3 days.",
                    _ => d.Reason,
                },
            });
        }

        if (rows.Count == 0)
        {
            rows.Add(new GrowthRow { Says = section.Sentence });
        }

        if (section.DatabasesLeftOut > 0)
        {
            rows.Add(new GrowthRow { Says = NotListed(section.DatabasesLeftOut, "database") });
        }

        return rows;
    }

    private static ForecastRow Row(
        string resource, Unit unit, string? name, string reason, string sentence, DateTime? date = null, double? daysLeft = null,
        double? used = null, double? limit = null, double? growth = null) => new()
        {
            Resource = PgCapacityWords.Resource(resource),
            Name = name ?? Dash,
            RunsOut = date is { } d ? PgCapacityWords.Day(d) : reason == PgCapacityReasons.MoreThanAYear ? "more than a year" : Dash,
            DateUtc = date,
            DaysLeft = daysLeft is { } days ? days.ToString("N1", CultureInfo.CurrentCulture) : Dash,
            DaysLeftSort = daysLeft,
            Used = Amount(used, unit),
            UsedSort = used,
            Limit = Amount(limit, unit),
            LimitSort = limit,
            GrowthPerDay = Amount(growth, unit),
            GrowthPerDaySort = growth,
            /* The shared sentence carries the date as yyyy-MM-dd, as the MCP tool answers it. */
            Says = date is { } day ? sentence.Replace(day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture), PgCapacityWords.Day(day), StringComparison.Ordinal) : sentence,
        };

    private static void LeftOut(List<ForecastRow> rows, string resource, int count, string noun)
    {
        if (count > 0)
        {
            rows.Add(new ForecastRow { Resource = PgCapacityWords.Resource(resource), Says = NotListed(count, noun) });
        }
    }

    private static string NotListed(int count, string noun) => $"{count} more {noun}{(count == 1 ? " is" : "s are")} not listed.";

    private static string Amount(double? value, Unit unit) => value is not { } v ? Dash : unit switch
    {
        Unit.Bytes => PgDisplay.Bytes((long)v),
        Unit.Percent => v.ToString("0.#", CultureInfo.CurrentCulture) + "%",
        _ => v.ToString(Math.Abs(v - Math.Round(v)) < 0.005 ? "N0" : "N2", CultureInfo.CurrentCulture),
    };
}
