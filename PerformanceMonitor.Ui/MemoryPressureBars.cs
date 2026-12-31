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

namespace PerformanceMonitor.Ui
{
    /// <summary>
    /// #8109: the hour bins and bar geometry of the Memory Pressure Events chart, shared by Lite and the Viewer.
    /// Samples are binned on the display zone's hour, where the axis draws its ticks. Each hour draws SQL Server (process
    /// pressure) left of the midpoint and Operating System (system pressure) right of it, medium under severe. #13512: the
    /// midpoint is that of the part of the hour the axis shows, so an hour cut by either end of the axis has both stacks in view.
    /// </summary>
    public static class MemoryPressureBars
    {
        /// <summary>Each stack's width as a part of its hour's slot (24 minutes of a whole hour).</summary>
        internal const double BarShare = 0.4;

        /// <summary>How far each stack's centre sits from the slot's midpoint, as a part of the slot, so the two stand apart and both lie inside it.</summary>
        internal const double OffsetShare = 0.22;

        /// <summary>
        /// The hours with pressure, oldest first, one per display-zone hour that has a sample. Medium is an indicator of 2 and severe
        /// 3 or more, on each side; a sample with no pressure on a side counts nothing there.
        /// The axis is the one the chart draws, and each hour's slot is its part of it.
        /// </summary>
        public static List<MemoryPressureHour> Place(IEnumerable<(DateTime SampleTimeUtc, int ProcessIndicator, int SystemIndicator)> samples, TimeZoneInfo zone, DateTime axisStartUtc, DateTime axisEndUtc)
        {
            var hours = samples
                .GroupBy(s => HourStartUtc(s.SampleTimeUtc, zone))
                .OrderBy(g => g.Key)
                .ToList();
            /* The range takes in its end, so an event exactly there has an hour that begins where the axis stops. */
            var hourAtEnd = hours.Exists(g => g.Key == axisEndUtc);
            return hours.ConvertAll(g =>
            {
                var (from, to) = Slot(g.Key, axisStartUtc, axisEndUtc, hourAtEnd);
                return new MemoryPressureHour(
                    g.Key,
                    from,
                    to,
                    SqlMedium: g.Count(s => s.ProcessIndicator == 2),
                    SqlSevere: g.Count(s => s.ProcessIndicator >= 3),
                    OsMedium: g.Count(s => s.SystemIndicator == 2),
                    OsSevere: g.Count(s => s.SystemIndicator >= 3));
            });
        }

        /// <summary>The sentence of a chart with no bar: no sample at all, or none that reached an indicator of 2 (the web's words, #13855).</summary>
        public static string EmptyText(int samples) =>
            samples == 0 ? "No memory pressure events in this window." : "No sample in this window reached medium pressure.";

        /// <summary>By a stack's position, the start of the hour it counts, which the hover and the CSV export name (#13821).</summary>
        internal static Dictionary<double, double> HourByPosition(IEnumerable<MemoryPressureHour> hours)
        {
            var times = new Dictionary<double, double>();
            foreach (var hour in hours)
            {
                times[hour.SqlStackPosition] = times[hour.OsStackPosition] = hour.HourStartUtc.ToOADate();
            }

            return times;
        }

        /// <summary>
        /// The part of the axis an hour's stacks share. An hour cut to a sliver by an end of the axis gets a third of an hour (of the axis,
        /// when that is shorter), and its neighbour gives way by the same amount. An hour outside the axis keeps its own place.
        /// </summary>
        private static (DateTime From, DateTime To) Slot(DateTime hourStart, DateTime axisStart, DateTime axisEnd, bool hourAtEnd)
        {
            var hourEnd = hourStart.AddHours(1);
            if (axisEnd <= axisStart || hourEnd <= axisStart || hourStart > axisEnd) return (hourStart, hourEnd);

            var axis = axisEnd - axisStart;
            var least = (axis < TimeSpan.FromHours(1) ? axis : TimeSpan.FromHours(1)) / 3;
            return (Edge(hourStart), Edge(hourEnd));

            DateTime Edge(DateTime at)
            {
                if (at <= axisStart) return axisStart;
                if (at > axisEnd || (at == axisEnd && !hourAtEnd)) return axisEnd;
                return at < axisStart + least ? axisStart + least : at > axisEnd - least ? axisEnd - least : at;
            }
        }

        /// <summary>
        /// The UTC instant at which the display zone's hour holding <paramref name="sampleTimeUtc"/> begins, where that hour's
        /// tick falls on an axis drawn in the zone. Uses the offset at the sample's own instant, so a sample near a
        /// daylight-saving change bins with the offset in force when it was taken.
        /// </summary>
        public static DateTime HourStartUtc(DateTime sampleTimeUtc, TimeZoneInfo zone)
        {
            var utc = DateTime.SpecifyKind(sampleTimeUtc, DateTimeKind.Utc);
            var offset = zone.GetUtcOffset(utc);
            var local = utc + offset;
            var localHour = new DateTime(local.Year, local.Month, local.Day, local.Hour, 0, 0, DateTimeKind.Utc);
            return localHour - offset;
        }
    }

    /// <summary>
    /// One hour of the Memory Pressure Events chart: its counts by side and severity, and where its two stacks are drawn.
    /// <see cref="HourStartUtc"/> is the UTC instant of the display zone's hour boundary, and the slot is the part of the axis
    /// the two stacks share. A stack's position is its centre in OADate days, <see cref="BarSize"/> wide.
    /// </summary>
    public readonly record struct MemoryPressureHour(
        DateTime HourStartUtc, DateTime SlotStartUtc, DateTime SlotEndUtc, int SqlMedium, int SqlSevere, int OsMedium, int OsSevere)
    {
        private double SlotWidth => (SlotEndUtc - SlotStartUtc).TotalDays;

        /// <summary>The width of each stack.</summary>
        public double BarSize => SlotWidth * MemoryPressureBars.BarShare;

        /// <summary>The centre of the SQL Server stack, left of the slot's midpoint.</summary>
        public double SqlStackPosition => SlotStartUtc.ToOADate() + SlotWidth * (0.5 - MemoryPressureBars.OffsetShare);

        /// <summary>The centre of the Operating System stack, right of the slot's midpoint.</summary>
        public double OsStackPosition => SlotStartUtc.ToOADate() + SlotWidth * (0.5 + MemoryPressureBars.OffsetShare);
    }
}
