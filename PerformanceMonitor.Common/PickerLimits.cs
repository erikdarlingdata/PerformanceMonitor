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

namespace PerformanceMonitor.Common
{
    /// <summary>How many series each chart picker draws (#13801): one number for the text, the tick boxes and the read, in both apps.</summary>
    public static class PickerLimits
    {
        public const int WaitTypes = 30;
        public const int MemoryClerks = 20;
        public const int PerfmonCounters = 12;

        /// <summary>True when a further tick is not taken. <paramref name="otherTicked"/> leaves out the box just ticked.</summary>
        public static bool Refuses(int otherTicked, int limit) => otherTicked >= limit;

        /// <summary>The picker's count line. <paramref name="notTicked"/> counts what a pack or Select All left unticked.</summary>
        public static string CountText(int ticked, int limit, int notTicked = 0)
        {
            if (ticked > limit) return $"{limit} of {ticked} ticked drawn (limit {limit})";
            var full = ticked == limit ? ", untick one first" : "";
            if (notTicked > 0) return $"{ticked} of {limit} selected, {notTicked} more not ticked{full}";
            return ticked == limit ? $"{limit} of {limit}{full}" : $"{ticked} / {limit} selected";
        }

        public const string NoWaitIntervalLead = "No measured interval in this range";
        public const string NoCounterValueLead = "No rate or value to draw in this range";
        /// <summary>The Perfmon chart's sentence when rows are stored and none of them makes a line.</summary>
        public const string NoCounterLineText = "No line to draw in this range";

        /// <summary>The note under a picker that names the ticked items with no line (#13813): three names, then a count. Empty for none.</summary>
        public static string NoLineNote(string lead, IReadOnlyList<string> names)
        {
            if (names.Count == 0) return "";
            var more = names.Count > 3 ? $" and {names.Count - 3} more" : "";
            return $"{lead}: {string.Join(", ", names.Take(3))}{more}.";
        }

        /// <summary>The ticked items to draw, in their own order: at most <paramref name="limit"/>, the largest by <paramref name="largestFirst"/>.</summary>
        public static List<T> Drawn<T>(IEnumerable<T> ticked, Func<T, string> name, IReadOnlyList<string> largestFirst, int limit)
        {
            var all = ticked.ToList();
            if (all.Count <= limit) return all;

            var rank = new Dictionary<string, int>(StringComparer.Ordinal);
            for (int i = 0; i < largestFirst.Count; i++) rank.TryAdd(largestFirst[i], i);

            var kept = all.OrderBy(x => rank.TryGetValue(name(x), out var r) ? r : int.MaxValue).Take(limit).ToHashSet();
            return all.Where(kept.Contains).ToList();
        }
    }
}
