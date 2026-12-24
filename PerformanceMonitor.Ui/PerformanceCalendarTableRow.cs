/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Ui
{
    /// <summary>#12805: one collected day as a row of the calendar's table view.</summary>
    public sealed class PerformanceCalendarTableRow
    {
        private readonly PerformanceCalendarDay _day;

        internal PerformanceCalendarTableRow(PerformanceCalendarDay day) => _day = day;

        public DateTime Date => _day.Date.Date;
        public string DateText => Date.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);
        public DailyHealthBand Band => _day.Band;
        public string BandText => DailyHealthBandCalculator.Label(_day.Band);
        public string TopWaitText => string.IsNullOrEmpty(_day.TopWaitType) ? "--" : _day.TopWaitType;
        public decimal TotalWaitSeconds => _day.TotalWaitSeconds;

        /// <summary>Null when the store never materialized the day, which is not 0.</summary>
        public long? QueriesStored => _day.UniqueQueries;
        public string QueriesStoredText => _day.UniqueQueries?.ToString("N0", CultureInfo.CurrentCulture) ?? "not materialized";

        public long Blocking => _day.Signals.BlockingEvents;
        public long PeakBlockMs => _day.PeakBlockMs;
        public long Deadlocks => _day.Signals.Deadlocks;
        public long HighCpu => _day.Signals.HighCpuEvents;
        public long MemoryPressure => _day.Signals.MemoryPressureEvents;
        public long Alerts => _day.Signals.AlertCount;
        public long CollectionErrors => _day.Signals.CollectionErrors;
    }
}
