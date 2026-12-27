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
        public decimal? TotalWaitSeconds => Gone(_day.TotalWaitSeconds == 0) ? null : _day.TotalWaitSeconds;

        /// <summary>Null when the store never materialized the day, which is not 0.</summary>
        public long? QueriesStored => Gone((_day.UniqueQueries ?? 0) == 0) ? null : _day.UniqueQueries;
        public string QueriesStoredText => QueriesStored?.ToString("N0", CultureInfo.CurrentCulture)
            ?? (Gone(true) ? string.Empty : "not materialized");

        public long? Blocking => Count(_day.Signals.BlockingEvents);
        public long? PeakBlockMs => Count(_day.PeakBlockMs);
        public long? Deadlocks => Count(_day.Signals.Deadlocks);
        public long? HighCpu => Count(_day.Signals.HighCpuEvents);
        public long? MemoryPressure => Count(_day.Signals.MemoryPressureEvents);
        public long? Alerts => Count(_day.Signals.AlertCount);
        public long? CollectionErrors => Count(_day.Signals.CollectionErrors);

        /// <summary>#13513: the sentence the day detail shows for a day whose counts are in doubt.</summary>
        public string Note => _day.ShortDataNote ?? _day.DataNote ?? string.Empty;

        /* #13513: a 0 on a day whose data was deleted is an absence, so only a value above 0 is shown. */
        private bool Gone(bool isZero) => isZero && (_day.Purged || _day.PastHorizon);
        private long? Count(long count) => Gone(count == 0) ? null : count;
    }
}
