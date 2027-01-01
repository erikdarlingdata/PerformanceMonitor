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

namespace PerformanceMonitor.Alerting;

/// <summary>
/// What the failed-job alert has already reported for one server: <paramref name="FailureEnd"/> is the latest
/// <see cref="FailedJobInfo.FailureInstant"/> (server-local), <paramref name="InstanceId"/> the highest msdb history row id (0 = not known).
/// </summary>
public readonly record struct FailedJobWatermark(DateTime FailureEnd, int InstanceId = 0)
{
    /// <summary>
    /// How far before <see cref="FailureEnd"/> a higher row id still counts as new: the hour the autumn clock change repeats. The bound
    /// keeps old failures quiet after a failover to another msdb, whose row ids are unrelated.
    /// </summary>
    public const int RepeatedHourMinutes = 60;

    /// <summary>
    /// Whether <paramref name="job"/> has not been reported. msdb keeps only local times, so a failure in the repeated hour can end
    /// "before" a reported one, and only its higher row id shows that it is newer (#14340).
    /// </summary>
    public bool IsNew(FailedJobInfo job, DateTime nowUtc)
        => !IsReportedDateComingNear(job, nowUtc) && (IsAhead(job.FailureInstant, job.UtcOffsetMinutes, nowUtc)
            ? job.InstanceId > InstanceId
            : job.FailureInstant > FailureEnd
              || (InstanceId > 0 && job.InstanceId > InstanceId && job.FailureInstant >= FailureEnd.AddMinutes(-RepeatedHourMinutes)));

    /// <summary>
    /// The watermark moved up to reported failures whose date has come within <see cref="RepeatedHourMinutes"/> of the server's clock, so
    /// that they stay reported once the date passes. Only for a read without a new failure, which the later time could hide.
    /// </summary>
    public FailedJobWatermark PastReportedDates(IReadOnlyCollection<FailedJobInfo> read, DateTime nowUtc)
    {
        var self = this;
        var end = read.Where(j => self.IsReportedDateComingNear(j, nowUtc)).Select(j => j.FailureInstant).Append(FailureEnd).Max();
        return this with { FailureEnd = end };
    }

    /// <summary>
    /// A row at or below the saved id, dated between half and all of <see cref="RepeatedHourMinutes"/> ahead. A nearer date proves nothing:
    /// a slightly fast clock writes it after a failover to an msdb with lower row ids, and then the failure is new.
    /// </summary>
    private bool IsReportedDateComingNear(FailedJobInfo job, DateTime nowUtc)
        => job.InstanceId > 0 && job.InstanceId <= InstanceId
           && IsAhead(job.FailureInstant, job.UtcOffsetMinutes, nowUtc.AddMinutes(-RepeatedHourMinutes / 2.0))
           && !IsAhead(job.FailureInstant, job.UtcOffsetMinutes, nowUtc);

    /// <summary>
    /// Whether a server-local time lies further ahead of the server's clock than a clock change explains. A clock that was wrong, or a
    /// history from another server, leaves such times in msdb, and as a watermark one would hide every failure until its date.
    /// </summary>
    public static bool IsAhead(DateTime serverLocal, int? utcOffsetMinutes, DateTime nowUtc)
        => utcOffsetMinutes is int offset && serverLocal > nowUtc.AddMinutes(offset + RepeatedHourMinutes);

    /// <summary>
    /// The watermark once every new failure in <paramref name="read"/> is reported. The time never moves back, and never to a time that
    /// <see cref="IsAhead"/>. The id comes from the rows read, not from <paramref name="prior"/>, because another msdb can number its rows lower.
    /// </summary>
    public static FailedJobWatermark After(FailedJobWatermark? prior, IReadOnlyCollection<FailedJobInfo> read, DateTime nowUtc)
    {
        var end = read.Max(j => IsAhead(j.FailureInstant, j.UtcOffsetMinutes, nowUtc)
            ? nowUtc.AddMinutes(j.UtcOffsetMinutes!.Value - RepeatedHourMinutes)
            : j.FailureInstant);
        return new FailedJobWatermark(prior is { } p && p.FailureEnd > end ? p.FailureEnd : end, read.Max(j => j.InstanceId));
    }
}
