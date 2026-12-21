/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Analysis;

/// <summary>
/// #12406: the one rule for "is a freeze due", shared by <c>get_pg_wraparound_risk</c> (the database's <c>freeze_state</c>) and the vacuum advice
/// (<c>freeze_now</c>, per table), so the two reads cannot disagree about one age. PostgreSQL forces no freeze until an age reaches
/// <c>autovacuum_freeze_max_age</c>, so that setting is the threshold.
/// </summary>
public static class PgFreezeState
{
    public const string NotDue = "freeze_not_due";
    public const string SettingNotCollected = "setting_not_collected";
    public const string KeepingUp = "freezing_keeping_up";
    public const string NotFalling = "freeze_due_age_not_falling";

    /// <summary>True when <paramref name="age"/> has reached <paramref name="freezeMaxAge"/>. A setting of 0 or less (none collected) is never due.</summary>
    public static bool IsDue(long age, long freezeMaxAge) => freezeMaxAge > 0 && age >= freezeMaxAge;

    /// <summary>
    /// Whether freezing is keeping up, in three states plus one for a missing setting (#7432).
    /// <para>On a healthy server the current age is nearly always the window peak, so "at the peak" means something only once a freeze is due.
    /// Below the setting: <c>freeze_not_due</c>, keeping-up null. At or above it: an age under the window peak is <c>freezing_keeping_up</c> (true),
    /// and an age equal to the peak is <c>freeze_due_age_not_falling</c> (false). One sample always has peak equal to age, which reads as not falling.
    /// A setting of 0 (none collected) returns <c>setting_not_collected</c>, keeping-up null.</para>
    /// </summary>
    public static (string State, string Text, bool? KeepingUp) Classify(long age, long windowPeak, long freezeMaxAge)
    {
        if (freezeMaxAge <= 0)
        {
            return (SettingNotCollected, "No autovacuum_freeze_max_age was collected, so a freeze cannot be judged", null);
        }

        if (!IsDue(age, freezeMaxAge))
        {
            return (NotDue, "No freeze due yet", null);
        }

        return age < windowPeak
            ? (KeepingUp, "Freezing is keeping up: the age fell in this window", true)
            : (NotFalling, "Freeze due and the age has not fallen in this window", false);
    }
}
