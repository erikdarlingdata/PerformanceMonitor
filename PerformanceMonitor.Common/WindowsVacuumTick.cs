/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Common;

/// <summary>
/// The vacuum cost throttle on a PostgreSQL server that runs on Windows (#11520). The server sleeps a vacuum cost delay with a
/// timer that wakes on the Windows tick, so a delay below one tick sleeps about one tick, 12 to 16 ms. A 2 ms delay per 200 cost
/// units, the PostgreSQL default, then runs at a sixth to a seventh of its nominal 100,000 cost units a second. A delay of
/// <see cref="CostDelayValue"/> with a limit of <see cref="CostLimitValue"/> is the same nominal rate. A 20 ms delay sleeps to the
/// next tick, about 28 ms, so the pair runs at about three quarters of nominal, about five times the real rate of the default.
/// The two values live here and nowhere else: the managed settings file writes them and every text that names the pair reads them.
/// </summary>
public static class WindowsVacuumTick
{
    /// <summary>The setting the managed file writes and the notes name for the sleep between cost budgets.</summary>
    public const string CostDelaySetting = "autovacuum_vacuum_cost_delay";

    /// <summary>The setting the managed file writes and the notes name for the cost budget between sleeps.</summary>
    public const string CostLimitSetting = "autovacuum_vacuum_cost_limit";

    /// <summary>The delay a Windows store runs with, in milliseconds, as a table's reloption takes it (a bare number): a whole tick or more.</summary>
    public const string CostDelayMsText = "20";

    /// <summary>The delay as a server setting takes it: <see cref="CostDelayMsText"/> with its unit.</summary>
    public const string CostDelayValue = CostDelayMsText + "ms";

    /// <summary>The limit that keeps <see cref="CostDelayValue"/> at the same nominal rate as the 2 ms and 200 default. It is not raised
    /// to make up the longer sleep: a server whose timer keeps a 20 ms sleep would then run faster than nominal.</summary>
    public const string CostLimitValue = "2000";

    /// <summary>A delay below this many milliseconds sleeps one timer tick on Windows. A tick is 15.6 ms, and the 2 ms sleeps measured on
    /// Windows servers ran 9 to 17 ms, most of them 12 to 16, so the line is drawn at 16.</summary>
    public const double TickMs = 16;

    /// <summary>The pair as the notes quote it, for an operator to paste.</summary>
    public const string PairText = CostDelaySetting + " = " + CostDelayValue + " and " + CostLimitSetting + " = " + CostLimitValue;

    /// <summary>
    /// The case-insensitive pattern a server's <c>version()</c> text matches on Windows: up to PostgreSQL 16 it reads "compiled by
    /// Visual C++ build", and 17 and later read "on x86_64-windows, compiled by msvc". The same pattern
    /// <c>PgFileSettingsCapability</c> sends to a monitored target.
    /// </summary>
    public const string WindowsVersionPattern = "(windows|visual c[+][+]|msvc|mingw)";

    /// <summary>True when a vacuum cost delay of <paramref name="delayMs"/> is throttled and short enough to sleep a whole tick instead
    /// of its own length. A delay of 0 is unthrottled and sleeps nothing.</summary>
    public static bool SleepsATick(double delayMs) => delayMs > 0 && delayMs < TickMs;

    /// <summary>
    /// The note a store alert or health text carries when the store runs on Windows with a delay below the tick: what the tick does to
    /// the rate and the pair to set. Public text, so no em dash and no semicolon.
    /// </summary>
    public const string StoreNote =
        "On Windows a vacuum cost delay below the timer tick sleeps about one tick, 12 to 16 ms, so autovacuum runs slower than its "
        + "cost limit and delay say. Set " + PairText + " for the same nominal rate. ";

    /// <summary>
    /// The same note for a text that does not know the server's platform or its delay: the condition is in the sentence. Public text,
    /// so no em dash and no semicolon.
    /// </summary>
    public const string ConditionalNote =
        "If the store runs on Windows and autovacuum_vacuum_cost_delay is below 16 ms, the delay sleeps about one timer tick, 12 to 16 ms, "
        + "so autovacuum runs slower than its cost limit and delay say. Set " + PairText + " for the same nominal rate. ";
}
