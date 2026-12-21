/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The fleet sweep's cadence knob constants (#3466): the shipped default and both write bounds, named once so the V124 column default, the darling.json seed,
/// the <c>update_alert_settings</c> write bound, the Viewer's Settings gate and Restore-Defaults button, and the worker's read-side clamp all agree (#3060),
/// so no value a writer accepts is one the read-side clamp then rewrites.
/// <para>They live in Storage because the engine is in the Service assembly, which the Viewer cannot reference, and the Viewer needs them (as V119 did for the Retention Held
/// bounds on <see cref="TimescaleSupport"/>). They bound a <c>config_alert_settings</c> column, so the store assembly is where every writer can see them.</para>
/// </summary>
public static class FleetSweepCadence
{
    /// <summary>The shipped cadence: hourly, the spec's own default and the grain the external
    /// evidence-day sweep ran at. Also the V124 column default (restated as a literal there because
    /// a rung is a SQL string, and pinned equal by <c>FleetSweepCadenceKnobRungTests</c>).</summary>
    public const int DefaultIntervalMinutes = 60;

    /// <summary>
    /// The floor. A sweep bands on signal counts aggregated over its span, and below ~15 minutes a span holds too few samples per source for a verdict.
    /// The watch-item bars are counted in sweeps (two consecutive to open, two quiet to close), and 15 minutes is the fastest cadence at which
    /// "two consecutive sweeps" still describes a sustained condition rather than one burst read twice.
    /// </summary>
    public const int IntervalMinutesFloor = 15;

    /// <summary>
    /// The ceiling: one sweep a day. The daily channel rollup is a digest of sweeps, so a rarer sweep leaves it nothing to roll up. It is also the span cap the engine
    /// applies when recovering from downtime, so no sweep claims to summarize a window longer than the slowest configurable cadence.
    /// </summary>
    public const int IntervalMinutesCeiling = 1440;
}
