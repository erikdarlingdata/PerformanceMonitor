/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// One SQL Server poison wait type's accumulated wait over the alert window (#3539), the twin of
/// <see cref="PostgresPoisonWaitAlertInfo"/>, from <see cref="IAlertReadAdapter.GetPoisonWaitAccumulationAsync"/>.
/// <para>The condition is total wait in the window, not one wait's length (<see cref="PoisonWaitEvaluator"/>).</para>
/// </summary>
/// <param name="WaitType">The store's spelling (THREADPOOL / RESOURCE_SEMAPHORE / RESOURCE_SEMAPHORE_QUERY_COMPILE).</param>
/// <param name="AccumulatedWaitMs">SUM of <c>delta_wait_time_ms</c> in the window. A (0, 0) "no delta knowable" row adds
/// nothing, neither wait nor quiet: the evaluator divides by wall clock, not row count.</param>
/// <param name="AccumulatedWaits">SUM of <c>delta_waiting_tasks</c>, display only. Rows with time and no tasks (a wait
/// spanning intervals) are summed, not filtered.</param>
/// <param name="ObservedIntervals">Collector rows for this type in the window. An unobserved type is absent. An empty
/// read is not evidence of quiet, so a standing alert stays open (#3282).</param>
/// <param name="NewestCollectionTime">The newest row's collection_time (collector clock, not the sweep's), so the engine
/// does not re-fire on a window already reported (#2704).</param>
public sealed record PoisonWaitAccumulation(
    string WaitType,
    long AccumulatedWaitMs,
    long AccumulatedWaits,
    long ObservedIntervals,
    DateTime NewestCollectionTime);
