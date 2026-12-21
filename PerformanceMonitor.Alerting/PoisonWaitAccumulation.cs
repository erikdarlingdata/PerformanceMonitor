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
/// One SQL Server poison wait type's accumulated wait over the alert's window (#3539), the twin of
/// <see cref="PostgresPoisonWaitAlertInfo"/>, handed to the engine by <see cref="IAlertReadAdapter.GetPoisonWaitAccumulationAsync"/>.
/// <para>An accumulation: the condition is how much wait piled up across the window, not how long one wait lasted. One
/// 600 ms wait is not an incident and 700 tasks averaging 8 ms is (see <see cref="PoisonWaitEvaluator"/>).</para>
/// </summary>
/// <param name="WaitType">The wait type, in the store's own spelling (THREADPOOL / RESOURCE_SEMAPHORE /
/// RESOURCE_SEMAPHORE_QUERY_COMPILE).</param>
/// <param name="AccumulatedWaitMs">SUM of <c>delta_wait_time_ms</c> across every collector row inside the window.
/// A (0, 0) row, the delta calculator's "no delta is knowable" marker, contributes nothing: it is neither wait nor
/// quiet, because the evaluator divides by the window's wall clock, never a row count.</param>
/// <param name="AccumulatedWaits">SUM of <c>delta_waiting_tasks</c> across the same rows, the waits that completed in
/// the window. Display only. Rows with time and no tasks (a task still waiting across an interval boundary) are
/// evidence and are summed, not filtered.</param>
/// <param name="ObservedIntervals">How many collector rows for this wait type fell inside the window. An unobserved type
/// is absent from the read, and an empty list means the collector produced nothing. An absent measurement is not
/// evidence of quiet, so the engine holds a standing alert open (the #3282 rule for CPU).</param>
/// <param name="NewestCollectionTime">The newest contributing row's own collection_time (the collector's clock, not the
/// sweep's), so the engine does not re-fire on a window it already reported (the #2704 guard).</param>
public sealed record PoisonWaitAccumulation(
    string WaitType,
    long AccumulatedWaitMs,
    long AccumulatedWaits,
    long ObservedIntervals,
    DateTime NewestCollectionTime);
