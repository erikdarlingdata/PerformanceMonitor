/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Opt-in contract (#4487) for a collector definition whose batch can re-deliver rows the store already holds under
/// the same natural key. job_history's failback lookback is the case: a target that fails over away from an epoch and
/// back re-reads up to <see cref="JobHistoryCollector.FailbackLookbackDays"/> days of already-stored rows, so the
/// numeric watermark alone cannot prevent a duplicate. The host reads the batch's natural keys back from the store
/// once, before the write, and calls <see cref="DropAlreadyStored"/>.
/// </summary>
public interface INaturalKeyDedupedCollector<TRow>
{
    /// <summary>
    /// The natural key's column names, in the order <see cref="GetNaturalKey"/> returns them, without server_id (the host's
    /// stored-key read scopes to it). Documentation and pin value only, because the host's SQL names the columns itself.
    /// </summary>
    IReadOnlyList<string> NaturalKeyColumns { get; }

    /// <summary>Extracts one row's natural key (excluding server_id).</summary>
    (long InstanceId, string JobId, int StepId, DateTime RunDateTime) GetNaturalKey(TRow row);

    /// <summary>
    /// Pure: the rows of <paramref name="rows"/> whose <see cref="GetNaturalKey"/> is NOT a member of
    /// <paramref name="storedKeys"/>, in the same relative order. Mutates neither argument.
    /// </summary>
    List<TRow> DropAlreadyStored(
        List<TRow> rows,
        IReadOnlySet<(long InstanceId, string JobId, int StepId, DateTime RunDateTime)> storedKeys);

    /// <summary>
    /// Corrects what <c>ReadAsync</c> measured from the whole batch, given <paramref name="unstoredRows"/>, the result of
    /// <see cref="DropAlreadyStored"/>. The host calls it once per batch, also when no row is left.
    /// </summary>
    void MeasureUnstored(List<TRow> unstoredRows, CollectorContext context);
}
