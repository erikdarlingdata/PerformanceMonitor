/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Runtime.ExceptionServices;
using System.Threading.Tasks;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// The plan a history window opens for a row (#13520): the row's own plan first, another plan of the same query or procedure only
/// when that one is not found, and which of the two it is.
/// </summary>
internal sealed record HistoryRowPlan(string? PlanXml, bool IsOther)
{
    internal const string OtherPlanText = "the plan for this row was not found, showing another plan instead";

    /// <summary>
    /// <paramref name="fetch"/> reads the plan with the given plan hash or handle, or any plan when it is given null.
    /// <paramref name="rowPlanId"/> is the row's own, empty when the row names none.
    /// A failed read of the row's plan is thrown: it does not mean that the plan is missing.
    /// </summary>
    internal static async Task<HistoryRowPlan> FetchAsync(string? rowPlanId, Func<string?, Task<string?>> fetch)
    {
        if (string.IsNullOrEmpty(rowPlanId))
        {
            return new HistoryRowPlan(await fetch(null), IsOther: false);
        }

        var own = await fetch(rowPlanId);
        if (!string.IsNullOrEmpty(own))
        {
            return new HistoryRowPlan(own, IsOther: false);
        }

        var other = await fetch(null);
        return new HistoryRowPlan(other, IsOther: !string.IsNullOrEmpty(other));
    }

    /// <summary>
    /// The collected plan, else the live one. When the store read fails the live server is still asked. If it gives no plan either, the
    /// failed read is thrown, because nobody knows that the plan is not stored (#13825).
    /// </summary>
    internal static async Task<string?> StoredThenLiveAsync(Func<Task<string?>> stored, Func<Task<string?>> live)
    {
        ExceptionDispatchInfo? failed = null;
        try
        {
            if (await stored() is { Length: > 0 } plan)
            {
                return plan;
            }
        }
        catch (Exception ex)
        {
            failed = ExceptionDispatchInfo.Capture(ex);
            AppLogger.Warn("HistoryRowPlan", $"The stored plan could not be read, the live server is asked: {ex.Message}");
        }

        var livePlan = await live();
        if (string.IsNullOrEmpty(livePlan))
        {
            failed?.Throw();
        }

        return livePlan;
    }
}
