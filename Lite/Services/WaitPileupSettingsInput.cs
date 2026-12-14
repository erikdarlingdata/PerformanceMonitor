/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Globalization;
using PerformanceMonitor.Alerting;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// Validates the Settings window's Wait Pile-up boxes (#10153): the two bars as a pair and the window. The rules are the ones
/// <see cref="WaitPileupEvaluator.ClampBars"/> and <see cref="WaitPileupEvaluator.ClampWindow"/> apply when the engine reads the
/// settings, but a bad value is refused with a message instead of clamped, so the stored values are the ones the operator typed
/// (the <see cref="RunnableQueueBarsInput"/> rule). Pure, so the rules are testable without a WPF window.
/// </summary>
internal static class WaitPileupSettingsInput
{
    internal const string WarningInvalidMessage =
        "Wait pile-up warning bar must be a whole number of at least 1 (requests on one wait type).";

    internal const string CriticalInvalidMessage =
        "Wait pile-up critical bar must be a whole number of at least 1 (requests on one wait type).";

    internal const string CriticalBelowWarningMessage =
        "Wait pile-up critical bar must be at least the warning bar.";

    internal static readonly string WindowInvalidMessage = string.Create(CultureInfo.InvariantCulture,
        $"Wait pile-up window must be a whole number of minutes from {WaitPileupEvaluator.MinWindowMinutes} to {WaitPileupEvaluator.MaxWindowMinutes}.");

    /// <summary>
    /// Parses and checks the two bars. <paramref name="errors"/> receives one message per problem; the returned bars are
    /// meaningful only when it comes back empty.
    /// </summary>
    internal static (int Warning, int Critical) ValidateBars(string? warningText, string? criticalText, List<string> errors)
    {
        var warningOk = int.TryParse(warningText, NumberStyles.Integer, CultureInfo.CurrentCulture, out var warning) && warning >= 1;
        var criticalOk = int.TryParse(criticalText, NumberStyles.Integer, CultureInfo.CurrentCulture, out var critical) && critical >= 1;

        if (!warningOk)
        {
            errors.Add(WarningInvalidMessage);
        }
        if (!criticalOk)
        {
            errors.Add(CriticalInvalidMessage);
        }
        if (warningOk && criticalOk && critical < warning)
        {
            errors.Add(CriticalBelowWarningMessage);
        }

        return (warning, critical);
    }

    /// <summary>Parses and checks the window box; the value is meaningful only when no message was added.</summary>
    internal static int ValidateWindow(string? windowText, List<string> errors)
    {
        if (int.TryParse(windowText, NumberStyles.Integer, CultureInfo.CurrentCulture, out var window)
            && window >= WaitPileupEvaluator.MinWindowMinutes
            && window <= WaitPileupEvaluator.MaxWindowMinutes)
        {
            return window;
        }

        errors.Add(WindowInvalidMessage);
        return window;
    }
}
