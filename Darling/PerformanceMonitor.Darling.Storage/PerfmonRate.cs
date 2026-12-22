// Copyright (c) 2026 Erik Darling, Darling Data LLC
//
// This file is part of the SQL Server Performance Monitor.
//
// Licensed under the MIT License. See LICENSE file in the project root for full license information.

using System;
using System.Collections.Generic;
using System.Linq;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #7565: when <c>perfmon_value_per_second</c> is a true rate. Every instance and server row repeats the sweep interval, so
/// SUM(delta) / SUM(interval) is exact only for one counter, instance and server per series.
/// Custom Views (<see cref="CustomViewValidation"/>) and alert rules (<see cref="CustomAlertRuleDefinition.TryParse"/>)
/// both call <see cref="Error"/>.
/// </summary>
internal static class PerfmonRate
{
    private const string RateKey = "perfmon_value_per_second";

    /// <summary>
    /// The error naming what to add, or null. An <c>eq</c> filter with one literal or variable pins a dimension.
    /// <para>View panel (<paramref name="forAlert"/> false): groupBy also pins, and a server filter, groupBy or declared
    /// <c>server</c> variable pins the server, though a run picking All is not caught (#7565).</para>
    /// <para>Alert: per server, so the server is pinned. A Scalar panel has no groupBy, so only <c>eq</c> pins
    /// counter_name and instance_name.</para>
    /// </summary>
    internal static string? Error(PanelPlan plan, IReadOnlyList<ComposeVariable> variables, string where, bool forAlert = false)
    {
        var role = string.Equals(plan.Measure.Key, RateKey, StringComparison.Ordinal) ? "measure"
            : plan.Overlay is { } overlay && string.Equals(overlay.Measure.Key, RateKey, StringComparison.Ordinal) ? "overlay measure"
            : null;
        if (role is null)
        {
            return null;
        }

        bool Pinned(string dimension) =>
            plan.GroupBy.Any(d => string.Equals(d.Name, dimension, StringComparison.Ordinal))
            || plan.Filters.Any(f => string.Equals(f.Dimension.Name, dimension, StringComparison.Ordinal)
                && f.Op == ComposeFilterOp.Eq
                && (f.Value.IsVariable || f.Value.Literals is { Count: 1 }));

        var fixes = new List<string>();
        if (!Pinned("counter_name"))
        {
            fixes.Add("filter counter_name eq 'Transactions/sec'" + (forAlert ? string.Empty : " (or group by counter_name)"));
        }

        if (!Pinned("instance_name"))
        {
            fixes.Add("filter instance_name eq '_Total'" + (forAlert ? string.Empty : " (or group by instance_name)"));
        }

        if (!forAlert
            && !Pinned(MeasureCatalog.ServerDimensionName)
            && !variables.Any(v => string.Equals(v.Dimension, ComposeVariable.ServerDimension, StringComparison.Ordinal)))
        {
            fixes.Add("filter server eq '<server name>' (or group by server, or declare a server variable)");
        }

        if (fixes.Count == 0)
        {
            return null;
        }

        var scope = forAlert ? "one counter and one instance (the alert is already one server)" : "one counter, one instance and one server per series";
        var cause = forAlert ? "Every instance in a sample repeats the sample interval" : "Every instance and server in a bucket repeats the sample interval";
        return $"{where}: the {role} 'perfmon_value_per_second' is a rate only for {scope}. " +
               $"{cause}, so the rate would read that many times too low. Add: " +
               string.Join("; ", fixes) + ".";
    }
}
