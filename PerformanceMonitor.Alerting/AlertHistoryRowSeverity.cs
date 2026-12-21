/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// The one place an alert-history row's severity is decided for the grids and <c>get_alert_history</c> (#3539 A8e):
/// the tier the alert fired at where the row carries one, else the by-name <see cref="AlertMetricClassifier"/>.
///
/// <para>The name alone misleads: Poison Wait is graded at its fire site (#2711, #3539 A4), so a Warning-graded fire
/// would render red, and a Critical-graded low-disk fire (#1136) would render amber. The tier is read from the
/// context JSON both SKUs already persist (<see cref="AlertContextSerializer.TryReadSeverity"/>), so no column
/// or migration is needed.</para>
///
/// <para>The by-name fallback serves rows with no tier: written before the member existed, fired with no
/// override (the name is the tier), or a resolution row (null context). It must not grade old rows on their
/// stored value, because the value's unit changed under #3539 A4 and the bar it crossed is not in the row.</para>
///
/// <para><see cref="AlertMetricClassifier.IsResolution"/> is a suffix convention, not a tier, and
/// <see cref="AlertMetricClassifier.IsInformational"/> names reports that fire with no override on purpose. Neither
/// is consulted against a persisted tier because neither has one.</para>
/// </summary>
public static class AlertHistoryRowSeverity
{
    /// <summary>
    /// The tier the row fired at, or <c>null</c> when the row carries none. Exposed so a surface can say where its
    /// severity came from (<c>get_alert_history</c>'s <c>severity_source</c>).
    /// </summary>
    public static AlertSeverityLevel? FiredAt(string? contextJson) =>
        AlertContextSerializer.TryReadSeverity(contextJson);

    /// <summary>
    /// True when the row fired Critical, or carries no tier and its name is critical. A row that fired Warning is
    /// never critical, whatever its name says.
    /// </summary>
    public static bool IsCritical(string? metricName, string? contextJson)
    {
        if (AlertMetricClassifier.IsResolution(metricName))
            return false;

        return FiredAt(contextJson) is { } fired
            ? fired == AlertSeverityLevel.Critical
            : AlertMetricClassifier.IsCritical(metricName);
    }

    /// <summary>
    /// True when the row fired Warning, or carries no tier and its name is not a resolution, critical, or deliberate
    /// INFO report. A row with a tier is exactly one of <see cref="IsCritical"/>, <see cref="IsWarning"/> or a resolution.
    /// </summary>
    public static bool IsWarning(string? metricName, string? contextJson)
    {
        if (AlertMetricClassifier.IsResolution(metricName))
            return false;

        return FiredAt(contextJson) is { } fired
            ? fired == AlertSeverityLevel.Warning
            : AlertMetricClassifier.IsWarning(metricName);
    }

    /// <summary>
    /// The row's severity as a word for a grid cell (#10092), so the tint is not the only thing that says it: <c>Critical</c>,
    /// <c>Warning</c>, <c>Info</c> or <c>Resolved</c>, decided by <see cref="Describe"/> like the tint.
    /// </summary>
    public static string Word(string? metricName, string? contextJson) => Describe(metricName, contextJson).Severity switch
    {
        "critical" => "Critical",
        "warning" => "Warning",
        "resolution" => "Resolved",
        _ => "Info",
    };

    /// <summary>The <see cref="Describe"/> source word for a tier read off the row itself.</summary>
    public const string SourceFired = "fired";

    /// <summary>The <see cref="Describe"/> source word for a tier implied by the metric name alone.</summary>
    public const string SourceMetricName = "metric_name";

    /// <summary>
    /// The row's severity for a wire consumer: <c>critical</c>, <c>warning</c>, <c>info</c> or <c>resolution</c>, and its
    /// source, <see cref="SourceFired"/> or <see cref="SourceMetricName"/>. The source is published because the two are not
    /// equally strong evidence: a tier read off the row is what the operator was paged with.
    /// </summary>
    public static (string Severity, string Source) Describe(string? metricName, string? contextJson) =>
        DescribeFired(metricName, FiredAt(contextJson));

    /// <summary>
    /// <see cref="Describe"/> for a caller that already holds the fired tier, so a grouped store read (#8551) applies
    /// the same rule without carrying every row's context JSON.
    /// </summary>
    public static (string Severity, string Source) DescribeFired(string? metricName, AlertSeverityLevel? firedAt)
    {
        if (AlertMetricClassifier.IsResolution(metricName))
            return ("resolution", SourceMetricName);

        if (firedAt is { } fired)
        {
            return (fired == AlertSeverityLevel.Critical ? "critical" : "warning", SourceFired);
        }

        if (AlertMetricClassifier.IsCritical(metricName))
            return ("critical", SourceMetricName);

        if (AlertMetricClassifier.IsInformational(metricName))
            return ("info", SourceMetricName);

        return ("warning", SourceMetricName);
    }
}
