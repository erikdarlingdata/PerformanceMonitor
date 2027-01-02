/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Diagnostics.CodeAnalysis;
using System.Text.Json;
using System.Text.Json.Nodes;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// The history row both products write when an alert clears (#6003, #6010). The investigation <c>resolved</c>
/// detector (<see cref="InvestigationResolution"/>) reads exactly the members this writes.
/// </summary>
public static class AlertResolutionRecords
{
    /// <summary>The member of a resolution row's <c>context_json</c> that names the metric the row resolves.</summary>
    public const string ResolvesMember = "Resolves";

    /// <summary>The member that names the one subject a resolution row closes (#13440). A row without it closes the whole metric.</summary>
    public const string ResolvesSubjectMember = "ResolvesSubject";

    /// <summary>The member of a fire row's <c>context_json</c> that names the one subject the fire is about (#13440).</summary>
    public const string FiredSubjectMember = "FiredSubject";

    /// <summary>The metric a stored row's <c>context_json</c> says it resolves; null when it names none.</summary>
    public static string? ReadResolves(string? contextJson) => ReadMember(contextJson, ResolvesMember);

    /// <summary>The one subject a stored resolution row closes; null when it closes the whole metric.</summary>
    public static string? ReadResolvesSubject(string? contextJson) => ReadMember(contextJson, ResolvesSubjectMember);

    /// <summary>The database whose alert a stored resolution row closes; null when its subject names no database.</summary>
    public static string? ReadResolvedDatabase(string? contextJson) => ReadResolves(contextJson) switch
    {
        DatabaseStateTokens.MetricName or PostgresAlertEvaluator.IdleInTransactionMetric => ReadResolvesSubject(contextJson),
        ForcePlanTokens.MetricName => ForcePlanTokens.DatabaseOfPlanKey(ReadResolvesSubject(contextJson)),
        _ => null,
    };

    /// <summary>The one subject a stored fire row is about; null when the row names none.</summary>
    public static string? ReadFiredSubject(string? contextJson) => ReadMember(contextJson, FiredSubjectMember);

    private static string? ReadMember(string? contextJson, string name)
    {
        if (string.IsNullOrWhiteSpace(contextJson))
        {
            return null;
        }

        try
        {
            using var document = JsonDocument.Parse(contextJson);
            return document.RootElement.ValueKind == JsonValueKind.Object
                && document.RootElement.TryGetProperty(name, out var member)
                && member.ValueKind == JsonValueKind.String
                    ? member.GetString()
                    : null;
        }
        catch (JsonException)
        {
            /* A context that is not JSON names nothing; the row is stored data, not a store read. */
            return null;
        }
    }

    /// <summary>
    /// Builds a resolved-flavored history row: the resolution title as the metric, <c>resolved</c> as the value,
    /// and a context naming the FIRING metric.
    /// <para>"No send channel" is <see cref="AlertDelivery.NoChannelApplies"/>, not <c>AlertSent: true</c>, so
    /// <c>alert_sent</c> keeps meaning "delivered" in every aggregate.</para>
    /// </summary>
    public static AlertHistoryRecord BuildResolutionRecord(AlertResolution resolution, string? contextJson = null) => new(
        resolution.ServerKey, resolution.ServerName, resolution.Title,
        CurrentValueText: "resolved", ThresholdValueText: "",
        NumericCurrentValue: null, NumericThresholdValue: null,
        Delivery: AlertDelivery.NoChannelApplies(),
        Muted: resolution.EndedLongAgo, DetailText: SensitiveStatements.Text(resolution.Message),
        ContextJson: ResolutionContextJson(contextJson, resolution.MetricName, resolution.Subject));

    /// <summary>
    /// A resolution row's <c>context_json</c>: the caller's context plus <see cref="ResolvesMember"/> naming the
    /// FIRING metric, because the row's <c>metric_name</c> is the resolution title ("CPU Resolved").
    /// A context that is not a JSON object is replaced.
    /// </summary>
    public static string ResolutionContextJson(string? contextJson, string metricName, string? subject = null)
    {
        var node = ObjectOf(contextJson);
        node[ResolvesMember] = metricName;
        if (subject is not null)
        {
            node[ResolvesSubjectMember] = subject;
        }

        return node.ToJsonString();
    }

    /// <summary>A fire row's <c>context_json</c>: the fire's context plus <see cref="FiredSubjectMember"/>, or the context itself
    /// when the fire is about no single subject.</summary>
    [return: NotNullIfNotNull(nameof(subject))]
    public static string? FireContextJson(string? contextJson, string? subject)
    {
        if (subject is null)
        {
            return contextJson;
        }

        var node = ObjectOf(contextJson);
        node[FiredSubjectMember] = subject;
        return node.ToJsonString();
    }

    private static JsonObject ObjectOf(string? contextJson)
    {
        try
        {
            return string.IsNullOrWhiteSpace(contextJson)
                ? new JsonObject()
                : JsonNode.Parse(contextJson) as JsonObject ?? new JsonObject();
        }
        catch (JsonException)
        {
            /* A context that is not JSON is replaced: the caller's text, not a store read. */
            return new JsonObject();
        }
    }
}
