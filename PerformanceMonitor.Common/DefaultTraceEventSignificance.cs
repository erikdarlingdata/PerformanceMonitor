/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Common;

/// <summary>The System-Events category a collected Default Trace event maps to.</summary>
public enum DefaultTraceEventCategory
{
    /// <summary>Data/Log file auto-grow or auto-shrink (user-DB auto-grow/shrink gated to &gt; 1 s; tempdb auto-grows collected at any duration).</summary>
    AutoGrowShrink,

    /// <summary>An error-log write (the one category with a severity floor in the significant set).</summary>
    ErrorLog,

    /// <summary>Schema DDL — Object:Created / Object:Altered / Object:Deleted.</summary>
    SchemaChange,

    /// <summary>Security audit — audit-change / DBCC / alter-trace events.</summary>
    SecurityAudit,

    /// <summary>Server Memory Change.</summary>
    MemoryChange,

    /// <summary>Any collected event that matches none of the known categories (should not occur — the
    /// collector's WHERE only admits the categories above).</summary>
    Other,
}

/// <summary>
/// The significant-set gate for Default Trace events, shared by the viewer's <c>SystemEventSignificance</c> and the MCP
/// <c>get_default_trace_events</c> tool. It lives in Common because the MCP host must not reference the WPF viewer project.
///
/// <para>The collector's own WHERE is the primary filter. The one refinement here is a severity floor on ErrorLog
/// (<see cref="SevereErrorLogMinSeverity"/>), since the trace records every error-log write. Every other collected category
/// is significant as collected.</para>
/// </summary>
public static class DefaultTraceEventSignificance
{
    /// <summary>
    /// Minimum ErrorLog severity to count as significant (16, the general error boundary, 11-15 are user-correctable).
    /// An ErrorLog event with no severity is kept, see <see cref="IsSignificant(DefaultTraceEventCategory, int?)"/>.
    /// </summary>
    public const int SevereErrorLogMinSeverity = 16;

    /// <summary>
    /// Maps a trace event name (<c>sys.trace_events.name</c>) to its category using the patterns the collector's WHERE admits.
    /// Auto-grow and auto-shrink names match by substring ("Data File Auto Grow"), the rest by exact name, ignoring case.
    /// </summary>
    public static DefaultTraceEventCategory Classify(string? eventName)
    {
        if (string.IsNullOrEmpty(eventName))
        {
            return DefaultTraceEventCategory.Other;
        }

        if (Contains(eventName, "Server Memory Change"))
        {
            return DefaultTraceEventCategory.MemoryChange;
        }

        if (Contains(eventName, "Auto Grow") || Contains(eventName, "Auto Shrink"))
        {
            return DefaultTraceEventCategory.AutoGrowShrink;
        }

        if (Equals(eventName, "ErrorLog"))
        {
            return DefaultTraceEventCategory.ErrorLog;
        }

        if (Equals(eventName, "Object:Created")
            || Equals(eventName, "Object:Altered")
            || Equals(eventName, "Object:Deleted"))
        {
            return DefaultTraceEventCategory.SchemaChange;
        }

        if (Equals(eventName, "Audit Change Audit Event")
            || Equals(eventName, "Audit DBCC Event")
            || Equals(eventName, "Audit Server Alter Trace Event"))
        {
            return DefaultTraceEventCategory.SecurityAudit;
        }

        return DefaultTraceEventCategory.Other;
    }

    /// <summary>
    /// Whether a collected event belongs on the significant set. ErrorLog is gated by severity (a null severity is kept).
    /// Every other category, including <see cref="DefaultTraceEventCategory.Other"/>, is significant as collected because the
    /// row already passed the collector's gate.
    /// </summary>
    public static bool IsSignificant(DefaultTraceEventCategory category, int? severity) =>
        category != DefaultTraceEventCategory.ErrorLog
            || severity is null
            || severity.Value >= SevereErrorLogMinSeverity;

    /// <summary>Convenience overload — classifies <paramref name="eventName"/> then applies the severity gate.</summary>
    public static bool IsSignificant(string? eventName, int? severity) =>
        IsSignificant(Classify(eventName), severity);

    private static bool Contains(string value, string token) =>
        value.Contains(token, StringComparison.OrdinalIgnoreCase);

    private static bool Equals(string value, string other) =>
        string.Equals(value, other, StringComparison.OrdinalIgnoreCase);
}
