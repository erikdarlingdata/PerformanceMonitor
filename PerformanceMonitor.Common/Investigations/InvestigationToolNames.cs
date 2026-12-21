/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Common;

/// <summary>
/// #8461: the investigation tools by kind, one list for both apps, so each app's MCP policy builds its gated set from
/// <see cref="StateChanging"/> and treats <see cref="Reads"/> as ordinary reads. A name an app has no tool for is a no-op in its gate.
/// <para>
/// The state-changing tools write investigation state and nothing else. Both apps serve them only with their investigations
/// setting on, the configuration writes off and a usable token, because one token cannot tell an agent from a person. The
/// reads answer in every configuration at the served data-detail level, and an empty list is an answer, not an unknown tool.
/// </para>
/// </summary>
public static class InvestigationToolNames
{
    /// <summary>The tools that change investigation state, served only under the investigations setting.</summary>
    public static readonly IReadOnlySet<string> StateChanging = new HashSet<string>(StringComparer.Ordinal)
    {
        "claim_investigation_request",
        "submit_investigation_report",
        "post_investigation_message",
        "correct_investigation_report",
    };

    /// <summary>The investigation reads, served in every configuration.</summary>
    public static readonly IReadOnlySet<string> Reads = new HashSet<string>(StringComparer.Ordinal)
    {
        "list_investigation_requests",
        "get_investigation_reports",
        "get_investigation_evidence",
        "wait_for_investigation_requests",
    };

    public static bool IsStateChanging(string toolName) => StateChanging.Contains(toolName);

    public static bool IsRead(string toolName) => Reads.Contains(toolName);

    /// <summary>True for a name on either list: an investigation tool whose kind has been decided.</summary>
    public static bool IsPlaced(string toolName) => IsStateChanging(toolName) || IsRead(toolName);
}
