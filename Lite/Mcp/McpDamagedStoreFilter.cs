/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Mcp;

/// <summary>
/// #12042: when the local database file is damaged, a tool that failed answers with a sentence that names the damaged file and says what to do,
/// in place of the raw "Reached the end of the file" IO error. Every tool catches its own failure into one error envelope
/// (<see cref="McpHelpers.FormatError"/>), so this one filter sees them all. It looks at a call only after the tool returned an error, so a
/// good call pays nothing. The damage itself is found where the DuckDB error is thrown (<see cref="DuckDbInitializer.OnFirstChanceException"/>),
/// before the tool's catch runs.
/// </summary>
internal static class McpDamagedStoreFilter
{
    internal static McpRequestFilter<CallToolRequestParams, CallToolResult> Instance =>
        next => async (request, cancellationToken) =>
        {
            var result = await next(request, cancellationToken).ConfigureAwait(false);
            if (!IsFailureEnvelope(result)
                || request.Services?.GetService(typeof(LocalDataService)) is not LocalDataService data)
            {
                return result;
            }

            var health = data.LocalDatabaseHealth;
            if (health.State != LocalDatabaseState.Damaged)
            {
                return result;
            }

            return DamagedStoreResult(request.Params?.Name ?? "tool", health);
        };

    /// <summary>True for a tool's failure, the <c>error</c> status. A refusal (<c>invalid</c>) is about the request and is left as it is.</summary>
    private static bool IsFailureEnvelope(CallToolResult result) =>
        result.Content.OfType<TextContentBlock>().Any(t => t.Text?.Contains("\"status\":\"error\"", StringComparison.Ordinal) == true);

    /// <summary>The error a tool answers with while the store is damaged.</summary>
    internal static CallToolResult DamagedStoreResult(string tool, LocalDatabaseHealth health) => new()
    {
        Content = new List<ContentBlock>
        {
            new TextContentBlock
            {
                /* FormatError is the one producer of the error envelope, so the damage goes in as the exception's message. */
                Text = McpHelpers.FormatError(tool, new InvalidOperationException(
                    $"Lite's local database file is damaged: {health.DamagedPath}. Collection is stopped and no data can be read. "
                    + "Close Lite, then restore the file from a backup or move it aside so Lite can start a new one.")),
            },
        },
        IsError = true,
    };
}
