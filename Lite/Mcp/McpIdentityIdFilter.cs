/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Text.Json;
using System.Threading.Tasks;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Mcp;

/// <summary>
/// Hands an <c>identity_id</c> sent as a JSON number to the tool as its text (#14085). Darling's tools take a number, and the binder
/// refuses one for a text parameter. A larger number than a double holds exactly is refused, because it can name another mark.
/// </summary>
internal static class McpIdentityIdFilter
{
    private const string Parameter = "identity_id";
    private const double MaxExact = 9007199254740991;

    internal static McpRequestFilter<CallToolRequestParams, CallToolResult> Instance => next => (request, cancellationToken) =>
    {
        if (request.Params?.Arguments is { } arguments && arguments.TryGetValue(Parameter, out var id) && id.ValueKind == JsonValueKind.Number)
        {
            if (!id.TryGetDouble(out var number) || number > MaxExact)
            {
                return ValueTask.FromResult(new CallToolResult
                {
                    Content =
                    [
                        new TextContentBlock
                        {
                            Text = McpHelpers.Refusal(Parameter, "Send identity_id as a string, exactly as the read tools show it. A JSON number above 9007199254740991 can lose its last digits and name another identity. Nothing was changed."),
                        },
                    ],
                    IsError = true,
                });
            }

            request.Params.Arguments = new Dictionary<string, JsonElement>(arguments)
            {
                [Parameter] = JsonSerializer.SerializeToElement(id.GetRawText()),
            };
        }

        return next(request, cancellationToken);
    };
}
