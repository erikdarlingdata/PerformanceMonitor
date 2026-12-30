/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Text.Json;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;

namespace PerformanceMonitorLite.Mcp;

/// <summary>
/// Hands an <c>identity_id</c> sent as a JSON number to the tool as its text (#14085). Darling's tools take a number, and the binder
/// refuses one for a text parameter. The digits are copied as sent, because an id is above 2^53.
/// </summary>
internal static class McpIdentityIdFilter
{
    private const string Parameter = "identity_id";

    internal static McpRequestFilter<CallToolRequestParams, CallToolResult> Instance => next => (request, cancellationToken) =>
    {
        if (request.Params?.Arguments is { } arguments && arguments.TryGetValue(Parameter, out var id) && id.ValueKind == JsonValueKind.Number)
        {
            request.Params.Arguments = new Dictionary<string, JsonElement>(arguments)
            {
                [Parameter] = JsonSerializer.SerializeToElement(id.GetRawText()),
            };
        }

        return next(request, cancellationToken);
    };
}
