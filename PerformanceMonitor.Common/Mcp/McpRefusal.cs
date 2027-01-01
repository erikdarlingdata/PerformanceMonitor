/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text.Json;

namespace PerformanceMonitor.Common;

/// <summary>Reads a refused tool call from its answer text, for every place that records how a call ended (#14550).</summary>
public static class McpRefusal
{
    /// <summary>Whether the answer is a refusal: a top-level <c>status</c> of <c>invalid</c> or <c>refused</c>.</summary>
    public static bool IsRefused(string? text)
    {
        if (McpHelpers.IsRefusalEnvelope(text))
        {
            return true;
        }

        /* The word is looked for first, so a data page is not parsed on every read. */
        return text is not null
            && text.Contains("\"refused\"", StringComparison.Ordinal)
            && Read(text, root => root.TryGetProperty("status", out var status) && status.ValueKind == JsonValueKind.String ? status.GetString() : null) == "refused";
    }

    /// <summary>The refused parameter's name (<c>hints.parameter</c>), or null. It can hold text the caller sent (an unknown
    /// argument's name, part of a report), so match it against the tool's own parameters before it is logged.</summary>
    public static string? ParameterOf(string? text) =>
        text is null || !IsRefused(text)
            ? null
            : Read(text, root => root.TryGetProperty("hints", out var hints) && hints.ValueKind == JsonValueKind.Object
                && hints.TryGetProperty("parameter", out var parameter) && parameter.ValueKind == JsonValueKind.String ? parameter.GetString() : null);

    private static string? Read(string text, Func<JsonElement, string?> read)
    {
        if (!text.AsSpan().TrimStart().StartsWith("{".AsSpan(), StringComparison.Ordinal))
        {
            return null;
        }

        try
        {
            using var document = JsonDocument.Parse(text);
            return read(document.RootElement);
        }
        catch (JsonException)
        {
            return null;
        }
    }
}
