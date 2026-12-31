/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.Json;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>What <c>/patroni</c> says about the node that answered.</summary>
internal sealed record PatroniNode(string Scope, string? SystemIdentifier, string? Version);

/// <summary>Reads named fields out of Patroni's answers. A field of the wrong type is null, and server text is cleaned.</summary>
internal static class PatroniParsing
{
    internal const int MaxTextLength = 256;

    internal const int MaxMembers = 100;

    internal const int MaxHistoryRows = 10_000;

    internal static JsonDocument? TryParse(byte[] body, int maxDepth)
    {
        try
        {
            return JsonDocument.Parse(body, new JsonDocumentOptions { MaxDepth = maxDepth });
        }
        catch (JsonException)
        {
            return null;
        }
    }

    /// <summary>Null when the body is not a JSON object with a <c>patroni.scope</c>.</summary>
    internal static PatroniNode? Node(byte[] body, int maxDepth)
    {
        using var document = TryParse(body, maxDepth);
        if (document is null || Field(document.RootElement, "patroni") is not { } patroni)
        {
            return null;
        }

        var scope = Text(patroni, "scope");
        var identifier = Text(document.RootElement, "database_system_identifier");
        return string.IsNullOrEmpty(scope)
            ? null
            : new PatroniNode(scope, string.IsNullOrEmpty(identifier) ? null : identifier, Text(patroni, "version"));
    }

    internal static PatroniClusterResult Cluster(JsonElement root)
    {
        List<PatroniMember>? members = null;
        var cut = false;
        if (Field(root, "members") is { ValueKind: JsonValueKind.Array } list)
        {
            var objects = list.EnumerateArray().Where(m => m.ValueKind == JsonValueKind.Object).ToList();
            cut = objects.Count > MaxMembers;
            members = objects.Take(MaxMembers)
                .Select(m => new PatroniMember(
                    Text(m, "name"), Text(m, "role"), Text(m, "state"), Count(Field(m, "timeline")),
                    Count(Field(m, "lag")), Count(Field(m, "receive_lag")), Count(Field(m, "replay_lag"))))
                .ToList();
        }

        /* Patroni sends "pause" only when the cluster is paused. */
        bool? paused = Field(root, "pause") is not { } pause
            ? false
            : pause.ValueKind is JsonValueKind.True or JsonValueKind.False ? pause.GetBoolean() : null;

        return new PatroniClusterResult { Paused = paused, Members = members, MembersCut = cut };
    }

    /// <summary>Patroni lists the oldest first, so a long history keeps its last rows.</summary>
    internal static PatroniHistoryResult History(JsonElement root)
    {
        var lines = root.EnumerateArray().Where(l => l.ValueKind == JsonValueKind.Array).ToList();
        var rows = lines.Skip(Math.Max(0, lines.Count - MaxHistoryRows))
            .Select(line =>
            {
                JsonElement? At(int index) => index < line.GetArrayLength() ? line[index] : null;
                return new PatroniHistoryRow(Count(At(0)), Count(At(1)), Text(At(2)), Time(At(3)), Text(At(4)));
            })
            .ToList();

        return new PatroniHistoryResult { Rows = rows, RowsCut = lines.Count > MaxHistoryRows };
    }

    private static JsonElement? Field(JsonElement parent, string name) =>
        parent.ValueKind == JsonValueKind.Object && parent.TryGetProperty(name, out var value) ? value : null;

    private static string? Text(JsonElement parent, string name) => Text(Field(parent, name));

    private static string? Text(JsonElement? value) =>
        value is { ValueKind: JsonValueKind.String } text
            ? DarlingServerConnector.CleanServerText(text.GetString(), MaxTextLength)
            : null;

    /// <summary>A whole number of 0 or more. "unknown", a negative and a fraction are all null.</summary>
    private static long? Count(JsonElement? value) =>
        value is { ValueKind: JsonValueKind.Number } number && number.TryGetInt64(out var count) && count >= 0 ? count : null;

    private static DateTime? Time(JsonElement? value) =>
        value is { ValueKind: JsonValueKind.String } text
        && DateTimeOffset.TryParse(text.GetString(), CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal, out var time)
            ? time.UtcDateTime
            : null;
}
