/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Text.Json;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// Serializes a finding's drill-down for persistence (#2060), capped so one pathological drill-down cannot
/// bloat the findings table.
///
/// <para>Each section keeps its first <see cref="MaxRowsPerSection"/> rows (collectors emit worst-first). A payload
/// still over <see cref="MaxSerializedBytes"/> drops whole sections from the end. Any truncation adds a
/// <see cref="TruncationNoteKey"/> entry naming what the cap dropped, so a capped read never passes as complete.</para>
///
/// <para>Values go in as anonymous objects and come back as <see cref="JsonElement"/>s, which the MCP envelope and the
/// alert path's <c>FindingMessageFormatter</c> both handle.</para>
/// </summary>
public static class DrillDownSerializer
{
    /// <summary>Rows kept per drill-down section — collectors emit worst-first, so the head is
    /// the evidence a responder acts on; the tail is bulk.</summary>
    public const int MaxRowsPerSection = 10;

    /// <summary>Upper bound on the persisted JSON, after row-capping — one finding row must never
    /// carry megabytes of drill-down (query texts ride in these rows).</summary>
    public const int MaxSerializedBytes = 64 * 1024;

    /// <summary>The key added to a capped drill-down naming exactly what was dropped.</summary>
    public const string TruncationNoteKey = "_truncation_note";

    /// <summary>
    /// Serializes a drill-down with the caps applied. Null or empty in, null out. Never throws: an unserializable
    /// section is dropped and named in the truncation note.
    /// </summary>
    public static string? Serialize(Dictionary<string, object>? drillDown)
    {
        if (drillDown is null || drillDown.Count == 0)
        {
            return null;
        }

        var capped = new Dictionary<string, object>(StringComparer.Ordinal);
        var dropped = new List<string>();

        foreach (var (key, value) in drillDown)
        {
            if (value is null)
            {
                continue;
            }

            try
            {
                var element = JsonSerializer.SerializeToElement(value);
                if (element.ValueKind == JsonValueKind.Array && element.GetArrayLength() > MaxRowsPerSection)
                {
                    var head = new List<JsonElement>(MaxRowsPerSection);
                    foreach (var item in element.EnumerateArray())
                    {
                        head.Add(item);
                        if (head.Count == MaxRowsPerSection)
                        {
                            break;
                        }
                    }

                    capped[key] = head;
                    dropped.Add($"{key}: kept first {MaxRowsPerSection} of {element.GetArrayLength()} rows");
                }
                else
                {
                    capped[key] = element;
                }
            }
            catch (Exception)
            {
                /* Unserializable section — drop it, keep the rest, say so. */
                dropped.Add($"{key}: unserializable, dropped");
            }
        }

        if (capped.Count == 0)
        {
            return null;
        }

        if (dropped.Count > 0)
        {
            capped[TruncationNoteKey] = string.Join("; ", dropped);
        }

        var json = JsonSerializer.Serialize(capped);

        /* Still over the byte cap after row-capping: drop whole sections from the end until it
           fits, keeping the note current — worst-first ordering means the head sections are the
           ones worth keeping. */
        while (json.Length > MaxSerializedBytes && capped.Count > 1)
        {
            string? last = null;
            foreach (var key in capped.Keys)
            {
                if (!string.Equals(key, TruncationNoteKey, StringComparison.Ordinal))
                {
                    last = key;
                }
            }

            if (last is null)
            {
                break;
            }

            capped.Remove(last);
            dropped.Add($"{last}: dropped for size");
            capped[TruncationNoteKey] = string.Join("; ", dropped);
            json = JsonSerializer.Serialize(capped);
        }

        return json.Length <= MaxSerializedBytes ? json : null;
    }

    /// <summary>
    /// Deserializes a persisted drill-down, with values as <see cref="JsonElement"/>s.
    /// Null, blank or malformed in, null out.
    /// </summary>
    public static Dictionary<string, object>? Deserialize(string? json)
    {
        if (string.IsNullOrWhiteSpace(json))
        {
            return null;
        }

        try
        {
            var element = JsonSerializer.Deserialize<JsonElement>(json);
            if (element.ValueKind != JsonValueKind.Object)
            {
                return null;
            }

            var result = new Dictionary<string, object>(StringComparer.Ordinal);
            foreach (var property in element.EnumerateObject())
            {
                result[property.Name] = property.Value.Clone();
            }

            return result.Count > 0 ? result : null;
        }
        catch (Exception)
        {
            return null;
        }
    }
}
