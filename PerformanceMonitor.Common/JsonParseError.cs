/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace PerformanceMonitor.Common;

/// <summary>
/// #9245: the text shown when JSON a person entered or sent does not parse. System.Text.Json's own message quotes the input
/// from the bad token on, and a server list, settings body or webhook header can hold a password or token there. This
/// answer names where the JSON broke and nothing from the input.
/// </summary>
public static class JsonParseError
{
    /// <summary>"{what} is not valid JSON (line L, byte B)." with the position counted from 1, as a person reads it.
    /// An exception with no position gives "{what} is not valid JSON."</summary>
    public static string Describe(string what, JsonException ex) => what + " is " + Bare(ex);

    /// <summary>"not valid JSON (line L, byte B)." for a caller that adds the field name itself, or "not valid JSON."
    /// when the exception has no position.</summary>
    public static string Bare(JsonException ex)
    {
        if (ex.LineNumber is not long line || ex.BytePositionInLine is not long column)
        {
            return "not valid JSON.";
        }

        return string.Create(CultureInfo.InvariantCulture, $"not valid JSON (line {line + 1}, byte {column + 1}).");
    }

    /// <summary>
    /// #11338: <see cref="JsonNode.Parse(string, JsonNodeOptions?, JsonDocumentOptions)"/> decodes an object's properties and strings
    /// only when read, so a repeated key or a lone surrogate escape (<c>\ud800</c>) passes the parse and throws on the first read
    /// as an <see cref="ArgumentException"/> or <see cref="InvalidOperationException"/>, never a <see cref="JsonException"/>.
    /// True for those two, so a caller reading agent-supplied JSON can catch them with a filter.
    /// </summary>
    public static bool IsLazyReadFault(Exception ex) => ex is ArgumentException or InvalidOperationException;

    /// <summary>The sentence for a fault <see cref="IsLazyReadFault"/> accepts, without the input: a repeated key is an
    /// <see cref="ArgumentException"/>, a lone surrogate an <see cref="InvalidOperationException"/>.</summary>
    public static string LazyReadReason(Exception ex) =>
        ex is ArgumentException ? "an object repeats a key" : "a string holds a lone surrogate escape";

    /// <summary>
    /// Reads every property and string under <paramref name="node"/> now, so a repeated key or lone surrogate escape (#11338)
    /// shows here. Returns <see cref="LazyReadReason"/>'s sentence for the first one found, or null when the tree reads.
    /// </summary>
    public static string? UnreadableReason(JsonNode? node)
    {
        try
        {
            ReadAll(node);
            return null;
        }
        catch (Exception ex) when (IsLazyReadFault(ex))
        {
            return LazyReadReason(ex);
        }
    }

    private static void ReadAll(JsonNode? node)
    {
        switch (node)
        {
            case JsonObject o:
                foreach (var property in o)
                {
                    ReadAll(property.Value);
                }

                break;
            case JsonArray a:
                foreach (var item in a)
                {
                    ReadAll(item);
                }

                break;
            case JsonValue v when v.GetValueKind() == JsonValueKind.String:
                _ = v.GetValue<string>();
                break;
        }
    }
}
