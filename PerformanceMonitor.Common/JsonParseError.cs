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
/// #9245: the text a person sees when JSON they entered or sent does not parse. System.Text.Json's own message quotes the
/// input from the bad token to the end of the input, and a server list, a settings body or a webhook
/// header can hold a password or a token there. So the answer names where the JSON broke and nothing from the input.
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
    /// #11338: <see cref="JsonNode.Parse(string, JsonNodeOptions?, JsonDocumentOptions)"/> builds an object's properties and
    /// decodes a string only when it is read, so a repeated key or a lone surrogate escape (<c>\ud800</c>) passes the parse and
    /// throws on the first read, as an <see cref="ArgumentException"/> or an <see cref="InvalidOperationException"/>, never a
    /// <see cref="JsonException"/>. True for those two: a caller that reads agent-supplied JSON catches them
    /// (<c>catch (Exception ex) when (JsonParseError.IsLazyReadFault(ex))</c>) and answers with a message, not a tool error.
    /// </summary>
    public static bool IsLazyReadFault(Exception ex) => ex is ArgumentException or InvalidOperationException;

    /// <summary>The sentence for a fault <see cref="IsLazyReadFault"/> accepts, without the input: a repeated key is an
    /// <see cref="ArgumentException"/>, a lone surrogate an <see cref="InvalidOperationException"/>.</summary>
    public static string LazyReadReason(Exception ex) =>
        ex is ArgumentException ? "an object repeats a key" : "a string holds a lone surrogate escape";

    /// <summary>
    /// Reads every property and every string under <paramref name="node"/> now, so a repeated key or a lone surrogate escape
    /// (#11338) shows here and nowhere later. Returns <see cref="LazyReadReason"/>'s sentence for the first one found, or null when
    /// the whole tree reads. A caller that stores, measures or walks the node afterwards calls this first.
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
