/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace PerformanceMonitor.Common;

/// <summary>
/// #11216: writes a <c>DateTime</c> payload property as a UTC instant ending in Z through
/// <see cref="McpHelpers.FormatUtcInstant(DateTime)"/>. A reply model that System.Text.Json serializes straight from a
/// stored <c>DateTime</c> (Kind=Unspecified) has no zone in its text, so this puts the same formatter on those properties
/// that the hand-built replies use. Reading parses the text back to an instant.
/// </summary>
internal sealed class UtcInstantJsonConverter : JsonConverter<DateTime>
{
    public override DateTime Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options) => reader.GetDateTime();

    public override void Write(Utf8JsonWriter writer, DateTime value, JsonSerializerOptions options) =>
        writer.WriteStringValue(McpHelpers.FormatUtcInstant(value));
}

/// <summary>The nullable twin of <see cref="UtcInstantJsonConverter"/>: a null property writes null.</summary>
internal sealed class NullableUtcInstantJsonConverter : JsonConverter<DateTime?>
{
    public override DateTime? Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options) =>
        reader.TokenType == JsonTokenType.Null ? null : reader.GetDateTime();

    public override void Write(Utf8JsonWriter writer, DateTime? value, JsonSerializerOptions options)
    {
        if (value is DateTime instant)
        {
            writer.WriteStringValue(McpHelpers.FormatUtcInstant(instant));
        }
        else
        {
            writer.WriteNullValue();
        }
    }
}
