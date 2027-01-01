/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using System.Reflection;
using System.Text.Json;
using System.Text.Json.Nodes;
using ModelContextProtocol.Protocol;

namespace PerformanceMonitor.Common;

/// <summary>
/// The largest <c>hours_back</c> a read accepts, as the constant its validator uses (#14513). A read without it accepts up to
/// <see cref="McpHelpers.MaxHoursBack"/>. The range starts the parameter's served description.
/// </summary>
[AttributeUsage(AttributeTargets.Parameter)]
public sealed class HoursBackLimitAttribute(int maxHours) : Attribute
{
    /// <summary>For a read with no upper limit, whose own description says so.</summary>
    public const int None = int.MaxValue;

    private const string Parameter = "hours_back";

    public int MaxHours { get; } = maxHours;

    /// <summary>Starts the served <c>hours_back</c> description of <paramref name="tool"/> with the range <paramref name="method"/> accepts.</summary>
    internal static void Describe(Tool tool, MethodInfo method)
    {
        if (method.GetParameters().FirstOrDefault(p => p.Name == Parameter) is not { } declared)
        {
            return;
        }

        var max = declared.GetCustomAttribute<HoursBackLimitAttribute>()?.MaxHours ?? McpHelpers.MaxHoursBack;
        if (max == None
            || JsonNode.Parse(tool.InputSchema.GetRawText()) is not JsonObject schema
            || schema["properties"]?[Parameter] is not JsonObject parameter)
        {
            return;
        }

        var range = string.Create(CultureInfo.InvariantCulture, $"1-{max}.");
        parameter["description"] = (string?)parameter["description"] is { Length: > 0 } text ? $"{range} {text}" : range;
        tool.InputSchema = JsonSerializer.SerializeToElement(schema);
    }
}
