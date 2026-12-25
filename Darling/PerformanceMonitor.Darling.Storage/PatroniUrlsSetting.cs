/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>The rules for a server's Patroni addresses (#12875). The store CHECK on the column bounds the length only.</summary>
public static class PatroniUrlsSetting
{
    /// <summary>The most addresses one server takes.</summary>
    public const int MaxAddresses = 5;

    /// <summary>The longest stored value, in characters.</summary>
    public const int MaxLength = 1000;

    public const string NeedsPostgresMessage = "patroni_urls is for PostgreSQL servers only.";

    public const string InvalidMessage =
        "patroni_urls takes 1 to 5 addresses such as https://pg1:8008, separated by commas, with no path, user name or password.";

    /// <summary>Trims each address and joins them with ", ". Blank is null ("not set").</summary>
    public static string? Normalize(string? value)
    {
        if (string.IsNullOrWhiteSpace(value))
        {
            return null;
        }

        var joined = string.Join(", ", Split(value));

        /* Separators alone stay as written, so Validate refuses them instead of reading them as not set. */
        return joined.Length > 0 ? joined : value.Trim();
    }

    /// <summary>
    /// 1 to <see cref="MaxAddresses"/> absolute http or https base addresses separated by commas, or null when the text holds anything else
    /// (no path, query or user name, and no link-local or cloud instance address).
    /// </summary>
    public static IReadOnlyList<Uri>? Parse(string? text)
    {
        var parts = Split(text);
        if (parts.Length is < 1 or > MaxAddresses)
        {
            return null;
        }

        var addresses = new List<Uri>(parts.Length);
        foreach (var part in parts)
        {
            if (WebhookUrlShape.TryParse(part, out var address) != WebhookUrlShape.Problem.None
                || address!.PathAndQuery != "/" || address.Fragment.Length > 0)
            {
                return null;
            }

            addresses.Add(address);
        }

        return addresses;
    }

    /// <summary>One sentence saying what is wrong, or null when the value is fine or not set.</summary>
    public static string? Validate(string? text, bool isPostgres)
    {
        var value = Normalize(text);
        if (value is null)
        {
            return null;
        }

        if (!isPostgres)
        {
            return NeedsPostgresMessage;
        }

        return value.Length > MaxLength || Parse(value) is null ? InvalidMessage : null;
    }

    private static string[] Split(string? text) =>
        (text ?? string.Empty).Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
}
