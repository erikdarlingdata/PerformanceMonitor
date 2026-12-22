/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Common;

/// <summary>
/// The one Content-Type test for body-carrying requests on Darling's web write routes and both MCP hosts. PURE.
/// A body needs <c>application/json</c> (a charset parameter is fine). Anything else is answered 415 before a handler runs.
/// </summary>
public static class JsonContentType
{
    /// <summary>
    /// Whether <paramref name="contentType"/> is <c>application/json</c>, ignoring a trailing <c>; charset=...</c> and
    /// case. Null, empty or any other media type (including <c>application/problem+json</c>) is not JSON here.
    /// </summary>
    public static bool IsJson(string? contentType)
    {
        if (string.IsNullOrEmpty(contentType))
        {
            return false;
        }

        var semicolon = contentType.IndexOf(';', StringComparison.Ordinal);
        var mediaType = semicolon >= 0 ? contentType.AsSpan(0, semicolon) : contentType.AsSpan();
        return mediaType.Trim().Equals("application/json", StringComparison.OrdinalIgnoreCase);
    }
}
