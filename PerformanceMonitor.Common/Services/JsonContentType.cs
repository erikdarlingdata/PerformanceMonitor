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
/// The one Content-Type test every embedded HTTP surface applies to a request that carries a body: Darling's web
/// write routes and both MCP hosts. Authored once so the hosts cannot drift on what counts as JSON.
///
/// <para>PURE (a string in, a bool out), so it unit-tests without a server. A request with a body must carry
/// <c>application/json</c> (a charset parameter is fine). Anything else, or no Content-Type, is answered 415 before a
/// handler runs.</para>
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
