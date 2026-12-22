/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// Carries on an exception the database a per-database collection fault happened in (#2997), because when every database fails the loop
/// rethrows the first failure and <c>ServerRuntime.ConnectedDatabase</c> would name the wrong one (#5498).
/// <para>It rides on <see cref="Exception.Data"/>, not a wrapper, because classification keys on the exception type and SQLSTATE
/// (<c>PostgresTargetProvider.Classify</c>). An unstamped or non-string payload falls back to what the caller had.</para>
/// </summary>
internal static class CollectorFaultDatabase
{
    /// <summary>The <see cref="Exception.Data"/> key. Named, so a test asserts the same identity the
    /// producer uses rather than retyping the string and proving only its own transcription.</summary>
    internal const string DataKey = "PerformanceMonitor.FaultedDatabase";

    /// <summary>
    /// Records <paramref name="databaseName"/> on <paramref name="exception"/>. Best-effort: an exception
    /// type can make <see cref="Exception.Data"/> read-only, and a lost name must not become a second fault.
    /// </summary>
    internal static void Stamp(Exception? exception, string? databaseName)
    {
        if (exception is null || string.IsNullOrWhiteSpace(databaseName))
        {
            return;
        }

        try
        {
            exception.Data[DataKey] = databaseName;
        }
        catch
        {
            /* Intentionally empty - see the summary. A read-only or fixed-size Data bag costs the message
               its database name and nothing else; throwing here would replace a classified fault with an
               unclassified one, which is the opposite of what this exists to do. */
        }
    }

    /// <summary>
    /// The stamped database, or <paramref name="fallback"/> when the exception carries none - which is the
    /// normal case for every collector that does not fan out per database.
    /// </summary>
    internal static string? For(Exception? exception, string? fallback)
    {
        try
        {
            if (exception?.Data[DataKey] is string stamped && !string.IsNullOrWhiteSpace(stamped))
            {
                return stamped;
            }
        }
        catch
        {
            /* Same reasoning as Stamp: fall back rather than fault while reporting a fault. */
        }

        return fallback;
    }
}
