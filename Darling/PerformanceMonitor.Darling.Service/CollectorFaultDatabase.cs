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
/// Carries the database a per-database collection fault happened in, on the exception, so a fault handler
/// upstream can name it (#2997).
///
/// <para>A <c>RunsPerDatabase</c> collector opens one connection per database. When every database fails the
/// loop rethrows only the first failure, and <c>ServerRuntime.ConnectedDatabase</c> (stamped once at the initial
/// probe) would name the wrong database for it (#5498).</para>
///
/// <para>It rides on <see cref="Exception.Data"/> and not a wrapper exception because fault classification keys
/// on the exception's type and SQLSTATE (<c>PostgresTargetProvider.Classify</c>), and a wrapper would re-route it.</para>
///
/// <para>Reading is total: an unstamped exception, or one whose payload is not a string, falls back to what the caller had.</para>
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
