/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using Npgsql;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// How many pooled store connections this viewer seat has, as a runtime fact (#3016). The read-deadline family
/// (<see cref="ViewerCommandDeadlines.FanOutReadSeconds(int)"/>) and the fan-out bound (<see cref="ViewerReadFanOut.MaxConcurrentReads"/>)
/// price contention against the permit count. <see cref="ViewerSettings.ManagedMaxPoolSize"/> applies only to the managed
/// connection string. A bring-your-own <c>postgres.connectionString</c> is used verbatim, so its pool is whatever the operator
/// wrote, or Npgsql's default <see cref="NpgsqlDefaultMaxPoolSize"/>.
/// <para>Process-wide because a seat opens one <c>NpgsqlDataSource</c> (<c>MainWindow.OnLoaded</c> builds the single
/// <see cref="ViewerDataService"/>), which publishes the value from its constructor so the creator of the pool reports its size.</para>
/// <para>Both consumers take a minimum against a width measured at ten, so a pool larger than ten changes nothing and
/// only a smaller configured pool matters. Reads and writes use <see cref="Volatile"/> because the fleet timer and the UI
/// thread both read it. <c>Pooling=false</c> removes the permit ceiling and this reports the nominal maximum, which is fine
/// because <see cref="ViewerReadFanOut.MaxConcurrentReads"/> is then the smaller bound.</para>
/// </summary>
public static class ViewerStorePool
{
    /// <summary>
    /// Npgsql's <c>Max Pool Size</c> default, what a bring-your-own string with no pool size gets. Measured off
    /// <c>NpgsqlConnectionStringBuilder</c> and pinned by
    /// <c>ViewerCommandTimeoutTests.TheEffectivePoolSize_ReadsTheStringNotTheManagedConstant</c>, so a version bump that moves it fails.
    /// </summary>
    public const int NpgsqlDefaultMaxPoolSize = 100;

    /// <summary>
    /// The managed seat's ceiling, also what a process that never published reports, rather than a wider pool it cannot prove.
    /// </summary>
    private static int s_maxPoolSize = ViewerSettings.ManagedMaxPoolSize;

    /// <summary>The effective pool size for this seat's store connection.</summary>
    public static int MaxPoolSize => Volatile.Read(ref s_maxPoolSize);

    /// <summary>
    /// Records the pool size the connection string will get. Called from <see cref="ViewerDataService"/>'s constructor with
    /// the effective string (after the connect-timeout preference), so the published value is the one Npgsql enforces.
    /// </summary>
    internal static void Publish(string? connectionString) =>
        Volatile.Write(ref s_maxPoolSize, MaxPoolSizeOf(connectionString));

    /// <summary>
    /// The pool size a connection string resolves to: the configured value, else <see cref="NpgsqlDefaultMaxPoolSize"/>, else
    /// <see cref="ViewerSettings.ManagedMaxPoolSize"/> when there is no usable string.
    /// <para>Uses Npgsql's builder, not the base <c>DbConnectionStringBuilder</c>: this needs the effective value (defaults,
    /// keyword aliases such as <c>Maximum Pool Size</c>, range validation), where <c>ViewerDataService.StoreHostIsLoopback</c> needs
    /// to know whether a key was present.</para>
    /// <para>An unusable string falls back instead of throwing, so <c>NpgsqlDataSource.Create</c> (one statement later, in a
    /// constructor whose call site does not catch) reports the error the operator needs.</para>
    /// <para>The catch is broad, like <c>ViewerConfigDiagnostics</c>, <c>ViewerCertificateAnchor</c> and
    /// <c>StoreConnectionSelfTest</c>: Npgsql parse failures are not one type. At 10.0.3 a bad value for a known keyword raises
    /// <c>ArgumentException</c> but <c>"====="</c> raises <c>KeyNotFoundException</c>. Both are pinned.</para>
    /// </summary>
    public static int MaxPoolSizeOf(string? connectionString)
    {
        if (string.IsNullOrWhiteSpace(connectionString))
        {
            return ViewerSettings.ManagedMaxPoolSize;
        }

        try
        {
            var configured = new NpgsqlConnectionStringBuilder(connectionString).MaxPoolSize;

            return configured < 1 ? ViewerSettings.ManagedMaxPoolSize : configured;
        }
        catch (Exception)
        {
            return ViewerSettings.ManagedMaxPoolSize;
        }
    }
}
