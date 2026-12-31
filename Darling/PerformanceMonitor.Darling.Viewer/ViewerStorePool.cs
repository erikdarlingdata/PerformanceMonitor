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
/// This viewer seat's store pool size (#3016), which <see cref="ViewerCommandDeadlines.FanOutReadSeconds(int)"/> and
/// <see cref="ViewerReadFanOut.MaxConcurrentReads"/> price contention against.
/// <see cref="ViewerSettings.ManagedMaxPoolSize"/> applies only to the managed string. A bring-your-own string is used
/// verbatim.
/// <para>Process-wide because a seat opens one <c>NpgsqlDataSource</c>, published by <see cref="ViewerDataService"/>'s
/// constructor. Both consumers take a minimum against a fixed width, so only a pool below it matters. <see
/// cref="Volatile"/> because the fleet
/// timer and UI thread both read it. <c>Pooling=false</c> reports the nominal maximum, and the fan-out bound then governs.
/// </para>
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

    /// <summary>The size a <see cref="Scope"/> set for this execution context. Zero means none did.</summary>
    private static readonly AsyncLocal<int> s_scoped = new();

    /// <summary>The effective pool size for this seat's store connection.</summary>
    public static int MaxPoolSize => s_scoped.Value is > 0 and var scoped ? scoped : Volatile.Read(ref s_maxPoolSize);

    /// <summary>
    /// Fixes <see cref="MaxPoolSize"/> for this execution context until disposed, whatever any viewer publishes. Only tests
    /// use it: one test process opens many viewers with different pools, and a seat opens one.
    /// </summary>
    internal static Scope Use(int maxPoolSize) => new(maxPoolSize);

    /// <summary>The lifetime of a size set by <see cref="Use"/>.</summary>
    internal readonly struct Scope : IDisposable
    {
        private readonly int _restore;

        internal Scope(int maxPoolSize)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(maxPoolSize, 1);
            _restore = s_scoped.Value;
            s_scoped.Value = maxPoolSize;
        }

        /// <summary>Puts the enclosing scope's size back, or the published one when there is none.</summary>
        public void Dispose() => s_scoped.Value = _restore;
    }

    /// <summary>
    /// Records the pool size the connection string will get. Called from <see cref="ViewerDataService"/>'s constructor with
    /// the effective string (after the connect-timeout preference), so the published value is the one Npgsql enforces.
    /// </summary>
    internal static void Publish(string? connectionString) =>
        Volatile.Write(ref s_maxPoolSize, MaxPoolSizeOf(connectionString));

    /// <summary>
    /// The configured pool size, else <see cref="NpgsqlDefaultMaxPoolSize"/>, else
    /// <see cref="ViewerSettings.ManagedMaxPoolSize"/> when there is no usable string.
    /// <para>Npgsql's builder, not <c>DbConnectionStringBuilder</c>, for the effective value (defaults, aliases).</para>
    /// <para>An unusable string does not throw, so <c>NpgsqlDataSource.Create</c> reports the error just after.</para>
    /// <para>The catch is broad because Npgsql parse failures are not one type: <c>ArgumentException</c> or
    /// <c>KeyNotFoundException</c>.</para>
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
