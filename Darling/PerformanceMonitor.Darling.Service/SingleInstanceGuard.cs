/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// A system-wide single-instance lock for the Darling service (#1581): a second instance fights the first over the bundled
/// PostgreSQL shared memory and the MCP/web ports. Acquired BEFORE the host runs, and a caller that finds it held logs and exits.
///
/// <para>The name is <see cref="ServiceMutexName"/> in <c>Global\</c>, because the service runs in session 0 and an interactive run
/// does not. Creating it needs <c>SeCreateGlobalPrivilege</c> (the service account and elevated consoles). Tests pass a <c>Local\</c>
/// name.</para>
///
/// <para>An <see cref="AbandonedMutexException"/> (crashed or killed owner) counts as acquired, with <see cref="WasAbandoned"/> set so
/// the caller warns. <see cref="Dispose"/> releases it.</para>
///
/// <para>The CALLER gates it with <c>OperatingSystem.IsWindows()</c>.</para>
/// </summary>
internal sealed class SingleInstanceGuard : IDisposable
{
    /// <summary>The production mutex name — <c>Global\</c> so it spans sessions (service in session 0 vs an
    /// interactive user-session invocation). Pinned by test.</summary>
    internal const string ServiceMutexName = @"Global\PerformanceMonitorDarlingService";

    private Mutex? _mutex;
    private bool _owns;
    private bool _disposed;

    private SingleInstanceGuard()
    {
    }

    /// <summary>True when this process acquired the single-instance slot and should proceed with startup;
    /// false when another instance already holds it and the caller must exit without starting.</summary>
    public bool Owns => _owns;

    /// <summary>True when the slot was acquired from a previous instance that left the mutex abandoned (it
    /// crashed / was killed without releasing) — the caller should log a warning but proceed.</summary>
    public bool WasAbandoned { get; private set; }

    /// <summary>
    /// Attempts to become the single running instance under <paramref name="mutexName"/>. It never throws for the expected
    /// "already held" or "abandoned" outcomes, so inspect <see cref="Owns"/> and <see cref="WasAbandoned"/>. Pair it with
    /// <see cref="Dispose"/> on the SAME thread (a mutex has thread affinity), which the caller satisfies by disposing in the
    /// finally around the blocking <c>host.Run()</c>.
    /// </summary>
    public static SingleInstanceGuard TryAcquire(string mutexName)
    {
        var guard = new SingleInstanceGuard();
        guard._mutex = new Mutex(initiallyOwned: false, mutexName);
        try
        {
            /* WaitOne(0): take the mutex if free, otherwise return false immediately (another instance holds
               it) — never block. */
            guard._owns = guard._mutex.WaitOne(TimeSpan.Zero, exitContext: false);
        }
        catch (AbandonedMutexException)
        {
            /* A previous owner died without releasing — WaitOne throws but we NOW hold it. */
            guard._owns = true;
            guard.WasAbandoned = true;
        }

        if (!guard._owns)
        {
            /* We never owned it — dispose our handle now (nothing to release). */
            guard._mutex.Dispose();
            guard._mutex = null;
        }

        return guard;
    }

    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;

        if (_mutex is null)
        {
            return;
        }

        if (_owns)
        {
            /* ReleaseMutex must run on the acquiring thread; the caller disposes on the same (main) thread it
               acquired on. Swallow the rare not-held/wrong-thread case on an abnormal exit path. */
            try
            {
                _mutex.ReleaseMutex();
            }
            catch (ApplicationException)
            {
            }
        }

        _mutex.Dispose();
        _mutex = null;
    }
}
