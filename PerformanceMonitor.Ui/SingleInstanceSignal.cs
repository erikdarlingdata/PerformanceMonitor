/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;

namespace PerformanceMonitor.Ui
{
    /// <summary>
    /// Cross-process "surface the existing window" channel for a single-instance app (#769, #1050).
    /// The owning instance keeps one of these. A later launch calls <see cref="TrySignal"/> and exits.
    /// The callback runs on the background listener thread, so the owner marshals to its UI thread and restores through
    /// <c>Window.Show()</c>: a raw Win32 <c>ShowWindow(SW_RESTORE)</c> leaves WPF's <c>Visibility.Hidden</c> from a
    /// minimize-to-tray <c>Hide()</c> and the window comes back blank (#1050).
    /// The event is <see cref="EventResetMode.AutoReset"/>, so each launch delivers one restore. Callers MUST dispose on exit.
    /// </summary>
    public sealed class SingleInstanceSignal : IDisposable
    {
        private readonly EventWaitHandle _handle;
        private readonly Thread _listener;
        private readonly Action _onSignal;
        private volatile bool _disposed;

        public SingleInstanceSignal(string eventName, Action onSignal)
        {
            if (string.IsNullOrEmpty(eventName))
                throw new ArgumentException("Event name is required.", nameof(eventName));

            _onSignal = onSignal ?? throw new ArgumentNullException(nameof(onSignal));
            _handle = new EventWaitHandle(false, EventResetMode.AutoReset, eventName);
            _listener = new Thread(ListenLoop)
            {
                IsBackground = true,
                Name = "SingleInstanceSignal"
            };
            _listener.Start();
        }

        /// <summary>
        /// Best-effort wake of a running owner. False when no instance owns <paramref name="eventName"/> or the owner is
        /// starting up or tearing down.
        /// </summary>
        public static bool TrySignal(string eventName)
        {
            try
            {
                if (EventWaitHandle.TryOpenExisting(eventName, out var existing))
                {
                    using (existing)
                        existing.Set();
                    return true;
                }
            }
            catch
            {
                /* Owner is starting up or shutting down — treat as "no one to tell". */
            }

            return false;
        }

        /* Poll with a timeout so the thread can observe _disposed and exit promptly on shutdown,
           instead of blocking forever on a WaitOne that will never be signaled again. A single bad
           callback must not kill the channel, so non-disposal exceptions are swallowed and we keep
           listening. */
        private void ListenLoop()
        {
            while (!_disposed)
            {
                try
                {
                    if (!_handle.WaitOne(500))
                        continue;
                    if (_disposed)
                        return;

                    _onSignal();
                }
                catch (ObjectDisposedException)
                {
                    return;
                }
                catch
                {
                    /* Keep listening — one failed restore shouldn't disable the channel. */
                }
            }
        }

        public void Dispose()
        {
            if (_disposed)
                return;

            _disposed = true;

            /* Nudge the listener out of WaitOne so it sees _disposed now rather than after the poll
               timeout, then wait briefly for it to unwind before disposing the handle it waits on. */
            try { _handle.Set(); }
            catch { /* already disposed */ }

            _listener.Join(TimeSpan.FromSeconds(1));
            _handle.Dispose();
        }
    }
}
