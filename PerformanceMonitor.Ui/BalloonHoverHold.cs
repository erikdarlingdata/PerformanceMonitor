/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Windows;
using System.Windows.Input;
using System.Windows.Threading;

namespace PerformanceMonitor.Ui
{
    /// <summary>
    /// Keeps a tray card open while a reader is on it, because the balloon's close timer runs on under the pointer.
    /// <see cref="Attach"/> holds it on pointer entry or focus inside, and closes it <c>closeAfter</c> once both leave.
    /// <para>Once the card unloads, the pending close and handlers come off, so a late WPF event (the <c>MouseLeave</c>
    /// after the popup closes) never stops or closes the next toast.</para>
    /// </summary>
    public static class BalloonHoverHold
    {
        /// <param name="card">The balloon control the tray shows.</param>
        /// <param name="closeAfter">How long the card stays after the reader leaves it.</param>
        /// <param name="holdOpen">Stops the tray's close timer.</param>
        /// <param name="close">Closes the balloon.</param>
        /// <param name="startTimer">Starts a timer that runs its callback once after the given time, and stops it
        /// when the result is disposed. Null means a <see cref="DispatcherTimer"/> on the card's dispatcher.</param>
        public static void Attach(FrameworkElement card, TimeSpan closeAfter, Action holdOpen, Action close, Func<TimeSpan, Action, IDisposable>? startTimer = null)
        {
            ArgumentNullException.ThrowIfNull(card);
            ArgumentNullException.ThrowIfNull(holdOpen);
            ArgumentNullException.ThrowIfNull(close);
            startTimer ??= DispatcherOnce;
            IDisposable? pending = null;
            var ended = false;

            void Hold()
            {
                if (ended) return;
                pending?.Dispose();
                pending = null;
                holdOpen();
            }

            void Release()
            {
                if (ended || card.IsMouseOver || card.IsKeyboardFocusWithin) return;
                pending?.Dispose();
                pending = startTimer(closeAfter, () =>
                {
                    pending = null;
                    if (!ended) close();
                });
            }

            MouseEventHandler onEnter = (_, _) => Hold();
            MouseEventHandler onLeave = (_, _) => Release();
            DependencyPropertyChangedEventHandler onFocusWithin = (_, e) =>
            {
                if ((bool)e.NewValue) Hold();
                else Release();
            };
            RoutedEventHandler? onUnloaded = null;
            onUnloaded = (_, _) =>
            {
                ended = true;
                pending?.Dispose();
                pending = null;
                card.MouseEnter -= onEnter;
                card.MouseLeave -= onLeave;
                card.IsKeyboardFocusWithinChanged -= onFocusWithin;
                card.Unloaded -= onUnloaded;
            };

            card.MouseEnter += onEnter;
            card.MouseLeave += onLeave;
            card.IsKeyboardFocusWithinChanged += onFocusWithin;
            card.Unloaded += onUnloaded;
        }

        private static TimerStop DispatcherOnce(TimeSpan after, Action fire)
        {
            var timer = new DispatcherTimer { Interval = after };
            timer.Tick += (_, _) =>
            {
                timer.Stop();
                fire();
            };
            timer.Start();
            return new TimerStop(timer);
        }

        private sealed class TimerStop(DispatcherTimer timer) : IDisposable
        {
            public void Dispose() => timer.Stop();
        }
    }
}
