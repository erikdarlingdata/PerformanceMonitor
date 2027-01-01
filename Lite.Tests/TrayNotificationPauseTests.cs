using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Threading;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11889: the tray's Pause notifications holds only tray toasts. The alert is still delivered to its other routes and recorded,
/// the pause ends at the time it names or when Resume is chosen, and "Until Lite restarts" has no end.
/// </summary>
public sealed class TrayNotificationPauseTests
{
    /// <summary>A clock the test moves. Its timers fire from <see cref="Advance"/> when their due time passes, so the pause's expiry timer is testable.</summary>
    private sealed class MovingClock : TimeProvider
    {
        private sealed class FakeTimer(TimerCallback callback, object? state, DateTimeOffset due) : ITimer
        {
            public bool Disposed { get; private set; }
            public DateTimeOffset Due { get; } = due;

            public void Fire() => callback(state);

            public bool Change(TimeSpan dueTime, TimeSpan period) => throw new NotSupportedException();

            public void Dispose() => Disposed = true;

            public ValueTask DisposeAsync()
            {
                Dispose();
                return ValueTask.CompletedTask;
            }
        }

        private readonly List<FakeTimer> _timers = [];
        private DateTimeOffset _now = new(2026, 12, 16, 12, 0, 0, TimeSpan.Zero);

        public override DateTimeOffset GetUtcNow() => _now;

        public override TimeZoneInfo LocalTimeZone => TimeZoneInfo.Utc;

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            var timer = new FakeTimer(callback, state, _now + dueTime);
            _timers.Add(timer);
            return timer;
        }

        public void Advance(TimeSpan by)
        {
            _now += by;
            foreach (var timer in _timers.ToArray())
            {
                if (!timer.Disposed && timer.Due <= _now)
                {
                    timer.Dispose();
                    timer.Fire();
                }
            }
        }

        public DateTimeOffset Now => _now;
    }

    private static void WithTray(Action<SystemTrayService, MovingClock> body) =>
        StaTestThread.Run(() =>
        {
            var clock = new MovingClock();
            using var tray = new SystemTrayService(new Window(), () => { }, null, clock);
            tray.Initialize();
            body(tray, clock);
        });

    /// <summary>Asks the tray to show one toast and says whether the toast delegate ran.</summary>
    private static bool Shown(SystemTrayService tray)
    {
        bool ran = false;
        tray.Toast(() => { ran = true; return true; });
        return ran;
    }

    [Fact]
    public void AnAlertDuringAPause_ShowsNoToast_AndIsStillSentToTheOtherRoutes()
    {
        WithTray((tray, _) =>
        {
            int toasts = 0;
            var sends = new List<bool>();
            var deliverer = new LiteAlertDeliverer(
                (_, _, _, _, _) => tray.Toast(() => { toasts++; return true; }),
                (_, _, _, _, _, _, _, _, _, _, _, trayShown, _, _) =>
                {
                    sends.Add(trayShown);
                    return Task.FromResult<AlertDelivery?>(null);
                },
                _ => null,
                recordHeld: null,
                trayGate: null);
            var outcome = new AlertOutcome("1", "SQL01", "High CPU", "97%", "90%", null, "detail", 97, 90, false, null,
                "Total CPU at 97% (threshold: 90%)");

            tray.NotificationPause.Pause(TimeSpan.FromHours(1));
            deliverer.DeliverAsync(outcome).GetAwaiter().GetResult();

            Assert.Equal(0, toasts);
            Assert.Equal([false], sends);
        });
    }

    [Fact]
    public void APause_EndsAtTheTimeTheTipNames()
    {
        WithTray((tray, clock) =>
        {
            string runningTip = tray.TrayIcon!.ToolTipText;

            tray.NotificationPause.Pause(TimeSpan.FromMinutes(30));
            DateTimeOffset end = clock.Now + TimeSpan.FromMinutes(30);

            Assert.Contains(end.ToString("t"), tray.TrayIcon.ToolTipText);
            Assert.NotEqual(runningTip, tray.TrayIcon.ToolTipText);

            clock.Advance(TimeSpan.FromMinutes(30) - TimeSpan.FromSeconds(1));
            Assert.False(Shown(tray));

            clock.Advance(TimeSpan.FromSeconds(1));
            Assert.True(Shown(tray));
        });
    }

    [Fact]
    public void Resume_EndsThePauseAtOnce_AndPutsTheTipBack()
    {
        WithTray((tray, _) =>
        {
            string runningTip = tray.TrayIcon!.ToolTipText;
            tray.NotificationPause.Pause(TimeSpan.FromHours(4));
            Assert.False(Shown(tray));

            tray.NotificationPause.Resume();

            Assert.True(Shown(tray));
            Assert.Equal(runningTip, tray.TrayIcon.ToolTipText);
        });
    }

    [Fact]
    public void APauseThatRunsOut_PutsTheTipAndTheResumeItemBack()
    {
        WithTray((tray, clock) =>
        {
            var resume = tray.TrayIcon!.ContextMenu!.Items.OfType<MenuItem>().Single(m => (string)m.Header == "Resume _Notifications");
            string runningTip = tray.TrayIcon.ToolTipText;
            Assert.Equal(Visibility.Collapsed, resume.Visibility);

            tray.NotificationPause.Pause(TimeSpan.FromMinutes(30));
            Assert.Equal(Visibility.Visible, resume.Visibility);
            Assert.NotEqual(runningTip, tray.TrayIcon.ToolTipText);

            clock.Advance(TimeSpan.FromMinutes(30));
            Dispatcher.CurrentDispatcher.Invoke(() => { }, DispatcherPriority.Background);

            Assert.Equal(Visibility.Collapsed, resume.Visibility);
            Assert.Equal(runningTip, tray.TrayIcon.ToolTipText);
        });
    }

    [Fact]
    public void UntilLiteRestarts_HasNoEnd()
    {
        WithTray((tray, clock) =>
        {
            tray.NotificationPause.Pause(null);
            clock.Advance(TimeSpan.FromDays(365));

            Assert.False(Shown(tray));
            Assert.Null(tray.NotificationPause.LocalUntil);
        });
    }
}
