/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Windows;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11889: the Viewer's tray has the same Pause notifications as Lite's. While it is on, no tray toast is shown, and Resume
/// ends it at once and puts the icon's tip back.
/// </summary>
public sealed class ViewerTrayNotificationPauseTests
{
    private static bool Shown(SystemTrayService tray)
    {
        bool ran = false;
        tray.Toast(() => ran = true);
        return ran;
    }

    [Fact]
    public void AToastDuringAPause_IsNotShown()
    {
        StaTestThread.Run(() =>
        {
            using var tray = new SystemTrayService(new Window(), () => { }, () => true);
            tray.Initialize();

            tray.NotificationPause.Pause(TimeSpan.FromHours(1));

            Assert.False(Shown(tray));
        });
    }

    [Fact]
    public void Resume_ShowsToastsAgain_AndPutsTheTipBack()
    {
        StaTestThread.Run(() =>
        {
            using var tray = new SystemTrayService(new Window(), () => { }, () => true);
            tray.Initialize();
            string runningTip = tray.TrayIcon!.ToolTipText;

            tray.NotificationPause.Pause(TimeSpan.FromHours(4));
            Assert.NotEqual(runningTip, tray.TrayIcon.ToolTipText);

            tray.NotificationPause.Resume();

            Assert.True(Shown(tray));
            Assert.Equal(runningTip, tray.TrayIcon.ToolTipText);
        });
    }
}
