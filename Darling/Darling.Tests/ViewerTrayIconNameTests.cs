/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Windows;
using Hardcodet.Wpf.TaskbarNotification;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #9892, #9992: the shell names the Viewer's tray icon with the standard tip it shows for it, and a screen reader or a UI Automation
/// search by name reads nothing else. The icon carries its sentence in <c>TaskbarIcon.ToolTipText</c>, and what the tray library
/// hands the shell is that sentence as a tip the shell shows, with no styled popup beside it.
/// </summary>
public sealed class ViewerTrayIconNameTests
{
    [Fact]
    public void TheIcon_IsNamedWithItsTipSentence()
    {
        StaTestThread.Run(() =>
        {
            using var tray = new SystemTrayService(new Window(), () => { }, () => true);
            tray.Initialize();

            var icon = Assert.IsAssignableFrom<TaskbarIcon>(tray.TrayIcon);

            Assert.False(string.IsNullOrWhiteSpace(icon.ToolTipText));
        });
    }

    [Fact]
    public void ASecondInitialize_NamesTheNewIconToo()
    {
        StaTestThread.Run(() =>
        {
            using var tray = new SystemTrayService(new Window(), () => { }, () => true);
            tray.Initialize();
            string first = tray.TrayIcon!.ToolTipText;

            tray.Initialize();

            Assert.False(string.IsNullOrWhiteSpace(tray.TrayIcon!.ToolTipText));
            Assert.Equal(first, tray.TrayIcon.ToolTipText);
        });
    }

    [Fact]
    public void TheShellIsSentTheSentence_AsATipItShows()
    {
        StaTestThread.Run(() =>
        {
            using var tray = new SystemTrayService(new Window(), () => { }, () => true);
            tray.Initialize();

            var icon = Assert.IsAssignableFrom<TaskbarIcon>(tray.TrayIcon);

            TrayIconTipProbe.AssertStandardTip(icon, icon.ToolTipText);
        });
    }

    [Fact]
    public void ASecondInitialize_SendsTheShellTheNewIconsSentenceToo()
    {
        StaTestThread.Run(() =>
        {
            using var tray = new SystemTrayService(new Window(), () => { }, () => true);
            tray.Initialize();
            var first = Assert.IsAssignableFrom<TaskbarIcon>(tray.TrayIcon);
            string sentence = first.ToolTipText;

            tray.Initialize();
            var second = Assert.IsAssignableFrom<TaskbarIcon>(tray.TrayIcon);

            Assert.NotSame(first, second);
            TrayIconTipProbe.AssertStandardTip(second, sentence);
        });
    }
}
