/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Reflection;
using Hardcodet.Wpf.TaskbarNotification;
using Hardcodet.Wpf.TaskbarNotification.Interop;
using Xunit;

/// <summary>
/// Reads the NOTIFYICONDATA the tray library last handed to <c>Shell_NotifyIcon</c> for an icon: the <c>uFlags</c> of that call and
/// the <c>szTip</c> it carried. The library fills the structure before the call and keeps it whether or not a taskbar took it, so
/// the read is the same on a desktop and on a machine with no shell.
/// <para>
/// The structure is the library's private <c>iconData</c> field. A library version that renames or drops it fails
/// <see cref="LastSent"/> by name, which is the moment to read what that version sends and move this probe.
/// </para>
/// </summary>
internal static class TrayIconTipProbe
{
    /// <summary>NIF_TIP (0x04): <c>szTip</c> is valid.</summary>
    internal const IconDataMembers TipIsValid = IconDataMembers.Tip;

    /// <summary>
    /// NIF_SHOWTIP (0x80): the shell shows the standard tip for a NOTIFYICON_VERSION_4 icon. Without it the shell hides the tip,
    /// and Windows 11 gives the icon's notification-area button no name.
    /// </summary>
    internal const IconDataMembers ShowStandardTip = IconDataMembers.UseLegacyToolTips;

    /// <summary>The structure of the last <c>Shell_NotifyIcon</c> call the library made for <paramref name="icon"/>.</summary>
    internal static NotifyIconData LastSent(TaskbarIcon icon)
    {
        FieldInfo field = typeof(TaskbarIcon).GetField("iconData", BindingFlags.Instance | BindingFlags.NonPublic)
            ?? throw new Xunit.Sdk.XunitException("Hardcodet.NotifyIcon.Wpf's TaskbarIcon has no private iconData field: read what this version sends to Shell_NotifyIcon and move TrayIconTipProbe to it.");

        return Assert.IsType<NotifyIconData>(field.GetValue(icon));
    }

    /// <summary>
    /// Fails unless the last call for <paramref name="icon"/> carried <paramref name="sentence"/> as a tip the shell shows, and the
    /// icon has no styled popup that would open beside it.
    /// </summary>
    internal static void AssertStandardTip(TaskbarIcon icon, string sentence)
    {
        NotifyIconData sent = LastSent(icon);

        Assert.False(string.IsNullOrWhiteSpace(sentence));
        Assert.Equal(sentence, sent.ToolTipText);
        Assert.True(sent.ValidMembers.HasFlag(TipIsValid), $"uFlags {(int)sent.ValidMembers:X2} lacks NIF_TIP");
        Assert.True(sent.ValidMembers.HasFlag(ShowStandardTip), $"uFlags {(int)sent.ValidMembers:X2} lacks NIF_SHOWTIP");
        Assert.Null(icon.TrayToolTip);
    }
}
