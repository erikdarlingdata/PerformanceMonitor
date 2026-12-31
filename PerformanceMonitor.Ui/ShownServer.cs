/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Ui;

/// <summary>
/// Which server the figures on screen were read from, so a failed read knows whether they belong to the picked server
/// (#13501). A null id is "all servers".
/// </summary>
public sealed class ShownServer
{
    /// <summary>What a surface says when it was emptied because the picked server's read failed.</summary>
    public const string EmptiedText = "The read for this server failed, so nothing is shown.";

    /// <summary>What is added to a refresh time when a later refresh of the same server failed.</summary>
    public const string KeptNote = " (a later refresh failed)";

    private bool _any;
    private int? _serverId;

    /// <summary>True while a server's figures are on screen.</summary>
    public bool Any => _any;

    /// <summary>A read of <paramref name="serverId"/> is on screen.</summary>
    public void Read(int? serverId)
    {
        _any = true;
        _serverId = serverId;
    }

    /// <summary>
    /// A read of <paramref name="serverId"/> failed. True when the figures on screen are not that server's: the caller empties
    /// them, and they are forgotten here, so going back to the first server does not claim rows that are gone.
    /// </summary>
    public bool MustEmpty(int? serverId)
    {
        if (_any && _serverId == serverId)
        {
            return false;
        }

        Forget();
        return true;
    }

    /// <summary>The caller emptied the figures itself: no server's are on screen.</summary>
    public void Forget()
    {
        _any = false;
        _serverId = null;
    }

    /// <summary>The refresh time with <see cref="KeptNote"/> added once.</summary>
    public static string WithKeptNote(string? refreshed) =>
        string.IsNullOrEmpty(refreshed) || refreshed.EndsWith(KeptNote, StringComparison.Ordinal) ? refreshed ?? "" : refreshed + KeptNote;
}
