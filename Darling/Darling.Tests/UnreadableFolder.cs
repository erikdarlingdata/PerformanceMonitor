/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Security.AccessControl;
using System.Security.Principal;

namespace Darling.Tests;

/// <summary>
/// A test folder the current user cannot list: a deny-read ACE for that user on the folder itself. Disposing
/// removes the ACE, so the folder can be deleted afterwards. Windows only; a caller skips elsewhere.
///
/// <para>Creating one proves the folder really is unreadable. A token that holds a backup or restore
/// privilege opens a folder past a deny ACE, so there <see cref="TryCreate"/> returns null, and a test built
/// on it skips instead of passing against a folder the walk can read after all.</para>
/// </summary>
internal sealed class UnreadableFolder : IDisposable
{
    private readonly DirectoryInfo _folder;
    private readonly FileSystemAccessRule _rule;

    private UnreadableFolder(DirectoryInfo folder, FileSystemAccessRule rule)
    {
        _folder = folder;
        _rule = rule;
    }

    /// <summary>
    /// Denies the current user the right to list <paramref name="path"/>, which must exist. Returns null, with
    /// the ACE removed again, when the folder is still readable.
    /// </summary>
    internal static UnreadableFolder? TryCreate(string path)
    {
        var folder = new DirectoryInfo(path);
        var me = WindowsIdentity.GetCurrent().User
            ?? throw new InvalidOperationException("The current user has no SID.");
        var rule = new FileSystemAccessRule(me, FileSystemRights.ListDirectory, AccessControlType.Deny);

        var security = folder.GetAccessControl();
        security.AddAccessRule(rule);
        folder.SetAccessControl(security);

        var unreadable = new UnreadableFolder(folder, rule);
        try
        {
            _ = Directory.GetFileSystemEntries(path);
        }
        catch (UnauthorizedAccessException)
        {
            return unreadable;
        }

        unreadable.Dispose();
        return null;
    }

    public void Dispose()
    {
        var security = _folder.GetAccessControl();
        security.RemoveAccessRuleSpecific(_rule);
        _folder.SetAccessControl(security);
    }
}
