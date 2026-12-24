/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The local group whose members can read darling.json and the store credentials without elevation, and the message
/// for a refused read. Mirrors <c>DarlingFileSecurity.OperatorGroupName</c> (<c>DarlingOperatorGroup.Name</c>) because the
/// Viewer does not reference the service project: change both together.
/// </summary>
internal static class ViewerOperatorGroup
{
    public const string Name = "PerformanceMonitor Darling Operators";

    /// <summary>
    /// The message for a restricted file this account may not read. A group membership applies at logon, so the
    /// account must sign out and back in after being added.
    /// </summary>
    public static string AccessDeniedMessage(string path) =>
        $"{path} is restricted, and this account is not allowed to read it. Ask an administrator to add your " +
        $"account to the local group \"{Name}\" (installed by install-darling.ps1), then sign out and back in " +
        "so the new group membership takes effect.";

    /// <summary>
    /// The refused read rethrown with the message above and the original text, still an
    /// <see cref="UnauthorizedAccessException"/>.
    /// </summary>
    public static UnauthorizedAccessException AccessDenied(string path, UnauthorizedAccessException original) =>
        new($"{AccessDeniedMessage(path)} ({original.Message})", original);

    /// <summary>
    /// Whether <paramref name="path"/> exists but this account may not open it. <see cref="File.Exists"/> returns
    /// false for such a file, so opening it is the only way to tell restricted from missing.
    /// </summary>
    public static bool IsRefused(string path)
    {
        try
        {
            using var stream = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
            return false;
        }
        catch (UnauthorizedAccessException)
        {
            return true;
        }
        catch (IOException)
        {
            // Not there, or in use in a way that is not a permission problem: the caller's own message applies.
            return false;
        }
    }
}
