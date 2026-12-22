/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using Microsoft.Win32;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The folder the installed Darling service runs from (#6473), so a Viewer in its own folder can read the service's
/// darling.json. Reads the registered <c>ImagePath</c> from the Services key, which an ordinary account can read, so no
/// elevation and no Service Control Manager.
/// <para>The Viewer does not reference the service project: the service name is repeated here and must change with
/// install-darling.ps1 and <c>DarlingCliCommands.ServiceName</c>.</para>
/// </summary>
internal static class ViewerInstalledService
{
    public const string ServiceName = "PerformanceMonitor Darling";

    private const string ServicesKeyPath = @"SYSTEM\CurrentControlSet\Services";

    /// <summary>
    /// The installed service executable's folder, or null when no such service is registered, its ImagePath is empty or
    /// unparseable, or the registry cannot be read. Never throws: the lookup must not stop the Viewer starting.
    /// </summary>
    /// <param name="servicesRoot">The key with one subkey per service. Null means the real Services key.</param>
    public static string? FindInstallFolder(RegistryKey? servicesRoot = null)
    {
        if (servicesRoot is null && !OperatingSystem.IsWindows())
        {
            return null;
        }

        try
        {
            var ownsRoot = servicesRoot is null;
            var root = servicesRoot ?? Registry.LocalMachine.OpenSubKey(ServicesKeyPath);
            if (root is null)
            {
                return null;
            }

            try
            {
                using var service = root.OpenSubKey(ServiceName);
                return ParseImagePathFolder(service?.GetValue("ImagePath") as string);
            }
            finally
            {
                if (ownsRoot)
                {
                    root.Dispose();
                }
            }
        }
        catch (Exception ex) when (ex is System.Security.SecurityException or UnauthorizedAccessException or IOException or ArgumentException)
        {
            return null;
        }
    }

    /// <summary>
    /// The folder of the executable named by a service <c>ImagePath</c>, which is quoted when the path has spaces and may carry
    /// arguments. An unquoted value with arguments is cut at the first ".exe". Null for an empty value or a path that cannot be
    /// made absolute.
    /// </summary>
    internal static string? ParseImagePathFolder(string? imagePath)
    {
        if (string.IsNullOrWhiteSpace(imagePath))
        {
            return null;
        }

        var path = imagePath.Trim();
        if (path.StartsWith('"'))
        {
            var close = path.IndexOf('"', 1);
            if (close > 1)
            {
                path = path.Substring(1, close - 1);
            }
        }
        else
        {
            var exe = path.IndexOf(".exe", StringComparison.OrdinalIgnoreCase);
            if (exe >= 0)
            {
                path = path.Substring(0, exe + 4);
            }
        }

        try
        {
            var directory = Path.GetDirectoryName(Path.GetFullPath(path));
            return string.IsNullOrEmpty(directory) ? null : directory;
        }
        catch (Exception ex) when (ex is ArgumentException or NotSupportedException or PathTooLongException)
        {
            return null;
        }
    }
}
