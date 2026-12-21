/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Runtime.InteropServices;
using System.Threading.Tasks;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The headless <c>--test</c> flag (#2005): runs the same layered store connection self-test as the connect-failure
/// overlay's button, printing to the console and the viewer log without creating a window. Config resolution prints the
/// #1966 provenance block, then <see cref="StoreConnectionSelfTest.RunAsync"/> runs the six-layer ladder. Exit 0 when no
/// layer failed, 1 otherwise.
///
/// <para>A WPF app is a GUI-subsystem binary with no console. <c>AttachConsole(-1)</c> joins the parent's console, or
/// <c>AllocConsole</c> creates one when double-clicked. Standard output is rebound because <c>Console.Out</c> was
/// initialized to the null device before any console existed. The launching shell does not wait for a GUI process, so
/// script it with <c>Start-Process -Wait</c> to sequence on the exit code.</para>
/// </summary>
public static class HeadlessSelfTest
{
    /// <summary>The flag itself. PURE for the arg-contract tests.</summary>
    public static bool IsRequested(string[] args)
        => args.Any(a => string.Equals(a, "--test", StringComparison.OrdinalIgnoreCase));

    /// <summary>The explicit config path for a <c>--test</c> run; the rule lives in
    /// <see cref="ViewerArgs.ExplicitConfigPath"/> so startup and this run read arguments identically.</summary>
    public static string? ExplicitConfigPath(string[] args) => ViewerArgs.ExplicitConfigPath(args);

    /// <summary>Exit-code rule, PURE: 0 when no layer failed (Skipped / NotReached are not failures —
    /// NotReached only ever accompanies a Failed layer anyway), 1 otherwise.</summary>
    public static int ExitCodeFor(IReadOnlyList<StoreConnectionSelfTest.LayerResult> results)
        => results.Any(r => r.Outcome == StoreConnectionSelfTest.LayerOutcome.Failed) ? 1 : 0;

    /// <summary>
    /// The notes for the startup transforms the probe applied (#6630). The connect-timeout transform is compared against the
    /// string it was given and the search-path transform against the string it was given, so a note never names a change that
    /// did not happen (an explicit <c>Timeout</c> in a BYO string makes the first a no-op while the search path is still
    /// appended). Nothing is returned when neither changed anything.
    /// </summary>
    internal static IReadOnlyList<string> DescribeStartupTransforms(
        string original, string withTimeout, string effective, int connectionTimeoutSeconds)
    {
        var notes = new List<string>();
        if (!string.Equals(withTimeout, original, StringComparison.Ordinal))
        {
            notes.Add($"[note ] applied the Viewer's Connection timeout preference ({connectionTimeoutSeconds}s), "
                + "testing the same connection string startup uses, not the raw darling.json one");
        }

        if (!string.Equals(effective, withTimeout, StringComparison.Ordinal))
        {
            notes.Add($"[note ] added the store's Search Path ({DarlingStoreConnection.StoreSearchPath}) because the connection string names none, "
                + "testing the same connection string startup uses, not the raw darling.json one");
        }

        return notes;
    }

    /// <summary>
    /// The whole headless run: resolve config like startup (explicit path, DARLING_CONFIG, conventional locations), print the
    /// provenance block and the non-secret connection summary, run the ladder and print the report. Every failure path
    /// returns 1 with the reason printed, never a throw, because the exit code is the interface.
    /// </summary>
    public static async Task<int> RunAsync(string? explicitConfigPath)
    {
        AttachOrAllocConsole();
        try
        {
            ViewerLogger.Initialize();
        }
        catch
        {
            /* Console output still works; the log trail is best-effort in headless mode. */
        }

        var location = ViewerSettings.ResolveConfigLocation(explicitConfigPath);
        foreach (var line in ViewerConfigDiagnostics.DescribeConfigLocation(location))
        {
            Print(line);
        }

        ViewerSettings? settings;
        try
        {
            settings = ViewerSettings.TryLoad(location.Path);
        }
        catch (Exception ex)
        {
            Print($"darling.json could not be read: {ex.Message}");
            return Finish(1);
        }

        if (settings is null)
        {
            Print(ViewerConfigDiagnostics.ConfigNotFoundMessage);
            return Finish(1);
        }

        foreach (var line in ViewerConfigDiagnostics.DescribeConnection(
            settings.ConfiguredConnectionString, settings.Managed, location.Directory))
        {
            Print(line);
        }

        Print("");

        /* #2578: test the string STARTUP uses, not the raw one. MainWindow builds its ViewerDataService as
           new ViewerDataService(settings.ConnectionString, appSettings.ConnectionTimeoutSeconds), and that
           constructor rewrites the string through ApplyConnectionTimeout. This probe used the raw string, so
           the two diverged the moment a Connection timeout preference existed — which it always does, since
           ViewerAppSettings defaults it to 5 and clamps it to 5..60.

           A diagnostic that validates a different connection string than the application opens cannot do the
           job it exists for: it can pass every layer while startup fails, which is precisely the report that
           found this, and it makes "self-test passes but the Viewer will not connect" look like a
           contradiction rather than the expected consequence it is. Read the preference the same way
           MainWindow does, apply the same transform, and say so when it changed anything. */
        var effectiveConnectionString = settings.ConnectionString;
        try
        {
            var appSettings = new ViewerAppSettingsStore().Load();
            var withTimeout = ViewerDataService.ApplyConnectionTimeout(settings.ConnectionString, appSettings.ConnectionTimeoutSeconds);
            effectiveConnectionString = DarlingStoreConnection.EnsureStoreSearchPath(withTimeout);
            foreach (var note in DescribeStartupTransforms(
                settings.ConnectionString, withTimeout, effectiveConnectionString, appSettings.ConnectionTimeoutSeconds))
            {
                Print(note);
            }
        }
        catch (Exception ex)
        {
            /* Unreadable viewer settings must not stop the probe: the raw string is still worth testing, and
               saying which one was tested keeps the result interpretable. */
            Print($"[note ] could not read the Viewer's settings ({ex.Message}), testing darling.json's connection string as-is, "
                + "which may differ from what startup opens");
        }

        var results = await StoreConnectionSelfTest.RunAsync(effectiveConnectionString);
        foreach (var line in StoreConnectionSelfTest.FormatReport(results).Split('\n'))
        {
            Print(line.TrimEnd());
        }

        return Finish(ExitCodeFor(results));
    }

    private static int Finish(int exitCode)
    {
        Print($"Exit code: {exitCode}");
        try
        {
            ViewerLogger.Flush();
        }
        catch
        {
            /* Best-effort. */
        }

        return exitCode;
    }

    private static void Print(string line)
    {
        Console.Out.WriteLine(line);
        try
        {
            ViewerLogger.Info(ViewerConfigDiagnostics.LogSource, line);
        }
        catch
        {
            /* Logging is the secondary channel here. */
        }
    }

    /* ── the GUI-subsystem console dance ── */

    private const int AttachParentProcess = -1;

    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool AttachConsole(int dwProcessId);

    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool AllocConsole();

    private static void AttachOrAllocConsole()
    {
        if (!OperatingSystem.IsWindows())
        {
            return; /* Non-Windows dev builds already have a console. */
        }

        if (!AttachConsole(AttachParentProcess))
        {
            AllocConsole();
        }

        /* A GUI process's Console.Out was bound to the null device before any console existed —
           rebind it to the (now real) standard output handle. */
        var stdout = new StreamWriter(Console.OpenStandardOutput()) { AutoFlush = true };
        Console.SetOut(stdout);
        Console.SetError(new StreamWriter(Console.OpenStandardError()) { AutoFlush = true });
    }
}
