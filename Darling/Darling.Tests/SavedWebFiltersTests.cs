/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #14308: the web half of <see cref="SavedColumnFilters"/>. <c>Fixtures/saved-web-filters.txt</c> holds what the last release's
/// pages kept in the browser, one line per table. <c>web-saved-filters-harness.mjs</c> makes that file and runs this check: it
/// draws the shipped pages with those filters in the store. The test is skipped when Node is not installed.
/// </summary>
public sealed class SavedWebFiltersTests
{
    /// <summary>A table (<c>route|grid id</c>), or <c>route|grid id|column key</c>, taken out of the pages on purpose, with the reason.</summary>
    private static readonly Dictionary<string, string> s_removedOnPurpose = new();

    [Fact]
    public async Task AFilterSavedByTheLastRelease_IsStillOn_OnEveryWebTable()
    {
        var fixture = PathTo("Darling", "Darling.Tests", "Fixtures", "saved-web-filters.txt");
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "web-saved-filters-harness.mjs"));
        psi.ArgumentList.Add(PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js"));
        psi.ArgumentList.Add("check");
        psi.ArgumentList.Add(fixture);

        Process proc;
        try
        {
            proc = Process.Start(psi)!;
        }
        catch (Win32Exception)
        {
            Assert.False(Environment.GetEnvironmentVariable("GITHUB_ACTIONS") == "true", "Node is not installed on this CI runner, so the web pages cannot be drawn.");
            Assert.Skip("Node is not installed, so the web pages cannot be drawn.");
            throw;
        }

        using (proc)
        {
            var error = proc.StandardError.ReadToEndAsync(CancellationToken.None);
            var output = proc.StandardOutput.ReadToEndAsync(CancellationToken.None);
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
            timeout.CancelAfter(TimeSpan.FromMinutes(4));
            try
            {
                await proc.WaitForExitAsync(timeout.Token);
            }
            catch (OperationCanceledException)
            {
                proc.Kill(entireProcessTree: true);
                throw;
            }

            Assert.True(proc.ExitCode == 0, "the web pages could not be drawn: " + await error);
            using var result = JsonDocument.Parse((await output).Split('\n').Last(l => l.StartsWith('{')));
            var lines = File.ReadLines(fixture).Count(l => l.Trim().Length > 0);
            Assert.True(lines > 0);
            Assert.Equal(lines, result.RootElement.GetProperty("tables").GetInt32());

            var lost = result.RootElement.GetProperty("lost").EnumerateArray()
                .Select(l => (Table: l.GetProperty("table").GetString()!, Column: l.GetProperty("column").GetString()))
                .Where(l => !s_removedOnPurpose.ContainsKey(l.Table) && !s_removedOnPurpose.ContainsKey(l.Table + "|" + l.Column))
                .Select(l => l.Table + "|" + l.Column)
                .ToList();
            Assert.True(lost.Count == 0, "These saved filters are lost after an update: " + string.Join(", ", lost)
                + ". Carry the old route, grid id or column key over in adoptGridFilters (panels.js), or list a table or column removed on purpose in the test.");
        }
    }

    private static string PathTo(params string[] parts) => Path.Combine([RepoRoot(), .. parts]);

    private static string RepoRoot([CallerFilePath] string thisFile = "") => Path.GetFullPath(Path.Combine(Path.GetDirectoryName(thisFile)!, "..", ".."));
}
