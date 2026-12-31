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

    /// <summary>The query tables of each engine that people filter most. PostgreSQL has no Queries tab, its statements are on Activity.</summary>
    private static readonly string[] s_queryTables = ["#/server/sql1/queries|queries|", "#/server/sql1/queries|Query Store|", "#/server/sql1/queries|Active Queries|", "#/server/pg1/activity|Top Query Shapes|"];

    [Fact]
    public async Task AFilterSavedByTheLastRelease_IsStillOn_OnEveryWebTable()
    {
        var fixture = RepoFile.PathTo("Darling", "Darling.Tests", "Fixtures", "saved-web-filters.txt");
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(RepoFile.PathTo("Darling", "Darling.Tests", "web-saved-filters-harness.mjs"));
        psi.ArgumentList.Add(RepoFile.PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js"));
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
            var keys = File.ReadLines(fixture).Where(l => l.Trim().Length > 0)
                .Select(l => JsonSerializer.Deserialize<JsonElement[]>(l)![0].GetString()!)
                .ToList();
            var missing = s_queryTables.Where(t => !keys.Any(k => k.StartsWith(t, StringComparison.Ordinal))).ToList();
            Assert.True(missing.Count == 0, "The fixture has no line for these query tables, so a made-up reply no longer draws them: " + string.Join(", ", missing));
            Assert.Equal(keys.Count, result.RootElement.GetProperty("tables").GetInt32());

            var lost = result.RootElement.GetProperty("lost").EnumerateArray()
                .Select(l => (Table: l.GetProperty("table").GetString()!, Column: l.GetProperty("column").GetString()))
                .Where(l => !s_removedOnPurpose.ContainsKey(l.Table) && !s_removedOnPurpose.ContainsKey(l.Table + "|" + l.Column))
                .Select(l => l.Table + "|" + l.Column)
                .ToList();
            Assert.True(lost.Count == 0, "These saved filters are lost after an update: " + string.Join(", ", lost)
                + ". Carry the old route, grid id or column key over in adoptGridFilters (panels.js), or list a table or column removed on purpose in the test.");
        }
    }
}
