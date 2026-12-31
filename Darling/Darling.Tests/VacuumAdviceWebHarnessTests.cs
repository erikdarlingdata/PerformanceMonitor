/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.ComponentModel;
using System.Diagnostics;
using System.Linq;
using System.Text.Json;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// #12362 part C: the Vacuum tab's Recommendations panel. The shipped page scripts run under Node (<c>vacuum-advice-harness.mjs</c>) through the
/// real Vacuum tab with the <c>recommendations</c> section the tool builds (<see cref="DarlingMcpPgAutovacuumTools.RecommendationsShape"/>) for one
/// table with SQL and one managed-engine item with none. Node is skipped when it is not installed.
/// </summary>
public sealed class VacuumAdviceWebHarnessTests
{
    private static readonly Func<string?, string?, string> Qualify = (schema, table) => PgIdentifier.Quote(schema ?? "public") + "." + PgIdentifier.Quote(table ?? "");

    private static DarlingPgVacuumAdvice.Section Section(bool truncated)
    {
        var tables = new[] { new PgVacuumRecommendations.TableBasis("appdb", "public", "orders", 1_000_000, 300_000, 200_050, 0, 200_000, 5, 4) };
        var server = new PgVacuumRecommendations.ServerBasis(100, 100, 100, 3, 200, 200);
        return new DarlingPgVacuumAdvice.Section(PgVacuumRecommendations.Build(tables, [], server, [], managedEngine: true, Qualify), truncated);
    }

    private static JsonElement Run(object payload)
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.Environment["HARNESS_INPUT"] = JsonSerializer.Serialize(new { payload });
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "vacuum-advice-harness.mjs"));
        psi.ArgumentList.Add(PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js"));
        Process proc;
        try
        {
            proc = Process.Start(psi)!;
        }
        catch (Win32Exception)
        {
            Assert.Skip("Node is not installed, so the shipped page scripts cannot be run.");
            return default;
        }

        using (proc)
        {
            var error = proc.StandardError.ReadToEndAsync();
            var output = proc.StandardOutput.ReadToEnd().Trim();
            if (!proc.WaitForExit(60000))
            {
                proc.Kill(entireProcessTree: true);
                Assert.Fail("the vacuum advice harness did not finish in 60 s");
            }

            Assert.True(proc.ExitCode == 0, "the vacuum advice harness failed: " + error.Result);
            using var doc = JsonDocument.Parse(output);
            return doc.RootElement.Clone();
        }
    }

    private static object Payload(object recommendations) => new { server = "a", hours_back = 24, status = "tables_with_pending_maintenance", tables = Array.Empty<object>(), recommendations };

    [Fact]
    public void TheRecommendationsPanel_ShowsEachItemWithItsSql_TheBasisAndTheTruncationLine()
    {
        var shown = Run(Payload(DarlingMcpPgAutovacuumTools.RecommendationsShape(Section(truncated: true))));

        Assert.True(shown.GetProperty("found").GetBoolean());
        var rows = shown.GetProperty("rows").EnumerateArray().Select(r => r.EnumerateArray().Select(c => c.GetString() ?? "").ToArray()).ToArray();
        Assert.Equal(3, rows.Length);

        /* The table item carries its statement in the SQL cell, the managed-engine items carry the dash. */
        var tableRow = Assert.Single(rows, r => r.Contains("\"public\".\"orders\""));
        Assert.Contains(tableRow, c => c.StartsWith("ALTER TABLE \"public\".\"orders\" SET (", StringComparison.Ordinal));
        var managed = rows.Where(r => r.Contains("autovacuum_max_workers")).ToArray();
        var workers = Assert.Single(managed);
        Assert.Equal("—", workers[^1]);
        Assert.Contains(workers, c => c.Contains("parameter group", StringComparison.Ordinal));

        var notices = shown.GetProperty("notices").EnumerateArray().Select(n => n.GetString() ?? "").ToArray();
        Assert.Contains(notices, n => n.Contains("statistics views only", StringComparison.Ordinal));
        Assert.Contains(notices, n => n.Contains("More tables fell behind than shown.", StringComparison.Ordinal));
        Assert.Contains("advice only", shown.GetProperty("subtitle").GetString(), StringComparison.Ordinal);
    }

    /// <summary>#12836: no worker samples and a failed log read limit the advice, so both are notices. How it is built is a quiet line.</summary>
    [Fact]
    public void TheLimitsOfTheAdvice_AreNotices_AndWhatItIsBuiltFromIsNot()
    {
        var tables = new[] { new PgVacuumRecommendations.TableBasis("appdb", "public", "orders", 1_000_000, 300_000, 200_050, 0, 200_000, 5, 4) };
        var result = PgVacuumRecommendations.Build(tables, [], null, null, managedEngine: false, Qualify, logReadFailed: true);
        var shown = Run(Payload(DarlingMcpPgAutovacuumTools.RecommendationsShape(new DarlingPgVacuumAdvice.Section(result, false))));

        var all = shown.GetProperty("notices").EnumerateArray().Select(n => n.GetString() ?? "").ToArray();
        var yellow = shown.GetProperty("yellow").EnumerateArray().Select(n => n.GetString() ?? "").ToArray();
        Assert.Contains(yellow, n => n.Contains("progress samples are not stored", StringComparison.Ordinal));
        Assert.Contains(yellow, n => n.Contains(PgVacuumRecommendations.LogReadFailedReason, StringComparison.Ordinal));
        Assert.Contains(all, n => n.Contains("statistics views only", StringComparison.Ordinal));
        Assert.DoesNotContain(yellow, n => n.Contains("statistics views only", StringComparison.Ordinal));
    }

    /// <summary>#13021: no advice over a range nobody watched is not "no recommendations".</summary>
    [Fact]
    public void AnEmptySection_SaysTheRangeWasNotWatched_AndAWatchedOneKeepsItsText()
    {
        const string Own = "No vacuum recommendations for this window.";
        const string Sentence = "The pg_autovacuum_stats collector did not run in this range, so nothing was watched.";
        object Empty(string state, string? note) => Payload(new { items = Array.Empty<object>(), window = new { state, note } });

        var watched = Run(Empty("all_clear", null)).GetProperty("subtitle").GetString()!;
        Assert.Contains(Own, watched, StringComparison.Ordinal);

        var unwatched = Run(Empty("not_watched", Sentence)).GetProperty("subtitle").GetString()!;
        Assert.DoesNotContain(Own, unwatched, StringComparison.Ordinal);
        /* The page writes the collector's name in plain words. */
        Assert.Equal(2, unwatched.Split("did not run in this range, so nothing was watched.").Length);
    }

    [Fact]
    public void AnUntruncatedSection_SaysNothingAboutMoreTables_AndAFailedOneSaysWhy()
    {
        var plain = Run(Payload(DarlingMcpPgAutovacuumTools.RecommendationsShape(Section(truncated: false))));
        Assert.DoesNotContain(plain.GetProperty("notices").EnumerateArray(), n => (n.GetString() ?? "").Contains("More tables fell behind", StringComparison.Ordinal));

        const string Reason = "The vacuum advice could not be read from the store on this call, so no recommendations are given.";
        var failed = Run(Payload(new { status = "unavailable", reason = Reason }));
        Assert.Empty(failed.GetProperty("rows").EnumerateArray());
        Assert.Contains(failed.GetProperty("notices").EnumerateArray(), n => (n.GetString() ?? "").Contains(Reason, StringComparison.Ordinal));
    }
}
