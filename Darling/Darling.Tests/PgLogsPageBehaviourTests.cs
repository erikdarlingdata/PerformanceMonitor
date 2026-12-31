/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.ComponentModel;
using System.Diagnostics;
using System.Linq;
using System.Text.Json;
using Xunit;
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// The PostgreSQL log page (#12817), from the shipped <c>pg-logs-link.js</c> and <c>pg-logs-parts.js</c> run under Node
/// (<c>web-pg-logs-harness.mjs</c>). Node is skipped when it is not installed.
/// </summary>
public sealed class PgLogsPageBehaviourTests
{
    private const string Hard = "a b&c#d%e=f";

    private static JsonElement Run(string scenario)
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "web-pg-logs-harness.mjs"));
        psi.ArgumentList.Add(PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js"));
        psi.ArgumentList.Add(scenario);
        psi.Environment["TZ"] = "UTC";

        Process proc;
        try
        {
            proc = Process.Start(psi)!;
        }
        catch (Win32Exception)
        {
            Assert.Skip("Node is not installed, so the shipped page script cannot be run.");
            return default;
        }

        using (proc)
        {
            var error = proc.StandardError.ReadToEndAsync();
            var output = proc.StandardOutput.ReadToEnd().Trim();
            if (!proc.WaitForExit(20000))
            {
                proc.Kill(entireProcessTree: true);
                Assert.Fail("the pg logs harness did not finish in 20 s for scenario " + scenario);
            }

            Assert.True(proc.ExitCode == 0, "the pg logs harness failed for scenario " + scenario + ": " + error.Result);
            using var doc = JsonDocument.Parse(output.Split('\n').First(l => l.StartsWith('{')));
            return doc.RootElement.Clone();
        }
    }

    private static string Str(JsonElement r, string name) => r.GetProperty(name).GetString()!;

    [Fact]
    public void TheSummary_DrawsTheStoppedLogAndTheUncountableSignIns()
    {
        var r = Run("notes");
        Assert.True(r.GetProperty("stopped").GetBoolean());
        Assert.True(r.GetProperty("uncoded").GetBoolean());
    }

    [Fact]
    public void TheAddress_CarriesHardValuesThereAndBack_AndTheStepNarrowsTheRead()
    {
        var r = Run("address");
        var back = r.GetProperty("back");
        Assert.Equal(Hard, Str(back, "server"));
        Assert.Equal(Hard, Str(back, "application"));
        Assert.Equal(Hard, Str(back, "user"));
        Assert.Equal(Hard, Str(back, "database"));
        Assert.Equal("48", Str(back, "hours"));
        Assert.True(back.GetProperty("junk").GetBoolean());
        var p = r.GetProperty("params");
        Assert.Equal("2026-12-18T01:00:00Z", Str(p, "from"));
        Assert.Equal("2026-12-18T02:00:00Z", Str(p, "as_of"));
        Assert.Equal("28P01", Str(p, "sqlstate"));
    }

    [Fact]
    public void ATimeStepAndAListRow_GiveTheirOwnAddress()
    {
        var r = Run("clicks");
        Assert.Equal("2026-12-19T02:00:00.000Z", Str(r, "stepFrom"));
        Assert.Equal("2026-12-19T03:00:00.000Z", Str(r, "stepTo"));
        Assert.Contains("3 events", Str(r, "stepName"));
        Assert.Equal("2026-12-19T03:30:00.000Z", Str(r, "lastTo"));
        Assert.Equal("23505", Str(r, "rowSqlstate"));
        Assert.Equal("Error", Str(r, "familyShown"));
        Assert.Equal("error", Str(r, "familyFilter"));
        Assert.Contains("Lock wait", Str(r, "familyChip"));
    }

    [Fact]
    public void ASignInRowWithoutAClient_FiltersToTheLinesWithoutOne()
    {
        var r = Run("signIns");
        Assert.Contains(PerformanceMonitor.Darling.Storage.DarlingPgLogSummaryReader.NotRecorded, Str(r, "text"));
        Assert.DoesNotContain("log line", Str(r, "text"));
        var reads = r.GetProperty("reads").EnumerateArray().Select(e => e.GetString()).ToArray();
        Assert.NotEmpty(reads);
        Assert.All(reads, read => Assert.Equal(PerformanceMonitor.Darling.Storage.PgLogFilters.NoClient, read));
    }

    private static string?[] Strings(JsonElement r, string name) => r.GetProperty(name).EnumerateArray().Select(e => e.GetString()).ToArray();

    [Fact]
    public void AMissingDatabase_NeverBecomesAFilter()
    {
        var r = Run("missingDatabase");
        Assert.Equal(new[] { "not recorded" }, Strings(r, "signIns"));
        Assert.Equal(new[] { "not recorded" }, Strings(r, "tempFiles"));
    }

    [Fact]
    public void TheChart_ShowsItsTimesAndItsHighestCountAsText()
    {
        var r = Run("scale");
        Assert.Contains("3 events", Str(r, "highest"));
        Assert.Equal(Strings(r, "expected"), Strings(r, "axis"));
        Assert.Equal(Strings(r, "shortExpected"), Strings(r, "shortAxis"));
        Assert.Equal(Strings(r, "dayExpected"), Strings(r, "dayAxis"));
        Assert.Equal(Strings(r, "oneExpected"), Strings(r, "oneAxis"));
        Assert.Equal(Strings(r, "oneExpected"), Strings(r, "lateAxis"));
        Assert.EndsWith("1 event", Str(r, "one"));
        Assert.DoesNotContain("1 events", Str(r, "oneName"));
        Assert.False(r.GetProperty("noEvents").GetBoolean());
    }

    [Fact]
    public void Lists_LeaveOutTheEmptyOne_SayTheCut_LinkOnlyLoggedValues_AndKeepLogTextAsText()
    {
        var r = Run("lists");
        Assert.Equal(new[] { "<img src=x>" }, r.GetProperty("links").EnumerateArray().Select(e => e.GetString()).ToArray());
        Assert.Contains(PerformanceMonitor.Darling.Storage.DarlingPgLogSummaryReader.NotRecorded, Str(r, "text"));
        Assert.Contains("2 of 34", Str(r, "text"));
        Assert.Equal(0, r.GetProperty("elements").GetInt32());
        Assert.False(r.GetProperty("users").GetBoolean());
        Assert.Equal(new[] { "carol" }, r.GetProperty("userLinks").EnumerateArray().Select(e => e.GetString()).ToArray());
    }

    [Theory]
    [InlineData("errors", "Events,Databases")]
    [InlineData("applications", "Events,Errors")]
    [InlineData("failed_sign_ins", "Events")]
    [InlineData("lock_waits", "Events")]
    [InlineData("temp_files", "Files,Size")]
    public void ANumberColumn_StandsOnTheRight_InItsHeadingAndItsRows(string list, string expected)
    {
        var r = Run("numbers").GetProperty(list);
        Assert.Equal(expected, Str(r, "head"));
        Assert.Equal(expected, Str(r, "row"));
    }

    [Fact]
    public void ALockWaitRow_ShowsItsModeItsObjectAndItsTable()
    {
        var r = Run("lockWaits");
        Assert.Equal(
            new[]
            {
                "ShareLock | transaction | <img src=x> | 4",
                "AccessExclusiveLock | relation | 16384 of database 5 | 3",
                $"ShareLock | transaction | {PerformanceMonitor.Darling.Storage.DarlingPgLogSummaryReader.NotRecorded} | 2",
                "ExclusiveLock | advisory lock | \u2014 | 1",
            },
            r.GetProperty("rows").EnumerateArray().Select(e => e.GetString()).ToArray());
        Assert.Equal(0, r.GetProperty("links").GetInt32());
        Assert.Equal(0, r.GetProperty("elements").GetInt32());
    }

    [Fact]
    public void AFilteredEmptyAnswer_SaysTheRangeWasNotWatched_WhenItWasNot()
    {
        var r = Run("unwatched");
        Assert.Contains("filters", Str(r, "held"));
        Assert.Contains("01:00", Str(r, "cut"));
        Assert.DoesNotContain("filters", Str(r, "cut"));
    }

    [Fact]
    public void AnOlderAnswer_NeverDrawsOverANewerOne()
    {
        var r = Run("stale");
        Assert.Equal("new summary", Str(r, "summary"));
        Assert.Equal("new events", Str(r, "events"));
    }

    [Fact]
    public void ATableThatScrolls_IsANamedKeyboardStop_AndOneThatFitsIsNot()
    {
        var r = Run("scrollBoxes");
        Assert.Equal("0", Str(r.GetProperty("wide"), "stop"));
        Assert.Equal("region", Str(r.GetProperty("wide"), "role"));
        Assert.False(string.IsNullOrWhiteSpace(Str(r.GetProperty("wide"), "name")));
        Assert.Equal(JsonValueKind.Null, r.GetProperty("fits").GetProperty("stop").ValueKind);
        Assert.Equal(JsonValueKind.Null, r.GetProperty("fits").GetProperty("role").ValueKind);
    }
}
