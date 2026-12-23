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
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12975: the custom view, notebook and alert-rule editors ask before typed work is lost, run one save at a time and keep what is
/// typed while a save runs. Run as the shipped <c>app.js</c> under Node (<c>web-unsaved-edits-harness.mjs</c>).
/// </summary>
public sealed class WebUnsavedEditsBehaviourTests
{
    private static JsonElement Run(string kind, string scenario)
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(RepoFile.PathTo("Darling", "Darling.Tests", "web-unsaved-edits-harness.mjs"));
        psi.ArgumentList.Add(RepoFile.PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js"));
        psi.ArgumentList.Add(kind);
        psi.ArgumentList.Add(scenario);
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
            if (!proc.WaitForExit(60000))
            {
                proc.Kill(entireProcessTree: true);
                Assert.Fail("the unsaved edits harness did not finish in 60 s");
            }

            Assert.True(proc.ExitCode == 0, "the unsaved edits harness failed: " + error.Result);
            using var doc = JsonDocument.Parse(output.Split('\n').First(l => l.StartsWith('{')));
            return doc.RootElement.Clone();
        }
    }

    private static void AssertSeen(JsonElement seen, bool asked, string hash, string? typed)
    {
        Assert.Equal(asked, seen.GetProperty("asked").GetBoolean());
        Assert.Equal(hash, seen.GetProperty("hash").GetString());
        Assert.Equal(typed, seen.GetProperty("typed").GetString());
    }

    [Theory]
    [InlineData("view", "#/view/41/edit", "#/views")]
    [InlineData("notebook", "#/notebook/41/edit", "#/views")]
    [InlineData("rule", "#/alert-rule/41", "#/alert-rules")]
    public void CancelALinkBackAndClosingTheTab_AskWhileThereAreUnsavedEdits(string kind, string editor, string list)
    {
        var run = Run(kind, "leave");
        Assert.False(run.GetProperty("tabClean").GetBoolean());
        Assert.True(run.GetProperty("tabDirty").GetBoolean());
        AssertSeen(run.GetProperty("cancel"), true, editor, "Typed");
        AssertSeen(run.GetProperty("stayed"), false, editor, "Typed");
        AssertSeen(run.GetProperty("link"), true, editor, "Typed");
        AssertSeen(run.GetProperty("firstBack"), false, editor, "Typed");
        AssertSeen(run.GetProperty("back"), true, editor, "Typed");
        AssertSeen(run.GetProperty("left"), false, list, null);
        Assert.True(run.GetProperty("tabAfter").GetBoolean());
    }

    [Theory]
    [InlineData("view", "#/views")]
    [InlineData("notebook", "#/views")]
    [InlineData("rule", "#/alert-rules")]
    public void TextPutBackToWhatWasLoaded_LeavesWithoutAsking(string kind, string list)
    {
        var run = Run(kind, "revert");
        Assert.False(run.GetProperty("tab").GetBoolean());
        AssertSeen(run, false, list, null);
    }

    [Theory]
    [InlineData("view", "#/view/41/edit")]
    [InlineData("notebook", "#/notebook/41/edit")]
    [InlineData("rule", "#/alert-rule/41")]
    public void ReloadLatestAfterAConflict_AsksBeforeItDropsTheTypedText(string kind, string editor)
    {
        var run = Run(kind, "conflict");
        AssertSeen(run.GetProperty("ask"), true, editor, "Typed");
        Assert.Equal(0, run.GetProperty("readsBeforeAnswer").GetInt32());
        AssertSeen(run.GetProperty("after"), false, editor, "Saved");
        Assert.Equal(1, run.GetProperty("readsAfterAnswer").GetInt32());
    }

    [Theory]
    [InlineData("view", "#/view/41/edit", "#/view/41")]
    [InlineData("notebook", "#/notebook/41/edit", "#/notebook/41")]
    [InlineData("rule", "#/alert-rule/41", "#/alert-rules")]
    public void TypingDuringASave_KeepsSaveOff_AndTheTextStaysAsAnUnsavedEdit(string kind, string editor, string afterSave)
    {
        var run = Run(kind, "typeDuringSave");
        Assert.True(run.GetProperty("saveOff").GetBoolean());
        Assert.Equal(1, run.GetProperty("writesDuring").GetInt32());
        AssertSeen(run.GetProperty("after"), false, editor, "Second");
        Assert.True(run.GetProperty("saveOn").GetBoolean());
        Assert.True(run.GetProperty("tabAsks").GetBoolean());
        /* The second save sends the newer text at the version the first save returned, then leaves. */
        Assert.Equal(new[] { "First 1", "Second 2" }, run.GetProperty("writes").EnumerateArray().Select(w => w.GetProperty("name").GetString() + " " + w.GetProperty("version").GetInt32()).ToArray());
        Assert.Equal(afterSave, run.GetProperty("end").GetString());
    }

    [Theory]
    [InlineData("view", "#/view/41/edit")]
    [InlineData("notebook", "#/notebook/41/edit")]
    [InlineData("rule", "#/alert-rule/41")]
    public void ASessionThatExpiresAtSave_KeepsTheTypedText_AndSavesAfterSigningInAgain(string kind, string editor)
    {
        var run = Run(kind, "expired");
        AssertSeen(run, false, editor, "Typed");
        Assert.True(run.GetProperty("says").GetBoolean());
        Assert.True(run.GetProperty("saveOn").GetBoolean());
        Assert.Equal(2, run.GetProperty("writes").GetInt32());
        Assert.Equal(1, run.GetProperty("reloads").GetInt32());
    }
}
