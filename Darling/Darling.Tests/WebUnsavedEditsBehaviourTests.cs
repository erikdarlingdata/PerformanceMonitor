/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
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
        using var doc = JsonDocument.Parse(NodeRunner.Run("web-unsaved-edits-harness.mjs", kind + ":" + scenario));
        return doc.RootElement.Clone();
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

    [Theory]
    [InlineData("settings", "#/admin/settings", "20")]
    [InlineData("daily", "#/admin/settings", "First")]
    [InlineData("protection", "#/admin/settings", "200")]
    [InlineData("states", "#/admin/states", "OFFLINE")]
    [InlineData("schedules", "#/admin/schedules", "5")]
    public void AdminEditors_AskBeforeAnotherTabOrPageDropsTypedText(string kind, string editor, string typed)
    {
        var run = Run(kind, "adminLeave");
        Assert.False(run.GetProperty("tabClean").GetBoolean());
        Assert.False(run.GetProperty("clean").GetProperty("asked").GetBoolean());
        Assert.Equal("#/admin/pending", run.GetProperty("clean").GetProperty("hash").GetString());
        AssertSeen(run.GetProperty("redrawn"), false, editor, typed);
        Assert.True(run.GetProperty("tabDirty").GetBoolean());
        AssertSeen(run.GetProperty("tab"), true, editor, typed);
        AssertSeen(run.GetProperty("stayed"), false, editor, typed);
        AssertSeen(run.GetProperty("back"), true, editor, typed);
        AssertSeen(run.GetProperty("page"), true, editor, typed);
        Assert.False(run.GetProperty("left").GetProperty("asked").GetBoolean());
        Assert.Equal("#/fleet", run.GetProperty("left").GetProperty("hash").GetString());
        AssertSeen(run.GetProperty("again"), false, editor, run.GetProperty("before").GetString());
        Assert.False(run.GetProperty("tabAgain").GetBoolean());
    }

    [Theory]
    [InlineData("settings", "#/admin/settings", "25")]
    [InlineData("daily", "#/admin/settings", "Second")]
    [InlineData("protection", "#/admin/settings", "300")]
    [InlineData("states", "#/admin/states", "RESTORING")]
    [InlineData("schedules", "#/admin/schedules", "10")]
    public void AdminEditors_KeepWhatIsTypedDuringASave_AndDoNotAskOnceItIsSaved(string kind, string editor, string second)
    {
        var run = Run(kind, "adminSave");
        AssertSeen(run.GetProperty("during"), false, editor, second);
        Assert.True(run.GetProperty("tabDuring").GetBoolean());
        Assert.False(run.GetProperty("tabSaved").GetBoolean());
        Assert.False(run.GetProperty("asked").GetBoolean());
        Assert.Equal("#/fleet", run.GetProperty("hash").GetString());
    }

    [Theory]
    [InlineData("states", "#/admin/states", "OFFLINE")]
    [InlineData("schedules", "#/admin/schedules", "5")]
    public void AdminServerPicker_AsksBeforeItDropsTheEditsOfTheServerOnScreen(string kind, string editor, string typed)
    {
        var run = Run(kind, "adminPicker");
        AssertSeen(run.GetProperty("ask"), true, editor, typed);
        Assert.True(run.GetProperty("kept").GetBoolean());
        AssertSeen(run.GetProperty("stayed"), false, editor, typed);
        AssertSeen(run.GetProperty("left"), false, editor, run.GetProperty("before").GetString());
        Assert.Equal("SRV2", run.GetProperty("server").GetString());
        AssertSeen(run.GetProperty("watched"), true, editor, typed);
    }

    /* #13423: the edits are SRV2's, whatever the server list answers. Only a list that was read moves a page with no edits. */
    [Theory]
    [InlineData("states", "OFFLINE", "adminScopeFailed", "SRV2")]
    [InlineData("states", "OFFLINE", "adminScopeGone", "SRV1")]
    [InlineData("states", "OFFLINE", "adminScopeEmpty", null)]
    [InlineData("schedules", "5", "adminScopeFailed", "SRV2")]
    [InlineData("schedules", "5", "adminScopeGone", "")]
    [InlineData("schedules", "5", "adminScopeEmpty", "")]
    public void AdminEditors_KeepAndSaveUnsavedEditsForTheirServer_WhenTheServerListLacksIt(string kind, string typed, string scenario, string? afterSave)
    {
        var run = Run(kind, scenario);
        Assert.Equal("SRV2", run.GetProperty("server").GetString());
        Assert.Equal(typed, run.GetProperty("typed").GetString());
        Assert.Equal("SRV2", Assert.Single(run.GetProperty("sent").EnumerateArray()).GetString());
        Assert.Equal(afterSave, run.GetProperty("afterSave").GetString());
    }

    [Theory]
    [InlineData("states", "OFFLINE")]
    [InlineData("schedules", "5")]
    public void AdminEditors_ALateAnswerMovesNeitherTheServerNorTheEdits(string kind, string typed)
    {
        var run = Run(kind, "adminScopeLate");
        var before = run.GetProperty("before").GetString();
        void At(string step, string server, string? text)
        {
            Assert.Equal((step, server), (step, run.GetProperty(step).GetProperty("server").GetString()));
            Assert.Equal((step, text), (step, run.GetProperty(step).GetProperty("typed").GetString()));
        }

        At("back", "SRV2", before);
        At("typedDuringRead", "SRV2", typed);
        Assert.Equal("SRV2", Assert.Single(run.GetProperty("sentAfterRead").EnumerateArray()).GetString());
        At("picked", "SRV1", before);
        Assert.Equal(0, run.GetProperty("sentAfterPick").GetInt32());
        At("answered", "SRV2", typed);
        Assert.True(run.GetProperty("stillUnsaved").GetBoolean());
    }

    [Theory]
    [InlineData("states", "OFFLINE")]
    [InlineData("schedules", "5")]
    public void AdminReset_ActsOnlyOnTheServerPicked_AndKeepsAnEditMadeWhileItRuns(string kind, string typed)
    {
        var run = Run(kind, "adminReset");
        Assert.Empty(run.GetProperty("duringRead").EnumerateArray());
        Assert.Equal("SRV1", Assert.Single(run.GetProperty("after").EnumerateArray()).GetString());
        Assert.Equal(typed, run.GetProperty("typed").GetString());
        Assert.True(run.GetProperty("unsaved").GetBoolean());
    }

    /* #13630: an edit made while a write runs counts even when it equals the value the write replaces. */
    [Theory]
    [InlineData("states", "ONLINE", "OFFLINE")]
    [InlineData("schedules", "1", "5")]
    public void AdminEditors_KeepAnEditBackToTheValueOnScreenWhileAWriteRuns(string kind, string builtIn, string stored)
    {
        var run = Run(kind, "adminPutBack");
        void At(string step, string typed, bool unsaved) => Assert.Equal((step, typed, unsaved),
            (step, run.GetProperty(step).GetProperty("typed").GetString(), run.GetProperty(step).GetProperty("unsaved").GetBoolean()));

        At("before", stored, false);
        At("reset", stored, true);
        At("save", builtIn, true);
        At("equal", stored, false);
        At("revert", stored, false);
    }

    /* #13630: a success of another server is not shown, and its failure says which server it was. */
    [Theory]
    [InlineData("states", "SRV1")]
    [InlineData("schedules", "All servers")]
    public void AdminEditors_ShowAWriteAnswerOnlyForItsOwnServer(string kind, string named)
    {
        var run = Run(kind, "adminAnswerElsewhere");
        Assert.Equal("SRV2", run.GetProperty("server").GetString());
        Assert.Empty(run.GetProperty("resetDone").EnumerateArray());
        Assert.Empty(run.GetProperty("saveDone").EnumerateArray());
        Assert.StartsWith(named, Assert.Single(run.GetProperty("resetRefused").EnumerateArray()).GetString());
        Assert.StartsWith(named, Assert.Single(run.GetProperty("saveRefused").EnumerateArray()).GetString());
        Assert.Equal(1, run.GetProperty("sameServer").GetInt32());
    }

    /* #13709: the same when the page moves by itself, because the write's server left the server list. */
    [Theory]
    [InlineData("states", "SRV1")]
    [InlineData("schedules", "")]
    public void AdminEditors_ShowAWriteAnswerOnlyForItsOwnServer_WhenThatServerLeavesTheList(string kind, string movedTo)
    {
        var run = Run(kind, "adminAnswerServerGone");
        var done = run.GetProperty("done");
        var refused = run.GetProperty("refused");
        var noEdits = run.GetProperty("noEdits");
        Assert.All(new[] { done, refused, noEdits }, r => Assert.Equal(movedTo, r.GetProperty("server").GetString()));

        Assert.Single(done.GetProperty("own").EnumerateArray());
        Assert.Empty(done.GetProperty("after").EnumerateArray());
        Assert.Empty(noEdits.GetProperty("after").EnumerateArray());

        var own = Assert.Single(refused.GetProperty("own").EnumerateArray()).GetString();
        Assert.Equal("SRV2: " + own, Assert.Single(refused.GetProperty("after").EnumerateArray()).GetString());
    }

    [Fact]
    public void ResetToDefaults_KeepsOnlyTheFieldEditedWhileItRuns()
    {
        var run = Run("schedules", "adminResetOtherField");
        Assert.Equal("1", run.GetProperty("every").GetString());
        Assert.Equal("9", run.GetProperty("keep").GetString());
    }

    [Fact]
    public void ARefusedStateReset_KeepsTheUnsavedEdit()
    {
        var run = Run("states", "adminResetRefused");
        Assert.Equal("OFFLINE", run.GetProperty("typed").GetString());
        Assert.True(run.GetProperty("unsaved").GetBoolean());
    }

    [Theory]
    [InlineData("settings", "#/admin/settings", "20")]
    [InlineData("daily", "#/admin/settings", "First")]
    [InlineData("protection", "#/admin/settings", "200")]
    [InlineData("states", "#/admin/states", "OFFLINE")]
    [InlineData("schedules", "#/admin/schedules", "5")]
    public void AdminEditors_KeepTypedTextWhenARedrawFindsTheSessionExpired(string kind, string editor, string typed)
    {
        var run = Run(kind, "adminExpired");
        AssertSeen(run, false, editor, typed);
        Assert.True(run.GetProperty("says").GetBoolean());
        Assert.Equal(0, run.GetProperty("reloadsBefore").GetInt32());
        Assert.Equal(1, run.GetProperty("reloads").GetInt32());
    }

    [Theory]
    [InlineData("states")]
    [InlineData("schedules")]
    public void AdminEditors_DoNotShowAnOldAnswerAfterLeavingAdmin(string kind)
    {
        var run = Run(kind, "adminAnswer");
        Assert.Equal(1, run.GetProperty("answers").GetInt32());
        Assert.Equal(0, run.GetProperty("again").GetInt32());
    }

    [Fact]
    public void ServersEditForm_AsksBeforeATabSwitchOrAnotherRowDropsEdits_AndClosesWhenTheSessionExpires()
    {
        const string Editor = "#/admin/servers";
        var run = Run("servers", "servers");
        JsonElement At(string step) => run.GetProperty(step);
        AssertSeen(At("cleanRow"), false, Editor, "host2");
        AssertSeen(At("cleanTab"), false, "#/admin/pending", null);
        foreach (var edit in At("each").EnumerateObject())
            Assert.True(edit.Value.GetBoolean() != edit.Name.EndsWith(" put back", StringComparison.Ordinal), edit.Name);

        AssertSeen(At("otherAddress"), false, "#/admin", "typed");
        AssertSeen(At("tab"), true, Editor, "typed");
        AssertSeen(At("stayed"), false, Editor, "typed");
        AssertSeen(At("row"), true, Editor, "typed");
        AssertSeen(At("rowStayed"), false, Editor, "typed");
        foreach (var step in new[] { "otherAddress", "stayed", "rowStayed" })
            Assert.Equal("pw", At(step).GetProperty("secret").GetString());

        AssertSeen(At("rowLeft"), false, Editor, "host2");
        AssertSeen(At("cancelled"), false, Editor, null);
        AssertSeen(At("tabLeft"), false, "#/admin/pending", null);
        AssertSeen(At("beforeSave"), true, Editor, "host1");
        AssertSeen(At("saving"), false, Editor, "host1");
        Assert.Equal(1, At("saving").GetProperty("held").GetInt32());
        Assert.False(At("saving").GetProperty("tabAsks").GetBoolean());
        AssertSeen(At("refused"), false, Editor, "host1");
        Assert.True(At("refused").GetProperty("tabAsks").GetBoolean());

        AssertSeen(At("expired"), false, Editor, null);
        Assert.False(At("expired").GetProperty("kept").GetBoolean());
        Assert.True(At("expired").GetProperty("signIn").GetBoolean());
        foreach (var step in new[] { "rowLeft", "tabLeft", "expired" })
        {
            Assert.Equal("", At(step).GetProperty("secret").GetString());
            Assert.Equal("", At(step).GetProperty("external").GetString());
        }
    }
}
