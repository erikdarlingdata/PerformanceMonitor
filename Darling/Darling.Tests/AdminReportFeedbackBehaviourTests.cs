/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Linq;
using System.Text.Json;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The Admin page's Report Feedback tab (#5913) run under Node through the admin harness: a sign-in that can make changes sees a
/// form on each report and its record goes to the feedback route as JSON; the page reads the list again after a record, and
/// does not after the service refuses (403, the store login is not an admin one) or rejects a value (400), where it shows the
/// service's sentence instead; a sign-in that cannot make changes sees the list and no form.
/// </summary>
[Trait("Cost", "Slow")]
public sealed class AdminReportFeedbackBehaviourTests
{
    private const string Id = "11111111-1111-1111-1111-111111111111";

    private static string[] Strings(JsonElement array) => array.EnumerateArray().Select(e => e.GetString()!).ToArray();

    [Fact]
    public void ARecord_GoesToTheFeedbackRoute_AndThePageReadsTheListAgain()
    {
        var page = AdminServerEditBehaviourTests.Run("feedback:recorded");

        Assert.Equal(1, page.GetProperty("formsBefore").GetInt32());
        Assert.Contains("Report Feedback", Strings(page.GetProperty("tabs")));
        var write = Assert.Single(page.GetProperty("writes").EnumerateArray());
        Assert.Equal("/api/investigation-feedback/" + Id, write.GetProperty("url").GetString());
        Assert.Equal("application/json", write.GetProperty("contentType").GetString());
        var body = write.GetProperty("body");
        Assert.Equal("wrong", body.GetProperty("verdict").GetString());
        Assert.Equal("false_positive", body.GetProperty("corrected_verdict").GetString());
        Assert.Equal("never a real block", body.GetProperty("comment").GetString());
        Assert.Equal(JsonValueKind.Null, body.GetProperty("missed_step").ValueKind);
        Assert.Equal(page.GetProperty("readsBefore").GetInt32() + 1, page.GetProperty("readsAfter").GetInt32());
        Assert.Contains(Strings(page.GetProperty("lines")), l => l.Contains("web: wrong", System.StringComparison.Ordinal) && l.Contains("never a real block", System.StringComparison.Ordinal));
    }

    [Theory]
    [InlineData("refused", "Recording feedback needs a store login with the admin role.")]
    [InlineData("invalid", "The feedback was not recorded. verdict: 'great' is not right, partly or wrong.")]
    public void ARefusedOrInvalidRecord_ShowsTheServicesSentence_AndDoesNotReadTheListAgain(string kind, string sentence)
    {
        var page = AdminServerEditBehaviourTests.Run("feedback:" + kind);

        Assert.Equal(page.GetProperty("readsBefore").GetInt32(), page.GetProperty("readsAfter").GetInt32());
        Assert.Equal(sentence, Assert.Single(Strings(page.GetProperty("status"))));
        Assert.Empty(Strings(page.GetProperty("lines")));
    }

    /// <summary>#14157: the reports and the cases offered for practice tell two servers with one display name apart by address.</summary>
    [Fact]
    public void AReportOnAServerWhoseNameIsShared_ShowsTheAddress_AlsoAsAPracticeCase()
    {
        var page = AdminServerEditBehaviourTests.Run("feedbackSharedNames:");

        foreach (var list in new[] { "headings", "cases" })
        {
            var shown = Strings(page.GetProperty(list));
            Assert.Equal(3, shown.Length);
            Assert.Contains("sql-a.example.com", shown[0], System.StringComparison.Ordinal);
            Assert.Contains("sql-b.example.com", shown[1], System.StringComparison.Ordinal);
            Assert.DoesNotContain("sql-c.example.com", shown[2], System.StringComparison.Ordinal);
        }
    }

    [Fact]
    public void AMissingRequest_ReadsTheListAgain_BecauseItIsStale()
    {
        var page = AdminServerEditBehaviourTests.Run("feedback:gone");

        Assert.Equal(page.GetProperty("readsBefore").GetInt32() + 1, page.GetProperty("readsAfter").GetInt32());
        Assert.Equal("No investigation request has that id.", Assert.Single(Strings(page.GetProperty("status"))));
    }

    [Fact]
    public void AStoreLoginThatCannotRecord_ShowsNoForm_AndSaysTheViewerIsWhereFeedbackIsGiven()
    {
        // The seat can make changes, but the list's own answer says the dashboard's store login may not write (a managed store).
        var page = AdminServerEditBehaviourTests.Run("feedback:nostore");

        Assert.Equal(0, page.GetProperty("formsBefore").GetInt32());
        Assert.Contains(Strings(page.GetProperty("strips")),
            t => t.Contains("this page is list-only", System.StringComparison.Ordinal) && t.Contains("To record feedback, use the Viewer app", System.StringComparison.Ordinal));
        // #7402: nothing was turned off here (the switch is on or unknown), so the note must not say so or name a switch.
        Assert.DoesNotContain(Strings(page.GetProperty("strips")), t => t.Contains("turned off", System.StringComparison.Ordinal) || t.Contains("web.allowAdminWrites", System.StringComparison.Ordinal));
    }

    [Fact]
    public void OnTheManagedStoreWithTheSwitchOff_TheSwitchIsNamedOnceOnThePage_AndTheRefusalNamesItInItsOwnWords()
    {
        var page = AdminServerEditBehaviourTests.Run("feedback:nostoreoff");

        Assert.Equal(0, page.GetProperty("formsBefore").GetInt32());
        var strips = Strings(page.GetProperty("strips"));
        // #7558: the switch is named once, under the Admin heading. The tab says only what it lists and where to change it.
        Assert.Equal("This page is list-only. To record feedback, use the Viewer app.", Assert.Single(strips, t => t.Contains("page is list-only", System.StringComparison.Ordinal)));
        Assert.Single(strips, t => t.Contains("turned off", System.StringComparison.Ordinal));
        Assert.Single(strips, t => t.Contains("web.allowAdminWrites", System.StringComparison.Ordinal));
        const string SwitchSentence = " To let a signed-in admin make it here, set web.allowAdminWrites to true in darling.json and restart the service.";
        Assert.EndsWith(SwitchSentence, PerformanceMonitor.Darling.Service.DarlingWebEndpoints.FeedbackRefusedMessage(true, adminWritesOff: true), System.StringComparison.Ordinal);
    }

    [Fact]
    public void AStoreLoginThatCanRecord_ShowsTheForm_AndNotTheListOnlySentence()
    {
        var page = AdminServerEditBehaviourTests.Run("feedback:recorded");

        Assert.Equal(1, page.GetProperty("formsBefore").GetInt32());
        Assert.DoesNotContain(Strings(page.GetProperty("strips")), t => t.Contains("list-only", System.StringComparison.Ordinal));
    }

    [Fact]
    public void TheReportedLine_ShowsTheInstantInTheReadersClock_AndTheWindowOfTheCountsIsStated()
    {
        // The harness runs in UTC; the stamp is localized (toLocaleString), never the route's ISO text.
        var page = AdminServerEditBehaviourTests.Run("feedback:recorded");

        var reported = Assert.Single(Strings(page.GetProperty("reported")));
        Assert.StartsWith("Reported ", reported, System.StringComparison.Ordinal);
        Assert.EndsWith(" by agent-a: real", reported, System.StringComparison.Ordinal);
        Assert.DoesNotContain("2026-10-01T", reported, System.StringComparison.Ordinal);
        Assert.DoesNotContain(".0000000Z", reported, System.StringComparison.Ordinal);
        Assert.Contains("2026", reported, System.StringComparison.Ordinal);
        Assert.Equal("Counts and reports cover the requests opened in the last 7 days that have a report.", Assert.Single(Strings(page.GetProperty("window"))));
    }

    [Fact]
    public void ASeatThatCannotMakeChanges_SeesTheList_AndNoForm()
    {
        var page = AdminServerEditBehaviourTests.Run("feedback:listonly");

        Assert.Equal(0, page.GetProperty("formsBefore").GetInt32());
        Assert.Contains("Report Feedback", Strings(page.GetProperty("tabs")));
    }

    [Fact]
    public void AnExplanationIsAQuietCaption_AndOnlyARealWarningIsYellow()
    {
        // #7558: the tab's how-it-works text and the list-only line explain the page. Neither warns about anything.
        var page = AdminServerEditBehaviourTests.Run("feedback:nostoreoff");
        var strips = Strings(page.GetProperty("strips"));
        var classes = Strings(page.GetProperty("stripClasses"));

        Assert.Equal(strips.Length, classes.Length);
        Assert.NotEmpty(strips);
        Assert.All(classes, c => Assert.Equal("strip source", c));
    }

    [Fact]
    public void ThePracticeWindow_IsWrittenInDays_NotRawHours()
    {
        // #7558: the read counts 720 hours; the page says 30 days.
        var page = AdminServerEditBehaviourTests.Run("signedout:practice");

        Assert.Equal("Practice requests opened in the last 30 days.", Assert.Single(Strings(page.GetProperty("practiceWindow"))));
    }

    [Theory]
    [InlineData("168", "No investigation reports in the last 7 days.")]
    [InlineData("24", "No investigation reports in the last 1 day.")]
    [InlineData("36", "No investigation reports in the last 36 hours.")]
    public void TheFeedbackEmptyText_IsWrittenInDays_WhenTheWindowIsWholeDays_AndInHoursOtherwise(string hoursBack, string expected)
    {
        // #7558: the family table's empty text counted raw hours ("168 hours"); a whole-day window reads in days, any other stays in hours.
        var page = AdminServerEditBehaviourTests.Run("feedbackEmpty:" + hoursBack);

        Assert.Contains(expected, page.GetProperty("text").GetString());
    }

    [Fact]
    public void APanelThatNamesNoteQuiet_DrawsACaption_AndAPanelThatDoesNot_KeepsTheYellowStrip()
    {
        // #7558: four panels name noteQuiet because their note explains why the table is blank: Query Store Overhead waits, Query Store Memory Clerks,
        // PostgreSQL Sampled Waits and Checkpoints and WAL. Every other panel's note warns about data. (Memory Pressure Events per Hour and the
        // System Events intro are captions too, but through captionStrip directly, not this flag.)
        var page = AdminServerEditBehaviourTests.Run("noteStrips");

        Assert.Equal("strip source", page.GetProperty("quiet").GetString());
        Assert.Equal("strip notice", page.GetProperty("loud").GetString());
        Assert.Equal("strip source plain-note", page.GetProperty("quietWithShort").GetString());
        Assert.Equal("strip notice plain-note", page.GetProperty("loudWithShort").GetString());
    }

    [Fact]
    public void ANoteQuietPanel_DrawsItsMainNoteAndItsExtraNotesAsCaptions_AndAPanelWithoutTheFlagKeepsAllThreeYellow()
    {
        // #7558: loadPanelBody passes noteQuiet to the main note and to every moreNoteKeys note, so one panel never mixes a caption with a yellow strip.
        var page = AdminServerEditBehaviourTests.Run("panelNotes");

        var quiet = page.GetProperty("quiet").EnumerateArray().Select(s => s.GetProperty("className").GetString()).ToArray();
        var loud = page.GetProperty("loud").EnumerateArray().Select(s => s.GetProperty("className").GetString()).ToArray();

        Assert.Equal(new[] { "strip source", "strip source", "strip source" }, quiet);
        Assert.Equal(new[] { "strip notice", "strip notice", "strip notice" }, loud);
    }

    [Theory]
    [InlineData("ok", "strip source")]
    [InlineData("probeFailed", "strip notice")]
    public void TheServersSummary_IsACaption_UnlessTheSignInProbeFailed(string kind, string expectedClass)
    {
        // #7558: a failed sign-in probe is a real warning, so its summary stays the yellow strip.
        var page = AdminServerEditBehaviourTests.Run("serversSummary:" + kind);

        Assert.Equal(expectedClass, page.GetProperty("className").GetString());
    }

    // #7953: the re-read after a record runs under a new render generation, so a poll that drew while the PUT was in flight does not make
    // it return early. The new line is on the page as soon as the answer lands, with one list read for it and no further poll.
    [Fact]
    public void ARecordWhosePutOutlivesAPoll_StillReadsTheListAgain_AndShowsTheNewLine()
    {
        var page = AdminServerEditBehaviourTests.Run("feedbackPoll");

        var afterPoll = page.GetProperty("afterPoll");
        Assert.Empty(Strings(afterPoll.GetProperty("lines")));
        var afterAnswer = page.GetProperty("afterAnswer");
        Assert.Equal(1, page.GetProperty("writes").GetInt32());
        Assert.Equal(afterPoll.GetProperty("reads").GetInt32() + 1, afterAnswer.GetProperty("reads").GetInt32());
        Assert.Contains(Strings(afterAnswer.GetProperty("lines")), l => l.Contains("web: wrong", System.StringComparison.Ordinal) && l.Contains("never a real block", System.StringComparison.Ordinal));
        Assert.Equal("Feedback recorded.", Assert.Single(Strings(afterAnswer.GetProperty("status"))));
    }

    // #12974: saving replaces this person's earlier answer, so the form opens on it. Another person's answer is not a start.
    [Theory]
    [InlineData("own", "partly|false_positive|step of ann|ann says")]
    [InlineData("other", "right|||")]
    public void TheForm_OpensOnThisPersonsOwnEarlierAnswer(string kind, string boxes)
    {
        var page = AdminServerEditBehaviourTests.Run("feedbackStart:" + kind);

        Assert.Equal(boxes, string.Join("|", Strings(page.GetProperty("boxes"))));
    }

    [Fact]
    public void ACommentOverTheLimit_StaysWhole_ShowsItsCount_AndIsRefusedInWords()
    {
        var page = AdminServerEditBehaviourTests.Run("feedbackStart:long");

        Assert.False(page.GetProperty("cuts").GetBoolean());
        Assert.Equal(4001, page.GetProperty("typed").GetInt32());
        Assert.Equal("4001 of 4000 characters", Assert.Single(Strings(page.GetProperty("count"))));
        Assert.Equal(0, page.GetProperty("writes").GetInt32());
        Assert.Equal("The feedback was not recorded. Comment has 4001 characters and the limit is 4000.", Assert.Single(Strings(page.GetProperty("status"))));
    }
}
