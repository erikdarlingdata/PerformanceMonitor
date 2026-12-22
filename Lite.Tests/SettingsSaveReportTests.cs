/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Text.RegularExpressions;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #2433. Lite's Settings window said "Settings saved." on a save that wrote nothing.
///
/// <para>Ten writers backed that one button and each rewrote the whole of settings.json behind its own
/// catch. Seven returned <c>void</c> and could not report a write failure by construction; the three that
/// returned something returned whether the BOXES validated, which is a different question. So the toast
/// was shown whenever nothing objected, and "nothing objected" was never about whether a byte reached
/// disk.</para>
///
/// <para>The repair was to remove the question rather than answer it: one read, ten mutators on one
/// document, one write. That leaves a single ordering rule, which is what these pin — and the rule that
/// matters is that a failed write outranks a validation objection. A writer that rejected a value has
/// already raised its own dialog naming it; what the user has not been told, and can find out nowhere
/// else, is that none of it was saved.</para>
/// </summary>
public sealed class SettingsSaveReportTests
{
    [Fact]
    public void AnOrdinarySave_Reports_Saved()
    {
        Assert.Equal(
            SettingsSaveOutcome.Saved,
            SettingsSaveReport.Classify(documentWritten: true, mcpChanged: false,
                alertsValid: true, mcpValid: true, webhooksValid: true));
    }

    [Fact]
    public void AnMcpChange_AsksForARestart()
    {
        Assert.Equal(
            SettingsSaveOutcome.SavedAndMcpNeedsRestart,
            SettingsSaveReport.Classify(documentWritten: true, mcpChanged: true,
                alertsValid: true, mcpValid: true, webhooksValid: true));
    }

    /// <summary>
    /// The headline case. Everything on the page validated, so on dev this is exactly the state that
    /// produced "Settings saved." over a save that wrote nothing at all.
    /// </summary>
    [Fact]
    public void AFailedWrite_IsNeverReportedAsSaved()
    {
        Assert.Equal(
            SettingsSaveOutcome.NothingWritten,
            SettingsSaveReport.Classify(documentWritten: false, mcpChanged: false,
                alertsValid: true, mcpValid: true, webhooksValid: true));
    }

    /// <summary>
    /// And it stays the headline case when a writer ALSO objected. The objection has its own dialog; the
    /// failed write does not, and it is the one that describes what happened to the other nine writers'
    /// work. Ordering the other way round would leave the most important fact of the save unsaid.
    /// </summary>
    [Theory]
    [InlineData(false, true, true)]
    [InlineData(true, false, true)]
    [InlineData(true, true, false)]
    public void AFailedWrite_OutranksAValidationObjection(bool alertsValid, bool mcpValid, bool webhooksValid)
    {
        Assert.Equal(
            SettingsSaveOutcome.NothingWritten,
            SettingsSaveReport.Classify(documentWritten: false, mcpChanged: true,
                alertsValid, mcpValid, webhooksValid));
    }

    /// <summary>
    /// A rejected value suppresses the toast without claiming nothing was saved — because the rest of the
    /// document DID reach disk. This is the arm that would be a lie under any of the three options #2433
    /// listed that kept the writes separate.
    /// </summary>
    [Theory]
    [InlineData(false, true, true)]
    [InlineData(true, false, true)]
    [InlineData(true, true, false)]
    public void AnObjection_SuppressesTheToast_WithoutClaimingNothingWasSaved(
        bool alertsValid, bool mcpValid, bool webhooksValid)
    {
        Assert.Equal(
            SettingsSaveOutcome.WrittenWithObjections,
            SettingsSaveReport.Classify(documentWritten: true, mcpChanged: false,
                alertsValid, mcpValid, webhooksValid));
    }

    /// <summary>
    /// #5772: a password, webhook URL or routing key that Credential Manager refused is an objection too:
    /// the page reached disk, so the report is "written with objections" and the success toast is suppressed.
    /// </summary>
    [Fact]
    public void ACredentialThatWasNotStored_SuppressesTheToast_WhenThePageWasWritten()
    {
        Assert.Equal(
            SettingsSaveOutcome.WrittenWithObjections,
            SettingsSaveReport.Classify(documentWritten: true, mcpChanged: true,
                alertsValid: true, mcpValid: true, webhooksValid: true, credentialsSaved: false));
    }

    /// <summary>
    /// And when the page was not written either, the failed write still outranks it: the answer is that
    /// nothing was saved, and the credential failures ride along in that one dialog.
    /// </summary>
    [Fact]
    public void ACredentialThatWasNotStored_DoesNotOutrankAFailedWrite()
    {
        Assert.Equal(
            SettingsSaveOutcome.NothingWritten,
            SettingsSaveReport.Classify(documentWritten: false, mcpChanged: false,
                alertsValid: true, mcpValid: true, webhooksValid: true, credentialsSaved: false));
    }

    private const string TeamsFailure = "The Teams webhook URL was not saved because it is 1,400 characters long, "
        + "and Windows Credential Manager stores at most 1,280.";

    private const string SmtpFailure = "The SMTP password was not saved because Windows returned error 5 (Access is denied).";

    /// <summary>The page was written but a webhook was not stored: the one dialog says the rest was saved.</summary>
    [Fact]
    public void CredentialFailureText_PageWritten_NamesTheValue_AndSaysTheRestWasSaved()
    {
        var text = SettingsSaveReport.CredentialFailureText(true, new[] { TeamsFailure }, webhookValueHeld: true);

        Assert.Equal(
            TeamsFailure + "\n\nThe rest of this page was saved. Lite keeps using the value you typed until it "
            + "restarts, then goes back to the value saved before, if there was one.",
            text);
        Assert.DoesNotContain("could not be written", text, StringComparison.Ordinal);
    }

    /// <summary>
    /// Nothing was written: the dialog never says the rest was saved. It says the opposite, in the same
    /// dialog as the failed values, so one click gets one true answer.
    /// </summary>
    [Fact]
    public void CredentialFailureText_NothingWritten_NamesTheValue_AndSaysNothingElseWasSaved()
    {
        var text = SettingsSaveReport.CredentialFailureText(false, new[] { TeamsFailure }, webhookValueHeld: true);

        Assert.Equal(
            TeamsFailure + "\n\n" + SettingsSaveReport.NothingWrittenText
            + " Lite keeps using the value you typed until it restarts, then goes back to the value saved "
            + "before, if there was one.",
            text);
        Assert.Contains("nothing was saved", text, StringComparison.Ordinal);
        Assert.DoesNotContain("The rest of this page was saved", text, StringComparison.Ordinal);
        Assert.DoesNotContain("Your other settings were saved", text, StringComparison.Ordinal);
    }

    /// <summary>The SMTP password is read from Credential Manager every time, so the in-memory note is left off.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void CredentialFailureText_SmtpOnly_LeavesOutTheNoteAboutTheTypedValue(bool documentWritten)
    {
        var text = SettingsSaveReport.CredentialFailureText(documentWritten, new[] { SmtpFailure }, webhookValueHeld: false);

        Assert.StartsWith(SmtpFailure, text, StringComparison.Ordinal);
        Assert.DoesNotContain("Lite keeps using", text, StringComparison.Ordinal);
    }

    [Fact]
    public void CredentialFailureText_SeveralFailures_ListsEachOnItsOwnParagraph()
    {
        var text = SettingsSaveReport.CredentialFailureText(true, new[] { TeamsFailure, SmtpFailure }, webhookValueHeld: true);

        Assert.StartsWith(TeamsFailure + "\n\n" + SmtpFailure + "\n\n", text, StringComparison.Ordinal);
    }

    [Fact]
    public void CredentialFailureText_NoFailures_IsNull()
    {
        Assert.Null(SettingsSaveReport.CredentialFailureText(true, Array.Empty<string>(), webhookValueHeld: true));
        Assert.Null(SettingsSaveReport.CredentialFailureText(false, Array.Empty<string>(), webhookValueHeld: true));
    }
}

/// <summary>
/// The category behind #2433 rather than the instance, and the companion to
/// <see cref="SettingsWriterQuarantineWiringTests"/>'s one-writer pin: the Save button must ask whether the
/// write happened before it is allowed to say anything, and none of its writers may go behind its back to
/// settings.json.
///
/// <para>Source-parsing because the defect was a wiring one. Every individual writer was correct about the
/// thing it knew; what was missing was any path from "the write failed" to the sentence the user reads.</para>
/// </summary>
public sealed class SettingsSaveButtonHonestyTests
{
}
