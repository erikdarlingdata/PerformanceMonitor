/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #5320 (the plan viewers half of #4348), the Darling viewer's side. A stored or live plan the statement filter
/// withheld whole is the marker, not a plan. The viewer shows it as withheld
/// (<see cref="SensitiveStatements.WithheldPlanSentence"/>) instead of the parser's "The plan XML could not be read",
/// and the save guard refuses to write it to a file. The control and the guard are the shared
/// <c>PerformanceMonitor.Ui</c> ones Lite uses too.
/// </summary>
public sealed class StatementScrubViewerPlanWithheldTests
{
    private const string Marker = SensitiveStatements.PlaceholderText;

    [Fact]
    public void APlanWithheldWhole_ShowsTheWithheldSentenceInTheViewer_NotAParseError()
    {
        /* #6632: this body hung for 60 s in three Guard-stage runs, as the first WPF body in the process, so the hang guard's
           report (#6216) could say only "the body named no step". Each step below is named so the next report says which call
           it stopped in: the control's constructor (the process's first WPF use: InitializeComponent, theme and system
           resources), the marker path of LoadPlan, the reads of the result, or Cleanup. */
        StaTestThread.Run(() =>
        {
            StaTestThread.Step("new PlanViewerControl(): InitializeComponent, the process's first WPF use in a Guard run");
            var control = new PlanViewerControl();
            try
            {
                StaTestThread.Step("LoadPlan(marker): the withheld path, which returns before its first await");
                control.LoadPlan(Marker, "Stored Plan").GetAwaiter().GetResult();

                StaTestThread.Step("reading the empty-state title and visibilities");
                var title = (TextBlock)control.FindName("EmptyStateTitle");
                Assert.Equal("This plan was withheld by the statement filter.", title.Text);
                Assert.DoesNotContain("could not be read", title.Text, StringComparison.Ordinal);
                Assert.Equal(Visibility.Visible, ((UIElement)control.FindName("EmptyState")).Visibility);
                Assert.Equal(Visibility.Collapsed, ((UIElement)control.FindName("EmptyStateDetail")).Visibility);
                Assert.Equal(Visibility.Collapsed, ((UIElement)control.FindName("PlanScrollViewer")).Visibility);
            }
            finally
            {
                StaTestThread.Step("Cleanup(): unsubscribing from ThemeManager.ThemeChanged");
                control.Cleanup();
            }
        });
    }

    [Fact]
    public void TheWithheldGuard_RefusesOnlyTheMarker_AndARealPlanIsUnchanged()
    {
        Assert.Equal(SensitiveStatements.WithheldPlanSentence, WithheldPlanGuard.WithheldSentence(Marker));
        Assert.Equal(SensitiveStatements.WithheldPlanSentence, WithheldPlanGuard.WithheldSentence("  " + Marker + "\r\n"));

        var plain = "<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\"><BatchSequence><Batch><Statements>"
            + "<StmtSimple StatementText=\"" + StatementScrubCanary.PlainStatement + "\" /></Statements></Batch></BatchSequence></ShowPlanXML>";

        Assert.Null(WithheldPlanGuard.WithheldSentence(plain));
        Assert.Null(WithheldPlanGuard.WithheldSentence(StatementScrubCanary.CanaryPlan()));
        Assert.Null(WithheldPlanGuard.WithheldSentence(null));
        Assert.Null(WithheldPlanGuard.WithheldSentence(string.Empty));

        /* A real plan is not refused, and nothing is shown for it (a refusal would put up a message box). */
        Assert.False(WithheldPlanGuard.RefuseSave(plain));
        Assert.False(WithheldPlanGuard.RefuseSave(null));
    }

    /// <summary>
    /// #5367: a withheld deadlock graph or blocked process report is not "a plan", so its save refusal names what is
    /// being saved; the plan viewers keep their existing sentence word for word.
    /// </summary>
    [Fact]
    public void TheWithheldSentence_NamesWhatIsSaved_AndThePlanSentenceIsUnchanged()
    {
        Assert.Equal("This plan was withheld by the statement filter.", WithheldPlanGuard.WithheldSentenceFor("plan"));
        Assert.Equal(SensitiveStatements.WithheldPlanSentence, WithheldPlanGuard.WithheldSentenceFor("plan"));
        Assert.Equal("This deadlock graph was withheld by the statement filter.", WithheldPlanGuard.WithheldSentenceFor("deadlock graph"));
        Assert.Equal("This blocked process report was withheld by the statement filter.", WithheldPlanGuard.WithheldSentenceFor("blocked process report"));
    }
}
