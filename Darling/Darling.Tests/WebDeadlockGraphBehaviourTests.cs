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
using static Darling.Tests.RepoFile;

namespace Darling.Tests;

/// <summary>
/// The web deadlock graph (#5246), from the shipped <c>deadlock-graph.js</c> run under Node
/// (<c>web-deadlock-graph-harness.mjs</c>). Node is skipped when it is not installed.
/// </summary>
public sealed class WebDeadlockGraphBehaviourTests
{
    private static JsonElement Run(string scenario)
    {
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", "web-deadlock-graph-harness.mjs"));
        psi.ArgumentList.Add(PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js"));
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
            if (!proc.WaitForExit(20000))
            {
                proc.Kill(entireProcessTree: true);
                Assert.Fail("the deadlock graph harness did not finish in 20 s for scenario " + scenario);
            }

            Assert.True(proc.ExitCode == 0, "the deadlock graph harness failed for scenario " + scenario + ": " + error.Result);
            using var doc = JsonDocument.Parse(output.Split('\n').First(l => l.StartsWith('{')));
            return doc.RootElement.Clone();
        }
    }

    private static string Str(JsonElement r, string name) => r.GetProperty(name).GetString()!;
    private static int Int(JsonElement r, string name) => r.GetProperty(name).GetInt32();

    [Fact]
    public void TheGraph_IsNotDrawnUntilTheRowIsOpened_AndIsDrawnOnce()
    {
        var r = Run("lazy");
        Assert.Equal("details", Str(r, "tag"));
        Assert.Equal("Graph (2 processes)", Str(r, "summary"));
        Assert.Equal(0, Int(r, "svgBefore"));
        Assert.Equal(1, Int(r, "svgAfter"));
        Assert.Equal(1, Int(r, "svgAfterReopen"));
    }

    [Fact]
    public void TheGraph_DrawsACardPerProcess_AnArrowPerEdge_AndMarksTheVictim()
    {
        var r = Run("draws");
        Assert.Equal(2, Int(r, "nodes"));
        Assert.Equal(1, Int(r, "victims"));
        Assert.Equal(2, Int(r, "paths"));
        Assert.Equal(2, Int(r, "markerEnds"));
        Assert.Equal(0, Int(r, "cycleFrames"));
        Assert.Equal("0 0 700 300", Str(r, "viewBox"));
        Assert.All(r.GetProperty("labels").EnumerateArray(), l => Assert.Equal("t, X", l.GetString()));
        Assert.Contains("KEY AppDb.dbo.t\nWaiter requests X, owner holds U (keylock)", r.GetProperty("titles").EnumerateArray().Select(t => t.GetString()));
        Assert.Equal("SPID 51", r.GetProperty("selectedAtOpen")[0].GetString());
        Assert.Equal("SPID 51 (victim)", Str(r, "head"));
    }

    [Fact]
    public void ClickingOrPressingEnterOnACard_ShowsItsStatementAsText()
    {
        var r = Run("click");
        Assert.Equal("SPID 52", Str(r, "head"));
        Assert.Equal("update dbo.t set a = 1", Str(r, "pre"));
        Assert.Equal(1, Int(r, "cutNote"));
        Assert.Equal(1, Int(r, "selected"));
        Assert.Equal("SPID 51 (victim)", Str(r, "headAfterEnter"));
    }

    [Fact]
    public void ClickingACard_ShowsItsSqlHandlesInStackOrderAsText_AndNothingWhenThereAreNone()
    {
        var r = Run("sqlHandles");
        /* #6205: the handles come before the statement, one frame per line, in the order the page was sent them,
           each with its own statement range, and procedure and line only when the frame has them. */
        Assert.Equal(new[]
            {
                "1 (running)  0x0300AA  stmtstart 20, stmtend 140  dbo.Inner line 9\n3 (caller)  0x0300BB  stmtstart 0, stmtend -1",
                "update dbo.t set a = 1",
            },
            r.GetProperty("pres").EnumerateArray().Select(t => t.GetString()).ToArray());
        Assert.Equal(new[] { "SQL handles (stack order):" },
            r.GetProperty("labels").EnumerateArray().Select(t => t.GetString()).ToArray());
        /* A process without any shows no handle block at all, only its statement. */
        Assert.Single(r.GetProperty("presNoHandles").EnumerateArray());
        Assert.Empty(r.GetProperty("labelsNoHandles").EnumerateArray());
    }

    [Fact]
    public void ClickingACard_ShowsTheProcessLevelHandleAsItsOwnLine_BeforeAnyFrames()
    {
        var r = Run("sqlProcessHandle");
        /* #6205: the handle the graph put on the process element is labelled as the process's own, not numbered. A
           lone one reads "SQL handle"; with frames the block is "stack order" and the own handle leads. */
        var alone = r.GetProperty("alone");
        Assert.Equal("process (own handle)  0x0300CC  stmtstart 4, stmtend 88", alone.GetProperty("pres")[0].GetString());
        Assert.Equal(new[] { "SQL handle:" }, alone.GetProperty("labels").EnumerateArray().Select(t => t.GetString()).ToArray());
        var withFrames = r.GetProperty("withFrames");
        Assert.Equal("process (own handle)  0x0300DD  stmtstart 0, stmtend -1\n1 (running)  0x0300AA  stmtstart 20, stmtend 140",
            withFrames.GetProperty("pres")[0].GetString());
        Assert.Equal(new[] { "SQL handles (stack order):" }, withFrames.GetProperty("labels").EnumerateArray().Select(t => t.GetString()).ToArray());
    }

    [Fact]
    public void HostileStatementText_IsShownAsText_AndCreatesNoElement()
    {
        var r = Run("hostile");
        Assert.Equal(0, Int(r, "scripts"));
        Assert.Contains("<script>alert(1)</script>", Str(r, "pre"));
    }

    [Fact]
    public void SeveralCycles_GetADashedFrameEachAndAreCountedInTheSummary()
    {
        var r = Run("twoCycles");
        Assert.Equal(2, Int(r, "cycleFrames"));
        /* The desktop's rule: a one-node box is no cycle, the page numbers 1..n, and each frame sits 22 outside the cards. */
        Assert.Equal(new[] { "Cycle 1", "Cycle 2" }, r.GetProperty("cycleLabels").EnumerateArray().Select(l => l.GetString()).ToArray());
        Assert.Equal(new[] { "-2,-2,374,304", "358,-2,344,304" }, r.GetProperty("frameRects").EnumerateArray().Select(l => l.GetString()).ToArray());
        Assert.Equal("Graph (2 processes, 2 cycles)", Str(r, "summary"));
    }

    [Fact]
    public void AParallelSelfEdge_IsALoopOverTheCard()
    {
        var r = Run("selfLoop");
        Assert.Equal(0, Int(r, "paths"));
        Assert.Equal(1, Int(r, "ellipses"));
        Assert.Equal(1, Int(r, "arrowheads"));
        Assert.StartsWith("0 -", Str(r, "viewBox"), StringComparison.Ordinal);
        Assert.Equal(0, Int(r, "cycleFrames"));
        Assert.Equal("Graph (1 process)", Str(r, "summary"));
    }

    [Fact]
    public void AnEdgeLabel_ShowsTheTableName_AndTheTooltipTheWholeResource()
    {
        var r = Run("shortLabel");
        Assert.Equal("new_order, X", Str(r, "label"));
        Assert.StartsWith("PAGE hammerdb_tpcc.dbo.new_order\n", Str(r, "title"), StringComparison.Ordinal);
    }

    [Fact]
    public void AStatementTheGraphLeftOff_IsReadFromTheRowsProcessPreview()
    {
        Assert.Equal("from the preview", Str(Run("previewFallback"), "pre"));
    }

    [Fact]
    public void ATooLargeDeadlock_SaysSoInsteadOfDrawing()
    {
        var r = Run("tooLarge");
        Assert.Equal("#text", Str(r, "tag"));
        Assert.Contains("75 processes", Str(r, "text"));
        Assert.Contains("Save XML", Str(r, "text"));
    }

    [Fact]
    public void APreviewXml_SaysTheGraphNeedsTheFullXml()
    {
        var r = Run("truncatedXml");
        Assert.Contains("needs the full XML", Str(r, "preview"));
        Assert.Equal("—", Str(r, "none"));
    }

    /// <summary>#13780: whole XML and no graph is not the same as no XML.</summary>
    [Fact]
    public void WholeXmlWithoutAGraph_SaysSoAndPointsToSaveXml()
    {
        var r = Run("noGraph");
        Assert.Contains("Save XML", Str(r, "whole"), StringComparison.Ordinal);
        Assert.Equal("—", Str(r, "empty"));
        /* The filter's marker in place of the document: nothing to save. */
        Assert.Contains("withheld", Str(r, "withheld"), StringComparison.Ordinal);
        Assert.DoesNotContain("Save XML", Str(r, "withheld"), StringComparison.Ordinal);
        Assert.Contains("needs the full XML", Str(r, "preview"), StringComparison.Ordinal);
    }

    /// <summary>#13781: no lock label covers another label or a card or leaves the picture, and no card line is wider than its card.</summary>
    [Fact]
    public void LabelsAndCardLines_KeepToTheirOwnPlace_ForShortLongAndWideNames()
    {
        static (double X, double Y, double W, double H) Box(JsonElement b) =>
            (b.GetProperty("x").GetDouble(), b.GetProperty("y").GetDouble(), b.GetProperty("w").GetDouble(), b.GetProperty("h").GetDouble());
        static bool Covers((double X, double Y, double W, double H) a, (double X, double Y, double W, double H) b) =>
            a.X < b.X + b.W && b.X < a.X + a.W && a.Y < b.Y + b.H && b.Y < a.Y + a.H;

        var pictures = Run("textBoxes").GetProperty("pictures").EnumerateArray().ToList();
        Assert.NotEmpty(pictures);
        foreach (var picture in pictures)
        {
            var name = Str(picture, "name");
            var view = Box(picture.GetProperty("view"));
            var labels = picture.GetProperty("labels").EnumerateArray().ToList();
            var boxes = labels.Select(Box).ToList();
            Assert.True(boxes.Count == Int(picture, "arrows"), name + ": " + boxes.Count + " labels");
            /* The lock mode stays readable however long the name is. */
            Assert.All(labels, l => Assert.EndsWith(", RangeS-U", Str(l, "text"), StringComparison.Ordinal));
            for (var i = 0; i < boxes.Count; i++)
            {
                var b = boxes[i];
                Assert.True(b.X >= view.X && b.Y >= view.Y && b.X + b.W <= view.X + view.W && b.Y + b.H <= view.Y + view.H, name + ": label " + i + " leaves the picture");
                Assert.DoesNotContain(picture.GetProperty("cards").EnumerateArray(), c => Covers(b, Box(c)));
                Assert.False(boxes.Skip(i + 1).Any(o => Covers(b, o)), name + ": label " + i + " covers another");
            }
            Assert.All(picture.GetProperty("lines").EnumerateArray(), l => Assert.True(l.GetProperty("right").GetDouble() <= 240, name + ": " + Str(l, "text")));
        }
    }

    /// <summary>#13781: an arrow or loop whose label has no place carries the tooltip, and the search for places ends in a graph with very many arrows.</summary>
    [Fact]
    public void WhenThePictureIsFull_TheRemainingArrowsCarryTheirTooltips()
    {
        var r = Run("fullPicture");
        foreach (var name in new[] { "loops", "crowd" })
        {
            var picture = r.GetProperty(name);
            Assert.True(Int(picture, "labels") > 0, name);
            Assert.Equal(Int(picture, "arrows"), Int(picture, "labels") + Int(picture, "tipsOnLines"));
            /* The crowd's last arrow has room, and the work for the picture is used up before it. */
            Assert.True(picture.GetProperty("lastLineHasTip").GetBoolean(), name);
        }
    }

    [Fact]
    public void AnOpenGraph_StaysOpenAcrossARebuild_ForThatServerOnly()
    {
        var r = Run("openSurvivesRebuild");
        Assert.True(r.GetProperty("reopened").GetBoolean());
        Assert.Equal(1, Int(r, "svg"));
        Assert.False(r.GetProperty("otherServerOpen").GetBoolean());
        Assert.Equal(0, Int(r, "otherServerSvg"));
    }
}
