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
/// The web time range picker (#5562) under Node, skipped where Node is not installed. The grammar module
/// (<c>wwwroot/js/time-range.js</c>) runs every row of the shared fixture the C# parser runs
/// (<c>Fixtures/time-range-cases.json</c>), so the two cannot drift. The picker's DOM
/// (<c>time-range-picker.js</c>) runs in a stand-in DOM, and the server page's use of it runs through the kept-history harness.
/// </summary>
public sealed class WebTimeRangeTests
{
    private static readonly string s_jsDir = PathTo("Darling", "PerformanceMonitor.Darling.Service", "wwwroot", "js");

    /// <summary>Runs a harness script and parses the one line of JSON it prints; skips when Node is missing.</summary>
    private static bool TryRunNode(string script, out JsonElement result, params string[] args)
    {
        result = default;
        var psi = new ProcessStartInfo("node") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        psi.ArgumentList.Add(PathTo("Darling", "Darling.Tests", script));
        foreach (var arg in args)
        {
            psi.ArgumentList.Add(arg);
        }

        Process proc;
        try
        {
            proc = Process.Start(psi)!;
        }
        catch (Win32Exception)
        {
            Assert.Skip("Node is not installed, so the shipped page script cannot be run.");
            return false;
        }

        using (proc)
        {
            var error = proc.StandardError.ReadToEndAsync();
            var output = proc.StandardOutput.ReadToEnd().Trim();
            if (!proc.WaitForExit(30000))
            {
                proc.Kill(entireProcessTree: true);
                Assert.Fail("the harness " + script + " did not finish in 30 s");
            }

            Assert.True(proc.ExitCode == 0, "the harness " + script + " failed: " + error.Result);
            using var doc = JsonDocument.Parse(output);
            result = doc.RootElement.Clone();
            return true;
        }
    }

    /// <summary>Every row of the shared fixture, through the web module: start, end, live, the echo text and the error code.</summary>
    [Fact]
    public void TheWebModule_RunsEveryRowOfTheSharedFixture()
    {
        var fixturePath = PathTo("Darling", "Darling.Tests", "Fixtures", "time-range-cases.json");
        if (!TryRunNode("time-range-harness.mjs", out var r, s_jsDir, fixturePath)) return;

        using var fixture = JsonDocument.Parse(System.IO.File.ReadAllText(fixturePath));
        var rows = fixture.RootElement.GetProperty("cases").GetArrayLength();
        Assert.True(rows >= 100, "The shared fixture has " + rows + " rows; it held 100 when the web module was written.");
        Assert.Equal(rows, r.GetProperty("total").GetInt32());
        Assert.Equal(fixture.RootElement.GetProperty("minimumSpanMinutes").GetInt32(), r.GetProperty("minimumSpanMinutes").GetInt32());

        var failures = r.GetProperty("failures").EnumerateArray().Select(e => e.GetString()!).ToArray();
        Assert.True(failures.Length == 0, failures.Length + " fixture rows differ in the web module:\n" + string.Join("\n", failures.Take(20)));
        Assert.Equal(rows, r.GetProperty("passed").GetInt32());
    }

    /// <summary>#7940: a typed length that is not a whole number of minutes ("7.5 minutes", 450 seconds) is named, identified and measured with one
    /// minute count, and its id reads back as the range the name says. A whole number of minutes is untouched.</summary>
    [Fact]
    public void AFractionalMinuteLength_IsNamedIdentifiedAndMeasuredAlike_InTheWebModule()
    {
        var fixturePath = PathTo("Darling", "Darling.Tests", "Fixtures", "time-range-cases.json");
        if (!TryRunNode("time-range-harness.mjs", out var r, s_jsDir, fixturePath)) return;

        var fractional = r.GetProperty("fractional");
        Assert.Equal(450_000, fractional.GetProperty("typedSpanMs").GetInt64());

        var seven = fractional.GetProperty("sevenAndAHalf");
        Assert.Equal("7m", seven.GetProperty("length").GetString());
        Assert.Equal("Past 7 minutes", seven.GetProperty("name").GetString());
        Assert.Equal("7m", seven.GetProperty("id").GetString());
        Assert.Equal(7 * 60_000, seven.GetProperty("idSpanMs").GetInt64());

        var ninety = fractional.GetProperty("ninetySeconds");
        Assert.Equal("1m", ninety.GetProperty("length").GetString());
        Assert.Equal("Past minute", ninety.GetProperty("name").GetString());
        Assert.Equal("1m", ninety.GetProperty("id").GetString());

        var whole = fractional.GetProperty("whole");
        Assert.Equal("45m", whole.GetProperty("length").GetString());
        Assert.Equal("Past 45 minutes", whole.GetProperty("name").GetString());
        Assert.Equal("45m", whole.GetProperty("id").GetString());
    }

    private static string[] Strings(JsonElement node, string name) =>
        node.GetProperty(name).EnumerateArray().Select(e => e.GetString()!).ToArray();

    /// <summary>The closed picker: the button names the range, the resolved start, end and zone sit beside it, and the reads get a
    /// whole-hours window.</summary>
    [Fact]
    public void TheClosedPicker_NamesTheRange_AndShowsTheResolvedStartEndAndZone()
    {
        if (!TryRunNode("time-range-picker-harness.mjs", out var r, s_jsDir)) return;

        var closed = r.GetProperty("closed");
        Assert.Equal("Past day", closed.GetProperty("button").GetString());
        Assert.Equal("10/07 7:01 AM - 10/08 7:01 AM (UTC-04:00)", closed.GetProperty("detail").GetString());
        Assert.Equal("Time range: Past day, 10/07 7:01 AM - 10/08 7:01 AM (UTC-04:00)", closed.GetProperty("ariaLabel").GetString());
        Assert.Equal("false", closed.GetProperty("expanded").GetString());
        Assert.Equal("dialog", closed.GetProperty("haspopup").GetString());
        Assert.Equal(24, closed.GetProperty("windowHours").GetInt32());
        Assert.Equal(JsonValueKind.Null, closed.GetProperty("windowAsOf").ValueKind);
    }

    /// <summary>The popup lists the nine short presets and the eight calendar periods with their current lengths, greys out what is
    /// longer than the reach with the reason, and carries accessible names.</summary>
    [Fact]
    public void TheOpenPopup_ListsEveryPresetAndPeriod_AndGreysOutWhatTheReadsCannotReach()
    {
        if (!TryRunNode("time-range-picker-harness.mjs", out var r, s_jsDir)) return;

        var open = r.GetProperty("open");
        Assert.Equal("true", open.GetProperty("expanded").GetString());
        Assert.Equal("dialog", open.GetProperty("role").GetString());
        Assert.Equal("Time range options", open.GetProperty("dialogLabel").GetString());
        Assert.Equal("Type a time range", open.GetProperty("textLabel").GetString());
        Assert.Equal(new[] { "Range start", "Range end" }, Strings(open, "pickLabels"));
        Assert.True(open.GetProperty("focusedText").GetBoolean());
        Assert.Equal(1, open.GetProperty("documentMousedownListeners").GetInt32());
        Assert.Equal("2026-10-07T07:01", open.GetProperty("from").GetString());
        Assert.Equal("2026-10-08T07:01", open.GetProperty("to").GetString());

        var names = open.GetProperty("items").EnumerateArray().Select(i => i.GetProperty("name").GetString()).ToArray();
        Assert.Equal(
            new[]
            {
                "Past 5 minutes", "Past 15 minutes", "Past 30 minutes", "Past hour", "Past 4 hours", "Past day", "Past 2 days", "Past week", "Past 30 days",
                "Today", "Yesterday", "Week to Date", "Previous Week", "Month to Date", "Previous Month", "Year to Date", "Previous Year",
            },
            names);

        /* At Oct 8 7:01 am the week so far is 3d, last week is exactly the 7 days the reads reach, and everything longer is greyed out. */
        var lengths = open.GetProperty("items").EnumerateArray().ToDictionary(i => i.GetProperty("name").GetString()!, i => i.GetProperty("length").GetString());
        Assert.Equal("7h 1m", lengths["Today"]);
        Assert.Equal("1d", lengths["Yesterday"]);
        Assert.Equal("3d", lengths["Week to Date"]);
        Assert.Equal("7d", lengths["Previous Week"]);
        var disabled = Strings(open, "disabled").Select(d => d.Split(" | ")[0]).ToArray();
        Assert.Equal(new[] { "Past 30 days", "Month to Date", "Previous Month", "Year to Date", "Previous Year" }, disabled);
        Assert.All(Strings(open, "disabled"), d => Assert.Contains("reach at most 7 days", d));
        Assert.Contains(open.GetProperty("items").EnumerateArray(), i => i.GetProperty("name").GetString() == "Past day" && i.GetProperty("pressed").GetString() == "true");
    }

    /// <summary>Typing shows the parsed range before Apply; Enter applies; a range under five minutes, past the reach, or nonsense is
    /// refused with the reason, Apply is disabled and Enter does nothing.</summary>
    [Fact]
    public void TheTextBox_PreviewsBeforeApply_AppliesOnEnter_AndRefusesWithTheReason()
    {
        if (!TryRunNode("time-range-picker-harness.mjs", out var r, s_jsDir)) return;

        var ok = r.GetProperty("typedOk");
        Assert.Equal("45m  10/08 6:16 AM - 10/08 7:01 AM (UTC-04:00)", ok.GetProperty("preview").GetString());
        Assert.Contains("trp-ok", ok.GetProperty("previewClass").GetString());
        Assert.False(ok.GetProperty("applyDisabled").GetBoolean());

        var applied = r.GetProperty("typedApplied");
        var change = Assert.Single(applied.GetProperty("changes").EnumerateArray());
        Assert.Equal("45m", change.GetProperty("id").GetString());
        Assert.Equal("Past 45 minutes", applied.GetProperty("button").GetString());
        Assert.False(applied.GetProperty("open").GetBoolean());
        Assert.Equal(0, applied.GetProperty("docListeners").GetInt32());
        /* A sub-hour range is read as the whole hour that holds it, live (no end time), and trimmed by the page. */
        Assert.Equal(1, applied.GetProperty("window").GetProperty("hours").GetInt32());
        Assert.Equal(JsonValueKind.Null, applied.GetProperty("window").GetProperty("asOf").ValueKind);

        Assert.Equal("That range is only 3m long. The shortest range is 5 minutes.", r.GetProperty("tooShort").GetProperty("preview").GetString());
        Assert.True(r.GetProperty("tooShort").GetProperty("applyDisabled").GetBoolean());
        Assert.Equal("This page's reads reach at most 7 days back.", r.GetProperty("tooLong").GetProperty("preview").GetString());
        Assert.Contains("trp-error", r.GetProperty("nonsense").GetProperty("previewClass").GetString());
        Assert.True(r.GetProperty("nonsense").GetProperty("applyDisabled").GetBoolean());
        Assert.True(r.GetProperty("empty").GetProperty("applyDisabled").GetBoolean());
        Assert.Equal(0, r.GetProperty("refusedChanges").GetInt32());
        Assert.True(r.GetProperty("stillOpen").GetBoolean());
    }

    /// <summary>Esc closes the popup from the text box and returns focus to the button; a press outside closes it without a change,
    /// one inside does not; the document listener exists only while the popup is open.</summary>
    [Fact]
    public void TheKeyboardAndFocus_EscClosesAndReturnsFocus_AndTheDocumentListenerGoesWithThePopup()
    {
        if (!TryRunNode("time-range-picker-harness.mjs", out var r, s_jsDir)) return;

        var esc = r.GetProperty("escape");
        Assert.False(esc.GetProperty("open").GetBoolean());
        Assert.True(esc.GetProperty("focusOnButton").GetBoolean());
        Assert.Equal("false", esc.GetProperty("expanded").GetString());
        Assert.Equal(0, esc.GetProperty("popups").GetInt32());
        Assert.Equal(0, esc.GetProperty("docListeners").GetInt32());

        var outside = r.GetProperty("outside");
        Assert.True(outside.GetProperty("stillOpenAfterInside").GetBoolean());
        Assert.False(outside.GetProperty("openAfterOutside").GetBoolean());
        Assert.Equal(0, outside.GetProperty("changes").GetInt32());
        Assert.Equal(0, outside.GetProperty("docListeners").GetInt32());
    }

    /// <summary>A preset applies at once, a greyed-out one does nothing, a calendar period holds its spec; the date boxes write the
    /// typed form and preview it.</summary>
    [Fact]
    public void ThePresetsAndThePick_ApplyHoldAndPreview()
    {
        if (!TryRunNode("time-range-picker-harness.mjs", out var r, s_jsDir)) return;

        var presets = r.GetProperty("presets");
        Assert.Equal("Past 15 minutes", presets.GetProperty("afterPreset").GetProperty("button").GetString());
        Assert.Equal("15m", Assert.Single(presets.GetProperty("afterPreset").GetProperty("changes").EnumerateArray()).GetProperty("id").GetString());
        Assert.Equal(1, presets.GetProperty("afterDisabled").GetProperty("changes").GetInt32());
        Assert.True(presets.GetProperty("afterDisabled").GetProperty("open").GetBoolean());
        var period = presets.GetProperty("afterPeriod");
        Assert.Equal("Previous Week", period.GetProperty("button").GetString());
        Assert.Equal("09/28 12:00 AM - 10/05 12:00 AM (UTC-04:00)", period.GetProperty("detail").GetString());
        Assert.Equal(168, period.GetProperty("window").GetProperty("hours").GetInt32());
        Assert.Equal("2026-10-05T04:00:00.000Z", period.GetProperty("window").GetProperty("asOf").GetString());

        var picked = r.GetProperty("picked");
        Assert.Equal("2026-10-01 13:00 - 2026-10-01 15:00", picked.GetProperty("text").GetString());
        Assert.Equal("2h  10/01 1:00 PM - 10/01 3:00 PM (UTC-04:00)", picked.GetProperty("preview").GetString());

        // Review r1 M3: moving only the start of a live range leaves the end as "now", so the range keeps refreshing; typing an end fixes it.
        var liveEnd = r.GetProperty("liveEnd");
        Assert.Equal("2026-10-08 05:00 - now", liveEnd.GetProperty("startOnly").GetString());
        Assert.Equal("2026-10-08 05:00 - 2026-10-08 07:00", liveEnd.GetProperty("edited").GetString());

        // Review r1 M2: an end at or after now is a live range ending now (no as_of); one in the past keeps its as_of.
        var futureEnd = r.GetProperty("futureEnd");
        Assert.True(futureEnd.GetProperty("future").GetProperty("live").GetBoolean());
        Assert.Equal(JsonValueKind.Null, futureEnd.GetProperty("future").GetProperty("asOf").ValueKind);
        Assert.Equal(3, futureEnd.GetProperty("future").GetProperty("hours").GetInt32());
        Assert.False(futureEnd.GetProperty("past").GetProperty("live").GetBoolean());
        Assert.NotEqual(JsonValueKind.Null, futureEnd.GetProperty("past").GetProperty("asOf").ValueKind);

        // Review r2 M1: a fixed range that starts in the future is refused with its reason, Apply stays off and nothing is held.
        var futureStart = r.GetProperty("futureStart");
        Assert.Equal("That range has not started yet.", futureStart.GetProperty("preview").GetString());
        Assert.True(futureStart.GetProperty("applyDisabled").GetBoolean());
        Assert.Equal(0, futureStart.GetProperty("changes").GetInt32());
    }

    /// <summary>Compact moves the detail into the tooltip; the sample-interval note shows when the span holds fewer than three samples;
    /// select() refuses a range the page cannot take; the catalog's
    /// max_hours is the reach; a live range slides on refresh.</summary>
    [Fact]
    public void TheNotesTheReachAndTheClock_FollowTheirInputs()
    {
        if (!TryRunNode("time-range-picker-harness.mjs", out var r, s_jsDir)) return;

        Assert.Equal(string.Empty, r.GetProperty("compact").GetProperty("detail").GetString());
        Assert.Equal("Past day, 10/07 7:01 AM - 10/08 7:01 AM (UTC-04:00)", r.GetProperty("compact").GetProperty("title").GetString());
        Assert.Equal("Data here is collected every 5 minutes.", r.GetProperty("notes").GetProperty("short").GetString());

        var select = r.GetProperty("select");
        Assert.Contains("7 days", select.GetProperty("tooLong").GetString());
        Assert.Contains("shortest range is 5 minutes", select.GetProperty("tooShort").GetString());
        Assert.Equal(JsonValueKind.Null, select.GetProperty("ok").ValueKind);
        Assert.Equal(new[] { "1h" }, Strings(select, "changes"));

        var reach = r.GetProperty("reach");
        Assert.Equal(2160, reach.GetProperty("reach").GetInt32());
        Assert.Equal(300000, reach.GetProperty("interval").GetInt32());
        Assert.Equal(JsonValueKind.Null, reach.GetProperty("noInterval").ValueKind);
        Assert.Equal(168, reach.GetProperty("none").GetInt32());
        Assert.Equal(168, reach.GetProperty("absent").GetInt32());
        Assert.Equal(new[] { "Year to Date", "Previous Year" }, Strings(reach, "items"));

        var slides = r.GetProperty("slides");
        Assert.Equal("10/08 6:01 AM - 10/08 7:01 AM (UTC-04:00)", slides.GetProperty("first").GetString());
        Assert.Equal("10/08 7:01 AM - 10/08 8:01 AM (UTC-04:00)", slides.GetProperty("second").GetString());
        Assert.Equal("Previous Month", slides.GetProperty("afterSetSpec").GetString());
        Assert.Equal("previous-month", slides.GetProperty("specId").GetString());
    }

    /// <summary>#10570: a picker given a German locale shows its start and end in German beside the button, in its accessible name, in
    /// the compact tooltip and in the preview before Apply. The year shows only when the range reaches into another year, the seconds
    /// only on a fixed range that has them, and the range it raises keeps the fixed label the shared fixture pins.</summary>
    [Fact]
    public void ThePickerText_FollowsTheLocale_AndTheRaisedRangeKeepsTheFixedLabel()
    {
        if (!TryRunNode("time-range-picker-harness.mjs", out var r, s_jsDir)) return;

        var german = r.GetProperty("german");
        Assert.Equal("07.10. 07:01 - 08.10. 07:01 (UTC-04:00)", german.GetProperty("detail").GetString());
        Assert.Equal("Time range: Past day, 07.10. 07:01 - 08.10. 07:01 (UTC-04:00)", german.GetProperty("ariaLabel").GetString());
        Assert.Equal("Past day, 07.10. 07:01 - 08.10. 07:01 (UTC-04:00)", german.GetProperty("title").GetString());
        Assert.Equal("45m  08.10. 06:16 - 08.10. 07:01 (UTC-04:00)", german.GetProperty("preview").GetString());
        Assert.Equal("08.10. 06:16 - 08.10. 07:01 (UTC-04:00)", german.GetProperty("afterApply").GetString());
        Assert.Equal(new[] { "45m  Oct 8, 6:16 am - Oct 8, 7:01 am (UTC-04:00)" }, Strings(german, "applied"));
        Assert.Equal("4d  30.12.2025 00:00 - 03.01.2026 00:00 (UTC-05:00)", german.GetProperty("otherYear").GetString());
        Assert.Equal("1h 59m  01.10. 13:00:30 - 01.10. 15:00 (UTC-04:00)", german.GetProperty("seconds").GetString());
        Assert.Equal("4d  12/30/2025 12:00 AM - 01/03/2026 12:00 AM (UTC-05:00)", german.GetProperty("usOtherYear").GetString());
    }

    /// <summary>#10688: a picker given no locale shows the browser's own, in the picker's zone. The harness runs Node at UTC and makes its
    /// default locale German, so a hardcoded English default or a display zone left to the host shows in the text.</summary>
    [Fact]
    public void APickerWithNoLocale_ShowsTheBrowsersLocale_InThePickersZone()
    {
        if (!TryRunNode("time-range-picker-harness.mjs", out var r, s_jsDir)) return;

        var d = r.GetProperty("defaultLocale");
        Assert.Equal("UTC", d.GetProperty("host").GetProperty("zone").GetString());
        Assert.Equal(0, d.GetProperty("host").GetProperty("offsetMinutes").GetInt32());
        Assert.Equal("de-DE", d.GetProperty("defaultLocale").GetString());
        Assert.Equal("07.10. 07:01 - 08.10. 07:01 (UTC-04:00)", d.GetProperty("detail").GetString());
        Assert.Equal("Time range: Past day, 07.10. 07:01 - 08.10. 07:01 (UTC-04:00)", d.GetProperty("ariaLabel").GetString());
        Assert.Equal("45m  08.10. 06:16 - 08.10. 07:01 (UTC-04:00)", d.GetProperty("preview").GetString());
    }

    /// <summary>#10688: an empty or a null locale is the browser's own, the same as an undefined one, on a module whose formatter cache is
    /// still cold (the first call a page makes), not Intl's refusal of the tag.</summary>
    [Fact]
    public void AnEmptyOrNullLocale_IsTheBrowsersOwn_OnAColdModule()
    {
        if (!TryRunNode("time-range-picker-harness.mjs", out var r, s_jsDir)) return;

        var d = r.GetProperty("defaultLocale");
        Assert.Equal("07.10. 07:01 - 08.10. 07:01 (UTC-04:00)", d.GetProperty("coldEmpty").GetString());
        Assert.Equal("07.10. 07:01 - 08.10. 07:01 (UTC-04:00)", d.GetProperty("coldNull").GetString());
        Assert.Equal("1d  07.10. 07:01 - 08.10. 07:01 (UTC-04:00)", d.GetProperty("coldNullLabel").GetString());
    }

    /// <summary>#10688: the seconds show only on a fixed range, so a relative, a since and a calendar range at a now with seconds read in
    /// whole minutes.</summary>
    [Fact]
    public void ALiveRange_ReadsInWholeMinutes_AtANowWithSeconds()
    {
        if (!TryRunNode("time-range-picker-harness.mjs", out var r, s_jsDir)) return;

        var live = r.GetProperty("liveSeconds");
        Assert.Equal("10/08 6:01 AM - 10/08 7:01 AM (UTC-04:00)", live.GetProperty("relative").GetString());
        Assert.Equal("10/08 6:01 AM - 10/08 7:01 AM (UTC-04:00)", live.GetProperty("since").GetString());
        Assert.Equal("10/08 12:00 AM - 10/08 7:01 AM (UTC-04:00)", live.GetProperty("today").GetString());
    }

    /// <summary>#10688: the year shows when the range crosses the locale's own calendar's year line. Jan 5 to Jan 7 2026 is in the
    /// Persian year 1404 and the now (Oct 8 2026) in 1405, so a Persian-calendar picker shows the year a Gregorian one leaves out.</summary>
    [Fact]
    public void TheYear_FollowsTheLocalesOwnCalendar()
    {
        if (!TryRunNode("time-range-picker-harness.mjs", out var r, s_jsDir)) return;

        var calendar = r.GetProperty("otherCalendar");
        Assert.Equal("2d  01/05 12:00 AM - 01/07 12:00 AM (UTC-05:00)", calendar.GetProperty("gregorian").GetString());
        var persian = calendar.GetProperty("persian").GetString()!;
        Assert.StartsWith("2d  ", persian);
        Assert.Contains("/1404", persian);
        Assert.DoesNotContain("2026", persian);
    }

    /// <summary>#10688: a bound in the fall-back hour carries its offset in the locale text: the first 01:10 is -04:00 and the second
    /// 01:50 is -05:00.</summary>
    [Fact]
    public void ABoundInTheFallBackHour_CarriesItsOffset_InTheLocaleText()
    {
        if (!TryRunNode("time-range-picker-harness.mjs", out var r, s_jsDir)) return;

        var fallBack = r.GetProperty("fallBack");
        Assert.Equal("1h 40m  11/02/2025 1:10 AM -04:00 - 11/02/2025 1:50 AM -05:00 (UTC-04:00 to UTC-05:00)", fallBack.GetProperty("us").GetString());
        Assert.Equal("1h 40m  02.11.2025 01:10 -04:00 - 02.11.2025 01:50 -05:00 (UTC-04:00 to UTC-05:00)", fallBack.GetProperty("de").GetString());
    }

    /// <summary>#10688: clearing a date box before Apply clears the text it wrote, the preview and Apply, so Enter and Apply raise nothing;
    /// a range typed after that is left alone.</summary>
    [Fact]
    public void ClearingADateBox_ClearsItsTextThePreviewAndApply()
    {
        if (!TryRunNode("time-range-picker-harness.mjs", out var r, s_jsDir)) return;

        var c = r.GetProperty("clearedBox");
        Assert.Equal("2h  10/01 1:00 PM - 10/01 3:00 PM (UTC-04:00)", c.GetProperty("picked").GetProperty("preview").GetString());
        Assert.False(c.GetProperty("picked").GetProperty("applyDisabled").GetBoolean());
        Assert.Equal(string.Empty, c.GetProperty("cleared").GetProperty("text").GetString());
        Assert.Equal("Enter an end time.", c.GetProperty("cleared").GetProperty("preview").GetString());
        Assert.Equal("trp-preview trp-error", c.GetProperty("cleared").GetProperty("previewClass").GetString());
        Assert.True(c.GetProperty("cleared").GetProperty("applyDisabled").GetBoolean());
        Assert.Equal(0, c.GetProperty("afterEnterAndApply").GetProperty("changes").GetInt32());
        Assert.Equal("Enter an end time.", c.GetProperty("afterEnterAndApply").GetProperty("preview").GetString());
        Assert.Equal("Enter an end time.", c.GetProperty("afterEnterAndApply").GetProperty("applyTitle").GetString());
        Assert.True(c.GetProperty("afterEnterAndApply").GetProperty("open").GetBoolean());
        Assert.Equal("45m", c.GetProperty("typedThenCleared").GetProperty("text").GetString());
        Assert.Equal("45m  10/08 6:16 AM - 10/08 7:01 AM (UTC-04:00)", c.GetProperty("typedThenCleared").GetProperty("preview").GetString());
        Assert.False(c.GetProperty("typedThenCleared").GetProperty("applyDisabled").GetBoolean());
    }

    /// <summary>#10688: editing only the end keeps the held start instant. A start at the second 01:30:15 of the fall-back night stays that
    /// instant, its seconds and its -05:00, instead of being read back from the box's 01:30 as the first pass; an end before it is
    /// refused and Enter does not fall back to the box's wall minutes.</summary>
    [Fact]
    public void EditingOnlyTheEnd_KeepsTheHeldStartInstant()
    {
        if (!TryRunNode("time-range-picker-harness.mjs", out var r, s_jsDir)) return;

        var k = r.GetProperty("keptStart");
        Assert.Equal("2025-11-02T01:30", k.GetProperty("opened").GetProperty("from").GetString());
        Assert.Equal("2025-11-02T03:00", k.GetProperty("opened").GetProperty("to").GetString());
        Assert.Equal("The end is before the start.", k.GetProperty("endBeforeKept").GetProperty("preview").GetString());
        Assert.True(k.GetProperty("endBeforeKept").GetProperty("applyDisabled").GetBoolean());
        Assert.Equal(0, k.GetProperty("refusedChanges").GetInt32());
        Assert.Equal("2025-11-02 01:30:15 - 2025-11-02 04:00", k.GetProperty("endOnly").GetProperty("text").GetString());
        Assert.Equal("2h 29m  11/02/2025 1:30:15 AM -05:00 - 11/02/2025 4:00 AM (UTC-05:00)", k.GetProperty("endOnly").GetProperty("preview").GetString());
        Assert.Equal(new[] { "fixed:2025-11-02T06:30:15Z/2025-11-02T09:00:00Z" }, Strings(k, "applied"));
    }

    /// <summary>#10715: changing only the start of a fixed range keeps the untouched end's instant. An end at 01:30:15 on the first pass of
    /// the fall-back hour stays that instant instead of being read back from the box's 01:30 as the second pass, 59 min 45 s later.</summary>
    [Fact]
    public void ChangingOnlyTheStart_KeepsTheUntouchedEndInstant()
    {
        if (!TryRunNode("time-range-picker-harness.mjs", out var r, s_jsDir)) return;

        var k = r.GetProperty("keptEnd");
        Assert.Equal("2025-11-02T00:00", k.GetProperty("opened").GetProperty("from").GetString());
        Assert.Equal("2025-11-02T01:30", k.GetProperty("opened").GetProperty("to").GetString());
        Assert.Equal("2025-11-02 00:30 - 2025-11-02 01:30:15", k.GetProperty("startOnly").GetProperty("text").GetString());
        Assert.False(k.GetProperty("startOnly").GetProperty("applyDisabled").GetBoolean());
        Assert.Equal(new[] { "fixed:2025-11-02T04:30:00Z/2025-11-02T05:30:15Z" }, Strings(k, "applied"));
    }

    /// <summary>#10715: pasting the text the date boxes wrote back into the text box hands the range to the text, so clearing a box
    /// afterwards leaves the pasted range and its Apply alone.</summary>
    [Fact]
    public void APastedRange_SurvivesAClearedDateBox()
    {
        if (!TryRunNode("time-range-picker-harness.mjs", out var r, s_jsDir)) return;

        var c = r.GetProperty("pastedRange");
        Assert.Equal("2026-10-01 13:00 - 2026-10-01 15:00", c.GetProperty("written").GetString());
        Assert.Equal("2026-10-01 13:00 - 2026-10-01 15:00", c.GetProperty("afterClear").GetProperty("text").GetString());
        Assert.Equal("trp-preview trp-ok", c.GetProperty("afterClear").GetProperty("previewClass").GetString());
        Assert.False(c.GetProperty("afterClear").GetProperty("applyDisabled").GetBoolean());
        Assert.Equal(new[] { "fixed:2026-10-01T17:00:00Z/2026-10-01T19:00:00Z" }, Strings(c, "applied"));
    }

    /// <summary>#10715: a live range's end moved away and back to the opening minute is an edited end, so Apply holds a fixed range at that
    /// minute, not a since-range that keeps sliding with the clock.</summary>
    [Fact]
    public void ALiveEnd_MovedAwayAndBack_IsAFixedRange()
    {
        if (!TryRunNode("time-range-picker-harness.mjs", out var r, s_jsDir)) return;

        var e = r.GetProperty("restoredEnd");
        Assert.Equal("2026-10-08T07:01", e.GetProperty("opening").GetString());
        Assert.Equal("2026-10-08 03:01 - 2026-10-08 07:01", e.GetProperty("restored").GetProperty("text").GetString());
        Assert.Equal(new[] { "fixed:2026-10-08T07:01:00Z/2026-10-08T11:01:00Z" }, Strings(e, "applied"));
        Assert.False(e.GetProperty("live").GetBoolean());
    }

    /// <summary>#10715: a since draft inside a two-hour page's reach that has aged past it by Apply is refused with the reason in the
    /// preview and Apply goes off, instead of Apply doing nothing and saying nothing.</summary>
    [Fact]
    public void ASinceDraft_ThatAgedPastTheReach_ShowsTheRefusalOnApply()
    {
        if (!TryRunNode("time-range-picker-harness.mjs", out var r, s_jsDir)) return;

        var a = r.GetProperty("agedSince");
        Assert.Equal("trp-preview trp-ok", a.GetProperty("drafted").GetProperty("previewClass").GetString());
        Assert.False(a.GetProperty("drafted").GetProperty("applyDisabled").GetBoolean());
        Assert.Equal("This page's reads reach at most 2 hours back.", a.GetProperty("afterApply").GetProperty("preview").GetString());
        Assert.Equal("trp-preview trp-error", a.GetProperty("afterApply").GetProperty("previewClass").GetString());
        Assert.True(a.GetProperty("afterApply").GetProperty("applyDisabled").GetBoolean());
        Assert.Equal(0, a.GetProperty("changes").GetInt32());
        Assert.True(a.GetProperty("open").GetBoolean());
    }

    /// <summary>#10715: with both date boxes picked, a range typed over their text stays when a box is then cleared. Only the boxes' own
    /// text goes with a cleared box.</summary>
    [Fact]
    public void ARangeTypedOverThePick_StaysWhenABoxIsCleared()
    {
        if (!TryRunNode("time-range-picker-harness.mjs", out var r, s_jsDir)) return;

        var t = r.GetProperty("typedOverPick");
        Assert.Equal("45m", t.GetProperty("text").GetString());
        Assert.Equal("45m  10/08 6:16 AM - 10/08 7:01 AM (UTC-04:00)", t.GetProperty("preview").GetString());
        Assert.False(t.GetProperty("applyDisabled").GetBoolean());
    }

    /// <summary>#10715: with a picked start held, a different fixed range typed in is previewed with the start it was typed with, not the
    /// held start instant.</summary>
    [Fact]
    public void AFixedRangeTypedOverAPickedStart_KeepsTheTypedStart()
    {
        if (!TryRunNode("time-range-picker-harness.mjs", out var r, s_jsDir)) return;

        var t = r.GetProperty("typedOverKeptStart");
        Assert.Equal("2h 29m  11/02/2025 1:30:15 AM -05:00 - 11/02/2025 4:00 AM (UTC-05:00)", t.GetProperty("held").GetProperty("preview").GetString());
        Assert.Equal("3h 40m  11/02/2025 1:20 AM -04:00 - 11/02/2025 4:00 AM (UTC-04:00 to UTC-05:00)", t.GetProperty("typed").GetProperty("preview").GetString());
    }

    /// <summary>#11227: clearing the Range start box turns Apply off with the reason in the announced preview and on the button's title, and
    /// a valid start again takes the reason away and brings Apply back.</summary>
    [Fact]
    public void AClearedStartBox_SaysWhyApplyIsOff()
    {
        if (!TryRunNode("time-range-picker-harness.mjs", out var r, s_jsDir)) return;

        AssertClearedBoxReason(r.GetProperty("clearedStart"), "Enter a start time.");
    }

    /// <summary>#11227: the same for a cleared Range end box.</summary>
    [Fact]
    public void AClearedEndBox_SaysWhyApplyIsOff()
    {
        if (!TryRunNode("time-range-picker-harness.mjs", out var r, s_jsDir)) return;

        AssertClearedBoxReason(r.GetProperty("clearedEnd"), "Enter an end time.");
    }

    private static void AssertClearedBoxReason(JsonElement c, string reason)
    {
        Assert.Equal("status", c.GetProperty("role").GetString());
        Assert.Equal(JsonValueKind.Null, c.GetProperty("opened").GetProperty("applyTitle").ValueKind);

        var cleared = c.GetProperty("cleared");
        Assert.Equal(reason, cleared.GetProperty("preview").GetString());
        Assert.Equal("trp-preview trp-error", cleared.GetProperty("previewClass").GetString());
        Assert.True(cleared.GetProperty("applyDisabled").GetBoolean());
        Assert.Equal(reason, cleared.GetProperty("applyTitle").GetString());

        var refilled = c.GetProperty("refilled");
        Assert.Equal("trp-preview trp-ok", refilled.GetProperty("previewClass").GetString());
        Assert.False(refilled.GetProperty("applyDisabled").GetBoolean());
        Assert.Equal(JsonValueKind.Null, refilled.GetProperty("applyTitle").ValueKind);
    }

    /// <summary>On the server page a range under an hour is fetched as the whole hour that holds it (the reads take integer hours) with
    /// the range's end as <c>as_of</c>, then trimmed to the exact pair; the label says where the hour's totals begin.</summary>
    [Fact]
    public void ARangeUnderAnHour_IsFetchedAsTheWholeHourAndTrimmedToTheExactPair()
    {
        if (!WebRangeKeptHistoryBehaviourTests.TryRun("pickerSubHour", out var r)) return;

        var found = r.GetProperty("found");
        Assert.Equal(JsonValueKind.Null, found.GetProperty("err").ValueKind);
        Assert.Equal(1, found.GetProperty("hours").GetInt32());
        Assert.True(found.GetProperty("custom").GetBoolean());
        Assert.Equal("/api/read/get_cpu_utilization?server=SRV1&hours=1&as_of=2026-01-02T10%3A30%3A00.000Z", Assert.Single(Strings(found, "reads")));
        /* The five rows run 06:00 to 11:00; the picked 10:00 to 10:30 holds the 10:00 row only. */
        Assert.Equal(1, found.GetProperty("rows").GetInt32());
        Assert.Contains("totals and rankings aggregate from", found.GetProperty("label").GetString());
    }

    /// <summary>#7932: a picked range whose end has not arrived is read live up to now, and the page draws it to now as well: the context's end
    /// and the chart window end at now, the label says "to now", and the range key still names the picked pair.</summary>
    [Fact]
    public void ARangeThatEndsLaterToday_IsDrawnToNow_NotToItsFutureEnd()
    {
        if (!WebRangeKeptHistoryBehaviourTests.TryRun("pickerFutureEnd", out var r)) return;

        var found = r.GetProperty("found");
        Assert.Equal(JsonValueKind.Null, found.GetProperty("err").ValueKind);
        var now = found.GetProperty("now").GetInt64();
        Assert.Equal(6, found.GetProperty("hours").GetInt32());
        Assert.Equal(now, found.GetProperty("endMs").GetInt64());
        Assert.Equal(now, found.GetProperty("axisEnd").GetInt64());
        Assert.EndsWith(" to now", found.GetProperty("label").GetString());
        Assert.Equal(found.GetProperty("pickedKey").GetString(), found.GetProperty("rangeKey").GetString());
    }

    /// <summary>Every preset and calendar period, held for a server: the whole-hour presets within the reach are the page's own range
    /// (no trimming), the sub-hour presets and the periods are custom ranges, and what is longer than 7 days is refused and leaves the
    /// range as it was.</summary>
    [Fact]
    public void EveryPresetAndPeriod_IsHeldOrRefusedByTheServerPage()
    {
        if (!WebRangeKeptHistoryBehaviourTests.TryRun("pickerPresetsLocal:America/New_York", out var r)) return;

        var found = r.GetProperty("found");
        foreach (var id in new[] { "1h", "4h", "1d", "2d", "1w" })
        {
            Assert.Equal(JsonValueKind.Null, found.GetProperty(id).GetProperty("err").ValueKind);
            Assert.False(found.GetProperty(id).GetProperty("custom").GetBoolean(), id + " is a whole-hour preset and needs no trimming.");
        }

        Assert.Equal(48, found.GetProperty("2d").GetProperty("hours").GetInt32());
        Assert.Equal("last 7 days", found.GetProperty("1w").GetProperty("label").GetString());
        foreach (var id in new[] { "5m", "15m", "30m", "today", "yesterday", "week-to-date", "previous-week" })
        {
            Assert.Equal(JsonValueKind.Null, found.GetProperty(id).GetProperty("err").ValueKind);
            Assert.True(found.GetProperty(id).GetProperty("custom").GetBoolean(), id + " is fetched as whole hours and trimmed.");
        }

        Assert.Equal(1, found.GetProperty("5m").GetProperty("hours").GetInt32());
        Assert.Equal(1, found.GetProperty("30m").GetProperty("hours").GetInt32());
        Assert.Equal(168, found.GetProperty("previous-week").GetProperty("hours").GetInt32());
        foreach (var id in new[] { "1mo", "month-to-date", "previous-month", "year-to-date", "previous-year" })
        {
            Assert.Contains("7 days", found.GetProperty(id).GetProperty("err").GetString());
        }
    }
}
