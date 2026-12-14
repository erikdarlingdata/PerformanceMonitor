/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text.Json;
using PerformanceMonitor.Ui;
using Xunit;

/* Darling.Tests covers the shared picker model (Lite and the Viewer both reference PerformanceMonitor.Ui).
   Lite.Tests does not compile this file: a linked Darling file must be named in build.yml's Lite path filter. */
namespace Darling.Tests;

/// <summary>
/// #5562: the shared time range grammar. Every row of <c>Fixtures/time-range-cases.json</c> must parse to the
/// stated instants, liveness and echo text (or the stated error code); the web module runs the same file.
/// </summary>
public sealed class TimeRangeFixtureTests
{
    private static readonly string FixturePath = Path.Combine(AppContext.BaseDirectory, "Fixtures", "time-range-cases.json");

    public static IEnumerable<object[]> Cases()
    {
        using var doc = JsonDocument.Parse(File.ReadAllText(FixturePath));
        foreach (var c in doc.RootElement.GetProperty("cases").EnumerateArray())
        {
            yield return new object[] { c.GetProperty("name").GetString()! + " [" + c.GetProperty("input").GetString() + "]" , c.GetRawText() };
        }
    }

    [Fact]
    public void Fixture_UsesZoneIdsThisRuntimeResolves()
    {
        using var doc = JsonDocument.Parse(File.ReadAllText(FixturePath));
        var zones = doc.RootElement.GetProperty("cases").EnumerateArray().Select(c => c.GetProperty("zone").GetString()!).Distinct().ToList();
        Assert.NotEmpty(zones);
        foreach (var id in zones)
        {
            Assert.NotNull(TimeZoneInfo.FindSystemTimeZoneById(id));
        }
    }

    [Theory]
    [MemberData(nameof(Cases))]
    public void Parse_MatchesTheSharedFixture(string label, string caseJson)
    {
        Assert.False(string.IsNullOrEmpty(label));
        using var doc = JsonDocument.Parse(caseJson);
        var c = doc.RootElement;
        var input = c.GetProperty("input").GetString();
        var now = ParseZ(c.GetProperty("now").GetString()!);
        var zone = TimeZoneInfo.FindSystemTimeZoneById(c.GetProperty("zone").GetString()!);

        var result = TimeRangeParser.Parse(input, now, zone);

        var expectedError = c.GetProperty("error");
        if (expectedError.ValueKind == JsonValueKind.String)
        {
            Assert.False(result.Ok, "expected an error but got " + result.Echo);
            Assert.Equal(expectedError.GetString(), result.ErrorCode);
            Assert.False(string.IsNullOrWhiteSpace(result.Error));
            if (c.TryGetProperty("errorMessage", out var message))
            {
                // A row that states its words holds both front ends to them (the midnight refusal of a calendar period).
                Assert.Equal(message.GetString(), result.Error);
            }

            Assert.Equal(string.Empty, result.Echo);
            return;
        }

        Assert.True(result.Ok, result.ErrorCode + ": " + result.Error);
        Assert.Equal(c.GetProperty("start").GetString(), Z(result.Range!.StartUtc));
        Assert.Equal(c.GetProperty("end").GetString(), Z(result.Range!.EndUtc));
        Assert.Equal(c.GetProperty("live").GetBoolean(), result.Range.IsLive);
        Assert.Equal(c.GetProperty("echo").GetString(), result.Echo);
    }

    internal static DateTime ParseZ(string iso)
        => DateTime.SpecifyKind(DateTime.ParseExact(iso, "yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture, DateTimeStyles.None), DateTimeKind.Unspecified);

    internal static string Z(DateTime naiveUtc)
        => naiveUtc.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture);
}

/// <summary>#5562: the preset lists, calendar periods, ids, legacy hour mapping and the notes beside the picker.</summary>
public sealed class TimeRangeModelTests
{
    private static readonly TimeZoneInfo NewYork = TimeZoneInfo.FindSystemTimeZoneById("America/New_York");
    private static readonly DateTime Now = new(2026, 10, 8, 11, 1, 0, DateTimeKind.Unspecified);

    [Fact]
    public void RollingPresets_AreTheNineShortOnesInOrder()
    {
        Assert.Equal(new[] { "5m", "15m", "30m", "1h", "4h", "1d", "2d", "1w", "1mo" }, TimeRangePresets.Rolling.Select(p => p.Id));
    }

    [Fact]
    public void CalendarPeriods_AreTheEightInOrder()
    {
        Assert.Equal(
            new[] { "Today", "Yesterday", "Week to Date", "Previous Week", "Month to Date", "Previous Month", "Year to Date", "Previous Year" },
            TimeRangePresets.CalendarPeriods.Select(p => p.Name));
    }

    [Fact]
    public void CalendarPeriods_ReportTheirCurrentLength()
    {
        // Thursday 7:01 am in New York: Week to Date is Monday 00:00 to now.
        Assert.Equal("3d", TimeRangePresets.CurrentLength(TimeRangeSpec.ForPeriod(CalendarPeriod.WeekToDate), Now, NewYork));
        Assert.Equal("7h 1m", TimeRangePresets.CurrentLength(TimeRangeSpec.ForPeriod(CalendarPeriod.Today), Now, NewYork));
        Assert.Equal("1d", TimeRangePresets.CurrentLength(TimeRangeSpec.ForPeriod(CalendarPeriod.Yesterday), Now, NewYork));
        Assert.Equal("7d", TimeRangePresets.CurrentLength(TimeRangeSpec.ForPeriod(CalendarPeriod.PreviousWeek), Now, NewYork));
        Assert.Equal("30d", TimeRangePresets.CurrentLength(TimeRangeSpec.ForPeriod(CalendarPeriod.PreviousMonth), Now, NewYork));
        Assert.Equal("365d", TimeRangePresets.CurrentLength(TimeRangeSpec.ForPeriod(CalendarPeriod.PreviousYear), Now, NewYork));
        // Just after midnight Today is exempt from the 5-minute floor (seat ruling): it reads 00:00 to now, never another range.
        Assert.Equal("2m", TimeRangePresets.CurrentLength(TimeRangeSpec.ForPeriod(CalendarPeriod.Today), new DateTime(2026, 10, 8, 4, 2, 0), NewYork));
        // Exactly at midnight nothing has happened yet, so a zero-length period is still refused.
        Assert.Null(TimeRangePresets.CurrentLength(TimeRangeSpec.ForPeriod(CalendarPeriod.Today), new DateTime(2026, 10, 8, 4, 0, 0), NewYork));
    }

    [Theory]
    [InlineData("400000mo")]
    [InlineData("1000000d")]
    [InlineData("999999w")]
    [InlineData("1000000h")]
    public void AnId_PastTheHundredYearLimit_IsNotAnIdAndNeverThrows(string id)
    {
        // #5562 review H1: a hand-edited settings value used to overflow TimeSpan and crash startup.
        Assert.False(TimeRangeSpec.TryFromId(id, out var spec));
        Assert.Null(spec);
    }

    [Fact]
    public void AnId_AtTheLimit_StillParses()
    {
        Assert.True(TimeRangeSpec.TryFromId("36500d", out var spec));
        Assert.Equal(TimeSpan.FromDays(36500), spec!.Span);
        Assert.False(TimeRangeSpec.TryFromId("36501d", out _));
    }

    [Theory]
    [InlineData(int.MaxValue)]
    [InlineData(300_000_000)]
    [InlineData(876_001)]
    public void LegacyHours_PastTheLimit_AreNull_NotAnOverflow(int hours)
    {
        Assert.Null(TimeRangePresets.FromLegacyHours(hours));
    }

    [Fact]
    public void ACalendarPeriodIsExemptFromTheFloor_ButARelativeOrFixedRangeIsNot()
    {
        var justAfterMidnight = new DateTime(2026, 10, 8, 4, 2, 0);
        Assert.True(TimeRangeSpec.ForPeriod(CalendarPeriod.Today).TryResolve(justAfterMidnight, NewYork, out var today, out _));
        Assert.Equal(new DateTime(2026, 10, 8, 4, 0, 0), today!.StartUtc);
        Assert.Equal(justAfterMidnight, today.EndUtc);
        Assert.False(TimeRangeSpec.FixedRange(justAfterMidnight.AddMinutes(-2), justAfterMidnight).TryResolve(justAfterMidnight, NewYork, out _, out var error));
        Assert.Equal("too_short", error!.Code);
    }

    [Fact]
    public void ShortDaysOnTheChangeDays_ReadAs23And25Hours()
    {
        var spec = TimeRangeSpec.ForPeriod(CalendarPeriod.Yesterday);
        Assert.Equal("23h", TimeRangePresets.CurrentLength(spec, new DateTime(2026, 3, 9, 16, 0, 0), NewYork));
        Assert.Equal("1d", TimeRangePresets.CurrentLength(spec, new DateTime(2026, 11, 2, 17, 0, 0), NewYork));
        Assert.True(spec.TryResolve(new DateTime(2026, 11, 2, 17, 0, 0), NewYork, out var longDay, out _));
        Assert.Equal(TimeSpan.FromHours(25), longDay!.Span);
    }

    [Fact]
    public void ConsecutivePeriods_TileWithNoGap()
    {
        var now = new DateTime(2026, 3, 9, 16, 0, 0);
        Assert.True(TimeRangeSpec.ForPeriod(CalendarPeriod.PreviousWeek).TryResolve(now, NewYork, out var lastWeek, out _));
        Assert.True(TimeRangeSpec.ForPeriod(CalendarPeriod.WeekToDate).TryResolve(now, NewYork, out var thisWeek, out _));
        Assert.Equal(lastWeek!.EndUtc, thisWeek!.StartUtc);
    }

    [Theory]
    [InlineData(1, "1h")]
    [InlineData(4, "4h")]
    [InlineData(12, "12h")]
    [InlineData(24, "1d")]
    [InlineData(168, "1w")]
    [InlineData(48, "2d")]
    [InlineData(720, "1mo")]
    [InlineData(36, "36h")]
    [InlineData(2160, "90d")]
    public void FromLegacyHours_MapsWholeHours(int hours, string expectedId)
    {
        var spec = TimeRangePresets.FromLegacyHours(hours);
        Assert.NotNull(spec);
        Assert.Equal(expectedId, spec!.Id);
        Assert.Equal(hours, spec.WholeHours);
        Assert.True(spec.TryResolve(Now, NewYork, out var range, out _));
        Assert.Equal(TimeSpan.FromHours(hours), range!.Span);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-4)]
    public void FromLegacyHours_RefusesZeroAndNegative(int hours)
        => Assert.Null(TimeRangePresets.FromLegacyHours(hours));

    [Fact]
    public void Ids_RoundTrip()
    {
        var specs = TimeRangePresets.Rolling.Concat(TimeRangePresets.CalendarPeriods).ToList();
        specs.Add(TimeRangeSpec.Relative(TimeSpan.FromMinutes(90)));
        specs.Add(TimeRangeSpec.FixedRange(new DateTime(2026, 10, 1, 4, 0, 0), new DateTime(2026, 10, 3, 4, 0, 0)));
        specs.Add(TimeRangeSpec.SinceInstant(new DateTime(2026, 10, 1, 4, 0, 0)));
        foreach (var spec in specs)
        {
            Assert.True(TimeRangeSpec.TryFromId(spec.Id, out var back), spec.Id);
            Assert.Equal(spec, back);
        }

        Assert.False(TimeRangeSpec.TryFromId("", out _));
        Assert.False(TimeRangeSpec.TryFromId("tomorrow", out _));
        Assert.False(TimeRangeSpec.TryFromId("0h", out _));
        Assert.False(TimeRangeSpec.TryFromId("h", out _));
        Assert.Equal(TimeSpan.FromDays(60), TimeRangeSpec.TryFromId("2mo", out var twoMonths) ? twoMonths!.Span : default);
    }

    [Fact]
    public void TheMinimumIsFiveMinutes_AndNothingIsWidened()
    {
        Assert.True(TimeRangeSpec.Relative(TimeSpan.FromMinutes(5)).TryResolve(Now, NewYork, out _, out _));
        Assert.False(TimeRangeSpec.Relative(TimeSpan.FromMinutes(4)).TryResolve(Now, NewYork, out var none, out var error));
        Assert.Null(none);
        Assert.Equal("too_short", error!.Code);
        Assert.Contains("5 minutes", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void NoUpperCap_AYearsLongRangeResolves()
    {
        var result = TimeRangeParser.Parse("1000d", Now, NewYork);
        Assert.True(result.Ok);
        Assert.Equal(TimeSpan.FromDays(1000), result.Range!.Span);
    }

    [Fact]
    public void TypedAndPresetRanges_AgreeOnTheSameInstants()
    {
        Assert.Equal(TimeRangeSpec.Relative(TimeSpan.FromDays(7)), TimeRangeParser.Parse("7d", Now, NewYork).Spec);
        Assert.Equal(TimeRangePresets.Find("1mo"), TimeRangeParser.Parse("30 days", Now, NewYork).Spec);
        Assert.Equal(TimeRangeSpec.ForPeriod(CalendarPeriod.PreviousMonth), TimeRangeParser.Parse("last month", Now, NewYork).Spec);
        Assert.Equal(TimeRangeSpec.Relative(TimeSpan.FromDays(30)), TimeRangeParser.Parse("last 30 days", Now, NewYork).Spec);
    }

    [Fact]
    public void Resolve_FollowsTheZone_ForCalendarPeriodsButNotForFixedRanges()
    {
        var today = TimeRangeSpec.ForPeriod(CalendarPeriod.Yesterday);
        Assert.True(today.TryResolve(Now, NewYork, out var ny, out _));
        Assert.True(today.TryResolve(Now, TimeZoneInfo.Utc, out var utc, out _));
        Assert.NotEqual(ny!.StartUtc, utc!.StartUtc);

        var fixedRange = TimeRangeParser.Parse("Oct 1", Now, NewYork).Spec!;
        Assert.True(fixedRange.TryResolve(Now, NewYork, out var a, out _));
        Assert.True(fixedRange.TryResolve(Now, TimeZoneInfo.Utc, out var b, out _));
        Assert.Equal(a!.StartUtc, b!.StartUtc);
        Assert.Equal(a.EndUtc, b.EndUtc);
    }

    [Fact]
    public void LiveRanges_SlideWithNow()
    {
        var spec = TimeRangeParser.Parse("since 10/1", Now, NewYork).Spec!;
        Assert.True(spec.TryResolve(Now, NewYork, out var first, out _));
        Assert.True(spec.TryResolve(Now.AddHours(3), NewYork, out var later, out _));
        Assert.Equal(first!.StartUtc, later!.StartUtc);
        Assert.Equal(first.EndUtc.AddHours(3), later.EndUtc);
        Assert.True(later.IsLive);
    }

    [Fact]
    public void Label_ForTheIssueExample()
    {
        var result = TimeRangeParser.Parse("week to date", new DateTime(2026, 10, 8, 11, 1, 0), NewYork);
        Assert.Equal("3d  Oct 5, 12:00 am - Oct 8, 7:01 am (UTC-04:00)", result.Echo);
        Assert.Equal("Oct 5, 12:00 am", result.Range!.StartText);
        Assert.Equal("UTC-04:00", result.Range.ZoneText);
    }

    [Fact]
    public void DisplayText_FollowsTheCultureItIsGiven_AndTheEchoKeepsTheSharedForm()
    {
        var thread = System.Threading.Thread.CurrentThread;
        var held = thread.CurrentCulture;
        thread.CurrentCulture = CultureInfo.GetCultureInfo("de-DE");
        try
        {
            var result = TimeRangeParser.Parse("week to date", new DateTime(2026, 10, 8, 11, 1, 0), NewYork);
            // #10559: the echo is the form the web module shares, whatever the machine's culture.
            Assert.Equal("3d  Oct 5, 12:00 am - Oct 8, 7:01 am (UTC-04:00)", result.Echo);
            Assert.Equal("3d  05.10 00:00 - 08.10 07:01 (UTC-04:00)", result.Range!.DisplayLabel(CultureInfo.CurrentCulture));
            Assert.Equal("05/10 00:00 - 08/10 07:01 (UTC-04:00)", result.Range.DisplayRange(CultureInfo.GetCultureInfo("en-GB")));

            // A fixed range shows its seconds in the culture's long time.
            var spec = TimeRangeSpec.FixedRange(new DateTime(2026, 10, 1, 17, 0, 30), new DateTime(2026, 10, 1, 19, 0, 0));
            Assert.True(spec.TryResolve(new DateTime(2026, 10, 8, 11, 1, 0), NewYork, out var fixedRange, out _));
            Assert.Equal("01.10 13:00:30 - 01.10 15:00 (UTC-04:00)", fixedRange!.DisplayRange(CultureInfo.CurrentCulture));

            // The year shows when the range touches a year other than now's, in the culture's whole short date.
            var spanning = TimeRangeSpec.FixedRange(new DateTime(2025, 12, 30, 5, 0, 0), new DateTime(2026, 1, 2, 5, 0, 0));
            Assert.True(spanning.TryResolve(new DateTime(2026, 10, 8, 11, 1, 0), NewYork, out var newYear, out _));
            Assert.Equal("30.12.2025 00:00 - 02.01.2026 00:00 (UTC-05:00)", newYear!.DisplayRange(CultureInfo.CurrentCulture));
            Assert.Equal("30/12/2025 00:00 - 02/01/2026 00:00 (UTC-05:00)", newYear.DisplayRange(CultureInfo.GetCultureInfo("en-GB")));
        }
        finally
        {
            thread.CurrentCulture = held;
        }
    }

    [Fact]
    public void DisplayText_WithQuotedWordsInTheShortDate_LeavesOutTheYearAndNeverThrows()
    {
        // #10559: a custom Windows short date can quote words that hold the letters d, M and y. The year comes out without
        // cutting through them, so the text has no unclosed quote for DateTime.ToString to throw on in the picker's refresh.
        var spanish = (CultureInfo)CultureInfo.InvariantCulture.Clone();
        spanish.DateTimeFormat.ShortDatePattern = "d 'de' MMMM 'de' yyyy";
        spanish.DateTimeFormat.ShortTimePattern = "HH:mm";
        var range = TimeRangeParser.Parse("week to date", Now, NewYork).Range!;
        Assert.Equal("5 de October 00:00 - 8 de October 07:01 (UTC-04:00)", range.DisplayRange(spanish));

        // A pattern .NET cannot format at all is written in the fixed form.
        var unclosed = (CultureInfo)CultureInfo.InvariantCulture.Clone();
        unclosed.DateTimeFormat.ShortDatePattern = "d 'de MMMM";
        unclosed.DateTimeFormat.ShortTimePattern = "HH:mm";
        Assert.Equal("Oct 5, 12:00 am - Oct 8, 7:01 am (UTC-04:00)", range.DisplayRange(unclosed));
    }

    [Fact]
    public void DisplayText_ShowsTheYear_ByTheYearOfTheCalendarItIsWrittenIn()
    {
        // #10559: under the Persian calendar 2026-03-20 is 1404/12/29 and 2026-03-22 is 1405/01/02, one Gregorian year and
        // two Persian ones, while 2025-12-30 to 2026-01-02 is two Gregorian years inside Persian 1404.
        var persian = (CultureInfo)CultureInfo.GetCultureInfo("fa-IR").Clone();
        persian.DateTimeFormat.Calendar = new PersianCalendar();
        persian.DateTimeFormat.ShortDatePattern = "yyyy-MM-dd";
        persian.DateTimeFormat.ShortTimePattern = "HH:mm";
        string Shown(DateTime wall, string pattern) => wall.ToString(pattern + " HH:mm", persian);

        var nowruz = TimeRangeSpec.FixedRange(new DateTime(2026, 3, 20, 12, 0, 0), new DateTime(2026, 3, 22, 12, 0, 0));
        Assert.True(nowruz.TryResolve(new DateTime(2026, 3, 21, 12, 0, 0), TimeZoneInfo.Utc, out var acrossNowruz, out _));
        Assert.Equal(
            Shown(new DateTime(2026, 3, 20, 12, 0, 0), "yyyy-MM-dd") + " - " + Shown(new DateTime(2026, 3, 22, 12, 0, 0), "yyyy-MM-dd") + " (UTC+00:00)",
            acrossNowruz!.DisplayRange(persian));

        var newYear = TimeRangeSpec.FixedRange(new DateTime(2025, 12, 30, 12, 0, 0), new DateTime(2026, 1, 2, 12, 0, 0));
        Assert.True(newYear.TryResolve(new DateTime(2026, 1, 1, 12, 0, 0), TimeZoneInfo.Utc, out var insidePersianYear, out _));
        Assert.Equal(
            Shown(new DateTime(2025, 12, 30, 12, 0, 0), "MM-dd") + " - " + Shown(new DateTime(2026, 1, 2, 12, 0, 0), "MM-dd") + " (UTC+00:00)",
            insidePersianYear!.DisplayRange(persian));
    }

    [Fact]
    public void DisplayText_OutsideTheCalendarsSupportedRange_IsWrittenInTheFixedForm()
    {
        // #10559: Um Al Qura supports 1900-04-30 to 2077-11-16. A typed range takes years 1900 to 9999 and only its start
        // must have happened, so a bound past either end reaches the display and is written in the fixed form, not thrown on.
        var ummAlQura = (CultureInfo)CultureInfo.GetCultureInfo("ar-SA").Clone();
        ummAlQura.DateTimeFormat.Calendar = new UmAlQuraCalendar();
        var typed = TimeRangeParser.Parse("2026-10-01 - 2080-01-01", Now, NewYork);
        Assert.True(typed.Ok, typed.ErrorCode + ": " + typed.Error);
        Assert.EndsWith(" - Jan 2, 2080, 12:00 am (UTC-04:00 to UTC-05:00)", typed.Range!.DisplayRange(ummAlQura));

        var early = new DateTime(1900, 1, 1, 0, 0, 0);
        Assert.Equal("Jan 1, 1900, 12:00 am", TimeRangeFormat.Display(early, showYear: true, includeSeconds: false, ummAlQura));
    }

    [Fact]
    public void DataStartNote_AppearsOnlyWhenTheRangeStartsWellBeforeTheData()
    {
        Assert.True(TimeRangeSpec.Relative(TimeSpan.FromDays(7)).TryResolve(Now, NewYork, out var week, out _));
        // Data begins Oct 3 2:00 pm EDT = 18:00Z; the week starts Oct 1 7:01 am EDT. The note is written in the culture it is given (#10559).
        Assert.Equal("Data starts 03/10 14:00", TimeRangeNotes.DataStartNote(week!, new DateTime(2026, 10, 3, 18, 0, 0), CultureInfo.GetCultureInfo("en-GB")));
        Assert.Equal("Data starts 03.10 14:00", TimeRangeNotes.DataStartNote(week!, new DateTime(2026, 10, 3, 18, 0, 0), CultureInfo.GetCultureInfo("de-DE")));
        // Starting inside the 90 minute slack of the data's start says nothing.
        Assert.Null(TimeRangeNotes.DataStartNote(week!, new DateTime(2026, 10, 1, 12, 0, 0)));
        Assert.Null(TimeRangeNotes.DataStartNote(week!, null));
        Assert.Null(TimeRangeNotes.DataStartNote(week!, new DateTime(2026, 9, 1)));
    }

    [Theory]
    [InlineData(10, 5, "Data here is collected every 5 minutes.")]
    [InlineData(14, 5, "Data here is collected every 5 minutes.")]
    [InlineData(15, 5, null)]
    [InlineData(5, 1, null)]
    [InlineData(5, 2, "Data here is collected every 2 minutes.")]
    [InlineData(120, 60, "Data here is collected every hour.")]
    [InlineData(60, 0, null)]
    public void SampleIntervalNote_FiresUnderThreeSamples(int spanMinutes, int intervalMinutes, string? expected)
    {
        TimeSpan? interval = intervalMinutes == 0 ? null : TimeSpan.FromMinutes(intervalMinutes);
        Assert.Equal(expected, TimeRangeNotes.SampleIntervalNote(TimeSpan.FromMinutes(spanMinutes), interval));
    }

    /// <summary>#7940: a length that is not a whole number of minutes is named, identified and measured with one minute count, and its id reads
    /// back as the range the name says. "7.5 minutes" is 450 seconds: 7 minutes in the name, the id and the length text alike.</summary>
    [Fact]
    public void AFractionalMinuteLength_IsNamedIdentifiedAndMeasuredAlike()
    {
        var typed = TimeRangeParser.Parse("7.5 minutes", Now, NewYork);
        Assert.True(typed.Ok, typed.Error);
        Assert.Equal(TimeSpan.FromSeconds(450), typed.Spec!.Span);

        var seven = TimeRangeSpec.Relative(TimeSpan.FromSeconds(450));
        Assert.Equal("7m", TimeRangeSpec.FormatLength(seven.Span));
        Assert.Equal("Past 7 minutes", seven.Name);
        Assert.Equal("7m", seven.Id);
        Assert.True(TimeRangeSpec.TryFromId(seven.Id, out var back));
        Assert.Equal(TimeSpan.FromMinutes(7), back!.Span);

        var ninety = TimeRangeSpec.Relative(TimeSpan.FromSeconds(90));
        Assert.Equal("1m", TimeRangeSpec.FormatLength(ninety.Span));
        Assert.Equal("Past minute", ninety.Name);
        Assert.Equal("1m", ninety.Id);

        var whole = TimeRangeSpec.Relative(TimeSpan.FromMinutes(45));
        Assert.Equal("45m", TimeRangeSpec.FormatLength(whole.Span));
        Assert.Equal("Past 45 minutes", whole.Name);
        Assert.Equal("45m", whole.Id);
    }

    [Fact]
    public void FormatLength_FloorsAndDropsHoursPastADay()
    {
        Assert.Equal("45m", TimeRangeSpec.FormatLength(TimeSpan.FromMinutes(45)));
        Assert.Equal("1h 30m", TimeRangeSpec.FormatLength(TimeSpan.FromMinutes(90)));
        Assert.Equal("2h", TimeRangeSpec.FormatLength(TimeSpan.FromHours(2)));
        Assert.Equal("1d", TimeRangeSpec.FormatLength(TimeSpan.FromHours(47)));
        Assert.Equal("3d", TimeRangeSpec.FormatLength(new TimeSpan(3, 7, 1, 0)));
    }
}
