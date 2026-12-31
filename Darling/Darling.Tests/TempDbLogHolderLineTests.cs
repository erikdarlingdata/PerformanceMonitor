/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Text.Json;
using System.Threading.Tasks;
using PerformanceMonitor.Common;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #8881 second step: the one line the three tempdb screens show beside the chart, the "Log Used" series values, and the get_tempdb_trend
/// fields the web page draws them from. Plain behaviour: given a holder, the exact words; given none, no line.
/// </summary>
public sealed class TempDbLogHolderLineTests
{
    private static readonly DateTime AsOf = new(2026, 11, 16, 12, 0, 0, DateTimeKind.Utc);

    private static TempDbLogHolder Holder(
        int? session = 87, string? login = "app_user", string? program = "MyApp", TimeSpan? open = null, long? bytes = 3435973837, string? reason = "NOTHING") =>
        new(AsOf, session, login, program, open is null ? null : AsOf - open.Value, bytes, reason);

    /// <summary>#13660: a failed holder read never costs the chart: it is logged, and the caption is neither empty nor a holder.</summary>
    [Fact]
    public async Task AHolderThatCannotBeRead_IsLoggedAndSaidAsNotKnown()
    {
        var ct = TestContext.Current.CancellationToken;
        var logged = new List<Exception>();

        var unread = await TempDbLogHolderLine.CaptionOrUnreadAsync(Task.FromException<TempDbLogHolder?>(new TimeoutException()), logged.Add, ct);
        Assert.Contains("not known", unread.Short, StringComparison.Ordinal);
        Assert.IsType<TimeoutException>(Assert.Single(logged));

        Assert.Equal((null, null), await TempDbLogHolderLine.CaptionOrUnreadAsync(Task.FromResult<TempDbLogHolder?>(null), logged.Add, ct));
    }

    [Fact]
    public void AHolder_ReadsAsOneSentence_WithSessionLoginProgramAgeAndLogUsed()
    {
        var line = TempDbLogHolderLine.Build(Holder(open: TimeSpan.FromMinutes(14)), includeLogin: true);

        Assert.Contains("session 87", line);
        Assert.Contains("login app_user", line);
        Assert.Contains("program MyApp", line);
        Assert.Contains("14 minutes", line);
        Assert.Contains("3.2 GB", line);
    }

    [Fact]
    public void ASessionlessHolder_IsSaidToHaveNoSession_NotDropped()
    {
        var line = TempDbLogHolderLine.Build(Holder(session: null, login: null, program: null, open: TimeSpan.FromMinutes(14)));

        Assert.Contains("no session", line);
        Assert.Contains("14 minutes", line);
        Assert.Contains("3.2 GB", line);
    }

    [Fact]
    public void NoHolder_MeansNoLine()
    {
        Assert.Null(TempDbLogHolderLine.Build(null));
        Assert.Null(TempDbLogHolderLine.Build(Holder(session: null, login: null, program: null, bytes: null)));
    }

    [Theory]
    [InlineData("NOTHING", false)]
    [InlineData("nothing", false)]
    [InlineData("", false)]
    [InlineData("   ", false)]
    [InlineData(null, false)]
    [InlineData("ACTIVE_TRANSACTION", true)]
    public void TheHoldupReason_IsShownWhenItIsNotNothing(string? reason, bool shown)
    {
        var line = TempDbLogHolderLine.Build(Holder(open: TimeSpan.FromMinutes(3), reason: reason))!;

        Assert.Equal(shown, line.Contains("held up by"));
        if (shown)
        {
            Assert.Contains("ACTIVE_TRANSACTION", line);
        }
    }

    [Fact]
    public void MissingParts_AreLeftOutOrSaidUnknown_NeverInvented()
    {
        var line = TempDbLogHolderLine.Build(Holder(login: null, program: " ", open: null, bytes: null), includeLogin: true);

        Assert.Contains("session 87", line);
        Assert.Contains("login unknown", line);
        Assert.Contains("program unknown", line);
        Assert.DoesNotContain("open", line);
        Assert.DoesNotContain("GB", line);
    }

    [Theory]
    [InlineData(1, "open 1 second,")]
    [InlineData(45, "open 45 seconds,")]
    [InlineData(60, "open 1 minute,")]
    [InlineData(119, "open 1 minute,")]
    [InlineData(2 * 3600, "open 2 hours,")]
    [InlineData(2 * 3600 + 5 * 60, "open 2 hours 5 minutes,")]
    [InlineData(3 * 86400 + 4 * 3600 + 59, "open 3 days 4 hours,")]
    public void TheTransactionAge_ReadsInTheLargestUnitsThatApply(int seconds, string expected)
    {
        Assert.Contains(expected, TempDbLogHolderLine.Build(Holder(open: TimeSpan.FromSeconds(seconds))), StringComparison.Ordinal);
    }

    [Fact]
    public void ABeginTimeAfterTheCollection_ReadsAsZeroSeconds_NeverNegative()
    {
        var holder = new TempDbLogHolder(AsOf, 5, "a", "b", AsOf.AddSeconds(30), 1, null);

        Assert.Contains("open 0 seconds,", TempDbLogHolderLine.Build(holder), StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(0L, "under 1 MB of log used")]
    [InlineData(1048575L, "under 1 MB of log used")]
    [InlineData(1048576L, "1 MB of log used")]
    [InlineData(891289600L, "850 MB of log used")]
    [InlineData(1073741824L, "1 GB of log used")]
    [InlineData(3435973837L, "3.2 GB of log used")]
    public void TheLogUsed_ReadsInMbBelowAGigabyteAndGbFromIt(long bytes, string expected)
    {
        Assert.Contains(expected, TempDbLogHolderLine.Build(Holder(open: TimeSpan.FromMinutes(1), bytes: bytes)), StringComparison.Ordinal);
    }

    [Fact]
    public void TheSeries_IsGapsWhereThereIsNoReading_NeverZero_AndAbsentWhenThereIsNoneAtAll()
    {
        var values = TempDbLogSeries.Values(new double?[] { null, null, 120, null, 480 });

        Assert.NotNull(values);
        Assert.True(double.IsNaN(values![0]));
        Assert.True(double.IsNaN(values[1]));
        Assert.Equal(120d, values[2]);
        Assert.True(double.IsNaN(values[3]));
        Assert.Equal(480d, values[4]);
        Assert.Equal(480d, TempDbLogSeries.Max(values));

        Assert.Null(TempDbLogSeries.Values(new double?[] { null, null }));
        Assert.Null(TempDbLogSeries.Values(Array.Empty<double?>()));
    }

    [Fact]
    public void TheTrendPayload_CarriesPeakLogUsedMbPerPoint_AndTheRestOfTheLogOncePerWindow()
    {
        var points = new List<TempDbBucketPoint>
        {
            new(AsOf.AddMinutes(-10), 1, 2, 3, 6, 100, 7, 4, 5, 51, 1.5, 70, 700.04),
            new(AsOf.AddMinutes(-5), 1, 2, 3, 6, 100, 7, 4, 5, 51, 1.5),
        };
        var holder = Holder(open: TimeSpan.FromMinutes(14), reason: "ACTIVE_TRANSACTION") with { LogTotalMb = 1000.04, LogReuseWaitDesc = "ACTIVE_TRANSACTION" };

        using var doc = JsonDocument.Parse(TrendPayloads.TempDbTrend("server-a", 24, points, 5, requested: false, autoBudget: 100, newestHolder: holder));
        var root = doc.RootElement;

        Assert.Equal(TempDbLogHolderLine.Build(holder), root.GetProperty("log_holder_note").GetString());
        Assert.Equal(1000.0, root.GetProperty("log_total_mb").GetDouble());
        Assert.Equal("ACTIVE_TRANSACTION", root.GetProperty("log_reuse_wait_desc").GetString());
        Assert.Equal("ACTIVE_TRANSACTION", root.GetProperty("log_truncation_holdup_reason").GetString());
        Assert.Equal(87, root.GetProperty("log_holder_session_id").GetInt32());
        Assert.Equal("app_user", root.GetProperty("log_holder_login_name").GetString());
        var trend = root.GetProperty("trend");
        Assert.Equal(700.0, trend[0].GetProperty("peak_log_used_mb").GetDouble());
        Assert.Equal(70.0, trend[0].GetProperty("peak_log_used_percent").GetDouble());
        /* The size, reuse wait and holder repeat on nearly every point, so they ride once on the window and never on a point. */
        Assert.False(trend[0].TryGetProperty("log_total_mb", out _));
        Assert.False(trend[0].TryGetProperty("log_reuse_wait_desc", out _));
        Assert.False(trend[0].TryGetProperty("log_truncation_holdup_reason", out _));
        Assert.False(trend[0].TryGetProperty("log_holder_session_id", out _));
        Assert.False(trend[0].TryGetProperty("log_holder_login_name", out _));
        /* A bucket with no reading leaves the field out, so a server with no log reading pays nothing for it against the response budget. */
        Assert.False(trend[1].TryGetProperty("peak_log_used_mb", out _));
        Assert.False(trend[1].TryGetProperty("peak_log_used_percent", out _));
    }

    [Fact]
    public void TheTrendPayload_HasANullNote_WhenTheNewestCollectionHasNoHolder()
    {
        var points = new List<TempDbBucketPoint> { new(AsOf.AddMinutes(-5), 1, 2, 3, 6, 100, 7, 4, 5, 51, 1.5) };

        using var noHolder = JsonDocument.Parse(TrendPayloads.TempDbTrend("server-a", 24, points, 5, requested: false, autoBudget: 100, newestHolder: Holder(session: null, login: null, program: null, bytes: null)));
        using var neverRead = JsonDocument.Parse(TrendPayloads.TempDbTrend("server-a", 24, points, 5, requested: false, autoBudget: 100));

        Assert.Equal(JsonValueKind.Null, noHolder.RootElement.GetProperty("log_holder_note").ValueKind);
        Assert.Equal(JsonValueKind.Null, neverRead.RootElement.GetProperty("log_holder_note").ValueKind);
        Assert.Equal(JsonValueKind.Null, neverRead.RootElement.GetProperty("log_holder_session_id").ValueKind);
        Assert.Equal(JsonValueKind.Null, neverRead.RootElement.GetProperty("log_total_mb").ValueKind);
        Assert.Equal(JsonValueKind.Null, noHolder.RootElement.GetProperty("log_holder_source").ValueKind);
        Assert.Equal(JsonValueKind.Null, noHolder.RootElement.GetProperty("log_holder_captured_at").ValueKind);
        Assert.False(noHolder.RootElement.TryGetProperty("peak_log_holder", out _));
    }

    [Fact]
    public void TheTrendPayload_DistinguishesLatestSample_VsPeakInWindow_AndCompanionPeak()
    {
        var points = new List<TempDbBucketPoint> { new(AsOf.AddMinutes(-5), 1, 2, 3, 6, 100, 7, 4, 5, 51, 1.5, 95.0, 950.0) };
        var spikeTime = AsOf.AddMinutes(-10);
        var spikeHolder = new TempDbLogHolder(spikeTime, 87, "etl_login", "nightly load", spikeTime.AddMinutes(-14), 3_000_000_000, "ACTIVE_TRANSACTION", 1000.0, "ACTIVE_TRANSACTION", 95.0);
        var clearedNewest = new TempDbLogHolder(AsOf, null, null, null, null, null, null, 1000.0, "NOTHING", 12.0);

        /* (a) Active holder on newest sample (same as peak): source is latest_sample, no duplicate peak_log_holder. */
        var activeNewest = new TempDbLogHolder(AsOf, 99, "app_user", "MyApp", AsOf.AddMinutes(-5), 1_500_000_000, "ACTIVE_TRANSACTION", 1000.0, "ACTIVE_TRANSACTION", 72.0);
        using (var activeDoc = JsonDocument.Parse(TrendPayloads.TempDbTrend("server-a", 24, points, 5, requested: false, autoBudget: 100, newestHolder: activeNewest, peakHolder: activeNewest)))
        {
            var root = activeDoc.RootElement;
            Assert.Equal(99, root.GetProperty("log_holder_session_id").GetInt32());
            Assert.Equal("app_user", root.GetProperty("log_holder_login_name").GetString());
            Assert.Equal("latest_sample", root.GetProperty("log_holder_source").GetString());
            Assert.Equal(DateTime.SpecifyKind(AsOf, DateTimeKind.Utc).ToString("o"), root.GetProperty("log_holder_captured_at").GetString());
            Assert.False(root.TryGetProperty("peak_log_holder", out _));
        }

        /* (b) Historical spike cleared before newest sample: falls back to peak_in_window with captured_at, while log_reuse_wait_desc stays current. */
        using (var clearedDoc = JsonDocument.Parse(TrendPayloads.TempDbTrend("server-a", 24, points, 5, requested: false, autoBudget: 100, newestHolder: clearedNewest, peakHolder: spikeHolder)))
        {
            var root = clearedDoc.RootElement;
            Assert.Equal("NOTHING", root.GetProperty("log_reuse_wait_desc").GetString());
            Assert.Equal(87, root.GetProperty("log_holder_session_id").GetInt32());
            Assert.Equal("etl_login", root.GetProperty("log_holder_login_name").GetString());
            Assert.Equal("peak_in_window", root.GetProperty("log_holder_source").GetString());
            Assert.Equal(DateTime.SpecifyKind(spikeTime, DateTimeKind.Utc).ToString("o"), root.GetProperty("log_holder_captured_at").GetString());
            var note = root.GetProperty("log_holder_note").GetString()!;
            Assert.Equal(TempDbLogHolderLine.BuildHistorical(spikeHolder), note);
            Assert.Contains("Peak tempdb log holder at 2026-11-16 11:50:00 UTC: session 87", note, StringComparison.Ordinal);
            Assert.EndsWith("(log truncation holdup reason was ACTIVE_TRANSACTION).", note, StringComparison.Ordinal);
            Assert.DoesNotContain("is held up by", note, StringComparison.Ordinal);
            Assert.False(root.TryGetProperty("peak_log_holder", out _));
        }

        /* (c) Active holder on newest sample AND worse earlier peak in window: latest_sample on top-level, earlier peak in peak_log_holder. */
        using (var bothDoc = JsonDocument.Parse(TrendPayloads.TempDbTrend("server-a", 24, points, 5, requested: false, autoBudget: 100, newestHolder: activeNewest, peakHolder: spikeHolder)))
        {
            var root = bothDoc.RootElement;
            Assert.Equal(99, root.GetProperty("log_holder_session_id").GetInt32());
            Assert.Equal("latest_sample", root.GetProperty("log_holder_source").GetString());
            Assert.Contains("Log truncation is held up by ACTIVE_TRANSACTION.", root.GetProperty("log_holder_note").GetString(), StringComparison.Ordinal);
            var peak = root.GetProperty("peak_log_holder");
            Assert.Equal(87, peak.GetProperty("session_id").GetInt32());
            Assert.Equal("etl_login", peak.GetProperty("login_name").GetString());
            Assert.Equal(95.0, peak.GetProperty("log_used_percent").GetDouble());
            Assert.Equal(DateTime.SpecifyKind(spikeTime, DateTimeKind.Utc).ToString("o"), peak.GetProperty("captured_at").GetString());
            Assert.Equal(TempDbLogHolderLine.BuildHistorical(spikeHolder), peak.GetProperty("note").GetString());
        }

        /* (d) Non-NOTHING reuse wait with no captured holder columns: top-level holder stays null, peak_log_holder surfaces the wait reason + captured_at. */
        var pressureNoHolder = new TempDbLogHolder(spikeTime, null, null, null, null, null, "ACTIVE_TRANSACTION", 1000.0, "ACTIVE_TRANSACTION", 88.5);
        using (var pressureDoc = JsonDocument.Parse(TrendPayloads.TempDbTrend("server-a", 24, points, 5, requested: false, autoBudget: 100, newestHolder: clearedNewest, peakHolder: pressureNoHolder)))
        {
            var root = pressureDoc.RootElement;
            Assert.Equal(JsonValueKind.Null, root.GetProperty("log_holder_session_id").ValueKind);
            Assert.Equal(JsonValueKind.Null, root.GetProperty("log_holder_source").ValueKind);
            var peak = root.GetProperty("peak_log_holder");
            Assert.Equal("ACTIVE_TRANSACTION", peak.GetProperty("log_reuse_wait_desc").GetString());
            Assert.Equal(88.5, peak.GetProperty("log_used_percent").GetDouble());
            Assert.Equal(DateTime.SpecifyKind(spikeTime, DateTimeKind.Utc).ToString("o"), peak.GetProperty("captured_at").GetString());
        }
    }

    [Fact]
    public void TheHoldupReason_IsNamedFromHoldupReason_NotFromTheLogReuseWait()
    {
        /* The two differ: a note that read the reuse wait would say LOG_BACKUP. */
        var holder = new TempDbLogHolder(AsOf, 87, "app_user", "MyApp", AsOf.AddMinutes(-14), 3_000_000_000, "ACTIVE_TRANSACTION", 1000.0, "LOG_BACKUP", 90.0);

        var historical = TempDbLogHolderLine.BuildHistorical(holder)!;
        var current = TempDbLogHolderLine.Build(holder)!;

        Assert.Contains("log truncation holdup reason was ACTIVE_TRANSACTION", historical, StringComparison.Ordinal);
        Assert.DoesNotContain("LOG_BACKUP", historical, StringComparison.Ordinal);
        Assert.Contains("held up by ACTIVE_TRANSACTION", current, StringComparison.Ordinal);
        Assert.DoesNotContain("LOG_BACKUP", current, StringComparison.Ordinal);
    }

    [Fact]
    public void TheLogin_IsLeftOutOfBothNotes_UnlessAskedFor()
    {
        var holder = new TempDbLogHolder(AsOf, 87, "secret_login_10369", "MyApp", AsOf.AddMinutes(-14), 3_000_000_000, "ACTIVE_TRANSACTION");

        Assert.DoesNotContain("secret_login_10369", TempDbLogHolderLine.Build(holder)!, StringComparison.Ordinal);
        Assert.DoesNotContain("secret_login_10369", TempDbLogHolderLine.BuildHistorical(holder)!, StringComparison.Ordinal);
        Assert.Contains("login secret_login_10369", TempDbLogHolderLine.Build(holder, includeLogin: true), StringComparison.Ordinal);
        Assert.Contains("login secret_login_10369", TempDbLogHolderLine.BuildHistorical(holder, includeLogin: true), StringComparison.Ordinal);
    }

    [Fact]
    public void TheTrendPayload_CallsTheReportedHolderWorst_WhenAFullerSampleWithNoHolderIsThePeak()
    {
        var points = new List<TempDbBucketPoint> { new(AsOf.AddMinutes(-5), 1, 2, 3, 6, 100, 7, 4, 5, 51, 1.5) };
        var tA = AsOf.AddMinutes(-30);
        var tB = AsOf.AddMinutes(-20);
        var newest = new TempDbLogHolder(AsOf, null, null, null, null, null, null, 1000.0, "NOTHING", 10.0);
        var peakA = new TempDbLogHolder(tA, null, null, null, null, null, "ACTIVE_TRANSACTION", 1000.0, "ACTIVE_TRANSACTION", 97.0);
        var worstB = new TempDbLogHolder(tB, 88, "bulk_loader", "MyApp", tB.AddMinutes(-5), 1_500_000_000, "ACTIVE_TRANSACTION", 1000.0, "ACTIVE_TRANSACTION", 60.0);

        using var doc = JsonDocument.Parse(TrendPayloads.TempDbTrend("server-a", 24, points, 5, requested: false, autoBudget: 100, newestHolder: newest, peakHolder: peakA, worstHolder: worstB));
        var root = doc.RootElement;

        Assert.Equal(88, root.GetProperty("log_holder_session_id").GetInt32());
        Assert.Equal("peak_in_window", root.GetProperty("log_holder_source").GetString());
        var note = root.GetProperty("log_holder_note").GetString()!;
        Assert.StartsWith("Worst tempdb log holder at 2026-11-16 11:40:00 UTC: session 88", note, StringComparison.Ordinal);
        Assert.DoesNotContain("Peak tempdb", note, StringComparison.Ordinal);
        Assert.Equal(97.0, root.GetProperty("peak_log_holder").GetProperty("log_used_percent").GetDouble());
    }

    [Fact]
    public void TheTrendPayload_NamesAWorseOlderHolder_BehindAFullerNoHolderPeak_WhenTheNewestSampleHasAHolder()
    {
        /* #10369: newest holder A at 60 percent, the window's fullest sample (the peak) at 90 percent with no holder columns, and an older holder B at 80 percent. B is named by no other field. */
        var points = new List<TempDbBucketPoint> { new(AsOf.AddMinutes(-5), 1, 2, 3, 6, 100, 7, 4, 5, 51, 1.5) };
        var tPeak = AsOf.AddMinutes(-30);
        var tB = AsOf.AddMinutes(-20);
        var newestA = new TempDbLogHolder(AsOf, 11, "login_a_10369", "AppA", AsOf.AddMinutes(-5), 1_000_000_000, "ACTIVE_TRANSACTION", 1000.0, "ACTIVE_TRANSACTION", 60.0);
        var peakNoHolder = new TempDbLogHolder(tPeak, null, null, null, null, null, "ACTIVE_TRANSACTION", 1000.0, "ACTIVE_TRANSACTION", 90.0);
        var worstB = new TempDbLogHolder(tB, 22, "login_b_10369", "AppB", tB.AddMinutes(-5), 2_000_000_000, "ACTIVE_TRANSACTION", 1000.0, "ACTIVE_TRANSACTION", 80.0);

        using var doc = JsonDocument.Parse(TrendPayloads.TempDbTrend("server-a", 24, points, 5, requested: false, autoBudget: 100, newestHolder: newestA, peakHolder: peakNoHolder, worstHolder: worstB));
        var root = doc.RootElement;

        Assert.Equal(11, root.GetProperty("log_holder_session_id").GetInt32());
        Assert.Equal("latest_sample", root.GetProperty("log_holder_source").GetString());
        Assert.Equal(90.0, root.GetProperty("peak_log_holder").GetProperty("log_used_percent").GetDouble());
        var worst = root.GetProperty("worst_log_holder");
        Assert.Equal(22, worst.GetProperty("session_id").GetInt32());
        Assert.Equal("login_b_10369", worst.GetProperty("login_name").GetString());
        Assert.Equal(80.0, worst.GetProperty("log_used_percent").GetDouble());
        Assert.Equal(DateTime.SpecifyKind(tB, DateTimeKind.Utc).ToString("o"), worst.GetProperty("captured_at").GetString());
        Assert.Equal(TempDbLogHolderLine.BuildHistorical(worstB, openingWord: "Worst"), worst.GetProperty("note").GetString());
        Assert.DoesNotContain("login_b_10369", worst.GetProperty("note").GetString()!, StringComparison.Ordinal);

        /* Not worse than the newest holder: no companion. A worst holder at 50 percent sits under the newest holder's 60. */
        var milder = worstB with { LogUsedPercent = 50.0 };
        using var mildDoc = JsonDocument.Parse(TrendPayloads.TempDbTrend("server-a", 24, points, 5, requested: false, autoBudget: 100, newestHolder: newestA, peakHolder: peakNoHolder, worstHolder: milder));
        Assert.False(mildDoc.RootElement.TryGetProperty("worst_log_holder", out _));
    }
}
