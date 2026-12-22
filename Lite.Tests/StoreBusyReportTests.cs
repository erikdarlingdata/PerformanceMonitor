using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.RegularExpressions;
using Darling.Tests;
using Lite.Tests;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #5650: the Dismiss dialog blamed "archival or maintenance" for every lock timeout, and the timeout reached no log.
/// The text now says what the code knows (the database was busy, nothing was dismissed, try again) and names the
/// holder only when the lock registry named one.
/// </summary>
[Trait("Stage", "Guard")] // #5798: walks the repo tree, so the guard stage runs it
public sealed class StoreBusyReportTests
{
    private static StoreLockTimeoutException Timeout(params StoreLockHolder[] holders)
        => new(TimeSpan.FromSeconds(5.2), holders, "LocalDataService.OpenWriteConnectionAsync");

    [Fact]
    public void Dialog_WithNoKnownHolder_BlamesNothing()
    {
        var text = StoreBusyReport.DialogText(Timeout());

        Assert.DoesNotContain("archival", text, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("maintenance", text, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("startup", text, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("busy", text, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("nothing was dismissed", text, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("try again in a few minutes", text, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void Dialog_ForAnUntypedTimeout_BlamesNothing()
    {
        var text = StoreBusyReport.DialogText(new TimeoutException("boom"));

        Assert.DoesNotContain("archival", text, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("startup", text, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("nothing was dismissed", text, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void Dialog_WhenTheStartupRepairHoldsTheLock_NamesTheStartupRepair()
    {
        var text = StoreBusyReport.DialogText(Timeout(
            new StoreLockHolder("QueryStoreSliceRepairService.SurveyAsync", Write: false, TimeSpan.FromSeconds(41))));

        Assert.Contains("startup Query Store repair", text, StringComparison.Ordinal);
        Assert.Contains("nothing was dismissed", text, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void Dialog_WhenSomethingElseHoldsTheLock_DoesNotNameStartupMaintenance()
    {
        var text = StoreBusyReport.DialogText(Timeout(
            new StoreLockHolder("AnomalyDetector.DetectAsync", Write: false, TimeSpan.FromSeconds(9))));

        Assert.DoesNotContain("startup", text, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("archival", text, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("AnomalyDetector.DetectAsync", text, StringComparison.Ordinal);
    }

    [Fact]
    public void LogLine_CarriesTheActionTheWaitAndTheHolder()
    {
        var line = StoreBusyReport.LogLine("Dismiss all", Timeout(
            new StoreLockHolder("ArchiveService.ExportAsync", Write: false, TimeSpan.FromSeconds(41))));

        Assert.Contains("Dismiss all", line, StringComparison.Ordinal);
        Assert.Contains("5.2 s", line, StringComparison.Ordinal);
        Assert.Contains("ArchiveService.ExportAsync", line, StringComparison.Ordinal);
        Assert.Contains("41 s", line, StringComparison.Ordinal);
    }

    [Fact]
    public void LogLine_WithNoKnownHolder_SaysTheHolderIsUnknown()
    {
        var line = StoreBusyReport.LogLine("Dismiss all", Timeout());

        Assert.Contains("5.2 s", line, StringComparison.Ordinal);
        Assert.Contains("holder unknown", line, StringComparison.OrdinalIgnoreCase);
    }

    /* ── the other ten user writes (#5650): same wording as Dismiss, naming the action ── */

    [Fact]
    public void Text_NamesTheAction_SaysNothingChanged_AndLeaksNoInternalSymbol()
    {
        var text = StoreBusyReport.Text(Timeout(
            new StoreLockHolder("LocalDataService.OpenConnectionAsync", Write: false, TimeSpan.FromSeconds(31))), "renaming the tag");

        Assert.Contains("busy while renaming the tag", text, StringComparison.Ordinal);
        Assert.Contains("nothing was changed", text, StringComparison.Ordinal);
        Assert.Contains("try again in a few minutes", text, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("dismiss", text, StringComparison.OrdinalIgnoreCase);
        /* The requester ("OpenWriteConnectionAsync") and the raw "Could not acquire ... write lock" text are what the
           old status bar line printed; only the holder is named. */
        Assert.DoesNotContain("OpenWriteConnectionAsync", text, StringComparison.Ordinal);
        Assert.DoesNotContain("Could not acquire", text, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("LocalDataService.OpenConnectionAsync", text, StringComparison.Ordinal);
    }

    [Fact]
    public void Text_WithNoKnownHolder_BlamesNothing_AndAnOutcomeCanReplaceNothingWasChanged()
    {
        var plain = StoreBusyReport.Text(Timeout(), "saving the overrides");
        Assert.DoesNotContain("in use by", plain, StringComparison.Ordinal);
        Assert.Contains("nothing was changed", plain, StringComparison.Ordinal);

        var partial = StoreBusyReport.Text(Timeout(), "saving the overrides", "1 of 3 change(s) were saved and the rest were not");
        Assert.DoesNotContain("nothing was changed", partial, StringComparison.Ordinal);
        Assert.Contains("1 of 3 change(s) were saved", partial, StringComparison.Ordinal);
    }

    [Fact]
    public void WaitingText_SaysThePatienceTheUserWriteBudgetBuys()
    {
        var text = StoreBusyReport.WaitingText("renaming the tag");

        Assert.StartsWith("Renaming the tag", text, StringComparison.Ordinal);
        Assert.Contains($"{(int)LocalDataService.UserWriteLockBudget.TotalSeconds} seconds", text, StringComparison.Ordinal);
    }

    [Fact]
    public void LogLine_SaysWhatTheCallerSaysWasSaved_NotAlwaysThatNothingChanged()
    {
        var plain = StoreBusyReport.LogLine("Save overrides", Timeout());
        Assert.Contains("nothing was changed", plain, StringComparison.Ordinal);

        var partial = StoreBusyReport.LogLine("Save overrides", Timeout(), "2 of 3 change(s) were saved and the rest were not");
        Assert.Contains("2 of 3 change(s) were saved", partial, StringComparison.Ordinal);
        Assert.DoesNotContain("nothing was changed", partial, StringComparison.Ordinal);

        /* A timeout from outside the registry has no wait or holder to report, but the outcome is still the caller's to state. */
        var untyped = StoreBusyReport.LogLine("Save overrides", new TimeoutException("x"), "2 of 3 change(s) were saved and the rest were not");
        Assert.Contains("2 of 3 change(s) were saved", untyped, StringComparison.Ordinal);
    }

    [Fact]
    public void TheMaintenanceSkipWarning_PrintsTheBudgetTheCallWaited_NotAFixedFiveSeconds()
    {
        var shipped = LocalDataService.MaintenanceSkippedWarning("7", "holder unknown", TimeSpan.FromSeconds(5));
        Assert.Contains("within 5s", shipped, StringComparison.Ordinal);

        var host = LocalDataService.MaintenanceSkippedWarning("7", "holder unknown", TimeSpan.FromSeconds(120));
        Assert.Contains("within 120s", host, StringComparison.Ordinal);
        Assert.DoesNotContain("within 5s", host, StringComparison.Ordinal);

        var fraction = LocalDataService.MaintenanceSkippedWarning("7", "x", TimeSpan.FromMilliseconds(150));
        Assert.Contains("within 0.15s", fraction, StringComparison.Ordinal);
    }
}
