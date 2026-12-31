#pragma warning disable IDE0051
using System;
using System.IO;
using System.Threading.Tasks;
using FlaUI.Core.AutomationElements;
using FlaUI.Core.Definitions;
using FlaUI.Core.Tools;
using Xunit;

namespace UiSmokeWpf;

/// <summary>
/// The Darling viewer walk (#5745 part 2): the same four checks as the Lite walk (<see cref="WalkBase"/>), on the real
/// viewer exe reading a throwaway PostgreSQL store that the workflow has migrated and seeded with
/// <c>tools/ui-smoke/seed.sql</c> (the SQL Server target <c>ui-sql</c>, with waits and queries). The viewer finds the
/// store through <c>DARLING_CONFIG</c>, which the workflow sets for this step.
/// </summary>
public sealed partial class ViewerWalkTests : WalkBase
{
    protected override string ServerName => "ui-sql";

    // Nothing to seed here: the workflow started the cluster, ran the service once to migrate it and applied seed.sql.
    protected override Task SeedAsync()
    {
        var cfg = Environment.GetEnvironmentVariable("DARLING_CONFIG");
        Assert.True(!string.IsNullOrEmpty(cfg) && File.Exists(cfg), "DARLING_CONFIG must name the smoke darling.json; the workflow sets it");
        return Task.CompletedTask;
    }

    [Fact]
    public void Walk_OverviewWaitStatsAndQueries_ShowTheSeededServer() => Walk();

    /// <summary>The "Time range" picker button when a person can see it: some size, inside the main window.</summary>
    private AutomationElement? FindRangePicker(AutomationElement main)
    {
        var window = main.BoundingRectangle;
        var found = main.FindAllDescendants(cf => cf.ByControlType(ControlType.Button).And(cf.ByName("Time range")))
            .FirstOrDefault(b => b.BoundingRectangle.Width > 0 && b.BoundingRectangle.Height > 0 && window.Contains(b.BoundingRectangle.Location));
        Console.WriteLine("time range picker: " + (found is null ? "not in view" : found.BoundingRectangle.ToString()));
        return found;
    }

    /// <summary>The visible "More controls" toggles, one per toolbar row that has overflowed.</summary>
    private static AutomationElement[] OverflowToggles(AutomationElement main) =>
        main.FindAllDescendants(cf => cf.ByName("More controls"))
            .Where(t => t.BoundingRectangle.Width > 0 && t.Patterns.Toggle.IsSupported).ToArray();

    /// <summary>Opens each toolbar row's overflow in turn until the picker shows, and returns it.</summary>
    private AutomationElement OpenOverflowForRangePicker(AutomationElement main)
    {
        var toggles = OverflowToggles(main);
        Console.WriteLine("time range picker: " + toggles.Length + " overflow buttons");
        foreach (var toggle in toggles)
        {
            toggle.Patterns.Toggle.Pattern.Toggle();
            var picker = Retry.WhileNull(() => FindRangePicker(main), TimeSpan.FromSeconds(5), TimeSpan.FromMilliseconds(500), ignoreException: true).Result;
            if (picker is not null) return picker;
            toggle.Patterns.Toggle.Pattern.Toggle();
        }
        throw new Xunit.Sdk.XunitException("the Time range picker is neither in view nor in an overflow");
    }

    /// <summary>Scrolls through the element's UI Automation scroll pattern. Percentages are 0 to 100, and -1 leaves that
    /// direction alone. UI Automation throws when a scroll is asked on an axis that is not scrollable (a page that fits a
    /// 1920x1080 screen), so only a scrollable axis is asked and the other gets -1. An element with nothing to scroll is logged
    /// and left, since the shot then shows all of it (#10490).</summary>
    private static bool ScrollTo(AutomationElement element, double horizontalPercent, double verticalPercent)
    {
        var pattern = element.Patterns.Scroll.PatternOrDefault;
        if (pattern is null)
        {
            Console.WriteLine("scroll: " + element.AutomationId + " has no scroll pattern");
            return true;
        }

        var horizontal = pattern.HorizontallyScrollable.ValueOrDefault ? horizontalPercent : -1;
        var vertical = pattern.VerticallyScrollable.ValueOrDefault ? verticalPercent : -1;
        if (horizontal < 0 && vertical < 0)
        {
            Console.WriteLine("scroll: " + element.AutomationId + " has nothing to scroll, so the shot shows all of it");
            return true;
        }

        pattern.SetScrollPercent(horizontal, vertical);
        System.Threading.Thread.Sleep(1000);
        return true;
    }

    protected override string FindExe()
    {
        var fromEnv = Environment.GetEnvironmentVariable("VIEWER_EXE");
        if (!string.IsNullOrEmpty(fromEnv) && File.Exists(fromEnv)) return fromEnv;

        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir is not null && !Directory.Exists(Path.Combine(dir.FullName, "Darling")))
        {
            dir = dir.Parent;
        }
        if (dir is not null)
        {
            foreach (var cfg in new[] { "Release", "Debug" })
            {
                var p = Path.Combine(dir.FullName, "Darling", "PerformanceMonitor.Darling.Viewer", "bin", cfg, "net10.0-windows",
                    "PerformanceMonitor.Darling.Viewer.exe");
                if (File.Exists(p)) return p;
            }
        }
        throw new FileNotFoundException("PerformanceMonitor.Darling.Viewer.exe not found; set VIEWER_EXE");
    }
}
