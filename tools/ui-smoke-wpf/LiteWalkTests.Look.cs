#pragma warning disable IDE0051
using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Threading;
using FlaUI.Core.AutomationElements;
using FlaUI.Core.Definitions;
using FlaUI.Core.Input;
using FlaUI.Core.WindowsAPI;

namespace UiSmokeWpf;

/// <summary>The look at System Events and Blocking. Throwaway branch only.</summary>
public sealed partial class LiteWalkTests
{
    private static readonly string s_out = Environment.GetEnvironmentVariable("UI_SMOKE_OUT") ?? Path.GetTempPath();

    private static readonly string[] s_systemTabs =
    [
        "Corruption Events", "Contention Events", "Scheduler Issues", "Severe Errors", "Memory Conditions", "Memory Broker",
        "Memory Node OOM", "Significant Waits", "CPU Tasks", "I/O Issues", "Default Trace", "system_health Entries",
    ];

    private static readonly string[] s_blockingTabs = ["Trends", "Blocked Process Reports", "Deadlocks", "Blocking Stats"];

    private string _serverName = LiteSeed.ServerName;

    private void Look(AutomationElement main)
    {
        // The gap leaves the past hour first, so its server goes first.
        Open(main, "Ev A", "1h");
        Scene("S1", () => Panels(main, "S1 gap", "System Events", "SystemEventsSubTabControl", s_systemTabs, "L01-S1", "Severe Errors", true));
        Scene("S4", () => Blocking(main, "S4 gap", "L02-S4"));
        Scene("S7", () =>
        {
            SetRange(main, "RangePicker", "24h");
            Panels(main, "S7 gap, past day", "System Events", "SystemEventsSubTabControl", s_systemTabs, "L04-S7", "Severe Errors", false);
        });

        Open(main, "Ev B", "1h");
        Scene("S2", () => Panels(main, "S2 cut off", "System Events", "SystemEventsSubTabControl", s_systemTabs, "L05-S2", "Corruption Events", true));
        Scene("S5", () => Blocking(main, "S5 cut off", "L06-S5"));
        Scene("S8", () =>
        {
            Resize(main, 1280, 800);
            Panels(main, "S8 cut off, 1280x800", "System Events", "SystemEventsSubTabControl", ["Severe Errors", "Corruption Events"], "L08-S8", "Severe Errors", false);
            Panels(main, "S8 cut off, 1280x800", "Blocking", "BlockingSubTabControl", ["Blocked Process Reports", "Deadlocks"], "L09-S8", "Blocked Process Reports", false);
        });

        Open(main, "Ev C", "1h");
        Scene("S3", () => Panels(main, "S3 lost", "System Events", "SystemEventsSubTabControl", s_systemTabs, "L10-S3", "Severe Errors", true));
        Scene("S6", () => Blocking(main, "S6 lost", "L11-S6"));
    }

    private void Open(AutomationElement main, string server, string range) => Scene("open " + server, () =>
    {
        _serverName = server;
        OpenServer(main);
        Thread.Sleep(4000);
        main.AsWindow().Patterns.Window.Pattern.SetWindowVisualState(WindowVisualState.Maximized);
        Thread.Sleep(1000);
        SetRange(main, "RangePicker", range);
    });

    private void Blocking(AutomationElement main, string scene, string shot)
    {
        Panels(main, scene, "Blocking", "BlockingSubTabControl", s_blockingTabs, shot, "Trends", true);
        TabIn(main, "Long Queries");
        Read(main, scene, "Long Queries", null, true);
        if (scene.StartsWith("S6", StringComparison.Ordinal)) Shot("L12-S6-long");
    }

    private void Panels(AutomationElement main, string scene, string tab, string container, string[] subTabs, string shot, string shotTab, bool refresh)
    {
        TabIn(main, tab);
        foreach (var sub in subTabs)
        {
            try
            {
                TabIn(Get(main, container), sub);
                Read(main, scene, sub, container, refresh);
                if (sub == shotTab) Shot(shot);
            }
            catch (Exception ex)
            {
                Say(scene, $"[{sub}] NOT SEEN: {ex.Message}");
            }
        }
    }

    /// <summary>Prints the panel's texts once they have stood still for 3 seconds, then presses Refresh and compares.</summary>
    private void Read(AutomationElement main, string scene, string sub, string? container, bool refresh)
    {
        var first = Settled(main, container);
        Say(scene, $"[{sub}] {first}");
        if (!refresh) return;
        Get(main, "RefreshDataButton").AsButton().Invoke();
        Thread.Sleep(500);
        var second = Settled(main, container);
        Say(scene, second == first ? $"[{sub}] after Refresh: same" : $"[{sub}] after Refresh: CHANGED {second}");
    }

    private static string Settled(AutomationElement main, string? container)
    {
        var watch = Stopwatch.StartNew();
        var last = Sentences(main, container);
        var since = watch.ElapsedMilliseconds;
        while (watch.ElapsedMilliseconds < 30_000 && watch.ElapsedMilliseconds - since < 3000)
        {
            Thread.Sleep(300);
            var now = Sentences(main, container);
            if (now == last) continue;
            last = now;
            since = watch.ElapsedMilliseconds;
        }
        return last;
    }

    /// <summary>Every text on screen that is a note or a sentence, with its automation id and its rectangle.</summary>
    private static string Sentences(AutomationElement main, string? container)
    {
        try
        {
            var root = container is null ? main : Quick(main, container) ?? main;
            var texts = root.FindAllDescendants(cf => cf.ByControlType(ControlType.Text)).Select(t =>
            {
                if (t.Properties.IsOffscreen.ValueOrDefault) return null;
                var name = t.Properties.Name.ValueOrDefault ?? "";
                var id = t.Properties.AutomationId.ValueOrDefault ?? "";
                var note = id.EndsWith("Message", StringComparison.Ordinal) || id.Contains("Banner", StringComparison.Ordinal)
                    || id.Contains("Note", StringComparison.Ordinal) || id.Contains("Warning", StringComparison.Ordinal);
                if (string.IsNullOrWhiteSpace(name) || (!note && name.Length < 30)) return null;
                var r = t.BoundingRectangle;
                return $"{(id.Length == 0 ? "-" : id)}@{r.Left},{r.Top},{r.Width}x{r.Height} \"{name}\"";
            }).Where(t => t is not null).Distinct().ToList();
            return texts.Count == 0 ? "(no sentence)" : string.Join(" ## ", texts);
        }
        catch (Exception ex)
        {
            return "(read failed: " + ex.GetType().Name + ")";
        }
    }

    private static AutomationElement Get(AutomationElement root, string id) => Soon(() => Quick(root, id), id);

    private static AutomationElement Soon(Func<AutomationElement?> find, string what)
    {
        var watch = Stopwatch.StartNew();
        while (watch.ElapsedMilliseconds < 10_000)
        {
            if (find() is { } found) return found;
            Thread.Sleep(300);
        }
        throw new InvalidOperationException("no " + what + " in 10 s");
    }

    private static void TabIn(AutomationElement root, string header) => Soon(() =>
    {
        try
        {
            return root.FindAllDescendants(cf => cf.ByControlType(ControlType.TabItem))
                .FirstOrDefault(t => t.Name.Replace("__", "_", StringComparison.Ordinal) == header);
        }
        catch (Exception) { return null; }
    }, "tab " + header).AsTabItem().Select();

    private void Scene(string name, Action body) => Safely("look " + name, () =>
    {
        Console.WriteLine($"SCENE {name} {DateTime.Now:HH:mm:ss}");
        body();
    });

    private static void Say(string scene, string what) => Console.WriteLine($"LOOK {scene}: {what.ReplaceLineEndings(" / ")}");

    private static void Resize(AutomationElement main, int width, int height)
    {
        var w = main.AsWindow();
        w.Patterns.Window.Pattern.SetWindowVisualState(WindowVisualState.Normal);
        Thread.Sleep(500);
        w.Patterns.Transform.Pattern.Move(0, 0);
        w.Patterns.Transform.Pattern.Resize(width, height);
        Thread.Sleep(1000);
        Say("window", w.BoundingRectangle.ToString());
    }

    private static AutomationElement? Quick(AutomationElement root, string id)
    {
        try { return root.FindFirstDescendant(cf => cf.ByAutomationId(id)); }
        catch (Exception) { return null; }
    }

    private static string? Text(AutomationElement root, string id)
    {
        try { return Quick(root, id)?.Name; }
        catch (Exception) { return null; }
    }

    private static int GridRows(AutomationElement root, string id)
    {
        try { return Quick(root, id)?.Patterns.Grid.PatternOrDefault?.RowCount.ValueOrDefault ?? -1; }
        catch (Exception) { return -2; }
    }

    /// <summary>Picks a combo item by its text. A toolbar that does not fit hides the combo, so then the window is made wide for the pick.</summary>
    private static void Pick(AutomationElement main, string id, string item)
    {
        var combo = Quick(main, id);
        var wide = combo is null || combo.Properties.IsOffscreen.ValueOrDefault;
        if (wide)
        {
            Say("pick " + id, "not on screen at this width");
            Resize(main, 1900, 1000);
            combo = Find(main, id);
        }

        var box = combo!.AsComboBox();
        box.Expand();
        Thread.Sleep(400);
        var found = box.Items.FirstOrDefault(i => i.Name == item)
            ?? throw new InvalidOperationException($"{id} has no '{item}': {string.Join(",", box.Items.Select(i => i.Name))}");
        found.Select();
        box.Collapse();
        if (wide) Resize(main, 1280, 800);
    }

    private static string? RangeText(AutomationElement main, string picker) =>
        Quick(main, picker) is { } p ? string.Join(" ; ", p.FindAllDescendants(cf => cf.ByControlType(ControlType.Text)).Select(t => t.Name)) : null;

    private void SetRange(AutomationElement main, string picker, string typed)
    {
        var button = Get(Get(main, picker), "PickerButton");
        button.AsButton().Invoke();
        Thread.Sleep(700);
        var input = Get(Automation.GetDesktop(), "InputBox").AsTextBox();
        input.Text = typed;
        Thread.Sleep(300);
        Get(Automation.GetDesktop(), "ApplyButton").AsButton().Invoke();
        Thread.Sleep(700);
        Say("range " + picker, $"typed '{typed}', shows '{RangeText(main, picker)}'");
    }

    private static AutomationElement[] Rows(AutomationElement main, string grid) =>
        Find(main, grid).FindAllDescendants(cf => cf.ByControlType(ControlType.DataItem));

    private static string RowText(AutomationElement row) =>
        string.Join(" | ", row.FindAllDescendants(cf => cf.ByControlType(ControlType.Text)).Select(t => t.Name).Where(t => !string.IsNullOrEmpty(t)));

    private static void Element(string name, AutomationElement? element)
    {
        if (element is null) return;
        try { FlaUI.Core.Capturing.Capture.Element(element).ToFile(Path.Combine(s_out, name + ".png")); }
        catch (Exception ex) { Console.WriteLine($"picture {name} failed: {ex.Message}"); }
    }
}
