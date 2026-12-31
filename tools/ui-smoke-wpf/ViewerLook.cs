#pragma warning disable IDE0051
using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Drawing;
using System.IO;
using System.Linq;
using System.Text.RegularExpressions;
using System.Threading;
using FlaUI.Core.AutomationElements;
using FlaUI.Core.Definitions;
using FlaUI.Core.Input;
using FlaUI.Core.Tools;

namespace UiSmokeWpf;

/// <summary>Throwaway: looks at finished viewer screens. Each scene prints LOOK lines and saves L-pictures.</summary>
public sealed partial class ViewerWalkTests
{
    private static readonly Stopwatch s_clock = Stopwatch.StartNew();

    private readonly record struct Ev(string Name, string Host);

    private static readonly Ev s_a = new("Ev A", "ev-a.example.test"), s_b = new("Ev B", "ev-b.example.test"), s_c = new("Ev C", "ev-c.example.test");

    protected override void ExtraSteps(AutomationElement main)
    {
        // The walk starts minutes after the seed: move the runs so that the newest one is now, and TopUp keeps them coming.
        Look("seed", "moved: " + Sql("UPDATE collect.collection_log SET collection_time = collection_time + (date_trunc('minute', now() AT TIME ZONE 'UTC') - "
            + "(SELECT max(collection_time) FROM collect.collection_log WHERE server_name LIKE 'ev-_.example.test')) WHERE server_name LIKE 'ev-_.example.test'"));
        Look("seed", "bounds: " + Sql("SELECT server_name, collector_name, max(collection_time), max(collection_time) FILTER (WHERE error_message IS NOT NULL), string_agg(DISTINCT status, ',') "
            + "FROM collect.collection_log WHERE server_name LIKE 'ev-_.example.test' GROUP BY 1, 2 ORDER BY 1, 2"));
        Maximize(main);
        Safely("s1", () => SystemEvents("s1", main, s_a, "^Past hour", ["Corruption Events", "Memory Broker"]));
        Safely("s4", () => Locking("s4", main, s_a, ["Trends"]));
        Safely("s2", () => SystemEvents("s2", main, s_b, "^Past hour", ["Contention Events", "Severe Errors"]));
        Safely("s5", () => Locking("s5", main, s_b, ["Trends", "Deadlocks"]));
        Safely("s3", () => SystemEvents("s3", main, s_c, "^Past hour", ["CPU Tasks"]));
        Safely("s6", () => Locking("s6", main, s_c, ["Blocked Process Reports", "Long Queries"]));
        Safely("s8", () => Small(main));
        Safely("s7", () => { Maximize(main); SystemEvents("s7", main, s_a, "^Past day", ["Corruption Events"]); });
    }

    // ---- helpers ----

    private static void Look(string scene, string text)
    {
        var line = $"LOOK {scene}: [{s_clock.Elapsed.TotalSeconds:F1}s] {text.ReplaceLineEndings(" / ")}";
        Console.WriteLine(line);
        File.AppendAllText(Path.Combine(Environment.GetEnvironmentVariable("UI_SMOKE_OUT") ?? ".", "look.txt"), line + Environment.NewLine);
    }

    private static AutomationElement? Try(AutomationElement root, string id)
    {
        try { return root.FindFirstDescendant(cf => cf.ByAutomationId(id)); }
        catch (Exception) { return null; }
    }

    private static string TextOf(AutomationElement root, string id)
    {
        try { return Try(root, id) is { } e ? "'" + e.Name + "'" : "(absent)"; }
        catch (Exception) { return "(gone)"; }
    }

    private static string RowText(AutomationElement row) =>
        string.Join(" ; ", row.FindAllDescendants(cf => cf.ByControlType(ControlType.Text)).Select(t => t.Name));

    /// <summary>Every text that stands on the page of the selected tab, without the ones in grid rows.</summary>
    private static void LookPage(string scene, AutomationElement main, string header)
    {
        var tab = main.FindAllDescendants(cf => cf.ByControlType(ControlType.TabItem).And(cf.ByName(header))).LastOrDefault(t => !t.IsOffscreen);
        if (tab is null) { Look(scene, "no page " + header); return; }
        var inRows = tab.FindAllDescendants(cf => cf.ByControlType(ControlType.DataItem))
            .SelectMany(r => r.FindAllDescendants(cf => cf.ByControlType(ControlType.Text))).Select(t => t.Name).ToHashSet();
        var texts = tab.FindAllDescendants(cf => cf.ByControlType(ControlType.Text)).Select(t => t.Name)
            .Where(n => n.Length > 3 && !inRows.Contains(n)).Distinct().Take(45);
        Look(scene, "page texts: " + string.Join(" | ", texts));
    }

    /// <summary>Prints the state each time it changes, for the time given.</summary>
    private static void Watch(string scene, int ms, Func<string> state)
    {
        var until = Stopwatch.StartNew();
        string? last = null;
        while (until.ElapsedMilliseconds < ms)
        {
            string now;
            try { now = state(); } catch (Exception ex) { now = "read failed: " + ex.GetType().Name; }
            if (now != last) Look(scene, "+" + until.ElapsedMilliseconds + "ms " + now);
            last = now;
            Thread.Sleep(150);
        }
    }

    /// <summary>Locks tables from a second session and returns once the lock is held.</summary>
    private static Process Hold(string tables, int seconds)
    {
        var bin = Path.Combine(Environment.GetEnvironmentVariable("GITHUB_WORKSPACE") ?? ".", "Darling", "artifacts", "pg-runtime", "pgsql", "bin", "psql.exe");
        var psi = new ProcessStartInfo(bin) { UseShellExecute = false, RedirectStandardError = true, CreateNoWindow = true };
        foreach (var a in new[] { "-h", "127.0.0.1", "-p", "5541", "-U", "darling", "-d", "darling", "-q", "-o", "NUL", "-v", "ON_ERROR_STOP=1",
            "-c", "BEGIN", "-c", "LOCK TABLE " + tables + " IN ACCESS EXCLUSIVE MODE", "-c", "DO $$ BEGIN RAISE NOTICE 'held'; END $$",
            "-c", "SELECT pg_sleep(" + seconds + ")", "-c", "COMMIT" })
        {
            psi.ArgumentList.Add(a);
        }
        var p = Process.Start(psi)!;
        string? line;
        while ((line = p.StandardError.ReadLine()) is not null)
        {
            if (line.Contains("held", StringComparison.Ordinal))
            {
                Look("hold", tables + " for " + seconds + " s");
                return p;
            }
            Look("hold", "psql: " + line);
        }
        throw new InvalidOperationException("the lock on " + tables + " was not taken");
    }

    private static void Waiters(string scene)
    {
        var bin = Path.Combine(Environment.GetEnvironmentVariable("GITHUB_WORKSPACE") ?? ".", "Darling", "artifacts", "pg-runtime", "pgsql", "bin", "psql.exe");
        var psi = new ProcessStartInfo(bin) { UseShellExecute = false, RedirectStandardOutput = true, CreateNoWindow = true };
        foreach (var a in new[] { "-h", "127.0.0.1", "-p", "5541", "-U", "darling", "-d", "darling", "-A", "-t", "-c",
            "SELECT relation::regclass || ' ' || mode || ' ' || granted FROM pg_locks WHERE relation IS NOT NULL AND (NOT granted OR mode = 'AccessExclusiveLock') LIMIT 12" })
        {
            psi.ArgumentList.Add(a);
        }
        using var p = Process.Start(psi)!;
        Look(scene, "locks: " + p.StandardOutput.ReadToEnd().Trim());
    }

    private void Windows(string scene) =>
        Look(scene, "app windows: " + string.Join(" | ", App.GetAllTopLevelWindows(Automation).Select(w => "'" + w.Title + "'")
            .Concat(App.GetMainWindow(Automation)?.ModalWindows.Select(w => "modal '" + w.Title + "' " + string.Join(" ; ",
                w.FindAllDescendants(cf => cf.ByControlType(ControlType.Text)).Select(t => t.Name).Take(8))) ?? [])));

    /// <summary>The control with this id, opening the toolbar overflow when it is not in view.</summary>
    private AutomationElement InToolbar(AutomationElement main, string id)
    {
        var found = Try(main, id);
        if (found is not null && found.BoundingRectangle.Width > 0) return found;
        foreach (var t in OverflowToggles(main))
        {
            t.Patterns.Toggle.Pattern.Toggle();
            Thread.Sleep(700);
            found = Try(main, id) ?? Try(Automation.GetDesktop(), id);
            if (found is not null && found.BoundingRectangle.Width > 0) return found;
            t.Patterns.Toggle.Pattern.Toggle();
        }
        return Find(main, id);
    }

    private void CloseOverflow(AutomationElement main)
    {
        foreach (var t in OverflowToggles(main).Where(t => t.Patterns.Toggle.Pattern.ToggleState.Value == ToggleState.On))
        {
            t.Patterns.Toggle.Pattern.Toggle();
        }
    }

    private void PickCombo(string scene, AutomationElement combo, string text)
    {
        combo.Patterns.ExpandCollapse.Pattern.Expand();
        Thread.Sleep(700);
        var items = combo.FindAllDescendants(cf => cf.ByControlType(ControlType.ListItem));
        var item = items.FirstOrDefault(i => i.Name == text || i.FindAllDescendants().Any(d => d.Name == text))
            ?? items.FirstOrDefault(i => i.Name.Contains(text, StringComparison.OrdinalIgnoreCase));
        if (item is null) Look(scene, "combo items: " + string.Join(" | ", items.Select(i => i.Name)));
        item?.Patterns.SelectionItem.Pattern.Select();
        combo.Patterns.ExpandCollapse.Pattern.Collapse();
        if (item is null) throw new InvalidOperationException("no combo item " + text);
        Thread.Sleep(400);
    }

    private void PickPreset(string scene, AutomationElement pickerButton, string pattern)
    {
        pickerButton.AsButton().Invoke();
        Thread.Sleep(900);
        var presets = Automation.GetDesktop().FindAllDescendants(cf => cf.ByControlType(ControlType.Button))
            .Where(b => b.Name.StartsWith("Past ", StringComparison.Ordinal)).ToArray();
        var hit = presets.FirstOrDefault(b => Regex.IsMatch(b.Name, pattern));
        Look(scene, "presets: " + string.Join(", ", presets.Select(p => p.Name)) + " -> " + (hit?.Name ?? "none for " + pattern));
        (hit ?? throw new InvalidOperationException("no preset " + pattern)).AsButton().Invoke();
        Thread.Sleep(500);
    }

    private void ServerRange(string scene, AutomationElement main, string pattern)
    {
        PickPreset(scene, FindRangePicker(main) ?? OpenOverflowForRangePicker(main), pattern);
        CloseOverflow(main);
    }

    private void ServerTab(AutomationElement main, string header)
    {
        SelectTabInWindow(main, ServerName);
        Thread.Sleep(500);
        SelectTab(main, "Queries");
        SelectTab(main, header);
    }

    private static Point Mid(AutomationElement e) => new(e.BoundingRectangle.Left + Math.Min(e.BoundingRectangle.Width / 2, 60), e.BoundingRectangle.Top + (e.BoundingRectangle.Height / 2));


    private static string OutDir => Environment.GetEnvironmentVariable("UI_SMOKE_OUT") ?? ".";

    /// <summary>Runs one statement on the CI machine's own store and returns its output.</summary>
    private static string Sql(string sql)
    {
        var bin = Path.Combine(Environment.GetEnvironmentVariable("GITHUB_WORKSPACE") ?? ".", "Darling", "artifacts", "pg-runtime", "pgsql", "bin", "psql.exe");
        var psi = new ProcessStartInfo(bin) { UseShellExecute = false, RedirectStandardOutput = true, RedirectStandardError = true, CreateNoWindow = true };
        foreach (var a in new[] { "-h", "127.0.0.1", "-p", "5541", "-U", "darling", "-d", "darling", "-A", "-t", "-q", "-c", sql }) psi.ArgumentList.Add(a);
        using var p = Process.Start(psi)!;
        var err = p.StandardError.ReadToEndAsync();
        var text = p.StandardOutput.ReadToEnd().Trim();
        p.WaitForExit();
        return (text + (err.Result.Length > 0 ? " ERR " + err.Result.Trim() : "")).ReplaceLineEndings(" / ");
    }

    private static void Crop(string name, Rectangle box)
    {
        try { using var c = FlaUI.Core.Capturing.Capture.Rectangle(box); c.ToFile(Path.Combine(OutDir, name + ".png")); }
        catch (Exception ex) { Look("crop", name + " failed: " + ex.Message); }
    }

    private static void Maximize(AutomationElement w)
    {
        for (var i = 0; i < 4 && w.Patterns.Window.Pattern.WindowVisualState.Value != WindowVisualState.Maximized; i++)
        {
            w.Patterns.Window.Pattern.SetWindowVisualState(WindowVisualState.Maximized);
            Thread.Sleep(1500);
        }
        Look("window", w.Patterns.Window.Pattern.WindowVisualState.Value + " " + w.BoundingRectangle);
    }

    /// <summary>Ticks one database in the server tab's filter, or clears it. A click on the selected tab closes the popup.</summary>
    private void FilterDb(AutomationElement main, string? db, string clickTab)
    {
        AutomationElement? list = null;
        for (var i = 0; i < 4 && list is null; i++)
        {
            InToolbar(main, "DatabaseFilterButton").AsButton().Invoke();
            Thread.Sleep(1500);
            list = Try(main, "DatabaseFilterList") ?? Try(Automation.GetDesktop(), "DatabaseFilterList");
        }
        if (list is null) throw new InvalidOperationException("the database list did not open");
        var popup = list.Parent;
        popup.FindAllDescendants(cf => cf.ByControlType(ControlType.Button).And(cf.ByName("Clear All"))).First().AsButton().Invoke();
        Thread.Sleep(500);
        if (db is not null)
        {
            var item = list.FindAllDescendants(cf => cf.ByControlType(ControlType.ListItem)).FirstOrDefault(i => i.FindAllDescendants().Any(d => d.Name == db))
                ?? throw new InvalidOperationException("no database " + db + " in: " + string.Join(", ", list.FindAllDescendants(cf => cf.ByControlType(ControlType.Text)).Select(t => t.Name)));
            item.FindAllDescendants(cf => cf.ByControlType(ControlType.CheckBox)).First().Patterns.Toggle.Pattern.Toggle();
            Thread.Sleep(400);
        }
        var tab = main.FindAllDescendants(cf => cf.ByControlType(ControlType.TabItem).And(cf.ByName(clickTab))).Last(t => !t.IsOffscreen);
        Mouse.Click(new Point(tab.BoundingRectangle.Left + 20, tab.BoundingRectangle.Top + 10));
        Thread.Sleep(900);
        if (Try(Automation.GetDesktop(), "DatabaseFilterList") is not null) InToolbar(main, "DatabaseFilterButton").AsButton().Invoke();
        CloseOverflow(main);
        Look("filter", (db ?? "none") + " -> button " + (Try(main, "DatabaseFilterButton")?.Name ?? "(not in view)"));
        Thread.Sleep(3500);
    }

    private void Theme(AutomationElement main, string theme)
    {
        InToolbar(main, "SettingsSidebarButton").AsButton().Invoke();
        Thread.Sleep(3000);
        var w = WaitFor(() => App.GetMainWindow(Automation)?.ModalWindows.FirstOrDefault() ?? App.GetAllTopLevelWindows(Automation).FirstOrDefault(x => x.Title.Contains("Settings", StringComparison.Ordinal)), "the Settings window");
        var combo = Try(w, "ColorThemeCombo");
        foreach (var t in w.FindAllDescendants(cf => cf.ByControlType(ControlType.TabItem)))
        {
            if (combo is not null) break;
            t.AsTabItem().Select();
            Thread.Sleep(500);
            combo = Try(w, "ColorThemeCombo");
        }
        PickCombo("theme", combo ?? throw new InvalidOperationException("no theme combo in " + w.Title), theme);
        var buttons = w.FindAllDescendants(cf => cf.ByControlType(ControlType.Button));
        (buttons.FirstOrDefault(b => b.Name is "Save" or "OK") ?? buttons.First(b => b.Name.StartsWith("Save", StringComparison.Ordinal))).AsButton().Invoke();
        Thread.Sleep(3000);
        Windows("theme");
        for (var i = 0; i < 3 && App.GetMainWindow(Automation)?.ModalWindows.FirstOrDefault() is { } m; i++)
        {
            m.Focus();
            Keyboard.Type(FlaUI.Core.WindowsAPI.VirtualKeyShort.ESCAPE);
            Thread.Sleep(1000);
        }
    }

    // ---- scenes ----

    private static void TopUp() => Look("topup", Sql("INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected) "
        + "SELECT (SELECT max(log_id) FROM collect.collection_log) + row_number() OVER (), l.server_id, l.server_name, l.collector_name, x.at, 20, 'SUCCESS', 0 "
        + "FROM (SELECT server_id, server_name, collector_name, max(collection_time) AS last, CASE WHEN collector_name = 'blocked_process_report' THEN interval '1 minute' ELSE interval '5 minutes' END AS every "
        + "FROM collect.collection_log WHERE server_name LIKE 'ev-_.example.test' GROUP BY 1, 2, 3) l "
        + "CROSS JOIN LATERAL generate_series(l.last + l.every, now() AT TIME ZONE 'UTC', l.every) x(at)") + " now " + Sql("SELECT now() AT TIME ZONE 'UTC'"));

    private void OpenEv(string scene, AutomationElement main, Ev server, string range, string page)
    {
        TopUp();
        OpenServer(main, server.Name);
        Thread.Sleep(2000);
        ServerRange(scene, main, range);
        PageTab(main, page).AsTabItem().Select();
        Thread.Sleep(1500);
    }

    /// <summary>A page tab of the open server tab, found within 10 seconds.</summary>
    private static AutomationElement PageTab(AutomationElement main, string header) =>
        Retry.WhileNull(() => main.FindAllDescendants(cf => cf.ByControlType(ControlType.TabItem).And(cf.ByName(header))).LastOrDefault(t => t.BoundingRectangle.Width > 0),
            TimeSpan.FromSeconds(10), TimeSpan.FromMilliseconds(400), ignoreException: true).Result ?? throw new InvalidOperationException("no page tab " + header);

    private static AutomationElement[] SubTabs(AutomationElement page) =>
        page.FindFirstDescendant(cf => cf.ByControlType(ControlType.Tab))?.FindAllChildren(cf => cf.ByControlType(ControlType.TabItem)) ?? [];

    /// <summary>Every text in view on one sub-tab, with its count, its tooltip text when that differs, and the grids' row counts.</summary>
    private static string PanelText(AutomationElement panel)
    {
        var skip = panel.FindAllDescendants(cf => cf.ByControlType(ControlType.Header).Or(cf.ByControlType(ControlType.DataItem)))
            .SelectMany(h => h.FindAllDescendants(cf => cf.ByControlType(ControlType.Text))).Select(t => t.Name).ToHashSet();
        var texts = panel.FindAllDescendants(cf => cf.ByControlType(ControlType.Text)).Where(t => !t.IsOffscreen && t.Name.Length > 3 && !skip.Contains(t.Name))
            .Select(t => { var help = t.Properties.HelpText.ValueOrDefault ?? ""; return t.Name + (help.Length > 0 && help != t.Name ? " {tip: " + help + "}" : ""); })
            .GroupBy(t => t).Select(g => g.Key + (g.Count() > 1 ? " (x" + g.Count() + ")" : ""));
        var grids = panel.FindAllDescendants(cf => cf.ByControlType(ControlType.DataGrid)).Select(g => g.AutomationId + "=" + (g.Patterns.Grid.PatternOrDefault?.RowCount.ValueOrDefault ?? -1));
        return "grids [" + string.Join(" ", grids) + "] texts: " + string.Join(" | ", texts);
    }

    /// <summary>The text once it has not changed for 3 seconds, or after 40 seconds.</summary>
    private static (string Text, string Seen) Settled(Func<string> read)
    {
        var all = Stopwatch.StartNew();
        var still = Stopwatch.StartNew();
        string last = "";
        var changes = 0;
        while (all.Elapsed.TotalSeconds < 40)
        {
            string now;
            try { now = read(); } catch (Exception ex) { now = "read failed: " + ex.GetType().Name; }
            if (now != last) { last = now; changes++; still.Restart(); }
            else if (still.Elapsed.TotalSeconds >= 3) return (last, $"{changes} states, {all.Elapsed.TotalSeconds:F0} s");
            Thread.Sleep(300);
        }
        return (last, "NOT SETTLED in 40 s, " + changes + " states");
    }

    private static void Refresh(AutomationElement main)
    {
        (Try(main, "RefreshDataButton") ?? throw new InvalidOperationException("no Refresh button")).AsButton().Invoke();
        Thread.Sleep(1200);
    }

    /// <summary>Prints one panel, presses Refresh, prints it again when it differs.</summary>
    private void LookPanel(string scene, AutomationElement main, string name, Func<AutomationElement> panel, bool picture)
    {
        var (first, seen) = Settled(() => PanelText(panel()));
        Look(scene, name + " (" + seen + ") " + first);
        if (picture) Shot("L" + scene[1..].PadLeft(2, '0') + "-" + name.Replace(' ', '-'));
        Refresh(main);
        var (second, seenAgain) = Settled(() => PanelText(panel()));
        Look(scene, name + " after Refresh (" + seenAgain + ") " + (second == first ? "SAME" : "DIFFERENT " + second));
    }

    private void SystemEvents(string scene, AutomationElement main, Ev server, string range, string[] pictures)
    {
        OpenEv(scene, main, server, range, "System Events");
        var names = SubTabs(PageTab(main, "System Events")).Select(t => t.Name).ToArray();
        Look(scene, server.Name + " sub-tabs: " + string.Join(" | ", names));
        foreach (var name in names)
        {
            AutomationElement Sub() => SubTabs(PageTab(main, "System Events")).First(t => t.Name == name);
            try
            {
                Sub().AsTabItem().Select();
                Thread.Sleep(500);
                LookPanel(scene, main, name, Sub, pictures.Contains(name));
            }
            catch (Exception ex) { Look(scene, name + " FAILED " + ex.Message); }
        }
    }

    private void Locking(string scene, AutomationElement main, Ev server, string[] pictures)
    {
        OpenEv(scene, main, server, "^Past hour", "Blocking");
        foreach (var name in new[] { "Trends", "Blocked Process Reports", "Deadlocks" })
        {
            AutomationElement Sub() => SubTabs(PageTab(main, "Blocking")).First(t => t.Name == name);
            try
            {
                Sub().AsTabItem().Select();
                Thread.Sleep(500);
                LookPanel(scene, main, name, Sub, pictures.Contains(name));
            }
            catch (Exception ex) { Look(scene, name + " FAILED " + ex.Message); }
        }
        // The long queries tab stands on its own page or under one of these.
        foreach (var page in new[] { "", "Queries", "Collection Health" })
        {
            if (page.Length > 0) { PageTab(main, page).AsTabItem().Select(); Thread.Sleep(1000); }
            if (main.FindFirstDescendant(cf => cf.ByControlType(ControlType.TabItem).And(cf.ByName("Long Queries"))) is null) continue;
            PageTab(main, "Long Queries").AsTabItem().Select();
            Thread.Sleep(500);
            LookPanel(scene, main, "Long Queries", () => PageTab(main, "Long Queries"), pictures.Contains("Long Queries"));
            return;
        }
        Look(scene, "Long Queries tab not found");
    }

    private void Small(AutomationElement main)
    {
        main.Patterns.Window.Pattern.SetWindowVisualState(WindowVisualState.Normal);
        Thread.Sleep(1000);
        main.Patterns.Transform.Pattern.Move(0, 0);
        main.Patterns.Transform.Pattern.Resize(1280, 800);
        Thread.Sleep(1500);
        Look("s8", "window " + main.BoundingRectangle);
        OpenEv("s8", main, s_b, "^Past hour", "System Events");
        foreach (var name in SubTabs(PageTab(main, "System Events")).Select(t => t.Name).Where(n => n is "Corruption Events" or "Scheduler Issues" || n.EndsWith("Entries", StringComparison.Ordinal)).ToArray())
        {
            AutomationElement Sub() => SubTabs(PageTab(main, "System Events")).First(t => t.Name == name);
            Sub().AsTabItem().Select();
            Thread.Sleep(500);
            Look("s8", name + " " + Settled(() => PanelText(Sub())).Text);
            foreach (var t in Sub().FindAllDescendants(cf => cf.ByControlType(ControlType.Text)).Where(t => !t.IsOffscreen && t.Name.Length > 40))
            {
                Look("s8", name + " box " + t.BoundingRectangle + " length " + t.Name.Length + " in window " + main.BoundingRectangle);
            }
            if (name == "Scheduler Issues") Crop("crop-s8-scheduler", main.BoundingRectangle);
            else Shot("L08-" + name.Replace(' ', '-'));
        }
    }
}
