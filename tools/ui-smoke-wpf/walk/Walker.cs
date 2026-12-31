using System.Diagnostics;
using System.Drawing;
using System.Text.Json;
using System.Text.RegularExpressions;
using FlaUI.Core;
using FlaUI.Core.AutomationElements;
using FlaUI.Core.Definitions;
using FlaUI.Core.Input;
using FlaUI.Core.WindowsAPI;
using FlaUI.UIA3;

namespace UiWalk;

/// <summary>
/// The walk (#10490). Drives a running viewer or Lite through UI Automation and looks at it.
///
/// <para><b>What it may do to the app.</b> It selects tab items and list rows, scrolls, presses Enter once on a selected server
/// row to open it (the keyboard path of a double-click, and only after it has checked that the server list holds the focus),
/// presses Escape once on a window it did not expect when that window is the foreground window, and invokes the controls in <see cref="AllowedInvokeIds"/>. It also moves
/// the pointer once per window size to the main window's title bar (<see cref="ParkPointer"/>, a move and never a click), so no
/// chart shows a hover. There is no other call that clicks, types or toggles anything, and <see cref="InvokeAllowed"/> is the
/// only place an Invoke pattern is called. The viewer has controls that act on monitored servers, so that list is the whole safety rule: add to it only a
/// control that moves around the window.</para>
/// </summary>
internal sealed class Walker : IDisposable
{
    /// <summary>The AutomationIds the walk may invoke: navigation controls only.</summary>
    internal static readonly IReadOnlySet<string> AllowedInvokeIds = new HashSet<string>(StringComparer.Ordinal) { "SidebarToggleButton" };

    /// <summary>The server name of the coverage entry for a size where no server row was found.</summary>
    internal const string NoServer = "no-server";

    private const string ServerPickerId = "ServerPicker";

    /// <summary>The viewer's sidebar label, "Servers: N" or "Servers: N of M" while a search narrows the list (#10507). Lite has none.</summary>
    private const string ServerCountLabelId = "ServerCountText";
    private const int MaxScrollFrames = 25;
    private const int MaxScrollersPerTab = 6;
    private const double ScrollStepOfViewport = 0.9;

    private static readonly Regex s_groupCount = new(@"^\(\d+\)$", RegexOptions.Compiled);
    private static readonly HashSet<string> s_scrollerTypes = new() { "Pane", "DataGrid", "List", "Table", "Tree", "Custom", "Document", "Group" };

    private readonly Options _o;
    private readonly RunLog _log;
    private readonly Stopwatch _clock = Stopwatch.StartNew();
    private readonly HashSet<string> _seenStrayWindows = new();
    private readonly HashSet<string> _pickerNames = new(StringComparer.Ordinal);
    private readonly UIA3Automation _automation = new();
    private Application? _app;
    private bool _launched;
    private Window _main = null!;
    private bool _sidebarToggled;
    private SizeResult _size = null!;
    private string _server = "";
    private int _tabCounter;
    // True while the walk visits the main window's own tabs as well as the server's tab: once per size, with the first server (#10490).
    private bool _walkMainTabs = true;
    // The server list is beside every tab, so its scrolled frames are saved with the first tab of a size only (#14197).
    private bool _pickerFramed;
    // Folder names for the servers of this run: two names that differ only in punctuation share a slug, so the second gets a suffix (#10490).
    private readonly Dictionary<string, string> _serverDirs = new(StringComparer.Ordinal);
    private readonly HashSet<string> _usedServerDirs = new(StringComparer.OrdinalIgnoreCase);

    public Walker(Options o, RunLog log)
    {
        _o = o;
        _log = log;
    }

    public bool Expired => _o.MaxMinutes > 0 && _clock.Elapsed.TotalMinutes >= _o.MaxMinutes;

    public void Dispose()
    {
        try
        {
            if (_launched && _app is not null)
            {
                _app.Close();
                if (!_app.HasExited) _app.Kill();
            }
        }
        catch (Exception ex)
        {
            Console.WriteLine("closing the app: " + ex.Message);
        }

        _automation.Dispose();
    }

    // ---- start ---------------------------------------------------------------------------------------------------------

    public void Start()
    {
        if (_o.AttachPid is { } pid)
        {
            _app = Application.Attach(pid);
            Console.WriteLine("attached to pid " + pid);
        }
        else
        {
            var psi = new ProcessStartInfo(_o.Exe!) { WorkingDirectory = Path.GetDirectoryName(_o.Exe!)!, UseShellExecute = false, Arguments = _o.ExeArgs };
            _app = Application.Launch(psi);
            _launched = true;
            Console.WriteLine("started " + _o.Exe);
        }

        _main = Wait(() => _app.GetMainWindow(_automation), TimeSpan.FromSeconds(90), "the app's main window")
            ?? throw new InvalidOperationException("the app showed no main window within 90 seconds");
        Thread.Sleep(_o.SettleMs * 2);
    }

    // ---- the walk ------------------------------------------------------------------------------------------------------

    public void Run()
    {
        foreach (var size in _o.Sizes)
        {
            if (Expired) { Stopped(); return; }
            _size = ApplySize(size);
            _pickerFramed = false;
            _log.Sizes.Add(_size);
            Console.WriteLine("size " + size.Label + ": window " + _size.Window.Width + "x" + _size.Window.Height + (_size.Note.Length > 0 ? " (" + _size.Note + ")" : ""));
            EnsureSidebar();

            var servers = ChooseServers();
            var mainTabsWalkedWith = "";
            if (servers.Count == 0)
            {
                _log.Notes.Add("size " + size.Label + ": no server rows found in the server list, so the walk covers the window as it stands");
                _server = NoServer;
                _log.Plan.Start(size.Label, _server);
                _log.Coverage.Add(new CoverageEntry(_server, size.Label, "not applicable", "walked here"));
                WalkTabs(true);
                continue;
            }

            foreach (var name in servers)
            {
                if (Expired) { Stopped(); return; }
                _server = name;
                var tabWasOpen = HasOwnTab();
                if (!OpenServer(name))
                {
                    _log.Notes.Add("size " + size.Label + ": could not open server '" + name + "' (not selectable, or the list did not hold the focus), skipped");
                    // Listed in the coverage table with no entry for this size, so the report warns that it was not walked.
                    _log.Coverage.Add(new CoverageEntry(name, "none", "not applicable", "not applicable"));
                    continue;
                }

                _log.Plan.Start(size.Label, name);
                _log.Plan.See(name, name);
                var serverTab = tabWasOpen ? "already open" : WaitForServerTab();
                // The main window's tabs are the same fleet-level pages whichever server is open, so the first server of a size walks them
                // and each later server walks only its own tab.
                var walkMain = mainTabsWalkedWith.Length == 0;
                _log.Coverage.Add(new CoverageEntry(name, size.Label, serverTab, walkMain ? "walked here" : "walked with " + mainTabsWalkedWith));
                WalkTabs(walkMain);
                if (walkMain) mainTabsWalkedWith = name;
            }
        }

        // The time can run out inside the last server of the last size: the tab walk and the scroll loop return early and the checks
        // at the top of the loops never see it, so the report would read as complete without this.
        if (Expired && _log.Plan.Missed().Count > 0) Stopped();
    }

    private void Stopped()
    {
        _log.Partial = true;
        _log.Notes.Add("stopped at --max-minutes " + _o.MaxMinutes + ": the walk is partial");
    }

    // ---- window size ---------------------------------------------------------------------------------------------------

    private SizeResult ApplySize(SizeRequest req)
    {
        var screen = Native.Screen();
        var work = Native.WorkArea();
        var window = _main.Patterns.Window.PatternOrDefault;
        var note = "";
        try
        {
            if (req.Maximized)
            {
                window?.SetWindowVisualState(WindowVisualState.Maximized);
            }
            else
            {
                window?.SetWindowVisualState(WindowVisualState.Normal);
                var w = Math.Min(req.Width, work.Width);
                var h = Math.Min(req.Height, work.Height);
                if (w < req.Width || h < req.Height)
                    note = "the screen's work area is " + work.Width + "x" + work.Height + ", so " + w + "x" + h + " was used instead of " + req.Label;
                var transform = _main.Patterns.Transform.PatternOrDefault;
                transform?.Move(work.X, work.Y);
                transform?.Resize(w, h);
            }
        }
        catch (Exception ex)
        {
            note = (note.Length > 0 ? note + "; " : "") + "resizing failed: " + ex.Message;
        }

        Thread.Sleep(_o.SettleMs * 2);
        var actual = Elements.Rect(_main);
        ParkPointer(actual);
        if (!req.Maximized && note.Length == 0 && (Math.Abs(actual.Width - req.Width) > 16 || Math.Abs(actual.Height - req.Height) > 16))
            note = "the window is " + actual.Width + "x" + actual.Height + " (a minimum size or the frame differs from " + req.Label + ")";
        return new SizeResult(req.Label, new Size(screen.Width, screen.Height), actual, note);
    }

    /// <summary>Moves the pointer once to the main window's title bar, 40% across and away from its buttons. The pointer starts at the
    /// screen's centre, which is over a chart, and a chart under it shows its hover tooltip and crosshair in every frame (#10490).
    /// This is a move only: the pointer never presses a button, and nothing else in the walk moves it.</summary>
    private static void ParkPointer(Rectangle window)
    {
        try
        {
            Mouse.Position = new Point(window.Left + window.Width * 40 / 100, window.Top + 12);
        }
        catch (Exception ex)
        {
            Console.WriteLine("moving the pointer to the title bar: " + ex.Message);
        }
    }

    // ---- the sidebar and the server list -------------------------------------------------------------------------------

    private AutomationElement? Picker() => _main.FindFirstDescendant(cf => cf.ByAutomationId(ServerPickerId));

    /// <summary>On a narrow window both apps show the sidebar as a rail, and the viewer's rail takes the server list out of the
    /// automation tree. A person opens the pane with the rail's toggle, so the walk does the same, once.</summary>
    private void EnsureSidebar()
    {
        if (Wait(Picker, TimeSpan.FromSeconds(5), "the server list") is not null) return;
        if (_sidebarToggled) return;
        var toggle = _main.FindFirstDescendant(cf => cf.ByAutomationId("SidebarToggleButton"));
        if (toggle is null) return;
        InvokeAllowed(toggle);
        _sidebarToggled = true;
        Console.WriteLine("sidebar: a rail with no server list in the tree, pressed its toggle");
        Thread.Sleep(_o.SettleMs * 2);
    }

    /// <summary>The one place an Invoke pattern is called. A control whose AutomationId is not in <see cref="AllowedInvokeIds"/> is refused.</summary>
    private static void InvokeAllowed(AutomationElement el)
    {
        var id = el.Properties.AutomationId.ValueOrDefault ?? "";
        if (!AllowedInvokeIds.Contains(id)) throw new InvalidOperationException("refusing to invoke '" + id + "': it is not in the navigation allowlist");
        el.Patterns.Invoke.Pattern.Invoke();
    }

    private bool IsGroupHeader(AutomationElement row)
    {
        try
        {
            return row.FindAllDescendants(cf => cf.ByControlType(ControlType.Text)).Any(t => s_groupCount.IsMatch(t.Properties.Name.ValueOrDefault ?? ""));
        }
        catch (Exception)
        {
            return false;
        }
    }

    /// <summary>The servers to walk. A group header row (its text carries a count in brackets) is a tag group, not a server, and is
    /// left out unless the person named it.</summary>
    private List<string> ChooseServers()
    {
        var rows = new List<(string Name, bool Header)>();
        if (Picker() is { } picker)
        {
            // The picker virtualizes, so UI Automation shows only the rows it has realized (#10507): the first read is the top of the
            // list, then the picker is scrolled a page at a time and read at each stop, and finally put back at the top.
            var headers = new Dictionary<string, bool>(StringComparer.Ordinal);
            var firstPass = -1;
            // Why the read ended before the end of the list. A list that does not scroll is a reason only when the sidebar's count says
            // there are more rows than were read, since a short list that fits needs no scroll.
            var stops = new List<(string Reason, bool OnlyIfShort)>();
            try
            {
                ScrollPickerToTop(picker);
                var names = PickerRows.Collect(() =>
                {
                    var visible = ReadPickerRows(picker, headers);
                    if (firstPass < 0) firstPass = visible.Where(n => !headers[n]).Distinct().Count();
                    return visible;
                }, () => PickerPageDown(picker, (reason, onlyIfShort) => stops.Add((reason, onlyIfShort))),
                stopped: reason => stops.Add((reason, false)));
                rows.AddRange(names.Select(n => (n, headers[n])));
            }
            catch (Exception ex)
            {
                _log.Notes.Add("size " + _size.Label + ": reading the server list stopped (" + ex.Message.ReplaceLineEndings(" ") + ")");
            }

            ScrollPickerToTop(picker);
            var read = rows.Count(r => !r.Header);
            var shown = RecordPickerCount(Math.Max(firstPass, 0), read);
            foreach (var (reason, onlyIfShort) in stops)
            {
                if (onlyIfShort && !(shown is { } n && read < n)) continue;
                _log.Notes.Add("size " + _size.Label + ": the server list read is partial, " + reason + ", " + read + " rows read"
                    + (shown is { } total ? " of " + total + " the sidebar states" : ""));
            }
        }

        foreach (var r in rows.Where(r => !r.Header)) _pickerNames.Add(r.Name);
        var chosen = new List<string>();
        if (_o.Servers.Count > 0)
        {
            foreach (var want in _o.Servers)
            {
                var hit = rows.FirstOrDefault(r => r.Name.Equals(want, StringComparison.OrdinalIgnoreCase));
                if (hit.Name is null) hit = rows.FirstOrDefault(r => r.Name.Contains(want, StringComparison.OrdinalIgnoreCase));
                if (hit.Name is null)
                {
                    _log.Notes.Add("server '" + want + "' is not in the server list");
                    if (!_log.MissingServers.Contains(want)) _log.MissingServers.Add(want);
                }
                else if (!chosen.Contains(hit.Name)) chosen.Add(hit.Name);
            }
        }
        else
        {
            chosen.AddRange(rows.Where(r => !r.Header).Select(r => r.Name));
        }

        chosen = chosen.Take(_o.MaxServers).ToList();
        var absent = _o.Servers.Where(_log.MissingServers.Contains).ToList();
        _log.Plan.SetServers(_size.Label, chosen.Union(absent).ToList());
        return chosen;
    }

    /// <summary>The names of the rows realized now, and for each new name whether it is a group header.</summary>
    private List<string> ReadPickerRows(AutomationElement picker, Dictionary<string, bool> headers)
    {
        var names = new List<string>();
        foreach (var item in picker.FindAllDescendants(cf => cf.ByControlType(ControlType.ListItem)))
        {
            var name = item.Properties.Name.ValueOrDefault ?? "";
            if (name.Length == 0) continue;
            names.Add(name);
            if (!headers.ContainsKey(name)) headers[name] = IsGroupHeader(item);
        }

        return names;
    }

    private static AutomationElement? RealizedPickerRow(AutomationElement picker, string name) =>
        picker.FindAllDescendants(cf => cf.ByControlType(ControlType.ListItem)).FirstOrDefault(i => (i.Properties.Name.ValueOrDefault ?? "") == name);

    /// <summary>The row named <paramref name="name"/>: the realized one when there is one, else the one the picker shows after it scrolls
    /// from the top a page at a time until the row is realized. Null when the list ends first.</summary>
    private AutomationElement? FindPickerRow(AutomationElement picker, string name)
    {
        var row = RealizedPickerRow(picker, name);
        if (row is not null) return row;
        ScrollPickerToTop(picker);
        PickerRows.ScrollUntil(() => (row = RealizedPickerRow(picker, name)) is not null, () => PickerPageDown(picker));
        return row;
    }

    /// <summary>Moves the picker one page down and says whether its position moved. False when it does not scroll, when it is at the
    /// end, and when the walk's time has run out, which ends the loops that call it.</summary>
    private bool PickerPageDown(AutomationElement picker, Action<string, bool>? why = null)
    {
        if (Expired)
        {
            why?.Invoke("the walk's time ran out", false);
            return false;
        }

        var sp = picker.Patterns.Scroll.PatternOrDefault;
        if (sp is null || !sp.VerticallyScrollable.ValueOrDefault)
        {
            why?.Invoke("the list does not scroll", true);
            return false;
        }

        var before = sp.VerticalScrollPercent.ValueOrDefault;
        sp.Scroll(ScrollAmount.NoAmount, ScrollAmount.LargeIncrement);
        Thread.Sleep(_o.SettleMs);
        return sp.VerticalScrollPercent.ValueOrDefault > before + 0.01;
    }

    private void ScrollPickerToTop(AutomationElement picker)
    {
        try
        {
            var sp = picker.Patterns.Scroll.PatternOrDefault;
            if (sp is null || !sp.VerticallyScrollable.ValueOrDefault) return;
            sp.SetScroll(-1, 0);
            Thread.Sleep(_o.SettleMs);
        }
        catch (Exception ex)
        {
            _log.Notes.Add("size " + _size.Label + ": the server list did not scroll back to the top (" + ex.Message.ReplaceLineEndings(" ") + ")");
        }
    }

    /// <summary>Keeps the rows read on the first pass and after the full read, and the count the viewer's sidebar label states, so the
    /// report measures what one read of the picker missed (#10507). Lite has no such label.</summary>
    private int? RecordPickerCount(int firstPass, int afterFullRead)
    {
        string? labelText = null;
        try
        {
            labelText = _main.FindFirstDescendant(cf => cf.ByAutomationId(ServerCountLabelId))?.Properties.Name.ValueOrDefault;
        }
        catch (Exception ex)
        {
            // ChooseServers' caller does not catch, so a throw here would end the walk and every remaining size with it.
            _log.Notes.Add("size " + _size.Label + ": the sidebar's server count label could not be read (" + ex.Message.ReplaceLineEndings(" ") + ")");
        }

        var shown = PickerRows.ShownCount(labelText);
        _log.PickerCounts.Add(new PickerCount(_size.Label, firstPass, afterFullRead, shown, labelText ?? ""));
        return shown;
    }

    /// <summary>Selects the server's row, then presses Enter with the list focused, as the harness does. Enter goes out only when the
    /// element holding the keyboard focus is the server list or a row in it, so a stray focus cannot press a button.</summary>
    private bool OpenServer(string name)
    {
        for (var attempt = 0; attempt < 6; attempt++)
        {
            try
            {
                var picker = Picker();
                var item = picker is null ? null : FindPickerRow(picker, name);
                if (picker is not null && item is not null)
                {
                    // A row below the realized ones has no element until the list scrolls to it (#10507).
                    try { item.Patterns.ScrollItem.PatternOrDefault?.ScrollIntoView(); }
                    catch (Exception) { /* the row is realized and selectable without it */ }
                    var selection = item.Patterns.SelectionItem.Pattern;
                    selection.Select();
                    if (selection.IsSelected.ValueOrDefault)
                    {
                        picker.Focus();
                        if (FocusIsInPicker())
                        {
                            Keyboard.Type(VirtualKeyShort.RETURN);
                            Thread.Sleep(_o.SettleMs * 2);
                            CheckStrayWindows();
                            return true;
                        }
                    }
                }
            }
            catch (Exception ex)
            {
                Console.WriteLine("open server '" + name + "': " + ex.Message);
            }

            Thread.Sleep(500);
        }

        return false;
    }

    /// <summary>True when the focused element is the server list itself, or a row of it. A control inside a row, or any other
    /// control under the list, is not enough: Enter would go to it (#10490).</summary>
    private bool FocusIsInPicker()
    {
        try
        {
            var focused = _automation.FocusedElement();
            if (focused is null) return false;
            var type = focused.Properties.ControlType.ValueOrDefault;
            var cls = focused.Properties.ClassName.ValueOrDefault ?? "";
            if ((focused.Properties.AutomationId.ValueOrDefault ?? "") == ServerPickerId)
                return type == ControlType.List || cls is "ListBox" or "ListView" or "InvokableListBox";
            if (type != ControlType.ListItem && cls is not ("ListBoxItem" or "ListViewItem")) return false;
            for (var el = focused.Parent; el is not null; el = el.Parent)
                if ((el.Properties.AutomationId.ValueOrDefault ?? "") == ServerPickerId) return true;
        }
        catch (Exception)
        {
            // the focus moved while it was read: treat it as not in the list
        }

        return false;
    }

    /// <summary>Lite opens a server asynchronously: it checks the connection, builds the server's tab and adds it to the top strip some
    /// time after Enter. Walking the strip before that leaves the server's own tab (Blocking, CPU, Queries and the rest) out, which
    /// the first pass of the run that found this did (#10490). So the walk waits for the tab, up to a minute, and the report names
    /// the pair when it never appears. The viewer also adds a tab for the server to its top strip when the server opens, headed with the
    /// server's display name, so it gets the same wait. Without it ui-sql at the maximized size walked only the main window's tabs.</summary>
    private string WaitForServerTab()
    {
        var sw = Stopwatch.StartNew();
        do
        {
            if (HasOwnTab()) return "opened";
            CheckStrayWindows();
            Thread.Sleep(500);
        } while (sw.Elapsed < TimeSpan.FromSeconds(60) && !Expired);

        Console.WriteLine(Expired
            ? "stopped waiting for the tab of server '" + _server + "': the walk's time is up"
            : "waited 60s for the tab of server '" + _server + "' and it did not appear");
        return "never opened";
    }

    /// <summary>True when the server's own tab is in a top-level tab strip.</summary>
    private bool HasOwnTab()
    {
        var strips = SafeFind(() => _main.FindAllDescendants(cf => cf.ByControlType(ControlType.Tab))).Where(t => !HasTabAncestor(t));
        foreach (var strip in strips)
        {
            foreach (var item in SafeFind(() => strip.FindAllChildren(cf => cf.ByControlType(ControlType.TabItem))))
            {
                try
                {
                    if (IsOwnTab(item.Properties.Name.ValueOrDefault ?? "")) return true;
                }
                catch (Exception)
                {
                    // the tab went away while it was read: look again
                }
            }
        }

        return false;
    }

    /// <summary>The server tab's header is the server's display name in both apps. Lite adds " (RO)" after it for a read-only server,
    /// and the viewer adds nothing.</summary>
    private bool IsOwnTab(string tabName) => tabName == _server || tabName == _server + " (RO)";

    /// <summary>Another server's tab in Lite's top strip belongs to that server's own pass.</summary>
    private bool IsOtherServersTab(string tabName) =>
        !IsOwnTab(tabName) && (_pickerNames.Contains(tabName) || _pickerNames.Any(p => tabName == p + " (RO)"));

    // ---- tabs ----------------------------------------------------------------------------------------------------------

    private void WalkTabs(bool mainTabs)
    {
        _tabCounter = 0;
        _walkMainTabs = mainTabs;
        var strips = SafeFind(() => _main.FindAllDescendants(cf => cf.ByControlType(ControlType.Tab)))
            .Where(IsVisible).Where(t => !HasTabAncestor(t)).ToList();
        if (strips.Count == 0)
        {
            _log.Notes.Add(Where() + ": no tab strip in the window, so one frame of the window as it stands");
            _log.Plan.See("window", "window");
            if (CaptureTab(new List<string> { "window" })) _log.Plan.Reach("window");
            return;
        }

        // What the walk sees in the top strip when a server's walk starts, so a report shows a tab that was missing or late.
        var names = strips.Select(s => "[" + string.Join(", ", SafeFind(() => s.FindAllChildren(cf => cf.ByControlType(ControlType.TabItem)))
            .Select(t => SafeName(t))) + "]");
        _log.Notes.Add(Where() + ": top tab strip at the start of the walk " + string.Join(" ", names)
            + (mainTabs ? "" : ", only the server's own tab is walked, the main window's tabs were walked with the first server"));
        foreach (var strip in strips) VisitStrip(strip, new List<string>(), "");
    }

    private static string SafeName(AutomationElement el)
    {
        try { return el.Properties.Name.ValueOrDefault ?? ""; }
        catch (Exception) { return "?"; }
    }

    private void VisitStrip(AutomationElement strip, List<string> path, string pathKey)
    {
        // The item list is read again on every step and the next step takes the first tab not handled yet, by name, so a tab that is
        // added while the walk runs is visited too, wherever in the strip it lands (#10490), and exactly once (#10500: by index,
        // a tab added in the middle after the walk passed its position made the tab now at the current index run twice and the
        // new one never run). The key is the tab's automation id, else its name, because Collection Health renames its own header on
        // a refresh and a name key would count it as a new tab and capture it twice (#10500). The loop ends when every tab is handled,
        // and Expired bounds it if a tab without an automation id keeps changing its name.
        var handled = new Dictionary<string, int>(StringComparer.Ordinal);
        while (true)
        {
            AutomationElement item;
            string key;
            var i = -1;
            try
            {
                var items = strip.FindAllChildren(cf => cf.ByControlType(ControlType.TabItem));
                var keys = items.Select(StripKey).ToList();
                var planKeys = WalkPlan.Occurrences(keys);
                // Planned before the time check, so a walk that stops here still knows which tabs it leaves.
                for (var t = 0; t < items.Length; t++)
                {
                    var tabName = items[t].Properties.Name.ValueOrDefault ?? "";
                    if (IsWalked(tabName, path)) _log.Plan.See(PlanKey(pathKey, path, planKeys[t], tabName), string.Join(" > ", path.Append(tabName.Length > 0 ? tabName : keys[t])));
                }

                if (Expired) return;
                i = StripOrder.NextUnvisited(keys, handled);
                if (i < 0) return;
                handled[keys[i]] = handled.GetValueOrDefault(keys[i]) + 1;
                item = items[i];
                var itemName = item.Properties.Name.ValueOrDefault ?? "";
                if (!IsWalked(itemName, path)) continue;
                key = PlanKey(pathKey, path, planKeys[i], itemName);
                if (!item.Properties.IsEnabled.ValueOrDefault)
                {
                    _log.Notes.Add(Where() + ": tab '" + item.Properties.Name.ValueOrDefault + "' is disabled, skipped");
                    _log.Plan.Reach(key);
                    continue;
                }

                item.Patterns.SelectionItem.Pattern.Select();
            }
            catch (Exception ex)
            {
                _log.Notes.Add(Where() + ": the tab strip changed under the walk after " + string.Join(" > ", path) + " tab " + i + " (" + ex.Message.ReplaceLineEndings(" ") + ")");
                return;
            }

            var name = item.Properties.Name.ValueOrDefault;
            if (string.IsNullOrWhiteSpace(name)) name = item.Properties.AutomationId.ValueOrDefault;
            if (string.IsNullOrWhiteSpace(name)) name = "tab" + (i + 1);
            var here = new List<string>(path) { name };
            Thread.Sleep(_o.SettleMs);
            CheckStrayWindows();

            if (!Matches(here) || CaptureTab(here)) _log.Plan.Reach(key);

            foreach (var nested in NestedStrips(item)) VisitStrip(nested, here, key);
        }
    }

    /// <summary>Whether this server's pass walks a tab. In the top strip, another server's tab belongs to that server's own pass, and a
    /// later server of a size walks only its own tab because the first server walked the main window's tabs.</summary>
    private bool IsWalked(string tabName, List<string> path) =>
        path.Count > 0 || (!IsOtherServersTab(tabName) && (_walkMainTabs || IsOwnTab(tabName)));

    /// <summary>The tab's key in the plan. The server's own tab is planned under the server's name before it opens.</summary>
    private string PlanKey(string pathKey, List<string> path, string stripKey, string tabName) =>
        WalkPlan.Key(pathKey, path.Count == 0 && IsOwnTab(tabName) ? _server : stripKey);

    /// <summary>What names a tab in the walk's own count of visits: its automation id, else its name, else empty. The display name is
    /// not stable, because the Collection Health tab's header changes on a refresh and a tab keyed by its name would be visited again
    /// (#10500). Only the visit count uses this key. Frame folders, the path and the tab filters keep using the display name.</summary>
    private static string StripKey(AutomationElement tab) =>
        StripOrder.Key(tab.Properties.AutomationId.ValueOrDefault, tab.Properties.Name.ValueOrDefault);

    private bool Matches(List<string> path)
    {
        if (_o.TabFilters.Count == 0) return true;
        var joined = string.Join(" > ", path);
        return _o.TabFilters.Any(f => joined.Contains(f, StringComparison.OrdinalIgnoreCase));
    }

    /// <summary>The tab strips directly inside a selected tab item: the strips under it with no other strip between.</summary>
    private List<AutomationElement> NestedStrips(AutomationElement item) =>
        SafeFind(() => item.FindAllDescendants(cf => cf.ByControlType(ControlType.Tab)))
            .Where(IsVisible).Where(t => NearestTabAncestorIsNot(t, item)).ToList();

    private static bool NearestTabAncestorIsNot(AutomationElement strip, AutomationElement item)
    {
        for (var p = SafeParent(strip); p is not null; p = SafeParent(p))
        {
            if (Elements.Same(p, item)) return true;
            if (Elements.IsTab(p)) return false;
        }

        return false;
    }

    private static bool HasTabAncestor(AutomationElement el)
    {
        for (var p = SafeParent(el); p is not null; p = SafeParent(p))
            if (Elements.IsTab(p)) return true;
        return false;
    }

    private static AutomationElement? SafeParent(AutomationElement el)
    {
        try { return el.Parent; }
        catch (Exception) { return null; }
    }

    private static bool IsVisible(AutomationElement el)
    {
        try { return !el.Properties.IsOffscreen.ValueOrDefault; }
        catch (Exception) { return false; }
    }

    private static T[] SafeFind<T>(Func<T[]> find)
    {
        try { return find(); }
        catch (Exception) { return Array.Empty<T>(); }
    }

    // ---- frames --------------------------------------------------------------------------------------------------------

    private string Where() => _server + " / " + _size.Label;

    /// <summary>Saves the tab's frames. False when a screenshot failed, a scroll broke off, or the walk's time ran
    /// out before the last scrolled frame.</summary>
    private bool CaptureTab(List<string> path)
    {
        var dir = Path.Combine(_o.Out, Slug(_size.Label), ServerDir(_server), (++_tabCounter).ToString("00") + "-" + Slug(string.Join("-", path), 80));
        Directory.CreateDirectory(dir);
        var tabPath = string.Join(" > ", path);
        _tabFindings.Clear();

        var nodes = SettleAndDump(6);
        nodes = WaitWhileLoading(nodes, out var stillLoading);
        var complete = SaveFrame(dir, "top", tabPath, "", nodes, stillLoading);

        foreach (var (scroller, index) in FindScrollers(nodes).Select((s, i) => (s, i + 1)))
        {
            if (Expired) return false;
            complete &= ScrollFrames(dir, tabPath, scroller, index);
        }

        _pickerFramed |= complete;
        return complete;
    }

    /// <summary>Reads the page again while a visible Text on it starts with "Loading", for at most <see cref="LoadingRule.MaxWait"/>
    /// (#10506). A loaded page returns at once. <see cref="Expired"/> ends the wait too, so --max-minutes still bounds the walk.
    /// <paramref name="stillLoading"/> says whether the page still read Loading when the wait ended.</summary>
    private List<Node> WaitWhileLoading(List<Node> nodes, out bool stillLoading)
    {
        var sw = Stopwatch.StartNew();
        var waited = false;
        while (ReadsLoading(nodes) && sw.Elapsed < LoadingRule.MaxWait && !Expired)
        {
            waited = true;
            Thread.Sleep(_o.SettleMs);
            nodes = SettleAndDump(2, pause: false);
        }

        // The wait's reads settle on two reads. The frame that is saved settles as long as the first read of a page does.
        if (waited) nodes = SettleAndDump(6);

        stillLoading = ReadsLoading(nodes);
        return nodes;
    }

    private static bool ReadsLoading(List<Node> nodes) =>
        LoadingRule.StillLoading(nodes.Where(n => n.ControlType == "Text").Select(n => n.Name));

    /// <summary>Reads the window's elements until two reads in a row give the same rectangles, at most <paramref name="attempts"/> reads.</summary>
    private List<Node> SettleAndDump(int attempts, bool pause = true)
    {
        var previous = Elements.Dump(_main);
        var signature = Elements.Signature(previous);
        for (var i = 1; i < attempts; i++)
        {
            if (pause) Thread.Sleep(_o.SettleMs);
            var current = Elements.Dump(_main);
            var next = Elements.Signature(current);
            if (next == signature) { _lastStable = true; return current; }
            previous = current;
            signature = next;
        }

        _lastStable = false;
        return previous;
    }

    private bool _lastStable;
    private readonly HashSet<string> _tabFindings = new();

    /// <summary>Saves one frame and its element dump. False when there is no screenshot.</summary>
    private bool SaveFrame(string dir, string stem, string tabPath, string scroll, List<Node> nodes, bool stillLoading = false)
    {
        var stable = _lastStable;
        try { _main.SetForeground(); }
        catch (Exception) { /* the screenshot below shows whatever is on top */ }

        var rect = Elements.Rect(_main);
        var clip = Rectangle.Intersect(rect, Native.VirtualScreen());
        var png = Path.Combine(dir, stem + ".png");
        var shot = "ok";
        FlaUI.Core.Capturing.CaptureImage? picture = null;
        try
        {
            if (clip.Width <= 0 || clip.Height <= 0) throw new InvalidOperationException("the window has no area on the screen (minimized, or the session is not rendering)");
            picture = FlaUI.Core.Capturing.Capture.Rectangle(clip);
            picture.ToFile(png);
        }
        catch (Exception ex)
        {
            shot = "no screenshot: " + ex.Message.ReplaceLineEndings(" ");
            _log.Notes.Add(Where() + " / " + tabPath + ": " + shot);
        }

        // The picture lets the dead-space check tell an empty band from a chart that UI Automation shows no elements for (#10490).
        (List<string> Findings, int Band) analysed;
        try { analysed = Analysis.Analyze(nodes, picture?.Bitmap, clip.Location, Elements.StillCutOff); }
        finally { picture?.Dispose(); }
        var (findings, band) = analysed;
        // A finding the tab's earlier frames already carry is not repeated: a scrolled frame lists only what is new in it.
        findings = findings.Where(f => _tabFindings.Add(f)).ToList();
        var frame = new FrameRecord
        {
            Png = Path.GetRelativePath(_o.Out, png).Replace('\\', '/'),
            Json = Path.GetRelativePath(_o.Out, Path.Combine(dir, stem + ".json")).Replace('\\', '/'),
            Server = _server,
            Size = _size.Label,
            TabPath = tabPath,
            Scroll = scroll,
            Screen = _size.Screen,
            Window = rect,
            Elements = nodes.Count,
            Capped = nodes.Count >= Elements.MaxNodes,
            Stable = stable,
            Screenshot = shot,
            Findings = findings,
            UncoveredBandPx = band,
            SavedWhileLoading = stillLoading,
        };
        _log.Frames.Add(frame);
        if (stillLoading) _log.Notes.Add(Where() + " / " + tabPath + ": saved while the page still read Loading");

        var doc = new
        {
            frame = frame.Png,
            server = frame.Server,
            requestedSize = frame.Size,
            tabPath = frame.TabPath,
            scroll = frame.Scroll,
            screen = new { width = frame.Screen.Width, height = frame.Screen.Height },
            window = new { x = rect.X, y = rect.Y, width = rect.Width, height = rect.Height },
            layoutStable = stable,
            elementCapReached = frame.Capped,
            savedWhileLoading = stillLoading,
            findings,
            elements = nodes.Select(n => new
            {
                n.Index,
                n.Parent,
                controlType = n.ControlType,
                automationId = n.AutomationId,
                className = n.ClassName,
                name = n.Name,
                rect = new { x = n.Rect.X, y = n.Rect.Y, width = n.Rect.Width, height = n.Rect.Height },
            }),
        };
        File.WriteAllText(Path.Combine(dir, stem + ".json"), JsonSerializer.Serialize(doc, s_json));
        Console.WriteLine("frame " + frame.Png + " (" + nodes.Count + " elements" + (stable ? "" : ", layout still moving") + (findings.Count > 0 ? ", " + findings.Count + " findings" : "") + ")");
        return shot == "ok";
    }

    private static readonly JsonSerializerOptions s_json = new() { WriteIndented = false };

    // ---- scrolling -----------------------------------------------------------------------------------------------------

    /// <summary>The scrollable pages and grids on screen: elements of a container type whose Scroll pattern scrolls vertically.
    /// Nested scrollers with the same rectangle count once.</summary>
    private List<AutomationElement> FindScrollers(List<Node> nodes)
    {
        var found = new List<(AutomationElement El, Rectangle Rect)>();
        var tested = 0;
        foreach (var n in nodes.Skip(1))
        {
            if (found.Count >= MaxScrollersPerTab || tested >= 400) break;
            if (_pickerFramed && n.AutomationId == ServerPickerId) continue;
            if (n.Element is null || n.Rect.Width < 100 || n.Rect.Height < 80) continue;
            if (!s_scrollerTypes.Contains(n.ControlType) && !n.ClassName.Contains("Scroll", StringComparison.OrdinalIgnoreCase)) continue;
            tested++;
            try
            {
                var p = n.Element.Patterns.Scroll.PatternOrDefault;
                if (p is null || !p.VerticallyScrollable.ValueOrDefault || p.VerticalViewSize.ValueOrDefault >= 99.5) continue;
                if (found.Any(f => Math.Abs(f.Rect.Top - n.Rect.Top) <= 2 && Math.Abs(f.Rect.Bottom - n.Rect.Bottom) <= 2 && Math.Abs(f.Rect.Left - n.Rect.Left) <= 2)) continue;
                found.Add((n.Element, n.Rect));
            }
            catch (Exception)
            {
                // the element went away or has no scroll pattern: not a scroller
            }
        }

        return found.Select(f => f.El).ToList();
    }

    /// <summary>Scrolls one scroller to the bottom in steps of 90% of its viewport, so each frame overlaps the last by about a tenth of
    /// the viewport, and saves a frame at each stop. The overlap in each frame's JSON is worked out from the positions the control
    /// reports after each step, not from the step asked for. The scroller goes back to the top afterwards.
    /// False when a screenshot failed, the scroll broke off, or the walk's time ran out before the bottom.</summary>
    private bool ScrollFrames(string dir, string tabPath, AutomationElement scroller, int index)
    {
        var complete = true;
        try
        {
            var sp = scroller.Patterns.Scroll.Pattern;
            var id = scroller.Properties.AutomationId.ValueOrDefault ?? "";
            var label = "scroller " + index + " (" + (id.Length > 0 ? id : scroller.Properties.ClassName.ValueOrDefault) + ")";
            var view = sp.VerticalViewSize.ValueOrDefault / 100.0;
            if (view <= 0 || view >= 1) return true;

            // Percent of the scrollable range one step moves: the step is a share of the viewport, and the range is content minus viewport.
            var stepPercent = ScrollStepOfViewport * view / (1 - view) * 100;
            sp.SetScroll(-1, 0);
            Thread.Sleep(_o.SettleMs);
            var position = sp.VerticalScrollPercent.ValueOrDefault;

            for (var frameNo = 1; frameNo <= MaxScrollFrames && position < 99.9; frameNo++)
            {
                if (Expired) return false;
                sp.SetScroll(-1, Math.Min(100, position + stepPercent));
                Thread.Sleep(_o.SettleMs);
                var after = sp.VerticalScrollPercent.ValueOrDefault;
                if (after <= position + 0.01) break;

                var moved = (after - position) / 100 * (1 - view);
                var overlap = Math.Max(0, 1 - moved / view);
                var info = label + " at " + Math.Round(after) + "%, overlap with the previous frame " + Math.Round(overlap * 100) + "% of its height";
                var nodes = SettleAndDump(3, pause: false);
                complete &= SaveFrame(dir, "s" + index + "-" + frameNo.ToString("00"), tabPath, info, nodes);
                position = after;
            }

            // A very long page or grid: the frame cap stops the overlapping steps, so one last frame shows the bottom and says
            // where the steps stopped.
            if (position < 99.9)
            {
                if (Expired) return false;
                sp.SetScroll(-1, 100);
                Thread.Sleep(_o.SettleMs);
                var info = label + " at the bottom: the " + MaxScrollFrames + "-frame cap stopped the overlapping steps at " + Math.Round(position) + "%, so the part between is not framed";
                complete &= SaveFrame(dir, "s" + index + "-bottom", tabPath, info, SettleAndDump(3, pause: false));
            }

            sp.SetScroll(-1, 0);
        }
        catch (Exception ex)
        {
            _log.Notes.Add(Where() + " / " + tabPath + ": scrolling stopped (" + ex.Message.ReplaceLineEndings(" ") + ")");
            return false;
        }

        return complete;
    }

    // ---- unexpected windows --------------------------------------------------------------------------------------------

    /// <summary>Another top-level window of the app (a dialog it opened by itself) gets Escape once and a line in the report. The
    /// walk then goes on, and does not touch a window it has already noted.</summary>
    private void CheckStrayWindows()
    {
        try
        {
            var mainHandle = _main.Properties.NativeWindowHandle.ValueOrDefault;
            // Two lists: the app's top-level windows, and the windows the main window owns (a modal dialog can show in only one of them).
            var candidates = new List<Window>(_app!.GetAllTopLevelWindows(_automation));
            try { candidates.AddRange(_main.ModalWindows); }
            catch (Exception) { /* no owned windows readable this time */ }
            foreach (var w in candidates)
            {
                var handle = w.Properties.NativeWindowHandle.ValueOrDefault;
                if (handle == mainHandle || w.Properties.IsOffscreen.ValueOrDefault) continue;
                var key = handle != IntPtr.Zero ? "h" + handle.ToInt64() : "r" + string.Join(".", w.Properties.RuntimeId.ValueOrDefault ?? Array.Empty<int>());
                if (!_seenStrayWindows.Add(key)) continue;

                var what = "an unexpected window '" + w.Properties.Name.ValueOrDefault + "' (" + w.Properties.ClassName.ValueOrDefault + ") opened";
                // Escape goes to the foreground window, so it goes out only when the focus call worked and that window is the stray one.
                var focused = false;
                try { w.Focus(); focused = true; } catch (Exception) { /* left alone below */ }
                if (!focused || handle == IntPtr.Zero || Native.Foreground() != handle)
                {
                    _log.Notes.Add(Where() + ": " + what + ", left alone (it could not be brought to the front, so Escape was not sent)");
                    continue;
                }

                _log.Notes.Add(Where() + ": " + what + ", Escape pressed once");
                Keyboard.Type(VirtualKeyShort.ESCAPE);
                Thread.Sleep(500);
                try { _main.SetForeground(); } catch (Exception) { /* the next frame retries */ }
            }
        }
        catch (Exception)
        {
            // the window list could not be read this time; the next tab checks again
        }
    }

    // ---- helpers -------------------------------------------------------------------------------------------------------

    /// <summary>Calls <paramref name="get"/> until it returns something, for at most <paramref name="timeout"/>. A call that throws counts as nothing yet.</summary>
    private static T? Wait<T>(Func<T?> get, TimeSpan timeout, string what) where T : class
    {
        var sw = Stopwatch.StartNew();
        do
        {
            try
            {
                if (get() is { } v) return v;
            }
            catch (Exception)
            {
                // not there yet
            }

            Thread.Sleep(500);
        } while (sw.Elapsed < timeout);

        Console.WriteLine("waited " + timeout.TotalSeconds + "s for " + what + " and it did not appear");
        return null;
    }

    /// <summary>The folder name of a server: its slug, with -2, -3 and so on when another server of this run already has the slug.</summary>
    private string ServerDir(string server)
    {
        if (_serverDirs.TryGetValue(server, out var known)) return known;
        var slug = Slug(server);
        var dir = slug;
        for (var n = 2; !_usedServerDirs.Add(dir); n++) dir = slug + "-" + n;
        _serverDirs[server] = dir;
        return dir;
    }

    internal static string Slug(string s, int max = 60)
    {
        var slug = Regex.Replace(s, @"[^A-Za-z0-9._-]+", "_").Trim('_');
        if (slug.Length == 0) slug = "x";
        return slug.Length <= max ? slug : slug[..max];
    }
}

internal static class ScrollExtensions
{
    /// <summary>Sets the scroll position as a percent of the range; -1 leaves an axis alone.</summary>
    public static void SetScroll(this FlaUI.Core.Patterns.IScrollPattern p, double horizontal, double vertical) =>
        p.SetScrollPercent(horizontal, vertical);
}
