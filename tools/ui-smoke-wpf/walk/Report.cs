using System.Drawing;
using System.Text;

namespace UiWalk;

/// <summary>What was asked and what the window did for one requested size.</summary>
internal sealed record SizeResult(string Label, Size Screen, Rectangle Window, string Note);

/// <summary>One saved frame: a tab at the top, or a scrolled position of a page or grid inside it.</summary>
internal sealed class FrameRecord
{
    public string Png { get; init; } = "";
    public string Json { get; init; } = "";
    public string Server { get; init; } = "";
    public string Size { get; init; } = "";
    public string TabPath { get; init; } = "";
    public string Scroll { get; init; } = "";
    public Size Screen { get; init; }
    public Rectangle Window { get; init; }
    public int Elements { get; init; }
    public bool Capped { get; init; }
    public bool Stable { get; init; }
    public string Screenshot { get; init; } = "ok";
    public List<string> Findings { get; init; } = new();
    public int UncoveredBandPx { get; init; }

    /// <summary>The page still had a visible text starting with "Loading" when the wait for it ran out (#10506), so the layout checks
    /// ran on a page without its data.</summary>
    public bool SavedWhileLoading { get; init; }
}

/// <summary>How far one server's walk at one size got. <see cref="ServerTab"/> is "opened" (the server's own tab was not in the strip
/// before Enter and showed up after it), "already open" (it was in the strip before Enter, as it is at the second size, so its
/// appearing proves nothing), "never opened" (it did not show within a minute, or the walk's time ran out first) or "not applicable"
/// (no server row was found or opened, so there was no tab to wait for). Both apps keep the server's own tab, with Blocking, CPU,
/// Queries and the rest, apart from the main window's tabs. <see cref="MainTabs"/> is "walked here" (this server's pass also walked
/// the main window's tabs, which are the same fleet-level pages whichever server is open), "walked with X" (the first server of the
/// size, X, walked them and this pass walked only the server's own tab) or "not applicable".</summary>
internal sealed record CoverageEntry(string Server, string Size, string ServerTab, string MainTabs);

/// <summary>What the walk read from the server list at one size (#10507): the non-header rows on the first read (the rows realized with the
/// list at its top), the non-header rows after the walk scrolled the whole list, and the count the viewer's sidebar label states
/// (<see cref="Label"/> is null when the window has no such label, as Lite's has none, or its text was not read).</summary>
internal sealed record PickerCount(string Size, int FirstPass, int AfterFullRead, int? Label, string LabelText);

internal sealed class RunLog
{
    public RunLog(WalkPlan plan) => Plan = plan;

    public WalkPlan Plan { get; }
    public List<PickerCount> PickerCounts { get; } = new();

    public List<CoverageEntry> Coverage { get; } = new();
    public bool Partial { get; set; }
    public List<SizeResult> Sizes { get; } = new();
    public List<FrameRecord> Frames { get; } = new();
    public List<string> Notes { get; } = new();

    /// <summary>The names given to --servers that matched no row in the server list.</summary>
    public List<string> MissingServers { get; } = new();
}

internal static class Report
{
    public static void Write(Options o, RunLog log, DateTime startedUtc, string? fatal, IReadOnlyList<string> notReached)
    {
        var sb = new StringBuilder();
        sb.AppendLine("# UI walk report");
        sb.AppendLine();
        sb.AppendLine("- App: " + o.App + (o.AttachPid is { } pid ? " (attached to pid " + pid + ")" : " (started by the tool)"));
        sb.AppendLine("- Started (UTC): " + startedUtc.ToString("yyyy-MM-dd HH:mm:ss"));
        sb.AppendLine("- Frames: " + log.Frames.Count + " in " + log.Frames.Select(f => f.Server + "/" + f.Size + "/" + f.TabPath).Distinct().Count()
            + " tab views, " + log.Frames.Count(f => f.Findings.Count > 0) + " with findings, " + log.Frames.Count(f => f.SavedWhileLoading) + " saved while the page still read Loading");
        foreach (var p in log.PickerCounts)
            sb.AppendLine("- Server rows read at " + p.Size + ": " + p.FirstPass + " on the first read, " + p.AfterFullRead + " after scrolling the whole list, "
                + (p.Label is { } shown ? shown + " in the sidebar label (" + Cell(p.LabelText) + ")" : "no count in the sidebar label (the window has none, or it was not readable)"));
        if (fatal is not null) sb.AppendLine("- The walk ended early: " + fatal);
        sb.AppendLine();

        WriteCoverage(sb, o, log);

        sb.AppendLine("## Not reached");
        sb.AppendLine();
        foreach (var line in notReached) sb.AppendLine(line);
        sb.AppendLine();

        sb.AppendLine("## Sizes");
        sb.AppendLine();
        sb.AppendLine("| Requested | Screen | Window used | Note |");
        sb.AppendLine("| --- | --- | --- | --- |");
        foreach (var s in log.Sizes)
            sb.AppendLine("| " + s.Label + " | " + s.Screen.Width + "x" + s.Screen.Height + " | " + s.Window.Width + "x" + s.Window.Height + " | " + Cell(s.Note) + " |");
        sb.AppendLine();

        sb.AppendLine("## Findings");
        sb.AppendLine();
        var flagged = log.Frames.Where(f => f.Findings.Count > 0).ToList();
        if (flagged.Count == 0) sb.AppendLine("None. The three checks (cut off by the parent, charts in one row with different heights, dead space) flagged nothing.");
        foreach (var f in flagged)
        {
            sb.AppendLine("### " + f.Png);
            sb.AppendLine();
            sb.AppendLine(f.Server + ", " + f.Size + ", " + f.TabPath + (f.Scroll.Length > 0 ? ", " + f.Scroll : ""));
            sb.AppendLine();
            foreach (var finding in f.Findings) sb.AppendLine("- " + finding);
            sb.AppendLine();
        }

        sb.AppendLine("## Notes");
        sb.AppendLine();
        if (log.Notes.Count == 0) sb.AppendLine("None.");
        foreach (var n in log.Notes.Distinct()) sb.AppendLine("- " + n);
        sb.AppendLine();

        sb.AppendLine("## Frames");
        sb.AppendLine();
        sb.AppendLine("| Frame | Server | Size | Tab | Scroll | Screen | Window | Elements | Dead band | Findings |");
        sb.AppendLine("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |");
        foreach (var f in log.Frames)
        {
            var flags = new List<string>();
            if (!f.Stable) flags.Add("layout still moving");
            if (f.Capped) flags.Add("element cap reached");
            if (f.SavedWhileLoading) flags.Add("saved while the page still read Loading");
            if (f.Screenshot != "ok") flags.Add(f.Screenshot);
            sb.AppendLine("| " + f.Png + " | " + Cell(f.Server) + " | " + f.Size + " | " + Cell(f.TabPath) + " | " + Cell(f.Scroll) + " | "
                + f.Screen.Width + "x" + f.Screen.Height + " | " + f.Window.Width + "x" + f.Window.Height + " | " + f.Elements + " | " + f.UncoveredBandPx + "px | "
                + f.Findings.Count + (flags.Count > 0 ? " (" + string.Join(", ", flags) + ")" : "") + " |");
        }

        File.WriteAllText(Path.Combine(o.Out, "report.md"), sb.ToString());
    }

    /// <summary>One row for every server and size the walk was meant to reach, so a pair it never reached shows as a row of zeros and
    /// a WARNING line. A gap in the walk is never silent (#10490).</summary>
    private static void WriteCoverage(StringBuilder sb, Options o, RunLog log)
    {
        var servers = log.Coverage.Select(c => c.Server).Distinct().ToList();
        var warnings = new List<string>();
        if (log.Partial) warnings.Add("the walk stopped at --max-minutes and is partial");
        if (servers.Count == 0) warnings.Add("no server was walked at any size");
        foreach (var missing in log.MissingServers) warnings.Add("--servers name '" + missing + "' matched no row in the server list");
        foreach (var p in log.PickerCounts.Where(p => p.Label is { } shown && shown != p.AfterFullRead))
            warnings.Add("at size " + p.Size + " the walk read " + p.AfterFullRead + " server rows after scrolling the whole list, and the sidebar label says " + p.Label
                + " (" + Cell(p.LabelText) + "), so a row was missed or hidden (a collapsed tag group hides its servers)");
        // No server row (or no --servers match) leaves a "no-server" entry, so the check above never sees an empty list.
        foreach (var size in log.Coverage.Where(c => c.Server == Walker.NoServer).Select(c => c.Size).Distinct())
            warnings.Add("no server row was found at size " + size + ", so only the window as it stood was walked");

        sb.AppendLine("## Coverage");
        sb.AppendLine();
        sb.AppendLine("| Server | Size | Tab views | Frames | Server tab | Main window tabs |");
        sb.AppendLine("| --- | --- | --- | --- | --- | --- |");
        foreach (var server in servers)
        {
            foreach (var size in o.Sizes)
            {
                var entry = log.Coverage.FirstOrDefault(c => c.Server == server && c.Size == size.Label);
                var frames = log.Frames.Where(f => f.Server == server && f.Size == size.Label).ToList();
                var views = frames.Select(f => f.TabPath).Distinct().Count();
                var tab = entry?.ServerTab ?? "not walked";
                sb.AppendLine("| " + Cell(server) + " | " + size.Label + " | " + views + " | " + frames.Count + " | " + tab + " | " + Cell(entry?.MainTabs ?? "not walked") + " |");
                if (entry is null) warnings.Add(server + " at " + size.Label + " was not walked");
                else if (frames.Count == 0) warnings.Add(server + " at " + size.Label + " saved no frames");
                if (entry?.ServerTab == "never opened")
                    warnings.Add(server + " at " + size.Label + ": the server's own tab never opened, so only the main window's tabs were walked");
            }
        }

        sb.AppendLine();
        foreach (var w in warnings) sb.AppendLine("WARNING: " + w);
        if (warnings.Count > 0) sb.AppendLine();
    }

    private static string Cell(string s) => s.Replace("|", "/").ReplaceLineEndings(" ");
}
