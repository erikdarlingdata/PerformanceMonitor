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
}

internal sealed class RunLog
{
    public List<SizeResult> Sizes { get; } = new();
    public List<FrameRecord> Frames { get; } = new();
    public List<string> Notes { get; } = new();
}

internal static class Report
{
    public static void Write(Options o, RunLog log, DateTime startedUtc, string? fatal)
    {
        var sb = new StringBuilder();
        sb.AppendLine("# UI walk report");
        sb.AppendLine();
        sb.AppendLine("- App: " + o.App + (o.AttachPid is { } pid ? " (attached to pid " + pid + ")" : " (started by the tool)"));
        sb.AppendLine("- Started (UTC): " + startedUtc.ToString("yyyy-MM-dd HH:mm:ss"));
        sb.AppendLine("- Frames: " + log.Frames.Count + " in " + log.Frames.Select(f => f.Server + "/" + f.Size + "/" + f.TabPath).Distinct().Count()
            + " tab views, " + log.Frames.Count(f => f.Findings.Count > 0) + " with findings");
        if (fatal is not null) sb.AppendLine("- The walk ended early: " + fatal);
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
            if (f.Screenshot != "ok") flags.Add(f.Screenshot);
            sb.AppendLine("| " + f.Png + " | " + Cell(f.Server) + " | " + f.Size + " | " + Cell(f.TabPath) + " | " + Cell(f.Scroll) + " | "
                + f.Screen.Width + "x" + f.Screen.Height + " | " + f.Window.Width + "x" + f.Window.Height + " | " + f.Elements + " | " + f.UncoveredBandPx + "px | "
                + f.Findings.Count + (flags.Count > 0 ? " (" + string.Join(", ", flags) + ")" : "") + " |");
        }

        File.WriteAllText(Path.Combine(o.Out, "report.md"), sb.ToString());
    }

    private static string Cell(string s) => s.Replace("|", "/").ReplaceLineEndings(" ");
}
