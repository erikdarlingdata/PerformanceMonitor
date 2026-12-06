using System.Drawing;
using System.Text.RegularExpressions;

namespace UiWalk;

/// <summary>The three checks the report makes on one frame's elements (#10490). They are plain geometry on the rectangles UI
/// Automation reports, so they find candidates for a person to look at, not proven defects. README.md describes each rule.</summary>
internal static class Analysis
{
    /// <summary>An element can reach this far past its parent before it counts as cut off: borders and rounding.</summary>
    private const int CutOffTolerancePx = CutOffGeometry.TolerancePx;

    /// <summary>Two charts side by side whose heights differ by more than this are flagged.</summary>
    private const int ChartHeightTolerancePx = 4;

    /// <summary>A band of the window with no element in it is flagged when it is this share of the window's height.</summary>
    private const double UncoveredBandShare = 0.15;

    private const int MaxFindingsPerRule = 12;

    private static readonly Regex s_chartClass = new("plot|chart", RegexOptions.IgnoreCase | RegexOptions.Compiled);

    /// <summary>Controls that scroll their content: a child cut off by one of these is scrolled, not clipped by mistake.</summary>
    private static readonly HashSet<string> s_scrollHostClasses = new(StringComparer.OrdinalIgnoreCase)
    {
        "ScrollViewer", "DataGrid", "ListBox", "ListView", "TreeView", "DataGridRowsPresenter", "VirtualizingStackPanel",
        "DataGridColumnHeadersPresenter", "DataGridCellsPresenter", "DataGridRow",
    };

    /// <summary>A tooltip or popup is sized to its text and floats over the window, so its text reaching past it is not a layout
    /// defect (#10490: a hover tooltip on a chart listed as "cut off" in every run).</summary>
    private static bool IsFloating(Node n) =>
        n.ControlType.Equals("ToolTip", StringComparison.Ordinal) || n.ClassName.Contains("ToolTip", StringComparison.OrdinalIgnoreCase)
        || n.ClassName.Contains("Popup", StringComparison.OrdinalIgnoreCase);

    private static readonly HashSet<string> s_scrollHostTypes = new() { "List", "DataGrid", "Table", "Tree", "TabItem", "Tab", "Window", "TitleBar", "Header" };

    /// <summary><paramref name="shot"/> is the frame's picture and <paramref name="shotOrigin"/> the screen position of its top left
    /// corner. Without a picture the uncovered band is reported as UI Automation shows it.</summary>
    public static (List<string> Findings, int UncoveredBandPx) Analyze(List<Node> nodes, Bitmap? shot = null, Point shotOrigin = default,
        Func<Node, Node, bool>? stillCutOff = null)
    {
        var findings = new List<string>();
        if (nodes.Count == 0) return (findings, 0);
        CutOff(nodes, findings, stillCutOff);
        ChartHeights(nodes, findings);
        var band = UncoveredBand(nodes, findings, shot, shotOrigin);
        return (findings, band);
    }

    private static string Label(Node n) =>
        n.ControlType + " '" + (n.AutomationId.Length > 0 ? n.AutomationId : n.Name.Length > 0 ? n.Name : n.ClassName) + "'";

    /// <param name="stillCutOff">Asked for each candidate finding: reads the child and its parent again after the frame's elements were
    /// read, and says whether the child still reaches past the parent. A row WPF recycled while the elements were read has
    /// settled by then (#10500). Null keeps every candidate.</param>
    private static void CutOff(List<Node> nodes, List<string> findings, Func<Node, Node, bool>? stillCutOff)
    {
        var count = 0;
        foreach (var n in nodes)
        {
            if (n.Parent < 0 || n.Rect.Width < 8 || n.Rect.Height < 8) continue;
            var p = nodes[n.Parent];
            if (s_scrollHostTypes.Contains(p.ControlType) || s_scrollHostClasses.Contains(p.ClassName) || IsFloating(p)) continue;

            var parts = CutOffGeometry.Parts(n.Rect, p.Rect, VisibleAreas(nodes, p));
            if (parts.Count == 0) continue;
            if (stillCutOff is not null && !stillCutOff(n, p)) continue;

            count++;
            if (count <= MaxFindingsPerRule)
                findings.Add("cut off: " + Label(n) + " reaches " + string.Join(" and ", parts) + " of its parent " + Label(p));
        }

        if (count > MaxFindingsPerRule) findings.Add("cut off: " + (count - MaxFindingsPerRule) + " more elements, not listed");
    }

    /// <summary>The rectangles of the parent's ancestors that scroll or frame their content, and of the window, nearest first (#10505).
    /// Every one is used, not only the nearest: a realized row just below a grid's last visible row sits inside its own row host,
    /// and only the grid's rectangle shows that none of it is on screen. The parent itself is not a host here, or it was skipped.</summary>
    private static List<Rectangle> VisibleAreas(List<Node> nodes, Node parent)
    {
        var areas = new List<Rectangle>();
        for (var a = parent.Parent; a >= 0; a = nodes[a].Parent)
        {
            var host = nodes[a];
            if (a == 0 || s_scrollHostTypes.Contains(host.ControlType) || s_scrollHostClasses.Contains(host.ClassName)) areas.Add(host.Rect);
        }

        return areas;
    }

    private static bool IsChart(Node n) => n.Rect.Width >= 80 && n.Rect.Height >= 40 && s_chartClass.IsMatch(n.ClassName)
        && !n.ControlType.Equals("Text", StringComparison.Ordinal);

    private static void ChartHeights(List<Node> nodes, List<string> findings)
    {
        var charts = nodes.Where(IsChart).Where(n => !HasChartAncestor(nodes, n)).ToList();
        var rowOf = Enumerable.Range(0, charts.Count).ToArray();
        int Find(int i) => rowOf[i] == i ? i : rowOf[i] = Find(rowOf[i]);

        for (var i = 0; i < charts.Count; i++)
        {
            for (var j = i + 1; j < charts.Count; j++)
            {
                var a = charts[i].Rect;
                var b = charts[j].Rect;
                var overlap = Math.Min(a.Bottom, b.Bottom) - Math.Max(a.Top, b.Top);
                var sideBySide = a.Right <= b.Left + CutOffTolerancePx || b.Right <= a.Left + CutOffTolerancePx;
                if (sideBySide && overlap >= 0.5 * Math.Min(a.Height, b.Height)) rowOf[Find(i)] = Find(j);
            }
        }

        var count = 0;
        foreach (var row in Enumerable.Range(0, charts.Count).GroupBy(Find).Where(g => g.Count() > 1))
        {
            var members = row.Select(i => charts[i]).OrderBy(c => c.Rect.Left).ToList();
            var min = members.Min(c => c.Rect.Height);
            var max = members.Max(c => c.Rect.Height);
            if (max - min <= ChartHeightTolerancePx) continue;
            count++;
            if (count <= MaxFindingsPerRule)
                findings.Add("charts in one row differ in height: " + string.Join(", ", members.Select(c => Label(c) + " " + c.Rect.Height + "px")));
        }
    }

    private static bool HasChartAncestor(List<Node> nodes, Node n)
    {
        for (var p = n.Parent; p >= 0; p = nodes[p].Parent)
            if (IsChart(nodes[p])) return true;
        return false;
    }

    /// <summary>A sample within this many levels of the band's most common colour, on every channel, counts as that colour.</summary>
    private const int ColourTolerance = 8;

    /// <summary>A band is blank when at least this share of its samples are the most common colour.</summary>
    private const double BlankShare = 0.995;

    /// <summary>Spacing in pixels of the sample grid inside a band.</summary>
    private const int SampleStepPx = 3;

    /// <summary>The tallest horizontal band of the window that no element covers and that shows nothing. Only leaf elements count,
    /// because a container spans its whole area whether or not anything shows in it. A leaf container with no name and no id is an
    /// empty panel, so it covers nothing. The ScottPlot charts expose no child elements, so a chart's band looks uncovered to UI
    /// Automation. When the frame's pixels are known, a band is reported only if a sparse grid of samples inside it is nearly one
    /// colour, so a band with a chart in it is not dead space (#10490). The bands are tried tallest first.</summary>
    private static int UncoveredBand(List<Node> nodes, List<string> findings, Bitmap? shot, Point shotOrigin)
    {
        var window = nodes[0].Rect;
        var spans = new List<(int Top, int Bottom)>();
        foreach (var n in nodes.Skip(1))
        {
            if (!n.IsLeaf) continue;
            var emptyPanel = n.ControlType is "Pane" or "Group" or "Custom" or "Window" && n.AutomationId.Length == 0 && n.Name.Length == 0 && !IsChart(n);
            if (emptyPanel) continue;
            var top = Math.Max(n.Rect.Top, window.Top);
            var bottom = Math.Min(n.Rect.Bottom, window.Bottom);
            if (bottom > top) spans.Add((top, bottom));
        }

        var bands = new List<(int Top, int Height)>();
        var cursor = window.Top;
        foreach (var s in spans.OrderBy(s => s.Top))
        {
            if (s.Top - cursor > 0) bands.Add((cursor, s.Top - cursor));
            cursor = Math.Max(cursor, s.Bottom);
        }

        if (window.Bottom - cursor > 0) bands.Add((cursor, window.Bottom - cursor));

        foreach (var (bandTop, height) in bands.OrderByDescending(b => b.Height))
        {
            if (window.Height <= 0 || height < UncoveredBandShare * window.Height) break;
            if (shot is not null && !IsBlank(shot, shotOrigin, window.Left, window.Right, bandTop, bandTop + height)) continue;
            findings.Add("dead space: the tallest band no element covers is " + height + "px (" + (100 * height / window.Height) + "% of the window height), from y=" + bandTop + " to y=" + (bandTop + height));
            return height;
        }

        return 0;
    }

    /// <summary>Samples the screen rectangle on a grid and says whether nearly all of it is one colour. A rectangle the picture does
    /// not hold, or one with no samples, is not blank, since nothing shows that it is empty.</summary>
    private static bool IsBlank(Bitmap shot, Point origin, int left, int right, int top, int bottom)
    {
        var x0 = Math.Max(left - origin.X, 0);
        var x1 = Math.Min(right - origin.X, shot.Width);
        var y0 = Math.Max(top - origin.Y, 0);
        var y1 = Math.Min(bottom - origin.Y, shot.Height);
        if (x1 <= x0 || y1 <= y0) return false;

        var data = shot.LockBits(new Rectangle(0, 0, shot.Width, shot.Height), System.Drawing.Imaging.ImageLockMode.ReadOnly, System.Drawing.Imaging.PixelFormat.Format32bppArgb);
        try
        {
            var stride = data.Stride;
            var row = new byte[shot.Width * 4];
            var samples = new List<int>();
            for (var y = y0; y < y1; y += SampleStepPx)
            {
                System.Runtime.InteropServices.Marshal.Copy(data.Scan0 + y * stride, row, 0, row.Length);
                for (var x = x0; x < x1; x += SampleStepPx)
                    samples.Add(row[x * 4] | row[x * 4 + 1] << 8 | row[x * 4 + 2] << 16);
            }

            if (samples.Count == 0) return false;
            var common = samples.GroupBy(c => c).OrderByDescending(g => g.Count()).First().Key;
            var near = samples.Count(c => Near(c, common));
            return near >= BlankShare * samples.Count;
        }
        finally
        {
            shot.UnlockBits(data);
        }
    }

    private static bool Near(int a, int b) =>
        Math.Abs((a & 0xFF) - (b & 0xFF)) <= ColourTolerance
        && Math.Abs(((a >> 8) & 0xFF) - ((b >> 8) & 0xFF)) <= ColourTolerance
        && Math.Abs(((a >> 16) & 0xFF) - ((b >> 16) & 0xFF)) <= ColourTolerance;
}
