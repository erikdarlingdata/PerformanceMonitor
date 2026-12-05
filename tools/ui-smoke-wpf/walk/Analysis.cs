using System.Drawing;
using System.Text.RegularExpressions;

namespace UiWalk;

/// <summary>The three checks the report makes on one frame's elements (#10490). They are plain geometry on the rectangles UI
/// Automation reports, so they find candidates for a person to look at, not proven defects. README.md describes each rule.</summary>
internal static class Analysis
{
    /// <summary>An element can reach this far past its parent before it counts as cut off: borders and rounding.</summary>
    private const int CutOffTolerancePx = 2;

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

    public static (List<string> Findings, int UncoveredBandPx) Analyze(List<Node> nodes)
    {
        var findings = new List<string>();
        if (nodes.Count == 0) return (findings, 0);
        CutOff(nodes, findings);
        ChartHeights(nodes, findings);
        var band = UncoveredBand(nodes, findings);
        return (findings, band);
    }

    private static string Label(Node n) =>
        n.ControlType + " '" + (n.AutomationId.Length > 0 ? n.AutomationId : n.Name.Length > 0 ? n.Name : n.ClassName) + "'";

    private static void CutOff(List<Node> nodes, List<string> findings)
    {
        var count = 0;
        foreach (var n in nodes)
        {
            if (n.Parent < 0 || n.Rect.Width < 8 || n.Rect.Height < 8) continue;
            var p = nodes[n.Parent];
            if (s_scrollHostTypes.Contains(p.ControlType) || s_scrollHostClasses.Contains(p.ClassName) || IsFloating(p)) continue;

            var parts = new List<string>();
            if (n.Rect.Right - p.Rect.Right > CutOffTolerancePx) parts.Add((n.Rect.Right - p.Rect.Right) + "px past the right");
            if (p.Rect.Left - n.Rect.Left > CutOffTolerancePx) parts.Add((p.Rect.Left - n.Rect.Left) + "px past the left");
            if (n.Rect.Bottom - p.Rect.Bottom > CutOffTolerancePx) parts.Add((n.Rect.Bottom - p.Rect.Bottom) + "px past the bottom");
            if (p.Rect.Top - n.Rect.Top > CutOffTolerancePx) parts.Add((p.Rect.Top - n.Rect.Top) + "px past the top");
            if (parts.Count == 0) continue;

            count++;
            if (count <= MaxFindingsPerRule)
                findings.Add("cut off: " + Label(n) + " reaches " + string.Join(" and ", parts) + " of its parent " + Label(p));
        }

        if (count > MaxFindingsPerRule) findings.Add("cut off: " + (count - MaxFindingsPerRule) + " more elements, not listed");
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

    /// <summary>The tallest horizontal band of the window that no element covers. Only leaf elements count, because a container
    /// spans its whole area whether or not anything shows in it. A leaf container with no name and no id is an empty panel, so it
    /// covers nothing.</summary>
    private static int UncoveredBand(List<Node> nodes, List<string> findings)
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

        var best = 0;
        var bestTop = window.Top;
        var cursor = window.Top;
        foreach (var s in spans.OrderBy(s => s.Top))
        {
            if (s.Top - cursor > best) { best = s.Top - cursor; bestTop = cursor; }
            cursor = Math.Max(cursor, s.Bottom);
        }

        if (window.Bottom - cursor > best) { best = window.Bottom - cursor; bestTop = cursor; }

        if (window.Height > 0 && best >= UncoveredBandShare * window.Height)
            findings.Add("dead space: the tallest band no element covers is " + best + "px (" + (100 * best / window.Height) + "% of the window height), from y=" + bestTop + " to y=" + (bestTop + best));
        return best;
    }
}
