using System;
using System.Collections.Generic;
using System.Drawing;

namespace UiWalk;

/// <summary>The rectangle rule of the cut-off check (#10500), on its own so Lite.Tests compiles it and tests it with plain rectangles.</summary>
internal static class CutOffGeometry
{
    /// <summary>A child can reach this far past its parent before it counts as cut off: borders and rounding.</summary>
    public const int TolerancePx = 2;

    /// <summary>How far <paramref name="child"/> reaches past <paramref name="parent"/>'s edges, as the words a finding uses. Empty when
    /// it stays inside (within the tolerance) and when it lies wholly outside the parent: a child with no overlap at all is not a
    /// clipped child, it is a read taken while WPF recycled the row it belongs to, before the rectangles settled. A recycled row of
    /// a scrolled grid reported "Text 'pg_deadlocks' reaches 110px past the top of its parent" for a grid that was drawn
    /// correctly. A child that overlaps the parent and reaches past an edge is still listed.</summary>
    public static List<string> Parts(Rectangle child, Rectangle parent)
    {
        var parts = new List<string>();
        if (!child.IntersectsWith(parent)) return parts;
        if (child.Right - parent.Right > TolerancePx) parts.Add((child.Right - parent.Right) + "px past the right");
        if (parent.Left - child.Left > TolerancePx) parts.Add((parent.Left - child.Left) + "px past the left");
        if (child.Bottom - parent.Bottom > TolerancePx) parts.Add((child.Bottom - parent.Bottom) + "px past the bottom");
        if (parent.Top - child.Top > TolerancePx) parts.Add((parent.Top - child.Top) + "px past the top");
        return parts;
    }

    /// <summary>The same rule as <see cref="Parts(Rectangle, Rectangle)"/> on the part of both rectangles the user can see: each is
    /// clipped to every rectangle in <paramref name="visibleAreas"/> (the window and each viewport ancestor, see <see cref="VisibleAreas"/>, #10505).
    /// A parent with nothing left visible gives no finding, so a cell below a grid's last visible row, or past the window's edge,
    /// is not reported for text a DataGridCell clips by design. A cell that is on screen and cuts its text is still listed.</summary>
    public static List<string> Parts(Rectangle child, Rectangle parent, IEnumerable<Rectangle> visibleAreas)
    {
        foreach (var area in visibleAreas)
        {
            parent = Rectangle.Intersect(parent, area);
            if (parent.Width <= 0 || parent.Height <= 0) return new List<string>();
            child = Rectangle.Intersect(child, area);
        }

        return Parts(child, parent);
    }

    /// <summary>One element of a frame as the viewport rule needs it: its rectangle, its type and class, and the index of its parent in
    /// the same list (negative for the root).</summary>
    public readonly record struct Ancestor(Rectangle Rect, string ControlType, string ClassName, int Parent);

    /// <summary>Controls whose rectangle is a real viewport: what is inside them shows only where they do (#10505). Only these clip the
    /// cut-off check. Others look like hosts but are not viewports in WPF's UI Automation tree, and clipping to them makes the check
    /// go blind:
    /// - DataGridRow and DataGridCellsPresenter: a cell's bottom is its row's bottom, so text running past the cell's bottom was
    ///   clipped to the row and never listed, the #10504 shape the check is there to find (review of #10508, B1).
    /// - TabItem and Tab: the selected TabItem holds its whole page as descendants under a header-sized rectangle, so every parent
    ///   on a tab page was clipped to the header strip, nothing was left visible, and no page raised a finding (B2).
    /// - Header, TitleBar, DataGridColumnHeadersPresenter and VirtualizingStackPanel are sized to their own content, not to what
    ///   shows of the rows or page they hold.</summary>
    private static readonly HashSet<string> s_viewportClasses = new(StringComparer.OrdinalIgnoreCase)
    {
        "ScrollViewer", "DataGrid", "DataGridRowsPresenter", "ListBox", "ListView", "TreeView",
    };

    private static readonly HashSet<string> s_viewportTypes = new(StringComparer.Ordinal) { "List", "DataGrid", "Table", "Tree" };

    /// <summary>The rectangles the user sees a parent's content through, nearest first: the window (the element at index 0) and each
    /// ancestor above <paramref name="parent"/> that is a viewport (#10505). Every one is used, not only the nearest: a realized row
    /// just below a grid's last visible row sits inside its own row host, and only the grid's rectangle shows that none of it is on
    /// screen. The parent itself is not an area here, or it was skipped.</summary>
    public static List<Rectangle> VisibleAreas(IReadOnlyList<Ancestor> frame, int parent)
    {
        var areas = new List<Rectangle>();
        for (var a = frame[parent].Parent; a >= 0; a = frame[a].Parent)
        {
            var host = frame[a];
            if (a == 0 || s_viewportTypes.Contains(host.ControlType) || s_viewportClasses.Contains(host.ClassName)) areas.Add(host.Rect);
        }

        return areas;
    }
}
