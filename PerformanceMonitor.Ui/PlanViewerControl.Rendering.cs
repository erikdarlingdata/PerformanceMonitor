/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Windows;
using System.Windows.Automation;
using System.Windows.Controls;
using System.Windows.Input;
using System.Windows.Media;
using System.Windows.Shapes;
using PerformanceMonitor.PlanAnalysis;

using WpfPath = System.Windows.Shapes.Path;

namespace PerformanceMonitor.Ui;

public partial class PlanViewerControl
{
    private void RenderStatement(PlanStatement statement)
    {
        _currentStatement = statement;
        UpdateToolbarState();
        PlanCanvas.Children.Clear();
        _selectedNodeBorder = null;
        PlanScrollViewer.ScrollToHome();

        if (statement.RootNode == null) return;

        // Layout
        PlanLayoutEngine.Layout(statement);
        var (width, height) = PlanLayoutEngine.GetExtents(statement.RootNode);
        PlanCanvas.Width = width;
        PlanCanvas.Height = height;

        // Render edges first (behind nodes)
        RenderEdges(statement.RootNode);

        // Render nodes. The root's badge counts the statement's warnings by the one rule the root tooltip and
        // the Statements grid use (PlanWarningDisplay.StatementWarnings): statement-level and operator warnings,
        // at every severity, so a statement whose findings are all statement-level still shows them.
        RenderNodes(statement.RootNode, PlanWarningDisplay.StatementWarnings(statement).Count);

        // Update banners
        ShowMissingIndexes(statement.MissingIndexes);
        ShowParameters(statement);
        ShowWaitStats(statement.WaitStats, statement.PlanWarnings, statement.QueryTimeStats != null);
        ShowRuntimeSummary(statement);
        ShowServerContext();
        UpdateInsightsHeader();

        // Update cost text
        CostText.Text = $"Statement Cost: {statement.StatementSubTreeCost:F4}";

        RenderMinimap();
    }

    #region Node Rendering

    private void RenderNodes(PlanNode node, int totalWarningCount = -1)
    {
        var visual = CreateNodeVisual(node, totalWarningCount);
        Canvas.SetLeft(visual, node.X);
        Canvas.SetTop(visual, node.Y);
        PlanCanvas.Children.Add(visual);

        foreach (var child in node.Children)
            RenderNodes(child);
    }

    private PlanNodeBorder CreateNodeVisual(PlanNode node, int totalWarningCount = -1)
    {
        var isExpensive = node.IsExpensive;

        var border = new PlanNodeBorder
        {
            Width = PlanLayoutEngine.NodeWidth,
            MinHeight = PlanLayoutEngine.NodeHeightMin,
            Background = isExpensive
                ? new SolidColorBrush(Color.FromArgb(0x30, 0xE5, 0x73, 0x73))
                : (Brush)FindResource("BackgroundLightBrush"),
            BorderBrush = isExpensive
                ? Brushes.OrangeRed
                : (Brush)FindResource("BorderBrush"),
            BorderThickness = new Thickness(isExpensive ? 2 : 1),
            CornerRadius = new CornerRadius(4),
            Padding = new Thickness(6, 4, 6, 4),
            Cursor = Cursors.Hand,
            SnapsToDevicePixels = true,
            Tag = node
        };

        // Tooltip — root node includes statement-level PlanWarnings
        if (totalWarningCount > 0 && _currentStatement != null)
        {
            var allWarnings = PlanWarningDisplay.StatementWarnings(_currentStatement);
            border.ToolTip = BuildNodeTooltip(node, allWarnings);
            AutomationProperties.SetHelpText(border, PlanNodeBorder.Summary(node, allWarnings));
        }
        else
        {
            border.ToolTip = BuildNodeTooltip(node);
            AutomationProperties.SetHelpText(border, PlanNodeBorder.Summary(node, null));
        }

        // D21: a screen reader cannot read a tooltip, so the operator's name and the tooltip's summary are also its name and help text.
        AutomationProperties.SetName(border, PlanNodeBorder.OperatorName(node));

        // Click to select + show properties
        border.MouseLeftButtonUp += Node_Click;

        // Right-click context menu
        border.ContextMenu = BuildNodeContextMenu(node);

        var stack = new StackPanel { HorizontalAlignment = HorizontalAlignment.Center };

        // Icon row: icon + optional warning/parallel indicators
        var iconRow = new StackPanel { Orientation = Orientation.Horizontal, HorizontalAlignment = HorizontalAlignment.Center };

        var icon = PlanIconMapper.GetIcon(node.IconName);
        if (icon != null)
        {
            iconRow.Children.Add(new Image
            {
                Source = icon,
                Width = 32,
                Height = 32,
                Margin = new Thickness(0, 0, 0, 2)
            });
        }

        // Warning indicator badge (orange triangle with !)
        if (node.HasWarnings)
        {
            var warnBadge = new Grid
            {
                Width = 20, Height = 20,
                Margin = new Thickness(4, 0, 0, 0),
                VerticalAlignment = VerticalAlignment.Center
            };
            warnBadge.Children.Add(new Polygon
            {
                Points = new PointCollection
                {
                    new Point(10, 0), new Point(20, 18), new Point(0, 18)
                },
                Fill = Brushes.Orange
            });
            warnBadge.Children.Add(new TextBlock
            {
                Text = "!",
                FontSize = 12,
                FontWeight = FontWeights.ExtraBold,
                Foreground = Brushes.White,
                HorizontalAlignment = HorizontalAlignment.Center,
                Margin = new Thickness(0, 3, 0, 0)
            });
            iconRow.Children.Add(warnBadge);
        }

        // Parallel indicator badge (amber circle with arrows)
        if (node.Parallel)
        {
            var parBadge = new Grid
            {
                Width = 20, Height = 20,
                Margin = new Thickness(4, 0, 0, 0),
                VerticalAlignment = VerticalAlignment.Center
            };
            parBadge.Children.Add(new Ellipse
            {
                Width = 20, Height = 20,
                Fill = new SolidColorBrush(Color.FromRgb(0xFF, 0xC1, 0x07))
            });
            parBadge.Children.Add(new TextBlock
            {
                Text = "\u21C6",
                FontSize = 12,
                FontWeight = FontWeights.Bold,
                Foreground = new SolidColorBrush(Color.FromRgb(0x33, 0x33, 0x33)),
                HorizontalAlignment = HorizontalAlignment.Center,
                VerticalAlignment = VerticalAlignment.Center
            });
            iconRow.Children.Add(parBadge);
        }

        // Nonclustered index count badge (modification operators maintaining multiple NC indexes)
        if (node.NonClusteredIndexCount > 0)
        {
            var ncBadge = new Border
            {
                Background = new SolidColorBrush(Color.FromRgb(0x6C, 0x75, 0x7D)),
                CornerRadius = new CornerRadius(4),
                Padding = new Thickness(4, 1, 4, 1),
                Margin = new Thickness(4, 0, 0, 0),
                VerticalAlignment = VerticalAlignment.Center,
                Child = new TextBlock
                {
                    Text = $"+{node.NonClusteredIndexCount} NC",
                    FontSize = 10,
                    FontWeight = FontWeights.SemiBold,
                    Foreground = Brushes.White
                }
            };
            iconRow.Children.Add(ncBadge);
        }

        stack.Children.Add(iconRow);

        // Operator name — use full name, let TextTrimming handle overflow
        stack.Children.Add(new TextBlock
        {
            Text = node.PhysicalOp,
            FontSize = 10,
            FontWeight = FontWeights.SemiBold,
            Foreground = (Brush)FindResource("ForegroundBrush"),
            TextAlignment = TextAlignment.Center,
            TextTrimming = TextTrimming.CharacterEllipsis,
            MaxWidth = PlanLayoutEngine.NodeWidth - 16,
            HorizontalAlignment = HorizontalAlignment.Center
        });

        // Cost percentage. #4629: the fixed Brushes.OrangeRed/Brushes.Orange both failed WCAG AA on
        // Light (3.44:1 / 1.97:1 on white); CriticalOrangeBrush/WarningBrush are theme resources tuned
        // per theme instead.
        var costColor = node.CostPercent >= 50 ? CriticalOrangeBrush
            : node.CostPercent >= 25 ? WarningBrush
            : (Brush)FindResource("ForegroundBrush");

        stack.Children.Add(new TextBlock
        {
            // An operator whose own cost is unknown (PerformanceStudio#741) reads "unknown" and keeps the plain
            // foreground, because its CostPercent of 0 is no measurement.
            Text = node.OperatorCostUnknown ? $"Cost: {OperatorCostNote.Unknown}" : $"Cost: {node.CostPercent}%",
            FontSize = 10,
            Foreground = costColor,
            TextAlignment = TextAlignment.Center,
            HorizontalAlignment = HorizontalAlignment.Center
        });

        // Actual plan stats: elapsed time, CPU time, and row counts
        if (node.HasActualStats)
        {
            var fgBrush = (Brush)FindResource("ForegroundBrush");

            // Elapsed time — red if >= 1 second
            var elapsedSec = node.ActualElapsedMs / 1000.0;
            var elapsedBrush = elapsedSec >= 1.0 ? CriticalOrangeBrush : fgBrush;
            stack.Children.Add(new TextBlock
            {
                Text = $"{elapsedSec:F3}s",
                FontSize = 10,
                Foreground = elapsedBrush,
                TextAlignment = TextAlignment.Center,
                HorizontalAlignment = HorizontalAlignment.Center
            });

            // CPU time — red if >= 1 second
            var cpuSec = node.ActualCPUMs / 1000.0;
            var cpuBrush = cpuSec >= 1.0 ? CriticalOrangeBrush : fgBrush;
            stack.Children.Add(new TextBlock
            {
                Text = $"CPU: {cpuSec:F3}s",
                FontSize = 9,
                Foreground = cpuBrush,
                TextAlignment = TextAlignment.Center,
                HorizontalAlignment = HorizontalAlignment.Center
            });

            // Actual rows vs EXPECTED rows (accuracy %) — orange if off by 10x+. ActualRows is a total:
            // across every execution of the operator and, in a parallel zone, across every thread.
            // EstimateRows is per execution, so the total is set against RowEstimateHelper.GetExpectedRows,
            // which multiplies the estimate by ActualExecutions only on the inner side of a Nested Loops
            // join (a real loop count there) and leaves it alone everywhere else (a thread count there,
            // which would inflate the expectation by the DOP). The brush takes its ratio from the same
            // RowEstimateHelper, so an accurate operator is never orange at any DOP (#4627).
            var accuracyRatio = RowEstimateHelper.GetRowAccuracyRatio(node);
            var rowBrush = (accuracyRatio < 0.1 || accuracyRatio > 10.0) ? CriticalOrangeBrush : fgBrush;
            stack.Children.Add(new TextBlock
            {
                // The totals as "609 of 2,983 (20%)", with just enough decimals that the numbers and the
                // percentage agree: a Key Lookup that ran 117 times for 1 row reads "1 of 1.128 (89%)".
                Text = PlanRowAccuracy.FormatActualOfExpected(node.ActualRows, RowEstimateHelper.GetExpectedRows(node)),
                FontSize = 9,
                Foreground = rowBrush,
                TextAlignment = TextAlignment.Center,
                HorizontalAlignment = HorizontalAlignment.Center,
                TextTrimming = TextTrimming.CharacterEllipsis,
                MaxWidth = PlanLayoutEngine.NodeWidth - 16
            });
        }

        // Object name — show full object name, use ellipsis for overflow
        if (!string.IsNullOrEmpty(node.ObjectName))
        {
            stack.Children.Add(new TextBlock
            {
                Text = node.FullObjectName ?? node.ObjectName,
                FontSize = 9,
                Foreground = (Brush)FindResource("ForegroundBrush"),
                TextAlignment = TextAlignment.Center,
                TextTrimming = TextTrimming.CharacterEllipsis,
                MaxWidth = PlanLayoutEngine.NodeWidth - 16,
                HorizontalAlignment = HorizontalAlignment.Center,
                ToolTip = node.FullObjectName ?? node.ObjectName
            });
        }

        // Total warning count badge on root node. #4629: was the fixed OrangeBrush (hex FFB347), 1.78:1
        // on Light's white node background — well under WCAG AA's 4.5:1 floor for text. WarningBrush
        // is the theme token Light/Dark/CoolBreeze each already tune to pass 4.5:1 on their own
        // backgrounds, so the badge keeps its orange/warning meaning in every theme.
        if (totalWarningCount > 0)
        {
            var badgeRow = new StackPanel
            {
                Orientation = Orientation.Horizontal,
                HorizontalAlignment = HorizontalAlignment.Center,
                Margin = new Thickness(0, 2, 0, 0)
            };
            badgeRow.Children.Add(new TextBlock
            {
                Text = "\u26A0",
                FontSize = 13,
                Foreground = WarningBrush,
                VerticalAlignment = VerticalAlignment.Center,
                Margin = new Thickness(0, 0, 4, 0)
            });
            badgeRow.Children.Add(new TextBlock
            {
                Text = $"{totalWarningCount} warning{(totalWarningCount == 1 ? "" : "s")}",
                FontSize = 12,
                FontWeight = FontWeights.SemiBold,
                Foreground = WarningBrush,
                VerticalAlignment = VerticalAlignment.Center
            });
            stack.Children.Add(badgeRow);
        }

        border.Child = stack;
        return border;
    }

    #endregion

    #region Edge Rendering

    private void RenderEdges(PlanNode node)
    {
        foreach (var child in node.Children)
        {
            var path = CreateElbowConnector(node, child);
            PlanCanvas.Children.Add(path);

            RenderEdges(child);
        }
    }

    private WpfPath CreateElbowConnector(PlanNode parent, PlanNode child)
    {
        var parentRight = parent.X + PlanLayoutEngine.NodeWidth;
        var parentCenterY = parent.Y + PlanLayoutEngine.GetNodeHeight(parent) / 2;
        var childLeft = child.X;
        var childCenterY = child.Y + PlanLayoutEngine.GetNodeHeight(child) / 2;

        // Arrow thickness based on row estimate (logarithmic)
        var rows = child.HasActualStats ? child.ActualRows : child.EstimateRows;
        var thickness = Math.Max(2, Math.Min(Math.Floor(Math.Log(Math.Max(1, rows))), 12));

        var midX = (parentRight + childLeft) / 2;

        var geometry = new PathGeometry();
        var figure = new PathFigure
        {
            StartPoint = new Point(parentRight, parentCenterY),
            IsClosed = false
        };
        figure.Segments.Add(new LineSegment(new Point(midX, parentCenterY), true));
        figure.Segments.Add(new LineSegment(new Point(midX, childCenterY), true));
        figure.Segments.Add(new LineSegment(new Point(childLeft, childCenterY), true));
        geometry.Figures.Add(figure);

        return new WpfPath
        {
            Data = geometry,
            Stroke = GetLinkColorBrush(child),
            StrokeThickness = thickness,
            StrokeLineJoin = PenLineJoin.Round,
            ToolTip = BuildEdgeTooltipContent(child),
            SnapsToDevicePixels = true
        };
    }

    /// <summary>
    /// Returns the brush for the edge feeding <paramref name="child"/>, colored by how far its actual
    /// row count diverged from the rows it was expected to return (#4627). The node is handed to
    /// <see cref="PlanEdgeColour"/> whole: <see cref="RowEstimateHelper"/> decides from its place in the
    /// tree whether ActualExecutions is a real loop count (Nested Loops inner side) or a parallel zone's
    /// thread count, which no caller here can judge from the numbers alone. Only actual plans get
    /// non-default colors. The pure ratio-to-tier logic lives in <see cref="PlanEdgeColour"/> so it can
    /// be pinned without WPF.
    /// </summary>
    private SolidColorBrush GetLinkColorBrush(PlanNode child)
    {
        var key = PlanEdgeColour.ForChild(child, AccuracyRatioDivergenceLimit);
        return key switch
        {
            PlanEdgeColourKey.LightOrange => EdgeLightOrangeBrush,
            PlanEdgeColourKey.FluoOrange => EdgeFluoOrangeBrush,
            PlanEdgeColourKey.FluoRed => EdgeFluoRedBrush,
            PlanEdgeColourKey.Blue => EdgeBlueBrush,
            PlanEdgeColourKey.LightBlue => EdgeLightBlueBrush,
            PlanEdgeColourKey.FluoBlue => EdgeFluoBlueBrush,
            _ => EdgeBrush,
        };
    }

    private Border BuildEdgeTooltipContent(PlanNode child)
    {
        var grid = new Grid { MinWidth = 240 };
        grid.ColumnDefinitions.Add(new ColumnDefinition { Width = new GridLength(1, GridUnitType.Star) });
        grid.ColumnDefinitions.Add(new ColumnDefinition { Width = GridLength.Auto });
        int row = 0;

        void AddRow(string label, string value)
        {
            grid.RowDefinitions.Add(new RowDefinition { Height = GridLength.Auto });
            var lbl = new TextBlock
            {
                Text = label,
                Foreground = MutedBrush,
                FontSize = 12,
                Margin = new Thickness(0, 1, 12, 1)
            };
            var val = new TextBlock
            {
                Text = value,
                Foreground = TooltipFgBrush,
                FontSize = 12,
                FontWeight = FontWeights.SemiBold,
                HorizontalAlignment = HorizontalAlignment.Right,
                Margin = new Thickness(0, 1, 0, 1)
            };
            Grid.SetRow(lbl, row);
            Grid.SetColumn(lbl, 0);
            Grid.SetRow(val, row);
            Grid.SetColumn(val, 1);
            grid.Children.Add(lbl);
            grid.Children.Add(val);
            row++;
        }

        if (child.HasActualStats)
            AddRow("Actual Number of Rows for All Executions", $"{child.ActualRows:N0}");

        AddRow("Estimated Number of Rows Per Execution", MetricFormatter.FormatEstimatedRows(child.EstimateRows));

        var estimatedRowsAllExec = child.EstimateRows * EstimatedExecutions(child);
        AddRow("Estimated Number of Rows for All Executions", MetricFormatter.FormatEstimatedRows(estimatedRowsAllExec));

        if (child.EstimatedRowSize > 0)
        {
            AddRow("Estimated Row Size", FormatBytes(child.EstimatedRowSize));
            var dataSize = estimatedRowsAllExec * child.EstimatedRowSize;
            AddRow("Estimated Data Size", FormatBytes(dataSize));
        }

        return new Border
        {
            Background = TooltipBgBrush,
            BorderBrush = TooltipBorderBrush,
            BorderThickness = new Thickness(1),
            Padding = new Thickness(10, 6, 10, 6),
            CornerRadius = new CornerRadius(4),
            Child = grid
        };
    }

    private static string FormatBytes(double bytes)
    {
        if (bytes < 1024) return $"{bytes:N0} B";
        if (bytes < 1024 * 1024) return $"{bytes / 1024:N0} KB";
        if (bytes < 1024L * 1024 * 1024) return $"{bytes / (1024 * 1024):N0} MB";
        return $"{bytes / (1024L * 1024 * 1024):N1} GB";
    }

    /// <summary>
    /// Turns a warning header into a link to the operator it came from (#4534), when the warning
    /// knows one. Findings with no operator origin are left as plain text rather than given a link
    /// that would go somewhere arbitrary, because a reader would believe it.
    /// </summary>
    private void AttachOriginNavigation(TextBlock header, string headerText, List<int> originNodeIds)
    {
        var nav = PlanWarningDisplay.OriginNavigationText(originNodeIds);
        if (nav == null)
            return;

        header.Text = headerText + nav.Value.Suffix;
        header.Cursor = Cursors.Hand;
        /* Text with no background only hit-tests the pixels its glyphs drew, so both the hand cursor
           and the click below would die in the gaps between words. This is a navigation target; it
           needs the whole line to be clickable. */
        header.Background = Brushes.Transparent;
        ToolTipService.SetToolTip(header, nav.Value.Tooltip);

        header.MouseLeftButtonDown += (_, e) =>
        {
            if (TryNavigateToNode(originNodeIds[0]))
                e.Handled = true;
        };
    }

    #endregion
}
