/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text;

namespace PerformanceMonitor.PlanAnalysis;

/// <summary>
/// One row of the properties panel, with what the filter box and the copy menu work from. The panel is
/// raw WPF controls with no bindings, so the text is recorded while the panel builds. Lives here, not in
/// <c>PerformanceMonitor.Ui</c> (net10.0-windows-only), so tests can pin the filter match and copy text.
/// </summary>
public sealed class PropertyRow
{
    public string Label { get; init; } = "";
    public string Value { get; init; } = "";
    public bool IsCode { get; init; }

    /// <summary>
    /// Plain text for rows that are not a label/value pair (the per-thread breakdown, a warning entry).
    /// Null for ordinary rows, which the copy menu renders from <see cref="Label"/> and <see cref="Value"/>.
    /// </summary>
    public string? BlockText { get; init; }

    /// <summary>What the filter box matches against, case-insensitively.</summary>
    public string SearchText { get; init; } = "";

    /// <summary>What "Copy value" hands back.</summary>
    public string CopyValue => BlockText ?? Value;

    /// <summary>What "Copy name and value" hands back.</summary>
    public string CopyLabelAndValue => BlockText
        ?? (string.IsNullOrEmpty(Label) ? Value : $"{Label}: {Value}");
}

/// <summary>One section of the properties panel: a title and the rows filed under it.</summary>
public sealed class PropertySection
{
    public string Title { get; init; } = "";
    public List<PropertyRow> Rows { get; } = new();
}

/// <summary>
/// Pure filter-match and copy-text logic for the properties panel, shared by the Darling Viewer and Lite.
/// Mirrors PerformanceStudio's panel: case-insensitive filter on label+value, a section whose title
/// matches keeps every row, an empty section hides, same "Copy all properties" layout and width clamp.
/// </summary>
public static class PropertyRows
{
    /// <summary>The width the panel opens to when nothing has been remembered yet.</summary>
    public const double DefaultPropertiesWidth = 380;

    /// <summary>The narrowest the panel can be dragged to while open.</summary>
    public const double MinPropertiesWidth = 280;

    /// <summary>The widest the panel can be dragged to while open.</summary>
    public const double MaxPropertiesWidth = 800;

    /// <summary>Clamps a remembered/dragged width to the panel's open-state bounds.</summary>
    public static double ClampWidth(double width) =>
        Math.Clamp(width, MinPropertiesWidth, MaxPropertiesWidth);

    /// <summary>
    /// True when a section's own title matches the filter (case-insensitive), so typing a section name keeps
    /// every row under it visible.
    /// </summary>
    public static bool SectionTitleMatches(string sectionTitle, string filter) =>
        filter.Length == 0 || sectionTitle.Contains(filter, StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// True when a row should stay visible: either its section's title already matched (see
    /// <see cref="SectionTitleMatches"/>), or the row's own label+value text does.
    /// </summary>
    public static bool RowMatches(PropertyRow row, string filter, bool sectionTitleMatches) =>
        sectionTitleMatches || row.SearchText.Contains(filter, StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// True when a section with this visible-row count stays visible. A section with no rows is always
    /// hidden, since some sections build empty depending on the node.
    /// </summary>
    public static bool SectionVisible(int visibleRowCount) => visibleRowCount > 0;

    /// <summary>
    /// The name of a statement's <c>StatementParameterizationType</c>, the code the engine also records in
    /// <c>sys.query_store_query.query_parameterization_type</c>: 0 None, 1 User, 2 Simple, 3 Forced. An
    /// unknown code shows as its number.
    /// A 0 reads "Not recorded", not "None": the engine writes 0 for a parameterized statement whenever the
    /// database's Query Store is not READ_WRITE. When every parameter name is numbered (<c>@1</c>, <c>@2</c>)
    /// a hint follows naming both readings, because simple parameterization numbers from <c>@1</c> and forced
    /// from <c>@0</c>, but a prepared statement with numbered names gives the same plan XML.
    /// </summary>
    public static string ParameterizationTypeName(int code, IEnumerable<string> parameterNames) => code switch
    {
        0 => "Not recorded" + NumberedParameterHint(parameterNames),
        1 => "User",
        2 => "Simple",
        3 => "Forced",
        _ => code.ToString(CultureInfo.InvariantCulture),
    };

    private static string NumberedParameterHint(IEnumerable<string> parameterNames)
    {
        var names = parameterNames.ToList();
        if (names.Count == 0 || !names.All(IsNumberedParameter))
            return "";
        return names.Contains("@0")
            ? " (parameters numbered from @0: forced parameterization or a prepared statement)"
            : " (parameters numbered from @1: simple parameterization or a prepared statement)";
    }

    private static bool IsNumberedParameter(string name) =>
        name.Length > 1 && name[0] == '@' && name.Skip(1).All(char.IsAsciiDigit);

    /// <summary>
    /// The whole panel as plain text for "Copy all properties": the header, then each section title with
    /// "  Label: Value" beneath it. Code values and block rows go out verbatim on their own lines so a
    /// predicate or CREATE INDEX statement stays pasteable. Sections with no rows are skipped.
    /// </summary>
    public static string BuildPropertiesText(
        string header, string subHeader, IReadOnlyList<PropertySection> sections)
    {
        var text = new StringBuilder();
        text.AppendLine(header);
        if (!string.IsNullOrEmpty(subHeader))
            text.AppendLine(subHeader);

        foreach (var section in sections)
        {
            if (section.Rows.Count == 0) continue;

            text.AppendLine();
            text.AppendLine(section.Title);
            foreach (var row in section.Rows)
            {
                if (row.BlockText != null)
                {
                    text.AppendLine(row.BlockText);
                }
                else if (row.IsCode)
                {
                    if (!string.IsNullOrEmpty(row.Label))
                        text.Append("  ").Append(row.Label).AppendLine(":");
                    text.AppendLine(row.Value);
                }
                else
                {
                    text.Append("  ").Append(row.Label).Append(": ").AppendLine(row.Value);
                }
            }
        }

        return text.ToString().TrimEnd();
    }
}
