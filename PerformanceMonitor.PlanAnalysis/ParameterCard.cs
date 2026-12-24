/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.RegularExpressions;

namespace PerformanceMonitor.PlanAnalysis;

/// <summary>
/// The Plan Insights strip's Parameters card: columns to show, each parameter's row text and whether its runtime value
/// looks sniffed, and the annotation lines below the table. A pure function (matching PerformanceStudio dev's
/// <c>PlanViewerControl.Parameters.cs</c>, erikdarlingdata/PerformanceStudio@85492a1) because the viewer control is
/// Windows-only.
/// </summary>
public static partial class ParameterCard
{
    /// <summary>The card's header text: "Parameters" when there are none, else "Parameters (N)".</summary>
    public static string HeaderText(int parameterCount) =>
        parameterCount == 0 ? "Parameters" : $"Parameters ({parameterCount})";

    /// <summary>
    /// Which value columns the card shows. Name and Data Type always, Compiled and/or Runtime only when a parameter
    /// carries that value (PerformanceStudio's grid layout). With neither, PerformanceStudio shows one "Value" column.
    /// That cannot arise from PM's model (no <see cref="PlanParameter"/> rows is the separate "no parameters" state), and
    /// the flags are kept for parity.
    /// </summary>
    public static ParameterCardColumns Columns(
        IReadOnlyList<PlanParameter> parameters, IReadOnlySet<string>? givenUnknown = null)
    {
        var hasCompiled = parameters.Any(p => p.CompiledValue != null || givenUnknown?.Contains(p.Name) == true);
        var hasRuntime = parameters.Any(p => p.RuntimeValue != null);
        return new ParameterCardColumns(
            ShowCompiled: hasCompiled || !hasRuntime,
            ShowRuntime: hasRuntime,
            CompiledHeaderText: hasCompiled ? "Compiled" : "Value");
    }

    /// <summary>The parameters <c>OPTIMIZE FOR</c> gives <c>UNKNOWN</c>, by list or for all of them.</summary>
    public static IReadOnlySet<string> ParametersGivenUnknown(
        IReadOnlyList<PlanParameter> parameters, string statementText, string maskedStatementText)
    {
        var named = VariableReferenceScanner.OptimizeForUnknownNames(maskedStatementText)
            .ToHashSet(StringComparer.OrdinalIgnoreCase);
        var all = CoversAllWithUnknown(statementText, maskedStatementText);
        return parameters.Select(p => p.Name).Where(n => all || named.Contains(n))
            .ToHashSet(StringComparer.OrdinalIgnoreCase);
    }

    // #579 (mirrored via #4524's masked-text read): the phrase inside a string literal or a comment is not a hint.
    private static bool CoversAllWithUnknown(string statementText, string maskedStatementText) =>
        statementText.Contains("OPTIMIZE", StringComparison.OrdinalIgnoreCase)
        && PlanRegex.IsMatch(OptimizeForUnknownRegExp(), maskedStatementText, "OPTIMIZE FOR UNKNOWN in the parameter card");

    /// <summary>
    /// One parameter's row: its compiled-value text ("" when every compiled value is null, else "?" for a parameter
    /// missing its own, and "UNKNOWN" for one the hint gives UNKNOWN), its runtime-value text, and whether the runtime value looks sniffed (present and different
    /// from a present compiled value), as PerformanceStudio's <c>sniffed</c> flag.
    /// </summary>
    public static ParameterCardRow Row(PlanParameter parameter, bool allCompiledNull, bool givenUnknown = false)
    {
        var compiled = parameter.CompiledValue ?? (givenUnknown ? "UNKNOWN" : null);
        var compiledText = compiled ?? (allCompiledNull ? "" : "?");
        var compiledIsMissing = compiled == null && !allCompiledNull;
        var runtimeText = parameter.RuntimeValue ?? "";
        var sniffed = parameter.RuntimeValue != null
            && parameter.CompiledValue != null
            && parameter.RuntimeValue != parameter.CompiledValue;

        return new ParameterCardRow(
            Name: parameter.Name,
            DataType: parameter.DataType,
            CompiledText: compiledText,
            CompiledIsMissing: compiledIsMissing,
            RuntimeText: runtimeText,
            Sniffed: sniffed);
    }

    /// <summary>The note a runtime cell carries when its value differs from the compiled one.</summary>
    public const string SniffedNote = "Runtime value differs from compiled: possible parameter sniffing";

    /// <summary>
    /// The tooltip of one Compiled or Runtime cell. A trimmed cell carries its whole value, a sniffed runtime cell its
    /// value then <see cref="SniffedNote"/>, and a cell shown whole and not sniffed carries nothing.
    /// </summary>
    public static string? ValueCellTooltip(string text, bool sniffed, bool trimmed)
    {
        if (sniffed)
            return text.Length == 0 ? SniffedNote : text + Environment.NewLine + SniffedNote;
        return trimmed && text.Length > 0 ? text : null;
    }

    /// <summary>
    /// The annotation lines below the table (or in place of it when there are no parameters), in PerformanceStudio's
    /// order: the no-parameters/local-variables state or the all-compiled-null cause (OPTIMIZE FOR UNKNOWN,
    /// OPTION(RECOMPILE), or neither), then unresolved variables. <paramref name="maskedStatementText"/> must have
    /// comments and string literals blanked (<see cref="PlanAnalyzer.MaskCommentsAndLiterals"/>, #4524) so a hint
    /// inside either does not count as code. A name that a procedure header in <paramref name="statementText"/> declares
    /// is a parameter, so neither variable line lists it (#12920).
    /// </summary>
    public static List<ParameterCardAnnotation> Annotations(
        IReadOnlyList<PlanParameter> parameters,
        string statementText,
        string maskedStatementText,
        IReadOnlyCollection<string> unresolvedVariables)
    {
        var annotations = new List<ParameterCardAnnotation>();

        // Both OPTIMIZE FOR checks run on the masked text (#579).
        var allUnknown = CoversAllWithUnknown(statementText, maskedStatementText);
        var namedUnknown = VariableReferenceScanner.OptimizeForUnknownNames(maskedStatementText);
        bool IsNamed(string name) => namedUnknown.Contains(name, StringComparer.OrdinalIgnoreCase);

        var headerNames = VariableReferenceScanner.HeaderDeclaredNames(statementText)
            .ToHashSet(StringComparer.OrdinalIgnoreCase);

        if (parameters.Count == 0)
        {
            // A plan can write no parameter list at all when every value is UNKNOWN.
            var given = unresolvedVariables.Where(n => allUnknown || IsNamed(n)).ToList();
            if (given.Count > 0)
                annotations.Add(OptimizeForUnknownNote(given));

            var unexplained = unresolvedVariables.Except(given).Where(n => !headerNames.Contains(n)).ToList();
            if (unexplained.Count > 0)
            {
                annotations.Add(new ParameterCardAnnotation(
                    $"Local variables detected ({string.Join(", ", unexplained)}): values not captured in plan XML",
                    ParameterCardAnnotationTone.Warning));
            }
            return annotations;
        }

        if (namedUnknown.Count > 0)
            annotations.Add(OptimizeForUnknownNote(namedUnknown));

        // A parameter the hint names has no compiled value for that reason, so only the others are left to explain.
        var allCompiledNull = parameters.All(p => p.CompiledValue == null);
        if (allCompiledNull && parameters.Any(p => !IsNamed(p.Name)))
        {
            /* #7898: RECOMPILE is named only when the statement carries it. Compiled values are also absent
               when the plan was captured without them, and the card says so rather than naming a hint the
               statement does not have. */
            var hasRecompile = maskedStatementText.Contains("RECOMPILE", StringComparison.OrdinalIgnoreCase);

            annotations.Add(allUnknown
                ? OptimizeForUnknownNote([])
                : hasRecompile
                    ? new ParameterCardAnnotation(
                        "OPTION(RECOMPILE): parameter values embedded as literals, not sniffed",
                        ParameterCardAnnotationTone.Warning)
                    : new ParameterCardAnnotation(
                        "Parameter values not captured in the plan: no compiled values, so the values the optimizer sniffed are not known",
                        ParameterCardAnnotationTone.Warning));
        }

        var missing = unresolvedVariables.Where(n => !headerNames.Contains(n)).ToList();
        if (missing.Count > 0)
        {
            annotations.Add(new ParameterCardAnnotation(
                $"Unresolved variables: {string.Join(", ", missing)}, not in parameter list",
                ParameterCardAnnotationTone.Warning));
        }

        return annotations;
    }

    /// <summary>The note for the variables <c>OPTIMIZE FOR</c> gives <c>UNKNOWN</c>. No names means the hint covers all.</summary>
    private static ParameterCardAnnotation OptimizeForUnknownNote(List<string> named)
    {
        var on = named.Count == 0 ? "" : $" on {string.Join(", ", named)}";
        var sniffed = named.Count == 1 ? "a sniffed value" : "sniffed values";
        return new ParameterCardAnnotation(
            $"OPTIMIZE FOR UNKNOWN{on}: optimizer used average density estimates instead of {sniffed}",
            ParameterCardAnnotationTone.Accent);
    }

    /// <summary>
    /// <c>@variable</c> references in <paramref name="queryText"/> that are not in the statement's parameter list, not a
    /// <c>@@</c> system variable, and not a table variable name found under <paramref name="rootNode"/> (a table
    /// variable read shows in the text as an ordinary <c>@name</c>), as PerformanceStudio's
    /// <c>FindUnresolvedVariables</c>. References come from <see cref="VariableReferenceScanner.ScanReads"/>, so a name
    /// inside a literal, comment, quoted identifier or bracketed name is not one, nor is a name only assigned to.
    /// </summary>
    public static List<string> FindUnresolvedVariables(
        string queryText, IReadOnlyList<PlanParameter> parameters, PlanNode? rootNode = null)
    {
        var unresolved = new List<string>();
        if (string.IsNullOrEmpty(queryText))
            return unresolved;

        var extractedNames = new HashSet<string>(
            parameters.Select(p => p.Name), StringComparer.OrdinalIgnoreCase);

        var tableVarNames = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        if (rootNode != null)
            CollectTableVariableNames(rootNode, tableVarNames);

        var seenVars = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        foreach (var varName in VariableReferenceScanner.ScanReads(queryText))
        {
            if (seenVars.Contains(varName) || extractedNames.Contains(varName))
                continue;
            if (varName.StartsWith("@@", StringComparison.OrdinalIgnoreCase))
                continue;
            if (tableVarNames.Contains(varName))
                continue;

            seenVars.Add(varName);
            unresolved.Add(varName);
        }

        return unresolved;
    }

    private static void CollectTableVariableNames(PlanNode node, HashSet<string> names)
    {
        if (!string.IsNullOrEmpty(node.ObjectName) && node.ObjectName.StartsWith('@'))
        {
            // ObjectName is like "@t.c" — extract the table variable name "@t".
            var dotIdx = node.ObjectName.IndexOf('.');
            var tvName = dotIdx > 0 ? node.ObjectName[..dotIdx] : node.ObjectName;
            names.Add(tvName);
        }
        foreach (var child in node.Children)
            CollectTableVariableNames(child, names);
    }

    [GeneratedRegex(@"OPTIMIZE\s+FOR\s+UNKNOWN", RegexOptions.IgnoreCase, matchTimeoutMilliseconds: PlanRegex.TimeoutMilliseconds)]
    private static partial Regex OptimizeForUnknownRegExp();
}

/// <summary>Which value columns the Parameters card shows, and the compiled column's header text.</summary>
public readonly record struct ParameterCardColumns(bool ShowCompiled, bool ShowRuntime, string CompiledHeaderText);

/// <summary>One parameter's display row in the Parameters card's grid.</summary>
public readonly record struct ParameterCardRow(
    string Name, string DataType, string CompiledText, bool CompiledIsMissing, string RuntimeText, bool Sniffed);

/// <summary>The tone (brush) of one Parameters card annotation line, mirroring PerformanceStudio's brush keys.</summary>
public enum ParameterCardAnnotationTone
{
    Warning,
    Accent,
}

/// <summary>One annotation line shown below the Parameters card's table.</summary>
public readonly record struct ParameterCardAnnotation(string Text, ParameterCardAnnotationTone Tone);
