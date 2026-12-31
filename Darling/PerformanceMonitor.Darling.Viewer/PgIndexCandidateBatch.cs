/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using PerformanceMonitor.Darling.Analysis;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// #12277 part C: one ranked index candidate in the Viewer's "Index candidates" panel, with the checkbox that picks it for
/// <c>test_hypothetical_indexes</c>. The row owns its own enabled state so the grid binds to it: the eleventh tick is disabled, not refused afterwards.
/// </summary>
public sealed class PgIndexCandidateRow : INotifyPropertyChanged
{
    private readonly Action _changed;
    private bool _isChecked;
    private bool _canCheck = true;
    private string _checkTooltip = string.Empty;

    internal PgIndexCandidateRow(PgIndexCandidates.Candidate candidate, int rank, Action changed)
    {
        Candidate = candidate;
        Rank = rank;
        _changed = changed;
    }

    public event PropertyChangedEventHandler? PropertyChanged;

    public PgIndexCandidates.Candidate Candidate { get; }

    public int Rank { get; }

    public string Database => Candidate.Database;

    public string Table => Candidate.Schema + "." + Candidate.Table;

    public string Columns => string.Join(", ", Candidate.Columns);

    public string CreateStatement => Candidate.CreateStatement;

    public string Sources => string.Join(", ", Candidate.Sources.Select(s => s == PgIndexCandidates.SourceForeignKey ? "foreign key" : s));

    /// <summary>How the candidate compares with the table's stored indexes, in the words of the web page's <c>OVERLAP_TEXT</c>, then the index it names.</summary>
    public string Overlap
    {
        get
        {
            var words = Candidate.Overlap.Kind switch
            {
                PgIndexCandidates.OverlapNone => "No existing index overlaps it",
                PgIndexCandidates.OverlapSame => "An existing index has the same columns",
                PgIndexCandidates.OverlapCoveredBy => "An existing index already covers it",
                PgIndexCandidates.OverlapCovers => "It would cover an existing index",
                PgIndexCandidates.OverlapUnknown => "Not known: no stored index rows for this table",
                var other => other,
            };
            return string.IsNullOrEmpty(Candidate.Overlap.Index) ? words : words + ": " + Candidate.Overlap.Index;
        }
    }

    /// <summary>Sampled statements that name the candidate. Blank, never 0, for a foreign key candidate no predicate named.</summary>
    public string StatementCount => Candidate.QueriesServed.Count == 0 ? string.Empty : Candidate.QueriesServed.Count.ToString("N0", CultureInfo.CurrentCulture);

    public string RowsFiltered => Candidate.RowsFiltered is { } r ? r.ToString("N0", CultureInfo.CurrentCulture) : string.Empty;

    /* #12345 The two columns above are formatted text, so a header click would sort them as text (9 above 10,000). The grid's SortMemberPath names these numbers. A blank cell is null and sorts together. */
    public int? StatementCountValue => Candidate.QueriesServed.Count == 0 ? null : Candidate.QueriesServed.Count;

    public long? RowsFilteredValue => Candidate.RowsFiltered;

    public bool IsChecked
    {
        get => _isChecked;
        set
        {
            if (_isChecked == value)
            {
                return;
            }

            _isChecked = value;
            PropertyChanged?.Invoke(this, new PropertyChangedEventArgs(nameof(IsChecked)));
            _changed();
        }
    }

    public bool CanCheck => _canCheck;

    public string CheckTooltip => _checkTooltip;

    internal void SetEnabled(bool canCheck, string tooltip)
    {
        if (_canCheck != canCheck)
        {
            _canCheck = canCheck;
            PropertyChanged?.Invoke(this, new PropertyChangedEventArgs(nameof(CanCheck)));
        }

        if (_checkTooltip != tooltip)
        {
            _checkTooltip = tooltip;
            PropertyChanged?.Invoke(this, new PropertyChangedEventArgs(nameof(CheckTooltip)));
        }
    }
}

/// <summary>
/// The ticks of the candidate grid and the one request they make. The batch command takes at most <see cref="MaxChecked"/> candidates of ONE
/// database, each with at least one queryid, so a row that would break any of those is disabled with the reason as its tooltip.
/// </summary>
public sealed class PgIndexCandidateSelection
{
    /// <summary>The most candidates one <c>test_hypothetical_indexes</c> command checks (<c>HypotheticalIndexBatchRequest.MaxCandidates</c>).</summary>
    public const int MaxChecked = 10;

    /// <summary>The most queryids one candidate sends (<c>HypotheticalIndexBatchRequest.MaxStatementsPerCandidate</c>): the first, most-sampled ones.</summary>
    public const int MaxStatementsPerCandidate = 5;

    public const string AtMostText = "At most 10 at once";

    public const string OneDatabaseText = "One database at a time: a check signs in to a single database";

    public const string NoStatementText = "No sampled statement names this candidate (it came from a foreign key), so there is nothing to plan";

    public const string NothingCheckedText = "Tick at least one candidate first.";

    /// <summary>
    /// How long the Viewer waits for the batch (#12336). The service's worst case is 275 s from the claim, and the command
    /// lease (<c>DarlingCommandExecutor.StaleCommandTimeout</c>, 300 s) reclaims it after that. 285 s ends 15 s before the
    /// lease, so giving up does not race the reclaim.
    /// </summary>
    public static readonly TimeSpan CommandTimeout = TimeSpan.FromSeconds(285);

    private readonly List<PgIndexCandidateRow> _rows = [];
    private string? _loginReason;

    /// <param name="ranked">The candidates in rank order.</param>
    /// <param name="loginReason">Why the check cannot run (no login), or null when it can. The button is disabled with this text.</param>
    public PgIndexCandidateSelection(IEnumerable<PgIndexCandidates.Candidate> ranked, string? loginReason)
    {
        _loginReason = loginReason;
        var rank = 0;
        foreach (var candidate in ranked)
        {
            _rows.Add(new PgIndexCandidateRow(candidate, ++rank, Refresh));
        }

        Refresh();
    }

    /// <summary>Raised after a tick changes and the rows are recomputed, so the button follows.</summary>
    public event Action? Changed;

    public IReadOnlyList<PgIndexCandidateRow> Rows => _rows;

    public IReadOnlyList<PgIndexCandidateRow> Checked => _rows.Where(r => r.IsChecked).ToList();

    /// <summary>Why "Check selected" is disabled, or null when it can run: the missing login first, then no tick.</summary>
    public string? DisabledReason => _loginReason ?? (Checked.Count == 0 ? NothingCheckedText : null);

    public bool CanRun => DisabledReason is null;

    internal void SetLoginReason(string? loginReason) => _loginReason = loginReason;

    /// <summary>Recomputes which unticked rows may still be ticked.</summary>
    public void Refresh()
    {
        var ticked = Checked;
        var database = ticked.Count > 0 ? ticked[0].Database : null;

        foreach (var row in _rows)
        {
            if (row.IsChecked)
            {
                row.SetEnabled(true, string.Empty);
            }
            else if (row.Candidate.QueriesServed.Count == 0)
            {
                row.SetEnabled(false, NoStatementText);
            }
            else if (ticked.Count >= MaxChecked)
            {
                row.SetEnabled(false, AtMostText);
            }
            else if (database is not null && !string.Equals(row.Database, database, StringComparison.Ordinal))
            {
                row.SetEnabled(false, OneDatabaseText);
            }
            else
            {
                row.SetEnabled(true, string.Empty);
            }
        }

        Changed?.Invoke();
    }

    /// <summary>The <c>args_json</c> of <c>test_hypothetical_indexes</c> for the ticked rows, in rank order. Queryids are strings: they are signed 64-bit and a JSON number would round.</summary>
    public string BuildArgs()
    {
        var ticked = Checked;
        return JsonSerializer.Serialize(new
        {
            databaseName = ticked.Count > 0 ? ticked[0].Database : null,
            candidates = ticked.Select(r => new
            {
                createStatement = r.CreateStatement,
                queryIds = r.Candidate.QueriesServed
                    .Take(MaxStatementsPerCandidate)
                    .Select(q => q.QueryId.ToString(CultureInfo.InvariantCulture))
                    .ToList(),
            }).ToList(),
        });
    }
}

/// <summary>One statement line under a checked candidate.</summary>
/// <remarks>#12345 CostBeforeValue and CostAfterValue are the numbers behind the two cost texts, for the grid's SortMemberPath. Null where the text is blank.</remarks>
public sealed record PgIndexCandidateStatementLine(
    string QueryId, string Status, string CostBefore, string CostAfter, string UsesIndex, string Reason, double? CostBeforeValue, double? CostAfterValue);

/// <summary>One checked candidate in the results grid. Costs and saving are blank text, never 0, when the service gave none.</summary>
public sealed record PgIndexCandidateResultRow(
    string CreateStatement, string StatusCode, string Status, string Reason, string CostBefore, string CostAfter, string SavingText,
    double? SavingPct, double? CostBeforeValue, double? CostAfterValue, IReadOnlyList<PgIndexCandidateStatementLine> Statements);

/// <summary>Turns the <c>test_hypothetical_indexes</c> result into the rows of the results grid.</summary>
public static class PgIndexCandidateResults
{
    public const string BudgetText = "not checked: the time budget ran out, check it again on its own";

    /// <summary>The candidate status in plain words. An unknown word is shown as it came rather than guessed at.</summary>
    public static string StatusText(string? code) => code switch
    {
        "checked" => "checked, the planner uses it",
        "not_used" => "checked, the planner does not use it",
        "unplannable" => "could not be planned",
        "refused" => "refused",
        "budget" => BudgetText,
        null or "" => "no status",
        _ => code,
    };

    /// <summary>The rows of one result, best saving first and a candidate with no saving last. Empty for a result that is not the batch shape.</summary>
    public static List<PgIndexCandidateResultRow> Parse(string? resultJson)
    {
        var rows = new List<PgIndexCandidateResultRow>();
        if (string.IsNullOrWhiteSpace(resultJson))
        {
            return rows;
        }

        try
        {
            using var document = JsonDocument.Parse(resultJson);
            if (!document.RootElement.TryGetProperty("candidates", out var candidates) || candidates.ValueKind != JsonValueKind.Array)
            {
                return rows;
            }

            foreach (var candidate in candidates.EnumerateArray())
            {
                var code = Text(candidate, "status");
                var before = Number(candidate, "cost_before");
                var after = Number(candidate, "cost_after");
                var saving = Number(candidate, "saving_pct");
                var bothCosts = before is not null && after is not null;

                var lines = new List<PgIndexCandidateStatementLine>();
                if (candidate.TryGetProperty("statements", out var statements) && statements.ValueKind == JsonValueKind.Array)
                {
                    foreach (var statement in statements.EnumerateArray())
                    {
                        var lineBefore = Number(statement, "cost_before");
                        var lineAfter = Number(statement, "cost_after");
                        var lineBoth = lineBefore is not null && lineAfter is not null;
                        lines.Add(new PgIndexCandidateStatementLine(
                            Text(statement, "queryid") ?? string.Empty,
                            Text(statement, "status") ?? string.Empty,
                            lineBoth ? Cost(lineBefore) : string.Empty,
                            lineBoth ? Cost(lineAfter) : string.Empty,
                            lineBoth && statement.TryGetProperty("uses_index", out var uses) && uses.ValueKind is JsonValueKind.True or JsonValueKind.False
                                ? (uses.GetBoolean() ? "yes" : "no")
                                : string.Empty,
                            Text(statement, "reason") ?? string.Empty,
                            lineBoth ? lineBefore : null,
                            lineBoth ? lineAfter : null));
                    }
                }

                var shownSaving = bothCosts ? saving : null;
                rows.Add(new PgIndexCandidateResultRow(
                    Text(candidate, "create_statement") ?? string.Empty,
                    code ?? string.Empty,
                    StatusText(code),
                    code == "budget" ? string.Empty : Text(candidate, "reason") ?? string.Empty,
                    bothCosts ? Cost(before) : string.Empty,
                    bothCosts ? Cost(after) : string.Empty,
                    shownSaving is { } s ? s.ToString("N1", CultureInfo.CurrentCulture) : string.Empty,
                    shownSaving,
                    bothCosts ? before : null,
                    bothCosts ? after : null,
                    lines));
            }
        }
        catch (JsonException)
        {
            return [];
        }

        /* Saving descending with NULLs last. OrderBy is stable, so candidates with equal or no saving keep the order they were sent in (rank order). */
        return rows
            .OrderBy(r => r.SavingPct is null ? 1 : 0)
            .ThenByDescending(r => r.SavingPct ?? 0d)
            .ToList();
    }

    private static string Cost(double? value) => value is { } v ? v.ToString("N2", CultureInfo.CurrentCulture) : string.Empty;

    private static string? Text(JsonElement element, string name) =>
        element.TryGetProperty(name, out var value) && value.ValueKind == JsonValueKind.String ? value.GetString() : null;

    private static double? Number(JsonElement element, string name) =>
        element.TryGetProperty(name, out var value) && value.ValueKind == JsonValueKind.Number && value.TryGetDouble(out var number) ? number : null;
}
