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
using System.Text.Json.Nodes;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>The scope the form offers: every server, a set of servers, or the members of a fleet tag.</summary>
public enum AlertRuleScopeKind
{
    All,
    Servers,
    Tag,
}

/// <summary>
/// What the edit form holds, as the text the user typed. Numbers stay text until <see cref="AlertRuleEditorModel.TryBuild"/>, so a
/// blank box means "not set" and a bad one is refused by name.
/// </summary>
public sealed record AlertRuleForm(
    string MeasureKey,
    string? Aggregate,
    string? Unit,
    string Hours,
    string Op,
    string Warn,
    string Critical,
    string Lower,
    string Upper,
    string CriticalLower,
    string CriticalUpper,
    string BreachSamples,
    string ClearSamples,
    AlertRuleScopeKind Scope,
    IReadOnlyList<string> Servers,
    int? TagId,
    string IntervalSeconds = "")
{
    /// <summary>The saved rule's scope entries as the form shows them, null when it shows them as saved. A grouped rule compares its
    /// scope with these, so a display name shown as its stored name is not read as a change (#13492).</summary>
    public IReadOnlyList<string>? LoadedServers { get; init; }
}

/// <summary>One line of the form's server list: the stored name a rule saves and the text shown for it.</summary>
public sealed record AlertRuleServerChoice(string StoredName, string Label);

/// <summary>
/// The rule edit form's logic, kept out of the dialog so a test can drive it. It hands the definition JSON the web editor
/// posts to <see cref="CustomAlertRuleDefinition.TryParse"/>, the authority <c>/api/alerts/validate</c> uses, so Validate
/// says what the web says. A rule being edited keeps every key this form does not own.
/// </summary>
public static class AlertRuleEditorModel
{
    /// <summary>The operators the form offers, as the definition's wire names.</summary>
    public static readonly IReadOnlyList<string> Ops = new[] { "gt", "ge", "lt", "le", "between", "outside" };

    /// <summary>The form's server list: every server under its display name, with the stored name beside a display name that several
    /// servers share, then each scope entry that names no server (#13492).</summary>
    internal static IReadOnlyList<AlertRuleServerChoice> ServerChoices(IReadOnlyList<RegisteredServer> servers, IReadOnlyList<string> scope)
    {
        var known = servers
            .Select(s => new AlertRuleServerChoice(s.ServerName, ServerLabel(servers, s)))
            .OrderBy(c => c.Label, StringComparer.OrdinalIgnoreCase);
        var unknown = scope
            .Where(entry => ServerNameMatcher.StoredNameOf(servers, entry) is null)
            .Distinct(StringComparer.Ordinal)
            .Select(entry => new AlertRuleServerChoice(entry, UnknownServerLabel(entry)));
        return known.Concat(unknown).ToList();
    }

    /// <summary>The scope entries as stored names. One that names no server, or several, stays as saved.</summary>
    internal static IReadOnlyList<string> StoredServers(IReadOnlyList<RegisteredServer> servers, IReadOnlyList<string> scope) =>
        scope.Select(entry => ServerNameMatcher.StoredNameOf(servers, entry) ?? entry).Distinct(StringComparer.Ordinal).ToList();

    /// <summary>The rule list's Scope text for a servers scope: display names, and a mark on each entry that names no server.</summary>
    internal static string DescribeServers(IReadOnlyList<RegisteredServer> servers, IReadOnlyList<string> scope) =>
        string.Join(", ", StoredServers(servers, scope).Select(name =>
            servers.FirstOrDefault(s => string.Equals(s.ServerName, name, StringComparison.Ordinal)) is { } server
                ? ServerLabel(servers, server)
                : UnknownServerLabel(name)));

    private static string UnknownServerLabel(string entry) => $"{entry} (unknown server)";

    private static string ServerLabel(IReadOnlyList<RegisteredServer> servers, RegisteredServer server) =>
        string.IsNullOrWhiteSpace(server.DisplayName) ? server.ServerName
        : servers.Count(s => string.Equals(s.DisplayName, server.DisplayName, StringComparison.OrdinalIgnoreCase)) > 1
            ? $"{server.DisplayName} ({server.ServerName})"
            : server.DisplayName;

    /// <summary>True for the two band operators, which take lower and upper bounds instead of a warning and critical bar.</summary>
    public static bool IsRangeOp(string op) => op is "between" or "outside";

    /// <summary>The measures a rule may name, from the compose catalog. Ordered by category then name; nothing is copied, so a measure the catalog adds appears here.</summary>
    public static IReadOnlyList<ComposeMeasure> Measures { get; } =
        MeasureCatalog.Measures.OrderBy(m => m.Category, StringComparer.Ordinal).ThenBy(m => m.DisplayName, StringComparer.Ordinal).ToList();

    public static string MeasureLabel(ComposeMeasure m) => $"{m.Category}: {m.DisplayName} ({m.SourceTable})";

    /// <summary>The aggregates the measure accepts, as wire names. A ratio has none (the catalog fixes it).</summary>
    public static IReadOnlyList<string> AggregatesFor(ComposeMeasure m) =>
        m.Kind == MeasureKind.Ratio ? Array.Empty<string>() : m.ValidAggs.Select(MeasureCatalog.WireName).ToList();

    /// <summary>The units the measure accepts for the aggregate: <c>count</c> alone for a count aggregate, else the measure's unit family.</summary>
    public static IReadOnlyList<string> UnitsFor(ComposeMeasure m, string? aggregate)
    {
        if (m.Kind != MeasureKind.Ratio && aggregate == MeasureCatalog.WireName(ComposeAggregate.Count))
        {
            return new[] { MeasureCatalog.FamilyCount };
        }

        return MeasureCatalog.Family(m.UnitFamily)?.Units.Select(u => u.Name).ToList() ?? (IReadOnlyList<string>)new[] { m.DefaultUnit };
    }

    /// <summary>What a dropdown shows in place of its choices when the picked metric has none for it (a ratio has no aggregate).</summary>
    public const string NotUsedText = "Not used for this metric";

    /// <summary>The aggregate dropdown's items: the metric's aggregates, or the one line <see cref="NotUsedText"/> when it has none, never an empty list.</summary>
    public static IReadOnlyList<string> AggregateChoicesFor(ComposeMeasure m) => OrNotUsed(AggregatesFor(m));

    /// <summary>The unit dropdown's items: the metric's units for the aggregate, or the one line <see cref="NotUsedText"/> when it has none.</summary>
    public static IReadOnlyList<string> UnitChoicesFor(ComposeMeasure m, string? aggregate) =>
        OrNotUsed(UnitsFor(m, aggregate).Where(u => !string.IsNullOrWhiteSpace(u)).ToList());

    /// <summary>True when the dropdown item is a real choice the form should send, not the <see cref="NotUsedText"/> line.</summary>
    public static bool IsChoice(string? item) => !string.IsNullOrWhiteSpace(item) && !string.Equals(item, NotUsedText, StringComparison.Ordinal);

    private static IReadOnlyList<string> OrNotUsed(IReadOnlyList<string> choices) => choices.Count > 0 ? choices : new[] { NotUsedText };

    public static string DefaultAggregateFor(ComposeMeasure m) =>
        m.Kind == MeasureKind.Ratio ? string.Empty : MeasureCatalog.WireName(m.DefaultTimeAgg);

    /// <summary>The aggregate the form shows for a stored one: null when the metric has none, the default when the stored one is not offered.</summary>
    public static string? ShownAggregate(ComposeMeasure m, string? aggregate)
    {
        var aggregates = AggregatesFor(m);
        return aggregates.Count == 0 ? null : aggregates.Contains(aggregate ?? string.Empty) ? aggregate : DefaultAggregateFor(m);
    }

    /// <summary>The unit the form shows for a stored one: null when the metric has none, the default when the stored one is not offered.</summary>
    public static string? ShownUnit(ComposeMeasure m, string? aggregate, string? unit)
    {
        var units = UnitChoicesFor(m, aggregate);
        return !IsChoice(units[0]) ? null : unit is not null && units.Contains(unit) ? unit : units.Contains(m.DefaultUnit) ? m.DefaultUnit : units[0];
    }

    /// <summary>True when the definition's metric has a non-empty <c>groupBy</c>, which a new write refuses (#12845).</summary>
    public static bool HasGroups(string? definitionJson)
    {
        if (string.IsNullOrWhiteSpace(definitionJson))
        {
            return false;
        }

        try
        {
            return ((JsonNode.Parse(definitionJson) as JsonObject)?["metric"] as JsonObject)?["groupBy"] is JsonArray { Count: > 0 };
        }
        catch (System.Text.Json.JsonException)
        {
            return false;
        }
    }

    /// <summary>
    /// Builds the definition JSON from the form, on top of <paramref name="existingJson"/> when editing, and validates it
    /// through <see cref="CustomAlertRuleDefinition.TryParse"/>. Returns null when accepted, else the refusal text.
    /// </summary>
    public static string? TryBuild(string? existingJson, AlertRuleForm form, out string definitionJson)
    {
        var error = Build(existingJson, form, out definitionJson);
        if (error is not null)
        {
            return error;
        }

        /* #12845: the form has no control for groupBy, so a build drops it. When that is the only difference from the saved rule,
           the saved JSON goes back unchanged, which the store takes: a rename or a new expiry keeps the rule as it is. */
        if (HasGroups(existingJson) && Load(existingJson!) is { } stored && MeasureCatalog.Measure(stored.MeasureKey) is { } measure)
        {
            var aggregate = ShownAggregate(measure, stored.Aggregate);
            var untouched = stored with
            {
                Aggregate = aggregate,
                Unit = ShownUnit(measure, aggregate, stored.Unit),
                Servers = form.LoadedServers ?? stored.Servers,
            };
            if (Build(existingJson, untouched, out var asStored) is null && JsonNode.DeepEquals(JsonNode.Parse(asStored), JsonNode.Parse(definitionJson)))
            {
                definitionJson = existingJson!;
                return null;
            }
        }

        return Validate(definitionJson);
    }

    /// <summary>Writes the form over <paramref name="existingJson"/>; returns the refusal of a box the form cannot read, else null.</summary>
    private static string? Build(string? existingJson, AlertRuleForm form, out string definitionJson)
    {
        definitionJson = string.Empty;
        var measure = MeasureCatalog.Measure(form.MeasureKey);
        if (measure is null)
        {
            return "Pick a metric.";
        }

        JsonObject root;
        try
        {
            root = string.IsNullOrWhiteSpace(existingJson) ? new JsonObject() : (JsonNode.Parse(existingJson) as JsonObject) ?? new JsonObject();
        }
        catch (System.Text.Json.JsonException)
        {
            root = new JsonObject();
        }

        var metric = root["metric"] as JsonObject ?? new JsonObject();
        metric["source"] = measure.SourceTable;
        var previousMeasure = metric["measure"]?.ToString();
        metric.Remove("measure");
        metric.Remove("ratio");
        metric.Remove("groupBy");
        if (measure.Kind == MeasureKind.Ratio)
        {
            metric["ratio"] = measure.Key;
            metric.Remove("aggregate");
        }
        else
        {
            metric["measure"] = measure.Key;
            metric["aggregate"] = string.IsNullOrWhiteSpace(form.Aggregate) ? DefaultAggregateFor(measure) : form.Aggregate;
        }

        /* #10165: the form has no box for 'labelBy', so an edit keeps the one the stored rule carries (it rides in 'metric'). It stays only
           while it still means something: a different measure may lack that dimension and any aggregate but max or min refuses it, and the form
           offers no way to clear it, so a change of either drops it rather than leaving a rule the author cannot save. */
        if (metric["labelBy"] is not null
            && (measure.Kind == MeasureKind.Ratio
                || !string.Equals(previousMeasure, measure.Key, StringComparison.Ordinal)
                || metric["aggregate"]?.ToString() is not ("max" or "min")))
        {
            metric.Remove("labelBy");
        }

        if (string.IsNullOrWhiteSpace(form.Unit))
        {
            metric.Remove("unit");
        }
        else
        {
            metric["unit"] = form.Unit;
        }

        if (!TryNumber(form.Hours, "Evaluate over (hours)", required: true, out var hours, out var error))
        {
            return error;
        }

        metric["hours"] = hours;
        root["metric"] = metric;

        var predicate = new JsonObject { ["op"] = form.Op };
        if (IsRangeOp(form.Op))
        {
            if (!TryAdd(predicate, "lowerBound", form.Lower, "Lower bound", true, out error)
                || !TryAdd(predicate, "upperBound", form.Upper, "Upper bound", true, out error)
                || !TryAdd(predicate, "criticalLowerBound", form.CriticalLower, "Critical lower bound", false, out error)
                || !TryAdd(predicate, "criticalUpperBound", form.CriticalUpper, "Critical upper bound", false, out error))
            {
                return error;
            }
        }
        else if (!TryAdd(predicate, "warnThreshold", form.Warn, "Warning threshold", true, out error)
            || !TryAdd(predicate, "criticalThreshold", form.Critical, "Critical threshold", false, out error))
        {
            return error;
        }

        root["predicate"] = predicate;

        var hysteresis = new JsonObject();
        if (!TryAdd(hysteresis, "breachSamples", form.BreachSamples, "Samples to fire", false, out error)
            || !TryAdd(hysteresis, "clearSamples", form.ClearSamples, "Samples to resolve", false, out error))
        {
            return error;
        }

        root["hysteresis"] = hysteresis;

        switch (form.Scope)
        {
            case AlertRuleScopeKind.Servers:
                var servers = new JsonArray();
                foreach (var server in form.Servers)
                {
                    servers.Add(server);
                }

                root["scope"] = new JsonObject { ["mode"] = "servers", ["servers"] = servers };
                break;
            case AlertRuleScopeKind.Tag:
                root["scope"] = new JsonObject { ["mode"] = "tag" };
                if (form.TagId is { } tagId)
                {
                    root["scope"]!["tagId"] = tagId;
                }

                break;
            default:
                root["scope"] = new JsonObject { ["mode"] = "all" };
                break;
        }

        if (string.IsNullOrWhiteSpace(form.IntervalSeconds))
        {
            root.Remove("evaluationIntervalSeconds");
        }
        else if (int.TryParse(form.IntervalSeconds.Trim(), NumberStyles.Integer, CultureInfo.InvariantCulture, out var interval)
            && interval >= CustomAlertRuleDefinition.MinEvaluationIntervalSeconds)
        {
            root["evaluationIntervalSeconds"] = interval;
        }
        else
        {
            return $"The evaluation interval must be at least {CustomAlertRuleDefinition.MinEvaluationIntervalSeconds} seconds.";
        }

        definitionJson = root.ToJsonString();
        return null;
    }

    /// <summary>The validator's verdict: null when the definition parses, else its error text, the same string <c>/api/alerts/validate</c> returns.</summary>
    public static string? Validate(string definitionJson)
    {
        var (parsed, error) = CustomAlertRuleDefinition.TryParse(definitionJson);
        return parsed is not null && error is null ? null : error ?? "definition is invalid.";
    }

    /// <summary>
    /// The expiry the box holds: empty means none, otherwise an ISO-8601 UTC instant. A create refuses a past instant. An edit
    /// refuses one only when it changes <paramref name="current"/>, so re-saving an already-expired rule works.
    /// </summary>
    public static (DateTime? Expiry, string? Error) ResolveExpiry(string? text, bool isEdit, DateTime? current) =>
        isEdit ? CustomAlertExpiry.ResolveUpdateExpiry(text ?? string.Empty, current) : CustomAlertExpiry.ResolveCreateExpiry(text);

    public static string ExpiryText(DateTime? expiresAtUtc) => CustomAlertExpiry.Format(expiresAtUtc) ?? string.Empty;

    /// <summary>Reads a saved definition back into form values; null when it does not parse as an object.</summary>
    public static AlertRuleForm? Load(string definitionJson)
    {
        JsonObject? root;
        try
        {
            root = JsonNode.Parse(definitionJson) as JsonObject;
        }
        catch (System.Text.Json.JsonException)
        {
            return null;
        }

        if (root is null)
        {
            return null;
        }

        var metric = root["metric"] as JsonObject;
        var predicate = root["predicate"] as JsonObject;
        var hysteresis = root["hysteresis"] as JsonObject;
        var scope = root["scope"] as JsonObject;
        var servers = (scope?["servers"] as JsonArray)?.Select(n => n?.ToString() ?? string.Empty).Where(s => s.Length > 0).ToList() ?? new List<string>();
        var mode = scope?["mode"]?.ToString()?.ToLowerInvariant();
        int? tagId = scope?["tagId"] is JsonValue tv && tv.TryGetValue<int>(out var t) ? t : null;

        // #8077: with no 'mode', the one key present is the author's statement of the scope, so the form loads that mode and a
        // save writes it back rather than 'all'. With both keys, or an explicit mode beside another mode's key, the form does not
        // guess: it shows what the mode says (every server when there is none) and the validator's refusal of the stored rule
        // stands until the author resolves it.
        var kind = mode switch
        {
            "servers" => AlertRuleScopeKind.Servers,
            "tag" => AlertRuleScopeKind.Tag,
            null or "" when servers.Count > 0 && tagId is null => AlertRuleScopeKind.Servers,
            null or "" when tagId is not null && servers.Count == 0 => AlertRuleScopeKind.Tag,
            _ => AlertRuleScopeKind.All,
        };

        return new AlertRuleForm(
            Text(metric?["measure"]) is { Length: > 0 } m ? m : Text(metric?["ratio"]),
            Text(metric?["aggregate"]),
            Text(metric?["unit"]),
            Text(metric?["hours"]),
            CustomAlertRuleDefinition.OpWireName(Text(predicate?["op"])) ?? Text(predicate?["op"]),
            Text(predicate?["warnThreshold"]),
            Text(predicate?["criticalThreshold"]),
            Text(predicate?["lowerBound"]),
            Text(predicate?["upperBound"]),
            Text(predicate?["criticalLowerBound"]),
            Text(predicate?["criticalUpperBound"]),
            Text(hysteresis?["breachSamples"]),
            Text(hysteresis?["clearSamples"]),
            kind,
            servers,
            tagId,
            Text(root["evaluationIntervalSeconds"]));
    }

    /// <summary>The rule list's Metric text, in the web card's words (#12805): "max cpu_utilization", or a ratio's key.</summary>
    public static string DescribeMetric(string definitionJson) =>
        Load(definitionJson) is not { MeasureKey.Length: > 0 } form ? ""
        : MeasureCatalog.Measure(form.MeasureKey)?.Kind == MeasureKind.Ratio || form.Aggregate is not { Length: > 0 } ? form.MeasureKey
        : $"{form.Aggregate} {form.MeasureKey}";

    /// <summary>The rule list's Condition text, in the web card's words (#12805).</summary>
    public static string DescribeCondition(string definitionJson)
    {
        if (Load(definitionJson) is not { } form)
        {
            return "";
        }

        if (IsRangeOp(form.Op))
        {
            if (form.Lower.Length == 0 || form.Upper.Length == 0)
            {
                return "";
            }

            var band = $"{form.Op} {form.Lower}\u2013{form.Upper}";
            return form.CriticalLower.Length == 0 || form.CriticalUpper.Length == 0
                ? band
                : $"{band} (crit {(form.Op == "outside" ? "outside " : "")}{form.CriticalLower}\u2013{form.CriticalUpper})";
        }

        if (form.Warn.Length == 0)
        {
            return "";
        }

        var symbol = form.Op switch { "gt" => ">", "ge" => "\u2265", "lt" => "<", "le" => "\u2264", "" => "?", _ => form.Op };
        return $"{symbol} {form.Warn}" + (form.Critical.Length == 0 ? "" : $" / crit {form.Critical}");
    }

    private static string Text(JsonNode? node) => node is null ? string.Empty : Convert.ToString(node.ToString(), CultureInfo.InvariantCulture) ?? string.Empty;

    private static bool TryNumber(string? text, string label, bool required, out double value, out string? error)
    {
        value = 0;
        error = null;
        if (string.IsNullOrWhiteSpace(text))
        {
            if (required)
            {
                error = $"{label} is required.";
                return false;
            }

            return true;
        }

        if (!double.TryParse(text.Trim(), NumberStyles.Float, CultureInfo.InvariantCulture, out value) || !double.IsFinite(value))
        {
            error = $"{label} must be a number.";
            return false;
        }

        return true;
    }

    /// <summary>Adds the box's number under <paramref name="key"/> unless it is blank and optional. Whole values are written as integers, since the validator reads the sample counts as ints.</summary>
    private static bool TryAdd(JsonObject target, string key, string? text, string label, bool required, out string? error)
    {
        if (!TryNumber(text, label, required, out var value, out error))
        {
            return false;
        }

        if (!string.IsNullOrWhiteSpace(text))
        {
            target[key] = value == Math.Floor(value) && Math.Abs(value) < 1e15 ? JsonValue.Create((long)value) : JsonValue.Create(value);
        }

        return true;
    }
}
