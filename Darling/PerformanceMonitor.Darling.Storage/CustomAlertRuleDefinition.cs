/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Common;
using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Nodes;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>The comparison a rule's value is tested against: a one-sided scalar bar
/// (<see cref="GreaterThan"/>..<see cref="LessOrEqual"/>) or a two-sided range band
/// (<see cref="Between"/>/<see cref="Outside"/>, #3351).</summary>
public enum CustomAlertOp
{
    GreaterThan,
    GreaterOrEqual,
    LessThan,
    LessOrEqual,

    /// <summary>Breaches when the value is INSIDE the inclusive band [lowerBound, upperBound] (#3351).</summary>
    Between,

    /// <summary>Breaches when the value is OUTSIDE the inclusive band [lowerBound, upperBound] (#3351).</summary>
    Outside,
}

/// <summary>Which servers a rule evaluates against: every monitored server (<see cref="All"/>), an explicit
/// set of storage names (<see cref="Servers"/>), or the members of a fleet tag (<see cref="Tag"/>, #3350).
/// Tag membership is store state that changes independently of the rule, so a tag-scoped rule stores only the
/// tag's stable id and the evaluator resolves it to a server-id set each sweep.</summary>
public enum CustomAlertScopeMode
{
    All,
    Servers,
    Tag,
}

/// <summary>
/// A parsed, validated custom-alert rule definition (#3285). This is also the thin rule VALIDATOR: the
/// metric is validated by the compose <see cref="ComposeSpec.TryParsePanel"/> authority (so a rule can name
/// nothing a chart cannot) and pinned to <see cref="PanelMode.Scalar"/>; the predicate/hysteresis/scope are
/// validated here. <see cref="TryParse"/> is pure (no DB), so the MCP create/validate tools and the editor
/// can call it before persisting, and the <c>CustomAlertEvaluator</c> calls it when it loads rules —
/// a rule that no longer parses (a measure drifted out of the catalog) is not evaluated.
///
/// <para>The parsed <see cref="Plan"/> is captured once so the evaluator only re-COMPILES per window (the
/// window changes each run; the metric structure does not). The window (<see cref="WindowHours"/>) is an
/// alert-appropriate ceiling (<see cref="MaxWindowHours"/>), NOT the 90-day compose chart ceiling.</para>
/// </summary>
public sealed record CustomAlertRuleDefinition(
    PanelPlan Plan,
    string MeasureDisplayName,
    double WindowHours,
    CustomAlertOp Op,
    double? WarnThreshold,
    double? CriticalThreshold,
    double? LowerBound,
    double? UpperBound,
    double? CriticalLowerBound,
    double? CriticalUpperBound,
    int BreachSamples,
    int ClearSamples,
    CustomAlertScopeMode ScopeMode,
    IReadOnlyList<string> ScopeServers,
    int? ScopeTagId,
    int? EvaluationIntervalSeconds,
    ComposeDimension? LabelBy = null)
{
    /// <summary>#10165: whether a fire names the <see cref="LabelBy"/> value of the row that produced the max or min. False for a rule
    /// without <c>metric.labelBy</c>, which fires exactly as before. The validator allows the field only with the <c>max</c> or <c>min</c>
    /// aggregate, so the extreme row is well defined.</summary>
    public bool NamesExtremeLabel => LabelBy is not null;
    /// <summary>Whether this rule's operator tests the value against a two-sided band
    /// (<see cref="LowerBound"/>/<see cref="UpperBound"/>) rather than a single scalar threshold (#3351). A
    /// range op carries both bounds and neither <see cref="WarnThreshold"/> nor <see cref="CriticalThreshold"/>;
    /// a scalar op is the mirror image — the validator enforces that mutual exclusivity. A range op may also carry
    /// an OPTIONAL second, more-severe band (<see cref="CriticalLowerBound"/>/<see cref="CriticalUpperBound"/>,
    /// #3372) for a Warning/Critical two-tier; absent, it fires Warning-only exactly as #3351/#3378.</summary>
    public bool IsRange => IsRangeOp(Op);

    /// <summary>#10193: whether a window with no rows is a clear sample for this rule, not a gap. True when the rule's source stores
    /// rows only while something is happening (<see cref="MeasureCatalog.RowsExistOnlyWhileActive"/>, such as <c>running_jobs</c>), so no
    /// rows means nothing is. False for every always-collected source, where no rows is a collection gap that freezes the streak.</summary>
    public bool NoRowsIsClear => MeasureCatalog.RowsExistOnlyWhileActive(Plan.Measure.SourceTable);

    /// <summary>Pure op-category test, usable by the validator before a definition is constructed.</summary>
    private static bool IsRangeOp(CustomAlertOp op) => op is CustomAlertOp.Between or CustomAlertOp.Outside;

    /// <summary>Alert windows are recent (hours), never the 90-day compose chart ceiling — R2 hardening.</summary>
    public const double MaxWindowHours = 24.0;

    /// <summary>One minute floor — a shorter window has too few raw samples to be meaningful.</summary>
    public const double MinWindowHours = 1.0 / 60.0;

    /// <summary>Cadence floor so a rule cannot ask to be evaluated faster than the collectors move.</summary>
    public const int MinEvaluationIntervalSeconds = 30;

    /// <summary>
    /// Whether this rule evaluates against the given storage server name — the PURE All/Servers decision
    /// (no store). <see cref="CustomAlertScopeMode.Tag"/> cannot be decided from a name alone (its membership
    /// is the <c>config.server_tag_map</c> set the evaluator resolves at sweep time), so this returns
    /// <c>false</c> for a tag-scoped rule; the tag-aware gate is
    /// <c>CustomAlertEvaluator.RuleAppliesToServer</c>, which delegates the non-tag modes back to this
    /// one authority so All/Servers is resolved in exactly one place.
    /// </summary>
    public bool AppliesTo(string storageName) =>
        ScopeMode == CustomAlertScopeMode.All
        || ScopeServers.Any(s => string.Equals(s, storageName, StringComparison.OrdinalIgnoreCase));

    /// <summary>
    /// Whether a value breaches the predicate. A scalar op crosses its warning bar (the <see cref="Compare"/>
    /// authority); a range op falls IN (<see cref="CustomAlertOp.Between"/>) or OUT
    /// (<see cref="CustomAlertOp.Outside"/>) of the INCLUSIVE band [<see cref="LowerBound"/>,
    /// <see cref="UpperBound"/>] (#3351), through the shared <see cref="RangeBreaches"/> band authority. Bounds
    /// are guaranteed present for a range op by the validator.
    /// </summary>
    public bool IsBreaching(double value) => IsRange
        ? RangeBreaches(Op, LowerBound, UpperBound, value)
        : WarnThreshold is double warn && Compare(value, warn);

    /// <summary>The pure band-membership decision a range op breaches on (#3351): <see cref="CustomAlertOp.Between"/>
    /// breaches INSIDE the inclusive band [lower, upper], <see cref="CustomAlertOp.Outside"/> beyond it. Factored
    /// out of <see cref="IsBreaching"/> so the band math lives in ONE place, shared by the live evaluation, the
    /// <see cref="BreachesOnZero"/> no-data guard, and the parse-time count guard (#3373). Returns false for a
    /// scalar op (whose bar is <see cref="Compare"/>) and whenever a bound is absent.</summary>
    private static bool RangeBreaches(CustomAlertOp op, double? lowerBound, double? upperBound, double value) => op switch
    {
        CustomAlertOp.Between => lowerBound is double lo && upperBound is double hi && value >= lo && value <= hi,
        CustomAlertOp.Outside => lowerBound is double lo && upperBound is double hi && (value < lo || value > hi),
        _ => false,
    };

    /// <summary>
    /// Whether this range predicate's band treats a no-data 0 as a breach (#3373). A COUNT metric cannot tell
    /// "zero events happened" from "the collector stalled and wrote no rows" — both read as <c>COUNT(*)</c> 0, a
    /// real value (never the NULL the evaluator's no-data freeze catches, unlike SUM/AVG over an empty window) —
    /// so a band that fires on 0 would false-fire on a dead collector. This is the predicate the parse-time count
    /// guard uses to reject such a rule, mirroring the scalar '&lt;'/'&lt;=' count rejection. Expressed as the
    /// band's own <see cref="IsBreaching"/> verdict at 0 so the band logic stays the single authority; meaningful
    /// only for a range op (a scalar op returns false here — its count trap is the separate '&lt;'/'&lt;=' rejection).
    /// <para>This tests the WARN band, which is the OUTER firing envelope for both ops: under the #3372 nesting the
    /// crit firing region is always a subset of the warn firing region ('outside' crit is wider so being outside it
    /// implies outside warn; 'between' crit is narrower so being inside it implies inside warn). So a warn band that
    /// does not fire on 0 guarantees the crit band does not either — the warn-band check is a complete 0-guard for
    /// both bands, and needs no parallel crit-band test.</para>
    /// </summary>
    public bool BreachesOnZero() => IsRange && IsBreaching(0);

    /// <summary>
    /// The tier a breaching value fires at (called on an already-breaching value). A SCALAR op is Critical when it
    /// also crosses the critical bar, else Warning. A RANGE op is Critical when it also breaches the OPTIONAL crit
    /// band (#3372) — evaluated as just another (op, lower, upper) triple through the shared
    /// <see cref="RangeBreaches"/> authority, so there is no parallel band math — else Warning; with no crit band it
    /// stays Warning-only exactly as #3351/#3378. The crit band's firing region is a subset of the warn band's (the
    /// validator enforces the op-specific nesting: 'outside' crit is WIDER/containing, 'between' crit is
    /// NARROWER/contained), so a value that breaches the crit band necessarily breaches the warn band that
    /// <see cref="IsBreaching"/> already confirmed.
    /// </summary>
    public AlertSeverityLevel SeverityFor(double value)
    {
        if (IsRange)
        {
            return CriticalLowerBound is double cl && CriticalUpperBound is double cu && RangeBreaches(Op, cl, cu, value)
                ? AlertSeverityLevel.Critical
                : AlertSeverityLevel.Warning;
        }

        return CriticalThreshold is double c && Compare(value, c) ? AlertSeverityLevel.Critical : AlertSeverityLevel.Warning;
    }

    /// <summary>The scalar comparison — the single authority for a one-sided bar. Range ops go through the band
    /// logic in <see cref="IsBreaching"/> instead, never here.</summary>
    private bool Compare(double value, double threshold) => Op switch
    {
        CustomAlertOp.GreaterThan => value > threshold,
        CustomAlertOp.GreaterOrEqual => value >= threshold,
        CustomAlertOp.LessThan => value < threshold,
        CustomAlertOp.LessOrEqual => value <= threshold,
        _ => false,
    };

    /// <summary>The scalar operator's human symbol, for rendering a one-sided threshold in an alert body. A range
    /// op has no single symbol — its band renders through <see cref="FiredThreshold"/> — so this is "?" for one.</summary>
    public string OpSymbol => Op switch
    {
        CustomAlertOp.GreaterThan => ">",
        CustomAlertOp.GreaterOrEqual => ">=",
        CustomAlertOp.LessThan => "<",
        CustomAlertOp.LessOrEqual => "<=",
        _ => "?",
    };

    /// <summary>
    /// How the threshold reads in a fired alert body, plus the numeric twin persisted alongside it
    /// (<c>NumericThresholdValue</c>). A scalar op reports the crossed bar as "&lt;symbol&gt; &lt;value&gt;"
    /// (e.g. "&gt;= 25") with that bar as the numeric twin; a range op reports the band as "outside 10 - 100" /
    /// "between 10 - 100" with a NULL numeric twin (a band has no single threshold value), and — when a crit band is
    /// set (#3372) — conveys BOTH bands as "outside 10 - 100 (crit outside 5 - 200)" / "between 10 - 100 (crit
    /// 40 - 60)". The plain " - " band separator keeps an em dash — a style tell — out of delivered text. The range
    /// band render is severity-independent (it always shows both bands when a crit tier exists); the tier only
    /// selects warn-vs-critical for a scalar op's single bar.
    /// </summary>
    public (string Text, double? Numeric) FiredThreshold(AlertSeverityLevel severity)
    {
        if (IsRange)
        {
            var word = Op == CustomAlertOp.Between ? "between" : "outside";
            var band = string.Create(CultureInfo.InvariantCulture, $"{word} {LowerBound ?? 0:0.###} - {UpperBound ?? 0:0.###}");
            if (CriticalLowerBound is double cl && CriticalUpperBound is double cu)
            {
                // The crit band is the more-severe extension of the warn band. For 'outside' it is a different
                // (wider) outside test, so the word is repeated to read unambiguously; for 'between' the narrower
                // inner band reads plainly under the leading "between". Same plain " - " separator as the warn band.
                var critWord = Op == CustomAlertOp.Outside ? "outside " : string.Empty;
                band += string.Create(CultureInfo.InvariantCulture, $" (crit {critWord}{cl:0.###} - {cu:0.###})");
            }

            return (band, null);
        }

        var bar = severity == AlertSeverityLevel.Critical && CriticalThreshold is double c ? c : WarnThreshold ?? 0;
        return (string.Create(CultureInfo.InvariantCulture, $"{OpSymbol} {bar:0.###}"), bar);
    }

    /// <summary>
    /// Parses and validates a rule definition JSON. Returns the typed definition, or a human-readable error
    /// (which the create/validate tools surface to the author and the evaluator logs as a broken rule).
    /// <para><paramref name="enforcePerfmonRate"/> (#7565): the write paths (create, update, validate) leave it true, so a metric
    /// on <c>perfmon_value_per_second</c> without an <c>eq</c> pin on counter_name and instance_name is refused (see
    /// <see cref="PerfmonRate"/>). A path that LOADS an already-saved rule (the evaluator, the notebook builder, test-now) passes
    /// false, so a rule saved before this check keeps evaluating instead of being dropped as broken; it is refused only when
    /// someone next saves it.</para>
    /// </summary>
    public static (CustomAlertRuleDefinition? Definition, string? Error) TryParse(string definitionJson, bool enforcePerfmonRate = true)
    {
        JsonObject? root;
        try
        {
            root = JsonNode.Parse(definitionJson) as JsonObject;
        }
        catch (JsonException ex)
        {
            return (null, JsonParseError.Describe("definition", ex));
        }
        catch (ArgumentException)
        {
            return (null, "definition is not valid JSON.");
        }

        if (root is null)
        {
            return (null, "definition must be a JSON object.");
        }

        // ---- metric (a compose Scalar panel + a window) ----
        if (root["metric"] is not JsonObject metricNode)
        {
            return (null, "'metric' (a compose panel spec) is required.");
        }

        // Deep-clone so removing the run-level 'hours' key does not mutate the caller's tree, then hand the
        // pure panel to the compose authority (which rejects unknown keys, so 'hours' must not remain).
        var panel = JsonNode.Parse(metricNode.ToJsonString()) as JsonObject;
        if (panel is null)
        {
            return (null, "'metric' must be a JSON object.");
        }

        var windowHours = 1.0;
        if (panel["hours"] is JsonNode hoursNode)
        {
            if (!TryDouble(hoursNode, out windowHours))
            {
                return (null, "'metric.hours' must be a number.");
            }

            panel.Remove("hours");
        }

        /* #10165: 'labelBy' is an alert-level key, not a compose panel key (the compose validator refuses unknown keys), so it is
           lifted out here like 'hours' and checked below once the plan says the source, the measure and the aggregate. */
        string? labelByName = null;
        if (panel["labelBy"] is JsonNode labelByNode)
        {
            if (labelByNode is not JsonValue labelByValue || !labelByValue.TryGetValue(out labelByName) || string.IsNullOrWhiteSpace(labelByName))
            {
                return (null, "'metric.labelBy' must be the name of one dimension of the metric's source.");
            }

            panel.Remove("labelBy");
        }

        if (windowHours < MinWindowHours || windowHours > MaxWindowHours)
        {
            return (null, $"'metric.hours' must be between {MinWindowHours:0.###} and {MaxWindowHours:0} (an alert window is recent, not a 90-day chart span).");
        }

        // The metric is evaluated to a single value, never rendered, so supply the scalar 'stat' viz the
        // compose validator requires rather than making the author choose a meaningless chart type.
        if (panel["viz"] is null)
        {
            panel["viz"] = "stat";
        }

        var (plan, planError) = ComposeSpec.TryParsePanel(panel, Array.Empty<string>());
        if (planError is not null || plan is null)
        {
            return (null, $"invalid metric: {planError}");
        }

        if (plan.Mode != PanelMode.Scalar)
        {
            return (null, "an alert metric must be a single value — remove 'timeBucket' and 'topN' from the metric.");
        }

        ComposeDimension? labelBy = null;
        if (labelByName is not null)
        {
            var (labelDimension, labelError) = ResolveLabelBy(plan, labelByName);
            if (labelError is not null)
            {
                return (null, labelError);
            }

            labelBy = labelDimension;
        }

        if (enforcePerfmonRate && PerfmonRate.Error(plan, Array.Empty<ComposeVariable>(), "metric", forAlert: true) is string rateError)
        {
            return (null, $"invalid metric: {rateError}");
        }

        // ---- predicate ----
        if (root["predicate"] is not JsonObject predicate)
        {
            return (null, "'predicate' is required.");
        }

        if (predicate["op"] is not JsonValue opValue || !TryParseOp(opValue.ToString(), out var op))
        {
            return (null, "'predicate.op' must be one of: gt, ge, lt, le, between, outside.");
        }

        // Scalar ops carry a warning bar (+ optional more-extreme critical); range ops carry a two-sided band.
        // The two shapes are MUTUALLY EXCLUSIVE (#3351): a scalar predicate MUST NOT carry bounds, and a range
        // predicate MUST NOT carry warn/critical. Overloading warn/critical as the band would break the "crossed
        // the warning threshold" wording and the two-tier severity model, so the band lives in its own
        // lowerBound/upperBound and only one shape is populated on any given rule.
        double? warn = null;
        double? critical = null;
        double? lowerBound = null;
        double? upperBound = null;
        double? criticalLowerBound = null;
        double? criticalUpperBound = null;

        if (IsRangeOp(op))
        {
            if (predicate["warnThreshold"] is not null || predicate["criticalThreshold"] is not null)
            {
                return (null, "a range predicate ('between'/'outside') uses 'lowerBound'/'upperBound', not 'warnThreshold'/'criticalThreshold'.");
            }

            if (predicate["lowerBound"] is not JsonNode lowerNode || !TryDouble(lowerNode, out var lower))
            {
                return (null, "'predicate.lowerBound' (a number) is required for a range predicate ('between'/'outside').");
            }

            if (predicate["upperBound"] is not JsonNode upperNode || !TryDouble(upperNode, out var upper))
            {
                return (null, "'predicate.upperBound' (a number) is required for a range predicate ('between'/'outside').");
            }

            if (!(lower < upper))
            {
                return (null, "'predicate.lowerBound' must be less than 'predicate.upperBound'.");
            }

            // Optional Critical band (#3372): two more bounds that carve a MORE-SEVERE region out of the warn band,
            // for a two-tier Warning/Critical range rule. All-or-nothing — both crit bounds or neither (a lone crit
            // bound is a half-specified band, rejected). "More severe" means FURTHER from healthy, which flips the
            // nesting between the two ops: 'outside' breaches further OUT, so its crit band is WIDER and CONTAINS the
            // warn band (criticalLowerBound <= lowerBound < upperBound <= criticalUpperBound); 'between' breaches
            // DEEPER in, so its crit band is NARROWER and is CONTAINED BY the warn band (lowerBound <=
            // criticalLowerBound <= criticalUpperBound <= upperBound). In BOTH cases the crit firing region is a
            // subset of the warn firing region, so IsBreaching (the warn band) stays the single "breaches at all"
            // envelope and SeverityFor only asks whether the value ALSO breaches the crit band (the same
            // RangeBreaches authority, given the crit triple). Absent -> Warning-only, exactly #3351/#3378.
            var hasCritLower = predicate["criticalLowerBound"] is not null;
            var hasCritUpper = predicate["criticalUpperBound"] is not null;
            if (hasCritLower != hasCritUpper)
            {
                return (null, "a range predicate's critical band needs BOTH 'criticalLowerBound' and 'criticalUpperBound', or neither.");
            }

            if (hasCritLower)
            {
                if (predicate["criticalLowerBound"] is not JsonNode critLowerNode || !TryDouble(critLowerNode, out var critLower))
                {
                    return (null, "'predicate.criticalLowerBound' must be a number.");
                }

                if (predicate["criticalUpperBound"] is not JsonNode critUpperNode || !TryDouble(critUpperNode, out var critUpper))
                {
                    return (null, "'predicate.criticalUpperBound' must be a number.");
                }

                // Op-specific nesting (see above). 'outside': the crit band must be WIDER than (and contain) the warn
                // band; because lower < upper is already established, criticalLowerBound <= lowerBound and upperBound
                // <= criticalUpperBound gives the full criticalLowerBound <= lowerBound < upperBound <=
                // criticalUpperBound chain. 'between': the crit band must be NARROWER than (and sit inside) the warn
                // band, with its own bounds ordered — lowerBound <= criticalLowerBound <= criticalUpperBound <=
                // upperBound. A band that does not nest would make Critical unreachable or fire before Warning.
                var nested = op == CustomAlertOp.Outside
                    ? critLower <= lower && upper <= critUpper
                    : lower <= critLower && critLower <= critUpper && critUpper <= upper;
                if (!nested)
                {
                    var nestingError = op == CustomAlertOp.Outside
                        ? "for 'outside', the critical band must be WIDER than the warning band ('criticalLowerBound' <= 'lowerBound' and 'upperBound' <= 'criticalUpperBound') so a value further outside fires Critical."
                        : "for 'between', the critical band must be NARROWER than the warning band ('lowerBound' <= 'criticalLowerBound' <= 'criticalUpperBound' <= 'upperBound') so a value deeper inside fires Critical.";
                    return (null, nestingError);
                }

                criticalLowerBound = critLower;
                criticalUpperBound = critUpper;
            }

            // A range band that fires when the count is 0 has the SAME stalled-collector ambiguity as the scalar
            // '<'/'<=' count trap below: COUNT(*) over an empty window is 0 (never the NULL the evaluator's
            // no-data freeze catches), so a dead collector reads 0 and the band false-fires exactly when the true
            // signal is "no data". Guard it the same way, keyed on the same COUNT-aggregate archetype and routed
            // through the same band authority (RangeBreaches) the live evaluation uses. 'outside' fires on 0 when
            // 0 < lower; 'between' when lower <= 0 <= upper; nudging the bounds so 0 falls outside the firing
            // region (outside -> lower 0, between -> lower above 0) makes the band safe on an empty window.
            // This tests the WARN band, and that is a COMPLETE 0-guard for BOTH bands: the crit band was just
            // validated to nest INSIDE the warn firing region (#3372), so if the warn band does not fire on 0 the
            // crit band cannot either — no separate crit-band 0-check is needed (and a crit band that DID fire on 0
            // could only do so with a warn band that also fires on 0, which is already rejected here).
            if (plan.Aggregate == ComposeAggregate.Count && RangeBreaches(op, lower, upper, 0))
            {
                return (null, "a 'between'/'outside' alert on a count whose band fires when the count is 0 can't distinguish zero events from a stalled collector; set the bounds so a count of 0 does not fire.");
            }

            lowerBound = lower;
            upperBound = upper;
        }
        else
        {
            if (predicate["lowerBound"] is not null || predicate["upperBound"] is not null)
            {
                return (null, "a scalar predicate ('gt'/'ge'/'lt'/'le') uses 'warnThreshold' (+ an optional 'criticalThreshold'), not 'lowerBound'/'upperBound'.");
            }

            // A '<'/'<=' alert on a COUNT cannot tell zero matching events from a stalled collector reading zero
            // rows, so it would false-fire exactly when the true signal is "no data". Deferred; use a >= count.
            if (plan.Aggregate == ComposeAggregate.Count && op is CustomAlertOp.LessThan or CustomAlertOp.LessOrEqual)
            {
                return (null, "a '<'/'<=' alert on a count can't distinguish zero events from a stalled collector; use '>=' instead.");
            }

            if (predicate["warnThreshold"] is not JsonNode warnNode || !TryDouble(warnNode, out var w))
            {
                return (null, "'predicate.warnThreshold' (a number) is required.");
            }

            warn = w;

            if (predicate["criticalThreshold"] is JsonNode critNode)
            {
                if (!TryDouble(critNode, out var c))
                {
                    return (null, "'predicate.criticalThreshold' must be a number.");
                }

                // Critical must be MORE extreme than warning in the operator's direction.
                var ordered = op is CustomAlertOp.GreaterThan or CustomAlertOp.GreaterOrEqual ? c >= w : c <= w;
                if (!ordered)
                {
                    return (null, "'predicate.criticalThreshold' must be more extreme than 'warnThreshold' in the operator's direction.");
                }

                critical = c;
            }
        }

        // ---- hysteresis ----
        var breachSamples = 1;
        var clearSamples = 1;
        if (root["hysteresis"] is JsonObject hysteresis)
        {
            if (hysteresis["breachSamples"] is JsonNode bs && (!TryInt(bs, out breachSamples) || breachSamples < 1))
            {
                return (null, "'hysteresis.breachSamples' must be an integer >= 1.");
            }

            if (hysteresis["clearSamples"] is JsonNode cs && (!TryInt(cs, out clearSamples) || clearSamples < 1))
            {
                return (null, "'hysteresis.clearSamples' must be an integer >= 1.");
            }
        }

        // ---- scope ----
        var scopeMode = CustomAlertScopeMode.All;
        IReadOnlyList<string> scopeServers = Array.Empty<string>();
        int? scopeTagId = null;
        if (root["scope"] is JsonObject scope)
        {
            // #8077: every key in the scope has to fit its mode, so a servers list or a tagId is never accepted
            // and then ignored. A key the scope does not know is refused by name, the way the compose validator
            // refuses a stray metric key. A 'servers' or 'tagId' with no 'mode' is refused rather than guessed:
            // the mode is the author's statement of intent, and a guess made on load could re-scope a saved rule
            // without anyone asking for it. A key that belongs to another mode is refused by name as well. An
            // empty scope object means every server, the same as no scope at all.
            foreach (var (key, _) in scope)
            {
                if (key is not ("mode" or "servers" or "tagId"))
                {
                    return (null, $"'scope' has an unknown key '{key}'; the keys are 'mode', 'servers' and 'tagId'.");
                }
            }

            var hasServers = scope["servers"] is not null;
            var hasTagId = scope["tagId"] is not null;
            if (scope["mode"] is null && (hasServers || hasTagId))
            {
                return (null, "'scope.mode' is required when 'scope.servers' or 'scope.tagId' is given: 'servers' for a servers list, 'tag' for a tagId.");
            }

            var mode = (scope["mode"] as JsonValue)?.ToString() ?? "all";
            switch (mode.ToLowerInvariant())
            {
                case "all":
                    if (hasServers || hasTagId)
                    {
                        var strayKey = hasServers ? "scope.servers" : "scope.tagId";
                        var fittingMode = hasServers ? "servers" : "tag";
                        return (null, $"'{strayKey}' does not apply when scope.mode is 'all'; remove it, or set scope.mode to '{fittingMode}'.");
                    }

                    scopeMode = CustomAlertScopeMode.All;
                    break;
                case "servers":
                    if (hasTagId)
                    {
                        return (null, "'scope.tagId' does not apply when scope.mode is 'servers'; remove it, or set scope.mode to 'tag'.");
                    }

                    scopeMode = CustomAlertScopeMode.Servers;
                    if (scope["servers"] is not JsonArray serverArray || serverArray.Count == 0)
                    {
                        return (null, "'scope.servers' must be a non-empty array when scope.mode is 'servers'.");
                    }

                    scopeServers = serverArray
                        .Select(n => (n as JsonValue)?.ToString())
                        .Where(n => !string.IsNullOrWhiteSpace(n))
                        .Select(n => n!)
                        .ToList();
                    if (scopeServers.Count == 0)
                    {
                        return (null, "'scope.servers' must contain at least one server name.");
                    }

                    break;
                case "tag":
                    // Tag scope (#3350): the rule evaluates the DIRECTLY-assigned members of one fleet tag,
                    // stored by the tag's STABLE id (not its name — a rename must not silently re-scope the rule),
                    // the same immutable-id discipline the metric key uses. The id -> current server-id set is
                    // resolved by the evaluator from config.server_tag_map each sweep; a tag that resolves to no
                    // servers (empty, deleted, or renamed away) matches nothing, so the rule never fires — and
                    // that 0-server case is surfaced by the #3304 never-firing self-health check.
                    if (hasServers)
                    {
                        return (null, "'scope.servers' does not apply when scope.mode is 'tag'; remove it, or set scope.mode to 'servers'.");
                    }

                    scopeMode = CustomAlertScopeMode.Tag;
                    if (scope["tagId"] is not JsonNode tagIdNode || !TryInt(tagIdNode, out var tagId))
                    {
                        return (null, "'scope.tagId' (an integer fleet-tag id) is required when scope.mode is 'tag'.");
                    }

                    if (tagId <= 0)
                    {
                        return (null, "'scope.tagId' must be a positive integer fleet-tag id.");
                    }

                    scopeTagId = tagId;
                    break;
                default:
                    return (null, $"'scope.mode' must be 'all', 'servers', or 'tag' (got '{mode}').");
            }
        }

        // ---- cadence ----
        int? intervalSeconds = null;
        if (root["evaluationIntervalSeconds"] is JsonNode intervalNode)
        {
            if (!TryInt(intervalNode, out var interval) || interval < MinEvaluationIntervalSeconds)
            {
                return (null, $"'evaluationIntervalSeconds' must be an integer >= {MinEvaluationIntervalSeconds}.");
            }

            intervalSeconds = interval;
        }

        var definition = new CustomAlertRuleDefinition(
            plan, plan.Measure.DisplayName, windowHours, op, warn, critical, lowerBound, upperBound,
            criticalLowerBound, criticalUpperBound,
            breachSamples, clearSamples, scopeMode, scopeServers, scopeTagId, intervalSeconds, labelBy);
        return (definition, null);
    }

    /// <summary>#10165: checks 'metric.labelBy' against the parsed plan. It names the row behind an extreme, so only the <c>max</c> and
    /// <c>min</c> aggregates take it (a ratio has no aggregate, and an avg, sum, count or percentile has no single row behind it). The
    /// dimension is one of the measure's own allowed dimensions, the set a groupBy accepts, minus the per-server one (a rule reads one
    /// server at a time, so its name says nothing).</summary>
    private static (ComposeDimension? Dimension, string? Error) ResolveLabelBy(PanelPlan plan, string name)
    {
        if (plan.Measure.Kind == MeasureKind.Ratio || plan.Aggregate is not (ComposeAggregate.Max or ComposeAggregate.Min))
        {
            return (null, "'metric.labelBy' is accepted only with the 'max' or 'min' aggregate, because it names the value of the row behind the extreme.");
        }

        var dimension = plan.Measure.AllowedDimensions.Contains(name, StringComparer.Ordinal) ? MeasureCatalog.Dimension(plan.Measure.SourceTable, name) : null;
        if (dimension is null)
        {
            var accepted = plan.Measure.AllowedDimensions.Count == 0 ? "none" : string.Join(", ", plan.Measure.AllowedDimensions);
            return (null, $"'metric.labelBy' names '{name}', which is not a dimension of measure '{plan.Measure.Key}'. Accepted: {accepted}.");
        }

        return (dimension, null);
    }

    private static bool TryParseOp(string? raw, out CustomAlertOp op)
    {
        op = CustomAlertOp.GreaterThan;
        switch (raw?.Trim().ToLowerInvariant())
        {
            case "gt":
            case ">":
                op = CustomAlertOp.GreaterThan;
                return true;
            case "ge":
            case ">=":
                op = CustomAlertOp.GreaterOrEqual;
                return true;
            case "lt":
            case "<":
                op = CustomAlertOp.LessThan;
                return true;
            case "le":
            case "<=":
                op = CustomAlertOp.LessOrEqual;
                return true;
            case "between":
                op = CustomAlertOp.Between;
                return true;
            case "outside":
                op = CustomAlertOp.Outside;
                return true;
            default:
                return false;
        }
    }

    private static bool TryDouble(JsonNode node, out double value)
    {
        value = 0;
        return node is JsonValue v && v.TryGetValue(out value);
    }

    private static bool TryInt(JsonNode node, out int value)
    {
        value = 0;
        return node is JsonValue v && v.TryGetValue(out value);
    }
}
