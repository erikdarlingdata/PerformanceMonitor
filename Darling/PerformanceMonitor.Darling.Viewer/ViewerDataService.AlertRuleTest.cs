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
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The rule test (#12805): the evaluator lives in the service, so the viewer asks with the <c>test_custom_alert_rule</c>
/// command, whose answer is the same JSON the web gets. Enqueue is a config write, so a read-only seat throws <see cref="ViewerReadOnlyException"/>.
/// </summary>
public sealed partial class ViewerDataService
{
    /// <summary>The command type, which must match the service executor's case.</summary>
    public const string CommandTestCustomAlertRule = "test_custom_alert_rule";

    /// <summary>Asks the service to test one rule, then deletes the command row.</summary>
    internal async Task<AlertRuleTestAnswer> RequestAlertRuleTestAsync(string argsJson, CancellationToken cancellationToken = default)
    {
        var commandId = await EnqueueCommandAsync(CommandTestCustomAlertRule, targetServerId: null, argsJson, RequestedBy(), cancellationToken);
        var result = await PollCommandResultAsync(commandId, DefaultCommandTimeout, cancellationToken);
        if (result is not null)
        {
            try
            {
                await DeleteCommandAsync(commandId, cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                /* The service-side reaper removes the row; cleanup never hides the answer. */
            }
        }

        return AlertRuleTest.ParseResult(result);
    }
}

/// <summary>One server's line; "--" is no value.</summary>
internal sealed record AlertRuleTestRow(string Server, double? Value, string Verdict, string ValueText = "--")
{
    public AlertRuleTestRow WithUnit(string? unit) => this with { ValueText = Value is { } v ? AlertRuleTest.FormatValue(v, unit) : "--" };
}

/// <summary>The sentence above the table, and the table's rows (none when there is only a sentence).</summary>
internal sealed record AlertRuleTestAnswer(string Text, IReadOnlyList<AlertRuleTestRow> Rows);

/// <summary>The request and the words of a rule test, in the web editor's wording.</summary>
internal static class AlertRuleTest
{
    internal const string TestingText = "Testing...";
    internal const string IncompleteText = "Choose a metric and a warning threshold to preview what this rule would do.";
    internal const string NotValidText = "This rule definition is not valid.";
    internal const string FailedText = "Could not evaluate this rule.";
    internal const string NoServersText = "No monitored servers match this scope right now.";
    internal const string NeedEditText = "Testing a rule needs an account that can edit.";
    internal const string TimedOutText = "The service did not answer in time.";
    internal const string OlderServiceText = "This service version cannot test alert rules. Update the service.";

    /// <summary>The body the web posts: the saved rule's id when the form changes nothing, else the definition. A refusal replaces both.</summary>
    internal static (string Args, string? Refusal) BuildRequest(long? ruleId, string? storedJson, string? baseJson, AlertRuleForm form)
    {
        var range = AlertRuleEditorModel.IsRangeOp(form.Op);
        if (string.IsNullOrEmpty(form.MeasureKey)
            || (range ? string.IsNullOrWhiteSpace(form.Lower) || string.IsNullOrWhiteSpace(form.Upper) : string.IsNullOrWhiteSpace(form.Warn)))
        {
            return ("", IncompleteText);
        }

        var refusal = AlertRuleEditorModel.TryBuild(baseJson, form, out var definitionJson);
        if (refusal is not null)
        {
            return ("", refusal);
        }

        var definition = JsonNode.Parse(definitionJson);
        return ruleId is { } id && storedJson is not null && JsonNode.DeepEquals(JsonNode.Parse(storedJson), definition)
            ? (new JsonObject { ["rule_id"] = id }.ToJsonString(), null)
            : (new JsonObject { ["definition"] = definition }.ToJsonString(), null);
    }

    internal static AlertRuleTestAnswer ParseResult(CommandResult? result)
    {
        static AlertRuleTestAnswer Only(string text) => new(text, Array.Empty<AlertRuleTestRow>());

        if (result is null)
        {
            return Only(TimedOutText);
        }

        if (result.Status != ViewerDataService.StatusSucceeded)
        {
            var older = result.ResultStatus == "unknown command_type"
                || (result.ResultJson?.Contains("unknown command_type", StringComparison.Ordinal) ?? false);
            return Only(older ? OlderServiceText : FailedText);
        }

        try
        {
            using var document = JsonDocument.Parse(result.ResultJson ?? "");
            var root = document.RootElement;
            string? Text(JsonElement e, string name) =>
                e.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.String && v.GetString() is { Length: > 0 } s ? s : null;

            var status = Text(root, "status");
            if (status is "invalid" or "not_found")
            {
                return Only(Text(root, "message") ?? NotValidText);
            }

            if (status == "error")
            {
                return Only(Text(root, "message") ?? FailedText);
            }

            var rows = root.GetProperty("results").EnumerateArray().Select(r =>
            {
                var noData = r.GetProperty("no_data").GetBoolean();
                var verdict = noData ? "no data"
                    : r.GetProperty("breaching").GetBoolean() ? "Yes \u2014 " + (Text(r, "severity") ?? "Warning")
                    : "No";
                double? value = !noData && r.TryGetProperty("current_value", out var v) && v.ValueKind == JsonValueKind.Number ? v.GetDouble() : null;
                return new AlertRuleTestRow(Text(r, "server") ?? "", value, verdict);
            }).ToList();

            var note = Text(root, "note");
            var text = rows.Count > 0 || status == "partial" ? note ?? "" : note is null ? NoServersText : note + Environment.NewLine + NoServersText;
            return new AlertRuleTestAnswer(text, rows);
        }
        catch (Exception ex) when (ex is JsonException or KeyNotFoundException or InvalidOperationException or FormatException)
        {
            return Only(FailedText);
        }
    }

    /// <summary>The web's <c>formatComposedValue</c> for a table cell.</summary>
    internal static string FormatValue(double value, string? unit)
    {
        var culture = CultureInfo.CurrentCulture;
        switch (unit)
        {
            case "percent": return value.ToString("N1", culture) + "%";
            case "count": return SweepPressurePanel.FormatInteger(value);
            case "ms": return SweepPressurePanel.FormatMs(value);
            case "ratio": return value.ToString("N3", culture);
            case "bytes" or "pages": return SweepPressurePanel.FormatInteger(value) + " " + unit;
        }

        var sizes = new[] { "KB", "MB", "GB", "TB" };
        var at = Array.FindIndex(sizes, s => string.Equals(s, unit, StringComparison.OrdinalIgnoreCase));
        if (at >= 0)
        {
            while (Math.Abs(value) >= 1024 && at < sizes.Length - 1)
            {
                value /= 1024;
                at++;
            }

            return value.ToString("N1", culture) + " " + sizes[at];
        }

        var number = value.ToString("N1", culture);
        return string.IsNullOrEmpty(unit) ? number : number + " " + unit;
    }
}
