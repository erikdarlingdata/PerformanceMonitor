/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Runtime.CompilerServices;
using System.Threading.Tasks;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// The statement filter for alert notifications (#5320, part of #4348): every statement or plan an alert would
/// carry out to a channel (email body, webhook fields, XML attachment, history row) goes through the same
/// <see cref="SensitiveStatements"/> judge the MCP tools and the web pages use.
///
/// <para><b>Where it runs.</b> <c>AlertEngine.FireAsync</c> applies it to every <see cref="AlertOutcome"/> before
/// logging or delivery, and both deliverers apply it again at their own entry, so callers that hand an outcome
/// straight to a deliverer are covered too. The two finding senders apply it to a <see cref="FindingAlert"/>.
/// Mute rules run BEFORE the fire, on the raw text, so a rule keyed on a statement still matches.</para>
///
/// <para><b>Already judged.</b> The filter keeps judged outcome instances in a private
/// <see cref="ConditionalWeakTable{TKey, TValue}"/>. A <c>with</c> copy is a NEW instance and is judged again.
/// <see cref="MarkJudged(AlertOutcome)"/> is internal, so a caller outside the assembly cannot fake "already filtered".</para>
///
/// <para><b>Names.</b> A custom alert rule's display name is judged (it rides subjects and titles), and so is the
/// name on its resolution rows (<c>CustomAlertEvaluator.JudgedRuleName</c>). The server name and metric name are
/// routing and pairing keys and stay as typed.</para>
///
/// <para><b>Budget.</b> One <c>JudgeBudget</c> per <see cref="Apply(AlertOutcome)"/> call, shared by every value it
/// judges. Past the limit a value is withheld unjudged (the marker), never passed. A document that appears twice is
/// judged once per budget (#5477). A call judging 256 KB or more of text first waits for a running warm-up, up to 3 s,
/// and that wait is not counted in the budget (#5478).</para>
///
/// <para><b>Failure.</b> Never throws and never lets the input through: the alert is delivered with detail items
/// cleared, attachments dropped, each incident reduced to its dedup keys, and its text set to
/// <see cref="SensitiveStatements.PlaceholderText"/>.</para>
/// </summary>
public static class AlertStatementFilter
{
    /// <summary>
    /// The outcome with its context, detail text and short message judged. Returns the SAME instance when
    /// nothing is named.
    /// <para><b>Detail text.</b> When the original <see cref="AlertOutcome.DetailText"/> is exactly the flattening of
    /// the original context (every engine alert), it is rebuilt from the filtered context. Otherwise it is judged
    /// whole, as is <see cref="AlertOutcome.ShortMessage"/>.</para>
    /// </summary>
    public static AlertOutcome Apply(AlertOutcome outcome)
    {
        ArgumentNullException.ThrowIfNull(outcome);

        /* #5320: an outcome this filter already judged (the engine's FireAsync marks its own) is not judged again
           at the deliverer's choke point. Only instances in the table count: a `with` copy or a caller-built
           outcome is judged. */
        if (Judged.TryGetValue(outcome, out _))
        {
            return outcome;
        }

        SensitiveStatements.WaitForWarmUp(() => JudgedChars(outcome));
        try
        {
            var budget = NewBudget();
            var context = ApplyCore(outcome.Context, budget);

            var detailText = outcome.DetailText;
            if (!string.IsNullOrEmpty(detailText))
            {
                detailText = outcome.Context is not null
                    && string.Equals(detailText, AlertContextBuilders.ContextToDetailText(outcome.Context), StringComparison.Ordinal)
                        ? (ReferenceEquals(context, outcome.Context) ? detailText : AlertContextBuilders.ContextToDetailText(context))
                        : SensitiveStatements.TextUnder(budget, detailText);
            }

            var shortMessage = SensitiveStatements.TextUnder(budget, outcome.ShortMessage);

            /* A custom alert rule's name is user-written and rides the subject and title (#5320). */
            var displayName = SensitiveStatements.TextUnder(budget, outcome.DisplayName);

            if (ReferenceEquals(context, outcome.Context)
                && ReferenceEquals(displayName, outcome.DisplayName)
                && ReferenceEquals(detailText, outcome.DetailText)
                && ReferenceEquals(shortMessage, outcome.ShortMessage))
            {
                return Remember(outcome);
            }

            return Remember(outcome with { Context = context, DetailText = detailText, ShortMessage = shortMessage, DisplayName = displayName });
        }
#pragma warning disable CA1031 // fail closed: the filter never lets the input through after a failure
        catch (Exception)
#pragma warning restore CA1031
        {
            /* #5320 L2: an alert with no detail text (a per-event PostgreSQL deadlock or blocking alert) would
               otherwise be delivered cleared with no reason, so its context carries the neutral sentence as a
               detail item, and a context-less one carries it as its detail text. */
            var noDetailText = string.IsNullOrEmpty(outcome.DetailText);
            return Remember(outcome with
            {
                Context = Cleared(outcome.Context, withReason: noDetailText),
                DetailText = noDetailText && outcome.Context is not null ? outcome.DetailText : SensitiveStatements.PlaceholderText,
                ShortMessage = string.IsNullOrEmpty(outcome.ShortMessage) ? outcome.ShortMessage : SensitiveStatements.PlaceholderText,
                DisplayName = string.IsNullOrEmpty(outcome.DisplayName) ? outcome.DisplayName : SensitiveStatements.PlaceholderText,
            });
        }
    }

    /// <summary>
    /// The outcome <see cref="Apply(AlertOutcome)"/> returns, marked as judged (#5320). Always the SAME instance.
    /// Internal: a caller outside the assembly cannot fake "already filtered" (M2, #5360).
    /// </summary>
    internal static AlertOutcome MarkJudged(AlertOutcome outcome)
    {
        ArgumentNullException.ThrowIfNull(outcome);
        return Remember(outcome);
    }

    /* The instances this filter judged. Weak keys: an outcome nobody holds is collected, and the table never grows. */
    private static readonly ConditionalWeakTable<AlertOutcome, object> Judged = new();
    private static readonly object Mark = new();

    /* #5459: a test seam for the wall-clock judge budget. The default is exactly what production always did: one
       JudgeBudget at ReadBudget per call. A test that asserts what a clean document comes back as pins a budget that
       cannot run out on a starved runner, and one that asserts the over-budget path hands in a budget that is already
       spent. AsyncLocal, so a test's override reaches only its own call chain (the engine's awaited delivery too),
       never another test running beside it. */
    private static readonly AsyncLocal<Func<SensitiveStatements.JudgeBudget>?> BudgetOverride = new();

    /// <summary>Test seam (#5459): every call on this logical flow builds its budget with <paramref name="make"/>
    /// until the returned scope is disposed.</summary>
    internal static IDisposable UseBudget(Func<SensitiveStatements.JudgeBudget> make)
    {
        ArgumentNullException.ThrowIfNull(make);
        var previous = BudgetOverride.Value;
        BudgetOverride.Value = make;
        return new BudgetScope(previous);
    }

    private static SensitiveStatements.JudgeBudget NewBudget() =>
        BudgetOverride.Value?.Invoke() ?? new SensitiveStatements.JudgeBudget(SensitiveStatements.ReadBudget);

    private sealed class BudgetScope(Func<SensitiveStatements.JudgeBudget>? previous) : IDisposable
    {
        public void Dispose() => BudgetOverride.Value = previous;
    }

    private static AlertOutcome Remember(AlertOutcome outcome)
    {
        Judged.TryAdd(outcome, Mark);
        return outcome;
    }

    /// <summary>
    /// The context judged under one budget of its own: the same instance when nothing is named, otherwise a copy
    /// with the named values replaced. Never throws.
    /// </summary>
    public static AlertContext? Apply(AlertContext? context)
    {
        if (context is null)
        {
            return null;
        }

        SensitiveStatements.WaitForWarmUp(() => JudgedChars(context));
        try
        {
            return ApplyCore(context, NewBudget());
        }
#pragma warning disable CA1031 // fail closed
        catch (Exception)
#pragma warning restore CA1031
        {
            return Cleared(context, withReason: true);
        }
    }

    /// <summary>
    /// A finding alert with its context and detail text judged (an analysis finding quotes the statements of
    /// its drill-down). Returns the SAME instance when nothing is named. Never throws.
    /// </summary>
    public static FindingAlert Apply(FindingAlert alert)
    {
        ArgumentNullException.ThrowIfNull(alert);
        SensitiveStatements.WaitForWarmUp(() => JudgedChars(alert));
        return ApplyFinding(alert, NewBudget());
    }

    /// <summary>The finding alerts of one summary message, judged under ONE budget.</summary>
    public static IReadOnlyList<FindingAlert> Apply(IReadOnlyList<FindingAlert> alerts)
    {
        ArgumentNullException.ThrowIfNull(alerts);

        SensitiveStatements.WaitForWarmUp(() =>
        {
            long judgedChars = 0;
            for (var i = 0; i < alerts.Count; i++)
            {
                judgedChars += JudgedChars(alerts[i]);
            }

            return judgedChars;
        });
        var budget = NewBudget();
        List<FindingAlert>? result = null;
        for (var i = 0; i < alerts.Count; i++)
        {
            var judged = ApplyFinding(alerts[i], budget);
            if (ReferenceEquals(judged, alerts[i]))
            {
                continue;
            }

            result ??= new List<FindingAlert>(alerts);
            result[i] = judged;
        }

        return result ?? alerts;
    }

    private static FindingAlert ApplyFinding(FindingAlert alert, SensitiveStatements.JudgeBudget budget)
    {
        try
        {
            var context = ApplyCore(alert.Context, budget) ?? alert.Context;
            var detailText = SensitiveStatements.TextUnder(budget, alert.DetailText) ?? alert.DetailText;
            return ReferenceEquals(context, alert.Context) && ReferenceEquals(detailText, alert.DetailText)
                ? alert
                : alert with { Context = context, DetailText = detailText };
        }
#pragma warning disable CA1031 // fail closed
        catch (Exception)
#pragma warning restore CA1031
        {
            return alert with
            {
                Context = Cleared(alert.Context, withReason: string.IsNullOrEmpty(alert.DetailText)) ?? alert.Context,
                DetailText = string.IsNullOrEmpty(alert.DetailText) ? alert.DetailText : SensitiveStatements.PlaceholderText,
            };
        }
    }

    /// <summary>
    /// Runs about 64 KB blocked-process and deadlock documents built from made-up names through the alert, MCP and
    /// web path on a background thread, so the first real alert does not pay for the first calls (#5477). At least 40
    /// judged documents, never more than about 2 seconds. Never throws; the returned task always completes normally.
    /// <para>An <c>Apply</c> judging 256 KB or more waits for the latest warm-up, at most 3 seconds from its start.</para>
    /// </summary>
    public static Task WarmUpAsync() => WarmUpAsync(null);

    /// <summary>The same with a probe in place of the default work; a test passes one that throws or stalls. Internal so
    /// no caller outside the product's own start path can choose the work every alert waits on (#5484).</summary>
    internal static Task WarmUpAsync(Action? probe) =>
        /* The task and its start time are registered before the work can run, and the work's own Apply calls never wait
           on the warm-up they belong to. */
        SensitiveStatements.StartWarmUp(() => RunWarmUpAsync(probe));

    /// <summary>
    /// The characters this call will judge, summed over the fields the filter reads (#5478): the text of each detail
    /// item, the attachment, and each incident's objects, fields and attachment. The size gate of the warm-up wait.
    /// </summary>
    private static long JudgedChars(AlertOutcome outcome) =>
        JudgedChars(outcome.Context) + Len(outcome.DetailText) + Len(outcome.ShortMessage) + Len(outcome.DisplayName);

    private static long JudgedChars(FindingAlert alert) => JudgedChars(alert.Context) + Len(alert.DetailText);

    private static long JudgedChars(AlertContext? context)
    {
        if (context is null)
        {
            return 0;
        }

        try
        {
            return SumJudgedChars(context);
        }
#pragma warning disable CA1031 // a context that cannot be measured (a null item) is failed closed by the judging itself
        catch (Exception)
#pragma warning restore CA1031
        {
            return 0;
        }
    }

    private static long SumJudgedChars(AlertContext context)
    {
        long total = Len(context.AttachmentXml);
        if (context.Details is not null)
        {
            foreach (var item in context.Details)
            {
                total += Len(item.Heading) + Len(item.Body);
                if (item.Fields is not null)
                {
                    foreach (var field in item.Fields)
                    {
                        total += Len(field.Value);
                    }
                }

                if (item.Records is not null)
                {
                    foreach (var record in item.Records)
                    {
                        total += Len(record.Summary);
                        if (record.Texts is not null)
                        {
                            foreach (var text in record.Texts)
                            {
                                total += Len(text.Text);
                            }
                        }
                    }
                }
            }
        }

        if (context.Incidents is not null)
        {
            foreach (var incident in context.Incidents)
            {
                if (incident is null)
                {
                    continue;
                }

                if (incident.InvolvedObjects is not null)
                {
                    foreach (var involved in incident.InvolvedObjects)
                    {
                        total += Len(involved);
                    }
                }

                if (incident.DetailFields is not null)
                {
                    foreach (var field in incident.DetailFields)
                    {
                        total += Len(field.Value);
                    }
                }

                total += Len(incident.Attachment?.Xml);
            }
        }

        return total;
    }

    private static int Len(string? text) => text?.Length ?? 0;

    private static async Task RunWarmUpAsync(Action? probe)
    {
        try
        {
            if (probe is not null)
            {
                probe();
            }
            else
            {
                await WarmUpDocumentsAsync().ConfigureAwait(false);
            }
        }
#pragma warning disable CA1031 // a warm-up that fails changes nothing: the first real call does the same work
        catch (Exception)
#pragma warning restore CA1031
        {
        }
    }

    private const int WarmUpRounds = 4;
    private const int WarmUpCallsPerRound = 12;
    private const int WarmUpDocumentChars = 64 * 1024;
    private static readonly TimeSpan s_warmUpPause = TimeSpan.FromMilliseconds(150);
    private static readonly TimeSpan s_warmUpLimit = TimeSpan.FromSeconds(2);

    private static async Task WarmUpDocumentsAsync()
    {
        var started = Stopwatch.GetTimestamp();
        var documents = new[]
        {
            WarmUpDocument(blocked: true, comment: false),
            WarmUpDocument(blocked: true, comment: true),
            WarmUpDocument(blocked: false, comment: false),
            WarmUpDocument(blocked: false, comment: true),
        };
        var plan = JsonSerializer.Serialize(new { plan = documents[1] });

        for (var round = 0; round < WarmUpRounds; round++)
        {
            for (var call = 0; call < WarmUpCallsPerRound; call++)
            {
                if (Stopwatch.GetElapsedTime(started) > s_warmUpLimit)
                {
                    return;
                }

                _ = Apply(new AlertContext { AttachmentXml = documents[call % documents.Length] });
                if (call % 4 == 3)
                {
                    // The MCP and web sweeps read through Json, which builds its own walkers.
                    _ = SensitiveStatements.Json(plan);
                }
            }

            await Task.Delay(s_warmUpPause).ConfigureAwait(false);
        }
    }

    /// <summary>A report of about <see cref="WarmUpDocumentChars"/> characters with plain statements; with
    /// <paramref name="comment"/> the statements hold a line comment, which is the shape the full walk (not the
    /// raw-text shortcut) handles.</summary>
    private static string WarmUpDocument(bool blocked, bool comment)
    {
        var text = new StringBuilder(WarmUpDocumentChars + 512);
        text.Append(blocked
            ? "<blocked-process-report monitorLoop=\"1\"><blocked-process>"
            : "<deadlock><victim-list><victimProcess id=\"process1\"/></victim-list><process-list>");
        for (var i = 0; text.Length < WarmUpDocumentChars; i++)
        {
            var statement = "SELECT warm_a, warm_b FROM dbo.warm_table_" + i.ToString(CultureInfo.InvariantCulture)
                + (comment ? " -- warm-up note" : string.Empty) + " WHERE warm_id = 7;";
            if (blocked)
            {
                text.Append("<process id=\"process").Append(i.ToString(CultureInfo.InvariantCulture))
                    .Append("\" status=\"suspended\" waitresource=\"KEY: 5:1\"><executionStack><frame line=\"1\">")
                    .Append(statement).Append("</frame></executionStack><inputbuf>").Append(statement)
                    .Append("</inputbuf></process>");
            }
            else
            {
                text.Append("<process id=\"process").Append(i.ToString(CultureInfo.InvariantCulture))
                    .Append("\" status=\"suspended\" isolationlevel=\"read committed\"><executionStack><frame line=\"1\">")
                    .Append(statement).Append("</frame></executionStack><inputbuf>").Append(statement)
                    .Append("</inputbuf></process>");
            }
        }

        text.Append(blocked ? "</blocked-process></blocked-process-report>" : "</process-list></deadlock>");
        return text.ToString();
    }

    internal static AlertContext? ApplyCore(AlertContext? context, SensitiveStatements.JudgeBudget budget)
    {
        if (context is null)
        {
            return null;
        }

        var details = Rewrite(context.Details, item => ApplyItem(item, budget));
        var attachmentXml = SensitiveStatements.Xml(context.AttachmentXml, budget);
        var incidents = Rewrite(context.Incidents, incident => ApplyIncident(incident, budget));

        if (ReferenceEquals(details, context.Details)
            && ReferenceEquals(attachmentXml, context.AttachmentXml)
            && ReferenceEquals(incidents, context.Incidents))
        {
            return context;
        }

        var copy = context.ShallowCopy();
        copy.Details = details!;
        copy.AttachmentXml = attachmentXml;
        copy.Incidents = incidents;
        return copy;
    }

    private static AlertDetailItem ApplyItem(AlertDetailItem item, SensitiveStatements.JudgeBudget budget)
    {
        var heading = SensitiveStatements.TextUnder(budget, item.Heading) ?? item.Heading;
        var body = SensitiveStatements.TextUnder(budget, item.Body);

        List<(string Label, string Value)>? fields = null;
        for (var i = 0; i < item.Fields.Count; i++)
        {
            var judged = SensitiveStatements.TextUnder(budget, item.Fields[i].Value) ?? item.Fields[i].Value;
            if (ReferenceEquals(judged, item.Fields[i].Value))
            {
                continue;
            }

            fields ??= new List<(string Label, string Value)>(item.Fields);
            fields[i] = (item.Fields[i].Label, judged);
        }

        var records = Rewrite(item.Records, record => ApplyRecord(record, budget));

        if (ReferenceEquals(heading, item.Heading)
            && ReferenceEquals(body, item.Body)
            && fields is null
            && ReferenceEquals(records, item.Records))
        {
            return item;
        }

        var copy = item.ShallowCopy();
        copy.Heading = heading;
        copy.Body = body;
        copy.Fields = fields ?? item.Fields;
        copy.Records = records!;
        return copy;
    }

    private static AlertDetailRecord ApplyRecord(AlertDetailRecord record, SensitiveStatements.JudgeBudget budget)
    {
        var summary = SensitiveStatements.TextUnder(budget, record.Summary) ?? record.Summary;

        List<(string Label, string Text)>? texts = null;
        for (var i = 0; i < record.Texts.Count; i++)
        {
            var judged = SensitiveStatements.TextUnder(budget, record.Texts[i].Text) ?? record.Texts[i].Text;
            if (ReferenceEquals(judged, record.Texts[i].Text))
            {
                continue;
            }

            texts ??= new List<(string Label, string Text)>(record.Texts);
            texts[i] = (record.Texts[i].Label, judged);
        }

        return ReferenceEquals(summary, record.Summary) && texts is null
            ? record
            : record with { Summary = summary, Texts = texts ?? record.Texts };
    }

    private static AlertIncident ApplyIncident(AlertIncident incident, SensitiveStatements.JudgeBudget budget)
    {
        /* #5320 L1: a null element has nothing to judge; it must not make the judge throw (and then the
           failure path throw again). */
        if (incident is null)
        {
            return incident!;
        }

        /* #5320 M1: the objects an incident is about are text too. The PostgreSQL blocking and deadlock builders
           put the root query and the victim statement there, and the objects reach the email table, the webhook
           payload and the history row's context JSON. The dedup key is an identity or a hash and is not judged. */
        List<string>? objects = null;
        var involved = incident.InvolvedObjects;
        if (involved is { Count: > 0 })
        {
            for (var i = 0; i < involved.Count; i++)
            {
                var judged = SensitiveStatements.TextUnder(budget, involved[i]) ?? involved[i];
                if (ReferenceEquals(judged, involved[i]))
                {
                    continue;
                }

                objects ??= new List<string>(involved);
                objects[i] = judged;
            }
        }

        List<AlertIncidentField>? fields = null;
        if (incident.DetailFields is { Count: > 0 } source)
        {
            for (var i = 0; i < source.Count; i++)
            {
                var judged = SensitiveStatements.TextUnder(budget, source[i].Value) ?? source[i].Value;
                if (ReferenceEquals(judged, source[i].Value))
                {
                    continue;
                }

                fields ??= new List<AlertIncidentField>(source);
                fields[i] = source[i] with { Value = judged };
            }
        }

        var attachment = incident.Attachment;
        if (attachment is not null)
        {
            var xml = SensitiveStatements.Xml(attachment.Xml, budget);
            if (!ReferenceEquals(xml, attachment.Xml))
            {
                attachment = attachment with { Xml = xml! };
            }
        }

        return objects is null && fields is null && ReferenceEquals(attachment, incident.Attachment)
            ? incident
            : incident with
            {
                InvolvedObjects = (IReadOnlyList<string>?)objects ?? incident.InvolvedObjects,
                DetailFields = fields ?? incident.DetailFields,
                Attachment = attachment,
            };
    }

    /// <summary>A list with each element rewritten, or the SAME list when no element changed.</summary>
    private static List<T>? Rewrite<T>(List<T>? list, Func<T, T> rewrite)
        where T : class
    {
        if (list is null)
        {
            return null;
        }

        List<T>? result = null;
        for (var i = 0; i < list.Count; i++)
        {
            var judged = rewrite(list[i]);
            if (ReferenceEquals(judged, list[i]))
            {
                continue;
            }

            result ??= new List<T>(list);
            result[i] = judged;
        }

        return result ?? list;
    }

    /// <summary>
    /// The failure shape: no detail items, no attachment, every incident reduced to its identity. With
    /// <paramref name="withReason"/> the copy carries one detail item holding <see cref="SensitiveStatements.PlaceholderText"/>.
    /// </summary>
    private static AlertContext? Cleared(AlertContext? context, bool withReason)
    {
        if (context is null)
        {
            return null;
        }

        var copy = context.ShallowCopy();
        copy.Details = new List<AlertDetailItem>();
        if (withReason)
        {
            copy.Details.Add(new AlertDetailItem { Heading = SensitiveStatements.PlaceholderText });
        }

        copy.AttachmentXml = null;
        copy.AttachmentFileName = null;
        if (context.Incidents is { } incidents)
        {
            var stripped = new List<AlertIncident>(incidents.Count);
            foreach (var incident in incidents)
            {
                /* A null element (#5320 L1) stays as it is: there is nothing in it to leak. */
                stripped.Add(incident is null ? incident! : incident with { InvolvedObjects = Array.Empty<string>(), DetailFields = null, Attachment = null });
            }

            copy.Incidents = stripped;
        }

        return copy;
    }
}
