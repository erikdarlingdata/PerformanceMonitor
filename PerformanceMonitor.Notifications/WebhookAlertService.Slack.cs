/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */


using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;

namespace PerformanceMonitor.Notifications;

public partial class WebhookAlertService
{
    /// <summary>Posts to Slack. Null when the post succeeded, the error text when it did not — see
    /// <see cref="TrySendTeamsAlertAsync"/>, including for the routed <paramref name="webhookUrl"/> and the entries its
    /// outcome is counted under.</summary>
    private async Task<string?> TrySendSlackAlertAsync(
        IAlertSettings settings,
        string webhookUrl,
        string metricName,
        string serverName,
        string currentValue,
        string thresholdValue,
        AlertContext? context,
        string? triageUrl,
        string? detailText,
        DateTime nowUtc,
        string? displayName = null,
        TimeSpan postSpacing = default,
        CancellationToken cancellationToken = default)
    {
        var entries = EntriesNaming(settings, NotificationRouter.SlackChannel, webhookUrl);
        try
        {
            var payload = BuildSlackPayload(metricName, serverName, currentValue, thresholdValue, _branding, context: context, triageUrl: triageUrl,
                detailText: detailText, displayName: displayName, nowUtc: nowUtc);
            var error = await PostPacedAsync(
                NotificationRouter.SlackChannel, webhookUrl, webhookUrl, payload, settings.SlackProxyAddress, headers: null, signing: null, postSpacing, cancellationToken);

            if (error != null)
            {
                RecordChannelFailure(NotificationRouter.SlackChannel, entries, error);
                return error;
            }

            RecordChannelRecovered(NotificationRouter.SlackChannel, entries);
            _logger.LogInformation($"Slack webhook sent for {metricName} on {serverName}");
            return null;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            /* #4752: the caller's cancel passes through, as in the Teams send. */
            throw;
        }
        catch (Exception ex)
        {
            RecordChannelException(NotificationRouter.SlackChannel, entries, ex);
            return ex.Message;
        }
    }

    /// <summary>
    /// Slack's documented ceiling on the <c>fields</c> array of one <c>section</c> block. A section over it is rejected as
    /// invalid_blocks, which fails the whole message.
    /// </summary>
    private const int SlackSectionFieldLimit = 10;

    /// <summary>
    /// Appends <paramref name="fields"/> as sections of at most <see cref="SlackSectionFieldLimit"/> fields, no divider
    /// between. An empty list appends nothing, since a section needs text or fields.
    /// </summary>
    private static void AddSlackFieldSections(List<object> blocks, List<object> fields)
    {
        for (var i = 0; i < fields.Count; i += SlackSectionFieldLimit)
        {
            var take = Math.Min(SlackSectionFieldLimit, fields.Count - i);
            blocks.Add(new { type = "section", fields = fields.GetRange(i, take) });
        }
    }

    /// <summary>
    /// Slack's documented ceiling on one text object's characters, per text object and not per message. Exceeding it
    /// rejects the whole message (HTTP 400, <c>invalid_attachments</c> when the blocks ride inside the colored attachment).
    /// Found in the field (#3493): the single <c>*Details*</c> section of a 20-mover Collector Cost Digest was over it.
    /// </summary>
    internal const int SlackTextObjectLimit = 3000;

    /// <summary>
    /// Slack's ceiling on blocks per message: a 51st block fails the delivery with the same error as an oversized text
    /// object (#3612, #3493). Both <see cref="AddSlackProseSections"/> and <see cref="AddSlackDetailBlocks"/> spend only
    /// what other blocks leave.
    /// </summary>
    internal const int SlackMessageBlockLimit = 50;

    /// <summary>
    /// Slack's documented ceiling on one text object inside a section's <c>fields</c>, tighter than the
    /// <see cref="SlackTextObjectLimit"/> a section's own text gets. Applied to every detail field
    /// (<see cref="SlackFieldText"/>) as the field-side half of the #3612 discipline. No observed page approaches it, so it
    /// is hygiene and the block budget is the fix.
    /// </summary>
    internal const int SlackFieldTextLimit = 2000;

    /// <summary>
    /// The most of a detail's heading a Slack section carries. Headings are producer literals and humanized drill-down
    /// keys, so this never fires on a real page. It exists because the body splitter sizes its per-section capacity as the
    /// text-object ceiling minus the heading's width, and an unbounded heading would leave it none.
    /// </summary>
    private const int SlackDetailHeadingLimit = 500;

    /// <summary>Slack's cap on a <c>header</c> block's text, in characters.</summary>
    internal const int SlackHeaderTextLimit = 150;

    /// <summary>
    /// The most one record (<see cref="AlertDetailItem.Records"/>, #3644) takes in a section's text. It always fits
    /// beside the heading (<see cref="SlackDetailHeadingLimit"/> plus markup), so no record splits across sections.
    /// </summary>
    private const int SlackRecordLimit = SlackTextObjectLimit - SlackDetailHeadingLimit - 4;

    /// <summary>The most of a record's summary line a Slack section carries before the texts take the rest
    /// of the record's room. The producer packs a row's scalars into it — twelve labelled numbers is under
    /// 400 — so this never fires on a real page; it exists so the texts' share below is always positive.</summary>
    private const int SlackRecordSummaryLimit = 1000;

    /// <summary>
    /// What the stated-omission item for dropped details costs: its own divider, so it reads as the
    /// final item rather than as a continuation of whichever detail happened to be last, and one section.
    /// </summary>
    private const int SlackDetailOmissionCost = 2;

    /// <summary>How much of the omitted details' heading list the stated-omission item quotes before
    /// cutting it, so a message with dozens of dropped items cannot blow the omission section past the
    /// text-object ceiling it exists to respect.</summary>
    private const int SlackOmittedHeadingsLimit = 1000;

    /// <summary>
    /// Where every stated omission points: the full document lives in the alert row (the prose as <c>detail_text</c>, the
    /// details as <c>context_json</c>) and in the email body, as <see cref="TsqlWebhookHint"/> points there. One string, so
    /// the three omission sites (prose lines, dropped details, truncated fields) cannot drift apart.
    /// </summary>
    private const string SlackOmissionPointer = " - see email or in-app Alert Details for the full text.";

    /// <summary>The prose sections' leading header — on the FIRST section only; see
    /// <see cref="AddSlackProseSections"/> for why continuations carry nothing.</summary>
    private const string SlackProseHeader = "*Details*\n";

    /// <summary>Marks the continuation halves of a single line hard-split by
    /// <see cref="SplitProseIntoSectionSafeLines"/>, so the reader sees one line that was cut rather
    /// than two that were written.</summary>
    private const string SlackProseContinuationMarker = "(cont.) ";

    /// <summary>How much of the first omitted line the stated-omission line quotes. Enough to identify a
    /// digest mover (collector, server and the headline figures all sit in the line's first stretch);
    /// bounded so a pathological line cannot blow the omission line past the very ceiling it exists to
    /// respect.</summary>
    private const int SlackOmissionFragmentLimit = 120;

    /// <summary>
    /// The room the omission-path packing holds back in its final block for the stated-omission line: the line's fixed
    /// text, a 13-digit separator-grouped line count, and the quoted fragment at its cap plus its truncation ellipsis,
    /// rounded up.
    /// </summary>
    private const int SlackOmissionReserve = 256;

    /// <summary>
    /// Appends <paramref name="prose"/> as many mrkdwn <c>section</c> blocks as <see cref="SlackTextObjectLimit"/>
    /// needs (#3493), split on line boundaries. Only the first section leads with <paramref name="header"/>.
    /// Detail bodies go through here too (#3612).
    /// <para><paramref name="blockBudget"/> is what other blocks leave under <see cref="SlackMessageBlockLimit"/>. The
    /// prose degrades, never the structured details, and the packer floors the budget at one so the repack loop ends.
    /// Prose that does not fit keeps whole lines and ends with an omission line pointing at
    /// <see cref="SlackOmissionPointer"/>.</para>
    /// </summary>
    private static void AddSlackProseSections(List<object> blocks, string header, string prose, int blockBudget)
    {
        /* Uniform per-section line capacity, sized to the first section (the only one carrying the
           header): continuations run a header's width under the ceiling, which keeps the packing
           single-pass. The header is bounded by its producers (SlackDetailHeadingLimit for a detail's
           heading), so the capacity is always comfortably positive. */
        var capacity = SlackTextObjectLimit - header.Length;

        /* The one-section fast path IS the pre-#3493 rendering, byte for byte — 1-mover digests and
           every ordinary alert take it, and so does every detail body an analysis page has ever carried
           (the longest measured is 2,835 characters), so their payloads do not change shape at all. */
        if (prose.Length <= capacity)
        {
            blocks.Add(new { type = "section", text = new { type = "mrkdwn", text = header + prose } });
            return;
        }

        /* The floor is local on purpose: PackProseLines' repack loop terminates by reaching its final
           block, which a budget of zero would never present, and a budget below one cannot render any
           section anyway. Every caller already hands in at least one; this keeps that true if one of
           them is edited. */
        var lines = SplitProseIntoSectionSafeLines(prose, capacity);
        var texts = PackProseLines(lines, capacity, Math.Max(1, blockBudget));

        for (var i = 0; i < texts.Count; i++)
        {
            var text = i == 0 ? header + texts[i] : texts[i];
            blocks.Add(new { type = "section", text = new { type = "mrkdwn", text } });
        }
    }

    /// <summary>
    /// The prose, as lines that each fit a section on their own. A single line longer than <paramref name="capacity"/>
    /// hard-splits at character boundaries (whole characters, through <see cref="SlackCutLength"/>, #3622), every
    /// continuation piece marked with <see cref="SlackProseContinuationMarker"/>.
    /// </summary>
    private static List<string> SplitProseIntoSectionSafeLines(string prose, int capacity)
    {
        var lines = new List<string>();
        foreach (var raw in prose.Split('\n'))
        {
            if (raw.Length <= capacity)
            {
                lines.Add(raw);
                continue;
            }

            var start = 0;
            while (start < raw.Length)
            {
                var prefix = start == 0 ? string.Empty : SlackProseContinuationMarker;
                /* #3622: the piece ends on a character boundary, never between the halves of a surrogate
                   pair or through a combining sequence — the index arithmetic alone put an emoji's two
                   halves in two sections, and the reader saw two replacement glyphs and no emoji. The
                   loop always advances: the capacity is in the thousands and the marker is eight, so the
                   cut can never back off to nothing. */
                var take = SlackCutLength(raw.AsSpan(start), capacity - prefix.Length);
                lines.Add(prefix + raw.Substring(start, take));
                start += take;
            }
        }

        return lines;
    }

    /// <summary>
    /// Packs <paramref name="lines"/> greedily into section texts of at most <paramref name="capacity"/> characters. When
    /// the packing exceeds <paramref name="blockBudget"/>, the lines are repacked into exactly the budget, with the final
    /// section reserving <see cref="SlackOmissionReserve"/> for the stated-omission line that closes the document.
    /// </summary>
    private static List<string> PackProseLines(List<string> lines, int capacity, int blockBudget)
    {
        var texts = new List<string>();
        var sb = new StringBuilder();
        foreach (var line in lines)
        {
            if (sb.Length > 0 && sb.Length + 1 + line.Length > capacity)
            {
                texts.Add(sb.ToString());
                sb.Clear();
            }

            if (sb.Length > 0)
            {
                sb.Append('\n');
            }

            sb.Append(line);
        }

        if (sb.Length > 0)
        {
            texts.Add(sb.ToString());
        }

        if (texts.Count <= blockBudget)
        {
            return texts;
        }

        /* Over budget: repack into exactly blockBudget sections, the last one holding room back for the
           omission line. Blocks before the last pack identically to the pass above, so this can never
           fit MORE lines than the pass that already overflowed — the omission line is always earned. */
        texts.Clear();
        sb.Clear();
        var placed = 0;
        while (placed < lines.Count)
        {
            var line = lines[placed];
            var finalBlock = texts.Count == blockBudget - 1;
            var reserve = finalBlock ? SlackOmissionReserve + 1 : 0;
            var joiner = sb.Length > 0 ? 1 : 0;

            if (sb.Length + joiner + line.Length + reserve > capacity)
            {
                if (finalBlock)
                {
                    break;
                }

                texts.Add(sb.ToString());
                sb.Clear();
                continue;
            }

            if (joiner == 1)
            {
                sb.Append('\n');
            }

            sb.Append(line);
            placed++;
        }

        var dropped = lines.Count - placed;
        var firstDropped = lines[placed];
        var fragment = firstDropped.Length <= SlackOmissionFragmentLimit
            ? firstDropped
            : firstDropped[..SlackCutLength(firstDropped, SlackOmissionFragmentLimit)] + "...";
        var noun = dropped == 1 ? "line" : "lines";
        var omission = string.Create(CultureInfo.InvariantCulture,
            $"... and {dropped:N0} more {noun}, first omitted: \"{fragment}\"{SlackOmissionPointer}");

        if (sb.Length > 0)
        {
            sb.Append('\n');
        }

        sb.Append(omission);
        texts.Add(sb.ToString());
        return texts;
    }

    /// <summary>
    /// Appends <paramref name="details"/> as divider-led block runs inside <paramref name="blockBudget"/> (#3493,
    /// #3612). Producers order details most essential first, so the longest prefix that fits is kept and no detail is
    /// skipped to fit a later one. A body detail at the boundary takes the remaining blocks and states its own line
    /// omission. The last detail is offered the whole remainder.
    /// <para>Dropped details are counted and named by heading in a final section pointing at
    /// <see cref="SlackOmissionPointer"/>. Its cost (<see cref="SlackDetailOmissionCost"/>) is charged first.</para>
    /// </summary>
    private static void AddSlackDetailBlocks(List<object> blocks, List<AlertDetailItem> details, int blockBudget)
    {
        if (details.Count == 0)
        {
            return;
        }

        /* First pass: every detail rendered whole, each body free to take as many sections as it needs.
           This is the answer whenever it fits, and it is the pre-#3612 rendering. */
        var runs = new List<List<object>>(details.Count);
        var total = 0;
        foreach (var detail in details)
        {
            var run = RenderSlackDetail(detail, bodyBlockBudget: int.MaxValue);
            runs.Add(run);
            total += run.Count;
        }

        if (total <= blockBudget)
        {
            foreach (var run in runs)
            {
                blocks.AddRange(run);
            }

            return;
        }

        /* Over budget: keep the longest prefix whose runs fit beside the omission item. A body detail at
           the boundary is re-rendered into whatever remains rather than dropped — see the doc block. The
           omission item's cost is bounded by the budget itself so a degenerate budget (one block) still
           states the omission rather than overflowing; the real budgets are in the forties. A budget of
           zero or less leaves no block to state anything in, so nothing is appended — the only honest
           rendering of a budget that cannot exist: the head is two blocks and the footer at most two, so
           the caller hands in forty-five or more, and a change to that composition is what this comment
           is for. */
        var omissionCost = Math.Min(SlackDetailOmissionCost, Math.Max(0, blockBudget));
        var spent = 0;
        var kept = 0;
        while (kept < details.Count)
        {
            /* The omission item is only owed when something AFTER this detail is dropped, so the last
               detail is offered the whole remainder, reserve included: a last body shrinks into two more
               blocks, and a last small item that fits in the reclaimed two is kept instead of being
               replaced by an omission item of the same cost that would announce it (review catch on
               #3618). For every other detail the reserve stands, and a body shrunk into it fills the
               remainder exactly, so the detail after it necessarily drops and the item is earned. */
            var last = kept == details.Count - 1;
            var remaining = blockBudget - spent - (last ? 0 : omissionCost);
            var run = runs[kept];
            if (run.Count > remaining)
            {
                var detail = details[kept];
                /* One divider plus at least one section is the least a body detail can cost. */
                if (string.IsNullOrEmpty(detail.Body) || detail.IsCodeBlock || remaining < 2)
                {
                    break;
                }

                run = RenderSlackDetail(detail, bodyBlockBudget: remaining - 1);
                if (run.Count > remaining)
                {
                    break;
                }
            }

            blocks.AddRange(run);
            spent += run.Count;
            kept++;
        }

        /* Nothing dropped — the boundary body's own line omission already states its cut — or no block
           to state a drop in: either way an omission item here would be a false statement. */
        var dropped = details.Count - kept;
        if (dropped == 0 || omissionCost == 0)
        {
            return;
        }

        var list = new StringBuilder();
        for (var i = kept; i < details.Count; i++)
        {
            if (list.Length > 0)
            {
                list.Append("; ");
            }

            list.Append(details[i].Heading);
        }

        var headings = SlackEscapedBounded(list.ToString(), SlackOmittedHeadingsLimit);

        var noun = dropped == 1 ? "detail" : "details";
        var omission = string.Create(CultureInfo.InvariantCulture,
            $"*Omitted from this message*\n{dropped:N0} more {noun} did not fit Slack's {SlackMessageBlockLimit}-block message limit: {headings}{SlackOmissionPointer}");

        if (omissionCost == SlackDetailOmissionCost)
        {
            blocks.Add(new { type = "divider" });
        }

        blocks.Add(new { type = "section", text = new { type = "mrkdwn", text = omission } });
    }

    /// <summary>
    /// One detail's block run: divider, then a fixed pointer for remediation T-SQL (never inlined on chat), a body,
    /// records (#3644) or fields. Every text object is bounded (#3612), the body by <paramref name="bodyBlockBudget"/>.
    /// </summary>
    private static List<object> RenderSlackDetail(AlertDetailItem detail, int bodyBlockBudget)
    {
        var run = new List<object> { new { type = "divider" } };
        var heading = SlackEscapedHeading(detail.Heading);

        if (detail.IsCodeBlock)
        {
            /* Remediation T-SQL: point at the email / in-app dialog, never inline it. */
            run.Add(new { type = "section", text = new { type = "mrkdwn", text = $"*{heading}*\n{TsqlWebhookHint}" } });
            return run;
        }

        if (!string.IsNullOrEmpty(detail.Body))
        {
            /* Advice prose flows as mrkdwn sections; the synthesized Body is
               "Investigation: ...\n\nRemediation: ..." which Slack renders verbatim. One section when it
               fits the ceiling (every observed body does); split on line boundaries when it does not. */
            AddSlackProseSections(run, $"*{heading}*\n", SlackEscape(detail.Body), bodyBlockBudget);
            return run;
        }

        if (detail.Records.Count > 0)
        {
            /* #3644: a repeating record is a list of rows, not a grid of pairs. The fields this detail also
               carries are the same content, and they are what every other surface renders. */
            AddSlackRecordSections(run, heading, detail.Records);
            return run;
        }

        var detailFields = new List<object>();
        detailFields.Add(new { type = "mrkdwn", text = $"*{heading}*" });

        foreach (var (label, value) in detail.Fields)
        {
            detailFields.Add(new { type = "mrkdwn", text = SlackFieldText(label, value) });
        }

        AddSlackFieldSections(run, detailFields);
        return run;
    }

    /// <summary>
    /// A record-shaped detail (#3644) as mrkdwn sections, one block of text per record with its long values in code
    /// blocks. Slack fills a section's <c>fields</c> two across, which separates a record's parts.
    ///
    /// <para>Records pack into sections up to <see cref="SlackTextObjectLimit"/> to save blocks (#3612). Only the first
    /// section carries the heading. <see cref="SlackRecordLimit"/> guarantees any one record fits.</para>
    ///
    /// <para>Summaries are bounded by <see cref="SlackRecordSummaryLimit"/>. Texts share the remaining room through
    /// <see cref="SlackBoundedText"/> (#3622). A single text has no label; several are each labeled in italics.</para>
    /// </summary>
    private static void AddSlackRecordSections(List<object> run, string heading, List<AlertDetailRecord> records)
    {
        var section = new StringBuilder("*").Append(heading).Append('*');

        void Flush()
        {
            run.Add(new { type = "section", text = new { type = "mrkdwn", text = section.ToString() } });
            section.Clear();
        }

        foreach (var record in records)
        {
            var unit = SlackRecordText(record);
            if (section.Length + 1 + unit.Length > SlackTextObjectLimit)
            {
                Flush();
                section.Append(unit);
            }
            else
            {
                section.Append('\n').Append(unit);
            }
        }

        Flush();
    }

    /// <summary>One record's unit of text — see <see cref="AddSlackRecordSections"/> — inside
    /// <see cref="SlackRecordLimit"/>.</summary>
    private static string SlackRecordText(AlertDetailRecord record)
    {
        var summary = SlackEscapedBounded(record.Summary, SlackRecordSummaryLimit);
        var unit = new StringBuilder();
        unit.Append("*#").Append(record.Ordinal.ToString(CultureInfo.InvariantCulture));
        if (summary.Length > 0)
        {
            unit.Append(" · ").Append(summary);
        }

        unit.Append('*');

        if (record.Texts.Count == 0)
        {
            return unit.ToString();
        }

        /* Each text's share of the record's remaining room, after its own markup: the code fence
           ("\n```\n" + "\n```", nine units) and, when there are several, the italic label line. */
        var labelled = record.Texts.Count > 1;
        var markup = 0;
        foreach (var (label, _) in record.Texts)
        {
            markup += 9 + (labelled ? label.Length + 3 : 0);
        }

        var share = Math.Max(0, (SlackRecordLimit - unit.Length - markup) / record.Texts.Count);
        foreach (var (label, text) in record.Texts)
        {
            if (labelled)
            {
                unit.Append("\n_").Append(SlackEscape(label)).Append('_');
            }

            unit.Append("\n```\n").Append(SlackBoundedText(string.Empty, text, share)).Append("\n```");
        }

        return unit.ToString();
    }

    /// <summary>A detail heading bounded to <see cref="SlackDetailHeadingLimit"/>; unchanged for every
    /// heading a producer has ever emitted. The cut lands on a whole character (#3622): a heading IS the
    /// detail's identity, and one ending in half an emoji or a letter shorn of its accent names a
    /// different thing.</summary>
    private static string SlackHeading(string heading) =>
        heading.Length <= SlackDetailHeadingLimit ? heading : heading[..SlackCutLength(heading, SlackDetailHeadingLimit)] + "...";

    /// <summary>
    /// A heading as mrkdwn: cut as raw text (<see cref="SlackHeading"/>), then escaped, then held to what a
    /// field's <c>*heading*</c> may carry (<see cref="SlackFieldTextLimit"/> less the two asterisks) at the last
    /// whole entity, because a heading made of <c>&amp;</c> grows fivefold when it is escaped.
    /// </summary>
    private static string SlackEscapedHeading(string heading) =>
        SlackEscapedBounded(SlackHeading(heading), SlackFieldTextLimit - 2);

    /// <summary>
    /// <paramref name="raw"/> escaped for mrkdwn and inside <paramref name="limit"/> characters of escaped text.
    /// The text is cut BEFORE it is escaped, on a whole character, so a cut never lands inside an entity; one that
    /// still has to be cut ends in <c>...</c>.
    /// </summary>
    internal static string SlackEscapedBounded(string? raw, int limit)
    {
        if (string.IsNullOrEmpty(raw))
        {
            return string.Empty;
        }

        var escaped = SlackEscape(raw);
        return escaped.Length <= limit
            ? escaped
            : SlackEscape(raw[..SlackEscapedFit(raw, limit)]) + "...";
    }

    /// <summary>
    /// The length of the longest leading stretch of <paramref name="raw"/>, ending on a whole character, whose
    /// escaped form (<see cref="SlackEscape"/>) is at most <paramref name="limit"/> characters.
    /// </summary>
    private static int SlackEscapedFit(string raw, int limit)
    {
        var cost = 0;
        var fit = 0;
        while (fit < raw.Length)
        {
            var next = raw[fit] switch { '&' => 5, '<' or '>' => 4, _ => 1 };
            if (cost + next > limit)
            {
                break;
            }

            cost += next;
            fit++;
        }

        return SlackCutLength(raw, fit);
    }

    /// <summary>
    /// One detail field's text object inside <see cref="SlackFieldTextLimit"/>. A long value keeps its leading stretch,
    /// on a whole character (<see cref="SlackCutLength"/>, #3622), and states how many characters were omitted and
    /// where the whole value is. The count is in text elements, not UTF-16 units.
    /// </summary>
    private static string SlackFieldText(string label, string value) =>
        SlackBoundedText($"*{SlackEscape(label)}:*\n", value, SlackFieldTextLimit);

    /// <summary>
    /// <paramref name="prefix"/> over <paramref name="value"/> within <paramref name="limit"/>, stating any cut, shared
    /// by field and record text (#3644).
    /// </summary>
    private static string SlackBoundedText(string prefix, string rawValue, int limit)
    {
        /* The value arrives raw and is escaped after it is cut (see SlackEscapedBounded), so the cut never
           lands inside an entity and the omitted count is in the characters the reader would count. */
        var escapedValue = SlackEscape(rawValue);
        if (prefix.Length + escapedValue.Length <= limit)
        {
            return prefix + escapedValue;
        }

        static string Note(int omitted) => string.Create(CultureInfo.InvariantCulture,
            $"... ({omitted:N0} more characters{SlackOmissionPointer.TrimEnd('.')})");

        /* The label is producer-controlled and short; a label that alone crowds the field is bounded so
           the arithmetic below stays positive. */
        if (prefix.Length > limit / 2)
        {
            prefix = prefix[..SlackCutLength(prefix, limit / 2)];
        }

        var keep = SlackEscapedFit(rawValue, Math.Max(0, limit - prefix.Length - Note(rawValue.Length).Length));
        /* Counting the omitted characters IS a walk of the omitted tail — the pre-#3622 subtraction counted
           units, which is the thing that was wrong — so this costs the tail's length, once, on the
           truncation path only. Every producer bounds its values upstream (the analysis formatter cuts
           drill-down text at 300 characters; the longest measured field is 318), so the tail is short in
           practice and the cost is the value's own length in the worst case (review note on #3625). */
        var note = Note(new StringInfo(rawValue[keep..]).LengthInTextElements);
        return prefix + SlackEscape(rawValue[..keep]) + note;
    }

    /// <summary>
    /// Length of the longest leading stretch of <paramref name="text"/> within <paramref name="limit"/> UTF-16 units
    /// that does not split a grapheme cluster (#3622). System.Text.Json turns a lone surrogate into U+FFFD, so a split
    /// delivers a wrong payload. Every Slack cut in this builder goes through here (#3493, #3612).
    ///
    /// <para>A single element wider than the limit (combining-mark runs) falls back to a code-point cut, so the
    /// hard-split loop always advances.</para>
    /// </summary>
    internal static int SlackCutLength(ReadOnlySpan<char> text, int limit)
    {
        if (text.Length <= limit)
        {
            return text.Length;
        }

        if (limit <= 0)
        {
            return 0;
        }

        /* text.Length > limit here, so the window is never empty while cut <= limit, and every element is
           at least one unit wide, so the walk terminates at the first element that would cross.

           The window handed to the segmenter ends two units past the limit, not at the end of the text.
           Two units hold any scalar that straddles the limit whole, and grapheme boundaries are decided
           between one scalar and the next (every rule's context is to the LEFT), so every boundary
           decision at or before the limit is the one the full text would make: an element that ends
           inside the window ends where the full text ends it, and an element that reaches the window's
           end has crossed the limit however the full text would segment the rest of it. That is what
           makes the cost claim in the doc block true — without the window, one run of combining marks
           makes this call scan to the end of the text before concluding that it crosses (review note on
           #3625). */
        var cut = 0;
        while (true)
        {
            var window = text.Slice(cut, Math.Min(text.Length - cut, limit - cut + 2));
            var element = StringInfo.GetNextTextElementLength(window);
            if (cut + element > limit)
            {
                break;
            }

            cut += element;
        }

        if (cut > 0)
        {
            return SlackBeforeEntity(text, cut);
        }

        /* No whole element fits: a code-point boundary keeps the payload valid and the caller moving. */
        return char.IsHighSurrogate(text[limit - 1]) && char.IsLowSurrogate(text[limit]) ? limit - 1 : limit;
    }

    /// <summary>
    /// <paramref name="cut"/>, moved back to the start of the entity (<c>&amp;amp;</c>, <c>&amp;lt;</c>, <c>&amp;gt;</c>) it
    /// would otherwise fall inside, so escaped text is never cut into half an entity. Unchanged when it falls
    /// on no entity, or when backing off would leave nothing.
    /// </summary>
    private static int SlackBeforeEntity(ReadOnlySpan<char> text, int cut)
    {
        for (var back = 1; back <= 4 && back <= cut; back++)
        {
            var start = cut - back;
            if (text[start] != '&')
            {
                continue;
            }

            var tail = text[start..];
            if ((tail.StartsWith("&amp;", StringComparison.Ordinal) && back < 5)
                || (tail.StartsWith("&lt;", StringComparison.Ordinal) && back < 4)
                || (tail.StartsWith("&gt;", StringComparison.Ordinal) && back < 4))
            {
                return start > 0 ? start : cut;
            }
        }

        return cut;
    }

    /// <summary>
    /// Builds a Slack incoming webhook Block Kit payload with a colored attachment sidebar.
    /// <para>A non-null <paramref name="triageUrl"/> (#2710) adds a mrkdwn link, not a url button (#6965): a
    /// webhook-only app cannot answer the button's interaction payload.</para>
    /// <para><paramref name="detailText"/> (#3297) renders as section blocks under the fields, split as needed (#3493,
    /// <see cref="AddSlackProseSections"/>). Details degrade to stay within <see cref="SlackMessageBlockLimit"/>
    /// (#3612, <see cref="AddSlackDetailBlocks"/>).</para>
    /// </summary>
    internal static string BuildSlackPayload(
        string metricName,
        string serverName,
        string currentValue,
        string thresholdValue,
        AlertBranding branding,
        bool isTest = false,
        AlertContext? context = null,
        string? triageUrl = null,
        string? detailText = null,
        string? displayName = null,
        DateTime? nowUtc = null)
    {
        var (hexColor, badgeText, emoji) = AlertSeverity.ForMetric(metricName, context?.SeverityOverride);
        var prose = AlertDetailText.ProseForDelivery(detailText, context);
        /* Human name in the header when present; ForMetric above keeps the immutable metric-name key. */
        var titleName = ExternalTitle(string.IsNullOrEmpty(displayName) ? metricName : displayName, context);
        /* One instant, local derived from it — see the Teams builder's note. */
        var utcNow = nowUtc ?? DateTime.UtcNow;
        var localNow = DateTime.SpecifyKind(utcNow, DateTimeKind.Utc).ToLocalTime();

        var title = isTest
            ? $"{emoji} TEST — {metricName}"
            : $"{emoji} {badgeText} — {titleName}";

        /* A header's text is capped by Slack at 150 characters; a longer one is cut on a whole character and
           ends in an ellipsis. */
        if (title.Length > SlackHeaderTextLimit)
        {
            title = title[..SlackCutLength(title, SlackHeaderTextLimit - 3)] + "...";
        }

        var blocks = new List<object>
        {
            new
            {
                type = "header",
                text = new { type = "plain_text", text = title, emoji = true }
            }
        };

        var fields = new List<object>();

        if (isTest)
        {
            fields.Add(new { type = "mrkdwn", text = "*Status:*\nWebhook configuration is working correctly" });
            fields.Add(new { type = "mrkdwn", text = string.Create(CultureInfo.InvariantCulture, $"*Sent at:*\n{localNow:yyyy-MM-dd HH:mm:ss}") });
        }
        else
        {
            fields.Add(new { type = "mrkdwn", text = SlackFieldText("Server", serverName) });
            var resourceName = DeriveResourceName(context);
            if (resourceName is not null)
                fields.Add(new { type = "mrkdwn", text = SlackFieldText("Resource", resourceName) });
            var database = DeriveResourceDatabase(context);
            if (!string.IsNullOrEmpty(database))
                fields.Add(new { type = "mrkdwn", text = SlackFieldText("Database", database) });
            fields.Add(new { type = "mrkdwn", text = SlackFieldText("Current Value", currentValue) });
            /* #5825: an alert resolution has no threshold, and an empty field says nothing. */
            if (!string.IsNullOrEmpty(thresholdValue))
                fields.Add(new { type = "mrkdwn", text = SlackFieldText("Threshold", thresholdValue) });
            fields.Add(new { type = "mrkdwn", text = string.Create(CultureInfo.InvariantCulture, $"*Time (UTC):*\n{utcNow:yyyy-MM-dd HH:mm:ss}") });
            fields.Add(new { type = "mrkdwn", text = string.Create(CultureInfo.InvariantCulture, $"*Time (Local):*\n{localNow:yyyy-MM-dd HH:mm:ss}") });
        }

        AddSlackFieldSections(blocks, fields);

        /* #3493 / #3612: the message is composed in three runs and budgeted in the order of what is
           FIXED first. The head (above: one header block and one field section, since the lead fields
           never exceed ten) and the footer (below: the triage button when there is one, and the context
           line — one or two blocks) are small and cannot yield; the structured details are bounded next,
           against what the head and footer leave under the 50-block limit less one block held for the
           prose when there is one; the prose is packed last into exactly what remains. Composed out of
           visual order because a budget can only count blocks that already exist. The visual order is
           unchanged: head, prose, details, footer — exactly where each has always rendered. */
        var footerBlocks = new List<object>();

        /* #5642: the newest-sample age, one small context block ahead of the triage link; it counts
           against the budget below with the rest of the footer. */
        var slackAgeLine = AlertDetailText.SampleAgeLineFor(context, prose);
        if (slackAgeLine is not null)
        {
            footerBlocks.Add(new
            {
                type = "context",
                elements = new object[] { new { type = "mrkdwn", text = slackAgeLine } }
            });
        }

        /* #2710: the triage-page link, above the footer so it reads as part of the alert rather than the
           boilerplate. #6965: a mrkdwn <url|label> link in a context block, not a url button. A url button
           still makes Slack send an interaction payload to the app, so a webhook-only app with no
           Interactivity Request URL showed "This app is not configured to handle interactive responses" on
           every click. A text link opens the page and sends nothing. The label and the URL are escaped for
           mrkdwn, and a pipe in the URL (it can only come from the operator's base URL, the query is
           percent-encoded) is percent-encoded so it cannot end the link target early. */
        if (triageUrl is not null)
        {
            var slackLinkUrl = SlackEscape(triageUrl).Replace("|", "%7C", StringComparison.Ordinal);
            footerBlocks.Add(new
            {
                type = "context",
                elements = new object[]
                {
                    new { type = "mrkdwn", text = $"<{slackLinkUrl}|{SlackEscape(TriageLink.LinkLabel(triageUrl))}>" }
                }
            });
        }

        var contextElements = new List<object>
        {
            new { type = "mrkdwn", text = $"Sent by {branding.EditionName}" }
        };
        if (!isTest && branding.SnoozeHint is not null)
        {
            contextElements.Add(new { type = "mrkdwn", text = branding.SnoozeHint });
        }

        footerBlocks.Add(new
        {
            type = "context",
            elements = contextElements
        });

        /* #3612: the structured details, inside the budget the head and footer leave — less the one
           block the prose needs to state itself when there is prose. The analysis pages that were lost
           carry their whole finding here and deliver no prose, so on them this budget is the fix; see
           AddSlackDetailBlocks for what drops first and how the omission is stated. */
        var detailBlocks = new List<object>();
        if (context?.Details is { Count: > 0 } details)
        {
            var proseReserve = prose is not null ? 1 : 0;
            AddSlackDetailBlocks(detailBlocks, details,
                blockBudget: SlackMessageBlockLimit - blocks.Count - footerBlocks.Count - proseReserve);
        }

        /* #3297: the prose detail, before the per-incident dividers; #3493: split across as many section
           blocks as its size needs, inside the block budget the head, details and footer leave over —
           at least one, because the details reserved it. */
        if (prose is not null)
        {
            AddSlackProseSections(blocks, SlackProseHeader, SlackEscape(prose),
                blockBudget: SlackMessageBlockLimit - blocks.Count - detailBlocks.Count - footerBlocks.Count);
        }

        blocks.AddRange(detailBlocks);
        blocks.AddRange(footerBlocks);

        /* #12629: Slack builds its desktop and phone notification from the fallback, so it names the alert and the server. */
        var fallback = SlackEscape(isTest ? title : $"{title} on {serverName}");
        var payload = new
        {
            attachments = new object[]
            {
                new { color = hexColor, fallback, blocks }
            }
        };

        return JsonSerializer.Serialize(payload, s_jsonOptions);
    }
}
