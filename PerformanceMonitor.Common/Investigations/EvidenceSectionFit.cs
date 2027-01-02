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
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace PerformanceMonitor.Common.Investigations;

/// <summary>Holds an investigation evidence section to the size cap, the same way in Lite and Darling.</summary>
internal static class EvidenceSectionFit
{
    /// <summary>The cap on one section's content, in bytes: the report evidence's cap, aliased (#3684).</summary>
    public const int MaxSectionBytes = InvestigationToolCore.MaxEvidenceBytes;

    /// <summary>The bytes <paramref name="json"/> takes as PostgreSQL prints a jsonb (<c>octet_length(content::text)</c>, which is
    /// what the table's check holds to the cap): PostgreSQL puts a space after every structural colon and comma, so each
    /// colon and comma is counted twice, strings included, which only over-counts.</summary>
    internal static int StoredBytes(string json)
    {
        var extra = 0;
        foreach (var c in json)
        {
            if (c == ':' || c == ',')
                extra++;
        }

        return Encoding.UTF8.GetByteCount(json) + extra;
    }

    /// <summary>
    /// The section's JSON held to <see cref="MaxSectionBytes"/>. Rows come off the tail (lowest-ranked) and are counted in
    /// <c>rows_dropped</c>.
    /// No rows is a true "nothing found". <paramref name="databasesDropped"/> is written even when 0, and
    /// <paramref name="collectorsNotRun"/> only when not empty (#10519). <paramref name="rowsCut"/> is how many rows the
    /// section's read left out of <paramref name="rows"/>, counted in <c>rows_dropped</c> too.
    /// </summary>
    internal static string Fit(DateTime from, DateTime to, List<JsonObject> rows, int? databasesDropped = null, IReadOnlyList<string>? collectorsNotRun = null, int rowsCut = 0)
    {
        var dropped = 0;
        while (true)
        {
            var content = new JsonObject
            {
                ["window_start"] = from.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture),
                ["window_end"] = to.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture),
                ["rows"] = new JsonArray(rows.GetRange(0, rows.Count - dropped).ConvertAll(r => (JsonNode?)r.DeepClone()).ToArray()),
            };
            /* #6002: a ready section that found nothing says so: a frozen true negative, never a dropped section. */
            if (rows.Count == 0)
                content["status"] = "empty";
            if (dropped + rowsCut > 0)
                content["rows_dropped"] = dropped + rowsCut;
            if (databasesDropped is not null)
                content["databases_dropped"] = databasesDropped;
            /* #10519: a section frozen with a collector that never ran past the window end names it, so its empty list for that
               collector's part is not read as "nothing found". Left out when every collector ran. */
            if (collectorsNotRun is { Count: > 0 })
                content["collectors_not_run"] = new JsonArray(collectorsNotRun.Select(name => (JsonNode?)JsonValue.Create(name)).ToArray());
            var json = content.ToJsonString();
            if (StoredBytes(json) <= MaxSectionBytes || dropped >= rows.Count)
                return json;
            dropped++;
        }
    }

    /// <summary>
    /// The <c>blocking_chains</c> content (#6002): <see cref="Fit"/> places rows without report XML, then each kept row's XML takes what
    /// is left of <see cref="MaxSectionBytes"/> in row order, cut and flagged <c>report_xml_truncated: true</c> when it does not fit
    /// (to nothing below <see cref="MinReportXmlChars"/>). A cut report does not parse, so under <c>maskLiterals</c> or
    /// <c>metadataOnly</c> the masker withholds it whole.
    /// <para>Each row with a report first reserves its floor, so an earlier report cannot push a later row's flag over the cap (the
    /// store then refuses the write). When the floors do not fit, rows come off the tail, counted in <c>rows_dropped</c>.</para>
    /// </summary>
    internal static string FitReportXml(
        DateTime from, DateTime to, List<JsonObject> rows, IReadOnlyList<string?> reportXml, IReadOnlyList<string>? collectorsNotRun = null, int rowsCut = 0)
    {
        var content = JsonNode.Parse(Fit(from, to, rows, collectorsNotRun: collectorsNotRun, rowsCut: rowsCut))!.AsObject();
        var kept = content["rows"]!.AsArray();
        for (var i = 0; i < kept.Count && i < reportXml.Count; i++)
        {
            if (string.IsNullOrEmpty(reportXml[i]))
                continue;
            kept[i]!.AsObject()["report_xml"] = "";
            kept[i]!.AsObject()["report_xml_truncated"] = true;
        }

        while (kept.Count > 0 && FittedBytes(content) > MaxSectionBytes)
        {
            kept.RemoveAt(kept.Count - 1);
            content["rows_dropped"] = (content["rows_dropped"]?.GetValue<int>() ?? 0) + 1;
        }

        for (var i = 0; i < kept.Count && i < reportXml.Count; i++)
        {
            var xml = reportXml[i];
            if (string.IsNullOrEmpty(xml))
                continue;
            var row = kept[i]!.AsObject();
            row.Remove("report_xml_truncated");
            row["report_xml"] = xml;
            if (FittedBytes(content) <= MaxSectionBytes)
                continue;

            /* The longest prefix that fits, by halving: the bytes a prefix takes grow with its length. The floor ("") is known
               to fit, so the search always ends inside the cap. */
            row["report_xml_truncated"] = true;
            int low = 0, high = xml.Length - 1;
            while (low < high)
            {
                var mid = (low + high + 1) / 2;
                row["report_xml"] = Prefix(xml, mid);
                if (FittedBytes(content) <= MaxSectionBytes)
                    low = mid;
                else
                    high = mid - 1;
            }

            /* #8090: a prefix shorter than an opening element's worth parses as nothing and costs a row of the reader's attention
               (a few bytes of room left "<" flagged truncated); it is cut to nothing instead, flagged the same way. */
            row["report_xml"] = Prefix(xml, low < MinReportXmlChars ? 0 : low);
        }

        return content.ToJsonString(Relaxed);
    }

    /// <summary>
    /// The fewest characters a cut <c>report_xml</c> keeps (#8090). When the longest prefix under <see cref="MaxSectionBytes"/> is shorter,
    /// <see cref="FitReportXml"/> stores <c>""</c> with <c>report_xml_truncated: true</c> rather than a fragment nothing can parse.
    /// </summary>
    internal const int MinReportXmlChars = 64;

    /// <summary>XML kept as written (<c>&lt;</c>, not its <c><</c> escape), as the jsonb column prints it, so the cap counts
    /// what is stored.</summary>
    private static readonly JsonSerializerOptions Relaxed = new() { Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping };

    private static int FittedBytes(JsonObject content) => StoredBytes(content.ToJsonString(Relaxed));

    /// <summary>The first <paramref name="length"/> characters, one fewer when that would split a surrogate pair.</summary>
    private static string Prefix(string text, int length) =>
        length > 0 && char.IsHighSurrogate(text[length - 1]) ? text[..(length - 1)] : text[..length];

    /// <summary>Builds the <c>tempdb</c> section row and trims from the tail of <c>active_queries</c> then <c>timeline</c> if the envelope would
    /// exceed <see cref="MaxSectionBytes"/>. A trim writes <c>active_queries_dropped</c> or <c>timeline_dropped</c> (#10367).
    /// <paramref name="collectorsNotRun"/> is the list <see cref="Fit"/> writes as <c>collectors_not_run</c> around this row. The fit check counts
    /// that key's bytes too, so <see cref="Fit"/> never has to drop the only row for them (#10519).</summary>
    internal static JsonObject FitTempDbRow(
        DateTime from, DateTime to, List<JsonObject> timeline, List<JsonObject> holders, List<JsonObject> queries,
        IReadOnlyList<string>? collectorsNotRun = null)
    {
        var row = new JsonObject
        {
            ["timeline"] = new JsonArray(timeline.Select(x => (JsonNode?)x.DeepClone()).ToArray()),
            ["log_holders"] = new JsonArray(holders.Select(x => (JsonNode?)x.DeepClone()).ToArray()),
            ["active_queries"] = new JsonArray(queries.Select(x => (JsonNode?)x.DeepClone()).ToArray()),
        };

        bool Fits()
        {
            var envelope = new JsonObject
            {
                ["window_start"] = from.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture),
                ["window_end"] = to.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture),
                ["rows"] = new JsonArray(row.DeepClone()),
            };
            /* #10519: Fit adds collectors_not_run around the one row, so the bytes measured here carry it too, built the
               same way. Without it a row within those bytes of the cap passed here and Fit then dropped the whole row. */
            if (collectorsNotRun is { Count: > 0 })
                envelope["collectors_not_run"] = new JsonArray(collectorsNotRun.Select(name => (JsonNode?)JsonValue.Create(name)).ToArray());
            return StoredBytes(envelope.ToJsonString()) <= MaxSectionBytes;
        }

        /* #10367: a cut says how many rows it took, the way deadlocks' objects_dropped does, and the count is set before
           each fit check so its own bytes count against the cap. Left out when nothing was cut. */
        var activeArray = (JsonArray)row["active_queries"]!;
        var timelineArray = (JsonArray)row["timeline"]!;
        var activeKept = activeArray.Count;
        var timelineKept = timelineArray.Count;

        void RecordDrops()
        {
            if (activeKept > activeArray.Count)
                row["active_queries_dropped"] = activeKept - activeArray.Count;
            if (timelineKept > timelineArray.Count)
                row["timeline_dropped"] = timelineKept - timelineArray.Count;
        }

        while (activeArray.Count > 0 && !Fits())
        {
            activeArray.RemoveAt(activeArray.Count - 1);
            RecordDrops();
        }

        while (timelineArray.Count > 1 && !Fits())
        {
            timelineArray.RemoveAt(timelineArray.Count - 1);
            RecordDrops();
        }

        return row;
    }
}
