/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text.Json;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #10977: the plan_risk section of one saved projection, from what it saved (<c>detail.plan_risk</c>, written by
/// <see cref="DarlingMcpPerfCastSaveTools.PlanRiskOf"/>), in the shape of <c>get_headroom_projection</c>'s plan_risk section
/// (<see cref="DarlingMcpHeadroomPlanRisk"/>). Nothing is read live: the section is the one the save computed at its as_of.
/// </summary>
internal static class DarlingMcpSavedPlanRisk
{
    /// <summary>The projection was saved before saves kept plan_risk, so its detail holds neither plan_risk nor plan_risk_note.</summary>
    internal const string StatePlanRiskNotSaved = "plan_risk_not_saved";

    /// <summary>The save's plan_risk read failed or ran past its time, so the save kept plan_risk_note in place of the section.</summary>
    internal const string StateFailedAtSave = "failed_at_save";

    /// <summary>The saved section from <paramref name="detailJson"/>: its saved plan_risk as saved, else a section in the live shape with no
    /// query listed, in <see cref="StateFailedAtSave"/> with the saved note as its sentence, or in <see cref="StatePlanRiskNotSaved"/>.</summary>
    internal static object Of(string detailJson)
    {
        try
        {
            using var document = JsonDocument.Parse(detailJson);
            var root = document.RootElement;
            if (root.ValueKind == JsonValueKind.Object)
            {
                if (root.TryGetProperty("plan_risk", out var saved) && saved.ValueKind == JsonValueKind.Object)
                {
                    return saved.Clone();
                }

                if (root.TryGetProperty("plan_risk_note", out var note) && note.ValueKind == JsonValueKind.String && note.GetString() is { Length: > 0 } text)
                {
                    return DarlingMcpHeadroomPlanRisk.Status(StateFailedAtSave, text);
                }
            }
        }
        catch (JsonException)
        {
            /* An unreadable detail keeps no plan_risk either. */
        }

        return DarlingMcpHeadroomPlanRisk.Status(StatePlanRiskNotSaved,
            "The projection was saved before saves kept the plan_risk section, so no plan risks are given from it. A new save keeps them, and get_headroom_projection gives today's.");
    }

    /// <summary>The saved detail as the listed projection shows it: without plan_risk and plan_risk_note, which the one-projection answer
    /// gives as its plan_risk section, so the section is not carried twice.</summary>
    internal static JsonElement DetailWithoutPlanRisk(JsonElement detail)
    {
        if (detail.ValueKind != JsonValueKind.Object
            || !(detail.TryGetProperty("plan_risk", out _) || detail.TryGetProperty("plan_risk_note", out _)))
        {
            return detail;
        }

        var buffer = new System.IO.MemoryStream();
        using (var writer = new Utf8JsonWriter(buffer))
        {
            writer.WriteStartObject();
            foreach (var property in detail.EnumerateObject())
            {
                if (string.Equals(property.Name, "plan_risk", StringComparison.Ordinal) || string.Equals(property.Name, "plan_risk_note", StringComparison.Ordinal))
                {
                    continue;
                }

                property.WriteTo(writer);
            }

            writer.WriteEndObject();
        }

        using var document = JsonDocument.Parse(buffer.ToArray());
        return document.RootElement.Clone();
    }
}
