/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Investigations;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The force-plan bot (#2138) judges and journals. It forces nothing: every string literal in the compiled
/// <c>PerformanceMonitor.Darling.Service</c> assembly is searched for <c>sp_query_store_force_plan</c>,
/// <c>sp_query_store_unforce_plan</c> and <c>FREEPROCCACHE</c>. This reads the DLL's bytes, so it also sees SQL built inline.
/// Approved plan changes run in the Remediation assembly, which only the force tools and the approval press reach.
///
/// <para>Scope, stated so it cannot be overread: the search is the SERVICE assembly, which is the
/// process that holds connections to monitored servers.
/// <c>PerformanceMonitor.Analysis.FactRemediation</c> deliberately RENDERS these statements as text
/// — that is the copy-and-run remediation script an operator reads, has done since long before this
/// feature, and executes with their own hands. Rendering advice and executing it are different acts,
/// and only the second one is what "cannot write" is about.</para>
/// </summary>
[Trait("Stage", "Guard")]
public sealed class PlanForceNoWritePathTests
{
    /// <summary>The statements that change a monitored server's behaviour. Nothing else in the
    /// force-plan feature can write, so these three are the whole surface.</summary>
    private static readonly string[] WriteStatements =
    {
        "sp_query_store_force_plan",
        "sp_query_store_unforce_plan",
        "FREEPROCCACHE",
    };

    [Fact]
    public void TheShippedServiceAssembly_ContainsNoForceUnforceOrEvictStatement()
    {
        var assembly = typeof(PlanForceBot).Assembly;
        Assert.Equal("PerformanceMonitor.Darling.Service", assembly.GetName().Name);

        var path = assembly.Location;
        Assert.False(string.IsNullOrEmpty(path), "the service assembly must be on disk to be searched");

        var bytes = File.ReadAllBytes(path);

        /* String literals live in the metadata user-string heap as UTF-16, so decoding the whole file
           as UTF-16 surfaces every one of them. Both byte alignments are decoded because the heap's
           offset within the file is not guaranteed even. Type and member names are UTF-8 in a
           different heap, so a method called ForcePlanAsync cannot produce a false positive here —
           only an actual literal can. */
        var decoded = new[]
        {
            Encoding.Unicode.GetString(bytes),
            Encoding.Unicode.GetString(bytes, 1, bytes.Length - 1),
        };

        foreach (var statement in WriteStatements)
        {
            foreach (var text in decoded)
            {
                Assert.False(
                    text.Contains(statement, StringComparison.OrdinalIgnoreCase),
                    $"'{statement}' appears as a string literal in {Path.GetFileName(path)}. " +
                    "The service assembly holds no plan write (#2138): approved writes live in the Remediation assembly.");
            }
        }
    }

    /// <summary>
    /// #5632 Phase A (review round 2, L6): the agent hand-off docs teach no write. <c>Darling/AGENTS.example.md</c> is meant
    /// to be pasted into an operator's own agent's instructions, and the README section "Hand an alert to your own agent"
    /// describes that hand-off, so a write statement named in either one teaches an agent to run it. Both are read as
    /// text and held to the same <see cref="WriteStatements"/> the service assembly is.
    /// </summary>
    [Fact]
    public void TheAgentHandOffDocs_NameNoForceUnforceOrEvictStatement()
    {
        string darling = Path.Combine(RepoRoot(), "Darling");
        string agents = File.ReadAllText(Path.Combine(darling, "AGENTS.example.md"));
        string section = MarkdownSection(File.ReadAllText(Path.Combine(RepoRoot(), "docs", "darling", "agents-and-alert-sources.md")), "Hand an alert to your own agent"); // #6416: moved from Darling/README.md

        foreach (var (name, text) in new[] { ("Darling/AGENTS.example.md", agents), ("docs/darling/agents-and-alert-sources.md \"Hand an alert to your own agent\"", section) })
        {
            foreach (var statement in WriteStatements)
            {
                Assert.False(
                    text.Contains(statement, StringComparison.OrdinalIgnoreCase),
                    $"{name} names '{statement}'. The agent hand-off docs must not teach an agent a write (#5632).");
            }
        }
    }

    /// <summary>The body of the markdown section whose heading contains <paramref name="heading"/>: from that heading to
    /// the next heading of the same or a higher level. Fails when the heading is gone, so a rename cannot empty the
    /// scan.</summary>
    private static string MarkdownSection(string markdown, string heading)
    {
        var lines = markdown.Split('\n');
        int start = Array.FindIndex(lines, l => l.TrimStart().StartsWith('#') && l.Contains(heading, StringComparison.Ordinal));
        Assert.True(start >= 0, $"The README heading \"{heading}\" moved or was renamed; point the guard at it again.");

        int level = lines[start].TrimStart().TakeWhile(ch => ch == '#').Count();
        var body = new StringBuilder();
        for (int i = start + 1; i < lines.Length; i++)
        {
            string trimmed = lines[i].TrimStart();
            int next = trimmed.TakeWhile(ch => ch == '#').Count();
            if (next > 0 && next <= level && trimmed.Length > next && trimmed[next] == ' ') break;
            body.Append(lines[i]).Append('\n');
        }

        Assert.True(body.Length > 0, $"The README section \"{heading}\" is empty.");
        return body.ToString();
    }

    private static string RepoRoot([CallerFilePath] string thisFile = "")
    {
        var dir = Path.GetDirectoryName(thisFile);
        while (dir is not null && !File.Exists(Path.Combine(dir, "PerformanceMonitor.sln")))
        {
            dir = Path.GetDirectoryName(dir);
        }

        return dir ?? throw new InvalidOperationException("PerformanceMonitor.sln not found above " + thisFile);
    }

    /// <summary>
    /// #5632 step 7: <see cref="StoreOwnerSource"/> hands the store owner's data source to MCP tool code, so the force tools can read one
    /// server's remediation slot, which the <c>mcp</c> role cannot read. It is registered in the MCP host's services, so any tool method could
    /// ask for it by type and then read or write the store as the owner. This pin keeps it to the one class: no other MCP tool method takes it,
    /// and the force tools take it as a service parameter, never as a client argument.
    /// </summary>
    [Fact]
    public void OnlyTheForceToolClass_TakesTheStoreOwnerSource()
    {
        var takers = typeof(PlanForceBot).Assembly.GetTypes()
            .SelectMany(type => type.GetMethods(BindingFlags.Instance | BindingFlags.Static | BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.DeclaredOnly))
            .Where(method => method.GetCustomAttributes(typeof(ModelContextProtocol.Server.McpServerToolAttribute), false).Length > 0)
            .Where(method => method.GetParameters().Any(parameter => parameter.ParameterType == typeof(StoreOwnerSource)))
            .Select(method => method.DeclaringType!.Name + "." + method.Name)
            .OrderBy(name => name, StringComparer.Ordinal)
            .ToList();

        Assert.Equal(new[]
        {
            /* #14039: the agent identity tools read and write config.agent_identities, which only the store owner can do. */
            nameof(DarlingMcpAgentIdentityTools) + "." + nameof(DarlingMcpAgentIdentityTools.ListAgentIdentities),
            nameof(DarlingMcpAgentIdentityTools) + "." + nameof(DarlingMcpAgentIdentityTools.MarkAgentIdentity),
            nameof(DarlingMcpAgentIdentityTools) + "." + nameof(DarlingMcpAgentIdentityTools.SuggestAgentIdentities),
            nameof(DarlingMcpAgentIdentityTools) + "." + nameof(DarlingMcpAgentIdentityTools.UnmarkAgentIdentity),
            /* #6394: a new webhook signing key is sealed for the destination's stored sealed generic URL, which the mcp role cannot read, so the tool reads that URL as the store owner. */
            /* #9641: the three alert source writes create, change and drop a database login, which the mcp role cannot do, so they run on the owner source, behind mcp.allowWrites and mcp.allowServerAdmin. */
            nameof(DarlingMcpAlertSourceTools) + "." + nameof(DarlingMcpAlertSourceTools.AddAlertSource),
            nameof(DarlingMcpAlertSourceTools) + "." + nameof(DarlingMcpAlertSourceTools.RemoveAlertSource),
            nameof(DarlingMcpAlertSourceTools) + "." + nameof(DarlingMcpAlertSourceTools.RotateAlertSource),
            nameof(DarlingMcpAlertTools) + "." + nameof(DarlingMcpAlertTools.GenerateWebhookSigningKey),
            /* #9644: a password key reset marks the key row replaced and counts sealed values, which only the store owner can do, and it asks for the key's fingerprint first. */
            nameof(DarlingMcpPasswordKeyTools) + "." + nameof(DarlingMcpPasswordKeyTools.ResetPasswordKey),
            nameof(DarlingMcpPlanForceTools) + "." + nameof(DarlingMcpPlanForceTools.CreatePlanGuide),
            nameof(DarlingMcpPlanForceTools) + "." + nameof(DarlingMcpPlanForceTools.DropPlanGuide),
            nameof(DarlingMcpPlanForceTools) + "." + nameof(DarlingMcpPlanForceTools.EvictCachedPlan),
            nameof(DarlingMcpPlanForceTools) + "." + nameof(DarlingMcpPlanForceTools.ForceQueryStorePlan),
            nameof(DarlingMcpPlanForceTools) + "." + nameof(DarlingMcpPlanForceTools.KillSession),
            nameof(DarlingMcpPlanForceTools) + "." + nameof(DarlingMcpPlanForceTools.RecompileModule),
            nameof(DarlingMcpPlanForceTools) + "." + nameof(DarlingMcpPlanForceTools.UnforceQueryStorePlan),
            /* #6230: the undo is the way back from a force, run by the same code the web route runs; its gate is the force tools (that server force_plan switch and remediation login). */
            nameof(DarlingMcpPlanUndoTools) + "." + nameof(DarlingMcpPlanUndoTools.UndoPlanChange),
        /* #6269: the server action switch tool writes config.config_server_actions, which only the store owner can write. */
        nameof(DarlingMcpServerActionTools) + "." + nameof(DarlingMcpServerActionTools.SetServerAction),
        /* #6569: set_alert_threshold_override is a Level 2 agent action, so it takes the owner source and the service, not the mcp login, writes its action rows. */
        nameof(DarlingMcpThresholdOverrideTools) + "." + nameof(DarlingMcpThresholdOverrideTools.SetAlertThresholdOverride),
        /* #9642: the web access tools write config.web_access_groups and config.web_access_advanced, which only the store owner can execute (the mcp login holds no grant). */
        nameof(DarlingMcpWebAccessTools) + "." + nameof(DarlingMcpWebAccessTools.CreateWebAccessGroup),
        nameof(DarlingMcpWebAccessTools) + "." + nameof(DarlingMcpWebAccessTools.DeleteWebAccessGroup),
        nameof(DarlingMcpWebAccessTools) + "." + nameof(DarlingMcpWebAccessTools.GetWebAccessGroups),
        nameof(DarlingMcpWebAccessTools) + "." + nameof(DarlingMcpWebAccessTools.RotateWebAccessGroupToken),
        nameof(DarlingMcpWebAccessTools) + "." + nameof(DarlingMcpWebAccessTools.SetAdvancedWebAccess),
        nameof(DarlingMcpWebAccessTools) + "." + nameof(DarlingMcpWebAccessTools.UpdateWebAccessGroup),
        }, takers);
    }

    /// <summary>
    /// #5632 step 7: the service now references the Remediation assembly, for ONE class. Two proofs that the door has one hinge. By
    /// reflection: no field, property, method signature or local of any other service type names a Remediation type, and the executor
    /// itself is named only by <c>DarlingMcpPlanForceTools</c> (and the compiler's nested types for its async bodies). By source: the
    /// Remediation namespace and the executor's name appear in no other service file, and never in <see cref="PlanForceBot"/>'s.
    /// </summary>
    [Fact]
    public void OnlyTheForceToolClass_TouchesTheRemediationAssembly()
    {
        var service = typeof(PlanForceBot).Assembly;
        var remediation = typeof(PerformanceMonitor.Darling.Remediation.SqlServerRemediationExecutor).Assembly;
        const BindingFlags all = BindingFlags.Instance | BindingFlags.Static | BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.DeclaredOnly;

        static IEnumerable<Type> Flatten(Type type)
        {
            yield return type;
            if (type.HasElementType && type.GetElementType() is Type element)
                foreach (var nested in Flatten(element))
                    yield return nested;
            foreach (var argument in type.IsGenericType ? type.GetGenericArguments() : Array.Empty<Type>())
                foreach (var nested in Flatten(argument))
                    yield return nested;
        }

        static Type Owner(Type type) => type.DeclaringType is { } outer ? Owner(outer) : type;

        var offenders = new SortedSet<string>(StringComparer.Ordinal);
        foreach (var type in service.GetTypes())
        {
            var used = new List<Type>();
            if (type.BaseType is not null)
                used.Add(type.BaseType);
            used.AddRange(type.GetInterfaces());
            used.AddRange(type.GetFields(all).Select(f => f.FieldType));
            used.AddRange(type.GetProperties(all).Select(p => p.PropertyType));
            foreach (var method in type.GetMethods(all).Cast<MethodBase>().Concat(type.GetConstructors(all)))
            {
                if (method is MethodInfo info)
                    used.Add(info.ReturnType);
                used.AddRange(method.GetParameters().Select(p => p.ParameterType));
                if (method.GetMethodBody() is { } body)
                    used.AddRange(body.LocalVariables.Select(l => l.LocalType));
            }

            if (used.SelectMany(Flatten).Any(t => t.Assembly == remediation))
                offenders.Add(Owner(type).Name);
        }

        /* #7109: the approval press is the second door. It runs the plan tool class's own prepare and write steps after a person's two presses,
           and holds the executor only in the closure that calls the tool's write step. */
        Assert.Equal(new[] { nameof(ActionProposalPress), nameof(DarlingMcpPlanForceTools) }, offenders);

        var botTypes = service.GetTypes().Where(t => Owner(t) == typeof(PlanForceBot)).ToList();
        Assert.NotEmpty(botTypes);
        Assert.DoesNotContain(offenders, name => name == nameof(PlanForceBot));
    }

    [Fact]
    public void TheExecutorsName_AppearsInOneServiceSourceFile_AndNeverInThePlanForceBot()
    {
        var serviceDir = Path.Combine(RepoRoot(), "Darling", "PerformanceMonitor.Darling.Service");
        var files = Directory.GetFiles(serviceDir, "*.cs", SearchOption.AllDirectories)
            .Where(f => !f.Contains(Path.DirectorySeparatorChar + "obj" + Path.DirectorySeparatorChar, StringComparison.Ordinal)
                && !f.Contains(Path.DirectorySeparatorChar + "bin" + Path.DirectorySeparatorChar, StringComparison.Ordinal))
            .ToArray();
        Assert.NotEmpty(files);

        var naming = files
            .Where(f =>
            {
                var code = CSharpSourceWalker.StripCommentsAndStrings(File.ReadAllText(f));
                return code.Contains("SqlServerRemediationExecutor", StringComparison.Ordinal)
                    || code.Contains("Darling.Remediation", StringComparison.Ordinal);
            })
            .Select(Path.GetFileName)
            .OrderBy(n => n, StringComparer.OrdinalIgnoreCase)
            .ToArray();
        /* #7109: ActionProposalPress.cs is the approval path, which runs the plan tool class's prepare and write steps. */
        Assert.Equal(new[] { "ActionProposalPress.cs", "DarlingMcpPlanForceTools.cs", "DarlingMcpPlanForceTools.Kill.cs", "DarlingMcpPlanForceTools.PlanGuide.cs", "DarlingMcpPlanForceTools.PrepareWrite.cs", "DarlingMcpPlanForceTools.Proposal.cs", "DarlingMcpPlanForceTools.RecompileModule.cs" }, naming);
        Assert.DoesNotContain("PlanForceBot.cs", naming);
    }
}
