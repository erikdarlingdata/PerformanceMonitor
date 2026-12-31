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
using System.Threading.Tasks;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: reads only the scratch database McpEveryReadStore mints. */
/// <summary>
/// A server whose collectors only ever failed has nothing stored, so no read may answer <c>empty</c> for it: that word says somebody
/// looked and there was nothing. This asks every read the MCP server lists that takes a <c>server_name</c>, for one such server of each
/// engine, over the read's own default window and over the seed's window, with and without a database, and once per view.
///
/// <para>An <c>empty</c> that stays the same when every collected table is gone is about the store's own
/// records (its mutes, tags, investigations), and is not held to the rule.</para>
/// </summary>
[Collection("gap-cache-serial")]
[Trait("Covers", "AllMcpTools")]
public sealed class McpEveryReadNothingCollectedLiveTests : IClassFixture<McpEveryReadStore>
{
    /// <summary>The least share of the asked reads that answer something other than a refusal or an error.</summary>
    private const double AnsweredShare = 0.9;

    /// <summary>The reads of a capture that is off until an operator marks an agent identity: nothing failed here, it was never asked for.</summary>
    private static readonly string[] OffUntilMarked = ["get_agent_activity", "get_agent_permission_changes"];

    private readonly McpEveryReadStore _store;

    public McpEveryReadNothingCollectedLiveTests(McpEveryReadStore store) => _store = store;

    [Fact]
    public async Task AServerWhoseCollectorsOnlyFailed_IsNeverAnsweredEmpty_OnAnyReadOfCollectedData()
    {
        Assert.SkipWhen(!_store.Available, McpEveryReadStore.SkipReason);
        var ct = TestContext.Current.CancellationToken;

        var servers = new List<string>();
        foreach (var engine in new[] { McpEveryReadStore.SqlServer, McpEveryReadStore.Postgres })
        {
            servers.Add(await _store.AddServerWithOnlyFailedRunsAsync(engine, ct));
        }

        var asked = _store.Tools.Where(t => t.Takes("server_name") && !OffUntilMarked.Contains(t.Name)).ToList();
        var empties = new List<(McpEveryReadTool Tool, Dictionary<string, object?> Arguments, McpEveryReadAnswer Answer)>();
        var notAnswered = new List<string>();
        foreach (var tool in asked)
        {
            var answered = false;
            var refusal = "";
            foreach (var arguments in servers.SelectMany(server => Calls(tool, server)))
            {
                var answer = await _store.CallAsync(tool.Name, arguments);
                if (answer.IsError || answer.Status is "invalid" or "error")
                {
                    refusal = $"{answer.NotDataReason} [{McpEveryReadStore.Describe(arguments)}]";
                    continue;
                }

                answered = true;
                if (answer.Status == "empty")
                {
                    empties.Add((tool, arguments, answer));
                }
            }

            if (!answered) notAnswered.Add($"{tool.Name}: {refusal}");
        }

        await _store.DropCollectedTablesAsync(ct);
        var broken = new SortedDictionary<string, string>(StringComparer.Ordinal);
        var ownRecords = new SortedSet<string>(StringComparer.Ordinal);
        foreach (var (tool, arguments, answer) in empties)
        {
            if ((await _store.CallAsync(tool.Name, arguments)).Status == "empty")
            {
                ownRecords.Add(tool.Name);
            }
            else
            {
                var call = arguments.TryGetValue("view", out var view) ? $"{tool.Name} {view}" : tool.Name;
                broken.TryAdd(call, $"{call}: {answer.NotDataReason} [{McpEveryReadStore.Describe(arguments)}]");
            }
        }

        TestContext.Current.TestOutputHelper?.WriteLine(
            $"{_store.Tools.Count} tools listed, {asked.Count} take a server_name and were asked, {notAnswered.Count} only refused the call."
            + Environment.NewLine + $"{ownRecords.Count} answered empty about the store's own records: {string.Join(", ", ownRecords)}"
            + Environment.NewLine + string.Join(Environment.NewLine, notAnswered));

        Assert.True(broken.Count == 0,
            $"{broken.Count} read(s) say empty for a server whose collectors only failed. The word for that is unavailable: {string.Join(", ", broken.Keys)}"
            + Environment.NewLine + string.Join(Environment.NewLine, broken.Values));
        Assert.True(asked.Count - notAnswered.Count >= asked.Count * AnsweredShare,
            $"{notAnswered.Count} of the {asked.Count} asked reads only refused the call, so the rule did not reach them:"
            + Environment.NewLine + string.Join(Environment.NewLine, notAnswered));
    }

    /// <summary>The calls of one read for one server: each view, each window, and with a database when the read takes one it does not require.</summary>
    private IEnumerable<Dictionary<string, object?>> Calls(McpEveryReadTool tool, string server)
    {
        IEnumerable<string?> views = tool.Name == "get_finops" ? DarlingMcpFinOpsTools.Views : new string?[] { null };
        string?[] databases = tool.Parameters.Any(p => p.Name == "database_name" && !p.Required) ? new string?[] { null, "SeedDb" } : new string?[] { null };
        foreach (var view in views)
        {
            foreach (var database in databases)
            {
                foreach (var defaultWindow in new[] { true, false })
                {
                    var arguments = _store.Arguments(tool, server, McpEveryReadStore.WideHours, _store.WideEnd);
                    if (view is not null) arguments["view"] = view;
                    if (database is not null) arguments["database_name"] = database;
                    if (defaultWindow)
                    {
                        /* Without a window of its own, the read has only one call to make. */
                        var windowed = arguments.Remove("hours_back") | arguments.Remove("as_of");
                        if (!windowed)
                        {
                            continue;
                        }
                    }

                    yield return arguments;
                }
            }
        }
    }
}
