/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// The Viewer's personal MCP token list and revoke (#12805), run by the command loop as the store owner. Only a role that can
/// write <c>config_command</c> queues them (the Viewer's administrator seat), which matches the web page's administrator seat.
/// </summary>
public sealed class PersonalTokenCommands
{
    public const string ListType = "list_personal_tokens";
    public const string RevokeType = "revoke_personal_token";

    private readonly PersonalTokenSettings? _settings;
    private readonly StoreOwnerSource? _ownerSource;
    private readonly DarlingPersonalTokenSnapshot? _snapshot;

    internal PersonalTokenCommands(PersonalTokenSettings? settings, StoreOwnerSource? ownerSource, DarlingPersonalTokenSnapshot? snapshot)
    {
        _settings = settings;
        _ownerSource = ownerSource;
        _snapshot = snapshot;
    }

    /// <summary>The list's sealing key, base64 of 32 bytes in <c>{"key":...}</c>.</summary>
    public static bool TryParseList(string? argsJson, out byte[] key)
    {
        key = [];
        var text = Field(argsJson, "key");
        var buffer = new byte[PersonalTokenListSeal.KeyBytes + 1];
        if (text is null || !Convert.TryFromBase64String(text, buffer, out var written) || written != PersonalTokenListSeal.KeyBytes)
        {
            return false;
        }

        key = buffer[..written];
        return true;
    }

    public static bool TryParseRevoke(string? argsJson, out string tokenId)
    {
        tokenId = Field(argsJson, "token_id") ?? string.Empty;
        return Hosting.DarlingWebSeat.IsPersonalTokenId(tokenId);
    }

    private static string? Field(string? argsJson, string name)
    {
        try
        {
            return JsonNode.Parse(argsJson ?? "") is JsonObject args && args[name] is JsonValue value && value.TryGetValue(out string? text) ? text : null;
        }
        catch (JsonException)
        {
            return null;
        }
    }

    public async Task<CommandOutcome> ListAsync(byte[] key, CancellationToken ct)
    {
        if (_settings is null || _snapshot is null)
        {
            return Refused("not_served");
        }

        if (_ownerSource?.Read() is not { } owner)
        {
            return Refused("store_unavailable");
        }

        var now = DateTimeOffset.UtcNow;
        var page = await PersonalTokenStore.ListAsync(owner, null, now, ct);
        var list = new JsonObject
        {
            ["tokens"] = new JsonArray(page.Rows.Select(row => (JsonNode)DarlingPersonalTokenAdmin.RowJson(row, now, withSubject: true)).ToArray()),
            ["truncated"] = page.Truncated,
        };
        return new CommandOutcome(true, "listed", new JsonObject { ["sealed"] = PersonalTokenListSeal.Seal(list.ToJsonString(), key) }.ToJsonString());
    }

    public async Task<CommandOutcome> RevokeAsync(string tokenId, string requestedBy, ILogger? logger, CancellationToken ct)
    {
        if (_settings is null || _snapshot is null)
        {
            return Refused("not_served");
        }

        if (_ownerSource?.Read() is not { } owner)
        {
            return Refused("store_unavailable");
        }

        var actor = AgentChangeUndo.PersonActor(requestedBy);
        /* The checked login, not the raw request text. The log line names the Viewer, because the web page's revoke writes the same actor. */
        var login = actor["person:".Length..];
        /* No owner key: the caller is an administrator, so the row is recorded as revoked by one. */
        var revoked = await DarlingPersonalTokenAdmin.RevokeAsync(owner, _ownerSource, _snapshot, tokenId, requiredOwnerKey: null, callerOwnerKey: null,
            ownerRevokedBy: actor, adminRevokedBy: "admin:" + login, actor, logSubject: login + " (Viewer)", TimeProvider.System,
            logger ?? NullLogger.Instance, ct, ct);
        return revoked ? new CommandOutcome(true, "revoked", null) : Refused("not_found");
    }

    private static CommandOutcome Refused(string code) => new(false, code, new JsonObject { ["error"] = code }.ToJsonString());
}
