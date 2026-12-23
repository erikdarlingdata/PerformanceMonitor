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
using System.Security.Cryptography;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The personal MCP token table is the store owner's alone, so the Viewer asks the service with commands (#12805). Enqueue is a
/// config write, so a read-only seat throws <see cref="ViewerReadOnlyException"/>.
/// </summary>
public sealed partial class ViewerDataService
{
    /// <summary>The command types, which must match the service executor's cases.</summary>
    public const string CommandListPersonalTokens = "list_personal_tokens";
    public const string CommandRevokePersonalToken = "revoke_personal_token";

    internal const string PersonalTokensNeedEditText = "Only an administrator can list and revoke MCP tokens.";
    internal const string PersonalTokensTimedOutText = "The service did not answer in time.";
    internal const string PersonalTokensOlderServiceText = "This service version cannot list or revoke MCP tokens here.";
    internal const string PersonalTokensNotServedText = "Personal MCP tokens are not served here.";
    internal const string PersonalTokensNotReadyText = "The store is not ready for personal MCP tokens yet. Try again in a moment.";
    internal const string PersonalTokensGoneText = "That token is already revoked or gone.";
    internal const string PersonalTokensListFailedText = "The MCP tokens could not be read.";
    internal const string PersonalTokensRevokeFailedText = "The token was not revoked.";

    internal async Task<PersonalTokenListAnswer> RequestPersonalTokensAsync(CancellationToken cancellationToken = default)
    {
        var key = RandomNumberGenerator.GetBytes(PersonalTokenListSeal.KeyBytes);
        var argsJson = JsonSerializer.Serialize(new { key = Convert.ToBase64String(key) });
        var result = await RunPersonalTokenCommandAsync(CommandListPersonalTokens, argsJson, cancellationToken);
        return ParsePersonalTokenList(result, key);
    }

    /// <summary>Null when the token was revoked, else the sentence to show.</summary>
    internal async Task<string?> RevokePersonalTokenAsync(string tokenId, CancellationToken cancellationToken = default)
    {
        var argsJson = JsonSerializer.Serialize(new { token_id = tokenId });
        var result = await RunPersonalTokenCommandAsync(CommandRevokePersonalToken, argsJson, cancellationToken);
        return result is { Status: StatusSucceeded } ? null : PersonalTokenFailure(result, PersonalTokensRevokeFailedText);
    }

    private async Task<CommandResult?> RunPersonalTokenCommandAsync(string type, string argsJson, CancellationToken cancellationToken)
    {
        var commandId = await EnqueueCommandAsync(type, targetServerId: null, argsJson, PersonalTokenRequester(), cancellationToken);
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

        return result;
    }

    /* The bare login, as the People window sends it: the service records it as an actor name, which refuses the "(viewer)" suffix. */
    internal static string PersonalTokenRequester() => Environment.UserName;

    private static string PersonalTokenFailure(CommandResult? result, string fallback)
    {
        if (result is null)
        {
            return PersonalTokensTimedOutText;
        }

        return result.ResultStatus == "unknown command_type" || ReadStringField(result.ResultJson, "error") == "unknown command_type"
            ? PersonalTokensOlderServiceText
            : result.ResultStatus switch
            {
                "not_served" => PersonalTokensNotServedText,
                "store_unavailable" => PersonalTokensNotReadyText,
                "not_found" => PersonalTokensGoneText,
                _ => fallback,
            };
    }

    /// <summary>Opens the sealed list, or names what stopped it (pure).</summary>
    internal static PersonalTokenListAnswer ParsePersonalTokenList(CommandResult? result, byte[] key)
    {
        if (result is not { Status: StatusSucceeded })
        {
            return new PersonalTokenListAnswer([], false, PersonalTokenFailure(result, PersonalTokensListFailedText));
        }

        try
        {
            using var document = JsonDocument.Parse(PersonalTokenListSeal.Open(ReadStringField(result.ResultJson, "sealed") ?? "", key));
            var rows = new List<PersonalTokenViewRow>();
            foreach (var token in document.RootElement.GetProperty("tokens").EnumerateArray())
            {
                string? Text(string name) => token.GetProperty(name).GetString();
                DateTime? Instant(string name) => Text(name) is { } text
                    ? DateTime.Parse(text, CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal | DateTimeStyles.AssumeUniversal)
                    : null;
                rows.Add(new PersonalTokenViewRow(Text("id")!, Text("name")!, Text("subject") ?? "", Text("role")!, Instant("created_at")!.Value,
                    Instant("expires_at")!.Value, Instant("last_used_at"), Text("state")!, Text("revoked_by"), Text("revoke_reason")));
            }

            return new PersonalTokenListAnswer(rows, document.RootElement.GetProperty("truncated").GetBoolean(), null);
        }
        catch (Exception ex) when (ex is JsonException or CryptographicException or FormatException or KeyNotFoundException or InvalidOperationException
                                      or ArgumentException)
        {
            return new PersonalTokenListAnswer([], false, PersonalTokensListFailedText);
        }
    }
}

/// <summary>The rows, or the sentence shown in their place.</summary>
internal sealed record PersonalTokenListAnswer(IReadOnlyList<PersonalTokenViewRow> Rows, bool Truncated, string? Message);

/// <summary>One token as the window shows it. It never holds the token's value.</summary>
internal sealed record PersonalTokenViewRow(string Id, string Name, string Subject, string Role, DateTime CreatedUtc, DateTime ExpiresUtc,
    DateTime? LastUsedUtc, string State, string? RevokedBy, string? RevokeReason)
{
    public string CreatedText => Local(CreatedUtc);
    public string ExpiresText => Local(ExpiresUtc);
    public string LastUsedText => LastUsedUtc is { } used ? Local(used) : "never";
    public bool IsLive => State == "live";

    /// <summary>The web page's State cell: a revoked row says who revoked it and why.</summary>
    public string StateText
    {
        get
        {
            if (State != "revoked")
            {
                return State;
            }

            return RevokeReason switch
            {
                "revoked_by_owner" => "revoked by its owner",
                "revoked_by_admin" => "revoked by an administrator" + (string.IsNullOrEmpty(RevokedBy) ? "" : " (" + RevokedBy + ")"),
                "sign_in_refused" => "revoked at sign-in: the sign-in was refused",
                "seat_lowered_to_read_only" => "revoked at sign-in: the seat is now read-only",
                "operator_tokens_disabled" => "revoked: operator tokens are turned off",
                _ when !string.IsNullOrEmpty(RevokeReason) || !string.IsNullOrEmpty(RevokedBy) =>
                    "revoked: " + string.Join(" ", new[] { RevokeReason, string.IsNullOrEmpty(RevokedBy) ? null : "by " + RevokedBy }).Trim(),
                _ => "revoked",
            };
        }
    }

    private static string Local(DateTime utc) => utc.ToLocalTime().ToString("yyyy-MM-dd HH:mm", CultureInfo.CurrentCulture);
}
