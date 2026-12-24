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
using System.Security.Cryptography;
using System.Text;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The confirm values a two-step MCP write hands out (#6230, <c>purge_now</c>). The first call issues a value, an HMAC
/// under a key that lives only in this process, over the scope (the server, or the store), the plan it shows and the issue
/// time. The service remembers each value: it is accepted once, for <see cref="Lifetime"/>, and only for its scope and
/// plan. An unknown, expired, used or mismatched value is refused and queues nothing.
/// </summary>
internal sealed class McpConfirmTokens
{
    /// <summary>How long an issued value stays valid.</summary>
    internal static readonly TimeSpan Lifetime = TimeSpan.FromMinutes(5);

    /// <summary>The most values held at once; the oldest is dropped past it, so a caller cannot grow the memory by asking again and again.</summary>
    private const int MaxHeld = 256;

    /// <summary>The instance the tools use.</summary>
    internal static McpConfirmTokens Shared { get; } = new();

    private readonly object _gate = new();
    private readonly byte[] _key = RandomNumberGenerator.GetBytes(32);
    private readonly TimeProvider _clock;
    private readonly Dictionary<string, Issued> _issued = new(StringComparer.Ordinal);
    private long _counter;

    private readonly record struct Issued(string Scope, string Plan, DateTimeOffset IssuedAt, long Sequence, bool Asked);

    internal McpConfirmTokens(TimeProvider? clock = null) => _clock = clock ?? TimeProvider.System;

    /// <summary>
    /// Issues a value for <paramref name="scope"/> and <paramref name="plan"/>, valid for <see cref="Lifetime"/> and one
    /// use. <paramref name="asked"/> marks the state of a confirmation question, which <see cref="IsAsked"/> tells apart
    /// from the value a by-hand preview hands out.
    /// </summary>
    internal string Issue(string prefix, string scope, string plan, bool asked = false)
    {
        lock (_gate)
        {
            var now = _clock.GetUtcNow();
            Prune(now);
            var sequence = ++_counter;
            var input = string.Join('|', scope, plan, now.UtcTicks.ToString(CultureInfo.InvariantCulture), sequence.ToString(CultureInfo.InvariantCulture));
            var value = prefix + "-" + Convert.ToHexString(HMACSHA256.HashData(_key, Encoding.UTF8.GetBytes(input)), 0, 12).ToLowerInvariant();
            _issued[value] = new Issued(scope, plan, now, sequence, asked);
            while (_issued.Count > MaxHeld)
            {
                _issued.Remove(_issued.MinBy(kv => kv.Value.Sequence).Key);
            }

            return value;
        }
    }

    /// <summary>
    /// Whether <paramref name="value"/> is held for <paramref name="scope"/> as the state of a confirmation question:
    /// issued by this process with <c>asked</c> set, unused and unexpired. A by-hand preview value is not one. It spends
    /// nothing and does not check the plan (<see cref="TryRedeem"/> does when the call acts).
    /// </summary>
    internal bool IsAsked(string value, string scope)
    {
        lock (_gate)
        {
            Prune(_clock.GetUtcNow());
            return _issued.TryGetValue(value, out var held) && held.Asked && string.Equals(held.Scope, scope, StringComparison.Ordinal);
        }
    }

    /// <summary>Spends <paramref name="value"/> without acting on it, for a question that was answered no. Unknown values are ignored.</summary>
    internal void Revoke(string value)
    {
        lock (_gate)
        {
            _issued.Remove(value);
        }
    }

    /// <summary>
    /// True once, for a value this process issued for exactly this scope and plan less than <see cref="Lifetime"/> ago; the value is then spent.
    /// A value presented for another scope or plan is refused and stays valid for the one it was issued for.
    /// </summary>
    internal bool TryRedeem(string value, string scope, string plan)
    {
        lock (_gate)
        {
            Prune(_clock.GetUtcNow());
            if (!_issued.TryGetValue(value, out var held)
                || !string.Equals(held.Scope, scope, StringComparison.Ordinal)
                || !string.Equals(held.Plan, plan, StringComparison.Ordinal))
            {
                return false;
            }

            _issued.Remove(value);
            return true;
        }
    }

    private void Prune(DateTimeOffset now)
    {
        foreach (var expired in _issued.Where(kv => now - kv.Value.IssuedAt >= Lifetime).Select(kv => kv.Key).ToList())
        {
            _issued.Remove(expired);
        }
    }
}
