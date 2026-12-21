/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace PerformanceMonitor.Darling.Service.Hosting;

/// <summary>
/// #5288: the parsed form of <c>mcp.network.allowFrom</c> / <c>web.network.allowFrom</c>, one CIDR or a list of them. The config
/// property stays a <c>string?</c> (a JSON array is joined with <c>,</c> by <see cref="CidrListJsonConverter"/>) and this is the
/// one parser, so the bind ladder (<see cref="DarlingHostBinding.ResolveBind"/>), the in-app gate
/// (<see cref="DarlingHostBinding.IsRemoteAddressAllowed"/>) and start-up all enforce what was validated.
///
/// <para>The text is split on <c>,</c> and each entry trimmed. An empty entry (trailing comma, <c>,,</c>) is refused rather than
/// skipped, so a hand-edit typo fails loudly. Each entry must be CIDR form (<c>/32</c> or <c>/128</c> for one address), parsed by
/// <c>IPNetwork.TryParse</c>, which masks host bits: <c>192.168.1.5/24</c> becomes <c>192.168.1.0/24</c> and
/// <see cref="ToString"/> shows the masked form. Duplicates after masking are dropped, first-seen order kept.</para>
///
/// <para><b>An address must be spelled the plain way</b> (<see cref="IsPlainCidrText"/>): four decimal numbers 0-255 with no
/// leading zero, and no IPv6 zone index (<c>%</c>), so the range written is the range enforced. <c>IPNetwork.TryParse</c> alone
/// takes inet_aton spellings (<c>192.168.010.0/24</c> reads as <c>192.168.8.0/24</c>, <c>10/8</c> as <c>0.0.0.0/8</c>). The text
/// is checked as written, before masking.</para>
///
/// <para><b>An IPv4-mapped IPv6 entry (<c>::ffff:10.0.0.0/104</c>) is refused.</b>
/// <see cref="DarlingHostBinding.IsRemoteAddressAllowed"/> maps a mapped remote to IPv4 before testing the list, so such an entry
/// could never match.</para>
///
/// <para><b><c>default(CidrAllowList)</c> is empty and admits nobody</b>, unlike <c>default(IPNetwork)</c>, which is
/// <c>0.0.0.0/0</c>. The implicit conversion from <see cref="IPNetwork"/> therefore carries a real network only. Loopback is
/// admitted by <see cref="DarlingHostBinding.IsRemoteAddressAllowed"/> before it asks the list.</para>
/// </summary>
internal readonly struct CidrAllowList
{
    /// <summary>Null for <c>default</c>; otherwise at least one entry (the parser never builds an empty list).</summary>
    private readonly IPNetwork[]? _entries;

    private CidrAllowList(IPNetwork[] entries) => _entries = entries;

    /// <summary>The entries, masked and de-duplicated, in the order written. Empty for <c>default</c>.</summary>
    internal IReadOnlyList<IPNetwork> Entries => _entries ?? Array.Empty<IPNetwork>();

    /// <summary>How many entries the list holds (0 for <c>default</c>).</summary>
    internal int Count => _entries?.Length ?? 0;

    /// <summary>
    /// Parses <paramref name="text"/> (one CIDR, or CIDRs separated by commas) per the rules on the type. Null, empty, an empty
    /// entry, a bare address, a non-plain address or an IPv4-mapped IPv6 entry returns false with <paramref name="list"/> left at
    /// <c>default</c>. Never throws.
    /// </summary>
    internal static bool TryParse(string? text, out CidrAllowList list)
    {
        list = default;
        if (string.IsNullOrWhiteSpace(text))
        {
            return false;
        }

        var entries = new List<IPNetwork>();
        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var raw in text.Split(','))
        {
            var entry = raw.Trim();
            if (entry.Length == 0
                || !IPNetwork.TryParse(entry, out var network)
                || network.BaseAddress.IsIPv4MappedToIPv6
                || !IsPlainCidrText(entry))
            {
                return false;
            }

            if (seen.Add(network.ToString()))
            {
                entries.Add(network);
            }
        }

        list = new CidrAllowList(entries.ToArray());
        return true;
    }

    /// <summary>
    /// #5288: true when the one entry <paramref name="cidr"/> (<c>address/prefix</c>, trimmed) spells its address the plain way.
    /// The text before the last <c>/</c> is checked as written, before masking. An IPv4 address or the dotted tail of an IPv6
    /// address must be four decimal numbers 0-255 with no leading zero. Any <c>%</c> (an IPv6 zone index) is false.
    ///
    /// <para>Shared by <see cref="TryParse"/> and the store's single-CIDR check (<c>DarlingManagedPostgres.ResolveNetworkExposure</c>,
    /// which feeds <c>pg_hba.conf</c>). Call it on an entry <c>IPNetwork.TryParse</c> already accepted.</para>
    /// </summary>
    internal static bool IsPlainCidrText(string cidr)
    {
        if (cidr.Contains('%', StringComparison.Ordinal))
        {
            return false;
        }

        var slash = cidr.LastIndexOf('/');
        if (slash <= 0)
        {
            return false;
        }

        var address = cidr[..slash];
        var colon = address.LastIndexOf(':');
        if (colon < 0)
        {
            return IsPlainDottedQuad(address);
        }

        /* IPv6: only a dotted tail has a decimal spelling to check, and it can only sit after the last colon. */
        var tail = address[(colon + 1)..];
        return !address.AsSpan(0, colon).Contains('.')
            && (!tail.Contains('.', StringComparison.Ordinal) || IsPlainDottedQuad(tail));
    }

    /// <summary>Exactly four decimal numbers 0-255 joined by <c>.</c>, each one to three ASCII digits with no
    /// leading zero (a lone <c>0</c> is fine).</summary>
    private static bool IsPlainDottedQuad(string text)
    {
        var parts = text.Split('.');
        if (parts.Length != 4)
        {
            return false;
        }

        foreach (var part in parts)
        {
            if (part.Length is 0 or > 3 || (part.Length > 1 && part[0] == '0'))
            {
                return false;
            }

            var value = 0;
            foreach (var c in part)
            {
                if (c is < '0' or > '9')
                {
                    return false;
                }

                value = (value * 10) + (c - '0');
            }

            if (value > 255)
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>
    /// <see cref="TryParse"/> for text already validated by <see cref="DarlingHostBinding.ResolveBind"/>: throws
    /// <see cref="FormatException"/> instead of returning false.
    /// </summary>
    internal static CidrAllowList Parse(string text)
        => TryParse(text, out var list)
            ? list
            : throw new FormatException($"'{text}' is not a valid CIDR list (one CIDR, or CIDRs separated by commas).");

    /// <summary>True when <paramref name="address"/> falls inside ANY entry. False for <c>default</c> and for a
    /// null address (fail closed). Pure range membership: loopback and IPv4-mapped unwrapping are
    /// <see cref="DarlingHostBinding.IsRemoteAddressAllowed"/>'s job, in one place.</summary>
    internal bool Contains(IPAddress? address)
    {
        if (address is null || _entries is null)
        {
            return false;
        }

        foreach (var entry in _entries)
        {
            if (entry.Contains(address))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>True when EVERY entry is of <paramref name="family"/> — the bind ladder's family rule. An empty
    /// (<c>default</c>) list has no entry to be of any family, so it is false: it must not pass as valid.</summary>
    internal bool AllInFamily(AddressFamily family)
    {
        if (_entries is null)
        {
            return false;
        }

        foreach (var entry in _entries)
        {
            if (entry.BaseAddress.AddressFamily != family)
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>The canonical text: each entry as <c>base/prefix</c> (host bits masked), joined by <c>,</c> with
    /// no spaces — so ONE entry is byte-for-byte what <see cref="IPNetwork.ToString"/> gave before the list
    /// existed. Empty for <c>default</c>.</summary>
    public override string ToString()
        => _entries is null ? "" : string.Join(",", _entries);

    /// <summary>One network as a one-entry list, so a caller (a test, the firewall check) that holds an
    /// <see cref="IPNetwork"/> keeps compiling. A REAL network only: <c>default(IPNetwork)</c> is
    /// <c>0.0.0.0/0</c> (allow every IPv4 address) and must never be converted — see the type remarks.</summary>
    public static implicit operator CidrAllowList(IPNetwork network) => new([network]);
}

/// <summary>
/// #5288: reads <c>allowFrom</c> from darling.json as a JSON string or an array of strings and hands the config property one
/// <c>string?</c>, joining an array with <c>,</c>. It checks shape only and never parses a CIDR, so
/// <see cref="CidrAllowList.TryParse"/> stays the one parser and a bad entry degrades the listener through the bind ladder
/// (<c>AllowFromInvalid</c>, Critical, loopback-only) instead of failing the config load.
///
/// <para>Any other shape throws <see cref="JsonException"/>: a number, an object, or an array holding a non-string element.
/// A JSON <c>null</c> is a null <c>allowFrom</c>.</para>
/// </summary>
internal sealed class CidrListJsonConverter : JsonConverter<string?>
{
    public override string? Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        switch (reader.TokenType)
        {
            case JsonTokenType.Null:
                return null;

            case JsonTokenType.String:
                return reader.GetString();

            case JsonTokenType.StartArray:
            {
                var parts = new List<string>();
                while (reader.Read())
                {
                    if (reader.TokenType == JsonTokenType.EndArray)
                    {
                        return string.Join(",", parts);
                    }

                    if (reader.TokenType != JsonTokenType.String)
                    {
                        throw new JsonException(
                            $"allowFrom array elements must be strings (CIDRs); found {reader.TokenType}.");
                    }

                    parts.Add(reader.GetString()!);
                }

                throw new JsonException("allowFrom array is not terminated.");
            }

            default:
                throw new JsonException(
                    $"allowFrom must be a string (one CIDR, or CIDRs separated by commas) or an array of strings; found {reader.TokenType}.");
        }
    }

    public override void Write(Utf8JsonWriter writer, string? value, JsonSerializerOptions options)
    {
        if (value is null)
        {
            writer.WriteNullValue();
        }
        else
        {
            writer.WriteStringValue(value);
        }
    }
}
