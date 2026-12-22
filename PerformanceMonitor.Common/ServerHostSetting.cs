/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Buffers;
using System.Globalization;
using System.Net;

namespace PerformanceMonitor.Common;

/// <summary>
/// The one rule every path that takes a SQL Server host for a NEW or EDITED registration applies to the text (#6352):
/// the web routes, the MCP <c>add_servers</c> and <c>edit_server</c> tools, the command-line add, and the Viewer's
/// and Lite's dialogs.
///
/// <para>SqlClient reads a protocol prefix (<c>np:</c>, <c>lpc:</c>, <c>admin:</c>) or a path-looking host
/// (<c>\\host\pipe\...</c>, <c>\host</c>, <c>//host/...</c>) as a named pipe, shared memory or a dedicated admin
/// connection instead of TCP. A named pipe is opened over SMB with the Windows credentials of the process, even for a
/// registration that uses SQL authentication. So a host is refused when it starts with <c>\</c> or <c>/</c>, or with
/// letters followed by <c>:</c>, except <c>tcp:</c>, which names the protocol the connection uses anyway. An IPv6
/// literal is not a prefix (<c>abcd::1</c> starts with letters), so text that parses as an IP address is allowed.</para>
///
/// <para>Existing rows are never rewritten and collecting from them is not blocked. #6254's replica field can call
/// <see cref="Refusal"/> too.</para>
/// </summary>
public static class ServerHostSetting
{
    /// <summary>The longest value echoed back in a refusal, so a long paste does not fill the message.</summary>
    private const int MaxEchoLength = 80;
    private static readonly SearchValues<char> HostTailChars = SearchValues.Create("\\,");

    /// <summary>
    /// Null when <paramref name="host"/> may be saved as a SQL Server host, otherwise the plain sentence to refuse
    /// with, naming the value and the reason. Null or blank text returns null (callers refuse a missing host
    /// themselves).
    /// </summary>
    public static string? Refusal(string? host)
    {
        if (string.IsNullOrWhiteSpace(host))
        {
            return null;
        }

        var text = host.Trim();
        var rest = text;

        /* tcp: is allowed, but only in front of a host the rule would accept on its own: "tcp:np:x" and
           "tcp:\host" are not made safe by the harmless word in front. SqlClient trims the protocol word before it
           compares it, so "tcp :np:x" and "TCP<tab>:np:x" are the same thing and "np :host" is a named pipe: the
           word before the colon is trimmed (all Unicode whitespace, U+00A0 and U+3000 included) before it is read. */
        while (true)
        {
            var tcpColon = rest.IndexOf(':');
            if (tcpColon > 0 && rest[..tcpColon].Trim().Equals("tcp", StringComparison.OrdinalIgnoreCase))
            {
                rest = rest[(tcpColon + 1)..].TrimStart();
                continue;
            }

            break;
        }

        if (rest.Length == 0)
        {
            return Message(text, "has no host after the tcp: prefix");
        }

        if (rest[0] == '\\' || rest[0] == '/')
        {
            return Message(text, "starts with a slash, which SqlClient reads as a network path (a named pipe)");
        }

        var colon = rest.IndexOf(':');
        if (colon > 0)
        {
            var prefix = rest[..colon].Trim();
            if (prefix.Length > 0 && IsAllLetters(prefix) && !IPAddress.TryParse(rest, out _))
            {
                return Message(text, $"starts with a protocol prefix ({prefix}:), which can send the connection over a named pipe or the dedicated admin connection; only tcp: is accepted");
            }
        }

        return null;
    }

    private static bool IsAllLetters(ReadOnlySpan<char> text)
    {
        foreach (var c in text)
        {
            if (!char.IsLetter(c))
            {
                return false;
            }
        }

        return true;
    }

    private static bool IsBidiControl(char c) =>
        c == '\u061C' || c == '\u200E' || c == '\u200F' || (c >= '\u202A' && c <= '\u202E') || (c >= '\u2066' && c <= '\u2069');

    /// <summary>
    /// One SQL Server engine endpoint as a comparison key, with spellings folded together (#6281, #12630): case, a trailing
    /// dot, a <c>tcp:</c> prefix, <c>host,port</c> (the port is taken from it when <paramref name="port"/> is 0),
    /// <c>host\MSSQLSERVER</c> and the default port 1433. Another port or a named instance stays a different key.
    /// </summary>
    public static string SqlMachineKey(string host, int port = 0)
    {
        var name = host.Trim();
        var instance = "";
        if (name.StartsWith("tcp:", StringComparison.OrdinalIgnoreCase))
        {
            name = name.Substring(4).TrimStart();
        }

        var comma = name.LastIndexOf(',');
        if (comma >= 0
            && int.TryParse(name.Substring(comma + 1).Trim(), NumberStyles.None, CultureInfo.InvariantCulture, out var spelled)
            && spelled is > 0 and <= 65535)
        {
            port = port > 0 ? port : spelled;
            name = name.Substring(0, comma);
        }

        var slash = name.IndexOf('\\');
        if (slash >= 0)
        {
            instance = name.Substring(slash + 1).Trim();
            name = name.Substring(0, slash);
            if (string.Equals(instance, "MSSQLSERVER", StringComparison.OrdinalIgnoreCase))
            {
                instance = "";
            }
        }

        name = name.Trim().TrimEnd('.');
        if (port <= 0 && instance.Length == 0)
        {
            port = 1433;
        }

        return string.Create(CultureInfo.InvariantCulture, $"{name.ToLowerInvariant()}\\{instance.ToLowerInvariant()}|{port}");
    }

    private static string Message(string host, string why)
    {
        /* The host is echoed into log lines and error text: control characters (CR/LF would forge a log line) and
           bidi overrides (they reorder what a person reads) are shown as '?' (#6352). */
        var clean = string.Create(host.Length, host, static (span, src) =>
        {
            for (var i = 0; i < src.Length; i++)
            {
                var c = src[i];
                span[i] = (char.IsControl(c) && c != '\t') || IsBidiControl(c) || c == '\u2028' || c == '\u2029' ? '?' : c;
            }
        });
        var shown = clean.Length > MaxEchoLength ? clean[..MaxEchoLength] + "..." : clean;
        return $"The host '{shown}' is not accepted: it {why}. Use the server's name or address, as name, name,port or name\\instance.";
    }

    /// <summary>The Microsoft.Data.SqlClient AppContext switch that stops it following a mirroring partner the server names (#6365).</summary>
    public const string IgnoreServerProvidedFailoverPartnerSwitch = "Switch.Microsoft.Data.SqlClient.IgnoreServerProvidedFailoverPartner";

    /* A server in a database mirroring session tells SqlClient its partner's name, and SqlClient remembers it per connection
       pool and connects to it when the principal stops answering, even with no Failover Partner in the connection string. That
       name does not go through TcpDataSource, so it has no tcp: prefix and falls back from TCP to a named pipe over SMB with
       the process's Windows credentials (#6365; measured on 7.1.1: a fake principal reporting 192.0.2.1, then connect with the
       principal down, opened 1433 and 445 on 192.0.2.1). We never set a Failover Partner, so a configured partner is not affected. What the switch does change: a monitored
       connection is no longer redirected to a mirroring partner. That partner is another instance and is monitored as its own
       server. The Darling service and Lite csprojs also write the switch into runtimeconfig.json; this is the backup.
       SqlClient reads the switch once and caches it, so it is set here, before the first TcpDataSource call in the process
       (every connection to a monitored server takes its Data Source from there). */
    static ServerHostSetting() => AppContext.SetSwitch(IgnoreServerProvidedFailoverPartnerSwitch, true);

    /// <summary>
    /// The Data Source to hand SqlClient for a connection to a MONITORED SQL Server (#6352): the host with <c>tcp:</c>
    /// in front, so the connection is TCP and never falls back to a named pipe.
    ///
    /// <para>With no protocol prefix and no port, Microsoft.Data.SqlClient tries TCP and, when that fails, a named pipe
    /// (opened over SMB with the process's Windows credentials, even for SQL authentication). <c>tcp:</c> opens only the
    /// TCP port. Every SqlClient connection to a monitored server takes its Data Source from here. The stored host is
    /// never rewritten, the prefix is added when the connection string is built.</para>
    ///
    /// <para>Two kinds of host are returned as typed. One that already starts with a protocol prefix (matched the way
    /// <see cref="Refusal"/> matches them), so an existing explicit-protocol row keeps working. And a host on this
    /// machine, which cannot send credentials off the machine and should keep reaching a local instance over shared
    /// memory, where TCP is off by default (Developer and Express): <c>(localdb)\...</c>, <c>.</c>, <c>(local)</c>,
    /// <c>localhost</c>, <c>127.0.0.1</c>, <c>::1</c> and this machine's own name, with or without <c>\instance</c> or
    /// <c>,port</c>, in any case.</para>
    /// </summary>
    public static string TcpDataSource(string host)
    {
        if (string.IsNullOrWhiteSpace(host))
        {
            return host;
        }

        var text = host.Trim();
        if (HasProtocolPrefix(text) || IsThisMachine(text))
        {
            return host;
        }

        return "tcp:" + text;
    }

    /// <summary>True when the trimmed text starts with a slash, or with letters and a colon that are not an IPv6 literal, as <see cref="Refusal"/> reads them.</summary>
    private static bool HasProtocolPrefix(string text)
    {
        if (text.Length > 0 && (text[0] == '\\' || text[0] == '/'))
        {
            return true;
        }

        var colon = text.IndexOf(':');
        if (colon <= 0)
        {
            return false;
        }

        /* The word is trimmed of all Unicode whitespace exactly as Refusal trims it, because SqlClient trims it: "tcp :host"
           and "np :x" are explicit protocols (#6352). */
        var word = text.AsSpan(0, colon).Trim();
        return word.Length > 0 && IsAllLetters(word) && !IPAddress.TryParse(text, out _);
    }

    /// <summary>True when the host, without a <c>\instance</c> or <c>,port</c> tail, names this machine.</summary>
    private static bool IsThisMachine(string text)
    {
        /* SqlClient reads a host as LocalDB only when it starts with "(localdb)\"; "(localdb)x" and "(localdb) \x" go to
           the network code (TCP, then a named pipe), so they are not this machine (#6352). */
        if (text.StartsWith(@"(localdb)\", StringComparison.OrdinalIgnoreCase))
        {
            return true;
        }

        var end = text.AsSpan().IndexOfAny(HostTailChars);
        var name = (end < 0 ? text : text[..end]).Trim();
        return name == "."
            || name.Equals("(local)", StringComparison.OrdinalIgnoreCase)
            || name.Equals("localhost", StringComparison.OrdinalIgnoreCase)
            || name == "127.0.0.1"
            || name == "::1"
            || name.Equals(Environment.MachineName, StringComparison.OrdinalIgnoreCase);
    }
}
