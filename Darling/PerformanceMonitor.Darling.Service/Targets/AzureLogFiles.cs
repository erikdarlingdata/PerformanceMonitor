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
using System.Net;
using System.Net.Http;
using System.Net.Http.Headers;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>One log file of the server. The link is a secret, so it is not in <see cref="ToString"/>.</summary>
internal sealed class AzureLogFile(string name, string? link, long sizeInKb, DateTime modifiedUtc)
{
    public string Name { get; } = name;

    internal string? Link { get; } = link;

    public long SizeInKb { get; } = sizeInKb;

    public DateTime ModifiedUtc { get; } = modifiedUtc;

    public override string ToString() => Name;
}

/// <summary>A part of one file: whole lines, the byte after the last of them, and how many bytes before it were left out.</summary>
internal readonly record struct AzureLogPart(ReadOnlyMemory<byte> Lines, long ReadTo, long SkippedBytes);

/// <summary>
/// The server log files of an Azure Database for PostgreSQL flexible server (#13238): their list from Azure's management endpoint, and their
/// content from the signed link of each. A signed link opens the file for anyone, so no exception here carries one or an inner exception.
/// </summary>
internal static class AzureLogFiles
{
    private const string BlobHostSuffix = ".blob.core.windows.net";

    /// <summary>The time limit of one run's downloads together.</summary>
    internal static readonly TimeSpan DownloadTimeout = TimeSpan.FromSeconds(60);

    private static readonly Regex s_name = new(@"^postgresql_[0-9]{4}(_[0-9]{2}){5}\.log\z", RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /// <summary>The files in one answer's pages, oldest first. The hour is in the name, so the name's order is the time's order.</summary>
    internal static List<AzureLogFile> Parse(IEnumerable<string> pages)
    {
        var files = new List<AzureLogFile>();
        try
        {
            foreach (var page in pages)
            {
                using var document = JsonDocument.Parse(page);
                foreach (var item in document.RootElement.GetProperty("value").EnumerateArray())
                {
                    if (item.GetProperty("name").GetString() is not { } name || !s_name.IsMatch(name))
                    {
                        continue;
                    }

                    var properties = item.GetProperty("properties");
                    files.Add(new AzureLogFile(
                        name,
                        properties.GetProperty("url").GetString(),
                        properties.GetProperty("sizeInKb").GetInt64(),
                        properties.GetProperty("lastModifiedTime").GetDateTimeOffset().UtcDateTime));
                }
            }
        }
        catch (Exception ex) when (ex is JsonException or InvalidOperationException or KeyNotFoundException or FormatException)
        {
            throw new InvalidOperationException("Azure sent an answer that is not a list of server log files. The next run retries.");
        }

        return files.OrderBy(file => file.Name, StringComparer.Ordinal).ToList();
    }

    /// <summary>
    /// The whole lines of a file from byte <paramref name="from"/> on. When more than <paramref name="budget"/> bytes wait, the newest
    /// ones are read. A file shorter than <paramref name="from"/> is another file, so it is read from its start.
    /// </summary>
    internal static async Task<AzureLogPart> ReadAsync(HttpClient http, AzureLogFile file, long from, long budget, CancellationToken cancellationToken)
    {
        var link = CheckedLink(file);
        try
        {
            var start = from;
            var response = await GetAsync(http, link, start, null, cancellationToken);
            try
            {
                if (response.StatusCode == HttpStatusCode.RequestedRangeNotSatisfiable)
                {
                    /* The list rounds the size to a kilobyte, so it decides only when the answer has no length. */
                    if ((response.Content.Headers.ContentRange?.Length ?? (file.SizeInKb + 1) * 1024) >= from)
                    {
                        return new AzureLogPart(default, from, 0);
                    }

                    from = start = 0;
                    response.Dispose();
                    response = await GetAsync(http, link, start, null, cancellationToken);
                    if (response.StatusCode == HttpStatusCode.RequestedRangeNotSatisfiable)
                    {
                        return new AzureLogPart(default, 0, 0);
                    }
                }

                var end = EndOf(response, file);
                if (end - start > budget)
                {
                    start = end - budget;
                    response.Dispose();
                    response = await GetAsync(http, link, start, end - 1, cancellationToken);
                    EndOf(response, file);
                }

                var bytes = new byte[end - start];
                await using var body = await response.Content.ReadAsStreamAsync(cancellationToken);
                var read = await body.ReadAtLeastAsync(bytes, bytes.Length, throwOnEndOfStream: false, cancellationToken);
                var text = bytes.AsMemory(0, read);
                var first = start == from ? 0 : text.Span.IndexOf((byte)'\n') + 1;
                var last = text.Span.LastIndexOf((byte)'\n') + 1;
                return new AzureLogPart(text[first..Math.Max(first, last)], start + Math.Max(first, last), start + first - from);
            }
            finally
            {
                response.Dispose();
            }
        }
        catch (Exception ex) when (ex is HttpRequestException or IOException)
        {
            /* The exception's text can name the storage host, so only its type is carried. */
            throw new InvalidOperationException($"The server log file {file.Name} could not be read from Azure storage ({ex.GetType().Name}). The next run retries.");
        }
    }

    private static Uri CheckedLink(AzureLogFile file) =>
        Uri.TryCreate(file.Link, UriKind.Absolute, out var link) && link.Scheme == Uri.UriSchemeHttps
            && link.Host.EndsWith(BlobHostSuffix, StringComparison.OrdinalIgnoreCase)
            ? link
            : throw new InvalidOperationException($"Azure sent a link for the server log file {file.Name} that is not an Azure storage address, so it was not read.");

    /* No Authorization header: the link is signed, and the token must not reach another host than the management one. */
    private static async Task<HttpResponseMessage> GetAsync(HttpClient http, Uri link, long from, long? to, CancellationToken cancellationToken)
    {
        using var request = new HttpRequestMessage(HttpMethod.Get, link);
        request.Headers.Range = new RangeHeaderValue(from, to);
        return await http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, cancellationToken);
    }

    /// <summary>The file's length when the answer was made.</summary>
    private static long EndOf(HttpResponseMessage response, AzureLogFile file)
    {
        if (response.StatusCode != HttpStatusCode.PartialContent || response.Content.Headers.ContentRange?.Length is not { } length)
        {
            throw new InvalidOperationException(
                $"Azure storage answered HTTP {(int)response.StatusCode} for the server log file {file.Name}. The next run retries.");
        }

        return length;
    }
}
