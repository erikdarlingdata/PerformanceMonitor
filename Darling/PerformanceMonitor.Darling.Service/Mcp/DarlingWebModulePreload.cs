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
using System.IO;
using System.Linq;
using System.Net;
using System.Security.Cryptography;
using System.Text;
using System.Text.RegularExpressions;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.FileProviders;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #11848: the page loads one module, <c>js/app.js</c>, which imports every page statically, five import levels deep. A browser only
/// learns a module's imports after it has fetched and parsed that module, and static files go out <c>Cache-Control: no-cache</c>, so
/// each level is a round trip that revalidates. This serves <c>index.html</c> with one <c>&lt;link rel="modulepreload"&gt;</c> per module
/// in that static graph (and <c>mcp-tool-names.js</c>, which <c>plain-text.js</c> awaits at its top level), so the browser asks for the
/// whole graph in one round. The list is read from the module files' own <c>import</c> lines when the first page is served, so a new
/// module needs no edit here or in the page. A <c>modulepreload</c> link is not inline script: the CSP's <c>script-src 'self'</c>
/// allows it with no hash, and the headers are untouched.
/// </summary>
internal static class DarlingWebModulePreload
{
    private const string IndexFile = "index.html";
    private const string EntryModule = "js/app.js";

    /// <summary>A static import or re-export with a module specifier: <c>import x from</c>, <c>import { a, b } from</c> (it may span lines),
    /// <c>import * as x from</c>, <c>export { a } from</c>, <c>export * from</c>. A dynamic <c>import(...)</c> is not one, and is loaded when
    /// it runs. Group 1 is the specifier.</summary>
    private static readonly Regex s_fromImport = new(
        @"^[ \t]*(?:import|export)\s+(?:[\w$]+\s*,\s*)?(?:\*\s*(?:as\s+[\w$]+)?|\{[^}]*\}|[\w$]+)\s*from\s*[""']([^""']+)[""']",
        RegexOptions.Multiline | RegexOptions.CultureInvariant);

    /// <summary>A side-effect import: <c>import "./x.js";</c>.</summary>
    private static readonly Regex s_bareImport = new(
        @"^[ \t]*import\s*[""']([^""']+)[""']", RegexOptions.Multiline | RegexOptions.CultureInvariant);

    /// <summary>The URL paths (relative to the web root, forward slashes) of <paramref name="entry"/> and every module it imports
    /// statically, in first-found order. A specifier that is not relative, or names no file, is skipped.</summary>
    internal static IReadOnlyList<string> StaticGraph(IFileProvider files, string entry)
    {
        var seen = new HashSet<string>(StringComparer.Ordinal);
        var order = new List<string>();
        var queue = new Queue<string>();
        queue.Enqueue(entry);
        seen.Add(entry);
        while (queue.Count > 0)
        {
            var path = queue.Dequeue();
            var file = files.GetFileInfo(path);
            if (!file.Exists || file.IsDirectory)
            {
                continue;
            }

            order.Add(path);
            string text;
            using (var reader = new StreamReader(file.CreateReadStream(), Encoding.UTF8))
            {
                text = reader.ReadToEnd();
            }

            foreach (var specifier in s_fromImport.Matches(text).Select(m => m.Groups[1].Value)
                         .Concat(s_bareImport.Matches(text).Select(m => m.Groups[1].Value)))
            {
                var target = Resolve(path, specifier);
                if (target is not null && seen.Add(target))
                {
                    queue.Enqueue(target);
                }
            }
        }

        return order;
    }

    /// <summary>The web-root-relative path a relative specifier names from the module at <paramref name="from"/>, or null when it is
    /// not a <c>./</c> or <c>../</c> path or climbs out of the web root.</summary>
    private static string? Resolve(string from, string specifier)
    {
        if (!specifier.StartsWith("./", StringComparison.Ordinal) && !specifier.StartsWith("../", StringComparison.Ordinal))
        {
            return null;
        }

        var parts = from.Split('/').SkipLast(1).ToList();
        foreach (var segment in specifier.Split('/'))
        {
            if (segment == "." || segment.Length == 0)
            {
                continue;
            }

            if (segment == "..")
            {
                if (parts.Count == 0)
                {
                    return null;
                }

                parts.RemoveAt(parts.Count - 1);
            }
            else
            {
                parts.Add(segment);
            }
        }

        return string.Join('/', parts);
    }

    /// <summary>The links for <paramref name="modules"/>, one per line, with the page's own relative form (<c>js/app.js</c>), so they
    /// resolve exactly as the page's <c>&lt;script src&gt;</c> does.</summary>
    internal static string Links(IEnumerable<string> modules)
    {
        var sb = new StringBuilder();
        foreach (var module in modules)
        {
            sb.Append("    <link rel=\"modulepreload\" href=\"").Append(WebUtility.HtmlEncode(module)).Append("\" />\n");
        }

        return sb.ToString();
    }

    /// <summary><paramref name="html"/> with <paramref name="links"/> placed just before <c>&lt;/head&gt;</c>, or unchanged when the page has
    /// no head to close.</summary>
    internal static string Inject(string html, string links)
    {
        var at = html.IndexOf("</head>", StringComparison.OrdinalIgnoreCase);
        return at < 0 ? html : html.Insert(at, "    <!-- #11848: the static module graph, so the browser fetches it in one round. -->\n" + links + "  ");
    }

    /// <summary>Answers a GET of <c>/</c> or <c>/index.html</c> with the shell and its <c>modulepreload</c> links, ahead of the static file
    /// middleware that would send the bare file. The headers match what that middleware sends (<c>no-cache</c>, an ETag, a 304 on a
    /// matching <c>If-None-Match</c>), so the revalidation policy is unchanged. Any other request, and a web root with no shell, goes on.</summary>
    internal static void Use(WebApplication app)
    {
        var shell = new Lazy<(byte[] Body, string ETag)?>(() => Build(app.Environment.WebRootFileProvider), true);
        app.Use(async (context, next) =>
        {
            var path = context.Request.Path.Value;
            if (!HttpMethods.IsGet(context.Request.Method)
                || !(string.Equals(path, "/", StringComparison.Ordinal) || string.Equals(path, "/" + IndexFile, StringComparison.OrdinalIgnoreCase))
                || shell.Value is not { } page)
            {
                await next(context);
                return;
            }

            context.Response.Headers.CacheControl = "no-cache";
            context.Response.Headers.ETag = page.ETag;
            if (context.Request.Headers.IfNoneMatch.Contains(page.ETag))
            {
                context.Response.StatusCode = StatusCodes.Status304NotModified;
                return;
            }

            context.Response.ContentType = "text/html";
            context.Response.ContentLength = page.Body.Length;
            await context.Response.Body.WriteAsync(page.Body, context.RequestAborted);
        });
    }

    private static (byte[] Body, string ETag)? Build(IFileProvider files)
    {
        var index = files.GetFileInfo(IndexFile);
        if (!index.Exists)
        {
            return null;
        }

        string html;
        using (var reader = new StreamReader(index.CreateReadStream(), Encoding.UTF8))
        {
            html = reader.ReadToEnd();
        }

        var modules = StaticGraph(files, EntryModule).Append(DarlingMcpToolTypes.ToolNamesModulePath.TrimStart('/')).ToList();
        var body = Encoding.UTF8.GetBytes(Inject(html, Links(modules)));
        var etag = "\"" + Convert.ToHexString(SHA256.HashData(body)).ToLower(CultureInfo.InvariantCulture)[..32] + "\"";
        return (body, etag);
    }
}
