/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Positional row writer a collector definition emits its payload through. Hosts adapt it onto their bulk writer.
/// Column order is the contract and must match the definition's <c>PayloadColumns</c>. Hosts write their standard
/// prefix (collection id/time, server identity) first.
/// </summary>
public interface ICollectorRowWriter
{
    ICollectorRowWriter Value(string? value);
    ICollectorRowWriter Value(long value);
    ICollectorRowWriter Value(long? value);
    ICollectorRowWriter Value(int value);
    ICollectorRowWriter Value(int? value);
    ICollectorRowWriter Value(short value);
    ICollectorRowWriter Value(short? value);
    ICollectorRowWriter Value(double value);
    ICollectorRowWriter Value(double? value);
    ICollectorRowWriter Value(decimal value);
    ICollectorRowWriter Value(decimal? value);
    ICollectorRowWriter Value(bool value);
    ICollectorRowWriter Value(bool? value);
    ICollectorRowWriter Value(DateTime value);
    ICollectorRowWriter Value(DateTime? value);
    ICollectorRowWriter NullValue();

    /// <summary>
    /// Writes a payload column that may already be in the store under a known digest (#5158). A writer that can store
    /// a digest without the content overrides this. The default ignores the digest and writes the content.
    /// </summary>
    /// <param name="content">The payload text, or null when the row carries none.</param>
    /// <param name="knownDigest">The digest the store already holds for this content, or null.</param>
    ICollectorRowWriter PayloadOrDigest(string? content, string? knownDigest) => Value(content);

    /// <summary>
    /// Writes a uuid payload column (#10163). The two hosts override it (Darling's binary COPY and Lite's appender write a native uuid).
    /// The default writes the text form, so a recording writer in a test sees the value without each one gaining a method.
    /// </summary>
    ICollectorRowWriter Value(Guid? value) => value is null ? NullValue() : Value(value.Value.ToString());
}
