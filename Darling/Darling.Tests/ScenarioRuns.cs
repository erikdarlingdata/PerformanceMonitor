/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Text.Json;

namespace Darling.Tests;

/// <summary>Runs a page script once for each scenario. Every test that asks for the scenario gets that result, or that failure.</summary>
internal sealed class ScenarioRuns(Func<string, JsonElement> run)
{
    private readonly ConcurrentDictionary<string, Lazy<JsonElement>> _runs = new();

    public JsonElement Get(string scenario) =>
        _runs.GetOrAdd(scenario, name => new Lazy<JsonElement>(() => run(name))).Value;
}
