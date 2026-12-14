using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using System.Xml;
using System.Xml.Linq;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.PlanAnalysis;

public static class ShowPlanParser
{
    private static readonly XNamespace Ns = "http://schemas.microsoft.com/sqlserver/2004/07/showplan";

    // Plan XML is untrusted input (opened/pasted/downloaded, or handed to the analyze_plan_xml
    // MCP tool by a client). Cap recursion depth so a maliciously deep tree throws a catchable
    // exception instead of an uncatchable StackOverflowException that takes the whole process
    // down. Internal so tests can pin behavior just past each limit without hardcoding the values.
    internal const int MaxParseDepth = 1000;
    internal const int MaxParseCharacters = 16 * 1024 * 1024;

    // #4512 follow-up: the depth guard above only helps if 1,000 levels actually fit in the
    // stack the caller happens to be running on. Measured against this parser's own recursion
    // (a synthetic plan shaped like the deepest real one, ParseRelOp's NestedLoops descent):
    // depth 1,000 needs ~13 MB of stack and depth 2,000 (2x margin) needs ~27 MB, on both a
    // .NET thread-pool/ASP.NET thread (1.5 MB) and the WPF UI thread (1 MB) that call this in
    // production. Neither has anywhere close to that: measured directly, those threads
    // overflow at roughly depth 80 (1 MB) and depth 119 (1.5 MB) — long before MaxParseDepth
    // fires — so the guard alone does not stop the crash it's meant to stop. Run the walk on a
    // dedicated thread sized for MaxParseDepth with 2x margin instead, so the guard's own limit
    // is always reachable regardless of the caller's stack.
    private const int ParseThreadStackBytes = 32 * 1024 * 1024;

    public static ParsedPlan Parse(string xml, CancellationToken cancellationToken = default)
    {
        var plan = new ParsedPlan { RawXml = xml };

        // The input is already an in-memory string here, so a length check is the guard; the
        // limit is in characters, not bytes.
        if (RefusedForSize(xml, plan))
            return plan;

        var (thread, tcs) = StartParseThread(xml, plan, cancellationToken);
        thread.Join();
        // The dedicated thread already completed tcs by the time Join() returns, so this never
        // actually waits — it only unwraps the result or rethrows the captured exception with
        // its original stack intact (Task's exception plumbing uses ExceptionDispatchInfo under
        // the hood, the same effect ExceptionDispatchInfo.Capture/.Throw would give directly).
        return tcs.Task.GetAwaiter().GetResult();
    }

    /// <summary>
    /// The async path: a thin wrapper over the same dedicated-thread parse <see cref="Parse"/>
    /// uses — it never walks the tree itself, so it can't bring back the stack overflow a
    /// deeply nested plan caused when this method parsed on the caller's own continuation
    /// thread (#4551). Enforces the same up-front <see cref="MaxParseCharacters"/> check as
    /// <see cref="Parse"/>. Every parse caller in production today — the MCP plan tools, the
    /// analysis passes, and the drill-downs — uses the synchronous <see cref="Parse"/>;
    /// <see cref="PlanAnalysisPipeline.RunAsync"/> is this method's only caller.
    /// </summary>
    public static Task<ParsedPlan> ParseAsync(string xml, CancellationToken cancellationToken)
    {
        var plan = new ParsedPlan { RawXml = xml };

        if (RefusedForSize(xml, plan))
            return Task.FromResult(plan);

        var (_, tcs) = StartParseThread(xml, plan, cancellationToken);
        return tcs.Task;
    }

    // Shared by Parse and ParseAsync: starts the dedicated thread sized for MaxParseDepth (see
    // ParseThreadStackBytes above) and completes tcs from it. Parse blocks on thread.Join() and
    // then unwraps tcs.Task; ParseAsync returns tcs.Task directly without blocking its caller.
    private static (Thread Thread, TaskCompletionSource<ParsedPlan> Tcs) StartParseThread(
        string xml,
        ParsedPlan plan,
        CancellationToken cancellationToken)
    {
        var tcs = new TaskCompletionSource<ParsedPlan>(TaskCreationOptions.RunContinuationsAsynchronously);
        var thread = new Thread(() =>
            {
                try
                {
                    ParseOnDedicatedThread(xml, plan, cancellationToken);
                    tcs.TrySetResult(plan);
                }
                catch (OperationCanceledException oce) when (cancellationToken.IsCancellationRequested)
                {
                    // Caught here (rather than inside ParseOnDedicatedThread's own try/catch)
                    // because that catch turns everything into a ParseError, and a cancellation
                    // must reach the caller as OperationCanceledException, not ParseError.
                    // TrySetException (rather than TrySetCanceled) keeps this exact exception,
                    // stack included, so both Parse's GetResult() and ParseAsync's await rethrow
                    // it unchanged.
                    tcs.TrySetException(oce);
                }
                catch (Exception ex)
                {
                    // Anything else here (e.g. an OutOfMemoryException building the XDocument
                    // near MaxParseCharacters) is running on a non-pool thread — the runtime has
                    // nowhere to route it if it escapes, and it ends the whole process. Route it
                    // to a ParseError instead of letting it become the next crash.
                    plan.ParseError ??= ex.Message;
                    tcs.TrySetResult(plan);
                }
            },
            ParseThreadStackBytes)
        {
            IsBackground = true,
        };
        thread.Start();
        return (thread, tcs);
    }

    // The size refusal Parse and ParseAsync share: text over MaxParseCharacters is not read, and the plan carries the
    // refusal's message and its flag together.
    private static bool RefusedForSize(string xml, ParsedPlan plan)
    {
        if (xml.Length <= MaxParseCharacters)
            return false;

        plan.ParseError = string.Create(CultureInfo.InvariantCulture, $"Plan XML exceeds the supported size limit of {MaxParseCharacters:N0} characters.");
        plan.ExceedsParseLimit = true;
        return true;
    }

    // This runs on the dedicated thread started by StartParseThread, not a thread-pool thread.
    // An unhandled exception on a non-pool thread is fatal to the whole process (the runtime has
    // nowhere to route it), so every statement below must stay inside one of the two try blocks
    // here; nothing may run between or after them unguarded. A cancellation thrown from either
    // try block propagates past this method to StartParseThread's lambda, which routes it to
    // tcs.TrySetException — it must NOT be caught by the generic catch below, since that would
    // turn it into a ParseError instead of an OperationCanceledException.
    private static void ParseOnDedicatedThread(string xml, ParsedPlan plan, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        XDocument doc;
        try
        {
            // The same reader settings XDocument.Parse builds, except that a DOCTYPE is refused: XDocument.Parse allows
            // internal entities, so a few hundred bytes of nested entity definitions expand to millions of characters
            // before the parse is done. A showplan never has a DOCTYPE.
            var settings = new XmlReaderSettings
            {
                DtdProcessing = DtdProcessing.Prohibit,
                XmlResolver = null,
                IgnoreWhitespace = true,
            };
            using var stringReader = new System.IO.StringReader(xml);
            using var reader = XmlReader.Create(stringReader, settings);
            doc = XDocument.Load(reader);
        }
        catch (XmlException ex)
        {
            plan.ParseError = $"The plan XML could not be read: {ex.Message}";
            return;
        }

        ParseDocument(doc, plan, cancellationToken);
    }

    // Shared by the synchronous dedicated-thread path and ParseAsync. The tree walk below can
    // throw on hostile/malformed plans (including the depth guards in ParseRelOp/
    // ParseStatementAndChildren that stop unbounded recursion). Contain it so a bad plan becomes
    // a ParseError, never a crash for the caller — except a cancellation, which is rethrown so
    // the caller sees OperationCanceledException rather than a parse failure.
    // #4560: a test-only seam so a mid-walk cancellation can be pinned deterministically instead
    // of racing a timer against XDocument.Parse. Invoked after each statement the loop below
    // finishes, with the running count, so a test can cancel the token from inside the callback
    // and assert exactly how many statements were seen before the walk stopped. The walk itself
    // runs on ParseOnDedicatedThread's own Thread (see Parse above), never the test's thread. That
    // thread is started with Thread.Start() (never UnsafeStart()), so ExecutionContext — and this
    // AsyncLocal — flows from whichever thread called Parse/ParseAsync into the dedicated thread.
    // An AsyncLocal, not a plain static, keeps the hook isolated to the test that set it: other
    // Darling.Tests classes parse plans in parallel, and a plain static field would let one test's
    // callback observe or overwrite another's mid-parse. Tests must reset .Value in a finally
    // block; nothing in product code ever sets it.
    internal static readonly AsyncLocal<Action<int>?> OnStatementParsedForTest = new();

    private static void ParseDocument(XDocument doc, ParsedPlan plan, CancellationToken cancellationToken)
    {
        try
        {
            cancellationToken.ThrowIfCancellationRequested();
            var root = doc.Root;
            if (root == null) return;

            // Recorded before the walk, so a plan the walk refuses or throws on is still known to be a plan.
            plan.IsShowPlanXml = root.Name == Ns + "ShowPlanXML";

            plan.BuildVersion = root.Attribute("Version")?.Value;
            plan.Build = root.Attribute("Build")?.Value;
            plan.ClusteredMode = root.Attribute("ClusteredMode")?.Value is "true" or "1";

            // Standard path: ShowPlanXML → BatchSequence → Batch → Statements
            var batches = root.Descendants(Ns + "Batch");
            var statementsParsedForTest = 0;
            foreach (var batchEl in batches)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var batch = new PlanBatch();
                // A Batch can contain multiple <Statements> elements (e.g., DECLARE + SELECT).
                // Use Elements() to iterate all of them, not just the first.
                foreach (var statementsEl in batchEl.Elements(Ns + "Statements"))
                {
                    foreach (var stmtEl in statementsEl.Elements())
                    {
                        var stmts = ParseStatementAndChildren(stmtEl, 0, cancellationToken);
                        batch.Statements.AddRange(stmts);
                        statementsParsedForTest++;
                        OnStatementParsedForTest.Value?.Invoke(statementsParsedForTest);
                    }
                }
                if (batch.Statements.Count > 0)
                    plan.Batches.Add(batch);
            }

            // Fallback: some plan XML has StmtSimple directly under QueryPlan
            if (plan.Batches.Count == 0)
            {
                var batch = new PlanBatch();
                foreach (var stmtEl in root.Descendants(Ns + "StmtSimple"))
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    var stmt = ParseStatement(stmtEl, 0, cancellationToken);
                    if (stmt != null)
                        batch.Statements.Add(stmt);
                }
                if (batch.Statements.Count > 0)
                    plan.Batches.Add(batch);
            }

            cancellationToken.ThrowIfCancellationRequested();
            ComputeOperatorCosts(plan);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            plan.ParseError = ex.Message;
        }
    }

    /// <summary>
    /// Handles StmtSimple, StmtCond (IF/ELSE), and StmtCursor recursively.
    /// Returns a flat list of all parseable statements found.
    /// </summary>
    /// <param name="depth">
    /// Nesting depth, carried across StoredProc/UDF sub-plan descent as well as IF/ELSE
    /// branches, so <see cref="MaxParseDepth"/> sees the plan's TRUE nesting rather than
    /// resetting to zero at every procedure or function boundary.
    /// </param>
    private static List<PlanStatement> ParseStatementAndChildren(XElement stmtEl, int depth, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (depth > MaxParseDepth)
            throw new InvalidOperationException("Plan statement nesting exceeds the supported depth limit.");

        var results = new List<PlanStatement>();
        var localName = stmtEl.Name.LocalName;

        if (localName == "StmtCond")
        {
            // IF/ELSE blocks — recurse into Condition, Then, Else.
            // XSD (StmtCondType/Condition): Condition holds the condition's OWN QueryPlan
            // (0 or 1) plus optional UDF sub-plans — never a nested Stmt* element. That
            // QueryPlan's statement-level facts (StatementType "COND WITH QUERY", QueryHash,
            // QueryPlanHash, missing indexes, the root operator) live on the StmtCond element
            // itself, so they have to be read from stmtEl, not from the QueryPlan element.
            var condEl = stmtEl.Element(Ns + "Condition");
            if (condEl != null)
            {
                var condQueryPlanEl = condEl.Element(Ns + "QueryPlan");
                if (condQueryPlanEl != null)
                {
                    var condRelOpEl = condQueryPlanEl.Element(Ns + "RelOp");
                    var condStmt = condRelOpEl != null
                        ? ParseQueryPlanAsStatement(stmtEl, condQueryPlanEl, condRelOpEl, depth, cancellationToken)
                        : ParseStatement(stmtEl, depth, cancellationToken);
                    if (condStmt != null)
                        results.Add(condStmt);
                }

                // XSD gap: UDF sub-plans on Condition (StmtCondType/Condition/UDF)
                foreach (var udfEl in condEl.Elements(Ns + "UDF"))
                {
                    var udfStmts = udfEl.Element(Ns + "Statements");
                    if (udfStmts != null)
                    {
                        foreach (var child in udfStmts.Elements())
                            results.AddRange(ParseStatementAndChildren(child, depth + 1, cancellationToken));
                    }
                }
            }

            var thenStmts = stmtEl.Element(Ns + "Then")?.Element(Ns + "Statements");
            if (thenStmts != null)
            {
                foreach (var child in thenStmts.Elements())
                    results.AddRange(ParseStatementAndChildren(child, depth + 1, cancellationToken));
            }

            var elseStmts = stmtEl.Element(Ns + "Else")?.Element(Ns + "Statements");
            if (elseStmts != null)
            {
                foreach (var child in elseStmts.Elements())
                    results.AddRange(ParseStatementAndChildren(child, depth + 1, cancellationToken));
            }
        }
        else if (localName == "StmtCursor")
        {
            // Cursor plans — parse each Operation's QueryPlan
            var cursorPlanEl = stmtEl.Element(Ns + "CursorPlan");
            if (cursorPlanEl != null)
            {
                var cursorName = cursorPlanEl.Attribute("CursorName")?.Value;
                var cursorActualType = cursorPlanEl.Attribute("CursorActualType")?.Value;
                var cursorRequestedType = cursorPlanEl.Attribute("CursorRequestedType")?.Value;
                var cursorConcurrency = cursorPlanEl.Attribute("CursorConcurrency")?.Value;
                var cursorForwardOnly = cursorPlanEl.Attribute("ForwardOnly")?.Value is "true" or "1";

                foreach (var opEl in cursorPlanEl.Elements(Ns + "Operation"))
                {
                    var opType = opEl.Attribute("OperationType")?.Value ?? "CursorOp";
                    var qpEl = opEl.Element(Ns + "QueryPlan");
                    if (qpEl == null) continue;

                    // Build a synthetic StmtSimple-like wrapper for ParseStatement
                    var relOpEl = qpEl.Element(Ns + "RelOp");
                    if (relOpEl == null) continue;

                    var stmt = ParseQueryPlanAsStatement(stmtEl, qpEl, relOpEl, depth, cancellationToken);
                    if (stmt != null)
                    {
                        // Override statement text with cursor context
                        if (string.IsNullOrEmpty(stmt.StatementText))
                            stmt.StatementText = $"Cursor: {cursorName} ({opType})";
                        stmt.CursorName = cursorName;
                        stmt.CursorActualType = cursorActualType;
                        stmt.CursorRequestedType = cursorRequestedType;
                        stmt.CursorConcurrency = cursorConcurrency;
                        stmt.CursorForwardOnly = cursorForwardOnly;

                        /* #4514: the same StoredProc/UDF descent every other statement shape
                           gets. A cursor's operation statements are built here, through
                           ParseQueryPlanAsStatement, and never pass through ParseStatement — so
                           a function called by the cursor's query, whose sub-plan sits on this
                           same Operation element beside the QueryPlan, was never read. */
                        ParseSubPlans(stmt, opEl, depth, cancellationToken);
                        results.Add(stmt);
                    }
                }
            }
        }
        else
        {
            // StmtSimple or any other statement type
            var stmt = ParseStatement(stmtEl, depth, cancellationToken);
            if (stmt != null)
                results.Add(stmt);
        }

        return results;
    }

    private static PlanStatement? ParseStatement(XElement stmtEl, int depth, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var stmt = new PlanStatement
        {
            StatementText = stmtEl.Attribute("StatementText")?.Value ?? "",
            StatementType = stmtEl.Attribute("StatementType")?.Value ?? "",
            StatementSubTreeCost = ParseDouble(stmtEl.Attribute("StatementSubTreeCost")?.Value),
            StatementEstRows = ParseDouble(stmtEl.Attribute("StatementEstRows")?.Value)
        };

        // StmtUseDb: capture the Database attribute
        if (stmtEl.Name.LocalName == "StmtUseDb")
            stmt.StmtUseDatabaseName = stmtEl.Attribute("Database")?.Value;

        var queryPlanEl = stmtEl.Element(Ns + "QueryPlan");

        // XSD gap: Dispatcher/PSP (on StmtSimple, not inside QueryPlan)
        var dispatcherEl = stmtEl.Element(Ns + "Dispatcher");
        if (dispatcherEl != null)
        {
            stmt.Dispatcher = new DispatcherInfo();
            foreach (var pspEl in dispatcherEl.Elements(Ns + "ParameterSensitivePredicate"))
            {
                var psp = new ParameterSensitivePredicateInfo
                {
                    LowBoundary = ParseDouble(pspEl.Attribute("LowBoundary")?.Value),
                    HighBoundary = ParseDouble(pspEl.Attribute("HighBoundary")?.Value)
                };
                var predEl = pspEl.Element(Ns + "Predicate")?.Descendants(Ns + "ScalarOperator").FirstOrDefault();
                psp.PredicateText = predEl?.Attribute("ScalarString")?.Value;
                foreach (var statEl in pspEl.Elements(Ns + "StatisticsInfo"))
                {
                    psp.Statistics.Add(new OptimizerStatsUsageItem
                    {
                        StatisticsName = statEl.Attribute("Statistics")?.Value?.Replace("[", "").Replace("]", "") ?? "",
                        TableName = statEl.Attribute("Table")?.Value?.Replace("[", "").Replace("]", "") ?? "",
                        DatabaseName = statEl.Attribute("Database")?.Value?.Replace("[", "").Replace("]", ""),
                        SchemaName = statEl.Attribute("Schema")?.Value?.Replace("[", "").Replace("]", ""),
                        ModificationCount = ParseLong(statEl.Attribute("ModificationCount")?.Value),
                        SamplingPercent = ParseDouble(statEl.Attribute("SamplingPercent")?.Value),
                        LastUpdate = statEl.Attribute("LastUpdate")?.Value
                    });
                }
                stmt.Dispatcher.ParameterSensitivePredicates.Add(psp);
            }
            foreach (var oppEl in dispatcherEl.Elements(Ns + "OptionalParameterPredicate"))
            {
                var opp = new OptionalParameterPredicateInfo();
                var oppPredEl = oppEl.Element(Ns + "Predicate")?.Descendants(Ns + "ScalarOperator").FirstOrDefault();
                opp.PredicateText = oppPredEl?.Attribute("ScalarString")?.Value;
                stmt.Dispatcher.OptionalParameterPredicates.Add(opp);
            }
        }

        /* #4514: sub-plans are read BEFORE the no-QueryPlan early return below, because an EXEC
           <procedure> statement has no QueryPlan of its own — every plan lives in the body — so
           it took that early return and never reached the sub-plan read, seventy lines further
           down. The parser looked like it descended into procedures and in the one case that
           matters (an EXEC with no plan of its own) never did. The same was true of a UDF call
           whose calling statement carries no plan. Shared with the StmtCursor branch (#4514)
           below, and depth + 1 (the #4512 fix) carries the true nesting through this boundary. */
        ParseSubPlans(stmt, stmtEl, depth, cancellationToken);
        if (queryPlanEl == null)
        {
            // Statements with no QueryPlan (e.g., DECLARE/ASSIGN, or a MULTIPLE PLAN statement
            // whose plan was never captured) still get a synthetic root node so they appear in
            // the statement tab list. ParseStmtAttributes reads only stmtEl attributes (QueryHash,
            // QueryPlanHash, StatementId, etc.) — none of them depend on a QueryPlan child — so it
            // runs here too, otherwise a plan-less statement loses hashes it actually carries.
            ParseStmtAttributes(stmt, stmtEl);

            var stmtType = stmt.StatementType.Length > 0
                ? stmt.StatementType.ToUpperInvariant()
                : "STATEMENT";
            stmt.RootNode = new PlanNode
            {
                NodeId = -1,
                PhysicalOp = stmtType,
                LogicalOp = stmtType,
                IconName = stmtType switch
                {
                    "ASSIGN" => "assign",
                    "DECLARE" => "declare",
                    _ => "language_construct_catch_all"
                }
            };
            return stmt;
        }

        stmt.HasQueryPlan = true;
        ParseStmtAttributes(stmt, stmtEl);
        ParseQueryPlanElements(stmt, stmtEl, queryPlanEl);

        // Root RelOp — wrap in a synthetic statement-type node (SELECT, INSERT, etc.)
        var relOpEl = queryPlanEl.Element(Ns + "RelOp");
        if (relOpEl != null)
        {
            var opNode = ParseRelOp(relOpEl, 0, cancellationToken);
            var stmtType = stmt.StatementType.Length > 0
                ? stmt.StatementType.ToUpperInvariant()
                : "QUERY";

            var stmtNode = new PlanNode
            {
                NodeId = -1,
                PhysicalOp = stmtType,
                LogicalOp = stmtType,
                EstimatedTotalSubtreeCost = stmt.StatementSubTreeCost,
                EstimateRows = stmt.StatementEstRows,
                IconName = stmtType switch
                {
                    "SELECT" => "result",
                    "INSERT" => "insert",
                    "UPDATE" => "update",
                    "DELETE" => "delete",
                    _ => "language_construct_catch_all"
                }
            };
            opNode.Parent = stmtNode;
            stmtNode.Children.Add(opNode);
            stmt.RootNode = stmtNode;
        }

        return stmt;
    }

    /// <summary>
    /// Reads the StoredProc/UDF sub-plan bodies hanging off <paramref name="containerEl"/> onto
    /// <paramref name="stmt"/>. One reader shared by <see cref="ParseStatement"/> — where
    /// StmtSimple carries the UDF/StoredProc elements directly — and the StmtCursor branch
    /// (#4514), where a function called by the cursor's query puts the same UDF element beside
    /// the QueryPlan under <c>CursorPlan &gt; Operation</c> instead. Before #4514 a cursor's
    /// operation statements were built through <see cref="ParseQueryPlanAsStatement"/>, which
    /// never read this XSD gap at all, so a function called by a cursor's query had its whole
    /// body in the XML and the parser dropped every statement of it: not enumerated, not
    /// analyzed, not costed.
    /// The caller's depth carries into the body statements unchanged (#4512) — resetting it at a
    /// sub-plan boundary would reopen the MaxParseDepth bypass this shares with the non-cursor
    /// descent.
    /// </summary>
    private static void ParseSubPlans(PlanStatement stmt, XElement containerEl, int depth, CancellationToken cancellationToken)
    {
        // XSD gap: UDF sub-plans
        foreach (var udfEl in containerEl.Elements(Ns + "UDF"))
        {
            var udfInfo = new FunctionPlanInfo
            {
                ProcName = udfEl.Attribute("ProcName")?.Value ?? "",
                IsNativelyCompiled = udfEl.Attribute("IsNativelyCompiled")?.Value is "true" or "1"
            };
            var udfStmts = udfEl.Element(Ns + "Statements");
            if (udfStmts != null)
            {
                foreach (var childStmt in udfStmts.Elements())
                {
                    var parsed = ParseStatementAndChildren(childStmt, depth + 1, cancellationToken);
                    udfInfo.Statements.AddRange(parsed);
                }
            }
            stmt.UdfPlans.Add(udfInfo);
        }

        // XSD gap: StoredProc sub-plan
        var storedProcEl = containerEl.Element(Ns + "StoredProc");
        if (storedProcEl != null)
        {
            var spInfo = new FunctionPlanInfo
            {
                ProcName = storedProcEl.Attribute("ProcName")?.Value ?? "",
                IsNativelyCompiled = storedProcEl.Attribute("IsNativelyCompiled")?.Value is "true" or "1"
            };
            var spStmts = storedProcEl.Element(Ns + "Statements");
            if (spStmts != null)
            {
                foreach (var childStmt in spStmts.Elements())
                {
                    var parsed = ParseStatementAndChildren(childStmt, depth + 1, cancellationToken);
                    spInfo.Statements.AddRange(parsed);
                }
            }
            stmt.StoredProcPlan = spInfo;
        }
    }

    /// <summary>
    /// Parse a QueryPlan element that comes from a cursor Operation (no parent StmtSimple attributes).
    /// </summary>
    private static PlanStatement? ParseQueryPlanAsStatement(XElement stmtEl, XElement queryPlanEl, XElement relOpEl, int depth, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var stmt = new PlanStatement
        {
            StatementText = stmtEl.Attribute("StatementText")?.Value ?? "",
            StatementType = stmtEl.Attribute("StatementType")?.Value ?? "SELECT",
            StatementSubTreeCost = ParseDouble(stmtEl.Attribute("StatementSubTreeCost")?.Value)
        };

        ParseStmtAttributes(stmt, stmtEl);
        stmt.HasQueryPlan = true;
        ParseQueryPlanElements(stmt, stmtEl, queryPlanEl);

        var opNode = ParseRelOp(relOpEl, 0, cancellationToken);
        var stmtType = stmt.StatementType.Length > 0
            ? stmt.StatementType.ToUpperInvariant()
            : "QUERY";

        // Use subtree cost from RelOp if statement cost is 0
        if (stmt.StatementSubTreeCost <= 0)
            stmt.StatementSubTreeCost = opNode.EstimatedTotalSubtreeCost;

        var stmtNode = new PlanNode
        {
            NodeId = -1,
            PhysicalOp = stmtType,
            LogicalOp = stmtType,
            EstimatedTotalSubtreeCost = stmt.StatementSubTreeCost,
            EstimateRows = stmt.StatementEstRows,
            IconName = stmtType switch
            {
                "SELECT" => "result",
                "INSERT" => "insert",
                "UPDATE" => "update",
                "DELETE" => "delete",
                _ => "language_construct_catch_all"
            }
        };
        opNode.Parent = stmtNode;
        stmtNode.Children.Add(opNode);
        stmt.RootNode = stmtNode;

        return stmt;
    }

    /// <summary>
    /// Parse attributes from StmtSimple element.
    /// </summary>
    private static void ParseStmtAttributes(PlanStatement stmt, XElement stmtEl)
    {
        stmt.StatementOptmLevel = stmtEl.Attribute("StatementOptmLevel")?.Value;
        stmt.StatementOptmEarlyAbortReason = stmtEl.Attribute("StatementOptmEarlyAbortReason")?.Value;
        var parameterizationType = stmtEl.Attribute("StatementParameterizationType")?.Value;
        stmt.StatementParameterizationType = parameterizationType is null ? null : (int)ParseDouble(parameterizationType);
        stmt.StatementSqlHandle = stmtEl.Attribute("StatementSqlHandle")?.Value;
        stmt.DatabaseContextSettingsId = ParseLong(stmtEl.Attribute("DatabaseContextSettingsId")?.Value);
        stmt.ParentObjectId = (int)ParseDouble(stmtEl.Attribute("ParentObjectId")?.Value);
        stmt.SecurityPolicyApplied = stmtEl.Attribute("SecurityPolicyApplied")?.Value is "true" or "1";
        stmt.BatchModeOnRowStoreUsed = stmtEl.Attribute("BatchModeOnRowStoreUsed")?.Value is "true" or "1";
        stmt.QueryHash = stmtEl.Attribute("QueryHash")?.Value;
        stmt.QueryPlanHash = stmtEl.Attribute("QueryPlanHash")?.Value;

        // SQL Server records ParameterizedText as an ATTRIBUTE of the statement element (an Adhoc shell statement
        // has no QueryPlan, so it never reaches ParseQueryPlanElements). The element form stays as the fallback.
        stmt.ParameterizedText = stmtEl.Attribute("ParameterizedText")?.Value ?? stmt.ParameterizedText;

        // Bug fix 1.3: CE version is on StmtSimple per XSD
        stmt.CardinalityEstimationModelVersion = (int)ParseDouble(stmtEl.Attribute("CardinalityEstimationModelVersion")?.Value);

        // Wave 3.6: Query Store hint attributes
        stmt.QueryStoreStatementHintId = (int)ParseDouble(stmtEl.Attribute("QueryStoreStatementHintId")?.Value);
        stmt.QueryStoreStatementHintText = stmtEl.Attribute("QueryStoreStatementHintText")?.Value;
        stmt.QueryStoreStatementHintSource = stmtEl.Attribute("QueryStoreStatementHintSource")?.Value;

        // XSD gap: Statement-level identifiers and handles
        stmt.StatementId = (int)ParseDouble(stmtEl.Attribute("StatementId")?.Value);
        stmt.StatementCompId = (int)ParseDouble(stmtEl.Attribute("StatementCompId")?.Value);
        stmt.TemplatePlanGuideDB = stmtEl.Attribute("TemplatePlanGuideDB")?.Value;
        stmt.TemplatePlanGuideName = stmtEl.Attribute("TemplatePlanGuideName")?.Value;
        stmt.ParameterizedPlanHandle = stmtEl.Attribute("ParameterizedPlanHandle")?.Value;
        stmt.BatchSqlHandle = stmtEl.Attribute("BatchSqlHandle")?.Value;
        stmt.ContainsLedgerTables = stmtEl.Attribute("ContainsLedgerTables")?.Value is "true" or "1";
        stmt.QueryCompilationReplay = (int)ParseDouble(stmtEl.Attribute("QueryCompilationReplay")?.Value);
    }

    /// <summary>
    /// Parse child elements of QueryPlan (memory grant, stats, parameters, etc.)
    /// </summary>
    private static void ParseQueryPlanElements(PlanStatement stmt, XElement stmtEl, XElement queryPlanEl)
    {
        // StatementSetOptions (child element of StmtSimple)
        var setOptsEl = stmtEl.Element(Ns + "StatementSetOptions");
        if (setOptsEl != null)
        {
            stmt.SetOptions = new SetOptionsInfo
            {
                AnsiNulls = setOptsEl.Attribute("ANSI_NULLS")?.Value is "true" or "1",
                AnsiPadding = setOptsEl.Attribute("ANSI_PADDING")?.Value is "true" or "1",
                AnsiWarnings = setOptsEl.Attribute("ANSI_WARNINGS")?.Value is "true" or "1",
                ArithAbort = setOptsEl.Attribute("ARITHABORT")?.Value is "true" or "1",
                ConcatNullYieldsNull = setOptsEl.Attribute("CONCAT_NULL_YIELDS_NULL")?.Value is "true" or "1",
                NumericRoundAbort = setOptsEl.Attribute("NUMERIC_ROUNDABORT")?.Value is "true" or "1",
                QuotedIdentifier = setOptsEl.Attribute("QUOTED_IDENTIFIER")?.Value is "true" or "1"
            };
        }

        // Memory grant info
        var memEl = queryPlanEl.Element(Ns + "MemoryGrantInfo");
        if (memEl != null)
        {
            stmt.MemoryGrant = new MemoryGrantInfo
            {
                SerialRequiredMemoryKB = ParseLong(memEl.Attribute("SerialRequiredMemory")?.Value),
                SerialDesiredMemoryKB = ParseLong(memEl.Attribute("SerialDesiredMemory")?.Value),
                RequiredMemoryKB = ParseLong(memEl.Attribute("RequiredMemory")?.Value),
                DesiredMemoryKB = ParseLong(memEl.Attribute("DesiredMemory")?.Value),
                RequestedMemoryKB = ParseLong(memEl.Attribute("RequestedMemory")?.Value),
                GrantedMemoryKB = ParseLong(memEl.Attribute("GrantedMemory")?.Value),
                MaxUsedMemoryKB = ParseLong(memEl.Attribute("MaxUsedMemory")?.Value),
                HasMaxUsedMemory = long.TryParse(memEl.Attribute("MaxUsedMemory")?.Value,
                    System.Globalization.NumberStyles.Integer, System.Globalization.CultureInfo.InvariantCulture, out _),
                GrantWaitTimeMs = ParseLong(memEl.Attribute("GrantWaitTime")?.Value), // #11670: MemoryGrantInfo/@GrantWaitTime is already milliseconds (Warnings/Wait/@WaitTime is the one in seconds)
                LastRequestedMemoryKB = ParseLong(memEl.Attribute("LastRequestedMemory")?.Value),
                IsMemoryGrantFeedbackAdjusted = memEl.Attribute("IsMemoryGrantFeedbackAdjusted")?.Value
            };
        }

        // Statement-level metadata from QueryPlan attributes
        stmt.CachedPlanSizeKB = ParseLong(queryPlanEl.Attribute("CachedPlanSize")?.Value);
        stmt.DegreeOfParallelism = (int)ParseDouble(queryPlanEl.Attribute("DegreeOfParallelism")?.Value);
        stmt.HasDegreeOfParallelism = queryPlanEl.Attribute("DegreeOfParallelism") != null; // #5633: absent is unknown, not 0
        stmt.NonParallelPlanReason = queryPlanEl.Attribute("NonParallelPlanReason")?.Value;
        stmt.RetrievedFromCache = stmtEl.Attribute("RetrievedFromCache")?.Value is "true" or "1";
        stmt.CompileTimeMs = ParseLong(queryPlanEl.Attribute("CompileTime")?.Value);
        stmt.CompileMemoryKB = ParseLong(queryPlanEl.Attribute("CompileMemory")?.Value);
        stmt.CompileCPUMs = ParseLong(queryPlanEl.Attribute("CompileCPU")?.Value);

        // Fallback: some plans have CE version on QueryPlan instead of StmtSimple
        if (stmt.CardinalityEstimationModelVersion == 0)
            stmt.CardinalityEstimationModelVersion = (int)ParseDouble(queryPlanEl.Attribute("CardinalityEstimationModelVersion")?.Value);

        // Wave 2.5: MaxQueryMemory
        stmt.MaxQueryMemoryKB = ParseLong(queryPlanEl.Attribute("MaxQueryMemory")?.Value);

        // Wave 3.1: EffectiveDOP + DOP feedback
        stmt.EffectiveDOP = (int)ParseDouble(queryPlanEl.Attribute("EffectiveDegreeOfParallelism")?.Value);
        stmt.DOPFeedbackAdjusted = queryPlanEl.Attribute("IsDOPFeedbackAdjusted")?.Value;

        // Wave 3.4: Plan Guide attributes
        stmt.PlanGuideDB = queryPlanEl.Attribute("PlanGuideDB")?.Value;
        stmt.PlanGuideName = queryPlanEl.Attribute("PlanGuideName")?.Value;
        stmt.UsePlan = queryPlanEl.Attribute("UsePlan")?.Value is "true" or "1";

        // Wave 3.5: ParameterizedText
        stmt.ParameterizedText ??= queryPlanEl.Element(Ns + "ParameterizedText")?.Value;

        // XSD gap: QueryPlan-level attributes
        stmt.ContainsInterleavedExecutionCandidates = queryPlanEl.Attribute("ContainsInterleavedExecutionCandidates")?.Value is "true" or "1";
        stmt.ContainsInlineScalarTsqlUdfs = queryPlanEl.Attribute("ContainsInlineScalarTsqlUdfs")?.Value is "true" or "1";
        stmt.QueryVariantID = (int)ParseDouble(queryPlanEl.Attribute("QueryVariantID")?.Value);
        stmt.DispatcherPlanHandle = queryPlanEl.Attribute("DispatcherPlanHandle")?.Value;
        stmt.ExclusiveProfileTimeActive = queryPlanEl.Attribute("ExclusiveProfileTimeActive")?.Value is "true" or "1";

        // QueryPlan-level MemoryGrant attribute (unsignedLong)
        stmt.QueryPlanMemoryGrantKB = ParseLong(queryPlanEl.Attribute("MemoryGrant")?.Value);

        // XSD gap: OptimizationReplay
        var optReplayEl = queryPlanEl.Element(Ns + "OptimizationReplay");
        if (optReplayEl != null)
            stmt.OptimizationReplayScript = optReplayEl.Attribute("Script")?.Value;

        // Missing indexes
        stmt.MissingIndexes = ParseMissingIndexes(queryPlanEl);

        // Wave 2.8: QueryPlan-level warnings
        var planWarningsEl = queryPlanEl.Element(Ns + "Warnings");
        if (planWarningsEl != null)
            stmt.PlanWarnings = ParseWarningsFromElement(planWarningsEl);

        // OptimizerHardwareDependentProperties
        var hwEl = queryPlanEl.Element(Ns + "OptimizerHardwareDependentProperties");
        if (hwEl != null)
        {
            stmt.HardwareProperties = new OptimizerHardwareInfo
            {
                EstimatedAvailableMemoryGrant = ParseLong(hwEl.Attribute("EstimatedAvailableMemoryGrant")?.Value),
                EstimatedPagesCached = ParseLong(hwEl.Attribute("EstimatedPagesCached")?.Value),
                EstimatedAvailableDOP = (int)ParseDouble(hwEl.Attribute("EstimatedAvailableDegreeOfParallelism")?.Value),
                MaxCompileMemory = ParseLong(hwEl.Attribute("MaxCompileMemory")?.Value)
            };
        }

        // OptimizerStatsUsage
        var statsUsageEl = queryPlanEl.Element(Ns + "OptimizerStatsUsage");
        stmt.HasStatsUsage = statsUsageEl != null;
        if (statsUsageEl != null)
        {
            foreach (var statEl in statsUsageEl.Elements(Ns + "StatisticsInfo"))
            {
                stmt.StatsUsage.Add(new OptimizerStatsUsageItem
                {
                    StatisticsName = statEl.Attribute("Statistics")?.Value?.Replace("[", "").Replace("]", "") ?? "",
                    TableName = CleanTempTableName(statEl.Attribute("Table")?.Value?.Replace("[", "").Replace("]", "") ?? ""),
                    DatabaseName = statEl.Attribute("Database")?.Value?.Replace("[", "").Replace("]", ""),
                    SchemaName = statEl.Attribute("Schema")?.Value?.Replace("[", "").Replace("]", ""),
                    ModificationCount = ParseLong(statEl.Attribute("ModificationCount")?.Value),
                    SamplingPercent = ParseDouble(statEl.Attribute("SamplingPercent")?.Value),
                    LastUpdate = statEl.Attribute("LastUpdate")?.Value
                });
            }
        }

        // ThreadStat (actual plans)
        var threadStatEl = queryPlanEl.Element(Ns + "ThreadStat");
        if (threadStatEl != null)
        {
            stmt.ThreadStats = new ThreadStatInfo
            {
                Branches = (int)ParseDouble(threadStatEl.Attribute("Branches")?.Value),
                UsedThreads = (int)ParseDouble(threadStatEl.Attribute("UsedThreads")?.Value)
            };
            foreach (var trEl in threadStatEl.Elements(Ns + "ThreadReservation"))
            {
                stmt.ThreadStats.Reservations.Add(new ThreadReservation
                {
                    NodeId = (int)ParseDouble(trEl.Attribute("NodeId")?.Value),
                    ReservedThreads = (int)ParseDouble(trEl.Attribute("ReservedThreads")?.Value)
                });
            }
        }

        // ParameterList
        var paramListEl = queryPlanEl.Element(Ns + "ParameterList");
        if (paramListEl != null)
        {
            foreach (var paramEl in paramListEl.Elements(Ns + "ColumnReference"))
            {
                stmt.Parameters.Add(new PlanParameter
                {
                    Name = paramEl.Attribute("Column")?.Value ?? "",
                    DataType = paramEl.Attribute("ParameterDataType")?.Value ?? "",
                    CompiledValue = paramEl.Attribute("ParameterCompiledValue")?.Value,
                    RuntimeValue = paramEl.Attribute("ParameterRuntimeValue")?.Value
                });
            }
        }

        // WaitStats (actual plans)
        var waitStatsEl = queryPlanEl.Element(Ns + "WaitStats");
        if (waitStatsEl != null)
        {
            foreach (var waitEl in waitStatsEl.Elements(Ns + "Wait"))
            {
                stmt.WaitStats.Add(new WaitStatInfo
                {
                    WaitType = waitEl.Attribute("WaitType")?.Value ?? "",
                    WaitTimeMs = ParseLong(waitEl.Attribute("WaitTimeMs")?.Value),
                    WaitCount = ParseLong(waitEl.Attribute("WaitCount")?.Value)
                });
            }
        }

        // QueryTimeStats (actual plans)
        var queryTimeEl = queryPlanEl.Element(Ns + "QueryTimeStats");
        if (queryTimeEl != null)
        {
            stmt.QueryTimeStats = new QueryTimeInfo
            {
                CpuTimeMs = ParseLong(queryTimeEl.Attribute("CpuTime")?.Value),
                ElapsedTimeMs = ParseLong(queryTimeEl.Attribute("ElapsedTime")?.Value)
            };
            stmt.QueryUdfCpuTimeMs = ParseLong(queryTimeEl.Attribute("UdfCpuTime")?.Value);
            stmt.QueryUdfElapsedTimeMs = ParseLong(queryTimeEl.Attribute("UdfElapsedTime")?.Value);
        }

        // Wave 3.12: TraceFlags
        foreach (var traceFlagsEl in queryPlanEl.Elements(Ns + "TraceFlags"))
        {
            var isCompile = traceFlagsEl.Attribute("IsCompileTime")?.Value is "true" or "1";
            foreach (var tf in traceFlagsEl.Elements(Ns + "TraceFlag"))
            {
                stmt.TraceFlags.Add(new TraceFlagInfo
                {
                    Value = (int)ParseDouble(tf.Attribute("Value")?.Value),
                    Scope = tf.Attribute("Scope")?.Value ?? "",
                    IsCompileTime = isCompile
                });
            }
        }

        // Wave 3.13: IndexedViewInfo
        var ivInfoEl = queryPlanEl.Element(Ns + "IndexedViewInfo");
        if (ivInfoEl != null)
        {
            foreach (var objEl in ivInfoEl.Elements(Ns + "Object"))
            {
                var db = objEl.Attribute("Database")?.Value?.Replace("[", "").Replace("]", "");
                var schema = objEl.Attribute("Schema")?.Value?.Replace("[", "").Replace("]", "");
                var table = objEl.Attribute("Table")?.Value?.Replace("[", "").Replace("]", "");
                var index = objEl.Attribute("Index")?.Value?.Replace("[", "").Replace("]", "");
                var parts = new List<string>();
                if (!string.IsNullOrEmpty(db)) parts.Add(db);
                if (!string.IsNullOrEmpty(schema)) parts.Add(schema);
                if (!string.IsNullOrEmpty(table)) parts.Add(table);
                if (!string.IsNullOrEmpty(index)) parts.Add(index);
                var name = string.Join(".", parts);
                if (!string.IsNullOrEmpty(name))
                    stmt.IndexedViews.Add(name);
            }
        }

        // XSD gap: CardinalityFeedback
        var ceFeedbackEl = queryPlanEl.Element(Ns + "CardinalityFeedback");
        if (ceFeedbackEl != null)
        {
            foreach (var entry in ceFeedbackEl.Elements(Ns + "Entry"))
            {
                stmt.CardinalityFeedback.Add(new CardinalityFeedbackEntry
                {
                    Key = ParseLong(entry.Attribute("Key")?.Value),
                    Value = ParseLong(entry.Attribute("Value")?.Value)
                });
            }
        }
    }

    /// <param name="depth">Nesting depth of this operator below the statement's root RelOp.</param>
    private static PlanNode ParseRelOp(XElement relOpEl, int depth, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (depth > MaxParseDepth)
            throw new InvalidOperationException("Plan operator nesting exceeds the supported depth limit.");

        var node = new PlanNode
        {
            NodeId = (int)ParseDouble(relOpEl.Attribute("NodeId")?.Value),
            PhysicalOp = relOpEl.Attribute("PhysicalOp")?.Value ?? "",
            LogicalOp = relOpEl.Attribute("LogicalOp")?.Value ?? "",
            EstimatedTotalSubtreeCost = ParseDouble(relOpEl.Attribute("EstimatedTotalSubtreeCost")?.Value),
            EstimateRows = ParseDouble(relOpEl.Attribute("EstimateRows")?.Value),
            EstimateIO = ParseDouble(relOpEl.Attribute("EstimateIO")?.Value),
            EstimateCPU = ParseDouble(relOpEl.Attribute("EstimateCPU")?.Value),
            EstimateRebinds = ParseDouble(relOpEl.Attribute("EstimateRebinds")?.Value),
            EstimateRewinds = ParseDouble(relOpEl.Attribute("EstimateRewinds")?.Value),
            EstimateExecutions = ParseDouble(relOpEl.Attribute("EstimateExecutions")?.Value),
            EstimatedRowSize = (int)ParseDouble(relOpEl.Attribute("AvgRowSize")?.Value),
            Parallel = relOpEl.Attribute("Parallel")?.Value is "true" or "1",
            Partitioned = relOpEl.Attribute("Partitioned")?.Value is "true" or "1",
            ExecutionMode = relOpEl.Attribute("EstimatedExecutionMode")?.Value,
            IsAdaptive = relOpEl.Attribute("IsAdaptive")?.Value is "true" or "1",
            AdaptiveThresholdRows = ParseDouble(relOpEl.Attribute("AdaptiveThresholdRows")?.Value),
            EstimatedJoinType = relOpEl.Attribute("EstimatedJoinType")?.Value,
            // Wave 3.14: Estimated DOP per operator
            EstimatedDOP = (int)ParseDouble(relOpEl.Attribute("EstimatedAvailableDegreeOfParallelism")?.Value),
            // XSD gap: RelOp-level metadata
            GroupExecuted = relOpEl.Attribute("GroupExecuted")?.Value is "true" or "1",
            RemoteDataAccess = relOpEl.Attribute("RemoteDataAccess")?.Value is "true" or "1",
            OptimizedHalloweenProtectionUsed = relOpEl.Attribute("OptimizedHalloweenProtectionUsed")?.Value is "true" or "1",
            StatsCollectionId = ParseLong(relOpEl.Attribute("StatsCollectionId")?.Value)
        };

        // Spool operators: prepend Eager/Lazy from LogicalOp to PhysicalOp
        // XML has PhysicalOp="Index Spool" but LogicalOp="Eager Spool" — show "Eager Index Spool"
        if (node.PhysicalOp.EndsWith("Spool", StringComparison.OrdinalIgnoreCase)
            && node.LogicalOp.StartsWith("Eager", StringComparison.OrdinalIgnoreCase))
        {
            node.PhysicalOp = "Eager " + node.PhysicalOp;
        }
        else if (node.PhysicalOp.EndsWith("Spool", StringComparison.OrdinalIgnoreCase)
            && node.LogicalOp.StartsWith("Lazy", StringComparison.OrdinalIgnoreCase))
        {
            node.PhysicalOp = "Lazy " + node.PhysicalOp;
        }

        // Icon mapping is deferred until after StorageType and LogicalOp are
        // parsed below, so columnstore scans (Clustered/Index Scan with
        // Storage="ColumnStore") and Parallelism subtypes route to their
        // specific icons.

        // Handle operator-specific element
        var physicalOpEl = GetOperatorElement(relOpEl);
        if (physicalOpEl != null)
        {
            // Top N Sort — XML element is <TopSort> but PhysicalOp is "Sort"
            if (physicalOpEl.Name.LocalName == "TopSort")
                node.LogicalOp = "Top N Sort";

            // Object reference (table/index name) — scoped to stop at child RelOps
            var objEl = ScopedDescendants(physicalOpEl, Ns + "Object").FirstOrDefault();
            if (objEl != null)
            {
                var db = objEl.Attribute("Database")?.Value?.Replace("[", "").Replace("]", "");
                var schema = objEl.Attribute("Schema")?.Value?.Replace("[", "").Replace("]", "");
                var table = CleanTempTableName(objEl.Attribute("Table")?.Value?.Replace("[", "").Replace("]", "") ?? "");
                var index = objEl.Attribute("Index")?.Value?.Replace("[", "").Replace("]", "");

                node.DatabaseName = db;
                node.SchemaName = schema;
                node.IndexName = index;

                var shortParts = new List<string>();
                if (!string.IsNullOrEmpty(schema)) shortParts.Add(schema);
                if (!string.IsNullOrEmpty(table)) shortParts.Add(table);
                node.ObjectName = shortParts.Count > 0 ? string.Join(".", shortParts) : null;

                var fullParts = new List<string>();
                if (!string.IsNullOrEmpty(db)) fullParts.Add(db);
                if (!string.IsNullOrEmpty(schema)) fullParts.Add(schema);
                if (!string.IsNullOrEmpty(table)) fullParts.Add(table);
                var fullName = string.Join(".", fullParts);
                if (!string.IsNullOrEmpty(index))
                    fullName += $".{index}";
                node.FullObjectName = !string.IsNullOrEmpty(fullName) ? fullName : null;

                node.StorageType = objEl.Attribute("Storage")?.Value;
                node.ServerName = objEl.Attribute("Server")?.Value?.Replace("[", "").Replace("]", "");
                node.ObjectAlias = objEl.Attribute("Alias")?.Value?.Replace("[", "").Replace("]", "");
                node.IndexKind = objEl.Attribute("IndexKind")?.Value;
                node.FilteredIndex = objEl.Attribute("Filtered")?.Value is "true" or "1";
                node.TableReferenceId = (int)ParseDouble(objEl.Attribute("TableReferenceId")?.Value);
            }

            // Hash keys for hash match operators
            var hashKeysProbeEl = physicalOpEl.Element(Ns + "HashKeysProbe");
            if (hashKeysProbeEl != null)
            {
                var cols = hashKeysProbeEl.Elements(Ns + "ColumnReference")
                    .Select(c => FormatColumnRef(c))
                    .Where(s => !string.IsNullOrEmpty(s));
                node.HashKeysProbe = string.Join(", ", cols);
            }
            var hashKeysBuildEl = physicalOpEl.Element(Ns + "HashKeysBuild");
            if (hashKeysBuildEl != null)
            {
                var cols = hashKeysBuildEl.Elements(Ns + "ColumnReference")
                    .Select(c => FormatColumnRef(c))
                    .Where(s => !string.IsNullOrEmpty(s));
                node.HashKeysBuild = string.Join(", ", cols);
            }

            // Ordered attribute
            node.Ordered = physicalOpEl.Attribute("Ordered")?.Value == "true" || physicalOpEl.Attribute("Ordered")?.Value == "1";

            // Seek predicates — scoped to stop at child RelOps
            var seekPreds = ScopedDescendants(physicalOpEl, Ns + "SeekPredicateNew")
                .Concat(ScopedDescendants(physicalOpEl, Ns + "SeekPredicate"));
            var seekParts = new List<string>();
            foreach (var sp in seekPreds)
            {
                foreach (var seekKeys in sp.Elements(Ns + "SeekKeys"))
                {
                    foreach (var range in seekKeys.Elements())
                    {
                        var scanType = range.Attribute("ScanType")?.Value;
                        var cols = range.Element(Ns + "RangeColumns")?
                            .Elements(Ns + "ColumnReference")
                            .Select(FormatColumnRef)
                            .ToList();
                        var exprs = range.Element(Ns + "RangeExpressions")?
                            .Elements(Ns + "ScalarOperator")
                            .Select(so => so.Attribute("ScalarString")?.Value ?? "?")
                            .ToList();

                        if (cols != null && exprs != null)
                        {
                            var op = scanType switch
                            {
                                "EQ" => "=", "GT" => ">", "GE" => ">=",
                                "LT" => "<", "LE" => "<=", _ => scanType ?? "="
                            };
                            for (int ci = 0; ci < cols.Count && ci < exprs.Count; ci++)
                                seekParts.Add($"{cols[ci]} {op} {exprs[ci]}");
                        }
                    }
                }
            }
            if (seekParts.Count > 0)
                node.SeekPredicates = string.Join(", ", seekParts);

            // GuessedSelectivity — check if optimizer guessed selectivity on predicates
            if (ScopedDescendants(physicalOpEl, Ns + "GuessedSelectivity").Any())
                node.GuessedSelectivity = true;

            // Residual predicate
            var predEl = physicalOpEl.Elements(Ns + "Predicate").FirstOrDefault();
            if (predEl != null)
            {
                var scalarOp = predEl.Descendants(Ns + "ScalarOperator").FirstOrDefault();
                node.Predicate = scalarOp?.Attribute("ScalarString")?.Value;
            }

            // Partitioning type (for parallelism operators)
            node.PartitioningType = physicalOpEl.Attribute("PartitioningType")?.Value;

            // Build/Probe residuals (Hash Match)
            var buildResEl = physicalOpEl.Element(Ns + "BuildResidual");
            if (buildResEl != null)
            {
                var so = buildResEl.Descendants(Ns + "ScalarOperator").FirstOrDefault();
                node.BuildResidual = so?.Attribute("ScalarString")?.Value;
            }
            var probeResEl = physicalOpEl.Element(Ns + "ProbeResidual");
            if (probeResEl != null)
            {
                var so = probeResEl.Descendants(Ns + "ScalarOperator").FirstOrDefault();
                node.ProbeResidual = so?.Attribute("ScalarString")?.Value;
            }

            // Wave 2.1/2.2: Merge Residual + PassThru (Merge Join + Nested Loops)
            var residualEl = physicalOpEl.Element(Ns + "Residual");
            if (residualEl != null)
            {
                var so = residualEl.Descendants(Ns + "ScalarOperator").FirstOrDefault();
                node.MergeResidual = so?.Attribute("ScalarString")?.Value;
            }
            var passThruEl = physicalOpEl.Element(Ns + "PassThru");
            if (passThruEl != null)
            {
                var so = passThruEl.Descendants(Ns + "ScalarOperator").FirstOrDefault();
                node.PassThru = so?.Attribute("ScalarString")?.Value;
            }

            // OrderBy columns (Sort operator)
            var orderByEl = physicalOpEl.Element(Ns + "OrderBy");
            if (orderByEl != null)
            {
                var obParts = orderByEl.Elements(Ns + "OrderByColumn")
                    .Select(obc =>
                    {
                        var ascending = obc.Attribute("Ascending")?.Value != "false";
                        var colRef = obc.Element(Ns + "ColumnReference");
                        var name = colRef != null ? FormatColumnRef(colRef) : "";
                        return string.IsNullOrEmpty(name) ? "" : $"{name} {(ascending ? "ASC" : "DESC")}";
                    })
                    .Where(s => !string.IsNullOrEmpty(s));
                var obStr = string.Join(", ", obParts);
                if (!string.IsNullOrEmpty(obStr))
                    node.OrderBy = obStr;
            }

            // OuterReferences (Nested Loops)
            var outerRefsEl = physicalOpEl.Element(Ns + "OuterReferences");
            if (outerRefsEl != null)
            {
                var refs = outerRefsEl.Elements(Ns + "ColumnReference")
                    .Select(c => FormatColumnRef(c))
                    .Where(s => !string.IsNullOrEmpty(s));
                var refsStr = string.Join(", ", refs);
                if (!string.IsNullOrEmpty(refsStr))
                    node.OuterReferences = refsStr;
            }

            // Inner/Outer side join columns (Merge Join)
            node.InnerSideJoinColumns = ParseColumnList(physicalOpEl, "InnerSideJoinColumns");
            node.OuterSideJoinColumns = ParseColumnList(physicalOpEl, "OuterSideJoinColumns");

            // GroupBy columns (Hash/Stream Aggregate)
            node.GroupBy = ParseColumnList(physicalOpEl, "GroupBy");

            // Partition columns (Parallelism)
            node.PartitionColumns = ParseColumnList(physicalOpEl, "PartitionColumns");

            // Wave 2.6: Parallelism HashKeys
            node.HashKeys = ParseColumnList(physicalOpEl, "HashKeys");

            // Segment column
            var segColEl = physicalOpEl.Element(Ns + "SegmentColumn")?.Element(Ns + "ColumnReference");
            if (segColEl != null)
                node.SegmentColumn = FormatColumnRef(segColEl);

            // Defined values (Compute Scalar)
            var definedValsEl = physicalOpEl.Element(Ns + "DefinedValues");
            if (definedValsEl != null)
            {
                var dvParts = new List<string>();
                foreach (var dvEl in definedValsEl.Elements(Ns + "DefinedValue"))
                {
                    var colRef = dvEl.Element(Ns + "ColumnReference");
                    var scalarOp = dvEl.Element(Ns + "ScalarOperator");
                    var colName = colRef != null ? FormatColumnRef(colRef) : "";
                    var expr = scalarOp?.Attribute("ScalarString")?.Value ?? "";
                    if (!string.IsNullOrEmpty(colName) && !string.IsNullOrEmpty(expr))
                        dvParts.Add($"{colName} = {expr}");
                    else if (!string.IsNullOrEmpty(expr))
                        dvParts.Add(expr);
                    else if (!string.IsNullOrEmpty(colName))
                        dvParts.Add(colName);
                }
                if (dvParts.Count > 0)
                    node.DefinedValues = string.Join("; ", dvParts);
            }

            // IndexScan / TableScan properties
            node.ScanDirection = physicalOpEl.Attribute("ScanDirection")?.Value;
            node.ForcedIndex = physicalOpEl.Attribute("ForcedIndex")?.Value is "true" or "1";
            node.ForceScan = physicalOpEl.Attribute("ForceScan")?.Value is "true" or "1";
            node.ForceSeek = physicalOpEl.Attribute("ForceSeek")?.Value is "true" or "1";
            node.NoExpandHint = physicalOpEl.Attribute("NoExpandHint")?.Value is "true" or "1";
            node.Lookup = physicalOpEl.Attribute("Lookup")?.Value is "true" or "1";
            node.DynamicSeek = physicalOpEl.Attribute("DynamicSeek")?.Value is "true" or "1";

            // Override PhysicalOp, LogicalOp, and icon when Lookup=true.
            // SQL Server's XML emits PhysicalOp="Clustered Index Seek" with <IndexScan Lookup="1">
            // rather than "Key Lookup (Clustered)" — correct the label here so all display
            // paths (node card, tooltip, properties panel) show the right operator name.
            if (node.Lookup)
            {
                var isHeap = node.IndexKind?.Equals("Heap", StringComparison.OrdinalIgnoreCase) == true
                             || node.PhysicalOp.StartsWith("RID Lookup", StringComparison.OrdinalIgnoreCase);
                node.PhysicalOp = isHeap ? "RID Lookup (Heap)" : "Key Lookup (Clustered)";
                node.LogicalOp  = isHeap ? "RID Lookup" : "Key Lookup";
                node.IconName   = isHeap ? "rid_lookup" : "bookmark_lookup";
            }

            // Table cardinality and rows to be read (on <RelOp> per XSD). #7898: EstimatedRowsRead stays 0 when
            // the plan does not carry it; EstimateRowsWithoutRowGoal is a different quantity (the output
            // estimate before the row goal), and the viewer shows each only when the plan has it.
            node.TableCardinality = ParseDouble(relOpEl.Attribute("TableCardinality")?.Value);
            node.HasTableCardinality = relOpEl.Attribute("TableCardinality") != null;
            node.EstimatedRowsRead = ParseDouble(relOpEl.Attribute("EstimatedRowsRead")?.Value);
            node.EstimateRowsWithoutRowGoal = ParseDouble(relOpEl.Attribute("EstimateRowsWithoutRowGoal")?.Value);

            // TOP operator properties
            var topExprEl = physicalOpEl.Element(Ns + "TopExpression")?.Descendants(Ns + "ScalarOperator").FirstOrDefault();
            if (topExprEl != null)
                node.TopExpression = topExprEl.Attribute("ScalarString")?.Value;
            node.IsPercent = physicalOpEl.Attribute("IsPercent")?.Value is "true" or "1";
            node.WithTies = physicalOpEl.Attribute("WithTies")?.Value is "true" or "1";

            // Wave 2.7: Top OffsetExpression, RowCount, Rows
            var offsetEl = physicalOpEl.Element(Ns + "OffsetExpression")?.Descendants(Ns + "ScalarOperator").FirstOrDefault();
            if (offsetEl != null)
                node.OffsetExpression = offsetEl.Attribute("ScalarString")?.Value;
            node.RowCount = physicalOpEl.Attribute("RowCount")?.Value is "true" or "1";
            node.TopRows = (int)ParseDouble(physicalOpEl.Attribute("Rows")?.Value);

            // Sort properties
            node.SortDistinct = physicalOpEl.Attribute("Distinct")?.Value is "true" or "1";

            // Filter properties
            node.StartupExpression = physicalOpEl.Attribute("StartupExpression")?.Value is "true" or "1";

            // Nested Loops properties
            node.NLOptimized = physicalOpEl.Attribute("Optimized")?.Value is "true" or "1";
            node.WithOrderedPrefetch = physicalOpEl.Attribute("WithOrderedPrefetch")?.Value is "true" or "1";
            node.WithUnorderedPrefetch = physicalOpEl.Attribute("WithUnorderedPrefetch")?.Value is "true" or "1";

            // Hash Match properties
            node.ManyToMany = physicalOpEl.Attribute("ManyToMany")?.Value is "true" or "1";
            node.BitmapCreator = physicalOpEl.Attribute("BitmapCreator")?.Value is "true" or "1";

            // Parallelism properties
            node.Remoting = physicalOpEl.Attribute("Remoting")?.Value is "true" or "1";
            node.LocalParallelism = physicalOpEl.Attribute("LocalParallelism")?.Value is "true" or "1";

            // Wave 3.8: Spool Stack + PrimaryNodeId
            node.SpoolStack = physicalOpEl.Attribute("Stack")?.Value is "true" or "1";
            node.PrimaryNodeId = (int)ParseDouble(physicalOpEl.Attribute("PrimaryNodeId")?.Value);

            // Eager Index Spool — suggest CREATE INDEX from SeekPredicateNew + OutputList
            if (node.LogicalOp == "Eager Spool")
            {
                var spoolSeek = physicalOpEl.Element(Ns + "SeekPredicateNew")
                             ?? physicalOpEl.Element(Ns + "SeekPredicate");
                if (spoolSeek != null)
                {
                    var rangeCols = spoolSeek.Descendants(Ns + "RangeColumns")
                        .SelectMany(rc => rc.Elements(Ns + "ColumnReference"));

                    var keyColumns = new List<string>();
                    string? tblSchema = null;
                    string? tblName = null;

                    foreach (var col in rangeCols)
                    {
                        var colName = col.Attribute("Column")?.Value;
                        if (!string.IsNullOrEmpty(colName))
                            keyColumns.Add(colName);
                        tblSchema ??= col.Attribute("Schema")?.Value?.Replace("[", "").Replace("]", "");
                        tblName ??= col.Attribute("Table")?.Value?.Replace("[", "").Replace("]", "");
                    }

                    if (keyColumns.Count > 0 && !string.IsNullOrEmpty(tblName))
                    {
                        var includeCols = relOpEl.Element(Ns + "OutputList")?.Elements(Ns + "ColumnReference")
                            .Select(c => c.Attribute("Column")?.Value)
                            .Where(c => !string.IsNullOrEmpty(c) && !keyColumns.Contains(c))
                            .ToList() ?? new List<string?>();

                        var prefix = !string.IsNullOrEmpty(tblSchema) ? $"{tblSchema}.{tblName}" : tblName;
                        var keyStr = string.Join(", ", keyColumns);
                        var sql = $"CREATE INDEX [{string.Join("_", keyColumns)}] ON {prefix} ({keyStr})";
                        if (includeCols.Count > 0)
                            sql += $" INCLUDE ({string.Join(", ", includeCols)})";
                        sql += ";";
                        node.SuggestedIndex = sql;
                    }
                }
            }

            // Wave 3.9: Update DMLRequestSort + ActionColumn
            node.DMLRequestSort = physicalOpEl.Attribute("DMLRequestSort")?.Value is "true" or "1";
            var actionColEl = physicalOpEl.Element(Ns + "ActionColumn")?.Element(Ns + "ColumnReference");
            if (actionColEl != null)
                node.ActionColumn = FormatColumnRef(actionColEl);

            // Nonclustered indexes maintained by modification operators (Update/SimpleUpdate/CreateIndex)
            var opName = physicalOpEl.Name.LocalName;
            if (opName is "Update" or "SimpleUpdate" or "CreateIndex")
            {
                var ncObjects = ScopedDescendants(physicalOpEl, Ns + "Object")
                    .Where(o => string.Equals(o.Attribute("IndexKind")?.Value, "NonClustered", StringComparison.OrdinalIgnoreCase))
                    .ToList();
                node.NonClusteredIndexCount = ncObjects.Count;
                foreach (var ncObj in ncObjects)
                {
                    var ixName = ncObj.Attribute("Index")?.Value?.Replace("[", "").Replace("]", "");
                    if (!string.IsNullOrEmpty(ixName))
                        node.NonClusteredIndexNames.Add(ixName);
                }
            }

            // SET predicate (UPDATE operator)
            var setPredicateEl = physicalOpEl.Element(Ns + "SetPredicate");
            if (setPredicateEl != null)
            {
                var so = setPredicateEl.Descendants(Ns + "ScalarOperator").FirstOrDefault();
                node.SetPredicate = so?.Attribute("ScalarString")?.Value;
            }

            // ActualJoinType from runtime info on adaptive joins
            node.ActualJoinType = physicalOpEl.Attribute("ActualJoinType")?.Value;

            // XSD gap: ForceSeekColumnCount (IndexScan)
            node.ForceSeekColumnCount = (int)ParseDouble(physicalOpEl.Attribute("ForceSeekColumnCount")?.Value);

            // XSD gap: PartitionId (IndexScan, TableScan, Sort, NestedLoops, AdaptiveJoin)
            var partitionIdEl = physicalOpEl.Element(Ns + "PartitionId");
            if (partitionIdEl != null)
            {
                var pidCols = partitionIdEl.Elements(Ns + "ColumnReference")
                    .Select(c => FormatColumnRef(c))
                    .Where(s => !string.IsNullOrEmpty(s));
                var pidStr = string.Join(", ", pidCols);
                if (!string.IsNullOrEmpty(pidStr))
                    node.PartitionId = pidStr;
            }

            // XSD gap: StarJoinInfo (Hash, Merge, NL, AdaptiveJoin)
            var starJoinEl = physicalOpEl.Element(Ns + "StarJoinInfo");
            if (starJoinEl != null)
            {
                node.IsStarJoin = starJoinEl.Attribute("Root")?.Value is "true" or "1";
                node.StarJoinOperationType = starJoinEl.Attribute("OperationType")?.Value;
            }

            // XSD gap: ProbeColumn (NL, Parallelism, Update)
            var probeColEl = physicalOpEl.Element(Ns + "ProbeColumn")?.Element(Ns + "ColumnReference");
            if (probeColEl != null)
                node.ProbeColumn = FormatColumnRef(probeColEl);

            // XSD gap: InRow (Parallelism)
            node.InRow = physicalOpEl.Attribute("InRow")?.Value is "true" or "1";

            // XSD gap: ComputeSequence (ComputeScalar)
            node.ComputeSequence = physicalOpEl.Attribute("ComputeSequence")?.Value is "true" or "1";

            // XSD gap: RollupInfo (StreamAggregate)
            var rollupEl = physicalOpEl.Element(Ns + "RollupInfo");
            if (rollupEl != null)
            {
                node.RollupHighestLevel = (int)ParseDouble(rollupEl.Attribute("HighestLevel")?.Value);
                foreach (var rlEl in rollupEl.Elements(Ns + "RollupLevel"))
                    node.RollupLevels.Add((int)ParseDouble(rlEl.Attribute("Level")?.Value));
            }

            // XSD gap: TVF ParameterList
            var tvfParamListEl = physicalOpEl.Element(Ns + "ParameterList");
            if (tvfParamListEl != null)
            {
                var tvfCols = tvfParamListEl.Elements(Ns + "ColumnReference")
                    .Select(c => FormatColumnRef(c))
                    .Where(s => !string.IsNullOrEmpty(s));
                var tvfStr = string.Join(", ", tvfCols);
                if (!string.IsNullOrEmpty(tvfStr))
                    node.TvfParameters = tvfStr;
                // Also check for ScalarOperator children (TVF can have scalar params)
                if (string.IsNullOrEmpty(node.TvfParameters))
                {
                    var tvfScalars = tvfParamListEl.Elements(Ns + "ScalarOperator")
                        .Select(s => s.Attribute("ScalarString")?.Value)
                        .Where(s => !string.IsNullOrEmpty(s));
                    var tvfScalarStr = string.Join(", ", tvfScalars);
                    if (!string.IsNullOrEmpty(tvfScalarStr))
                        node.TvfParameters = tvfScalarStr;
                }
            }

            // XSD gap: OriginalActionColumn (Update)
            var origActionColEl = physicalOpEl.Element(Ns + "OriginalActionColumn")?.Element(Ns + "ColumnReference");
            if (origActionColEl != null)
                node.OriginalActionColumn = FormatColumnRef(origActionColEl);

            // XSD gap: Scalar UDF structured detection
            foreach (var udfEl in ScopedDescendants(physicalOpEl, Ns + "UserDefinedFunction"))
            {
                var udfRef = new ScalarUdfReference
                {
                    FunctionName = udfEl.Attribute("FunctionName")?.Value?.Replace("[", "").Replace("]", "") ?? "",
                    IsClrFunction = udfEl.Attribute("IsClrFunction")?.Value is "true" or "1"
                };
                var clrEl = udfEl.Element(Ns + "CLRFunction");
                if (clrEl != null)
                {
                    udfRef.ClrAssembly = clrEl.Attribute("Assembly")?.Value;
                    udfRef.ClrClass = clrEl.Attribute("Class")?.Value;
                    udfRef.ClrMethod = clrEl.Attribute("Method")?.Value;
                }
                if (!string.IsNullOrEmpty(udfRef.FunctionName))
                    node.ScalarUdfs.Add(udfRef);
            }

            // XSD gap: TieColumns (Top operator)
            node.TieColumns = ParseColumnList(physicalOpEl, "TieColumns");

            // XSD gap: UDXName (Extension operator)
            node.UdxName = physicalOpEl.Attribute("UDXName")?.Value;

            // XSD gap: Operator-level IndexedViewInfo
            var opIvInfoEl = physicalOpEl.Element(Ns + "IndexedViewInfo");
            if (opIvInfoEl != null)
            {
                foreach (var ivObjEl in opIvInfoEl.Elements(Ns + "Object"))
                {
                    var ivDb = ivObjEl.Attribute("Database")?.Value?.Replace("[", "").Replace("]", "");
                    var ivSchema = ivObjEl.Attribute("Schema")?.Value?.Replace("[", "").Replace("]", "");
                    var ivTable = ivObjEl.Attribute("Table")?.Value?.Replace("[", "").Replace("]", "");
                    var ivIndex = ivObjEl.Attribute("Index")?.Value?.Replace("[", "").Replace("]", "");
                    var ivParts = new List<string>();
                    if (!string.IsNullOrEmpty(ivDb)) ivParts.Add(ivDb);
                    if (!string.IsNullOrEmpty(ivSchema)) ivParts.Add(ivSchema);
                    if (!string.IsNullOrEmpty(ivTable)) ivParts.Add(ivTable);
                    if (!string.IsNullOrEmpty(ivIndex)) ivParts.Add(ivIndex);
                    var ivName = string.Join(".", ivParts);
                    if (!string.IsNullOrEmpty(ivName))
                        node.OperatorIndexedViews.Add(ivName);
                }
            }

            // XSD gap: NamedParameterList (IndexScan)
            var namedParamListEl = physicalOpEl.Element(Ns + "NamedParameterList");
            if (namedParamListEl != null)
            {
                foreach (var npEl in namedParamListEl.Elements(Ns + "NamedParameter"))
                {
                    var np = new NamedParameterInfo
                    {
                        Name = npEl.Attribute("Name")?.Value ?? ""
                    };
                    var npScalar = npEl.Element(Ns + "ScalarOperator");
                    if (npScalar != null)
                        np.ScalarString = npScalar.Attribute("ScalarString")?.Value;
                    if (!string.IsNullOrEmpty(np.Name))
                        node.NamedParameters.Add(np);
                }
            }

            // XSD gap: Remote operator metadata
            node.RemoteDestination = physicalOpEl.Attribute("RemoteDestination")?.Value;
            node.RemoteSource = physicalOpEl.Attribute("RemoteSource")?.Value;
            node.RemoteObject = physicalOpEl.Attribute("RemoteObject")?.Value;
            node.RemoteQuery = physicalOpEl.Attribute("RemoteQuery")?.Value;

            // ForeignKeyReferenceCheck attributes
            node.ForeignKeyReferencesCount = (int)ParseDouble(physicalOpEl.Attribute("ForeignKeyReferencesCount")?.Value);
            node.NoMatchingIndexCount = (int)ParseDouble(physicalOpEl.Attribute("NoMatchingIndexCount")?.Value);
            node.PartialMatchingIndexCount = (int)ParseDouble(physicalOpEl.Attribute("PartialMatchingIndexCount")?.Value);

            // ConstantScan Values — parse Values/Row/ScalarOperator children
            var valuesEl = physicalOpEl.Element(Ns + "Values");
            if (valuesEl != null)
            {
                var rowParts = new List<string>();
                foreach (var rowEl in valuesEl.Elements(Ns + "Row"))
                {
                    var scalars = rowEl.Elements(Ns + "ScalarOperator")
                        .Select(s => s.Attribute("ScalarString")?.Value ?? "")
                        .Where(s => !string.IsNullOrEmpty(s));
                    var rowStr = string.Join(", ", scalars);
                    if (!string.IsNullOrEmpty(rowStr))
                        rowParts.Add($"({rowStr})");
                }
                if (rowParts.Count > 0)
                    node.ConstantScanValues = string.Join(", ", rowParts);
            }

            // UDX UsedUDXColumns — column references for CLR aggregate operators
            var udxColsEl = physicalOpEl.Element(Ns + "UsedUDXColumns");
            if (udxColsEl != null)
            {
                var udxCols = udxColsEl.Elements(Ns + "ColumnReference")
                    .Select(c => FormatColumnRef(c))
                    .Where(s => !string.IsNullOrEmpty(s));
                var udxColStr = string.Join(", ", udxCols);
                if (!string.IsNullOrEmpty(udxColStr))
                    node.UdxUsedColumns = udxColStr;
            }
        }

        // Output columns
        var outputList = relOpEl.Element(Ns + "OutputList");
        if (outputList != null)
        {
            var cols = outputList.Elements(Ns + "ColumnReference")
                .Select(c =>
                {
                    var col = c.Attribute("Column")?.Value ?? "";
                    var tbl = c.Attribute("Table")?.Value ?? "";
                    return string.IsNullOrEmpty(tbl) ? col : $"{tbl}.{col}";
                })
                .Where(s => !string.IsNullOrEmpty(s));
            var colList = string.Join(", ", cols);
            if (!string.IsNullOrEmpty(colList))
                node.OutputColumns = colList.Replace("[", "").Replace("]", "");
        }

        // Warnings
        node.Warnings = ParseWarnings(relOpEl);

        // SpillOccurred detail flag (node-level boolean)
        var warningsCheckEl = relOpEl.Element(Ns + "Warnings");
        if (warningsCheckEl?.Element(Ns + "SpillOccurred") != null)
            node.SpillOccurredDetail = true;

        // Wave 3.2: MemoryFractions (on RelOp)
        var memFracEl = relOpEl.Element(Ns + "MemoryFractions");
        if (memFracEl != null)
        {
            node.MemoryFractionInput = ParseDouble(memFracEl.Attribute("Input")?.Value);
            node.MemoryFractionOutput = ParseDouble(memFracEl.Attribute("Output")?.Value);
        }

        // Wave 3.3: RunTimePartitionSummary (on RelOp)
        var rtPartEl = relOpEl.Element(Ns + "RunTimePartitionSummary");
        if (rtPartEl != null)
        {
            var partAccEl = rtPartEl.Element(Ns + "PartitionsAccessed");
            if (partAccEl != null)
            {
                node.PartitionsAccessed = (int)ParseDouble(partAccEl.Attribute("PartitionCount")?.Value);
                var ranges = partAccEl.Elements(Ns + "PartitionRange")
                    .Select(r => $"{r.Attribute("Start")?.Value}-{r.Attribute("End")?.Value}");
                node.PartitionRanges = string.Join(", ", ranges);
                if (string.IsNullOrEmpty(node.PartitionRanges))
                    node.PartitionRanges = null;
            }
        }

        // Wave 2.4: Per-operator memory grants (MemoryGrant on RelOp)
        var memGrantEl = relOpEl.Element(Ns + "MemoryGrant");
        if (memGrantEl != null)
        {
            node.MemoryGrantKB = ParseLong(memGrantEl.Attribute("GrantedMemory")?.Value);
            node.DesiredMemoryKB = ParseLong(memGrantEl.Attribute("DesiredMemory")?.Value);
            node.MaxUsedMemoryKB = ParseLong(memGrantEl.Attribute("MaxUsedMemory")?.Value);
        }

        // Runtime information (actual plan)
        var runtimeEl = relOpEl.Element(Ns + "RunTimeInformation");
        if (runtimeEl != null)
        {
            node.HasActualStats = true;
            long totalRows = 0, totalExecutions = 0, totalRowsRead = 0;
            long totalRebinds = 0, totalRewinds = 0;
            long maxElapsed = 0, totalCpu = 0;
            long totalLogicalReads = 0, totalPhysicalReads = 0;
            long totalScans = 0, totalReadAheads = 0;
            long totalLobLogicalReads = 0, totalLobPhysicalReads = 0, totalLobReadAheads = 0;
            long totalSegmentReads = 0, totalSegmentSkips = 0;
            long totalUdfCpu = 0, maxUdfElapsed = 0;
            long maxInputMemoryGrant = 0, maxOutputMemoryGrant = 0, maxUsedMemoryGrant = 0;
            string? actualExecMode = null;
            bool hasRowsRead = false;

            foreach (var thread in runtimeEl.Elements(Ns + "RunTimeCountersPerThread"))
            {
                totalRows += ParseLong(thread.Attribute("ActualRows")?.Value);
                totalExecutions += ParseLong(thread.Attribute("ActualExecutions")?.Value);
                totalRowsRead += ParseLong(thread.Attribute("ActualRowsRead")?.Value);
                hasRowsRead |= thread.Attribute("ActualRowsRead") != null;
                totalRebinds += ParseLong(thread.Attribute("ActualRebinds")?.Value);
                totalRewinds += ParseLong(thread.Attribute("ActualRewinds")?.Value);
                totalCpu += ParseLong(thread.Attribute("ActualCPUms")?.Value);
                totalLogicalReads += ParseLong(thread.Attribute("ActualLogicalReads")?.Value);
                totalPhysicalReads += ParseLong(thread.Attribute("ActualPhysicalReads")?.Value);
                totalScans += ParseLong(thread.Attribute("ActualScans")?.Value);
                totalReadAheads += ParseLong(thread.Attribute("ActualReadAheads")?.Value);
                totalLobLogicalReads += ParseLong(thread.Attribute("ActualLobLogicalReads")?.Value);
                totalLobPhysicalReads += ParseLong(thread.Attribute("ActualLobPhysicalReads")?.Value);
                totalLobReadAheads += ParseLong(thread.Attribute("ActualLobReadAheads")?.Value);

                // Wave 3.10: Columnstore segment reads/skips
                totalSegmentReads += ParseLong(thread.Attribute("ActualSegmentReads")?.Value);
                totalSegmentSkips += ParseLong(thread.Attribute("ActualSegmentSkips")?.Value);

                // Wave 3.11: UDF timing
                totalUdfCpu += ParseLong(thread.Attribute("UdfCpuTime")?.Value);
                var udfElapsed = ParseLong(thread.Attribute("UdfElapsedTime")?.Value);
                if (udfElapsed > maxUdfElapsed) maxUdfElapsed = udfElapsed;

                // Per-operator memory grant (same value on all threads, take max)
                var inputMem = ParseLong(thread.Attribute("InputMemoryGrant")?.Value);
                var outputMem = ParseLong(thread.Attribute("OutputMemoryGrant")?.Value);
                var usedMem = ParseLong(thread.Attribute("UsedMemoryGrant")?.Value);
                if (inputMem > maxInputMemoryGrant) maxInputMemoryGrant = inputMem;
                if (outputMem > maxOutputMemoryGrant) maxOutputMemoryGrant = outputMem;
                if (usedMem > maxUsedMemoryGrant) maxUsedMemoryGrant = usedMem;

                actualExecMode ??= thread.Attribute("ActualExecutionMode")?.Value;

                var elapsed = ParseLong(thread.Attribute("ActualElapsedms")?.Value);
                if (elapsed > maxElapsed) maxElapsed = elapsed;
            }

            node.ActualRows = totalRows;
            node.ActualExecutions = totalExecutions;
            node.ActualRowsRead = totalRowsRead;
            node.HasActualRowsRead = hasRowsRead;
            node.ActualRebinds = totalRebinds;
            node.ActualRewinds = totalRewinds;
            node.ActualElapsedMs = maxElapsed;
            node.ActualCPUMs = totalCpu;
            node.ActualLogicalReads = totalLogicalReads;
            node.ActualPhysicalReads = totalPhysicalReads;
            node.ActualScans = totalScans;
            node.ActualReadAheads = totalReadAheads;
            node.ActualLobLogicalReads = totalLobLogicalReads;
            node.ActualLobPhysicalReads = totalLobPhysicalReads;
            node.ActualLobReadAheads = totalLobReadAheads;
            node.ActualExecutionMode = actualExecMode;
            node.ActualSegmentReads = totalSegmentReads;
            node.ActualSegmentSkips = totalSegmentSkips;
            node.UdfCpuTimeMs = totalUdfCpu;
            node.UdfElapsedTimeMs = maxUdfElapsed;
            node.InputMemoryGrantKB = maxInputMemoryGrant;
            node.OutputMemoryGrantKB = maxOutputMemoryGrant;
            node.UsedMemoryGrantKB = maxUsedMemoryGrant;

            // Store per-thread data for parallel skew analysis
            foreach (var thread in runtimeEl.Elements(Ns + "RunTimeCountersPerThread"))
            {
                node.PerThreadStats.Add(new PerThreadRuntimeInfo
                {
                    ThreadId = (int)ParseDouble(thread.Attribute("Thread")?.Value),
                    ActualRows = ParseLong(thread.Attribute("ActualRows")?.Value),
                    ActualExecutions = ParseLong(thread.Attribute("ActualExecutions")?.Value),
                    ActualElapsedMs = ParseLong(thread.Attribute("ActualElapsedms")?.Value),
                    ActualCPUMs = ParseLong(thread.Attribute("ActualCPUms")?.Value),
                    ActualRowsRead = ParseLong(thread.Attribute("ActualRowsRead")?.Value),
                    ActualLogicalReads = ParseLong(thread.Attribute("ActualLogicalReads")?.Value),
                    ActualPhysicalReads = ParseLong(thread.Attribute("ActualPhysicalReads")?.Value),
                    ActualScans = ParseLong(thread.Attribute("ActualScans")?.Value),
                    ActualReadAheads = ParseLong(thread.Attribute("ActualReadAheads")?.Value),
                    FirstActiveTime = ParseLong(thread.Attribute("FirstActiveTime")?.Value),
                    LastActiveTime = ParseLong(thread.Attribute("LastActiveTime")?.Value),
                    OpenTime = ParseLong(thread.Attribute("OpenTime")?.Value),
                    FirstRowTime = ParseLong(thread.Attribute("FirstRowTime")?.Value),
                    LastRowTime = ParseLong(thread.Attribute("LastRowTime")?.Value),
                    CloseTime = ParseLong(thread.Attribute("CloseTime")?.Value),
                    InputMemoryGrant = ParseLong(thread.Attribute("InputMemoryGrant")?.Value),
                    OutputMemoryGrant = ParseLong(thread.Attribute("OutputMemoryGrant")?.Value),
                    UsedMemoryGrant = ParseLong(thread.Attribute("UsedMemoryGrant")?.Value),
                    Batches = ParseLong(thread.Attribute("Batches")?.Value),
                    ActualEndOfScans = ParseLong(thread.Attribute("ActualEndOfScans")?.Value),
                    ActualLocallyAggregatedRows = ParseLong(thread.Attribute("ActualLocallyAggregatedRows")?.Value),
                    IsInterleavedExecuted = thread.Attribute("IsInterleavedExecuted")?.Value is "true" or "1",
                    RowRequalifications = ParseLong(thread.Attribute("RowRequalifications")?.Value)
                });
            }
        }

        // Map to icon — done here so columnstore scans (Clustered/Index Scan
        // with Storage="ColumnStore") and Parallelism subtypes (which depend on
        // LogicalOp) can be routed to their specific icons.
        node.IconName = IconNameMapper.GetIconName(node.PhysicalOp, node.StorageType, node.LogicalOp);

        // Recurse into child RelOps
        foreach (var childRelOp in FindChildRelOps(relOpEl))
        {
            var childNode = ParseRelOp(childRelOp, depth + 1, cancellationToken);
            childNode.Parent = node;
            node.Children.Add(childNode);
        }

        return node;
    }

    private static XElement? GetOperatorElement(XElement relOpEl)
    {
        foreach (var child in relOpEl.Elements())
        {
            var name = child.Name.LocalName;
            if (name != "OutputList" && name != "RunTimeInformation" && name != "Warnings"
                && name != "MemoryFractions" && name != "RunTimePartitionSummary"
                && name != "MemoryGrant" && name != "InternalInfo")
            {
                return child;
            }
        }
        return null;
    }

    private static IEnumerable<XElement> FindChildRelOps(XElement relOpEl)
    {
        var operatorEl = GetOperatorElement(relOpEl);
        if (operatorEl == null) yield break;

        foreach (var child in operatorEl.Elements(Ns + "RelOp"))
            yield return child;

        foreach (var child in operatorEl.Elements())
        {
            if (child.Name.LocalName == "RelOp") continue;
            foreach (var nestedRelOp in child.Elements(Ns + "RelOp"))
                yield return nestedRelOp;
        }
    }

    private static List<MissingIndex> ParseMissingIndexes(XElement queryPlanEl)
    {
        var result = new List<MissingIndex>();
        var missingIndexesEl = queryPlanEl.Element(Ns + "MissingIndexes");
        if (missingIndexesEl == null) return result;

        foreach (var groupEl in missingIndexesEl.Elements(Ns + "MissingIndexGroup"))
        {
            var impact = ParseDouble(groupEl.Attribute("Impact")?.Value);
            foreach (var indexEl in groupEl.Elements(Ns + "MissingIndex"))
            {
                var mi = new MissingIndex
                {
                    Database = indexEl.Attribute("Database")?.Value?.Replace("[", "").Replace("]", "") ?? "",
                    Schema = indexEl.Attribute("Schema")?.Value?.Replace("[", "").Replace("]", "") ?? "",
                    Table = CleanTempTableName(indexEl.Attribute("Table")?.Value?.Replace("[", "").Replace("]", "") ?? ""),
                    Impact = impact
                };

                foreach (var colGroup in indexEl.Elements(Ns + "ColumnGroup"))
                {
                    var usage = colGroup.Attribute("Usage")?.Value ?? "";
                    var cols = colGroup.Elements(Ns + "Column")
                        .Select(c => c.Attribute("Name")?.Value?.Replace("[", "").Replace("]", "") ?? "")
                        .Where(s => !string.IsNullOrEmpty(s))
                        .ToList();

                    switch (usage)
                    {
                        case "EQUALITY": mi.EqualityColumns = cols; break;
                        case "INEQUALITY": mi.InequalityColumns = cols; break;
                        case "INCLUDE": mi.IncludeColumns = cols; break;
                    }
                }

                var keyCols = mi.EqualityColumns.Concat(mi.InequalityColumns).ToList();
                if (keyCols.Count > 0)
                {
                    var quotedKeyCols = keyCols.Select(c => $"[{c}]");
                    var create = $"CREATE NONCLUSTERED INDEX [{mi.Table}_{string.Join("_", keyCols.Take(3))}]\nON [{mi.Schema}].[{mi.Table}] ({string.Join(", ", quotedKeyCols)})";
                    if (mi.IncludeColumns.Count > 0)
                    {
                        var quotedIncludes = mi.IncludeColumns.Select(c => $"[{c}]");
                        create += $"\nINCLUDE ({string.Join(", ", quotedIncludes)})";
                    }
                    create += ";";
                    mi.CreateStatement = create;
                }

                result.Add(mi);
            }
        }
        return result;
    }

    /// <summary>
    /// Parse warnings from a parent element that contains a &lt;Warnings&gt; child (e.g. RelOp).
    /// </summary>
    private static List<PlanWarning> ParseWarnings(XElement parentEl)
    {
        var warningsEl = parentEl.Element(Ns + "Warnings");
        if (warningsEl == null) return new List<PlanWarning>();
        return ParseWarningsFromElement(warningsEl);
    }

    /// <summary>
    /// Parse warnings directly from a &lt;Warnings&gt; element.
    /// </summary>
    private static List<PlanWarning> ParseWarningsFromElement(XElement warningsEl)
    {
        var result = new List<PlanWarning>();

        // No join predicate
        if (warningsEl.Attribute("NoJoinPredicate")?.Value is "true" or "1")
        {
            result.Add(new PlanWarning
            {
                WarningType = "No Join Predicate",
                Message = "This join triggered a no join predicate warning, which is worth checking on, but is often misleading. The optimizer may have removed a redundant predicate after simplification.",
                Severity = PlanWarningSeverity.Warning
            });
        }

        if (warningsEl.Attribute("SpatialGuess")?.Value is "true" or "1")
        {
            result.Add(new PlanWarning
            {
                WarningType = "Spatial Guess",
                Message = "Spatial index selectivity was guessed",
                Severity = PlanWarningSeverity.Info
            });
        }

        if (warningsEl.Attribute("UnmatchedIndexes")?.Value is "true" or "1")
        {
            var unmatchedMsg = "Indexes could not be matched due to parameterization";
            var unmatchedEl = warningsEl.Element(Ns + "UnmatchedIndexes");
            if (unmatchedEl != null)
            {
                var unmatchedDetails = new List<string>();
                foreach (var paramEl in unmatchedEl.Elements(Ns + "Parameterization"))
                {
                    var db = paramEl.Attribute("Database")?.Value?.Replace("[", "").Replace("]", "");
                    var schema = paramEl.Attribute("Schema")?.Value?.Replace("[", "").Replace("]", "");
                    var table = paramEl.Attribute("Table")?.Value?.Replace("[", "").Replace("]", "");
                    var index = paramEl.Attribute("Index")?.Value?.Replace("[", "").Replace("]", "");
                    var parts = new List<string>();
                    if (!string.IsNullOrEmpty(db)) parts.Add(db);
                    if (!string.IsNullOrEmpty(schema)) parts.Add(schema);
                    if (!string.IsNullOrEmpty(table)) parts.Add(table);
                    if (!string.IsNullOrEmpty(index)) parts.Add(index);
                    if (parts.Count > 0)
                        unmatchedDetails.Add(string.Join(".", parts));
                }
                if (unmatchedDetails.Count > 0)
                    unmatchedMsg += ": " + string.Join(", ", unmatchedDetails);
            }
            result.Add(new PlanWarning
            {
                WarningType = "Unmatched Indexes",
                Message = unmatchedMsg,
                Severity = PlanWarningSeverity.Warning
            });
        }

        if (warningsEl.Attribute("FullUpdateForOnlineIndexBuild")?.Value is "true" or "1")
        {
            result.Add(new PlanWarning
            {
                WarningType = "Full Update for Online Index Build",
                Message = "Full update required for online index build operation",
                Severity = PlanWarningSeverity.Info
            });
        }

        // Spill warnings — merge SpillToTempDb context (level, threads) into Sort/Hash detail warnings.
        // SpillToTempDb has the level and thread count; SortSpillDetails/HashSpillDetails have the memory/IO.
        // Combine them into a single warning per spill. Only emit standalone SpillToTempDb when no detail exists.
        var spillToTempDbEl = warningsEl.Element(Ns + "SpillToTempDb");
        var spillLevel = spillToTempDbEl?.Attribute("SpillLevel")?.Value ?? "?";
        var spillThreads = spillToTempDbEl?.Attribute("SpilledThreadCount")?.Value ?? "?";

        // Sort spill details (merged with SpillToTempDb context)
        foreach (var sortSpillEl in warningsEl.Elements(Ns + "SortSpillDetails"))
        {
            var granted = ParseLong(sortSpillEl.Attribute("GrantedMemoryKb")?.Value);
            var used = ParseLong(sortSpillEl.Attribute("UsedMemoryKb")?.Value);
            var writes = ParseLong(sortSpillEl.Attribute("WritesToTempDb")?.Value);
            var reads = ParseLong(sortSpillEl.Attribute("ReadsFromTempDb")?.Value);
            var prefix = spillToTempDbEl != null
                ? $"Sort spill level {spillLevel}, {spillThreads} {(spillThreads == "1" ? "thread" : "threads")}"
                : "Sort spill";
            result.Add(new PlanWarning
            {
                WarningType = "Sort Spill",
                Message = string.Create(CultureInfo.InvariantCulture, $"{prefix}. Granted: {granted:N0} KB, Used: {used:N0} KB, Writes: {writes:N0}, Reads: {reads:N0}"),
                Severity = PlanWarningSeverity.Warning,
                SpillDetails = new SpillDetail
                {
                    SpillType = "Sort",
                    GrantedMemoryKB = granted,
                    UsedMemoryKB = used,
                    WritesToTempDb = writes,
                    ReadsFromTempDb = reads
                }
            });
        }

        // Hash spill details (merged with SpillToTempDb context)
        foreach (var hashSpillEl in warningsEl.Elements(Ns + "HashSpillDetails"))
        {
            var granted = ParseLong(hashSpillEl.Attribute("GrantedMemoryKb")?.Value);
            var used = ParseLong(hashSpillEl.Attribute("UsedMemoryKb")?.Value);
            var writes = ParseLong(hashSpillEl.Attribute("WritesToTempDb")?.Value);
            var reads = ParseLong(hashSpillEl.Attribute("ReadsFromTempDb")?.Value);
            var prefix = spillToTempDbEl != null
                ? $"Hash spill level {spillLevel}, {spillThreads} {(spillThreads == "1" ? "thread" : "threads")}"
                : "Hash spill";
            result.Add(new PlanWarning
            {
                WarningType = "Hash Spill",
                Message = string.Create(CultureInfo.InvariantCulture, $"{prefix}. Granted: {granted:N0} KB, Used: {used:N0} KB, Writes: {writes:N0}, Reads: {reads:N0}"),
                Severity = PlanWarningSeverity.Warning,
                SpillDetails = new SpillDetail
                {
                    SpillType = "Hash",
                    GrantedMemoryKB = granted,
                    UsedMemoryKB = used,
                    WritesToTempDb = writes,
                    ReadsFromTempDb = reads
                }
            });
        }

        // Standalone SpillToTempDb — only when no Sort/Hash detail elements consumed the context
        if (spillToTempDbEl != null &&
            !warningsEl.Elements(Ns + "SortSpillDetails").Any() &&
            !warningsEl.Elements(Ns + "HashSpillDetails").Any())
        {
            var msg = $"Spill level {spillLevel}, {spillThreads} {(spillThreads == "1" ? "thread" : "threads")}";
            var grantedKB = ParseLong(spillToTempDbEl.Attribute("GrantedMemoryKB")?.Value);
            var usedKB = ParseLong(spillToTempDbEl.Attribute("UsedMemoryKB")?.Value);
            var writes = ParseLong(spillToTempDbEl.Attribute("WritesToTempDb")?.Value);
            var reads = ParseLong(spillToTempDbEl.Attribute("ReadsFromTempDb")?.Value);
            if (grantedKB > 0 || writes > 0)
            {
                msg += string.Create(CultureInfo.InvariantCulture, $". Granted: {grantedKB:N0} KB, Used: {usedKB:N0} KB");
                if (writes > 0) msg += string.Create(CultureInfo.InvariantCulture, $", Writes: {writes:N0}");
                if (reads > 0) msg += string.Create(CultureInfo.InvariantCulture, $", Reads: {reads:N0}");
            }
            result.Add(new PlanWarning
            {
                WarningType = "Spill to TempDb",
                Message = msg,
                Severity = PlanWarningSeverity.Warning
            });
        }

        // Exchange spill details
        foreach (var exchSpillEl in warningsEl.Elements(Ns + "ExchangeSpillDetails"))
        {
            var writes = ParseLong(exchSpillEl.Attribute("WritesToTempDb")?.Value);
            result.Add(new PlanWarning
            {
                WarningType = "Exchange Spill",
                Message = $"{CountText.Plural(writes, "write")} to TempDB. The parallel exchange operator ran out of memory buffers and spilled rows to disk. This typically means the memory grant was too small for the data volume flowing through this exchange.",
                Severity = PlanWarningSeverity.Warning,
                SpillDetails = new SpillDetail
                {
                    SpillType = "Exchange",
                    WritesToTempDb = writes
                }
            });
        }

        // SpillOccurred
        var spillOccurredEl = warningsEl.Element(Ns + "SpillOccurred");
        if (spillOccurredEl != null)
        {
            result.Add(new PlanWarning
            {
                WarningType = "Spill Occurred",
                Message = "Spill occurred during execution (from last query plan stats)",
                Severity = PlanWarningSeverity.Warning
            });
        }

        // Memory grant warning (from plan XML) — gate at 1 GB to avoid noise on small grants
        // All values are in KB, consistent with MemoryGrantInfo element
        var memWarnEl = warningsEl.Element(Ns + "MemoryGrantWarning");
        if (memWarnEl != null)
        {
            var kind = memWarnEl.Attribute("GrantWarningKind")?.Value ?? "Unknown";
            var requested = ParseLong(memWarnEl.Attribute("RequestedMemory")?.Value);
            var granted = ParseLong(memWarnEl.Attribute("GrantedMemory")?.Value);
            var maxUsed = ParseLong(memWarnEl.Attribute("MaxUsedMemory")?.Value);
            if (granted >= 1048576) // 1 GB in KB
            {
                var grantedMB = granted / 1024.0;
                var usedMB = maxUsed / 1024.0;
                result.Add(new PlanWarning
                {
                    WarningType = "Memory Grant",
                    Message = string.Create(CultureInfo.InvariantCulture, $"{kind}: Granted {grantedMB:N0} MB, Used {usedMB:N0} MB"),
                    Severity = PlanWarningSeverity.Warning
                });
            }
        }

        // Implicit conversions
        foreach (var convertEl in warningsEl.Elements(Ns + "PlanAffectingConvert"))
        {
            var issue = convertEl.Attribute("ConvertIssue")?.Value ?? "Unknown";
            var expr = convertEl.Attribute("Expression")?.Value ?? "";
            result.Add(new PlanWarning
            {
                WarningType = "Implicit Conversion",
                Message = $"{issue}: {expr}",
                Severity = issue.Contains("Cardinality") ? PlanWarningSeverity.Warning : PlanWarningSeverity.Critical
            });
        }

        // Columns with no statistics
        var noStatsEl = warningsEl.Element(Ns + "ColumnsWithNoStatistics");
        if (noStatsEl != null)
        {
            var cols = noStatsEl.Elements(Ns + "ColumnReference")
                .Select(c => c.Attribute("Column")?.Value ?? "")
                .Where(s => !string.IsNullOrEmpty(s));
            result.Add(new PlanWarning
            {
                WarningType = "Missing Statistics",
                Message = $"No statistics on: {string.Join(", ", cols)}",
                Severity = PlanWarningSeverity.Warning
            });
        }

        // Wave 2.3: Columns with stale statistics
        var staleStatsEl = warningsEl.Element(Ns + "ColumnsWithStaleStatistics");
        if (staleStatsEl != null)
        {
            var cols = staleStatsEl.Elements(Ns + "ColumnReference")
                .Select(c => c.Attribute("Column")?.Value ?? "")
                .Where(s => !string.IsNullOrEmpty(s));
            result.Add(new PlanWarning
            {
                WarningType = "Stale Statistics",
                Message = $"Stale statistics on: {string.Join(", ", cols)}",
                Severity = PlanWarningSeverity.Warning
            });
        }

        // Wait warnings
        foreach (var waitEl in warningsEl.Elements(Ns + "Wait"))
        {
            result.Add(new PlanWarning
            {
                WarningType = "Wait",
                Message = $"{waitEl.Attribute("WaitType")?.Value}: {waitEl.Attribute("WaitTime")?.Value}ms",
                Severity = PlanWarningSeverity.Info
            });
        }

        /* Stamped here rather than on each construction above, so that everything read out of the
           plan's own <Warnings> element is marked as the engine's, including whatever gets added to
           this method next. This is the only place parser warnings are built. */
        foreach (var warning in result)
            warning.Source = PlanWarningSource.SqlServer;

        return result;
    }

    private static void ComputeOperatorCosts(ParsedPlan plan)
    {
        /* #4514: statements inside a stored procedure or UDF body get operator costs too — the
           parser has always read them into UdfPlans/StoredProcPlan, but this used to walk
           batch.Statements alone, so a body statement's operators kept EstimatedOperatorCost 0
           and CostPercent 0 no matter their real weight in the plan. */
        foreach (var stmt in PlanStatements.EnumerateAll(plan))
        {
            if (stmt.RootNode == null) continue;
            var totalCost = stmt.StatementSubTreeCost > 0
                ? stmt.StatementSubTreeCost
                : stmt.RootNode.EstimatedTotalSubtreeCost;
            if (totalCost <= 0) totalCost = 1;
            MarkCappedCosts(stmt.RootNode, stmt.StatementSubTreeCost);
            ComputeNodeCosts(stmt.RootNode, totalCost);
        }
    }

    /// <summary>
    /// SQL Server never shows an operator's EstimatedTotalSubtreeCost above the statement's
    /// StatementSubTreeCost: it lowers a higher one to the statement cost. A node at the statement
    /// cost that costs MORE than its parent was lowered, so its real cost is unknown and larger.
    /// The parent test keeps the root out (the synthetic statement node has no parent, and the real
    /// root equals its parent), and a node that merely equals its parent is not flagged.
    /// Only StatementSubTreeCost counts: without it there is nothing to compare against.
    /// </summary>
    private static void MarkCappedCosts(PlanNode node, double statementCost)
    {
        var parent = node.Parent;
        node.CostCapped = statementCost > 0
            && parent != null
            && OperatorCostNote.CostsMatch(node.EstimatedTotalSubtreeCost, statementCost)
            && node.EstimatedTotalSubtreeCost > parent.EstimatedTotalSubtreeCost
            && !OperatorCostNote.CostsMatch(node.EstimatedTotalSubtreeCost, parent.EstimatedTotalSubtreeCost);

        foreach (var child in node.Children)
            MarkCappedCosts(child, statementCost);

        node.CappedChildNodeId = node.Children.FirstOrDefault(c => c.CostCapped)?.NodeId;
    }

    private static void ComputeNodeCosts(PlanNode node, double totalStatementCost)
    {
        var childrenSubtreeCost = node.Children.Sum(c => c.EstimatedTotalSubtreeCost);
        node.EstimatedOperatorCost = Math.Max(0, node.EstimatedTotalSubtreeCost - childrenSubtreeCost);
        node.CostPercent = (int)Math.Round((node.EstimatedOperatorCost / totalStatementCost) * 100);
        node.CostPercent = Math.Min(100, Math.Max(0, node.CostPercent));
        if (node.OperatorCostUnknown)
        {
            // A capped subtree cost is the statement cost, not the operator's, and its parent
            // subtracts it: neither number is a measurement. 0 keeps them out of IsExpensive,
            // rankings and highlights.
            node.EstimatedOperatorCost = 0;
            node.CostPercent = 0;
        }

        foreach (var child in node.Children)
            ComputeNodeCosts(child, totalStatementCost);
    }

    // Iterative equivalent of a depth-first walk: for each child of `element`, in document
    // order, an element named RelOp is skipped along with its whole subtree; a matching element
    // is yielded; then its own children are walked (pre-order) before the next sibling. An
    // explicit stack replaces recursion here, because this walk has no depth guard of its own —
    // MaxParseDepth bounds ParseRelOp/ParseStatementAndChildren, not this helper — so a plan with
    // a very deep run of non-RelOp elements inside one operator could otherwise overflow the
    // stack before any depth check ever saw it.
    private static IEnumerable<XElement> ScopedDescendants(XElement element, XName name)
    {
        var stack = new Stack<XElement>();
        foreach (var child in element.Elements().Reverse())
            stack.Push(child);

        while (stack.Count > 0)
        {
            var current = stack.Pop();
            if (current.Name == Ns + "RelOp") continue;
            if (current.Name == name) yield return current;
            foreach (var child in current.Elements().Reverse())
                stack.Push(child);
        }
    }

    private static string? ParseColumnList(XElement parent, string elementName)
    {
        var el = parent.Element(Ns + elementName);
        if (el == null) return null;
        var cols = el.Elements(Ns + "ColumnReference")
            .Select(c => FormatColumnRef(c))
            .Where(s => !string.IsNullOrEmpty(s));
        var result = string.Join(", ", cols);
        return string.IsNullOrEmpty(result) ? null : result;
    }

    private static string FormatColumnRef(XElement colRef)
    {
        var col = colRef.Attribute("Column")?.Value ?? "";
        var tbl = colRef.Attribute("Table")?.Value ?? "";
        var result = string.IsNullOrEmpty(tbl) ? col : $"{tbl}.{col}";
        return result.Replace("[", "").Replace("]", "");
    }

    /// <summary>
    /// Strips the internal padding and hex session suffix from temp table names.
    /// SQL Server internally pads #temp names with underscores to 116 chars, then appends a hex suffix.
    /// e.g. "#comment_sil_vous_plait_______________________________0000000000A86" → "#comment_sil_vous_plait"
    /// </summary>
    internal static string CleanTempTableName(string name)
    {
        if (name.Length == 0 || name[0] != '#') return name;

        // Find the end of the real name: trim trailing hex suffix, then trailing underscores
        // The hex suffix is 8-16 hex chars at the end; the padding is consecutive underscores before it
        var i = name.Length - 1;

        // Skip trailing hex digits (0-9, A-F, a-f)
        while (i > 0 && IsHexDigit(name[i])) i--;

        // Real SQL-internal #temp names always carry underscore padding between the visible
        // name and the hex suffix. If there is no underscore right after the hex run, this is
        // not that pattern (e.g. a user name that is itself all hex, like "#deadbeef1") — leave
        // it untouched rather than stripping it down to "#".
        if (i == 0 || name[i] != '_') return name;

        // Skip trailing underscores (the padding)
        while (i > 0 && name[i] == '_') i--;

        // Only clean if we removed a meaningful amount (at least 8 chars of padding+hex) and a
        // real name still remains — never collapse to just "#".
        if (i > 0 && name.Length - i > 8)
            return name[..(i + 1)];
        return name;
    }

    private static bool IsHexDigit(char c) =>
        (c >= '0' && c <= '9') || (c >= 'A' && c <= 'F') || (c >= 'a' && c <= 'f');

    private static double ParseDouble(string? value)
    {
        if (string.IsNullOrEmpty(value)) return 0;
        return double.TryParse(value, System.Globalization.NumberStyles.Float,
            System.Globalization.CultureInfo.InvariantCulture, out var result) ? result : 0;
    }

    private static long ParseLong(string? value)
    {
        if (string.IsNullOrEmpty(value)) return 0;
        return long.TryParse(value, System.Globalization.NumberStyles.Integer,
            System.Globalization.CultureInfo.InvariantCulture, out var result) ? result : 0;
    }
}
