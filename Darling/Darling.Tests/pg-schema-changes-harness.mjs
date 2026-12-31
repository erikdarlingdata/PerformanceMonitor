/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

/* #12809: the PostgreSQL schema changes columns of the Configuration tab, run as shipped. Prints one JSON line. */
import path from "node:path";
import { pathToFileURL } from "node:url";

const jsDir = process.argv[2];
const mod = await import(pathToFileURL(path.join(jsDir, "pages", "server-tabs", "pg-config.js")).href);
const what = (detail, previous_name) => mod.pgSchemaWhatChanged({ detail, previous_name });

console.log(JSON.stringify({
  kinds: ["created", "altered", "renamed", "dropped", "partitions_changed", "size_jump", "truncated_list"].map((change_kind) => mod.pgSchemaChangeKind({ change_kind })),
  objects: [
    { object_kind: "index", schema_name: "public", object_name: "orders_pkey", parent_name: "public.orders" },
    { object_kind: "materialized_view", schema_name: "public", object_name: "totals" },
    { object_kind: "role", schema_name: null, object_name: "app" },
    { object_kind: null, object_name: null },
  ].map(mod.pgSchemaObject),
  previous: what(null, "public.old_name"),
  recreated: what({ recreated: true }),
  columns: what({ columns_added: ["a", "b"], columns_removed: ["c"] }),
  changed: what({ columns_changed: [
    { name: "amount", field: "type", from: "integer", to: "bigint" },
    { name: "note", field: "default", from: null, to: "'x'" },
    { name: "b", field: "name", from: "a", to: "b" },
  ] }),
  properties: what({ properties_changed: [{ name: "owner", from: "app", to: "admin" }, { name: "row_security", from: "false", to: null }] }),
  unstored: what({ columns_changed: [{ name: "g", field: "default", from: null, to: null }], properties_changed: [{ name: "partition_key", from: null, to: null }] }),
  body: what({ body_changed: true }),
  counts: what({ indexes: 2, constraints: 1, triggers: 3 }),
  partitionsNamed: what({ partitions_added: 3, partition_names: ["p1", "p2", "p3"] }),
  partitionsMore: what({ partitions_dropped: 25, partition_names: ["p1", "p2"] }),
  partitionsBoth: what({ partitions_added: 1, partitions_dropped: 2, partition_names: ["p1", "p2", "p3"] }),
  bytes: what({ bytes_before: 1288490189, bytes_after: 3650722202 }),
  notListed: what({ not_listed: 120 }),
  ordered: what({ recreated: true, columns_added: ["a"], body_changed: true }, "public.old_name"),
  nothing: what(null),
}));
