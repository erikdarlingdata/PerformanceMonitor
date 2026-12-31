# Auditing agents as database principals: design note

Audience: contributors. This is a design note, kept as history. Do not follow it as a procedure.

Status: proposed (#14035). Nothing here is built. The note records the reasoning so that the build issues can cite it.

## The gap

Darling audits the agents that it dispatches. An investigation request carries a journal and a level that limits what the agent can change. Action proposals need an owner key press, and each person holds a personal MCP token. The server action and plan force tables record what Darling itself did on a monitored server.

None of that sees an agent that holds its own login. An agent with its own MCP server and a SQL Server login, or a PostgreSQL role, connects past Darling. Its permissions, its statements and its schedule are invisible to the monitoring store, and that agent is now the common case.

The monitoring position is the lever. The fingerprints of an agent on a server are catalog rows, sessions, statements and trace events. Darling already reads every one of those sources for other reasons.

## What the sources give

| Source | Engine | What it answers | Already read by |
|---|---|---|---|
| `sys.server_principals`, `sys.server_permissions`, `sys.server_role_members`, and the database equivalents | SQL Server | Who the principals are and what they hold | Managed roles and store login code, for the store only |
| `pg_roles`, `pg_auth_members`, the catalog ACL columns, `pg_default_acl` | PostgreSQL | The same, for roles | Nothing on monitored servers |
| `sys.dm_exec_sessions` | SQL Server | Program name, host name and login of each session now | The session stats collector, as aggregates only |
| `pg_stat_activity` | PostgreSQL | Application name, client address and role of each session now | The connection and blocking collectors |
| Extended Events | SQL Server | Each completed batch and RPC, with text, login and app name | Both editions create the blocked process, deadlock, client timeout and opt-in long query sessions |
| `pg_stat_statements` | PostgreSQL | Statement text and call counts per interval, with `userid` | The statement stats collector |
| The PostgreSQL log | PostgreSQL | Full statement text when `log_statement` is set on a role | The log reader |
| The default trace | SQL Server | DDL, login changes and permission changes, with the login that ran them | The default trace reader |
| Query Store | SQL Server | Statement text and runtime | Several collectors. It has no login column, so it cannot tie a statement to an agent |

Two facts shape the design. Query Store cannot answer "what did this login run", so SQL Server needs an event session or SQL Server Audit for statement capture. The session stats collector keeps only the top program name and host name per sample, so it cannot serve as a per-login record.

## Design: three layers

Each layer stands on its own. Layer 1 is the smallest build and gives the finding that most shops need first.

### Layer 1: identity inventory and permission snapshots

An operator marks logins and roles as agent identities, on one server or on every server. Darling suggests candidates from sessions whose program name matches the MCP SDKs and the common drivers that agents use. A suggestion is a hint in the UI, never an automatic mark.

A daily collector snapshots what each agent identity holds. On SQL Server:

```sql
SELECT
    principal_name = sp.name,
    principal_type = sp.type_desc,
    is_disabled = sp.is_disabled,
    server_role = ISNULL(r.name, N''),
    permission_name = ISNULL(pe.permission_name, N''),
    permission_state = ISNULL(pe.state_desc, N''),
    class_desc = ISNULL(pe.class_desc, N''),
    major_id = ISNULL(pe.major_id, 0),
    minor_id = ISNULL(pe.minor_id, 0)
FROM sys.server_principals AS sp
LEFT JOIN sys.server_role_members AS rm
  ON rm.member_principal_id = sp.principal_id
LEFT JOIN sys.server_principals AS r
  ON r.principal_id = rm.role_principal_id
LEFT JOIN sys.server_permissions AS pe
  ON pe.grantee_principal_id = sp.principal_id
WHERE sp.name IN (SELECT ai.principal_name FROM #agent_identities AS ai)
OPTION(RECOMPILE);
```

The database side repeats the query per database with `sys.database_principals`, `sys.database_role_members` and `sys.database_permissions`. It matches a database user to its login by `sid`, never by name. A login can map to a user with a different name in each database. A user with no login, or a contained user, is an identity of its own and the operator marks it directly.

A grant held through a role counts as the identity's grant. The snapshot follows the role chain to its end, because user-defined roles nest, and it reads each role's own grants, `public` included. Fixed server and database roles have no rows in the permission catalogs, so the snapshot expands them by name to the rights they carry. Column grants are rows with a non-zero `minor_id` on SQL Server and `pg_attribute.attacl` entries on PostgreSQL, and both are read.

The query resolves `major_id` and `minor_id` to the schema, object and column names. The ids differ between databases and change when an object is recreated. On PostgreSQL:

```sql
SELECT
    r.rolname AS role_name,
    r.rolsuper AS is_superuser,
    r.rolcanlogin AS can_login,
    r.rolcreaterole AS can_create_role,
    r.rolcreatedb AS can_create_db,
    r.rolbypassrls AS bypasses_rls,
    COALESCE(g.rolname, '') AS member_of
FROM pg_catalog.pg_roles AS r
LEFT JOIN pg_catalog.pg_auth_members AS m
  ON m.member = r.oid
LEFT JOIN pg_catalog.pg_roles AS g
  ON g.oid = m.roleid
WHERE r.rolname = ANY($1);
```

Object grants come from the ACL columns of the catalogs, per database. Schemas are in `pg_namespace.nspacl`, tables, views and sequences in `pg_class.relacl`, columns in `pg_attribute.attacl`, functions in `pg_proc.proacl`, and the database in `pg_database.datacl`. The ACL filter covers the marked role, every role it is a member of through `pg_auth_members` to the end of the chain, and `public`. Each ACL is expanded with `aclexplode()` before that filter. `pg_default_acl` adds the defaults that new objects get.

The `information_schema` grant views are not a source. They show only grants that involve the current role, and they leave out schema USAGE. A snapshot built from them reads as empty when it is incomplete. The snapshot records when the monitoring role lacks the right to read a catalog. The diff can then tell an empty grant set from a blind spot.

The store keeps one row per identity, per grant, per day, with a hash of the whole grant set. A grant's identity is the permission, the state, the database, the class and the resolved target. The target is the schema, object and column on SQL Server, and the ACL object on PostgreSQL. Without the target, SELECT moving from one table to another gives the same row and the same hash on both days. Role membership is a separate row type, so two roles and three direct grants never collapse into one count.

A change in the hash raises a diff. The diff feeds three alerts:

- **Agent permission escalation.** A new server role, a new database role, a new GRANT, or a login that was disabled and is now enabled. Severity high when the new grant is sysadmin, CONTROL SERVER, db_owner, superuser or BYPASSRLS.
- **Agent identity holds an administrative grant.** Raised on the first snapshot and repeated weekly while it holds. This is the finding that most shops get on day one.
- **Agent identity appeared or vanished.** A marked identity that the catalog no longer has, or a new principal whose program name matches an agent pattern.

Lite gets this layer for SQL Server. It needs no event session and no store function, only the catalog reads and the daily diff.

### Layer 2: activity capture scoped to the identities

The goal is a record of what each agent identity ran, at a cost that stays flat on a busy server. The filter on login is what keeps the cost flat.

#### SQL Server

Darling creates and owns one more event session, beside the four that both editions create and the schema change session that only Darling has. It captures completed batches and RPCs for the marked logins only, with the text, the app name, the host, the row count and the duration.

Each install names the session and its file target from its product and its install id. The name follows `AlwaysOnXeSessions.TryOwnNameFor`, which names an install's own deadlock and blocked process sessions: `PerformanceMonitor_{product}_{install id}_AgentActivity`, where the product is `Darling` or `Lite`. Two installs can watch one server with different marked logins, so they must not share a session. Under one fixed name the second install cannot create its session, and reading the first install's session gives it the wrong set of logins. The sample shows a Darling install, with `<install_id>` as a placeholder.

```sql
CREATE EVENT SESSION
    [PerformanceMonitor_Darling_<install_id>_AgentActivity]
ON SERVER
ADD EVENT sqlserver.sql_batch_completed
(
    SET collect_batch_text = 1
    ACTION
    (
        sqlserver.client_app_name,
        sqlserver.client_hostname,
        sqlserver.database_name,
        sqlserver.server_principal_name,
        sqlserver.session_id,
        sqlserver.session_server_principal_name
    )
    WHERE sqlserver.session_server_principal_name = N'agent_login'
),
ADD EVENT sqlserver.rpc_completed
(
    SET collect_statement = 1
    ACTION
    (
        sqlserver.client_app_name,
        sqlserver.client_hostname,
        sqlserver.database_name,
        sqlserver.server_principal_name,
        sqlserver.session_id,
        sqlserver.session_server_principal_name
    )
    WHERE sqlserver.session_server_principal_name = N'agent_login'
),
ADD EVENT sqlserver.error_reported
(
    ACTION
    (
        sqlserver.client_app_name,
        sqlserver.server_principal_name,
        sqlserver.session_server_principal_name,
        sqlserver.sql_text
    )
    WHERE sqlserver.session_server_principal_name = N'agent_login'
    AND   severity >= 14
)
ADD TARGET package0.event_file
(
    SET filename = N'PerformanceMonitor_Darling_<install_id>_AgentActivity',
        max_file_size = 50,
        max_rollover_files = 4
)
WITH
(
    MAX_MEMORY = 4096KB,
    EVENT_RETENTION_MODE = ALLOW_SINGLE_EVENT_LOSS,
    MAX_DISPATCH_LATENCY = 30 SECONDS,
    STARTUP_STATE = ON
);
```

The real session takes the predicate from the identity list, with one `OR` term per login. An event's predicate cannot change in place. Adding a login means dropping both events and adding them back, and the session stops while that happens. Darling must record that gap in the collection log. A ring buffer loses its events at that stop, and a file target keeps them.

The filter is on `session_server_principal_name`, not on `server_principal_name`. A course session tested on SQL Server 2022 showed why. `server_principal_name` is the security context at the moment the batch completes. A batch that ends inside EXECUTE AS shows the impersonated principal, and so does every later batch until REVERT. A filter on that column loses those batches. A user without a login shows as a SID string.

The session collects both columns, because a difference between them is itself an audit finding: the agent ran as someone else. A batch that impersonates and reverts before it ends shows the original login in both columns. That case is visible only in the batch text, so the activity page must search the text for EXECUTE AS.

The same test found the noise and the field names. `exec sp_reset_connection` rows at 0 ms come from the client's connection pool and are dropped. The text is in `batch_text` for `sql_batch_completed` and in `statement` for `rpc_completed`. Completed events carry the outer call only, so statements inside a procedure or dynamic SQL get no rows of their own.

The error event catches permission denials, which are the most useful signal of an agent probing past its grant.

The collector reads the file target on its usual cadence. It opens only the files that carry its own install's session name, so it never reads another install's events. It stores each event with the login, the text and the digest that the other collectors use for query identity. Events reach the target up to 30 seconds after they fire, so a read that follows a request's close must wait at least that long. The collector also stores the session's dropped event count with each read, because a record with drops is not complete.

The event file target needs a path that the SQL Server service account can write. On Azure SQL Database the session is database scoped (`ON DATABASE`) and the target is a blob container. On RDS the file lives under the instance's log folder.

The ring buffer target avoids the path problem. It loses events on a busy server and can come back truncated from the DMV, so it is the fallback, not the default. The session is untested on Azure SQL Database and its overhead is unmeasured. The build issue measures both before the session ships.

#### PostgreSQL

`pg_stat_statements` carries `userid`. The statement stats collector already reads every row per user, as interval deltas between reads, with no top-N limit on the target. For the marked roles the activity page shows those deltas as what the role ran in each interval, grouped and without parameters. A delta is interval evidence only: it says how many calls fell between two reads, not when each call ran. Full statement text, with parameters and a timestamp per statement, needs the log. The setup page gives the operator one statement per role:

```sql
ALTER ROLE agent_role SET log_statement = 'all';
```

The log reader then tags each line whose role matches a marked identity and stores it as agent activity. The `pgaudit` extension gives the same record with object names and is preferred when it is installed. The setup page checks `pg_available_extensions` and shows the `pgaudit` statements when it is there.

#### Both engines

Session samples add the host and the application name. A marked identity that connects from a host or an application name that it has not used before becomes an alert.

### Layer 3: correlation

Layer 3 joins the activity to what Darling already knows about agents and change.

- **Journal evidence.** An investigation request records when an agent claimed it and when the report arrived. A statement with its own timestamp, from the event session or the PostgreSQL log, attaches to the request whose claim span holds it. A `pg_stat_statements` delta never attaches by itself, because two reads that bracket a claim also hold calls from before it. Two requests claimed under one identity at the same time cannot be told apart by time alone. The agent must tag its connection with the request id in `application_name`, which the event session and the log both record. A statement that fits more than one request is shown as ambiguous, not attached to either. The report then shows what the agent ran, not what it said it ran.
- **Out of band activity.** Activity under an agent identity with no claimed request and no open change window becomes an alert. The alert carries the statements, so the reader can tell a scheduled job from a person using the agent's login.
- **Permission against use.** Each week the service compares what an identity holds with what its activity needed. An identity that holds ALTER ANY DATABASE and ran only SELECT for 30 days gets a finding with the exact REVOKE statement. The finding is advice, never an action.
- **Change attribution.** Default trace DDL and permission events under an agent login join the schema change and config change records that Darling already keeps. The change watch page then shows which changes an agent made.

## Where it lives

This is an extension of Darling, not a separate product. Every source in the table above is already read, and a separate tool has to re-collect all of it. The new code is:

- the identity list, with the suggestion query and the per-server or fleet scope
- the snapshot collector, the daily diff and its three alerts
- one event session definition and its file reader, beside the sessions that exist today, with the code that creates, starts and drops it in each edition. Each edition creates its own session under its own per-install name, and the reader opens only that install's files
- the role filter on the statement stats deltas, the ACL snapshot reads and the log reader tag
- an agent audit page in the Viewer and the web dashboard, and a read-only MCP tool group with the same data

Lite gets Layer 1 and the SQL Server half of Layer 2. The session definition and the parser can be shared. The session itself is not: Lite creates its own session under its own per-install name, and reads only its own files. Lite needs its own code to create, start and drop the session, a DuckDB table, a collector schedule entry, a page and an MCP tool. Lite stores SQL Server collectors only, so every PostgreSQL part waits on PostgreSQL targets in Lite, which is its own issue.

## Limits to state in the docs

- Session samples miss statements shorter than the cadence, and `pg_stat_statements` deltas carry no time per call. The event session and the PostgreSQL log are the records with a timestamp per statement, subject to their dropped event counts. Layer 1 and the session samples are not.
- SQL Server Audit gives the same record as the event session with a stronger tamper story. Reading its files needs CONTROL SERVER and a path the collector can reach, so the event session comes first. A later issue can add SQL Server Audit as a second source.
- An agent that connects as a shared login, for example the application's own login, cannot be told apart from the application. The identity list must say so when an operator marks a login that other sessions also use.
- A login with sysadmin can stop or alter the event session. The collector must alert when the session is missing or altered, as it does for the blocked process session.
- Statement text can contain data. The agent activity table follows the same redaction and retention rules as the other text stores.

## Considered and not chosen

- **A separate audit product.** It re-collects sessions, catalogs, statements and traces that Darling already holds, and it needs its own alert pipeline.
- **A login trigger on the agent login.** It records connections, not statements, and a failing trigger locks the login out. The session samples give the same connection record without the risk.
- **Reading every statement on the server and filtering later.** The cost grows with the server's load, not with the agent's. A busy server loses events.
- **Automatic revocation.** A finding that proposes a REVOKE stays a proposal. Layer 2 of the investigation levels already defines who can press one.
