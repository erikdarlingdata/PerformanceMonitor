# dag-rig: a throwaway distributed availability group

Nobody keeps a real distributed availability group (DAG) around to test against. This kit builds one in two SQL Server 2022
containers so the DAG collectors (`DagLinkStatesCollector`, `DagLinkDatabaseStatesCollector`) can be proven against the real
catalog and DMVs (#12342). It follows the same Up / Env / Down shape as `Darling/tools/managed-pg/`.

## What it builds

- A Docker network `pm-dag-net` and two containers, `pm-dag-a` and `pm-dag-b`, all labelled `pm-test=dag-rig`.
- On each container one single-replica availability group with `CLUSTER_TYPE = NONE`: `ag_a` on `pm-dag-a` (with the database
  `DagDb`) and `ag_b` on `pm-dag-b` (no database).
- Mirroring endpoints on port 5022 that authenticate with one shared certificate.
- The DAG `dag_ab`: `ag_a` is the global primary, `ag_b` the forwarder. Automatic seeding copies `DagDb` to the forwarder.

The T-SQL follows the Microsoft Learn pages "Configure a distributed availability group" and "Configure link with scripts" for the
Managed Instance link, which pairs a single-replica `CLUSTER_TYPE = NONE` group with a `WITH (DISTRIBUTED)` group using
`LISTENER_URL = 'tcp://<host>:5022'`. `tools/ag-fixture` is the older two-replica clusterless fixture this reuses the certificate recipe from.

## Use

```powershell
./dag-rig.ps1 -Mode Up                 # needs Docker with the Linux engine, PowerShell 7, and the 2022 image
./dag-rig.ps1 -Mode Env                # prints DARLING_TEST_DAG_SETTINGS=<path to state/connection.json>
./dag-rig.ps1 -Mode Down               # removes only the pm-test=dag-rig containers and network, then verifies none remain
```

Run the live test with the settings path in the environment:

```powershell
$env:DARLING_TEST_DAG_SETTINGS = '<path from -Mode Env>'
Darling.Tests.exe -class "*DagLinkCollectorsLiveTests*"
```

`connection.json` names both servers, their published ports and the sa password FILE (`sa-password`, next to it). When the test
runs on another machine, copy those two files there and point `DARLING_TEST_DAG_SETTINGS` at the copy. Up publishes the SQL port on
all interfaces for that reason. Pass `-BindAddress 127.0.0.1` when the test runs on the same machine, and `-ConnectHost <name>` when
the test machine reaches this one by another name than its own host name.

## Safety

- The sa password is generated per Up and written only to `state/` (gitignored). It reaches the containers through an `--env-file`,
  and `sqlcmd` inside a container reads it from `SQLCMDPASSWORD`, so no command line carries it and nothing prints it.
- Down removes containers and the network by label AND by name, and refuses any other name. It never prunes.
- Up refuses to start while a labelled container or network exists, and tears its own run down when a step fails.

## What the test checks

Two facts in `DagLinkCollectorsLiveTests`. The first reads both collectors from both containers and asserts the rows a real DAG
returns (the global primary sees both members and the database, the forwarder sees only its own link row and no database row). The
second stops the forwarder's endpoint, waits for the global primary to report the link DISCONNECTED, feeds both servers' views to the
distributed AG alert evaluator to prove the alert fires once, then restarts the endpoint and proves it resolves.
