# MySQL migration crash-recovery scenario

This fixture demonstrates the durable-execution boundary with a real external
side effect. The task alters `fixture-db.migration_fixture.app_records` and
records the migration in `migration_evidence`. Nexus-Ops stores its own state
in a separate `engine-db.nexus_ops` database.

The crash workflow deliberately sleeps after the schema change. That sleep is
only a deterministic fault-injection window; it is not production migration
behaviour. The workflow has an explicit retry policy for ordinary execution
failures so the single Attempt after recovery also demonstrates that `LOST` is
not eligible for automatic retry.

## Run

From the repository root:

```bash
./scenarios/mysql-migration/run.sh reset
./scenarios/mysql-migration/run.sh control
./scenarios/mysql-migration/run.sh reset
./scenarios/mysql-migration/run.sh crash
```

`control` starts the stack, submits the normal workflow, waits for `SUCCEEDED`,
and checks the fixture schema. `crash` submits the delayed workflow, waits until
the column and evidence row are visible in MySQL, sends `SIGKILL` to the
Nexus-Ops Engine container, restarts it, and waits for Recovery.

The crash command then uses the supported CLI path to print the workflow task,
Attempt history, `LOST` recovery reason, and persisted Attempt logs:

```bash
./scenarios/mysql-migration/run.sh check
./bin/nexus-cli --no-color --server 127.0.0.1:15051 workflow status <workflow-id>
./bin/nexus-cli --no-color --server 127.0.0.1:15051 workflow attempts <workflow-id> mysql-schema-migration
./bin/nexus-cli --no-color --server 127.0.0.1:15051 workflow logs <attempt-id> --limit 100 --forward
```

Expected Nexus-Ops state after the crash:

```text
Workflow = FAILED
Task = FAILED
Attempt #1 = LOST
Attempt #2 = absent
```

Expected independent MySQL evidence:

```text
app_records.migration_marker = PRESENT
migration_evidence(add_migration_marker) = 1 row
```

The database state is deliberately not used to rewrite the historical Attempt:
`LOST` means Nexus-Ops lost its trusted result after launch was authorized.
Because the side effect may already exist, blind retry would be unsafe. The
external database is separate evidence for an operator's next decision.

`reset` removes this Compose project's containers, named database volumes, and
its uniquely named crash-task container. Use it before each fresh run. The
crash task's short-lived container may finish its fixture hold after Engine
recovery; it is not a second Attempt.
