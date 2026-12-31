<div align="center">

<img src="logo.svg" alt="" width="120">

# Blood GCP

Google Cloud libraries for [Blood](https://github.com/anomalyco/blood).

[Packages](#packages) · [Get started](#using-it-in-your-project) · [Auth](#auth) · [Examples](examples) · [Development](#development)

</div>

> [!WARNING]
> Early days, and not an official Google product yet and let me know if you want it to be official.
> Expect some breaking changes until we have a stable version.

## Packages

| Package | Service | What it is for |
| --- | --- | --- |
| [`bigtable`](bigtable) | [Bigtable](#bigtable) | Rows and tables |
| [`spanner`](spanner) | [Spanner](#spanner) | Reads, queries, transactions and databases |
| [`sql`](sql) | [Cloud SQL](#cloud-sql) | Instances, databases, users and backups |
| [`memorystore`](memorystore) | [Memorystore](#memorystore) | Valkey instances and backups |
| [`storage`](storage) | [Cloud Storage](#cloud-storage) | Buckets and objects |
| [`bigquery`](bigquery) | [BigQuery](#bigquery) | Queries, rows, datasets and tables |
| [`pubsub`](pubsub) | [Pub/Sub](#pubsub) | Messages, topics and subscriptions |
| [`compute`](compute) | [Compute Engine](#compute-engine) | Virtual machines, disks, images, firewall rules and addresses |
| [`logging`](logging) | [Cloud Logging](#cloud-logging) | Entries, sinks and metrics, and support for `std.Log` |
| [`secretmanager`](secretmanager) | [Secret Manager](#secret-manager) | Secrets and their versions |
| [`auth`](auth) | [Auth](#auth) | Application default credentials and other auth mechanisms |

## Bigtable

```blood
namespace app

pub fn main() -> u8 {
    provide { http.Client.Host, tls.awslc.Sys, tls.awslc.Live, crypto.awslc.Sys, crypto.awslc.Live } {
        try {
            let client = bigtable.Client.new("my-project", "my-instance")?
            defer bigtable.Client.close(move client)
            let tbl = client.open("mytable")

            let m = bigtable.Mutation.new()
            m.set("links", "example.com", bigtable.now(), "1")
            tbl.apply("com.google.cloud", m)?

            tbl.read_rows(bigtable.prefix_range("com.google."), bigtable.ReadOptions {}) { row =>
                std.sys.Stdio.eprintln(row.key_text())
                true // keep going
            }?
            0
        } catch { err => {
            std.sys.Stdio.eprintln("${err.code}: ${err.message}")
            1
        } }
    }
}
```

Besides `read_rows` and `apply` there are `read_row`, `apply_bulk`, `apply_read_modify_write`,
`sample_row_keys`, filters, and `AdminClient` for managing tables. Some notes follow.

- `apply_cond` returns whether the condition matched.
- Set `timeout_ms` to limit how long calls may take.
- A client's calls take turns, so tasks that need real parallelism should each make a client.
- Not covered yet are SQL queries, materialized and authorized views, instances and clusters, backups,
  change streams, and merging into aggregate cells.

Reads resume where they stopped after a temporary error. Writes are repeated only when that is
harmless, so not with `SERVER_TIME`, conditions or increments. If `BIGTABLE_EMULATOR_HOST` is set,
clients use that emulator.

## Cloud Storage

```blood
let client = storage.Client.new()?
defer storage.Client.close(move client)
let bkt = client.bucket("my-bucket")

let w = bkt.object("notes/hello.txt").new_writer()
w.attrs.content_type = "text/plain"
w.write("Hello from Blood!")?
w.close()? // the object appears only now

let r = bkt.object("notes/hello.txt").new_reader()?
defer r.close()
let contents = r.read_all()? // or r.read()? for a piece at a time

let objects = bkt.objects(storage.Query { prefix: "notes/" })
while objects.next()? is .Some(attrs) { std.sys.Stdio.eprintln(attrs.name) }
```

[`storage.blood`](examples/storage.blood) is a whole program. There are also
`new_range_reader`, `attrs`, `update`, `delete`, `generation`, `copier_from` and `composer_from`. Some
notes follow.

- `with_conditions` makes calls depend on the object's state, and `move_to` renames it.
- A missing bucket or object is an error whose `code` is `.NotFound`.
- The content type is not guessed from the data; set `w.attrs.content_type`.
- `timeout_ms` limits each request, and each wait for data while reading. A writer has its own.
- Not covered yet are signed URLs, access control lists and IAM, your own encryption keys, retention
  and soft delete, notifications, and appendable objects.

Downloads resume where they stopped after a temporary error, and uploads larger than the writer's
`chunk_size` (16 MiB) resend only what Google has not stored. Smaller uploads, updates and
some deletes are repeated only with a condition that makes that safe, such as `does_not_exist` or
`generation_match`. Checksums are verified both ways. If `STORAGE_EMULATOR_HOST_GRPC` is set, the
client uses that emulator; the REST-only `STORAGE_EMULATOR_HOST` is ignored.

## Spanner

```blood
let client = spanner.Client.new("my-project", "my-instance", "my-db")?
defer spanner.Client.close(move client)

client.apply([spanner.insert("Users", ["Id", "Name"], [.Int64(1), .String("Ada")])])?

let rows = client.single().query(spanner.Statement {
    sql: "SELECT Id, Name FROM Users WHERE Name = @name",
    params: [("name", .String("Ada"))],
})?
while rows.next()? is .Some(row) {
    let id: i64 = row.column(0)?
    std.sys.Stdio.eprintln("$id ${row.column_by_name<str>("Name")?}")
}

client.read_write_transaction { tx => try {
    let n = tx.update(spanner.new_statement("UPDATE Users SET Name = 'Grace' WHERE Id = 1"))?
    if n != 1 { fail grpc.Status.not_found("no such user") } // undoes everything
} }?
```

[`spanner.blood`](examples/spanner.blood) is a whole program. There are also
`read_only_transaction`, `read_row`, `buffer_write`, `batch_update`, `partitioned_update`,
`insert_or_update`, `key_range`, and `DatabaseAdminClient` for managing databases. Some notes follow.

- Values going in are a `spanner.Value`, such as `.Int64(1)` or `.Null`. Coming out,
  `row.column<T>(i)` converts to a Blood type; use `Option<T>` for columns that can be `NULL`.
- The function given to `read_write_transaction` ends in `try`, as above. It runs again if
  Spanner aborts the transaction, so it should do nothing outside it that cannot be repeated.
- `read_row` gives `.None` if there is no such row.
- `NUMERIC` and `JSON` are text, and structs can be read but not mapped to your own types.
- Timestamps outside the years 1678 to 2261 are an error, since Blood's cannot hold them.
- Not covered yet are change streams, partitioned reads, `BatchWrite`, query plans, managing instances
  and backups. Databases in the PostgreSQL dialect are untested.

Reads and queries resume where they stopped after a temporary error. Calls are numbered so that
Spanner never carries out a repeated update twice. If `SPANNER_EMULATOR_HOST` is set, clients use
that emulator.

## BigQuery

```blood
let client = bigquery.Client.new("my-project")?
defer bigquery.Client.close(move client)

let tbl = client.dataset("my_dataset").table("users")
tbl.inserter()?.put([[("id", .Int64(1)), ("name", .String("Ada"))]])?

let q = client.query("SELECT id, name FROM my_dataset.users WHERE name = @name")
q.parameters = [bigquery.QueryParameter { name: "name", value: .String("Ada") }]
let rows = q.read()?
while rows.next()? is .Some(row) {
    let id: i64 = row.column(0)?
    std.sys.Stdio.eprintln("$id ${row.column_by_name<str>("name")?}")
}
```

[`bigquery.blood`](examples/bigquery.blood) is a whole program. There are also `run` for
queries in the background, `dry_run`, `job_from_id`, `Table.read`, and `create`, `metadata`, `update`
and `delete` for datasets and tables. Some notes follow.

- `read` waits for the query to finish, up to `job_timeout_ms`; `timeout_ms` limits each request.
- `maximum_bytes_billed` keeps an unexpectedly large query from running at all.
- Use `Option<T>` for columns that can be `NULL`. `NUMERIC`, `DATETIME`, `TIME` and `JSON` are text.
- A `NULL` parameter or an empty array needs its type in `kind`, such as `INT64` or `ARRAY<STRING>`.
- Calls and queries are repeated after a temporary error only when that is harmless. Inserted rows
  carry an ID, by which BigQuery drops most of those it gets twice.
- Not covered yet are loading from, exporting to and copying tables, the Storage Read and Write APIs,
  models, routines, and access control.

If `BIGQUERY_EMULATOR_HOST` is set, clients use that emulator. That is plain HTTP, so replace
`http.Client.Host` as [`bigquery.blood`](examples/bigquery.blood) does. Google has no emulator for
BigQuery; the tests use an [unofficial one](https://github.com/goccy/bigquery-emulator).

## Compute Engine

```blood
let client = compute.Client.new("my-project")?
defer compute.Client.close(move client)
let vms = client.instances("europe-west1-b")

let debian = "projects/debian-cloud/global/images/family/debian-12"
vms.insert(compute.Instance { name: "my-vm", machine_type: "e2-micro", disks: [compute.boot_disk(debian)] })?.wait()?

for vm in vms.list("status=RUNNING")? { std.sys.Stdio.eprintln("${vm.name} ${vm.machine_type}") }
vms.stop("my-vm")?.wait()?
```

[`compute.blood`](examples/compute.blood) is a whole program. Machines can also be started, reset,
suspended, given other labels, metadata, tags, disks and types, and read from by
`serial_port_output`. `aggregated_instances` lists those of every zone. There are likewise `disks`,
`snapshots`, `images`, `firewalls`, `addresses`, `networks`, `subnetworks`, `machine_types` and
`zones`. Some notes follow.

- Changes return an `Operation` at once. Call `wait` to wait for it; only that tells whether it
  worked, for example that the zone had room for the machine.
- A new machine has no external address, and so cannot reach the internet by itself, unless its
  network interface has `access_configs: [compute.AccessConfig {}]`.
- It also has no service account unless you give it one.
- Disks from `boot_disk` are deleted with their machine; other disks only if `auto_delete` is set.
- A firewall rule for incoming traffic must say from where. For anywhere, write `0.0.0.0/0`.
- `set_labels`, `set_metadata` and `set_tags` replace everything that was there.
- Not covered yet are instance templates and groups, load balancers, making networks, regional disks,
  your own encryption keys, reservations, and IAM.

Changes carry an ID, by which Google recognises one it gets twice, so everything is repeated after a
temporary error. Google has no emulator for Compute Engine, so the tests use an imitation of it that
checks requests against Google's API definitions.

## Memorystore

```blood
let client = memorystore.Client.new("my-project")?
defer memorystore.Client.close(move client)
let valkeys = client.instances("europe-west1")

valkeys.create(memorystore.Instance { name: "my-cache", replica_count: 1 })?.wait()?
for e in valkeys.get("my-cache")?.endpoints { std.sys.Stdio.eprintln("${e.address}:${e.port}") }

valkeys.update("my-cache", memorystore.InstanceToUpdate { shard_count: .Some(3) })?.wait()?
valkeys.backup("my-cache")?.wait()?
```

[`memorystore.blood`](examples/memorystore.blood) is a whole program. Instances can also be listed and
deleted, and `certificate_authority` tells whom to trust when they use TLS. Backups are found with
`list_backups` and `list_backup_collections`, copied with `export_backup`, and restored by creating
an instance with `import_from`. Some notes follow.

- Changes return an `Operation` at once. Call `wait` to wait for it, since only that tells whether it
  worked. Creating an instance often takes ten minutes.
- The network needs a service connection policy for Memorystore, or creating an instance fails.
- An instance can only be reached from its network. By default whoever can reach it can connect. Set
  `authorization_mode` and `transit_encryption` when creating it to change that.
- This package only manages instances. To read and write data, use a Valkey or Redis client.
- It covers Memorystore for Valkey. The older Redis, Redis Cluster and Memcached services have APIs
  of their own, which are not covered.
- Not covered yet are access control policies, tokens, replication between regions, migrations, and
  your own encryption keys.
- Google has no emulator for Memorystore, so the tests use an imitation of it.

## Cloud SQL

```blood
let client = sql.Client.new("my-project")?
defer sql.Client.close(move client)
let servers = client.instances()

let wanted = sql.Instance { name: "my-db", database_version: "POSTGRES_17", tier: "db-custom-1-3840", location: "europe-west1" }
servers.insert(wanted, "the password of postgres")?.wait()?
client.databases("my-db").insert(sql.Database { name: "app" })?.wait()?
client.users("my-db").insert(sql.User { name: "ada" }, "hunter2")?.wait()?

servers.patch("my-db", sql.InstanceToUpdate { tier: .Some("db-custom-2-7680") })?.wait()?
for ip in servers.get("my-db")?.ip_addresses { std.sys.Stdio.eprintln("${ip.type} ${ip.address}") }
```

[`sql.blood`](examples/sql.blood) is a whole program. Instances can also be listed, restarted, stopped,
deleted, copied with `clone_instance`, and moved to their second zone with `failover`. Setting
`replica_of` makes a read-only copy, which `promote_replica` makes independent. `backup_runs` and
`restore_backup` are for backups, `export_data` and `import_data` for files in Cloud Storage, and
`tiers` tells which machines there are. Some notes follow.

- Changes return an `Operation` at once. Call `wait` to wait for it, since only that tells whether it
  worked. Creating an instance often takes ten minutes. `client.operation` picks one up again later.
- An instance takes one change at a time. Others fail with `.FailedPrecondition` until it is done.
- Backups are off unless you set `backups`. Deleting an instance usually deletes its backups too.
- A new instance has a public address, but lets nobody in through it except by Google's connectors
  and Auth Proxy, until you set `authorized_networks`.
- `patch` changes only what you name, but replaces all labels, flags or networks if you name those.
- Cloud SQL cannot tell when it gets a change twice. So if the reply to one is lost, it fails with
  `.Unavailable` and is not repeated. `list_operations` tells whether it began.
- This package only manages instances. To run queries, use a client for the database.
- Not covered yet are certificates, private service connect, read pools, major version checks,
  migrations from elsewhere, query insights, and your own encryption keys.
- Google has no emulator for Cloud SQL, so the tests use an imitation of it that checks requests
  against Google's API definitions.

## Pub/Sub

```blood
let client = pubsub.Client.new("my-project")?
defer pubsub.Client.close(move client)

let id = client.publisher("my-topic").publish(pubsub.Message { data: std.bytes.of_str("hello"), attributes: [("kind", "greeting")] })?

client.subscriber("my-sub").receive { msg =>
    std.sys.Stdio.eprintln(msg.text() ?? "not text")
    msg.ack()
    true // keep going
}?
```

[`pubsub.blood`](examples/pubsub.blood) is a whole program. There are also `publish_all`,
`create_topic`, `create_subscription`, `update_subscription`, `seek_to_time`, and `list_topics`. Some
notes follow.

- `publish` waits until Google has stored the message. For many messages `publish_all` is much faster.
- `receive` hands over one message at a time and keeps the others from being delivered again
  meanwhile. To handle several at once, call it from several tasks.
- Call `ack` when done, or `nack` to get the message again. A message can always come more than once.
- `receive` returns when the function returns `false`, when its task is cancelled, or after
  `receive_settings.stop_when_idle_ms` without messages. Otherwise it reconnects and goes on.
- With exactly-once delivery, an acknowledgement that failed is not reported; the message comes again.
- Not covered yet are schemas, snapshots, and subscriptions that write to BigQuery or Cloud Storage.

If `PUBSUB_EMULATOR_HOST` is set, clients use that emulator.

## Cloud Logging

```blood
let client = logging.Client.new("my-project")?
defer logging.Client.close(move client)

let logger = client.logger("my-log")
logger.log(logging.text_entry(.Info, "starting"))
logger.log(logging.json_entry(.Error, "{\"order\": 7, \"problem\": \"out of tea\"}"))
client.flush()?

let found = client.entries("severity>=ERROR AND logName=\"projects/my-project/logs/my-log\"")
while found.next()? is .Some(e) { std.sys.Stdio.eprintln("${e.severity}: ${e.payload}") }
```

Code that logs through Blood's own `std.Log` needs no change, as here.

```blood
let events = client.logger("my-log").collector()
defer logging.Collector.close(move events)
provide { std.Log.Null } {
    provide { logging.StdLog(events, .Info) } { std.Log.info("ready", [.Int("port", 8_080)]) }
}
client.flush()?
```

[`logging.blood`](examples/logging.blood) is a whole program. There are also `log_sync`,
`logs` and `delete_log`, and `create_sink` and `create_metric` with the calls to read, change, list
and delete them. An `Entry` can carry labels, a trace, an HTTP request and more. Some notes follow.

- `log` never fails and rarely waits. Entries are sent a thousand at a time, or by the first call a
  second or more after the oldest. Nothing is sent in between, so call `flush` before a long pause.
- `StdLog` works from any task but only collects. Call `flush` regularly to send what it has; past
  20,000 waiting entries it drops more.
- `close` sends what is left. Only `flush` tells whether entries were lost, and why.
- Entries say they come from `global`. To name the machine or service instead, set `resource` in
  `LoggerConfig` to what `logging.detect_resource()` finds. That asks the machine over plain HTTP, so
  replace `http.Client.Host` as [`auth.blood`](examples/auth.blood) does.
- `entries` finds only the last 24 hours, unless the filter mentions `timestamp`.
- A new sink copies nothing until its `writer_identity` may write to the destination.
- Not covered yet are following a log live, buckets and views, metrics that do more than count, and
  folders and organizations.

Entries carry an ID, by which Google drops those it gets twice, so writing is repeated after a
temporary error. Google has no emulator for Cloud Logging, so the tests use an imitation of it.

## Secret Manager

```blood
let client = secretmanager.Client.new()?
defer secretmanager.Client.close(move client)

let secret = client.create_secret("projects/my-project", "db-password")?
client.add_secret_version(secret.name, b"hunter2")?

let payload = client.access_secret_version("projects/my-project/secrets/db-password/versions/latest")?
let password = payload.text()? // or payload.data for bytes
```

[`secretmanager.blood`](examples/secretmanager.blood) is a whole program. There are also
`list_secrets`, `update_secret`, `delete_secret`, `list_secret_versions`, and enabling, disabling and
destroying versions. Some notes follow.

- What a secret holds cannot be printed by accident, because `Payload` has no text form of its own.
- Checksums are verified both ways.
- Regional secrets need `endpoint` set to their region's server.
- Adding a version is not repeated after a temporary error, since that could store it twice.
- Not covered yet are IAM, rotation, and your own encryption keys.
- Google has no emulator for Secret Manager, so the tests use an imitation of it.

## Auth

Clients look for credentials as Google's own do. First comes `GOOGLE_APPLICATION_CREDENTIALS`, then
`gcloud auth application-default login`, then the machine's own account on Google Cloud. To choose
them yourself, use `auth.Credentials`.

```blood
let creds = auth.Credentials.from_file("/path/to/key.json")?
let client = bigtable.Client.new("my-project", "my-instance", bigtable.ClientOptions { credentials: .Some(creds) })?
```

Service account keys and `gcloud` logins work; workload identity federation and impersonation do
not yet, and say so. To use the machine's own account, replace `http.Client.Host` as
[`auth.blood`](examples/auth.blood) does. That kind of auth uses plain HTTP to a private
address, which Blood's HTTP client refuses by default.

## Using it in your project

Copy the dependencies from [`package.blood`](examples/package.blood), adding a source to
those from this repository, and the `grants` from [`workspace.blood`](workspace.blood).

```blood
Dep { name: "bigtable", source: .Git { url: "https://github.com/rakyll/blood-gcp.git", branch: "main", path: "bigtable" }, caps: [.Clock, .Env, .Fs, .Net, .Process, .Random, .Scheduler] }
```

- Needs Blood 0.0.28. RSA signing arrived just after that release, so `crypto` and `crypto.awslc`
  are pinned to a later commit; your package must pin the same one.
- Encryption and signing use AWS-LC through Blood's `tls.awslc` and `crypto.awslc`. Blood describes
  its own cryptography and TLS as unaudited and not for production.
- Anything named `internal` is not for direct use and may change at any time.

## Development

```sh
./test.sh                          # all tests; its first lines say what it needs
blood run examples.auth.main       # checks this machine's credentials; free
blood run gcp_tests.ping.main      # calls Google without auth; free
tools/generate.sh                  # regenerates internal/googleapis
```

## License

[Apache 2.0](LICENSE). `internal/googleapis` is generated from Google's API definitions, and
`bigtable/testdata` and `spanner/testdata` come from Google's client libraries; all are Google's,
under the same license. `logo.svg` is based on
[Blood's logo](https://github.com/anomalyco/blood/blob/dev/docs/assets/blood.svg), copyright 2026
Anomaly, under the [MIT license](https://github.com/anomalyco/blood/blob/dev/LICENSE).
