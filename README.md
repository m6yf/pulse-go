# pulse-go

The Go SDK discovers a sharded Pulse cluster from a voter URL and routes
timestamped ILP events to their shard leader. Use one long-lived writer and
give it a persistent spool path in a directory owned by the application.

## Install and confirm your first event

Use Go 1.22 or later. From your application module, install the versioned dependency.

```sh
go get github.com/m6yf/pulse-go@v0.2.4
```

Import the package as `pulse "github.com/m6yf/pulse-go"`. To try the runnable
example, clone this repository, check out the `v0.2.4` tag, and run the commands
below from its root. Use a sharded Pulse cluster and a service-account token
with the writer role. Have the workload's secret manager supply `PULSE_TOKEN`.
The `users` license grant lets the database owner create that service account.

First, have the database owner create the example table. Supply the HTTPS base
URL of one voter in `PULSE_HTTP`. Curl prompts for the owner's password.

```sh
curl --fail-with-body --user owner -H 'Content-Type: application/json' \
  --data '{"name":"sdk_demo","columns":{"host":"tag","value":"integer"},"shard_keys":["host"]}' \
  "$PULSE_HTTP/admin/tables"
```

Set `PULSE_SEEDS` to a comma-separated list of voter HTTP(S) base URLs without
spaces. The client must be able to reach the per-voter addresses published by
the cluster. On Kubernetes, run inside the cluster network when those
addresses are pod DNS names. Give each writer process its own persistent
spool file. This example appends one event on each invocation.

```sh
export PULSE_SEEDS="$PULSE_HTTP"
export PULSE_SPOOL="$HOME/.local/state/pulse-go/quickstart.db"
go run ./examples/ingest
curl --fail-with-body --user owner -H 'Content-Type: application/json' \
  --data '{"sql":"SELECT host, value FROM sdk_demo ORDER BY timestamp DESC LIMIT 1"}' \
  "$PULSE_HTTP/query"
```

The program prints `Pulse confirmed the write to sdk_demo.` after the cluster
acknowledges the batch. The query should return a row with `quickstart` and
`1`. A flush timeout leaves delivery unresolved. Reopen the same spool and
inspect its status before replaying a source event.

## Buffer events in memory

~~~go
writer, err := pulse.OpenWriter(pulse.WriterConfig{
    Config: pulse.Config{
        Cluster:   "telemetry-production",
        Seeds:     []string{"https://voter-a.example.com"},
        Token:     writerToken,
        SpoolPath: "/var/lib/myapp/events.db",
    },
    Batch: pulse.BatchPolicy{MaxEvents: 1000, MaxDelay: 2 * time.Second},
})
if err != nil { return err }
// During processing, handle each WriteEvent error before releasing the source event.
if err = writer.WriteEvent([]byte("cpu,host=a load=0.75 1796025600000000000")); err != nil {
    return errors.Join(err, writer.Close())
}
// At a delivery barrier or graceful shutdown, wait for a quorum receipt.
err = writer.Flush(ctx)
return errors.Join(err, writer.Close())
~~~

| Send policy | BatchPolicy |
|---|---|
| Every event | `{MaxEvents: 1}` |
| Every 1,000 events for a shard | `{MaxEvents: 1000}` |
| Two seconds after the first buffered event for a shard | `{MaxDelay: 2 * time.Second}` |
| Whichever threshold is reached first | `{MaxEvents: 1000, MaxDelay: 2 * time.Second}` |

The default is 1,000 events or 250 ms. Each buffer belongs to one table and
one shard. A full byte budget per batch also seals it. A row with an unknown
routing descriptor travels as a singleton through a voter so automatic schema
creation can proceed. One outstanding request per spool preserves producer
sequence order. A successful WriteEvent means RAM admission. Flush waits for
all earlier admissions to receive quorum confirmation. An abrupt client
process or machine failure can lose events still in memory. Close syncs
pending payloads to disk. Handle its error if the disk cannot accept them.

On a failed delivery the writer seals its open buffers and syncs the pending
batches to a local disk FIFO before retrying. A retry preserves the timestamp,
payload, producer and sequence, even when a voter committed the write and its
reply was lost. The default makes three fast retries. After those retries, the writer keeps the
batch on disk, requests topology refreshes and retries the same head with
jittered exponential backoff up to 30 seconds. Flush waits for confirmation
or its context deadline. Status().Recovering reports this phase. A restart
resumes the durable FIFO. Set MaxRetries to change the fast retry count.
Set ManualRecovery to true for a hard attempt limit followed by an explicit
Resume(). MaxRetries set to zero disables automatic retries. A definitive
rejection always pauses the retained head until Resume(), including across
restart.

Default payload limits are 1 MiB per batch, 8 MiB in memory and 64 MiB across
memory and pending disk data. Size the filesystem for additional database
pages. WriteEvent returns ErrMemoryFull or ErrFull when the application must
apply backpressure. Healthy payloads remain in RAM. Producer identity,
reserved sequence blocks and discovered membership are small persistent
metadata. Give the buffered writer and the disk-first API separate spool
paths.

## Sync a caller-built batch to disk before returning

~~~go
import pulse "github.com/m6yf/pulse-go"

client, err := pulse.Open(pulse.Config{
    Cluster:   "telemetry-production",
    Seeds:     []string{"https://voter-a.example.com", "https://voter-b.example.com", "https://voter-c.example.com"},
    Token:     writerToken,
    SpoolPath: "/var/lib/myapp/pulse.db",
})
if err != nil { return err }
defer client.Close()

ticket, err := client.Enqueue([]byte("cpu,host=a load=0.75 1796025600000000000\n"))
if err != nil { return err }
return client.Wait(ctx, ticket)
~~~

Create one long-lived client per spool. Provision its parent directory before
opening it. Enqueue accepts one atomic single-shard ILP batch and syncs it
locally before returning a ticket. Multiple goroutines can enqueue. Wait
confirms that the cluster committed it. After a timeout, keep the ticket
and call Wait again. Enqueueing the payload again creates a new delivery. Applications replaying
an upstream source must coordinate that source position with local admission
to avoid submitting the same business event twice.
The application can persist the ticket if it needs to wait after restarting.
Closing and reopening the spool automatically resumes pending deliveries.

Use explicit nanosecond timestamps. Keep one table and one shard per batch.
An invalid or cross-shard batch can block subsequent writes. Wait surfaces a
RejectedError for a definitive refusal. The batch remains pending. The SDK
preserves the server's atomic batch boundary. Validate application payloads
before admission and retain upstream data for operator recovery.

## Endpoint selection and discovery

At startup a voter publishes the cluster ID, client addresses, table shard
keys, shard voters, and observed leaders and terms. The SDK refreshes these
hints once per second by default (TopologyInterval) and requests a refresh
after a delivery failure. It hashes each event using Pulse's routing
encoding and sends directly to the observed leader. A stale map or an
election can send a request through another voter. Only a validated quorum
receipt completes delivery. SQL can use any eligible voter.

One reachable seed suffices for first discovery. Configure multiple seeds
for a fresh installation to survive a seed outage. On restart the SDK can
rediscover from its last saved member addresses and checks the persisted
cluster identity. Advertised client hostnames and ports must be reachable
from the application, and their TLS certificates must match. Addresses use
the scheme of the topology endpoint. Use trusted seeds for one cluster.
Pulse 0.2.4 publishes topology on its HTTP client port. A fresh client talking to
older voters can use configured seeds and DNS, with server-side forwarding.
DisableTopology selects this static/DNS behavior explicitly.

DiscoveryDomain enables an immediate and then 30-second lookup of
`_pulse._tcp.DOMAIN`. Publish each voter as an SRV record pointing to a TLS
hostname in that domain, with its client port. The SDK adds discovered HTTPS
endpoints to the static seeds and retains the last successful discovery on a
temporary DNS error. Use voter certificates trusted by the application or
supply a Transport with its own TLS configuration. These are client-facing
addresses. Pulse handles internal shard routing.

Give a spool only addresses for one logical cluster. The configured Cluster
name binds the spool across reopen. It is an operator-supplied label. A trusted
endpoint configuration and TLS establish which servers receive writes.
Never clone a live producer spool to create another writer. Each shard currently
provides up to 1,024 producer slots, subject to its descriptor byte budget.
Reusing the spool across restarts retains the same producer slot.

## Disk-first client failure behavior

| Condition | What the application sees |
|---|---|
| One voter fails after receipt activation | During election, the batch stays queued. A surviving majority can commit it and serve quorum reads. |
| A compatible voter upgrade | Roll one voter at a time and wait for readiness before proceeding. The two live voters can acknowledge writes while their peer is stopped. |
| Initial upgrade from a version without receipts | Enqueue continues. Cluster confirmations begin only after the full participating roster supports receipts. |
| Reply lost after commit | Retry carries the same producer, sequence and bytes. The shard recognizes the earlier delivery and returns its receipt. |
| Two of three voters unavailable | Pending writes stay on the client disk. Wait can time out. Delivery resumes when quorum returns. |
| Local disk or queue capacity exhausted | Enqueue returns an error. The caller owns the event until admission succeeds. ErrFull identifies the configured payload limit. |

MaxPendingBytes defaults to 64 MiB of queued payload. Provision extra space
for database pages. Status reports pending bytes, the highest confirmed
sequence, the last acknowledging endpoint and the most recent delivery error.
A lost client disk can lose locally queued batches. A restore to a past cluster
snapshot also requires coordinated replay of later acknowledged events.

## Local qualification

Run `go test -race ./...` and `go vet ./...` in this module. To include
the disposable three-voter process tests, set PULSE_TEST_SERVER to the built
candidate, PULSE_TEST_OLD to the RC2 Linux binary, and PULSE_TEST_PREVIOUS to
the earlier receipt-capable RC3 binary. These opt-in tests use fresh directories
and loopback listeners starting at PULSE_TEST_PORT (default 21760). They stop
only processes they launch.

The same client can execute a read-only SQL query with
`result, err := client.Query(ctx, sql)`. It returns the complete JSON response
and retries temporary election or transport errors through another voter.
A new attempt obtains a fresh cluster read position. Query exposes no partial
result. The response budget is 16 MiB, and the credential must have read access.
