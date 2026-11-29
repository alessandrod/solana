# 10xbetter

Live Agave and Firedancer slot durations: new log lines → forwarder → Netlify Server → browser.
Requires Node.js 24.2+ and GNU `tail` on the validator machine.

## Run locally

```sh
cd 10xbetter
npm ci
export INGEST_TOKEN='your-random-secret'
npm start
```

Open http://localhost:3000. In another terminal, using the same secret:

```sh
cd 10xbetter
export INGEST_TOKEN='your-random-secret'
npm run forward -- --log /path/to/agave.log --url http://localhost:3000
```

The forwarder reads only new `datapoint: replay-slot-stats` records containing
`slot=…i` and `replay_us=…i`. Missing durations are skipped, including leader
slots without blockstore replay. Durations stay in microseconds until displayed.

## Deploy to Netlify

Create a Netlify project from `alessandrod/10xbetter`, leaving the **base directory
empty**. When deploying from the Agave repository, set the base directory to
`10xbetter` instead.
The included configuration publishes `public/`, selects Node.js 24, and limits
the server to one instance. Set `INGEST_TOKEN` as a secret environment variable
with the **Functions** scope, then deploy. Netlify Server is currently in Early
Access and requires a supported credit-based plan.

Alternatively, from this directory use Netlify CLI 27.17.0 or later:

```sh
npx netlify-cli@27.17.0 deploy --build
```

Run the forwarder beside Agave with `--url https://your-site.netlify.app` and the
same secret. The browser receives public, read-only WebSocket updates; the
ingestion endpoint requires the secret. Never put the secret in the page or URL.

## Live-only behavior

- Startup and every reconnect follow the current end of the log.
- Values produced while disconnected are discarded. There is no resend queue.
- New viewers receive only future samples. The server stores no history.
- The page retains its latest 18 received rows, clearing them on reconnect.
- Pausing drops incoming values; resuming starts fresh.
- Slow viewers are disconnected rather than accumulating queued samples.
- Agave and Firedancer results for the same slot share one row. Missing results
  stay empty rather than appearing as zero-duration executions.

## Firedancer

The [timing patch](firedancer/replay-timing.patch) targets Firedancer revision
`46767cf6dad10b05891428a2d853fca546de0ddb`. Apply it in the Firedancer checkout,
build, and run the scheduler regression tests before installing the binary:

```sh
patch -p1 < /path/to/10xbetter/firedancer/replay-timing.patch
make -j8 firedancer build/native/gcc/13.3.0/unit-test/test_sched
build/native/gcc/13.3.0/unit-test/test_sched
```

Adjust the build output path for the compiler used on the node. The patch adds
one INFO log record per completed replayed block, excluding leader blocks and
the initial snapshot block. Its `replay_us` sums foreground replay work
(FEC store access and parsing, scheduling, worker-result handling, and completion)
and exposed worker waits. These waits include the final drain and intervals
where the next FEC is already queued but capacity or execution-notification pacing
blocks ingestion. Worker time is excluded only while waiting for more input;
waiting for replay to accept ready input is counted. Overlapping foreground work
and worker waits are counted once. Input queued for another bank is not charged
to the current bank.
Bank preparation remains included.

This follows Agave's convention of counting replay calls and their blocking
completion tail, rather than all asynchronous execution. The clients still have
different internal phase boundaries; this is not a sum of worker CPU time.

The scheduler regression uses a real serialized block split across two FEC sets
and real PoH tasks. It checks foreground accumulation, exclusion of waits with a
worker in flight while input is absent, inclusion of a ready-input stall and the
final drain, caller-side store access, overlap accounting, and a stable counter
after completion. Timing state adds 32 bytes per scheduler bank compared
with the unpatched layout (64 KiB for 2,048 banks).

After restarting Firedancer with the patched binary, run the publisher beside it:

```sh
npm run forward -- --client firedancer \
  --log /home/sol/logs/firedancer.log \
  --url https://10xbetter.netlify.app
```

Use the same `INGEST_TOKEN` as the Agave publisher. The default client remains
`agave`, so existing publisher commands continue to work.

For Snappie on **mainnet**, add its full validator key to the existing trusted
snapshot peers, keeping `allow_any = false`:

```toml
[snapshots.sources.gossip]
allow_any = false
allow_list = ["snappieAMus13pmFwd8aDPKDHTTVYWo6y41zSpasU8L"]
```

Append that key to any existing allow-list instead of replacing the other peers.
Setup and download options: <https://snappie.sh/>.

Run the parser and end-to-end checks with `npm test`.
