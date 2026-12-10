# Capture and verify a real SVM transaction

`replay_transaction` verifies a downloaded transaction against an independent
RPC simulation. It uses the Agave SVM and the pinned `aeyakovenko/sbpf` fork
selected by the development workspace's Cargo patch.

The lazy lean JIT is enabled by default. Set `SBPF_JIT_BACKEND=agave` for the
stock compiler or `SBPF_JIT_BACKEND=lean` for eager compilation. Set the
override before starting the process and run each comparison separately.
`--measure-jit PROGRAM` counts the selected program's VM execution, including
JIT dispatch, instruction-meter settlement, and nested calls.

Capture a successful legacy or v0 transaction that actually invokes pAMM:

```sh
python3 scripts/capture_svm_replay.py SIGNATURE \
  --rpc http://127.0.0.1:8899 \
  --output target/svm-replays/FIXTURE
```

The transaction is downloaded from the public mainnet RPC by default.
`--transaction-rpc` changes that endpoint, and `--program` selects another
program. The output directory must be new.

The capture downloads transaction accounts, lookup tables, program-data
accounts, sysvars, and active features. It batches the final account requests,
feature requests, and simulation, then requires every response to identify the
same frozen finalized bank. A capture spanning different banks is retried up
to three times. The saved reference includes every transaction account's full
post-state, logs, return data, and compute usage. `sha256.json` records the
captured files' hashes.

The simulation uses the original instruction data and replaces the recent
blockhash, allowing an older transaction to execute against the captured bank.
This is a new reference execution against downloaded mainnet state. It is not
a claim that current accounts reproduce the original transaction's historical
pre-state. Both the original transaction slot and reference bank slot are
recorded.

Build and verify:

```sh
RUSTFLAGS='-C debuginfo=2 -C force-frame-pointers=yes' \
  cargo build --manifest-path dev-bins/Cargo.toml \
  -p agave-conformance --example replay_transaction \
  --profile release-with-debug --target-dir target --locked

target/release-with-debug/examples/replay_transaction target/svm-replays/FIXTURE
```

The verifier authenticates the original signed transaction before applying the
reference blockhash. It loads the captured programs and feature configuration,
executes the message, and requires matching success, CU, complete logs, return
bytes, and every transaction account's lamports, owner, executable flag, and
data bytes. Any mismatch exits unsuccessfully. Results are written to
`verification.json` and `actual-logs.txt`.

The SVM starts after the captured fee has been debited from the payer, matching
production message entry. Bank acceptance checks and fee calculation are not
part of this runner. Lookup tables are resolved from captured account data.

Historical reconstructions can declare `prestate_complete: false` and supply
only the on-chain balance/token metadata as an oracle. Such a match is weaker
than verification against a complete captured post-state. The result retains
that distinction.

Add `--iterations 4096 --batch-size 32` to time prepared message execution.
The runner verifies the reference with logs enabled before timing, compiles
programs once, and caches the runtime environment and sysvars. Each batch gets
fresh transaction contexts backed by shared copies of the captured input
accounts. Context creation, fixture reset, and result extraction are outside
the timed interval. The interval includes `InvokeContext` creation, all
top-level instructions and their nested calls, and invocation cleanup.

Timed execution defaults to log collection disabled, matching replay without
transaction-history recording. `--record-logs` includes log collection. Every
timed execution's CU, return data, and complete account state must match the
verified reference; logged runs also compare logs. Verification happens after
counting stops. Incomplete historical reconstructions cannot be timed.

Use grouped user-space perf counters:

```sh
python3 scripts/bench_svm_replay.py target/svm-replays/FIXTURE \
  --output target/svm-replay-results/RUN --iterations 4096 --repeat 3 --cpu 18
```

On Zen 5, add `--cache-breakdown` to collect separate instruction/data L2
misses. `--record-logs` and `--batch-size` are also accepted. The output
directory must be new. The driver checks fixture hashes, records the binary
hash, and requires counters to run at least 99.9% of enabled time. It gates
counts around each prepared execution batch with perf control FIFOs, leaving
compilation, state reset, and output checks outside the counter interval.
Counter ratios are calculated from summed counts across trials. Raw events,
commands, per-trial results, and aggregate results are preserved.

Add `--save-jit` to save each loaded program's generated code and byte count
under each trial's `jit` directory. The runner also writes a perf map for those
code ranges. For a standalone run, use `--jit-output DIRECTORY` directly.
The export includes `.pc.bin` (little-endian u32 native offsets indexed by
guest instruction slot), `.sbpf.bin` (loaded guest text), and the JIT base
address and sBPF version in `programs.json`. The lean backends do not expose
guest-to-native offsets, so their `.pc.bin` files are empty. With
`SBPF_JIT_BACKEND=agave`, these files map sampled native addresses back to guest
instructions. Mask the offset's high bit and exclude entries pointing before
the first guest instruction, such as LDDW continuation slots that point to a
shared exception stub.
Lazy native code is generated during execution and is not exported by this
runner. Use `SBPF_JIT_BACKEND=lean` or `SBPF_JIT_BACKEND=agave` for native code
exports.
Compilation and these exports happen before verification and timing. Program
padding remains randomized, so compare sizes across trials. Use `--binary`
with preserved executables when alternating between build configurations.

These measurements cover SVM message execution. Bank acceptance, account
loading, fees, commit, and fixture bookkeeping are outside the interval.
Single-fixture replay also has more stable code, accounts, and branches than
the validator's changing transaction mix. Compare the resulting IPC and miss
rates with production before treating a replay win as a mainnet win.
