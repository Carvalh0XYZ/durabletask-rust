# Upstream compatibility

## Failure cases

- An empty override can lose its regional default. A later region change or
  a second normalization can change the audience on refresh. Preserve case,
  embedded equals signs and all but the final scope suffix.
- Reject whitespace, empty normalized audiences and embedded newlines before
  credential selection. Duplicate connection keys must use the last raw value.
- A client or worker can request the wrong scope, use the wrong credential,
  acquire at construction, send a bearer in anonymous mode, reuse an expired
  token or issue duplicate requests when callers race to refresh. A cancelled
  or failed request must leave the next caller able to refresh.

- An upstream checkout, archive or dependency change can silently move the baseline.
- A failed collection, missing package, skipped fixture, dynamic Go subtest,
  duplicate ID or unrun equivalent can make an incomplete run look green.
- Cargo can put an emulator test in a per-target output directory. A runner
  that only searches `debug/deps` can miss it or select a stale binary.
- Passing the upstream implementation alone says nothing about Rust.
- Entity normalization can change a case-sensitive key, use the wrong Unicode
  casing rule or lose an embedded separator. Go and Python differ on empty
  keys. A workflow ID can collide with an entity.
- Invalid JSON can enter as a non-string. State omitted by a query and missing
  application state have different meanings.
- A reuse policy can include an invalid or transient status, count duplicates
  twice or replace an instance the caller meant to protect.
- A client can send JSON null for absent input, override an unversioned workflow,
  lose custom status, or decode a missing instance as success.
- Events received while a timer is pending can be lost, delivered twice,
  consumed by the wrong waiter or change the replay clock too early.
  Reproduce the Go history with two signals before the timer fires.
- Long timers must not consume a new action ID after a previously recorded
  unsplit deadline. Zero and negative delays retain their exact deadlines.
  Reject a timestamp outside the protobuf range before scheduling a timer.

- A suspended Go turn can leak an unawaited activity. Redelivery must preserve
  caller fields and isolate tag overrides from the completion.
- A foreign selection case must fail before a local winner consumes a value.
  Dropped values must not remain in a drained buffer.
- A different send target, event name or kind must fail replay. A matching
  acknowledgement must prevent a second send. Keep untouched event bytes
  across rollover and suppress logging while history replays.
- A Python race leaves its losers scheduled. A late loser can fail the finished
  workflow, complete the next activity, or disappear before a later wait reads
  it. It can lose its nested join or raise an error that nobody awaits.
  A loser that retries during another call can take the action ID of that call
  or send its timer out of order. A decided workflow must not schedule a retry.
  An unscheduled task, a wrong result kind and a changed schedule must still
  stop replay, including after the decision.
- A rewind removes the schedule of a failed activity and keeps those of its
  siblings. Replay can take a kept schedule for the missing one. It must send
  only the missing activity, and later accept its new schedule out of order.
- A generic service marker can be taken for the next schedule or result.
- A worker can fail a healthy instance permanently. Only a recorded schedule
  that the Go SDK also rejects proves a code change. Abandon the delivery for
  an unexpected result, an unreadable record and a rewound or marked history.
- A workflow propagates SDK errors, so replay can report damaged history as a
  failure of the workflow. An unreadable record and a failure without details
  must reject the turn instead.
- A bad recorded clock can stop a workflow that never needs it, although the
  next clock is good. Only an SDK step that uses the clock rejects the turn: a
  timer, a retry delay, a wait with a limit and the ID of an entity request.
  `current_utc_datetime` and `new_uuid` return the error to the workflow.
- A Go history can hold a schedule without a version, from before activities
  inherited the workflow version, or a name in another case. Go accepts both.
  A stricter match abandons the same work item forever. An explicit empty or
  different version must still fail. Python names stay exact.
- An absent recorded version stands for the parent version of an activity, but
  for the worker default of a child. The wrong one abandons a healthy instance,
  or accepts a child whose version changed.
- One way to start a child can send another version than the next one. All of
  them send the version of the caller, or else the worker default, as Go does.
  A plain `Workflow` has its own version as the worker default. Python replay
  sends no version, as pinned Python does without a configured default.
- Before this rule, `call_with_retry` and a teardown child recorded the parent
  version, and `Scopes` recorded none. An absent version is still accepted. A
  recorded parent version that differs from the worker default is refused and
  can end the instance as failed. No deployed hub has such a history.
- Names that Go's `strings.EqualFold` treats as equal, such as µ and μ, can end
  a healthy instance. The folding follows the pinned Go with Unicode 15, not the
  Unicode version of Rust.
- An instance that continues in Rust can have another JSON text for the same
  input, another generated child ID or another computed deadline. Go and Python
  accept these schedules. A stricter match abandons the same work item forever.
  A changed ID, kind or name must still fail, and in Go also a changed version.
- A recorded entity call or signal can differ in target, operation, input or
  scheduled time. Go finds it by action ID and request ID, Python finds a signal
  by action ID and kind. A stricter match abandons a Go instance forever and
  ends a Python instance as failed. Another kind must still fail, and in Go
  another request ID. The owner and the members of a lock must not change.
- A recorded deadline can differ from the computed one. A long delay can then
  end after its first part, or take an action ID that history gives to another
  action. Follow the SDK that owns the protocol for each part of a delay.
- A failed child without details must reject the turn, as a failed activity does.
- A timer that loses to an event can lose its place to a retry timer from the
  same delivery. Its records can then reach the next call. The actions must be
  the same for each split of one history into deliveries.
- A Go race through `Scopes::when_any` also leaves its losers scheduled. A late
  activity, timer or awaited event can reject the finished workflow, or be
  taken for the schedule or the result of the next call. It can disappear
  before a later wait, become visible before its place in history, or change
  which of two losers finished first. A loser of a canceled scope or of a
  dropped `Scopes` can block later work.
- A workflow can start an activity, a child or an entity call and not wait for
  it. The result can reach a later wait, the next schedule or the finished
  workflow, and must not refuse the turn. It must not hide a result without a
  recorded start, a duplicate or another result kind. The Go and Python SDKs
  ignore those three. Rust gives the work item back.
- A loser can report while the workflow is suspended. It must cause no action
  before the resume. It must then settle in its recorded order and start a
  retry delay from its recorded clock.
- Teardown must not replace an earlier cancellation or deterministic failure.
  A lost acknowledgement must not cause a second settlement. Limit nested
  exception diagnostics without losing the last visible leaf or its notes.
- A panicked or rejected turn can end its instance and leave an entity locked. The lock can
  be a legacy `EventSent` marker that names several entities, a wait without a
  grant, or one of more unlocks than the completion can hold. A call, a signal
  or an ordinary event to an entity-shaped ID is not a lock. A release from
  another section must not hide a lock. A rewind owns no lock of the ended run.
- A failure can send the right number of unlocks for the wrong section. The entity
  ignores them and stays locked. A legacy call without an operation looks like
  a lock request and can replace the real section. A section that waits for a
  call releases its entity late, after the next section has requested it. The
  late release must not remove the lock of the next section.
- A reply does not prove that a legacy marker without a lock set was a call. A
  lock grant can have an object as its payload, and Python ignores it.
- A lock request can be behind an external payload reference. The locks are known
  only after the load. A lost workflow input can stop the load before it.
- Panic text can reach the scheduler, an observer or a log with client data.
- A schedule worker can take a registration whose name differs only in case and
  fail it for good. The exact name must still run at every version.
- A refreshed token that is not a valid header value can replace a valid token
  and fail every later call.
- A service category must not obscure the original gRPC status. Check the
  single-instance purge recursion default and a zero-deletion response.

## Values that replay takes from history

- Both SDKs use the computed child ID, not the recorded one. A result finds its
  child by action ID. A Python retry sends the first computed ID again. A Go
  retry computes a new ID from its own action.
- Both SDKs use the computed deadline of a delay. Neither reads the deadline of
  a `TimerCreated` record. This applies to timers, event waits and retry delays.
- A delay above the maximum timer interval has several parts. In Go, a part ends
  the delay if replay computed it as the last one, if its `TimerFired` deadline
  reaches the computed deadline, or if the clock does. The next part starts from
  the clock.
- In Python, a delay that needs one part ends when it fires. A longer one ends
  only when the recorded `TimerFired` deadline reaches the computed deadline.
  The next part starts from that recorded deadline. A last part that fires early
  therefore gets a successor. Compare whole microseconds, as Python does.
- An event wait and a retry use the interval that the executor sets for timers.
  This includes the retries of a Python group.

## Intended differences

- Go accepts a recorded entity call for a signal with the same request ID, and
  the reverse. Rust abandons both, because the first gets an answer that nobody
  awaits and the second waits for an answer that never comes.
- Go sends a nil event payload as empty text. Rust sends JSON `null`. A Go
  history with such an event therefore does not match, and Rust abandons it.
- The replay of the Go export orchestrations checks its entity calls with
  `EntityLocks`. It still compares the target, operation and input of a call.
- A scoped Go timer has one part. When the executor sets a shorter interval and
  history holds the first part of a split delay, Rust abandons the turn.
- `Context::python_call` accepts the result of a retry without a second schedule
  record, and the end of a retry delay without its timer record, as Python does.
  It then still sends the retry. The scheduler records each schedule before its
  result, so this applies only to a history that is not complete.
- `Context::python_call` without a timer limit does not split a retry delay. It
  ends the delay at the first firing, as Python does without a maximum interval.
- When a Python race loser with a retry policy fails after the workflow has
  decided, Python still sends a retry timer. Rust sends no timer, because the
  retry can no longer run. After `continue_as_new`, the final action of Rust
  therefore has the ID that Python gives to the timer.
- Rust checks the identity of each task result. It rejects a duplicate, an
  unknown task ID, a wrong result kind and a result without a schedule record.
  Python and Go ignore or accept some of these histories. Rust then returns an
  error, and the worker abandons the delivery. It never ends the instance as
  failed for this reason. A repeated result can therefore stop a Rust workflow
  that continues in Python or Go. After the decision, Rust also accepts a
  repeated loser result.
- Rust abandons a turn with an unreadable record, an unusable clock or a failure
  without details. Python and Go fail the instance for an unreadable record. Go
  uses a default clock and takes a failure without details for an empty result.
- A late retry of a group task follows Python. Rust accepts the result of the
  next attempt without its schedule record and still sends the queued action.
  The activity can then run once more than the workflow needs.
- Go sends the text of an executor panic to the scheduler. `Session` and
  `worker_completion` send a fixed message for each kind of work instead, for
  example `activity executor panicked`, because the text can hold client data.
  `SessionObserver::executor_error` gets the same message. Helpers that catch a
  panic inside a handler still return its text, as in Go: `Context::guarded`,
  `Context::finalize_go`, `ActivityHost::execute_checked`, scoped
  tasks and entity dispatch.
- Rust runs the panic hook of the process before the SDK catches a panic. The
  default hook writes the text and location to standard error. A host that
  handles client data must install its own hook with `std::panic::set_hook`
  before it starts a worker. The hook is also the only place to get the text.
- A panic of the host's own entity executor fails the whole batch, as in Go. The
  scheduler retries such a failure. While the panic continues, the entity stays
  unchanged and keeps its signals. Other work on the worker continues. A panic
  inside a registered entity handler fails only that operation.
- When a turn panics, or `Admission` rejects it for good because of its version
  or registration, the failure must release every known entity lock. If it
  cannot, Rust does not end the instance. It reports the problem and gives the
  item back after one second. A rejection has no executor error, so it goes to
  standard error and not to `SessionObserver`. Go ends the instance in both
  cases. It logs the unlocks that do not fit an oversized failure. Every worker
  here gives such an instance back after one second, because a lost unlock keeps
  the entity locked. A smaller result or a smaller critical section repairs it. For a version
  failure it sends no unlock and logs nothing about the locks.
- Go keeps one section for each entity and removes it at any unlock for that
  entity. Rust keeps each section until its own unlock. After a failure it can
  therefore send an unlock that the entity ignores, but it does not lose one.
  This includes each legacy call without an operation. These unlocks also count
  against the size limit of the completion. A legacy marker without a lock set
  names one entity. If it stands for a lock on several, Rust knows only that one.
- `Session` and `Admission` do not load payloads. If a legacy lock request is
  behind a reference, a rejection, or a panic outside `worker_completion`,
  cannot see it. The instance ends and the entity stays locked. Go does not
  release legacy locks at all.
- Managed identity supports virtual machines and the App Service endpoint. Go
  also supports Azure Arc, Azure Machine Learning, Cloud Shell and Service
  Fabric. Rust refuses these hosts. A `DefaultAzure` chain stops there, so that
  it does not use an identity that Go would not use.
- For managed identity, a host variable with an empty value counts as set. Go
  counts it as absent.
- The environment provider supports a client secret only. Go also supports a
  certificate and a user name with a password. A `DefaultAzure` chain stops when
  the environment selects one of these. When Go cannot read the certificate, it
  goes on to the next provider.
- A tenant selected for `DefaultAzure` must match the environment credential.
  The chain skips managed identity because the host selects its tenant. Use
  direct `ManagedIdentity` only if you trust the tenant of the host.
- An absent client secret or workload token file lets the chain continue.
  An invalid configured credential, including an empty secret or token file
  setting, stops the chain.
- The Azure CLI provider needs version 2.54 or later. Go also reads the local
  time that older versions return. The `AzureCLI` mode has no time limit of its
  own. Go stops the tool after 10 seconds, as Rust does in the chain.
- Azure PowerShell must return a token and an end time that are not empty. Go
  accepts empty values. On Windows, Rust starts PowerShell without `cmd.exe`.
- The browser sign-in uses the fixed paths of the authority. Go reads them from
  the discovery documents and checks an unknown authority with Microsoft. Rust
  therefore does not support AD FS for this sign-in.
- The browser listener compares the state first. It refuses a request without
  the correct state, a `GET` request and an unknown path, and then waits for the
  correct answer. Go reads an error before the state, and any of these requests
  ends its sign-in. The listener uses only `127.0.0.1`. Go uses `localhost`.
- Browser sign-in has a five-minute limit. The first request also has the Hello
  timeout (30 seconds by default). Increase it for slow sign-in. In Go, only
  the caller deadline ends sign-in.
- Errors contain a fixed reason. Go also includes the answer of the endpoint
  or the output of the tool.

## Emulator limits

- After a recursive termination, the pinned DTS emulator leaves a child
  orchestration in the running state. The Python originals wait for the root
  twice and do not check the child. `python_emulator` therefore proves the
  termination of the root only. `contract::recursive` checks the wire flag and
  `local_host` checks the children without a service.

## Azure sign-in failure cases

Managed identity:

- A user-assigned client ID can be lost, so that the system-assigned identity
  signs in instead. A system-assigned request can carry an empty client ID.
- The request can keep the `/.default` suffix, which the identity endpoint
  refuses, or omit the header that proves the caller is on the host.
- Construction can already send a request.
- A refused request can put the endpoint address, the client ID or the answer
  of the endpoint in the error.
- A host type without support can fall back to another endpoint.

Azure PowerShell and other developer tools:

- A tenant or scope can end a quoted argument and add a command.
- The command can get the scope instead of the resource, or lose the tenant.
- The tool can be absent, hang, leave a child that holds the output open, end
  with an error or write an answer without a token or end.
- An error can contain the output of the tool, and so a token or an account.

`DefaultAzure`:

- The order can change, or an invalid `AZURE_TOKEN_CREDENTIALS` can select all
  providers. Both can sign in with an identity that nobody intended.
- A refused sign-in can go on to the next provider. An absent provider can stop
  the search. A certificate that this SDK cannot use can be skipped in silence.
- A host without a metadata service can wait more than a minute. A proxy or a
  container host can answer in place of that service.
- Two callers can search at the same time and keep different providers. A later
  failure can move the client to another identity.
- The explicit authority can be lost, or a constructor error can be hidden.

Browser sign-in:

- Another page on the computer can send a forged answer or end the sign-in. The
  answer can be read before its state is compared, or be accepted two times.
- An idle connection, an oversized request or an absent user can block forever.
- The code can be redeemed without the matching verifier or redirect address,
  or at an authority without HTTPS.
- An error description, a code or a token can appear in an error or on the page.
- An expired token can open a new window although a refresh token is available.
  A second account can get the tokens of the first.

## Reproduce the inventory

From the SDK root, run the following commands with uv and Python 3.14.
Collection imports the pinned test modules. Use a clean environment and an
isolated Azurite instance on loopback port 10000 for the upstream storage probes.

```fish
uv run --no-project --python 3.14 parity/discover.py
uv run --no-project --python 3.14 parity/report.py
```

The collector verifies both Microsoft archive digests in `sources.json` before
extracting either source tree into `target/upstream`. The licenses are in
`../licenses`. Compare the regenerated text files under `target/parity` with
`catalog/` when updating pins. Review each added and removed case before
changing a catalog. Collection includes 2,373 pytest node IDs with parameter
values. The additional activity sequence module runs a service sample on
import. It stays in the inventory as a separate, unexecuted case.

Go has 1,165 test declarations and one fuzz target. The analyzer's testdata
fixture is source input to a Go analyzer. It has no runnable package. The 455
subtest sites are locations, not an estimate of runtime case counts. The 19
benchmarks have a separate catalog. Only observed Go runtime IDs expand the
inventory. Both deterministic fuzz seeds and all other provisional subtest
mappings must appear in the Go JSON stream in CI.

## Read the evidence

The release parity workflow runs `parity/ci.sh` on `main` for package manifest changes or by manual dispatch. The Go baseline
runs the original tests in all three modules with Go 1.26.0, a local emulator
and local blob storage. The test containers share a loopback-only network
after dependencies download. Two opt-in profiles have explicit skip reasons
in `report.py`. The separate samples run uses its own emulator hub, Azurite and a trace
collector. The continue-as-new batching experiment needs separate admission.

The Go runner executes one package at a time with `-p=1 -count=1`. This
removes competition between package tests without changing concurrency
inside the tested worker. The original deadlines still apply. A failed Go
process, a failed event or a malformed stream fails the job.

For a failure, open `go-failures.jsonl` in the parity artifact. The one-based
`event` field points to a row of `go-events.jsonl` across all three modules.
Look up that row's package in the pinned Go tree. Each site contains a test
file basename, line and assertion category derived from the verified source.
The filter retains at most four distinct sites per failed test. Empty sites
mean no recognized assertion was observed. A location is a hint, since test
output can claim any location. No output text or assertion values are copied.
To check the filter after source discovery, run
`uv run --no-project --python 3.14 parity/check_go_events.py`. This uses
synthetic events and does not launch the upstream tests.

The Python adapter executes the original synchronous DTS orchestration module
with a loopback Rust client bridge and a Python worker. Python supplies the
workflow functions and decodes returned protobuf state. Those results measure
client interoperability only. The separate emulator proof exercises both
directions. Neither result automatically credits a Rust equivalent.

CI builds the Rust scheduler, orchestration, entity, schedule, payload and
history export tests with `emulator-tests`. The runner reads Cargo's JSON
artifact records and checks all six executables before starting a hub.
Check both Cargo layouts and invalid records offline with this command.

```fish
uv run --no-project --python 3.14 parity/check_emulator_artifacts.py
```

Each binary shares a fresh DTS emulator's network namespace.
Storage tests also use a private Azurite
process with a new key for each run. The runner checks service readiness,
uses one test thread and removes the containers on exit. Missing binaries,
failed readiness and timeouts fail the job.

Each reviewed Python module that supports DTS emulation runs in a new
interpreter against a separate emulator. It loads the pinned Microsoft
client and worker. The storage tests use the CI job's loopback Azurite.
The runner writes `python-emulator.json`. The `python_baseline` summary
includes those originals and the offline results. The `python_emulator`
count is the service subset. The Rust client interoperability run uses
another hub and has its own report.

The `python-oracle` feature compares typed Rust results with history,
grouped exception traces and validated orders from the pinned Python SDK.
Each Microsoft example has its own import context because both define
`src.workflows`. Missing sample files fail the comparison. Ordinary Cargo
tests need no Python setup. These proofs leave managed identity, hosted
Functions and business workloads unqualified.

Read `target/parity/summary.json`, `go-cases.json` and `python-cases.json`.
Each row reports an exact source ID. A Rust pass requires an explicit entry
in `equivalents.json` or `profiles.json` and a pass for each required check. A missing or ignored equivalent
counts as skipped. Cases without a mapping remain unmapped unless a documented
language-only rule in `exclusions.json` applies. Go baseline and Python adapter
outcomes have separate fields. The summary also lists provisional IDs.

CI fails on collection errors, catalog drift, missing Go packages or cases,
unknown mappings, unexpected skips, failing originals and missing or failing
mapped checks. The discovery gate permits visible unmapped cases.
The `release_scope` counts individual applicable cases outside Azure Functions.
It omits both the passing and the outstanding Functions cases. The report
shows these separately in `deferred_functions`. The full inventory and managed
qualification remain separate from the release parity result.

The [group mappings](profiles.json) require every listed Rust result.
The Go scheduler cookie test runs its subtests in a child process. Its one
visible result requires TLS, origin, explicit port, retry, reconnect, stream,
caller precedence and failed or empty credential checks. Rust accepts one
provider per read. Go-specific interceptor and last-option syntax has no
direct Rust equivalent.

The [sample profile](../examples/catalog/README.md) also requires the upstream
emulator commands to finish with matching receipts. CI keeps the managed
commands separate. Functions host cases remain deferred.

`report.py --require-complete` rejects incomplete coverage.
The [managed proof guide](../docs/managed-proof.md) uses synthetic workflows.
CI skips the opt-in Go same-batch experiment. The Rust equivalent abandons
the timer lease directly to check service batching and ordered carryover.
Worker shutdown during abandonment requires a separate check. CI leaves managed qualification pending for the revision under
test. These results do not authorize a workflow migration.

## Buffered history failure cases

- A history request can return an earlier execution, mixed execution IDs,
  a missing execution ID or no start event for a pinned execution.
- A count or byte limit can be exceeded inside a chunk. Reject the first
  offending event before checking later execution IDs or returning any data.
- Negative and excessive limits must fail before opening the stream.

## Metadata failure cases

- Context keys can overwrite a user tag with the same name or leak reserved
  metadata to a caller. Reject an invalid batch before changing any tags.
- Empty maps must not add an encoding marker. Empty values must survive.
- Old histories have no encoding marker. Decode their plain fields, excluding
  reserved tags, and keep a decoded map independent from the source.

## Purge failure cases

- A single instance request can accidentally select a filter, target entities,
  lose the recursive default or ignore an explicit false value.
- A response can drop the deletion count or conflate absent completion with
  false. A transport error must not become an empty success.
- A filtered request can truncate fractions of a second, send a zero timeout
  when the caller omitted it, or dispatch an invalid duration.

## State decoding failure cases

- Missing payloads must stay absent when the caller asks for a typed value.
- Input, output and custom status can be swapped or decoded with the wrong
  type. Preserve custom deserialization, primitives and raw JSON objects.
- Invalid JSON and incompatible shapes must return a decode error.

## Go dependency failure cases

- A private agent can reach GitHub while the public Go proxy returns EOF.
  Distinguish acquisition failures from missing runtime subtests.
- A vanity import path can map to a submodule tag, a repository tag or a
  pseudo-version commit. Never accept a source with the wrong module path,
  a changed archive checksum, a missing checksum or an unknown mapping.
- Exclude nested Go modules and symlinks from source archives. Submodules
  inherit a repository license when they have no license of their own.
- Keep the upstream manifests read-only. Download before entering the
  loopback-only test network. Retain native Go checksum verification.

The private agent downloads GitHub modules directly through Go. For modules
whose import paths use other domains, `go_source.py` downloads source archives
from the publishers' GitHub repositories and prepares a file proxy in
`target/go-proxy`. It verifies the Go module and file hashes against the
pinned upstream manifests before writing each entry. The dependency container
uses the configured HTTP proxy variables, when present, and runs
`go mod download` and `go mod verify` against read-only sources.
The original tests run in separate containers with `GOPROXY=off` and only
loopback connectivity. No credentials or proxy settings are forwarded from
the download step to the tests.

## gRPC resilience failure cases

- A wait deadline can count as a lost channel. An application failure can
  trigger reconnect. Preserve distinct client and worker classifications.
- Consecutive failures can wrap, race across callers, trip a disabled threshold
  or carry over after success. Run the upstream eight-thread case in CI.
- Reject invalid configuration before opening a stream. An idle timeout of
  zero disables the idle check. Keep the handshake timeout positive.
- Unbounded exponential backoff can overflow on long outages. Preserve the
  cap for attempts 10 and 1,000 with a full-scale jitter sample.
- Distinguish an idle stream from a clean close before or after the first
  message. Never replay a side-effecting RPC after an uncertain outcome.

## Original Python baseline failure cases

- A missed node ID, a fixture error, or a skipped original case must fail CI.
- A Python SDK pass must never grant a Rust pass. Record original Python,
  Rust-client interoperability and Rust equivalent results independently.
- Execute only reviewed offline modules in the baseline. Keep emulator
  modules in their own isolated harness.

## Client recovery failure cases

- A successful call, a rejected application request or a caller's long-poll
  timeout must clear an earlier outage. Preserve the original status or a
  typed wait timeout as appropriate.
- Replacement must preserve endpoint, TLS and hub settings and must never
  resend the triggering operation. Ignore repeat replacement requests during
  cooldown. Cloned clients must not lose their live channels during replacement.
- Tonic drops channel handles by reference count. The Python timer-based
  retirement assertions are still unmapped.

CI runs the mapped original tests from reviewed offline modules using
`python_baseline.py` and the pinned Microsoft source tree with locked dependencies. It copies the
pinned test bodies into a temporary import root and selects exact pytest
node IDs. The original outcomes appear in `python-original.json`, the
`baseline` field on Python rows and the `python_baseline` summary.
A local run may specify exact node IDs for focused diagnostics. A partial
run fails the CI gate. The Rust-client adapter has a separate report and
continues to use only the isolated emulator.

Go can request an earlier manifest while computing its dependency graph.
Scan all three upstream checksum files, including transitive entries and
single-line require directives. If only the manifest is pinned, fetch the
publisher's exact go.mod and verify its h1. Do not prepare an archive or
version metadata for that version. Fail if checksum files disagree.

## Failure details

Go cause lookup walks the chain and compares exact type names. Python string
matching checks one frame and accepts unqualified names. The native diagnostic
provider retains the original error if a property callback fails or returns an
invalid shape. Tests check a protobuf round trip with nested properties,
independent retry flags and the identity of the original argument error.
Python classes and traceback formatting, cyclic Go pointers and integration
of custom property callbacks into the worker remain unmapped.

## History export

Compare ordered JSON after a protobuf round trip. Missing values, encoded
payloads, nested failure details, lock order and trace fields must survive
export. Check that changes to the exported data cannot change the event.
Serialize the event directly for field order. The owned dictionary sorts
keys. Timestamps use UTC with microsecond precision. Nested state
uses protobuf JSON names, timestamps and enum values. Additional JSON fields
are for export only. Reject collisions with exported state keys and invalid
numeric values. Naive history times and mixed Python object graphs remain
unmapped. See the exclusion file for Python-specific container behavior.
## Filter failure cases

- A default protobuf subscription accepts every name. A generated registry filter must not make a worker accept a missing activity or entity kind. Keep the worker's reject-all sentinel and explicit name and version checks.
- Strict matching must propagate a nonempty version to both orchestrations and activities. Current-or-older and unrestricted matching must let the worker decide. Legacy names can have no version.
- An entity filter must reject empty names and embedded separators and lowercase valid names. Activity and orchestration names retain their case.
- Wire conversion must preserve version order, unversioned registrations and separate kinds. Decode protobuf bytes to check the actual values. Python's dynamic worker reconfiguration stays out of this slice.

## Rewind and Go failure conversion

- Rewind must preserve successful siblings, child creation records, timers
  and audit reasons. Remove failed activity schedules even if the failure
  arrives in a later turn. Keep the original history intact. The caller
  supplies a fresh execution ID. The worker does not dispatch rewinds.
  Retained retry timers can cause a replay mismatch, as in Python.
- Preserve durable error classification across wrappers and joined causes.
  Retain secondary branches and time offsets. Apply Go property limits
  across the chain in sorted order and report truncation once. These
  limits do not apply to Python error projections.

## Task policy and schedule model checks

- A canceled or non-retriable task must bypass the retry handler. An
  underflow must not turn a positive delay into the stop signal. Permit a
  delay exactly at the deadline. Keep the caller's retry options intact.
  Policy calculations use history timestamps. The scheduling loop remains
  responsible for enforcing attempt limits.
- Compare versions as Go numeric components only when both inputs parse.
  Mixed text and numbers use pairwise lexical comparison. Never use this
  comparator to sort a mixed list or infer Python version compatibility.
- Schedule creation and updates round fractional seconds to microseconds
  once. Reject values below one second after rounding. Keep timezone offsets
  and encoded JSON inputs on round trip. Read legacy field names and write
  the dashboard format. A missing execution token requires fresh randomness.
  Create, refresh and load such states outside deterministic replay.
  These models do not register scheduled work or enable a worker capability.

## History readers and export models

- Keep event IDs separate from timer IDs. Fill missing entity parents from
  the current execution only. Skip the converter for an absent payload,
  preserve conversion errors and separate user tags from context fields.
- Reject invalid windows, nonterminal statuses and unsupported state
  schemas. Preserve cursors and failures across JSON round trips. Store
  runtime statuses as protobuf ordinals while accepting legacy names.
  No storage connection or export job runs in these model checks.
- The schedule and export originals share the filename `test_models.py`.
  Pytest imports them by path to avoid module collisions.

## Retry options and replay failure cases

- Mutating caller options after capture must not change either activity or
  child orchestration settings. Keep the concurrent writer check in CI.
- Capture the first attempt time once. A failure 55 seconds into a minute
  cannot schedule a ten-second timer. Stop on the final allowed attempt
  before consulting the retry handler.
- A lost response can move a failure from new to committed history. Emit
  exactly the same timer and ID on redelivery. Suppress replay metrics.
  A committed timer can have no deadline or another one. Go ignores it, so the
  computed deadline applies. A firing for another timer ID must still fail.
- Compare decreasing, increasing, capped and one-nanosecond delays for both
  task kinds. Keep child instance IDs tied to the action sequence. Reject
  mismatched task outcomes. Replay the final completion
  from committed history and compare the exact encoded result.

## Scope and refresh evidence

The scheduler matrix contains 27 audience cases and 17 authentication and
constructor combinations per case. Each of the 459 leaves checks both roles.
Its 271 group IDs remain in the exact inventory. The submillisecond replay
group likewise has eight leaves and one parent. Count observed Go IDs with
descendants separately so group names do not inflate leaf counts. A slash
inside a test name only creates a group when that prefix is itself an observed ID.

Use synthetic providers and Unix clocks. Validate both lazy acquisition and
coordinated refresh. These checks do not exercise managed identity, TLS
reconnection, the compatibility listener or Python sandbox constructors.
The Rust adapter accepts a caller-supplied factory for named authentication
modes. Provider-specific connection keys, Go background refresh and retry
backoff remain outside this matrix.

## Consumer and module checks

The CI job packages the local crate, extracts it outside the SDK workspace
and builds the quickstart as a path dependency with a separate lockfile.
The emulator requires both a seven-word result and the specific failure
from a blank input. Inspect `consumer.sha256`, `consumer-tree.txt` and
`consumer.lock` in the parity artifact and `consumer` in the interop report.

The query tests cover opaque cursors, sparse tag scans and partial failures.
The schedule transport checks operation envelopes and filtered pagination.
Entity tests dispatch inline batches and check rollback and routing. Payload
tests use injected stores to check byte limits, reference integrity and
partial failures. These tests do not establish automatic storage integration,
scheduler-backed entity execution or recurrence by themselves. The separate
`scheduleproof` hub verifies direct recurrence using actual DTS work streams. The entity and
rewind workers use scripted loopback gRPC for routing, replacement history
and settlement checks. Workflow context tests replay synthetic history.
None of these checks establishes end-to-end service coverage. The [API inventory](API.md)
describes the remaining service checks.

## Worker lifecycle and management failure cases

- Stop before opening, during an idle read, during delivery or during an
  acknowledgement. Never lose an admitted delivery or settle it twice.
  Abandon a delivery that races with shutdown. Preserve all RPC errors.
- Never advertise streaming without loading complete history before replay.
  Keep execution identity, new events and the original completion token.
  Reject partial, oversized or stalled reads. Bound the final encoded response
  and preserve lock releases when replacing an oversized completion.
- Keep the workflow worker's default name, kind and version filters. Never
  enable entity delivery just because a lock helper is available.
- Distinguish an accepted rewind from completed recovery. Validate requests
  before sending. Keep the original transport cause on rejection.
- Detect repeated entity cursors, partial cleanup, overflow and cancellation.
  Never conflate a deleted export generation with a replacement job.

## Rewind worker failure cases

- A terminal request must carry exactly a turn start and rewind marker.
  Reject incomplete streams, malformed history, duplicate starts, mismatched
  execution identity and incompatible registrations before any user code.
- A handled operation failure, a later durable action or a worker-released
  entity lock can make a rewrite unsafe. Report a bounded failure without
  a replacement or a second unlock.
- A redelivery needs a fresh execution ID. Preserve prior successful effects,
  retarget the parent when supplied and reissue only the failed operation.
  A later wake-up is ordinary replay, even with a retained rewind marker.
- Complete or abandon the original delivery once. Do not abandon again after
  an uncertain completion. Preserve the completion token and enforce bounds.
- The loopback gRPC fixture scripts scheduler responses. It verifies SDK
  transport and decisions only. It cannot establish scheduler persistence,
  recursive recovery or managed service compatibility.

- A child result must reference an outstanding child creation. Reject a
  child result for an activity ID, a second result or a reused schedule ID.
  A failed child retains its creation for scheduler-managed recovery.

## Go history export entity failure cases

- Reject malformed creation, invalid windows and mismatched job IDs before
  writing state or signaling Run. Never replace an active job. On recreation
  preserve creation time, reset progress and issue a fresh generation.
- Route a run to the stored driver ID with an explicit empty version. Never
  derive a missing ID. A delayed signal or mutation must not revive a deleted
  job or affect a replacement generation, even if either token is absent.
- Reject malformed inputs, negative or overflowing counters, simultaneous
  failure and checkpoint, and invalid transitions without partial effects.
  Bound failure summaries and preserve the cursor on a retry.
- Reads must not rewrite state. Deletion of corrupt state can return only a
  verified generation ID. Check overlapping job IDs and malformed tokens.
- Exercise these operations through protobuf entity batches. These checks do
  not run a scheduler, export orchestration, activity or storage service.

## Go schedule timing failure cases

- A stored next run wins even when overdue. Without one, honor a future
  start, run immediately only on the first late start when configured,
  then advance strictly to the next boundary. Prefer start over creation
  time and the supplied clock. Treat Go year one at midnight as absent.
- A signed 64-bit nanosecond difference can overflow for ancient anchors.
  Keep a 100 ns phase over millennia, reject times after the last .NET tick
  and reject short intervals when a boundary must be calculated.
- Keep tick precision distinct from the Python model. Reject malformed spans,
  excess precision and durations outside the Go range before sending create
  or update. A Python request must still use its native numeric interval.
- Go creation omits a zero timestamp but retains a one-tick start, the final
  .NET tick and quoted JSON on Unicode IDs. An explicit zero on update must
  survive as a reset. Never truncate a caller-supplied instant to microseconds.

## Go reference failure cases

- The event filter must retain every existing test, package and build outcome
  in order. A failing assertion is still a failure, even without a location.
  Interleaved packages, repeated names and later passes cannot inherit a site.
- No Go output, assertion arguments, error text, directories, stack traces or
  CI commands can reach diagnostics. Reject off-tree and cross-package paths,
  nonexistent sites and malformed input. Never open a file named by a test.
- Bound per-test evidence, discard passing output and preserve event numbers
  across all three modules. Keep one original execution and the existing
  timeouts, skip rules and missing-result checks.

## Recurring schedule entity failure cases

- An overdue signal must start one instance for its saved deadline, skip missed
  intervals and schedule the next boundary. Early signals cannot start work.
- Old run and retirement tokens must not affect replacement schedules. A run
  after deletion cannot restore state. Pause invalidates the old timer.
- Empty patches preserve the token and deadline. Timing changes invalidate
  the deadline. Invalid patches and unknown options must fail
  atomically without dropping input, metadata or a previously queued action.
- Direct starts preserve raw input, version and explicit IDs. Generated IDs
  use the deadline in UTC with seven fractional digits.

## Schedule wrapper failure cases

- A schedule with tags, context fields or retries starts the target directly
  and silently loses the option. A schedule without them starts the wrapper
  and changes the identity of an existing direct start.
- The wrapper start inherits the default application version. No unversioned
  system worker then receives it. The default version must reach the target.
- A redelivered run starts a second wrapper, or sends a different request
  under the same wrapper ID.
- An omitted map on update clears stored values. An explicit empty map does
  not clear them. A metadata change resets the saved deadline.
- An equivalent retry policy with omitted defaults rotates the token and
  signals a second run.
- A fixed target ID combined with retries makes each attempt collide with the
  first. A reserved derived ID blocks a retrying schedule that never uses it.
- An empty or reserved key overwrites Durable Task metadata. An invalid update
  leaves partial state, or reaches the client without its validation type.
- The child gets the wrapper version, a second JSON encoding of its input, or
  an input wrapper when the schedule has no input.
- A user tag and a context field with one name collide. Metadata on the
  wrapper start does not reach the child, or replaces an explicit value.
- A single attempt loses the scheduled instance ID. A retry reuses an ID.
- A retry loses tags, input or version. The delay ignores the maximum
  interval, or the timeout restarts at each failure.
- A nonretriable or exhausted failure loses its type and properties, names
  the wrong attempt, or starts one more child.
- A finished wrapper reports a JSON null where Go omits the result.
- Target output that is not JSON fails a run that succeeded.
- Redelivery repeats a committed child. Another child's result completes it.
- An unknown request option, a missing target ID, a reserved target or a
  versioned wrapper request runs with changed delivery semantics.
- The Python worker protocol has no such options. Sending them loses them.
- A retry predicate, a nonfinite multiplier or a sub-tick interval cannot
  survive storage. Accepting one changes the policy without notice.
- Reading and writing dashboard state drops the options of a Go schedule.

## Suspension and termination replay failure cases

- Replay does not know the event. It abandons the turn, and each redelivery
  blocks the stream again.
- Termination during suspension waits for a resume that never arrives.
- A failure or completion in the same turn outranks termination, or both
  terminal decisions reach the service. Two actions share one ID.
- A suspended workflow sends work. A resume loses a held event, applies it
  with a later clock, or needs one resume for each repeated suspend.
- A marker with an explicit empty version does not match an unversioned call.

## History export worker failure cases

- An empty, wildcard or missing version filter takes application work. Name
  all five system tasks and send an explicit empty version.
- The service delivers a versioned, renamed or foreign item in spite of the
  filter. Abandon it once, through the RPC for its kind, before any effect.
- An item has no completion token, or a registration is missing. A job then
  stops partway without an error.
- Withheld history reaches replay incomplete and repeats sends or exports.
- A failed write settles as success, hides its cause or becomes permanent.
- A retry reuses a consumed history stream. One export's execution ID or a
  missing event or byte limit affects the next export.
- An oversized listing is refused and redelivered without end.
- An unknown acknowledgement is settled again or abandoned.
- A stop during an upload drops the lease, publishes partial bytes or admits
  another item.
- Inconsistent history produces a completion instead of an abandonment.
- Failed management reads replace the channel that owns the leases.

These checks use a loopback scheduler. They do not prove DTS filters, leases
or a production store.

## Schedule operation orchestration failure cases

- Replay must reproduce the call ID, target, operation and serialized input.
  A committed call without a reply must wait without sending again. Reject a
  changed marker, an unrelated reply and a versioned system request.
- An empty operation must return the Go validation type. Do not let the
  schedule worker send requests to unrelated entities. Preserve entity
  failure properties so the caller can distinguish invalid transitions.
- A scheduler proof requires two distinct completed targets with the original
  input, followed by a persisted pause and deletion on an isolated hub.
  A replay response or local entity batch cannot establish that evidence.
