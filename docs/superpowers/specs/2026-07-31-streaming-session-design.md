# Streaming agent session

Date: 2026-07-31
Status: approved for planning
Stage: two of two. Stage one is
[the synchronous agent tool loop](2026-07-31-otp-tool-loop-design.md).

## Scope

An owner-linked `GenServer` session that runs the same agent conversation
as stage one, but streams it: token deltas as the model produces them, lifecycle events
as tools are called and answered, cancellation, and a request deadline. One session
serves one owner — typically one LiveView tab.

Stage one's `Anthropix.Agent.chat/3` keeps its blocking API and its behaviour unchanged.

### What this stage is not

- **Not a re-subscription mechanism.** One subscriber, fixed at `start_link`. Surviving a
  LiveView reconnect needs answers about identity, history storage, TTL and orphan
  cleanup; those are separate work, not a free consequence of adding a supervisor.
- **Not multi-observer.** No PubSub inside the library.
- **Not externally supervised.** `GenServer` supplies a `child_spec/1` and it is not
  deliberately broken, but the supported public semantics are owner-linked with a single
  immutable subscriber. Running a session under someone else's supervisor is not a
  scenario this stage commits to.
- **No `cancel(session, :brutal)`.** The same effect is available by terminating the
  owner or the session. A public button for it invites unsafe use, and there is no
  mechanism behind it that graceful cancellation does not already have.
- **No idle timeout.** The owner link already defines the session's lifetime; a session
  cannot outlive its owner, so there is nothing for an idle timer to collect.

## Delivery

One design, two delivery phases. The state model below is shared; the implementation plans
and their execution and review cycles are separate. Phase A changes the foundation, phase B
changes the public contract — mixing them makes diagnosis markedly worse, because a failure
could belong to either.

### Phase A — internal refactor, no new public surface

- fix cumulative streaming `usage`
- extract `Anthropix.Agent.Machine`
- replace `async_stream` with `Anthropix.Tool.Dispatcher`
- move `Anthropix.Agent.Loop` and `Anthropix.Tool.Executor` onto the two machines
- add no public modules and change no public contract

**Readiness cannot be "the existing 103 tests are green."** Those tests were written against
the old structure and exercise the old entry points, which keep working; passing them proves
the old behaviour survived, not that the new architecture is held by anything. Phase A is
ready when public behaviour is unchanged **and** `Machine` and `Dispatcher` carry their own
tests — including the dispatcher's cancellable draining, even though `Session` does not exist
yet to drive it.

Phase A closes with a scoped review whose mutation checks target the new seams directly:

| Mutation | A test must fail |
| --- | --- |
| Remove the iteration increment from `Machine.next_request/1` | budget accounting |
| Replace the cumulative `merge_stream_usage/2` with addition | streaming usage equivalence |
| Restart the `Dispatcher` queue after `cancel` | queued tools do not start |
| Drop the `Dispatcher`'s results on the way back to `Loop` | the synchronous path |

If those tests do not fail, the foundation is not actually held and phase B would build on
an unverified base.

Phase A shipped and merged as PR #2.

### Phase B — the public session

`StreamEvents`; the owner-linked `GenServer` with `trap_exit`; the event vocabulary and
request refs; sequential messages; graceful cancellation; the request deadline; the
terminal-event invariant and the races; documentation.

Phase B is large enough and concurrent enough to warrant two implementation plans and two
execution and review cycles — but it is **one delivery unit**, on one branch, with one pull
request opened only after B2. B1 is not merged to `main` on its own and is not presented as
finished functionality.

The reason is not tidiness. A session that is owner-linked but has no lifecycle cleanup can
orphan its stream task and its tool workers when its owner dies. Publishing that as a
checkpoint would ship a lifecycle model known to be incomplete, and the incompleteness is
invisible to a passing suite.

**B1 — functional session core.** `Agent.Error` gains `:timeout`; `StreamEvents`; `Session`
and request refs; the streaming API round; `Dispatcher` integration and the tool lifecycle
events; sequential messages and the commit point; terminal `{:done, _}` and `{:error, _}`;
`{:error, :busy}` while a request is active; path equivalence with `Agent.chat/3`.

B1 must also release **its own** resources on an ordinary session stop — holding the
`%Task{}` and the dispatcher state, per the process model above. That is not the public
cancellation semantics, which is B2's; it is the floor that keeps an intermediate checkpoint
from knowingly leaking processes. Where cleanup is genuinely inseparable from `trap_exit`,
it moves to B2 and B1 stays a branch-internal checkpoint: commits and review yes, pull
request no.

**B2 — premature termination and lifecycle.** The RED test that makes the defensive
`:draining` guard load-bearing, written **before** `Session` is wired to `Dispatcher.cancel/1`;
graceful `cancel/2`; the request deadline; owner exit under `trap_exit`; hard cleanup through
`Task.shutdown/2` and `Dispatcher.shutdown/1`; the terminality invariant and the mailbox
races; and the public API documentation.

## The problem that determines the shape

The session must stay responsive for the whole request: to accept `cancel`, to answer
`{:error, :busy}`, to honour a deadline. So it must never block.

Streaming gives that for free — `Anthropix.chat/2` with `stream: self()` delivers events
as messages. Tool execution does not: stage one's `Executor.run/3` consumes an
`async_stream` to completion.

That asymmetry is the whole design problem, and it is solved the same way at two levels:
**the logic becomes a state machine over messages, and blocking becomes a property of the
driver rather than of the logic.**

## Module layout

| Module | Visibility | Responsibility |
| --- | --- | --- |
| `Anthropix.Agent.Machine` | `@moduledoc false` | Conversation state machine. No network, no processes. |
| `Anthropix.Tool.Dispatcher` | `@moduledoc false` | Tool execution state machine. Spawns processes, never waits. |
| `Anthropix.Tool.Executor` | `@moduledoc false` | Blocking driver of `Dispatcher` (stage one's API, unchanged) |
| `Anthropix.Agent.Loop` | `@moduledoc false` | Blocking driver of `Machine` (stage one's API, unchanged) |
| `Anthropix.Session` | **public** | Non-blocking driver of both |
| `Anthropix.Session.StreamEvents` | `@moduledoc false` | Interprets raw SSE events into live deltas |

Both stage-one modules become thin drivers. Their public surface does not change; their
internals move into the two machines.

## Prerequisite: streaming `usage` is wrong today

`stream_merge/2` in `lib/anthropix.ex` handles the `message_delta` event by merging only
its `delta` key. The event also carries a top-level `usage`, and that is where the final
counters live. Measured against the existing fixtures:

```
usage from the streaming path  : output_tokens => 4
usage from the synchronous path: output_tokens => 65
```

The assembled response keeps `message_start`'s provisional counters. Since the conversation
machine sums usage across turns, every streaming session would report token counts wrong
by orders of magnitude — this is cost accounting, not cosmetics.

**This must be fixed before the streaming transport can feed the machine at all**, because
the entire design rests on both transports handing the machine the same response.

Two details decide the fix, both taken from Anthropic's own `MessageDeltaUsage` type:

- Only `output_tokens` is required; `input_tokens`, `cache_creation_input_tokens` and
  `cache_read_input_tokens` are optional. So the event's `usage` must be **merged per key**,
  not substituted — substituting would drop `input_tokens` whenever the optional field is
  absent, which is the mirror image of the bug being fixed.
- The values are **cumulative**, not incremental. So within one response the operation is
  **overwrite**, not addition.

That is the opposite of what stage one's cross-turn accumulator does, and the two must not
be confused:

| Function | Between | Operation | Why |
| --- | --- | --- | --- |
| `merge_stream_usage/2` | events of one response | right key wins | values are a cumulative snapshot |
| `sum_turn_usage/2` | completed responses | numeric addition | each turn reports its own counters |

Name them apart and say in both why they differ. Reusing the summing one for stream
assembly double-counts, because the delta already includes `message_start`'s figures.

## Conversation state machine

Stage one's logic, lifted out of `Loop` with no reference to sockets or processes:

```elixir
Machine.init(history, params, opts)   :: state
Machine.next_request(state)           :: {:ok, request, state}
Machine.response(state, response)     :: {:call_tools, [tool_use], state}
                                       | {:done, Result.t()}
                                       | {:error, Error.t()}
Machine.request_failed(state, reason) :: {:error, Error.t()}
Machine.tools_done(state, results)    :: state
Machine.history(state)                :: [map()]
```

`next_request/1` builds the params carrying the current messages **and** increments the
iteration counter, so a failed call is counted identically by both drivers. The network
call happens strictly after that transition. Leaving the increment to the drivers is how
they would drift.

`response/2` stores the assistant response in the state as a pending turn. `tools_done/2`
therefore takes only the results — the driver never carries the response across a tool
round and never becomes part of the protocol.

Everything else from stage one lives here: the four-row classification table, the
iteration budget checked after the response and before any tool runs, `sum_turn_usage/2`,
and the single error constructor.

Being free of I/O, it is testable without mocking HTTP — and "both transports behave
identically" becomes a property of construction rather than of two parallel test suites.

## Tool dispatcher

`async_stream` is removed from this path. It was only supplying the concurrency window and
ordering, and its halt semantics are wrong for us: **halting kills tasks that are already
in flight.** Measured — with `max_concurrency: 2` over six items, halting after the second
result left three tasks started and only two finished; the third was killed mid-run. That
is exactly what cancellation is required to let drain.

The dispatcher holds:

- a queue of `{index, tool_use}`
- active workers by pid
- the monitor refs it currently holds
- results by original index
- `max_concurrency`
- state `:running | :draining`

```elixir
Dispatcher.start(tool_uses, tools, max_concurrency) :: {:continue, state}
                                                     | {:complete, [result]}
Dispatcher.handle(state, message) :: {:continue, state}
                                   | {:complete, [result]}
                                   | {:cancelled, state}
Dispatcher.cancel(state)          :: {:continue, state} | {:cancelled, state}
Dispatcher.shutdown(state)        :: state
```

**Every operation a driver calls returns a transition it must handle** — `start/3`,
`handle/2` and `cancel/1` alike. Neither returns a bare state, and for the same reason in
both cases: the work can be over before any message exists to say so. A batch whose
`tool_use` blocks all name tools that do not exist spawns nothing and completes inside
`start/3`; cancelling a batch whose workers have all already finished is done the moment it
is asked for. A driver that assumed a bare state would wait forever for a message nothing
sends, and a driver must never have to read `active` to find out which case it is in.

`shutdown/1` is the exception, and returns a bare state: it is terminal, so there is no
transition left to drive.

`max_concurrency` must be a positive integer; the dispatcher raises `ArgumentError`
otherwise. A window of zero dispatches nothing and leaves the queue intact, which is a
silent deadlock rather than an error — so it is made into an error at the boundary.

Algorithm:

1. Fill free slots up to `max_concurrency`.
2. On a result, store it by index and — **only while `:running`** — start the next queued
   element.
3. `cancel/1` moves to `:draining` and discards the queue. Nothing further is started.
4. Keep accepting results and `:DOWN` from every already-active worker.
5. When `active` is empty: in `:running`, return the results in the original order; in
   `:draining`, return the cancelled outcome and pass no results on.

Per-tool execution keeps stage one's semantics — `spawn_monitor`, every failure class
normalised to an `is_error` result, no detail reaching the model — but its **deadline
mechanism has to be rebuilt**, and this is the part most easily lost.

Today the deadline is a blocking `receive ... after tool.timeout` inside `Executor.invoke/2`.
That single selective receive also awaits the `:DOWN` after killing a timed-out worker and
flushes a reply that raced the kill. A non-blocking dispatcher has no such receive, so all
four behaviours become state transitions — and stage one's tests would not notice their
absence, because they drive the blocking `Executor` and would keep passing.

Each active entry therefore carries its own timer:

```elixir
active[pid] = %{
  pid: pid,
  index: index,
  tool: tool,
  tool_use: tool_use,
  monitor_ref: monitor_ref,
  timer_ref: timer_ref,
  timed_out: false
}
```

Keyed by **pid**, not by monitor ref: the parent has the pid from `spawn_monitor`, the
worker has it as `self()`, and `:DOWN` carries it too — so all three message kinds look up
the same entry with no handshake to arrange. The monitor refs are kept in a second map,
which is what lets a driver's selective receive ask "am I still watching anyone"; entries
are removed from both maps together, and the monitor given up with `[:flush]`.

On dispatch, `Process.send_after(self(), {ref, {:tool_timeout, pid}}, tool.timeout)` — the
payload carries the pid for the same reason, and every message the dispatcher sends itself
is wrapped in its own `ref` so a driver can claim its traffic and nothing else.

| Event | Transition |
| --- | --- |
| Result arrives first | Accept it, cancel the timer, drop the entry from `active` |
| `:DOWN` without a result | Normalise to an exit outcome, cancel the timer |
| Timeout arrives first | Kill the worker, record a timeout result, keep the entry until its `:DOWN` is absorbed |
| Result, timeout or `:DOWN` for a pid no longer in `active` | Ignore — this replaces the old flush |

Cancelling a timer is not enough on its own. `Process.cancel_timer/1` returns `false` when
the timer has already fired, and the `{ref, {:tool_timeout, pid}}` is by then in the
driver's mailbox; if that entry was the last active one, the driver's next verdict is
terminal and it stops receiving. The dispatcher therefore takes the message back with a
zero-timeout selective receive whenever `cancel_timer/1` reports `false`, and gives up the
monitor with `[:flush]`. Nothing of its own is left in a driver's mailbox — the tolerance
is not pushed onto the drivers, where a `GenServer` without a catch-all `handle_info/2`
would die on it.

Two rules follow from cancellation, and both matter:

- **Graceful `cancel/1` does not cancel the timers of active tools.** They are what bounds
  the drain; without them one hung tool would hold the session forever.
- **`shutdown/1` cancels the timers and kills the workers.** That is the difference between
  the two.

A slot freed by a timeout starts the next queued tool only while `:running`, never while
`:draining`.

`Executor.run/3` becomes `start` plus a `receive` loop feeding `handle/2` — blocking, with
stage one's signature and behaviour intact and no cancellation source. `Session` feeds the
same `handle/2` from `handle_info`. One implementation of the window and of cancellation;
two drivers.

## Session

```elixir
Anthropix.Session.start_link(client, opts) :: {:ok, pid} | {:error, term}
  # opts: :tools, :subscriber, :max_iterations, :max_concurrency, :emit_thinking, plus
  #       the base API params — model, system, max_tokens, and so on

Anthropix.Session.send(session, message, opts \\ []) :: {:ok, reference} | {:error, :busy}
  # opts: :timeout — :infinity | pos_integer(), default :infinity

Anthropix.Session.cancel(session, ref) :: :ok
```

`send/3` returns immediately with the ref that identifies this request in every event.

The base API params — model, system, max_tokens and the rest — belong to the session and
are fixed at `start_link`. `send/3` takes only a message and `:timeout`; it cannot vary the
model or the system prompt per request. A conversation that needs different params is a
different session.

`cancel/2` is idempotent and tolerant: cancelling a ref that is not the active request —
because it already terminated, or was never issued — returns `:ok` and does nothing. A
subscriber racing a terminal event should not have to guard the call.

### Event vocabulary

Every event reaches the subscriber wrapped with the session and the request ref:

```elixir
{:anthropix, session, ref, :started}
{:anthropix, session, ref, {:round, n}}
{:anthropix, session, ref, {:text_delta, text}}
{:anthropix, session, ref, {:thinking_delta, text}}
{:anthropix, session, ref, {:tool_call, tool_use_id, name, input}}
{:anthropix, session, ref, {:tool_result, tool_use_id, name, :ok | :error}}
{:anthropix, session, ref, {:done, Result.t()}}
{:anthropix, session, ref, {:error, Error.t()}}
{:anthropix, session, ref, :cancelled}
```

`round` is numbered from 1 and emitted immediately before each API call.

`tool_use_id` is carried because tools run concurrently: two simultaneous calls to the same
tool are ordinary, and a name alone cannot tell a UI which row to update.

`:started` carries no params. The request may hold a system prompt, user data and large
tool schemas; the subscriber already knows what it sent. Safe metadata, if it is ever
needed, can arrive as its own explicitly bounded event.

`:thinking_delta` is gated by `emit_thinking`, default `false`. The accumulator always
keeps thinking blocks — the protocol requires them — and the option controls only delivery.

**Terminality is an invariant.** For every accepted ref exactly one of `{:done, _}`,
`{:error, _}` or `:cancelled` is delivered, and after it no further event for that ref is
emitted. Tools already running may drain internally; the subscriber sees only the terminal
event.

`:tool_result` deliberately carries no payload — enough to render "✓ get_weather" without
putting tool output in the UI or the logs by default. **This is noise reduction, not a
security boundary:** `{:done, result}` carries the full conversation, tool results included.
Say so in the documentation rather than letting a reader infer a guarantee that is not
there.

### Message flow

```
send(session, text, timeout:)
  └─ ref; {:started}
     Machine.next_request/1 → {:round, n}
     │
     ▼
  chat(client, request ++ [stream: self()])  → {:ok, %Task{}}
     │  handle_info {task_pid, {:data, event}}
     │    └─ StreamEvents → {:text_delta, _} | {:thinking_delta, _}
     │  handle_info {task.ref, {:ok, response}}     ← the assembled response
     ▼
  Machine.response/2
     ├─ {:done, result}   → terminal, commit history
     ├─ {:error, error}   → terminal, commit history
     └─ {:call_tools, uses, state}
          │  {:tool_call, id, name, input} per use
          ▼
        Dispatcher.start/3        ← processes running, session not waiting
          │  handle_info results and {:DOWN, _} → Dispatcher.handle/2
          │  {:tool_result, id, name, :ok | :error}
          ▼
        {:complete, results} → Machine.tools_done/2 → next round
```

The session never blocks. `StreamEvents` interprets raw events **only** for live deltas; it
does not assemble a response. The assembled response arrives as the Task's result, built by
the existing `stream_merge/2` — a second assembler would be a second implementation of
streaming assembly, and the two would drift.

A round is never completed on `message_stop`. Only `{task.ref, result}` confirms the Task's
outcome and carries the normalised `{:ok, response} | {:error, reason}`. Verified against
the running code, the session receives, in order: the `{:data, _}` events, then
`{task.ref, {:ok, response}}`, then `{:DOWN, _, _, _, :normal}`.

## Conversation and request boundary

The session outlives a single request, so the durable conversation history, the state of
one active request, and the base API params are three separate things.

The commit point already exists as a property of the machine and does not need inventing.
`messages` grow in exactly two places: `tools_done/2` appends the assistant message and its
tool results atomically, and the finish path appends the final assistant message. An
unfinished round never enters them.

| Outcome | Committed |
| --- | --- |
| `:done` | `result.messages` in full |
| `:error` | `Machine.history(state)` — completed rounds only |
| `:cancelled` | the same |

A cancelled or failed round is discarded by construction. The committed history stays valid
to continue from: it ends on a user turn, never on an assistant turn awaiting a response.
Stage one's reviewer observed this property of the `:max_iterations` path; here it becomes
the basis of the contract.

The next `send/3` appends a new user message to the committed history and builds a fresh
machine from it.

## Cancellation and deadline

Both share one internal transition to draining and differ only in their terminal event.

`cancel/2`:

1. Stop the active SSE request immediately.
2. Start no further tools and no further API round.
3. Let already-running tools finish, or hit their own timeout.
4. Discard the results of tools that complete during draining.
5. Emit no further intermediate events.
6. When the round has drained, emit `:cancelled` and free the session for a new message.

While draining, `send/3` returns `{:error, :busy}`. A hidden queue would complicate message
ordering and repeat cancellation for no gain.

`timeout` means: **after N milliseconds the session stops starting new work and moves to
completion by deadline.** It is deliberately not described as a bound on time-to-terminal —
with graceful draining the terminal event can arrive later than the deadline by as much as
the longest running tool has left. Calling it a hard deadline would require killing tools,
which is precisely what this design refuses to do.

The deadline's terminal event is `{:error, %Agent.Error{reason: :timeout}}`. `Agent.Error`'s
`reason` type, its `Exception.message/1` clauses, and its tests all gain `:timeout`.

The timer starts when the request is accepted and is cancelled on any terminal outcome. A
timer that has already fired cannot be unfired, so the race is settled by state: the first
terminal transition processed wins and every later message is discarded by ref. The
"exactly one terminal event" invariant holds by that rule, not by timer hygiene.

## Process model

The session sets `Process.flag(:trap_exit, true)` and keeps the owner and everything it
owns explicitly:

```elixir
%Session{
  owner: pid(),
  stream_task: Task.t() | nil,
  dispatcher: Dispatcher.t() | nil,   # nil between tool rounds
  ...
}
```

The session holds the **dispatcher's state**, not a parallel list of worker pids. The
dispatcher already tracks its workers in `active`, keyed by pid, and `shutdown/1` is what
retires them — killing each worker, cancelling its timer, taking back its `:DOWN` and its
outcome. A second list in the session would be a second source of truth for the same fact,
and the two would drift the first time a worker left `active` by a path the session did not
model.

`Task.async` links inside `Anthropix.chat/2`, so unlinking after `%Task{}` is returned
leaves a race: the task can crash before the unlink runs. `trap_exit` closes that window
because it applies from the moment the flag is set, and it converts the task → session
direction into an ordinary message.

### Cleanup is explicit, not a consequence of the link

The link does **not** give session → task cleanup, for two reasons.

A link is symmetric and `trap_exit` changes only how an *incoming* signal is handled. And a
session terminating with reason `:normal` does not kill the linked task at all — an
untrapped process ignores a `:normal` exit signal. Stopping the session cleanly would leave
the stream running.

Tools are worse: `Dispatcher` starts them with `spawn_monitor`, so they are never linked to
the session in the first place. A session that dies for any reason leaves its tool workers
running with no deadline enforcer alive. This is stage one's documented `spawn_monitor`
consequence becoming load-bearing.

So cleanup is written out:

- the session holds the active `%Task{}` and the dispatcher's active worker pids
- an owner exit triggers hard cleanup **before** the session stops
- cleanup calls `Task.shutdown(stream_task, :brutal_kill)` and kills the active tool workers
- `terminate/2` repeats the same cleanup, idempotently
- `Dispatcher` exposes an internal `shutdown/1`, distinct from the graceful `cancel/1`:
  `cancel/1` drains, `shutdown/1` kills

Stated honestly: `terminate/2` is best effort. If the session itself is killed with `:kill`
it never runs, and there is no absolute cleanup guarantee without a separate supervising or
coordinating process — which this stage does not add.

### Signal handling

A **successful** request under `trap_exit` delivers three messages, in this order —
verified against the running code:

```
{task.ref, result}
{:EXIT, task_pid, :normal}
{:DOWN, ref, :process, task_pid, :normal}
```

So the task's exit is not evidence of failure; only its *absence of a result* is.

| Signal | Response | Delivered by |
| --- | --- | --- |
| `{:EXIT, owner, _reason}` | Hard cleanup, then stop — for any reason, `:normal` included | **`terminate/2`, not `handle_info/2`** — see below |
| `{task.ref, result}` | Process it and mark the task finished | `handle_info/2` |
| `{:EXIT, task_pid, _}` or `{:DOWN, …}` **after** a result | Bookkeeping only | `handle_info/2` |
| `{:EXIT, task_pid, reason}` or `{:DOWN, …}` **without** a result | The current round failed: terminal `%Agent.Error{reason: reason}` for this ref, session lives | `handle_info/2` |
| `{:EXIT, other, reason}` | An internal defect. Do not mask it blindly | `handle_info/2` |

**The owner's exit never reaches `handle_info/2`, and no clause should be written for it.**
Measured on Elixir 1.19.4 / OTP 28 with a standalone probe: `:gen_server`'s own loop matches
`{'EXIT', Parent, Reason}` and calls `terminate/2` directly, bypassing `handle_info/2`
entirely. A linked **non-parent**'s exit does reach `handle_info/2` — the two cases differ,
and only the second is a user message.

This session's owner is always its parent: `start_link/2` is
`GenServer.start_link(__MODULE__, {client, opts, self()})`, so the pid stored as `owner` is
exactly the pid `proc_lib` records as parent, and nothing in the module links a non-parent
owner. So owner-death cleanup is delivered by `Process.flag(:trap_exit, true)` plus the
existing `terminate/2` → `__release__/1`, and a `handle_info({:EXIT, owner, _}, _)` clause
would be unreachable code.

The consequence for testing: an owner-exit test pins `trap_exit` and `terminate/2` — it fails
loudly if the flag is removed — but it cannot pin anything about `handle_info/2` clause
scoping, because no message reaches them on that path.

The terminal state admits no second event whatever order the cleanup messages arrive in.

An unexpected task crash becomes a terminal error for the current ref. It is not a tool
failure and does not kill the session.

**Owner-linked lifetime is now code rather than a property of the runtime**, and needs its
own test. Without one, a later change to `trap_exit` would silently turn a dead owner into
an orphan session.

## Error model

| Class | Effect |
| --- | --- |
| Tool failure | `is_error` result to the model, the round continues, the session lives |
| `%APIError{}`, protocol error, `:max_iterations`, `:timeout` | Terminal for the ref; the session lives and accepts a new message |
| Unexpected crash of the streaming task | Terminal for the ref; the session lives |
| Owner death | The session and all its workers terminate |
| A defect in the session itself | Visible to the owner through the link |

## Testing

Test-driven throughout, as in stage one.

**The `usage` prerequisite** — a RED test on `message_delta.usage`, and an equivalence test
between the synchronous and streaming paths over `stop_reason`, the fully assembled
`content`, and `usage`. Only then is the streaming transport a correct input to the machine.

**`Machine`** — pure, no HTTP and no processes: all four classification rows; the iteration
counter including a failed request; `sum_turn_usage/2` across turns with differing field
sets; the commit point for each outcome; and that committed history is valid to continue
from.

**`Dispatcher` — delivered in phase A.** This list was written before the phases were split
and is kept as the record of what the foundation owes. Every item below now ships and is
covered; phase B must **not** re-specify them, or its implementer will write tests that
already exist:

- the concurrency window is never exceeded
- result order matches the original `tool_use` order
- after `cancel`, queued elements do not start
- already-started elements finish normally
- `cancel` with an empty queue drains the active set correctly
- `cancel` after completion does not change a successful outcome
- one worker crashing does not cancel its siblings
- one tool's timeout frees its slot
- a result and a timeout racing: whichever the dispatcher processes first wins, the entry
  leaves `active` exactly once, and the loser is ignored
- a timeout and a `cancel` racing: the timed-out tool still produces a timeout outcome, and
  draining still ends when `active` empties
- active tools keep their deadlines through a graceful `cancel`, so one hung tool cannot
  hold the drain open indefinitely
- `shutdown/1` cancels the timers and kills the workers, where `cancel/1` does neither
- the synchronous path still runs the entire queue
- while draining, tool results reach neither the model nor the subscriber

Two properties were added during phase A that this list did not anticipate, and phase B
depends on both: `start/3` raises `ArgumentError` on a non-positive `max_concurrency`
rather than deadlocking, and `shutdown/1` leaves nothing of the dispatcher's in the
caller's mailbox — no timer message, no `:DOWN`, and no already-sent worker outcome.

**`Dispatcher` — new in phase B.** Only the integration belongs here, driven by a session
that never blocks:

- a non-blocking driver advances a batch purely from `handle_info/2`, with no `receive` of
  its own
- `{:complete, results}` reaches `Machine.tools_done/2` in the original `tool_use` order
- the session's `handle_info/2` ignores dispatcher messages whose ref is not the active
  round's, so a late batch cannot disturb a new request
- one `:tool_result` event per tool use, and none at all while draining

**Path equivalence** — the same scenario through `Agent.chat/3` and through `Session`
produces the same final `messages`, `usage` and `response`. This is the test that catches
the two transports drifting, which is the thing the whole structure exists to prevent.

**Terminality** — for every accepted ref exactly one terminal event and nothing after it,
checked by draining the subscriber's mailbox.

**Session** — sequential messages accumulating history; `{:error, :busy}` while draining;
cancellation in each of three phases (during SSE, during tools, between rounds); the
deadline.

**Cleanup** — its own group, because the link does not provide it and a passing suite would
not notice:

- owner exit with reason `:normal` during an SSE request: the stream task is dead afterwards
- owner exit with an abnormal reason during an SSE request: the same
- owner exit during a tool round: the active tool workers are dead afterwards
- a successful request emits exactly one terminal event despite `{:EXIT, task, :normal}` and
  `{:DOWN, …, :normal}` arriving after the result
- the cleanup helper invoked twice changes nothing — test the helper directly, since OTP
  does not call one `terminate/2` twice

**Races** — driven by controlled messages and barriers, never by real delays. Place
`cancel`, the result, and the timer message into the mailbox in a chosen order and assert
the state and event invariants:

- `cancel` and the terminal result arriving together
- the timer firing after `:done`
- `:DOWN` arriving after `{task.ref, result}`
- late `{:data, _}` after cancellation
- `send/3` while draining
- a tool completing at the exact moment of `cancel`
