# Synchronous agent tool loop

Date: 2026-07-31
Status: approved for planning

## Scope

A synchronous, blocking tool-calling loop for scripts and background jobs:
give it a prompt and a set of tools, get back the final answer plus the full
conversation and summed usage.

This is stage one of two. Stage two adds a supervised OTP session on top of the
same core — streaming events, cancellation, process ownership, multiple
sequential messages. Nothing in stage one may assume a calling process, hold
process state, or send messages to anyone.

### Non-goals

- No public low-level loop primitive. `Anthropix.Agent.Loop` is
  `@moduledoc false`. Extracting a public `Loop.run/4` later, out of a core
  that has proven itself, is cheaper than maintaining an API fixed too early.
- No module-based tool behaviour. A `use Anthropix.Tool` adapter for large
  reusable tools can come later; it must not be the base of the API.
- No sequential execution mode. If tools with conflicting side effects turn out
  to be a real need, `tool_execution: :parallel | :sequential` can be added
  without changing the contract.
- No knowledge of Ecto, and no attempt to propagate caller context into tool
  processes. See "Process boundary" below.
- No streaming. `Agent.chat/3` forces `stream: false`.

## Module layout

| Module | Visibility | Responsibility |
| --- | --- | --- |
| `Anthropix.Tool` | public | Struct, `new/1`, `new!/1` |
| `Anthropix.Tool.Executor` | `@moduledoc false` | Runs tool_use blocks concurrently, turns every outcome into a tool_result |
| `Anthropix.Agent` | public | Façade: `init/3`, `chat/3`, result and error structs |
| `Anthropix.Agent.Loop` | `@moduledoc false` | Stateless recursive core |

`Loop` is a separate module rather than a private function inside `Agent`
because the stage-two session will call the core directly, not the façade. It
is described as *stateless recursive*, not *pure*: it performs HTTP requests and
spawns processes.

`Executor` is separate from `Loop` because they change for different reasons.
`Loop` knows the conversation protocol; `Executor` knows processes, timeouts,
and the translation of failures into `is_error` results.

## Structs

```elixir
%Anthropix.Tool{
  name: String.t(),
  description: String.t(),
  input_schema: map(),
  function: (map() -> {:ok, term()} | {:error, term()}),
  timeout: pos_integer()          # default 30_000
}

%Anthropix.Agent{
  client: Anthropix.client(),
  tools: [Anthropix.Tool.t()],
  options: [max_iterations: pos_integer(), max_concurrency: pos_integer() | nil]
}

%Anthropix.Agent.Result{
  messages: [map()],              # whole conversation, including tool turns
  usage: map(),                   # summed across every turn
  response: map()                 # final API response, verbatim
}

%Anthropix.Agent.Error{
  reason: :max_iterations | :inconsistent_response | Anthropix.APIError.t() | term(),
  iterations: non_neg_integer(),
  messages: [map()],
  usage: map(),
  response: map() | nil
}
```

`response` holds the offending API response for `:inconsistent_response`, and
the last successful response otherwise. It is `nil` when the very first request
failed, since there is nothing to report.

`Anthropix.APIError` currently declares no types at all — `defexception` does
not generate one, and `Code.Typespec.fetch_types/1` returns `{:ok, []}`. The
plan adds `@type t :: %__MODULE__{status: pos_integer() | nil, type: String.t()
| nil, message: String.t()}` to that module, so the reference above is valid.

A request that fails with a system error still counts towards `iterations`,
because `max_iterations` counts calls made, not successful responses. `usage` is
unchanged by a failed call, and `response` keeps the last successful response.

`%Agent{}` holds configuration only. `messages`, `usage` and `response` live on
the result, because `chat/3` cannot update an immutable struct that was passed
in — keeping them on `%Agent{}` would imply state that does not exist and would
mislead the stage-two session.

`options` are stored on the struct so agent-level defaults are explicit.
`max_concurrency: nil` means "as many as there are calls in the current
response".

## Public API

```elixir
Anthropix.Tool.new(keyword())  :: {:ok, Tool.t()} | {:error, NimbleOptions.ValidationError.t()}
Anthropix.Tool.new!(keyword()) :: Tool.t()

Anthropix.Agent.init(client, [Tool.t()], keyword() \\ []) :: Agent.t()
Anthropix.Agent.chat(Agent.t(), keyword(), keyword() \\ []) ::
  {:ok, Agent.Result.t()} | {:error, Agent.Error.t()}

Anthropix.Agent.Result.text(Result.t()) :: String.t()
```

`Result.text/1` concatenates the text of *every* `text` block in the final
response, and returns `""` when there are none. It does not assume the final
content is a single text block — `response` remains available for callers that
need the blocks themselves.

Options are a separate argument, not part of `params`: `params` is validated
against the `Anthropix.chat/2` schema and NimbleOptions would reject unknown
keys. `chat/3` merges call-level options over agent-level ones.

The two functions validate options differently, on purpose. `init/3` is a
configuration constructor: it validates with `NimbleOptions.validate!/2` and
raises `%NimbleOptions.ValidationError{}`, because a malformed agent is a
programming error at wiring time, and the `Agent.t()` return type stays clean.
`chat/3` is a runtime call: an invalid option comes back as
`{:error, %Agent.Error{reason: %NimbleOptions.ValidationError{}}}` with
`iterations: 0`, `messages: []`, `usage: %{}` and `response: nil` — no work was
done, and the envelope reports exactly that.

`Tool.new/1` validates with NimbleOptions, following the existing
`Anthropix.Schemas` pattern, plus a custom check that `function` has arity 1.
Errors are `%NimbleOptions.ValidationError{}` — this project has no Ecto.

Tool functions take the decoded input map with string keys and return
`{:ok, result}` or `{:error, reason}`. Any other return value — a bare term, a
three-element tuple, `:ok` on its own — is an invalid return and becomes an
`is_error` result. The contract is exact so that a tool cannot accidentally
succeed with a shape the loop has to guess at.

## Loop semantics

`max_iterations` counts calls to `Anthropix.chat/2`, not tool rounds, so there
is no `>` / `>=` ambiguity. It must be at least 1, validated at `init/3` and
`chat/3`.

The budget is checked **after** a response arrives and **before** any tool runs:

```
make request, iterations = iterations + 1
classify response
  needs tools and iterations >= max_iterations  -> :max_iterations, tools NOT executed
  needs tools                                   -> execute tools, recurse
  otherwise                                     -> done
```

Placing the only check here is what makes the guarantee meaningful. A check
placed before the request would let the last permitted response come back
asking for tools, execute them — charging money, writing rows, sending mail —
and only then stop, with the results never reaching the model. Tools are run
only when their output can still be delivered.

This single check subsumes a pre-request one: with `max_iterations: 1`, the
first response asking for tools already satisfies `1 >= 1` and stops before
executing anything.

After each response, classify it:

| `stop_reason` | tool_use blocks | Action |
| --- | --- | --- |
| `"tool_use"` | one or more | Execute tools, append two messages, recurse |
| `"tool_use"` | none | `reason: :inconsistent_response` |
| anything else | one or more | `reason: :inconsistent_response` |
| anything else | none | Done — return the result |

Both mismatches are protocol errors rather than silent termination. The second
row would otherwise produce an empty round or an endless loop. The third covers
the real case of `stop_reason: "max_tokens"` truncating a tool_use block
mid-emission: the call cannot be executed and the loop cannot continue.

On a tool round the loop appends exactly two messages:

```elixir
%{role: "assistant", content: response["content"]}   # verbatim, not parsed
%{role: "user", content: tool_result_blocks}
```

The assistant content is stored whole. The removed legacy agent did
`%{"text" => content} = hd(res["content"])`, taking the first block and assuming
it was text; under the current API `content` is a list of blocks and the first
one is frequently `tool_use`.

`%Tool{}` structs are encoded to `%{name:, description:, input_schema:}` maps at
the API boundary only — `chat/2` declares `tools` as
`{:list, {:map, schema(:chat_tool).schema}}`, so a struct carrying `function`
and `__struct__` would fail validation.

## Tool execution

`Task.async_stream/3` with `ordered: true`, `max_concurrency` defaulting to the
number of calls in the current response, and **`timeout: :infinity`**.

The stream timeout is deliberately disabled. `async_stream/3` takes a single
options list for the whole call, so its `:timeout` cannot vary per element,
while `timeout` lives on each `%Tool{}`. The per-tool deadline is enforced one
level down instead:

```elixir
call_ref = make_ref()
parent = self()

{pid, monitor_ref} =
  spawn_monitor(fn ->
    outcome =
      try do
        {:returned, tool.function.(input)}
      rescue
        exception -> {:exception, exception, __STACKTRACE__}
      catch
        :throw, value -> {:throw, value}
        :exit, reason -> {:exit, reason}
      end

    send(parent, {call_ref, outcome})
  end)

receive do
  {^call_ref, outcome} ->
    Process.demonitor(monitor_ref, [:flush])
    outcome

  {:DOWN, ^monitor_ref, :process, ^pid, reason} ->
    {:exit, reason}
after
  tool.timeout ->
    Process.exit(pid, :kill)

    receive do
      {:DOWN, ^monitor_ref, :process, ^pid, _reason} -> :ok
    end

    receive do
      {^call_ref, _outcome} -> :ok
    after
      0 -> :ok
    end

    {:timeout, tool.timeout}
end
```

This uses `spawn_monitor`, not `Task.async`, and that is load-bearing rather
than stylistic. An earlier version of this design used `Task.async` +
`Task.yield`/`Task.shutdown`, reasoning that the inner `try`/`rescue`/`catch`
made the task safe because failures "come back as ordinary values." That claim
is only true for a `raise`/`throw`/`exit` the tool function causes itself
inside its own call stack. It does not hold once the tool's *process* can die
from something that try/rescue/catch cannot intercept: an internal
`spawn_link`, `Task.async`, `GenServer.start_link`, or any other linking
client (Ecto, Finch, a supervised helper) whose child crashes. `Task.async`
links the tool-running process to its caller, so that crash propagates as an
exit signal — through the task, through the stream worker, and into whoever
called `run/3` — killing it outright unless it happens to be trapping exits,
in which case `run/3` raises `FunctionClauseError` instead. Either way, every
result in that batch is lost, including any healthy siblings', which violates
the core promise that one tool failing must not cancel the others.

`spawn_monitor` carries none of that risk: a monitor only ever delivers a
`:DOWN` message, never a signal that can kill the caller. The worker sends its
own outcome back tagged with a private reference; the caller's `receive` waits
for either that reply or the `:DOWN` for the same monitor, whichever comes
first. `Task.yield/2`'s own `{:exit, reason}` case is not resurrected by this
change and was never the fix for the propagating case — under a link signal
the worker is killed before `Task.yield/2` ever returns, so that clause never
ran for it. It remains relevant here as the monitor's `:DOWN` clause, now for
the same underlying reason: a kill delivered from outside, or the tool's own
process being brought down by a link *it* set up, is not catchable in its call
stack no matter which primitive starts it.

On timeout, the worker is killed and its `:DOWN` is awaited before returning,
so the call does not return early while a stale process is still around. A
reply may have raced the kill signal and already be sitting in the mailbox;
it is drained with a non-blocking `receive` so nothing is left behind for a
later `receive` in the same process to match by accident.

Because the coordinator (`run_one/2`, executing inside the stream worker) can
no longer crash from a tool's own process misbehaving, the stream worker
itself completes normally in every case above. `Task.async_stream/3`'s own
per-element output is still handled defensively regardless: it is zipped
against the original `tool_uses` so a worker crash from an unrelated defect —
not a tool failure, which never reaches this point — still resolves to an
`is_error` result with the correct `tool_use_id`, rather than a raw
`{:exit, reason}` reaching `Enum.map/2` and raising `FunctionClauseError`
there instead.

A `Task.Supervisor`-based coordinator was rejected: anthropix has no
supervision tree today (`application/0` declares only `extra_applications`), and
adding one to the library for this is out of proportion.

Consequence to document: a tool killed on timeout may have completed part of
its side effects. That is inherent to deadlines, not to this design.

Concurrency matches the semantics of the response: several tool_use blocks
emitted in one turn cannot depend on each other's results, because the model
produced them simultaneously.

`ordered: true` keeps results aligned with their `tool_use_id`. One tool failing
does not cancel its siblings; each failure becomes its own `is_error` result.

### Process boundary

Tool functions run in separate processes. The process dictionary and
`Logger.metadata/0` are not inherited, and an Ecto sandbox connection requires
the application to grant access explicitly. Anthropix does not know about Ecto
and does not try to move caller context. This must be documented on
`Agent.chat/3` and on `Tool.new/1`.

### Result encoding

A successful tool result becomes `tool_result` content as follows:

- binary — sent as is
- anything else — JSON encoded

Encoding failures are caught without ceremony: a value that cannot be JSON
encoded produces an `is_error` result, never `inspect/1` output. An
unconditional `inspect/1` fallback would hide bugs and could put sensitive
structures on the wire.

Some values fail to encode as a returned error tuple; some raise an exception.
Both are normalised:

```elixir
def encode_content(value) when is_binary(value), do: {:ok, value}

def encode_content(value) do
  case Jason.encode(value) do
    {:ok, json} -> {:ok, json}
    {:error, _reason} -> {:error, :not_json_encodable}
  end
rescue
  _exception -> {:error, :not_json_encodable}
end
```

## Error model

Three classes that never mix.

**Tool failure** — exception, `throw`, `exit`, timeout, `{:error, reason}`,
invalid return shape, unencodable result, unknown tool name. Becomes a
`tool_result` with `is_error: true`. The loop continues; the model can retry,
pick another tool, or explain the problem.

An unknown tool name is a tool failure, not a crash: models occasionally
hallucinate names, and the model recovers on its own.

**Loop failure** — `:max_iterations`, `:inconsistent_response`. Stops the loop.

**System failure** — `%APIError{}`, transport errors, HTTP timeouts. Never
disguised as a tool failure. Masking a 429 as a tool error would make the model
apologise instead of letting the already-implemented Req retry layer do its job.

All three return `{:error, %Agent.Error{}}` carrying `messages`, `usage` and
`iterations`. One error struct, one invariant: **every error from `chat/3`
carries the work done so far.** A loop that has spent nine API calls must not
throw that away because the tenth failed. The loop-versus-system distinction
lives in `reason` — an atom versus a struct — and matches trivially:

```elixir
{:error, %Agent.Error{reason: %Anthropix.APIError{status: 429}}}
```

### What the model sees

A short, safe string. Never a stacktrace, never the contents of `reason`:

```elixir
%{
  "type" => "tool_result",
  "tool_use_id" => "toolu_01A...",
  "is_error" => true,
  "content" => "The tool raised an error: DBConnection.ConnectionError"
}
```

Messages by class:

- `"The tool raised an error: <Exception module>"` — exception
- `"The tool threw a value"` — `throw`
- `"The tool exited"` — `exit`
- `"The tool timed out after <N>ms"` — timeout
- `"The tool failed"` — `{:error, reason}`
- `"The tool returned an invalid result"` — invalid return or unencodable result
- `"Unknown tool: <name>"` — no tool by that name

Only the exception module name, the tool name and the configured timeout ever
appear. Thrown and exited values are described without being rendered, since
they are arbitrary terms that may hold anything.

The full reason and stacktrace go to `Logger.warning/2` with `tool` and
`tool_use_id` metadata, and stay local.

## Usage accumulation

```elixir
Map.merge(total, current, fn _key, left, right ->
  if is_number(left) and is_number(right), do: left + right, else: right
end)
```

A numeric guard rather than an explicit list of known counters: Anthropic adds
fields to `usage` regularly — `cache_creation_input_tokens` arrived that way —
and an explicit list would silently drop new ones. Consequence to document:
nested values such as `cache_creation` take the latest value rather than a sum.

The legacy `update_usage` did `val + Map.get(new, key)`, which crashed with
`integer + nil` whenever the field set differed between turns.

## Testing

Test-driven throughout: every behaviour below starts as a failing test.

**`Tool`** — required fields, `function` arity, `new!/1` raises, `new/1` returns
`%NimbleOptions.ValidationError{}`.

**`Executor`** — the densest area:

- Concurrent start, verified deterministically rather than by timing. Each tool
  sends `{:started, id}` to the test process and blocks on `:release`. The test
  asserts all three `:started` messages arrive *before* any release, then
  releases and checks results. Comparing 100 ms against 300 ms would flap on a
  loaded CI machine and would measure the machine, not the design.
- `ordered: true` keeps `tool_result` aligned with `tool_use_id` when tools
  finish out of order.
- Each failure class separately: `raise`, `throw`, `exit`, timeout,
  `{:error, _}`, invalid return, unencodable result.
- Per-tool deadlines are independent: two tools in one round with different
  `timeout` values, where the slower one exceeds its own deadline and the
  faster one returns normally. A single stream-wide timeout would fail this.
- One tool failing leaves its siblings' results intact.
- No stacktrace reaches `content` — asserted explicitly, as a security
  requirement rather than an implementation detail.

**`Loop`** — against the existing plug mock, with fixtures keyed by conversation
length:

- one tool round, then a final answer
- several consecutive rounds
- `max_iterations` produces `Agent.Error`, with the API call count asserted
- both kinds of inconsistent response
- `%APIError{}` surfaces as `reason` and is *not* turned into `is_error` — its
  own test, as the main risk in this design
- `usage` summed correctly when the field set differs between turns
- `messages` and `usage` are present on every error path
- the last permitted response asks for tools: the loop stops with
  `:max_iterations` and the tool functions are **never called**. Asserted by
  having the tools record their invocation, then checking nothing was recorded
- a request failing with a system error still increments `iterations`, leaves
  `usage` untouched, and keeps the previous `response`

**`Agent`** — the façade:

- `chat/3` forces `stream: false` even when the caller passes `stream: true`
- call-level options override agent-level ones
- `%Tool{}` reaches the API encoded as a plain map, without `function` or
  `__struct__` — otherwise NimbleOptions rejects it
- the caller's `params[:messages]` are present at the head of `Result.messages`
- `Result.text/1` joins every text block and ignores non-text blocks, returning
  `""` when there are none

Note: `Mock.respond(conn, {:agent, :messages})` currently references
`@mocks[{:agent, :messages, length(m)}]`, whose keys were never defined — a
leftover from the removed legacy agent that would fail on `nil`. Either define
the fixtures and use them, or delete the clause. It cannot stay as is.

## Deferred to stage two

Supervised session as a GenServer over the same `Loop`: streaming events to a
subscriber, cancellation, timeouts, process ownership and monitoring, several
sequential user messages, event delivery to a calling process.
