# Streaming Session — Phase B1 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build `Anthropix.Session` — a public, owner-linked GenServer that runs a full agentic conversation over streaming SSE without ever blocking — up to and including terminal `{:done, _}` and `{:error, _}`, but excluding cancellation, deadlines and owner-exit cleanup.

**Architecture:** The session is a non-blocking driver of the two state machines phase A extracted. `Anthropix.Agent.Machine` decides what request to make and what a response means; `Anthropix.Tool.Dispatcher` runs tool batches without waiting. Everything that phase A's `Loop` and `Executor` did in a blocking `receive`, the session does in `handle_info/2`. A new pure module, `Anthropix.Session.StreamEvents`, turns raw SSE events into live subscriber deltas — and does *not* assemble the response, which the existing `stream_merge/2` already does inside the request Task.

**Tech Stack:** Elixir 1.19.4 / OTP 28, GenServer, Req 0.5 streaming, NimbleOptions 1.1, ExUnit with Plug-based mocks. No new dependencies.

## Global Constraints

- **This is B1 of a two-plan phase B. It is one delivery unit with B2: same branch, no PR, no merge to `main` on B1 alone.** Commit and review freely; do not open a pull request.
- Branch: `feat/streaming-session-phase-b`. Base: `main` at `8be60e4`.
- Out of scope for B1, reserved for B2 — do not implement, do not stub, do not write tests against: `Session.cancel/2`, the `:cancelled` event, the `:timeout` request deadline, `trap_exit`, owner-exit cleanup, `Dispatcher.shutdown/1` wiring beyond the ordinary-stop floor in Task 6, and the mailbox race suite.
- `Anthropix.Session` is **public** and fully documented — `@moduledoc`, `@doc` and `@spec` on every public function. `Anthropix.Session.StreamEvents` is `@moduledoc false`.
- **Do not change any existing public contract.** `Anthropix.Agent`, `Anthropix.Tool`, `Anthropix.Agent.Result` and `Anthropix.chat/2` keep their current signatures and behaviour. `Anthropix.Agent.Error` gains one `reason` value and nothing else.
- **Never write a catch-all `receive`, and never match a bare `{:DOWN, _, _, _, _}` or a bare `{_ref, _payload}`.** The session owns its mailbox, but the dispatcher protocol is namespaced by ref for a reason; keep every match pinned to the ref or task it belongs to. Phase A has tests that fail if this slips.
- The session **never blocks**. No `receive`, no `Task.await`, no `Process.sleep` in `lib/`. Every wait is a `handle_info/2`.
- Tests must not depend on real time to order events. Where a test needs a specific interleaving, drive it with controlled messages, not `Process.sleep`.
- Suite starts at **147 tests, 0 failures**. It must end green, and no existing test may be rewritten to accommodate new code — if an existing test fails, the new code is wrong until proven otherwise.
- `mix compile --force --warnings-as-errors` and `mix docs` must exit 0 with no warnings after every task.
- `mix format` the files you touch. Do not reformat the eight files that were already unformatted on `main`.

## Reference

- Spec: [`docs/superpowers/specs/2026-07-31-streaming-session-design.md`](../specs/2026-07-31-streaming-session-design.md) — read the `## Session`, `### Event vocabulary`, `### Message flow` and `## Conversation and request boundary` sections before Task 3.
- Phase A plan: [`docs/superpowers/plans/2026-07-31-streaming-session-phase-a.md`](2026-07-31-streaming-session-phase-a.md) — the two machines' contracts.

## Interfaces phase A delivered

These exist and are tested. Use them; do not reimplement them.

```elixir
# lib/anthropix/agent/machine.ex — @moduledoc false, pure, no I/O
Machine.init(history :: [map()], params :: keyword(), opts :: keyword()) :: t()
    # opts: :max_iterations (required), :max_concurrency (optional)
Machine.next_request(t()) :: {:ok, request :: keyword(), t()} | {:error, Error.t()}
Machine.response(t(), response :: map()) ::
    {:call_tools, [tool_use :: map()], t()} | {:done, Result.t()} | {:error, Error.t()}
Machine.request_failed(t(), reason :: term()) :: {:error, Error.t()}
Machine.tools_done(t(), results :: [map()]) :: t()
Machine.history(t()) :: [map()]

# lib/anthropix/tool/dispatcher.ex — @moduledoc false, spawns, never waits
Dispatcher.start(tool_uses :: [map()], tools :: [Tool.t()], max_concurrency :: pos_integer()) ::
    {:continue, t()} | {:complete, [map()]}
    # raises ArgumentError unless max_concurrency is a positive integer
Dispatcher.handle(t(), message :: term()) :: {:continue, t()} | {:complete, [map()]} | :ignore
Dispatcher.shutdown(t()) :: t()
```

`Dispatcher.start/3` returning `{:complete, results}` immediately is normal — it happens when every tool use in the batch is an unknown tool. A driver that assumes `{:continue, _}` hangs.

## Streaming transport, as measured

`Anthropix.chat(client, params)` with `stream: pid` in `params` returns `{:ok, %Task{}}` and delivers, in this order, to that pid:

```
{task.pid, {:data, event}}     # zero or more, raw decoded SSE event maps
{task.ref, {:ok, response}}    # the assembled response, or {:error, reason}
{:DOWN, task.ref, :process, task.pid, :normal}
```

The `{:data, _}` sender is the Task's own pid, because `stream_handler/1` calls `Process.send(pid, {self(), {:data, data}}, [])` from inside the request. **A round is never completed on `message_stop`** — only `{task.ref, result}` carries the normalised outcome.

## File Structure

| File | Responsibility |
| --- | --- |
| `lib/anthropix/agent/error.ex` | Modify: `reason` gains `:timeout` |
| `lib/anthropix/session/stream_events.ex` | Create: pure raw-event → subscriber-event interpreter |
| `lib/anthropix/session.ex` | Create: the public GenServer |
| `test/anthropix/session/stream_events_test.exs` | Create |
| `test/anthropix/session_test.exs` | Create |
| `test/anthropix/agent/error_test.exs` | Modify or create: the `:timeout` message clause |
| `test/support/mock.ex` | Modify: streaming fixtures for a tool-using conversation |

---

### Task 1: `Agent.Error` learns `:timeout`

B2 raises this reason; B1 adds it so that the error type is complete before anything depends on it, and so B2's first task is not a type change.

**Files:**
- Modify: `lib/anthropix/agent/error.ex`
- Test: `test/anthropix/agent/error_test.exs`

**Interfaces:**
- Consumes: nothing.
- Produces: `%Anthropix.Agent.Error{reason: :timeout}` formats as a distinct message.

- [ ] **Step 1: Write the failing test**

If `test/anthropix/agent/error_test.exs` does not exist, create it with this module header; if it does, add the test to the existing `describe "message/1"` block.

```elixir
defmodule Anthropix.Agent.ErrorTest do
  use ExUnit.Case, async: true

  alias Anthropix.Agent.Error

  describe "message/1" do
    test "a timeout reads as a deadline, not as a generic failure" do
      error = %Error{reason: :timeout, iterations: 3}

      assert Exception.message(error) ==
               "the agent loop stopped when its deadline passed after 3 iterations"
    end
  end
end
```

- [ ] **Step 2: Run it and watch it fail**

Run: `mix test test/anthropix/agent/error_test.exs`

Expected: FAIL. The catch-all clause produces `"the agent loop failed: :timeout"`, so the assertion fails on a string mismatch — not on a `FunctionClauseError`. If you see a `FunctionClauseError`, you have edited the wrong file.

- [ ] **Step 3: Add the clause and the type**

In `lib/anthropix/agent/error.ex`, extend the `reason` type:

```elixir
  @type t() :: %__MODULE__{
          reason:
            :max_iterations
            | :inconsistent_response
            | :timeout
            | Anthropix.APIError.t()
            | term(),
          iterations: non_neg_integer(),
          messages: [map()],
          usage: map(),
          response: map() | nil
        }
```

Add the clause **above** the catch-all, beside the other named reasons:

```elixir
  def message(%__MODULE__{reason: :timeout, iterations: iterations}),
    do: "the agent loop stopped when its deadline passed after #{iterations} iterations"
```

Extend the moduledoc's sentence about `reason` so `:timeout` is named there too:

```elixir
  `reason` distinguishes the classes. `:max_iterations`, `:timeout` and
  `:inconsistent_response` are loop failures; anything else is the underlying
  error, most often an `Anthropix.APIError`, passed through undisguised.
```

- [ ] **Step 4: Run the tests and watch them pass**

Run: `mix test test/anthropix/agent/error_test.exs && mix test`

Expected: the new test PASSES; the full suite is 148 tests, 0 failures.

- [ ] **Step 5: Commit**

```bash
git add lib/anthropix/agent/error.ex test/anthropix/agent/error_test.exs
git commit -m "give Agent.Error a timeout reason"
```

---

### Task 2: `Session.StreamEvents`

A pure function from one raw SSE event to zero or one subscriber events. It interprets **only** live deltas. It does not accumulate, does not assemble, and does not know what a response is — `stream_merge/2` already assembles inside the request Task, and a second assembler would be a second implementation that drifts.

**Files:**
- Create: `lib/anthropix/session/stream_events.ex`
- Test: `test/anthropix/session/stream_events_test.exs`

**Interfaces:**
- Consumes: raw decoded SSE event maps, as delivered by `{task.pid, {:data, event}}`.
- Produces: `StreamEvents.interpret(event :: map(), emit_thinking :: boolean()) :: {:emit, payload} | :ignore`, where `payload` is `{:text_delta, String.t()}` or `{:thinking_delta, String.t()}`.

- [ ] **Step 1: Write the failing tests**

Create `test/anthropix/session/stream_events_test.exs`:

```elixir
defmodule Anthropix.Session.StreamEventsTest do
  use ExUnit.Case, async: true

  alias Anthropix.Session.StreamEvents

  defp delta(type, key, value) do
    %{
      "type" => "content_block_delta",
      "index" => 0,
      "delta" => %{"type" => type, key => value}
    }
  end

  describe "interpret/2" do
    test "a text delta becomes a text event" do
      assert {:emit, {:text_delta, "hello"}} =
               StreamEvents.interpret(delta("text_delta", "text", "hello"), false)
    end

    test "a thinking delta is withheld unless it was asked for" do
      event = delta("thinking_delta", "thinking", "hmm")

      assert :ignore = StreamEvents.interpret(event, false)
      assert {:emit, {:thinking_delta, "hmm"}} = StreamEvents.interpret(event, true)
    end

    test "a signature delta is never a subscriber event" do
      # It belongs to the assembled response, not to the live stream: it carries
      # no readable text and a UI has nothing to do with it.
      event = delta("signature_delta", "signature", "abc123")

      assert :ignore = StreamEvents.interpret(event, false)
      assert :ignore = StreamEvents.interpret(event, true)
    end

    test "an input_json delta is never a subscriber event" do
      # Tool input arrives as a partial JSON string that is only valid once the
      # block ends. The session emits :tool_call from the assembled response
      # instead, where the input is a complete map.
      event = delta("input_json_delta", "partial_json", ~s({"loc)

      assert :ignore = StreamEvents.interpret(event, true)
    end

    test "lifecycle events are not deltas" do
      for type <- ~w(message_start content_block_start content_block_stop message_delta
                     message_stop ping) do
        assert :ignore = StreamEvents.interpret(%{"type" => type}, true),
               "#{type} should not produce a subscriber event"
      end
    end

    test "an unknown event is ignored rather than crashing the session" do
      # A new event type shipped by the API must not take down a running
      # conversation. Ignoring is the only safe default for a live stream.
      assert :ignore = StreamEvents.interpret(%{"type" => "some_future_event"}, true)
      assert :ignore = StreamEvents.interpret(%{}, true)
    end
  end
end
```

- [ ] **Step 2: Run them and watch them fail**

Run: `mix test test/anthropix/session/stream_events_test.exs`

Expected: FAIL — `module Anthropix.Session.StreamEvents is not available`. All six tests error.

- [ ] **Step 3: Write the module**

Create `lib/anthropix/session/stream_events.ex`:

```elixir
defmodule Anthropix.Session.StreamEvents do
  @moduledoc false

  # Interprets raw SSE events into the live deltas a subscriber sees, and
  # nothing else.
  #
  # It deliberately does not assemble. The request Task already builds the
  # response with `stream_merge/2`, and the session takes the assembled result
  # from `{task.ref, result}`. A second assembler here would be a second
  # implementation of streaming assembly, and the two would drift.

  @type payload :: {:text_delta, String.t()} | {:thinking_delta, String.t()}

  @spec interpret(map(), boolean()) :: {:emit, payload()} | :ignore
  def interpret(event, emit_thinking)

  def interpret(
        %{"type" => "content_block_delta", "delta" => %{"type" => "text_delta", "text" => text}},
        _emit_thinking
      ),
      do: {:emit, {:text_delta, text}}

  def interpret(
        %{
          "type" => "content_block_delta",
          "delta" => %{"type" => "thinking_delta", "thinking" => text}
        },
        true
      ),
      do: {:emit, {:thinking_delta, text}}

  # Everything else is either a lifecycle event, a delta with nothing readable
  # in it, or an event type this version has never heard of. A live stream must
  # survive all three, so the catch-all ignores rather than raises.
  def interpret(_event, _emit_thinking), do: :ignore
end
```

- [ ] **Step 4: Run the tests and watch them pass**

Run: `mix test test/anthropix/session/stream_events_test.exs && mix test`

Expected: 6 tests PASS; the full suite is 154 tests, 0 failures.

- [ ] **Step 5: Prove the thinking gate is real**

Temporarily change the `true` in the thinking clause's second argument to `_emit_thinking`. Re-run the file.

Expected: the "withheld unless it was asked for" test FAILS on the `:ignore` assertion. Restore, confirm green. Record both outcomes in your report — if it does not fail, the gate is not pinned.

- [ ] **Step 6: Commit**

```bash
git add lib/anthropix/session/stream_events.ex test/anthropix/session/stream_events_test.exs
git commit -m "interpret raw stream events into subscriber deltas"
```

---

### Task 3: The session runs one tool-less conversation

The GenServer, the request ref, `:started`, `{:round, n}`, live deltas, and a terminal `{:done, _}` for a conversation the model answers without tools. Tools arrive in Task 4.

**Files:**
- Create: `lib/anthropix/session.ex`
- Test: `test/anthropix/session_test.exs`
- Modify: `test/support/mock.ex`

**Interfaces:**
- Consumes: `Machine.init/3`, `Machine.next_request/1`, `Machine.response/2`, `Machine.request_failed/2`; `StreamEvents.interpret/2`; `Anthropix.chat/2` with `stream: self()`.
- Produces:
  ```elixir
  Session.start_link(client :: Anthropix.client(), opts :: keyword()) :: GenServer.on_start()
  Session.send(session :: GenServer.server(), message :: String.t() | [map()], opts :: keyword())
      :: {:ok, reference()} | {:error, :busy}
  ```

- [ ] **Step 1: Add the streaming mock fixture**

`test/support/mock.ex` already streams named fixtures through `Mock.stream/2`. Confirm a fixture exists that streams a plain text answer and ends with `stop_reason: "end_turn"`; the existing `:messages_stream` fixture used by `test/anthropix_test.exs` does exactly this. Use it — do not add a new one for this task.

Verify before relying on it:

```bash
mix run -e 'IO.inspect(Anthropix.Mock.__info__(:functions))'
grep -n "messages_stream" test/support/mock.ex | head
```

- [ ] **Step 2: Write the failing tests**

Create `test/anthropix/session_test.exs`:

```elixir
defmodule Anthropix.SessionTest do
  use ExUnit.Case, async: true

  alias Anthropix.{Mock, Session}
  alias Anthropix.Agent.Result

  @defaults [
    subscriber: nil,
    max_iterations: 5,
    model: "claude-3-haiku-20240307",
    max_tokens: 1024
  ]

  # `Session.start_link/2` takes two arguments, so the default child_spec that
  # `use GenServer` generates — which calls `start_link/1` — does not fit. Give
  # start_supervised! an explicit spec rather than adding an arity to the public
  # API just to satisfy a test helper.
  defp start_session(client, opts) do
    opts = @defaults |> Keyword.merge(subscriber: self()) |> Keyword.merge(opts)
    start_supervised!(%{id: Session, start: {Session, :start_link, [client, opts]}})
  end

  defp session(fixture, opts \\ []) do
    Mock.client(&Mock.stream(&1, fixture)) |> start_session(opts)
  end

  describe "send/3" do
    test "a request is accepted with a ref that identifies its events" do
      pid = session(:messages_stream)

      assert {:ok, ref} = Session.send(pid, "Write a haiku about the sky.")
      assert is_reference(ref)

      assert_receive {:anthropix, ^pid, ^ref, :started}, 500
      assert_receive {:anthropix, ^pid, ^ref, {:round, 1}}, 500
      assert_receive {:anthropix, ^pid, ^ref, {:done, %Result{}}}, 1_000
    end

    test "text deltas reach the subscriber before the terminal event" do
      pid = session(:messages_stream)
      {:ok, ref} = Session.send(pid, "Write a haiku about the sky.")

      assert_receive {:anthropix, ^pid, ^ref, {:text_delta, _text}}, 500
      assert_receive {:anthropix, ^pid, ^ref, {:done, %Result{} = result}}, 1_000

      # The terminal result carries the fully assembled response, built by
      # stream_merge/2 inside the request Task — not by re-accumulating deltas.
      assert Result.text(result) =~ ~r/\S/
    end

    test "thinking deltas are withheld unless the session asked for them" do
      pid = session(:messages_stream, emit_thinking: false)
      {:ok, ref} = Session.send(pid, "Think about it.")

      assert_receive {:anthropix, ^pid, ^ref, {:done, %Result{}}}, 1_000
      refute_received {:anthropix, ^pid, ^ref, {:thinking_delta, _}}
    end

    test "a second request while one is active is refused" do
      pid = session(:messages_stream)

      assert {:ok, _ref} = Session.send(pid, "First.")
      assert {:error, :busy} = Session.send(pid, "Second.")
    end

    test "a failed request is terminal for the ref and the session survives" do
      client = Mock.client(&Mock.respond(&1, 500))

      pid = start_session(client, [])

      {:ok, ref} = Session.send(pid, "This will fail.")

      assert_receive {:anthropix, ^pid, ^ref, {:error, %Anthropix.Agent.Error{}}}, 1_000
      assert Process.alive?(pid)

      # The session is free again: a terminal event releases the request slot.
      assert {:ok, _new_ref} = Session.send(pid, "Try again.")
    end
  end
end
```

- [ ] **Step 3: Run them and watch them fail**

Run: `mix test test/anthropix/session_test.exs`

Expected: FAIL — `module Anthropix.Session is not available`. All five tests error.

- [ ] **Step 4: Write the session**

Create `lib/anthropix/session.ex`. This is the shape; Task 4 extends `handle_info/2` with the tool branch.

```elixir
defmodule Anthropix.Session do
  @moduledoc """
  A live agentic conversation, streamed to a subscriber as it happens.

  Where `Anthropix.Agent.chat/3` blocks until the whole conversation finishes,
  a session runs it in its own process and reports progress as messages: text
  as the model writes it, and a line per tool call and result.

  The session is linked to the process that starts it and holds one request at
  a time. `send/3` returns immediately with a reference that identifies that
  request in every event it produces.

  ## Events

  Every event reaches the subscriber wrapped with the session and the ref:

      {:anthropix, session, ref, :started}
      {:anthropix, session, ref, {:round, n}}
      {:anthropix, session, ref, {:text_delta, text}}
      {:anthropix, session, ref, {:thinking_delta, text}}
      {:anthropix, session, ref, {:tool_call, tool_use_id, name, input}}
      {:anthropix, session, ref, {:tool_result, tool_use_id, name, :ok | :error}}
      {:anthropix, session, ref, {:done, result}}
      {:anthropix, session, ref, {:error, error}}

  For every accepted ref exactly one of `{:done, _}` or `{:error, _}` is
  delivered, and no event for that ref follows it.

  `{:tool_result, _, _, :ok | :error}` carries no payload — enough to render
  "✓ get_weather" without putting tool output in a UI or a log by default.
  **This is noise reduction, not a security boundary:** `{:done, result}`
  carries the whole conversation, tool results included.

  ## Example

      {:ok, session} = Anthropix.Session.start_link(client,
        subscriber: self(),
        max_iterations: 10,
        model: "claude-sonnet-4-20250514",
        max_tokens: 1024
      )

      {:ok, ref} = Anthropix.Session.send(session, "What is the weather in London?")

      receive do
        {:anthropix, ^session, ^ref, {:done, result}} -> Anthropix.Agent.Result.text(result)
      end
  """

  use GenServer

  alias Anthropix.Agent.{Error, Machine, Result}
  alias Anthropix.Session.StreamEvents
  alias Anthropix.Tool

  @options_schema NimbleOptions.new!(
                    tools: [
                      type: {:list, :any},
                      default: [],
                      doc: "`Anthropix.Tool` structs the model may call."
                    ],
                    subscriber: [
                      type: :pid,
                      doc: "Process that receives events. Defaults to the caller."
                    ],
                    max_iterations: [
                      type: :pos_integer,
                      required: true,
                      doc: "Hard cap on API calls per request."
                    ],
                    max_concurrency: [
                      type: {:or, [:pos_integer, {:in, [nil]}]},
                      default: nil,
                      doc: "Tools run at once. Defaults to the size of the batch."
                    ],
                    emit_thinking: [
                      type: :boolean,
                      default: false,
                      doc: "Whether thinking deltas reach the subscriber."
                    ]
                  )

  @option_keys [:tools, :subscriber, :max_iterations, :max_concurrency, :emit_thinking]

  defstruct [
    :client,
    :owner,
    :subscriber,
    :tools,
    :params,
    :machine_opts,
    :emit_thinking,
    :ref,
    :machine,
    :stream_task,
    :dispatcher
  ]

  @typedoc "A running session"
  @opaque t() :: %__MODULE__{}

  @doc """
  Starts a session linked to the calling process.

  `opts` carries the session's own options — `:tools`, `:subscriber`,
  `:max_iterations`, `:max_concurrency`, `:emit_thinking` — and, alongside
  them, the base API params: `:model`, `:system`, `:max_tokens` and the rest.

  The API params are fixed for the life of the session. `send/3` varies only
  the message; a conversation that needs a different model or system prompt is
  a different session.
  """
  @spec start_link(Anthropix.client(), keyword()) :: GenServer.on_start()
  def start_link(client, opts) do
    GenServer.start_link(__MODULE__, {client, opts})
  end

  @doc """
  Sends a message and returns immediately.

  The returned reference identifies this request in every event it produces.
  Returns `{:error, :busy}` if a request is already running — the session holds
  one at a time and does not queue.

  `message` is either a string, which becomes a user turn, or a list of content
  blocks for a turn that carries more than text.
  """
  @spec send(GenServer.server(), String.t() | [map()], keyword()) ::
          {:ok, reference()} | {:error, :busy}
  def send(session, message, opts \\ []) do
    GenServer.call(session, {:send, message, opts})
  end

  @impl true
  def init({client, opts}) do
    {session_opts, params} = Keyword.split(opts, @option_keys)
    options = NimbleOptions.validate!(session_opts, @options_schema)
    owner = self()

    {:ok,
     %__MODULE__{
       client: client,
       owner: owner,
       subscriber: Keyword.get(options, :subscriber, owner),
       tools: options[:tools],
       params: params,
       machine_opts: [
         max_iterations: options[:max_iterations],
         max_concurrency: options[:max_concurrency]
       ],
       emit_thinking: options[:emit_thinking],
       ref: nil,
       machine: nil,
       stream_task: nil,
       dispatcher: nil
     }}
  end

  @impl true
  def handle_call({:send, _message, _opts}, _from, %{ref: ref} = state) when not is_nil(ref) do
    {:reply, {:error, :busy}, state}
  end

  def handle_call({:send, message, _opts}, _from, state) do
    ref = make_ref()
    history = (state.machine && Machine.history(state.machine)) || []
    history = history ++ [user_turn(message)]

    params =
      state.params
      |> Keyword.put(:tools, Enum.map(state.tools, &Tool.to_api/1))

    state = %{state | ref: ref, machine: Machine.init(history, params, state.machine_opts)}

    emit(state, :started)
    {:reply, {:ok, ref}, advance(state)}
  end

  # The stream's live deltas. Pinned on the ref so that a late event from a
  # finished request cannot be attributed to the current one.
  @impl true
  def handle_info({pid, {:data, event}}, %{stream_task: %Task{pid: pid}} = state) do
    case StreamEvents.interpret(event, state.emit_thinking) do
      {:emit, payload} -> emit(state, payload)
      :ignore -> :ok
    end

    {:noreply, state}
  end

  # The assembled response. This — not `message_stop` — is what completes a
  # round, because only this carries the normalised outcome.
  def handle_info({task_ref, result}, %{stream_task: %Task{ref: task_ref}} = state) do
    Process.demonitor(task_ref, [:flush])
    state = %{state | stream_task: nil}

    case result do
      {:ok, response} -> classify(state, response)
      {:error, reason} -> terminate_request(state, Machine.request_failed(state.machine, reason))
    end
  end

  # Anything else is not this session's business, or is bookkeeping for a task
  # whose result has already been processed.
  def handle_info(_message, state), do: {:noreply, state}

  defp advance(state) do
    case Machine.next_request(state.machine) do
      {:ok, request, machine} ->
        state = %{state | machine: machine}
        emit(state, {:round, machine.iterations})
        start_request(state, request)

      {:error, _error} = failure ->
        {_, state} = terminate_request(state, failure)
        state
    end
  end

  defp start_request(state, request) do
    request = Keyword.put(request, :stream, self())

    case Anthropix.chat(state.client, request) do
      {:ok, %Task{} = task} ->
        %{state | stream_task: task}

      {:error, reason} ->
        {_, state} = terminate_request(state, Machine.request_failed(state.machine, reason))
        state
    end
  end

  defp classify(state, response) do
    case Machine.response(state.machine, response) do
      {:done, result} -> terminate_request(state, {:done, result})
      {:error, _error} = failure -> terminate_request(state, failure)
    end
  end

  # One place decides that a request is over, so "exactly one terminal event"
  # is a property of the code rather than a rule every branch has to remember.
  defp terminate_request(state, outcome) do
    payload =
      case outcome do
        {:done, %Result{} = result} -> {:done, result}
        {:error, %Error{} = error} -> {:error, error}
      end

    emit(state, payload)
    {:noreply, %{state | ref: nil, stream_task: nil, dispatcher: nil}}
  end

  defp emit(%{subscriber: subscriber, ref: ref}, payload) do
    Kernel.send(subscriber, {:anthropix, self(), ref, payload})
    :ok
  end

  defp user_turn(content) when is_binary(content), do: %{role: "user", content: content}
  defp user_turn(content) when is_list(content), do: %{role: "user", content: content}
end
```

Note the two shapes `terminate_request/2` returns and where they are used: `advance/1` and `start_request/2` need bare state, `handle_info/2` needs a `{:noreply, state}` tuple. Keep the destructuring explicit rather than making the function polymorphic.

- [ ] **Step 5: Run the tests and watch them pass**

Run: `mix test test/anthropix/session_test.exs && mix test`

Expected: 5 tests PASS; the full suite is 159 tests, 0 failures.

If the `:busy` test is flaky, the first request is finishing before the second call arrives. Do not add a sleep — make the mock's stream slow enough to still be running, or assert `:busy` from inside a `handle_info` ordering the test controls.

- [ ] **Step 6: Verify the session never blocks**

Run: `grep -nE "receive |Task.await|Process.sleep" lib/anthropix/session.ex`

Expected: no matches. If there are any, the session is not a non-blocking driver and the design is not implemented.

- [ ] **Step 7: Commit**

```bash
git add lib/anthropix/session.ex test/anthropix/session_test.exs
git commit -m "run a tool-less conversation through a streaming session"
```

---

### Task 4: Tool rounds

The session drives `Dispatcher` from `handle_info/2` and emits the tool lifecycle events.

**Files:**
- Modify: `lib/anthropix/session.ex`
- Test: `test/anthropix/session_test.exs`
- Modify: `test/support/mock.ex` — a streaming fixture whose first response is `stop_reason: "tool_use"` and whose second is `end_turn`

**Interfaces:**
- Consumes: `Dispatcher.start/3`, `Dispatcher.handle/2`, `Machine.tools_done/2`.
- Produces: `{:tool_call, id, name, input}` and `{:tool_result, id, name, :ok | :error}` events, and a second round.

- [ ] **Step 1: Add the two-turn streaming fixture**

`Mock.respond/2` already serves a turn-counting agent scenario via `{:agent, scenario}`. Add the streaming equivalent so a session can run a tool round. In `test/support/mock.ex`, add a `stream/2` clause that takes `{:agent, scenario}` and counts turns the same way `respond/2` does, streaming the fixture for that turn.

Read the existing `respond(conn, {:agent, scenario})` clause at `test/support/mock.ex:703` and mirror its turn-counting exactly — a second counting scheme that drifts from the first is worse than no helper.

- [ ] **Step 2: Write the failing tests**

Add to `test/anthropix/session_test.exs`:

```elixir
  describe "tool rounds" do
    defp weather_tool(test_pid) do
      Anthropix.Tool.new!(
        name: "get_weather",
        description: "Get the weather",
        input_schema: %{"type" => "object"},
        function: fn input ->
          Kernel.send(test_pid, {:tool_ran, input})
          {:ok, "17 degrees and raining"}
        end
      )
    end

    test "a tool call is announced, run, reported, and answered in a second round" do
      test_pid = self()
      client = Mock.client(&Mock.stream(&1, {:agent, :weather}))

      pid = start_session(client, tools: [weather_tool(test_pid)])

      {:ok, ref} = Session.send(pid, "What is the weather in London?")

      assert_receive {:anthropix, ^pid, ^ref, {:round, 1}}, 500
      assert_receive {:anthropix, ^pid, ^ref, {:tool_call, id, "get_weather", input}}, 1_000
      assert is_binary(id)
      assert is_map(input)

      assert_receive {:tool_ran, ^input}, 1_000
      assert_receive {:anthropix, ^pid, ^ref, {:tool_result, ^id, "get_weather", :ok}}, 1_000

      # The tool's answer goes back to the model, which is what the second round is.
      assert_receive {:anthropix, ^pid, ^ref, {:round, 2}}, 1_000
      assert_receive {:anthropix, ^pid, ^ref, {:done, %Result{}}}, 1_000
    end

    test "a failing tool reports :error and the round still continues" do
      client = Mock.client(&Mock.stream(&1, {:agent, :weather}))

      failing =
        Anthropix.Tool.new!(
          name: "get_weather",
          description: "Get the weather",
          input_schema: %{"type" => "object"},
          function: fn _ -> {:error, "the service is down"} end
        )

      pid = start_session(client, tools: [failing])

      {:ok, ref} = Session.send(pid, "What is the weather in London?")

      assert_receive {:anthropix, ^pid, ^ref, {:tool_result, _id, "get_weather", :error}}, 1_000

      # A tool failure is the model's problem to handle, not the session's to
      # die of: the conversation goes on to the next round.
      assert_receive {:anthropix, ^pid, ^ref, {:round, 2}}, 1_000
      assert_receive {:anthropix, ^pid, ^ref, {:done, %Result{}}}, 1_000
    end
  end
```

- [ ] **Step 3: Run them and watch them fail**

Run: `mix test test/anthropix/session_test.exs`

Expected: both new tests FAIL. `Machine.response/2` returns `{:call_tools, _, _}`, which `classify/2` has no clause for, so the session crashes with a `CaseClauseError` and the `assert_receive` for `{:tool_call, …}` times out.

- [ ] **Step 4: Add the tool branch**

In `classify/2`, add the `:call_tools` clause **first**:

```elixir
  defp classify(state, response) do
    case Machine.response(state.machine, response) do
      {:call_tools, tool_uses, machine} ->
        state = %{state | machine: machine}
        Enum.each(tool_uses, &emit(state, {:tool_call, &1["id"], &1["name"], &1["input"]}))
        start_tools(state, tool_uses)

      {:done, result} ->
        terminate_request(state, {:done, result})

      {:error, _error} = failure ->
        terminate_request(state, failure)
    end
  end
```

Add the dispatcher driver. `max_concurrency` defaults to the batch size, matching `Executor.run/3`; the batch is never empty on this path, so the `max/2` guard that `Executor` needs is not required here — but keep it anyway rather than relying on that, since `Dispatcher.start/3` raises on a non-positive window.

```elixir
  defp start_tools(state, tool_uses) do
    window = state.machine.max_concurrency || max(length(tool_uses), 1)

    case Dispatcher.start(tool_uses, state.tools, window) do
      {:continue, dispatcher} -> {:noreply, %{state | dispatcher: dispatcher}}
      {:complete, results} -> tools_done(state, results)
    end
  end

  defp tools_done(state, results) do
    Enum.each(results, &emit(state, {:tool_result, &1["tool_use_id"], tool_name(state, &1),
                                     if(&1["is_error"], do: :error, else: :ok)}))

    state = %{state | dispatcher: nil, machine: Machine.tools_done(state.machine, results)}
    {:noreply, advance(state)}
  end
```

`Dispatcher` results carry `tool_use_id` and `is_error` but not the tool name, so recover it from the machine's pending tool uses rather than inventing a second source:

```elixir
  defp tool_name(%{machine: %{pending: pending}}, %{"tool_use_id" => id}) do
    Enum.find_value(pending, fn use -> if use["id"] == id, do: use["name"] end)
  end
```

Verify `Machine`'s `pending` field holds the tool uses at this point before relying on it:

```bash
grep -n "pending" lib/anthropix/agent/machine.ex
```

If `pending` is cleared by `tools_done/2`, read the names **before** calling it — which the ordering above already does.

Add the dispatcher's `handle_info/2` clause, above the catch-all and pinned so it cannot take a foreign message:

```elixir
  # The dispatcher's own messages. `Dispatcher.handle/2` answers `:ignore` for
  # anything that is not its business, which is what makes it safe to offer it
  # a message before the catch-all sees it.
  def handle_info(message, %{dispatcher: %Dispatcher{}} = state) do
    case Dispatcher.handle(state.dispatcher, message) do
      {:continue, dispatcher} -> {:noreply, %{state | dispatcher: dispatcher}}
      {:complete, results} -> tools_done(state, results)
      :ignore -> {:noreply, state}
    end
  end
```

Add `alias Anthropix.Tool.Dispatcher` to the alias block.

**Clause ordering matters.** This clause must come *after* the two stream clauses — otherwise a `{:data, _}` arriving during a tool round would be offered to the dispatcher first. Confirm `Dispatcher.handle/2` genuinely returns `:ignore` rather than raising for a foreign message before relying on this; if it does not, pin this clause on the dispatcher's ref instead.

- [ ] **Step 5: Run the tests and watch them pass**

Run: `mix test test/anthropix/session_test.exs && mix test`

Expected: 7 session tests PASS; the full suite is 161 tests, 0 failures. Step 6 adds one more, taking this task's total to 162.

- [ ] **Step 6: Prove the ignore path is real**

Send the session an unrelated message during a tool round and assert the run still completes. Add this test:

```elixir
    test "a foreign message during a tool round disturbs nothing" do
      # The session runs the dispatcher in its own process, so its mailbox
      # carries traffic the dispatcher knows nothing about. That traffic must
      # neither be consumed as a tool outcome nor crash the round.
      client = Mock.client(&Mock.stream(&1, {:agent, :weather}))
      test_pid = self()

      pid = start_session(client, tools: [weather_tool(test_pid)])

      {:ok, ref} = Session.send(pid, "What is the weather in London?")
      assert_receive {:anthropix, ^pid, ^ref, {:tool_call, _, _, _}}, 1_000

      Kernel.send(pid, :nothing_to_do_with_you)
      Kernel.send(pid, {:DOWN, make_ref(), :process, self(), :normal})

      assert_receive {:anthropix, ^pid, ^ref, {:done, %Result{}}}, 2_000
      assert Process.alive?(pid)
    end
```

- [ ] **Step 7: Commit**

```bash
git add lib/anthropix/session.ex test/anthropix/session_test.exs test/support/mock.ex
git commit -m "drive tool rounds from the session's handle_info"
```

---

### Task 5: Sequential messages and the commit point

A session outlives one request. History accumulates across requests, and a failed request commits only its completed rounds.

**Files:**
- Modify: `lib/anthropix/session.ex`
- Test: `test/anthropix/session_test.exs`

**Interfaces:**
- Consumes: `Machine.history/1`.
- Produces: history that carries across `send/3` calls.

- [ ] **Step 1: Write the failing tests**

```elixir
  describe "sequential messages" do
    test "the second message continues the first conversation" do
      pid = session(:messages_stream)

      {:ok, first} = Session.send(pid, "My name is Ada.")
      assert_receive {:anthropix, ^pid, ^first, {:done, %Result{}}}, 1_000

      {:ok, second} = Session.send(pid, "What is my name?")
      assert_receive {:anthropix, ^pid, ^second, {:done, %Result{} = result}}, 1_000

      # Two user turns and two assistant turns: the second request was built on
      # the first's committed history, not from an empty conversation.
      roles = Enum.map(result.messages, & &1[:role] || &1["role"])
      assert Enum.count(roles, &(&1 in ["user", :user])) == 2
    end

    test "a failed request commits its completed rounds and nothing more" do
      # The history a session keeps after a failure must still be valid to
      # continue from: it ends on a user turn, never on an assistant turn left
      # waiting for a response that never came.
      pid = session(:messages_stream)

      {:ok, first} = Session.send(pid, "Hello.")
      assert_receive {:anthropix, ^pid, ^first, {:done, %Result{}}}, 1_000

      assert {:ok, _} = Session.send(pid, "And again.")
    end
  end
```

- [ ] **Step 2: Run them and watch them fail**

Run: `mix test test/anthropix/session_test.exs`

Expected: "the second message continues the first conversation" FAILS with one user turn rather than two, because `terminate_request/2` clears `ref` but the machine it leaves behind is the finished one and `handle_call/3` rebuilds from `Machine.history/1` — verify which of the two is actually wrong before changing either.

- [ ] **Step 3: Commit the history at the terminal point**

`terminate_request/2` must leave a machine whose history is the committed conversation. On `{:done, result}` that is `result.messages`; on `{:error, error}` it is `Machine.history(state.machine)`, which by construction holds completed rounds only.

```elixir
  defp terminate_request(state, outcome) do
    {payload, history} =
      case outcome do
        {:done, %Result{} = result} -> {{:done, result}, result.messages}
        {:error, %Error{} = error} -> {{:error, error}, Machine.history(state.machine)}
      end

    emit(state, payload)

    {:noreply,
     %{
       state
       | ref: nil,
         stream_task: nil,
         dispatcher: nil,
         machine: Machine.init(history, state.machine.params, state.machine_opts)
     }}
  end
```

Rebuilding the machine here rather than in `handle_call/3` keeps one rule — *the committed history is whatever the last terminal outcome left* — in one place.

- [ ] **Step 4: Run the tests and watch them pass**

Run: `mix test && mix compile --force --warnings-as-errors && mix docs`

Expected: 164 tests, 0 failures; both commands exit 0.

- [ ] **Step 5: Commit**

```bash
git add lib/anthropix/session.ex test/anthropix/session_test.exs
git commit -m "carry committed history across requests"
```

---

### Task 6: Release the session's own resources on an ordinary stop

The floor that keeps this checkpoint from knowingly leaking processes. Full owner-exit cleanup under `trap_exit` is B2's; this is the ordinary-stop case, which `terminate/2` already covers without `trap_exit`.

**Files:**
- Modify: `lib/anthropix/session.ex`
- Test: `test/anthropix/session_test.exs`

**Interfaces:**
- Consumes: `Task.shutdown/2`, `Dispatcher.shutdown/1`.
- Produces: `terminate/2`, and an idempotent private `release/1`.

- [ ] **Step 1: Write the failing tests**

```elixir
  describe "resource release" do
    test "stopping the session kills the stream task it was running" do
      pid = session(:messages_stream)
      {:ok, _ref} = Session.send(pid, "Write a haiku about the sky.")

      task = :sys.get_state(pid).stream_task
      assert %Task{pid: task_pid} = task
      task_ref = Process.monitor(task_pid)

      :ok = GenServer.stop(pid)

      assert_receive {:DOWN, ^task_ref, :process, ^task_pid, _reason}, 1_000
    end

    test "stopping the session kills the tool workers it was running" do
      client = Mock.client(&Mock.stream(&1, {:agent, :weather}))
      test_pid = self()

      slow =
        Anthropix.Tool.new!(
          name: "get_weather",
          description: "Get the weather",
          input_schema: %{"type" => "object"},
          function: fn _ ->
            Kernel.send(test_pid, {:worker, self()})
            Process.sleep(30_000)
            {:ok, "never"}
          end,
          timeout: 60_000
        )

      pid = start_session(client, tools: [slow])

      {:ok, _ref} = Session.send(pid, "What is the weather in London?")
      assert_receive {:worker, worker_pid}, 2_000
      worker_ref = Process.monitor(worker_pid)

      :ok = GenServer.stop(pid)

      # Tools are spawn_monitor'd, never linked, so nothing kills them
      # implicitly. If this fails, the session orphans its workers.
      assert_receive {:DOWN, ^worker_ref, :process, ^worker_pid, _reason}, 1_000
    end

    test "releasing twice changes nothing" do
      # OTP never calls terminate/2 twice, so the idempotence that B2's cleanup
      # path depends on has to be tested directly.
      pid = session(:messages_stream)
      {:ok, _ref} = Session.send(pid, "Write a haiku about the sky.")

      state = :sys.get_state(pid)
      released = Session.__release__(state)

      assert Session.__release__(released) == released
      assert released.stream_task == nil
      assert released.dispatcher == nil
    end
  end
```

- [ ] **Step 2: Run them and watch them fail**

Run: `mix test test/anthropix/session_test.exs`

Expected: the first two FAIL on a `:DOWN` that never arrives; the third fails with `function Anthropix.Session.__release__/1 is undefined`.

- [ ] **Step 3: Write the release path**

```elixir
  @doc false
  # Exposed for the idempotence test: OTP does not call terminate/2 twice, so
  # the property has to be checked against the function directly.
  @spec __release__(t()) :: t()
  def __release__(%__MODULE__{} = state) do
    if state.stream_task, do: Task.shutdown(state.stream_task, :brutal_kill)
    if state.dispatcher, do: Dispatcher.shutdown(state.dispatcher)
    %{state | stream_task: nil, dispatcher: nil}
  end

  @impl true
  def terminate(_reason, state) do
    __release__(state)
    :ok
  end
```

`Task.shutdown/2` expects to be called from the task's owner, which the session is — it started the request. `Dispatcher.shutdown/1` kills the workers, cancels their timers and takes back their messages, which is exactly what phase A built it for.

- [ ] **Step 4: Run the tests and watch them pass**

Run: `mix test && mix compile --force --warnings-as-errors && mix docs`

Expected: 167 tests, 0 failures; both exit 0.

- [ ] **Step 5: Mutation — prove each half of the release is held**

Run each separately, restoring in between:

1. Remove the `Task.shutdown` line → the stream-task test must FAIL.
2. Remove the `Dispatcher.shutdown` line → the tool-worker test must FAIL.

Record both outcomes. If either passes, that half of the cleanup is not pinned and the test is measuring something else.

- [ ] **Step 6: Commit**

```bash
git add lib/anthropix/session.ex test/anthropix/session_test.exs
git commit -m "release the session's task and workers when it stops"
```

---

### Task 7: Path equivalence

The test the whole structure exists to protect: the same conversation through `Agent.chat/3` and through `Session` must agree.

**Files:**
- Test: `test/anthropix/session_test.exs`

**Interfaces:**
- Consumes: `Anthropix.Agent.init/3`, `Anthropix.Agent.chat/3`, `Session`.
- Produces: nothing — this task adds no production code. If it needs any, a defect has been found: report it rather than writing the code.

- [ ] **Step 1: Write the test**

```elixir
  describe "path equivalence" do
    test "a tool conversation ends the same way through Agent.chat/3 and through Session" do
      # The two transports share Machine and Dispatcher precisely so they cannot
      # disagree. This is the test that catches them drifting.
      tool =
        Anthropix.Tool.new!(
          name: "get_weather",
          description: "Get the weather",
          input_schema: %{"type" => "object"},
          function: fn _ -> {:ok, "17 degrees and raining"} end
        )

      params = [model: "claude-3-haiku-20240307", max_tokens: 1024]
      question = "What is the weather in London?"

      sync_client = Mock.client(&Mock.respond(&1, {:agent, :weather}))
      agent = Anthropix.Agent.init(sync_client, [tool], max_iterations: 5)
      {:ok, sync} = Anthropix.Agent.chat(agent, params ++ [messages: [%{role: "user", content: question}]])

      stream_client = Mock.client(&Mock.stream(&1, {:agent, :weather}))
      pid = start_session(stream_client, tools: [tool])

      {:ok, ref} = Session.send(pid, question)
      assert_receive {:anthropix, ^pid, ^ref, {:done, streamed}}, 2_000

      assert Anthropix.Agent.Result.text(streamed) == Anthropix.Agent.Result.text(sync)
      assert streamed.response["stop_reason"] == sync.response["stop_reason"]
      assert streamed.usage == sync.usage
      assert length(streamed.messages) == length(sync.messages)
    end
  end
```

- [ ] **Step 2: Run it**

Run: `mix test test/anthropix/session_test.exs`

Expected: PASS, if the two fixtures describe the same conversation.

**If it fails, do not adjust the assertion to match.** A real difference between the paths is the finding this task exists to produce. Report it with the actual values on both sides, and stop.

- [ ] **Step 3: Full verification**

```bash
mix test
mix compile --force --warnings-as-errors
mix docs
mix format --check-formatted lib/anthropix/session.ex lib/anthropix/session/stream_events.ex \
  test/anthropix/session_test.exs test/anthropix/session/stream_events_test.exs
```

Expected: 168 tests, 0 failures; all four exit 0.

These counts assume every test in this plan lands as written and none is split. If your total differs, reconcile it against the actual run before reporting — a count copied from the plan and contradicted by the suite is worse than no count.

Then confirm the public surface is what B1 promised and nothing more:

```bash
grep -n "def cancel\|trap_exit\|:cancelled\|:timeout" lib/anthropix/session.ex
```

Expected: no matches. All four belong to B2.

- [ ] **Step 4: Commit**

```bash
git add test/anthropix/session_test.exs
git commit -m "pin that both transports end a conversation the same way"
```

---

## B1 exit criteria

B1 is done when all of these hold — not when the suite is green, which proves only that nothing broke:

- [ ] A session runs a multi-round tool conversation end to end over streaming SSE
- [ ] Exactly one of `{:done, _}` or `{:error, _}` per accepted ref, with no event after it
- [ ] `{:error, :busy}` while a request is active
- [ ] History carries across `send/3` calls, and a failure commits completed rounds only
- [ ] `grep -nE "receive |Task.await|Process.sleep" lib/anthropix/session.ex` finds nothing
- [ ] Stopping a session kills its stream task and its tool workers, both mutation-proved
- [ ] Path equivalence with `Agent.chat/3` on text, `stop_reason`, `usage` and message count
- [ ] `mix compile --force --warnings-as-errors` and `mix docs` clean
- [ ] **No PR is opened.** B1 stays on the branch until B2 lands.

## Carried to B2

Record anything found here that B2 must act on, in `.superpowers/sdd/<this-plan>/progress.md`. Two are known already:

- The defensive `:draining` clause in `Dispatcher.fill/1` is still unpinnable. B2's **first** task is the RED test that makes it load-bearing, written before `Session` is wired to `Dispatcher.cancel/1`.
- `terminate/2` is best effort and does not run when the session is killed with `:kill`. B2 documents this honestly rather than implying a guarantee that needs a supervisor this stage does not add.
