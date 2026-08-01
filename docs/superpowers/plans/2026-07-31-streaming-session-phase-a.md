# Streaming Session — Phase A Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Rebuild the agent loop's internals as two state machines over messages, so that phase B's non-blocking session and phase A's blocking API can drive the same logic — with no new public surface and no change in public behaviour.

**Architecture:** `Anthropix.Agent.Machine` owns the conversation protocol with no I/O. `Anthropix.Tool.Dispatcher` owns tool execution — concurrency window, per-tool deadlines, cancellation — spawning processes but never waiting on them. `Anthropix.Agent.Loop` and `Anthropix.Tool.Executor` become thin blocking drivers of those two, keeping their current signatures and behaviour exactly.

**Tech Stack:** Elixir 1.19 / OTP 28, Req 0.5, Jason 1.4, NimbleOptions 1.1, ExUnit with Plug-based mocks.

**Spec:** `docs/superpowers/specs/2026-07-31-streaming-session-design.md` — phase A is the "Delivery" section's first phase.

## Global Constraints

- Test-driven throughout. Write the failing test, run it, watch it fail for the right reason, then implement. Never write implementation first.
- **No new public modules and no change to any public contract.** `Anthropix.Agent`, `Anthropix.Agent.chat/3`, `Anthropix.Tool`, `Anthropix.Agent.Result` and `Anthropix.Agent.Error` keep their current surface. `Machine` and `Dispatcher` are `@moduledoc false`.
- `mix test` must end at 0 failures, `mix compile --force --warnings-as-errors` must exit 0, and `mix docs` must exit 0 with zero warnings, before every commit.
- Commit messages: lowercase summary, imperative, no `feat:`/`fix:` prefixes — match the existing log (`document what Anthropix.APIError carries and when it's raised`).
- **Passing the existing 103 tests is necessary but not sufficient.** They were written against the old structure and exercise the old entry points, which keep working. `Machine` and `Dispatcher` must carry their own tests, including the dispatcher's cancellable draining — even though `Session` does not exist yet to drive it.
- The model must never receive a stacktrace, an exception message, or the contents of an error reason. The seven `tool_result` message strings are reproduced verbatim wherever they move.
- Two usage mergers with opposite semantics must not be confused: `merge_stream_usage/2` overwrites per key (cumulative snapshot within one response), `sum_turn_usage/2` adds numbers (independent completed turns). Each says in a comment why it is not the other.

## File Structure

| File | Responsibility |
| --- | --- |
| `lib/anthropix.ex` | Modified: `merge_stream_usage/2` and the `message_delta` clause |
| `lib/anthropix/agent/machine.ex` | Create: conversation state machine, no I/O |
| `lib/anthropix/tool/dispatcher.ex` | Create: tool execution state machine + result shaping |
| `lib/anthropix/tool/executor.ex` | Rewritten: blocking driver of `Dispatcher` |
| `lib/anthropix/agent/loop.ex` | Rewritten: blocking driver of `Machine` |
| `test/anthropix/agent/machine_test.exs` | Create |
| `test/anthropix/tool/dispatcher_test.exs` | Create |
| `test/anthropix/tool/executor_test.exs` | Modified: `encode_content/1` tests move out |
| `test/anthropix_test.exs` | Modified: streaming usage tests |

---

### Task 1: Fix cumulative streaming usage

**Files:**
- Modify: `lib/anthropix.ex`
- Test: `test/anthropix_test.exs`

**Interfaces:**
- Produces: `Anthropix.merge_stream_usage/2` (private) — the `message_delta` clause of `stream_merge/2` now folds the event's top-level `usage` into the assembled response

The `message_delta` event carries the final counters at the event's top level; the current clause reads only `delta` and drops them. Measured against the existing fixtures: the streaming path reports `output_tokens => 4` where the synchronous path reports `65`.

Two details decide the fix, both from Anthropic's `MessageDeltaUsage` type: only `output_tokens` is required, so the merge is **per key** and not a substitution; and the values are **cumulative**, so within one response the operation is **overwrite**, not addition.

- [ ] **Step 1: RED — a test for the dropped counters**

Add to `test/anthropix_test.exs`, in the streaming describe block:

```elixir
    test "takes the final usage counters from the message_delta event" do
      {:ok, pid} = Anthropix.StreamCatcher.start_link()
      client = Mock.client(&Mock.stream(&1, :messages))

      assert {:ok, task} =
               Anthropix.chat(client,
                 model: "claude-3-sonnet-20240229",
                 messages: [%{role: "user", content: "Write a haiku."}],
                 stream: pid
               )

      assert {:ok, response} = Task.await(task)

      # message_start reports a provisional output_tokens; message_delta carries
      # the final count at the event's top level, outside "delta".
      assert response["usage"]["output_tokens"] == 34
      # Fields absent from the delta's usage must survive from message_start.
      assert response["usage"]["input_tokens"] == 18
      GenServer.stop(pid)
    end
```

- [ ] **Step 2: RED — a test that both transports agree**

Append in the same block:

```elixir
    test "the streamed response matches the synchronous one" do
      {:ok, pid} = Anthropix.StreamCatcher.start_link()
      params = [model: "claude-3-haiku-20240307", messages: [%{role: "user", content: "hi"}]]

      {:ok, task} =
        Anthropix.chat(Mock.client(&Mock.stream(&1, :messages_tools)), params ++ [stream: pid])

      {:ok, streamed} = Task.await(task)
      {:ok, sync} = Anthropix.chat(Mock.client(&Mock.respond(&1, :messages_tools)), params)

      assert streamed["stop_reason"] == sync["stop_reason"]
      assert streamed["usage"] == sync["usage"]

      # tool_use input is assembled from input_json_delta fragments on the
      # streaming path and arrives whole on the synchronous one.
      streamed_tool = Enum.find(streamed["content"], &(&1["type"] == "tool_use"))
      sync_tool = Enum.find(sync["content"], &(&1["type"] == "tool_use"))
      assert streamed_tool["input"] == sync_tool["input"]
      assert streamed_tool["name"] == sync_tool["name"]

      GenServer.stop(pid)
    end
```

- [ ] **Step 3: Run both tests and watch them fail**

Run: `mix test test/anthropix_test.exs`
Expected: both FAIL. The first on `output_tokens` — `34` expected, provisional value received. The second on `usage` inequality. If either passes, stop: the fixture is not exercising the path.

- [ ] **Step 4: GREEN — fold the event's usage in**

In `lib/anthropix.ex`, replace the `message_delta` clause of `stream_merge/2`:

```elixir
  defp stream_merge(res, %{"type" => "message_delta", "delta" => delta} = event) do
    update_in(res.body, fn body ->
      body
      |> Map.merge(delta)
      |> Map.update("usage", Map.get(event, "usage", %{}), fn usage ->
        merge_stream_usage(usage, Map.get(event, "usage", %{}))
      end)
    end)
  end
```

And add, next to it:

```elixir
  # The usage on a message_delta event is a cumulative snapshot, not an
  # increment: every field it carries already includes what message_start
  # reported. So present keys overwrite, and absent ones — only output_tokens
  # is required by the API — keep their earlier value.
  #
  # This is the opposite of Anthropix.Agent.Machine.sum_turn_usage/2, which adds,
  # because separate responses each report their own counters. Adding here would
  # double-count; overwriting there would lose every turn but the last.
  defp merge_stream_usage(previous, current) do
    Map.merge(previous, current)
  end
```

- [ ] **Step 5: Run the tests and watch them pass**

Run: `mix test test/anthropix_test.exs`
Expected: PASS.

- [ ] **Step 6: Verify the whole suite and a clean build**

Run: `mix test && mix compile --force --warnings-as-errors && mix docs`
Expected: 105 tests, 0 failures; both commands exit 0; `mix docs` emits no warnings.

- [ ] **Step 7: Commit**

```bash
git add lib/anthropix.ex test/anthropix_test.exs
git commit -m "take the final usage counters from the message_delta event"
```

---

### Task 2: Extract the conversation state machine

**Files:**
- Create: `lib/anthropix/agent/machine.ex`
- Test: `test/anthropix/agent/machine_test.exs`

**Interfaces:**
- Consumes: `%Anthropix.Agent.Result{}`, `%Anthropix.Agent.Error{}` (unchanged)
- Produces: `Machine.init/3`, `Machine.next_request/1`, `Machine.response/2`, `Machine.request_failed/2`, `Machine.tools_done/2`, `Machine.history/1`

This is stage one's `Loop` logic with every reference to sockets and processes removed. `Loop` is not touched in this task — it keeps working off its own copy until task 3.

`next_request/1` both builds the request and increments the iteration counter, so a failed call is counted identically by every driver. `response/2` stores the assistant response as a pending turn, so `tools_done/2` takes only results and no driver has to carry the response across a tool round.

- [ ] **Step 1: RED — write the machine's tests**

```elixir
defmodule Anthropix.Agent.MachineTest do
  use ExUnit.Case, async: true
  alias Anthropix.Agent.{Error, Machine, Result}

  @user [%{role: "user", content: "hi"}]
  @params [model: "m", messages: @user]
  @opts [max_iterations: 10, max_concurrency: nil]

  defp machine(opts \\ @opts), do: Machine.init(@user, @params, opts)

  defp response(stop_reason, content, usage \\ %{"input_tokens" => 1, "output_tokens" => 2}) do
    %{"id" => "msg_1", "stop_reason" => stop_reason, "content" => content, "usage" => usage}
  end

  defp tool_use(id \\ "toolu_1"),
    do: %{"type" => "tool_use", "id" => id, "name" => "get_weather", "input" => %{}}

  describe "next_request/1" do
    test "carries the current messages and counts the call" do
      assert {:ok, request, state} = Machine.next_request(machine())
      assert Keyword.get(request, :messages) == @user
      assert Keyword.get(request, :model) == "m"

      # The counter moves before the call, so a failure counts the same as a success.
      assert {:error, %Error{iterations: 1}} = Machine.request_failed(state, :boom)
    end

    test "refuses to start a request once the budget is spent" do
      state = machine(max_iterations: 0)
      assert {:error, %Error{reason: :max_iterations}} = Machine.next_request(state)
    end
  end

  describe "the iteration budget" do
    test "does not authorise a tool round once the budget is spent" do
      # max_iterations: 1 — the first response already spends the budget, so its
      # tools must not be authorised at all: their results could never be
      # delivered to the model, and running them would spend real side effects
      # for nothing.
      {:ok, _req, state} = Machine.next_request(machine(max_iterations: 1))

      result = Machine.response(state, response("tool_use", [tool_use()]))

      assert {:error, %Error{reason: :max_iterations, iterations: 1}} = result
      refute match?({:call_tools, _uses, _state}, result)
    end

    test "the budget error still carries the call that was made" do
      {:ok, _req, state} = Machine.next_request(machine(max_iterations: 1))
      usage = %{"input_tokens" => 7, "output_tokens" => 3}

      assert {:error, %Error{} = error} =
               Machine.response(state, response("tool_use", [tool_use()], usage))

      # The API call happened and is accounted for.
      assert error.iterations == 1
      assert error.usage == usage
      assert error.response["id"] == "msg_1"
      # The unfinished assistant turn is not committed.
      assert error.messages == @user
    end

    test "a round is authorised while the budget still allows another call" do
      {:ok, _req, state} = Machine.next_request(machine(max_iterations: 2))

      assert {:call_tools, [_use], _state} =
               Machine.response(state, response("tool_use", [tool_use()]))
    end
  end

  describe "response/2 classification" do
    setup do
      {:ok, _req, state} = Machine.next_request(machine())
      %{state: state}
    end

    test "tool_use with blocks continues", %{state: state} do
      assert {:call_tools, [%{"id" => "toolu_1"}], _state} =
               Machine.response(state, response("tool_use", [tool_use()]))
    end

    test "tool_use with no blocks is a protocol error", %{state: state} do
      assert {:error, %Error{reason: :inconsistent_response}} =
               Machine.response(state, response("tool_use", []))
    end

    test "another stop_reason with blocks is a protocol error", %{state: state} do
      assert {:error, %Error{reason: :inconsistent_response}} =
               Machine.response(state, response("max_tokens", [tool_use()]))
    end

    test "another stop_reason with no blocks is done", %{state: state} do
      content = [%{"type" => "text", "text" => "done"}]
      assert {:done, %Result{} = result} = Machine.response(state, response("end_turn", content))
      assert List.last(result.messages).content == content
    end
  end

  describe "usage" do
    test "sums across turns even when the field set differs" do
      {:ok, _r, state} = Machine.next_request(machine())

      {:call_tools, _u, state} =
        Machine.response(state, response("tool_use", [tool_use()], %{"input_tokens" => 10}))

      state = Machine.tools_done(state, [%{"type" => "tool_result", "tool_use_id" => "toolu_1"}])
      {:ok, _r, state} = Machine.next_request(state)

      usage = %{"input_tokens" => 20, "output_tokens" => 7}
      content = [%{"type" => "text", "text" => "ok"}]
      assert {:done, result} = Machine.response(state, response("end_turn", content, usage))

      assert result.usage["input_tokens"] == 30
      assert result.usage["output_tokens"] == 7
    end
  end

  describe "history/1 — the commit point" do
    test "an unfinished round is not committed" do
      {:ok, _r, state} = Machine.next_request(machine())
      {:call_tools, _u, state} = Machine.response(state, response("tool_use", [tool_use()]))

      # The assistant turn is pending, not committed: the round has no results yet.
      assert Machine.history(state) == @user
    end

    test "a completed round commits both messages atomically" do
      {:ok, _r, state} = Machine.next_request(machine())
      {:call_tools, _u, state} = Machine.response(state, response("tool_use", [tool_use()]))
      results = [%{"type" => "tool_result", "tool_use_id" => "toolu_1", "content" => "15"}]
      state = Machine.tools_done(state, results)

      assert [_user, assistant, user] = Machine.history(state)
      assert assistant.role == "assistant"
      assert user.role == "user"
      assert user.content == results
    end

    test "committed history ends on a user turn, so it can be continued" do
      {:ok, _r, state} = Machine.next_request(machine())
      {:call_tools, _u, state} = Machine.response(state, response("tool_use", [tool_use()]))
      state = Machine.tools_done(state, [%{"type" => "tool_result", "tool_use_id" => "toolu_1"}])

      assert List.last(Machine.history(state)).role == "user"
    end
  end

  describe "errors carry the work done so far" do
    test "a failed request keeps usage and history" do
      {:ok, _r, state} = Machine.next_request(machine())

      {:call_tools, _u, state} =
        Machine.response(state, response("tool_use", [tool_use()], %{"input_tokens" => 9}))

      state = Machine.tools_done(state, [%{"type" => "tool_result", "tool_use_id" => "toolu_1"}])
      {:ok, _r, state} = Machine.next_request(state)

      assert {:error, %Error{} = error} = Machine.request_failed(state, %{reason: :nope})
      assert error.iterations == 2
      assert error.usage["input_tokens"] == 9
      assert length(error.messages) == 3
      assert error.reason == %{reason: :nope}
    end
  end
end
```

- [ ] **Step 2: Run the tests and watch them fail**

Run: `mix test test/anthropix/agent/machine_test.exs`
Expected: every test FAILS with `module Anthropix.Agent.Machine is not available`.

- [ ] **Step 3: GREEN — write the machine**

```elixir
defmodule Anthropix.Agent.Machine do
  @moduledoc false

  alias Anthropix.Agent.{Error, Result}

  @type t() :: %__MODULE__{}

  defstruct [
    :params,
    :max_iterations,
    :max_concurrency,
    messages: [],
    usage: %{},
    iterations: 0,
    response: nil,
    pending: nil
  ]

  @spec init([map()], keyword(), keyword()) :: t()
  def init(history, params, opts) do
    %__MODULE__{
      params: params,
      messages: history,
      max_iterations: Keyword.fetch!(opts, :max_iterations),
      max_concurrency: Keyword.get(opts, :max_concurrency)
    }
  end

  @doc """
  Builds the next request and counts it.

  The counter moves here, before the call leaves, so that a request which fails
  in transport is counted exactly as one that succeeds. Leaving the increment to
  the drivers is how they would drift apart.
  """
  @spec next_request(t()) :: {:ok, keyword(), t()} | {:error, Error.t()}
  def next_request(%__MODULE__{iterations: i, max_iterations: max} = state) when i >= max do
    {:error, error(state, :max_iterations)}
  end

  def next_request(%__MODULE__{} = state) do
    request = Keyword.put(state.params, :messages, state.messages)
    {:ok, request, %{state | iterations: state.iterations + 1}}
  end

  @spec response(t(), map()) ::
          {:call_tools, [map()], t()} | {:done, Result.t()} | {:error, Error.t()}
  def response(%__MODULE__{} = state, response) do
    tool_uses = response |> Map.get("content", []) |> Enum.filter(&(&1["type"] == "tool_use"))

    state = %{
      state
      | usage: sum_turn_usage(state.usage, Map.get(response, "usage", %{})),
        response: response
    }

    case {response["stop_reason"], tool_uses} do
      {"tool_use", []} ->
        {:error, error(state, :inconsistent_response)}

      {"tool_use", tool_uses} ->
        authorise_tools(state, tool_uses, response)

      {_stop_reason, []} ->
        {:done, finish(response, state)}

      {_stop_reason, _tool_uses} ->
        {:error, error(state, :inconsistent_response)}
    end
  end

  @spec request_failed(t(), term()) :: {:error, Error.t()}
  def request_failed(%__MODULE__{} = state, reason), do: {:error, error(state, reason)}

  # The budget is checked here, before the tools are authorised, so a round whose
  # results could never be delivered is never started. Checking it only in
  # next_request/1 fires exactly one round too late: that is reached after
  # tools_done/2, by which time the tools have already run and spent whatever
  # side effects they have.
  defp authorise_tools(%__MODULE__{iterations: i, max_iterations: max} = state, _uses, _response)
       when i >= max do
    {:error, error(state, :max_iterations)}
  end

  defp authorise_tools(%__MODULE__{} = state, tool_uses, response) do
    {:call_tools, tool_uses, %{state | pending: response}}
  end

  @doc """
  Commits the pending round: the assistant turn and its tool results, together.

  Both messages land in one step, so an interrupted round leaves nothing behind
  and `history/1` is always a point the conversation can resume from.
  """
  @spec tools_done(t(), [map()]) :: t()
  def tools_done(%__MODULE__{pending: pending} = state, results) when not is_nil(pending) do
    messages =
      state.messages ++
        [
          %{role: "assistant", content: pending["content"]},
          %{role: "user", content: results}
        ]

    %{state | messages: messages, pending: nil}
  end

  @doc """
  The conversation so far, up to the last completed round.

  A round in flight is never included: `messages` grow only in `tools_done/2`,
  which appends both of its messages at once, and in `finish/2`.
  """
  @spec history(t()) :: [map()]
  def history(%__MODULE__{messages: messages}), do: messages

  defp finish(response, state) do
    %Result{
      messages: state.messages ++ [%{role: "assistant", content: response["content"]}],
      usage: state.usage,
      response: response
    }
  end

  defp error(state, reason) do
    %Error{
      reason: reason,
      iterations: state.iterations,
      messages: state.messages,
      usage: state.usage,
      response: state.response
    }
  end

  # Separate responses each report their own counters, so they add. This is the
  # opposite of Anthropix's merge_stream_usage/2, which overwrites, because the
  # usage on a message_delta event is a cumulative snapshot of one response.
  # A numeric guard rather than a list of known counters: Anthropic adds usage
  # fields regularly, and a list would silently drop the new ones. Nested values
  # take the latest rather than a sum.
  defp sum_turn_usage(total, current) do
    Map.merge(total, current, fn _key, left, right ->
      if is_number(left) and is_number(right), do: left + right, else: right
    end)
  end
end
```

- [ ] **Step 4: Run the tests and watch them pass**

Run: `mix test test/anthropix/agent/machine_test.exs`
Expected: PASS, 14 tests.

- [ ] **Step 5: Verify the whole suite and a clean build**

Run: `mix test && mix compile --force --warnings-as-errors && mix docs`
Expected: 119 tests, 0 failures; both exit 0; no doc warnings. `Loop` still holds its own copy of the logic and is untouched.

- [ ] **Step 6: Commit**

```bash
git add lib/anthropix/agent/machine.ex test/anthropix/agent/machine_test.exs
git commit -m "extract the conversation protocol into a state machine"
```

---

### Task 3: Move Loop onto the machine

**Files:**
- Modify: `lib/anthropix/agent/loop.ex`

**Interfaces:**
- Consumes: `Machine` (Task 2), `Executor.run/3` (unchanged for now)
- Produces: `Loop.run/4` — same signature, same behaviour

`Loop` becomes a blocking driver: it owns the network call and nothing else. Its 14 existing tests are the gate — they must pass unchanged, without edits.

- [ ] **Step 1: Rewrite the module**

```elixir
defmodule Anthropix.Agent.Loop do
  @moduledoc false

  alias Anthropix.Agent.{Error, Machine, Result}
  alias Anthropix.Tool.Executor

  @spec run(Anthropix.client(), keyword(), [Anthropix.Tool.t()], keyword()) ::
          {:ok, Result.t()} | {:error, Error.t()}
  def run(client, params, tools, opts) do
    history = Keyword.get(params, :messages, [])
    drive(client, tools, Machine.init(history, params, opts))
  end

  # The blocking driver. It owns the network call and the wait for tools; every
  # decision about what happens next belongs to the machine.
  defp drive(client, tools, state) do
    with {:ok, request, state} <- Machine.next_request(state) do
      case Anthropix.chat(client, request) do
        {:ok, response} -> classify(client, tools, state, response)
        {:error, reason} -> Machine.request_failed(state, reason)
      end
    end
  end

  defp classify(client, tools, state, response) do
    case Machine.response(state, response) do
      {:call_tools, tool_uses, state} ->
        results = Executor.run(tool_uses, tools, max_concurrency: state.max_concurrency)
        drive(client, tools, Machine.tools_done(state, results))

      # The machine says {:done, result}; run/4's contract is {:ok, result}.
      # A catch-all passing the terminal tuple straight through would leak the
      # machine's vocabulary into the public return value.
      {:done, result} ->
        {:ok, result}

      {:error, _reason} = error ->
        error
    end
  end
end
```

- [ ] **Step 2: Run the loop's existing tests unchanged**

Run: `mix test test/anthropix/agent/loop_test.exs`
Expected: PASS, 14 tests, with no edits to the test file. If a test needs changing, the rewrite altered behaviour — fix the code, not the test.

The budget check lives in `Machine.response/2`, in the branch that authorises a tool round — the same place stage one checked it, reached by the same path. `next_request/1` carries a second check, but only as a guard for `max_iterations: 0` and for a driver that calls it without a response in between; it is not the load-bearing one.

An earlier version of this plan put the only check in `next_request/1` and claimed that was equivalent "by a different route". It is not, and the difference is measurable: `next_request/1` is reached **after** `tools_done/2`, so with `max_iterations: N` the tools would run N times instead of N−1 — one whole round of side effects whose results can never reach the model. The test "does not execute tools when the budget is spent" is what proves the guarantee is kept; if it fails here, the check has drifted back to the wrong place.

- [ ] **Step 3: Verify the whole suite and a clean build**

Run: `mix test && mix compile --force --warnings-as-errors && mix docs`
Expected: 119 tests, 0 failures; both exit 0; no doc warnings. Task 3 adds no tests: the count is unchanged from task 2, and any change to it means the rewrite altered behaviour.

- [ ] **Step 4: Commit**

```bash
git add lib/anthropix/agent/loop.ex
git commit -m "make the loop a blocking driver of the conversation machine"
```

---

### Task 4: The tool dispatcher, running

**Files:**
- Create: `lib/anthropix/tool/dispatcher.ex`
- Test: `test/anthropix/tool/dispatcher_test.exs`
- Modify: `test/anthropix/tool/executor_test.exs` (the `encode_content/1` tests move out)

**Interfaces:**
- Consumes: `%Anthropix.Tool{}` (unchanged)
- Produces: `Dispatcher.start/3`, `Dispatcher.handle/2`, and the result shaping moved from `Executor`: `encode_content/1`, and the `tool_result` maps

Result shaping moves here because both drivers need it and leaving it in `Executor` would make `Dispatcher` depend on its own driver. The seven model-facing strings move verbatim — they are a security boundary, not a style choice.

This task builds the dispatcher **without** cancellation. Task 5 adds it.

- [ ] **Step 1: Move the `encode_content/1` tests**

Cut the whole `describe "encode_content/1"` block out of `test/anthropix/tool/executor_test.exs` and paste it into a new `test/anthropix/tool/dispatcher_test.exs`, changing only the module name and the alias:

```elixir
defmodule Anthropix.Tool.DispatcherTest do
  use ExUnit.Case, async: true
  alias Anthropix.Tool.Dispatcher

  describe "encode_content/1" do
    # ... the six existing tests, with Executor.encode_content -> Dispatcher.encode_content
  end
end
```

- [ ] **Step 2: RED — write the dispatcher's own tests**

Append to `test/anthropix/tool/dispatcher_test.exs`:

```elixir
  defp tool(name, fun, opts \\ []) do
    Anthropix.Tool.new!(
      [name: name, description: "test tool", input_schema: %{"type" => "object"}, function: fun] ++
        opts
    )
  end

  defp tool_use(id, name, input \\ %{}) do
    %{"type" => "tool_use", "id" => id, "name" => name, "input" => input}
  end

  # Drives the dispatcher to completion the way a blocking caller would.
  #
  # It matches start/3's verdict before receiving anything — a batch of
  # only-unknown tool names is already complete and no message will ever arrive.
  #
  # The receive is **selective**, and that is not a detail: an unselective one
  # would swallow the {:enter, _} / {:leave, _} trace the concurrency test
  # relies on, leaving an empty mailbox and an assertion that passes on nothing.
  # It matches only this dispatcher's own ref namespace and only :DOWN messages
  # for monitors it holds.
  defp drain({:complete, results}), do: results

  defp drain({:continue, state}), do: drain(state)

  defp drain(%{ref: ref, monitors: monitors} = state) do
    receive do
      {^ref, _payload} = message ->
        step(state, message)

      {:DOWN, monitor_ref, :process, _pid, _reason} = message
      when is_map_key(monitors, monitor_ref) ->
        step(state, message)
    after
      2_000 -> flunk("dispatcher never completed")
    end
  end

  defp step(state, message) do
    case Dispatcher.handle(state, message) do
      {:continue, state} -> drain(state)
      {:complete, results} -> results
      {:cancelled, state} -> drain(state)
    end
  end

  describe "start/3 and handle/2" do
    test "returns one result per tool_use, in the original order" do
      tools = [
        tool("slow", fn _ -> Process.sleep(60) && {:ok, "slow"} end),
        tool("fast", fn _ -> {:ok, "fast"} end)
      ]

      uses = [tool_use("toolu_slow", "slow"), tool_use("toolu_fast", "fast")]

      assert [first, second] = drain(Dispatcher.start(uses, tools, 2))
      assert first["tool_use_id"] == "toolu_slow"
      assert first["content"] == "slow"
      assert second["tool_use_id"] == "toolu_fast"
    end

    test "never exceeds the concurrency window" do
      test_pid = self()

      counting = fn id ->
        fn _ ->
          send(test_pid, {:enter, id})
          Process.sleep(40)
          send(test_pid, {:leave, id})
          {:ok, id}
        end
      end

      tools = for i <- 1..4, do: tool("t#{i}", counting.("t#{i}"))
      uses = for i <- 1..4, do: tool_use("toolu_#{i}", "t#{i}")

      results = drain(Dispatcher.start(uses, tools, 2))
      assert length(results) == 4

      # Replay the enter/leave trace: concurrency must never have gone above 2.
      trace =
        Stream.repeatedly(fn ->
          receive do
            msg -> msg
          after
            0 -> nil
          end
        end)
        |> Enum.take_while(& &1)

      {_final, peak} =
        Enum.reduce(trace, {0, 0}, fn
          {:enter, _}, {n, peak} -> {n + 1, max(peak, n + 1)}
          {:leave, _}, {n, peak} -> {n - 1, peak}
        end)

      assert peak <= 2

      # Guard against the assertion above passing on an empty trace: if drain/1
      # ever swallows these messages again, this fails first and says why.
      assert length(trace) == 8, "the enter/leave trace must survive drain/1"
    end

    test "an unknown tool name becomes an error result without running anything" do
      assert [result] = drain(Dispatcher.start([tool_use("toolu_1", "nope")], [], 1))
      assert result["is_error"]
      assert result["content"] == "Unknown tool: nope"
    end

    test "one tool failing leaves its siblings intact" do
      tools = [tool("boom", fn _ -> raise "nope" end), tool("fine", fn _ -> {:ok, "fine"} end)]
      uses = [tool_use("toolu_boom", "boom"), tool_use("toolu_fine", "fine")]

      assert [failed, ok] = drain(Dispatcher.start(uses, tools, 2))
      assert failed["is_error"]
      assert ok["content"] == "fine"
    end

    test "a tool that outlives its deadline becomes a timeout result" do
      tools = [
        tool("slow", fn _ -> Process.sleep(5_000) end, timeout: 50),
        tool("quick", fn _ -> {:ok, "done"} end, timeout: 5_000)
      ]

      uses = [tool_use("toolu_slow", "slow"), tool_use("toolu_quick", "quick")]

      assert [slow, quick] = drain(Dispatcher.start(uses, tools, 2))
      assert slow["content"] == "The tool timed out after 50ms"
      assert quick["content"] == "done"
    end

    test "a timeout frees its slot for the next queued tool" do
      tools = [
        tool("slow", fn _ -> Process.sleep(5_000) end, timeout: 40),
        tool("after", fn _ -> {:ok, "ran"} end)
      ]

      uses = [tool_use("toolu_slow", "slow"), tool_use("toolu_after", "after")]

      # Window of one: the second tool can only start once the first times out.
      assert [_slow, second] = drain(Dispatcher.start(uses, tools, 1))
      assert second["content"] == "ran"
    end

    test "a late reply arriving after a timeout does not replace the timeout result" do
      # Driven through handle/2 directly rather than racing a sleep. A worker
      # killed inside Process.sleep never reaches its send, so a timing-based
      # version of this test would exercise timeout -> :DOWN -> nothing and
      # never produce the late reply it is named for — leaving the timed_out
      # marker pinned by nothing.
      tools = [tool("racer", fn _ -> {:ok, "too late"} end, timeout: 20)]

      assert {:continue, state} = Dispatcher.start([tool_use("toolu_1", "racer")], tools, 1)
      assert [pid] = Map.keys(state.active)
      ref = state.ref

      # 1. The deadline fires first and chooses the outcome.
      assert {:continue, state} = Dispatcher.handle(state, {ref, {:tool_timeout, pid}})
      assert %{timed_out: true} = state.active[pid]

      # 2. The worker's reply lands afterwards and must not win.
      outcome = {:returned, {:ok, "too late"}}
      assert {:continue, state} = Dispatcher.handle(state, {ref, {pid, {:outcome, outcome}}})
      assert %{timed_out: true} = state.active[pid], "the entry must stay until its :DOWN"

      # 3. The :DOWN releases the slot, exactly once.
      monitor_ref = state.active[pid].monitor_ref
      down = {:DOWN, monitor_ref, :process, pid, :killed}
      assert {:complete, [result]} = Dispatcher.handle(state, down)

      assert result["content"] == "The tool timed out after 20ms"
    end

    test "a reply that beats its deadline wins over the timeout" do
      # The mirror of the late-reply test: same three messages, first two
      # swapped. A second, still-running tool keeps the batch at {:continue,
      # _} once the racer settles, so the post-drop state is observable. With
      # only the racer in flight, its own outcome would finish the whole
      # batch and collapse handle/2's return to {:complete, results} — which
      # carries no state — leaving no way to feed it the stale messages below
      # and actually exercise the lookup-miss branch they are meant to prove.
      tools = [
        tool("racer", fn _ -> {:ok, "in time"} end, timeout: 20),
        tool("pending", fn _ -> Process.sleep(5_000) end)
      ]

      uses = [tool_use("toolu_racer", "racer"), tool_use("toolu_pending", "pending")]

      assert {:continue, state} = Dispatcher.start(uses, tools, 2)
      ref = state.ref

      {pid, entry} =
        Enum.find(state.active, fn {_pid, entry} -> entry.tool_use["id"] == "toolu_racer" end)

      monitor_ref = entry.monitor_ref

      outcome = {:returned, {:ok, "in time"}}
      assert {:continue, state} = Dispatcher.handle(state, {ref, {pid, {:outcome, outcome}}})
      assert state.results[entry.index]["content"] == "in time"
      refute Map.has_key?(state.active, pid)

      # The now-stale timeout is a lookup miss — the entry is genuinely gone
      # from `active` — and leaves the state untouched.
      assert {:continue, ^state} = Dispatcher.handle(state, {ref, {:tool_timeout, pid}})

      # The stale :DOWN is a lookup miss too, and it never reaches
      # handle_down/4 at all: the outcome above already ran through drop/2,
      # which removed monitor_ref from `monitors`, so handle/2's
      # is_map_key(monitors, monitor_ref) guard rejects this message before
      # dispatching on it. It falls to the catch-all, and the state comes
      # back whole and unchanged.
      assert {:continue, ^state} =
               Dispatcher.handle(state, {:DOWN, monitor_ref, :process, pid, :normal})
    end

    test "a message for an entry that has already settled is ignored" do
      # This is what replaces stage one's explicit mailbox flush: a lookup miss
      # rather than a timing-sensitive receive ... after 0.
      #
      # A second, still-running tool keeps the batch at {:continue, _} once
      # "done" settles, so the duplicate outcome below lands on a state where
      # the pid is truly absent from `active`. Without it, the single tool's
      # own outcome would already complete the batch, and replaying the same
      # deterministic outcome against the pre-drop state would reprocess the
      # entry from scratch and land on an identical result by coincidence —
      # proving nothing about the lookup-miss path this test is named for.
      tools = [
        tool("done", fn _ -> {:ok, "v"} end),
        tool("pending", fn _ -> Process.sleep(5_000) end)
      ]

      uses = [tool_use("toolu_done", "done"), tool_use("toolu_pending", "pending")]

      assert {:continue, state} = Dispatcher.start(uses, tools, 2)
      ref = state.ref

      {pid, _entry} =
        Enum.find(state.active, fn {_pid, entry} -> entry.tool_use["id"] == "toolu_done" end)

      outcome = {:returned, {:ok, "v"}}
      assert {:continue, state} = Dispatcher.handle(state, {ref, {pid, {:outcome, outcome}}})
      refute Map.has_key?(state.active, pid)

      # A duplicate outcome for the same, now-absent, pid is a lookup miss
      # and changes nothing.
      assert {:continue, ^state} = Dispatcher.handle(state, {ref, {pid, {:outcome, outcome}}})
    end

    test "a window of zero or less raises rather than deadlocking" do
      # With no window, nothing is dispatched and the queue stays put: the
      # verdict would be {:continue, _} for a batch no message will ever arrive
      # for. Stage one raised ArgumentError on the same input; a silent deadlock
      # would be the regression.
      tools = [tool("t", fn _ -> {:ok, "v"} end)]
      uses = [tool_use("toolu_1", "t")]

      assert_raise ArgumentError, ~r/max_concurrency must be a positive integer/, fn ->
        Dispatcher.start(uses, tools, 0)
      end

      assert_raise ArgumentError, fn -> Dispatcher.start(uses, tools, -1) end
      assert_raise ArgumentError, fn -> Dispatcher.start(uses, tools, nil) end
    end

    test "no stacktrace reaches the content" do
      tools = [tool("boom", fn _ -> raise "kaboom" end)]

      assert [result] = drain(Dispatcher.start([tool_use("toolu_1", "boom")], tools, 1))
      refute result["content"] =~ "dispatcher.ex"
      refute result["content"] =~ "kaboom"
    end
  end

  describe "message hygiene" do
    test "an outcome that beats an already-fired timer takes the timeout message back" do
      # The microsecond-wide race, replayed deterministically: a 10ms deadline
      # and a 40ms reply, with nothing draining the mailbox in between. By the
      # time the driver looks, both messages are queued — and handling the
      # outcome completes the batch, so the driver never receives again.
      #
      # Process.cancel_timer/1 returns false here, and without the flush that
      # follows it the {ref, {:tool_timeout, pid}} stays in the caller's process
      # forever: ref is unique to this dispatcher, so nothing can ever match it.
      tools = [tool("late", fn _ -> Process.sleep(40) && {:ok, "late"} end, timeout: 10)]

      {:continue, state} = Dispatcher.start([tool_use("toolu_1", "late")], tools, 1)
      ref = state.ref
      [pid] = Map.keys(state.active)

      # Long enough for both, and read without draining either: consuming the
      # timeout here would be the one thing the dispatcher must do itself.
      Process.sleep(80)
      {:messages, queued} = Process.info(self(), :messages)
      assert {ref, {:tool_timeout, pid}} in queued, "the deadline must fire first"

      assert_receive {^ref, {^pid, {:outcome, _outcome}}} = message, 500
      assert {:complete, [result]} = Dispatcher.handle(state, message)
      assert result["content"] == "late"

      refute_received {^ref, {:tool_timeout, ^pid}}
      refute_received {:DOWN, _monitor_ref, :process, ^pid, _reason}
    end
  end
```

- [ ] **Step 3: Run the tests and watch them fail**

Run: `mix test test/anthropix/tool/dispatcher_test.exs`
Expected: every test FAILS with `module Anthropix.Tool.Dispatcher is not available`.

- [ ] **Step 4: GREEN — write the dispatcher**

```elixir
defmodule Anthropix.Tool.Dispatcher do
  @moduledoc false

  require Logger

  alias Anthropix.Tool

  defstruct [
    :ref,
    :tools,
    :max_concurrency,
    queue: [],
    active: %{},
    monitors: %{},
    results: %{},
    mode: :running
  ]

  @type t() :: %__MODULE__{}

  # `ref` namespaces every message this dispatcher sends itself, and `monitors`
  # maps monitor_ref -> pid for the entries it is currently watching.
  #
  # Both exist so a driver can receive **selectively**. A blocking driver runs
  # in the caller's own process, so an unselective `receive` would consume and
  # silently discard every unrelated message that process owns — including
  # monitor replies belonging to the caller's own code. Matching on `ref`
  # claims exactly this dispatcher's traffic; matching a `:DOWN` only when its
  # monitor_ref is in `monitors` claims exactly the deaths it is watching for.
  # Everything else stays in the mailbox, where it belongs.

  @doc """
  Starts as many tools as the window allows and returns the state.

  Nothing is waited on: every outcome arrives later as a message, and `handle/2`
  folds it in. That is what lets one implementation serve both a blocking driver
  and a GenServer.
  """
  # Returns the same shape as handle/2, because a batch can finish without ever
  # spawning anything: if every tool_use names a tool that does not exist, the
  # results are all error results and no message will ever arrive. A bare state
  # return would leave the driver waiting forever for a message nothing sends.
  @spec start([map()], [Tool.t()], pos_integer()) :: {:continue, t()} | {:complete, [map()]}
  def start(tool_uses, tools, max_concurrency)
      when is_integer(max_concurrency) and max_concurrency > 0 do
    queue = Enum.with_index(tool_uses, fn use, index -> {index, use} end)

    %__MODULE__{
      ref: make_ref(),
      tools: tools,
      max_concurrency: max_concurrency,
      queue: queue
    }
    |> fill()
    |> settle()
  end

  # A window of zero or less dispatches nothing and leaves the queue intact: a
  # {:continue, _} for a batch no message will ever arrive for. Unreachable
  # through the public API, but this is the dispatcher's own boundary and phase
  # B's Session computes its own window. Stage one raised ArgumentError from
  # async_stream on the same input; a silent deadlock is much the worse of the
  # two, so it keeps raising.
  def start(_tool_uses, _tools, max_concurrency) do
    raise ArgumentError,
          "max_concurrency must be a positive integer, got: #{inspect(max_concurrency)}"
  end

  @doc """
  Folds one message into the state.

  `active` is keyed by the worker's pid: the parent has it from `spawn_monitor`,
  the worker has it as `self()`, and `:DOWN` carries it too — so all three
  message kinds look up the same way with no handshake to arrange.

  Every message this dispatcher sends itself is wrapped `{ref, payload}`, so a
  driver can claim its traffic and nothing else. `handle/2` unwraps the envelope
  before dispatching on the payload.
  """
  @spec handle(t(), term()) :: {:continue, t()} | {:complete, [map()]} | {:cancelled, t()}
  def handle(%__MODULE__{ref: ref} = state, {ref, payload}), do: handle_payload(state, payload)

  # A :DOWN is not ours to interpret unless we are the ones monitoring it. The
  # guard is on monitor_ref rather than pid: monitor refs are unique for the
  # life of the VM, so a caller's own monitor on the same pid cannot collide.
  def handle(%__MODULE__{monitors: monitors} = state, {:DOWN, monitor_ref, :process, pid, reason})
      when is_map_key(monitors, monitor_ref) do
    handle_down(state, monitor_ref, pid, reason)
  end

  def handle(%__MODULE__{} = state, _other), do: {:continue, state}

  defp handle_payload(%__MODULE__{} = state, {pid, {:outcome, outcome}}) when is_pid(pid) do
    case Map.fetch(state.active, pid) do
      # Already settled — a reply that raced its own timeout, or a stale message
      # from a round that is over. The entry is gone, so it is ignored. This is
      # what replaces the old blocking receive's explicit mailbox flush.
      :error ->
        settle(state)

      # The timeout already chose this entry's outcome. The reply lost the race
      # and must not overwrite it; the entry stays until its :DOWN arrives.
      {:ok, %{timed_out: true}} ->
        settle(state)

      {:ok, entry} ->
        cancel_timer(state, entry)

        state
        |> put_result(entry, outcome)
        |> drop(pid)
        |> fill()
        |> settle()
    end
  end

  defp handle_payload(%__MODULE__{} = state, {:tool_timeout, pid}) do
    case Map.fetch(state.active, pid) do
      :error ->
        settle(state)

      {:ok, entry} ->
        Process.exit(entry.pid, :kill)

        # Marked and kept active until the :DOWN is absorbed, so a reply already
        # sitting in the mailbox cannot replace the outcome chosen here.
        entry = %{entry | timed_out: true}

        state
        |> put_result(entry, {:timeout, entry.tool.timeout})
        |> put_in([Access.key(:active), pid], entry)
        |> settle()
    end
  end

  defp handle_down(%__MODULE__{} = state, monitor_ref, pid, reason) do
    state = %{state | monitors: Map.delete(state.monitors, monitor_ref)}

    case Map.fetch(state.active, pid) do
      :error ->
        settle(state)

      # The timeout path's outcome is already recorded; this only clears the entry.
      {:ok, %{timed_out: true}} ->
        state |> drop(pid) |> fill() |> settle()

      {:ok, entry} ->
        cancel_timer(state, entry)

        state
        |> put_result(entry, {:exit, reason})
        |> drop(pid)
        |> fill()
        |> settle()
    end
  end

  defp fill(%__MODULE__{mode: :draining} = state), do: state

  defp fill(%__MODULE__{} = state) do
    free = state.max_concurrency - map_size(state.active)

    cond do
      free <= 0 -> state
      state.queue == [] -> state
      true -> state |> dispatch_one() |> fill()
    end
  end

  defp dispatch_one(%__MODULE__{queue: [{index, tool_use} | rest]} = state) do
    case Enum.find(state.tools, &(&1.name == tool_use["name"])) do
      nil ->
        result = error_result(tool_use["id"], "Unknown tool: #{tool_use["name"]}")
        %{state | queue: rest, results: Map.put(state.results, index, result)}

      tool ->
        input = Map.get(tool_use, "input", %{})
        parent = self()
        ref = state.ref

        {pid, monitor_ref} =
          spawn_monitor(fn -> send(parent, {ref, {self(), {:outcome, run_tool(tool, input)}}}) end)

        timer_ref = Process.send_after(parent, {ref, {:tool_timeout, pid}}, tool.timeout)

        entry = %{
          pid: pid,
          index: index,
          tool: tool,
          tool_use: tool_use,
          monitor_ref: monitor_ref,
          timer_ref: timer_ref,
          timed_out: false
        }

        %{
          state
          | queue: rest,
            active: Map.put(state.active, pid, entry),
            monitors: Map.put(state.monitors, monitor_ref, pid)
        }
    end
  end

  defp settle(%__MODULE__{mode: :draining, active: active} = state) when map_size(active) == 0,
    do: {:cancelled, state}

  defp settle(%__MODULE__{mode: :running, active: active, queue: []} = state)
       when map_size(active) == 0 do
    results =
      state.results
      |> Enum.sort_by(fn {index, _result} -> index end)
      |> Enum.map(fn {_index, result} -> result end)

    {:complete, results}
  end

  defp settle(state), do: {:continue, state}

  defp put_result(state, entry, outcome) do
    result = to_result(outcome, entry.tool_use["id"], entry.tool)
    %{state | results: Map.put(state.results, entry.index, result)}
  end

  # Clears the entry from **both** maps, and gives up its monitor. `monitors` is
  # what a driver's selective receive asks "am I still watching anyone", so an
  # entry left behind after its outcome would make that guard lie. Safe here
  # because drop/2 is never reached while a :DOWN is still wanted: the timeout
  # path keeps its entry, and its armed monitor, until handle_down/4 absorbs the
  # :DOWN.
  defp drop(state, pid) do
    case Map.pop(state.active, pid) do
      {nil, active} ->
        %{state | active: active}

      {entry, active} ->
        Process.demonitor(entry.monitor_ref, [:flush])
        %{state | active: active, monitors: Map.delete(state.monitors, entry.monitor_ref)}
    end
  end

  # Process.cancel_timer/1 returns false when the timer has already fired: the
  # {ref, {:tool_timeout, pid}} is already in the driver's mailbox. If this was
  # the last active entry the driver's next verdict is terminal and it stops
  # receiving, leaving a message that — ref being unique to this dispatcher —
  # nothing can ever match. Harmless in a blocking driver, fatal in a GenServer
  # whose handle_info/2 has no catch-all. Take it back out here rather than
  # requiring every driver to tolerate it.
  defp cancel_timer(%__MODULE__{}, %{timer_ref: nil}), do: :ok

  defp cancel_timer(%__MODULE__{ref: ref}, %{timer_ref: timer_ref, pid: pid}) do
    case Process.cancel_timer(timer_ref) do
      false -> flush_timeout(ref, pid)
      _remaining_ms -> :ok
    end
  end

  defp flush_timeout(ref, pid) do
    receive do
      {^ref, {:tool_timeout, ^pid}} -> :ok
    after
      0 -> :ok
    end
  end

  defp run_tool(tool, input) do
    try do
      {:returned, tool.function.(input)}
    rescue
      exception -> {:exception, exception, __STACKTRACE__}
    catch
      :throw, value -> {:throw, value}
      :exit, reason -> {:exit, reason}
    end
  end

  # ---- result shaping, moved verbatim from Executor ----

  @doc """
  Turns a tool return value into `tool_result` content.

  Binaries go out as they are; everything else is JSON encoded. A value that
  cannot be encoded is a tool failure — there is deliberately no `inspect/1`
  fallback, which would hide bugs and could put sensitive structures on the
  wire.
  """
  @spec encode_content(term()) :: {:ok, binary()} | {:error, :not_json_encodable}
  def encode_content(value) when is_binary(value), do: {:ok, value}

  def encode_content(value) do
    case Jason.encode(value) do
      {:ok, json} -> {:ok, json}
      {:error, _reason} -> {:error, :not_json_encodable}
    end
  rescue
    _exception -> {:error, :not_json_encodable}
  end

  defp to_result({:returned, {:ok, value}}, id, tool) do
    case encode_content(value) do
      {:ok, content} ->
        %{"type" => "tool_result", "tool_use_id" => id, "content" => content}

      {:error, :not_json_encodable} ->
        log(tool, id, "returned a value that cannot be JSON encoded", value)
        error_result(id, "The tool returned an invalid result")
    end
  end

  defp to_result({:returned, {:error, reason}}, id, tool) do
    log(tool, id, "returned an error", reason)
    error_result(id, "The tool failed")
  end

  defp to_result({:returned, other}, id, tool) do
    log(tool, id, "returned an invalid shape", other)
    error_result(id, "The tool returned an invalid result")
  end

  defp to_result({:exception, exception, stacktrace}, id, tool) do
    Logger.warning(
      "Anthropix tool #{tool.name} raised: " <> Exception.format(:error, exception, stacktrace),
      tool: tool.name,
      tool_use_id: id
    )

    error_result(id, "The tool raised an error: #{inspect(exception.__struct__)}")
  end

  defp to_result({:throw, value}, id, tool) do
    log(tool, id, "threw a value", value)
    error_result(id, "The tool threw a value")
  end

  defp to_result({:exit, reason}, id, tool) do
    log(tool, id, "exited", reason)
    error_result(id, "The tool exited")
  end

  defp to_result({:timeout, timeout}, id, tool) do
    log(tool, id, "timed out", timeout)
    error_result(id, "The tool timed out after #{timeout}ms")
  end

  defp error_result(id, content) do
    %{"type" => "tool_result", "tool_use_id" => id, "is_error" => true, "content" => content}
  end

  # The detail stays local. Only what to_result/3 puts in the result reaches
  # the model.
  defp log(tool, id, what, detail) do
    Logger.warning("Anthropix tool #{tool.name} #{what}: #{inspect(detail)}",
      tool: tool.name,
      tool_use_id: id
    )
  end
end
```

- [ ] **Step 5: Run the tests and watch them pass**

Run: `mix test test/anthropix/tool/dispatcher_test.exs`
Expected: PASS, 18 tests (6 moved + 12 new).

- [ ] **Step 6: Verify the whole suite and a clean build**

Run: `mix test && mix compile --force --warnings-as-errors && mix docs`
Expected: 0 failures. `Executor` still holds its own implementation and is untouched; the suite total is unchanged apart from the new dispatcher tests.

- [ ] **Step 7: Commit**

```bash
git add lib/anthropix/tool/dispatcher.ex test/anthropix/tool/dispatcher_test.exs test/anthropix/tool/executor_test.exs
git commit -m "extract tool execution into a non-blocking dispatcher"
```

---

### Task 5: Cancellation and shutdown

**Files:**
- Modify: `lib/anthropix/tool/dispatcher.ex`
- Test: `test/anthropix/tool/dispatcher_test.exs`

**Interfaces:**
- Produces: `Dispatcher.cancel/1`, `Dispatcher.shutdown/1`

`cancel/1` is graceful: the queue is discarded, nothing new starts, already-running tools finish or hit their own deadline, and their results are not passed on. `shutdown/1` is hard: timers cancelled, monitors dropped, workers killed.

`cancel/1` returns a verdict — `{:continue, state} | {:cancelled, state}` — not a bare state, for the same reason `start/3` does: with no worker still active the drain is over the moment it is asked for, and no message will arrive to tell the driver so. Every dispatcher operation a driver calls returns a transition it must handle, and no driver should have to read `state.active` to work out which one it got. `shutdown/1` is terminal and returns a bare state.

**Before you add anything to the `{ref, payload}` namespace, note that `handle_payload/2` has no catch-all.** The public `handle/2` catch-all no longer covers payloads inside the envelope, so an unrecognised payload raises `FunctionClauseError` in the driver's process rather than being ignored. That is unreachable while only two payload shapes exist, but this task is where a third could arrive. If you add one, either give `handle_payload/2` a trailing clause or be certain every payload you send has a matching one.

Nothing drives this yet — `Session` arrives in phase B. It is built and tested now because it is the reason `async_stream` was replaced, and because a dispatcher without it is not the dispatcher the design calls for.

- [ ] **Step 1: RED — write the cancellation tests**

Append to `test/anthropix/tool/dispatcher_test.exs`:

```elixir
  describe "cancel/1" do
    test "queued tools do not start" do
      test_pid = self()

      watcher = fn id ->
        fn _ ->
          send(test_pid, {:started, id})
          Process.sleep(40)
          {:ok, id}
        end
      end

      tools = for i <- 1..3, do: tool("t#{i}", watcher.("t#{i}"))
      uses = for i <- 1..3, do: tool_use("toolu_#{i}", "t#{i}")

      # Window of one: only the first tool can have started.
      {:continue, state} = Dispatcher.start(uses, tools, 1)
      assert_receive {:started, "t1"}, 500

      assert {:continue, state} = Dispatcher.cancel(state)
      assert {:cancelled, _state} = drain_until_cancelled(state)

      refute_receive {:started, "t2"}, 200
      refute_receive {:started, "t3"}, 0
    end

    test "a tool already running finishes normally" do
      test_pid = self()

      tools = [
        tool("running", fn _ ->
          send(test_pid, {:started, "running"})
          Process.sleep(60)
          send(test_pid, {:finished, "running"})
          {:ok, "done"}
        end)
      ]

      {:continue, state} = Dispatcher.start([tool_use("toolu_1", "running")], tools, 1)
      assert_receive {:started, "running"}, 500

      assert {:continue, state} = Dispatcher.cancel(state)
      assert {:cancelled, _state} = drain_until_cancelled(state)

      # It was not killed: it ran to completion.
      assert_received {:finished, "running"}
    end

    test "cancelling with an empty queue still drains the active set" do
      tools = [tool("only", fn _ -> Process.sleep(40) && {:ok, "x"} end)]
      {:continue, state} = Dispatcher.start([tool_use("toolu_1", "only")], tools, 4)

      assert {:continue, state} = Dispatcher.cancel(state)
      assert {:cancelled, _state} = drain_until_cancelled(state)
    end

    test "with workers still running the verdict is :continue" do
      # The driver is told to keep feeding messages in, and learns it from the
      # verdict rather than by reading state.active for itself.
      tools = [tool("running", fn _ -> Process.sleep(40) && {:ok, "x"} end)]
      {:continue, state} = Dispatcher.start([tool_use("toolu_1", "running")], tools, 1)

      assert {:continue, draining} = Dispatcher.cancel(state)
      assert draining.mode == :draining
      assert map_size(draining.active) == 1
    end

    test "with nothing left running the verdict is :cancelled immediately" do
      # The reachable route to an empty active set is the second call: cancel,
      # drain, then cancel again — what a Session does when a subscriber races a
      # terminal event, since cancellation is meant to be idempotent. Nothing is
      # running, so no message will ever arrive to tell the driver the drain is
      # over; the verdict has to. A bare state would leave it waiting for one.
      tools = [tool("only", fn _ -> {:ok, "x"} end)]

      {:continue, state} = Dispatcher.start([tool_use("toolu_1", "only")], tools, 1)

      assert {:continue, state} = Dispatcher.cancel(state)
      assert {:cancelled, drained} = drain_until_cancelled(state)
      assert map_size(drained.active) == 0

      assert {:cancelled, ^drained} = Dispatcher.cancel(drained)
    end

    test "a batch that completes normally is undisturbed by the draining machinery" do
      # Deliberately does not call cancel/1, and cannot: a completed batch
      # returns {:complete, results} and carries no state to cancel. It is the
      # baseline the tests above are read against — adding cancellation did not
      # change what an uncancelled batch returns.
      tools = [tool("fast", fn _ -> {:ok, "fast"} end)]

      assert [result] = drain(Dispatcher.start([tool_use("toolu_1", "fast")], tools, 1))
      assert result["content"] == "fast"
    end

    test "active tools keep their deadlines while draining" do
      # Without the timer surviving cancel, this would hang until the test's own
      # timeout rather than draining.
      tools = [tool("hung", fn _ -> Process.sleep(5_000) end, timeout: 60)]
      {:continue, state} = Dispatcher.start([tool_use("toolu_1", "hung")], tools, 1)

      assert {:continue, state} = Dispatcher.cancel(state)
      assert {:cancelled, _state} = drain_until_cancelled(state)
    end
  end

  describe "shutdown/1" do
    test "kills active workers rather than waiting for them" do
      test_pid = self()

      tools = [
        tool("long", fn _ ->
          send(test_pid, {:started, "long"})
          Process.sleep(3_000)
          send(test_pid, {:finished, "long"})
          {:ok, "never"}
        end)
      ]

      {:continue, state} = Dispatcher.start([tool_use("toolu_1", "long")], tools, 1)
      assert_receive {:started, "long"}, 500

      [pid] = Enum.map(state.active, fn {_ref, entry} -> entry.pid end)
      Dispatcher.shutdown(state)

      ref = Process.monitor(pid)
      assert_receive {:DOWN, ^ref, :process, ^pid, _reason}, 500
      refute_received {:finished, "long"}
    end

    test "no timeout message survives the shutdown" do
      # Killing the worker is not enough on its own: its timer is still armed,
      # and would fire into the mailbox of a driver that has stopped listening.
      tools = [tool("hung", fn _ -> Process.sleep(5_000) end, timeout: 50)]
      {:continue, state} = Dispatcher.start([tool_use("toolu_1", "hung")], tools, 1)
      ref = state.ref

      state = Dispatcher.shutdown(state)
      assert state.active == %{}

      # Well past the 50ms deadline the timer would have fired at.
      refute_receive {^ref, {:tool_timeout, _pid}}, 200
    end

    test "no :DOWN for a killed worker reaches the driver" do
      # The kill it performs would otherwise deliver a :DOWN into the mailbox of
      # a driver with nothing left to match it against. The monitor has to go
      # with the worker, and the state has to stop claiming to watch it.
      tools = [tool("hung", fn _ -> Process.sleep(5_000) end, timeout: 5_000)]
      {:continue, state} = Dispatcher.start([tool_use("toolu_1", "hung")], tools, 1)

      [entry] = Map.values(state.active)
      %{pid: pid, monitor_ref: monitor_ref} = entry

      state = Dispatcher.shutdown(state)
      assert state.monitors == %{}

      own_ref = Process.monitor(pid)
      assert_receive {:DOWN, ^own_ref, :process, ^pid, _reason}, 500

      refute_receive {:DOWN, ^monitor_ref, :process, ^pid, _reason}, 200
    end
  end

  # Feeds messages in until the dispatcher reports it has drained.
  defp drain_until_cancelled(%{ref: ref, monitors: monitors} = state) do
    receive do
      {^ref, _payload} = message ->
        cancel_step(state, message)

      {:DOWN, monitor_ref, :process, _pid, _reason} = message
      when is_map_key(monitors, monitor_ref) ->
        cancel_step(state, message)
    after
      2_000 -> flunk("dispatcher never drained")
    end
  end

  defp cancel_step(state, message) do
    case Dispatcher.handle(state, message) do
      {:cancelled, state} -> {:cancelled, state}
      {:continue, state} -> drain_until_cancelled(state)
      {:complete, _results} -> flunk("completed instead of cancelling")
    end
  end
```

- [ ] **Step 2: Run the tests and watch them fail**

Run: `mix test test/anthropix/tool/dispatcher_test.exs`
Expected: the ten new tests FAIL with `function Anthropix.Tool.Dispatcher.cancel/1 is undefined` and the same for `shutdown/1`. The eighteen from task 4 keep passing.

- [ ] **Step 3: GREEN — add the two functions**

Add to `lib/anthropix/tool/dispatcher.ex`:

```elixir
  @doc """
  Stops starting new tools and discards the queue.

  Tools already running are left alone: they finish, or reach their own
  deadline. Their timers are deliberately *not* cancelled — they are what bounds
  the drain, and without them one hung tool would hold the caller open forever.
  Their results are collected but never returned.

  Returns a verdict rather than a bare state, for the same reason `start/3`
  does: cancelling a batch whose workers have all already finished is done the
  moment it is asked for, and no message will arrive to tell the driver so. A
  driver handles the two the same way it handles `handle/2`'s — `{:continue, _}`
  means keep feeding messages in, `{:cancelled, _}` means the drain is over —
  and never has to read `active` to find out which it got.
  """
  @spec cancel(t()) :: {:continue, t()} | {:cancelled, t()}
  def cancel(%__MODULE__{} = state), do: settle(%{state | mode: :draining, queue: []})

  @doc """
  Kills every active worker, cancels their timers and drops their monitors.

  The hard counterpart to `cancel/1`, for when the owner is gone and there is
  nothing left to drain for. Nothing is left behind to arrive later: no verdict
  is returned because there is nothing further to drive.
  """
  @spec shutdown(t()) :: t()
  def shutdown(%__MODULE__{} = state) do
    state =
      Enum.reduce(state.active, state, fn {pid, entry}, state ->
        cancel_timer(state, entry)
        state = drop(state, pid)
        Process.exit(entry.pid, :kill)
        state
      end)

    %{state | queue: [], mode: :draining}
  end
```

`drop/2` is what clears the entry from `active` **and** `monitors` and demonitors with
`[:flush]`, so `shutdown/1` goes through it rather than emptying `active` by hand — a
`monitors` map still naming a killed worker is a driver's selective receive being told it
is watching someone who is gone.

- [ ] **Step 4: Run the tests and watch them pass**

Run: `mix test test/anthropix/tool/dispatcher_test.exs`
Expected: PASS, 28 tests.

- [ ] **Step 5: Verify the whole suite and a clean build**

Run: `mix test && mix compile --force --warnings-as-errors && mix docs`
Expected: 0 failures; both exit 0; no doc warnings.

- [ ] **Step 6: Commit**

```bash
git add lib/anthropix/tool/dispatcher.ex test/anthropix/tool/dispatcher_test.exs
git commit -m "add graceful cancellation and hard shutdown to the dispatcher"
```

---

### Task 6: Move Executor onto the dispatcher

**Files:**
- Modify: `lib/anthropix/tool/executor.ex`

**Interfaces:**
- Consumes: `Dispatcher` (Tasks 4 and 5)
- Produces: `Executor.run/3` — same signature, same behaviour

`Executor` becomes the blocking driver: `start` plus a receive loop feeding `handle/2`. Its fourteen remaining tests are the gate and must pass without edits.

- [ ] **Step 1: Rewrite the module**

```elixir
defmodule Anthropix.Tool.Executor do
  @moduledoc false

  alias Anthropix.Tool
  alias Anthropix.Tool.Dispatcher

  @doc """
  Runs every tool_use block and returns the matching tool_result blocks, in the
  same order.

  The blocking driver of `Anthropix.Tool.Dispatcher`: it starts the dispatcher
  and then does nothing but hand it messages until it reports completion. Every
  decision about windows, deadlines and failures belongs to the dispatcher, so
  that a non-blocking caller can make the same ones.
  """
  @spec run([map()], [Tool.t()], keyword()) :: [map()]
  def run(tool_uses, tools, opts \\ []) do
    # Keep the `||` form. `Keyword.get/3`'s default fires only on an *absent*
    # key, and Loop.classify/4 always passes `max_concurrency:` explicitly —
    # nil when unset — so the three-argument form would hand `nil` straight to
    # fill/1 and raise.
    max_concurrency = Keyword.get(opts, :max_concurrency) || max(length(tool_uses), 1)

    tool_uses
    |> Dispatcher.start(tools, max_concurrency)
    |> collect()
  end

  # start/3 returns the same verdict shape as handle/2, because a batch of only
  # unknown tool names finishes without spawning anything and no message would
  # ever arrive to drive it. Match on that before entering the receive loop.
  defp collect({:complete, results}), do: results

  defp collect({:continue, state}), do: collect(state)

  # This receive runs in the **caller's own process** — whoever called
  # Executor.run/3, which for the agent loop is the caller of Agent.chat/3, and
  # in phase B will be a GenServer. An unselective receive here would consume and
  # silently discard every unrelated message that process owns for the duration
  # of a tool batch. Stage one had no such exposure: async_stream received on its
  # own refs, and invoke/2's blocking receive matched pinned refs inside a stream
  # worker rather than in the caller.
  #
  # So: only this dispatcher's own ref namespace, and only :DOWN messages for
  # monitors it holds. A caller's own monitor on the same pid carries a different
  # monitor_ref and is left alone.
  defp collect(%{ref: ref, monitors: monitors} = state) do
    receive do
      {^ref, _payload} = message ->
        step(state, message)

      {:DOWN, monitor_ref, :process, _pid, _reason} = message
      when is_map_key(monitors, monitor_ref) ->
        step(state, message)
    end
  end

  defp step(state, message) do
    case Dispatcher.handle(state, message) do
      {:continue, state} ->
        collect(state)

      {:complete, results} ->
        results

      # Unreachable: :cancelled follows only cancel/1 or shutdown/1, and this
      # driver calls neither — it has no cancellation source at all. Matched so
      # the impossible case names itself instead of surfacing as a
      # CaseClauseError from a case the reader has to reconstruct.
      #
      # It raises rather than looping. Calling collect/1 on a cancelled state
      # would re-enter the receive with nothing outstanding and no `after`,
      # hanging the caller's process forever — strictly worse than the crash it
      # would be avoiding.
      {:cancelled, _state} ->
        raise "Anthropix.Tool.Executor cannot cancel: it received a :cancelled verdict " <>
                "from a dispatcher it never cancelled"
    end
  end
end
```

The `max_concurrency: 0` item deferred from stage one is now closed, by the guard on `start/3` (`dispatcher.ex:45-46`, raising clause at `:67-70`; test at `dispatcher_test.exs:287-301`, covering `0`, `-1` and `nil`). Neither `0 || default` nor `Keyword.get(opts, :key, default)` would have closed it: `0 || default` is `0` because only `nil` and `false` are falsy in Elixir, and `Keyword.get/3` also returns `0` for a present zero — the two forms differ only on an explicit `nil`, which is the case `Loop` actually exercises. Before the guard, `max_concurrency: 0` reached `start/3` and deadlocked silently: nothing was dispatched, the queue stayed non-empty, and a blocking driver's `receive` waited forever for a message nothing would ever send. Now it raises `ArgumentError` instead — an immediate, diagnosable failure in place of a silent hang, and the better of the two. It remains unreachable through the façade, whose schema validates `{:or, [:pos_integer, {:in, [nil]}]}`.

- [ ] **Step 2: RED — pin that `run/3` leaves the caller's mailbox alone**

This is the one behaviour `Executor` gains a test for, because it is the one the rewrite puts at risk. Add to `test/anthropix/tool/executor_test.exs`:

```elixir
  describe "run/3 mailbox isolation" do
    test "leaves unrelated messages in the caller's mailbox" do
      tools = [
        Anthropix.Tool.new!(
          name: "ok",
          description: "test tool",
          input_schema: %{"type" => "object"},
          function: fn _ -> {:ok, "v"} end
        )
      ]

      uses = [%{"type" => "tool_use", "id" => "toolu_1", "name" => "ok", "input" => %{}}]

      send(self(), :before)
      assert [%{"content" => "v"}] = Executor.run(uses, tools)
      send(self(), :after)

      # run/3 receives in this very process. An unselective receive would have
      # eaten :before somewhere inside the batch.
      assert_received :before
      assert_received :after
    end

    test "leaves a monitor the caller owns alone" do
      tools = [
        Anthropix.Tool.new!(
          name: "slow",
          description: "test tool",
          input_schema: %{"type" => "object"},
          function: fn _ -> Process.sleep(30) && {:ok, "v"} end
        )
      ]

      uses = [%{"type" => "tool_use", "id" => "toolu_1", "name" => "slow", "input" => %{}}]

      # A process of the caller's own, dying while the batch runs. Its :DOWN
      # belongs to the caller and must survive.
      {pid, own_ref} = spawn_monitor(fn -> :ok end)

      assert [%{"content" => "v"}] = Executor.run(uses, tools)

      assert_received {:DOWN, ^own_ref, :process, ^pid, :normal}
    end
  end
```

- [ ] **Step 3: Run the new tests and watch them fail**

Run: `mix test test/anthropix/tool/executor_test.exs`
Expected: both FAIL against the rewritten `run/3` **if** its receive is unselective — the first because `:before` was consumed, the second because the caller's `:DOWN` was. Write the selective version only after seeing that.

If you implement the selective receive first and these pass immediately, say so plainly rather than presenting a red-green cycle you did not run.

- [ ] **Step 4: Run the executor's existing tests unchanged**

Run: `mix test test/anthropix/tool/executor_test.exs`
Expected: PASS, 14 tests, with no edits to the test file beyond the `encode_content/1` block moved in task 4. If a test needs changing, the rewrite altered behaviour — fix the code, not the test.

- [ ] **Step 5: Verify the whole suite and a clean build**

Run: `mix test && mix compile --force --warnings-as-errors && mix docs`
Expected: 0 failures; both exit 0; no doc warnings.

- [ ] **Step 6: Commit**

```bash
git add lib/anthropix/tool/executor.ex test/anthropix/tool/executor_test.exs
git commit -m "make the executor a blocking driver of the dispatcher"
```

---

### Task 7: The mutation gate

**Files:**
- No production changes expected

**Interfaces:**
- Consumes: everything above

The spec's readiness criterion for phase A: public behaviour unchanged **and** the new seams actually held by tests. A green suite proves the first. This task proves the second.

For each mutation: apply it, run the suite, record which tests failed, revert, confirm green. **A mutation that leaves the suite green is a finding** — report it rather than moving on.

- [ ] **Step 1: Mutation — remove the iteration increment**

In `lib/anthropix/agent/machine.ex`, change `next_request/1` to return `state` unchanged instead of `%{state | iterations: state.iterations + 1}`.

This mutation produces **two different kinds of evidence**, and they must be recorded separately. Do not merge them into one verdict.

**The primary gate — an ordinary failure.**

Run: `mix test test/anthropix/agent/machine_test.exs`

Expected: a normal test failure. "Does not authorise a tool round once the budget is spent" fails because with the counter stuck at 0 the guard `0 >= 1` is false and the round is authorised; "the budget error still carries the call that was made" fails because `iterations` reports 0 instead of 1. **This is the evidentiary gate.** If these pass, the counter is not held by anything and that is the finding, whatever the full suite then does.

**The secondary signal — controlled non-termination.**

Run the full suite with an explicit, bounded timeout — for example `timeout 120 mix test`. With the counter never rising, a scenario that always asks for tools never reaches its budget and the loop recurses without end.

A timeout here is **supplementary confirmation, not a pass in its own right**. Record it as *mutation detected by non-termination*, never as a successful run. A hang proves only that something did not finish; on its own it is indistinguishable from a broken environment.

**Then close the loop before the next mutation.** Restore the source, run the full suite again, and confirm separately that it terminates green. Without that step an expected non-termination and an infrastructure problem look identical, and a later gate would inherit the ambiguity.

- [ ] **Step 2: Mutation — make the cumulative merge add**

In `lib/anthropix.ex`, change `merge_stream_usage/2` to
`Map.merge(previous, current, fn _k, l, r -> if is_number(l) and is_number(r), do: l + r, else: r end)`.

Run: `mix test`
Expected: the streaming usage tests from task 1 fail — the counters double-count.

Revert and confirm green.

- [ ] **Step 3: Mutation — restart the queue after cancel**

In `lib/anthropix/tool/dispatcher.ex`, delete the `fill(%__MODULE__{mode: :draining} = state), do: state` clause so draining refills the window.

Run: `mix test`
Expected: **the suite stays green** — and that is the finding, not a failure of the gate. The clause is redundant by construction: both paths into `:draining`, `cancel/1` and `shutdown/1`, clear the queue themselves, so `fill/1` can never be reached in that mode with anything to dispatch, and the `cond` takes its `queue == []` branch instead. No test can pin it while that holds.

Keep the clause and record why in a comment beside it. "Nothing further is started" is the promise `cancel/1` makes to its caller, not an accident of how the queue happens to be emptied; the clause becomes load-bearing the moment a third path into `:draining` appears or one of the two stops clearing the queue. A future reader must not delete it as dead code, nor assume a test protects it.

- [ ] **Step 4: Mutation — drop the dispatcher's results**

In `lib/anthropix/tool/executor.ex`, change the `{:complete, results}` branch of `collect/1` to return `[]`.

Run: `mix test`
Expected: the synchronous path fails broadly — executor result tests and the loop's tool-round tests.

Revert and confirm green.

- [ ] **Step 5: Report**

Record, for each of the four, which tests failed — by name, not by count.

Distinguish three outcomes and never blur them:

- **failed** — a named test failed. This is what a held seam looks like.
- **detected by non-termination** — the run did not finish within its bounded timeout. Supplementary only; it must be accompanied by a named ordinary failure from the same mutation, and by a confirmed green run after restoring the source.
- **green** — the mutation changed nothing any test noticed. **This is a finding.** Say so plainly: that seam is not held, and phase B would build on an unverified base.

Confirm in the report that the source was restored and the full suite ran green between every pair of mutations. Without that, a later gate cannot tell an expected hang from a broken environment.

- [ ] **Step 6: Final verification**

Run: `mix test && mix compile --force --warnings-as-errors && mix docs && mix format --check-formatted lib/anthropix/agent/machine.ex lib/anthropix/tool/dispatcher.ex`
Expected: 0 failures; all exit 0; no doc warnings; the two new files format clean.

---

## Final verification

- [ ] `mix test` — 0 failures, 143 tests: 103 existing, +2 streaming usage (task 1), +14 machine (task 2), +12 dispatcher (task 4), +10 cancellation (task 5), +2 mailbox isolation (task 6). Task 3 adds none — it is a rewrite gated by existing tests. The dispatcher's file holds 28, but 6 of those moved out of `executor_test.exs` rather than being new.
- [ ] `mix compile --force --warnings-as-errors` — exit 0
- [ ] `mix docs` — exit 0, zero warnings
- [ ] `mix format --check-formatted` on the two new files — clean
- [ ] **No new public module.** `Machine` and `Dispatcher` both carry `@moduledoc false`
- [ ] **No public contract changed.** `git diff` shows no edit to `lib/anthropix/agent.ex`, `lib/anthropix/tool.ex`, `lib/anthropix/agent/result.ex` or `lib/anthropix/agent/error.ex`
- [ ] `test/anthropix/agent/loop_test.exs` and the surviving `test/anthropix/tool/executor_test.exs` tests are unedited — they are the regression gate, and editing them would be editing the gate
