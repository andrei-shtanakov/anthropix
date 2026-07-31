# Synchronous Agent Tool Loop Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add a synchronous tool-calling loop to anthropix, so a caller can hand over a prompt plus a set of tools and get back the final answer, the whole conversation and summed usage.

**Architecture:** Four modules. `Anthropix.Tool` is a validated struct binding a JSON Schema to a function. `Anthropix.Tool.Executor` runs tool calls concurrently and turns every possible outcome into a `tool_result` block. `Anthropix.Agent.Loop` is a stateless recursive core that drives the request/tool/request cycle. `Anthropix.Agent` is the public façade. The split exists because stage two — a supervised OTP session — will call `Loop` directly rather than the façade.

**Tech Stack:** Elixir 1.19 / OTP 28, Req 0.5, Jason 1.4, NimbleOptions 1.1, ExUnit with Plug-based mocks.

**Spec:** `docs/superpowers/specs/2026-07-31-otp-tool-loop-design.md`

## Global Constraints

- Test-driven throughout. Write the failing test, run it, watch it fail for the right reason, then implement. Never write implementation first.
- Run `mix test` after every task. It must end at 0 failures.
- `mix compile --force --warnings-as-errors` must exit 0 before every commit.
- Commit messages: lowercase summary, imperative, no `feat:`/`fix:` prefixes — match the existing log (`handle overloaded errors with empty body`).
- Nothing in stage one may assume a calling process, hold process state, or send messages to anyone. No streaming: `Agent.chat/3` forces `stream: false`.
- The model must never receive a stacktrace, an exception message, or the contents of an error reason. Only the exception module name, the tool name and the configured timeout may appear in `tool_result` content.
- Tool failures become `is_error` results and the loop continues. System failures (`%APIError{}`, transport) are never disguised as tool failures.
- Default tool timeout: `30_000`. Default `max_iterations`: `10`. Default `max_concurrency`: `nil`, meaning one per call in the current response.

## File Structure

| File | Responsibility |
| --- | --- |
| `lib/anthropix/tool.ex` | `%Tool{}` struct, `new/1`, `new!/1`, `to_api/1` |
| `lib/anthropix/tool/executor.ex` | Concurrent execution, failure translation, result encoding |
| `lib/anthropix/agent.ex` | Façade: `init/3`, `chat/3` |
| `lib/anthropix/agent/result.ex` | `%Result{}` struct, `text/1` |
| `lib/anthropix/agent/error.ex` | `%Error{}` struct |
| `lib/anthropix/agent/loop.ex` | Stateless recursive core |
| `lib/anthropix/api_error.ex` | Modified: add `@type t` |
| `test/support/mock.ex` | Modified: repair the dead `{:agent, _}` clause, add conversation fixtures |
| `test/anthropix/tool_test.exs` | Tool validation |
| `test/anthropix/tool/executor_test.exs` | Execution and failure classes |
| `test/anthropix/agent/loop_test.exs` | Loop semantics |
| `test/anthropix/agent_test.exs` | Façade |
| `test/anthropix/agent/result_test.exs` | `text/1` |

---
### Task 1: Tool struct and validation

**Files:**
- Create: `lib/anthropix/tool.ex`
- Test: `test/anthropix/tool_test.exs`

**Interfaces:**
- Consumes: `Anthropix.Schemas` (existing, `lib/anthropix/schemas.ex`)
- Produces: `%Anthropix.Tool{name, description, input_schema, function, timeout}`; `Tool.new/1 :: {:ok, t()} | {:error, %NimbleOptions.ValidationError{}}`; `Tool.new!/1 :: t()`; `Tool.to_api/1 :: map()`

Note: the spec called for a custom arity check on `function`. NimbleOptions 1.1.1 provides `{:fun, arity}` natively (`deps/nimble_options/lib/nimble_options.ex:144`), so the type does that work and no custom validator is needed.

- [ ] **Step 1: Write the failing test**

```elixir
defmodule Anthropix.ToolTest do
  use ExUnit.Case, async: true
  alias Anthropix.Tool

  @schema %{
    "type" => "object",
    "properties" => %{"location" => %{"type" => "string"}},
    "required" => ["location"]
  }

  defp valid_opts(overrides \\ []) do
    Keyword.merge(
      [
        name: "get_weather",
        description: "Fetches current weather for a location.",
        input_schema: @schema,
        function: fn _input -> {:ok, "sunny"} end
      ],
      overrides
    )
  end

  describe "new/1" do
    test "builds a tool and defaults the timeout" do
      assert {:ok, tool} = Tool.new(valid_opts())
      assert tool.name == "get_weather"
      assert tool.input_schema == @schema
      assert tool.timeout == 30_000
    end

    test "rejects a function of the wrong arity" do
      assert {:error, %NimbleOptions.ValidationError{}} =
               Tool.new(valid_opts(function: fn _a, _b -> {:ok, nil} end))
    end

    test "rejects a missing name" do
      assert {:error, %NimbleOptions.ValidationError{}} =
               Tool.new(Keyword.delete(valid_opts(), :name))
    end
  end

  describe "new!/1" do
    test "returns the struct" do
      assert %Tool{name: "get_weather"} = Tool.new!(valid_opts())
    end

    test "raises on invalid options" do
      assert_raise NimbleOptions.ValidationError, fn ->
        Tool.new!(Keyword.delete(valid_opts(), :input_schema))
      end
    end
  end

  describe "to_api/1" do
    test "drops the function and the struct tag" do
      encoded = Tool.new!(valid_opts()) |> Tool.to_api()

      assert encoded == %{
               name: "get_weather",
               description: "Fetches current weather for a location.",
               input_schema: @schema
             }

      refute Map.has_key?(encoded, :function)
      refute Map.has_key?(encoded, :__struct__)
    end
  end
end
```

- [ ] **Step 2: Run test to verify it fails**

Run: `mix test test/anthropix/tool_test.exs`
Expected: FAIL — `function Anthropix.Tool.new/1 is undefined (module Anthropix.Tool is not available)`

- [ ] **Step 3: Write minimal implementation**

```elixir
defmodule Anthropix.Tool do
  @moduledoc """
  A tool the model can call, binding a JSON Schema to an Elixir function.

  The function receives the decoded input as a map with string keys, and must
  return `{:ok, result}` or `{:error, reason}`. Any other return value is
  treated as a tool failure.

  > #### Tool functions run in their own process {: .warning}
  >
  > The process dictionary and `Logger.metadata/0` are not inherited, and an
  > Ecto sandbox connection has to be granted to the tool process explicitly by
  > your application. Anthropix does not move caller context for you.
  """
  use Anthropix.Schemas

  schema :tool, [
    name: [
      type: :string,
      required: true,
      doc: "Name of the tool, as the model will call it."
    ],
    description: [
      type: :string,
      required: true,
      doc: "What the tool does. Write it for the model, not for a colleague."
    ],
    input_schema: [
      type: :map,
      required: true,
      doc: "JSON Schema describing the tool input."
    ],
    function: [
      type: {:fun, 1},
      required: true,
      doc: "Receives the input map, returns `{:ok, result}` or `{:error, reason}`."
    ],
    timeout: [
      type: :pos_integer,
      default: 30_000,
      doc: "Milliseconds this tool may run before it is killed."
    ]
  ]

  defstruct [:name, :description, :input_schema, :function, timeout: 30_000]

  @typedoc "Tool struct"
  @type t() :: %__MODULE__{
    name: String.t(),
    description: String.t(),
    input_schema: map(),
    function: (map() -> {:ok, term()} | {:error, term()}),
    timeout: pos_integer()
  }

  @doc """
  Builds a tool.

  ## Options

  #{doc(:tool)}
  """
  @spec new(keyword()) :: {:ok, t()} | {:error, NimbleOptions.ValidationError.t()}
  def new(opts \\ []) do
    with {:ok, opts} <- NimbleOptions.validate(opts, schema(:tool)) do
      {:ok, struct(__MODULE__, opts)}
    end
  end

  @doc """
  Builds a tool, raising `NimbleOptions.ValidationError` on invalid options.
  """
  @spec new!(keyword()) :: t()
  def new!(opts \\ []) do
    struct(__MODULE__, NimbleOptions.validate!(opts, schema(:tool)))
  end

  @doc false
  @spec to_api(t()) :: map()
  def to_api(%__MODULE__{} = tool) do
    %{name: tool.name, description: tool.description, input_schema: tool.input_schema}
  end
end
```

- [ ] **Step 4: Run test to verify it passes**

Run: `mix test test/anthropix/tool_test.exs`
Expected: PASS, 6 tests

- [ ] **Step 5: Verify the whole suite and a clean compile**

Run: `mix test && mix compile --force --warnings-as-errors`
Expected: 38 existing + 6 new = 44 tests, 0 failures; compile exits 0

- [ ] **Step 6: Commit**

```bash
git add lib/anthropix/tool.ex test/anthropix/tool_test.exs
git commit -m "add tool struct binding a schema to a function"
```

---
### Task 2: Tool result encoding

**Files:**
- Create: `lib/anthropix/tool/executor.ex`
- Test: `test/anthropix/tool/executor_test.exs`

**Interfaces:**
- Consumes: nothing from earlier tasks
- Produces: `Executor.encode_content/1 :: {:ok, binary()} | {:error, :not_json_encodable}`

- [ ] **Step 1: Write the failing test**

```elixir
defmodule Anthropix.Tool.ExecutorTest do
  use ExUnit.Case, async: true
  alias Anthropix.Tool.Executor

  describe "encode_content/1" do
    test "passes a binary through untouched" do
      assert {:ok, "already a string"} = Executor.encode_content("already a string")
    end

    test "JSON encodes a map" do
      assert {:ok, json} = Executor.encode_content(%{"temp" => 21})
      assert Jason.decode!(json) == %{"temp" => 21}
    end

    test "JSON encodes lists, numbers, booleans and nil" do
      assert {:ok, "[1,2]"} = Executor.encode_content([1, 2])
      assert {:ok, "21"} = Executor.encode_content(21)
      assert {:ok, "true"} = Executor.encode_content(true)
      assert {:ok, "null"} = Executor.encode_content(nil)
    end

    test "reports a struct with no encoder as not encodable" do
      assert {:error, :not_json_encodable} = Executor.encode_content(%URI{})
    end

    test "reports a pid as not encodable" do
      assert {:error, :not_json_encodable} = Executor.encode_content(self())
    end
  end
end
```

- [ ] **Step 2: Run test to verify it fails**

Run: `mix test test/anthropix/tool/executor_test.exs`
Expected: FAIL — `module Anthropix.Tool.Executor is not available`

- [ ] **Step 3: Write minimal implementation**

```elixir
defmodule Anthropix.Tool.Executor do
  @moduledoc false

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
end
```

- [ ] **Step 4: Run test to verify it passes**

Run: `mix test test/anthropix/tool/executor_test.exs`
Expected: PASS, 5 tests

- [ ] **Step 5: Commit**

```bash
git add lib/anthropix/tool/executor.ex test/anthropix/tool/executor_test.exs
git commit -m "encode tool results as json without an inspect fallback"
```

---
### Task 3: Executing tools — results, failures, concurrency

**Files:**
- Modify: `lib/anthropix/tool/executor.ex`
- Test: `test/anthropix/tool/executor_test.exs`

**Interfaces:**
- Consumes: `%Anthropix.Tool{}` (Task 1), `Executor.encode_content/1` (Task 2)
- Produces: `Executor.run/3 :: [map()]` — takes tool_use blocks, a list of `%Tool{}`, and options; returns `tool_result` blocks in the same order

This task is one behaviour table for one component, so the RED steps are grouped
by contract rather than written one assertion at a time. All three groups are
written and seen failing before any of `run/3` exists. Two of them fail against
plausible wrong implementations and are the reason this task is not split:
independent deadlines fail if the stream carries a single `:timeout`, and
sibling isolation fails if one failure cancels the batch.

- [ ] **Step 1: RED — contract 1, basic results**

Append to `test/anthropix/tool/executor_test.exs`:

```elixir
  defp tool(name, fun, opts \\ []) do
    Anthropix.Tool.new!(
      [
        name: name,
        description: "test tool",
        input_schema: %{"type" => "object"},
        function: fun
      ] ++ opts
    )
  end

  defp tool_use(id, name, input \\ %{}) do
    %{"type" => "tool_use", "id" => id, "name" => name, "input" => input}
  end

  describe "run/3 results" do
    test "returns a tool_result carrying the encoded value" do
      tools = [tool("ok", fn _ -> {:ok, %{"temp" => 21}} end)]

      assert [result] = Executor.run([tool_use("toolu_1", "ok")], tools)
      assert result["type"] == "tool_result"
      assert result["tool_use_id"] == "toolu_1"
      refute result["is_error"]
      assert Jason.decode!(result["content"]) == %{"temp" => 21}
    end

    test "passes the input through to the function" do
      tools = [tool("echo", fn input -> {:ok, input["location"]} end)]

      assert [%{"content" => "London"}] =
               Executor.run([tool_use("toolu_1", "echo", %{"location" => "London"})], tools)
    end
  end
```

- [ ] **Step 2: RED — contract 2, failure classification**

Append to the same file:

```elixir
  describe "run/3 failure classification" do
    test "an unknown tool name becomes an error result" do
      assert [result] = Executor.run([tool_use("toolu_1", "nope")], [])
      assert result["is_error"]
      assert result["content"] == "Unknown tool: nope"
    end

    test "an exception becomes an error result naming only the module" do
      tools = [tool("boom", fn _ -> raise ArgumentError, "secret detail" end)]

      assert [result] = Executor.run([tool_use("toolu_1", "boom")], tools)
      assert result["is_error"]
      assert result["content"] == "The tool raised an error: ArgumentError"
      refute result["content"] =~ "secret detail"
    end

    test "a throw becomes an error result without rendering the value" do
      tools = [tool("thrower", fn _ -> throw(:secret_value) end)]

      assert [result] = Executor.run([tool_use("toolu_1", "thrower")], tools)
      assert result["content"] == "The tool threw a value"
      refute result["content"] =~ "secret_value"
    end

    test "an exit becomes an error result without rendering the reason" do
      tools = [tool("exiter", fn _ -> exit(:secret_reason) end)]

      assert [result] = Executor.run([tool_use("toolu_1", "exiter")], tools)
      assert result["content"] == "The tool exited"
      refute result["content"] =~ "secret_reason"
    end

    test "an error tuple becomes an error result without rendering the reason" do
      tools = [tool("failing", fn _ -> {:error, :secret_reason} end)]

      assert [result] = Executor.run([tool_use("toolu_1", "failing")], tools)
      assert result["content"] == "The tool failed"
      refute result["content"] =~ "secret_reason"
    end

    test "an invalid return shape becomes an error result" do
      tools = [tool("sloppy", fn _ -> "bare string" end)]

      assert [result] = Executor.run([tool_use("toolu_1", "sloppy")], tools)
      assert result["content"] == "The tool returned an invalid result"
    end

    test "an unencodable result becomes an error result" do
      tools = [tool("unencodable", fn _ -> {:ok, self()} end)]

      assert [result] = Executor.run([tool_use("toolu_1", "unencodable")], tools)
      assert result["content"] == "The tool returned an invalid result"
    end

    test "a timeout becomes an error result naming the deadline" do
      tools = [tool("slow", fn _ -> Process.sleep(5_000) end, timeout: 50)]

      assert [result] = Executor.run([tool_use("toolu_1", "slow")], tools)
      assert result["content"] == "The tool timed out after 50ms"
    end

    test "no stacktrace ever reaches the content" do
      tools = [tool("boom", fn _ -> raise "kaboom" end)]

      assert [result] = Executor.run([tool_use("toolu_1", "boom")], tools)
      refute result["content"] =~ "executor.ex"
      refute result["content"] =~ "elixir"
      refute result["content"] =~ "stacktrace"
    end
  end
```

- [ ] **Step 3: RED — contract 3, concurrency and deadlines**

Append to the same file:

```elixir
  describe "run/3 concurrency" do
    test "starts every tool before any of them finishes" do
      test_pid = self()

      blocking = fn id ->
        fn _input ->
          # Report our own pid so the test can release us by name, rather than
          # guessing which processes are waiting.
          send(test_pid, {:started, id, self()})

          receive do
            :release -> {:ok, id}
          after
            2_000 -> {:error, :never_released}
          end
        end
      end

      tools = [
        tool("a", blocking.("a")),
        tool("b", blocking.("b")),
        tool("c", blocking.("c"))
      ]

      uses = [tool_use("t1", "a"), tool_use("t2", "b"), tool_use("t3", "c")]
      runner = Task.async(fn -> Executor.run(uses, tools) end)

      # All three must report having started before any is allowed to finish.
      # Run sequentially, the third :started would never arrive.
      started =
        for _ <- 1..3 do
          assert_receive {:started, _id, _pid} = message, 1_000
          message
        end

      assert length(started) == 3

      for {:started, _id, pid} <- started, do: send(pid, :release)

      assert [%{"content" => "a"}, %{"content" => "b"}, %{"content" => "c"}] =
               Task.await(runner)
    end

    test "keeps results aligned with tool_use ids when tools finish out of order" do
      tools = [
        tool("slow", fn _ -> Process.sleep(100) && {:ok, "slow"} end),
        tool("fast", fn _ -> {:ok, "fast"} end)
      ]

      uses = [tool_use("toolu_slow", "slow"), tool_use("toolu_fast", "fast")]

      assert [first, second] = Executor.run(uses, tools)
      assert first["tool_use_id"] == "toolu_slow"
      assert first["content"] == "slow"
      assert second["tool_use_id"] == "toolu_fast"
      assert second["content"] == "fast"
    end

    test "applies each tool's own deadline" do
      tools = [
        tool("slow", fn _ -> Process.sleep(5_000) end, timeout: 50),
        tool("quick", fn _ -> {:ok, "done"} end, timeout: 5_000)
      ]

      uses = [tool_use("toolu_slow", "slow"), tool_use("toolu_quick", "quick")]

      assert [slow, quick] = Executor.run(uses, tools)
      assert slow["content"] == "The tool timed out after 50ms"
      assert quick["content"] == "done"
      refute quick["is_error"]
    end

    test "one tool failing leaves its siblings intact" do
      tools = [
        tool("boom", fn _ -> raise "nope" end),
        tool("fine", fn _ -> {:ok, "fine"} end)
      ]

      uses = [tool_use("toolu_boom", "boom"), tool_use("toolu_fine", "fine")]

      assert [failed, succeeded] = Executor.run(uses, tools)
      assert failed["is_error"]
      assert succeeded["content"] == "fine"
      refute succeeded["is_error"]
    end
  end
```

- [ ] **Step 4: Run the tests to verify they all fail**

Run: `mix test test/anthropix/tool/executor_test.exs`
Expected: the 5 `encode_content/1` tests from Task 2 still PASS; all 15 new tests FAIL with `function Anthropix.Tool.Executor.run/2 is undefined`.

If any new test passes, stop — it is not testing what it claims.

- [ ] **Step 5: GREEN — minimal implementation**

Add to `lib/anthropix/tool/executor.ex`:

```elixir
  require Logger

  alias Anthropix.Tool

  @doc """
  Runs every tool_use block and returns the matching tool_result blocks, in the
  same order.
  """
  @spec run([map()], [Tool.t()], keyword()) :: [map()]
  def run(tool_uses, tools, opts \\ []) do
    max_concurrency = Keyword.get(opts, :max_concurrency) || max(length(tool_uses), 1)

    tool_uses
    |> Task.async_stream(&run_one(&1, tools),
      ordered: true,
      max_concurrency: max_concurrency,
      timeout: :infinity
    )
    |> Enum.map(fn {:ok, result} -> result end)
  end

  defp run_one(%{"id" => id, "name" => name} = tool_use, tools) do
    case Enum.find(tools, &(&1.name == name)) do
      nil ->
        error_result(id, "Unknown tool: #{name}")

      tool ->
        tool_use
        |> Map.get("input", %{})
        |> invoke(tool)
        |> to_result(id, tool)
    end
  end

  # The stream runs with timeout: :infinity because async_stream takes one
  # options list for the whole call and cannot vary the deadline per element.
  # Each tool's own timeout is enforced here instead.
  defp invoke(input, %Tool{} = tool) do
    task =
      Task.async(fn ->
        try do
          {:returned, tool.function.(input)}
        rescue
          exception -> {:exception, exception, __STACKTRACE__}
        catch
          :throw, value -> {:throw, value}
          :exit, reason -> {:exit, reason}
        end
      end)

    case Task.yield(task, tool.timeout) || Task.shutdown(task, :brutal_kill) do
      {:ok, outcome} -> outcome
      # An exit the tool function cannot catch — a kill from outside, or being
      # brought down by something it is linked to. Without this clause the
      # stream worker would die with a CaseClauseError.
      {:exit, reason} -> {:exit, reason}
      nil -> {:timeout, tool.timeout}
    end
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
      "Anthropix tool #{tool.name} raised: " <>
        Exception.format(:error, exception, stacktrace),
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
```

- [ ] **Step 6: Run the tests to verify they pass**

Run: `mix test test/anthropix/tool/executor_test.exs`
Expected: PASS, 20 tests. Logger warnings in the output are expected — they are the local half of the error model.

- [ ] **Step 7: REFACTOR**

Read `lib/anthropix/tool/executor.ex` top to bottom and check two things, then re-run the tests to confirm they are still green:

1. Every string handed to `error_result/2` names only an exception module, a tool name, or a timeout. Anything carrying a `reason`, a value, or a stacktrace is a security defect, not a style choice.
2. Nothing is extracted that has a single call site. `log/4` earns its place with six; `error_result/2` with eight.

Run: `mix test test/anthropix/tool/executor_test.exs`
Expected: PASS, 20 tests

- [ ] **Step 8: Verify the whole suite and a clean compile**

Run: `mix test && mix compile --force --warnings-as-errors`
Expected: 0 failures; compile exits 0

- [ ] **Step 9: Commit**

```bash
git add lib/anthropix/tool/executor.ex test/anthropix/tool/executor_test.exs
git commit -m "run tools concurrently and turn every failure into a safe result"
```

---
### Task 4: Result and Error structs

**Files:**
- Create: `lib/anthropix/agent/result.ex`
- Create: `lib/anthropix/agent/error.ex`
- Modify: `lib/anthropix/api_error.ex`
- Test: `test/anthropix/agent/result_test.exs`

**Interfaces:**
- Consumes: nothing from earlier tasks
- Produces: `%Anthropix.Agent.Result{messages, usage, response}` with `text/1 :: String.t()`; `%Anthropix.Agent.Error{reason, iterations, messages, usage, response}`; `Anthropix.APIError.t()`

- [ ] **Step 1: Write the failing test**

```elixir
defmodule Anthropix.Agent.ResultTest do
  use ExUnit.Case, async: true
  alias Anthropix.Agent.Result

  defp result(content) do
    %Result{messages: [], usage: %{}, response: %{"content" => content}}
  end

  describe "text/1" do
    test "returns the text of a single block" do
      assert Result.text(result([%{"type" => "text", "text" => "hello"}])) == "hello"
    end

    test "joins every text block" do
      content = [
        %{"type" => "text", "text" => "one "},
        %{"type" => "text", "text" => "two"}
      ]

      assert Result.text(result(content)) == "one two"
    end

    test "ignores non-text blocks" do
      content = [
        %{"type" => "thinking", "thinking" => "hmm", "signature" => "sig"},
        %{"type" => "text", "text" => "answer"},
        %{"type" => "tool_use", "id" => "t1", "name" => "x", "input" => %{}}
      ]

      assert Result.text(result(content)) == "answer"
    end

    test "returns an empty string when there is no text block" do
      assert Result.text(result([%{"type" => "tool_use", "id" => "t1"}])) == ""
      assert Result.text(result([])) == ""
    end
  end
end
```

- [ ] **Step 2: Run test to verify it fails**

Run: `mix test test/anthropix/agent/result_test.exs`
Expected: FAIL — `module Anthropix.Agent.Result is not available`

- [ ] **Step 3: Write minimal implementation**

`lib/anthropix/agent/result.ex`:

```elixir
defmodule Anthropix.Agent.Result do
  @moduledoc """
  The outcome of a successful `Anthropix.Agent.chat/3`.
  """

  defstruct messages: [], usage: %{}, response: nil

  @typedoc "Agent result"
  @type t() :: %__MODULE__{
    messages: [map()],
    usage: map(),
    response: map()
  }

  @doc """
  Joins the text of every `text` block in the final response.

  Returns `""` when the final content holds no text block. The final content is
  not assumed to be a single text block — reach for `response` when you need
  the blocks themselves.
  """
  @spec text(t()) :: String.t()
  def text(%__MODULE__{response: response}) do
    response
    |> Map.get("content", [])
    |> Enum.filter(&(&1["type"] == "text"))
    |> Enum.map_join(& &1["text"])
  end
end
```

`lib/anthropix/agent/error.ex`:

```elixir
defmodule Anthropix.Agent.Error do
  @moduledoc """
  The outcome of a failed `Anthropix.Agent.chat/3`.

  Every error carries the work done so far: a loop that spent nine API calls
  does not throw that away because the tenth failed.

  `reason` distinguishes the classes. `:max_iterations` and
  `:inconsistent_response` are loop failures; anything else is the underlying
  error, most often an `Anthropix.APIError`, passed through undisguised.
  """

  defexception reason: nil, iterations: 0, messages: [], usage: %{}, response: nil

  @typedoc "Agent error"
  @type t() :: %__MODULE__{
    reason: :max_iterations | :inconsistent_response | Anthropix.APIError.t() | term(),
    iterations: non_neg_integer(),
    messages: [map()],
    usage: map(),
    response: map() | nil
  }

  @impl true
  def message(%__MODULE__{reason: :max_iterations, iterations: iterations}),
    do: "the agent loop stopped after #{iterations} iterations"

  def message(%__MODULE__{reason: :inconsistent_response}),
    do: "the API returned a response the agent loop cannot act on"

  def message(%__MODULE__{reason: reason}),
    do: "the agent loop failed: #{inspect(reason)}"
end
```

Modify `lib/anthropix/api_error.ex` — add directly beneath `defexception`:

```elixir
  @typedoc "API error"
  @type t() :: %__MODULE__{
    status: pos_integer() | nil,
    type: String.t() | nil,
    message: String.t()
  }
```

- [ ] **Step 4: Run test to verify it passes**

Run: `mix test test/anthropix/agent/result_test.exs`
Expected: PASS, 4 tests

- [ ] **Step 5: Verify the whole suite and a clean compile**

Run: `mix test && mix compile --force --warnings-as-errors`
Expected: 0 failures; compile exits 0

- [ ] **Step 6: Commit**

```bash
git add lib/anthropix/agent/result.ex lib/anthropix/agent/error.ex lib/anthropix/api_error.ex test/anthropix/agent/result_test.exs
git commit -m "add agent result and error envelopes"
```

### Task 5: Conversation fixtures in the mock

**Files:**
- Modify: `test/support/mock.ex`

**Interfaces:**
- Consumes: nothing
- Produces: `Mock.respond(conn, {:agent, scenario})`, keyed by scenario and conversation length, with a `:any` fallback. Scenarios: `:one_round`, `:two_rounds`, `:always_tools`, `:no_blocks`, `:stray_blocks`

This repairs a clause that is currently dead: `respond(conn, {:agent, :messages})` reads `@mocks[{:agent, :messages, length(m)}]`, and no such key was ever defined, so it would encode `nil`. It is a leftover from the legacy agent removed in `c96e35a`.

- [ ] **Step 1: Replace the dead clause**

In `test/support/mock.ex`, replace the whole `def respond(conn, {:agent, :messages})` clause with:

```elixir
  def respond(conn, {:agent, scenario}) do
    # Manually run through the json parser plug
    opts = Plug.Parsers.init(parsers: [:json], json_decoder: Jason)
    conn = Plug.Parsers.call(conn, opts)

    turns = length(conn.body_params["messages"])

    mock =
      Map.get(@mocks, {:agent, scenario, turns}) ||
        Map.fetch!(@mocks, {:agent, scenario, :any})

    conn
    |> put_resp_header("content-type", "application/json")
    |> send_resp(200, Jason.encode!(mock))
  end
```

- [ ] **Step 2: Add the fixtures**

Add these entries to the `@mocks` map in `test/support/mock.ex`:

```elixir
    {:agent, :one_round, 1} => %{
      "id" => "msg_round_1",
      "type" => "message",
      "role" => "assistant",
      "model" => "claude-3-sonnet-20240229",
      "stop_reason" => "tool_use",
      "stop_sequence" => nil,
      "content" => [
        %{"type" => "text", "text" => "Let me check."},
        %{
          "type" => "tool_use",
          "id" => "toolu_round_1",
          "name" => "get_weather",
          "input" => %{"location" => "London"}
        }
      ],
      "usage" => %{"input_tokens" => 10, "output_tokens" => 5}
    },

    {:agent, :one_round, 3} => %{
      "id" => "msg_final",
      "type" => "message",
      "role" => "assistant",
      "model" => "claude-3-sonnet-20240229",
      "stop_reason" => "end_turn",
      "stop_sequence" => nil,
      "content" => [%{"type" => "text", "text" => "It is 15 degrees in London."}],
      "usage" => %{
        "input_tokens" => 20,
        "output_tokens" => 7,
        "cache_read_input_tokens" => 3
      }
    },

    {:agent, :two_rounds, 1} => %{
      "id" => "msg_round_1",
      "type" => "message",
      "role" => "assistant",
      "model" => "claude-3-sonnet-20240229",
      "stop_reason" => "tool_use",
      "stop_sequence" => nil,
      "content" => [
        %{
          "type" => "tool_use",
          "id" => "toolu_a",
          "name" => "get_weather",
          "input" => %{"location" => "London"}
        }
      ],
      "usage" => %{"input_tokens" => 10, "output_tokens" => 5}
    },

    {:agent, :two_rounds, 3} => %{
      "id" => "msg_round_2",
      "type" => "message",
      "role" => "assistant",
      "model" => "claude-3-sonnet-20240229",
      "stop_reason" => "tool_use",
      "stop_sequence" => nil,
      "content" => [
        %{
          "type" => "tool_use",
          "id" => "toolu_b",
          "name" => "get_weather",
          "input" => %{"location" => "Paris"}
        }
      ],
      "usage" => %{"input_tokens" => 12, "output_tokens" => 6}
    },

    {:agent, :two_rounds, 5} => %{
      "id" => "msg_final",
      "type" => "message",
      "role" => "assistant",
      "model" => "claude-3-sonnet-20240229",
      "stop_reason" => "end_turn",
      "stop_sequence" => nil,
      "content" => [%{"type" => "text", "text" => "London 15, Paris 18."}],
      "usage" => %{"input_tokens" => 14, "output_tokens" => 8}
    },

    {:agent, :always_tools, :any} => %{
      "id" => "msg_looping",
      "type" => "message",
      "role" => "assistant",
      "model" => "claude-3-sonnet-20240229",
      "stop_reason" => "tool_use",
      "stop_sequence" => nil,
      "content" => [
        %{
          "type" => "tool_use",
          "id" => "toolu_loop",
          "name" => "get_weather",
          "input" => %{"location" => "London"}
        }
      ],
      "usage" => %{"input_tokens" => 5, "output_tokens" => 5}
    },

    {:agent, :no_blocks, :any} => %{
      "id" => "msg_no_blocks",
      "type" => "message",
      "role" => "assistant",
      "model" => "claude-3-sonnet-20240229",
      "stop_reason" => "tool_use",
      "stop_sequence" => nil,
      "content" => [%{"type" => "text", "text" => "I meant to call a tool."}],
      "usage" => %{"input_tokens" => 5, "output_tokens" => 5}
    },

    {:agent, :stray_blocks, :any} => %{
      "id" => "msg_stray",
      "type" => "message",
      "role" => "assistant",
      "model" => "claude-3-sonnet-20240229",
      "stop_reason" => "max_tokens",
      "stop_sequence" => nil,
      "content" => [
        %{"type" => "tool_use", "id" => "toolu_cut", "name" => "get_weather", "input" => %{}}
      ],
      "usage" => %{"input_tokens" => 5, "output_tokens" => 5}
    },
```

- [ ] **Step 3: Run the whole suite**

Run: `mix test`
Expected: 0 failures. The fixtures have no consumers yet, so this only proves nothing was broken.

- [ ] **Step 4: Commit**

```bash
git add test/support/mock.ex
git commit -m "repair the dead agent mock clause and add conversation fixtures"
```

### Task 6: The loop — rounds, protocol errors, budget, system errors

**Files:**
- Create: `lib/anthropix/agent/loop.ex`
- Test: `test/anthropix/agent/loop_test.exs`

**Interfaces:**
- Consumes: `%Tool{}` (Task 1), `Executor.run/3` (Task 3), `%Result{}` and `%Error{}` (Task 4), mock fixtures (Task 5)
- Produces: `Loop.run/4 :: {:ok, %Result{}} | {:error, %Error{}}` — `run(client, params, tools, opts)` where `opts` carries `:max_iterations` and `:max_concurrency`

One behaviour table for one component, so the RED steps are grouped by contract.
All four groups are written and seen failing before `Loop` exists. The group that
most needs to be red first is the budget: "does not execute tools when the budget
is spent" passes trivially if the guard sits before the request, and fails only
against that placement — which is exactly the mistake the spec was written to
prevent.

- [ ] **Step 1: RED — contract 1, successful rounds**

```elixir
defmodule Anthropix.Agent.LoopTest do
  use ExUnit.Case, async: true
  alias Anthropix.Agent.{Error, Loop, Result}
  alias Anthropix.Mock

  defp weather_tool(fun \\ fn _ -> {:ok, "15 degrees"} end) do
    Anthropix.Tool.new!(
      name: "get_weather",
      description: "Fetches the weather.",
      input_schema: %{"type" => "object"},
      function: fun
    )
  end

  defp client(scenario) do
    Anthropix.init("test_key", plug: &Mock.respond(&1, {:agent, scenario}), retry_delay: 0)
  end

  defp params do
    [
      model: "claude-3-sonnet-20240229",
      messages: [%{role: "user", content: "What is the weather in London?"}]
    ]
  end

  defp opts(overrides \\ []) do
    Keyword.merge([max_iterations: 10, max_concurrency: nil], overrides)
  end

  describe "run/4 successful rounds" do
    test "runs one tool round and returns the final answer" do
      assert {:ok, %Result{} = result} =
               Loop.run(client(:one_round), params(), [weather_tool()], opts())

      assert result.response["stop_reason"] == "end_turn"
      assert Result.text(result) == "It is 15 degrees in London."
    end

    test "keeps the caller's messages and every turn in order" do
      assert {:ok, result} = Loop.run(client(:one_round), params(), [weather_tool()], opts())

      assert [first, assistant, user, final] = result.messages
      assert first.content == "What is the weather in London?"
      assert assistant.role == "assistant"
      assert [%{"type" => "text"}, %{"type" => "tool_use"}] = assistant.content
      assert user.role == "user"
      assert [%{"type" => "tool_result", "tool_use_id" => "toolu_round_1"}] = user.content
      assert final.role == "assistant"
    end

    test "runs several consecutive rounds" do
      assert {:ok, result} = Loop.run(client(:two_rounds), params(), [weather_tool()], opts())

      assert Result.text(result) == "London 15, Paris 18."
      assert length(result.messages) == 6
    end
  end
end
```

- [ ] **Step 2: RED — contract 2, protocol errors**

Append inside the test module:

```elixir
  describe "run/4 protocol errors" do
    test "rejects stop_reason tool_use with no tool_use block" do
      assert {:error, %Error{reason: :inconsistent_response} = error} =
               Loop.run(client(:no_blocks), params(), [weather_tool()], opts())

      assert error.response["id"] == "msg_no_blocks"
      # Every error path carries the work done so far, this one included.
      assert error.messages == params()[:messages]
      assert error.usage["input_tokens"] == 5
      assert error.iterations == 1
    end

    test "rejects tool_use blocks under another stop_reason" do
      assert {:error, %Error{reason: :inconsistent_response} = error} =
               Loop.run(client(:stray_blocks), params(), [weather_tool()], opts())

      assert error.response["stop_reason"] == "max_tokens"
      assert error.messages == params()[:messages]
      assert error.usage["input_tokens"] == 5
    end
  end
```

- [ ] **Step 3: RED — contract 3, the iteration budget**

Append inside the test module:

```elixir
  describe "run/4 iteration budget" do
    test "stops with max_iterations and reports the calls made" do
      assert {:error, %Error{reason: :max_iterations} = error} =
               Loop.run(client(:always_tools), params(), [weather_tool()], opts(max_iterations: 3))

      assert error.iterations == 3
    end

    test "does not execute tools when the budget is spent" do
      test_pid = self()
      recording = weather_tool(fn _ -> send(test_pid, :tool_called) && {:ok, "15"} end)

      assert {:error, %Error{reason: :max_iterations}} =
               Loop.run(client(:always_tools), params(), [recording], opts(max_iterations: 1))

      refute_receive :tool_called, 100
    end

    test "carries the work done so far on the error" do
      assert {:error, error} =
               Loop.run(client(:always_tools), params(), [weather_tool()], opts(max_iterations: 2))

      assert error.usage["input_tokens"] == 10
      assert length(error.messages) > 1
      assert error.response["id"] == "msg_looping"
    end
  end
```

- [ ] **Step 4: RED — contract 4, system errors and accumulation**

Append inside the test module:

```elixir
  describe "run/4 system errors and accumulation" do
    test "passes an APIError through undisguised" do
      client = Anthropix.init("test_key", plug: &Mock.respond(&1, 404), retry_delay: 0)

      assert {:error, %Error{reason: %Anthropix.APIError{status: 404}}} =
               Loop.run(client, params(), [weather_tool()], opts())
    end

    test "counts a failed call and leaves usage untouched" do
      client = Anthropix.init("test_key", plug: &Mock.respond(&1, 404), retry_delay: 0)

      assert {:error, error} = Loop.run(client, params(), [weather_tool()], opts())
      assert error.iterations == 1
      assert error.usage == %{}
      assert error.response == nil
    end

    test "keeps the last successful response when a later call fails" do
      # `Agent` here is Elixir's Agent — this module aliases only
      # Anthropix.Agent.{Error, Loop, Result}, never the façade itself.
      {:ok, counter} = Agent.start_link(fn -> 0 end)

      plug = fn conn ->
        case Agent.get_and_update(counter, &{&1, &1 + 1}) do
          0 -> Mock.respond(conn, {:agent, :one_round})
          _ -> Mock.respond(conn, 404)
        end
      end

      client = Anthropix.init("test_key", plug: plug, retry_delay: 0)

      assert {:error, error} = Loop.run(client, params(), [weather_tool()], opts())
      assert %Anthropix.APIError{status: 404} = error.reason
      assert error.iterations == 2
      # The first round succeeded, so its response and usage survive the failure.
      assert error.response["id"] == "msg_round_1"
      assert error.usage["input_tokens"] == 10
      assert length(error.messages) == 3
    end

    test "sums usage across turns even when the field set differs" do
      assert {:ok, result} = Loop.run(client(:one_round), params(), [weather_tool()], opts())

      assert result.usage["input_tokens"] == 30
      assert result.usage["output_tokens"] == 12
      assert result.usage["cache_read_input_tokens"] == 3
    end
  end
```

- [ ] **Step 5: Run the tests to verify they all fail**

Run: `mix test test/anthropix/agent/loop_test.exs`
Expected: all 12 FAIL with `module Anthropix.Agent.Loop is not available`.

- [ ] **Step 6: GREEN — minimal implementation**

```elixir
defmodule Anthropix.Agent.Loop do
  @moduledoc false

  alias Anthropix.Agent.{Error, Result}
  alias Anthropix.Tool.Executor

  @spec run(Anthropix.client(), keyword(), [Anthropix.Tool.t()], keyword()) ::
          {:ok, Result.t()} | {:error, Error.t()}
  def run(client, params, tools, opts) do
    state = %{
      client: client,
      tools: tools,
      messages: Keyword.get(params, :messages, []),
      usage: %{},
      iterations: 0,
      response: nil,
      max_iterations: Keyword.fetch!(opts, :max_iterations),
      max_concurrency: Keyword.get(opts, :max_concurrency)
    }

    loop(params, state)
  end

  defp loop(params, state) do
    request = Keyword.put(params, :messages, state.messages)

    case Anthropix.chat(state.client, request) do
      {:ok, response} ->
        classify(response, params, %{state | iterations: state.iterations + 1})

      # A failed call still counts: max_iterations counts calls made, not
      # successful ones. usage and response keep their previous values.
      {:error, reason} ->
        {:error, error(%{state | iterations: state.iterations + 1}, reason)}
    end
  end

  defp classify(response, params, state) do
    tool_uses = response |> Map.get("content", []) |> Enum.filter(&(&1["type"] == "tool_use"))

    state = %{
      state
      | usage: merge_usage(state.usage, Map.get(response, "usage", %{})),
        response: response
    }

    case {response["stop_reason"], tool_uses} do
      {"tool_use", []} ->
        {:error, error(state, :inconsistent_response)}

      {"tool_use", tool_uses} ->
        continue(response, tool_uses, params, state)

      {_stop_reason, []} ->
        {:ok, finish(response, state)}

      {_stop_reason, _tool_uses} ->
        {:error, error(state, :inconsistent_response)}
    end
  end

  # The budget is checked here, after the response and before any tool runs, so
  # that tools are never executed when their output can no longer be delivered.
  defp continue(_response, _tool_uses, _params, %{iterations: i, max_iterations: max} = state)
       when i >= max do
    {:error, error(state, :max_iterations)}
  end

  defp continue(response, tool_uses, params, state) do
    results = Executor.run(tool_uses, state.tools, max_concurrency: state.max_concurrency)

    messages =
      state.messages ++
        [
          %{role: "assistant", content: response["content"]},
          %{role: "user", content: results}
        ]

    loop(params, %{state | messages: messages})
  end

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

  # A numeric guard rather than a list of known counters: Anthropic adds usage
  # fields regularly, and a list would silently drop the new ones. Nested values
  # take the latest rather than a sum.
  defp merge_usage(total, current) do
    Map.merge(total, current, fn _key, left, right ->
      if is_number(left) and is_number(right), do: left + right, else: right
    end)
  end
end
```

- [ ] **Step 7: Run the tests to verify they pass**

Run: `mix test test/anthropix/agent/loop_test.exs`
Expected: PASS, 12 tests

- [ ] **Step 8: REFACTOR**

Read `lib/anthropix/agent/loop.ex` top to bottom and check three things, then
re-run the tests to confirm they are still green:

1. The budget guard is in `continue/4`, reached only after a response has been
   classified as needing tools. If it has drifted into `loop/2`, the "does not
   execute tools" test would still pass while the guarantee is gone — move it
   back.
2. `classify/3` updates `usage` and `response` before every branch, so all four
   outcomes report the same accumulated state.
3. `Anthropix.chat/2` errors pass into `error/2` untouched. Anything that
   inspects or rewraps `reason` breaks the error model.

Run: `mix test test/anthropix/agent/loop_test.exs`
Expected: PASS, 12 tests

- [ ] **Step 9: Verify the whole suite and a clean compile**

Run: `mix test && mix compile --force --warnings-as-errors`
Expected: 0 failures; compile exits 0

- [ ] **Step 10: Commit**

```bash
git add lib/anthropix/agent/loop.ex test/anthropix/agent/loop_test.exs
git commit -m "drive the tool loop within its iteration budget"
```

---
### Task 7: Agent façade

**Files:**
- Create: `lib/anthropix/agent.ex`
- Test: `test/anthropix/agent_test.exs`

**Interfaces:**
- Consumes: `Tool.to_api/1` (Task 1), `Loop.run/4` (Task 6), `%Result{}` and `%Error{}` (Task 4)
- Produces: `%Anthropix.Agent{client, tools, options}`; `Agent.init/3 :: t()`; `Agent.chat/3 :: {:ok, %Result{}} | {:error, %Error{}}`

- [ ] **Step 1: Write the failing test**

```elixir
defmodule Anthropix.AgentTest do
  use ExUnit.Case, async: true
  alias Anthropix.Agent
  alias Anthropix.Agent.{Error, Result}
  alias Anthropix.Mock

  defp weather_tool do
    Anthropix.Tool.new!(
      name: "get_weather",
      description: "Fetches the weather.",
      input_schema: %{"type" => "object"},
      function: fn _ -> {:ok, "15 degrees"} end
    )
  end

  defp params(overrides \\ []) do
    Keyword.merge(
      [
        model: "claude-3-sonnet-20240229",
        messages: [%{role: "user", content: "What is the weather in London?"}]
      ],
      overrides
    )
  end

  describe "init/3" do
    test "defaults the options" do
      agent = Agent.init(Anthropix.init("test_key"), [weather_tool()])
      assert agent.options[:max_iterations] == 10
      assert agent.options[:max_concurrency] == nil
    end

    test "raises on an invalid option" do
      assert_raise NimbleOptions.ValidationError, fn ->
        Agent.init(Anthropix.init("test_key"), [], max_iterations: 0)
      end
    end
  end

  defp agent(scenario, opts \\ []) do
    client =
      Anthropix.init("test_key", plug: &Mock.respond(&1, {:agent, scenario}), retry_delay: 0)

    Agent.init(client, [weather_tool()], opts)
  end

  describe "chat/3" do
    test "returns the final answer" do
      assert {:ok, %Result{} = result} = Agent.chat(agent(:one_round), params())
      assert Result.text(result) == "It is 15 degrees in London."
    end

    test "keeps the caller's messages at the head of the conversation" do
      assert {:ok, result} = Agent.chat(agent(:one_round), params())
      assert hd(result.messages).content == "What is the weather in London?"
    end

    test "forces stream to false even when the caller asks for streaming" do
      assert {:ok, %Result{}} = Agent.chat(agent(:one_round), params(stream: true))
    end

    test "sends tools as plain maps without the function or struct tag" do
      test_pid = self()

      plug = fn conn ->
        opts = Plug.Parsers.init(parsers: [:json], json_decoder: Jason)
        parsed = Plug.Parsers.call(conn, opts)
        send(test_pid, {:tools, parsed.body_params["tools"]})
        Mock.respond(conn, {:agent, :one_round})
      end

      client = Anthropix.init("test_key", plug: plug, retry_delay: 0)
      Agent.chat(Agent.init(client, [weather_tool()]), params())

      assert_receive {:tools, [tool]}
      assert tool["name"] == "get_weather"
      assert Map.has_key?(tool, "input_schema")
      refute Map.has_key?(tool, "function")
      refute Map.has_key?(tool, "__struct__")
    end

    test "call-level options override agent-level ones" do
      agent = agent(:always_tools, max_iterations: 9)

      assert {:error, %Error{reason: :max_iterations, iterations: 2}} =
               Agent.chat(agent, params(), max_iterations: 2)
    end

    test "reports an invalid call-level option through the error envelope" do
      assert {:error, %Error{reason: %NimbleOptions.ValidationError{}} = error} =
               Agent.chat(agent(:one_round), params(), max_iterations: 0)

      assert error.iterations == 0
      assert error.messages == []
      assert error.usage == %{}
      assert error.response == nil
    end
  end
end
```

- [ ] **Step 2: Run test to verify it fails**

Run: `mix test test/anthropix/agent_test.exs`
Expected: FAIL — `module Anthropix.Agent is not available`

- [ ] **Step 3: Write minimal implementation**

```elixir
defmodule Anthropix.Agent do
  @moduledoc """
  Automates tool calling: hand over a prompt and a set of tools, get back the
  final answer, the whole conversation and summed usage.

  ```elixir
  weather =
    Anthropix.Tool.new!(
      name: "get_weather",
      description: "Fetches current weather for a location.",
      input_schema: %{
        "type" => "object",
        "properties" => %{"location" => %{"type" => "string"}},
        "required" => ["location"]
      },
      function: &MyApp.Weather.fetch/1
    )

  agent = Anthropix.Agent.init(Anthropix.init(), [weather])

  {:ok, result} =
    Anthropix.Agent.chat(agent, [
      model: "claude-3-sonnet-20240229",
      max_tokens: 1024,
      messages: [%{role: "user", content: "What is the weather in London?"}]
    ])

  Anthropix.Agent.Result.text(result)
  ```

  > #### Tool functions run in their own process {: .warning}
  >
  > Tools in one response are executed concurrently, each in its own process.
  > The process dictionary and `Logger.metadata/0` are not inherited, and an
  > Ecto sandbox connection has to be granted to the tool process explicitly by
  > your application. A tool killed on timeout may have completed part of its
  > side effects.
  """
  use Anthropix.Schemas

  alias Anthropix.Agent.{Error, Loop, Result}
  alias Anthropix.Tool

  schema :agent_options, [
    max_iterations: [
      type: :pos_integer,
      default: 10,
      doc: "Maximum number of calls to the API before the loop gives up."
    ],
    max_concurrency: [
      type: {:or, [:pos_integer, {:in, [nil]}]},
      default: nil,
      doc: "Tools to run at once. Defaults to every call in the current response."
    ]
  ]

  defstruct [:client, tools: [], options: []]

  @typedoc "Agent struct"
  @type t() :: %__MODULE__{
    client: Anthropix.client(),
    tools: [Tool.t()],
    options: keyword()
  }

  @doc """
  Builds an agent from a client and a list of tools.

  ## Options

  #{doc(:agent_options)}

  Raises `NimbleOptions.ValidationError` on invalid options — a malformed agent
  is a wiring error, not a runtime condition.
  """
  @spec init(Anthropix.client(), [Tool.t()], keyword()) :: t()
  def init(client, tools, opts \\ []) do
    %__MODULE__{
      client: client,
      tools: tools,
      options: NimbleOptions.validate!(opts, schema(:agent_options))
    }
  end

  @doc """
  Chats with the model, running any tools it calls until it stops asking.

  `params` takes the same keys as `Anthropix.chat/2`; `:stream` is forced to
  `false` and `:tools` is replaced with the agent's own tools. Options are
  passed separately because `params` is validated against the chat schema.
  """
  @spec chat(t(), keyword(), keyword()) :: {:ok, Result.t()} | {:error, Error.t()}
  def chat(%__MODULE__{} = agent, params, opts \\ []) do
    case NimbleOptions.validate(Keyword.merge(agent.options, opts), schema(:agent_options)) do
      {:ok, options} ->
        params =
          params
          |> Keyword.put(:stream, false)
          |> Keyword.put(:tools, Enum.map(agent.tools, &Tool.to_api/1))

        Loop.run(agent.client, params, agent.tools, options)

      {:error, %NimbleOptions.ValidationError{} = error} ->
        {:error, %Error{reason: error}}
    end
  end
end
```

- [ ] **Step 4: Run test to verify it passes**

Run: `mix test test/anthropix/agent_test.exs`
Expected: PASS, 9 tests

- [ ] **Step 5: Verify the whole suite and a clean compile**

Run: `mix test && mix compile --force --warnings-as-errors`
Expected: 0 failures; compile exits 0

- [ ] **Step 6: Commit**

```bash
git add lib/anthropix/agent.ex test/anthropix/agent_test.exs
git commit -m "add the agent facade over the tool loop"
```

### Task 8: Document the agent in the README

**Files:**
- Modify: `README.md`

**Interfaces:**
- Consumes: the public API from Tasks 1, 4 and 7
- Produces: nothing in code

- [ ] **Step 1: Read the current README**

Run: `cat README.md`
Note the existing heading structure and the feature list near the top — the new section must match that style, not introduce its own.

- [ ] **Step 2: Add an agent section**

Add a `## Tool calling` section after the existing usage examples, containing the `Anthropix.Agent` example from the moduledoc in Task 7, plus these three sentences:

```markdown
Tools in one response run concurrently, each in its own process. The process
dictionary and `Logger.metadata/0` are not inherited, and an Ecto sandbox
connection has to be granted to the tool process explicitly by your
application.

A tool that raises, throws, exits, times out or returns something other than
`{:ok, result}` / `{:error, reason}` is reported back to the model as a failed
tool result, and the loop carries on. Errors from the API itself are not
disguised as tool failures — they come back to you.

The loop gives up after `max_iterations` calls to the API, and returns an
`Anthropix.Agent.Error` carrying the conversation and usage accumulated so far.
```

Add `- 🛠️ Tool calling with an automated agent loop` to the feature list at the top of the README, matching the existing bullet style.

- [ ] **Step 3: Verify the docs build**

Run: `mix docs`
Expected: exits 0 with no warnings about broken references

- [ ] **Step 4: Commit**

```bash
git add README.md
git commit -m "document the agent loop"
```

---

## Final verification

- [ ] Run `mix test` — expect 38 pre-existing + 51 new tests, 0 failures
      (Tool 6, Executor 20, Result 4, Loop 12, Agent 9)
- [ ] Run `mix compile --force --warnings-as-errors` — expect exit 0
- [ ] Run `git log --oneline` and confirm one commit per task
- [ ] Confirm `lib/anthropix/agent/loop.ex` and `lib/anthropix/tool/executor.ex` both carry `@moduledoc false` — they are not public API in stage one
