defmodule Anthropix.Tool.ExecutorTest do
  use ExUnit.Case, async: true
  alias Anthropix.Tool.Executor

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

  # Runs Executor.run/2 in a process that is only *monitored*, never linked,
  # from the test process. If run/3 is unsafe against a linked crash inside a
  # tool, the process running it dies — but since we only monitor it, that
  # shows up here as a missing :executor_result message, not as a dead test
  # process.
  defp run_isolated(uses, tools, opts \\ []) do
    test_pid = self()
    trap_exit? = Keyword.get(opts, :trap_exit, false)

    spawn_monitor(fn ->
      if trap_exit?, do: Process.flag(:trap_exit, true)
      result = Executor.run(uses, tools)
      send(test_pid, {:executor_result, result})
    end)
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

    test "max_concurrency: 1 runs tools one at a time" do
      test_pid = self()

      blocking = fn id ->
        fn _input ->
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
      runner = Task.async(fn -> Executor.run(uses, tools, max_concurrency: 1) end)

      # Only one tool may be running at a time - the next one must not start
      # until the current one is released.
      assert_receive {:started, "a", pid_a}, 1_000
      refute_receive {:started, _id, _pid}, 200
      send(pid_a, :release)

      assert_receive {:started, "b", pid_b}, 1_000
      refute_receive {:started, _id, _pid}, 200
      send(pid_b, :release)

      assert_receive {:started, "c", pid_c}, 1_000
      send(pid_c, :release)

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

  describe "run/3 process isolation" do
    test "a tool whose linked helper process crashes becomes an is_error, not a dead caller" do
      tools = [
        tool("linked_crash", fn _ ->
          spawn_link(fn -> raise "helper blew up" end)
          Process.sleep(50)
          {:ok, "unreachable"}
        end)
      ]

      run_isolated([tool_use("toolu_1", "linked_crash")], tools)

      assert_receive {:executor_result, [result]}, 1_000
      assert result["is_error"]
    end

    test "a healthy sibling in the same round still returns its result" do
      tools = [
        tool("linked_crash", fn _ ->
          spawn_link(fn -> raise "helper blew up" end)
          Process.sleep(50)
          {:ok, "unreachable"}
        end),
        tool("fine", fn _ -> {:ok, "fine"} end)
      ]

      uses = [tool_use("toolu_crash", "linked_crash"), tool_use("toolu_fine", "fine")]
      run_isolated(uses, tools)

      assert_receive {:executor_result, [crashed, fine]}, 1_000
      assert crashed["is_error"]
      assert fine["content"] == "fine"
      refute fine["is_error"]
    end

    test "an uncatchable self-exit with reason :normal becomes an is_error" do
      tools = [tool("self_exit", fn _ -> Process.exit(self(), :normal) end)]

      run_isolated([tool_use("toolu_1", "self_exit")], tools)

      assert_receive {:executor_result, [result]}, 1_000
      assert result["is_error"]
      assert result["content"] == "The tool exited"
    end

    test "a timeout kills the worker without leaking a late reply into the mailbox" do
      test_pid = self()

      tools = [
        tool(
          "slow",
          fn _ ->
            send(test_pid, :tool_started)
            Process.sleep(500)
            send(test_pid, :tool_finished_sleep)
            {:ok, "late"}
          end,
          timeout: 30
        )
      ]

      assert [result] = Executor.run([tool_use("toolu_1", "slow")], tools)
      assert result["content"] == "The tool timed out after 30ms"

      assert_receive :tool_started, 100

      # Long enough that, if the worker had not really been killed, it would
      # have finished sleeping and sent :tool_finished_sleep by now.
      refute_receive :tool_finished_sleep, 600
      assert Process.info(self(), :messages) == {:messages, []}
    end

    test "the safety of a crashing tool does not depend on the caller trapping exits" do
      tools = [
        tool("linked_crash", fn _ ->
          spawn_link(fn -> raise "helper blew up" end)
          Process.sleep(50)
          {:ok, "unreachable"}
        end)
      ]

      for trap_exit? <- [false, true] do
        run_isolated([tool_use("toolu_1", "linked_crash")], tools, trap_exit: trap_exit?)
        assert_receive {:executor_result, [result]}, 1_000
        assert result["is_error"]
      end
    end
  end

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
end
