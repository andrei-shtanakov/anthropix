defmodule Anthropix.Tool.DispatcherTest do
  use ExUnit.Case, async: true
  alias Anthropix.Tool.Dispatcher

  describe "encode_content/1" do
    test "passes a binary through untouched" do
      assert {:ok, "already a string"} = Dispatcher.encode_content("already a string")
    end

    test "JSON encodes a map" do
      assert {:ok, json} = Dispatcher.encode_content(%{"temp" => 21})
      assert Jason.decode!(json) == %{"temp" => 21}
    end

    test "JSON encodes lists, numbers, booleans and nil" do
      assert {:ok, "[1,2]"} = Dispatcher.encode_content([1, 2])
      assert {:ok, "21"} = Dispatcher.encode_content(21)
      assert {:ok, "true"} = Dispatcher.encode_content(true)
      assert {:ok, "null"} = Dispatcher.encode_content(nil)
    end

    test "reports a struct with no encoder as not encodable" do
      assert {:error, :not_json_encodable} = Dispatcher.encode_content(%URI{})
    end

    test "reports a pid as not encodable" do
      assert {:error, :not_json_encodable} = Dispatcher.encode_content(self())
    end

    test "rescues from exceptions during encoding" do
      # Improper list [1 | 2] raises FunctionClauseError in Jason.encode/1
      assert {:error, :not_json_encodable} = Dispatcher.encode_content([1 | 2])
    end
  end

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
  # start/3 shares handle/2's return shape: {:continue, state} when at least
  # one tool is still running, {:complete, results} when the batch already
  # settled without anything left to wait on (e.g. every tool_use named an
  # unknown tool, so nothing was ever spawned). drain/1 has to check for that
  # before its first receive — otherwise the no-process case would block
  # until the flunk timeout, since no message would ever arrive.
  defp drain({:complete, results}), do: results

  defp drain({:continue, state}) do
    receive do
      message ->
        case Dispatcher.handle(state, message) do
          {:continue, state} -> drain({:continue, state})
          {:complete, results} -> results
          {:cancelled, state} -> drain({:continue, state})
        end
    after
      2_000 -> flunk("dispatcher never completed")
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
      # The worker is killed on timeout, but its reply may already be in the
      # mailbox. The timed-out entry is marked, so the late reply is ignored.
      tools = [tool("racer", fn _ -> Process.sleep(30) && {:ok, "too late"} end, timeout: 20)]

      assert [result] = drain(Dispatcher.start([tool_use("toolu_1", "racer")], tools, 1))
      assert result["content"] == "The tool timed out after 20ms"
    end

    test "no stacktrace reaches the content" do
      tools = [tool("boom", fn _ -> raise "kaboom" end)]

      assert [result] = drain(Dispatcher.start([tool_use("toolu_1", "boom")], tools, 1))
      refute result["content"] =~ "dispatcher.ex"
      refute result["content"] =~ "kaboom"
    end
  end
end
