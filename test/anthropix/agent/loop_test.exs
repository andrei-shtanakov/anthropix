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

    test "pins system, model, tools and stream on every round, not just the first" do
      test_pid = self()

      capture = fn conn ->
        parser_opts = Plug.Parsers.init(parsers: [:json], json_decoder: Jason)
        parsed = Plug.Parsers.call(conn, parser_opts)
        send(test_pid, {:request, parsed.body_params})
        Mock.respond(conn, {:agent, :two_rounds})
      end

      client = Anthropix.init("test_key", plug: capture, retry_delay: 0)

      round_params =
        Keyword.merge(params(),
          system: "Be terse.",
          tools: [
            %{
              name: "get_weather",
              description: "Fetches the weather.",
              input_schema: %{"type" => "object"}
            }
          ],
          stream: false
        )

      assert {:ok, _result} = Loop.run(client, round_params, [weather_tool()], opts())

      assert_receive {:request, first}, 1_000
      assert_receive {:request, second}, 1_000
      assert_receive {:request, _third}, 1_000

      # Every round, not only the first, must carry the full request shape -
      # `Keyword.put(params, :messages, state.messages)` at loop.ex:25 is what
      # keeps model/system/tools/stream alive across rounds.
      assert second["system"] == "Be terse."
      assert second["model"] == "claude-3-sonnet-20240229"
      assert [%{"name" => "get_weather"}] = second["tools"]
      assert second["stream"] == false

      assert first["system"] == "Be terse."
      assert first["model"] == "claude-3-sonnet-20240229"
    end
  end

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

  describe "run/4 iteration budget" do
    test "stops with max_iterations and reports the calls made" do
      assert {:error, %Error{reason: :max_iterations} = error} =
               Loop.run(
                 client(:always_tools),
                 params(),
                 [weather_tool()],
                 opts(max_iterations: 3)
               )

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
               Loop.run(
                 client(:always_tools),
                 params(),
                 [weather_tool()],
                 opts(max_iterations: 2)
               )

      assert error.usage["input_tokens"] == 10
      assert length(error.messages) > 1
      assert error.response["id"] == "msg_looping"
    end
  end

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

    test "non-numeric usage fields take the later turn's value instead of summing" do
      assert {:ok, result} = Loop.run(client(:one_round), params(), [weather_tool()], opts())

      # Both turns report "standard" - a numeric sum would raise, and a naive
      # non-numeric merge happens to agree with "keep the later value" here,
      # so the colliding nested map below is what actually distinguishes them.
      assert result.usage["service_tier"] == "standard"
      # Colliding non-numeric values are replaced by the later turn's value,
      # never summed or merged - turn 1 said 0, turn 3 said 42.
      assert result.usage["cache_creation"] == %{"ephemeral_5m_input_tokens" => 42}
    end
  end
end
