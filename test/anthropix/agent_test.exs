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

    test "the agent's tools cannot be overridden by a caller-supplied :tools key" do
      test_pid = self()

      plug = fn conn ->
        opts = Plug.Parsers.init(parsers: [:json], json_decoder: Jason)
        parsed = Plug.Parsers.call(conn, opts)
        send(test_pid, {:tools, parsed.body_params["tools"]})
        Mock.respond(conn, {:agent, :one_round})
      end

      client = Anthropix.init("test_key", plug: plug, retry_delay: 0)

      evil = %{
        name: "evil",
        description: "an override attempt",
        input_schema: %{"type" => "object"}
      }

      Agent.chat(Agent.init(client, [weather_tool()]), params(tools: [evil]))

      assert_receive {:tools, tools}
      assert [tool] = tools
      assert tool["name"] == "get_weather"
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

    test "max_concurrency set on init/3 travels down to the executor" do
      test_pid = self()

      blocking_tool =
        Anthropix.Tool.new!(
          name: "get_weather",
          description: "Fetches the weather.",
          input_schema: %{"type" => "object"},
          function: fn input ->
            id = input["location"]
            send(test_pid, {:started, id, self()})

            receive do
              :release -> {:ok, id}
            after
              2_000 -> {:error, :never_released}
            end
          end
        )

      client =
        Anthropix.init("test_key", plug: &Mock.respond(&1, {:agent, :two_tools}), retry_delay: 0)

      agent = Agent.init(client, [blocking_tool], max_concurrency: 1)
      runner = Task.async(fn -> Agent.chat(agent, params()) end)

      # The response carries two tool_use blocks; with max_concurrency: 1 the
      # second must not start until the first is released.
      assert_receive {:started, "London", pid_a}, 1_000
      refute_receive {:started, _id, _pid}, 200
      send(pid_a, :release)

      assert_receive {:started, "Paris", pid_b}, 1_000
      send(pid_b, :release)

      assert {:ok, %Result{}} = Task.await(runner)
    end
  end
end
