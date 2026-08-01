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
