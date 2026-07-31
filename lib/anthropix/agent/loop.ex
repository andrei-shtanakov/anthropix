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
