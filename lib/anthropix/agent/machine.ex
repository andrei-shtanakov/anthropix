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

  A round in flight is never included: `state.messages` grows only in
  `tools_done/2`, which appends both of its messages at once. `finish/2` does
  not write back into `state.messages` — it appends the final assistant turn
  only to the `Result` it returns, since the machine itself is discarded once
  the conversation is `:done`.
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
