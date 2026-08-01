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

      {:done, result} ->
        {:ok, result}

      {:error, _reason} = error ->
        error
    end
  end
end
