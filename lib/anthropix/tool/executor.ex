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

      # Unreachable: `:cancelled` follows only `cancel/1` or `shutdown/1`, and
      # this driver calls neither — it has no cancellation source at all. Matched
      # so the impossible case names itself instead of surfacing as a
      # CaseClauseError from a `case` the reader has to reconstruct.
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
