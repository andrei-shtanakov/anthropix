defmodule Anthropix.Tool.Dispatcher do
  @moduledoc false

  require Logger

  alias Anthropix.Tool

  defstruct [
    :ref,
    :tools,
    :max_concurrency,
    queue: [],
    active: %{},
    monitors: %{},
    results: %{},
    mode: :running
  ]

  @type t() :: %__MODULE__{}

  # `ref` namespaces every message this dispatcher sends itself, and `monitors`
  # maps monitor_ref -> pid for the entries it is currently watching.
  #
  # Both exist so a driver can receive **selectively**. A blocking driver runs
  # in the caller's own process, so an unselective `receive` would consume and
  # silently discard every unrelated message that process owns — including
  # monitor replies belonging to the caller's own code. Matching on `ref`
  # claims exactly this dispatcher's traffic; matching a `:DOWN` only when its
  # monitor_ref is in `monitors` claims exactly the deaths it is watching for.
  # Everything else stays in the mailbox, where it belongs.

  @doc """
  Starts as many tools as the window allows and returns the state.

  Nothing is waited on: every outcome arrives later as a message, and `handle/2`
  folds it in. That is what lets one implementation serve both a blocking driver
  and a GenServer.

  Returns the same shape as `handle/2`, because a batch can finish without ever
  spawning anything: if every `tool_use` names a tool that does not exist, the
  results are all error results and no message will ever arrive. A bare state
  return would leave the driver waiting forever for a message nothing sends.
  """
  @spec start([map()], [Tool.t()], pos_integer()) :: {:continue, t()} | {:complete, [map()]}
  def start(tool_uses, tools, max_concurrency) do
    queue = Enum.with_index(tool_uses, fn use, index -> {index, use} end)

    %__MODULE__{
      ref: make_ref(),
      tools: tools,
      max_concurrency: max_concurrency,
      queue: queue
    }
    |> fill()
    |> settle()
  end

  @doc """
  Folds one message into the state.

  `active` is keyed by the worker's pid: the parent has it from `spawn_monitor`,
  the worker has it as `self()`, and `:DOWN` carries it too — so all three
  message kinds look up the same way with no handshake to arrange.

  Every message this dispatcher sends itself is wrapped `{ref, payload}`, so a
  driver can claim its traffic and nothing else. `handle/2` unwraps the envelope
  before dispatching on the payload.
  """
  @spec handle(t(), term()) :: {:continue, t()} | {:complete, [map()]} | {:cancelled, t()}
  def handle(%__MODULE__{ref: ref} = state, {ref, payload}), do: handle_payload(state, payload)

  # A :DOWN is not ours to interpret unless we are the ones monitoring it. The
  # guard is on monitor_ref rather than pid: monitor refs are unique for the
  # life of the VM, so a caller's own monitor on the same pid cannot collide.
  def handle(%__MODULE__{monitors: monitors} = state, {:DOWN, monitor_ref, :process, pid, reason})
      when is_map_key(monitors, monitor_ref) do
    handle_down(state, monitor_ref, pid, reason)
  end

  def handle(%__MODULE__{} = state, _other), do: {:continue, state}

  defp handle_payload(%__MODULE__{} = state, {pid, {:outcome, outcome}}) when is_pid(pid) do
    case Map.fetch(state.active, pid) do
      # Already settled — a reply that raced its own timeout, or a stale message
      # from a round that is over. The entry is gone, so it is ignored. This is
      # what replaces the old blocking receive's explicit mailbox flush.
      :error ->
        settle(state)

      # The timeout already chose this entry's outcome. The reply lost the race
      # and must not overwrite it; the entry stays until its :DOWN arrives.
      {:ok, %{timed_out: true}} ->
        settle(state)

      {:ok, entry} ->
        cancel_timer(entry.timer_ref)
        Process.demonitor(entry.monitor_ref, [:flush])

        state
        |> put_result(entry, outcome)
        |> drop(pid)
        |> fill()
        |> settle()
    end
  end

  defp handle_payload(%__MODULE__{} = state, {:tool_timeout, pid}) do
    case Map.fetch(state.active, pid) do
      :error ->
        settle(state)

      {:ok, entry} ->
        Process.exit(entry.pid, :kill)

        # Marked and kept active until the :DOWN is absorbed, so a reply already
        # sitting in the mailbox cannot replace the outcome chosen here. The slot
        # only frees in handle_down/4 — fill/1 is deliberately not called here.
        entry = %{entry | timed_out: true}

        state
        |> put_result(entry, {:timeout, entry.tool.timeout})
        |> put_entry(entry)
        |> settle()
    end
  end

  defp handle_down(%__MODULE__{} = state, monitor_ref, pid, reason) do
    state = %{state | monitors: Map.delete(state.monitors, monitor_ref)}

    case Map.fetch(state.active, pid) do
      :error ->
        settle(state)

      # The timeout path's outcome is already recorded; this only clears the entry.
      {:ok, %{timed_out: true}} ->
        state |> drop(pid) |> fill() |> settle()

      {:ok, entry} ->
        cancel_timer(entry.timer_ref)

        state
        |> put_result(entry, {:exit, reason})
        |> drop(pid)
        |> fill()
        |> settle()
    end
  end

  @doc """
  Stops starting new tools and discards the queue.

  Tools already running are left alone: they finish, or reach their own
  deadline. Their timers are deliberately *not* cancelled — they are what bounds
  the drain, and without them one hung tool would hold the caller open forever.
  Their results are collected but never returned.
  """
  @spec cancel(t()) :: t()
  def cancel(%__MODULE__{} = state), do: %{state | mode: :draining, queue: []}

  @doc """
  Kills every active worker and cancels their timers.

  The hard counterpart to `cancel/1`, for when the owner is gone and there is
  nothing left to drain for.
  """
  @spec shutdown(t()) :: t()
  def shutdown(%__MODULE__{} = state) do
    Enum.each(state.active, fn {_ref, entry} ->
      cancel_timer(entry.timer_ref)
      Process.demonitor(entry.monitor_ref, [:flush])
      Process.exit(entry.pid, :kill)
    end)

    %{state | active: %{}, queue: [], mode: :draining}
  end

  defp fill(%__MODULE__{mode: :draining} = state), do: state

  defp fill(%__MODULE__{} = state) do
    free = state.max_concurrency - map_size(state.active)

    cond do
      free <= 0 -> state
      state.queue == [] -> state
      true -> state |> dispatch_one() |> fill()
    end
  end

  defp dispatch_one(%__MODULE__{queue: [{index, tool_use} | rest]} = state) do
    case Enum.find(state.tools, &(&1.name == tool_use["name"])) do
      nil ->
        result = error_result(tool_use["id"], "Unknown tool: #{tool_use["name"]}")
        %{state | queue: rest, results: Map.put(state.results, index, result)}

      tool ->
        input = Map.get(tool_use, "input", %{})
        parent = self()
        ref = state.ref

        {pid, monitor_ref} =
          spawn_monitor(fn ->
            send(parent, {ref, {self(), {:outcome, run_tool(tool, input)}}})
          end)

        timer_ref = Process.send_after(parent, {ref, {:tool_timeout, pid}}, tool.timeout)

        entry = %{
          pid: pid,
          index: index,
          tool: tool,
          tool_use: tool_use,
          monitor_ref: monitor_ref,
          timer_ref: timer_ref,
          timed_out: false
        }

        %{
          state
          | queue: rest,
            active: Map.put(state.active, pid, entry),
            monitors: Map.put(state.monitors, monitor_ref, pid)
        }
    end
  end

  defp settle(%__MODULE__{mode: :draining, active: active} = state) when map_size(active) == 0,
    do: {:cancelled, state}

  defp settle(%__MODULE__{mode: :running, active: active, queue: []} = state)
       when map_size(active) == 0 do
    results =
      state.results
      |> Enum.sort_by(fn {index, _result} -> index end)
      |> Enum.map(fn {_index, result} -> result end)

    {:complete, results}
  end

  defp settle(state), do: {:continue, state}

  defp put_result(state, entry, outcome) do
    result = to_result(outcome, entry.tool_use["id"], entry.tool)
    %{state | results: Map.put(state.results, entry.index, result)}
  end

  defp put_entry(state, entry), do: %{state | active: Map.put(state.active, entry.pid, entry)}

  defp drop(state, pid), do: %{state | active: Map.delete(state.active, pid)}

  defp cancel_timer(nil), do: :ok
  defp cancel_timer(ref), do: Process.cancel_timer(ref)

  defp run_tool(tool, input) do
    try do
      {:returned, tool.function.(input)}
    rescue
      exception -> {:exception, exception, __STACKTRACE__}
    catch
      :throw, value -> {:throw, value}
      :exit, reason -> {:exit, reason}
    end
  end

  # ---- result shaping, moved verbatim from Executor ----
  #
  # This lives here, not in Executor, because both drivers need it and leaving
  # it in Executor would make this module depend on its own driver. Executor
  # keeps its own copy until task 6 moves it onto this dispatcher; that
  # duplication is transitional, not a defect.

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
      "Anthropix tool #{tool.name} raised: " <> Exception.format(:error, exception, stacktrace),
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
end
