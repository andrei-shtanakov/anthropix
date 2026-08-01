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
  def start(tool_uses, tools, max_concurrency)
      when is_integer(max_concurrency) and max_concurrency > 0 do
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

  # A window of zero or less leaves a non-empty queue with nothing dispatched
  # and no message ever arriving: a blocking driver would wait forever, and a
  # GenServer driver would sit on a request that can never finish. Unreachable
  # through the public API — `Agent` validates the option and `Executor` floors
  # it at 1 — but this is the dispatcher's own boundary, and phase B's `Session`
  # computes its own window. Stage one raised `ArgumentError` from
  # `async_stream` on the same input; raising is much the better of the two
  # failure modes, so it keeps raising.
  def start(_tool_uses, _tools, max_concurrency) do
    raise ArgumentError,
          "max_concurrency must be a positive integer, got: #{inspect(max_concurrency)}"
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
        cancel_timer(state, entry)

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
        cancel_timer(state, entry)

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

  Returns a verdict rather than a bare state, for the same reason `start/3`
  does: cancelling a batch whose workers have all already finished is done the
  moment it is asked for, and no message will arrive to tell the driver so. A
  driver handles the two the same way it handles `handle/2`'s — `{:continue, _}`
  means keep feeding messages in, `{:cancelled, _}` means the drain is over —
  and never has to read `active` to find out which it got.
  """
  @spec cancel(t()) :: {:continue, t()} | {:cancelled, t()}
  def cancel(%__MODULE__{} = state), do: settle(%{state | mode: :draining, queue: []})

  @doc """
  Stops starting new work while keeping the queue.

  The difference from `cancel/1` is the queue. `cancel/1` clears it, because a
  cancelled request has nothing to report. A deadline may: the tools that never
  started are a fact about the request, and discarding them discards the only
  record of it. Whether that record surfaces anywhere is the deadline's decision
  to make, not this function's.

  Keeping the queue is also what makes `fill/1`'s `:draining` clause
  load-bearing. Before this function existed, both paths into `:draining`
  emptied the queue themselves, so nothing could reach `fill/1` in that mode
  with anything left to dispatch and no test could pin the clause.
  """
  @spec drain(t()) :: {:continue, t()} | {:cancelled, t()}
  def drain(%__MODULE__{} = state), do: settle(%{state | mode: :draining})

  @doc """
  Kills every active worker and takes back everything it might have left behind.

  The hard counterpart to `cancel/1`, for when the owner is gone and there is
  nothing left to drain for. No verdict is returned because there is nothing
  further to drive — so nothing of this dispatcher's may be left in the caller's
  mailbox either, and all three of its message kinds are accounted for: the
  timer is cancelled and its message flushed, the `:DOWN` is received, and the
  worker's outcome is flushed after it.

  This is the one place the dispatcher blocks, and only briefly: for each worker
  it waits for the `:DOWN` its own `:kill` guarantees. That wait is what makes
  flushing the outcome sound — see `kill_and_flush/2`. `handle/2` and `cancel/1`
  still wait for nothing.

  Every receive is selective, matched on this dispatcher's `ref` and on the
  worker's own `monitor_ref` and pid, because this runs in the caller's process:
  the caller's own messages and monitors are none of its business.
  """
  @spec shutdown(t()) :: t()
  def shutdown(%__MODULE__{} = state) do
    state =
      Enum.reduce(state.active, state, fn {pid, entry}, state ->
        cancel_timer(state, entry)
        kill_and_flush(state.ref, entry)
        drop(state, pid)
      end)

    %{state | queue: [], mode: :draining}
  end

  # Order is the whole point here.
  #
  # `Process.exit/2` only queues a signal: a worker that is still running can get
  # its outcome sent before it is scheduled to handle one. So an immediate flush
  # can run *before* the message it is looking for exists, and find it in the
  # mailbox microseconds later — which is exactly the leak this is here to
  # prevent. Waiting for the `:DOWN` first removes the window: once the death has
  # been observed, anything the worker sent was sent strictly before it, so it is
  # already in the mailbox and a zero-timeout receive is guaranteed to find it.
  #
  # The `:DOWN` wait cannot hang. `:kill` is untrappable, so the worker
  # terminates; and an entry still in `active` always has a live, unconsumed
  # monitor, because `drop/2` is the only thing that retires one and it removes
  # the entry in the same breath. Which is also why `drop/2` has to come *after*
  # this: its `demonitor(_, [:flush])` would consume the very `:DOWN` being
  # waited for, and the wait would never return.
  defp kill_and_flush(ref, %{pid: pid, monitor_ref: monitor_ref}) do
    Process.exit(pid, :kill)

    receive do
      {:DOWN, ^monitor_ref, :process, ^pid, _reason} -> :ok
    end

    receive do
      {^ref, {^pid, {:outcome, _outcome}}} -> :ok
    after
      0 -> :ok
    end
  end

  # Defence in depth, and currently unpinnable: both paths into `:draining` —
  # `cancel/1` and `shutdown/1` — clear the queue themselves, so `fill/1` can
  # never be reached in this mode with anything left to dispatch. Delete this
  # clause and the suite stays green, because the `cond` below takes its
  # `queue == []` branch instead. No test protects it and none can.
  #
  # Keep it anyway. "Nothing further is started" is the promise `cancel/1` makes
  # to its caller, not an accident of how the queue happens to be emptied; this
  # clause is where that promise is kept. It becomes load-bearing the moment a
  # third path into `:draining` appears, or one of the two stops clearing the
  # queue. It is not dead code.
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

  # Clears the entry from **both** maps, and gives up its monitor. `monitors` is
  # what a driver's selective receive asks "am I still watching anyone" — in
  # `Executor.collect/1` today and in phase B's `Session` — so an entry left
  # behind after its outcome would make that guard lie.
  #
  # Demonitoring here is safe because `drop/2` is never reached while a `:DOWN`
  # is still wanted: the timeout path deliberately keeps its entry, and its
  # armed monitor, until `handle_down/4` absorbs the `:DOWN`, and `handle_down/4`
  # only drops once it has one. `shutdown/1` — the third caller — receives the
  # `:DOWN` itself, and must do so *before* getting here for exactly this reason.
  # `[:flush]` takes back a `:DOWN` that was already on its way, so nothing of
  # ours is left in the driver's mailbox either.
  defp drop(state, pid) do
    case Map.pop(state.active, pid) do
      {nil, active} ->
        %{state | active: active}

      {entry, active} ->
        Process.demonitor(entry.monitor_ref, [:flush])
        %{state | active: active, monitors: Map.delete(state.monitors, entry.monitor_ref)}
    end
  end

  # `Process.cancel_timer/1` returns false when the timer has already fired: the
  # `{ref, {:tool_timeout, pid}}` is already in the driver's mailbox. If this was
  # the last active entry, the driver's next verdict is `{:complete, _}` and it
  # stops receiving — leaving a message that, because `ref` is unique to this
  # dispatcher, nothing will ever match again. Harmless in a blocking driver;
  # fatal in a `GenServer` whose `handle_info/2` has no catch-all. So take it
  # back out here rather than requiring every driver to tolerate it.
  defp cancel_timer(%__MODULE__{}, %{timer_ref: nil}), do: :ok

  defp cancel_timer(%__MODULE__{ref: ref}, %{timer_ref: timer_ref, pid: pid}) do
    case Process.cancel_timer(timer_ref) do
      false -> flush_timeout(ref, pid)
      _remaining_ms -> :ok
    end
  end

  # The selective receive is what makes this safe in the caller's own process:
  # it can only ever take this dispatcher's timeout for this one worker.
  defp flush_timeout(ref, pid) do
    receive do
      {^ref, {:tool_timeout, ^pid}} -> :ok
    after
      0 -> :ok
    end
  end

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
  # it in Executor would make this module depend on its own driver.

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
