defmodule Anthropix.Session do
  @moduledoc """
  A live agentic conversation, streamed to a subscriber as it happens.

  Where `Anthropix.Agent.chat/3` blocks until the whole conversation finishes,
  a session runs it in its own process and reports progress as messages: text
  as the model writes it, and a line per tool call and result.

  The session is linked to the process that starts it and holds one request at
  a time. `send/3` returns immediately with a reference that identifies that
  request in every event it produces.

  ## Events

  Every event reaches the subscriber wrapped with the session and the ref:

      {:anthropix, session, ref, :started}
      {:anthropix, session, ref, {:round, n}}
      {:anthropix, session, ref, {:text_delta, text}}
      {:anthropix, session, ref, {:thinking_delta, text}}
      {:anthropix, session, ref, {:tool_call, tool_use_id, name, input}}
      {:anthropix, session, ref, {:tool_result, tool_use_id, name, :ok | :error}}
      {:anthropix, session, ref, {:done, result}}
      {:anthropix, session, ref, {:error, error}}
      {:anthropix, session, ref, :cancelled}

  A request ends in exactly one of three ways — `{:done, result}`,
  `{:error, error}`, or `:cancelled` for one that `cancel/2` ended early.

  For every accepted ref, no event follows its terminal one — that much holds
  unconditionally, by construction: one place clears the ref and emits the
  terminal event together. A request that crashes still gets one: the session
  traps exits, so a request Task that dies rather than returning `{:error, _}`
  — a malformed SSE frame reaching `Jason.decode!/1` inside
  `Anthropix.chat/2`'s stream handler, for one reachable example — becomes a
  terminal `{:error, _}` for that ref, and neither the session nor its owner
  goes down with it.

  The session does not outlive its owner. When the owner exits — for any
  reason, `:normal` and `:kill` included — the session stops and takes its
  in-flight request and any running tool workers with it.

  What can be left behind is the tool workers, and only when the *session
  itself* is killed with `:kill`. They are monitored rather than linked, so
  nothing kills them implicitly; the session kills them on its way out, and
  `:kill` is the one signal it cannot trap and so has no way out to do it on.
  Stop a session with `GenServer.stop/1`, or from a supervisor whose child
  spec shuts it down rather than brutally killing it.

  `{:tool_result, _, _, :ok | :error}` carries no payload — enough to render
  "✓ get_weather" without putting tool output in a UI or a log by default.
  **This is noise reduction, not a security boundary:** `{:done, result}`
  carries the whole conversation, tool results included.

  ## Example

      {:ok, session} = Anthropix.Session.start_link(client,
        subscriber: self(),
        max_iterations: 10,
        model: "claude-sonnet-4-20250514",
        max_tokens: 1024
      )

      {:ok, ref} = Anthropix.Session.send(session, "What is the weather in London?")

      receive do
        {:anthropix, ^session, ^ref, {:done, result}} -> Anthropix.Agent.Result.text(result)
      end
  """

  use GenServer

  require Logger

  alias Anthropix.Agent.{Error, Machine, Result}
  alias Anthropix.Session.StreamEvents
  alias Anthropix.Tool
  alias Anthropix.Tool.Dispatcher

  @options_schema NimbleOptions.new!(
                    tools: [
                      type: {:list, :any},
                      default: [],
                      doc: "`Anthropix.Tool` structs the model may call."
                    ],
                    subscriber: [
                      type: :pid,
                      doc: "Process that receives events. Defaults to the caller."
                    ],
                    max_iterations: [
                      type: :pos_integer,
                      required: true,
                      doc: "Hard cap on API calls per request."
                    ],
                    max_concurrency: [
                      type: {:or, [:pos_integer, {:in, [nil]}]},
                      default: nil,
                      doc: "Tools run at once. Defaults to the size of the batch."
                    ],
                    emit_thinking: [
                      type: :boolean,
                      default: false,
                      doc: "Whether thinking deltas reach the subscriber."
                    ]
                  )

  @option_keys [:tools, :subscriber, :max_iterations, :max_concurrency, :emit_thinking]

  defstruct [
    :client,
    :owner,
    :subscriber,
    :tools,
    :params,
    :machine_opts,
    :emit_thinking,
    :ref,
    :machine,
    :stream_task,
    :dispatcher
  ]

  @typedoc "A running session"
  @opaque t() :: %__MODULE__{}

  @doc """
  Starts a session linked to the calling process.

  `opts` carries the session's own options — `:tools`, `:subscriber`,
  `:max_iterations`, `:max_concurrency`, `:emit_thinking` — and, alongside
  them, the base API params: `:model`, `:system`, `:max_tokens` and the rest.

  The API params are fixed for the life of the session. `send/3` varies only
  the message; a conversation that needs a different model or system prompt is
  a different session.
  """
  @spec start_link(Anthropix.client(), keyword()) :: GenServer.on_start()
  def start_link(client, opts) do
    GenServer.start_link(__MODULE__, {client, opts, self()})
  end

  @doc """
  Sends a message and returns immediately.

  The returned reference identifies this request in every event it produces.
  Returns `{:error, :busy}` if a request is already running — the session holds
  one at a time and does not queue. A cancelled request is still running until
  its tools have drained, so `cancel/2` frees the session no faster than the
  slowest tool already in flight.

  `message` is either a string, which becomes a user turn, or a list of content
  blocks for a turn that carries more than text.

  Each request builds on everything the previous one committed: on success,
  the model's final answer; on failure, every tool round that completed
  before it failed, plus the question that failed — the request that never
  got an answer is not discarded, so the next request may carry two `user`
  turns in a row. History never ends on an assistant turn left waiting for
  a response.

  `opts` is reserved and currently ignored — `:timeout` is the option the
  design reserves it for, arriving in a later version. Any keyword list,
  including unrecognised keys, is silently accepted and has no effect today.
  """
  @spec send(GenServer.server(), String.t() | [map()], keyword()) ::
          {:ok, reference()} | {:error, :busy}
  def send(session, message, opts \\ []) do
    GenServer.call(session, {:send, message, opts})
  end

  @doc """
  Ends a request early and returns as soon as the session has taken that in.

  The API request stops at once. Nothing further is started — no queued tool,
  no next round — and no further intermediate event is emitted. Tools already
  running are left to finish, or to reach their own timeout; their results are
  collected and discarded, since the request they were for is over.

  Returning does not mean the request has ended: the session is still holding
  it while those tools drain, and `send/3` returns `{:error, :busy}` until
  they have. When they have, the request's terminal event is `:cancelled`,
  and the session is free.

  Cancelling anything other than the request running right now — a ref whose
  request has already ended, or one that was never this session's — returns
  `:ok` and does nothing.

  Cancelling the same request again while it is still draining is not that
  case: until its terminal event it is still the request running right now,
  which is what makes the session busy. It is a no-op for a different reason
  — a second cancel finds nothing left to stop, the queue being empty already
  and the running tools not cancellation's to interrupt. So a caller who
  presses cancel again during a long drain still gets exactly one terminal
  event.
  """
  @spec cancel(GenServer.server(), reference()) :: :ok
  def cancel(session, ref) when is_reference(ref) do
    GenServer.call(session, {:cancel, ref})
  end

  @impl true
  def init({client, opts, owner}) do
    # Trapping exits is what ties the session's life to its owner's, in both
    # directions. The owner's exit — for any reason, `:normal` included — now
    # reaches `terminate/2`, which releases the request Task and the tool
    # workers instead of orphaning them; and a request Task that crashes
    # outright becomes a terminal `{:error, _}` for its ref rather than taking
    # the session and the owner down with it.
    #
    # `:gen_server` matches the parent's `{:EXIT, Parent, Reason}` in its own
    # loop and calls `terminate/2` directly, so none of the owner half of that
    # arrives at `handle_info/2`. The flag is the whole mechanism there.
    Process.flag(:trap_exit, true)

    {session_opts, params} = Keyword.split(opts, @option_keys)
    options = NimbleOptions.validate!(session_opts, @options_schema)

    {:ok,
     %__MODULE__{
       client: client,
       owner: owner,
       subscriber: Keyword.get(options, :subscriber, owner),
       tools: options[:tools],
       params: params,
       machine_opts: [
         max_iterations: options[:max_iterations],
         max_concurrency: options[:max_concurrency]
       ],
       emit_thinking: options[:emit_thinking],
       ref: nil,
       machine: nil,
       stream_task: nil,
       dispatcher: nil
     }}
  end

  @impl true
  def handle_call({:send, _message, _opts}, _from, %{ref: ref} = state) when not is_nil(ref) do
    {:reply, {:error, :busy}, state}
  end

  def handle_call({:send, message, _opts}, _from, state) do
    ref = make_ref()
    history = (state.machine && Machine.history(state.machine)) || []
    history = history ++ [user_turn(message)]

    params =
      state.params
      |> Keyword.put(:tools, Enum.map(state.tools, &Tool.to_api/1))

    state = %{state | ref: ref, machine: Machine.init(history, params, state.machine_opts)}

    emit(state, :started)
    {:reply, {:ok, ref}, advance(state)}
  end

  # Repeating `ref` across the two arguments is a match constraint, not a
  # rebind: only the request running right now can be cancelled. Every other
  # ref — one whose request has ended, one that was never this session's —
  # falls to the tolerant clause below.
  #
  # A repeat `cancel/2` inside the drain window is not one of those, and it
  # would be easy to record it as one. `ref` stays set until the terminal —
  # that is exactly what keeps the busy clause above refusing `send/3` for
  # the whole drain — so the cancelled request is still the request running
  # right now, and the repeat matches *this* clause and re-enters
  # `cancel_request/1`. What absorbs it there is `Dispatcher.cancel/1` being
  # idempotent: `mode` is already `:draining` and the queue already empty, so
  # it changes nothing, and `settle/1` answers `{:continue, _}` while a worker
  # is still active. One terminal event either way.
  def handle_call({:cancel, ref}, _from, %{ref: ref} = state) do
    {_, state} = cancel_request(state)
    {:reply, :ok, state}
  end

  def handle_call({:cancel, _ref}, _from, state), do: {:reply, :ok, state}

  # The stream's live deltas. Pinned on the ref so that a late event from a
  # finished request cannot be attributed to the current one.
  @impl true
  def handle_info({pid, {:data, event}}, %{stream_task: %Task{pid: pid}} = state) do
    case StreamEvents.interpret(event, state.emit_thinking) do
      {:emit, payload} -> emit(state, payload)
      :ignore -> :ok
    end

    {:noreply, state}
  end

  # The assembled response. This — not `message_stop` — is what completes a
  # round, because only this carries the normalised outcome.
  def handle_info({task_ref, result}, %{stream_task: %Task{ref: task_ref}} = state) do
    Process.demonitor(task_ref, [:flush])
    state = %{state | stream_task: nil}

    case result do
      {:ok, response} -> classify(state, response)
      {:error, reason} -> terminate_request(state, Machine.request_failed(state.machine, reason))
    end
  end

  # The dispatcher's own messages, and only those. `Dispatcher.handle/2` guards
  # the same two shapes internally, and B1 relied on that plus a `{:continue,
  # state}` answer for everything else — which meant every foreign message was
  # absorbed here and silently reported as "handled".
  #
  # Repeating `ref` across the two arguments is a match constraint, not a
  # rebind: the message's ref must equal this dispatcher's.
  #
  # This is a message-ownership boundary, not a defence against one particular
  # message. In particular it is **not** justified by an owner exit: a trapped
  # parent's exit never reaches `handle_info/2` at all — `:gen_server` matches
  # `{:EXIT, Parent, Reason}` in its own loop and goes straight to
  # `terminate/2` — and this session's owner is always its parent, since
  # `start_link/2` passes the caller. Measured, not assumed.
  #
  # The two halves of the scope are not equally strong, and saying so keeps a
  # future reader from over-trusting either:
  #
  #   * the `ref` constraint becomes load-bearing as soon as a two-tuple with
  #     an effect can arrive mid tool round. A wider clause would hand it to
  #     the dispatcher, which answers `{:continue, state}`, and the message
  #     would vanish silently.
  #   * the `:DOWN` monitor check is defensive only. `Dispatcher.handle/2`
  #     carries the same `is_map_key(monitors, _)` guard, so removing this one
  #     changes which of two no-ops runs and nothing else.
  def handle_info({ref, _payload} = message, %{dispatcher: %Dispatcher{ref: ref}} = state) do
    route(state, message)
  end

  def handle_info(
        {:DOWN, monitor_ref, :process, _pid, _reason} = message,
        %{dispatcher: %Dispatcher{monitors: monitors}} = state
      )
      when is_map_key(monitors, monitor_ref) do
    route(state, message)
  end

  # The request Task exited without ever sending a result. `stream_task` still
  # holding this pid is exactly what "without" means: the result clause above
  # nils it, so a live match here says nothing came back. The reason is not
  # consulted — `:normal` included, because a Task that produced no result
  # still leaves the round unanswered, and the subscriber is owed a terminal
  # event either way. The round fails; the session does not.
  #
  # The failure is built through `Machine.request_failed/2`, the same call the
  # result clause makes for `{:error, reason}`, so there is one shape of round
  # failure rather than two.
  def handle_info({:EXIT, pid, reason}, %{stream_task: %Task{pid: pid}} = state) do
    terminate_request(state, Machine.request_failed(state.machine, reason))
  end

  # A `:normal` exit from anything else. Overwhelmingly this is that same
  # request Task's exit arriving just behind its result — the clause above no
  # longer matches it, because processing the result nilled `stream_task` —
  # and it is pure bookkeeping. The catch-all would do the same nothing; this
  # clause names the common case rather than leaving a reader to infer it, and
  # keeps the clause below meaning only what it says.
  def handle_info({:EXIT, _pid, :normal}, state), do: {:noreply, state}

  # Anything else linked to this session dying badly is an internal defect:
  # the only process it links to without starting is its owner, whose exit
  # `:gen_server` intercepts before `handle_info/2` is offered it. Log it
  # rather than let it vanish into the catch-all, but do not take a working
  # session down over a signal it has no stake in.
  #
  # Which process exited goes in the message, not only in the metadata: the
  # library ships no `config/`, so a host that has not configured Logger's
  # `:metadata` prints the default set and nothing here. The message has to
  # stand on its own — "something exited, reason unknown to you" is not a
  # diagnostic. The metadata stays for hosts that do collect it.
  def handle_info({:EXIT, pid, reason}, state) do
    Logger.warning(
      "Anthropix session #{inspect(self())} saw an unexpected linked process exit: " <>
        "#{inspect(pid)} exited with #{inspect(reason)}",
      session: self(),
      exited: pid
    )

    {:noreply, state}
  end

  # Anything else is not this session's business, or is bookkeeping for a task
  # whose result has already been processed.
  def handle_info(_message, state), do: {:noreply, state}

  # `{:cancelled, _}` is the verdict of a dispatcher that has drained: every
  # tool that was running when it was cancelled has now finished or reached
  # its own timeout. The results it collected on the way are in the state it
  # hands back and go no further — the request they were for is over, and this
  # branch ends it rather than reporting them.
  #
  # The dispatcher it returns replaces the one held in the state before the
  # terminal runs, and that is load-bearing rather than tidy. The copy held
  # here still lists the worker whose outcome has just been folded in, and
  # `__release__/1` would hand it to `Dispatcher.shutdown/1`, which waits for
  # a `:DOWN` that the fold has already taken back out of the mailbox — a wait
  # nothing can end. Measured: keeping the stale copy leaves both
  # cancel-while-draining tests waiting for a `:cancelled` that never comes.
  defp route(state, message) do
    case Dispatcher.handle(state.dispatcher, message) do
      {:continue, dispatcher} -> {:noreply, %{state | dispatcher: dispatcher}}
      {:complete, results} -> tools_done(state, results)
      {:cancelled, dispatcher} -> terminate_request(%{state | dispatcher: dispatcher}, :cancelled)
    end
  end

  @doc false
  # Exposed for the idempotence test: OTP does not call terminate/2 twice, so
  # the property has to be checked against the function directly.
  #
  # This is reached from two places: `terminate/2` on session shutdown — owner
  # exits and supervisor shutdowns included, since `init/1` traps exits — and
  # `terminate_request/2` on every request that reaches a terminal event.
  #
  # Either way, neither resource goes on its own. The request Task is linked
  # but does not trap, so it ignores the session's `:normal` exit and outlives
  # it unless killed here; the tool workers are `spawn_monitor`'d, never
  # linked at all, so nothing kills them implicitly, ever. `Task.shutdown/2`
  # is safe to call from here because the session is the task's owner — it
  # started the request — and safe to call on a task that has already
  # finished, which it does not raise on.
  @spec __release__(t()) :: t()
  def __release__(%__MODULE__{} = state) do
    if state.stream_task, do: Task.shutdown(state.stream_task, :brutal_kill)
    if state.dispatcher, do: Dispatcher.shutdown(state.dispatcher)
    %{state | stream_task: nil, dispatcher: nil}
  end

  # `terminate/2` is reached by `GenServer.stop/1`, which drives termination
  # through a `sys` message rather than an exit signal, and — because `init/1`
  # traps exits — by an owner exit of any reason and by a supervisor's
  # `:shutdown` as well.
  #
  # `:kill` is the one that still does not reach here, and cannot be made to:
  # it is untrappable by design. A session killed outright leaves its
  # `spawn_monitor`'d tool workers running, because nothing else kills them
  # implicitly — the linked stream Task does die with it. Nothing inside this
  # module can close that last gap.
  @impl true
  def terminate(_reason, state) do
    __release__(state)
    :ok
  end

  defp advance(state) do
    case Machine.next_request(state.machine) do
      {:ok, request, machine} ->
        state = %{state | machine: machine}
        emit(state, {:round, machine.iterations})
        start_request(state, request)

      {:error, _error} = failure ->
        {_, state} = terminate_request(state, failure)
        state
    end
  end

  defp start_request(state, request) do
    request = Keyword.put(request, :stream, self())

    case Anthropix.chat(state.client, request) do
      {:ok, %Task{} = task} ->
        %{state | stream_task: task}

      {:error, reason} ->
        {_, state} = terminate_request(state, Machine.request_failed(state.machine, reason))
        state
    end
  end

  defp classify(state, response) do
    case Machine.response(state.machine, response) do
      {:call_tools, tool_uses, machine} ->
        state = %{state | machine: machine}
        Enum.each(tool_uses, &emit(state, {:tool_call, &1["id"], &1["name"], &1["input"]}))
        start_tools(state, tool_uses)

      {:done, result} ->
        terminate_request(state, {:done, result})

      {:error, _error} = failure ->
        terminate_request(state, failure)
    end
  end

  # `max_concurrency` defaults to the batch size, matching `Executor.run/3`.
  # The batch is never empty on this path — `Machine.response/2` only returns
  # `:call_tools` with a non-empty list — but the `max/2` floor costs nothing
  # and keeps this from ever handing `Dispatcher.start/3` a non-positive
  # window, which it raises on.
  defp start_tools(state, tool_uses) do
    window = state.machine.max_concurrency || max(length(tool_uses), 1)

    case Dispatcher.start(tool_uses, state.tools, window) do
      {:continue, dispatcher} -> {:noreply, %{state | dispatcher: dispatcher}}
      {:complete, results} -> tools_done(state, results)
    end
  end

  defp tools_done(state, results) do
    Enum.each(
      results,
      &emit(
        state,
        {:tool_result, &1["tool_use_id"], tool_name(state, &1),
         if(&1["is_error"], do: :error, else: :ok)}
      )
    )

    state = %{state | dispatcher: nil, machine: Machine.tools_done(state.machine, results)}
    {:noreply, advance(state)}
  end

  # `Dispatcher` results carry `tool_use_id` and `is_error` but not the tool
  # name, so it is recovered from the machine's pending round rather than
  # invented from a second source. This must run before `Machine.tools_done/2`
  # clears `pending` — `tools_done/2` above is what keeps that order.
  defp tool_name(%{machine: %{pending: pending}}, %{"tool_use_id" => id}) do
    pending
    |> Map.get("content", [])
    |> Enum.find_value(fn
      %{"type" => "tool_use", "id" => ^id, "name" => name} -> name
      _block -> nil
    end)
  end

  # Cancellation splits on whether a tool round is in flight, and that split is
  # the whole of it.
  #
  # With no dispatcher, the request is over the moment it is asked for: the
  # request Task is the only thing it has running, and `terminate_request/2`
  # releases that — `Task.shutdown/2`, brutally — before emitting.
  #
  # With one, the tools already running are left alone to finish or to reach
  # their own timeout, so this is `Dispatcher.cancel/1` and not
  # `shutdown/1`; the queue behind them is dropped, and their results are
  # collected and never reported. `route/2` ends the request when the drain
  # is done. Nothing is done about the request Task on this branch because
  # there is none: `stream_task` is always nil while a dispatcher is live,
  # the result clause having nilled it before the round could start.
  defp cancel_request(%{dispatcher: nil} = state), do: terminate_request(state, :cancelled)

  defp cancel_request(state) do
    case Dispatcher.cancel(state.dispatcher) do
      {:continue, dispatcher} ->
        {:noreply, %{state | dispatcher: dispatcher}}

      # Contract coverage, not a path this session can take. Cancelling
      # answers `{:cancelled, _}` only for a batch with nothing active, and a
      # dispatcher stored here always has something active: `start/3` and
      # `handle/2` both run `fill/1` before `settle/1`, so an empty active set
      # in `:running` mode means an empty queue too and settles as
      # `{:complete, _}` — never as the `{:continue, _}` that is the only
      # verdict this session stores. The clause stays because
      # `Dispatcher.cancel/1` promises two verdicts and that a driver need
      # never read `active` to tell which it got; dropping it would turn a
      # later change in that invariant into a `FunctionClauseError` here.
      {:cancelled, dispatcher} ->
        terminate_request(%{state | dispatcher: dispatcher}, :cancelled)
    end
  end

  # One place decides that a request is over, so "exactly one terminal event"
  # is a property of the code rather than a rule every branch has to remember.
  #
  # It is also the one place that decides what the next request builds on:
  # the machine left behind here is rebuilt from the committed history, not
  # the finished one. On `{:done, result}` that history is `result.messages`
  # — the committed rounds plus the model's final answer. On `{:error, error}`
  # and on `:cancelled` alike it is `Machine.history(state.machine)`, which by
  # construction holds completed rounds only: a round in flight is never
  # folded into `state.messages`, so history always ends on a user turn, never
  # on an assistant turn left waiting for a response that never came. The two
  # share that history for the same reason — an interrupted round is an
  # interrupted round, however it was interrupted.
  #
  # And it is the one place a request's resources are released: `__release__/1`
  # runs first, which is why the struct update below no longer clears
  # `stream_task` and `dispatcher` itself — they are already nil by the time
  # it runs.
  defp terminate_request(state, outcome) do
    state = __release__(state)

    {payload, history} =
      case outcome do
        {:done, %Result{} = result} -> {{:done, result}, result.messages}
        {:error, %Error{} = error} -> {{:error, error}, Machine.history(state.machine)}
        :cancelled -> {:cancelled, Machine.history(state.machine)}
      end

    emit(state, payload)

    {:noreply,
     %{
       state
       | ref: nil,
         machine: Machine.init(history, state.machine.params, state.machine_opts)
     }}
  end

  defp emit(%{subscriber: subscriber, ref: ref}, payload) do
    Kernel.send(subscriber, {:anthropix, self(), ref, payload})
    :ok
  end

  defp user_turn(content) when is_binary(content), do: %{role: "user", content: content}
  defp user_turn(content) when is_list(content), do: %{role: "user", content: content}
end
