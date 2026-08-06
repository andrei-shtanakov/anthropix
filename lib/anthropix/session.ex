defmodule Anthropix.Session do
  @moduledoc """
  A live agentic conversation, streamed to a subscriber as it happens.

  Where `Anthropix.Agent.chat/3` blocks until the whole conversation finishes,
  a session runs it in its own process and reports progress as messages: text
  as the model writes it, and a line per tool call and result.

  The session is linked to the process that starts it and holds one request at
  a time. `send/3` returns immediately with a reference that identifies that
  request in every event it produces. `start_link/2` lists the options a
  session takes.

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

  For as long as the session lives, a request ends in exactly one of three
  ways — `{:done, result}`, `{:error, error}`, or `:cancelled` for one that
  `cancel/2` ended early. A subscriber has to handle all three: a loop that
  waits only for `{:done, _}` hangs on the other two.

  "For as long as the session lives" is a real qualification, not a formality.
  A request in flight when the *session* stops — `GenServer.stop/1`, an owner
  exit, a supervisor `:shutdown`, a `:kill` — ends in **none** of the three:
  the session releases the request's resources on its way out and emits
  nothing, so that ref is never answered. A subscriber that is also the owner
  never notices, because it is dying too. One that is not the owner must
  `Process.monitor/1` the session and treat its `:DOWN` as a fourth way for a
  request to end — see the example below.

  For every accepted ref, no event follows its terminal one — that much holds
  unconditionally, by construction: one place clears the ref and emits the
  terminal event together. A request that crashes still gets one: the session
  traps exits, so a request Task that dies rather than returning `{:error, _}`
  — a malformed SSE frame reaching `Jason.decode!/1` inside
  `Anthropix.chat/2`'s stream handler, for one reachable example — becomes a
  terminal `{:error, _}` for that ref, and neither the session nor its owner
  goes down with it.

  `{:done, result}` carries an `Anthropix.Agent.Result` and `{:error, error}`
  an `Anthropix.Agent.Error`. Both are per request, not per session: every
  `send/3` starts on a fresh state machine, so `result.usage` sums the token
  counts of that one request's rounds and nothing earlier. It does **not**
  accumulate across `send/3` — total the session's spend yourself if you want
  one. `:max_iterations` counts the same way: it is a cap per request, and
  each request starts the count at zero.

  `{:tool_result, _, _, :ok | :error}` carries no payload — enough to render
  "✓ get_weather" without putting tool output in a UI or a log by default.
  **This is noise reduction, not a security boundary:** `{:done, result}`
  carries the whole conversation, tool results included.

  ## Ending a request early

  Two things end a request before the model is finished with it: `cancel/2`,
  and a `:timeout` given to `send/3`. They work the same way, and that way is
  *stop starting new work* — **neither is a bound on how long the request
  takes to end.**

  The API request stops at once, and nothing further is started: no queued
  tool, no next round, no further intermediate event. Tools already running
  are left alone to finish or to reach their own timeout, and their results
  are collected and discarded. Only when that drain ends does the terminal
  event arrive. So it can land later than the deadline — by as much as the
  longest tool already in flight has left — and `send/3` answers
  `{:error, :busy}` until it does. Code that treats `:timeout` as a hard
  deadline on the terminal event will be wrong in production; bound the tools
  themselves (`Anthropix.Tool`'s `:timeout`) if that is what you need.

  `cancel/2` ends the request `:cancelled`; a deadline ends it
  `{:error, %Anthropix.Agent.Error{reason: :timeout}}`. When both touch one
  request, whichever claimed the drain first names the terminal — the second,
  landing while that drain is still running, changes nothing and adds no
  second event. See `send/3` and `cancel/2` for the rest.

  ## Lifetime

  The session does not outlive its owner. When the owner exits — for any
  reason, `:normal` and `:kill` included — the session stops and takes its
  in-flight request and any running tool workers with it.

  That cleanup runs in `terminate/2`, and `terminate/2` is best effort.
  `GenServer.stop/1`, an owner exit of any reason, and a supervisor's
  `:shutdown` all reach it. A `:kill` sent to the *session itself* does not,
  and cannot be made to — `:kill` is untrappable by design. The request Task
  is linked and dies with the session either way, but the tool workers are
  monitored rather than linked, so nothing kills them implicitly and a session
  killed outright leaves them running. Nothing in this module closes that gap:
  an unconditional cleanup guarantee needs a supervising process, and this
  module does not provide one.

  So stop a session with `GenServer.stop/1`, or from a supervisor whose child
  spec shuts it down rather than brutally killing it — see `start_link/2` for
  the child spec a session needs.

  ## Example

      weather =
        Anthropix.Tool.new!(
          name: "get_weather",
          description: "Fetches current weather for a location.",
          input_schema: %{
            "type" => "object",
            "properties" => %{"location" => %{"type" => "string"}},
            "required" => ["location"]
          },
          function: &MyApp.Weather.fetch/1
        )

      {:ok, session} =
        Anthropix.Session.start_link(Anthropix.init(),
          subscriber: self(),
          tools: [weather],
          max_iterations: 10,
          model: "claude-sonnet-4-20250514",
          max_tokens: 1024
        )

      monitor = Process.monitor(session)
      {:ok, ref} = Anthropix.Session.send(session, "What is the weather in London?")

      outcome = await(session, ref, monitor)
      Process.demonitor(monitor, [:flush])
      outcome

  The loop pins the ref and answers every terminal, rather than only the one
  it hopes for. It also watches the session itself, because a request in
  flight when the session stops gets no terminal event at all. Here the
  subscriber is the owner, so that `:DOWN` costs a line and buys little — but
  it is the whole of what stands between a `:subscriber` that is *not* the
  owner and a loop that waits forever. In a module of your own:

      defp await(session, ref, monitor) do
        receive do
          {:anthropix, ^session, ^ref, {:text_delta, text}} ->
            IO.write(text)
            await(session, ref, monitor)

          {:anthropix, ^session, ^ref, {:tool_call, _id, name, _input}} ->
            IO.puts("calling " <> name)
            await(session, ref, monitor)

          {:anthropix, ^session, ^ref, {:done, result}} ->
            {:ok, Anthropix.Agent.Result.text(result)}

          {:anthropix, ^session, ^ref, {:error, error}} ->
            {:error, error}

          {:anthropix, ^session, ^ref, :cancelled} ->
            {:error, :cancelled}

          {:anthropix, ^session, ^ref, _event} ->
            await(session, ref, monitor)

          # The session stopped with this request still in flight. No terminal
          # event is coming for `ref`, so the loop has to end on this instead.
          {:DOWN, ^monitor, :process, ^session, reason} ->
            {:error, {:session_down, reason}}
        end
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
    :dispatcher,
    :deadline,
    :drain_outcome
  ]

  @typedoc "A running session"
  @opaque t() :: %__MODULE__{}

  @doc """
  Starts a session linked to the calling process.

  `opts` carries the session's own options, listed below, and — alongside them
  — the base API params: `:model`, `:system`, `:max_tokens` and the rest, the
  same keys `Anthropix.chat/2` takes.

  The API params are fixed for the life of the session. `send/3` varies only
  the message; a conversation that needs a different model or system prompt is
  a different session.

  ## Options

  #{@options_schema |> NimbleOptions.docs() |> String.replace("\n\n", "\n")}

  `:max_iterations` is the only required one. It is a cap per request rather
  than per session: each `send/3` starts the count at zero.

  These five keys are the whole of the session's own options, and everything
  else in `opts` is an API param. A misspelled option is therefore not caught
  here — it reaches `Anthropix.chat/2` on the first `send/3`, and that
  request's terminal event is

      {:error, %Anthropix.Agent.Error{reason: %NimbleOptions.ValidationError{}}}

  An option that *is* recognised but invalid — a missing `:max_iterations`, a
  `:subscriber` that is not a pid — is caught, but in `init/1` rather than in
  the caller, so `start_link/2` returns
  `{:error, {%NimbleOptions.ValidationError{}, _stacktrace}}` instead of
  raising. Only a caller that traps exits sees that: the session is linked, so
  the failed start also sends the caller an exit signal with the same reason,
  and a caller that does not trap exits dies with it. (`send/3` is the other
  way round — it validates `:timeout` in the calling process and raises
  there.)

  ## Supervision

  `use GenServer` generates a `child_spec/1` that calls `start_link/1`, which
  this module does not define, so a supervised session needs its own:

      %{id: :my_session, start: {Anthropix.Session, :start_link, [client, opts]}}

  Leave `:shutdown` at its default rather than setting `:brutal_kill`: a
  brutally killed session never reaches `terminate/2` and leaves its tool
  workers running. See the module docs on lifetime.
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

  `opts` carries `:timeout` — `:infinity` or a positive number of milliseconds,
  defaulting to `:infinity`. Unrecognised keys are accepted and ignored.

  A deadline means *stop starting new work*; it is deliberately not a bound on
  how long the request takes to end. When it passes, the API request stops at
  once, no queued tool and no further round is started, and the request's
  terminal event is `{:error, %Anthropix.Agent.Error{reason: :timeout}}`. Tools
  already running are left alone to finish or to reach their own timeout,
  exactly as `cancel/2` leaves them, and their results are discarded. So the
  terminal event can arrive later than the deadline — by as much as the longest
  tool already in flight has left — and the session stays busy until it does.

  Unless `cancel/2` got there first. The two end a request the same way, and
  whichever of them lands first names the terminal; the other, landing while
  that drain is still running, changes nothing and adds no second event.

  Raises `ArgumentError` for a `:timeout` that is neither `:infinity` nor a
  positive integer. The check runs in the calling process, so a bad option
  fails the caller and leaves the session untouched.
  """
  @spec send(GenServer.server(), String.t() | [map()], keyword()) ::
          {:ok, reference()} | {:error, :busy}
  def send(session, message, opts \\ []) do
    GenServer.call(session, {:send, message, timeout!(opts)})
  end

  defp timeout!(opts) do
    case Keyword.get(opts, :timeout, :infinity) do
      :infinity ->
        :infinity

      timeout when is_integer(timeout) and timeout > 0 ->
        timeout

      other ->
        raise ArgumentError,
              ":timeout must be :infinity or a positive integer, got: #{inspect(other)}"
    end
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

  Unless the request's own deadline got there first — see `send/3`'s
  `:timeout`. The two end a request the same way, and whichever of them lands
  first names the terminal; a cancel landing while a deadline's drain is
  already running still returns `:ok`, and still changes nothing.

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
       dispatcher: nil,
       deadline: nil,
       drain_outcome: nil
     }}
  end

  @impl true
  def handle_call({:send, _message, _timeout}, _from, %{ref: ref} = state) when not is_nil(ref) do
    {:reply, {:error, :busy}, state}
  end

  def handle_call({:send, message, timeout}, _from, state) do
    ref = make_ref()
    history = (state.machine && Machine.history(state.machine)) || []
    history = history ++ [user_turn(message)]

    params =
      state.params
      |> Keyword.put(:tools, Enum.map(state.tools, &Tool.to_api/1))

    state = %{
      state
      | ref: ref,
        machine: Machine.init(history, params, state.machine_opts),
        deadline: arm_deadline(ref, timeout)
    }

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
  #   * the `ref` constraint is load-bearing. `{:deadline, _}` is a two-tuple
  #     that arrives while a dispatcher is live and has an effect, so a clause
  #     that did not pin this dispatcher's ref would take it first and hand it
  #     to `Dispatcher.handle/2`, which answers `{:continue, state}` — and the
  #     deadline would vanish silently. Pinned by "a deadline that passes mid
  #     tool round drains rather than terminating at once" in session_test.exs.
  #   * the `:DOWN` monitor check is defensive only. `Dispatcher.handle/2`
  #     carries the same `is_map_key(monitors, _)` guard, so removing this one
  #     changes which of two no-ops runs and nothing else. The deadline gates
  #     the `ref` constraint above and nothing else — no test gates this guard.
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

  # The deadline of the request running right now. It reaches this clause only
  # because the dispatcher's clause above pins that dispatcher's own ref:
  # `{:deadline, _}` is a two-tuple, so a wider clause up there takes it first
  # and hands it to a dispatcher that swallows it.
  #
  # Matched on `deadline` rather than on `ref`, because `deadline` is the whole
  # of what says one is live. A timer that has already fired cannot be unfired,
  # so `terminate_request/2` cannot rely on cancelling one; what it does is
  # clear this field, and a message that was already in the mailbox by then
  # finds nothing to match and falls to the catch-all below. Adding a second
  # guard on `ref` would change nothing while the field is cleared and would
  # hide it if that clearing were ever dropped.
  #
  # Cleared here for the same reason: this timer has fired and there is nothing
  # left to cancel, and the request can stay live for a whole drain afterwards.
  def handle_info({:deadline, ref}, %{deadline: {ref, _timer}} = state) do
    expire_request(%{state | deadline: nil})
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
  # and it is pure bookkeeping.
  #
  # Load-bearing all the same, and not for the state it keeps: what sits below
  # is the `Logger.warning` clause, not the catch-all, and it matches any
  # reason. Every successful request ends with a `{:EXIT, _, :normal}` from its
  # own Task, so deleting this clause would have every request in every
  # application using this library log "saw an unexpected linked process exit".
  # This clause is what keeps that diagnostic meaning what it says.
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
  # What it was over *for* is not something the verdict says, and two things
  # start a drain and then go on driving it — `cancel/2`, which ends the
  # request `:cancelled`, and the deadline, which ends it with a `:timeout`
  # error. So the outcome is decided where the drain starts and carried in
  # `drain_outcome` until it finishes, which is why this branch cannot assume
  # one. (`Dispatcher.shutdown/1` drains too, but nothing is driven after it:
  # the session is on its way out.)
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
      {:continue, dispatcher} ->
        {:noreply, %{state | dispatcher: dispatcher}}

      {:complete, results} ->
        tools_done(state, results)

      {:cancelled, dispatcher} ->
        terminate_request(%{state | dispatcher: dispatcher}, state.drain_outcome)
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
        {:noreply, draining(state, dispatcher, :cancelled)}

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
      #
      # It goes through `first_outcome/2` for the same reason it exists at all.
      # If that invariant ever does change, this is reachable inside a drain a
      # deadline started, and naming the terminal outright here would be the
      # one line that renamed it.
      {:cancelled, dispatcher} ->
        terminate_request(%{state | dispatcher: dispatcher}, first_outcome(state, :cancelled))
    end
  end

  # The deadline stops the request starting anything further. It does not stop
  # what is already running, which is the whole difference between it and a
  # bound on how long the request takes to end.
  #
  # With no tool round in flight there is nothing to drain — the request Task is
  # all the request has running, and `terminate_request/2` shuts that down — so
  # the request ends here. With one, the tools already running are left to
  # finish or to reach their own timeout, and `route/2` ends the request when
  # the drain is done, which can be later than the deadline by as much as the
  # longest of them has left.
  #
  # `Dispatcher.drain/1` rather than `cancel/1`, and the difference is the
  # queue: drain keeps it. The tools the deadline cut off before they started
  # are a record of what it cost, and this is the caller that would decide to
  # surface it. It decides not to: `Agent.Error` has no field for skipped tool
  # uses, and adding one would change the shape the synchronous path returns
  # too. So the queue is left unread — kept rather than dropped, so that a
  # later decision to report it has something to read.
  defp expire_request(%{dispatcher: nil} = state) do
    terminate_request(state, Machine.request_failed(state.machine, :timeout))
  end

  defp expire_request(state) do
    outcome = Machine.request_failed(state.machine, :timeout)

    case Dispatcher.drain(state.dispatcher) do
      {:continue, dispatcher} ->
        {:noreply, draining(state, dispatcher, outcome)}

      # Contract coverage, not a path this session can take, and through
      # `first_outcome/2` for the same reasons as its twin in
      # `cancel_request/1`: a dispatcher stored here always has something
      # active, and if that ever stops being so this must not be the line that
      # renames a terminal a cancel had already settled.
      {:cancelled, dispatcher} ->
        terminate_request(%{state | dispatcher: dispatcher}, first_outcome(state, outcome))
    end
  end

  # The outcome of a drain is decided where the drain starts, because the
  # dispatcher's verdict only ever says that one is over. A drain already under
  # way keeps the outcome it began with. What a `cancel/2` landing inside a
  # deadline's drain still does is drop the queue the deadline kept, which
  # nothing reads; the tools already running are not cancellation's to
  # interrupt either, so it changes nothing else, and renames nothing.
  defp draining(state, dispatcher, outcome) do
    %{state | dispatcher: dispatcher, drain_outcome: first_outcome(state, outcome)}
  end

  # The first claim on a drain names the terminal, and every place that could
  # name one goes through here rather than deciding for itself. `nil` is what
  # says no drain is under way — `terminate_request/2` restores it, so the
  # decision belongs to one request and cannot be inherited by the next.
  defp first_outcome(state, outcome), do: state.drain_outcome || outcome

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
  # it runs. The deadline is disarmed alongside them, by the same argument: a
  # request that is over has no deadline, whichever of the terminals ended it.
  defp terminate_request(state, outcome) do
    state = state |> cancel_deadline() |> __release__()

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
         drain_outcome: nil,
         machine: Machine.init(history, state.machine.params, state.machine_opts)
     }}
  end

  # Armed inside the call that accepts the request, before `advance/1` runs, so
  # a request that fails in that same call — `Machine.next_request/1` refusing
  # it, or `Anthropix.chat/2` failing to start — disarms it on the way out like
  # any other terminal.
  #
  # The request's own ref is the token, so a deadline can only ever answer for
  # the request that armed it. The timer ref rides along because it is the only
  # thing that can cancel the timer, and the pair together is what says a
  # deadline is live.
  defp arm_deadline(_ref, :infinity), do: nil

  defp arm_deadline(ref, timeout) do
    {ref, Process.send_after(self(), {:deadline, ref}, timeout)}
  end

  # Cancelling the timer is only half of it, and the smaller half: a timer that
  # has already fired cannot be unfired, and its message may be in the mailbox
  # already. Clearing the field is what settles that race, since the deadline
  # clause in `handle_info/2` matches on it — so the two happen together, and a
  # late `{:deadline, _}` falls through to the catch-all with nothing to do.
  defp cancel_deadline(%{deadline: nil} = state), do: state

  defp cancel_deadline(%{deadline: {_ref, timer}} = state) do
    Process.cancel_timer(timer)
    %{state | deadline: nil}
  end

  defp emit(%{subscriber: subscriber, ref: ref}, payload) do
    Kernel.send(subscriber, {:anthropix, self(), ref, payload})
    :ok
  end

  defp user_turn(content) when is_binary(content), do: %{role: "user", content: content}
  defp user_turn(content) when is_list(content), do: %{role: "user", content: content}
end
