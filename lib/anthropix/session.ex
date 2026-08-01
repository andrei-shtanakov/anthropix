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

  For every accepted ref, no event follows its `{:done, _}` or `{:error, _}` —
  that much holds unconditionally, by construction: one place clears the ref
  and emits the terminal event together. Delivery of that terminal event is
  **not** unconditional today: the request Task is linked, and if it crashes
  outright rather than returning `{:error, _}` — a malformed SSE frame
  reaching `Jason.decode!/1` inside `Anthropix.chat/2`'s stream handler, for
  one reachable example — the session goes down with it before anything
  reaches the subscriber, and takes its own linked owner down too. Surviving
  that without exiting is reserved for phase B2.

  `{:tool_result, _, _, :ok | :error}` carries no payload — enough to render
  "✓ get_weather" without putting tool output in a UI or a log by default.
  **This is noise reduction, not a security boundary:** `{:done, result}`
  carries the whole conversation, tool results included.

  > #### `:tools` is not wired up yet {: .warning}
  >
  > TODO(task-4): delete this note once tool rounds are implemented — it
  > describes a gap, not a feature.
  >
  > `:tools` is a validated `start_link/2` option and `{:tool_call, ...}` /
  > `{:tool_result, ...}` are real message shapes above, but no code path
  > emits them yet. Starting a session with `:tools` today runs fine right up
  > until the model actually asks for one — then the session hits an
  > unhandled branch and exits, taking its linked owner down with it.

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

  alias Anthropix.Agent.{Error, Machine, Result}
  alias Anthropix.Session.StreamEvents
  alias Anthropix.Tool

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
  See the moduledoc warning above: `:tools` is accepted and validated, but not
  yet wired to a tool round.

  The API params are fixed for the life of the session. `send/3` varies only
  the message; a conversation that needs a different model or system prompt is
  a different session.
  """
  @spec start_link(Anthropix.client(), keyword()) :: GenServer.on_start()
  def start_link(client, opts) do
    GenServer.start_link(__MODULE__, {client, opts})
  end

  @doc """
  Sends a message and returns immediately.

  The returned reference identifies this request in every event it produces.
  Returns `{:error, :busy}` if a request is already running — the session holds
  one at a time and does not queue.

  `message` is either a string, which becomes a user turn, or a list of content
  blocks for a turn that carries more than text.

  Continuity across requests is not yet implemented: a finished request's
  history is its own *input*, not its outcome, so the next `send/3` on the
  same session builds on what was asked, not on what the model answered.
  """
  @spec send(GenServer.server(), String.t() | [map()], keyword()) ::
          {:ok, reference()} | {:error, :busy}
  def send(session, message, opts \\ []) do
    GenServer.call(session, {:send, message, opts})
  end

  @impl true
  def init({client, opts}) do
    {session_opts, params} = Keyword.split(opts, @option_keys)
    options = NimbleOptions.validate!(session_opts, @options_schema)
    owner = self()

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

  # Anything else is not this session's business, or is bookkeeping for a task
  # whose result has already been processed.
  def handle_info(_message, state), do: {:noreply, state}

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
      {:done, result} -> terminate_request(state, {:done, result})
      {:error, _error} = failure -> terminate_request(state, failure)
    end
  end

  # One place decides that a request is over, so "exactly one terminal event"
  # is a property of the code rather than a rule every branch has to remember.
  defp terminate_request(state, outcome) do
    payload =
      case outcome do
        {:done, %Result{} = result} -> {:done, result}
        {:error, %Error{} = error} -> {:error, error}
      end

    emit(state, payload)
    {:noreply, %{state | ref: nil, stream_task: nil, dispatcher: nil}}
  end

  defp emit(%{subscriber: subscriber, ref: ref}, payload) do
    Kernel.send(subscriber, {:anthropix, self(), ref, payload})
    :ok
  end

  defp user_turn(content) when is_binary(content), do: %{role: "user", content: content}
  defp user_turn(content) when is_list(content), do: %{role: "user", content: content}
end
