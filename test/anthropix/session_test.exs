defmodule Anthropix.SessionTest do
  use ExUnit.Case, async: true

  alias Anthropix.{Mock, Session}
  alias Anthropix.Agent.Result

  @defaults [
    subscriber: nil,
    max_iterations: 5,
    model: "claude-3-haiku-20240307",
    max_tokens: 1024
  ]

  # `Session.start_link/2` takes two arguments, so the default child_spec that
  # `use GenServer` generates — which calls `start_link/1` — does not fit. Give
  # start_supervised! an explicit spec rather than adding an arity to the public
  # API just to satisfy a test helper.
  defp start_session(client, opts) do
    opts = @defaults |> Keyword.merge(subscriber: self()) |> Keyword.merge(opts)
    start_supervised!(%{id: Session, start: {Session, :start_link, [client, opts]}})
  end

  defp session(fixture, opts \\ []) do
    Mock.client(&Mock.stream(&1, fixture)) |> start_session(opts)
  end

  describe "send/3" do
    test "a request is accepted with a ref that identifies its events" do
      pid = session(:messages)

      assert {:ok, ref} = Session.send(pid, "Write a haiku about the sky.")
      assert is_reference(ref)

      assert_receive {:anthropix, ^pid, ^ref, :started}, 500
      assert_receive {:anthropix, ^pid, ^ref, {:round, 1}}, 500
      assert_receive {:anthropix, ^pid, ^ref, {:done, %Result{}}}, 1_000
    end

    test "text deltas reach the subscriber before the terminal event" do
      pid = session(:messages)
      {:ok, ref} = Session.send(pid, "Write a haiku about the sky.")

      assert_receive {:anthropix, ^pid, ^ref, {:text_delta, _text}}, 500
      assert_receive {:anthropix, ^pid, ^ref, {:done, %Result{} = result}}, 1_000

      # The terminal result carries the fully assembled response, built by
      # stream_merge/2 inside the request Task — not by re-accumulating deltas.
      assert Result.text(result) =~ ~r/\S/
    end

    test "thinking deltas are withheld unless the session asked for them" do
      # `:messages` has no thinking_delta events at all, so a refute against it
      # cannot fail for any implementation — it would pass even if emit_thinking
      # were ignored entirely. `:messages_thinking` actually has some to withhold.
      pid = session(:messages_thinking, emit_thinking: false)
      {:ok, ref} = Session.send(pid, "Think about it.")

      assert_receive {:anthropix, ^pid, ^ref, {:done, %Result{}}}, 1_000
      refute_received {:anthropix, ^pid, ^ref, {:thinking_delta, _}}
    end

    test "thinking deltas reach the subscriber when the session asked for them" do
      pid = session(:messages_thinking, emit_thinking: true)
      {:ok, ref} = Session.send(pid, "Think about it.")

      assert_receive {:anthropix, ^pid, ^ref, {:thinking_delta, _text}}, 500
      assert_receive {:anthropix, ^pid, ^ref, {:done, %Result{}}}, 1_000
    end

    test "a second request while one is active is refused" do
      # A plug that reports it started, then blocks until the test releases it,
      # so the first request is structurally still in flight — not merely likely
      # to be — when the second `send/3` is issued. `Session.send/3` starts the
      # request Task before it replies (`advance/1` runs inside `handle_call/3`),
      # so without this gate the session's mailbox races the Task's own result
      # against the second call: whichever lands first decides the outcome, and
      # a wall-clock margin of a few hundred microseconds is not something a test
      # may depend on.
      test_pid = self()

      gate = fn conn ->
        send(test_pid, {:request_started, self()})

        receive do
          :release -> Mock.stream(conn, :messages)
        after
          2_000 -> raise "never released"
        end
      end

      pid = Mock.client(gate) |> start_session([])

      assert {:ok, ref} = Session.send(pid, "First.")
      assert_receive {:request_started, task_pid}, 500

      assert {:error, :busy} = Session.send(pid, "Second.")

      send(task_pid, :release)
      assert_receive {:anthropix, ^pid, ^ref, {:done, %Result{}}}, 1_000
    end

    test "an unrecognised opts key is accepted and ignored" do
      # `:timeout` is the only key `send/3` reads. A key it has never heard of
      # is silently accepted and changes nothing, and this fails loudly the day
      # that stops being true.
      pid = session(:messages)

      assert {:ok, ref} =
               Session.send(pid, "Write a haiku about the sky.", nonsense: :whatever)

      assert_receive {:anthropix, ^pid, ^ref, {:done, %Result{}}}, 1_000
    end

    test "a failed request is terminal for the ref and the session survives" do
      client = Mock.client(&Mock.respond(&1, 500))

      pid = start_session(client, [])

      {:ok, ref} = Session.send(pid, "This will fail.")

      assert_receive {:anthropix, ^pid, ^ref, {:error, %Anthropix.Agent.Error{}}}, 1_000
      assert Process.alive?(pid)

      # The session is free again: a terminal event releases the request slot.
      assert {:ok, _new_ref} = Session.send(pid, "Try again.")
    end

    test "a second request carries the first request's committed history, including its outcome" do
      # Supersedes "a second request carries the first request's input, not
      # its outcome": `terminate_request/2` now rebuilds the machine from the
      # committed history at the terminal point — `result.messages` on
      # `{:done, _}` — so the model's final answer to the first request is
      # part of what the second request sends, and the two user turns no
      # longer end up back to back with no assistant turn between them.
      test_pid = self()

      plug = fn conn ->
        opts = Plug.Parsers.init(parsers: [:json], json_decoder: Jason)
        conn = Plug.Parsers.call(conn, opts)
        send(test_pid, {:request, conn.body_params})
        Mock.stream(conn, :messages)
      end

      pid = Mock.client(plug) |> start_session([])

      {:ok, ref1} = Session.send(pid, "First question.")
      assert_receive {:request, first_request}, 500
      assert_receive {:anthropix, ^pid, ^ref1, {:done, %Result{}}}, 1_000

      {:ok, ref2} = Session.send(pid, "Second question.")
      assert_receive {:request, second_request}, 500
      assert_receive {:anthropix, ^pid, ^ref2, {:done, %Result{}}}, 1_000

      assert first_request["messages"] == [
               %{"role" => "user", "content" => "First question."}
             ]

      # The API params are fixed for the life of the session (`start_link/2`'s
      # `@doc`), so the second request carries the same model regardless of
      # what the rebuilt machine does with them. Only `messages` differs.
      assert second_request["model"] == first_request["model"]

      assert [first_turn, assistant_turn, second_turn] = second_request["messages"]
      assert first_turn == %{"role" => "user", "content" => "First question."}
      assert assistant_turn["role"] == "assistant"
      assert second_turn == %{"role" => "user", "content" => "Second question."}
    end
  end

  describe "sequential requests" do
    test "a failed request commits its completed rounds and nothing more" do
      # The history a session keeps after a failure must still be valid to
      # continue from: it ends on a user turn, never on an assistant turn
      # left waiting for a response that never came. Constructed so the
      # failure lands after one completed tool round, so there is something
      # non-trivial to commit — an empty history ending on "nothing" would
      # pass this test for the wrong reason.
      test_pid = self()

      plug = fn conn ->
        opts = Plug.Parsers.init(parsers: [:json], json_decoder: Jason)
        conn = Plug.Parsers.call(conn, opts)
        turns = length(conn.body_params["messages"])
        send(test_pid, {:request, turns, conn.body_params["messages"]})

        case turns do
          # Round 1: the model calls the tool.
          1 -> Mock.stream(conn, :messages_tools)
          # Round 2, built on the completed tool round: fails outright.
          3 -> Mock.respond(conn, 500)
          # The request after the failure carries two consecutive user-role
          # turns (the tool-result turn and the new question). Let it
          # complete, so the session is proved to survive that shape rather
          # than merely to have sent it.
          4 -> Mock.stream(conn, :messages)
        end
      end

      pid = Mock.client(plug) |> start_session(tools: [weather_tool(test_pid)])

      {:ok, ref1} = Session.send(pid, "What is the weather in London?")
      assert_receive {:request, 1, _}, 500
      assert_receive {:tool_ran, _}, 1_000
      assert_receive {:request, 3, round_2_messages}, 500

      assert_receive {:anthropix, ^pid, ^ref1, {:error, %Anthropix.Agent.Error{} = error}}, 1_000

      # The completed tool round — the assistant's tool_use turn and its
      # tool_result turn — is committed. The failed round 2 contributes
      # nothing: there is no trailing assistant turn awaiting an answer.
      error_roles = Enum.map(error.messages, &(&1[:role] || &1["role"]))
      assert error_roles == ["user", "assistant", "user"]
      assert List.last(error_roles) == "user"

      # The session survives a failed request and accepts a new one.
      assert {:ok, ref2} = Session.send(pid, "And again.")
      assert_receive {:request, 4, third_request_messages}, 500

      # The next request carries the committed round plus the new question —
      # the same three completed-round messages round 2 was built on, with
      # nothing from the failed round 2 mixed in, plus the new user turn.
      assert Enum.take(third_request_messages, 3) == round_2_messages
      assert List.last(third_request_messages) == %{"role" => "user", "content" => "And again."}

      # And the session carries it through to completion — the session
      # surviving is a tested property of this shape, not an accident of the
      # test ending before anything looks at it again.
      assert_receive {:anthropix, ^pid, ^ref2, {:done, %Result{}}}, 1_000
      assert Process.alive?(pid)
    end

    test "a request that fails before completing any round still commits the question" do
      # The shape the test above does not reach: a failure with no completed
      # tool round behind it at all. The `@doc` for `send/3` says the failed
      # question stays in history, so the next request carries two
      # consecutive `user` turns with no assistant turn between them.
      test_pid = self()

      plug = fn conn ->
        opts = Plug.Parsers.init(parsers: [:json], json_decoder: Jason)
        conn = Plug.Parsers.call(conn, opts)
        turns = length(conn.body_params["messages"])
        send(test_pid, {:request, turns, conn.body_params["messages"]})

        case turns do
          1 -> Mock.respond(conn, 500)
          2 -> Mock.stream(conn, :messages)
        end
      end

      pid = Mock.client(plug) |> start_session([])

      {:ok, ref1} = Session.send(pid, "This will fail.")
      assert_receive {:request, 1, _}, 500
      assert_receive {:anthropix, ^pid, ^ref1, {:error, %Anthropix.Agent.Error{}}}, 1_000

      {:ok, ref2} = Session.send(pid, "Try again.")
      assert_receive {:request, 2, second_request_messages}, 500

      assert second_request_messages == [
               %{"role" => "user", "content" => "This will fail."},
               %{"role" => "user", "content" => "Try again."}
             ]

      assert_receive {:anthropix, ^pid, ^ref2, {:done, %Result{}}}, 1_000
    end
  end

  describe "tool rounds" do
    defp weather_tool(test_pid) do
      Anthropix.Tool.new!(
        name: "get_weather",
        description: "Get the weather",
        input_schema: %{"type" => "object"},
        function: fn input ->
          Kernel.send(test_pid, {:tool_ran, input})
          {:ok, "17 degrees and raining"}
        end
      )
    end

    test "a tool call is announced, run, reported, and answered in a second round" do
      test_pid = self()
      client = Mock.client(&Mock.stream(&1, {:agent, :weather}))

      pid = start_session(client, tools: [weather_tool(test_pid)])

      {:ok, ref} = Session.send(pid, "What is the weather in London?")

      assert_receive {:anthropix, ^pid, ^ref, {:round, 1}}, 500
      assert_receive {:anthropix, ^pid, ^ref, {:tool_call, id, "get_weather", input}}, 1_000
      assert is_binary(id)
      assert is_map(input)

      assert_receive {:tool_ran, ^input}, 1_000
      assert_receive {:anthropix, ^pid, ^ref, {:tool_result, ^id, "get_weather", :ok}}, 1_000

      # The tool's answer goes back to the model, which is what the second round is.
      assert_receive {:anthropix, ^pid, ^ref, {:round, 2}}, 1_000
      assert_receive {:anthropix, ^pid, ^ref, {:done, %Result{}}}, 1_000
    end

    test "a failing tool reports :error and the round still continues" do
      client = Mock.client(&Mock.stream(&1, {:agent, :weather}))

      failing =
        Anthropix.Tool.new!(
          name: "get_weather",
          description: "Get the weather",
          input_schema: %{"type" => "object"},
          function: fn _ -> {:error, "the service is down"} end
        )

      pid = start_session(client, tools: [failing])

      {:ok, ref} = Session.send(pid, "What is the weather in London?")

      assert_receive {:anthropix, ^pid, ^ref, {:tool_result, _id, "get_weather", :error}}, 1_000

      # A tool failure is the model's problem to handle, not the session's to
      # die of: the conversation goes on to the next round.
      assert_receive {:anthropix, ^pid, ^ref, {:round, 2}}, 1_000
      assert_receive {:anthropix, ^pid, ^ref, {:done, %Result{}}}, 1_000
    end

    test "a foreign message during a tool round disturbs nothing" do
      # The session runs the dispatcher in its own process, so its mailbox
      # carries traffic the dispatcher knows nothing about. That traffic must
      # neither be consumed as a tool outcome nor crash the round.
      client = Mock.client(&Mock.stream(&1, {:agent, :weather}))
      test_pid = self()

      pid = start_session(client, tools: [weather_tool(test_pid)])

      {:ok, ref} = Session.send(pid, "What is the weather in London?")
      assert_receive {:anthropix, ^pid, ^ref, {:tool_call, _, _, _}}, 1_000

      Kernel.send(pid, :nothing_to_do_with_you)
      Kernel.send(pid, {:DOWN, make_ref(), :process, self(), :normal})

      assert_receive {:anthropix, ^pid, ^ref, {:done, %Result{}}}, 2_000
      assert Process.alive?(pid)
    end

    # Blocks on a gate so the test can hold a tool round open and observe
    # what the session does with messages while a dispatcher is live, before
    # letting the round complete. `timeout: 60_000` follows the `slow` tool
    # below (`session_test.exs`, "resource release" describe block) — long
    # enough that the dispatcher's own tool timer cannot fire while the test
    # holds the gate.
    defp gated_tool(test_pid) do
      Anthropix.Tool.new!(
        name: "get_weather",
        description: "Get the weather",
        input_schema: %{"type" => "object"},
        function: fn _input ->
          Kernel.send(test_pid, {:tool_gate, self()})

          receive do
            :release -> :ok
          after
            2_000 -> raise "never released"
          end

          {:ok, "17 degrees and raining"}
        end,
        timeout: 60_000
      )
    end

    test "a foreign message is not consumed by the dispatcher during a tool round" do
      # B1's clause matched ANY message once a dispatcher was live and handed it
      # to Dispatcher.handle/2, which answers {:continue, state} for anything it
      # does not recognise — so a foreign message was silently absorbed. Under
      # trap_exit that would swallow {:EXIT, owner, reason}. The session must
      # route only the dispatcher's own ref and its own monitors to it.
      #
      # Once the session began reporting foreign exits, the {:EXIT, _, _} half
      # of that stopped being free: a foreign exit now has an observable
      # destination, and the log assertion below fails against B1's
      # match-anything clause, which routes it to Dispatcher.handle/2 to be
      # answered {:continue, state} and lost. Measured.
      #
      # What this still cannot distinguish is the pair of partial narrowings
      # the routing restriction is actually about — dropping the
      # %Dispatcher{ref: ref} constraint, and dropping the
      # is_map_key(monitors, _) guard. Each keeps its head shape, a two-tuple
      # and a five-tuple, so a three-tuple exit falls past either one and this
      # test stays green under both. Measured, separately, both ways. The two
      # do not stand in the same relation to being gated, and one word for
      # both hides it:
      #
      #   * the %Dispatcher{ref: ref} constraint is gated, but elsewhere. The
      #     request deadline is the two-tuple that carries an observable effect
      #     mid tool round, which is what made a gate constructible at all:
      #     "a deadline that passes mid tool round drains rather than
      #     terminating at once", in the deadlines block below, is what fails
      #     when the constraint is dropped. This test does not — a three-tuple
      #     exit falls past the widened clause too — which is why the gate is
      #     named there and only pointed at from here.
      #   * the is_map_key(monitors, _) guard is gated nowhere, by design, and
      #     is not waiting on anything. Dispatcher.handle/2 carries the same
      #     guard, so dropping the session's copy changes which of two no-ops
      #     runs and nothing else: there is no behaviour left for a test to
      #     hold. session.ex says the same beside the clauses themselves.
      #
      # Both rest here on inspection and a one-time mutation: probed against
      # the routing below, a foreign two-tuple and a foreign :DOWN each fell
      # past these clauses; dropping the ref constraint swallowed the two-tuple
      # instead, dropping the monitors guard swallowed the :DOWN instead, and
      # neither mutation showed up on the other's probe.
      test_pid = self()

      pid =
        start_session(Mock.client(&Mock.stream(&1, {:agent, :weather})),
          tools: [gated_tool(test_pid)]
        )

      {:ok, ref} = Session.send(pid, "Weather?")
      assert_receive {:tool_gate, gate_pid}, 1_000

      foreign_pid = spawn(fn -> :ok end)

      log =
        ExUnit.CaptureLog.capture_log(fn ->
          Kernel.send(pid, {:probe, self()})
          Kernel.send(pid, {:EXIT, foreign_pid, :some_reason})

          # A round-trip, so both messages above are handled before the
          # captured log is read.
          assert :sys.get_state(pid).dispatcher != nil
        end)

      # Neither message belongs to the dispatcher, so the session handles them
      # itself and the dispatcher is left exactly as it was. Which session
      # clause does the handling is not the point and has changed once
      # already; that the dispatcher is not handed them is.
      #
      # The exit is reported rather than swallowed, and the report identifies
      # both the process and the reason on its own — Logger's default console
      # metadata prints neither, so anything left in the metadata alone would
      # not reach an operator.
      assert log =~ inspect(foreign_pid)
      assert log =~ ":some_reason"

      Kernel.send(gate_pid, :release)
      assert_receive {:anthropix, ^pid, ^ref, {:done, %Result{}}}, 2_000
    end
  end

  describe "terminality" do
    # Plan line 1249's exit criterion, and the spec's own testing group for
    # it: "for every accepted ref exactly one terminal event and nothing
    # after it, checked by draining the subscriber's mailbox." Collects every
    # event up to and including the terminal one, then drains whatever is
    # left in the mailbox for this ref and asserts it is empty — not merely
    # that the terminal event arrived, which several other tests already
    # cover.
    defp collect_until_terminal(pid, ref, acc \\ []) do
      receive do
        {:anthropix, ^pid, ^ref, {:done, _} = payload} -> Enum.reverse([payload | acc])
        {:anthropix, ^pid, ^ref, {:error, _} = payload} -> Enum.reverse([payload | acc])
        {:anthropix, ^pid, ^ref, payload} -> collect_until_terminal(pid, ref, [payload | acc])
      after
        2_000 -> flunk("terminal event for #{inspect(ref)} never arrived")
      end
    end

    defp drain_anthropix(pid, ref, acc \\ []) do
      receive do
        {:anthropix, ^pid, ^ref, payload} -> drain_anthropix(pid, ref, [payload | acc])
      after
        # Long enough that a genuinely late event — one sent after the test
        # has already moved on — has time to land before the drain gives up.
        100 -> Enum.reverse(acc)
      end
    end

    # All three terminals, so that "no terminal came before this one" means all
    # three wherever this is used.
    #
    # The `:cancelled` clause is pinned by nothing today, and a green run is
    # not evidence that it is dead: measured, deleting it leaves this file at
    # 44 tests, 0 failures. Every refute it feeds asks whether a terminal came
    # *earlier* than the one collected, and no test here has an earlier
    # `:cancelled` for the weaker predicate to miss. It is here because a
    # predicate named `terminal?` that does not know one of the three
    # terminals is a trap — the next test to ask this question of a request
    # that was cancelled mid-flight would be silently blind — not because it
    # is holding anything up right now.
    #
    # `collect_until_terminal/3` above deliberately does not stop at
    # `:cancelled`, and is left alone: "a drained request's outcome does not
    # carry into the next request" rests on it running past one. Collecting up
    # to a `:cancelled` is `collect_until_cancelled/3`, in the "cancel/2" block.
    defp terminal?({:done, _}), do: true
    defp terminal?({:error, _}), do: true
    defp terminal?(:cancelled), do: true
    defp terminal?(_), do: false

    test "nothing follows {:done, _} for a full tool conversation" do
      test_pid = self()
      client = Mock.client(&Mock.stream(&1, {:agent, :weather}))

      tool =
        Anthropix.Tool.new!(
          name: "get_weather",
          description: "Get the weather",
          input_schema: %{"type" => "object"},
          function: fn _ ->
            Kernel.send(test_pid, :tool_ran)
            {:ok, "17 degrees and raining"}
          end
        )

      pid = start_session(client, tools: [tool])

      {:ok, ref} = Session.send(pid, "What is the weather in London?")
      assert_receive :tool_ran, 1_000

      events = collect_until_terminal(pid, ref)

      assert match?({:done, %Result{}}, List.last(events))
      refute Enum.any?(Enum.drop(events, -1), &terminal?/1)

      assert drain_anthropix(pid, ref) == []
    end

    test "nothing follows {:error, _} for a request that fails outright" do
      client = Mock.client(&Mock.respond(&1, 500))
      pid = start_session(client, [])

      {:ok, ref} = Session.send(pid, "This will fail.")

      events = collect_until_terminal(pid, ref)

      assert match?({:error, %Anthropix.Agent.Error{}}, List.last(events))
      refute Enum.any?(Enum.drop(events, -1), &terminal?/1)

      assert drain_anthropix(pid, ref) == []
    end

    test "each of one session's three requests ends in exactly one terminal, one of each kind" do
      # The two tests above take one terminal each, in a session that serves
      # one request. The property is "for every accepted ref", so this is the
      # third terminal and the sequence together: three refs from one session,
      # ending the three different ways, each collected up to its own terminal
      # with nothing of any of the three kinds before it and nothing after it.
      #
      # `:cancelled` is the one that cannot be reached by answering a request,
      # so it is the last of the three: the gate holds its round open, and the
      # cancel is what ends it.
      test_pid = self()

      plug = fn conn ->
        opts = Plug.Parsers.init(parsers: [:json], json_decoder: Jason)
        conn = Plug.Parsers.call(conn, opts)

        case length(conn.body_params["messages"]) do
          # The question alone: answered, so the request ends `{:done, _}` and
          # commits the answer.
          1 -> Mock.stream(conn, :messages)
          # That answer, plus the second question: refused outright.
          3 -> Mock.respond(conn, 500)
          # The failed question stays in history, so the third request carries
          # four turns. Held open by the gate until the cancel ends it.
          4 -> gated_stream(test_pid).(conn)
        end
      end

      pid = Mock.client(plug) |> start_session([])

      {:ok, done_ref} = Session.send(pid, "First.")
      done_events = collect_until_terminal(pid, done_ref)
      assert match?({:done, %Result{}}, List.last(done_events))
      refute Enum.any?(Enum.drop(done_events, -1), &terminal?/1)
      assert drain_anthropix(pid, done_ref) == []

      {:ok, error_ref} = Session.send(pid, "Second.")
      error_events = collect_until_terminal(pid, error_ref)
      assert match?({:error, %Anthropix.Agent.Error{}}, List.last(error_events))
      refute Enum.any?(Enum.drop(error_events, -1), &terminal?/1)
      assert drain_anthropix(pid, error_ref) == []

      {:ok, cancelled_ref} = Session.send(pid, "Third.")
      assert_receive {:request_started, _task_pid}, 500
      assert :ok = Session.cancel(pid, cancelled_ref)

      cancelled_events = collect_until_cancelled(pid, cancelled_ref)
      assert List.last(cancelled_events) == :cancelled
      refute Enum.any?(Enum.drop(cancelled_events, -1), &terminal?/1)
      assert drain_anthropix(pid, cancelled_ref) == []

      # Every event of all three requests has been read by now, so this holds
      # the whole session to the property rather than each ref separately: an
      # event for a fourth ref, or for `nil` after a ref was cleared, is caught
      # here and by nothing above.
      refute_received {:anthropix, ^pid, _any_ref, _payload}
    end
  end

  describe "resource release" do
    # A plug that reports the process handling the request, then blocks until
    # released. `Task.async/1` inside `Anthropix.chat/2` runs the plug in the
    # Task's own process, so `self()` here is `stream_task.pid`. Needed so the
    # request is genuinely still in flight when the test grabs `stream_task` —
    # `:messages` alone would race the session's own completion message
    # against `:sys.get_state/1`'s system message, and that race is not
    # something a test may depend on either way it falls.
    defp gated_stream(test_pid) do
      fn conn ->
        send(test_pid, {:request_started, self()})

        receive do
          :release -> Mock.stream(conn, :messages)
        after
          2_000 -> raise "never released"
        end
      end
    end

    test "stopping the session kills the stream task it was running" do
      test_pid = self()
      pid = Mock.client(gated_stream(test_pid)) |> start_session([])

      {:ok, _ref} = Session.send(pid, "Write a haiku about the sky.")
      assert_receive {:request_started, _task_pid}, 500

      task = :sys.get_state(pid).stream_task
      assert %Task{pid: task_pid} = task
      task_ref = Process.monitor(task_pid)

      :ok = GenServer.stop(pid)

      assert_receive {:DOWN, ^task_ref, :process, ^task_pid, _reason}, 1_000
    end

    test "stopping the session kills the tool workers it was running" do
      client = Mock.client(&Mock.stream(&1, {:agent, :weather}))
      test_pid = self()

      slow =
        Anthropix.Tool.new!(
          name: "get_weather",
          description: "Get the weather",
          input_schema: %{"type" => "object"},
          function: fn _ ->
            Kernel.send(test_pid, {:worker, self()})
            Process.sleep(30_000)
            {:ok, "never"}
          end,
          timeout: 60_000
        )

      pid = start_session(client, tools: [slow])

      {:ok, _ref} = Session.send(pid, "What is the weather in London?")
      assert_receive {:worker, worker_pid}, 2_000
      worker_ref = Process.monitor(worker_pid)

      :ok = GenServer.stop(pid)

      # Tools are spawn_monitor'd, never linked, so nothing kills them
      # implicitly. If this fails, the session orphans its workers.
      assert_receive {:DOWN, ^worker_ref, :process, ^worker_pid, _reason}, 1_000
    end

    test "releasing twice changes nothing" do
      # OTP never calls terminate/2 twice, so the idempotence that B2's cleanup
      # path depends on has to be tested directly. `Task.shutdown/2` requires
      # the calling process to be the task's owner, and the session is that
      # owner — so `__release__/1` is driven through `:sys.replace_state/2`,
      # which runs the given function inside the session itself, rather than
      # called directly from the test process. Calling it directly from the
      # test process against a genuinely running task raises `ArgumentError`
      # for exactly that reason.
      test_pid = self()
      pid = Mock.client(gated_stream(test_pid)) |> start_session([])

      {:ok, _ref} = Session.send(pid, "Write a haiku about the sky.")
      assert_receive {:request_started, _task_pid}, 500

      released = :sys.replace_state(pid, &Session.__release__/1)

      assert :sys.replace_state(pid, &Session.__release__/1) == released
      assert released.stream_task == nil
      assert released.dispatcher == nil
    end
  end

  describe "terminal release" do
    test "a request that fails mid tool round releases its workers" do
      # terminate_request/2 used to nil `dispatcher` without releasing it. In
      # B1 no terminal could follow a live round, so nothing leaked. The
      # deadline and cancel/2 both can, and this is the shape they use.
      client = Mock.client(&Mock.stream(&1, {:agent, :weather}))
      test_pid = self()

      slow =
        Anthropix.Tool.new!(
          name: "get_weather",
          description: "Get the weather",
          input_schema: %{"type" => "object"},
          function: fn _ ->
            Kernel.send(test_pid, {:worker, self()})
            Process.sleep(30_000)
            {:ok, "never"}
          end,
          timeout: 60_000
        )

      pid = start_session(client, tools: [slow])

      {:ok, ref} = Session.send(pid, "What is the weather in London?")
      assert_receive {:worker, worker_pid}, 2_000
      worker_ref = Process.monitor(worker_pid)

      # A dispatcher is live here (the worker above is still running), and
      # `stream_task` is always `nil` whenever that's true — the result
      # clause nils it before a tool round ever starts. The session cannot
      # reach "live stream_task alongside a live dispatcher" through its own
      # API, and nothing makes it reachable: a request is in one or the other,
      # never both. This is a jig for the release path, not a scenario the
      # session supports.
      #
      # The injected `stream_task` is consumed and nilled by `session.ex`'s
      # result clause before `terminate_request/2` ever runs, so
      # `__release__/1` never calls `Task.shutdown/2` on it here — this test
      # covers the `Dispatcher.shutdown` half of release only, not the
      # `Task.shutdown` half. What reaches that other half for real is
      # cancel/2 on a request whose SSE round is still live: `dispatcher` is
      # nil there, `stream_task` is not, and `__release__/1` shuts it down.
      state =
        :sys.replace_state(pid, fn state ->
          %{state | stream_task: Task.async(fn -> Process.sleep(30_000) end)}
        end)

      Kernel.send(pid, {state.stream_task.ref, {:error, :boom}})

      assert_receive {:anthropix, ^pid, ^ref, {:error, %Anthropix.Agent.Error{}}}, 1_000
      assert_receive {:DOWN, ^worker_ref, :process, ^worker_pid, _}, 1_000
    end
  end

  describe "cancel/2" do
    # `:cancelled` is a terminal event like `{:done, _}` and `{:error, _}`, so
    # the same questions have to be asked of it: what reached the subscriber,
    # in what order, and was there exactly one terminal.
    # `collect_until_terminal/3` in the "terminality" block stops at the other
    # two, so this stops at this one; `drain_anthropix/2` is shared with that
    # block unchanged, and is what says nothing followed.
    defp collect_until_cancelled(pid, ref, acc \\ []) do
      receive do
        {:anthropix, ^pid, ^ref, :cancelled} -> Enum.reverse([:cancelled | acc])
        {:anthropix, ^pid, ^ref, payload} -> collect_until_cancelled(pid, ref, [payload | acc])
      after
        2_000 ->
          flunk(
            ":cancelled for #{inspect(ref)} never arrived; collected #{inspect(Enum.reverse(acc))}"
          )
      end
    end

    test "cancelling a live stream round kills its request task and ends the request" do
      # A request terminal that reaches a stream Task still running. Two
      # tests already kill one — "stopping the session kills the stream task
      # it was running" and the owner-exit row under "signals" — but both
      # reach `__release__/1` through `terminate/2`, with the session itself
      # going away. This reaches it through `terminate_request/2`, on a
      # session that stays up and goes on serving requests, which nothing
      # before `cancel/2` could: every terminal that already existed had
      # either no request Task or one that had already died.
      # Measured: with `state = __release__(state)` removed from
      # `terminate_request/2`, those two stay green and this one fails.
      #
      # And it is a user-facing route throughout — `:sys.get_state/1` below
      # reads the session's state, nothing is written into it.
      test_pid = self()
      pid = Mock.client(gated_stream(test_pid)) |> start_session([])

      {:ok, ref} = Session.send(pid, "Write a haiku about the sky.")
      assert_receive {:request_started, task_pid}, 500

      # Holding the gate, not finishing: what the cancel has to end is a
      # request that is still running when it lands.
      assert Process.alive?(task_pid)
      assert %Task{pid: ^task_pid} = task = :sys.get_state(pid).stream_task
      task_down = Process.monitor(task_pid)

      assert :ok = Session.cancel(pid, ref)

      # `Task.shutdown/2` inside `__release__/1` is the only thing that ends
      # this task: it is linked to a session that stays up, and the plug it is
      # running holds the gate for two seconds before raising. Remove that
      # call and the task is still alive here.
      assert_receive {:DOWN, ^task_down, :process, ^task_pid, _reason}, 1_000

      assert collect_until_cancelled(pid, ref) == [:started, {:round, 1}, :cancelled]

      # A late delta and a late result, in the shapes the request Task itself
      # sends them. Both clauses are pinned on `stream_task`, which release
      # nilled, so neither can be attributed to a request that is over — the
      # second would otherwise emit a second terminal event.
      Kernel.send(
        pid,
        {task_pid,
         {:data,
          %{
            "type" => "content_block_delta",
            "delta" => %{"type" => "text_delta", "text" => "late"}
          }}}
      )

      Kernel.send(pid, {task.ref, {:error, :late}})

      # A round-trip through the session: both messages above have been
      # handled by the time this returns, and the request slot is free.
      assert :sys.get_state(pid).ref == nil

      assert drain_anthropix(pid, ref) == []

      # Any ref, not just this one — a spurious terminal after the ref was
      # cleared would carry `nil`.
      refute_received {:anthropix, ^pid, _any_ref, _payload}
    end

    test "cancelling a ref that is not the active request is accepted and does nothing" do
      test_pid = self()
      pid = Mock.client(gated_stream(test_pid)) |> start_session([])

      {:ok, ref} = Session.send(pid, "Write a haiku about the sky.")
      assert_receive {:request_started, task_pid}, 500

      assert :ok = Session.cancel(pid, make_ref())

      # The live request is untouched: released, it finishes normally, and
      # `:cancelled` appears nowhere in what it produced. Collected rather
      # than matched one at a time, so nothing of this request's is left
      # unread to satisfy the assertions below for the wrong reason.
      Kernel.send(task_pid, :release)

      events = collect_until_terminal(pid, ref)
      assert {:done, %Result{}} = List.last(events)
      refute :cancelled in events

      # And the same ref once its request is over — a ref names the request
      # running right now, so a `cancel/2` for one that has already ended is a
      # no-op rather than a second terminal.
      assert :ok = Session.cancel(pid, ref)

      assert drain_anthropix(pid, ref) == []
      refute_received {:anthropix, ^pid, _any_ref, :cancelled}
    end

    test "results that arrive while a cancelled round drains are discarded" do
      # A wrong verdict from the dispatcher must not leak into the session's
      # protocol. Everything asserted here is observable from outside: no
      # `:tool_result`, no second round, no `{:done, _}`, one terminal and it
      # is `:cancelled`, and — because `Machine.tools_done/2` never ran — the
      # cancelled round is committed to no history.
      test_pid = self()

      plug = fn conn ->
        opts = Plug.Parsers.init(parsers: [:json], json_decoder: Jason)
        conn = Plug.Parsers.call(conn, opts)
        turns = length(conn.body_params["messages"])
        Kernel.send(test_pid, {:request, turns, conn.body_params["messages"]})

        case turns do
          # Round 1: the model calls the tool.
          1 -> Mock.stream(conn, {:agent, :weather})
          # The request after the cancelled one.
          2 -> Mock.stream(conn, :messages)
          # Only reachable if the cancelled round is answered after all: the
          # tool round is committed and a second round goes out carrying it.
          3 -> Mock.stream(conn, {:agent, :weather})
        end
      end

      pid = Mock.client(plug) |> start_session(tools: [gated_tool(test_pid)])

      {:ok, ref} = Session.send(pid, "What is the weather in London?")
      assert_receive {:request, 1, _messages}, 500
      assert_receive {:tool_gate, gate_pid}, 1_000

      assert :ok = Session.cancel(pid, ref)

      # The worker was running when the cancel landed, so the round drains
      # rather than ends: its result is still to come, and that result is the
      # one that must reach no one.
      Kernel.send(gate_pid, :release)

      assert [:started, {:round, 1}, {:tool_call, _id, "get_weather", _input}, :cancelled] =
               collect_until_cancelled(pid, ref)

      assert drain_anthropix(pid, ref) == []
      refute_received {:request, 3, _messages}

      # `Machine.tools_done/2` was not called, so the cancelled round is not
      # part of what the next request builds on: the question and the new
      # message, with no assistant turn between them.
      assert {:ok, ref2} = Session.send(pid, "Never mind, what time is it?")
      assert_receive {:request, 2, messages}, 500

      assert messages == [
               %{"role" => "user", "content" => "What is the weather in London?"},
               %{"role" => "user", "content" => "Never mind, what time is it?"}
             ]

      assert_receive {:anthropix, ^pid, ^ref2, {:done, %Result{}}}, 2_000
    end

    test "send/3 is refused while a cancelled round drains, and accepted once it has" do
      test_pid = self()

      plug = fn conn ->
        opts = Plug.Parsers.init(parsers: [:json], json_decoder: Jason)
        conn = Plug.Parsers.call(conn, opts)

        case length(conn.body_params["messages"]) do
          1 -> Mock.stream(conn, {:agent, :weather})
          2 -> Mock.stream(conn, :messages)
        end
      end

      pid = Mock.client(plug) |> start_session(tools: [gated_tool(test_pid)])

      {:ok, ref} = Session.send(pid, "What is the weather in London?")
      assert_receive {:tool_gate, gate_pid}, 1_000

      assert :ok = Session.cancel(pid, ref)

      # The draining window is constructed rather than hoped for: the worker
      # is still holding the gate, so the round cannot have drained yet and
      # the session is still holding this request.
      assert {:error, :busy} = Session.send(pid, "Something else.")

      Kernel.send(gate_pid, :release)
      assert_receive {:anthropix, ^pid, ^ref, :cancelled}, 2_000

      # Free again the moment the drain finishes.
      assert {:ok, ref2} = Session.send(pid, "Something else.")
      assert_receive {:anthropix, ^pid, ^ref2, {:done, %Result{}}}, 2_000
    end
  end

  describe "deadlines" do
    test "a deadline that passes during the stream round ends the request" do
      # The stream phase has nothing to drain — no tool is running — so the
      # terminal follows the deadline at once. The one real timer in this
      # block: the ordering that matters is structural rather than timed,
      # because the plug holds the gate until a `:release` this test never
      # sends, so the request cannot finish before the deadline however the
      # scheduler runs it. What the 200ms is a margin on is only that the
      # request has *started* — one mock plug invocation — and the gate holds
      # for 2s behind it, so the margin cannot swallow the deadline instead.
      test_pid = self()
      pid = Mock.client(gated_stream(test_pid)) |> start_session([])

      {:ok, ref} = Session.send(pid, "Write a haiku about the sky.", timeout: 200)
      assert_receive {:request_started, task_pid}, 500
      task_down = Process.monitor(task_pid)

      # Collected rather than matched one at a time, so nothing of this
      # request's is left unread to satisfy the drain below for the wrong
      # reason.
      assert [:started, {:round, 1}, {:error, %Anthropix.Agent.Error{reason: :timeout}}] =
               collect_until_terminal(pid, ref)

      # `Task.shutdown/2` inside `__release__/1` is the only thing that ends
      # this task: it is linked to a session that stays up, and the plug it is
      # running still holds the gate.
      assert_receive {:DOWN, ^task_down, :process, ^task_pid, _reason}, 1_000

      assert drain_anthropix(pid, ref) == []

      # The session survives its own deadline and takes the next request.
      assert Process.alive?(pid)
      assert {:ok, _ref2} = Session.send(pid, "Try again.")
    end

    test "a deadline that passes mid tool round drains rather than terminating at once" do
      # The deadline means "stop starting new work", not "be finished by now":
      # the tool already running is left to finish, no further round starts,
      # and the terminal follows when the drain is done. Which is why the
      # terminal can arrive later than the deadline.
      test_pid = self()

      plug = fn conn ->
        opts = Plug.Parsers.init(parsers: [:json], json_decoder: Jason)
        conn = Plug.Parsers.call(conn, opts)
        turns = length(conn.body_params["messages"])
        Kernel.send(test_pid, {:request, turns, conn.body_params["messages"]})

        case turns do
          # Round 1: the model calls the tool.
          1 -> Mock.stream(conn, {:agent, :weather})
          # Only reachable if the drained round is answered after all: the tool
          # round is committed and a second round goes out carrying it.
          3 -> Mock.stream(conn, {:agent, :weather})
        end
      end

      pid = Mock.client(plug) |> start_session(tools: [gated_tool(test_pid)])

      {:ok, ref} = Session.send(pid, "What is the weather in London?", timeout: 60_000)
      assert_receive {:request, 1, _messages}, 500
      assert_receive {:tool_gate, gate_pid}, 1_000

      # Driven by hand, in the shape the timer itself sends — the request's own
      # ref is the token, which this reads rather than assumes — because a
      # deadline short enough to fire on its own would land wherever the
      # scheduler put it, and this has to land while a dispatcher is live.
      assert {^ref, _timer} = :sys.get_state(pid).deadline
      Kernel.send(pid, {:deadline, ref})

      # The worker was running when the deadline passed, so the round drains
      # rather than ends: its result is still to come, and that result must
      # reach no one.
      Kernel.send(gate_pid, :release)

      assert [
               :started,
               {:round, 1},
               {:tool_call, _id, "get_weather", _input},
               {:error, %Anthropix.Agent.Error{reason: :timeout}}
             ] = collect_until_terminal(pid, ref)

      assert drain_anthropix(pid, ref) == []
      refute_received {:request, 3, _messages}
    end

    test "a request with no :timeout arms no deadline and is unaffected" do
      test_pid = self()
      pid = Mock.client(gated_stream(test_pid)) |> start_session([])

      {:ok, ref} = Session.send(pid, "Write a haiku about the sky.")
      assert_receive {:request_started, task_pid}, 500

      # Nothing armed, so nothing can expire: the request stays open for as
      # long as the gate holds it, and no timer has any say in that.
      assert :sys.get_state(pid).deadline == nil

      Kernel.send(task_pid, :release)
      assert_receive {:anthropix, ^pid, ^ref, {:done, %Result{}}}, 1_000

      # And `:infinity` said outright is the same request as one that said
      # nothing at all.
      {:ok, ref2} = Session.send(pid, "And again.", timeout: :infinity)
      assert_receive {:request_started, second_task_pid}, 500
      assert :sys.get_state(pid).deadline == nil

      Kernel.send(second_task_pid, :release)
      assert_receive {:anthropix, ^pid, ^ref2, {:done, %Result{}}}, 1_000
    end

    test "a deadline that fires after the terminal event produces no second terminal" do
      # A timer that has already fired cannot be unfired, so the terminal path
      # cannot rest on cancelling one. What settles the race is that it clears
      # the field the deadline clause matches on, and this is the test of that:
      # the message is delivered by hand, in the shape the timer sends it,
      # after the request is over.
      test_pid = self()
      pid = Mock.client(gated_stream(test_pid)) |> start_session([])

      {:ok, ref} = Session.send(pid, "Write a haiku about the sky.", timeout: 60_000)
      assert_receive {:request_started, task_pid}, 500
      assert {^ref, _timer} = :sys.get_state(pid).deadline

      Kernel.send(task_pid, :release)

      # Collected rather than matched one at a time: the refute below matches on
      # any ref, deliberately, so nothing from this request may be left unread
      # to satisfy it for the wrong reason.
      events = collect_until_terminal(pid, ref)
      assert {:done, %Result{}} = List.last(events)

      Kernel.send(pid, {:deadline, ref})

      # A round-trip through the session: the message above has been handled by
      # the time this returns.
      assert :sys.get_state(pid).ref == nil

      # Any ref, not just this one — a spurious second terminal would be
      # emitted after `ref` was cleared, and so would carry `nil`.
      refute_received {:anthropix, ^pid, _any_ref, _payload}
      assert Process.alive?(pid)
    end

    test "a :timeout that is neither :infinity nor a positive integer is refused" do
      # Validated in the caller, so a bad option fails the caller alone: the
      # session neither sees it nor dies of it.
      pid = session(:messages)

      assert_raise ArgumentError, fn -> Session.send(pid, "Hello.", timeout: 0) end
      assert_raise ArgumentError, fn -> Session.send(pid, "Hello.", timeout: :soon) end

      assert {:ok, ref} = Session.send(pid, "Hello.")
      assert_receive {:anthropix, ^pid, ^ref, {:done, %Result{}}}, 1_000
    end
  end

  describe "a drain with two claims on it" do
    # `cancel/2` and the deadline both end a request by draining the same
    # dispatcher, and they name different terminals. Whichever starts the drain
    # decides; the other, landing inside it, changes nothing. Nothing else in
    # the suite sends both to one request — the deadline tests never cancel and
    # the cancel tests arm no deadline — so both orderings are constructed here.
    #
    # A tool round for the drain to happen in, held open by the gate. Every
    # round answers with a tool call — `:messages_tools` is turn-agnostic,
    # unlike the turn-keyed `{:agent, :weather}` — so a drain that failed to
    # stop the conversation would go straight on to another round, and the
    # turn count each request reports is what says whether it did.
    defp contested_drain_session(test_pid) do
      plug = fn conn ->
        opts = Plug.Parsers.init(parsers: [:json], json_decoder: Jason)
        conn = Plug.Parsers.call(conn, opts)
        turns = length(conn.body_params["messages"])
        Kernel.send(test_pid, {:request, turns, conn.body_params["messages"]})
        Mock.stream(conn, :messages_tools)
      end

      Mock.client(plug) |> start_session(tools: [gated_tool(test_pid)])
    end

    # What a drained request's events have to show, whichever claim named the
    # terminal: the round was genuinely live (a tool call went out), nothing of
    # it was reported (the tool ran, and its result reaches no one), no further
    # round started, and the terminal is the expected one and comes last. The
    # text deltas `:messages_tools` streams ahead of its tool call are not the
    # point here and are deliberately not enumerated.
    defp assert_drained(events, :cancelled) do
      assert List.last(events) == :cancelled
      assert_drain_shape(events)
    end

    defp assert_drained(events, :timeout) do
      assert {:error, %Anthropix.Agent.Error{reason: :timeout}} = List.last(events)
      assert_drain_shape(events)
    end

    defp assert_drain_shape(events) do
      assert Enum.any?(events, &match?({:tool_call, _id, "get_weather", _input}, &1))
      refute Enum.any?(events, &match?({:tool_result, _id, _name, _status}, &1))
      refute Enum.any?(events, &match?({:round, 2}, &1))
    end

    test "a deadline landing inside a cancel's drain leaves the terminal :cancelled" do
      test_pid = self()
      pid = contested_drain_session(test_pid)

      {:ok, ref} = Session.send(pid, "What is the weather in London?", timeout: 60_000)
      assert_receive {:request, 1, _messages}, 500
      assert_receive {:tool_gate, gate_pid}, 1_000

      # The cancel starts the drain, so the cancel names the terminal.
      assert :ok = Session.cancel(pid, ref)

      # And the deadline lands inside that drain. Nothing disarmed its timer —
      # only a terminal does that, and this request has not reached one — so
      # this is the message the timer itself would deliver. `cancel/2` is a
      # call, so it has been handled by the time it returns: the ordering is
      # the mailbox's, not the scheduler's.
      assert {^ref, _timer} = :sys.get_state(pid).deadline
      Kernel.send(pid, {:deadline, ref})

      Kernel.send(gate_pid, :release)

      assert_drained(collect_until_cancelled(pid, ref), :cancelled)

      assert drain_anthropix(pid, ref) == []
      refute_received {:request, 3, _messages}
    end

    test "a cancel landing inside a deadline's drain leaves the terminal a timeout" do
      test_pid = self()
      pid = contested_drain_session(test_pid)

      {:ok, ref} = Session.send(pid, "What is the weather in London?", timeout: 60_000)
      assert_receive {:request, 1, _messages}, 500
      assert_receive {:tool_gate, gate_pid}, 1_000

      # The deadline starts the drain this time, so it is the deadline that
      # names the terminal.
      assert {^ref, _timer} = :sys.get_state(pid).deadline
      Kernel.send(pid, {:deadline, ref})

      # And the cancel lands inside that drain. Both messages come from this
      # process to that one, so they are handled in the order they were sent —
      # and `cancel/2` blocks for its reply, which cannot be built until the
      # deadline ahead of it has been handled.
      assert :ok = Session.cancel(pid, ref)

      Kernel.send(gate_pid, :release)

      assert_drained(collect_until_terminal(pid, ref), :timeout)

      assert drain_anthropix(pid, ref) == []
      refute_received {:request, 3, _messages}
    end

    test "a drained request's outcome does not carry into the next request" do
      # The other half of "whichever started the drain decides": the decision
      # is a property of one request, so the terminal it settled on must not be
      # waiting for the next request that drains. Two requests, drained the two
      # different ways, in one session.
      test_pid = self()
      pid = contested_drain_session(test_pid)

      {:ok, ref1} = Session.send(pid, "What is the weather in London?")
      assert_receive {:request, 1, _messages}, 500
      assert_receive {:tool_gate, first_gate}, 1_000

      assert :ok = Session.cancel(pid, ref1)
      Kernel.send(first_gate, :release)

      assert_drained(collect_until_cancelled(pid, ref1), :cancelled)

      # The cancelled round was committed to no history, so the second request
      # carries the two user turns and nothing between them: 2, not 3.
      {:ok, ref2} = Session.send(pid, "And now?", timeout: 60_000)
      assert_receive {:request, 2, _messages}, 500
      assert_receive {:tool_gate, second_gate}, 1_000

      assert {^ref2, _timer} = :sys.get_state(pid).deadline
      Kernel.send(pid, {:deadline, ref2})

      Kernel.send(second_gate, :release)

      # Named before it is collected: the failure this guards against is the
      # *previous* request's terminal arriving for this one, and
      # `collect_until_terminal/3` does not stop at `:cancelled`, so without
      # this the symptom would only ever be a terminal that never came.
      refute_receive {:anthropix, ^pid, ^ref2, :cancelled}, 200

      assert_drained(collect_until_terminal(pid, ref2), :timeout)

      assert drain_anthropix(pid, ref2) == []

      # Neither round was answered: request 1's would have gone out carrying 3
      # turns, request 2's carrying 4.
      refute_received {:request, 3, _messages}
      refute_received {:request, 4, _messages}
    end
  end

  describe "races and late messages" do
    # Two messages the session must see in one order rather than the other, in
    # every case constructed rather than waited for.
    #
    # The construction is the same each time, and it is a monitor rather than a
    # margin: both a request `Task` and a `Dispatcher` worker send the session
    # their message and only then exit, so a `:DOWN` this test holds on that
    # process says the message is already in the session's mailbox. Anything
    # this test sends afterwards is behind it, and the session handles the two
    # in that order.
    #
    # What that rests on is local delivery rather than the signal ordering
    # rules, and the difference is worth naming: ordering is promised only
    # between one pair of processes, and the outcome (worker -> session) and
    # the `:DOWN` (worker -> here) have different destinations. It holds
    # because a `send/2` to a process on the same node has put the message in
    # that process's queue by the time it returns — so a message sent before
    # the exit is queued before the exit happens, whoever is watching for it.
    #
    # The reverse orderings — a message arriving after the
    # request is already over — are elsewhere: "cancelling a live stream round
    # kills its request task and ends the request" delivers a late `{:data, _}`
    # and a late result, "a deadline that fires after the terminal event
    # produces no second terminal" a late `{:deadline, _}`, and "a successful
    # request emits one terminal event despite the task's exit following it" a
    # late `:DOWN` and `{:EXIT, _, :normal}`.

    test "a cancel that lands behind the request's own result changes nothing" do
      # `cancel/2` and the result that ends the request, in the mailbox
      # together. The result is first, so the result decides: the request is
      # already over by the time the cancel is handled, and it falls to the
      # tolerant clause. One terminal, and it is `{:done, _}`.
      test_pid = self()
      pid = Mock.client(gated_stream(test_pid)) |> start_session([])

      {:ok, ref} = Session.send(pid, "Write a haiku about the sky.")
      assert_receive {:request_started, task_pid}, 500
      task_down = Process.monitor(task_pid)

      Kernel.send(task_pid, :release)
      assert_receive {:DOWN, ^task_down, :process, ^task_pid, _reason}, 1_000

      # Nothing has been read from this mailbox yet, so from the caller's side
      # the request is still live and this is an ordinary cancel of it.
      assert :ok = Session.cancel(pid, ref)

      events = collect_until_terminal(pid, ref)
      assert match?({:done, %Result{}}, List.last(events))
      refute Enum.any?(Enum.drop(events, -1), &terminal?/1)

      assert drain_anthropix(pid, ref) == []

      # Any ref, not just this one — a `:cancelled` emitted after the ref was
      # cleared would carry `nil`.
      refute_received {:anthropix, ^pid, _any_ref, :cancelled}
    end

    test "a tool completing just ahead of a cancel is reported and the cancel still ends the request" do
      # The tool's outcome and `cancel/2` in the mailbox together, outcome
      # first. The round completes for real — the result is reported and the
      # next round goes out — and the cancel then ends a request whose tool
      # round is over, which is the branch of `cancel_request/1` that has no
      # dispatcher to drain.
      #
      # The opposite ordering is "results that arrive while a cancelled round
      # drains are discarded": there the cancel is handled while the worker is
      # still holding the gate, so the round drains and its result reaches no
      # one.
      test_pid = self()

      plug = fn conn ->
        opts = Plug.Parsers.init(parsers: [:json], json_decoder: Jason)
        conn = Plug.Parsers.call(conn, opts)

        case length(conn.body_params["messages"]) do
          # Round 1: the model calls the tool.
          1 -> Mock.stream(conn, {:agent, :weather})
          # Round 2, carrying the tool's answer. Held open by the gate and
          # never released, so it cannot finish ahead of the cancel however
          # the scheduler runs it — the terminal is not a race.
          3 -> gated_stream(test_pid).(conn)
        end
      end

      pid = Mock.client(plug) |> start_session(tools: [gated_tool(test_pid)])

      {:ok, ref} = Session.send(pid, "What is the weather in London?")
      assert_receive {:tool_gate, worker_pid}, 1_000
      worker_down = Process.monitor(worker_pid)

      Kernel.send(worker_pid, :release)
      assert_receive {:DOWN, ^worker_down, :process, ^worker_pid, _reason}, 1_000

      assert :ok = Session.cancel(pid, ref)

      events = collect_until_cancelled(pid, ref)

      # The tool won the race, so its round is reported in full and answered:
      # this is what says the outcome was handled before the cancel rather
      # than dropped by a drain.
      assert Enum.any?(events, &match?({:tool_result, _id, "get_weather", :ok}, &1))
      assert {:round, 2} in events
      refute Enum.any?(Enum.drop(events, -1), &terminal?/1)

      assert drain_anthropix(pid, ref) == []
    end

    test "a previous request's task exit does not disturb the request that followed it" do
      # A request Task's exit is a message like any other, and the session can
      # reach it after that request has ended and the next one has started.
      # The clause that turns an exit into a failed round is pinned on
      # `stream_task`'s pid, which by then is the *new* task's, so the old
      # task's exit cannot fail the new request — in either of the two shapes
      # an exit arrives in.
      test_pid = self()
      pid = Mock.client(gated_stream(test_pid)) |> start_session([])

      {:ok, ref1} = Session.send(pid, "First.")
      assert_receive {:request_started, first_task}, 500

      # Collected rather than matched one at a time, so nothing of the first
      # request's is left unread to satisfy the drain at the end for the wrong
      # reason.
      Kernel.send(first_task, :release)
      assert match?({:done, %Result{}}, List.last(collect_until_terminal(pid, ref1)))

      {:ok, ref2} = Session.send(pid, "Second.")
      assert_receive {:request_started, second_task}, 500
      assert %Task{pid: ^second_task} = :sys.get_state(pid).stream_task

      # Cannot fail — a Task the session has just started is a different
      # process from one that has already exited — but it names the premise
      # the sends below rest on, and is not counted as coverage.
      assert first_task != second_task

      log =
        ExUnit.CaptureLog.capture_log(fn ->
          # `:normal` is the shape the first task itself already sent, repeated
          # here so the test does not rest on when the original landed;
          # `:boom` is the shape a task that died badly would have sent, which
          # for a live request is a failed round.
          Kernel.send(pid, {:EXIT, first_task, :normal})
          Kernel.send(pid, {:EXIT, first_task, :boom})

          # A round-trip, so both messages above are handled before the
          # captured log is read — and the second request's task is still the
          # one the session is waiting on.
          assert %Task{pid: ^second_task} = :sys.get_state(pid).stream_task
        end)

      # The abnormal one is reported rather than swallowed: it belongs to
      # nothing the session is running, which is worth a line in the log and
      # is not worth failing a request over.
      assert log =~ inspect(first_task)
      assert log =~ ":boom"

      # And the second request is untouched: it answers normally when its own
      # gate is released.
      Kernel.send(second_task, :release)
      events = collect_until_terminal(pid, ref2)
      assert match?({:done, %Result{}}, List.last(events))
      refute Enum.any?(Enum.drop(events, -1), &terminal?/1)

      assert drain_anthropix(pid, ref2) == []
      assert drain_anthropix(pid, ref1) == []
    end
  end

  describe "signals" do
    # A tool that reports its own pid and then never returns, so a round can be
    # held open while the session is taken down under it. `timeout: 60_000`
    # keeps the dispatcher's own timer from firing first and completing the
    # round for reasons that have nothing to do with what is being measured.
    defp slow_tool(test_pid) do
      Anthropix.Tool.new!(
        name: "get_weather",
        description: "Get the weather",
        input_schema: %{"type" => "object"},
        function: fn _input ->
          Kernel.send(test_pid, {:worker, self()})
          Process.sleep(30_000)
          {:ok, "never"}
        end,
        timeout: 60_000
      )
    end

    # Starts the session from a process the test owns and can kill, and hands
    # back both. `start_session/2` cannot be used for the owner rows of the
    # signal table: it starts the session under ExUnit's supervisor, which
    # makes that supervisor the parent, and the parent is precisely what these
    # tests need to be able to end.
    defp start_session_under_owner(client, opts) do
      test_pid = self()
      opts = @defaults |> Keyword.merge(subscriber: test_pid) |> Keyword.merge(opts)

      owner =
        spawn(fn ->
          {:ok, pid} = Session.start_link(client, opts)
          Kernel.send(test_pid, {:session, pid})

          receive do
            :finish -> :ok
          after
            10_000 -> :ok
          end
        end)

      assert_receive {:session, pid}, 1_000
      {owner, pid}
    end

    test "the owner exiting :normal mid request stops the session and its stream task" do
      # What this pins: `Process.flag(:trap_exit, true)` in `init/1`, and the
      # cleanup that `terminate/2` -> `__release__/1` then performs. Without
      # the flag, a `:normal` exit signal from a linked process is discarded
      # outright, so both the session and its in-flight request Task survive
      # their owner.
      #
      # What it does NOT pin, despite looking as though it might: anything
      # about how the `{:EXIT, _, _}` clauses in `handle_info/2` are scoped or
      # ordered. A parent's exit never reaches `handle_info/2` — `:gen_server`
      # matches `{:EXIT, Parent, Reason}` in its own loop and calls
      # `terminate/2` directly — and this session's owner is always its
      # parent, since `start_link/2` passes the caller. No message travels
      # through those clauses on this path, so no arrangement of them could
      # change this result either way.
      test_pid = self()
      {owner, pid} = start_session_under_owner(Mock.client(gated_stream(test_pid)), [])

      {:ok, _ref} = Session.send(pid, "Write a haiku about the sky.")
      assert_receive {:request_started, task_pid}, 500

      session_ref = Process.monitor(pid)
      task_ref = Process.monitor(task_pid)

      # The owner's fun returns, so it exits `:normal` — the reason an
      # untrapped link ignores, and the one this row says must still clean up.
      Kernel.send(owner, :finish)

      assert_receive {:DOWN, ^session_ref, :process, ^pid, _reason}, 1_000
      assert_receive {:DOWN, ^task_ref, :process, ^task_pid, _reason}, 1_000
    end

    test "the owner crashing mid tool round kills the tool workers" do
      # The same mechanism as above, covering the half nothing else can:
      # tool workers are `spawn_monitor`'d and never linked, so the runtime
      # kills nothing for them when the session goes. Only `terminate/2` ->
      # `__release__/1` -> `Dispatcher.shutdown/1` does, and only `trap_exit`
      # gets the session to `terminate/2` on an owner exit at all. The same
      # caveat applies: this pins the flag and the cleanup, not `handle_info/2`
      # clause scoping, because no message reaches those clauses here.
      test_pid = self()
      client = Mock.client(&Mock.stream(&1, {:agent, :weather}))
      {owner, pid} = start_session_under_owner(client, tools: [slow_tool(test_pid)])

      {:ok, _ref} = Session.send(pid, "What is the weather in London?")
      assert_receive {:worker, worker_pid}, 2_000
      worker_ref = Process.monitor(worker_pid)

      # A session that terminates on an abnormal reason reports it, dumping its
      # whole state — correct, and a screenful of noise for a run in which
      # nothing went wrong. Captured, not silenced: this is the only place the
      # suite provokes it on purpose.
      ExUnit.CaptureLog.capture_log(fn ->
        Process.exit(owner, :boom)

        assert_receive {:DOWN, ^worker_ref, :process, ^worker_pid, _reason}, 1_000
      end)
    end

    test "a request task that dies without a result fails the round and the session lives" do
      # The row that separates a task's exit from a task's failure: this task
      # is killed before it can send anything back, so `stream_task` still
      # holds its pid when the exit arrives, and that — not the exit reason —
      # is what makes the round a failure. The subscriber gets the terminal
      # event it is owed and the session stays up for the next request.
      test_pid = self()
      pid = Mock.client(gated_stream(test_pid)) |> start_session([])

      {:ok, ref} = Session.send(pid, "Write a haiku about the sky.")
      assert_receive {:request_started, task_pid}, 500

      Process.exit(task_pid, :kill)

      assert_receive {:anthropix, ^pid, ^ref, {:error, %Anthropix.Agent.Error{}}}, 1_000
      assert Process.alive?(pid)

      # A round-trip, so "alive" means answering rather than merely not yet
      # dead, and the failed request is genuinely cleared rather than left
      # marked busy.
      assert :sys.get_state(pid).ref == nil
    end

    test "a request task exiting :normal without a result still fails the round" do
      # `:normal` is the reason a reason-based check waves through, and the one
      # a result-based check must not. The task here has sent nothing back —
      # `stream_task` still holds its pid — so the round is unanswered however
      # gracefully the task ended, and the subscriber is still owed a terminal
      # event. Delivered as a message rather than by actually exiting the task
      # `:normal`, because a Task that returns normally returns a result, which
      # is the case this is the opposite of.
      test_pid = self()
      pid = Mock.client(gated_stream(test_pid)) |> start_session([])

      {:ok, ref} = Session.send(pid, "Write a haiku about the sky.")
      assert_receive {:request_started, task_pid}, 500

      Kernel.send(pid, {:EXIT, task_pid, :normal})

      assert_receive {:anthropix, ^pid, ^ref, {:error, %Anthropix.Agent.Error{}}}, 1_000
      assert Process.alive?(pid)
    end

    test "a successful request emits one terminal event despite the task's exit following it" do
      # Every successful request delivers `{task.ref, result}`, then
      # `{:EXIT, task_pid, :normal}`, then the `:DOWN` — the task's exit
      # always arrives after its result. Those two trailing messages are
      # bookkeeping, and an EXIT clause that read them as a failed round would
      # emit a second terminal event for a request that already succeeded.
      test_pid = self()
      pid = Mock.client(gated_stream(test_pid)) |> start_session([])

      {:ok, ref} = Session.send(pid, "Write a haiku about the sky.")
      assert_receive {:request_started, task_pid}, 500
      task_ref = :sys.get_state(pid).stream_task.ref

      Kernel.send(task_pid, :release)

      # Collected rather than pattern-matched one at a time: the refute below
      # matches on any ref, deliberately, so nothing from this request may be
      # left unread to satisfy it for the wrong reason.
      events = collect_until_terminal(pid, ref)
      assert {:done, %Result{}} = List.last(events)

      # Cannot fail: `collect_until_terminal/3` returns at the first terminal
      # payload, so its result holds exactly one by construction. Kept for the
      # convention this file already follows, not counted as coverage — the
      # gate for a spurious second terminal is the `refute_receive` below.
      assert Enum.count(events, &terminal?/1) == 1

      # Repeats the pair the task itself already sent, so the assertion does
      # not rest on when the originals happened to land.
      Kernel.send(pid, {:EXIT, task_pid, :normal})
      Kernel.send(pid, {:DOWN, task_ref, :process, task_pid, :normal})

      # A round-trip through the session: both messages above have been
      # handled by the time this returns.
      assert :sys.get_state(pid).ref == nil

      # Any ref, not just this one — a spurious second terminal would be
      # emitted after `ref` was cleared, and so would carry `nil`.
      refute_receive {:anthropix, ^pid, _any_ref, _payload}, 200
      assert Process.alive?(pid)
    end

    test "a supervisor's :shutdown reaches terminate/2 and kills the tool workers" do
      # `:shutdown` is an exit signal like any other, so before `trap_exit` it
      # killed the session outright and its workers outlived it. A session in
      # a supervision tree, stopped by its supervisor mid tool round, is the
      # ordinary way that happens.
      test_pid = self()
      client = Mock.client(&Mock.stream(&1, {:agent, :weather}))
      pid = start_session(client, tools: [slow_tool(test_pid)])

      {:ok, _ref} = Session.send(pid, "What is the weather in London?")
      assert_receive {:worker, worker_pid}, 2_000
      worker_ref = Process.monitor(worker_pid)

      stop_supervised!(Session)

      assert_receive {:DOWN, ^worker_ref, :process, ^worker_pid, _reason}, 1_000
    end
  end

  describe "subscriber default" do
    test "without an explicit :subscriber, events reach the process that started the session" do
      # Deliberately bypasses `start_session/2`, which always merges
      # `subscriber: self()` — that would hide exactly the bug this pins.
      # `Session.start_link/2` is called directly with no `:subscriber` at all,
      # to hold the option's own `@doc` ("Defaults to the caller.") against the
      # process that actually calls `start_link/2`, not whatever `state.owner`
      # happens to hold.
      client = Mock.client(&Mock.stream(&1, :messages))
      opts = Keyword.delete(@defaults, :subscriber)

      {:ok, pid} = Session.start_link(client, opts)

      # `Process.alive?/1` before `GenServer.stop/1` is a TOCTOU race: it only
      # ever said the process was alive a moment ago. `on_exit` runs after the
      # test process — this session's parent — has died, so the session is
      # already on its way out, and the wider that window gets the more often
      # the guard is true and the `stop` then finds nothing. Tolerate that one
      # outcome instead of testing for it.
      #
      # `{:noproc, _}` only, never a bare `:exit`: a cleanup that swallows
      # every exit reason would hide a genuine failure to shut down. Measured
      # on this OTP — stopping an already-dead process exits with
      # `{:noproc, {GenServer, :stop, [pid, :normal, :infinity]}}`.
      on_exit(fn ->
        try do
          GenServer.stop(pid)
        catch
          :exit, {:noproc, _} -> :ok
        end
      end)

      assert {:ok, ref} = Session.send(pid, "Write a haiku about the sky.")
      assert_receive {:anthropix, ^pid, ^ref, {:done, %Result{}}}, 1_000
    end
  end

  describe "path equivalence" do
    # A plug that reports the request body to the test before answering it, so
    # the two transports can be compared on what they send as well as on what
    # they return. `Plug.Parsers.call/2` returns an already-parsed conn
    # untouched, so parsing here and again inside `Mock` is safe.
    defp recording(tag, responder) do
      test_pid = self()

      fn conn ->
        opts = Plug.Parsers.init(parsers: [:json], json_decoder: Jason)
        conn = Plug.Parsers.call(conn, opts)
        Kernel.send(test_pid, {:request, tag, conn.body_params})
        responder.(conn)
      end
    end

    test "a tool conversation ends the same way through Agent.chat/3 and through Session" do
      # The two transports share Machine and Dispatcher precisely so they cannot
      # disagree. This is the test that catches them drifting.
      #
      # `{:agent, :weather}` names one conversation held in two forms: the
      # turn-counted streaming fixture, and the synchronous fixture derived from
      # it by the API's own assembly rules (see the comment above them in
      # `Anthropix.Mock`). Because the two fixtures are the same conversation,
      # everything compared below is the transport's doing and nothing is the
      # scenario's — which is the only footing on which `==` is worth asserting.
      #
      # One tool round, deliberately: a bare text answer would exercise neither
      # `Machine.tools_done/2`, nor the dispatcher, nor usage summed over more
      # than one response.
      tool =
        Anthropix.Tool.new!(
          name: "get_weather",
          description: "Get the weather",
          input_schema: %{"type" => "object"},
          function: fn _ -> {:ok, "17 degrees and raining"} end
        )

      params = [model: "claude-3-haiku-20240307", max_tokens: 1024]
      question = "What is the weather in London?"

      sync_client = Mock.client(recording(:sync, &Mock.respond(&1, {:agent, :weather})))
      agent = Anthropix.Agent.init(sync_client, [tool], max_iterations: 5)

      {:ok, sync} =
        Anthropix.Agent.chat(agent, params ++ [messages: [%{role: "user", content: question}]])

      stream_client = Mock.client(recording(:stream, &Mock.stream(&1, {:agent, :weather})))
      pid = start_session(stream_client, tools: [tool])

      {:ok, ref} = Session.send(pid, question)
      assert_receive {:anthropix, ^pid, ^ref, {:done, streamed}}, 2_000

      # The final answer, and the whole assembled response it was read from.
      # `content`, `stop_reason` and `usage` on the streamed side are built up
      # from `message_start`, the deltas and `message_delta`; `id`, `model`,
      # `role` and `type` are carried through from `message_start`. All of it
      # has to arrive at the shape the synchronous path is handed whole.
      assert Anthropix.Agent.Result.text(streamed) == Anthropix.Agent.Result.text(sync)
      assert streamed.response["stop_reason"] == sync.response["stop_reason"]
      assert streamed.response == sync.response

      # Usage is the field most likely to drift, because the streaming path
      # assembles it from `message_start` plus `message_delta` while the
      # synchronous path reads it whole, and the two merges are deliberate
      # opposites: `Anthropix.merge_stream_usage/2` overwrites within one
      # response, `Machine.sum_turn_usage/2` adds across responses. The
      # expected numbers are named outright rather than left as "whatever both
      # produced": input 10 + 20, output 5 + 10. An output of 17 would mean the
      # streaming path had added `message_delta`'s cumulative snapshot to
      # `message_start`'s partial count instead of overwriting it.
      assert streamed.usage == sync.usage
      assert sync.usage == %{"input_tokens" => 30, "output_tokens" => 15}

      # The conversation itself, not merely its length. A caller resuming from
      # one path's `messages` must be able to resume from the other's, so the
      # roles, the assistant turn's `tool_use` blocks and the user turn's
      # `tool_result` blocks all have to agree — a length check alone would
      # pass on two transcripts that no longer describe the same exchange.
      assert length(streamed.messages) == length(sync.messages)
      assert Enum.map(streamed.messages, & &1.role) == Enum.map(sync.messages, & &1.role)
      assert Enum.map(sync.messages, & &1.role) == ["user", "assistant", "user", "assistant"]

      assert [_question, streamed_tool_use, streamed_tool_result, _answer] = streamed.messages
      assert [_question, sync_tool_use, sync_tool_result, _answer] = sync.messages
      assert streamed_tool_use.content == sync_tool_use.content
      assert [%{"type" => "tool_use", "name" => "get_weather"}] = sync_tool_use.content
      assert streamed_tool_result.content == sync_tool_result.content

      # A successful result carries no `is_error` key at all — `Dispatcher`
      # sets it only on failures — so the success shape is pinned positively
      # rather than by asserting a key that is absent on both sides.
      assert [%{"type" => "tool_result", "content" => "17 degrees and raining"}] =
               sync_tool_result.content

      refute Enum.any?(sync_tool_result.content, &Map.has_key?(&1, "is_error"))

      assert streamed.messages == sync.messages

      # Nothing above distinguishes the two `%Result{}` structs, so say so
      # directly: whatever fields `Result` grows later are covered by this.
      assert streamed == sync

      # And they agree going up, too — the same two requests carrying the same
      # conversation. `:stream` is the one key that must differ, and is the
      # only thing dropped before comparing; `:tools` and the API params are
      # compared along with everything else.
      assert_received {:request, :sync, sync_round_1}
      assert_received {:request, :sync, sync_round_2}
      assert_received {:request, :stream, streamed_round_1}
      assert_received {:request, :stream, streamed_round_2}

      assert Map.delete(streamed_round_1, "stream") == Map.delete(sync_round_1, "stream")
      assert Map.delete(streamed_round_2, "stream") == Map.delete(sync_round_2, "stream")
      assert sync_round_1["stream"] == false
      assert streamed_round_1["stream"] == true
    end
  end
end
