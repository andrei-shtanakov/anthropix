defmodule Anthropix.Tool.DispatcherTest do
  use ExUnit.Case, async: true
  alias Anthropix.Tool.Dispatcher

  describe "encode_content/1" do
    test "passes a binary through untouched" do
      assert {:ok, "already a string"} = Dispatcher.encode_content("already a string")
    end

    test "JSON encodes a map" do
      assert {:ok, json} = Dispatcher.encode_content(%{"temp" => 21})
      assert Jason.decode!(json) == %{"temp" => 21}
    end

    test "JSON encodes lists, numbers, booleans and nil" do
      assert {:ok, "[1,2]"} = Dispatcher.encode_content([1, 2])
      assert {:ok, "21"} = Dispatcher.encode_content(21)
      assert {:ok, "true"} = Dispatcher.encode_content(true)
      assert {:ok, "null"} = Dispatcher.encode_content(nil)
    end

    test "reports a struct with no encoder as not encodable" do
      assert {:error, :not_json_encodable} = Dispatcher.encode_content(%URI{})
    end

    test "reports a pid as not encodable" do
      assert {:error, :not_json_encodable} = Dispatcher.encode_content(self())
    end

    test "rescues from exceptions during encoding" do
      # Improper list [1 | 2] raises FunctionClauseError in Jason.encode/1
      assert {:error, :not_json_encodable} = Dispatcher.encode_content([1 | 2])
    end
  end

  defp tool(name, fun, opts \\ []) do
    Anthropix.Tool.new!(
      [name: name, description: "test tool", input_schema: %{"type" => "object"}, function: fun] ++
        opts
    )
  end

  defp tool_use(id, name, input \\ %{}) do
    %{"type" => "tool_use", "id" => id, "name" => name, "input" => input}
  end

  # Drives the dispatcher to completion the way a blocking caller would.
  #
  # It matches start/3's verdict before receiving anything — a batch of
  # only-unknown tool names is already complete and no message will ever arrive.
  #
  # The receive is **selective**, and that is not a detail: an unselective one
  # would swallow the {:enter, _} / {:leave, _} trace the concurrency test
  # relies on, leaving an empty mailbox and an assertion that passes on nothing.
  # It matches only this dispatcher's own ref namespace and only :DOWN messages
  # for monitors it holds.
  defp drain({:complete, results}), do: results

  defp drain({:continue, state}), do: drain(state)

  defp drain(%{ref: ref, monitors: monitors} = state) do
    receive do
      {^ref, _payload} = message ->
        step(state, message)

      {:DOWN, monitor_ref, :process, _pid, _reason} = message
      when is_map_key(monitors, monitor_ref) ->
        step(state, message)
    after
      2_000 -> flunk("dispatcher never completed")
    end
  end

  defp step(state, message) do
    case Dispatcher.handle(state, message) do
      {:continue, state} -> drain(state)
      {:complete, results} -> results
      {:cancelled, state} -> drain(state)
    end
  end

  describe "start/3 and handle/2" do
    test "returns one result per tool_use, in the original order" do
      tools = [
        tool("slow", fn _ -> Process.sleep(60) && {:ok, "slow"} end),
        tool("fast", fn _ -> {:ok, "fast"} end)
      ]

      uses = [tool_use("toolu_slow", "slow"), tool_use("toolu_fast", "fast")]

      assert [first, second] = drain(Dispatcher.start(uses, tools, 2))
      assert first["tool_use_id"] == "toolu_slow"
      assert first["content"] == "slow"
      assert second["tool_use_id"] == "toolu_fast"
    end

    test "never exceeds the concurrency window" do
      test_pid = self()

      counting = fn id ->
        fn _ ->
          send(test_pid, {:enter, id})
          Process.sleep(40)
          send(test_pid, {:leave, id})
          {:ok, id}
        end
      end

      tools = for i <- 1..4, do: tool("t#{i}", counting.("t#{i}"))
      uses = for i <- 1..4, do: tool_use("toolu_#{i}", "t#{i}")

      results = drain(Dispatcher.start(uses, tools, 2))
      assert length(results) == 4

      # Replay the enter/leave trace: concurrency must never have gone above 2.
      trace =
        Stream.repeatedly(fn ->
          receive do
            msg -> msg
          after
            0 -> nil
          end
        end)
        |> Enum.take_while(& &1)

      {_final, peak} =
        Enum.reduce(trace, {0, 0}, fn
          {:enter, _}, {n, peak} -> {n + 1, max(peak, n + 1)}
          {:leave, _}, {n, peak} -> {n - 1, peak}
        end)

      assert peak <= 2

      # Guard against the assertion above passing on an empty trace: if drain/1
      # ever swallows these messages again, this fails first and says why.
      assert length(trace) == 8, "the enter/leave trace must survive drain/1"
    end

    test "an unknown tool name becomes an error result without running anything" do
      assert [result] = drain(Dispatcher.start([tool_use("toolu_1", "nope")], [], 1))
      assert result["is_error"]
      assert result["content"] == "Unknown tool: nope"
    end

    test "one tool failing leaves its siblings intact" do
      tools = [tool("boom", fn _ -> raise "nope" end), tool("fine", fn _ -> {:ok, "fine"} end)]
      uses = [tool_use("toolu_boom", "boom"), tool_use("toolu_fine", "fine")]

      assert [failed, ok] = drain(Dispatcher.start(uses, tools, 2))
      assert failed["is_error"]
      assert ok["content"] == "fine"
    end

    test "a tool that outlives its deadline becomes a timeout result" do
      tools = [
        tool("slow", fn _ -> Process.sleep(5_000) end, timeout: 50),
        tool("quick", fn _ -> {:ok, "done"} end, timeout: 5_000)
      ]

      uses = [tool_use("toolu_slow", "slow"), tool_use("toolu_quick", "quick")]

      assert [slow, quick] = drain(Dispatcher.start(uses, tools, 2))
      assert slow["content"] == "The tool timed out after 50ms"
      assert quick["content"] == "done"
    end

    test "a timeout frees its slot for the next queued tool" do
      tools = [
        tool("slow", fn _ -> Process.sleep(5_000) end, timeout: 40),
        tool("after", fn _ -> {:ok, "ran"} end)
      ]

      uses = [tool_use("toolu_slow", "slow"), tool_use("toolu_after", "after")]

      # Window of one: the second tool can only start once the first times out.
      assert [_slow, second] = drain(Dispatcher.start(uses, tools, 1))
      assert second["content"] == "ran"
    end

    test "a late reply arriving after a timeout does not replace the timeout result" do
      # Driven through handle/2 directly rather than racing a sleep. A worker
      # killed inside Process.sleep never reaches its send, so a timing-based
      # version of this test would exercise timeout -> :DOWN -> nothing and
      # never produce the late reply it is named for — leaving the timed_out
      # marker pinned by nothing.
      tools = [tool("racer", fn _ -> {:ok, "too late"} end, timeout: 20)]

      assert {:continue, state} = Dispatcher.start([tool_use("toolu_1", "racer")], tools, 1)
      assert [pid] = Map.keys(state.active)
      ref = state.ref

      # 1. The deadline fires first and chooses the outcome.
      assert {:continue, state} = Dispatcher.handle(state, {ref, {:tool_timeout, pid}})
      assert %{timed_out: true} = state.active[pid]

      # 2. The worker's reply lands afterwards and must not win.
      outcome = {:returned, {:ok, "too late"}}
      assert {:continue, state} = Dispatcher.handle(state, {ref, {pid, {:outcome, outcome}}})
      assert %{timed_out: true} = state.active[pid], "the entry must stay until its :DOWN"

      # 3. The :DOWN releases the slot, exactly once.
      monitor_ref = state.active[pid].monitor_ref
      down = {:DOWN, monitor_ref, :process, pid, :killed}
      assert {:complete, [result]} = Dispatcher.handle(state, down)

      assert result["content"] == "The tool timed out after 20ms"
    end

    test "a reply that beats its deadline wins over the timeout" do
      # The mirror of the late-reply test: same three messages, first two
      # swapped. A second, still-running tool keeps the batch at {:continue,
      # _} once the racer settles, so the post-drop state is observable. With
      # only the racer in flight, its own outcome would finish the whole
      # batch and collapse handle/2's return to {:complete, results} — which
      # carries no state — leaving no way to feed it the stale messages below
      # and actually exercise the lookup-miss branch they are meant to prove.
      tools = [
        tool("racer", fn _ -> {:ok, "in time"} end, timeout: 20),
        tool("pending", fn _ -> Process.sleep(5_000) end)
      ]

      uses = [tool_use("toolu_racer", "racer"), tool_use("toolu_pending", "pending")]

      assert {:continue, state} = Dispatcher.start(uses, tools, 2)
      ref = state.ref

      {pid, entry} =
        Enum.find(state.active, fn {_pid, entry} -> entry.tool_use["id"] == "toolu_racer" end)

      monitor_ref = entry.monitor_ref

      outcome = {:returned, {:ok, "in time"}}
      assert {:continue, state} = Dispatcher.handle(state, {ref, {pid, {:outcome, outcome}}})
      assert state.results[entry.index]["content"] == "in time"
      refute Map.has_key?(state.active, pid)

      # The now-stale timeout is a lookup miss — the entry is genuinely gone
      # from `active` — and leaves the state untouched.
      assert {:continue, ^state} = Dispatcher.handle(state, {ref, {:tool_timeout, pid}})

      # The stale :DOWN is a lookup miss too, and it never reaches
      # handle_down/4 at all: the outcome above already ran through drop/2,
      # which removed monitor_ref from `monitors`, so handle/2's
      # is_map_key(monitors, monitor_ref) guard rejects this message before
      # dispatching on it. It falls to the catch-all, and the state comes
      # back whole and unchanged.
      assert {:continue, ^state} =
               Dispatcher.handle(state, {:DOWN, monitor_ref, :process, pid, :normal})
    end

    test "a message for an entry that has already settled is ignored" do
      # This is what replaces stage one's explicit mailbox flush: a lookup miss
      # rather than a timing-sensitive receive ... after 0.
      #
      # A second, still-running tool keeps the batch at {:continue, _} once
      # "done" settles, so the duplicate outcome below lands on a state where
      # the pid is truly absent from `active`. Without it, the single tool's
      # own outcome would already complete the batch, and replaying the same
      # deterministic outcome against the pre-drop state would reprocess the
      # entry from scratch and land on an identical result by coincidence —
      # proving nothing about the lookup-miss path this test is named for.
      tools = [
        tool("done", fn _ -> {:ok, "v"} end),
        tool("pending", fn _ -> Process.sleep(5_000) end)
      ]

      uses = [tool_use("toolu_done", "done"), tool_use("toolu_pending", "pending")]

      assert {:continue, state} = Dispatcher.start(uses, tools, 2)
      ref = state.ref

      {pid, _entry} =
        Enum.find(state.active, fn {_pid, entry} -> entry.tool_use["id"] == "toolu_done" end)

      outcome = {:returned, {:ok, "v"}}
      assert {:continue, state} = Dispatcher.handle(state, {ref, {pid, {:outcome, outcome}}})
      refute Map.has_key?(state.active, pid)

      # A duplicate outcome for the same, now-absent, pid is a lookup miss
      # and changes nothing.
      assert {:continue, ^state} = Dispatcher.handle(state, {ref, {pid, {:outcome, outcome}}})
    end

    test "a window of zero or less raises rather than deadlocking" do
      # With no window, nothing is dispatched and the queue stays put: the
      # verdict would be {:continue, _} for a batch no message will ever arrive
      # for. Stage one raised ArgumentError on the same input; a silent deadlock
      # would be the regression.
      tools = [tool("t", fn _ -> {:ok, "v"} end)]
      uses = [tool_use("toolu_1", "t")]

      assert_raise ArgumentError, ~r/max_concurrency must be a positive integer/, fn ->
        Dispatcher.start(uses, tools, 0)
      end

      assert_raise ArgumentError, fn -> Dispatcher.start(uses, tools, -1) end
      assert_raise ArgumentError, fn -> Dispatcher.start(uses, tools, nil) end
    end

    test "no stacktrace reaches the content" do
      tools = [tool("boom", fn _ -> raise "kaboom" end)]

      assert [result] = drain(Dispatcher.start([tool_use("toolu_1", "boom")], tools, 1))
      refute result["content"] =~ "dispatcher.ex"
      refute result["content"] =~ "kaboom"
    end
  end

  describe "cancel/1" do
    test "queued tools do not start" do
      test_pid = self()

      watcher = fn id ->
        fn _ ->
          send(test_pid, {:started, id})
          Process.sleep(40)
          {:ok, id}
        end
      end

      tools = for i <- 1..3, do: tool("t#{i}", watcher.("t#{i}"))
      uses = for i <- 1..3, do: tool_use("toolu_#{i}", "t#{i}")

      # Window of one: only the first tool can have started.
      {:continue, state} = Dispatcher.start(uses, tools, 1)
      assert_receive {:started, "t1"}, 500

      assert {:continue, state} = Dispatcher.cancel(state)

      # Not just "nothing starts" (mode: :draining alone already guarantees
      # that via fill/1's short-circuit) but that the queue itself is gone —
      # the behaviour cancel/1's docstring actually promises.
      assert state.queue == []

      assert {:cancelled, _state} = drain_until_cancelled(state)

      refute_receive {:started, "t2"}, 200
      refute_receive {:started, "t3"}, 0
    end

    test "a tool already running finishes normally" do
      test_pid = self()

      tools = [
        tool("running", fn _ ->
          send(test_pid, {:started, "running"})
          Process.sleep(60)
          send(test_pid, {:finished, "running"})
          {:ok, "done"}
        end)
      ]

      {:continue, state} = Dispatcher.start([tool_use("toolu_1", "running")], tools, 1)
      assert_receive {:started, "running"}, 500

      assert {:continue, state} = Dispatcher.cancel(state)
      assert {:cancelled, _state} = drain_until_cancelled(state)

      # It was not killed: it ran to completion.
      assert_received {:finished, "running"}
    end

    test "cancelling with an empty queue still drains the active set" do
      tools = [tool("only", fn _ -> Process.sleep(40) && {:ok, "x"} end)]
      {:continue, state} = Dispatcher.start([tool_use("toolu_1", "only")], tools, 4)

      assert {:continue, state} = Dispatcher.cancel(state)
      assert {:cancelled, _state} = drain_until_cancelled(state)
    end

    test "with workers still running the verdict is :continue" do
      # The driver is told to keep feeding messages in, and learns it from the
      # verdict rather than by reading state.active for itself.
      tools = [tool("running", fn _ -> Process.sleep(40) && {:ok, "x"} end)]
      {:continue, state} = Dispatcher.start([tool_use("toolu_1", "running")], tools, 1)

      assert {:continue, draining} = Dispatcher.cancel(state)
      assert draining.mode == :draining
      assert map_size(draining.active) == 1
    end

    test "with nothing left running the verdict is :cancelled immediately" do
      # The reachable route to an empty active set is the second call: cancel,
      # drain, then cancel again — what a Session does when a subscriber races a
      # terminal event, since cancellation is meant to be idempotent. Nothing is
      # running, so no message will ever arrive to tell the driver the drain is
      # over; the verdict has to. A bare state would leave it waiting for one.
      tools = [tool("only", fn _ -> {:ok, "x"} end)]

      {:continue, state} = Dispatcher.start([tool_use("toolu_1", "only")], tools, 1)

      assert {:continue, state} = Dispatcher.cancel(state)
      assert {:cancelled, drained} = drain_until_cancelled(state)
      assert map_size(drained.active) == 0

      assert {:cancelled, ^drained} = Dispatcher.cancel(drained)
    end

    test "a batch that completes normally is undisturbed by the draining machinery" do
      # Renamed from "cancelling after completion...", which never called
      # cancel/1 — and could not: a completed batch returns {:complete, results}
      # and carries no state to cancel. What it actually pins is the baseline
      # the cancel/1 tests are read against: adding cancellation did not change
      # what an uncancelled batch returns.
      tools = [tool("fast", fn _ -> {:ok, "fast"} end)]

      assert [result] = drain(Dispatcher.start([tool_use("toolu_1", "fast")], tools, 1))
      assert result["content"] == "fast"
    end

    test "active tools keep their deadlines while draining" do
      # Without the timer surviving cancel, this would hang until the test's own
      # timeout rather than draining.
      tools = [tool("hung", fn _ -> Process.sleep(5_000) end, timeout: 60)]
      {:continue, state} = Dispatcher.start([tool_use("toolu_1", "hung")], tools, 1)

      assert {:continue, state} = Dispatcher.cancel(state)
      assert {:cancelled, _state} = drain_until_cancelled(state)
    end
  end

  describe "drain/1" do
    test "a drained dispatcher starts nothing further, with its queue still full" do
      # The distinction from cancel/1: the queue survives, so the caller can say
      # which tools never ran. That is also what makes fill/1's :draining clause
      # load-bearing — it is now the only thing stopping the queue.
      test_pid = self()

      tools = [
        tool("slow", fn _ ->
          Kernel.send(test_pid, {:ran, "slow"})
          Process.sleep(5_000)
          {:ok, "never"}
        end),
        tool("queued", fn _ ->
          Kernel.send(test_pid, {:ran, "queued"})
          {:ok, "should not run"}
        end)
      ]

      uses = [tool_use("toolu_1", "slow"), tool_use("toolu_2", "queued")]
      {:continue, state} = Dispatcher.start(uses, tools, 1)

      assert_receive {:ran, "slow"}, 500
      assert length(state.queue) == 1

      {:continue, drained} = Dispatcher.drain(state)

      assert drained.mode == :draining
      assert length(drained.queue) == 1, "drain/1 must keep the queue, unlike cancel/1"
      refute_received {:ran, "queued"}
      Dispatcher.shutdown(drained)
    end

    test "a queued tool never starts even when a slot frees" do
      # The real test of the guard: settling the active entry calls fill/1, and
      # only the :draining clause stops it dispatching the queued tool into the
      # slot that just opened.
      test_pid = self()

      tools = [
        tool("first", fn _ -> {:ok, "done"} end),
        tool("queued", fn _ ->
          Kernel.send(test_pid, {:ran, "queued"})
          {:ok, "should not run"}
        end)
      ]

      uses = [tool_use("toolu_1", "first"), tool_use("toolu_2", "queued")]
      {:continue, state} = Dispatcher.start(uses, tools, 1)
      {:continue, drained} = Dispatcher.drain(state)

      # Drive the active entry to completion; its slot frees inside fill/1.
      assert {:cancelled, settled} = drain_until_cancelled(drained)

      assert settled.active == %{}
      refute_received {:ran, "queued"}
      assert length(settled.queue) == 1
    end
  end

  describe "shutdown/1" do
    test "kills active workers rather than waiting for them" do
      test_pid = self()

      tools = [
        tool("long", fn _ ->
          send(test_pid, {:started, "long"})
          Process.sleep(3_000)
          send(test_pid, {:finished, "long"})
          {:ok, "never"}
        end)
      ]

      {:continue, state} = Dispatcher.start([tool_use("toolu_1", "long")], tools, 1)
      assert_receive {:started, "long"}, 500

      [pid] = Enum.map(state.active, fn {_ref, entry} -> entry.pid end)
      Dispatcher.shutdown(state)

      ref = Process.monitor(pid)
      assert_receive {:DOWN, ^ref, :process, ^pid, _reason}, 500
      refute_received {:finished, "long"}
    end

    test "no timeout message survives the shutdown" do
      # Killing the worker is not enough on its own: its timer is still armed,
      # and would fire into the mailbox of a driver that has stopped listening.
      tools = [tool("hung", fn _ -> Process.sleep(5_000) end, timeout: 50)]
      {:continue, state} = Dispatcher.start([tool_use("toolu_1", "hung")], tools, 1)
      ref = state.ref

      state = Dispatcher.shutdown(state)
      assert state.active == %{}

      # Well past the 50ms deadline the timer would have fired at.
      refute_receive {^ref, {:tool_timeout, _pid}}, 200
    end

    test "no :DOWN for a killed worker reaches the driver" do
      # The kill it performs would otherwise deliver a :DOWN into the mailbox of
      # a driver with nothing left to match it against. The monitor has to go
      # with the worker, and the state has to stop claiming to watch it.
      tools = [tool("hung", fn _ -> Process.sleep(5_000) end, timeout: 5_000)]
      {:continue, state} = Dispatcher.start([tool_use("toolu_1", "hung")], tools, 1)

      [entry] = Map.values(state.active)
      %{pid: pid, monitor_ref: monitor_ref} = entry

      state = Dispatcher.shutdown(state)
      assert state.monitors == %{}

      # The test's own monitor confirms the worker really is gone, so the refute
      # below cannot pass merely because nothing died. The reason is :killed or
      # :noproc depending on whether the kill lands before this monitor does;
      # either way it is dead.
      own_ref = Process.monitor(pid)
      assert_receive {:DOWN, ^own_ref, :process, ^pid, _reason}, 500

      refute_receive {:DOWN, ^monitor_ref, :process, ^pid, _reason}, 200
    end

    test "an outcome already waiting in the mailbox does not survive the shutdown" do
      # The worker is allowed to finish first, so its outcome and its :DOWN are
      # both queued before shutdown/1 is ever called. Cancelling a timer, killing
      # an already-dead pid and dropping a monitor does nothing about the outcome
      # sitting between them, and it would be left in the mailbox of a driver
      # that will never receive again.
      tools = [tool("quick", fn _ -> {:ok, "done"} end, timeout: 5_000)]
      {:continue, state} = Dispatcher.start([tool_use("toolu_1", "quick")], tools, 1)
      ref = state.ref
      [%{pid: pid, monitor_ref: monitor_ref}] = Map.values(state.active)

      # Polled rather than received: assert_receive would consume the very
      # messages the shutdown is supposed to deal with.
      wait_until(fn ->
        queued = mailbox()

        Enum.any?(queued, &match?({^ref, {^pid, {:outcome, _outcome}}}, &1)) and
          Enum.any?(queued, &match?({:DOWN, ^monitor_ref, :process, ^pid, _reason}, &1))
      end)

      Dispatcher.shutdown(state)

      assert mailbox() == []
    end

    test "a worker killed mid-execution leaves no outcome behind" do
      # The race the :DOWN wait exists for: shutdown/1 is called while the worker
      # is still running, microseconds from sending its outcome. Process.exit/2
      # only queues a signal, and a running worker can get its send in before it
      # is scheduled to handle one — so an immediate flush may look for a message
      # that does not exist yet, and find it in the mailbox a moment later.
      #
      # The flag is set by the tool function immediately before it returns, which
      # is a handful of reductions before the wrapper sends. That puts the kill
      # and the send within the same few microseconds of each other; which one
      # wins is up to the schedulers, and both sides must leave a clean mailbox.
      # Repeated, because one pass only samples one side.
      flag = :atomics.new(1, [])

      tools = [
        tool(
          "racing",
          fn _ ->
            :atomics.put(flag, 1, 1)
            {:ok, "raced"}
          end,
          timeout: 5_000
        )
      ]

      for _ <- 1..200 do
        :atomics.put(flag, 1, 0)
        {:continue, state} = Dispatcher.start([tool_use("toolu_1", "racing")], tools, 1)

        spin_until_set(flag)
        Dispatcher.shutdown(state)

        assert mailbox() == [], "the shutdown left #{inspect(mailbox())} behind"
      end
    end

    test "no outcome, timeout or :DOWN for the worker survives the shutdown" do
      # All three of the dispatcher's own message kinds queued at once: a 10ms
      # deadline that has already fired, and a 40ms reply that arrived after it
      # along with the worker's death. Nothing drains any of them in between, so
      # what shutdown/1 leaves behind is exactly what it failed to take back.
      tools = [tool("late", fn _ -> Process.sleep(40) && {:ok, "late"} end, timeout: 10)]

      {:continue, state} = Dispatcher.start([tool_use("toolu_1", "late")], tools, 1)
      ref = state.ref
      [%{pid: pid, monitor_ref: monitor_ref}] = Map.values(state.active)

      wait_until(fn ->
        queued = mailbox()

        {ref, {:tool_timeout, pid}} in queued and
          Enum.any?(queued, &match?({^ref, {^pid, {:outcome, _outcome}}}, &1)) and
          Enum.any?(queued, &match?({:DOWN, ^monitor_ref, :process, ^pid, _reason}, &1))
      end)

      Dispatcher.shutdown(state)

      assert mailbox() == []
    end

    test "an unrelated message and a foreign :DOWN both survive the shutdown" do
      # shutdown/1 runs in the caller's own process, and now blocks in a receive
      # there. A catch-all receive — or a bare {:DOWN, _, _, _, _} match — would
      # steal the caller's own messages and its own monitor replies on the way
      # past. It may only ever take its own.
      send(self(), :unrelated)
      {foreign_pid, foreign_ref} = spawn_monitor(fn -> :ok end)

      wait_until(fn ->
        Enum.any?(mailbox(), &match?({:DOWN, ^foreign_ref, :process, ^foreign_pid, _reason}, &1))
      end)

      tools = [tool("hung", fn _ -> Process.sleep(5_000) end, timeout: 5_000)]
      {:continue, state} = Dispatcher.start([tool_use("toolu_1", "hung")], tools, 1)

      Dispatcher.shutdown(state)

      assert [:unrelated, {:DOWN, ^foreign_ref, :process, ^foreign_pid, :normal}] = mailbox()
    end
  end

  describe "message hygiene" do
    test "an outcome that beats an already-fired timer takes the timeout message back" do
      # The microsecond-wide race, replayed deterministically: a 10ms deadline
      # and a 40ms reply, with nothing draining the mailbox in between. By the
      # time the driver looks, both messages are queued — and handling the
      # outcome completes the batch, so the driver never receives again.
      #
      # Process.cancel_timer/1 returns false here, and without the flush that
      # follows it the {ref, {:tool_timeout, pid}} stays in the caller's process
      # forever: ref is unique to this dispatcher, so nothing can ever match it.
      tools = [tool("late", fn _ -> Process.sleep(40) && {:ok, "late"} end, timeout: 10)]

      {:continue, state} = Dispatcher.start([tool_use("toolu_1", "late")], tools, 1)
      ref = state.ref
      [pid] = Map.keys(state.active)

      # Long enough for both, and read without draining either: consuming the
      # timeout here would be the one thing the dispatcher must do itself.
      Process.sleep(80)
      {:messages, queued} = Process.info(self(), :messages)
      assert {ref, {:tool_timeout, pid}} in queued, "the deadline must fire first"

      assert_receive {^ref, {^pid, {:outcome, _outcome}}} = message, 500
      assert {:complete, [result]} = Dispatcher.handle(state, message)
      assert result["content"] == "late"

      refute_received {^ref, {:tool_timeout, ^pid}}
      refute_received {:DOWN, _monitor_ref, :process, ^pid, _reason}
    end
  end

  # Feeds messages in until the dispatcher reports it has drained.
  defp drain_until_cancelled(%{ref: ref, monitors: monitors} = state) do
    receive do
      {^ref, _payload} = message ->
        cancel_step(state, message)

      {:DOWN, monitor_ref, :process, _pid, _reason} = message
      when is_map_key(monitors, monitor_ref) ->
        cancel_step(state, message)
    after
      2_000 -> flunk("dispatcher never drained")
    end
  end

  # Reads the mailbox without consuming any of it. For the shutdown tests this
  # is the honest instrument: refute_receive can only say a message did not
  # arrive within a window, while these assertions are about what is *still*
  # sitting there the moment shutdown/1 returns.
  defp mailbox do
    {:messages, messages} = Process.info(self(), :messages)
    messages
  end

  # Spins rather than blocks. Waking from a receive costs far more than the
  # window the race test is trying to land inside, so a blocking wait would put
  # the parent behind the worker every single time and sample only one side of
  # the race. The clock is consulted every 1_000 turns so the spin stays tight.
  defp spin_until_set(flag) do
    spin_until_set(flag, System.monotonic_time(:millisecond) + 1_000, 0)
  end

  defp spin_until_set(flag, deadline, turn) do
    cond do
      :atomics.get(flag, 1) == 1 ->
        :ok

      rem(turn, 1_000) == 0 and System.monotonic_time(:millisecond) > deadline ->
        flunk("the worker never reached its return")

      true ->
        spin_until_set(flag, deadline, turn + 1)
    end
  end

  defp wait_until(fun), do: wait_until(fun, System.monotonic_time(:millisecond) + 1_000)

  defp wait_until(fun, deadline) do
    cond do
      fun.() ->
        :ok

      System.monotonic_time(:millisecond) > deadline ->
        flunk("the mailbox never reached the expected state: #{inspect(mailbox())}")

      true ->
        Process.sleep(5)
        wait_until(fun, deadline)
    end
  end

  defp cancel_step(state, message) do
    case Dispatcher.handle(state, message) do
      {:cancelled, state} -> {:cancelled, state}
      {:continue, state} -> drain_until_cancelled(state)
      {:complete, _results} -> flunk("completed instead of cancelling")
    end
  end
end
