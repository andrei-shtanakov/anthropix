# Streaming Session — Phase B2 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Give `Anthropix.Session` its lifecycle: graceful cancellation, a request deadline, an owner-linked death that takes its resources with it, and a terminality invariant that survives every race — then document the public API.

**Architecture:** B1 built a session that runs a conversation to completion. B2 makes it possible to *stop* one, from three directions — the caller cancels, the deadline passes, or the owner dies — while keeping the promise that every accepted ref gets exactly one terminal event and nothing after it. Everything B2 adds is a new way to reach a terminal transition; the transition itself stays a single, idempotent path.

**Tech Stack:** Elixir 1.19.4 / OTP 28, GenServer with `trap_exit`, Req 0.5 streaming, NimbleOptions 1.1, ExUnit with Plug-based mocks. No new dependencies.

## Global Constraints

- **B2 completes the delivery unit begun by B1.** Same branch, `feat/streaming-session-phase-b`. B1 is at `8a25255`, unmerged and with no PR. **One pull request is opened after B2, covering both phases.**
- Base: `8a25255`. Suite starts at **175 tests, 0 failures** and must end green.
- `Anthropix.Session` is the only public module. Every public function keeps `@doc` and `@spec`; the `@moduledoc` is rewritten in Task 8.
- **No existing test may be rewritten to accommodate new code.** B1 spent its one exemption. Where a B1 test genuinely encodes behaviour B2 changes — the `@doc` wording tests are the likely candidates — bring it to the human partner rather than editing it.
- `mix compile --force --warnings-as-errors` and `mix docs` exit 0 after every task. `mix format` the files you touch; leave the eight files already unformatted on `main` alone.
- Tests must not use wall-clock delays to order events. Use the gated-plug pattern already in `session_test.exs` (a plug that reports it started and blocks on `receive` until released), controlled messages, or a deliberately constructed mailbox.

### The three inherited constraints

These come from phase A and from B1's final review. They are not suggestions; each has a task that exists to satisfy it.

**C1 — the `:draining` guard must become load-bearing before `Session` touches `cancel/1`.**
`Dispatcher.fill/1`'s `%{mode: :draining}` clause (`dispatcher.ex:252`) is currently redundant by construction: both paths into `:draining` clear the queue themselves, so no test can pin it. Phase A recorded exactly when that changes — "if a third path into `:draining` appears, or one of the two stops clearing the queue". B2 adds that third path. **Task 1 writes the RED test first**, and no task may wire `Session` to `Dispatcher.cancel/1` until it passes.

**C2 — the dispatcher's entry clause must be restricted to its own messages, not merely ordered below the others.**
B1's `handle_info(message, %{dispatcher: %Dispatcher{}})` (`session.ex:242`) matches *any* message once a dispatcher is live. It is harmless in B1 only because `stream_task` and `dispatcher` are mutually exclusive. B2 breaks that: under `trap_exit`, `{:EXIT, owner, reason}` can arrive mid tool round, and the loose clause would hand it to the dispatcher, which would return `{:continue, state}` unchanged — **silently swallowing the owner's death.** Task 2 fixes the routing *before* any `{:EXIT, _, _}` clause exists, so the fix is not load-bearing on clause order.

**C3 — every terminal transition passes through one idempotent release path.**
B1's `terminate_request/2` (`session.ex:379`) nils `stream_task` and `dispatcher` without releasing them. Harmless in B1, where a terminal only follows a settled round. In B2 the deadline and `cancel/2` can terminate a *live* round, and nilling a live `%Task{}` or a live dispatcher leaks it. Task 3 makes the shape

```elixir
state |> __release__() |> terminate_request(outcome)
```

the only route to a terminal, before anything new can reach it.

## Reference

- Spec: [`docs/superpowers/specs/2026-07-31-streaming-session-design.md`](../specs/2026-07-31-streaming-session-design.md) — read `## Cancellation and deadline`, `## Process model`, `### Signal handling` and `## Error model` before Task 4.
- B1 plan: [`2026-08-01-streaming-session-phase-b1.md`](2026-08-01-streaming-session-phase-b1.md)
- B1's final review, with the findings B2 inherits: `.superpowers/sdd/2026-08-01-streaming-session-phase-b1/b1-final-review.md`

## What B1 actually shipped

Written from the code at `8a25255`, not from B1's plan.

```elixir
# lib/anthropix/session.ex — public
Session.start_link(client, opts) :: GenServer.on_start()   # opts: :tools, :subscriber,
    # :max_iterations (required), :max_concurrency, :emit_thinking, plus base API params
Session.send(session, message, opts \\ []) :: {:ok, reference()} | {:error, :busy}
    # opts is currently accepted and ignored — documented as reserved. B2 makes :timeout live.
Session.__release__(t()) :: t()    # @doc false; kills the stream task and the tool workers

%Session{client:, owner:, subscriber:, tools:, params:, machine_opts:, emit_thinking:,
         ref:, machine:, stream_task:, dispatcher:}
```

`handle_info/2` clauses, in order (`session.ex:200, 211, 242, 251`):

1. `{pid, {:data, event}}` pinned on `%{stream_task: %Task{pid: pid}}` — live deltas
2. `{task_ref, result}` pinned on `%{stream_task: %Task{ref: task_ref}}` — the assembled response
3. `message` when `%{dispatcher: %Dispatcher{}}` — **the loose clause C2 replaces**
4. `_message` — the catch-all

Private helpers: `advance/1`, `start_request/2`, `classify/2`, `start_tools/2`, `tools_done/2`, `tool_name/2`, `terminate_request/2`, `emit/2`, `user_turn/1`.

```elixir
# lib/anthropix/tool/dispatcher.ex — @moduledoc false
Dispatcher.start(tool_uses, tools, max_concurrency) :: {:continue, t()} | {:complete, [map()]}
Dispatcher.handle(t(), term()) :: {:continue, t()} | {:complete, [map()]} | {:cancelled, t()}
Dispatcher.cancel(t()) :: {:continue, t()} | {:cancelled, t()}   # drains; CLEARS the queue
Dispatcher.shutdown(t()) :: t()                                   # kills; leaves nothing in the mailbox
%Dispatcher{ref:, tools:, max_concurrency:, queue:, active:, monitors:, results:, mode:}
```

`Anthropix.Agent.Error` already carries `:timeout` with its own `message/1` clause. B2 raises it; it does not need to add it.

## Measured facts you will rely on

- A **successful** request under `trap_exit` delivers, in this order: `{task.ref, result}`, then `{:EXIT, task_pid, :normal}`, then `{:DOWN, ref, :process, task_pid, :normal}`. **The task's exit is not evidence of failure; only the absence of a result is.**
- `{:data, _}` and `{task.ref, result}` are sent by the **same process**, so delivery is ordered: no `{:data, _}` can arrive after the result. The result clause's `Process.demonitor(task_ref, [:flush])` then removes the `:DOWN`.
- `Task.shutdown/2` **raises** when called by a process that is not the task's owner, regardless of whether the task is alive. From the owner on a finished task it returns `{:ok, :ok}`.
- `terminate/2` runs for `GenServer.stop/1` — which drives termination through a `sys` message — and **not** for a supervisor's `:shutdown`, an owner crash, or `:kill`. Under `trap_exit` (Task 4) that changes for the supervisor and owner cases.
- Tool workers are `spawn_monitor`'d and never linked. Nothing kills them implicitly on any path.
- A variable bound in a function head's **first** argument constrains a match in the **second**. Verified:
  ```elixir
  def route({ref, payload}, %Dispatcher{ref: ref}), do: {:mine, payload}
  # own ref -> {:mine, _}; foreign ref -> falls through; {:EXIT, _, _} -> falls through
  ```
  This is what makes C2 expressible without a guard function.

## File Structure

| File | Responsibility |
| --- | --- |
| `lib/anthropix/tool/dispatcher.ex` | Modify: add `drain/1` — enters `:draining` **keeping** the queue |
| `lib/anthropix/session.ex` | Modify: routing, release path, `trap_exit`, `cancel/2`, the deadline, docs |
| `test/anthropix/tool/dispatcher_test.exs` | Modify: the C1 RED test |
| `test/anthropix/session_test.exs` | Modify: everything else |
| `test/support/mock.ex` | Modify only if a scenario genuinely cannot be expressed |

---

### Task 1: `Dispatcher.drain/1`, and the test that makes the `:draining` guard load-bearing

Satisfies **C1**. Dispatcher only — `Session` is not touched.

`cancel/1` clears the queue, so `fill/1`'s `:draining` clause can never be reached with anything left to dispatch. B2's deadline needs the opposite: stop starting new work, but **keep** the queue, so the request can report which tools never ran. That third path is what turns the defensive clause into a live one.

**Files:**
- Modify: `lib/anthropix/tool/dispatcher.ex`
- Test: `test/anthropix/tool/dispatcher_test.exs`

**Interfaces:**
- Produces: `Dispatcher.drain(t()) :: {:continue, t()} | {:cancelled, t()}` and `Dispatcher.skipped(t()) :: [map()]`

- [ ] **Step 1: Write the failing tests**

```elixir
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
      assert {:cancelled, settled} = drive_until_settled(drained)

      assert settled.active == %{}
      refute_received {:ran, "queued"}
      assert length(settled.queue) == 1
    end

    test "skipped/1 names the tool uses that never ran" do
      tools = [tool("first", fn _ -> {:ok, "done"} end), tool("queued", fn _ -> {:ok, "no"} end)]
      uses = [tool_use("toolu_1", "first"), tool_use("toolu_2", "queued")]

      {:continue, state} = Dispatcher.start(uses, tools, 1)
      {:continue, drained} = Dispatcher.drain(state)

      assert [%{"id" => "toolu_2", "name" => "queued"}] = Dispatcher.skipped(drained)
    end
  end
```

`drive_until_settled/1` is a test helper: receive the dispatcher's own messages and feed them to `handle/2` until it answers `{:cancelled, _}` or `{:complete, _}`. Write it selectively — pin on the dispatcher's `ref` and its `monitors`, never a catch-all `receive`.

- [ ] **Step 2: Run them and watch them fail**

Run: `mix test test/anthropix/tool/dispatcher_test.exs`

Expected: FAIL — `function Anthropix.Tool.Dispatcher.drain/1 is undefined`.

- [ ] **Step 3: Add `drain/1` and `skipped/1`**

```elixir
  @doc """
  Stops starting new work while keeping the queue.

  The difference from `cancel/1` is the queue. `cancel/1` clears it, because a
  cancelled request has nothing to report. A deadline does: the caller is owed
  an answer about which tools never ran, and `skipped/1` is where that answer
  comes from.

  Keeping the queue is also what makes `fill/1`'s `:draining` clause
  load-bearing. Before this function existed, both paths into `:draining`
  emptied the queue themselves, so nothing could reach `fill/1` in that mode
  with anything left to dispatch and no test could pin the clause.
  """
  @spec drain(t()) :: {:continue, t()} | {:cancelled, t()}
  def drain(%__MODULE__{} = state), do: settle(%{state | mode: :draining})

  @doc """
  The tool uses that were queued and never started.

  Empty unless the dispatcher was drained by `drain/1` — `cancel/1` and
  `shutdown/1` clear the queue, so there is nothing left to name.
  """
  @spec skipped(t()) :: [map()]
  def skipped(%__MODULE__{queue: queue}), do: Enum.map(queue, fn {_index, tool_use} -> tool_use end)
```

Check the queue's element shape before writing `skipped/1` — read `fill/1` and `dispatch_one/1` to see what a queue entry actually is, and match that rather than the `{index, tool_use}` guessed here.

- [ ] **Step 4: Run the tests and watch them pass**

Run: `mix test test/anthropix/tool/dispatcher_test.exs && mix test`

- [ ] **Step 5: The mutation that C1 exists for**

Delete `defp fill(%__MODULE__{mode: :draining} = state), do: state` (`dispatcher.ex:252`).

Expected: **"a queued tool never starts even when a slot frees" FAILS**, because the freed slot dispatches the queued tool and `{:ran, "queued"}` arrives.

This is the phase-A carry discharged. Report the failure verbatim. If it does **not** fail, the clause is still unpinned and C1 is unsatisfied — stop and report rather than proceeding.

- [ ] **Step 6: Commit**

```bash
git add lib/anthropix/tool/dispatcher.ex test/anthropix/tool/dispatcher_test.exs
git commit -m "let a dispatcher drain without discarding its queue"
```

---

### Task 2: Restrict the session's dispatcher routing

Satisfies **C2**. No new behaviour — this narrows an existing clause so that Task 4's `{:EXIT, _, _}` cannot be swallowed by it, whatever order the clauses end up in.

**Files:**
- Modify: `lib/anthropix/session.ex`
- Test: `test/anthropix/session_test.exs`

- [ ] **Step 1: Write the failing test**

```elixir
    test "a foreign message is not consumed by the dispatcher during a tool round" do
      # B1's clause matched ANY message once a dispatcher was live and handed it
      # to Dispatcher.handle/2, which answers {:continue, state} for anything it
      # does not recognise — so a foreign message was silently absorbed. Under
      # trap_exit that would swallow {:EXIT, owner, reason}. The session must
      # route only the dispatcher's own ref and its own monitors to it.
      test_pid = self()
      pid = start_session(Mock.client(&Mock.stream(&1, {:agent, :weather})),
              tools: [gated_tool(test_pid)])

      {:ok, ref} = Session.send(pid, "Weather?")
      assert_receive {:tool_gate, gate_pid}, 1_000

      Kernel.send(pid, {:probe, self()})
      Kernel.send(pid, {:EXIT, spawn(fn -> :ok end), :some_reason})

      # The catch-all must be what sees these, not the dispatcher clause.
      assert :sys.get_state(pid).dispatcher != nil

      Kernel.send(gate_pid, :release)
      assert_receive {:anthropix, ^pid, ^ref, {:done, %Result{}}}, 2_000
    end
```

Assert the routing directly rather than only its consequence: add a probe that records which clause fired. The cheapest honest version is a second test that calls `Session.__route__/2` — do **not** add such a function. Instead prove it by the mutation in Step 4.

- [ ] **Step 2: Run it**

Expected: **PASSES against B1's code.** That is the problem — the consequence is invisible today because `Dispatcher.handle/2` returns the state unchanged. Say so in your report; the test earns its keep through Step 4's mutation, not through going red now.

- [ ] **Step 3: Narrow the clause**

Replace the loose clause at `session.ex:242` with two pinned ones:

```elixir
  # The dispatcher's own messages, and only those. `Dispatcher.handle/2` guards
  # the same two shapes internally, and B1 relied on that plus a `{:continue,
  # state}` answer for everything else — which meant every foreign message was
  # absorbed here and silently reported as "handled". Under `trap_exit` that
  # would swallow `{:EXIT, owner, reason}`.
  #
  # Repeating `ref` across the two arguments is a match constraint, not a
  # rebind: the message's ref must equal this dispatcher's.
  def handle_info({ref, _payload} = message, %{dispatcher: %Dispatcher{ref: ref}} = state) do
    dispatch(state, message)
  end

  def handle_info(
        {:DOWN, monitor_ref, :process, _pid, _reason} = message,
        %{dispatcher: %Dispatcher{monitors: monitors}} = state
      )
      when is_map_key(monitors, monitor_ref) do
    dispatch(state, message)
  end
```

with the shared body extracted:

```elixir
  defp dispatch(state, message) do
    case Dispatcher.handle(state.dispatcher, message) do
      {:continue, dispatcher} -> {:noreply, %{state | dispatcher: dispatcher}}
      {:complete, results} -> tools_done(state, results)
    end
  end
```

Leave `{:cancelled, _}` unmatched still — Task 5 adds it, and its comment already says so.

- [ ] **Step 4: The mutation that proves it**

Restore the loose clause (keep the new ones deleted) and add, temporarily, a `handle_info({:EXIT, _, _}, state)` clause **below** it that sends the test a marker. Confirm the marker never arrives — the loose clause absorbed it. Then restore the narrow clauses and confirm it does arrive.

Report both. This is the only way to show the fix matters before Task 4 exists.

- [ ] **Step 5: Commit**

```bash
git commit -m "route only the dispatcher's own messages to the dispatcher"
```

---

### Task 3: One idempotent release path to every terminal

Satisfies **C3**.

**Files:**
- Modify: `lib/anthropix/session.ex`
- Test: `test/anthropix/session_test.exs`

- [ ] **Step 1: Write the failing tests**

```elixir
  describe "terminal release" do
    test "a request that fails mid tool round releases its workers" do
      # terminate_request/2 used to nil `dispatcher` without releasing it. In B1
      # no terminal could follow a live round, so nothing leaked. B2's deadline
      # and cancel/2 both can, and this is the shape they will use.
      test_pid = self()
      # Drive a tool round, then deliver a failure for the round's own ref while
      # a worker is still running.
      ...
      assert_receive {:worker, worker_pid}, 2_000
      worker_ref = Process.monitor(worker_pid)

      # (deliver the terminal — see the task's note on how)
      assert_receive {:anthropix, ^pid, ^ref, {:error, %Error{}}}, 1_000
      assert_receive {:DOWN, ^worker_ref, :process, ^worker_pid, _}, 1_000
    end

    test "release is idempotent on the terminal path" do
      # Two terminals cannot happen, but the release must be safe if they did —
      # this is the property every later task depends on.
      ...
    end
  end
```

Write the elided parts yourself against the shipped code; do not invent a way to deliver a terminal that the session cannot actually produce. If B2 has no route yet that terminates a live round — it does not, until Task 5 — **construct it through the session's own mailbox** by sending the result clause a `{task_ref, {:error, reason}}` for the live round while a dispatcher is active, and say in the test comment that Task 5 makes this reachable through `cancel/2`.

- [ ] **Step 2: Run them and watch them fail**

Expected: the worker survives, so the `:DOWN` never arrives.

- [ ] **Step 3: Make the release path the only route**

```elixir
  defp terminate_request(state, outcome) do
    state = __release__(state)
    ...
  end
```

`__release__/1` already nils both fields, so the subsequent update must not re-nil them as if they were still live — read it and make the composition honest rather than duplicating the clearing.

- [ ] **Step 4: Both mutations, separately**

1. Remove `Task.shutdown` from `__release__/1` → a terminal-with-live-task test must FAIL.
2. Remove `Dispatcher.shutdown` from `__release__/1` → the worker test must FAIL.

Report both verbatim. Restore between them.

- [ ] **Step 5: Commit**

```bash
git commit -m "route every terminal through the release path"
```

---

### Task 4: `trap_exit`, the real owner, and signal handling

**Files:**
- Modify: `lib/anthropix/session.ex`
- Test: `test/anthropix/session_test.exs`

The spec's signal table is the contract:

| Signal | Response |
| --- | --- |
| `{:EXIT, owner, _reason}` | Hard cleanup, then stop — **for any reason, `:normal` included** |
| `{task.ref, result}` | Process it; mark the task finished |
| `{:EXIT, task_pid, _}` or `{:DOWN, …}` **after** a result | Bookkeeping only |
| `{:EXIT, task_pid, reason}` **without** a result | The round failed: terminal `%Error{reason: reason}`, session lives |
| `{:EXIT, other, reason}` | An internal defect. **Do not mask it blindly** |

- [ ] **Step 1: Write the failing tests** — one per row, plus:
  - owner exits `:normal` during an SSE request → the stream task is dead afterwards **and the session has stopped** (B1's measured behaviour was that both survived; this is the row that changes)
  - owner exits abnormally during a tool round → the tool workers are dead afterwards
  - a **successful** request emits exactly one terminal event despite `{:EXIT, task, :normal}` and `{:DOWN, …}` arriving after the result

- [ ] **Step 2: Run and watch them fail**

- [ ] **Step 3: Implement**

`Process.flag(:trap_exit, true)` in `init/1`. The owner is already threaded correctly from `start_link/2` — B1 fixed that; verify it before relying on it.

**Place the new `{:EXIT, _, _}` clauses above the dispatcher clauses.** Task 2 made that not strictly necessary; do it anyway, and say in the comment that the ordering is belt-and-braces over the pinned routing rather than the thing that makes it correct.

- [ ] **Step 4: Verify the supervisor path**

Under `trap_exit`, a supervisor's `:shutdown` now reaches `terminate/2`. Construct it — `start_supervised!` then `stop_supervised!` — and confirm the tool workers die. Then delete B1's comment claiming they survive it, which this task makes false.

- [ ] **Step 5: Commit** — `link the session's life to its owner's`

---

### Task 5: Graceful `cancel/2`

- [ ] `Session.cancel(session, ref) :: :ok` — idempotent and tolerant: cancelling a ref that is not the active request returns `:ok` and does nothing.
- [ ] Stop the SSE request immediately; start no further tools and no further round; let running tools finish or hit their own timeout; **discard** results that arrive during draining; emit no further intermediate events; when the round has drained, emit `:cancelled` and free the session.
- [ ] `{:error, :busy}` while draining — `send/3` must refuse, and a test must construct the draining window rather than hope for it.
- [ ] Add the `{:cancelled, _}` branch to `dispatch/2`, and delete the comment saying B2 will add it.
- [ ] Mutation: remove the "discard results during draining" rule → a test must catch a `:tool_result` event reaching the subscriber after cancellation.

Cancel uses `Dispatcher.cancel/1`, which clears the queue. Task 1's `drain/1` is the deadline's, not cancellation's — do not confuse them.

---

### Task 6: The request deadline

- [ ] `send/3`'s `opts` becomes live: `:timeout — :infinity | pos_integer()`, default `:infinity`. B1 documented it as reserved; replace that text.
- [ ] The timer starts when the request is accepted and is cancelled on any terminal outcome.
- [ ] On expiry: stop starting new work — `Dispatcher.drain/1`, not `cancel/1`, so the skipped tools can be named — and terminate with `{:error, %Error{reason: :timeout}}`.
- [ ] **The deadline is not a bound on time-to-terminal.** With graceful draining the terminal event can arrive later than the deadline by as much as the longest running tool has left. Say so in the `@doc`; do not describe it as a hard deadline.
- [ ] A timer that has already fired cannot be unfired: the race is settled by state, and the first terminal transition processed wins. Test a timer firing after `{:done, _}` and assert no second terminal event.
- [ ] Mutation: remove the timer cancellation on the terminal path → the late-timer test must fail.

---

### Task 7: Races and late messages

Driven by controlled messages and constructed mailboxes, never by real delays. Each is a test; none should need production code — **if one does, that is a finding, report it before fixing.**

- [ ] `cancel` and the terminal result arriving together
- [ ] the timer firing after `{:done, _}`
- [ ] `:DOWN` arriving after `{task.ref, result}`
- [ ] late `{:data, _}` after cancellation
- [ ] `send/3` while draining
- [ ] a tool completing at the exact moment of `cancel`
- [ ] a late `{:EXIT, task_pid, _}` for a **previous** request's task, after a new request has started
- [ ] **Terminality across all three terminals:** for every accepted ref exactly one of `{:done, _}`, `{:error, _}`, `:cancelled`, and nothing after it — checked by draining the subscriber's mailbox. B1 has this test for two terminals; extend it rather than replacing it.

---

### Task 8: Public documentation

- [ ] Rewrite `@moduledoc` for the finished contract: all three terminals, cancellation, the deadline's real meaning, owner-linked lifetime.
- [ ] Render the option schema — B1's review found the options documented nowhere a reader reaches (M2). State which are required and what `start_link/2` does on a bad one.
- [ ] The example gains tools and an `{:error, _}` branch (M3).
- [ ] Say that `usage` is per request and does not accumulate across `send/3` (M5).
- [ ] State honestly that `terminate/2` is best effort: it does not run when the session is killed with `:kill`, and there is no absolute cleanup guarantee without a supervising process this stage does not add.
- [ ] `{:tool_result, …}` carries no payload — **noise reduction, not a security boundary.** `{:done, result}` carries the whole conversation, tool results included. Say it rather than letting a reader infer a guarantee that is not there.

---

## B2 exit criteria

- [ ] C1 discharged: deleting `fill/1`'s `:draining` clause fails a named test
- [ ] C2 discharged: a foreign message and an `{:EXIT, _, _}` reach the catch-all, not the dispatcher
- [ ] C3 discharged: every terminal routes through `__release__/1`, both halves mutation-proved
- [ ] Exactly one terminal event per accepted ref across all three terminals, with nothing after it
- [ ] Owner death kills the stream task **and** the tool workers, from `:normal` and abnormal reasons alike
- [ ] `grep -nE "receive |Task.await|Process.sleep" lib/anthropix/session.ex` finds only the `@moduledoc` example
- [ ] `mix compile --force --warnings-as-errors` and `mix docs` clean
- [ ] Then, and only then: one PR covering B1 and B2 together

## Carried beyond B2

From B1's final review, deliberately not in scope here: `:max_concurrency` is unpinned on the session path (no fixture has two `tool_use` blocks in one round); `user_turn/1` has no catch-all, so a message that is neither binary nor list crashes the session and its owner. And from Task 5 of B1: a mid-round failure commits a history ending on a `tool_result` user turn, so the next request carries two consecutive user turns — pre-existing in `Machine`, shared with the synchronous path, and whoever fixes it must fix both.
