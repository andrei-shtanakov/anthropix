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

**C2 — the dispatcher's entry must be scoped to messages it owns. What matters is disjoint message domains, not clause order.**
B1's `handle_info(message, %{dispatcher: %Dispatcher{}})` (`session.ex:242`) matches *any* message once a dispatcher is live. It is harmless in B1 only because `stream_task` and `dispatcher` are mutually exclusive.

The domains, and they do not overlap:

- the dispatcher receives only messages carrying **its own** `ref`;
- a `:DOWN` reaches it only for a `monitor_ref` in **its own** `monitors`;
- everything else passes below;
- the final catch-all changes nothing.

> **CORRECTED 2026-08-01, by measurement.** This plan originally justified C2 by the owner's exit: that under `trap_exit`, `{:EXIT, owner, reason}` would arrive mid tool round and the loose clause would swallow it. **That is false, and no test can be built on it.** `:gen_server` matches `{'EXIT', Parent, Reason}` in its own loop and calls `terminate/2` directly, never reaching `handle_info/2`; and this session's owner is always its parent, because `start_link/2` passes the caller. Verified with a standalone 30-line probe, independent of this codebase: a parent's exit is invisible to `handle_info/2`, while a linked non-parent's exit is not. Measured again inside the session: with `trap_exit` on, an owner-exit test passes under the full revert to B1's loose clause **and** under both partial mutations.
>
> The narrowing stays. What was wrong was the justification, not the boundary: `Session` should not hand `Dispatcher` foreign messages merely because `Dispatcher` happens to answer `{:continue, state}` tolerantly today. But C2 is now **two claims of different strength**, and they must not be conflated:
>
> 1. **The `ref` constraint is a real gate, and it lands in Task 6.** It becomes load-bearing the moment a two-tuple with an observable effect can arrive mid tool round. `{:deadline, ref}` is exactly that. Task 6 must carry a RED test — a deadline firing during a live tool round is handled by `Session` — and must then mutate the `ref`-scoped clause back to a wide two-tuple clause and show the deadline being swallowed by the dispatcher, with the test failing. Measured in advance: this construction works.
> 2. **The `:DOWN` membership guard is a defensive routing constraint only, confirmed by inspection and not by any mutation gate.** `Dispatcher.handle/2` carries the same `is_map_key(monitors, _)` guard itself, so removing the session's copy changes which of two identical no-ops runs. **Do not claim the deadline test covers it.** It does not, and nothing currently planned will.

**The `{:EXIT, _, _}` clauses sit *below* the dispatcher clauses.** Pre-flight verified that placing them above lets clause order alone rescue the code, so the narrowing would be unpinnable by construction. Ownership-scoped matching is what makes the ordering irrelevant, which is the point: correctness resting on an incidental line ordering is worse than correctness resting on a scoped match.

**C3 — every terminal transition passes through one idempotent release path.**
B1's `terminate_request/2` (`session.ex:379`) nils `stream_task` and `dispatcher` without releasing them. Harmless in B1, where a terminal only follows a settled round. In B2 the deadline and `cancel/2` can terminate a *live* round, and nilling a live `%Task{}` or a live dispatcher leaks it. Task 3 makes the shape

```elixir
state |> __release__() |> terminate_request(outcome)
```

the only route to a terminal, before anything new can reach it.

## Tasks 4–8 are expanded just-in-time

Tasks 1–3 carry code. **Tasks 4–8 deliberately do not**, and must not be expanded in advance.

The evidence is B1's and this plan's pre-flight, and it points one way: all nine of B1's plan defects, and four of the five found in Tasks 1–3 here, were in speculative code or speculative mutation gates — invented fixtures, a duplicated helper, a test construction the shipped clause heads make impossible, mutations aimed at code that was already pinned or unreachable. Code written ahead of the codebase encodes guesses about the code, and the code is knowable; every such guess is avoidable waste. The prose tasks, by contrast, exposed three design contradictions cheaply, before a line was written.

**The order for each of Tasks 4–8, strictly:**

1. Fix the current tree and the results of the preceding task.
2. Expand **only the next** task into an executable brief.
3. Verify the real message and state contracts it depends on.
4. Write the RED tests and confirm *why* each fails.
5. Separately check that the mutation gate is constructible at all.
6. Only then hand GREEN to an implementer.
7. Move on only after the scoped review.

**Not allowed:**

- adding acceptance criteria after the implementation;
- treating an already-green test as a new RED;
- weakening a spec invariant to fit the current implementation;
- carrying a discovered defect forward without an explicit decision.

The spec remains the source of required behaviour. The just-in-time brief is how that behaviour is checked against the code as it actually stands.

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
- Produces: `Dispatcher.drain(t()) :: {:continue, t()} | {:cancelled, t()}`. **No `skipped/1`** — see Step 3.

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
      assert {:cancelled, settled} = drain_until_cancelled(drained)

      assert settled.active == %{}
      refute_received {:ran, "queued"}
      assert length(settled.queue) == 1
    end

  end
```

**Use the existing helper.** `drive_until_settled/1` does not need writing — `drain_until_cancelled/1` already exists at `test/anthropix/tool/dispatcher_test.exs:621`, is already selective on `ref` and `monitors`, and its `cancel_step/2` already handles `{:cancelled, _}`. Pre-flight ran all three tests against it unmodified. Do not write a second one.

- [ ] **Step 2: Run them and watch them fail**

Run: `mix test test/anthropix/tool/dispatcher_test.exs`

Expected: FAIL — `function Anthropix.Tool.Dispatcher.drain/1 is undefined`.

- [ ] **Step 3: Add `drain/1`**

```elixir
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
```

**No `skipped/1` in this task.** The plan originally paired one with `drain/1`, and pre-flight found it would be dead code: `Anthropix.Agent.Error` carries `reason, iterations, messages, usage, response` and has no field for skipped tool uses, so there is nowhere for the answer to surface. Extending `Error` would touch the synchronous path too. Task 6 adds it *if* it turns out to need it, at which point it will know where the value goes. Keeping the queue is what `drain/1` is for; naming its contents is a separate decision.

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

Carry the routing contract in the comment, not a note about line placement:

> Dispatcher clauses intentionally precede EXIT handling and must remain ownership-scoped; the owner-exit test pins that they cannot consume foreign lifecycle messages.

- [ ] **Step 4: The one-time demonstration, and why it is only that**

Restore the loose clause (keep the new ones deleted), add a temporary `handle_info({:EXIT, _, _}, state)` clause **below** it that sends the test a marker, and confirm the marker never arrives. Then restore the narrow clauses and confirm it does.

Pre-flight already ran this and it behaves as described. **Record it in the ledger and delete the probe.** It cannot become a committed test: with B1's dispatcher, no message produces a different observable outcome between loose and narrow routing, because `Dispatcher.handle/2`'s catch-all returns the state unchanged. The permanent gate arrives in Task 4 and is named there.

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

**The construction this plan originally proposed does not work, and pre-flight measured it.** Sending the result clause a `{task_ref, {:error, reason}}` while a dispatcher is live produces nothing: that clause is pinned on `%{stream_task: %Task{ref: task_ref}}`, and `stream_task` is `nil` whenever a dispatcher is live — the result clause nils it before `classify/2` ever reaches `start_tools/2`. The message falls to the catch-all and is dropped silently. B1's own comment about the two fields being mutually exclusive is exactly what defeats it.

The only way to build this test is to **inject the state**, using an instrument the suite already established (`session_test.exs:505`, "releasing twice changes nothing"):

```elixir
state =
  :sys.replace_state(pid, fn state ->
    %{state | stream_task: Task.async(fn -> Process.sleep(30_000) end)}
  end)

Kernel.send(pid, {state.stream_task.ref, {:error, :boom}})
```

Say plainly in the test's comment that this state is one the session cannot reach through its own API — it is a jig for the release path, not a scenario. Task 5 makes it reachable for real through `cancel/2`.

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

- [ ] **Step 4: The one mutation this task can carry**

Remove the `__release__/1` call from `terminate_request/2` → the worker test must FAIL.

**This task carries the `Dispatcher.shutdown` half only.** Pre-flight found the `Task.shutdown` half cannot be made load-bearing on the `terminate_request/2` path until something can terminate a *live* SSE round, which nothing does until Task 5. Do not write a mutation gate for it here and do not claim one; Task 5 carries "cancelling a live SSE round kills the stream task" as its own gate.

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

| Signal | Response | Delivered by |
| --- | --- | --- |
| `{:EXIT, owner, _reason}` | Hard cleanup, then stop — **for any reason, `:normal` included** | **`terminate/2`. NOT a `handle_info/2` clause** |
| `{task.ref, result}` | Process it; mark the task finished | `handle_info/2` |
| `{:EXIT, task_pid, _}` or `{:DOWN, …}` **after** a result | Bookkeeping only | `handle_info/2` |
| `{:EXIT, task_pid, reason}` **without** a result | The round failed: terminal `%Error{reason: reason}`, session lives | `handle_info/2` |
| `{:EXIT, other, reason}` | An internal defect. **Do not mask it blindly** | `handle_info/2` |

> **DO NOT WRITE A `handle_info({:EXIT, owner, _}, _)` CLAUSE. It is unreachable.**
> Measured, twice, before this task was expanded: `:gen_server` matches `{'EXIT', Parent, Reason}` in its own loop and calls `terminate/2` directly, never offering it to `handle_info/2`; and this session's `owner` is always its parent, because `start_link/2` passes the caller. A standalone probe confirms the distinction — a *parent's* exit is invisible to `handle_info/2`, a linked *non-parent's* exit is not.
>
> **Owner-death cleanup is therefore delivered by `Process.flag(:trap_exit, true)` plus the existing `terminate/2` → `__release__/1`, and by nothing else.** Verified directly: with `trap_exit` alone and no EXIT clauses at all, an owner-exit test passes in full — session dead, workers dead. With the EXIT clauses but no `trap_exit`, it fails with orphaned workers. **The flag is the whole mechanism.** If a defensive clause is written anyway, it must be commented as unreachable rather than as the thing that does the work, and it cannot be test-gated.
>
> **This task therefore does NOT carry C2's gate.** See the corrected C2 above: it moves to Task 6, where a `{:deadline, ref}` two-tuple gives the `ref` constraint something observable to protect. Do not attempt a routing mutation here and do not report one as passing — under `trap_exit`, an owner-exit test stays green under the full revert *and* both partial mutations, so a green result here would mean nothing.

- [ ] **Step 1: Write the failing tests** — one per row, plus:
  - owner exits `:normal` during an SSE request → the stream task is dead afterwards **and the session has stopped** (B1's measured behaviour was that both survived; this is the row that changes)
  - owner exits abnormally during a tool round → the tool workers are dead afterwards
  - a **successful** request emits exactly one terminal event despite `{:EXIT, task, :normal}` and `{:DOWN, …}` arriving after the result

- [ ] **Step 2: Run and watch them fail**

- [ ] **Step 3: Implement**

`Process.flag(:trap_exit, true)` in `init/1`. The owner is already threaded correctly from `start_link/2` — B1 fixed that; verify it before relying on it.

**Place the new `{:EXIT, _, _}` clauses BELOW the dispatcher clauses**, per C2. It is safe because Task 2 scoped the dispatcher clauses to their own `ref` and their own `monitors`, and neither can match a 3-tuple — pre-flight verified this by enumeration and by running it.

- [ ] **Step 4: This task's mutation is `trap_exit` itself**

C2's routing gate is **not** here — it moved to Task 6, for the reason recorded above. What this task can and must pin is the mechanism that actually delivers owner cleanup.

Remove `Process.flag(:trap_exit, true)` from `init/1`, keeping everything else. **The owner-exit test must FAIL**, with the tool workers orphaned — measured in advance, the failure is the worker's `:DOWN` never arriving. Restore and confirm green.

Say plainly in the test's own comment what it pins — `trap_exit` and `terminate/2` cleanup — and, just as plainly, that it does **not** pin anything about `handle_info/2` clause scoping, because no message reaches those clauses on this path. Without that sentence the next reader will draw exactly the wrong conclusion, since this test looks like the owner-exit test C2 was originally supposed to rest on.

- [ ] **Step 4a: Fix the flake `trap_exit` introduces in an existing test**

Turning the flag on makes `session_test.exs`'s "without an explicit `:subscriber`…" test flaky: **4 failures in 20 seeded full-suite runs, against 0 in 20 on the pristine tree.** Measured; the cause is `trap_exit` alone, not the EXIT clauses. Its `on_exit` does `if Process.alive?(pid), do: GenServer.stop(pid)`, and trapping routes the session's death through `terminate/2` → `__release__/1`, which widens the window where the process is alive-but-dying — so `Process.alive?` says `true` and `GenServer.stop` then exits with `no process`.

This touches an existing test, which the branch forbids and the controller cannot authorise. **BLOCKED PENDING THE HUMAN PARTNER'S RULING** — raised, not yet answered. The shape being proposed is confined to the teardown: make `on_exit` tolerate the process dying under it, or stop the session inside the test body, with **not one assertion touched** — the test is about the `:subscriber` default, not about lifetime. Do not begin Task 4 without the ruling, because `trap_exit` is what introduces the flake and the two land together. Once ruled: 20 seeded full-suite runs afterwards, and anything above 0 failures means the fix is wrong.

- [ ] **Step 5: Verify the supervisor path**

Under `trap_exit`, a supervisor's `:shutdown` now reaches `terminate/2`. Construct it — `start_supervised!` then `stop_supervised!` — and confirm the tool workers die. Then delete B1's comment claiming they survive it, which this task makes false.

- [ ] **Step 6: Commit** — `link the session's life to its owner's`

---

### Task 5: Graceful `cancel/2`

- [ ] `Session.cancel(session, ref) :: :ok` — idempotent and tolerant: cancelling a ref that is not the active request returns `:ok` and does nothing.
- [ ] Stop the SSE request immediately; start no further tools and no further round; let running tools finish or hit their own timeout; **discard** results that arrive during draining; emit no further intermediate events; when the round has drained, emit `:cancelled` and free the session.
- [ ] `{:error, :busy}` while draining — `send/3` must refuse, and a test must construct the draining window rather than hope for it.
- [ ] Add the `{:cancelled, _}` branch to `dispatch/2`, and delete the comment saying B2 will add it.
- [ ] **Carries C3's second gate: a real live-SSE cancel, not a state injection.** Task 3 could not pin the `Task.shutdown` half because nothing terminated a live stream round — its injected `stream_task` was nilled by the result clause before release ever ran. `cancel/2` is the first genuine user route to that transition, so build it as one, in this order:

  1. a gated stream task confirms it has started **and is still alive**;
  2. `cancel/2` is accepted for the active ref;
  3. `Task.shutdown` ends **that** task — assert on its pid, monitored beforehand;
  4. exactly one `:cancelled` reaches the subscriber;
  5. late stream messages never reach the subscriber;
  6. **the mutation:** removing `Task.shutdown` from `__release__/1` leaves the task alive and the test fails.

  No `:sys.replace_state` jig here. If the test needs one, the user-facing route is not real and that is a finding to report, not to work around.
- [ ] **The "discard results during draining" mutation: the old target does not exist. Aim it at `Dispatcher.settle/1` instead.** There is no `{:complete, _}` rule in `Session` to delete — `:tool_result` events come only from `tools_done/2`, reached only on `{:complete, _}`, and a draining dispatcher never returns that verdict. **Do not record the property as merely "structural" and move on.** The integration test must prove that a wrong dispatcher verdict cannot leak into the session's protocol.

  **The mutation, precisely.** `settle/1`'s `:draining` clause (`dispatcher.ex:301`) sits *above* the `:complete` clause, so relaxing the latter's `mode: :running` guard alone changes nothing — control never reaches it. The mutation must remove the distinction between draining and running when an emptied batch settles, so that a **draining** dispatcher answers `{:complete, results}`. **Before running any session test, confirm the mutated dispatcher actually returns `{:complete, _}` while draining** — a mutation that only looks edited, and still answers `{:cancelled, _}`, produces a green run that means nothing. Say in the report how you confirmed it.

  **What the session test must then catch**, all observable, none by inspection: after an accepted cancel, `Machine.tools_done/2` is not called, no next round starts, no `:tool_result` and no `{:done, _}` are emitted, and the request's single terminal outcome is `:cancelled`.

Cancel uses `Dispatcher.cancel/1`, which clears the queue. Task 1's `drain/1` is the deadline's, not cancellation's — do not confuse them.

---

### Task 6: The request deadline

- [ ] `send/3`'s `opts` becomes live: `:timeout — :infinity | pos_integer()`, default `:infinity`. B1 documented it as reserved; replace that text.
- [ ] **B1's tripwire fires here, and revising it is authorised — it does not spend an exemption.** `session_test.exs:102` passes `timeout: 1` and asserts the request completes anyway, with a comment saying it "fails loudly the day either one stops being a no-op". It was planted for this moment. The no-modify rule protects regression gates from being tuned to fit new code; a deliberate tripwire is the opposite artefact, and leaving it would block the very functionality it exists to announce. **Delete only `timeout: 1`**, keep the `nonsense: :whatever` assertion exactly as it is, and rename the test and its comment to describe unknown keys only. Say in the commit message that the timeout half went because the tripwire fired on a planned contract change, not to reach green.
- [ ] The timer starts when the request is accepted and is cancelled on any terminal outcome.
- [ ] **The deadline drains gracefully; it does not terminate at expiry.** The plan first said both, and they are incompatible: if the terminal fires at expiry then `__release__/1` kills the running workers and `drain/1` was pointless — `shutdown/1` would do. The spec settles it: the deadline means *stop starting new work*, and is "deliberately not described as a bound on time-to-terminal". So on expiry: `Dispatcher.drain/1`, no new round, and the terminal `{:error, %Error{reason: :timeout}}` fires when the dispatcher answers `{:cancelled, _}`.
- [ ] Consequently the terminal event can arrive later than the deadline by as much as the longest running tool has left. Say so in the `@doc`; do not describe it as a hard deadline.
- [ ] Decide here whether the skipped tool uses surface anywhere. Task 1 deliberately shipped `drain/1` without a `skipped/1`, because `Agent.Error` has no field for them and extending it would touch the synchronous path. If they should surface, this is the task that knows where; if not, say so and leave the queue unread.
- [ ] A timer that has already fired cannot be unfired: the race is settled by state, and the first terminal transition processed wins. Test a timer firing after `{:done, _}` and assert no second terminal event.
- [ ] Mutation: remove the timer cancellation on the terminal path → the late-timer test must fail.

#### This task carries C2's real gate — the half that can be gated

C2's `ref` constraint has been unpinnable since Task 2, and the reason Task 4 was expected to pin it turned out to be false (see the corrected C2 above: a parent's exit never reaches `handle_info/2`). `{:deadline, ref}` is the first two-tuple with an observable effect that arrives while a dispatcher is live, which is exactly what makes the constraint measurable. Measured in advance on a scratch instrument — this construction works, it is not a guess.

- [ ] **RED first:** a deadline firing **during a live tool round** is handled by `Session`. Hold a tool round open with a gated tool, let the deadline fire, and assert the session acts on it — the dispatcher drains and the terminal `{:error, %Error{reason: :timeout}}` follows. Not a deadline on an idle session, and not one during a stream round: it must land while `state.dispatcher` is non-nil, or it measures nothing.
- [ ] **Then the mutation:** widen the `ref`-scoped clause back to a bare two-tuple clause — `%{dispatcher: %Dispatcher{ref: ref}}` becomes `%{dispatcher: %Dispatcher{}}`. The deadline is then handed to `Dispatcher.handle/2`, which answers `{:continue, state}` and swallows it. **The test above must FAIL.** Record it verbatim.
- [ ] **Do not claim this gates the `:DOWN` membership guard.** It does not. That half stays defensive, justified by inspection, and `Dispatcher.handle/2` enforces the same guard itself — the session's copy is a second line of the same defence, not an independent one. Say so plainly in whatever comment or report mentions it.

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
- [ ] C2 discharged **by a committed test, not a one-time demonstration**: dropping the `%Dispatcher{ref: ref}` constraint fails a lifecycle test, and dropping the `is_map_key(monitors, _)` guard fails one too. If either mutation leaves the suite green, C2 is not discharged.
- [ ] C3 discharged: every terminal routes through `__release__/1`, both halves mutation-proved
- [ ] Exactly one terminal event per accepted ref across all three terminals, with nothing after it
- [ ] Owner death kills the stream task **and** the tool workers, from `:normal` and abnormal reasons alike
- [ ] `grep -nE "receive |Task.await|Process.sleep" lib/anthropix/session.ex` finds only the `@moduledoc` example
- [ ] `mix compile --force --warnings-as-errors` and `mix docs` clean
- [ ] Then, and only then: one PR covering B1 and B2 together

## Carried beyond B2

From B1's final review, deliberately not in scope here: `:max_concurrency` is unpinned on the session path (no fixture has two `tool_use` blocks in one round); `user_turn/1` has no catch-all, so a message that is neither binary nor list crashes the session and its owner. And from Task 5 of B1: a mid-round failure commits a history ending on a `tool_result` user turn, so the next request carries two consecutive user turns — pre-existing in `Machine`, shared with the synchronous path, and whoever fixes it must fix both.
