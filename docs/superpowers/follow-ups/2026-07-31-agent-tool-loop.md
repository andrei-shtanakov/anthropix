# Follow-ups from the synchronous agent tool loop

Created at the close of stage one, when the synchronous agent tool loop landed in
[#1](https://github.com/andrei-shtanakov/anthropix/pull/1), merged as `7fe711c`.

Every item below was found during that work, triaged as non-blocking, and deliberately
deferred rather than forgotten. Line numbers are as of `7fe711c` and will drift; the
surrounding description is what to search for.

**The first section is the entry condition for stage two** — the supervised OTP session
described under "Deferred to stage two" in
[the design spec](../specs/2026-07-31-otp-tool-loop-design.md). Read it before starting
that work, not after.

Related documents:

- Design spec: [`docs/superpowers/specs/2026-07-31-otp-tool-loop-design.md`](../specs/2026-07-31-otp-tool-loop-design.md)
- Implementation plan: [`docs/superpowers/plans/2026-07-31-agent-tool-loop.md`](../plans/2026-07-31-agent-tool-loop.md)

---

## 1. Prepare the tool loop core for supervised OTP sessions

Both items are harmless today and become reachable in stage two, for the same reason:
stage two calls `Anthropix.Agent.Loop` directly rather than going through
`Anthropix.Agent`, so every guard that lives in the façade's option schema is bypassed.

- [ ] **`max_concurrency: 0` reaches `Task.async_stream/3` and raises**
      — `lib/anthropix/tool/executor.ex:34`

  `Keyword.get(opts, :max_concurrency) || max(length(tool_uses), 1)` treats only `nil`
  as absent. `0` is truthy in Elixir, so it passes straight through to
  `Task.async_stream/3`, which raises.

  **Failure scenario:** stage two builds its own options and calls `Loop.run/4` with
  `max_concurrency: 0`. The loop raises instead of returning `{:error, %Agent.Error{}}`,
  breaking the branch's invariant that every failure comes back as an error envelope
  carrying the work done so far. Unreachable through `Agent.init/3`, whose schema is
  `{:or, [:pos_integer, {:in, [nil]}]}`.

  **Done when:** the three-arg `Keyword.get/3` default is used instead, and a test passes
  `max_concurrency: 0` directly to `Executor.run/3` and asserts it behaves as the default
  rather than raising.

- [ ] **The spec never documents the `spawn_monitor` consequence**
      — `docs/superpowers/specs/2026-07-31-otp-tool-loop-design.md:303-304`

  Tool execution deliberately uses `spawn_monitor` rather than `Task.async`, so a tool
  that internally `spawn_link`s a crashing helper cannot kill the loop. The accepted cost
  is that nothing kills the tool process *from above* either.

  **Failure scenario:** the process calling `run/3` dies abnormally mid-batch. Its
  `spawn_monitor`'d tool processes keep running to completion with no deadline enforcer
  alive — bounded by the tool function's own runtime rather than by its configured
  `timeout`. Stage two owns process lifecycles and needs this before designing
  cancellation.

  **Done when:** the spec carries this consequence beside its existing note about partial
  side effects on timeout, so it is read from the spec rather than rediscovered.

---

## 2. Harden internal agent loop invariants

None of these is reachable through the public API today. Each is the kind of
inconsistency that makes a defect easy to reintroduce later.

- [ ] **The defensive `{:exit, reason}` mapper clause still requires `"id"`**
      — `lib/anthropix/tool/executor.ex:53`

  The clause exists so that a crashed stream worker yields an `is_error` result instead
  of raising. But it matches `{{:exit, reason}, %{"id" => id}}`, and a `tool_use` block
  missing `"id"` is exactly what crashes the worker in the first place.

  **Failure scenario:** a `tool_use` block without `"id"` fails `run_one/2`'s head,
  crashing the worker; that element then reaches the mapper, whose pattern also requires
  `"id"`, and `Enum.map/2` raises `FunctionClauseError` — the outcome the clause exists to
  prevent. The real API always supplies `"id"`, so this is defence-in-depth that does not
  currently hold.

  **Done when:** a clause reading `Map.get(tool_use, "id")` closes the gap, with a test
  passing a malformed `tool_use` block and asserting an error result rather than a raise.

- [ ] **Inconsistent `nil` defence between `classify/3` and its callers**
      — `lib/anthropix/agent/loop.ex:39,43` versus `:75,84`

  `classify/3` defends with `Map.get(response, "content", [])` and
  `Map.get(response, "usage", %{})`, but `finish/2` and `continue/4` then use bare
  `response["content"]`.

  **Failure scenario:** a response with `"content" => nil` appends
  `%{role: "assistant", content: nil}` to `Result.messages`; a response with
  `"usage" => nil` makes `Map.merge/3` raise `BadMapError` *inside* the loop, which
  escapes `Agent.chat/3` as an exception rather than an error envelope. Unreachable
  against the real API — the inconsistency is what makes it easy to reintroduce.

  **Done when:** one style is used throughout, with a test for a response carrying a
  `nil` `usage`.

- [ ] **`Result`'s moduledoc does not say nested `usage` members are not summed**
      — `lib/anthropix/agent/result.ex`

  `merge_usage/2` sums with a numeric guard, so nested members such as `cache_creation`
  take the later turn's value rather than a sum. This is documented only as a comment
  inside `Anthropix.Agent.Loop`, which carries `@moduledoc false` and renders nowhere.

  **Failure scenario:** a user reads `usage: map()` on `%Result{}`, sums nothing further,
  and reports `cache_creation` figures that are the last turn's rather than the run's.

  **Done when:** `Result`'s moduledoc states it.

- [ ] **A tool-less agent sends `"tools": []` on the wire**
      — `lib/anthropix/agent.ex:99`

  `chat/3` unconditionally sets `params[:tools]`, so `Agent.init(client, [])` followed by
  `chat/3` sends an empty array.

  **Failure scenario:** unknown. Harmless if the API accepts an empty array, a 400 if it
  does not. Never verified against the live API, and no test covers a tool-less agent.

  **Done when:** the behaviour is confirmed against the real API — then either skip the
  `Keyword.put` when `agent.tools == []`, or leave it with a test pinning the confirmed
  behaviour.

---

## 3. Clean up formatting debt and executor test logging

Both pre-date this work. Recorded here because they were measured precisely during it and
the measurement is worth keeping.

- [ ] **Eight files on `main` fail `mix format --check-formatted`**

  Measured under Elixir 1.19.4 at `7fe711c`, the complete list:

  ```
  lib/anthropix.ex
  lib/anthropix/api_error.ex
  lib/anthropix/batch.ex
  lib/anthropix/schemas.ex
  mix.exs
  test/anthropix_test.exs
  test/anthropix/batch_test.exs
  test/support/stream_catcher.ex
  ```

  The agent-loop branch formatted only the six files it added, deliberately leaving these
  alone so its diff stayed reviewable.

  **Failure scenario:** none at runtime. The cost is that `mix format --check-formatted`
  cannot be used as a gate — it fails for reasons unrelated to whatever change is being
  checked, so nobody runs it.

  **Done when:** the repository formats clean under a pinned Elixir version, and CI runs
  the check. Note that formatter output differs between versions: CI pins 1.16.3 / 1.17.3
  / 1.18.2, so pick the version to format under deliberately.

- [ ] **Executor failure-path tests emit `Logger` noise into the suite output**
      — `test/anthropix/tool/executor_test.exs`

  The tests covering tool failures deliberately exercise the paths that log the suppressed
  detail, so `mix test` interleaves warning lines with its progress dots.

  **Failure scenario:** none. Test output should be pristine so that genuine warnings are
  visible; today they would be lost in the expected noise.

  **Done when:** those tests wrap the calls in `ExUnit.CaptureLog`, and `mix test` output
  carries no warning lines.
