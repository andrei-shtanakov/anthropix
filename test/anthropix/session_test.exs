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
      pid = session(:messages, emit_thinking: false)
      {:ok, ref} = Session.send(pid, "Think about it.")

      assert_receive {:anthropix, ^pid, ^ref, {:done, %Result{}}}, 1_000
      refute_received {:anthropix, ^pid, ^ref, {:thinking_delta, _}}
    end

    test "a second request while one is active is refused" do
      pid = session(:messages)

      assert {:ok, _ref} = Session.send(pid, "First.")
      assert {:error, :busy} = Session.send(pid, "Second.")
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
  end
end
