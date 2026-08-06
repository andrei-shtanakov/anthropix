defmodule Anthropix.Session.StreamEventsTest do
  use ExUnit.Case, async: true

  alias Anthropix.Session.StreamEvents

  defp delta(type, key, value) do
    %{
      "type" => "content_block_delta",
      "index" => 0,
      "delta" => %{"type" => type, key => value}
    }
  end

  describe "interpret/2" do
    test "a text delta becomes a text event" do
      assert {:emit, {:text_delta, "hello"}} =
               StreamEvents.interpret(delta("text_delta", "text", "hello"), false)
    end

    test "a thinking delta is withheld unless it was asked for" do
      event = delta("thinking_delta", "thinking", "hmm")

      assert :ignore = StreamEvents.interpret(event, false)
      assert {:emit, {:thinking_delta, "hmm"}} = StreamEvents.interpret(event, true)
    end

    test "a delta whose payload is not a string is ignored rather than emitted" do
      # `@type payload` promises a String.t(); a JSON `null` here would break
      # that promise for every subscriber. The session's contract is that a
      # delta event's payload is always a binary, so a non-binary payload is
      # treated the same as an event with nothing readable in it.
      assert :ignore = StreamEvents.interpret(delta("text_delta", "text", nil), false)
      assert :ignore = StreamEvents.interpret(delta("thinking_delta", "thinking", nil), true)
    end

    test "a signature delta is never a subscriber event" do
      # It belongs to the assembled response, not to the live stream: it carries
      # no readable text and a UI has nothing to do with it.
      event = delta("signature_delta", "signature", "abc123")

      assert :ignore = StreamEvents.interpret(event, false)
      assert :ignore = StreamEvents.interpret(event, true)
    end

    test "an input_json delta is never a subscriber event" do
      # Tool input arrives as a partial JSON string that is only valid once the
      # block ends. The session emits :tool_call from the assembled response
      # instead, where the input is a complete map.
      event = delta("input_json_delta", "partial_json", ~s({"loc))

      assert :ignore = StreamEvents.interpret(event, true)
    end

    test "lifecycle events are not deltas" do
      for type <- ~w(message_start content_block_start content_block_stop message_delta
                     message_stop ping) do
        assert :ignore = StreamEvents.interpret(%{"type" => type}, true),
               "#{type} should not produce a subscriber event"
      end
    end

    test "an unknown event is ignored rather than crashing the session" do
      # A new event type shipped by the API must not take down a running
      # conversation. Ignoring is the only safe default for a live stream.
      assert :ignore = StreamEvents.interpret(%{"type" => "some_future_event"}, true)
      assert :ignore = StreamEvents.interpret(%{}, true)
    end
  end
end
