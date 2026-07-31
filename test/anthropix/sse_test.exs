defmodule Anthropix.SSETest do
  use ExUnit.Case, async: true
  alias Anthropix.SSE

  describe "parse/1" do
    test "returns a complete event and leaves an empty buffer" do
      raw = "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"

      assert {[{"message_stop", ~s({"type":"message_stop"})}], ""} = SSE.parse(raw)
    end

    test "returns every event when several arrive together" do
      raw =
        "event: ping\ndata: {\"type\":\"ping\"}\n\n" <>
          "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"

      assert {[{"ping", _}, {"message_stop", _}], ""} = SSE.parse(raw)
    end

    test "withholds an incomplete event and returns it as the remaining buffer" do
      raw = "event: message_stop\ndata: {\"type\":\"mess"

      assert {[], ^raw} = SSE.parse(raw)
    end

    test "reassembles an event that was split at every possible byte boundary" do
      raw =
        "event: ping\ndata: {\"type\":\"ping\"}\n\n" <>
          "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"

      for split_at <- 1..(byte_size(raw) - 1) do
        {head, tail} = String.split_at(raw, split_at)

        {first, buffer} = SSE.parse(head)
        {second, ""} = SSE.parse(buffer <> tail)

        assert first ++ second == [
                 {"ping", ~s({"type":"ping"})},
                 {"message_stop", ~s({"type":"message_stop"})}
               ],
               "lost or corrupted an event when split at byte #{split_at}"
      end
    end
  end
end
