defmodule Anthropix.SSE do
  @moduledoc false

  @doc """
  Parses complete server-sent events out of `buffer`.

  Returns the list of `{event, data}` pairs that were fully received, along with
  the unconsumed remainder of the buffer. The caller is expected to prepend that
  remainder to the next chunk it receives, so that events split across chunk
  boundaries are reassembled rather than dropped.
  """
  @spec parse(binary()) :: {[{binary(), binary()}], binary()}
  def parse(buffer) when is_binary(buffer), do: parse(buffer, [])

  defp parse(buffer, events) do
    case :binary.split(buffer, "\n\n") do
      [block, rest] -> parse(rest, [decode_block(block) | events])
      [rest] -> {Enum.reverse(events), rest}
    end
  end

  defp decode_block(block) do
    block
    |> String.split("\n")
    |> Enum.reduce({nil, nil}, fn
      "event:" <> event, {_event, data} -> {String.trim(event), data}
      "data:" <> data, {event, _data} -> {event, String.trim(data)}
      _line, acc -> acc
    end)
  end
end
