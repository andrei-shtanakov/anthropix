defmodule Anthropix.Session.StreamEvents do
  @moduledoc false

  # Interprets raw SSE events into the live deltas a subscriber sees, and
  # nothing else.
  #
  # It deliberately does not assemble. The request Task already builds the
  # response with `stream_merge/2`, and the session takes the assembled result
  # from `{task.ref, result}`. A second assembler here would be a second
  # implementation of streaming assembly, and the two would drift.

  @type payload :: {:text_delta, String.t()} | {:thinking_delta, String.t()}

  @spec interpret(map(), boolean()) :: {:emit, payload()} | :ignore
  def interpret(event, emit_thinking)

  def interpret(
        %{"type" => "content_block_delta", "delta" => %{"type" => "text_delta", "text" => text}},
        _emit_thinking
      )
      when is_binary(text),
      do: {:emit, {:text_delta, text}}

  def interpret(
        %{
          "type" => "content_block_delta",
          "delta" => %{"type" => "thinking_delta", "thinking" => text}
        },
        true
      )
      when is_binary(text),
      do: {:emit, {:thinking_delta, text}}

  # Everything else is either a lifecycle event, a delta with nothing readable
  # in it, or an event type this version has never heard of. A live stream must
  # survive all three, so the catch-all ignores rather than raises.
  def interpret(_event, _emit_thinking), do: :ignore
end
