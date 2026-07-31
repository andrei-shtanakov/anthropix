defmodule Anthropix.Agent.Result do
  @moduledoc """
  The outcome of a successful `Anthropix.Agent.chat/3`.
  """

  @enforce_keys [:messages, :usage, :response]
  defstruct [:messages, :usage, :response]

  @typedoc "Agent result"
  @type t() :: %__MODULE__{
          messages: [map()],
          usage: map(),
          response: map()
        }

  @doc """
  Joins the text of every `text` block in the final response.

  Returns `""` when the final content holds no text block. The final content is
  not assumed to be a single text block — reach for `response` when you need
  the blocks themselves.
  """
  @spec text(t()) :: String.t()
  def text(%__MODULE__{response: %{} = response}) do
    response
    |> Map.get("content", [])
    |> Enum.filter(&(&1["type"] == "text"))
    |> Enum.map_join(& &1["text"])
  end
end
