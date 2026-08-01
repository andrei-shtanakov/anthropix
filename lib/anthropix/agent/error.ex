defmodule Anthropix.Agent.Error do
  @moduledoc """
  The outcome of a failed `Anthropix.Agent.chat/3`.

  Every error carries the work done so far: a loop that spent nine API calls
  does not throw that away because the tenth failed.

  `reason` distinguishes the classes. `:max_iterations`, `:timeout` and
  `:inconsistent_response` are loop failures; anything else is the underlying
  error, most often an `Anthropix.APIError`, passed through undisguised.
  """

  defexception reason: nil, iterations: 0, messages: [], usage: %{}, response: nil

  @typedoc "Agent error"
  @type t() :: %__MODULE__{
          reason:
            :max_iterations
            | :inconsistent_response
            | :timeout
            | Anthropix.APIError.t()
            | term(),
          iterations: non_neg_integer(),
          messages: [map()],
          usage: map(),
          response: map() | nil
        }

  @impl true
  def message(%__MODULE__{reason: :max_iterations, iterations: iterations}),
    do: "the agent loop stopped after #{iterations} iterations"

  def message(%__MODULE__{reason: :inconsistent_response}),
    do: "the API returned a response the agent loop cannot act on"

  def message(%__MODULE__{reason: :timeout, iterations: iterations}),
    do: "the agent loop stopped when its deadline passed after #{iterations} iterations"

  def message(%__MODULE__{reason: reason}),
    do: "the agent loop failed: #{inspect(reason)}"
end
