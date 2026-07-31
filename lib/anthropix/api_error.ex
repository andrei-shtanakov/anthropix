defmodule Anthropix.APIError do
  @moduledoc """
  Raised, or returned as `{:error, %APIError{}}`, on two independent paths:

  1. When the API responds with a non-2xx HTTP status, `status` holds the HTTP
  code. `type` and `message` come from the JSON error body if structured; `type`
  is `nil` when the body is empty or not structured JSON.

  2. When an `error` event arrives inside a stream whose HTTP response was
  already 2xx, `status` is `nil`, and `type` and `message` come from the error
  event payload.

  `message` is always present and safe to log or display. Callers that need to
  branch on the failure, such as retrying on a 429, pattern-match on `status`:
  `%APIError{status: 429}`.
  """
  defexception [:status, :type, :message]

  @typedoc "API error"
  @type t() :: %__MODULE__{
    status: pos_integer() | nil,
    type: String.t() | nil,
    message: String.t()
  }

  @impl true
  def exception(%{status: status, body: %{"error" => %{"type" => type, "message" => message}}}) do
    struct(__MODULE__, [
      status: status,
      type: type,
      message: message,
      ])
  end

  def exception(%{status: status, body: body}) when is_binary(body) do
    message = case {status, body} do
      {529, ""} -> "Overloaded"
      {_, ""} -> "Empty response"
      {_, message} -> message
    end
    struct(__MODULE__, [
      status: status,
      message: message,
    ])
  end
end
