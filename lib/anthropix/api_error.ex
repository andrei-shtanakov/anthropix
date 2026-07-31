defmodule Anthropix.APIError do
  @moduledoc """
  Raised, or returned as `{:error, %APIError{}}`, whenever the API responds
  with a non-2xx status — including a mid-stream `error` event and an empty
  or non-JSON body.

  `status` is the HTTP status code, or `nil` when the failure never reached
  the API (see `type`, below, for a body that failed to parse). `type` is the
  API's error type, such as `"overloaded_error"` or `"invalid_request_error"`,
  or `nil` when the body carried no structured error. `message` is always
  present and safe to log or display. Callers that need to branch on the
  failure, such as retrying on a 429, pattern-match on `status`:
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
