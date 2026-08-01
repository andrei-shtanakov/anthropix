defmodule Anthropix.Agent.ErrorTest do
  use ExUnit.Case, async: true
  alias Anthropix.Agent.Error

  describe "message/1" do
    test "formats max_iterations reason with iteration count" do
      error = %Error{reason: :max_iterations, iterations: 5}
      assert Exception.message(error) == "the agent loop stopped after 5 iterations"
    end

    test "formats inconsistent_response reason" do
      error = %Error{reason: :inconsistent_response}

      assert Exception.message(error) ==
               "the API returned a response the agent loop cannot act on"
    end

    test "formats APIError reason" do
      api_error = %Anthropix.APIError{
        status: 500,
        type: "internal_error",
        message: "Server error"
      }

      error = %Error{reason: api_error}
      message = Exception.message(error)
      assert String.starts_with?(message, "the agent loop failed:")
      assert String.contains?(message, "Anthropix.APIError")
    end

    test "a timeout reads as a deadline, not as a generic failure" do
      error = %Error{reason: :timeout, iterations: 3}

      assert Exception.message(error) ==
               "the agent loop stopped when its deadline passed after 3 iterations"
    end
  end
end
