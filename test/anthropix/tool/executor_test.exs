defmodule Anthropix.Tool.ExecutorTest do
  use ExUnit.Case, async: true
  alias Anthropix.Tool.Executor

  describe "encode_content/1" do
    test "passes a binary through untouched" do
      assert {:ok, "already a string"} = Executor.encode_content("already a string")
    end

    test "JSON encodes a map" do
      assert {:ok, json} = Executor.encode_content(%{"temp" => 21})
      assert Jason.decode!(json) == %{"temp" => 21}
    end

    test "JSON encodes lists, numbers, booleans and nil" do
      assert {:ok, "[1,2]"} = Executor.encode_content([1, 2])
      assert {:ok, "21"} = Executor.encode_content(21)
      assert {:ok, "true"} = Executor.encode_content(true)
      assert {:ok, "null"} = Executor.encode_content(nil)
    end

    test "reports a struct with no encoder as not encodable" do
      assert {:error, :not_json_encodable} = Executor.encode_content(%URI{})
    end

    test "reports a pid as not encodable" do
      assert {:error, :not_json_encodable} = Executor.encode_content(self())
    end

    test "rescues from exceptions during encoding" do
      # Improper list [1 | 2] raises FunctionClauseError in Jason.encode/1
      assert {:error, :not_json_encodable} = Executor.encode_content([1 | 2])
    end
  end
end
