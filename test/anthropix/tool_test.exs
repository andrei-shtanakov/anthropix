defmodule Anthropix.ToolTest do
  use ExUnit.Case, async: true
  alias Anthropix.Tool

  @schema %{
    "type" => "object",
    "properties" => %{"location" => %{"type" => "string"}},
    "required" => ["location"]
  }

  defp valid_opts(overrides \\ []) do
    Keyword.merge(
      [
        name: "get_weather",
        description: "Fetches current weather for a location.",
        input_schema: @schema,
        function: fn _input -> {:ok, "sunny"} end
      ],
      overrides
    )
  end

  describe "new/1" do
    test "builds a tool and defaults the timeout" do
      assert {:ok, tool} = Tool.new(valid_opts())
      assert tool.name == "get_weather"
      assert tool.input_schema == @schema
      assert tool.timeout == 30_000
    end

    test "rejects a function of the wrong arity" do
      assert {:error, %NimbleOptions.ValidationError{}} =
               Tool.new(valid_opts(function: fn _a, _b -> {:ok, nil} end))
    end

    test "rejects a missing name" do
      assert {:error, %NimbleOptions.ValidationError{}} =
               Tool.new(Keyword.delete(valid_opts(), :name))
    end

    test "rejects a non-map input_schema" do
      assert {:error, %NimbleOptions.ValidationError{}} =
               Tool.new(valid_opts(input_schema: "not a map"))
    end
  end

  describe "new!/1" do
    test "returns the struct" do
      assert %Tool{name: "get_weather"} = Tool.new!(valid_opts())
    end

    test "raises on invalid options" do
      assert_raise NimbleOptions.ValidationError, fn ->
        Tool.new!(Keyword.delete(valid_opts(), :input_schema))
      end
    end
  end

  describe "to_api/1" do
    test "drops the function and the struct tag" do
      encoded = Tool.new!(valid_opts()) |> Tool.to_api()

      assert encoded == %{
               name: "get_weather",
               description: "Fetches current weather for a location.",
               input_schema: @schema
             }

      refute Map.has_key?(encoded, :function)
      refute Map.has_key?(encoded, :__struct__)
    end
  end
end
