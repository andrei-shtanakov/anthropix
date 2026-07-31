defmodule Anthropix.Agent.ResultTest do
  use ExUnit.Case, async: true
  alias Anthropix.Agent.Result

  defp result(content) do
    %Result{messages: [], usage: %{}, response: %{"content" => content}}
  end

  describe "text/1" do
    test "returns the text of a single block" do
      assert Result.text(result([%{"type" => "text", "text" => "hello"}])) == "hello"
    end

    test "joins every text block" do
      content = [
        %{"type" => "text", "text" => "one "},
        %{"type" => "text", "text" => "two"}
      ]

      assert Result.text(result(content)) == "one two"
    end

    test "ignores non-text blocks" do
      content = [
        %{"type" => "thinking", "thinking" => "hmm", "signature" => "sig"},
        %{"type" => "text", "text" => "answer"},
        %{"type" => "tool_use", "id" => "t1", "name" => "x", "input" => %{}}
      ]

      assert Result.text(result(content)) == "answer"
    end

    test "returns an empty string when there is no text block" do
      assert Result.text(result([%{"type" => "tool_use", "id" => "t1"}])) == ""
      assert Result.text(result([])) == ""
    end
  end
end
