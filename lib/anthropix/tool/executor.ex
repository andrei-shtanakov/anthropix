defmodule Anthropix.Tool.Executor do
  @moduledoc false

  require Logger

  alias Anthropix.Tool

  @doc """
  Turns a tool return value into `tool_result` content.

  Binaries go out as they are; everything else is JSON encoded. A value that
  cannot be encoded is a tool failure — there is deliberately no `inspect/1`
  fallback, which would hide bugs and could put sensitive structures on the
  wire.
  """
  @spec encode_content(term()) :: {:ok, binary()} | {:error, :not_json_encodable}
  def encode_content(value) when is_binary(value), do: {:ok, value}

  def encode_content(value) do
    case Jason.encode(value) do
      {:ok, json} -> {:ok, json}
      {:error, _reason} -> {:error, :not_json_encodable}
    end
  rescue
    _exception -> {:error, :not_json_encodable}
  end

  @doc """
  Runs every tool_use block and returns the matching tool_result blocks, in the
  same order.
  """
  @spec run([map()], [Tool.t()], keyword()) :: [map()]
  def run(tool_uses, tools, opts \\ []) do
    max_concurrency = Keyword.get(opts, :max_concurrency) || max(length(tool_uses), 1)

    tool_uses
    |> Task.async_stream(&run_one(&1, tools),
      ordered: true,
      max_concurrency: max_concurrency,
      timeout: :infinity
    )
    |> Enum.map(fn {:ok, result} -> result end)
  end

  defp run_one(%{"id" => id, "name" => name} = tool_use, tools) do
    case Enum.find(tools, &(&1.name == name)) do
      nil ->
        error_result(id, "Unknown tool: #{name}")

      tool ->
        tool_use
        |> Map.get("input", %{})
        |> invoke(tool)
        |> to_result(id, tool)
    end
  end

  # The stream runs with timeout: :infinity because async_stream takes one
  # options list for the whole call and cannot vary the deadline per element.
  # Each tool's own timeout is enforced here instead.
  defp invoke(input, %Tool{} = tool) do
    task =
      Task.async(fn ->
        try do
          {:returned, tool.function.(input)}
        rescue
          exception -> {:exception, exception, __STACKTRACE__}
        catch
          :throw, value -> {:throw, value}
          :exit, reason -> {:exit, reason}
        end
      end)

    case Task.yield(task, tool.timeout) || Task.shutdown(task, :brutal_kill) do
      {:ok, outcome} -> outcome
      # An exit the tool function cannot catch — a kill from outside, or being
      # brought down by something it is linked to. Without this clause the
      # stream worker would die with a CaseClauseError.
      {:exit, reason} -> {:exit, reason}
      nil -> {:timeout, tool.timeout}
    end
  end

  defp to_result({:returned, {:ok, value}}, id, tool) do
    case encode_content(value) do
      {:ok, content} ->
        %{"type" => "tool_result", "tool_use_id" => id, "content" => content}

      {:error, :not_json_encodable} ->
        log(tool, id, "returned a value that cannot be JSON encoded", value)
        error_result(id, "The tool returned an invalid result")
    end
  end

  defp to_result({:returned, {:error, reason}}, id, tool) do
    log(tool, id, "returned an error", reason)
    error_result(id, "The tool failed")
  end

  defp to_result({:returned, other}, id, tool) do
    log(tool, id, "returned an invalid shape", other)
    error_result(id, "The tool returned an invalid result")
  end

  defp to_result({:exception, exception, stacktrace}, id, tool) do
    Logger.warning(
      "Anthropix tool #{tool.name} raised: " <>
        Exception.format(:error, exception, stacktrace),
      tool: tool.name,
      tool_use_id: id
    )

    error_result(id, "The tool raised an error: #{inspect(exception.__struct__)}")
  end

  defp to_result({:throw, value}, id, tool) do
    log(tool, id, "threw a value", value)
    error_result(id, "The tool threw a value")
  end

  defp to_result({:exit, reason}, id, tool) do
    log(tool, id, "exited", reason)
    error_result(id, "The tool exited")
  end

  defp to_result({:timeout, timeout}, id, tool) do
    log(tool, id, "timed out", timeout)
    error_result(id, "The tool timed out after #{timeout}ms")
  end

  defp error_result(id, content) do
    %{"type" => "tool_result", "tool_use_id" => id, "is_error" => true, "content" => content}
  end

  # The detail stays local. Only what to_result/3 puts in the result reaches
  # the model.
  defp log(tool, id, what, detail) do
    Logger.warning("Anthropix tool #{tool.name} #{what}: #{inspect(detail)}",
      tool: tool.name,
      tool_use_id: id
    )
  end
end
