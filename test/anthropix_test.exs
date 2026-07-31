defmodule AnthropixTest do
  use ExUnit.Case, async: true
  alias Anthropix.{APIError, Mock}

  describe "init without api_key" do
    test "raises if no api_key in config" do
      Application.delete_env(:anthropix, :api_key)
      assert_raise ArgumentError, fn -> Anthropix.init() end
    end

    test "creates client using api_key from config" do
      Application.put_env(:anthropix, :api_key, "test_key")
      client = Anthropix.init()
      assert ["test_key"] = client.req.headers["x-api-key"]
      Application.delete_env(:anthropix, :api_key)
    end
  end

  describe "init with api_key" do
    test "default client" do
      client = Anthropix.init("test_key")
      assert "https://api.anthropic.com/v1" = client.req.options.base_url
      assert %{"anthropic-version" => _val} = client.req.headers
      assert %{"user-agent" => _val} = client.req.headers
      assert %{"x-api-key" => ["test_key"]} = client.req.headers
    end

    test "client with custom req options" do
      client = Anthropix.init("test_key", receive_timeout: :infinity)
      assert "https://api.anthropic.com/v1" = client.req.options.base_url
      assert :infinity = client.req.options.receive_timeout
    end

    test "client with merged headers" do
      client = Anthropix.init("test_key", headers: [
        {"User-Agent", "testing"},
        {"X-Test", "testing"},
      ])
      assert %{"user-agent" => ["testing"], "x-test" => ["testing"]} = client.req.headers
    end
  end

  describe "chat/2" do
    test "generates a response for a given prompt" do
      client = Mock.client(& Mock.respond(&1, :messages))
      assert {:ok, res} = Anthropix.chat(client, [
        model: "claude-3-sonnet-20240229",
        messages: [
          %{role: "user", content: "Write a haiku about the colour of the sky."}
        ]
      ])
      assert res["model"] == "claude-3-sonnet-20240229"
      assert res["stop_reason"] == "end_turn"
      assert is_list(res["content"])
      assert Enum.all?(res["content"], &is_map/1)
    end

    test "streams a response for a given prompt" do
      client = Mock.client(& Mock.stream(&1, :messages))
      assert {:ok, stream} = Anthropix.chat(client, [
        model: "claude-3-sonnet-20240229",
        messages: [
          %{role: "user", content: "Write a haiku about the colour of the sky."}
        ],
        stream: true
      ])
      res = Enum.to_list(stream)
      last = Enum.find(res, & &1["type"] == "message_delta")
      assert is_list(res)
      assert get_in(last, ["delta", "stop_reason"]) == "end_turn"
      assert get_in(last, ["usage", "output_tokens"]) == 34
    end

    test "generates a response with tool use" do
      client = Mock.client(& Mock.respond(&1, :messages_tools))
      assert {:ok, res} = Anthropix.chat(client, [
        model: "claude-3-haiku-20240307",
        messages: [
          %{role: "user", content: "What is the weather in London?"}
        ],
        tools: [
          %{
            name: "get_weather",
            description: "Fetches the weather for the given location.",
            input_schema: %{
              type: "object",
              properties: %{
                location: %{type: "string", description: "Location name - town, city or area."}
              },
              required: ["location"]
            }
          }
        ]
      ])

      block = Enum.find(res["content"], & &1["type"] == "tool_use")
      assert is_map(block)
      assert get_in(block, ["name"]) == "get_weather"
      assert get_in(block, ["input", "location"]) == "London"
    end

    test "streams a response with tool use" do
      client = Mock.client(& Mock.stream(&1, :messages_tools))
      assert {:ok, stream} = Anthropix.chat(client, [
        model: "claude-3-haiku-20240307",
        messages: [
          %{role: "user", content: "What is the weather in London?"}
        ],
        tools: [
          %{
            name: "get_weather",
            description: "Fetches the weather for the given location.",
            input_schema: %{
              type: "object",
              properties: %{
                location: %{type: "string", description: "Location name - town, city or area."}
              },
              required: ["location"]
            }
          }
        ],
        stream: true
      ])
      res = Enum.to_list(stream)
      last = Enum.find(res, & &1["type"] == "message_delta")
      assert is_list(res)
      assert get_in(last, ["delta", "stop_reason"]) == "tool_use"
      assert get_in(last, ["usage", "output_tokens"]) == 61
    end

    test "generates a response with extended thinking" do
      client = Mock.client(& Mock.respond(&1, :messages_thinking))
      assert {:ok, res} = Anthropix.chat(client, [
        model: "claude-3-7-sonnet-20250219",
        messages: [
          %{role: "user", content: "How many R's are there in strawberry?"}
        ],
        thinking: %{
          type: "enabled",
          budget_tokens: 1024,
        },
        max_tokens: 2048
      ])
      block = Enum.find(res["content"], & &1["type"] == "thinking")
      assert is_map(block)
      assert get_in(block, ["thinking"]) |> is_binary()
      assert get_in(block, ["signature"]) |> is_binary()
    end

    test "streams a response with extended thinking" do
      client = Mock.client(& Mock.stream(&1, :messages_thinking))
      assert {:ok, stream} = Anthropix.chat(client, [
        model: "claude-3-7-sonnet-20250219",
        messages: [
          %{role: "user", content: "How many R's are there in strawberry?"}
        ],
        thinking: %{
          type: "enabled",
          budget_tokens: 1024,
        },
        max_tokens: 2048,
        stream: true
      ])

      res = Enum.to_list(stream)
      assert Enum.any?(res, & &1["type"] == "content_block_delta" && get_in(&1, ["delta", "type"]) == "thinking_delta")
    end

    test "throws error if thinking tokens budget exceeds max_tokens" do
      client = Mock.client(& Mock.respond(&1, 400))
      assert {:error, %APIError{status: 400, type: "bad_request"}} = Anthropix.chat(client, [
        model: "claude-3-7-sonnet-20250219",
        messages: [
          %{role: "user", content: "Are there an infinite number of prime numbers such that n mod 4 == 3?"}
        ],
        thinking: %{
          type: "enabled",
          budget_tokens: 4096,
        },
        max_tokens: 1024
      ])
    end

    test "allow nested params as string keyed maps" do
      client = Mock.client(& Mock.respond(&1, :messages))
      assert {:ok, _res} = Anthropix.chat(client, [
        model: "claude-3-sonnet-20240229",
        messages: [
          %{role: "user", content: "What is the weather like in San Francisco?"},
          %{role: "assistant", content: [
            %{
              "type" => "tool_use",
              "id" => "toolu_01A09q90qw90lq917835lq9",
              "name" => "get_weather",
              "input" => %{"location" => "San Francisco, CA"}
            }
          ]},
          %{role: "user", content: [
            %{
              "type" => "tool_result",
              "tool_use_id" => "toolu_01A09q90qw90lq917835lq9",
              "content" => "15 degrees"
            }
          ]}
        ]
      ])
    end

    test "returns error when model not found" do
      client = Mock.client(& Mock.respond(&1, 404))
      assert {:error, %APIError{status: 404, type: "not_found"}} = Anthropix.chat(client, [
        model: "not-found",
        messages: [
          %{role: "user", content: "Write a haiku about the colour of the sky."}
        ]
      ])
    end
  end

  describe "retries" do
    # Anthropic reports back-pressure as 529, which is not in Req's transient
    # list, and chat is a POST, which Req's default :safe_transient never
    # retries. Both have to be handled for a retry to ever happen.
    defp counting_client(statuses) do
      {:ok, agent} = Agent.start_link(fn -> statuses end)

      plug = fn conn ->
        case Agent.get_and_update(agent, fn [s | rest] -> {s, rest} end) do
          :ok ->
            Mock.respond(conn, :messages)

          status ->
            conn
            |> Plug.Conn.put_resp_header("content-type", "application/json")
            |> Plug.Conn.send_resp(status, ~s({"error":{"type":"overloaded_error","message":"Overloaded"}}))
        end
      end

      {Anthropix.init("test_key", plug: plug, retry_delay: 0), agent}
    end

    defp chat(client) do
      Anthropix.chat(client, [
        model: "claude-3-sonnet-20240229",
        messages: [
          %{role: "user", content: "Write a haiku about the colour of the sky."}
        ]
      ])
    end

    test "retries an overloaded POST and returns the eventual success" do
      {client, agent} = counting_client([529, :ok])

      assert {:ok, res} = chat(client)
      assert res["stop_reason"] == "end_turn"
      assert Agent.get(agent, & &1) == [], "expected the 529 to be retried"
    end

    test "gives up and reports the error once retries are exhausted" do
      {client, _agent} = counting_client([529, 529, 529, 529])

      assert {:error, %APIError{status: 529, type: "overloaded_error"}} = chat(client)
    end

    test "retries a transport timeout on a non-streaming request" do
      assert Anthropix.retry?(Req.new(), %Req.TransportError{reason: :timeout})
    end

    test "does not retry a transport error once a stream is under way" do
      streaming = %{Req.new() | into: fn _data, acc -> {:cont, acc} end}

      refute Anthropix.retry?(streaming, %Req.TransportError{reason: :timeout}),
             "replaying a stream would deliver duplicate events to the consumer"
    end
  end

  describe "streaming methods" do
    test "with stream: true, returns a lazy enumerable" do
      client = Mock.client(& Mock.stream(&1, :messages))
      assert {:ok, stream} = Anthropix.chat(client, [
        model: "claude-3-sonnet-20240229",
        messages: [
          %{role: "user", content: "Write a haiku about the colour of the sky."}
        ],
        stream: true
      ])

      assert is_function(stream, 2)
      assert Enum.to_list(stream) |> length() == 31
    end

    test "with stream: pid, returns a task and sends messages to pid" do
      {:ok, pid} = Anthropix.StreamCatcher.start_link()
      client = Mock.client(& Mock.stream(&1, :messages))
      assert {:ok, task} = Anthropix.chat(client, [
        model: "claude-3-sonnet-20240229",
        messages: [
          %{role: "user", content: "Write a haiku about the colour of the sky."}
        ],
        stream: pid,
      ])

      assert match?(%Task{}, task)
      assert {:ok, %{"content" => [%{"text" => "Here's a haiku" <> _} | _]}} = Task.await(task)
      assert Anthropix.StreamCatcher.get_state(pid) |> length() == 31
      GenServer.stop(pid)
    end

    test "accumulates thinking deltas into the final message" do
      {:ok, pid} = Anthropix.StreamCatcher.start_link()
      client = Mock.client(& Mock.stream(&1, :messages_thinking))
      assert {:ok, task} = Anthropix.chat(client, [
        model: "claude-3-7-sonnet-20250219",
        messages: [
          %{role: "user", content: "How many R's are there in strawberry?"}
        ],
        thinking: %{type: "enabled", budget_tokens: 1024},
        max_tokens: 2048,
        stream: pid
      ])

      assert {:ok, res} = Task.await(task)
      block = Enum.find(res["content"], & &1["type"] == "thinking")
      assert block["thinking"] =~ "strawberry"
      GenServer.stop(pid)
    end

    test "accumulates the thinking signature into the final message" do
      {:ok, pid} = Anthropix.StreamCatcher.start_link()
      client = Mock.client(& Mock.stream(&1, :messages_thinking))
      assert {:ok, task} = Anthropix.chat(client, [
        model: "claude-3-7-sonnet-20250219",
        messages: [
          %{role: "user", content: "How many R's are there in strawberry?"}
        ],
        thinking: %{type: "enabled", budget_tokens: 1024},
        max_tokens: 2048,
        stream: pid
      ])

      assert {:ok, res} = Task.await(task)
      block = Enum.find(res["content"], & &1["type"] == "thinking")
      assert String.starts_with?(block["signature"], "EuYBCkQYAiJApKyEz")
      GenServer.stop(pid)
    end

    test "raises instead of truncating when the stream carries an error event" do
      client = Mock.client(& Mock.stream(&1, :messages_error))
      assert {:ok, stream} = Anthropix.chat(client, [
        model: "claude-3-sonnet-20240229",
        messages: [
          %{role: "user", content: "Write a haiku about the colour of the sky."}
        ],
        stream: true
      ])

      assert_raise APIError, fn -> Enum.to_list(stream) end
    end

    test "returns an error when a pid stream carries an error event" do
      {:ok, pid} = Anthropix.StreamCatcher.start_link()
      client = Mock.client(& Mock.stream(&1, :messages_error))
      assert {:ok, task} = Anthropix.chat(client, [
        model: "claude-3-sonnet-20240229",
        messages: [
          %{role: "user", content: "Write a haiku about the colour of the sky."}
        ],
        stream: pid
      ])

      assert {:error, %APIError{type: "overloaded_error"}} = Task.await(task)
      GenServer.stop(pid)
    end

    test "takes the final usage counters from the message_delta event" do
      {:ok, pid} = Anthropix.StreamCatcher.start_link()
      client = Mock.client(&Mock.stream(&1, :messages))

      assert {:ok, task} =
               Anthropix.chat(client,
                 model: "claude-3-sonnet-20240229",
                 messages: [%{role: "user", content: "Write a haiku."}],
                 stream: pid
               )

      assert {:ok, response} = Task.await(task)

      # message_start reports a provisional output_tokens; message_delta carries
      # the final count at the event's top level, outside "delta".
      assert response["usage"]["output_tokens"] == 34
      # Fields absent from the delta's usage must survive from message_start.
      assert response["usage"]["input_tokens"] == 18
      GenServer.stop(pid)
    end

    test "the streamed response matches the synchronous one" do
      {:ok, pid} = Anthropix.StreamCatcher.start_link()
      params = [model: "claude-3-haiku-20240307", messages: [%{role: "user", content: "hi"}]]

      {:ok, task} =
        Anthropix.chat(Mock.client(&Mock.stream(&1, :messages_tools)), params ++ [stream: pid])

      {:ok, streamed} = Task.await(task)
      {:ok, sync} = Anthropix.chat(Mock.client(&Mock.respond(&1, :messages_tools)), params)

      assert streamed["stop_reason"] == sync["stop_reason"]
      assert streamed["usage"] == sync["usage"]

      # tool_use input is assembled from input_json_delta fragments on the
      # streaming path and arrives whole on the synchronous one.
      streamed_tool = Enum.find(streamed["content"], &(&1["type"] == "tool_use"))
      sync_tool = Enum.find(sync["content"], &(&1["type"] == "tool_use"))
      assert streamed_tool["input"] == sync_tool["input"]
      assert streamed_tool["name"] == sync_tool["name"]

      GenServer.stop(pid)
    end
  end

end
