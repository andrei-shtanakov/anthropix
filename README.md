# Anthropix

![Anthropix](https://raw.githubusercontent.com/lebrunel/anthropix/main/media/poster.webp)

![Hex.pm](https://img.shields.io/hexpm/v/anthropix?color=informational)
![License](https://img.shields.io/github/license/lebrunel/anthropix?color=informational)
![Build Status](https://img.shields.io/github/actions/workflow/status/lebrunel/anthropix/elixir.yml?branch=main)

Anthropix is an open-source Elixir client for the Anthropic API, providing a simple and convenient way to integrate Claude, Anthropic's powerful language model, into your applications.

- ✅ API client fully implementing the [Anthropic API](https://docs.anthropic.com/claude/reference/getting-started-with-the-api)
- 🧰 Tool use (function calling)
  - Automated agent loop for tool-calling conversations
- 💬 Live agentic sessions
  - Events as they happen, graceful cancellation, request deadlines
- 🧠 Extended thinking
- ⚡ Prompt caching
- 📦 Message batching
- 🛜 Streaming API requests
  - Stream to an Enumerable
  - Or stream messages to any Elixir process

## Installation

Add `anthropix` to your list of dependencies in `mix.exs`.

```elixir
def deps do
  [
    {:anthropix, git: "https://github.com/andrei-shtanakov/anthropix.git", branch: "main"}
  ]
end
```

> [!IMPORTANT]
> `Anthropix.Agent` and `Anthropix.Session` are additions in this fork and are **not** in the
> `anthropix` package published on Hex. Depending on `{:anthropix, "~> 0.6"}` gives you the
> upstream client without them.

## Quickstart

> [!NOTE]
> #### Beta features
>
> Anthropic frequently ship new features under a beta flag, requiring headers to be added to your requests to take advantage of the feature.
>
> If required, beta headers can be added with `init/2`.
>
> ```elixir
> client = Anthropix.init(beta: ["output-128k-2025-02-19"])
> ```

For more examples, refer to the [Anthropix documentation](https://hexdocs.pm/anthropix).

### Initiate a client.

See `Anthropix.init/2`.

```elixir
client = Anthropix.init(api_key)
```

### Chat with Claude

See `Anthropix.chat/2`.

```elixir
messages = [
  %{role: "user", content: "Why is the sky blue?"},
  %{role: "assistant", content: "Due to rayleigh scattering."},
  %{role: "user", content: "How is that different than mie scattering?"},
]

Anthropix.chat(client, [
  model: "claude-3-opus-20240229",
  messages: messages,
])
# {:ok, %{"content" => [%{
#   "type" => "text",
#   "text" => "Mie scattering affects all wavelengths similarly, while Rayleigh favors shorter ones."
# }], ...}}
```

### Streaming

A streaming request can be initiated by setting the `:stream` option.

When `:stream` is true a lazy `t:Enumerable.t/0` is returned which can be used with any `Stream` functions.

```elixir
{:ok, stream} = Anthropix.chat(client, [
  model: "claude-3-opus-20240229",
  messages: messages,
  stream: true,
])
# {:ok, #Function<52.53678557/2 in Stream.resource/3>}

stream
|> Stream.each(&update_ui_with_chunk/1)
|> Stream.run()
# :ok
```

Because the above approach builds the `t:Enumerable.t/0` by calling `receive`, using this approach inside GenServer callbacks may cause the GenServer to misbehave. Setting the `:stream` option to a `t:pid/0` returns a `t:Task.t/0` which will send messages to the specified process.

## Tool calling

Use `Anthropix.Agent` to automate a conversation loop where the model can request tools and you handle the results.

See `Anthropix.Agent.init/3` and `Anthropix.Agent.chat/3`.

```elixir
weather =
  Anthropix.Tool.new!(
    name: "get_weather",
    description: "Fetches current weather for a location.",
    input_schema: %{
      "type" => "object",
      "properties" => %{"location" => %{"type" => "string"}},
      "required" => ["location"]
    },
    function: &MyApp.Weather.fetch/1
  )

agent = Anthropix.Agent.init(Anthropix.init(), [weather])

{:ok, result} =
  Anthropix.Agent.chat(agent, [
    model: "claude-3-sonnet-20240229",
    max_tokens: 1024,
    messages: [%{role: "user", content: "What is the weather in London?"}]
  ])

Anthropix.Agent.Result.text(result)
```

Tools in one response run concurrently, each in its own process. The process dictionary and `Logger.metadata/0` are not inherited, and an Ecto sandbox connection has to be granted to the tool process explicitly by your application.

A tool that raises, throws, exits, times out or returns something other than `{:ok, result}` / `{:error, reason}` is reported back to the model as a failed tool result, and the loop carries on. Errors from the API itself are not disguised as tool failures — they come back to you.

The loop gives up after `max_iterations` calls to the API, and returns an `Anthropix.Agent.Error` carrying the conversation and usage accumulated so far.

## Live sessions

`Anthropix.Agent.chat/3` blocks until the whole conversation finishes. `Anthropix.Session` runs the same conversation in its own process and reports it as it happens — text as the model writes it, a line per tool call and result — and lets you cancel a request or give it a deadline.

Reach for it when there is a person at the other end watching a screen. Reach for `Agent` when the caller can simply wait.

See `Anthropix.Session.start_link/2`, `send/3` and `cancel/2`.

```elixir
{:ok, session} =
  Anthropix.Session.start_link(client,
    subscriber: self(),
    tools: [weather],
    max_iterations: 10,
    model: "claude-sonnet-4-20250514",
    max_tokens: 1024
  )

monitor = Process.monitor(session)
{:ok, ref} = Anthropix.Session.send(session, "What is the weather in London?", timeout: 30_000)
```

Every event arrives wrapped with the session and the ref that identifies the request:

```elixir
defp await(session, ref, monitor) do
  receive do
    {:anthropix, ^session, ^ref, {:text_delta, text}} ->
      IO.write(text)
      await(session, ref, monitor)

    {:anthropix, ^session, ^ref, {:tool_call, _id, name, _input}} ->
      IO.puts("calling " <> name)
      await(session, ref, monitor)

    {:anthropix, ^session, ^ref, {:done, result}} ->
      {:ok, Anthropix.Agent.Result.text(result)}

    {:anthropix, ^session, ^ref, {:error, error}} ->
      {:error, error}

    {:anthropix, ^session, ^ref, :cancelled} ->
      {:error, :cancelled}

    {:anthropix, ^session, ^ref, _event} ->
      await(session, ref, monitor)

    # The session stopped with this request still in flight. No terminal event
    # is coming for `ref`, so the loop has to end on this instead.
    {:DOWN, ^monitor, :process, ^session, reason} ->
      {:error, {:session_down, reason}}
  end
end
```

A request ends in exactly one of `{:done, result}`, `{:error, error}` or `:cancelled`, and nothing follows it — **for as long as the session lives**. A request still in flight when the session itself stops ends in none of the three: the session releases its resources and emits nothing. A subscriber that is also the owner never notices, because it is dying too; one that is not must monitor the session, which is what the `:DOWN` clause above is for.

Four things worth knowing before you build on it:

- **A session holds one request at a time.** A second `send/3` before the terminal returns `{:error, :busy}` rather than queueing.
- **`cancel/2` is graceful.** The API request stops at once and no further tools or rounds start, but tools already running are left to finish or hit their own timeouts. `:cancelled` arrives when they have, not when you call it.
- **`:timeout` is not a bound on time-to-terminal.** On expiry no new work starts, so the terminal can arrive later than the deadline by as much as the longest running tool has left. Wrap it yourself if you need a hard limit.
- **`{:tool_result, _, _, :ok | :error}` carries no payload.** That is noise reduction, not a security boundary — `{:done, result}` carries the whole conversation, tool results included.

## Which one to use

| You want | Use |
| --- | --- |
| One call, the whole answer | `Anthropix.chat/2` |
| Text as it is generated, no tools | `Anthropix.chat/2` with `stream: true` |
| Tools, and the caller can wait | `Anthropix.Agent.chat/3` |
| Tools plus live output, cancellation or a deadline | `Anthropix.Session` |
| Many independent requests at once | `Anthropix.Batch` |

## License

This package is open source and released under the [Apache-2 License](https://github.com/lebrunel/ollama/blob/master/LICENSE).

© Copyright 2024 [Push Code Ltd](https://www.pushcode.com/).
