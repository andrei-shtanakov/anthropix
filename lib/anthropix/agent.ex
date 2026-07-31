defmodule Anthropix.Agent do
  @moduledoc """
  Automates tool calling: hand over a prompt and a set of tools, get back the
  final answer, the whole conversation and summed usage.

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

  > #### Tool functions run in their own process {: .warning}
  >
  > Tools in one response are executed concurrently, each in its own process.
  > The process dictionary and `Logger.metadata/0` are not inherited, and an
  > Ecto sandbox connection has to be granted to the tool process explicitly by
  > your application. A tool killed on timeout may have completed part of its
  > side effects.
  """
  use Anthropix.Schemas

  alias Anthropix.Agent.{Error, Loop, Result}
  alias Anthropix.Tool

  schema(:agent_options,
    max_iterations: [
      type: :pos_integer,
      default: 10,
      doc: "Maximum number of calls to the API before the loop gives up."
    ],
    max_concurrency: [
      type: {:or, [:pos_integer, {:in, [nil]}]},
      default: nil,
      doc: "Tools to run at once. Defaults to every call in the current response."
    ]
  )

  defstruct [:client, tools: [], options: []]

  @typedoc "Agent struct"
  @type t() :: %__MODULE__{
          client: Anthropix.client(),
          tools: [Tool.t()],
          options: keyword()
        }

  @doc """
  Builds an agent from a client and a list of tools.

  ## Options

  #{doc(:agent_options)}

  Raises `NimbleOptions.ValidationError` on invalid options — a malformed agent
  is a wiring error, not a runtime condition.
  """
  @spec init(Anthropix.client(), [Tool.t()], keyword()) :: t()
  def init(client, tools, opts \\ []) do
    %__MODULE__{
      client: client,
      tools: tools,
      options: NimbleOptions.validate!(opts, schema(:agent_options))
    }
  end

  @doc """
  Chats with the model, running any tools it calls until it stops asking.

  `params` takes the same keys as `Anthropix.chat/2`; `:stream` is forced to
  `false` and `:tools` is replaced with the agent's own tools. Options are
  passed separately because `params` is validated against the chat schema.
  """
  @spec chat(t(), keyword(), keyword()) :: {:ok, Result.t()} | {:error, Error.t()}
  def chat(%__MODULE__{} = agent, params, opts \\ []) do
    case NimbleOptions.validate(Keyword.merge(agent.options, opts), schema(:agent_options)) do
      {:ok, options} ->
        params =
          params
          |> Keyword.put(:stream, false)
          |> Keyword.put(:tools, Enum.map(agent.tools, &Tool.to_api/1))

        Loop.run(agent.client, params, agent.tools, options)

      {:error, %NimbleOptions.ValidationError{} = error} ->
        {:error, %Error{reason: error}}
    end
  end
end
