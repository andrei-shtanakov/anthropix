defmodule Anthropix.Tool do
  @moduledoc """
  A tool the model can call, binding a JSON Schema to an Elixir function.

  The function receives the decoded input as a map with string keys, and must
  return `{:ok, result}` or `{:error, reason}`. Any other return value is
  treated as a tool failure.

  > #### Tool functions run in their own process {: .warning}
  >
  > The process dictionary and `Logger.metadata/0` are not inherited, and an
  > Ecto sandbox connection has to be granted to the tool process explicitly by
  > your application. Anthropix does not move caller context for you.
  """
  use Anthropix.Schemas

  schema(:tool,
    name: [
      type: :string,
      required: true,
      doc: "Name of the tool, as the model will call it."
    ],
    description: [
      type: :string,
      required: true,
      doc: "What the tool does. Write it for the model, not for a colleague."
    ],
    input_schema: [
      type: {:map, {:or, [:atom, :string]}, :any},
      required: true,
      doc: "JSON Schema describing the tool input."
    ],
    function: [
      type: {:fun, 1},
      required: true,
      doc: "Receives the input map, returns `{:ok, result}` or `{:error, reason}`."
    ],
    timeout: [
      type: :pos_integer,
      default: 30_000,
      doc: "Milliseconds this tool may run before it is killed."
    ]
  )

  defstruct [:name, :description, :input_schema, :function, timeout: 30_000]

  @typedoc "Tool struct"
  @type t() :: %__MODULE__{
          name: String.t(),
          description: String.t(),
          input_schema: map(),
          function: (map() -> {:ok, term()} | {:error, term()}),
          timeout: pos_integer()
        }

  @doc """
  Builds a tool.

  ## Options

  #{doc(:tool)}
  """
  @spec new(keyword()) :: {:ok, t()} | {:error, NimbleOptions.ValidationError.t()}
  def new(opts \\ []) do
    with {:ok, opts} <- NimbleOptions.validate(opts, schema(:tool)) do
      {:ok, struct(__MODULE__, opts)}
    end
  end

  @doc """
  Builds a tool, raising `NimbleOptions.ValidationError` on invalid options.
  """
  @spec new!(keyword()) :: t()
  def new!(opts \\ []) do
    struct(__MODULE__, NimbleOptions.validate!(opts, schema(:tool)))
  end

  @doc false
  @spec to_api(t()) :: map()
  def to_api(%__MODULE__{} = tool) do
    %{name: tool.name, description: tool.description, input_schema: tool.input_schema}
  end
end
