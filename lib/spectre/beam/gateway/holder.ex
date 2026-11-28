defmodule Spectre.Beam.Gateway.Holder do
  @moduledoc """
  Publishes a gateway's compiled specification to every process that needs it.

  The specification is immutable and read on nearly every message, so it is
  registered as the value of a `Registry` entry rather than fetched from a
  process. Lookups are direct ETS reads; the entry disappears when the gateway
  stops, which is what a supervisor restart should look like.
  """

  use GenServer

  alias Spectre.Beam.Gateway.Spec

  @registry Spectre.Beam.Registry

  @doc false
  @spec child_spec(Spec.t()) :: Supervisor.child_spec()
  def child_spec(%Spec{} = spec) do
    %{id: {__MODULE__, spec.name}, start: {__MODULE__, :start_link, [spec]}, type: :worker}
  end

  @spec start_link(Spec.t()) :: GenServer.on_start()
  def start_link(%Spec{} = spec), do: GenServer.start_link(__MODULE__, spec)

  @doc "Returns the compiled specification of a running gateway."
  @spec fetch(atom()) :: {:ok, Spec.t()} | {:error, :not_found}
  def fetch(name) when is_atom(name) do
    case Registry.lookup(@registry, {:gateway, name}) do
      [{_pid, %Spec{} = spec}] -> {:ok, spec}
      [] -> {:error, :not_found}
    end
  end

  @doc "Returns every running gateway name on this node."
  @spec list() :: [atom()]
  def list do
    Registry.select(@registry, [
      {{{:gateway, :"$1"}, :_, :_}, [], [:"$1"]}
    ])
  end

  @doc false
  def subject_turn(spec, agent, inbound, input, opts) do
    GenServer.call(
      {:via, Registry, {@registry, {:gateway, spec.name}}},
      {:subject_turn, agent, inbound, input, opts}
    )
  end

  # Responses may already be in our mailbox when input/3 returns. Remember the
  # caller before yielding. The conversation registers the longer-lived route.
  @impl GenServer
  def handle_call({:subject_turn, agent, inbound, input, opts}, {caller, _}, {spec, recent}) do
    server_opts =
      opts
      |> Keyword.get(:instance_opts, [])
      |> Keyword.merge(consumer: self(), notify_turn_completion: true)

    with {:ok, target} <-
           Spectre.Beam.Identity.resolve_instance(
             spec.supervisor,
             agent,
             inbound,
             Keyword.put(opts, :instance_opts, server_opts)
           ),
         %{consumer?: true} <- apply(:"Elixir.Spectre.Server", :identity, [target]),
         {:ok, %{interaction: id} = accepted} <- Spectre.Beam.Runtime.turn(target, input, opts) do
      key = {target, id}

      {:reply, {:ok, Map.put(accepted, :target, target)},
       {spec, [{key, caller} | Enum.take(recent, 255)]}}
    else
      %{consumer?: false} -> {:reply, {:error, :beam_server_consumer_conflict}, {spec, recent}}
      {:error, reason} -> {:reply, {:error, reason}, {spec, recent}}
    end
  end

  @impl GenServer
  def handle_info({:"Elixir.Spectre.Server", target, event} = message, {_spec, recent} = state)
      when is_tuple(event) and tuple_size(event) >= 2 do
    key = {target, elem(event, 1)}

    case Registry.lookup(@registry, {:interaction, key}) do
      [{pid, _}] -> send(pid, message)
      [] -> if route = List.keyfind(recent, key, 0), do: send(elem(route, 1), message)
    end

    {:noreply, state}
  end

  def handle_info(_message, state), do: {:noreply, state}

  @impl GenServer
  def init(spec) do
    case Registry.register(@registry, {:gateway, spec.name}, spec) do
      {:ok, _owner} -> {:ok, {spec, []}}
      {:error, {:already_registered, _pid}} -> {:stop, {:already_started, spec.name}}
    end
  end
end
