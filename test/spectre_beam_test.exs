defmodule Spectre.Beam.StackContractTest.Telegram do
  @moduledoc false
end

defmodule Spectre.Beam.StackContractTest.WhatsApp do
  @moduledoc false
end

defmodule Spectre.Beam.StackContractTest.Stack do
  @moduledoc false

  use Spectre.Stack, id: :beam_contract

  install Spectre.Beam, delivery: :caller_owned do
    channel(:telegram, Spectre.Beam.StackContractTest.Telegram)
    channel(:whatsapp, Spectre.Beam.StackContractTest.WhatsApp)
  end
end

defmodule Spectre.Beam.StackContractTest.Server do
  use Spectre.Server
  def handle_flow({:telegram_only, :hello}, _input, ctx), do: respond(ctx, "telegram")
end

defmodule Spectre.Beam.StackContractTest.Agent do
  @moduledoc false

  use Spectre.Agent,
    stack: Spectre.Beam.StackContractTest.Stack,
    server: Spectre.Beam.StackContractTest.Server

  flow :telegram_only, beam: :telegram do
    on(:hello, regex: ~r/^hello$/)
  end
end

defmodule Spectre.Beam.StackContractTest do
  use ExUnit.Case, async: true

  alias Spectre.Beam.StackContractTest.Agent
  alias Spectre.Beam.StackContractTest.Stack
  alias Spectre.Stack.Contract.V1
  alias Spectre.Stack.Definition
  alias Spectre.Stack.Runtime

  test "publishes a compatible V1 manifest with the Beam binding" do
    assert {:ok, package} = V1.verify_installable(Spectre.Beam)

    assert package.id == :beam
    assert package.version == "0.1.1"
    assert package.contract == 1
    assert package.spectre == "~> 0.5.0"
    assert package.dsl == Spectre.Beam
    assert package.provides == [{:service, :beam}]
    assert package.operations == []
    assert package.actions == []
    assert package.resources == []
    assert package.agent_extensions == [Spectre.Beam.Extension]
  end

  test "selects the configured Spectre source outside the runtime dependency graph" do
    config = Mix.Project.config()
    assert config[:package][:licenses] == ["Apache-2.0"]
    assert "docs" in config[:package][:files]
    refute "test" in config[:package][:files]

    dependency =
      config
      |> Keyword.fetch!(:deps)
      |> Enum.find(&(elem(&1, 0) == :spectre))

    opts =
      case System.get_env("SPECTRE_PATH") do
        path when is_binary(path) and path != "" ->
          assert {:spectre, opts} = dependency
          assert opts[:path] == Path.expand(path, File.cwd!())
          assert opts[:override]
          opts

        _unset ->
          assert {:spectre, "~> 0.5.0", opts} = dependency
          refute Keyword.has_key?(opts, :path)
          opts
      end

    assert opts[:only] == :test
    refute Keyword.has_key?(opts, :git)
    refute Keyword.has_key?(opts, :github)
    refute Keyword.has_key?(opts, :runtime)
  end

  test "selecting the Stack activates Beam without use Spectre.Beam" do
    assert {:ok, mount} = Spectre.Extension.fetch(Agent, :beam)
    assert mount.module == Spectre.Beam.Extension
    assert mount.opts[:stack] == Stack

    assert {:ok, config} = Spectre.Beam.config(Agent)
    assert Enum.map(config.endpoints, & &1.id) == [:telegram, :whatsapp]
    assert Agent.__spectre_definition__().config[:beam] == config

    assert {:ok, stack_config} = Spectre.Stack.config(Agent, :beam)

    assert stack_config ==
             Spectre.Stack.installation(Agent, :beam) |> elem(1) |> Map.fetch!(:config)
  end

  test "Stack-only Beam source constraints route in an AgentServer" do
    input =
      Spectre.Input.new(%{
        text: "hello",
        source: %{kind: :beam, mount: :telegram}
      })

    server = start_supervised!({Spectre.Server, agent: Agent, consumer: self()})
    assert {:ok, interaction} = Spectre.Server.input(server, input)
    assert_receive {Spectre.Server, ^server, {:response, ^interaction, "telegram", _}}, 1_000
  end

  test "compiles ordered channel declarations inside a real Stack" do
    assert {:ok, installation} = Definition.installation(Stack, :beam)

    assert installation.config == %{
             options: [delivery: :caller_owned],
             channels: [
               {:telegram, Spectre.Beam.StackContractTest.Telegram},
               {:whatsapp, Spectre.Beam.StackContractTest.WhatsApp}
             ]
           }

    assert Stack.__spectre_stack_manifest__() == Definition.manifest(Stack)
  end

  test "rejects duplicate channel identifiers" do
    block =
      quote do
        channel(:telegram, Spectre.Beam.StackContractTest.Telegram)
        channel(:telegram, Spectre.Beam.StackContractTest.WhatsApp)
      end

    assert {:error, {:duplicate_beam_channel, :telegram}} =
             Spectre.Beam.compile([], block, __ENV__)
  end

  test "keeps provider clients caller-owned while resolving the Beam service" do
    assert {:ok, []} = Runtime.child_specs(Stack)

    assert {:ok, ref} = Definition.resolve(Stack, :service, :beam)
    assert ref.package == :beam
  end
end
