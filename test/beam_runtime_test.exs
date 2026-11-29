defmodule Spectre.Beam.RuntimeTest.Adapter do
  @behaviour Spectre.Beam.Channel

  alias Spectre.Beam.Content
  alias Spectre.Beam.Inbound
  alias Spectre.Beam.Receipt

  @impl true
  def capabilities(_opts), do: MapSet.new([:text, :document])

  @impl true
  def decode(event, _opts) do
    {:ok,
     %Inbound{
       message_id: event.message_id,
       conversation_id: event.conversation_id,
       sender: event.sender,
       recipient: "agent",
       content: Content.text(event.text),
       authenticated?: true,
       occurred_at: ~U[2026-07-28 10:00:00Z],
       metadata: %{}
     }}
  end

  @impl true
  def deliver(outbound, opts) do
    if pid = Keyword.get(opts, :test_pid), do: send(pid, {:beam_delivered, outbound})

    {:ok,
     Receipt.accepted(
       outbound,
       provider_message_id: "provider-#{outbound.idempotency_key}"
     )}
  end
end

defmodule Spectre.Beam.RuntimeTest.Server do
  use Spectre.Server

  def handle_flow({:sales_flow, :sales_question}, _input, ctx),
    do: respond(ctx, "sales reply")

  def handle_flow({:support_flow, :support_question}, _input, ctx),
    do: respond(ctx, "support reply")

  def handle_flow({:generic_flow, :generic_question}, _input, ctx),
    do: respond(ctx, "generic reply")
end

defmodule Spectre.Beam.RuntimeTest.Agent do
  use Spectre.Agent, server: Spectre.Beam.RuntimeTest.Server
  use Spectre.Beam

  beaming do
    channel(:sales,
      type: :whatsapp,
      adapter: Spectre.Beam.RuntimeTest.Adapter
    )

    channel(:support,
      type: :whatsapp,
      adapter: Spectre.Beam.RuntimeTest.Adapter,
      planner_exposure: [:send_text]
    )
  end

  flow :sales_flow, beam: :sales do
    on(:sales_question, regex: ~r/^question$/)
  end

  flow :support_flow, beam: :support do
    on(:support_question, regex: ~r/^question$/)
  end

  flow :generic_flow do
    on(:generic_question, regex: ~r/^question$/)
  end
end

defmodule Spectre.Beam.RuntimeTest do
  use ExUnit.Case, async: false

  alias Spectre.Action.Provider
  alias Spectre.Beam.RuntimeTest.Adapter
  alias Spectre.Beam.RuntimeTest.Agent
  alias Spectre.Beam.Store

  setup do
    :ok = Store.reset()
    :ok
  end

  test "source-specific flow wins and the reply preserves endpoint affinity" do
    event = event("sales-1", "conversation-1", "customer-1")
    server = start_supervised!({Spectre.Server, agent: Agent, consumer: self()})
    opts = [adapter_opts: [test_pid: self()]]

    assert {:ok, exchange} = Spectre.Beam.handle(server, :sales, event, opts)
    assert %{interaction: interaction, status: :accepted} = exchange.turn
    assert exchange.input.source.kind == :beam
    assert exchange.input.source.mount == :sales
    assert exchange.receipt == nil
    assert_receive {Spectre.Server, ^server, {:response, ^interaction, "sales reply", _}}, 1_000
    refute_received {:beam_delivered, _}

    response = {:response, interaction, "sales reply", [message_id: "accepted-response"]}
    assert {:ok, receipt} = Spectre.Beam.reply(Agent, exchange.inbound, response, opts)
    assert receipt.status == :accepted

    assert_receive {:beam_delivered, outbound}
    assert outbound.endpoint == :sales
    assert outbound.conversation_id == "conversation-1"
    assert outbound.to == "customer-1"
    assert outbound.reply_to == "sales-1"
    assert outbound.content.text == "sales reply"

    assert {:ok, ^receipt} = Spectre.Beam.reply(Agent, exchange.inbound, response, opts)
    refute_received {:beam_delivered, _}
  end

  test "two endpoints of the same type route independently" do
    server = start_supervised!({Spectre.Server, agent: Agent, consumer: self()})
    event = event("support-1", "conversation-2", "customer-2")

    assert {:ok, %{turn: %{interaction: interaction}}} =
             Spectre.Beam.handle(server, :support, event)

    assert_receive {Spectre.Server, ^server, {:response, ^interaction, "support reply", _}}, 1_000
  end

  test "an inbound retry never starts a second interaction" do
    server = start_supervised!({Spectre.Server, agent: Agent, consumer: self()})
    event = event("same-message", "conversation-3", "customer-3")

    assert {:ok, first} = Spectre.Beam.handle(server, :sales, event)
    assert %{interaction: interaction} = first.turn
    assert_receive {Spectre.Server, ^server, {:response, ^interaction, "sales reply", _}}, 1_000

    assert {:ok, duplicate} = Spectre.Beam.handle(server, :sales, event)
    assert duplicate.duplicate?
    assert duplicate.turn == first.turn
    assert duplicate.receipt == nil
    refute_receive {Spectre.Server, ^server, {:response, _, _, _}}, 50
  end

  test "caller-owned routing can summon a subject-scoped Server for a channel" do
    assert {:error, :beam_conversation_required} =
             Spectre.Beam.Runtime.turn(Agent, "question")

    event = event("subject-message", "direct-conversation", "customer")
    subject = "direct-beam-#{System.unique_integer([:positive])}"

    assert {:ok, %{turn: %{interaction: interaction}}} =
             Spectre.Beam.handle(Agent, :sales, event, server_opts: [subject: subject])

    assert {:ok, server} = Spectre.Server.Registry.lookup(Agent, subject)
    on_exit(fn -> Spectre.dismiss(Spectre.Server.Supervisor, server) end)
    assert_receive {Spectre.Server, ^server, {:response, ^interaction, "sales reply", _}}, 1_000
  end

  defp event(message, conversation, sender) do
    %{message_id: message, conversation_id: conversation, sender: sender, text: "question"}
  end

  test "planner discovery is opt-in per endpoint and operation" do
    providers = Spectre.ActionConfig.providers(Agent)
    sales = Enum.find(providers, &(&1.id == {:beam, :sales}))
    support = Enum.find(providers, &(&1.id == {:beam, :support}))

    assert {:ok, []} = Provider.actions(sales)
    assert {:ok, support_specs} = Provider.actions(support)
    assert Enum.map(support_specs, & &1.name) == [:send_text]

    assert {:ok, all_specs} = Provider.actions(sales, :all)
    assert Enum.sort(Enum.map(all_specs, & &1.name)) == [:send_document, :send_text]
  end

  test "undeclared Beam endpoints fail while the Agent compiles" do
    module = Module.concat(__MODULE__, "Unknown#{System.unique_integer([:positive])}")

    source = """
    defmodule #{inspect(module)} do
      use Spectre.Agent
      use Spectre.Beam

      beaming do
        channel :known, adapter: #{inspect(Adapter)}
      end

      flow :invalid, beam: :missing do
        on :question, regex: ~r/question/ do
          reply "no"
        end
      end
    end
    """

    assert_raise ArgumentError, ~r/unknown_beam_endpoint/, fn ->
      Code.compile_string(source)
    end
  end
end
