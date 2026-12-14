defmodule Commanded.Subscriptions.MonitorLeakAndOooAckDstTest do
  use ExUnit.Case, async: true
  alias Commanded.Subscriptions

  test "wait_for demonitors callers on unsubscribe/notify and out-of-order acks do not regress last_seen" do
    app = :"SubLeakApp#{:erlang.unique_integer([:positive])}"
    {:ok, pubsub_specs, pubsub_meta} = Commanded.PubSub.LocalPubSub.child_spec(app, [])
    reg_name = Module.concat([app, Commanded.Subscriptions.Registry])
    sub_name = Module.concat([app, Commanded.Subscriptions])
    {:ok, sup} = start_supervised(%{id: app, start: {Supervisor, :start_link, [pubsub_specs ++ [{Commanded.Subscriptions.Registry, application: app, name: reg_name}], [strategy: :one_for_one]]}})
    Commanded.Application.Config.associate(sup, app, pubsub: {Commanded.PubSub.LocalPubSub, pubsub_meta})
    {:ok, sub_pid} = Supervisor.start_child(sup, {Commanded.Subscriptions, application: app, name: sub_name})

    :ok = Subscriptions.register(app, "h1", H1, self(), :strong)
    {:monitors, mons0} = Process.info(sub_pid, :monitors)

    for v <- 1..5 do
      assert {:error, :timeout} = Subscriptions.wait_for(app, "s1", v, [], 2)
    end

    # Wait for version 5 concurrently while ack arrives
    parent = self()
    spawn(fn ->
      Process.sleep(5)
      send(sub_pid, {:ack_event, "h1", "s1", 5})
      send(parent, :acked)
    end)
    assert :ok = Subscriptions.wait_for(app, "s1", 5, [], 500)
    assert_receive :acked, 500

    # Out-of-order stale ack must not regress last_seen from 5 down to 2
    send(sub_pid, {:ack_event, "h1", "s1", 2})
    assert Subscriptions.handled?(app, "s1", 5) == true

    {:monitors, mons1} = Process.info(sub_pid, :monitors)
    assert length(mons1) == length(mons0)
  end
end
