defmodule Commanded.EventStore.Adapters.InMemory.PartitionByZeroSubscribersDstTest do
  use ExUnit.Case, async: true
  alias Commanded.EventStore.Adapters.InMemory
  alias Commanded.EventStore.Adapters.InMemory.PersistentSubscription
  alias Commanded.EventStore.{EventData, RecordedEvent}

  test "PersistentSubscription with partition_by returns {:error, :no_subscriber_available} when no subscribers are connected" do
    sub = %PersistentSubscription{
      name: "part-sub",
      stream_uuid: :all,
      checkpoint: 0,
      partition_by: fn event -> event.stream_id end,
      subscribers: []
    }
    event = %RecordedEvent{event_number: 1, stream_id: "s1", stream_version: 1, data: %{}}
    assert {:error, :no_subscriber_available} = PersistentSubscription.publish(sub, event)
  end

  test "InMemory event store stays alive when appending after partitioned subscriber disconnects" do
    app = :"PartSubApp#{:erlang.unique_integer([:positive])}"
    {:ok, specs, meta} = InMemory.child_spec(app, [])
    {:ok, _sup} = start_supervised(%{id: app, start: {Supervisor, :start_link, [specs, [strategy: :one_for_one]]}})

    {:ok, sub_pid} = InMemory.subscribe_to(meta, :all, "part-sub", self(), :origin, partition_by: fn e -> e.stream_id end)
    :ok = InMemory.unsubscribe(meta, sub_pid)
    ev = %EventData{event_type: "TestEvent", data: %{a: 1}}
    assert :ok = InMemory.append_to_stream(meta, "stream-1", 0, [ev])
  end
end
