defmodule Commanded.EventStore.Adapters.InMemory.DeleteSubscriptionCrashDstTest do
  use ExUnit.Case, async: true
  alias Commanded.EventStore.Adapters.InMemory

  test "delete_subscription returns error tuple instead of crashing EventStore when active or stream mismatches" do
    app = :"DeleteSubApp#{:erlang.unique_integer([:positive])}"
    {:ok, specs, meta} = InMemory.child_spec(app, [])
    {:ok, _sup} = start_supervised(%{id: app, start: {Supervisor, :start_link, [specs, [strategy: :one_for_one]]}})

    {:ok, sub_pid} = InMemory.subscribe_to(meta, :all, "sub-1", self(), :origin, [])
    assert {:error, :subscription_already_exists} = InMemory.delete_subscription(meta, :all, "sub-1")

    :ok = InMemory.unsubscribe(meta, sub_pid)
    assert {:error, :subscription_not_found} = InMemory.delete_subscription(meta, "other-stream", "sub-1")
    assert :ok = InMemory.delete_subscription(meta, :all, "sub-1")
  end
end
