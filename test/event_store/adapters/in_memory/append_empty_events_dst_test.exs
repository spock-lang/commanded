defmodule Commanded.EventStore.Adapters.InMemory.AppendEmptyEventsDstTest do
  use ExUnit.Case, async: true
  alias Commanded.EventStore.Adapters.InMemory

  test "append_to_stream with an empty event list succeeds as a no-op without crashing the event store" do
    app = :"AppendEmptyApp#{:erlang.unique_integer([:positive])}"
    {:ok, specs, meta} = InMemory.child_spec(app, [])
    {:ok, _sup} = start_supervised(%{id: app, start: {Supervisor, :start_link, [specs, [strategy: :one_for_one]]}})

    assert :ok = InMemory.append_to_stream(meta, "stream-1", :any_version, [])
    assert :ok = InMemory.append_to_stream(meta, "stream-1", 0, [])
    assert {:error, :stream_not_found} = InMemory.stream_forward(meta, "stream-1")
  end
end
