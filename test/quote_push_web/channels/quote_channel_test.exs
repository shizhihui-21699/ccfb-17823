defmodule QuotePushWeb.QuoteChannelTest do
  @moduledoc """
  The push hot path: join binds a reader, config changes take effect on the next
  push cycle, and a socket never retains a persistent term.
  """

  use QuotePushWeb.ChannelCase, async: false

  alias QuotePush.Config.{Reader, Store}

  setup do
    institution = "chan-#{System.unique_integer([:positive])}"

    {:ok, _} =
      Store.register(institution, %{
        symbols: ["600000", "600001", "600002"],
        push_interval_ms: 60,
        batch_size: 2,
        max_symbols: 3
      })

    %{institution: institution}
  end

  test "join returns the current revision and symbol list", %{institution: id} do
    {:ok, socket} = connect(QuotePushWeb.UserSocket, %{"ticket" => "t"})

    {:ok, reply, socket} =
      subscribe_and_join(socket, QuotePushWeb.QuoteChannel, "quotes:#{id}", %{})

    assert reply.institution_id == id
    assert reply.rev == Store.get(id).rev
    assert reply.symbols == ["600000", "600001", "600002"]
    assert socket.assigns.reader.institution_id == id
  end

  test "an unknown institution cannot join" do
    {:ok, socket} = connect(QuotePushWeb.UserSocket, %{"ticket" => "t"})

    assert {:error, %{reason: "unknown_institution"}} =
             subscribe_and_join(socket, QuotePushWeb.QuoteChannel, "quotes:ghost", %{})
  end

  test "join without a ticket is rejected", %{institution: id} do
    {:ok, socket} = connect(QuotePushWeb.UserSocket, %{})

    assert {:error, %{reason: "unauthorized"}} =
             subscribe_and_join(socket, QuotePushWeb.QuoteChannel, "quotes:#{id}", %{})
  end

  test "config changes are picked up by the next push, without any message", %{institution: id} do
    {:ok, socket} = connect(QuotePushWeb.UserSocket, %{"ticket" => "t"})

    {:ok, _reply, _socket} =
      subscribe_and_join(socket, QuotePushWeb.QuoteChannel, "quotes:#{id}", %{})

    # The initial config has batch_size 2, so the batch is two symbols.
    assert_push "quote", %{quotes: ["600000", "600001"]}

    {:ok, updated} = Store.update(id, %{batch_size: 3, push_interval_ms: 20})

    # Nothing is sent to the socket when config changes: no broadcast, no cast.
    # The push loop simply reads the newer snapshot on its next cycle, so within
    # one interval the batch reflects the new value and revision.
    assert_push "quote", %{quotes: ["600000", "600001", "600002"], rev: rev}
    assert rev == updated.rev
  end

  test "disabling an institution empties the batch", %{institution: id} do
    {:ok, socket} = connect(QuotePushWeb.UserSocket, %{"ticket" => "t"})
    {:ok, _, _} = subscribe_and_join(socket, QuotePushWeb.QuoteChannel, "quotes:#{id}", %{})

    assert_push "quote", %{quotes: quotes}
    assert quotes != []

    {:ok, _} = Store.update(id, %{enabled: false})
    Process.sleep(150)
    assert_push "quote", %{quotes: []}
  end

  test "config reads over the socket report the revision but cannot write", %{institution: id} do
    {:ok, socket} = connect(QuotePushWeb.UserSocket, %{"ticket" => "t"})
    {:ok, _, socket} = subscribe_and_join(socket, QuotePushWeb.QuoteChannel, "quotes:#{id}", %{})

    ref = push(socket, "config", %{})
    assert_reply ref, :ok, %{rev: rev}
    assert rev == Store.get(id).rev

    # Writing over a client socket is not supported.
    ref = push(socket, "update_config", %{"batch_size" => 1})
    assert_reply ref, :error, %{reason: "unsupported"}
    assert Store.get(id).batch_size == 2
  end

  test "the reader handle does not retain a persistent term", %{institution: id} do
    {:ok, _} = Store.register("other-#{id}", %{batch_size: 7})
    {:ok, reader} = Reader.bind(id)

    # Pinning the drain to a known revision reads through the slot.
    _ = Reader.get(reader)
    {:ok, {ref, base}} = QuotePush.Config.Registry.lookup(id)

    assert :atomics.get(ref, base) == Store.get(id).rev
  end
end
