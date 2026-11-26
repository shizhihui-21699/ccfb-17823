defmodule QuotePushWeb.UserSocket do
  @moduledoc """
  Socket entry point. Channel authorization happens in
  `QuotePushWeb.QuoteChannel.join/3`, which also binds the config reader.
  """

  use Phoenix.Socket

  channel "quotes:*", QuotePushWeb.QuoteChannel

  @impl true
  def connect(params, socket, _connect_info) do
    {:ok, assign(socket, :ticket, params["ticket"])}
  end

  @impl true
  def id(_socket), do: nil
end
