defmodule QuotePushWeb.ChannelCase do
  @moduledoc false

  use ExUnit.CaseTemplate

  using do
    quote do
      import Phoenix.ChannelTest
      import QuotePushWeb.ChannelCase

      @endpoint QuotePushWeb.Endpoint
    end
  end
end
