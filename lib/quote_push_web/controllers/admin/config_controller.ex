defmodule QuotePushWeb.Admin.ConfigController do
  @moduledoc """
  The institution admin API — the "对外暴露的修改入口" the brief asks to coalesce
  and throttle.

  ## Layered defences, in the order a request meets them

    1. **Body size cap.** `enforce_size/1` rejects an oversized patch before it
       reaches the store, so a client cannot grow stored rows without limit.
    2. **Validation in the caller.** `Schema.validate_patch/1` runs in the
       request process; an invalid patch never becomes a message.
    3. **Idempotency key** (`Idempotency-Key`). A client *retrying* an edit gets
       the first result and spends no further rate-limit budget. A client
       *looping* sends a fresh key each time and falls through to layer 4.
    4. **Rate limiting.** `Store.submit/3` debits the per-institution bucket and
       the node-wide bucket, answering `429` with `Retry-After`.
    5. **Coalescing.** Accepted patches are merged and committed once per window.

  The controller never touches ETS or `:persistent_term`; it only hands a
  validated patch to the store.

  ## Unknown keys

  Rejected rather than stored. A typo becomes a `422`, and an abusive client
  cannot add keys to grow a row (there is also an explicit cap per institution).
  """

  use QuotePushWeb, :controller

  alias QuotePush.Config.{Audit, Idempotency, Schema, Snapshot, Store}

  @max_body_bytes 16_384

  def show(conn, %{"id" => institution_id}) do
    case Store.fetch(institution_id) do
      {:ok, snapshot} ->
        json(conn, %{data: Snapshot.to_json(snapshot), stats: store_stats()})

      :error ->
        conn |> put_status(:not_found) |> json(%{errors: %{detail: "institution not found"}})
    end
  end

  def patch(conn, %{"id" => institution_id} = params) do
    with {:ok, body} <- fetch_body(conn, params),
         {:ok, body} <- enforce_size(body) do
      submit(conn, institution_id, body)
    else
      {:error, :too_large} ->
        too_large(conn)

      {:error, reason} ->
        conn |> put_status(:bad_request) |> json(%{errors: format_error(reason)})
    end
  end

  def replace(conn, %{"id" => institution_id} = params) do
    with {:ok, body} <- fetch_body(conn, params),
         {:ok, body} <- enforce_size(body) do
      # A PUT resets omitted editable fields to their defaults, which is what
      # "replace" should mean.
      full = Map.merge(Snapshot.to_map(Snapshot.default(institution_id)), body)
      submit(conn, institution_id, full)
    else
      {:error, :too_large} ->
        too_large(conn)

      {:error, reason} ->
        conn |> put_status(:bad_request) |> json(%{errors: format_error(reason)})
    end
  end

  def apply(conn, %{"id" => institution_id} = params) do
    with {:ok, body} <- fetch_body(conn, params),
         {:ok, body} <- enforce_size(body) do
      case Store.update(institution_id, body, actor: actor(conn)) do
        {:ok, snapshot} ->
          conn |> put_status(:ok) |> json(%{data: Snapshot.to_json(snapshot)})

        {:error, :institution_not_found} ->
          conn |> put_status(:not_found) |> json(%{errors: %{detail: "institution not found"}})

        {:error, :rate_limited, retry} ->
          rate_limited(conn, retry)

        {:error, {:invalid, reason}} ->
          conn |> put_status(:unprocessable_entity) |> json(%{errors: format_error(reason)})
      end
    else
      {:error, :too_large} ->
        too_large(conn)

      {:error, reason} ->
        conn |> put_status(:bad_request) |> json(%{errors: format_error(reason)})
    end
  end

  @doc "The classified inventory of persistent-term write paths."
  def audit(conn, _params) do
    paths =
      Enum.map(Audit.paths(), fn p ->
        Map.take(p, [:id, :site, :trigger, :rate, :payload, :disposition, :rationale])
      end)

    json(conn, %{data: paths})
  end

  @doc "Live store statistics, for the ops dashboard."
  def stats(conn, _params), do: json(conn, %{data: store_stats()})

  # ---------------------------------------------------------------------------

  defp submit(conn, institution_id, body) do
    key = idempotency_key(conn)

    case Idempotency.fetch(key || "") do
      {:ok, response} ->
        conn |> put_status(:ok) |> json(Map.put(response, :replayed, true))

      :miss ->
        do_submit(conn, institution_id, body, key)
    end
  end

  defp do_submit(conn, institution_id, body, key) do
    case Store.submit(institution_id, body, actor: actor(conn)) do
      {:ok, %{accepted: true, coalesce_ms: coalesce_ms}} ->
        snapshot = Store.get(institution_id)

        response = %{
          data: Snapshot.to_json(snapshot),
          accepted: true,
          coalesce_ms: coalesce_ms
        }

        if key, do: Idempotency.store(key, response)

        conn
        |> put_status(:accepted)
        |> put_resp_header("x-config-coalesce-ms", Integer.to_string(coalesce_ms))
        |> json(response)

      {:error, :institution_not_found} ->
        conn |> put_status(:not_found) |> json(%{errors: %{detail: "institution not found"}})

      {:error, :rate_limited, retry} ->
        rate_limited(conn, retry)

      {:error, {:invalid, reason}} ->
        conn |> put_status(:unprocessable_entity) |> json(%{errors: format_error(reason)})
    end
  end

  defp rate_limited(conn, retry_ms) do
    conn
    |> put_status(:too_many_requests)
    |> put_resp_header("retry-after", Integer.to_string(max(1, div(retry_ms + 999, 1000))))
    |> json(%{errors: %{detail: "rate limited", retry_after_ms: retry_ms}})
  end

  defp too_large(conn) do
    conn |> put_status(:request_entity_too_large) |> json(%{errors: %{detail: "patch too large"}})
  end

  defp fetch_body(conn, params) do
    case conn.body_params do
      %Plug.Conn.Unfetched{} -> {:ok, normalize(Map.drop(params, ["id"]))}
      body when is_map(body) -> {:ok, normalize(body)}
      _ -> {:error, :bad_body}
    end
  end

  defp normalize(body) do
    Enum.reduce(body, %{}, fn {k, v}, acc ->
      Map.put(acc, normalize_key(k), normalize_value(k, v))
    end)
  end

  defp normalize_value("limits", v) when is_map(v) do
    Enum.reduce(v, %{}, fn {k, val}, acc -> Map.put(acc, normalize_key(k), val) end)
  end

  defp normalize_value(_, v), do: v

  # Map known keys to atoms; leave anything else as its original string so the
  # validator can report *which* key was unknown. Never create atoms from
  # request input.
  defp normalize_key(k) when is_atom(k), do: k

  defp normalize_key(k) when is_binary(k) do
    Enum.find(Schema.editable_keys(), k, &(Atom.to_string(&1) == k))
  end

  defp enforce_size(body) do
    if :erlang.external_size(body) > @max_body_bytes, do: {:error, :too_large}, else: {:ok, body}
  end

  defp actor(conn) do
    case get_req_header(conn, "x-institution-admin") do
      [actor | _] when byte_size(actor) > 0 -> actor
      _ -> "unknown"
    end
  end

  defp idempotency_key(conn) do
    case get_req_header(conn, "idempotency-key") do
      [key] when byte_size(key) in 1..128 -> key
      _ -> nil
    end
  end

  defp format_error({:unknown_key, key}), do: %{detail: "unknown key", key: to_string(key)}

  defp format_error({:out_of_range, key, min, max, _}),
    do: %{detail: "out of range", key: to_string(key), min: min, max: max}

  defp format_error({:invalid, key, _}), do: %{detail: "invalid value", key: to_string(key)}
  defp format_error(other), do: %{detail: inspect(other)}

  defp store_stats do
    Store.stats()
  rescue
    _ -> %{}
  end
end
