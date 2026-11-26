defmodule QuotePushWeb.Admin.ConfigControllerTest do
  @moduledoc """
  End-to-end behaviour of the admin API: the "修改入口" the brief asks to coalesce
  and throttle.
  """

  use QuotePushWeb.ConnCase, async: false

  alias QuotePush.Config.Store

  setup do
    institution = "api-#{System.unique_integer([:positive])}"

    {:ok, _} =
      Store.register(institution, %{
        symbols: ["600000", "600001"],
        limits: %{qps: 1_000, burst: 2_000}
      })

    %{institution: institution}
  end

  test "GET returns the current snapshot", %{conn: conn, institution: id} do
    conn = get(conn, "/api/admin/institutions/#{id}/config")
    assert %{"data" => data} = json_response(conn, 200)
    assert data["institution_id"] == id
    assert data["symbols"] == ["600000", "600001"]
    assert data["limits"]["qps"] == 1_000
  end

  test "GET on an unknown institution is 404", %{conn: conn} do
    conn = get(conn, "/api/admin/institutions/ghost/config")
    assert %{"errors" => _} = json_response(conn, 404)
  end

  test "PATCH is accepted and applied within the coalescing window", %{
    conn: conn,
    institution: id
  } do
    conn = patch(conn, "/api/admin/institutions/#{id}/config", %{"batch_size" => 64})
    body = json_response(conn, 202)

    assert body["accepted"] == true
    assert body["coalesce_ms"] > 0
    assert get_resp_header(conn, "x-config-coalesce-ms") != []

    Store.flush()
    assert Store.get(id).batch_size == 64
  end

  test "PATCH rejects unknown keys with 422", %{conn: conn, institution: id} do
    conn = patch(conn, "/api/admin/institutions/#{id}/config", %{"backdoor" => true})
    assert %{"errors" => %{"key" => "backdoor"}} = json_response(conn, 422)
  end

  test "PATCH rejects out-of-range values with 422 and the offending key", %{
    conn: conn,
    institution: id
  } do
    conn = patch(conn, "/api/admin/institutions/#{id}/config", %{"batch_size" => 999_999})
    assert %{"errors" => %{"key" => "batch_size"}} = json_response(conn, 422)
  end

  test "an abusive change loop is rejected with 429 and Retry-After", %{
    conn: conn,
    institution: id
  } do
    {:ok, _} = Store.update(id, %{limits: %{qps: 2, burst: 2}})
    # Let the bucket's timestamp settle so the first request of the storm is on a
    # clean full bucket.
    Process.sleep(5)

    responses =
      for _ <- 1..40 do
        conn
        |> recycle()
        |> patch("/api/admin/institutions/#{id}/config", %{"batch_size" => 80})
        |> then(fn c -> {c.status, get_resp_header(c, "retry-after")} end)
      end

    statuses = Enum.map(responses, &elem(&1, 0))

    assert 429 in statuses,
           "expected at least one 429, got #{inspect(Enum.frequencies(statuses))}"

    assert Enum.count(statuses, &(&1 == 429)) > 20

    {429, [retry_after]} = Enum.find(responses, &(elem(&1, 0) == 429))
    assert String.to_integer(retry_after) >= 1
  end

  test "an idempotency key makes a retry free", %{conn: conn, institution: id} do
    {:ok, _} = Store.update(id, %{limits: %{qps: 1, burst: 1}})

    key = "key-#{System.unique_integer([:positive])}"

    first =
      conn
      |> put_req_header("idempotency-key", key)
      |> patch("/api/admin/institutions/#{id}/config", %{"batch_size" => 70})

    assert first.status == 202
    # Replaying with the same key must return the cached response, not a 429.
    header = hd(get_req_header(first, "idempotency-key") || ["missing"])

    second =
      build_conn()
      |> put_req_header("idempotency-key", header)
      |> patch("/api/admin/institutions/#{id}/config", %{"batch_size" => 70})

    assert second.status == 200
    assert json_response(second, 200)["replayed"] == true
  end

  test "PUT replaces omitted fields with defaults", %{conn: conn, institution: id} do
    conn = put(conn, "/api/admin/institutions/#{id}/config", %{"batch_size" => 9})
    assert conn.status == 202
    Store.flush()
    # symbols was omitted, so a replace resets it.
    assert Store.get(id).symbols == []
    assert Store.get(id).batch_size == 9
  end

  test "POST apply commits immediately", %{conn: conn, institution: id} do
    conn = post(conn, "/api/admin/institutions/#{id}/config/apply", %{"batch_size" => 33})
    assert %{"data" => data} = json_response(conn, 200)
    assert data["batch_size"] == 33
    assert Store.get(id).batch_size == 33
  end

  test "the audit endpoint publishes the write-path inventory", %{conn: conn} do
    conn = get(conn, "/api/admin/institutions/whatever/config/audit")
    assert %{"data" => paths} = json_response(conn, 200)
    assert Enum.any?(paths, &(&1["id"] == "admin_limit_edit"))
    assert Enum.all?(paths, &Map.has_key?(&1, "rationale"))
  end

  test "oversized patches are rejected", %{conn: conn, institution: id} do
    symbols = Enum.map(1..5_000, &"SYM#{&1}")

    conn = patch(conn, "/api/admin/institutions/#{id}/config", %{"symbols" => symbols})
    assert conn.status in [413, 422]
  end

  test "an unknown institution cannot be written", %{conn: conn} do
    conn = patch(conn, "/api/admin/institutions/nope/config", %{"batch_size" => 5})
    assert conn.status == 404
  end
end
