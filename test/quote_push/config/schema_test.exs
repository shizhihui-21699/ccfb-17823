defmodule QuotePush.Config.SchemaTest do
  use ExUnit.Case, async: true

  alias QuotePush.Config.{Schema, Snapshot}

  describe "validate_patch/1" do
    test "accepts a valid partial patch" do
      assert :ok = Schema.validate_patch(%{batch_size: 10, limits: %{qps: 100}})
    end

    test "accepts an empty patch" do
      assert :ok = Schema.validate_patch(%{})
    end

    test "rejects unknown top-level keys" do
      assert {:error, {:unknown_key, "bogus"}} = Schema.validate_patch(%{bogus: 1})
    end

    test "rejects unknown limit keys" do
      assert {:error, {:unknown_key, "limits.bogus"}} =
               Schema.validate_patch(%{limits: %{bogus: 1}})
    end

    test "enforces ranges on every integer field" do
      assert {:error, {:out_of_range, :push_interval_ms, 20, 60_000, 1}} =
               Schema.validate_patch(%{push_interval_ms: 1})

      assert {:error, {:out_of_range, :batch_size, 1, 2_000, 0}} =
               Schema.validate_patch(%{batch_size: 0})

      assert {:error, {:out_of_range, :max_symbols, 1, 10_000, 99_999}} =
               Schema.validate_patch(%{max_symbols: 99_999})
    end

    test "rejects a non-boolean enabled" do
      assert {:error, {:invalid, :enabled, _}} = Schema.validate_patch(%{enabled: "yes"})
    end

    test "rejects a symbol list that is too long" do
      symbols = Enum.map(1..10_001, &"S#{&1}")

      assert {:error, {:invalid, :symbols, :too_many}} =
               Schema.validate_patch(%{symbols: symbols})
    end

    test "rejects non-string symbols" do
      assert {:error, {:invalid, :symbols, :entry}} = Schema.validate_patch(%{symbols: [1, 2]})
    end

    test "rejects an over-long symbol" do
      assert {:error, {:invalid, :symbols, :entry}} =
               Schema.validate_patch(%{symbols: [String.duplicate("A", 100)]})
    end

    test "rejects a non-map patch" do
      assert {:error, {:invalid_patch, _}} = Schema.validate_patch("nope")
    end
  end

  describe "merge/2" do
    test "is recursive for nested maps" do
      base = %{limits: %{qps: 1, burst: 2}, batch_size: 5}
      patch = %{limits: %{qps: 100}}

      assert Schema.merge(base, patch) == %{limits: %{qps: 100, burst: 2}, batch_size: 5}
    end

    test "a nil value removes the key" do
      assert Schema.merge(%{a: 1, b: 2}, %{b: nil}) == %{a: 1}
    end

    test "scalar replacement wins" do
      assert Schema.merge(%{a: 1}, %{a: 2}) == %{a: 2}
    end
  end

  describe "apply_patch/2" do
    test "preserves identity and revision" do
      base = %{Snapshot.default("inst") | rev: 7, institution_id: "inst"}
      {:ok, next} = Schema.apply_patch(base, %{batch_size: 12})

      assert next.rev == 7
      assert next.institution_id == "inst"
      assert next.batch_size == 12
    end

    test "rejects a patch that would produce an invalid document" do
      base = Snapshot.default("inst")
      assert {:error, _} = Schema.apply_patch(base, %{limits: %{qps: -1}})
    end

    test "a sequence of valid patches cannot produce an invalid combination" do
      base = Snapshot.default("inst")

      # Each individually legal, and the merged result is checked too.
      {:ok, s1} = Schema.apply_patch(base, %{limits: %{qps: 5}})
      {:ok, s2} = Schema.apply_patch(s1, %{limits: %{burst: 10}})
      assert s2.qps == 5 and s2.burst == 10
    end
  end

  describe "snapshot projection" do
    test "to_map and from_map round-trip" do
      s = %{Snapshot.default("i") | symbols: ["A"], qps: 5, burst: 9, batch_size: 3}
      assert Snapshot.from_map(s, Snapshot.to_map(s)) == s
    end

    test "to_json includes identity and provenance" do
      s = %{Snapshot.default("i") | rev: 3, updated_by: "alice"}
      json = Snapshot.to_json(s)
      assert json.institution_id == "i"
      assert json.rev == 3
      assert json.updated_by == "alice"
      assert json.limits.qps == s.qps
    end
  end
end
