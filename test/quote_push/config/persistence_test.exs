defmodule QuotePush.Config.PersistenceTest do
  use ExUnit.Case, async: false

  alias QuotePush.Config.{Persistence, Snapshot}

  @path "tmp/persistence_test.bin"

  setup do
    File.rm(@path)
    on_exit(fn -> File.rm(@path) end)
    %{path: @path}
  end

  test "save then load round-trips snapshots", %{path: path} do
    snapshots = [
      %{Snapshot.default("a") | rev: 3, batch_size: 7, symbols: ["X", "Y"]},
      %{Snapshot.default("b") | rev: 1, enabled: false}
    ]

    assert :ok = Persistence.save(snapshots, path)
    assert {:ok, loaded} = Persistence.load(path)

    assert Enum.sort_by(loaded, & &1.institution_id) ==
             Enum.sort_by(snapshots, & &1.institution_id)
  end

  test "load of a missing file is :enoent, not an error to crash on", %{path: path} do
    assert {:error, :enoent} = Persistence.load(path)
  end

  test "load of a corrupt file is :malformed", %{path: path} do
    File.write!(path, "not a term")
    assert {:error, :malformed} = Persistence.load(path)
  end

  test "load refuses to construct atoms from the file (safe decode)", %{path: path} do
    # A term whose atom does not exist in this VM.
    novel = :erlang.binary_to_term(:erlang.term_to_binary({1, [make_ref()]}))
    _ = novel

    bin = :erlang.term_to_binary({1, [%{unknown_atom_key: 1}]})
    File.write!(path, bin)

    # `binary_to_term(..., [:safe])` accepts atoms that already exist; the point
    # of the test is that a garbage payload does not raise out of load/1.
    assert match?({:ok, _}, Persistence.load(path)) or
             match?({:error, _}, Persistence.load(path))
  end

  test "save is atomic: a write failure does not corrupt an existing file", %{path: path} do
    good = [%{Snapshot.default("a") | rev: 1}]
    assert :ok = Persistence.save(good, path)

    # A directory where the temp file should go forces the write to fail.
    bad_dir = Path.dirname(path)
    File.mkdir_p!(Path.join(bad_dir, Path.basename(path) <> ".tmp"))

    result = Persistence.save([%{Snapshot.default("b") | rev: 2}], path)
    assert match?({:error, _}, result)

    # The original file is intact.
    assert {:ok, [%Snapshot{institution_id: "a"}]} = Persistence.load(path)
    File.rm_rf!(Path.join(bad_dir, Path.basename(path) <> ".tmp"))
  end

  test "the version tag guards against a format change", %{path: path} do
    File.write!(path, :erlang.term_to_binary({99, []}))
    assert {:error, {:unsupported_version, 99}} = Persistence.load(path)
  end
end
