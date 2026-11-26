defmodule QuotePush.Config.AuditTest do
  @moduledoc """
  Guards the inventory in `QuotePush.Config.Audit`.

  The brief's first deliverable was "find every write path to the persistent
  store". That finding is only trustworthy if it stays true, so this test scans
  the source tree for `:persistent_term` writes and fails when one appears at a
  site the audit does not know about. Adding a persistent term now requires
  classifying it here first.
  """

  use ExUnit.Case, async: true

  alias QuotePush.Config.Audit

  @lib_root Path.expand("../../../lib", __DIR__)

  test "every :persistent_term write site in lib/ is classified" do
    sites = scan_write_sites()

    known = MapSet.new(Audit.allowed_write_sites(), fn {mod, fun} -> {mod, fun} end)

    unclassified = Enum.reject(sites, fn {mod, fun} -> MapSet.member?(known, {mod, fun}) end)

    assert unclassified == [],
           """
           Unclassified :persistent_term write(s) found:

           #{Enum.map_join(unclassified, "\n", fn {m, f} -> "  #{inspect(m)}.#{f}" end)}

           Classify each one in QuotePush.Config.Audit (paths/0 and
           allowed_write_sites/0): record its trigger, frequency and why it
           belongs in persistent_term rather than ETS or :atomics.
           """
  end

  test "write sites are found at all (the scanner is not vacuous)" do
    assert length(scan_write_sites()) > 0
  end

  test "each moved path is off persistent_term and each kept one has a rationale" do
    for entry <- Audit.moved() do
      assert entry.disposition in [:ets, :atomics]
      assert is_binary(entry.rationale) and entry.rationale != ""
    end

    for entry <- Audit.kept() do
      assert entry.disposition == :kept_persistent_term
      assert is_binary(entry.rationale) and entry.rationale != ""
      # A kept path must be justified by a low write rate; otherwise it is the
      # original bug wearing a new name.
      refute entry.rate =~ "unbounded"
    end
  end

  test "the audit names both delete-style and put-style writes" do
    ids = Enum.map(Audit.paths(), & &1.id)
    assert :admin_limit_edit in ids
    assert :deprovision in ids
  end

  test "markdown rendering includes every entry" do
    md = Audit.to_markdown()

    for entry <- Audit.paths() do
      assert md =~ entry.site
    end
  end

  # Scans each .ex file, tracks the enclosing def/defp, and reports writes in
  # lib/ only. Excluded, and why:
  #   * /mix/tasks/ and bench.ex — measurement scaffolding that deliberately
  #     drives the legacy baseline;
  #   * legacy.ex — the archived anti-pattern itself, classified in Audit.
  @excluded ~w(bench.ex legacy.ex)

  defp scan_write_sites do
    @lib_root
    |> Path.join("**/*.ex")
    |> Path.wildcard()
    |> Enum.reject(&(&1 =~ "/mix/tasks/"))
    |> Enum.reject(&(Path.basename(&1) in @excluded))
    |> Enum.flat_map(&scan_file/1)
    |> Enum.uniq()
  end

  defp scan_file(path) do
    module = module_name(path)
    lines = File.read!(path) |> String.split("\n")

    {sites, _current} =
      Enum.reduce(lines, {[], nil}, fn line, {acc, current} ->
        cond do
          match = Regex.run(~r/^\s*defp?\s+([a-z_][a-zA-Z0-9_?!]*)/, line) ->
            {acc, Enum.at(match, 1)}

          persistent_term_write?(line) and current != nil ->
            {[{module, String.to_atom(current)} | acc], current}

          true ->
            {acc, current}
        end
      end)

    sites
  end

  defp persistent_term_write?(line) do
    String.contains?(line, ":persistent_term.put") or
      String.contains?(line, ":persistent_term.erase") or
      String.contains?(line, "persistent_term.put")
  end

  defp module_name(path) do
    content = File.read!(path)

    case Regex.run(~r/^defmodule\s+([A-Za-z0-9_.]+)\s+do/m, content) do
      [_, name] -> Module.concat([name])
      _ -> nil
    end
  end
end
