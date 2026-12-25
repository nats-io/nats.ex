defmodule Gnat.Validation do
  @moduledoc false

  def subject!(subject, kind) do
    unless subject != "" and valid_field?(subject) do
      raise ArgumentError, "invalid #{kind} subject: #{inspect(subject)}"
    end

    :ok
  end

  def queue_group!(queue) do
    unless valid_field?(queue) do
      raise ArgumentError, "invalid queue group: #{inspect(queue)}"
    end

    :ok
  end

  def inbox_prefix!(prefix) do
    unless valid_field?(prefix) do
      raise ArgumentError, "invalid inbox prefix: #{inspect(prefix)}"
    end

    :ok
  end

  # The value is left out of the message because headers can carry credentials.
  def header!(name, value) do
    if line_break?(name) or line_break?(value) do
      raise ArgumentError,
            "invalid header #{inspect(name)}: names and values can't contain CR or LF"
    end

    :ok
  end

  # `*` and `>` are wildcards only when they are a whole token.
  def no_wildcard!(name, kind) do
    if name |> String.split(".") |> Enum.any?(&(&1 in ["*", ">"])) do
      raise ArgumentError, "invalid #{kind}: #{inspect(name)} contains a wildcard"
    end

    :ok
  end

  def port!(port) do
    unless is_integer(port) and port in 0..65_535 do
      raise ArgumentError, "invalid port: #{inspect(port)}"
    end

    :ok
  end

  defp line_break?(iodata) do
    iodata |> IO.iodata_to_binary() |> :binary.match(["\r", "\n"]) != :nomatch
  end

  defp valid_field?(value) when is_binary(value) do
    :binary.match(value, [" ", "\t", "\r", "\n"]) == :nomatch
  end

  defp valid_field?(_value), do: false
end
