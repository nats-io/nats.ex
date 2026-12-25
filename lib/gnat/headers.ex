defmodule Gnat.Headers do
  @moduledoc false

  @spec encode([{iodata(), iodata()}]) :: iodata()
  def encode(headers) do
    Enum.map(headers, fn {name, value} ->
      Gnat.Validation.header!(name, value)
      [name, ": ", value, "\r\n"]
    end)
  end

  # Follows nats.go: a name is everything before the first colon, and only a line without a
  # colon or a missing blank line at the end is an error. A stray CR becomes a space, so
  # received headers can always be sent again.
  @spec decode(binary()) :: {[{binary(), binary()}], binary()} | :error
  def decode(binary), do: decode(binary, [])

  defp decode(binary, acc) do
    case :binary.split(binary, "\n") do
      [line, rest] when line in ["", "\r"] -> {Enum.reverse(acc), rest}
      [line, rest] -> decode_line(line, rest, acc)
      [_unterminated] -> :error
    end
  end

  defp decode_line(line, rest, acc) do
    case line |> String.replace("\r", " ") |> :binary.split(":") do
      ["", _value] -> decode(rest, acc)
      [name, value] -> decode(rest, [{String.downcase(name, :ascii), trim(value)} | acc])
      [_no_colon] -> :error
    end
  end

  defp trim(value), do: value |> String.trim_leading() |> String.trim_trailing()
end
