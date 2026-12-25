defmodule Gnat.Parsec do
  @moduledoc false
  defstruct partial: nil, pending: nil

  import NimbleParsec
  require Logger

  @info_keys Map.new(
               ~w(acc_is_sys api_lvl auth_required client_id client_ip cluster cluster_dynamic
                  connect_info connect_urls domain git_commit go headers host ip jetstream ldm
                  max_payload nonce port proto remote_account server_id server_name ssl_required
                  tls_available tls_required tls_verify version ws_connect_urls xkey)a,
               &{Atom.to_string(&1), &1}
             )

  # The server ends an argument only at a space, tab, CR or LF, and passes every other byte of a
  # subject through unchanged. A byte refused here would leave the frame unparsed, and with it
  # everything the server sends afterwards.
  # `ascii_string` would re-encode bytes above 127, so the binary is built from the raw bytes.
  subject =
    ascii_char(not: ?\s, not: ?\t, not: ?\r, not: ?\n)
    |> times(min: 1)
    |> reduce({:erlang, :list_to_binary, []})

  length = integer(min: 1)
  sid = integer(min: 1)

  whitespace =
    ascii_char([32, ?\t])
    |> times(min: 1)

  op_msg =
    ascii_char([?m, ?M])
    |> ascii_char([?s, ?S])
    |> ascii_char([?g, ?G])

  op_hmsg =
    ascii_char([?h, ?H])
    |> ascii_char([?m, ?M])
    |> ascii_char([?s, ?S])
    |> ascii_char([?g, ?G])

  op_err =
    ascii_char([?-])
    |> ascii_char([?e, ?E])
    |> ascii_char([?r, ?R])
    |> ascii_char([?r, ?R])

  op_info =
    ascii_char([?i, ?I])
    |> ascii_char([?n, ?N])
    |> ascii_char([?f, ?F])
    |> ascii_char([?o, ?O])

  op_ping =
    ascii_char([?p, ?P])
    |> ascii_char([?i, ?I])
    |> ascii_char([?n, ?N])
    |> ascii_char([?g, ?G])

  op_pong =
    ascii_char([?p, ?P])
    |> ascii_char([?o, ?O])
    |> ascii_char([?n, ?N])
    |> ascii_char([?g, ?G])

  op_ok =
    ascii_char([?+])
    |> ascii_char([?o, ?O])
    |> ascii_char([?k, ?K])

  # Errors quote the offending subject, which can itself contain quotes and any other byte.
  err_message =
    lookahead_not(string("'\r\n"))
    |> ascii_char(not: ?\r, not: ?\n)
    |> repeat()
    |> reduce({:erlang, :list_to_binary, []})

  err =
    replace(op_err, :err)
    |> ignore(whitespace)
    |> ignore(string("'"))
    |> concat(err_message)
    |> ignore(string("'\r\n"))

  msg =
    replace(op_msg, :msg)
    |> ignore(whitespace)
    |> concat(subject)
    |> ignore(whitespace)
    |> concat(sid)
    |> ignore(whitespace)
    |> choice([
      subject |> ignore(whitespace) |> concat(length),
      length
    ])
    |> ignore(string("\r\n"))

  hmsg =
    replace(op_hmsg, :hmsg)
    |> ignore(whitespace)
    |> concat(subject)
    |> ignore(whitespace)
    |> concat(sid)
    |> ignore(whitespace)
    |> choice([
      subject |> ignore(whitespace) |> concat(length) |> ignore(whitespace) |> concat(length),
      length |> ignore(whitespace) |> concat(length)
    ])
    |> ignore(string("\r\n"))

  ok = replace(op_ok |> string("\r\n"), :ok)
  ping = replace(op_ping |> string("\r\n"), :ping)
  pong = replace(op_pong |> string("\r\n"), :pong)

  info =
    replace(op_info, :info)
    |> ignore(whitespace)
    |> utf8_string([not: ?\r], min: 2)
    |> ignore(string("\r\n"))

  defparsecp(:command, choice([msg, hmsg, ok, ping, pong, info, err]))

  def new, do: %__MODULE__{}

  # Hot path: no partial header fragment, no pending body. This is the common case for
  # small messages that arrive complete in a single TCP chunk.
  def parse(%__MODULE__{partial: nil, pending: nil} = state, string) do
    {partial, pending, commands} = parse_commands(string, [])
    {%{state | partial: partial, pending: pending}, commands}
  end

  # Hot path variant: we have a partial header fragment from the previous chunk.
  # Prepend it and re-parse. Only the header is small, so the binary concatenation is cheap.
  def parse(%__MODULE__{partial: partial, pending: nil} = state, string) do
    {new_partial, pending, commands} = parse_commands(partial <> string, [])
    {%{state | partial: new_partial, pending: pending}, commands}
  end

  # Large-payload path: we already parsed the MSG header and are waiting for body bytes.
  # Accumulate incoming chunks into an iolist and only call iolist_to_binary once we have
  # enough bytes. This avoids the O(n²) cost of `partial <> string` that the original code
  # incurred — copying the entire accumulated buffer on every TCP chunk.
  def parse(
        %__MODULE__{pending: {:msg, subject, sid, reply_to, length, chunks, have}} = state,
        string
      ) do
    case accumulate_body(chunks, have, string, length) do
      {:accumulating, new_chunks, new_have} ->
        {%{state | pending: {:msg, subject, sid, reply_to, length, new_chunks, new_have}}, []}

      {:complete, binary} ->
        case binary do
          <<body::binary-size(^length), "\r\n", rest::binary>> ->
            {new_partial, new_pending, more} = parse_commands(rest, [])

            {%{state | partial: new_partial, pending: new_pending},
             [{:msg, subject, sid, reply_to, body} | more]}

          _other ->
            raise "malformed MSG termination: expected \\r\\n after #{length} byte body"
        end
    end
  end

  def parse(
        %__MODULE__{
          pending: {:hmsg, subject, sid, reply_to, header_length, total_length, chunks, have}
        } = state,
        string
      ) do
    case accumulate_body(chunks, have, string, total_length) do
      {:accumulating, new_chunks, new_have} ->
        {%{
           state
           | pending:
               {:hmsg, subject, sid, reply_to, header_length, total_length, new_chunks, new_have}
         }, []}

      {:complete, binary} ->
        payload_length = total_length - header_length

        case binary do
          <<headers_bin::binary-size(^header_length), payload::binary-size(^payload_length),
            "\r\n", rest::binary>> ->
            {status, description, headers} = parse_headers_or_empty(headers_bin, subject)
            {new_partial, new_pending, more} = parse_commands(rest, [])

            {%{state | partial: new_partial, pending: new_pending},
             [{:hmsg, subject, sid, reply_to, status, description, headers, payload} | more]}

          _other ->
            raise "malformed HMSG termination: expected \\r\\n after #{total_length} byte payload"
        end
    end
  end

  # Accumulate incoming TCP chunks into an iolist until enough bytes have arrived for the
  # full message body (plus the trailing \r\n). Returns {:accumulating, chunks, have} when
  # more data is still needed, or {:complete, binary} when ready to extract the body.
  @spec accumulate_body(iolist(), non_neg_integer(), binary(), non_neg_integer()) ::
          {:accumulating, iolist(), non_neg_integer()} | {:complete, binary()}
  defp accumulate_body(chunks, have, string, needed_length) do
    new_have = have + byte_size(string)
    new_chunks = [chunks, string]

    if new_have >= needed_length + 2 do
      {:complete, :erlang.iolist_to_binary(new_chunks)}
    else
      {:accumulating, new_chunks, new_have}
    end
  end

  def parse_commands("", list), do: {nil, nil, Enum.reverse(list)}

  def parse_commands(str, list) do
    case parse_command(str) do
      {:ok, command, rest} -> parse_commands(rest, [command | list])
      {:pending, pending_info} -> {nil, pending_info, Enum.reverse(list)}
      {:error, partial} -> {partial, nil, Enum.reverse(list)}
    end
  end

  @spec parse_command(binary()) ::
          {:ok, tuple(), binary()} | {:pending, tuple()} | {:error, binary()}
  def parse_command(string) do
    case command(string) do
      {:ok, [:msg, subject, sid, length], rest, _, _, _} ->
        finish_msg(subject, sid, nil, length, rest)

      {:ok, [:msg, subject, sid, reply_to, length], rest, _, _, _} ->
        finish_msg(subject, sid, reply_to, length, rest)

      {:ok, [:hmsg, subject, sid, header_length, total_length], rest, _, _, _} ->
        finish_hmsg(subject, sid, nil, header_length, total_length, rest)

      {:ok, [:hmsg, subject, sid, reply_to, header_length, total_length], rest, _, _, _} ->
        finish_hmsg(subject, sid, reply_to, header_length, total_length, rest)

      {:ok, [atom], rest, _, _, _} ->
        {:ok, atom, rest}

      {:ok, [:info, json], rest, _, _, _} ->
        info =
          Map.new(Jason.decode!(json), fn {key, value} ->
            {Map.get(@info_keys, key, key), value}
          end)

        {:ok, {:info, info}, rest}

      {:ok, [:err, msg], rest, _, _, _} ->
        {:ok, {:error, msg}, rest}

      {:error, _, _, _, _, _} ->
        {:error, string}
    end
  end

  # The server does not check header blocks, so any publisher can send one that is malformed.
  # Like the Go client, deliver the message without headers instead of failing the connection.
  defp parse_headers_or_empty(block, subject) do
    case parse_headers(block) do
      {:ok, status, description, headers} ->
        {status, description, headers}

      {:error, reason} ->
        Logger.warning(
          "Gnat received a message on #{inspect(subject)} with a malformed header block: #{reason}"
        )

        {nil, nil, []}
    end
  end

  def parse_headers("NATS/1.0" <> rest) do
    case String.split(rest, "\r\n", parts: 2) do
      [" " <> status, headers] ->
        case Gnat.Headers.decode(headers) do
          {parsed, ""} ->
            case String.split(status, " ", parts: 2) do
              [status, description] ->
                {:ok, status, description, parsed}

              [status] ->
                {:ok, status, nil, parsed}
            end

          _other ->
            {:error, "Could not parse headers"}
        end

      [_status_line, headers] ->
        case Gnat.Headers.decode(headers) do
          {parsed, ""} -> {:ok, nil, nil, parsed}
          _other -> {:error, "Could not parse headers"}
        end

      _other ->
        {:error, "Could not parse status line"}
    end
  end

  def parse_headers(_other) do
    {:error, "Could not parse status line prefix"}
  end

  def finish_msg(subject, sid, reply_to, length, rest) do
    case rest do
      <<body::size(^length)-binary, "\r\n", rest::binary>> ->
        {:ok, {:msg, subject, sid, reply_to, body}, rest}

      _other ->
        # Header parsed, but body bytes not all here yet.
        # Return the partial body bytes already received so the caller can accumulate
        # subsequent chunks in an iolist without re-copying the growing buffer.
        {:pending, {:msg, subject, sid, reply_to, length, rest, byte_size(rest)}}
    end
  end

  def finish_hmsg(subject, sid, reply_to, header_length, total_length, rest) do
    payload_length = total_length - header_length

    case rest do
      <<headers::size(^header_length)-binary, payload::size(^payload_length)-binary, "\r\n",
        rest::binary>> ->
        {status, description, headers} = parse_headers_or_empty(headers, subject)
        {:ok, {:hmsg, subject, sid, reply_to, status, description, headers, payload}, rest}

      _other ->
        {:pending,
         {:hmsg, subject, sid, reply_to, header_length, total_length, rest, byte_size(rest)}}
    end
  end
end
