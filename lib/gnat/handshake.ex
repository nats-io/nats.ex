defmodule Gnat.Handshake do
  @moduledoc false
  alias Gnat.Parsec

  @doc """
  This function handles all of the variations of establishing a connection to
  a nats server and returns the socket, server INFO and effective connection settings on success
  """
  def connect(settings) do
    settings = if settings[:tls_first] == true, do: Map.put(settings, :tls, true), else: settings
    host = settings.host |> to_charlist

    with {:ok, tcp} <-
           :gen_tcp.connect(host, settings.port, settings.tcp_opts, settings.connection_timeout),
         {:ok, socket, info} <- perform_handshake(tcp, settings) do
      {:ok, socket, info, settings}
    end
  end

  def negotiate_settings(server_settings, user_settings) do
    auth_required = server_settings[:auth_required] || user_settings[:auth_required] || false

    %{verbose: false}
    |> negotiate_auth(server_settings, user_settings, auth_required)
    |> negotiate_headers(server_settings, user_settings)
    |> negotiate_no_responders(server_settings, user_settings)
    |> negotiate_name(user_settings)
  end

  # Expected failures are returned rather than raised, because exceptions raised during
  # initialization are redacted and would hide the reason from operators.
  #
  # A server with `handshake_first` enabled sends nothing until the TLS handshake is done, so
  # with tls_first the connection is upgraded before INFO is read.
  defp perform_handshake(tcp, %{tls_first: true} = user_settings) do
    with {:ok, socket} <- upgrade_connection(tcp, user_settings),
         {:ok, server_settings} <- receive_info(socket),
         :ok <- check_headers(server_settings, user_settings),
         settings = negotiate_settings(server_settings, user_settings),
         :ok <- send_connect(user_settings, settings, socket) do
      {:ok, socket, server_settings}
    end
  end

  defp perform_handshake(tcp, user_settings) do
    with {:ok, server_settings} <- receive_info(tcp),
         :ok <- check_headers(server_settings, user_settings),
         {:ok, socket} <- upgrade_connection(tcp, user_settings),
         settings = negotiate_settings(server_settings, user_settings),
         :ok <- send_connect(user_settings, settings, socket) do
      {:ok, socket, server_settings}
    end
  end

  defp receive_info(socket) do
    receive do
      {transport, ^socket, operation} when transport in [:tcp, :ssl] ->
        {_, [{:info, server_settings}]} = Parsec.parse(Parsec.new(), operation)
        {:ok, server_settings}
    after
      1000 ->
        {:error, "timed out waiting for info"}
    end
  end

  defp send_connect(%{tls: true}, settings, socket) do
    :ssl.send(socket, "CONNECT " <> Jason.encode!(settings, maps: :strict) <> "\r\n")
  end

  defp send_connect(_, settings, socket) do
    :gen_tcp.send(socket, "CONNECT " <> Jason.encode!(settings, maps: :strict) <> "\r\n")
  end

  defp negotiate_auth(
         settings,
         _server,
         %{username: username, password: password} = _user,
         true = _auth_required
       ) do
    Map.merge(settings, %{user: username, pass: resolve_secret(password)})
  end

  defp negotiate_auth(settings, _server, %{token: token} = _user, true = _auth_required) do
    Map.merge(settings, %{auth_token: resolve_secret(token)})
  end

  defp negotiate_auth(
         settings,
         %{nonce: nonce} = _server,
         %{nkey_seed: seed, jwt: jwt} = _user,
         true = _auth_required
       ) do
    {:ok, nkey} = seed |> resolve_secret() |> NKEYS.from_seed()
    signature = NKEYS.sign(nkey, nonce) |> Base.url_encode64() |> String.replace("=", "")

    Map.merge(settings, %{sig: signature, protocol: 1, jwt: jwt})
  end

  defp negotiate_auth(
         settings,
         %{nonce: nonce} = _server,
         %{nkey_seed: seed} = _user,
         true = _auth_required
       ) do
    {:ok, nkey} = seed |> resolve_secret() |> NKEYS.from_seed()
    signature = NKEYS.sign(nkey, nonce) |> Base.url_encode64() |> String.replace("=", "")
    public = NKEYS.public_nkey(nkey)

    Map.merge(settings, %{sig: signature, protocol: 1, nkey: public})
  end

  defp negotiate_auth(settings, _server, _user, _auth_required) do
    settings
  end

  defp resolve_secret(secret) when is_function(secret, 0), do: secret.()
  defp resolve_secret(secret), do: secret

  defp negotiate_headers(settings, %{headers: true} = _server, user_settings) do
    if Map.get(user_settings, :headers, true) do
      Map.put(settings, :headers, true)
    else
      Map.put(settings, :headers, false)
    end
  end

  defp negotiate_headers(settings, _server, _user) do
    settings
  end

  defp negotiate_no_responders(%{headers: true} = settings, _server_settings, %{
         no_responders: true
       }) do
    Map.put(settings, :no_responders, true)
  end

  defp negotiate_no_responders(settings, _server_settings, _user_settings) do
    settings
  end

  defp negotiate_name(settings, %{name: name}) when is_binary(name) do
    Map.put(settings, :name, name)
  end

  defp negotiate_name(settings, _user_settings) do
    settings
  end

  defp check_headers(%{headers: true} = _server, _user), do: :ok

  defp check_headers(_server, %{headers: true} = _user) do
    {:error,
     "NATS Server does not support headers, but your connection settings specify header support"}
  end

  defp check_headers(_server, _user), do: :ok

  defp upgrade_connection(tcp, %{tls: true, ssl_opts: opts}) do
    :ok = :inet.setopts(tcp, active: true)

    case :ssl.connect(tcp, opts, 1_000) do
      {:ok, socket} -> {:ok, socket}
      {:error, reason} -> {:error, tls_error(reason)}
    end
  end

  defp upgrade_connection(tcp, _settings), do: {:ok, tcp}

  # :ssl echoes the offending value in option errors, which can be a private key, password
  # or callback state, so only the option name is kept. Alerts such as an expired or untrusted
  # certificate are returned as-is.
  defp tls_error({:options, detail}) when is_tuple(detail) and is_atom(elem(detail, 0)) do
    {:options, {elem(detail, 0), :redacted}}
  end

  defp tls_error({:options, _detail}), do: {:options, :redacted}
  defp tls_error(reason), do: reason
end
