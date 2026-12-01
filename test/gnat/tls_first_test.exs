defmodule Gnat.TlsFirstTest do
  use ExUnit.Case, async: true

  @info ~s(INFO {"server_id":"tls_first_test","version":"2.12.8","proto":1,"headers":true,"max_payload":1048576,"tls_required":true}\r\n)

  # Behaves like a nats-server with `handshake_first: true`: it sends nothing until the client
  # has completed the TLS handshake, then runs `after_handshake` with the TLS socket.
  defp start_tls_first_server(after_handshake \\ &send_info_and_report_reply/2) do
    {:ok, listen} =
      :ssl.listen(0,
        certfile: ~c"test/fixtures/server-cert.pem",
        keyfile: ~c"test/fixtures/server-key.pem",
        mode: :binary,
        active: false,
        ip: {127, 0, 0, 1}
      )

    {:ok, {_address, port}} = :ssl.sockname(listen)
    test = self()

    peer =
      spawn_link(fn ->
        {:ok, transport} = :ssl.transport_accept(listen, 5_000)
        {:ok, socket} = :ssl.handshake(transport, 5_000)
        after_handshake.(socket, test)

        Process.sleep(:infinity)
      end)

    on_exit(fn -> Process.exit(peer, :kill) end)
    port
  end

  defp send_info_and_report_reply(socket, test) do
    :ok = :ssl.send(socket, @info)
    {:ok, data} = :ssl.recv(socket, 0, 5_000)
    send(test, {:server_received, data})
  end

  defp ssl_opts do
    [cacertfile: ~c"test/fixtures/ca.pem", server_name_indication: ~c"localhost"]
  end

  test "completes the TLS handshake before reading INFO" do
    port = start_tls_first_server()

    {:ok, gnat} = Gnat.start_link(%{port: port, tls_first: true, ssl_opts: ssl_opts()})

    assert_receive {:server_received, "CONNECT " <> _}
    assert Gnat.stop(gnat) == :ok
  end

  test "tls_first overrides an explicit tls: false" do
    port = start_tls_first_server()

    {:ok, gnat} =
      Gnat.start_link(%{port: port, tls: false, tls_first: true, ssl_opts: ssl_opts()})

    assert_receive {:server_received, "CONNECT " <> _}

    assert Gnat.stop(gnat) == :ok
  end
end
