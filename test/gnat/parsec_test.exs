defmodule Gnat.ParsecTest do
  use ExUnit.Case, async: true
  import ExUnit.CaptureLog
  alias Gnat.Parsec

  test "parsing a complete message" do
    {parser_state, [parsed_message]} = Parsec.new() |> Parsec.parse("MSG topic 13 4\r\ntest\r\n")
    assert parser_state.partial == nil
    assert parsed_message == {:msg, "topic", 13, nil, "test"}
  end

  test "subjects and replies keep every byte that isn't a delimiter" do
    for byte <- 0..255, byte not in [?\s, ?\t, ?\r, ?\n] do
      subject = <<"a.", byte, "b">>
      reply = <<byte>>

      assert {%{partial: nil}, [{:msg, ^subject, 1, ^reply, "x"}, :ping]} =
               Parsec.parse(Parsec.new(), "MSG #{subject} 1 #{reply} 1\r\nx\r\nPING\r\n")
    end

    assert {%{partial: nil}, [{:hmsg, "orders.é", 1, nil, nil, nil, [{"a", "b"}], "x"}]} =
             Parsec.parse(
               Parsec.new(),
               "HMSG orders.é 1 17 18\r\nNATS/1.0\r\na:b\r\n\r\nx\r\n"
             )
  end

  test "errors that quote an unusual subject don't block later commands" do
    for subject <- ["it's", "é", <<255>>, "a'"] do
      message = "Permissions Violation for Publish to \"" <> subject <> "\""

      assert {%{partial: nil}, [{:error, ^message}, :ping]} =
               Parsec.parse(Parsec.new(), "-ERR '" <> message <> "'\r\nPING\r\n")
    end
  end

  test "header names can contain anything but a colon, as in the Go client" do
    block =
      "NATS/1.0\r\nX-Role: admin\r\ntrace/id:1\r\nuser id: a:b \r\né: ü\r\n: skipped\r\nempty:\r\ncr: a\rb\r\n\r\n"

    size = byte_size(block)

    assert {_, [{:hmsg, "t", 1, nil, nil, nil, headers, "x"}]} =
             Parsec.parse(Parsec.new(), "HMSG t 1 #{size} #{size + 1}\r\n#{block}x\r\n")

    assert headers == [
             {"x-role", "admin"},
             {"trace/id", "1"},
             {"user id", "a:b"},
             {"é", "ü"},
             {"empty", ""},
             {"cr", "a b"}
           ]

    # received headers can be forwarded
    assert headers |> Gnat.Headers.encode() |> IO.iodata_to_binary() |> is_binary()
  end

  test "a malformed header block is delivered as a message without headers" do
    for block <- [
          "NATS/1.0\r\nfoo\r\n\r\n",
          "NATS/1.0\r\nfoo: a\r\n folded\r\n\r\n",
          "NATS/1.0\r\nfoo: a\r\n\r\nrest\r\n\r\n",
          "NATS/1.0",
          "BOGUS\r\n\r\n"
        ] do
      size = byte_size(block)
      head = "HMSG t 1 #{size} #{size + 1}\r\n"

      log =
        capture_log(fn ->
          assert {%{partial: nil}, [{:hmsg, "t", 1, nil, nil, nil, [], "x"}, :ping]} =
                   Parsec.parse(Parsec.new(), head <> block <> "x\r\nPING\r\n")

          # the same frame split between the command line and the body
          {state, []} = Parsec.parse(Parsec.new(), head)

          assert {%{partial: nil}, [{:hmsg, "t", 1, nil, nil, nil, [], "x"}, :ping]} =
                   Parsec.parse(state, block <> "x\r\nPING\r\n")
        end)

      assert log =~ "malformed header block"
    end
  end

  test "parsing a complete message with newlines in it" do
    {parser_state, [parsed_message]} =
      Parsec.new() |> Parsec.parse("MSG topic 13 10\r\ntest\r\nline\r\n")

    assert parser_state.partial == nil
    assert parsed_message == {:msg, "topic", 13, nil, "test\r\nline"}
  end

  test "parsing multiple messages" do
    {parser_state, [msg1, msg2]} =
      Parsec.new() |> Parsec.parse("MSG t1 1 3\r\nwat\r\nMSG t2 2 4\r\ndawg\r\n")

    assert parser_state.partial == nil
    assert msg1 == {:msg, "t1", 1, nil, "wat"}
    assert msg2 == {:msg, "t2", 2, nil, "dawg"}
  end

  test "parsing a message with a reply to" do
    {parser_state, [parsed_message]} =
      Parsec.new() |> Parsec.parse("MSG topic 13 me 10\r\ntest\r\nline\r\n")

    assert parser_state.partial == nil
    assert parsed_message == {:msg, "topic", 13, "me", "test\r\nline"}
  end

  test "handling _INBOX subjects" do
    inbox = "_INBOX.Rf+MI+V1+9pUCgC+.BChhlI06WHyCTYor"

    {parser_state, [parsed_message]} =
      Parsec.new() |> Parsec.parse("MSG topic 13 #{inbox} 10\r\ntest\r\nline\r\n")

    assert parser_state.partial == nil
    assert parsed_message == {:msg, "topic", 13, inbox, "test\r\nline"}
  end

  test "parsing messages with headers - single header no reply" do
    binary = "HMSG SUBJECT 1 23 30\r\nNATS/1.0\r\nHeader: X\r\n\r\nPAYLOAD\r\n"

    {state, [parsed]} = Parsec.new() |> Parsec.parse(binary)
    assert state.partial == nil
    assert parsed == {:hmsg, "SUBJECT", 1, nil, nil, nil, [{"header", "X"}], "PAYLOAD"}
  end

  test "parsing messages with headers - single header" do
    binary = "HMSG SUBJECT 1 REPLY 23 30\r\nNATS/1.0\r\nHeader: X\r\n\r\nPAYLOAD\r\n"

    {state, [parsed]} = Parsec.new() |> Parsec.parse(binary)
    assert state.partial == nil
    assert parsed == {:hmsg, "SUBJECT", 1, "REPLY", nil, nil, [{"header", "X"}], "PAYLOAD"}
  end

  # This example comes from https://github.com/nats-io/nats-architecture-and-design/blob/cb8f68af6ba730c00a6aa174dedaa217edd9edc6/adr/ADR-9.md
  test "parsing idle heartbeat messages" do
    binary =
      "HMSG my.messages 2  75 75\r\nNATS/1.0 100 Idle Heartbeat\r\nNats-Last-Consumer: 0\r\nNats-Last-Stream: 0\r\n\r\n\r\n"

    {state, [parsed]} = Parsec.new() |> Parsec.parse(binary)
    assert state.partial == nil

    assert parsed ==
             {:hmsg, "my.messages", 2, nil, "100", "Idle Heartbeat",
              [{"nats-last-consumer", "0"}, {"nats-last-stream", "0"}], ""}
  end

  # This example comes from https://github.com/nats-io/nats-architecture-and-design/blob/682d5cd5f21d18502da70025727128a407655250/adr/ADR-13.md
  test "parsing no wait pull request responses" do
    binary =
      "HMSG _INBOX.x7tkDPDLCOEknrfB4RH1V7.OgY4M7 2  28 28\r\nNATS/1.0 404 No Messages\r\n\r\n\r\n"

    {state, [parsed]} = Parsec.new() |> Parsec.parse(binary)
    assert state.partial == nil

    assert parsed ==
             {:hmsg, "_INBOX.x7tkDPDLCOEknrfB4RH1V7.OgY4M7", 2, nil, "404", "No Messages", [], ""}
  end

  test "parsing no_responders messages" do
    binary = "HMSG _INBOX.10ahfXw89Nx5htVf.7Il73yuah/RHW6w8 0 16 16\r\nNATS/1.0 503\r\n\r\n\r\n"

    {state, [parsed]} = Parsec.new() |> Parsec.parse(binary)
    assert state.partial == nil

    assert parsed ==
             {:hmsg, "_INBOX.10ahfXw89Nx5htVf.7Il73yuah/RHW6w8", 0, nil, "503", nil, [], ""}
  end

  test "parsing PING message" do
    {parser_state, [parsed_message]} = Parsec.new() |> Parsec.parse("PING\r\n")
    assert parser_state.partial == nil
    assert parsed_message == :ping
  end

  test "parsing a complete message with case insensitive command" do
    {parser_state, [parsed_message]} = Parsec.new() |> Parsec.parse("msg topic 13 4\r\ntest\r\n")
    assert parser_state.partial == nil
    assert parsed_message == {:msg, "topic", 13, nil, "test"}
  end

  test "parsing case insensitive ping message" do
    {parser_state, [parsed_message]} = Parsec.new() |> Parsec.parse("ping\r\n")
    assert parser_state.partial == nil
    assert parsed_message == :ping
  end

  test "parsing partial messages" do
    {parser_state, [parsed_message]} =
      Parsec.new() |> Parsec.parse("PING\r\nMSG topic 11 4\r\nOH")

    assert parsed_message == :ping
    assert parser_state.partial == nil
    assert parser_state.pending == {:msg, "topic", 11, nil, 4, "OH", 2}

    {parser_state, [msg1, msg2]} =
      Parsec.parse(parser_state, "AI\r\nMSG topic 11 3\r\nWAT\r\nMSG topic")

    assert msg1 == {:msg, "topic", 11, nil, "OHAI"}
    assert msg2 == {:msg, "topic", 11, nil, "WAT"}
    assert parser_state.partial == "MSG topic"
    assert parser_state.pending == nil
  end

  test "parsing partial HMSG with body split across multiple TCP chunks" do
    # Chunk 1: full HMSG header arrives, but only part of the body ("PAY")
    # header_length=23 covers "NATS/1.0\r\nHeader: X\r\n\r\n", total_length=30 (23 + 7 "PAYLOAD")
    chunk1 = "HMSG SUBJECT 1 REPLY 23 30\r\nNATS/1.0\r\nHeader: X\r\n\r\nPAY"

    {state1, commands1} = Parsec.new() |> Parsec.parse(chunk1)

    assert commands1 == []
    assert state1.partial == nil
    assert {:hmsg, "SUBJECT", 1, "REPLY", 23, 30, _chunks, _have} = state1.pending

    # Chunk 2: remaining body bytes arrive, completing the message
    chunk2 = "LOAD\r\n"

    {state2, [parsed]} = Parsec.parse(state1, chunk2)

    assert state2.pending == nil
    assert state2.partial == nil
    assert parsed == {:hmsg, "SUBJECT", 1, "REPLY", nil, nil, [{"header", "X"}], "PAYLOAD"}
  end

  test "parsing partial HMSG with body split across three TCP chunks" do
    # Verifies that the iolist accumulation works across more than two chunks
    chunk1 = "HMSG SUBJECT 1 23 30\r\nNATS/1.0\r\nHeader: X\r\n\r\nPA"
    chunk2 = "YLO"
    chunk3 = "AD\r\n"

    {state1, []} = Parsec.new() |> Parsec.parse(chunk1)
    assert {:hmsg, "SUBJECT", 1, nil, 23, 30, _chunks, _have} = state1.pending

    {state2, []} = Parsec.parse(state1, chunk2)
    assert {:hmsg, "SUBJECT", 1, nil, 23, 30, _chunks, _have} = state2.pending

    {state3, [parsed]} = Parsec.parse(state2, chunk3)
    assert state3.pending == nil
    assert parsed == {:hmsg, "SUBJECT", 1, nil, nil, nil, [{"header", "X"}], "PAYLOAD"}
  end

  test "malformed MSG termination raises a descriptive error" do
    # Put parser into pending state: body is declared as 4 bytes but only 4 bytes
    # arrive in the first chunk, so 4 < 4 + 2 = 6 and we wait for more data.
    {state, []} = Parsec.new() |> Parsec.parse("MSG topic 1 4\r\ntest")
    assert {:msg, "topic", 1, nil, 4, _chunks, _have} = state.pending

    # Second chunk brings the byte count to >= 6 but uses "!!" instead of \r\n.
    assert_raise RuntimeError, ~r/malformed MSG termination/, fn ->
      Parsec.parse(state, "!!\r\n")
    end
  end

  test "malformed HMSG termination raises a descriptive error" do
    # header_length=23 ("NATS/1.0\r\nHeader: X\r\n\r\n"), total_length=30 (23 + 7 for "PAYLOAD")
    # Chunk 1: header line + 26 bytes of payload section not enough (26 < 32)
    chunk1 = "HMSG SUBJECT 1 23 30\r\nNATS/1.0\r\nHeader: X\r\n\r\nPAY"
    {state, []} = Parsec.new() |> Parsec.parse(chunk1)
    assert {:hmsg, "SUBJECT", 1, nil, 23, 30, _chunks, _have} = state.pending

    # Chunk 2: brings byte count to >= 32, but terminates with "!!" instead of \r\n.
    assert_raise RuntimeError, ~r/malformed HMSG termination/, fn ->
      Parsec.parse(state, "LOAD!!\r\n")
    end
  end

  test "parsing INFO message" do
    {parser_state, [parsed_message]} =
      Parsec.new()
      |> Parsec.parse(
        "INFO {\"server_id\":\"1ec445b504f4edfb4cf7927c707dd717\",\"version\":\"0.6.6\",\"go\":\"go1.4.2\",\"host\":\"0.0.0.0\",\"port\":4222,\"auth_required\":false,\"ssl_required\":false,\"max_payload\":1048576}\r\n"
      )

    assert parser_state.partial == nil

    assert parsed_message ==
             {:info,
              %{
                server_id: "1ec445b504f4edfb4cf7927c707dd717",
                version: "0.6.6",
                go: "go1.4.2",
                host: "0.0.0.0",
                port: 4222,
                auth_required: false,
                ssl_required: false,
                max_payload: 1_048_576
              }}
  end

  test "parsing PONG message" do
    {parser_state, [parsed_message]} = Parsec.new() |> Parsec.parse("PONG\r\n")
    assert parser_state.partial == nil
    assert parsed_message == :pong
  end

  test "parsing -ERR message" do
    {parser_state, [parsed_message]} =
      Parsec.new() |> Parsec.parse("-ERR 'Unknown Protocol Operation'\r\n")

    assert parser_state.partial == nil
    assert parsed_message == {:error, "Unknown Protocol Operation"}
  end

  test "parsing -ERR messages in the middle of other traffic" do
    assert {parser, [:ping]} = Parsec.new() |> Parsec.parse("PING\r\n-ERR 'Unknown Pro")

    assert {_, [{:error, "Unknown Protocol Operation"}]} =
             parser |> Parsec.parse("tocol Operation'\r\nMSG")
  end
end
