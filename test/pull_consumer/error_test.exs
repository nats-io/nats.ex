defmodule Gnat.Jetstream.PullConsumer.ErrorTest do
  use Gnat.Jetstream.ConnCase

  alias Gnat.Jetstream.API.{Consumer, Stream}
  import ExUnit.CaptureLog

  @moduletag with_gnat: :gnat

  defmodule ControlledConsumer do
    use Gnat.Jetstream.PullConsumer

    def start_link(opts), do: Gnat.Jetstream.PullConsumer.start_link(__MODULE__, opts)

    @impl true
    def init(opts) do
      {test_pid, opts} = Keyword.pop!(opts, :test_pid)
      {controlled_callbacks, opts} = Keyword.pop!(opts, :controlled_callbacks)

      state = %{
        counters: %{connected: 0, status: 0, message: 0, error: 0},
        controlled_callbacks: controlled_callbacks,
        test_pid: test_pid
      }

      {:ok, state, Keyword.put_new(opts, :connection_name, :gnat)}
    end

    @impl true
    def handle_connected(info, state) do
      if :handle_connected in state.controlled_callbacks do
        report_and_await_reply(:connected, info, state)
      else
        send(state.test_pid, :connected)
        {:ok, state}
      end
    end

    @impl true
    def handle_status(message, state) do
      if :handle_status in state.controlled_callbacks do
        report_and_await_reply(:status, message, state)
      else
        {:ok, state}
      end
    end

    @impl true
    def handle_message(message, state) do
      if :handle_message in state.controlled_callbacks do
        report_and_await_reply(:message, message, state)
      else
        {:ack, state}
      end
    end

    @impl true
    def error(callback_call, error, state) do
      if :error in state.controlled_callbacks do
        report_and_await_reply(:error, {callback_call, error}, state)
      else
        {:ok, state}
      end
    end

    defp report_and_await_reply(type, arg, state) do
      state = update_in(state[:counters][type], &(&1 + 1))
      send(state.test_pid, {type, state[:counters][type], arg})

      receive do
        :raise ->
          raise "handler failed"

        :exit ->
          exit(:handler_exit)

        :throw ->
          throw(:handler_throw)

        {:error_without_state, reason} ->
          {:error, reason}

        {:error_with_state, {reason, state_modifier}} ->
          {:error, reason, Map.merge(state, state_modifier || %{})}

        :ok ->
          {:ok, state}

        ack_action when ack_action in [:ack, :nack, :term, :noreply, :invalid_action] ->
          {ack_action, state}

        {:other, other} ->
          other
      end
    end
  end

  defmodule DefaultErrorConsumer do
    use Gnat.Jetstream.PullConsumer

    def start_link(opts), do: Gnat.Jetstream.PullConsumer.start_link(__MODULE__, opts)

    @impl true
    def init(opts) do
      {test_pid, opts} = Keyword.pop!(opts, :test_pid)
      {exit_on, opts} = Keyword.pop!(opts, :exit_on)
      {:ok, {test_pid, exit_on}, Keyword.put_new(opts, :connection_name, :gnat)}
    end

    @impl true
    def handle_connected(_info, {test_pid, exit_on}) do
      send(test_pid, :connected)

      if :handle_connected in exit_on do
        exit(:handler_exit)
      else
        {:ok, {test_pid, exit_on}}
      end
    end

    @impl true
    def handle_status(_message, {test_pid, exit_on}) do
      if :handle_status in exit_on do
        exit(:handler_exit)
      else
        {:ok, {test_pid, exit_on}}
      end
    end

    @impl true
    def handle_message(_message, {test_pid, exit_on}) do
      send(test_pid, :message_received)

      if :handle_message in exit_on do
        exit(:handler_exit)
      else
        {:ack, {test_pid, exit_on}}
      end
    end
  end

  defp create_durable(stream_name, name, opts \\ []) do
    {:ok, _} =
      Consumer.create(
        :gnat,
        struct!(
          %Consumer{
            stream_name: stream_name,
            durable_name: name,
            ack_policy: :explicit
          },
          opts
        )
      )
  end

  defp start_pullserver(testmodule, opts) do
    start_supervised!(
      {testmodule, Keyword.put_new(opts, :test_pid, self())},
      restart: :temporary
    )
  end

  defp send_status(pid, status, description) do
    {_, state} = :sys.get_state(pid)

    send(pid, {
      :msg,
      %{
        status: status,
        description: description,
        body: "",
        gnat: state.connection_pid,
        sid: state.subscription_id
      }
    })
  end

  setup do
    id = System.unique_integer([:positive])
    stream_name = "ERROR_TEST_STREAM_#{id}"
    consumer_name = "ERROR_TEST_STREAM_#{id}_consumer"
    subject = "ERROR_TEST_STREAM_#{id}"
    {:ok, _} = Stream.create(:gnat, %Stream{name: stream_name, subjects: [subject]})
    create_durable(stream_name, consumer_name)

    on_exit(fn ->
      {:ok, pid} = Gnat.start_link()
      :ok = Stream.delete(pid, stream_name)
      Gnat.stop(pid)
    end)

    %{stream_name: stream_name, consumer_name: consumer_name, subject: subject}
  end

  describe "handles user's defined `handle_connected/2` callback errors" do
    for {controlled_response, expected_error_arg_template} <- [
          {:raise, quote(do: {{:handle_connected, _}, %RuntimeError{message: "handler failed"}})},
          {:exit, quote(do: {{:handle_connected, _}, {:exit, :handler_exit}})},
          {:throw, quote(do: {{:handle_connected, _}, {:throw, :handler_throw}})},
          {{:error_without_state, :some_error}, quote(do: {{:handle_connected, _}, :some_error})},
          {{:error_with_state, {:some_other_error, nil}},
           quote(do: {{:handle_connected, _}, :some_other_error})},
          {{:other, :invalid_response}, quote(do: {{:handle_connected, _}, :invalid_response})}
        ] do
      test "calls the error callback when `handle_connected/2` errors by #{inspect(controlled_response)}",
           context do
        consumer_pid =
          start_pullserver(ControlledConsumer,
            controlled_callbacks: [:handle_connected, :handle_message, :error],
            stream_name: context.stream_name,
            consumer_name: context.consumer_name
          )

        assert_receive {:connected, 1, _info}
        send(consumer_pid, unquote(controlled_response))
        assert_receive {:error, 1, callback_call_error}
        assert unquote(expected_error_arg_template) = callback_call_error
        send(consumer_pid, :ok)
        assert_handle_messages(consumer_pid, context)
      end
    end

    test "calls the default error callback (that logs) when `handle_connected/2` errors",
         context do
      log =
        capture_log(fn ->
          start_pullserver(DefaultErrorConsumer,
            exit_on: [:handle_connected],
            stream_name: context.stream_name,
            consumer_name: context.consumer_name
          )

          {:ok, _} = Gnat.request(:gnat, context.subject, "A")
          assert_receive :message_received
        end)

      assert log =~
               "Gnat.Jetstream.PullServer encountered an error while calling a handle_connected"
    end

    test "retains the new state when callback returns an error with a state",
         context do
      consumer_pid =
        start_pullserver(ControlledConsumer,
          controlled_callbacks: [:handle_connected, :handle_message, :error],
          stream_name: context.stream_name,
          consumer_name: context.consumer_name
        )

      assert_receive {:connected, 1, _info}
      send(consumer_pid, {:error_with_state, {:reason, %{new_key: :new_value}}})
      assert_receive {:error, 1, _callback_call_error}
      send(consumer_pid, :ok)
      assert {_status, %{state: %{new_key: :new_value}}} = :sys.get_state(consumer_pid)
    end

    for {controlled_response, expected_log_regex} <- [
          {:raise, "error handler for #{__MODULE__.ControlledConsumer} encountered an error"},
          {:exit, "error handler for #{__MODULE__.ControlledConsumer} caught a exit"},
          {:throw, "error handler for #{__MODULE__.ControlledConsumer} caught a throw"},
          {{:error_without_state, :some_error},
           "error handler for #{__MODULE__.ControlledConsumer} returned something unexpected"},
          {{:error_with_state, {:some_other_error, nil}},
           "error handler for #{__MODULE__.ControlledConsumer} returned something unexpected"},
          {{:other, :invalid_response},
           "error handler for #{__MODULE__.ControlledConsumer} returned something unexpected"}
        ] do
      test "survives and logs an error when error callback errors itself by #{inspect(controlled_response)}",
           context do
        consumer_pid =
          start_pullserver(ControlledConsumer,
            controlled_callbacks: [:handle_connected, :handle_message, :error],
            stream_name: context.stream_name,
            consumer_name: context.consumer_name
          )

        assert_receive {:connected, 1, _info}
        send(consumer_pid, :raise)
        assert_receive {:error, 1, _callback_call_error}

        log =
          capture_log(fn ->
            send(consumer_pid, unquote(controlled_response))
            assert_handle_messages(consumer_pid, context)
          end)

        assert log =~ unquote(expected_log_regex)
      end
    end

    for controlled_response <- [
          :ack,
          :nack,
          :term,
          :noreply,
          :invalid_action
        ] do
      test "survives when error callback tries to return ack action #{inspect(controlled_response)}",
           context do
        consumer_pid =
          start_pullserver(ControlledConsumer,
            controlled_callbacks: [:handle_connected, :handle_message, :error],
            stream_name: context.stream_name,
            consumer_name: context.consumer_name
          )

        assert_receive {:connected, 1, _info}
        send(consumer_pid, :raise)
        assert_receive {:error, 1, _callback_call_error}
        send(consumer_pid, unquote(controlled_response))
        assert_handle_messages(consumer_pid, context)
      end
    end
  end

  describe "handles user's defined `handle_status/2` callback errors" do
    for {controlled_response, expected_error_arg_template} <- [
          {:raise,
           quote(
             do: {{:handle_status, %{status: "100"}}, %RuntimeError{message: "handler failed"}}
           )},
          {:exit, quote(do: {{:handle_status, %{status: "100"}}, {:exit, :handler_exit}})},
          {:throw, quote(do: {{:handle_status, %{status: "100"}}, {:throw, :handler_throw}})},
          {{:error_without_state, :some_error},
           quote(do: {{:handle_status, %{status: "100"}}, :some_error})},
          {{:error_with_state, {:some_other_error, nil}},
           quote(do: {{:handle_status, %{status: "100"}}, :some_other_error})},
          {{:other, :invalid_response},
           quote(do: {{:handle_status, %{status: "100"}}, :invalid_response})}
        ] do
      test "calls the error callback when `handle_status/2` errors by #{inspect(controlled_response)}",
           context do
        consumer_pid =
          start_pullserver(ControlledConsumer,
            controlled_callbacks: [:handle_status, :handle_message, :error],
            stream_name: context.stream_name,
            consumer_name: context.consumer_name
          )

        assert_receive :connected
        send_status(consumer_pid, "100", "Idle Heartbeat")
        assert_receive {:status, 1, %{status: "100"}}
        send(consumer_pid, unquote(controlled_response))
        assert_receive {:error, 1, callback_call_error}
        assert unquote(expected_error_arg_template) = callback_call_error
        send(consumer_pid, :ok)
        assert_handle_messages(consumer_pid, context)
      end
    end

    test "calls the default error callback (that logs) when `handle_status/2` errors",
         context do
      consumer_pid =
        start_pullserver(DefaultErrorConsumer,
          exit_on: [:handle_status],
          stream_name: context.stream_name,
          consumer_name: context.consumer_name
        )

      assert_receive :connected

      log =
        capture_log(fn ->
          send_status(consumer_pid, "101", "Idle Heartbeat")
          {:ok, _} = Gnat.request(:gnat, context.subject, "A")
          assert_receive :message_received
        end)

      assert log =~
               "Gnat.Jetstream.PullServer encountered an error while calling a handle_status"
    end

    test "retains the new state when callback returns an error with a state",
         context do
      consumer_pid =
        start_pullserver(ControlledConsumer,
          controlled_callbacks: [:handle_status, :handle_message, :error],
          stream_name: context.stream_name,
          consumer_name: context.consumer_name
        )

      assert_receive :connected
      send_status(consumer_pid, "100", "Idle Heartbeat")
      assert_receive {:status, 1, %{status: "100"}}
      send(consumer_pid, {:error_with_state, {:reason, %{new_key: :new_value}}})
      assert_receive {:error, 1, _callback_call_error}
      send(consumer_pid, :ok)
      assert {_status, %{state: %{new_key: :new_value}}} = :sys.get_state(consumer_pid)
    end

    for {controlled_response, expected_log_regex} <- [
          {:raise, "error handler for #{__MODULE__.ControlledConsumer} encountered an error"},
          {:exit, "error handler for #{__MODULE__.ControlledConsumer} caught a exit"},
          {:throw, "error handler for #{__MODULE__.ControlledConsumer} caught a throw"},
          {{:error_without_state, :some_error},
           "error handler for #{__MODULE__.ControlledConsumer} returned something unexpected"},
          {{:error_with_state, {:some_other_error, nil}},
           "error handler for #{__MODULE__.ControlledConsumer} returned something unexpected"},
          {{:other, :invalid_response},
           "error handler for #{__MODULE__.ControlledConsumer} returned something unexpected"}
        ] do
      test "survives and logs an error when error callback errors itself by #{inspect(controlled_response)}",
           context do
        consumer_pid =
          start_pullserver(ControlledConsumer,
            controlled_callbacks: [:handle_status, :handle_message, :error],
            stream_name: context.stream_name,
            consumer_name: context.consumer_name
          )

        assert_receive :connected
        send_status(consumer_pid, "100", "Idle Heartbeat")
        assert_receive {:status, 1, %{status: "100"}}
        send(consumer_pid, :raise)
        assert_receive {:error, 1, _callback_call_error}

        log =
          capture_log(fn ->
            send(consumer_pid, unquote(controlled_response))
            assert_handle_messages(consumer_pid, context)
          end)

        assert log =~ unquote(expected_log_regex)
      end
    end

    for controlled_response <- [
          :ack,
          :nack,
          :term,
          :noreply,
          :invalid_action
        ] do
      test "survives when error callback tries to return ack action #{inspect(controlled_response)}",
           context do
        consumer_pid =
          start_pullserver(ControlledConsumer,
            controlled_callbacks: [:handle_status, :handle_message, :error],
            stream_name: context.stream_name,
            consumer_name: context.consumer_name
          )

        assert_receive :connected
        send_status(consumer_pid, "100", "Idle Heartbeat")
        assert_receive {:status, 1, %{status: "100"}}
        send(consumer_pid, :raise)
        assert_receive {:error, 1, _callback_call_error}
        send(consumer_pid, unquote(controlled_response))
        assert_handle_messages(consumer_pid, context)
      end
    end
  end

  describe "handles user's defined `handle_message/2` callback errors" do
    for {controlled_response, expected_error_arg_template} <- [
          {:raise, quote(do: {{:handle_message, _}, %RuntimeError{message: "handler failed"}})},
          {:exit, quote(do: {{:handle_message, _}, {:exit, :handler_exit}})},
          {:throw, quote(do: {{:handle_message, _}, {:throw, :handler_throw}})},
          {{:error_without_state, :some_error}, quote(do: {{:handle_message, _}, :some_error})},
          {{:other, :invalid_response}, quote(do: {{:handle_message, _}, :invalid_response})}
        ] do
      test "calls the error callback when `handle_message/2` errors by #{inspect(controlled_response)}",
           context do
        consumer_pid =
          start_pullserver(ControlledConsumer,
            controlled_callbacks: [:handle_message, :error],
            stream_name: context.stream_name,
            consumer_name: context.consumer_name
          )

        assert_receive :connected

        {:ok, _} = Gnat.request(:gnat, context.subject, "A")
        assert_receive {:message, 1, %{body: "A"}}
        send(consumer_pid, unquote(controlled_response))
        assert_receive {:error, 1, callback_call_error}
        assert unquote(expected_error_arg_template) = callback_call_error
        send(consumer_pid, :ack)
        # state was not preserved because ControlledConsumer wasn't able to return it,
        # thus the next message will again have a counter = 1
        assert_handle_messages(consumer_pid, context, 1)
      end
    end

    test "calls the error callback when `handle_message/2` errors with state preserving",
         context do
      consumer_pid =
        start_pullserver(ControlledConsumer,
          controlled_callbacks: [:handle_message, :error],
          stream_name: context.stream_name,
          consumer_name: context.consumer_name
        )

      assert_receive :connected

      {:ok, _} = Gnat.request(:gnat, context.subject, "A")
      assert_receive {:message, 1, %{body: "A"}}
      send(consumer_pid, {:error_with_state, {:some_other_error, nil}})
      assert_receive {:error, 1, callback_call_error}
      assert {{:handle_message, _}, :some_other_error} = callback_call_error
      send(consumer_pid, :ack)
      # state was preserved because ControlledConsumer returned {:error, reason, state},
      # and next message will have counter = 2
      assert_handle_messages(consumer_pid, context, 2)
    end

    test "calls the default error callback (that logs) when `handle_message/2` errors",
         context do
      start_pullserver(DefaultErrorConsumer,
        exit_on: [:handle_message],
        stream_name: context.stream_name,
        consumer_name: context.consumer_name
      )

      assert_receive :connected

      log =
        capture_log(fn ->
          {:ok, _} = Gnat.request(:gnat, context.subject, "A")
          assert_receive :message_received
          {:ok, _} = Gnat.request(:gnat, context.subject, "B")
          assert_receive :message_received
        end)

      assert log =~
               "Gnat.Jetstream.PullServer encountered an error while calling a handle_message"
    end

    test "retains the new state when callback returns an error with a state",
         context do
      consumer_pid =
        start_pullserver(ControlledConsumer,
          controlled_callbacks: [:handle_message, :error],
          stream_name: context.stream_name,
          consumer_name: context.consumer_name
        )

      assert_receive :connected
      {:ok, _} = Gnat.request(:gnat, context.subject, "A")
      assert_receive {:message, 1, %{body: "A"}}
      send(consumer_pid, {:error_with_state, {:reason, %{new_key: :new_value}}})
      assert_receive {:error, 1, _callback_call_error}
      send(consumer_pid, :ack)
      assert {_status, %{state: %{new_key: :new_value}}} = :sys.get_state(consumer_pid)
    end

    for {controlled_response, expected_log_regex} <- [
          {:raise, "error handler for #{__MODULE__.ControlledConsumer} encountered an error"},
          {:exit, "error handler for #{__MODULE__.ControlledConsumer} caught a exit"},
          {:throw, "error handler for #{__MODULE__.ControlledConsumer} caught a throw"},
          {{:error_without_state, :some_error},
           "error handler for #{__MODULE__.ControlledConsumer} returned something unexpected"},
          {{:error_with_state, {:some_other_error, nil}},
           "error handler for #{__MODULE__.ControlledConsumer} returned something unexpected"},
          {{:other, :invalid_response},
           "error handler for #{__MODULE__.ControlledConsumer} returned something unexpected"}
        ] do
      test "survives and logs an error when error callback errors itself by #{inspect(controlled_response)}",
           context do
        consumer_pid =
          start_pullserver(ControlledConsumer,
            controlled_callbacks: [:handle_message, :error],
            stream_name: context.stream_name,
            consumer_name: context.consumer_name
          )

        assert_receive :connected
        {:ok, _} = Gnat.request(:gnat, context.subject, "A")
        assert_receive {:message, 1, %{body: "A"}}
        send(consumer_pid, :raise)
        assert_receive {:error, 1, _callback_call_error}

        log =
          capture_log(fn ->
            send(consumer_pid, unquote(controlled_response))
            # failing error callback effectively means PullConsumer will send nack,
            # and message should be redelivered immediately with the same counter = 1
            # because state was not preserved
            assert_receive {:message, 1, %{body: "A"}}
            send(consumer_pid, :ack)
            assert_handle_messages(consumer_pid, context, 2)
          end)

        assert log =~ unquote(expected_log_regex)
      end
    end

    test "survives and logs an error when error callback errors itself with state preserving",
         context do
      consumer_pid =
        start_pullserver(ControlledConsumer,
          controlled_callbacks: [:handle_message, :error],
          stream_name: context.stream_name,
          consumer_name: context.consumer_name
        )

      assert_receive :connected
      {:ok, _} = Gnat.request(:gnat, context.subject, "A")
      assert_receive {:message, 1, %{body: "A"}}
      send(consumer_pid, {:error_with_state, {:some_other_error, nil}})
      assert_receive {:error, 1, _callback_call_error}

      log =
        capture_log(fn ->
          send(consumer_pid, {:error_with_state, {:some_other_error, nil}})
          # failing error callback effectively means PullConsumer will send nack,
          # and message should be redelivered immediately with the counter = 2
          # because state was preserved
          assert_receive {:message, 2, %{body: "A"}}
          send(consumer_pid, :ack)
          assert_handle_messages(consumer_pid, context, 3)
        end)

      assert log =~
               "error handler for #{__MODULE__.ControlledConsumer} returned something unexpected"
    end

    for controlled_response <- [:noreply, :invalid_action] do
      test "gets stuck on a message when error callback tries to return ack action #{controlled_response} that does nothing",
           context do
        consumer_pid =
          start_pullserver(ControlledConsumer,
            controlled_callbacks: [:handle_message, :error],
            stream_name: context.stream_name,
            consumer_name: context.consumer_name
          )

        assert_receive :connected
        {:ok, _} = Gnat.request(:gnat, context.subject, "A")
        assert_receive {:message, 1, %{body: "A"}}
        send(consumer_pid, :raise)
        assert_receive {:error, 1, _callback_call_error}
        send(consumer_pid, unquote(controlled_response))
        :timer.sleep(500)

        assert {:ok, %{num_ack_pending: 1}} =
                 Gnat.Jetstream.API.Consumer.info(
                   :gnat,
                   context.stream_name,
                   context.consumer_name
                 )
      end
    end

    for {action, expected_reply_body_start} <- [
          ack: "+NXT",
          nack: "-NAK",
          term: "+TERM"
        ] do
      test "performs #{action} when error callback tries to return #{action}", context do
        consumer_pid =
          start_pullserver(ControlledConsumer,
            controlled_callbacks: [:handle_message, :error],
            stream_name: context.stream_name,
            consumer_name: context.consumer_name
          )

        assert_receive :connected

        {:ok, _} =
          Gnat.sub(:gnat, self(), "$JS.ACK.#{context.stream_name}.#{context.consumer_name}.>")

        {:ok, _} = Gnat.request(:gnat, context.subject, "A")
        assert_receive {:message, 1, %{body: "A", reply_to: reply_topic}}
        send(consumer_pid, :raise)
        assert_receive {:error, 1, _callback_call_error}
        send(consumer_pid, unquote(action))

        assert_receive {:msg, %{topic: ^reply_topic, body: reply_body}}, 5_000
        assert String.starts_with?(reply_body, unquote(expected_reply_body_start))
      end
    end
  end

  defp assert_handle_messages(consumer_pid, context, start_counter \\ 1) do
    publishes = [{start_counter, "A"}, {start_counter + 1, "B"}]

    for {counter, body} <- publishes do
      {:ok, _} = Gnat.request(:gnat, context.subject, body)
      assert_receive {:message, ^counter, %{body: ^body}}
      send(consumer_pid, :ack)
    end
  end
end
