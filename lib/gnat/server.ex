defmodule Gnat.Server do
  require Logger

  @moduledoc """
  A behavior for acting as a server for nats messages.

  You can use this behavior in your own module and then use the `Gnat.ConsumerSupervisor` to listen for and respond to nats messages.

  ## Example

      defmodule MyApp.RpcServer do
        use Gnat.Server

        def request(%{body: _body}) do
          {:reply, "hi"}
        end

        # defining an error handler is optional, the default one will just call Logger.error for you
        def error(%{gnat: gnat, reply_to: reply_to}, _error) do
          Gnat.pub(gnat, reply_to, "Something went wrong and I can't handle your request")
        end
      end
  """

  @doc """
  Called when a message is received from the broker
  """
  @callback request(message :: Gnat.message()) :: :ok | {:reply, iodata()} | {:error, term()}

  @doc """
  Called when an error occurred during the `request/1`

  If your `request/1` function returned `{:error, term}`, then the `term` you returned will be passed as the second argument.

  If an exception was raised during your `request/1` function, then the exception will be passed as the second argument.

  If a thrown value/an exit was caught during your `request/1` function, then the `{:throw | :exit, value}`
  will be passed as the second argument.

  If your `request/1` function returned something other than the supported return types, then its return value will be passed as the second argument.

  If publishing a reply returns `{:error, reason}`, then `reason` is passed to this callback.

  Failures publishing a reply from this callback are logged without invoking it again.
  """
  @callback error(message :: Gnat.message(), error :: term()) :: :ok | {:reply, iodata()}

  defmacro __using__(_opts) do
    quote do
      @behaviour Gnat.Server

      def error(_message, error) do
        require Logger

        Logger.error(
          "Gnat.Server encountered an error while handling a request: #{inspect(error)}",
          type: :gnat_server_error,
          error: error
        )
      end

      defoverridable error: 2
    end
  end

  # The functions below are not documented because they are used internally to run
  # the callback modules
  @doc false
  def execute(module, message) do
    case apply(module, :request, [message]) do
      :ok ->
        :done

      {:reply, data} ->
        case send_reply(message, data) do
          :ok -> :ok
          {:error, reason} -> execute_error(module, message, reason)
        end

      {:error, error} ->
        execute_error(module, message, error)

      other ->
        execute_error(module, message, other)
    end
  rescue
    e -> execute_error(module, message, e)
  catch
    kind, error when kind in [:throw, :exit] ->
      execute_error(module, message, {kind, error})
  end

  defp execute_error(module, message, error) do
    case apply(module, :error, [message, error]) do
      :ok ->
        :done

      {:reply, data} ->
        case send_reply(message, data) do
          :ok -> :ok
          {:error, reason} -> log_error(module, {:reply_error, reason})
        end

      other ->
        log_error(module, {:other, other})
    end
  rescue
    e -> log_error(module, e)
  catch
    kind, error when kind in [:throw, :exit] ->
      log_error(module, {kind, error})
  end

  defp log_error(module, {:reply_error, reason}) do
    Logger.error(
      "error handler for #{module} could not send reply: #{inspect(reason)}",
      type: :gnat_server_error
    )
  end

  defp log_error(module, exception) when is_exception(exception) do
    Logger.error(
      "error handler for #{module} encountered an error: #{inspect(exception)}",
      type: :gnat_server_error
    )
  end

  defp log_error(module, {kind, value}) when kind in [:throw, :exit] do
    Logger.error(
      "error handler for #{module} caught a #{kind}: #{inspect(value)}",
      type: :gnat_server_error
    )
  end

  defp log_error(module, {:other, other}) do
    Logger.error(
      "error handler for #{module} returned something unexpected: #{inspect(other)}",
      type: :gnat_server_error
    )
  end

  @doc false
  def send_reply(%{gnat: gnat, reply_to: return_address}, iodata)
      when is_binary(return_address) do
    Gnat.pub(gnat, return_address, iodata)
  end

  def send_reply(_other, _iodata) do
    Logger.error(
      "Could not send reply because no reply_to was provided with the original message",
      type: :gnat_server_error
    )
  end
end
