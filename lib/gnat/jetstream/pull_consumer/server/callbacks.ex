defmodule Gnat.Jetstream.PullConsumer.Server.Callbacks do
  @moduledoc false

  @ack_actions ~w[ack nack term noreply]a
  @default_ack_action :nack

  require Logger

  def call_handle_connected(module, consumer_info, state) do
    if function_exported?(module, :handle_connected, 2) do
      case module.handle_connected(consumer_info, state) do
        {:ok, new_state} ->
          new_state

        {:error, reason} ->
          call_error(module, {:handle_connected, consumer_info}, reason, state)
          |> ignore_error_ack()

        {:error, reason, new_state} ->
          call_error(module, {:handle_connected, consumer_info}, reason, new_state)
          |> ignore_error_ack()

        other ->
          call_error(module, {:handle_connected, consumer_info}, other, state)
          |> ignore_error_ack()
      end
    else
      state
    end
  rescue
    e -> call_error(module, {:handle_connected, consumer_info}, e, state) |> ignore_error_ack()
  catch
    kind, error when kind in [:throw, :exit] ->
      call_error(module, {:handle_connected, consumer_info}, {kind, error}, state)
      |> ignore_error_ack()
  end

  def call_handle_status(module, message, state) do
    if function_exported?(module, :handle_status, 2) do
      case module.handle_status(message, state) do
        {:ok, new_state} ->
          new_state

        {:error, reason} ->
          call_error(module, {:handle_status, message}, reason, state) |> ignore_error_ack()

        {:error, reason, new_state} ->
          call_error(module, {:handle_status, message}, reason, new_state) |> ignore_error_ack()

        other ->
          call_error(module, {:handle_status, message}, other, state) |> ignore_error_ack()
      end
    else
      state
    end
  rescue
    e -> call_error(module, {:handle_status, message}, e, state) |> ignore_error_ack()
  catch
    kind, error when kind in [:throw, :exit] ->
      call_error(module, {:handle_status, message}, {kind, error}, state) |> ignore_error_ack()
  end

  def call_handle_message(module, message, state) do
    case module.handle_message(message, state) do
      {ack_action, new_state} when ack_action in @ack_actions ->
        {ack_action, new_state}

      {:error, reason} ->
        call_error(module, {:handle_message, message}, reason, state)

      {:error, reason, new_state} ->
        call_error(module, {:handle_message, message}, reason, new_state)

      other ->
        call_error(module, {:handle_message, message}, other, state)
    end
  rescue
    e -> call_error(module, {:handle_message, message}, e, state)
  catch
    kind, error when kind in [:throw, :exit] ->
      call_error(module, {:handle_message, message}, {kind, error}, state)
  end

  defp call_error(module, callback_call, error, state) do
    case module.error(callback_call, error, state) do
      {ack_action, new_state} when ack_action in @ack_actions ->
        {ack_action, new_state}

      {:ok, new_state} ->
        {@default_ack_action, new_state}

      other ->
        log_error(module, {:other, other})
        {@default_ack_action, state}
    end
  rescue
    e ->
      log_error(module, e)
      {@default_ack_action, state}
  catch
    kind, error when kind in [:throw, :exit] ->
      log_error(module, {kind, error})
      {@default_ack_action, state}
  end

  # when calling `error/3` callback for failure in `handle_connected/2`
  # or `handle_status/2` callbacks, we should ignore the ack reply even
  # if the `error/3` callback tried to return it
  defp ignore_error_ack({_ack_action, state}), do: state

  defp log_error(module, exception) when is_exception(exception) do
    Logger.error(
      "error handler for #{module} encountered an error: #{inspect(exception)}",
      type: :gnat_pull_server_error
    )
  end

  defp log_error(module, {kind, value}) when kind in [:throw, :exit] do
    Logger.error(
      "error handler for #{module} caught a #{kind}: #{inspect(value)}",
      type: :gnat_pull_server_error
    )
  end

  defp log_error(module, {:other, other}) do
    Logger.error(
      "error handler for #{module} returned something unexpected: #{inspect(other)}",
      type: :gnat_pull_server_error
    )
  end
end
