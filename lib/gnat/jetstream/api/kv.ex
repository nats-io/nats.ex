defmodule Gnat.Jetstream.API.KV do
  @moduledoc """
  API for interacting with the Key/Value store functionality in Nats Jetstream.

  Learn about the Key/Value store: https://docs.nats.io/nats-concepts/jetstream/key-value-store

  ## Bucket names and keys

  Bucket names can contain letters, digits, `_` and `-`. Keys can also contain `/`, `=` and
  `.`, but can't start or end with a `.` or contain `..`. These are the rules of the official
  NATS clients. The functions in this module raise `ArgumentError` for any other name.

  The server doesn't check keys, so `keys/2` and `contents/3` can still return a key that was
  stored under other rules, such as `"user:1"`. To read it, use
  `Gnat.Jetstream.API.Stream.get_message/3`. To remove it, or to remove many keys at once, purge
  the bucket's stream with a filter:

      Gnat.Jetstream.API.Stream.get_message(conn, "KV_my_bucket", %{last_by_subj: "$KV.my_bucket.user:1"})
      Gnat.Jetstream.API.Stream.purge(conn, "KV_my_bucket", nil, %{filter: "$KV.my_bucket.user:1"})

  ## Consuming KV changes from a custom PullConsumer

  `watch/3` covers the common "push consumer" use case for reacting to bucket
  changes. If you need a pull-based consumer instead (e.g. to hydrate a local
  cache and detect when it is caught up with the stream), see
  `Gnat.Jetstream.API.KV.Entry` for a shared helper that parses a raw NATS
  message into a KV operation/key/value triple with optional revision
  metadata.
  """
  alias Gnat.Jetstream.API.{Stream}
  alias Gnat.Jetstream.API.KV.Entry

  @stream_prefix "KV_"
  @subject_prefix "$KV."
  @two_minutes_in_nanoseconds 120_000_000_000

  @type bucket_options ::
          {:history, non_neg_integer()}
          | {:ttl, non_neg_integer()}
          | {:limit_marker_ttl, non_neg_integer()}
          | {:max_bucket_size, non_neg_integer()}
          | {:max_value_size, non_neg_integer()}
          | {:description, binary()}
          | {:replicas, non_neg_integer()}
          | {:storage, :file | :memory}
          | {:placement, Stream.placement()}

  @doc """
  Create a new Key/Value bucket. Can include the following options

  * `:history` - How many historic values to keep per key (defaults to 1, max of 64)
  * `:ttl` - How long to keep values for (in nanoseconds)
  * `:limit_marker_ttl` - How long the bucket keeps markers when keys are removed by the TTL setting.
  * `:max_bucket_size` - The max number of bytes the bucket can hold
  * `:max_value_size` - The max number of bytes a value may be
  * `:description` - A description for the bucket
  * `:replicas` - How many replicas of the data to store
  * `:storage` - Storage backend to use (:file, :memory)
  * `:placement` - A map with :cluster (required) and :tags (optional)

  ## Examples

     iex> {:ok, info} = Jetstream.API.KV.create_bucket(:gnat, "my_bucket")
  """
  @spec create_bucket(conn :: Gnat.t(), bucket_name :: binary(), params :: [bucket_options()]) ::
          {:ok, Stream.info()} | {:error, any()}
  def create_bucket(conn, bucket_name, params \\ []) do
    # The primary NATS docs don't provide information about how to interact
    # with Key-Value functionality over the wire. Turns out the KV store is
    # just a Stream under-the-hood
    # Discovered these settings from looking at the `nats-server -js -DV` logs
    # as well as the GoLang implementation https://github.com/nats-io/nats.go/blob/dd91b86bc4f7fa0f061fefe11506aaee413bfafd/kv.go#L339
    # If the settings aren't correct, NATS will not consider it a valid KV store
    stream = %Stream{
      name: stream_name(bucket_name),
      subjects: stream_subjects(bucket_name),
      description: Keyword.get(params, :description),
      max_msgs_per_subject: Keyword.get(params, :history, 1),
      discard: :new,
      deny_delete: true,
      allow_rollup_hdrs: true,
      max_age: Keyword.get(params, :ttl, 0),
      max_bytes: Keyword.get(params, :max_bucket_size, -1),
      max_msg_size: Keyword.get(params, :max_value_size, -1),
      num_replicas: Keyword.get(params, :replicas, 1),
      storage: Keyword.get(params, :storage, :file),
      placement: Keyword.get(params, :placement),
      duplicate_window: adjust_duplicate_window(Keyword.get(params, :ttl, 0)),
      subject_delete_marker_ttl: Keyword.get(params, :limit_marker_ttl, 0)
    }

    Stream.create(conn, stream)
  end

  # The `duplicate_window` can't be greater than the `max_age`. The default `duplicate_window`
  # is 2 minutes. We'll keep the 2 minute window UNLESS the ttl is less than 2 minutes
  defp adjust_duplicate_window(ttl) when ttl > 0 and ttl < @two_minutes_in_nanoseconds, do: ttl
  defp adjust_duplicate_window(_ttl), do: @two_minutes_in_nanoseconds

  @doc """
  Delete a Key/Value bucket

  ## Examples

     iex> :ok = Jetstream.API.KV.delete_bucket(:gnat, "my_bucket")
  """
  @spec delete_bucket(conn :: Gnat.t(), bucket_name :: binary()) :: :ok | {:error, any()}
  def delete_bucket(conn, bucket_name) do
    Stream.delete(conn, stream_name(bucket_name))
  end

  @doc """
  Create a key in a Key/Value bucket if it doesn't already exist.

  Deleted and purged keys can be recreated. Creation is conditional on the
  key's revision, so concurrent creators can't overwrite each other. Returns
  `:ok` after a valid publish acknowledgement, `{:error, :key_exists}` when a
  live value already exists for the key, or `{:error, reason}` for any other
  failure.

  ## Options

  * `:timeout` - receive timeout for each request, including tombstone lookup and recreation
  * `:domain` - JetStream domain used for the tombstone lookup (default: nil)

  ## Examples

      iex> :ok = Jetstream.API.KV.create_key(:gnat, "my_bucket", "my_key", "my_value")
      iex> {:error, :key_exists} = Jetstream.API.KV.create_key(:gnat, "my_bucket", "my_key", "other")
  """
  @spec create_key(
          conn :: Gnat.t(),
          bucket_name :: binary(),
          key :: binary(),
          value :: binary(),
          opts :: keyword()
        ) ::
          :ok | {:error, :key_exists | any()}
  def create_key(conn, bucket_name, key, value, opts \\ []) do
    timeout = Keyword.get(opts, :timeout, 5_000)
    domain = Keyword.get(opts, :domain)

    case create_at_revision(conn, bucket_name, key, value, 0, timeout) do
      {:error, :key_exists} = conflict ->
        case deleted_revision(conn, bucket_name, key, domain, timeout) do
          {:ok, revision} when is_integer(revision) ->
            create_at_revision(conn, bucket_name, key, value, revision, timeout)

          {:ok, nil} ->
            conflict

          error ->
            error
        end

      result ->
        result
    end
  end

  # A failed `Nats-Expected-Last-Subject-Sequence` check is reported as 10071
  # (`JSStreamWrongLastSequenceErrF`) by single-replica streams and as 10164
  # (`JSStreamWrongLastSequenceConstantErr`) by replicated streams.
  @wrong_last_sequence_codes [10071, 10164]

  defp create_at_revision(conn, bucket_name, key, value, revision, timeout) do
    with {:ok, %{body: body}} <-
           Gnat.request(conn, key_name(bucket_name, key), value,
             headers: [{"Nats-Expected-Last-Subject-Sequence", Integer.to_string(revision)}],
             receive_timeout: timeout
           ) do
      case Jason.decode(body) do
        {:ok, %{"error" => %{"err_code" => code}}} when code in @wrong_last_sequence_codes ->
          {:error, :key_exists}

        decoded ->
          validate_publish_ack(decoded, bucket_name)
      end
    end
  end

  # Validates a JetStream publish acknowledgement decoded from a write reply.
  # Returns `{:error, map}` with the server's error map for rejected writes,
  # `:ok` for an ack naming the bucket's stream with a positive sequence, and
  # `{:error, :invalid_publish_ack}` for malformed or unrelated acks.
  defp validate_publish_ack(decoded, bucket_name) do
    stream = stream_name(bucket_name)

    case decoded do
      {:ok, %{"error" => error}} ->
        {:error, error}

      {:ok, %{"stream" => ^stream, "seq" => seq}} when is_integer(seq) and seq > 0 ->
        :ok

      _ ->
        {:error, :invalid_publish_ack}
    end
  end

  # Publishes a KV write and validates the resulting publish acknowledgement,
  # so server-side rejections surface as errors instead of a bare `:ok`.
  defp write_and_validate(conn, bucket_name, key, value, headers, timeout) do
    opts = [receive_timeout: timeout]
    opts = if headers == [], do: opts, else: [{:headers, headers} | opts]

    with {:ok, %{body: body}} <- Gnat.request(conn, key_name(bucket_name, key), value, opts) do
      validate_publish_ack(Jason.decode(body), bucket_name)
    end
  end

  defp deleted_revision(conn, bucket_name, key, domain, timeout) do
    subject = key_name(bucket_name, key)

    with {:ok, %{body: body}} <-
           Gnat.request(
             conn,
             "#{js_api(domain)}.STREAM.MSG.GET.#{stream_name(bucket_name)}",
             Jason.encode!(%{last_by_subj: subject}),
             receive_timeout: timeout
           ) do
      case Jason.decode(body) do
        {:ok, %{"error" => error}} ->
          {:error, error}

        {:ok, %{"message" => %{"seq" => revision, "hdrs" => hdrs}}}
        when is_integer(revision) and revision > 0 and is_binary(hdrs) ->
          with {:ok, decoded_headers} <- Base.decode64(hdrs),
               {:ok, nil, nil, headers} <- Gnat.Parsec.parse_headers(decoded_headers) do
            case Entry.operation(headers) do
              :put -> {:ok, nil}
              _deleted -> {:ok, revision}
            end
          else
            _ -> {:error, :invalid_lookup_response}
          end

        {:ok, %{"message" => %{"seq" => revision} = message}}
        when is_integer(revision) and revision > 0 and not is_map_key(message, "hdrs") ->
          {:ok, nil}

        _ ->
          {:error, :invalid_lookup_response}
      end
    end
  end

  @doc """
  Delete a Key from a K/V Bucket

  Returns `:ok` after a valid publish acknowledgement, `{:error, reason}` with
  the server's error map when the write is rejected, and
  `{:error, :invalid_publish_ack}` for a malformed or unrelated ack.

  ## Examples

      iex> :ok = Jetstream.API.KV.delete_key(:gnat, "my_bucket", "my_key")
  """
  @spec delete_key(
          conn :: Gnat.t(),
          bucket_name :: binary(),
          key :: binary(),
          opts :: keyword()
        ) ::
          :ok | {:error, any()}
  def delete_key(conn, bucket_name, key, opts \\ []) do
    timeout = Keyword.get(opts, :timeout, 5_000)

    write_and_validate(conn, bucket_name, key, "", [{"KV-Operation", "DEL"}], timeout)
  end

  @doc """
  Purge a Key from a K/V bucket. This will remove any revision history the key had

  Returns `:ok` after a valid publish acknowledgement, `{:error, reason}` with
  the server's error map when the write is rejected, and
  `{:error, :invalid_publish_ack}` for a malformed or unrelated ack.

  ## Examples

      iex> :ok = Jetstream.API.KV.purge_key(:gnat, "my_bucket", "my_key")
  """
  @spec purge_key(
          conn :: Gnat.t(),
          bucket_name :: binary(),
          key :: binary(),
          opts :: keyword()
        ) ::
          :ok | {:error, any()}
  def purge_key(conn, bucket_name, key, opts \\ []) do
    timeout = Keyword.get(opts, :timeout, 5_000)

    write_and_validate(
      conn,
      bucket_name,
      key,
      "",
      [{"KV-Operation", "PURGE"}, {"Nats-Rollup", "sub"}],
      timeout
    )
  end

  @doc """
  Put a value into a Key in a K/V Bucket

  Returns `:ok` after a valid publish acknowledgement, `{:error, reason}` with
  the server's error map when the write is rejected (for example a value larger
  than the bucket's `max_value_size`), and `{:error, :invalid_publish_ack}` for
  a malformed or unrelated ack.

  ## Examples

      iex> :ok = Jetstream.API.KV.put_value(:gnat, "my_bucket", "my_key", "my_value")
  """
  @spec put_value(
          conn :: Gnat.t(),
          bucket_name :: binary(),
          key :: binary(),
          value :: binary(),
          opts :: keyword()
        ) ::
          :ok | {:error, any()}
  def put_value(conn, bucket_name, key, value, opts \\ []) do
    timeout = Keyword.get(opts, :timeout, 5_000)

    write_and_validate(conn, bucket_name, key, value, [], timeout)
  end

  @doc """
  Get the value for a key in a particular K/V bucket

  ## Examples

      iex> "my_value" = Jetstream.API.KV.get_value(:gnat, "my_bucket", "my_key")
  """
  @spec get_value(conn :: Gnat.t(), bucket_name :: binary(), key :: binary()) ::
          binary() | {:error, any()} | nil
  def get_value(conn, bucket_name, key) do
    case Stream.get_message(conn, stream_name(bucket_name), %{
           last_by_subj: key_name(bucket_name, key)
         }) do
      {:ok, message} -> message.data
      error -> error
    end
  end

  @doc """
  Get all the non-deleted key-value pairs for a Bucket

  ## Options

  * `:batch` - Number of messages to fetch per request (default: 250)
  * `:domain` - JetStream domain (default: nil)

  ## Examples

      iex> {:ok, %{"key1" => "value1"}} = Jetstream.API.KV.contents(:gnat, "my_bucket")
      iex> {:ok, contents} = Jetstream.API.KV.contents(:gnat, "my_bucket", batch: 500)
  """
  @spec contents(conn :: Gnat.t(), bucket_name :: binary(), opts :: keyword()) ::
          {:ok, map()} | {:error, binary()}
  def contents(conn, bucket_name, opts \\ []) do
    alias Gnat.Jetstream.Pager
    stream = stream_name(bucket_name)
    domain = Keyword.get(opts, :domain)
    batch_size = Keyword.get(opts, :batch, 250)

    pager_opts = [domain: domain, batch: batch_size]

    Pager.reduce(conn, stream, pager_opts, %{}, fn %{topic: key, body: body} = msg, acc ->
      case Entry.operation(Map.get(msg, :headers)) do
        :put -> Map.put(acc, subject_to_key(key, bucket_name), body)
        _deleted -> acc
      end
    end)
  end

  @doc """
  Get all the non-deleted keys for a Bucket

  ## Options

  * `:batch` - Number of messages to fetch per request (default: 250)
  * `:domain` - JetStream domain (default: nil)

  ## Examples

      iex> {:ok, ["key1", "key2"]} = Jetstream.API.KV.keys(:gnat, "my_bucket")
      iex> {:ok, keys} = Jetstream.API.KV.keys(:gnat, "my_bucket", batch: 500)
  """
  @spec keys(conn :: Gnat.t(), bucket_name :: binary(), opts :: keyword()) ::
          {:ok, list(binary())} | {:error, binary()}
  def keys(conn, bucket_name, opts \\ []) do
    alias Gnat.Jetstream.Pager
    stream = stream_name(bucket_name)
    domain = Keyword.get(opts, :domain)
    batch_size = Keyword.get(opts, :batch, 250)

    pager_opts = [domain: domain, headers_only: true, batch: batch_size]

    result =
      Pager.reduce(conn, stream, pager_opts, MapSet.new(), fn %{topic: key} = msg, acc ->
        case Entry.operation(Map.get(msg, :headers)) do
          :put -> MapSet.put(acc, subject_to_key(key, bucket_name))
          _deleted -> MapSet.delete(acc, subject_to_key(key, bucket_name))
        end
      end)

    case result do
      {:ok, key_set} -> {:ok, Enum.sort(MapSet.to_list(key_set))}
      error -> error
    end
  end

  @doc """
  Information about the state of the bucket's Stream.

  ## Opts
  * `:domain` - (default `nil`) the domain of the bucket
  """
  @spec info(conn :: Gnat.t(), bucket_name :: binary(), keyword()) ::
          {:ok, Stream.info()} | {:error, any()}
  def info(conn, bucket_name, opts \\ []) do
    Stream.info(conn, stream_name(bucket_name), Keyword.get(opts, :domain))
  end

  @doc ~S"""
  Starts a monitor for key changes in a given bucket. Supply a handler that will receive
  key change notifications.

  ## Opts
  * `:inbox_prefix` - (default `"_INBOX."`) the prefix for the subject changes are delivered to, should end with a dot

  ## Examples

      iex> {:ok, _pid} = Jetstream.API.KV.watch(:gnat, "my_bucket", fn action, key, value ->
      ...>  IO.puts("#{action} taken on #{key}")
      ...> end)
  """
  def watch(conn, bucket_name, handler, opts \\ []) do
    Gnat.Validation.kv_bucket!(bucket_name)

    Gnat.Jetstream.API.KV.Watcher.start_link(
      conn: conn,
      bucket_name: bucket_name,
      handler: handler,
      inbox_prefix: Keyword.get(opts, :inbox_prefix)
    )
  end

  @doc ~S"""
  Stops a previously running monitor. This will unsubscribe from the key changes and remove the
  ephemeral consumer

  ## Examples

      iex> :ok = Jetstream.API.KV.unwatch(pid)
  """
  def unwatch(pid) do
    Gnat.Jetstream.API.KV.Watcher.stop(pid)
  end

  @spec is_kv_bucket_stream?(stream_name :: binary()) :: boolean()
  @deprecated "Use Gnat.Jetstream.API.KV.kv_bucket_stream?/1 instead"
  def is_kv_bucket_stream?(stream_name) do
    kv_bucket_stream?(stream_name)
  end

  @doc """
  Returns true if the provided stream is a KV bucket, false otherwise

  ## Parameters
  * `stream_name` - the stream name to test
  """
  @spec kv_bucket_stream?(stream_name :: binary()) :: boolean()
  def kv_bucket_stream?(stream_name) do
    String.starts_with?(stream_name, "KV_")
  end

  @doc """
  Returns a list of all the buckets in the KV
  """
  @spec list_buckets(conn :: Gnat.t()) :: {:error, term()} | {:ok, list(String.t())}
  def list_buckets(conn) do
    with {:ok, %{streams: streams}} <- Stream.list(conn) do
      stream_names =
        for bucket <- streams, kv_bucket_stream?(bucket) do
          String.trim_leading(bucket, @stream_prefix)
        end

      {:ok, stream_names}
    else
      {:error, reason} ->
        {:error, reason}
    end
  end

  @doc false
  def stream_name(bucket_name) do
    Gnat.Validation.kv_bucket!(bucket_name)
    "#{@stream_prefix}#{bucket_name}"
  end

  defp js_api(nil), do: "$JS.API"
  defp js_api(""), do: "$JS.API"
  defp js_api(domain), do: "$JS.#{domain}.API"

  defp stream_subjects(bucket_name) do
    ["#{@subject_prefix}#{bucket_name}.>"]
  end

  defp key_name(bucket_name, key) do
    Gnat.Validation.kv_bucket!(bucket_name)
    Gnat.Validation.kv_key!(key)
    "#{@subject_prefix}#{bucket_name}.#{key}"
  end

  @doc false
  def subject_to_key(subject, bucket_name) do
    String.replace(subject, "#{@subject_prefix}#{bucket_name}.", "")
  end
end
