.. _grpc-manual:

FastWARC gRPC Service
=====================

FastWARC is written in Rust and has Python bindings. If you work in either language, use the library directly. For
anything else, such as Java, JavaScript, Go or C#, there is ``fastwarc-grpc``: a server that wraps the same parser in a
`gRPC <https://grpc.io>`__ service. Any language with a gRPC library can send it archive bytes and get parsed records
back.

This page explains how the service works and what a client has to get right. Three tutorials at the end build complete,
tested clients. You don't need to know gRPC already. If you have used a REST API and know roughly what a WARC record
looks like, you can follow along.

.. toctree::
   :hidden:

   grpc/java-spring
   grpc/node
   grpc/go


Running the Server
------------------

The server is a single binary called ``fastwarc-grpc``. It is published on `crates.io
<https://crates.io/crates/fastwarc-grpc>`__ (version 2.1.0 at the time of writing). Building it needs Rust 1.91 or newer
and the protobuf compiler ``protoc`` (``apt install protobuf-compiler`` on Debian and Ubuntu, ``brew install protobuf``
on macOS). The quickest way to get the server is ``cargo install``, which builds it and puts it in ``~/.cargo/bin``:

.. code-block:: bash

    cargo install fastwarc-grpc
    fastwarc-grpc

To build from source instead, clone the repository. The tutorials need a clone anyway, for the proto files and the
sample archives in ``test-data``:

.. code-block:: bash

    git clone https://github.com/chatnoir-eu/chatnoir-resiliparse.git
    cd chatnoir-resiliparse
    cargo build --release -p fastwarc-grpc
    ./target/release/fastwarc-grpc

The tutorials start the server with the second form. If you used ``cargo install``, run ``fastwarc-grpc`` wherever they
say ``./target/release/fastwarc-grpc``.

It prints one line saying where it listens::

    fastwarc-grpc listening on [::]:50061 (http2 stream 16 MiB, connection 32 MiB, local files disabled)

Everything else is set through environment variables:

.. list-table::
   :header-rows: 1
   :widths: 35 65

   * - Variable
     - Meaning
   * - ``FASTWARC_GRPC_ADDR``
     - Listen address. Defaults to ``[::]:50061``. Also takes a Unix socket as ``unix:///run/fastwarc.sock`` or a plain
       absolute path.
   * - ``FASTWARC_GRPC_MAX_CONCURRENT_PARSERS``
     - How many archives may be parsed at once. Defaults to 32. Calls beyond the limit fail straight away with
       ``RESOURCE_EXHAUSTED``. They are not queued.
   * - ``FASTWARC_GRPC_ALLOW_LOCAL_FILES``
     - Set to ``1`` to let clients name a file on the server instead of uploading it. See `Reading Files on the
       Server`_.
   * - ``FASTWARC_GRPC_LOCAL_FILE_ROOT``
     - The only directory such files may come from. Required when local files are allowed.

The server shuts down cleanly on ``SIGINT`` or ``SIGTERM``. It has no TLS and no authentication, so run it on a
private network, on a Unix socket, or behind a proxy that adds both.

It also implements the standard gRPC health service, ``grpc.health.v1.Health``, which reports ``SERVING`` for the empty
service name and for ``fastwarc.v1.WarcService``. Load balancers and orchestrators can use it for liveness and readiness
probes. For example, Kubernetes can probe it with its built-in gRPC probe type. The health service is not part of the
server's reflection data, so to call it from grpcurl you have to pass the standard `health.proto
<https://github.com/grpc/grpc/blob/master/src/proto/grpc/health/v1/health.proto>`__ with ``-proto``.


Saying Hello With grpcurl
-------------------------

Before writing any code, try the server with `grpcurl <https://github.com/fullstorydev/grpcurl>`__, which is to gRPC
what ``curl`` is to HTTP. The server supports *reflection*, so grpcurl can ask it which services exist without being
given the ``.proto`` files:

.. code-block:: console

    $ grpcurl -plaintext localhost:50061 list
    fastwarc.v1.WarcService
    grpc.reflection.v1.ServerReflection

``-plaintext`` is needed because the server doesn't use TLS. The service has two calls, ``ParseArchive`` and
``ParseWarc``. ``ParseArchive`` is the simpler one: it takes a whole archive in a single message. grpcurl speaks JSON,
where binary fields are Base64, so we encode the file first. To keep the output short, we ask for response records only
and leave out headers and payloads. The command is run from the root of the repository clone. It pipes the file
through ``base64`` and ``tr -d '\n'`` rather than using ``base64 -w0``, because that way it works with both the GNU
``base64`` on Linux and the one on macOS:

.. code-block:: bash

    printf '{"config": {"recordTypes": ["WARC_RECORD_TYPE_RESPONSE"],
                        "includeHeaders": false, "includePayload": false},
             "archive": "%s"}' "$(base64 < test-data/warcfile.warc.gz | tr -d '\n')" \
      | grpcurl -plaintext -d @ localhost:50061 fastwarc.v1.WarcService/ParseArchive

.. code-block:: json

    {
      "records": [
        {
          "metadata": {
            "recordType": "WARC_RECORD_TYPE_RESPONSE",
            "contentLength": "36331",
            "streamPos": "940",
            "isHttp": true,
            "httpParsed": true,
            "httpContentType": "text/html",
            "recordId": "<urn:uuid:c4c112a5-3503-4483-abf8-51a0dd86dd53>",
            "recordDate": "2020-08-08T17:27:41Z"
          }
        }
      ]
    }

The real output continues with 15 more records. grpcurl writes ``<`` as ``\u003c`` inside strings, so a ``recordId`` may
show up as ``\u003curn:uuid:...``, which is the same text. Three things are worth noticing. The server detected the gzip
compression by itself, and it does the same for Zstandard and LZ4. It parsed the HTTP response inside the record, which
is where ``httpContentType`` comes from. And ``streamPos`` is 940, a position in the *compressed* bytes we sent, so you
can later seek straight to this record in the original file.

grpcurl leaves out fields that hold their default value, such as ``false``, ``0`` and empty strings. A
``recoverable: false`` in a ``record_error`` therefore does not appear in its output. Add ``-emit-defaults`` to see
every field.

With headers included, their names and values also come out as Base64. That is on purpose. WARC files are full of
headers that aren't valid UTF-8, and FastWARC gives you exactly the bytes that were stored. So headers are ``bytes``
rather than ``string``, and decoding them is up to the client. The tutorials show how.


Two Ways to Parse
-----------------

Which call to use depends on size.

``ParseArchive`` is a plain request and response: you send the whole archive and get back every record with its full
payload. It is the easiest call to use, but everything has to fit in one gRPC message. The server accepts up to 16 MiB
and fails with ``RESOURCE_EXHAUSTED`` if the decoded response would be larger than that. Many gRPC clients also refuse
messages over 4 MiB unless you raise their limit. Use it for single records, test fixtures and small files.

Problems are reported inside the response, in an ``errors`` list next to ``records``. Each entry is the same
``RecordError`` message the stream uses, with ``stream_pos``, ``recoverable`` and ``message``. A recoverable error means
one record was skipped and parsing went on. A non-recoverable error ends parsing: the response then holds the records
parsed before the problem plus that one error. The call itself still finishes with status ``OK``, so check ``errors``
instead of waiting for a gRPC error. A request that sets ``archive_path`` fails with ``INVALID_ARGUMENT``, because
``ParseArchive`` never reads files on the server.

``ParseWarc`` streams in both directions at once. You upload the archive in chunks while the server sends records back
as soon as it has parsed them. Memory use stays flat however large the archive is, and results start arriving before
the upload has finished. A Common Crawl WARC file is about 1 GiB compressed, so this is the call for real work, and the
one the tutorials use.


How a ParseWarc Stream Works
----------------------------

Here is a whole call for a small archive with two records. The two directions overlap: results for the first record
come back while the client is still uploading.

.. mermaid::

    sequenceDiagram
        participant C as Client
        participant S as fastwarc-grpc
        C->>S: config
        C->>S: chunk (bytes 0 to 256 KiB)
        C->>S: chunk
        S-->>C: record_start (record 1)
        C->>S: chunk
        S-->>C: payload_chunk
        S-->>C: payload_chunk
        S-->>C: record_end
        C->>S: last chunk
        C->>S: half-close (no more data)
        S-->>C: record_start (record 2)
        S-->>C: payload_chunk
        S-->>C: record_end
        S-->>C: stream ends with status OK

What you send
^^^^^^^^^^^^^

The first message must carry a ``config``. Every message after that carries a ``chunk`` of archive bytes. Chunks can be
any size: the server joins them in order, and it doesn't matter if a record or a gzip member is split across two. When
the archive is complete, you close your side of the stream, which gRPC calls a *half-close*. Sending a second config,
or a chunk before the config, fails the call with ``INVALID_ARGUMENT``.

What you get back
^^^^^^^^^^^^^^^^^

A record can be far bigger than a sensible message, so it arrives as a short sequence of events:

``record_start``
    Opens a record and carries its metadata: the record type, the WARC headers, the HTTP status line and headers for
    HTTP records, the content length, and some ready-parsed fields such as ``record_id``, ``record_date``,
    ``http_content_type`` and ``http_charset``.

``payload_chunk`` (zero or more)
    A slice of the record body, with its ``offset`` into the body. Each is at most 64 KiB by default
    (``payload_chunk_size``).

``record_end``
    Closes the record and says how many payload bytes were sent.

This is the start of a real stream for the gzip-compressed sample archive ``test-data/warcfile.warc.gz``, captured with
grpcurl, asking for response records only and a payload chunk size of 16 KiB (``data`` fields left out):

.. code-block:: text

    recordStart   recordType=RESPONSE contentLength=36331 streamPos=940 httpContentType=text/html
    payloadChunk  offset=0
    payloadChunk  offset=16384
    payloadChunk  offset=32768
    recordEnd     payloadLength=36331
    recordStart   recordType=RESPONSE contentLength=104567 streamPos=12685 httpContentType=text/html
    ...

Events for different records never interleave, so a client only has to track one record at a time. If you set
``response_batch_size``, several events are packed into one ``batch`` message. The order stays the same, so the client
unpacks the batch and handles each item as if it had arrived on its own. Batching pays off when there are many small
records.

When things go wrong
^^^^^^^^^^^^^^^^^^^^

Web archives are messy, so the service keeps problems with *a record* apart from problems with *the call*:

``record_error`` with ``recoverable: true``
    One record was bad, typically a broken HTTP header inside a well-formed WARC record. That record is skipped and the
    stream goes on. Log it and carry on.

``record_error`` with ``recoverable: false``
    The WARC structure itself is broken, for example a garbled WARC header or a file that isn't a WARC at all. Nothing
    after this point can be trusted, so the server ends the stream right after the error. If this happens in the middle
    of a payload, a ``record_end`` for the unfinished record follows the error, so the client can clean up.

A gRPC status error
    The call as a whole failed: the server was unreachable (``UNAVAILABLE``), the client broke the protocol
    (``INVALID_ARGUMENT``), all parser slots were busy (``RESOURCE_EXHAUSTED``), the client asked for a file it may
    not read (``PERMISSION_DENIED``), or the call was cancelled. Your gRPC library reports these as failed calls,
    usually through an exception or an error callback, not as messages on the stream.

.. mermaid::

    flowchart TD
        P{What went wrong?}
        P -->|one bad record| R["record_error, recoverable: true"]
        R --> RN[log it, the stream goes on with the next record]
        P -->|broken WARC framing| F["record_error, recoverable: false"]
        F --> FN[stream ends normally, nothing after it is trustworthy]
        P -->|the call itself failed| G[gRPC status error]
        G --> GN[your library throws or calls its error callback]

One case is easy to miss. If the archive *ends* in the middle of a record, for example because a download was cut
short, the server sends what it has and closes the record with a ``record_end``. There is no error. If you need to know
that a record is complete, ask for payloads (``include_payload: true``, which is the default) and raw bodies
(``decode_http_payload: AUTO_DECODE_NONE``), and check that ``payload_length`` equals ``metadata.content_length``. With
decoding on, the two can legitimately differ.

The check only works while payloads are included. With ``include_payload: false`` the server skips the body and reports
the length the record claims, so a cut-off record looks complete. There is no other signal on the stream in that mode.
If you only want to find out whether the archive is intact, turn on ``verify_digests`` as well: a record that was cut
off no longer matches its digest and is skipped without an error, so the number of records you receive comes out lower
than expected. That only works for archives whose records carry a ``WARC-Block-Digest``, because records without one are
skipped as well. Otherwise keep payloads on and discard the bytes in your client.

Back-pressure
^^^^^^^^^^^^^

gRPC streams have flow control built in. If your client reads slowly, the server pauses parsing until it catches up.
If the server is busy, your uploads wait until it has room. You only get this if you work *with* your gRPC library:
wait until the request stream is ready before writing more, and finish with one record before asking for the next.
Each tutorial shows how to do both in its language. A client that pushes the whole archive into the stream at once
works on a small test file and runs out of memory on a real one.

Concurrency and stuck clients
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Each running call holds one of the server's parser slots until it finishes. The server has no idle timeout, so a
client that opens a stream and then goes quiet keeps its slot. Give your calls a deadline, and cancel the call if your
own input fails. When all slots are taken, new calls fail immediately with ``RESOURCE_EXHAUSTED``. Retry those with a
backoff.


Configuration
-------------

Both calls take the same ``ParseWarcConfig``. Every field has a default, so an empty config (``{}``) parses everything.
These are the options you'll use most:

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Field
     - What it does
   * - ``record_types``
     - Only return these WARC record types, for example ``WARC_RECORD_TYPE_RESPONSE``. Empty means all types. Other
       records are skipped before any HTTP parsing, so they never produce errors.
   * - ``filters``
     - Built-in checks that must all match, such as ``BUILTIN_FILTER_IS_HTTP`` or ``..._HAS_PAYLOAD_DIGEST``. Anything
       more specific has to happen in your client.
   * - ``min_content_length``, ``max_content_length``
     - Skip records whose body is smaller or larger than this.
   * - ``parse_http``
     - Parse the HTTP headers of HTTP records. On by default. Turn it off to get the raw HTTP message as the payload.
   * - ``decode_http_payload``
     - Undo HTTP encodings. The default only undoes chunked transfer encoding. ``AUTO_DECODE_ALL`` also removes gzip,
       deflate, Brotli and zstd content encoding, which is what you want for reading text. ``AUTO_DECODE_NONE`` gives
       you the body exactly as stored.
   * - ``include_headers``, ``include_payload``
     - Leave out the header blocks or the body. If you only need metadata, turn both off.
   * - ``verify_digests``
     - Skip records with a missing or wrong ``WARC-Block-Digest``.
   * - ``quirks_mode``
     - Accept the slightly broken headers found in some older crawls, such as ClueWeb.
   * - ``payload_chunk_size``
     - Maximum bytes per ``payload_chunk``. Default 64 KiB, limit 8 MiB.
   * - ``response_batch_size``
     - Pack this many events into one ``batch`` message. Default 0, meaning no batching.

The proto file, ``fastwarc-grpc/proto/fastwarc/v1/warc_service.proto``, documents every field, including the few not
listed here.


Reading Files on the Server
---------------------------

If the archive is already on the machine running the service, uploading it only copies bytes over loopback. Start the
server with local files enabled and a root directory instead:

.. code-block:: bash

    FASTWARC_GRPC_ALLOW_LOCAL_FILES=1 FASTWARC_GRPC_LOCAL_FILE_ROOT=/data/warcs ./target/release/fastwarc-grpc

A client then sets ``archive_path`` in its ``ParseWarc`` config, relative to the root or as an absolute path inside
it. The server opens the file itself and ignores any chunks. Paths that leave the root, through ``..`` or a symlink,
fail with ``PERMISSION_DENIED``. Only enable this if every client may read everything under the root.
``ParseArchive`` never reads local files.


Generating Client Code
----------------------

gRPC client code is generated from the service's two ``.proto`` files in ``fastwarc-grpc/proto/``:
``fastwarc/v1/warc.proto`` describes records and headers, and ``fastwarc/v1/warc_service.proto`` the service and its
messages. Most languages have a build plugin that runs the protobuf compiler for you. The tutorials point it straight
at the repository's ``proto`` directory, so the client always matches the server. If you copy the files instead, copy
both and keep the ``fastwarc/v1/`` directories, because one imports the other by that path.

The proto files set no language-specific options such as ``java_package`` or ``go_package``. Generated Java classes
therefore land in the package ``fastwarc.v1``, and other languages use their own defaults.


Tutorials
---------

Each tutorial builds a small, complete client and explains every part of it. The code lives in the repository under
``examples/grpc``, and every listing in the tutorials is taken from those files. Each example comes with tests that run
against a live server.

:doc:`grpc/java-spring`
    A Spring Boot service that accepts a WARC upload, streams it through ``ParseWarc``, extracts the text of each page
    with Apache Tika, detects its language with Apache OpenNLP, and returns the results as JSON lines.

:doc:`grpc/node`
    A TypeScript command-line tool that streams a WARC file from disk and prints a summary of each record, with
    back-pressure in both directions.

:doc:`grpc/go`
    A Go program that builds a CDXJ index of a WARC file, the lookup format replay tools use, from record metadata
    alone.
