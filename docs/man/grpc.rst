.. _grpc-manual:

FastWARC gRPC Service
=====================

FastWARC is written in Rust and has bindings for Python. If your code is in either language, use the library directly;
it is the fastest way to read a WARC and there is nothing in between to go wrong. Everyone else, which in practice means
Java, JavaScript, Go, C# and friends, has two options: write their own WARC parser, or talk to FastWARC over the
network. The ``fastwarc-grpc`` server is the second option. It wraps the same parser in a `gRPC <https://grpc.io>`__
service, so any language with a gRPC library can send it archive bytes and get parsed records back.

This page explains how the service works and what to watch out for when you write a client. The tutorials at the end
then build complete, tested clients:

.. toctree::
   :maxdepth: 1

   grpc/java-spring
   grpc/node
   grpc/go

You don't need to know gRPC already. If you have used a REST API and know roughly what a WARC record looks like, you
have everything you need.


Running the Server
------------------

The server is a single binary built from the ``fastwarc-grpc`` crate. Building it needs Rust and the protobuf compiler
``protoc`` (``apt install protobuf-compiler`` on Debian and Ubuntu, ``brew install protobuf`` on macOS):

.. code-block:: bash

    git clone https://github.com/chatnoir-eu/chatnoir-resiliparse.git
    cd chatnoir-resiliparse
    cargo build --release -p fastwarc-grpc
    ./target/release/fastwarc-grpc

You should see one line telling you where it listens::

    fastwarc-grpc listening on [::]:50061 (http2 stream 16 MiB, connection 32 MiB, local files disabled)

Everything else is configured through environment variables:

.. list-table::
   :header-rows: 1
   :widths: 35 65

   * - Variable
     - Meaning
   * - ``FASTWARC_GRPC_ADDR``
     - Listen address. Defaults to ``[::]:50061``. Also takes a Unix socket as ``unix:///run/fastwarc.sock`` or a plain
       absolute path.
   * - ``FASTWARC_GRPC_MAX_CONCURRENT_PARSERS``
     - How many archives may be parsed at the same time. Defaults to 32. Calls beyond the limit fail straight away with
       ``RESOURCE_EXHAUSTED``; they are not queued.
   * - ``FASTWARC_GRPC_ALLOW_LOCAL_FILES``
     - Set to ``1`` to let clients name a file on the server instead of uploading it. See `Reading Files on the
       Server`_.
   * - ``FASTWARC_GRPC_LOCAL_FILE_ROOT``
     - The only directory such files may come from. Required when local files are allowed.

The server stops cleanly on ``SIGINT`` or ``SIGTERM``. There is no TLS and no authentication. Run it on a private
network, a Unix socket, or behind a proxy that adds both.


Saying Hello With grpcurl
-------------------------

Before writing any code, it's worth poking the server with `grpcurl <https://github.com/fullstorydev/grpcurl>`__, which
is to gRPC what ``curl`` is to HTTP. The server supports *reflection*, so grpcurl can ask it which services exist
without you pointing it at any ``.proto`` files:

.. code-block:: console

    $ grpcurl -plaintext localhost:50061 list
    fastwarc.v1.WarcService
    grpc.reflection.v1.ServerReflection

``-plaintext`` is needed because the server doesn't speak TLS. ``grpcurl ... describe fastwarc.v1.WarcService`` prints
the two calls the service offers, ``ParseArchive`` and ``ParseWarc``. Let's call the simpler one. It takes an entire
archive in a single message. grpcurl speaks JSON, where binary fields are written in Base64, so we encode the file
first. We also ask for response records only, and leave out headers and payloads to keep the output short:

.. code-block:: bash

    printf '{"config": {"recordTypes": ["WARC_RECORD_TYPE_RESPONSE"],
                        "includeHeaders": false, "includePayload": false},
             "archive": "%s"}' "$(base64 -w0 test-data/warcfile.warc.gz)" \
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
            "recordId": "\u003curn:uuid:c4c112a5-3503-4483-abf8-51a0dd86dd53\u003e",
            "recordDate": "2020-08-08T17:27:41Z"
          }
        }
      ]
    }

The real output goes on with the other 15 records. A few things are worth noticing already. The server worked out on its own that the file is gzip-compressed; it does the
same for Zstandard and LZ4. It also parsed the HTTP response inside the WARC record, which is why the record knows its
``httpContentType``. And ``streamPos`` is 940, a position in the *compressed* bytes we sent, because those are the only
bytes the client knows about. If you keep the original file, you can seek straight back to that record later.

If you drop ``"includeHeaders": false``, you will see header names and values as Base64 strings, too. That is
deliberate. WARC files are full of headers that aren't valid UTF-8, and FastWARC promises to give you exactly the bytes
that were stored. A protobuf ``string`` would have to reject or mangle them, so headers are ``bytes`` and decoding is up
to you. The tutorials show how.


Two Ways to Parse
-----------------

The service has two calls, and choosing between them comes down to size.

``ParseArchive`` is a plain request and response. You send the whole archive, you get back every record with its full
payload. It is the easiest call to use from any language, but everything has to fit in one gRPC message. The server
accepts messages up to 16 MiB and caps the decoded response at 16 MiB as well, failing with ``RESOURCE_EXHAUSTED`` if an
archive expands beyond that. Many gRPC clients refuse anything over 4 MiB unless you raise their limit. Use it for
single records, test fixtures and small files.

``ParseWarc`` streams in both directions at once. You upload the archive in chunks of any size while the server sends
records back as soon as it has parsed them. Memory stays flat no matter how large the archive is, and you start getting
results before the upload has finished. A single Common Crawl WARC file is about 1 GiB compressed, so this is the call
you'll use for real work, and the one the tutorials concentrate on.


How a ParseWarc Stream Works
----------------------------

Before the details, here is the whole conversation for a small archive with two records. Note that the two directions
overlap: results for the first record come back while the client is still uploading the rest of the file.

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

The first message on the stream must carry a ``config``; every later message must carry a ``chunk`` of archive bytes.
Chunk boundaries don't matter. The server glues the chunks back together in order and doesn't care whether a record
or a gzip member straddles two of them. When the archive is complete, you close your side of the stream (in gRPC terms,
you *half-close* it). Sending a second config, or a chunk before the config, fails the call with ``INVALID_ARGUMENT``.

What you get back
^^^^^^^^^^^^^^^^^

A record doesn't arrive as one message, because a record can be far bigger than a sensible message. Instead it is a
small sequence of events:

``record_start``
    Opens a record and carries all of its metadata: the record type, the WARC headers, the HTTP status line and headers
    if it's an HTTP record, the content length, and a few fields that are already parsed for you, such as
    ``record_id``, ``record_date``, ``http_content_type`` and ``http_charset``.

``payload_chunk`` (zero or more)
    A slice of the record body with its ``offset`` into the body. By default each is at most 64 KiB
    (``payload_chunk_size``).

``record_end``
    Closes the record and tells you how many payload bytes were sent.

Here is the start of a real stream, captured with grpcurl and a payload chunk size of 16 KiB (the ``data`` fields are
left out):

.. code-block:: text

    recordStart   recordType=RESPONSE contentLength=36331 streamPos=1428 httpContentType=text/html
    payloadChunk  offset=0
    payloadChunk  offset=16384
    payloadChunk  offset=32768
    recordEnd     payloadLength=36331
    recordStart   ...  (the next record)

Events for different records never interleave, so a client only has to remember one "current" record. If you set
``response_batch_size``, several events are packed into one ``batch`` message to save per-message overhead. The order
stays the same, so a client simply unpacks the batch and handles each item as if it had arrived alone. Batching helps
when records are small and you have many of them; for most clients a batch size of 32 to 128 is a good place to start.

When things go wrong
^^^^^^^^^^^^^^^^^^^^

Web archives are messy, and the service separates problems with *a record* from problems with *the call*:

``record_error`` with ``recoverable: true``
    One record was bad, typically a broken HTTP header inside an otherwise well-formed WARC record. The record is
    skipped and the stream carries on with the next one. Log it and keep going.

``record_error`` with ``recoverable: false``
    The WARC framing itself is broken, for example a garbled WARC header or a file that isn't a WARC at all. Nothing
    after this point can be trusted, so the server ends the stream normally right after the error. If it happens in the
    middle of a record's payload, you get the error and then a ``record_end`` for the half-sent record, so that a client
    tracking the current record can tidy up.

A gRPC status error
    The call as a whole failed: the server was unreachable (``UNAVAILABLE``), you broke the protocol
    (``INVALID_ARGUMENT``), all parser slots were busy (``RESOURCE_EXHAUSTED``), you asked for a file you may not read
    (``PERMISSION_DENIED``) or someone cancelled. These arrive the way your gRPC library reports failed calls, usually
    as an exception or an error callback, not as a message on the stream.

.. mermaid::

    flowchart TD
        P{What went wrong?}
        P -->|one bad record| R["record_error, recoverable: true"]
        R --> RN[log it, the stream goes on with the next record]
        P -->|broken WARC framing| F["record_error, recoverable: false"]
        F --> FN[stream ends normally, nothing after it is trustworthy]
        P -->|the call itself failed| G[gRPC status error]
        G --> GN[your library throws or calls its error callback]

One case is easy to miss. If the archive simply *ends* in the middle of a record, because a download was cut short, the
server sends what it has and closes that record with a ``record_end`` whose ``payload_length`` is smaller than you might
expect. It does not send an error. If you have to know that a record is complete, request raw payloads
(``decode_http_payload: AUTO_DECODE_NONE``) and compare ``payload_length`` with ``metadata.content_length``. With
decoding turned on, the two legitimately differ.

Back-pressure
^^^^^^^^^^^^^

gRPC streams have flow control built in. If your client reads responses slowly, the server stops parsing until you catch
up. If the server is busy, your uploads stall until it has room. You get this for free as long as you work *with* your
gRPC library: wait until the request stream is ready before writing more, and do your per-record work before asking for
the next message. Most libraries give you a way to do both, and each tutorial shows the idiom for its language. A
client that ignores flow control and pushes the whole archive into the request stream at once works fine on a 100 KiB
test file and runs out of memory on a real one.

Concurrency and stuck clients
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

Each running call holds one of the server's parser slots (32 by default) until it finishes. A client that opens a
stream and then goes quiet keeps holding its slot, and the server has no idle timeout for uploads. Give your calls a
deadline, and cancel the call if your own input fails, instead of leaving it half-open. When the server is full, new
calls fail immediately with ``RESOURCE_EXHAUSTED``. Retry those with a backoff.


Configuration
-------------

Both calls take the same ``ParseWarcConfig``. Every field has a sensible default, so an empty config (``{}``) parses
everything. These are the options you'll reach for most often:

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Field
     - What it does
   * - ``record_types``
     - Only return these WARC record types, for example ``WARC_RECORD_TYPE_RESPONSE``. Empty means all types. Other
       records are skipped before any HTTP parsing, so they never produce errors.
   * - ``filters``
     - Built-in predicates, all of which must match: ``BUILTIN_FILTER_IS_HTTP``, ``..._HAS_PAYLOAD_DIGEST`` and so on.
       You can't send your own filter function over the wire, so anything more specific happens in your client.
   * - ``min_content_length``, ``max_content_length``
     - Skip records whose body is smaller or larger than this.
   * - ``parse_http``
     - Parse HTTP headers out of HTTP records. On by default. Turn it off to get the raw HTTP message as the payload.
   * - ``decode_http_payload``
     - Undo HTTP encodings. The default undoes chunked transfer encoding only. ``AUTO_DECODE_ALL`` also removes gzip,
       deflate, brotli and zstd content encoding, which is what you want if you are going to read the text.
       ``AUTO_DECODE_NONE`` gives you the body exactly as stored.
   * - ``include_headers``, ``include_payload``
     - Leave out the header blocks or the body. If you only need metadata, turning both off makes the stream tiny.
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

Sometimes the archive is already on the machine running the service, and uploading it would just copy bytes over
loopback. Start the server with local files enabled and a root directory:

.. code-block:: bash

    FASTWARC_GRPC_ALLOW_LOCAL_FILES=1 FASTWARC_GRPC_LOCAL_FILE_ROOT=/data/warcs ./target/release/fastwarc-grpc

A client can then set ``archive_path`` in its ``ParseWarc`` config, either relative to the root or as an absolute path
inside it. The server opens the file itself and ignores any chunks you send. Paths that escape the root, through ``..``
or a symlink, fail with ``PERMISSION_DENIED``. Only turn this on if every client may read everything under that
directory. ``ParseArchive`` never reads local files.


Generating Client Code
----------------------

gRPC clients are generated from the service's ``.proto`` files, which live in ``fastwarc-grpc/proto/``. There are two of
them: ``fastwarc/v1/warc.proto`` describes records and headers, ``fastwarc/v1/warc_service.proto`` the service and its
messages. Most languages have a plugin for their usual build tool that runs the protobuf compiler for you. The tutorials
point that plugin straight at the repository's ``proto`` directory instead of copying the files, so the client is
always built against the contract the server actually implements. If you vendor the files instead, copy both and keep
the ``fastwarc/v1/`` directory structure, because one imports the other by that path.

The proto files don't set language-specific options such as ``java_package`` or ``go_package``. Generated Java classes
therefore end up in the package ``fastwarc.v1``, and other languages pick their own defaults. That's fine for a client,
but don't be surprised by it.


Tutorials
---------

Each tutorial builds a small but complete client, explains every part of it, and comes with tests that run against a
live server. The full source is in the repository's ``examples/grpc`` directory.

:doc:`grpc/java-spring`
    A Spring Boot web service that accepts a WARC upload, streams it through ``ParseWarc``, extracts the text of every
    page with Apache Tika, detects its language with Apache OpenNLP, and streams the results back as JSON lines.

:doc:`grpc/node`
    A TypeScript command-line tool that streams a WARC file from disk and prints a summary of every record, with proper
    back-pressure in both directions.

:doc:`grpc/go`
    A Go program that builds a CDXJ index of a WARC file, the lookup format replay tools use, from record metadata
    alone. The tests check every offset it writes against the real file.
