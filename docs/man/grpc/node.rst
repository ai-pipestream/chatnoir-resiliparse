.. _grpc-node:

Tutorial: A WARC Command-Line Tool in Node.js
=============================================

In this tutorial we'll write ``warc-summary``, a command-line tool in TypeScript that streams a WARC file through the
FastWARC gRPC service and prints one line per record:

.. code-block:: console

    $ node src/cli.ts test-data/warcfile.warc.gz
    warcinfo  -    -                              501  -
    request   -    -                                0  http://003338.cn/l41/481397.html
    response  200  text/html                    36331  http://003338.cn/l41/481397.html
    metadata  -    -                              201  http://003338.cn/l41/481397.html
    ...
    50 records in 0.04 s

It's a small program, but it has to get the same things right as any serious client: generating types from the proto
files, uploading a file without loading it into memory, turning the stream of events back into records, and stopping
cleanly when something goes wrong or the user loses interest. We'll write the gRPC part as a reusable module, so that
the CLI itself is only a few lines of ordinary Node.js.

Read :ref:`grpc-manual` first if you haven't. This tutorial assumes you know what ``record_start``, ``payload_chunk``
and ``record_end`` are.

The finished project is in ``examples/grpc/node`` in the Resiliparse repository. Every code listing below is taken from
those files.

.. contents:: On this page
   :local:
   :depth: 1


What You Need
-------------

* Node.js 22.18 or newer. From that version on, Node runs ``.ts`` files directly by stripping the type annotations, so
  there's no build step. TypeScript itself is only used to type-check.
* A running ``fastwarc-grpc`` server on ``localhost:50061``, see :ref:`grpc-manual`.
* A clone of the Resiliparse repository. The example loads the proto files from it and uses its sample archives.


Setting Up the Project
----------------------

We need two packages from the gRPC project: ``@grpc/grpc-js``, the gRPC implementation for Node.js, and
``@grpc/proto-loader``, which reads ``.proto`` files at runtime:

.. code-block:: bash

    npm install @grpc/grpc-js @grpc/proto-loader
    npm install --save-dev typescript @types/node

There are two ways to use protobuf from JavaScript. You can compile the proto files into JavaScript code ahead of time,
or you can load them when the program starts. ``proto-loader`` does the second, which keeps the project simple: no
``protoc``, no generated JavaScript, just the ``.proto`` files.

The catch is that a runtime-loaded service has no types. TypeScript has no idea what a ``ParseWarcResponse`` looks like.
``proto-loader`` ships a second tool for that, ``proto-loader-gen-types``, which writes TypeScript interfaces that
describe exactly what the loader will produce. We run it from an npm script:

.. literalinclude:: ../../../examples/grpc/node/package.json
   :language: json
   :start-at: "scripts"
   :end-before: "dependencies"

``prepare`` runs automatically after ``npm install``, so the types are always there. ``-I`` points at the proto
directory in the repository, and the file name is given relative to it, because ``warc_service.proto`` imports
``fastwarc/v1/warc.proto`` by that path. ``--importFileExtension=.ts`` makes the generated files import each other
with a ``.ts`` extension, which Node needs in order to run them without a build step.

The other flags decide how protobuf values turn into JavaScript values, and they deserve a closer look.


Connecting
----------

Here is the function that loads the service and creates a client:

.. literalinclude:: ../../../examples/grpc/node/src/warc.ts
   :language: typescript
   :start-after: // [start-connect]
   :end-before: // [end-connect]

The four loader options have to match the flags we gave ``proto-loader-gen-types``. The generated types only describe
what the loader *says* it will produce. If the two disagree, TypeScript will happily promise you a string where you get
a number at runtime.

``longs: String`` is the one that matters most. Fields like ``content_length`` and ``stream_pos`` are 64-bit integers,
and a JavaScript number can only represent integers exactly up to 2\ :sup:`53`. Strings are always exact, and you can
turn them into a ``BigInt`` or a ``Number`` when you know the value is small enough. ``enums: String`` gives us names
like ``'WARC_RECORD_TYPE_RESPONSE'`` instead of ``2``, which makes code and logs readable. ``defaults: true`` fills
unset fields with their default value, so we don't have to check for ``undefined`` everywhere. ``oneofs: true`` adds
a ``kind`` property to messages with a ``oneof``, naming the member that is set. That makes the response handling below
a plain ``switch``.

The client options raise the maximum message size we accept from 4 MiB to the server's 16 MiB, because a batch of
records can be larger than 4 MiB.


Uploading Without Filling Memory
--------------------------------

``parseWarc`` is an async generator. It takes any ``Readable`` stream, a file, stdin or an HTTP response, and yields
records. The first part starts the call and the upload:

.. literalinclude:: ../../../examples/grpc/node/src/warc.ts
   :language: typescript
   :start-after: // [start-parse]
   :end-before: // [end-parse]

``client.parseWarc()`` returns a *duplex* stream: we write requests to it and read responses from it, at the same time.
We start the upload as a separate async function that we don't ``await`` straight away, so it runs while we read the
responses further down.

The interesting line is the ``write`` call. Like every writable stream in Node.js, a gRPC call has a buffer. ``write()``
returns ``false`` when that buffer is full, and the stream emits ``'drain'`` when it has room again. If you ignore the
return value, Node keeps accepting your writes and buffering them, which with a big archive means you'll have most of
it in memory. So when ``write()`` says stop, we stop reading the file until ``'drain'``. That's all flow control is on
the sending side.

The ``AbortController`` handles the case where the server finishes before we do. That happens when it hits a fatal
error in the archive and stops reading, and in that case no ``'drain'`` would ever come. Aborting the signal makes
``once()`` give up instead of waiting forever.

If reading the file fails, the upload cancels the call. Without that, the server would wait for the rest of an archive
that never comes and keep one of its parser slots busy. We also remember the error, so that the caller sees "file not
found" rather than the ``CANCELLED`` status it caused.

Node.js streams also offer ``stream.pipeline()``, which does the drain dance for you. It works with gRPC calls at
runtime, but grpc-js types its streams in a way TypeScript won't accept as a pipeline destination without a cast. The
explicit loop also shows what is actually going on, so we use that.


Turning Events Back Into Records
--------------------------------

The second half reads the responses:

.. literalinclude:: ../../../examples/grpc/node/src/warc.ts
   :language: typescript
   :start-after: // [start-read]
   :end-before: // [end-read]

``for await`` on a gRPC call reads one response message at a time. If the server sent a ``batch``, we unpack it and
treat every item as if it had arrived alone, so the rest of the code doesn't care whether batching is on.

The ``switch`` is a small state machine. ``recordStart`` opens a record and remembers its metadata, ``payloadChunk``
adds to it, and ``recordEnd`` closes it and yields it to whoever is iterating over ``parseWarc``. Because
``oneofs: true`` set the ``kind`` property, TypeScript checks the case labels for us: a typo like ``'recordStrat'``
is a compile error.

The ``aborted`` flag deals with one awkward case. When the server hits a fatal error in the middle of a record's
payload, it sends the error, then a ``record_end`` to close the half-sent record. We pass the error on and drop the
half-record.

Flow control on the receiving side comes for free, thanks to how generators work. Our generator is suspended at
``yield`` until the caller asks for the next record. While it's suspended, the ``for await`` loop doesn't ask grpc-js
for the next message, so grpc-js stops reading from the network, the server's send window fills up, and the server
stops parsing. A slow consumer slows down the whole chain, all the way back to the file on disk, without a single line
of code for it.

The ``finally`` block is easy to forget and important. If the caller stops early, with a ``break`` or an exception, the
generator is closed and only the ``finally`` block runs. We cancel the call there, so the server frees the parser slot
straight away instead of keeping it until the connection goes away.


Reading Headers
---------------

The URL of a record isn't one of the pre-parsed metadata fields. It's in the ``WARC-Target-URI`` header. Header names
and values come as ``Buffer``\ s, because WARC headers aren't guaranteed to be valid UTF-8, so we decode them
ourselves:

.. literalinclude:: ../../../examples/grpc/node/src/warc.ts
   :language: typescript
   :start-after: // [start-headers]
   :end-before: // [end-headers]


The Command-Line Tool
---------------------

With the module in place, the CLI is mostly argument handling. Node's built-in ``parseArgs`` is enough, and the options
translate directly into a ``ParseWarcConfig``:

.. literalinclude:: ../../../examples/grpc/node/src/cli.ts
   :language: typescript
   :start-after: // [start-args]
   :end-before: // [end-args]

Without ``--titles`` we don't look at payloads at all, so we tell the server not to send them. That turns the stream
into metadata only, which is many times smaller. With ``--titles`` we need the HTML, so we ask for payloads and for
``AUTO_DECODE_ALL``, so that gzip- or brotli-compressed pages arrive decompressed.

The main loop prints each record and reports errors:

.. literalinclude:: ../../../examples/grpc/node/src/cli.ts
   :language: typescript
   :start-after: // [start-main]
   :end-before: // [end-main]

There are two kinds of failure, and they arrive in two different ways. Problems with a record come out of the generator
as ``error`` events. A recoverable one means a record was skipped, a non-recoverable one means the archive is broken
from that point on. Problems with the call itself, like an unreachable server or an exceeded deadline, are thrown as an
exception with a numeric gRPC status ``code``. ``grpc.status`` maps that number back to a name like ``UNAVAILABLE``.

Finally, the title is pulled out of the HTML with a regular expression, which is good enough for a summary, and decoded
with the charset the server found in the HTTP headers:

.. literalinclude:: ../../../examples/grpc/node/src/cli.ts
   :language: typescript
   :start-after: // [start-describe]
   :end-before: // [end-describe]

``TextDecoder`` in Node.js understands the legacy encodings that are everywhere in older crawls, such as
``windows-1252`` and ``gb2312``. Notice that ``contentLength`` is printed as is: it's a string, for the reason we saw
when connecting.


Running It
----------

.. code-block:: console

    $ npm install
    $ node src/cli.ts --types response --titles ../../../test-data/warcfile.warc.gz
    ...
    response  200  text/html                    33402  http://06.live-radsport.ch/fahrerstatistik_801/Anthony_Ravard.html  ", , Fahrerstatistik"
    response  200  text/html                    36537  http://06.live-radsport.ch/tippspiel/stats_140_petzi.html  "Live-Radsport Tippspiel"
    ...
    response  200  text/html                    15496  http://0900-hovenier.nl/gelderland/oosterbeek/  "Hovenier in Oosterbeek nodig?"
    ...
    16 records in 0.04 s

The sample archive is a slice of a real Common Crawl file, spam included, so we're only showing a few lines.
Titles are decoded with the charset from the HTTP headers when the server found one, and as UTF-8 otherwise.

Because the input can be ``-``, the tool also works in a pipe. You can feed it a compressed archive straight from a
download, and the server works out the compression:

.. code-block:: bash

    curl -s https://example.org/crawl/some-file.warc.gz | node src/cli.ts --types response -

When things go wrong, you get a message and exit code 1:

.. code-block:: console

    $ node src/cli.ts --server localhost:59999 ../../../test-data/warcfile.warc.gz
    gRPC UNAVAILABLE: No connection established. Last error: Error: connect ECONNREFUSED 127.0.0.1:59999. ...
    0 records in 0.02 s

    $ echo "not a warc" | node src/cli.ts -
    ! stopped at record at byte 0: Invalid WARC header
    0 records in 0.02 s


Testing Against the Real Server
-------------------------------

The tests in ``test/warc.test.ts`` use Node's built-in test runner and talk to a real server:

.. code-block:: bash

    FASTWARC_SERVER=localhost:50061 npm test

Most of them check the obvious: every compression gives the same 50 records, filters work, payloads arrive intact and
the CLI prints what it should. Two of them check the parts that are easy to get wrong and hard to notice:

* *Stopping early cancels the call.* The test breaks out of the loop after the first record, forty times in a row. The
  server has 32 parser slots by default, so if the ``finally`` block didn't cancel the call, the 33rd round would fail
  with ``RESOURCE_EXHAUSTED``. We checked this by commenting out the ``call.cancel()``. The test fails exactly like
  that.
* *A slow reader slows down the upload.* The test streams a 40 MB archive and consumes the first 1,500 records slowly.
  At that point, a correct client has read only part of the input. If you remove the ``'drain'`` handling, the test
  fails because the whole file has already been read.

Tests like these are the reason to test against a real server instead of a mock. A mock would accept any amount of
data instantly and never run out of slots, so both bugs would pass.


Where to Go From Here
---------------------

* **ParseArchive for small inputs.** For a single record or a small test file, ``client.parseArchive({config,
  archive}, callback)`` is simpler: one request, one response, no stream handling.
* **Deadlines.** ``parseWarc`` accepts a ``deadline`` option. For a long-running service, set one, so that a stalled
  call can't hold a server slot forever.
* **Retries.** ``RESOURCE_EXHAUSTED`` (all slots busy) and ``UNAVAILABLE`` (server restarting) are worth retrying with
  a backoff, as long as you can read the input again from the start.
* **Ahead-of-time code generation.** If you'd rather not load proto files at runtime, tools like ``ts-proto`` or
  ``@bufbuild/protobuf`` generate TypeScript code from them instead. The protocol, and everything in this tutorial about
  flow control and error handling, stays the same.
