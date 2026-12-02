.. _grpc-go:

Tutorial: Indexing WARC Files in Go
===================================

A WARC file on its own is just a long sequence of records. To find the capture of a particular URL, a replay tool such
as `pywb <https://github.com/webrecorder/pywb>`__ or an archive's own lookup service needs an *index* that says where
in which file each capture lives. The usual format for that is CDXJ, one line per capture:

.. code-block:: text

    nl,0900-hovenier)/gelderland/oosterbeek/ 20200808180209 {"digest":"AG6ZHIM4D2EBJ73SLIQAAGSACKXF3ZN2","filename":"warcfile.warc.gz","length":"5831","mime":"text/html","offset":"125552","status":"200","url":"http://0900-hovenier.nl/gelderland/oosterbeek/"}

The line starts with the URL in a sortable form, then the capture time, then a JSON block. The ``offset`` and
``length`` fields are what make it useful. Seek to byte 125,552 of ``warcfile.warc.gz``, read 5,831 bytes, decompress
them, and you have exactly that one record, without touching the rest of the file.

In this tutorial we'll write ``warc-cdxj``, a Go program that builds such an index with the FastWARC gRPC service.
Go is a common language for this kind of crawl and archive tooling, and the job suits the streaming API well: we only
need the metadata of each record, so the server can skip the payloads, and a gigabyte-sized file turns into a few
hundred kilobytes of responses.

Read :ref:`grpc-manual` first if you haven't. This tutorial assumes you know what ``record_start``, ``payload_chunk``
and ``record_end`` are.

The finished project is in ``examples/grpc/go`` in the Resiliparse repository. Every code listing below is taken from
those files.

.. contents:: On this page
   :local:
   :depth: 1


What You Need
-------------

* Go 1.26 or newer. The gRPC module requires it, and if your Go is older, the ``go`` command downloads the right
  toolchain by itself the first time you build.
* A running ``fastwarc-grpc`` server on ``localhost:50061``, see :ref:`grpc-manual`.
* A clone of the Resiliparse repository, for the proto files and sample archives.


Generating the Go Code
----------------------

Go is the one language in these tutorials where it's normal to commit generated code. A Go module should build with
nothing but ``go build``, so we generate the client once and check it in. The usual way to record how to regenerate it
is a ``go:generate`` comment:

.. literalinclude:: ../../../examples/grpc/go/internal/fastwarcpb/generate.go
   :language: go
   :tab-width: 4

That command line is long because of one detail. ``protoc-gen-go`` needs to know which Go package each proto file
belongs to, and normally the proto file says so with an ``option go_package``. FastWARC's proto files are meant for
every language and don't carry Go-specific options, so we supply the mapping from outside with ``M`` flags:
``Mfastwarc/v1/warc.proto=example.com/warc-cdxj/internal/fastwarcpb`` means "put the code for this file in that
package". Both files need the mapping, and both plugins need it, which is how one flag turns into four.

To regenerate, install ``protoc``, then the two plugins, and run ``go generate``:

.. code-block:: bash

    go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
    go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
    go generate ./...

``warc.pb.go`` and ``warc_service.pb.go`` contain the message types, and ``warc_service_grpc.pb.go`` the client. Putting
them under ``internal/`` keeps other modules from importing them, which is fitting for a program rather than a
library.


How the Index Is Built
----------------------

The plan needs one idea, and everything else follows from it. The server tells us where each record *starts*, in
``metadata.stream_pos``. It doesn't tell us where a record ends, but a record ends exactly where the next one starts.
So we keep the last indexable record "pending", and when the next record start arrives, its position closes the
pending one. The very last record ends where the file ends.

.. mermaid::

    flowchart LR
        R1["request<br/>stream_pos 125082"] --> R2["response<br/>stream_pos 125552"]
        R2 --> R3["metadata<br/>stream_pos 131383"]
        R3 --> R4["request<br/>stream_pos 131808"]

These are the records around the Dutch capture from the top of this page. We index only the response, but the
metadata record after it is what tells us its length: 131,383 - 125,552 = 5,831 bytes.

Because ``stream_pos`` counts bytes of what *we* sent, for a gzip file it's a position in the compressed file. That's
precisely what an index needs. WARC files are compressed record by record, each record in its own gzip member, so
the range from one ``stream_pos`` to the next is one self-contained gzip member that can be decompressed on its own.

The consequence is that we have to see *every* record, not just the ones we index. If we let the server filter out
request and metadata records, we'd lose the boundaries between them. So the config asks for all records but no
payloads:

.. literalinclude:: ../../../examples/grpc/go/index.go
   :language: go
   :start-after: // [start-config]
   :end-before: // [end-config]
   :tab-width: 4

Headers stay on, because the target URL and the payload digest are in the WARC headers. A large ``response_batch_size``
packs many small metadata events into each message.


Sending and Receiving at the Same Time
--------------------------------------

``Index`` starts the call and splits the work between two goroutines:

.. mermaid::

    flowchart LR
        F[(archive file)] --> UP[upload goroutine]
        UP -- "Send: config, then chunks, then CloseSend" --> S[(fastwarc-grpc)]
        S -- "Recv: record events" --> RX["Index (receiving loop)"]
        RX --> E[index entries]
        UP -. "cancel() if reading the file fails" .-> S


.. literalinclude:: ../../../examples/grpc/go/index.go
   :language: go
   :start-after: // [start-index]
   :end-before: // [end-index]
   :tab-width: 4

A gRPC-Go stream may be used by two goroutines at once, as long as only one of them calls ``Send`` and only one calls
``Recv``. That's the shape we want: one goroutine pushes the file up while the other reads results as they come back.
Doing both in a single goroutine, sending everything first and reading afterwards, deadlocks on any file large enough
to fill the flow-control windows in both directions. The server can't send more until we read, and it won't read more
until it can send.

The context does two jobs. ``defer cancel()`` guarantees the call is cancelled however ``Index`` returns, which also
unblocks the upload goroutine if it's stuck in ``Send``. And the upload goroutine cancels it itself when it can't read
the input, because otherwise the server would wait for the rest of the archive indefinitely while holding one of its
parser slots.

The upload
^^^^^^^^^^

.. literalinclude:: ../../../examples/grpc/go/index.go
   :language: go
   :start-after: // [start-upload]
   :end-before: // [end-upload]
   :tab-width: 4

In Go, flow control is the easiest of all our languages: ``Send`` simply blocks until gRPC's window has room. A slow
server slows the loop down, and memory use stays at one buffer.

Look at what happens when ``Send`` fails. gRPC-Go returns ``io.EOF`` from ``Send`` once the call is over, and the real
reason, such as a fatal error in the archive, is only available from ``Recv``. So the upload just stops quietly and
leaves the explaining to the receiving side. ``CloseSend`` at the end is the half-close: it tells the server the archive
is complete.

We also count the bytes we send. That count is the file size, which we need for the length of the last record, and it
works for input we can't ``Stat``, such as a pipe.

The receiving loop
^^^^^^^^^^^^^^^^^^

.. literalinclude:: ../../../examples/grpc/go/index.go
   :language: go
   :start-after: // [start-receive]
   :end-before: // [end-receive]
   :tab-width: 4

``Recv`` returns ``io.EOF`` when the server has finished normally, and any other error when the call failed. Each
message is either one event or a ``batch``, and a type switch on ``GetKind()`` picks the event apart. That's how
gRPC-Go represents a protobuf ``oneof``: an interface with one wrapper type per member.

``boundary`` implements the plan from above. A recoverable ``record_error`` counts as a boundary too, because the
record the server couldn't parse still occupies bytes in the file. Forget that, and the record in front of it would
claim the broken one's bytes as its own. A non-recoverable error means the file is broken from that point on, and an
index of half a file is worse than none, so we fail.

Building an entry
^^^^^^^^^^^^^^^^^

.. literalinclude:: ../../../examples/grpc/go/index.go
   :language: go
   :start-after: // [start-entry]
   :end-before: // [end-entry]
   :tab-width: 4

Most of what we need is in the parsed metadata: the date, the HTTP content type and the HTTP status line. The URL and
the digest come from the WARC headers, which arrive as raw bytes. Converting them with ``string(...)`` is safe in Go
whatever the bytes are, because Go strings may hold arbitrary bytes.


Writing the CDXJ File
---------------------

.. literalinclude:: ../../../examples/grpc/go/cdxj.go
   :language: go
   :start-after: // [start-cdxj]
   :end-before: // [end-cdxj]
   :tab-width: 4

The first field is the URL in SURT form ("Sort-friendly URI Reordering Transform"). ``http://www.example.com/page``
becomes ``com,example)/page``. With the host reversed, all pages of a site and of its subdomains sort next to each
other, which is what makes binary search by URL prefix possible. The example's ``SURT`` function handles ordinary
URLs. Real indexers also canonicalise some odder cases, which doesn't matter for learning the idea.

We sort in memory, which is fine for one WARC file. For a whole crawl, write unsorted lines and sort them with
``sort`` (``LC_ALL=C sort``, so the order is by byte) or merge per-file indexes.


Trying It Out
-------------

.. code-block:: console

    $ go build -o warc-cdxj .
    $ ./warc-cdxj ../../../test-data/warcfile.warc.gz > warcfile.cdxj
    $ grep -c . warcfile.cdxj
    16

Let's check that the index tells the truth. Take the line for ``http://0900-hovenier.nl/gelderland/oosterbeek/`` from the top of this page,
cut out the bytes it points to, and decompress them:

.. code-block:: console

    $ tail -c +125553 ../../../test-data/warcfile.warc.gz | head -c 5831 | gunzip | head -4
    WARC/1.0
    WARC-Type: response
    WARC-Date: 2020-08-08T18:02:09Z
    WARC-Record-ID: <urn:uuid:2be52b4e-8dbf-4d7e-8050-990fcfdeab0b>

(``tail -c +N`` counts from 1, hence 125,553 for offset 125,552.) That's the record, and ``gunzip`` doesn't complain about
trailing garbage, so the length is right as well.

Indexing is quick because the server only sends metadata. In our test, 300 concatenated copies of the sample, about
40 MB with 4,800 indexed captures, took under half a second.

Errors come out as you'd expect:

.. code-block:: console

    $ ./warc-cdxj -server localhost:1 ../../../test-data/warcfile.warc.gz
    warc-cdxj: rpc error: code = Unavailable desc = connection error: ...
    $ echo junk > junk.warc && ./warc-cdxj junk.warc
    warc-cdxj: archive is broken at byte 0: Invalid WARC header


Testing Against the Real Server
-------------------------------

The tests run with the standard Go tooling and need the server:

.. code-block:: bash

    FASTWARC_SERVER=localhost:50061 go test ./...

An indexer is only as good as its offsets, so the main tests check every entry against the file itself. For the gzip
file, each ``offset``/``length`` range must be exactly one complete gzip member holding a ``response`` record for the
right URL, and the next byte after it must start another member. For the uncompressed file, each range must start with
``WARC/1.`` and end where the next record starts. Another test indexes the same archive uncompressed, gzip-, Zstandard-
and LZ4-compressed and expects the same captures each time.

``TestInputErrorCancelsTheCall`` feeds the indexer a reader that fails halfway, like a dropped download. It expects the
download error back, and quickly. We checked it by removing the ``cancel()`` from the upload goroutine: the test then
hangs until its 10-second deadline and fails, which is exactly the stuck parser slot this code is there to prevent.


Where to Go From Here
---------------------

* **Many files at once.** Index a directory with a pool of goroutines, one call each. Keep the pool smaller than the
  server's parser limit (32 by default), or be ready to retry ``RESOURCE_EXHAUSTED``.
* **Files on the server.** If the WARCs live next to the gRPC server, start it with local files enabled and set
  ``ArchivePath`` in the config instead of uploading. You'd then take the file size from the server side, since you
  aren't counting sent bytes any more.
* **Revisit records.** Deduplicating crawlers write ``revisit`` records that point to an earlier capture. They're
  indexed with the mime type ``warc/revisit``, and a replay tool follows them through the digest.
