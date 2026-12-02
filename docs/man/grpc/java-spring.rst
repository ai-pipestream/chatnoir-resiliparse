.. _grpc-java-spring:

Tutorial: A Text Pipeline in Java and Spring Boot
=================================================

In this tutorial we'll build a small Spring Boot service that turns web archives into text you can actually work with.
You ``POST`` it a WARC file. It streams the file through FastWARC's ``ParseWarc`` call, hands every web page to `Apache
Tika <https://tika.apache.org>`__ to get the plain text out, asks `Apache OpenNLP <https://opennlp.apache.org>`__ which
language that text is in, and writes one line of JSON per page back to you while the upload is still going.

This is the first stage of a lot of real projects, from building a search index to assembling a training corpus, and
it's a good fit for the streaming API: nothing ever holds the whole archive in memory, and a slow analysis step
automatically slows down the parsing instead of piling up records.

.. mermaid::

    flowchart LR
        U([curl]) -- WARC upload --> A[AnalyzeController]
        A --> W[WarcRecordStream]
        W -- archive chunks --> S[(fastwarc-grpc)]
        S -- record events --> W
        W -- one record --> T[Tika: plain text]
        T --> N[OpenNLP: language]
        N -- one JSON line --> U
        T -. slow analysis pauses reading .-> W

The dotted arrow is the part that's easy to get wrong. While Tika and OpenNLP are busy with one page, we don't ask the
server for the next record, and gRPC's flow control carries that pause all the way back to the upload.

Read :ref:`grpc-manual` first if you haven't. This tutorial assumes you know what ``record_start``, ``payload_chunk``
and ``record_end`` are.

The finished project is in ``examples/grpc/java-spring`` in the Resiliparse repository. Every code listing below is
taken from those files.

.. contents:: On this page
   :local:
   :depth: 1


What You Need
-------------

* JDK 21 or newer and Maven 3.9.
* A running ``fastwarc-grpc`` server, see :ref:`grpc-manual`. We'll assume it listens on ``localhost:50061``.
* A clone of the Resiliparse repository. The example compiles the proto files straight out of it and uses its sample
  archives in the tests.

We use Spring Boot 4.2, which comes with gRPC client support built in, Tika 4.2 and OpenNLP 3.0.


Generating the gRPC Classes
---------------------------

gRPC client code is generated from the ``.proto`` files at build time. Spring Boot's parent POM already knows how to
do that with the `protobuf-maven-plugin <https://ascopes.github.io/protobuf-maven-plugin/>`__, including the right
versions of ``protoc`` and the gRPC Java generator. All we have to add is where the proto files are:

.. literalinclude:: ../../../examples/grpc/java-spring/pom.xml
   :language: xml
   :start-at: <plugin>
   :end-at: </plugin>
   :dedent: 6

Pointing at the repository's own ``proto`` directory, rather than a copy, means a change to the service contract shows
up as a compile error here instead of a confusing failure at runtime. If you build your client outside the repository,
copy ``fastwarc-grpc/proto`` into your project and point ``sourceDirectory`` there.

The rest of the POM is ordinary dependencies: ``spring-boot-starter-webmvc`` for the REST side,
``spring-boot-starter-grpc-client`` for gRPC, ``tika-parsers-standard-package`` and ``opennlp-tools``. The OpenNLP
models are published on Maven Central too, as ``opennlp-models-langdetect`` and ``opennlp-models-sentdetect-en``, so
there's nothing to download by hand.

Run ``mvn generate-sources`` once and look in ``target/generated-sources/protobuf``. The proto files don't set a Java
package, so the classes land in ``fastwarc.v1``: ``WarcServiceGrpc`` holds the client stubs, ``WarcServiceOuterClass``
the request and response messages, and ``Warc`` the record metadata.


Connecting to the Server
------------------------

Spring Boot manages gRPC channels for us. A channel is a long-lived connection (or pool of connections) to one server,
and we give ours the name ``fastwarc``:

.. literalinclude:: ../../../examples/grpc/java-spring/src/main/resources/application.yaml
   :language: yaml
   :start-after: # [start-channel]
   :end-before: # [end-channel]

The ``static://`` prefix tells gRPC to connect to exactly that host and port rather than to look the name up in some
service registry. We also raise the maximum response size. gRPC Java rejects messages over 4 MiB by default, and a
batch of records with their payloads can be larger than that. 16 MiB matches the server's own limit.

Then we ask Spring for a stub on that channel:

.. literalinclude:: ../../../examples/grpc/java-spring/src/main/java/org/example/warcpipeline/WarcPipelineApplication.java
   :language: java
   :start-after: // [start-app]
   :end-before: // [end-app]

gRPC Java generates several kinds of stubs for every service. The *blocking* stub is the easiest to use, but it can't
do bidirectional streaming, which is what ``ParseWarc`` needs. So we ask for ``WarcServiceStub``, the asynchronous one,
and Spring registers it as a bean we can inject anywhere.


Talking to ParseWarc
--------------------

All the gRPC-specific work lives in one class, ``WarcRecordStream``. From the outside it is a single blocking method:
give it an ``InputStream`` with an archive and a listener, and it calls the listener once per record.

.. literalinclude:: ../../../examples/grpc/java-spring/src/main/java/org/example/warcpipeline/WarcRecordStream.java
   :language: java
   :start-after: // [start-parse]
   :end-before: // [end-parse]
   :dedent: 4

Inside, things are asynchronous. ``stub.parseWarc(call)`` starts the call and returns at once. From then on gRPC calls
methods on our ``Call`` object whenever something arrives from the server, and we feed the request side ourselves.
``withDeadlineAfter`` gives the whole call an upper time limit, so a call that stalls for whatever reason doesn't hold
one of the server's parser slots forever.

Sending the archive
^^^^^^^^^^^^^^^^^^^

Our ``Call`` class implements ``ClientResponseObserver``, which is a ``StreamObserver`` for responses with one extra
method. ``beforeStart`` runs before the call goes out and hands us the request stream:

.. literalinclude:: ../../../examples/grpc/java-spring/src/main/java/org/example/warcpipeline/WarcRecordStream.java
   :language: java
   :start-after: // [start-before-start]
   :end-before: // [end-before-start]
   :dedent: 8

The request stream is a ``ClientCallStreamObserver``. Apart from sending messages with ``onNext``, it can tell us
whether the connection is ready for more (``isReady()``), and it calls a handler when it becomes ready again. That's
gRPC's flow control, and it's the part people most often skip. If you call ``onNext`` without checking, gRPC accepts
every message and buffers it in memory until the network can take it. With a small test file you'll never notice. With
a gigabyte-sized archive and a busy server, the whole archive ends up on your heap.

So the upload loop waits for readiness before every chunk:

.. literalinclude:: ../../../examples/grpc/java-spring/src/main/java/org/example/warcpipeline/WarcRecordStream.java
   :language: java
   :start-after: // [start-upload]
   :end-before: // [end-upload]
   :dedent: 8

A few details are worth pointing out:

* The config goes first, in its own message. Everything after that is a ``chunk``. How you cut the file into chunks
  doesn't matter to the server; 256 KiB is a reasonable trade-off between the number of messages and their size.
* ``awaitReady`` also gives up when the call is already over. If the server rejects the archive halfway through,
  there's no point in uploading the rest.
* If *we* fail to read the input, we cancel the call with ``requests.cancel(...)``. Without that, the server would sit
  waiting for the rest of an archive that never comes, holding a parser slot until the deadline runs out.
* ``onCompleted()`` at the end is the half-close. It tells the server that the archive is complete, while the response
  side stays open until the server has sent its last record.

The uploading thread is whatever thread called ``parse``, which in our application is a Spring MVC request thread.
gRPC's own threads only run the short ready handler, which does nothing but wake that thread up.

Receiving records
^^^^^^^^^^^^^^^^^

On the response side, gRPC calls ``onNext`` once per message. Because we asked for batching (more on that below), a
message is either a single event or a ``batch`` of them, so we unpack batches first and then handle every event the
same way:

.. literalinclude:: ../../../examples/grpc/java-spring/src/main/java/org/example/warcpipeline/WarcRecordStream.java
   :language: java
   :start-after: // [start-on-next]
   :end-before: // [end-on-next]
   :dedent: 8

This is a small state machine. ``record_start`` opens a record and keeps its metadata, ``payload_chunk`` appends to a
buffer, and ``record_end`` turns the lot into a ``WarcRecord`` and passes it on. The ``aborted`` flag handles the one
awkward case from the error model: when the server reports a non-recoverable error *inside* a record, it still sends a
``record_end`` to close it, and we don't want to pass that half-record on as if it were fine.

Here's the bit that makes the whole pipeline well-behaved. The listener runs synchronously inside ``onNext``, and gRPC
Java doesn't ask the server for the next message until ``onNext`` has returned. If Tika takes a second over a large
PDF, the stream simply pauses for a second. Messages queue up in the HTTP/2 window, then the server stops sending, and
then it stops parsing. Memory stays flat no matter how slow the analysis is. You'd only lose that property by handing
records to another thread pool with an unbounded queue, so don't.

We also cap how much of each payload we buffer (``max-payload-bytes``, 8 MiB by default). WARC files do contain huge
records, such as videos and disk images, and there's no point feeding 2 GiB of video into a text extractor.

Reading headers
^^^^^^^^^^^^^^^

Some information isn't pre-parsed in the metadata and has to come from the header blocks. The URL of a page is in the
``WARC-Target-URI`` header, for example. Header names and values are raw ``bytes``, so we decode them ourselves:

.. literalinclude:: ../../../examples/grpc/java-spring/src/main/java/org/example/warcpipeline/WarcRecord.java
   :language: java
   :start-after: // [start-header-lookup]
   :end-before: // [end-header-lookup]
   :dedent: 4


Choosing What to Parse
----------------------

We only care about web pages, so we tell the server to drop everything else before it ever reaches us:

.. literalinclude:: ../../../examples/grpc/java-spring/src/main/java/org/example/warcpipeline/AnalyzeController.java
   :language: java
   :start-after: // [start-config]
   :end-before: // [end-config]
   :dedent: 4

Filtering on the server saves a lot. A typical crawl archive has a request record and a metadata record for every
response, so two thirds of it would be thrown away on arrival anyway. ``AUTO_DECODE_ALL`` matters too. Many pages
are stored gzip- or brotli-compressed exactly as the web server sent them, and Tika should see the decompressed
HTML, not compressed bytes.


Extracting Text and Language
----------------------------

With complete records in hand, the rest is plain Java. ``TextAnalyzer`` loads the two OpenNLP models from the classpath
once, at startup:

.. literalinclude:: ../../../examples/grpc/java-spring/src/main/java/org/example/warcpipeline/TextAnalyzer.java
   :language: java
   :start-after: // [start-models]
   :end-before: // [end-models]
   :dedent: 4

and then does three things per record:

.. literalinclude:: ../../../examples/grpc/java-spring/src/main/java/org/example/warcpipeline/TextAnalyzer.java
   :language: java
   :start-after: // [start-analyze]
   :end-before: // [end-analyze]
   :dedent: 4

First, Tika turns the payload into text. We pass on the content type and charset the server parsed out of the HTTP
headers as a *hint*. Tika still looks at the bytes itself, but the hint helps with old pages in encodings like
``windows-1252`` or ``gb2312`` that are hard to guess. Second, OpenNLP's language detector looks at the first 10,000
characters and returns an ISO 639-3 code such as ``eng``, ``deu`` or ``rus``, with a confidence. Third, for English
text, the sentence detector splits the text into sentences. We only ship the English sentence model to keep the
example small; OpenNLP publishes sentence models for 35 other languages on Maven Central, and you'd pick one based on the
detected language.

Both OpenNLP classes are the ``ThreadSafe...`` variants, because gRPC may call us from different threads for different
uploads.


Streaming the Results
---------------------

The REST endpoint ties it all together:

.. literalinclude:: ../../../examples/grpc/java-spring/src/main/java/org/example/warcpipeline/AnalyzeController.java
   :language: java
   :start-after: // [start-endpoint]
   :end-before: // [end-endpoint]
   :dedent: 4

``StreamingResponseBody`` lets us write the response while the request is still being read. We write one JSON object
per line (`NDJSON <https://github.com/ndjson/ndjson-spec>`__) and flush after each, so a client sees the first pages
within moments of starting a large upload.

Notice where errors go. A page that Tika can't read becomes an error line and the stream moves on. A ``record_error``
from the server becomes an error line, too, and if it was non-recoverable the server ends the stream right after it.
A failure of the gRPC call itself surfaces as a ``StatusRuntimeException`` from ``parse``. By then we have already sent
an HTTP 200 and maybe hundreds of lines, so the only honest thing left to do is to write a final error line. A client of
this service has to check the last line, which is the price of streaming.


Trying It Out
-------------

Start the server in one terminal and the application in another:

.. code-block:: bash

    # in the repository root
    ./target/release/fastwarc-grpc

    # in examples/grpc/java-spring
    mvn spring-boot:run

Then send it one of the sample archives from the repository. Here are two of the lines that come back:

.. code-block:: console

    $ curl -s -H 'Content-Type: application/octet-stream' \
        --data-binary @test-data/warcfile.warc.gz localhost:8080/analyze
    {"uri":"http://0900-hovenier.nl/gelderland/oosterbeek/","httpStatus":200,"contentType":"text/html; charset=UTF-8","title":"Hovenier in Oosterbeek nodig?","language":"nld","languageConfidence":0.9995652974050317,"characters":1306,"truncated":false}
    {"uri":"http://06.live-radsport.ch/fahrerstatistik_801/Anthony_Ravard.html","httpStatus":200,"contentType":"application/xhtml+xml; charset=windows-1252","title":", , Fahrerstatistik","language":"deu","languageConfidence":0.9511542214688385,"characters":2333,"truncated":false}

You get 16 lines, one for each HTTP response in the archive. The sample is a slice of a real Common Crawl archive, so
expect a fair amount of spam in it. OpenNLP recognises the Dutch and the German page, and Tika worked out on its own
that the German one is encoded in ``windows-1252``, since its HTTP headers don't say.

If the server isn't running, the call fails and you get a single error line instead:

.. code-block:: console

    {"error":"gRPC UNAVAILABLE: io exception","recoverable":false}

Large archives work the same way. Upload memory is bounded by flow control, and the heap only ever holds the record
currently being analysed. In our test, a 40 MB archive with 4,800 pages streamed through a JVM with ``-Xmx512m``
without trouble.


Testing Against the Real Server
-------------------------------

The tests in ``src/test`` start the application on a random port, post the sample archives to it and check what comes
back. They talk to a real ``fastwarc-grpc`` server rather than a mock, which is why they're named ``*IT`` and run with
``mvn verify`` instead of ``mvn test``:

.. code-block:: bash

    # server running on localhost:50061, or set FASTWARC_TARGET=static://host:port
    mvn verify

One test sends the same archive uncompressed, gzip-, Zstandard- and LZ4-compressed and expects the same 16 pages each
time. Another checks that the Dutch and German pages come out in the right language. A third sends something that
isn't a WARC file and expects a single non-recoverable error line. Mocking the server would have been quicker to write,
but it would only test our idea of what the server does, and the point of an example like this is to test what it
actually does.


Where to Go From Here
---------------------

* **Retries.** ``RESOURCE_EXHAUSTED`` means all parser slots are taken, and ``UNAVAILABLE`` usually means the server is
  restarting. Both are worth retrying with a backoff, but only before you've started writing the response.
* **TLS.** Put the server behind a TLS-terminating proxy and configure an SSL bundle on the channel
  (``spring.grpc.client.channel.fastwarc.ssl.bundle``).
* **More languages.** Add ``opennlp-models-sentdetect-de`` and friends and pick the sentence model from the detected
  language.
* **Files already on the server.** If the archives live next to the gRPC server, enable local files there and set
  ``archive_path`` in the config instead of uploading. Note that the server then finishes without waiting for your
  half-close, so the upload loop has nothing to do.
