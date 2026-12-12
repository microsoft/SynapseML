// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.io.http

import com.microsoft.azure.synapse.ml.core.test.base.TestBase
import org.apache.http.client.methods.HttpGet
import org.apache.spark.{TaskContextTestSupport, TaskKilledException}
import org.scalatest.concurrent.Eventually.{eventually, timeout}
import org.scalatest.time.{Seconds, Span}

import java.util.concurrent.{Callable, CancellationException, CopyOnWriteArrayList, CountDownLatch, Delayed, Executors,
  FutureTask, LinkedBlockingQueue, ScheduledExecutorService, ScheduledFuture, ScheduledThreadPoolExecutor, Semaphore,
  TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}
import scala.collection.JavaConverters._
import scala.concurrent.ExecutionContext
import scala.concurrent.duration._

class VerifyClients extends TestBase {

  // Test SingleThreadedClient
  private class TestSingleThreadedClient extends SingleThreadedClient {
    override protected type Client = Unit
    override protected type ResponseType = String
    override protected type RequestType = String
    override protected val internalClient: Client = ()

    override protected def sendRequestWithContext(
        request: RequestWithContext): ResponseWithContext = {
      request.request match {
        case Some(req) => ResponseWithContext(Some(s"response-$req"), request.context)
        case None => ResponseWithContext(None, request.context)
      }
    }
  }

  test("SingleThreadedClient processes requests sequentially") {
    val client = new TestSingleThreadedClient
    val requests = Iterator(
      client.RequestWithContext(Some("a"), Some("ctx-a")),
      client.RequestWithContext(Some("b"), Some("ctx-b")),
      client.RequestWithContext(Some("c"), Some("ctx-c"))
    )

    val responses = client.sendRequestsWithContext(requests).toList
    assert(responses.length === 3)
    assert(responses(0).response === Some("response-a"))
    assert(responses(0).context === Some("ctx-a"))
    assert(responses(1).response === Some("response-b"))
    assert(responses(2).response === Some("response-c"))
  }

  test("SingleThreadedClient handles empty requests") {
    val client = new TestSingleThreadedClient
    val requests = Iterator(
      client.RequestWithContext(None, Some("ctx"))
    )

    val responses = client.sendRequestsWithContext(requests).toList
    assert(responses.length === 1)
    assert(responses.head.response === None)
    assert(responses.head.context === Some("ctx"))
  }

  test("SingleThreadedClient handles empty iterator") {
    val client = new TestSingleThreadedClient
    val requests = Iterator.empty.asInstanceOf[Iterator[client.RequestWithContext]]
    val responses = client.sendRequestsWithContext(requests).toList
    assert(responses.isEmpty)
  }

  // Test AsyncClient
  private class TestAsyncClient(conc: Int, to: Duration)
                               (implicit ec: ExecutionContext)
    extends AsyncClient(conc, to) {

    override protected type Client = Unit
    override protected type ResponseType = String
    override protected type RequestType = String
    override protected val internalClient: Client = ()

    override protected def sendRequestWithContext(
        request: RequestWithContext): ResponseWithContext = {
      request.request match {
        case Some(req) =>
          // Simulate some work
          Thread.sleep(10)
          ResponseWithContext(Some(s"async-$req"), request.context)
        case None =>
          ResponseWithContext(None, request.context)
      }
    }
  }

  test("AsyncClient processes requests concurrently") {
    implicit val ec: ExecutionContext = ExecutionContext.global
    val client = new TestAsyncClient(4, 30.seconds)

    val requests = Iterator(
      client.RequestWithContext(Some("1"), None),
      client.RequestWithContext(Some("2"), None),
      client.RequestWithContext(Some("3"), None),
      client.RequestWithContext(Some("4"), None)
    )

    val responses = client.sendRequestsWithContext(requests).toList
    assert(responses.length === 4)
    assert(responses.map(_.response).forall(_.isDefined))
    assert(responses.flatMap(_.response).toSet === Set("async-1", "async-2", "async-3", "async-4"))
  }

  test("AsyncClient preserves context") {
    implicit val ec: ExecutionContext = ExecutionContext.global
    val client = new TestAsyncClient(2, 30.seconds)

    val requests = Iterator(
      client.RequestWithContext(Some("a"), Some("context-a")),
      client.RequestWithContext(Some("b"), Some("context-b"))
    )

    val responses = client.sendRequestsWithContext(requests).toList
    assert(responses.length === 2)
    // Note: order may vary due to concurrency, but contexts should match requests
    responses.foreach { resp =>
      resp.response match {
        case Some("async-a") => assert(resp.context === Some("context-a"))
        case Some("async-b") => assert(resp.context === Some("context-b"))
        case _ => fail("Unexpected response")
      }
    }
  }

  test("AsyncClient handles empty requests") {
    implicit val ec: ExecutionContext = ExecutionContext.global
    val client = new TestAsyncClient(2, 30.seconds)

    val requests = Iterator(
      client.RequestWithContext(None, Some("ctx"))
    )

    val responses = client.sendRequestsWithContext(requests).toList
    assert(responses.length === 1)
    assert(responses.head.response === None)
  }

  test("AsyncClient respects concurrency parameter") {
    implicit val ec: ExecutionContext = ExecutionContext.global
    val client = new TestAsyncClient(2, 30.seconds)
    assert(client.concurrency === 2)
  }

  test("AsyncClient respects timeout parameter") {
    implicit val ec: ExecutionContext = ExecutionContext.global
    val client = new TestAsyncClient(2, 45.seconds)
    assert(client.timeout === 45.seconds)
  }

  test("bounded workers propagate their Spark owner to asynchronous requests") {
    implicit val ec: ExecutionContext = ExecutionContext.global
    val context = new TaskContextTestSupport.ControlledContext(() => ())
    val client = new TestAsyncClient(1, 5.seconds) {
      override protected def sendRequestWithContext(request: RequestWithContext): ResponseWithContext = {
        assert(RequestCancellation.current.task.contains(context))
        super.sendRequestWithContext(request)
      }
    }
    val results = TaskContextTestSupport.withContext(context) {
      CancellableRequests.map(Iterator.single("a"), 1, 5.seconds) { value =>
        client.sendRequestsWithContext(Iterator(client.RequestWithContext(Some(value), None))).next().response
      }
    }
    try assert(results.next().contains("async-a")) finally {
      results.close()
      context.complete()
    }
  }

  test("deferred async requests cannot start after their bounded owner closes without a Spark task") {
    implicit val ec: ExecutionContext = ExecutionContext.global
    val started = new AtomicBoolean(false)
    val pulled = new AtomicBoolean(false)
    val client = new TestAsyncClient(1, 5.seconds) {
      override protected def sendRequestWithContext(request: RequestWithContext): ResponseWithContext = {
        started.set(true)
        super.sendRequestWithContext(request)
      }
    }
    val results = CancellableRequests.map(Iterator.single("a"), 1, 5.seconds) { value =>
      client.sendRequestsWithContext(Iterator.single(value).map { v =>
        pulled.set(true)
        client.RequestWithContext(Some(v), None)
      })
    }
    val deferred = try results.next() finally results.close()
    intercept[CancellationException](deferred.hasNext)
    intercept[CancellationException](deferred.next())
    assert(!pulled.get() && !started.get())
  }

  test("cleanup preserves the original failure even when signalling throws the same exception") {
    val failure = new IllegalStateException("iterator and cancellation failure")
    val handle = new FutureTask[Unit](new Callable[Unit] { def call(): Unit = () }) with ScheduledFuture[Unit] {
      override def getDelay(unit: TimeUnit): Long = 0L
      override def compareTo(other: Delayed): Int = 0
      override def cancel(interrupt: Boolean): Boolean = throw failure
    }
    val owner = new RequestCancellation(None) {
      override def watch(executor: ScheduledExecutorService, initialDelayMs: Long, pollMs: Long)
                        (onCancel: => Unit): Option[ScheduledFuture[_]] = Some(handle)
    }
    val input: Iterator[Int] = Iterator.single(1).map(_ => throw failure)
    val bounded = RequestCancellation.withOwner(owner)(CancellableRequests.map(input, 1, 5.seconds)(identity))
    try assert(intercept[IllegalStateException](bounded.next()) eq failure) finally bounded.close()
    assert(failure.getSuppressed.isEmpty)
  }

  test("abort thread startup failure is reported after signalling child scopes") {
    val exhaustion = new OutOfMemoryError("synthetic native thread startup failure")
    val registered = new CountDownLatch(1)
    val childStarted = new CountDownLatch(1)
    val childInterrupted = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val outer = CancellableRequests.mapWithAbortStarter(Iterator(1, 2), 2, 15.seconds, _ => throw exhaustion) { i =>
      if (i == 2) CancellableRequests.withRequest(new HttpGet("https://unused.invalid")) {
        registered.countDown()
        release.await()
      }
      CancellableRequests.map(Iterator.single(i), 1, 15.seconds) { _ =>
        childStarted.countDown()
        try release.await() catch { case _: InterruptedException => childInterrupted.countDown() }
      }
    }
    try {
      val child = outer.next()
      assert(child.hasNext && childStarted.await(5, TimeUnit.SECONDS) && registered.await(5, TimeUnit.SECONDS))
      val failure = intercept[OutOfMemoryError](outer.close())
      assert(failure eq exhaustion)
      assert(failure.getSuppressed.isEmpty && childInterrupted.getCount == 0L)
    } finally {
      release.countDown()
      try outer.close() catch {
        case error: OutOfMemoryError if (error eq exhaustion) && error.getSuppressed.isEmpty => ()
      }
    }
  }

  test("fatal abort startup failure preserves both iterator and earlier cleanup errors") {
    val exhaustion = new OutOfMemoryError("synthetic native thread startup failure")
    val iteratorFailure = new IllegalStateException("synthetic iterator failure")
    val watchFailure = new IllegalStateException("synthetic watch failure")
    val registered = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val handle = new FutureTask[Unit](new Callable[Unit] { def call(): Unit = () }) with ScheduledFuture[Unit] {
      override def getDelay(unit: TimeUnit): Long = 0L
      override def compareTo(other: Delayed): Int = 0
      override def cancel(interrupt: Boolean): Boolean = throw watchFailure
    }
    val owner = new RequestCancellation(None) {
      override def watch(executor: ScheduledExecutorService, initialDelayMs: Long, pollMs: Long)
                        (onCancel: => Unit): Option[ScheduledFuture[_]] = Some(handle)
    }
    val pending = RequestCancellation.withOwner(owner) {
      CancellableRequests.mapWithAbortStarter(Iterator(1, 2), 2, 15.seconds, _ => throw exhaustion) { i =>
        if (i == 1) {
          assert(registered.await(5, TimeUnit.SECONDS))
          throw iteratorFailure
        } else CancellableRequests.withRequest(new HttpGet("https://unused.invalid")) {
          registered.countDown()
          release.await()
        }
      }
    }
    try {
      val thrown = intercept[OutOfMemoryError](pending.next())
      assert(thrown eq exhaustion)
      assert(thrown.getSuppressed.toSeq.contains(iteratorFailure))
      assert(thrown.getSuppressed.toSeq.contains(watchFailure))
    } finally {
      release.countDown()
      pending.close()
    }
  }

  test("prefetched async requests queued before close cannot start after close returns") {
    implicit val ec: ExecutionContext = ExecutionContext.global
    val queued = new LinkedBlockingQueue[Runnable]()
    val calls = new AtomicBoolean(false)
    val client = new TestAsyncClient(2, 15.seconds) {
      override private[http] val workerContext: ExecutionContext = ExecutionContext.fromExecutor(r => queued.add(r))
      override protected def sendRequestWithContext(request: RequestWithContext): ResponseWithContext = {
        calls.set(true)
        super.sendRequestWithContext(request)
      }
    }
    val scope = CancellableRequests.map(Iterator.single(1), 1, 15.seconds)(_ => RequestCancellation.current)
    try {
      val owner = scope.next()
      val responses = scala.concurrent.Future {
        RequestCancellation.withOwner(owner) {
          val input = Iterator("a", "b").map(s => client.RequestWithContext(Some(s), None))
          client.sendRequestsWithContext(input).next()
        }
      }
      val prefetched = Seq.fill(2)(Option(queued.poll(5, TimeUnit.SECONDS)).getOrElse(fail("Missing queued worker")))
      scope.close()
      prefetched.foreach(_.run())
      assert(intercept[CancellationException](scala.concurrent.Await.result(responses, 5.seconds))
        .getMessage.contains("scope is closed"))
      assert(!calls.get())
    } finally scope.close()
  }

  test("a cancellation watch stops polling before delivering the callback") {
    val context = new TaskContextTestSupport.ControlledContext(() => ())
    context.complete()
    val scheduler = Executors.newSingleThreadScheduledExecutor()
    val observed = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    try {
      val watch = new RequestCancellation(Some(context)).watch(scheduler, 0, 1) {
        observed.countDown()
        release.await()
      }.get
      assert(observed.await(5, TimeUnit.SECONDS))
      assert(watch.isCancelled)
    } finally {
      release.countDown()
      scheduler.shutdown()
    }
  }

  test("a watch registered inline delivers exactly once on subsequent ticks") {
    val task = new TaskContextTestSupport.ControlledContext(() => ())
    task.complete()
    val tick = new AtomicReference[Runnable]()
    val calls = new AtomicInteger()
    val scheduler = new ScheduledThreadPoolExecutor(1) {
      override def scheduleWithFixedDelay(r: Runnable, initial: Long, delay: Long,
                                          unit: TimeUnit): ScheduledFuture[_] = {
        tick.set(r)
        r.run()
        super.scheduleWithFixedDelay(r, 1, 1, TimeUnit.DAYS)
      }
    }
    try {
      val watch = new RequestCancellation(Some(task)).watch(scheduler, 0, 1) { calls.incrementAndGet(); () }.get
      assert(calls.get() == 0)
      tick.get().run()
      tick.get().run()
      assert(watch.isCancelled && calls.get() == 1)
    } finally scheduler.shutdownNow()
  }

  test("async traversal without a bounded scope observes Spark completion and preserves worker interruption") {
    implicit val ec: ExecutionContext = ExecutionContext.global
    val client = new TestAsyncClient(1, 5.seconds) {
      override protected def sendRequestWithContext(request: RequestWithContext): ResponseWithContext =
        throw new InterruptedException("test worker interrupted")
    }
    val task = new TaskContextTestSupport.ControlledContext(() => ())
    def input: Iterator[client.RequestWithContext] = Iterator.single(client.RequestWithContext(Some("a"), None))
    val deferred = TaskContextTestSupport.withContext(task)(client.sendRequestsWithContext(input))
    task.complete()
    assert(intercept[CancellationException](deferred.hasNext).getMessage.contains("task has completed"))
    val killed = new TaskContextTestSupport.ControlledContext(() => ())
    val cancelled = TaskContextTestSupport.withContext(killed)(client.sendRequestsWithContext(input))
    killed.interrupt()
    assert(intercept[CancellationException](cancelled.next()).getMessage == "Synthetic task cancellation")
    assert(intercept[CancellationException](client.sendRequestsWithContext(input).next())
      .getCause.isInstanceOf[InterruptedException])
  }

  test("closing a bounded scope aborts a request registered on an async worker") {
    implicit val ec: ExecutionContext = ExecutionContext.global
    val registered = new CountDownLatch(1)
    val aborted = new CountDownLatch(1)
    val http = new HttpGet("https://unused.invalid") {
      override def abort(): Unit = aborted.countDown()
    }
    val client = new TestAsyncClient(1, 10.seconds) {
      override protected def sendRequestWithContext(request: RequestWithContext): ResponseWithContext = {
        CancellableRequests.withRequest(http) {
          registered.countDown()
          assert(aborted.await(10, TimeUnit.SECONDS))
          ResponseWithContext(None, request.context)
        }
      }
    }
    val pending = CancellableRequests.map(Iterator.single("a"), 1, 10.seconds) { value =>
      client.sendRequestsWithContext(Iterator.single(client.RequestWithContext(Some(value), None))).next()
    }
    try {
      assert(pending.hasNext && registered.await(5, TimeUnit.SECONDS))
      pending.close()
      assert(aborted.getCount == 0)
    } finally {
      aborted.countDown()
      pending.close()
    }
  }

  test("closing a scope reports an inherited async handler still running at the shared deadline") {
    implicit val ec: ExecutionContext = ExecutionContext.global
    val started = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val finished = new CountDownLatch(1)
    val client = new TestAsyncClient(1, 30.seconds) {
      override protected def sendRequestWithContext(request: RequestWithContext): ResponseWithContext = {
        started.countDown()
        try {
          release.await()
          ResponseWithContext(None, request.context)
        } finally finished.countDown()
      }
    }
    val pending = CancellableRequests.mapWithAbortStarter(Iterator.single("a"), 1, 30.seconds,
      _.start(), 250.millis) { value =>
      client.sendRequestsWithContext(Iterator.single(client.RequestWithContext(Some(value), None))).next()
    }
    try {
      assert(pending.hasNext && started.await(5, TimeUnit.SECONDS))
      val error = intercept[IllegalStateException](pending.close())
      assert(error.getMessage.contains("Asynchronous HTTP request workers did not stop (1 outstanding)"))
    } finally {
      release.countDown()
      pending.close()
      assert(finished.await(5, TimeUnit.SECONDS))
    }
  }

  test("propagated owners restore the outer scope after failure and do not leak to subsequent work") {
    val context = new TaskContextTestSupport.ControlledContext(() => ())
    val outer = new RequestCancellation(Some(context))
    val inner = new RequestCancellation(None)
    TaskContextTestSupport.withContext(context) {
      RequestCancellation.withOwner(outer) {
        intercept[IllegalStateException] {
          RequestCancellation.withOwner(inner) {
            assert(RequestCancellation.current eq inner)
            throw new IllegalStateException("test failure")
          }
        }
        assert(RequestCancellation.current eq outer)
      }
      context.complete()
      assert(RequestCancellation.isCancelled)
      RequestCancellation.withOwner(inner) {
        assert(!RequestCancellation.isCancelled && RequestCancellation.current.task.isEmpty)
      }
      intercept[CancellationException](CancellableRequests.check())
      assert(!(RequestCancellation.current eq outer))
    }
  }

  test("a nested bounded iterator retains the inherited Spark kill reason") {
    val context = new TaskContextTestSupport.ControlledContext(() => ())
    val outer = TaskContextTestSupport.withContext(context) {
      CancellableRequests.map(Iterator.single("a"), 1, 5.seconds) { value =>
        CancellableRequests.map(Iterator.single(value), 1, 5.seconds)(identity)
      }
    }
    try {
      val inner = outer.next()
      try {
        context.interrupt()
        val error = TaskContextTestSupport.withContext(context) {
          intercept[TaskKilledException](inner.next())
        }
        assert(error.reason == "Synthetic task cancellation")
      } finally inner.close()
    } finally {
      try outer.close() finally context.complete()
    }
  }

  test("closing a taskless outer scope aborts a request owned by a deferred inner scope") {
    val registered = new CountDownLatch(1)
    val finished = new AtomicBoolean(false)
    val release = new Semaphore(0)
    val http = new HttpGet("https://unused.invalid") {
      override def abort(): Unit = release.release()
    }
    val outer = CancellableRequests.map(Iterator.single("a"), 1, 10.seconds) { value =>
      CancellableRequests.map(Iterator.single(value), 1, 10.seconds) { _ =>
        CancellableRequests.withRequest(http) {
          registered.countDown()
          release.acquireUninterruptibly()
          finished.set(true)
        }
      }
    }
    try {
      val inner = outer.next()
      try {
        assert(inner.hasNext && registered.await(5, TimeUnit.SECONDS))
        outer.close()
        assert(finished.get())
      } finally {
        release.release()
        inner.close()
      }
    } finally outer.close()
  }

  test("outer close reports uncooperative child workers within one shared drain budget") {
    val started = new CountDownLatch(2)
    val signalled = new CountDownLatch(2)
    val release = new Semaphore(0)
    val workers = new CopyOnWriteArrayList[Thread]()
    val outer = CancellableRequests.mapWithAbortStarter(Iterator(1, 2), 2, 15.seconds,
      _.start(), 2.seconds) { value =>
      CancellableRequests.map(Iterator.single(value), 1, 15.seconds) { _ =>
        workers.add(Thread.currentThread())
        started.countDown()
        try release.acquire() catch {
          case _: InterruptedException =>
            signalled.countDown()
            release.acquireUninterruptibly()
        }
      }
    }
    try {
      val children = Seq(outer.next(), outer.next())
      try {
        assert(children.forall(_.hasNext) && started.await(5, TimeUnit.SECONDS))
        val before = System.nanoTime()
        val close = scala.concurrent.Future(outer.close())(ExecutionContext.global)
        assert(signalled.await(1500, TimeUnit.MILLISECONDS), "Both children must be signalled before either times out")
        val error = intercept[IllegalStateException](scala.concurrent.Await.result(close, 5.seconds))
        assert(error.getMessage.contains("workers did not stop"))
        assert(error.getSuppressed.exists(_.getMessage.contains("workers did not stop")))
        assert((System.nanoTime() - before).nanos < 3500.millis)
      } finally {
        release.release(2)
        workers.asScala.foreach(_.join(5000))
        children.foreach(_.close())
      }
    } finally outer.close()
  }

  test("interrupting a child close preserves its abort for a concurrent parent close") {
    val registered = new CountDownLatch(1)
    val abortStarted = new CountDownLatch(1)
    val releaseAbort = new CountDownLatch(1)
    val releaseWorker = new Semaphore(0)
    val workerDone = new AtomicBoolean(false)
    val childFailure = new AtomicReference[Throwable]()
    val childInterrupted = new AtomicBoolean(false)
    val request = new HttpGet("https://unused.invalid") {
      override def abort(): Unit = {
        abortStarted.countDown()
        releaseAbort.await()
        releaseWorker.release()
      }
    }
    val outer = CancellableRequests.map(Iterator.single("a"), 1, 10.seconds) { value =>
      CancellableRequests.map(Iterator.single(value), 1, 10.seconds) { _ =>
        CancellableRequests.withRequest(request) {
          registered.countDown()
          releaseWorker.acquireUninterruptibly()
          workerDone.set(true)
        }
      }
    }
    try {
      val inner = outer.next()
      val closer = new Thread(() => {
        try inner.close() catch { case error: Exception => childFailure.set(error) }
        finally childInterrupted.set(Thread.currentThread().isInterrupted)
      })
      val parentFailure = new AtomicReference[Throwable]()
      val parentCloser = new Thread(() => {
        try outer.close() catch { case error: Exception => parentFailure.set(error) }
      })
      try {
        assert(inner.hasNext && registered.await(5, TimeUnit.SECONDS))
        closer.start()
        assert(abortStarted.await(5, TimeUnit.SECONDS))
        closer.interrupt()
        eventually(timeout(Span(2, Seconds))) {
          assert(!closer.isInterrupted && closer.isAlive && closer.getStackTrace.exists(frame =>
            frame.getClassName == "java.util.concurrent.FutureTask" && frame.getMethodName == "get"))
        }
        parentCloser.start()
        eventually(timeout(Span(2, Seconds))) {
          assert(parentCloser.getStackTrace.exists(frame =>
            frame.getClassName == "java.util.concurrent.FutureTask" && frame.getMethodName == "get"))
        }
        releaseAbort.countDown()
        parentCloser.join(5000)
        assert(!parentCloser.isAlive && parentFailure.get() == null)
        closer.join(5000)
        assert(!closer.isAlive && childFailure.get().isInstanceOf[InterruptedException] && childInterrupted.get())
        assert(workerDone.get())
      } finally {
        releaseAbort.countDown()
        releaseWorker.release()
        parentCloser.join(5000)
        closer.join(5000)
        inner.close()
      }
    } finally outer.close()
  }

  test("a closed owner rejects attachment without consuming the child input") {
    val outer = CancellableRequests.map(Iterator.single("a"), 1, 5.seconds)(_ => RequestCancellation.current)
    val owner = try outer.next() finally outer.close()
    intercept[CancellationException](owner.withAsyncAdmission(fail("unexpected async admission")))
    RequestCancellation.withOwner(owner) {
      intercept[CancellationException] {
        val input = Iterator.single("child").map(_ => fail("unexpected input pull"))
        CancellableRequests.map(input, 1, 5.seconds)((_: Nothing) => ())
      }
    }
  }

  test("a bounded owner preserves its Spark task completion or kill reason") {
    for (interrupted <- Seq(false, true)) {
      val task = new TaskContextTestSupport.ControlledContext(() => ())
      val pending = TaskContextTestSupport.withContext(task) {
        CancellableRequests.map(Iterator.single(1), 1, 5.seconds)(_ => RequestCancellation.current)
      }
      try {
        val owner = pending.next()
        if (interrupted) task.interrupt() else task.complete()
        val error = intercept[CancellationException](owner.withAsyncAdmission(()))
        val expected = if (interrupted) "Synthetic task cancellation" else "The owning Spark task has completed."
        assert(error.getMessage == expected)
      } finally {
        pending.close()
        if (interrupted) task.complete()
      }
    }
  }

  test("a child that fails to stop stays attached without renewing its parent's drain deadline") {
    val started = new CountDownLatch(1)
    val release = new Semaphore(0)
    val outer = CancellableRequests.mapWithAbortStarter(Iterator.single("a"), 1, 15.seconds,
      _.start(), 1500.millis) { value =>
      CancellableRequests.map(Iterator.single(value), 1, 15.seconds) { _ =>
        started.countDown()
        release.acquireUninterruptibly()
      }
    }
    try {
      val child = outer.next()
      assert(child.hasNext && started.await(5, TimeUnit.SECONDS))
      val childStart = System.nanoTime()
      assert(intercept[IllegalStateException](child.close()).getMessage.contains("within 1500 ms"))
      assert((System.nanoTime() - childStart).nanos < 3.seconds)
      val before = System.nanoTime()
      assert(intercept[IllegalStateException](outer.close()).getMessage.contains("workers did not stop"))
      assert((System.nanoTime() - before).nanos < 1.second)
    } finally {
      release.release()
      outer.close()
    }
  }

  test("a successfully drained child detaches before its parent closes") {
    val outer = CancellableRequests.map(Iterator.single(1), 1, 5.seconds) { value =>
      RequestCancellation.current -> CancellableRequests.map(Iterator.single(value), 1, 5.seconds)(
        identity)
    }
    try {
      val (parent, child) = outer.next()
      try assert(CancellableRequests.attachedChildCount(parent) == 1) finally child.close()
      assert(CancellableRequests.attachedChildCount(parent) == 0)
    } finally outer.close()
  }

  test("outer cleanup interrupts a nested abort still blocked at the drain deadline") {
    val started = new CountDownLatch(1)
    val releaseWorker = new Semaphore(0)
    val releaseAbort = new CountDownLatch(1)
    val interrupted = new CountDownLatch(1)
    val request = new HttpGet("https://unused.invalid") {
      override def abort(): Unit = {
        releaseWorker.release()
        try releaseAbort.await() catch { case _: InterruptedException => interrupted.countDown() }
      }
    }
    val outer = CancellableRequests.mapWithAbortStarter(Iterator.single("a"), 1, 10.seconds,
      _.start(), 250.millis) { value =>
      CancellableRequests.map(Iterator.single(value), 1, 10.seconds) { _ =>
        CancellableRequests.withRequest(request) {
          started.countDown()
          releaseWorker.acquireUninterruptibly()
        }
      }
    }
    try {
      val inner = outer.next()
      assert(inner.hasNext && started.await(5, TimeUnit.SECONDS))
      val error = intercept[IllegalStateException](outer.close())
      assert(error.getMessage.contains("abort did not stop"))
      assert(interrupted.await(2, TimeUnit.SECONDS))
    } finally {
      releaseWorker.release()
      releaseAbort.countDown()
      outer.close()
    }
  }

  // Test RequestWithContext and ResponseWithContext
  test("RequestWithContext can be created with request only") {
    val client = new TestSingleThreadedClient
    val req = new client.RequestWithContext(Some("test"))
    assert(req.request === Some("test"))
    assert(req.context === None)
  }

  test("RequestWithContext can be created with request and context") {
    val client = new TestSingleThreadedClient
    val req = client.RequestWithContext(Some("test"), Some("ctx"))
    assert(req.request === Some("test"))
    assert(req.context === Some("ctx"))
  }

  test("ResponseWithContext can be created with response only") {
    val client = new TestSingleThreadedClient
    val resp = new client.ResponseWithContext(Some("test"))
    assert(resp.response === Some("test"))
    assert(resp.context === None)
  }

  test("ResponseWithContext can be created with response and context") {
    val client = new TestSingleThreadedClient
    val resp = client.ResponseWithContext(Some("test"), Some("ctx"))
    assert(resp.response === Some("test"))
    assert(resp.context === Some("ctx"))
  }
}
