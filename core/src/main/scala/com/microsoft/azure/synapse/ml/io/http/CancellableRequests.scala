// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.io.http

import org.apache.http.client.methods.HttpRequestBase
import org.apache.spark.TaskKilledException
import org.apache.spark.internal.Logging

import java.util.concurrent.{Callable, ConcurrentHashMap, CountDownLatch, ExecutionException,
  Executors, Future, FutureTask, RejectedExecutionException, ScheduledFuture, ScheduledThreadPoolExecutor, TimeUnit,
  TimeoutException}
import java.util.concurrent.atomic.AtomicBoolean
import scala.annotation.tailrec
import scala.collection.JavaConverters._
import scala.collection.mutable
import scala.concurrent.duration.{Duration, FiniteDuration}
import scala.util.control.NonFatal

private[http] object CancellableRequests extends Logging {
  private val PollMillis = 100L
  private val PollNanos = TimeUnit.MILLISECONDS.toNanos(PollMillis)
  private val DrainSeconds = 5L
  private val DrainNanos = TimeUnit.SECONDS.toNanos(DrainSeconds)
  private lazy val CancellationMonitor = {
    val monitor = new ScheduledThreadPoolExecutor(1, (runnable: Runnable) => {
      val thread = Executors.defaultThreadFactory().newThread(runnable)
      thread.setName("synapseml-http-cancellation-monitor")
      thread.setDaemon(true)
      thread.setContextClassLoader(CancellableRequests.getClass.getClassLoader)
      thread
    })
    monitor.setRemoveOnCancelPolicy(true)
    monitor
  }

  private def preserveInterruption[T](action: => T): T = try action catch {
    case error: InterruptedException =>
      Thread.currentThread().interrupt()
      throw error
  }

  def check(): Unit = {
    RequestCancellation.checkThread()
    RequestCancellation.checkCancelled()
  }

  def withRequest[T](request: HttpRequestBase)(action: => T): T = preserveInterruption {
    RequestCancellation.current.withRegisteredRequest(request)(action)
  }

  private case class AbortWork(result: FutureTask[Unit], thread: Thread)

  private def suppressDistinct(primary: Throwable, secondary: Throwable): Unit =
    if (primary ne secondary) primary.addSuppressed(secondary)

  private class Drain {
    val started: Long = System.nanoTime()
    private var interrupted = Thread.interrupted()
    private var failure = Option.empty[Throwable]
    private var cleanupFailed = false

    def cleanupSucceeded: Boolean = !cleanupFailed

    private def priority(error: Throwable): Int = error match {
      case _: OutOfMemoryError => 2
      case _: InterruptedException => 0
      case _ => 1
    }

    def record(error: Throwable): Unit = {
      interrupted = Thread.interrupted() || interrupted || error.isInstanceOf[InterruptedException]
      if (!error.isInstanceOf[InterruptedException]) cleanupFailed = true
      failure match {
        case Some(original) if priority(error) > priority(original) =>
          error.addSuppressed(original)
          failure = Some(error)
        case Some(original) => suppressDistinct(original, error)
        case None => failure = Some(error)
      }
    }

    def attempt(action: => Unit): Unit = try action catch { case error: Exception => record(error) }

    def finish(): Unit = {
      if (interrupted) Thread.currentThread().interrupt()
      failure.foreach(error => throw error)
    }

    @tailrec
    final def retryThroughInterrupts(remaining: => Long)(action: => Unit): Unit = {
      val retry = try {
        action
        false
      } catch {
        case error: InterruptedException =>
          record(error)
          remaining > 0L
        case error: Exception =>
          record(error)
          false
      }
      if (retry) retryThroughInterrupts(remaining)(action)
    }
  }

  private class Scope(concurrency: Int, owner: RequestCancellation,
                      startThread: Thread => Unit, drainTimeout: FiniteDuration)
    extends RequestCancellation(owner.task) with AutoCloseable {
    private val cancelled = new AtomicBoolean(false)
    private val requests = ConcurrentHashMap.newKeySet[HttpRequestBase]()
    private val children = ConcurrentHashMap.newKeySet[Scope]()
    private val pool = Executors.newFixedThreadPool(concurrency, (runnable: Runnable) => {
      val thread = Executors.defaultThreadFactory().newThread(runnable)
      thread.setName("synapseml-bounded-http-" + thread.getId)
      thread.setDaemon(true)
      thread
    })
    private var closed = false
    private var activeAsync = 0
    private val asyncStopped = new CountDownLatch(1)
    private val cleanupLock = new Object()
    private var cleanupAttempted = false
    private var abortWork: Option[AbortWork] = None
    private var signalFailures = List.empty[Throwable]
    private val parent = owner match { case scope: Scope => Some(scope); case _ => None }
    private val drainBudgetNanos: Long = parent.fold(drainTimeout.toNanos)(_.drainBudgetNanos)
    private var drainStarted = Option.empty[Long]
    private var cancellationWatch: Option[ScheduledFuture[_]] = None

    override def isCancelled: Boolean = cancelled.get() || owner.isCancelled
    private[CancellableRequests] def attachedChildCount: Int = children.size()

    override private[http] def cancellationMessage: String =
      if (owner.isCancelled) owner.cancellationMessage else "The bounded HTTP request scope is closed."

    override private[http] def canCancel: Boolean = true

    override private[http] def withAsyncAdmission[T](action: => T): T = {
      // Admit under the same lock as cancel: queued futures cannot enter after the drain has observed zero.
      synchronized {
        checkCancelled()
        activeAsync += 1
      }
      try action finally synchronized {
        activeAsync -= 1
        if (closed && activeAsync == 0) asyncStopped.countDown()
      }
    }

    override private[http] def withRegisteredRequest[T](request: HttpRequestBase)(action: => T): T = {
      // Only the nearest scope aborts this request; parent cancellation reaches it through the child set.
      requests.add(request)
      try {
        check()
        action
      } finally requests.remove(request)
    }

    private def attach(child: Scope): Unit = synchronized {
      checkTask()
      children.add(child)
    }

    def observeCancellation(): Unit = parent match {
      case Some(scope) => scope.attach(this)
      case None =>
        task.foreach(_.addTaskCompletionListener[Unit](_ => close()))
        synchronized {
          if (!closed) {
            cancellationWatch = owner.watch(CancellationMonitor, PollMillis, PollMillis) {
              cancel()
            }
          }
        }
    }

    def checkTask(): Unit = {
      RequestCancellation.checkThread()
      if (isCancelled) {
        task.filter(_.isInterrupted()).foreach { _ =>
          val reason = killReason.getOrElse("HTTP request task cancelled")
          throw new TaskKilledException(reason)
        }
        checkCancelled()
      }
    }

    def submit[T](action: => T): Future[T] = {
      checkTask()
      try pool.submit(new Callable[T] {
        override def call(): T = {
          RequestCancellation.withOwner(Scope.this) {
            check()
            action
          }
        }
      }) catch {
        case error: RejectedExecutionException =>
          checkTask()
          throw error
      }
    }

    @tailrec
    final def await[T](future: Future[T], started: Long, timeout: Duration): T = {
      checkTask()
      val remaining = if (timeout.isFinite) timeout.toNanos - (System.nanoTime() - started) else Long.MaxValue
      val waitNanos = math.max(0L, math.min(remaining, PollNanos))
      val result = try Some(future.get(waitNanos, TimeUnit.NANOSECONDS)) catch {
        case _: TimeoutException if remaining <= 0 =>
          checkTask()
          throw new TimeoutException("HTTP concurrent request timed out")
        case _: TimeoutException => None
        case failure: ExecutionException =>
          checkTask()
          throw failure.getCause
      }
      result match {
        case Some(value) => value
        case None => await(future, started, timeout)
      }
    }

    private def signal(step: String)(action: => Unit): Unit = try action catch {
      case error: Exception =>
        signalFailures ::= error
        logWarning(s"HTTP cancellation failed during $step (${error.getClass.getSimpleName})")
    }

    private def startAbort(activeRequests: Vector[HttpRequestBase]): Unit = {
      val work = new FutureTask[Unit](new Callable[Unit] {
        override def call(): Unit = activeRequests.foreach { request =>
          try request.abort() catch {
            case NonFatal(error) => logWarning(s"HTTP request abort failed (${error.getClass.getSimpleName})")
          }
        }
      })
      val thread = new Thread(work)
      thread.setName("synapseml-http-abort-" + thread.getId)
      thread.setDaemon(true)
      thread.setContextClassLoader(CancellableRequests.getClass.getClassLoader)
      try {
        startThread(thread)
        abortWork = Some(AbortWork(work, thread))
      } catch {
        // Native thread exhaustion must be reported by close without skipping cancellation of the children.
        case error: OutOfMemoryError =>
          signalFailures ::= error
          logWarning(s"Could not start abort thread for ${activeRequests.size} HTTP requests")
      }
    }

    private def cancel(): Option[AbortWork] = synchronized {
      if (!closed) {
        closed = true
        cancelled.set(true)
        if (activeAsync == 0) asyncStopped.countDown()
        signal("watch cancellation") { cancellationWatch.foreach(_.cancel(false)) }
        val activeRequests = requests.asScala.toVector
        signal("pool shutdown") { pool.shutdownNow(); () }
        try {
          if (activeRequests.nonEmpty) signal("abort thread startup") { startAbort(activeRequests) }
        } finally children.asScala.foreach(child => signal("child cancellation") { child.cancel(); () })
      }
      abortWork
    }

    override def close(): Unit = cleanupLock.synchronized {
      if (!cleanupAttempted) {
        cleanupAttempted = true
        val cleanup = new Drain
        try {
          drain(cleanup)
          if (cleanup.cleanupSucceeded) {
            children.clear()
            parent.foreach(_.children.remove(this))
          }
        } finally cleanup.finish()
      }
    }

    // All owned pools, aborts and admitted async handlers share one deadline. Retry interrupted waits,
    // restoring the flag at the outer boundary; an interrupted root abort has no ancestor to take it over.
    private def drain(cleanup: Drain): Unit = {
      val started = synchronized {
        val first = drainStarted.getOrElse(cleanup.started)
        drainStarted = Some(first)
        first
      }
      val work = cancel()
      signalFailures.reverse.foreach(cleanup.record)
      def remaining: Long = {
        val now = System.nanoTime()
        math.max(0L, drainBudgetNanos - math.max(now - started, now - cleanup.started))
      }
      children.asScala.foreach(_.drain(cleanup))
      work.foreach { abort =>
        def waitForAbort(): Unit = try abort.result.get(remaining, TimeUnit.NANOSECONDS) catch {
          case error: TimeoutException =>
            abort.thread.interrupt()
            throw new IllegalStateException(
              "HTTP request abort did not stop; request quiescence is not confirmed", error)
        }
        parent match {
          // A nested abort is also observed by ancestor drains; one interrupted waiter must not stop it.
          case Some(_) =>
            cleanup.retryThroughInterrupts(remaining) {
              try abort.result.get(remaining, TimeUnit.NANOSECONDS) catch { case _: TimeoutException => () }
            }
            cleanup.attempt {
              if (!abort.result.isDone) {
                abort.thread.interrupt()
                throw new IllegalStateException("HTTP request abort did not stop; request quiescence is not confirmed")
              }
            }
          case None => cleanup.attempt {
            try waitForAbort() catch {
              case error: InterruptedException =>
                abort.thread.interrupt()
                throw error
            }
          }
        }
      }
      cleanup.retryThroughInterrupts(remaining) { pool.awaitTermination(remaining, TimeUnit.NANOSECONDS); () }
      cleanup.attempt {
        if (!pool.isTerminated) throw new IllegalStateException(
          s"HTTP request workers did not stop within ${TimeUnit.NANOSECONDS.toMillis(drainBudgetNanos)} ms; " +
            "request quiescence is not confirmed")
      }
      cleanup.retryThroughInterrupts(remaining) { asyncStopped.await(remaining, TimeUnit.NANOSECONDS); () }
      cleanup.attempt {
        val outstanding = synchronized { activeAsync }
        if (outstanding > 0) {
          throw new IllegalStateException(
            s"Asynchronous HTTP request workers did not stop ($outstanding outstanding); quiescence is not confirmed")
        }
      }
    }
  }

  /** Closing the iterator signals its descendants and shares one bounded wait across all locally owned work. */
  def map[A, B](input: Iterator[A], concurrency: Int, timeout: Duration)
               (send: A => B): Iterator[B] with AutoCloseable =
    mapWithAbortStarter(input, concurrency, timeout, _.start())(send)

  private[http] def attachedChildCount(owner: RequestCancellation): Int = owner match {
    case scope: Scope => scope.attachedChildCount
    case _ => 0
  }

  // Nested scopes inherit the root's drain budget, including when a child closes itself.
  def mapWithAbortStarter[A, B](input: Iterator[A], concurrency: Int, timeout: Duration,
                               startThread: Thread => Unit,
                               drainTimeout: FiniteDuration = FiniteDuration(DrainNanos, TimeUnit.NANOSECONDS))
                              (send: A => B): Iterator[B] with AutoCloseable = {
    val scope = new Scope(concurrency, RequestCancellation.current, startThread, drainTimeout)
    scope.observeCancellation()

    def guarded[T](action: => T): T = try preserveInterruption(action) catch {
      case error: Exception =>
        try scope.close() catch {
          case cleanup: Exception => suppressDistinct(error, cleanup)
          case fatal: OutOfMemoryError =>
            suppressDistinct(fatal, error)
            throw fatal
        }
        throw error
    }

    new Iterator[B] with AutoCloseable {
      private val pending = mutable.Queue.empty[Future[B]]
      private var finished = false

      override def close(): Unit = {
        finished = true
        pending.clear()
        scope.close()
      }

      @tailrec
      private def fill(): Unit = {
        scope.checkTask()
        if (pending.size < concurrency && input.hasNext) {
          val request = input.next()
          pending.enqueue(scope.submit(send(request)))
          fill()
        }
      }

      override def hasNext: Boolean = if (finished) false else guarded {
        fill()
        if (pending.isEmpty) close()
        !finished
      }

      override def next(): B = guarded {
        if (!hasNext) throw new NoSuchElementException("No more HTTP responses")
        scope.await(pending.dequeue(), System.nanoTime(), timeout)
      }
    }
  }
}
