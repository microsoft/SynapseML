// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.io.http

import org.apache.http.client.methods.HttpRequestBase
import org.apache.spark.TaskContext
import org.apache.spark.injections.TaskContextUtils

import java.util.concurrent.{CancellationException, ScheduledExecutorService, ScheduledFuture, TimeUnit}

/** Carries cancellation across execution contexts; bounded owners also account for active async handlers. */
private[ml] class RequestCancellation private[http](val task: Option[TaskContext]) {
  def isCancelled: Boolean = task.exists(RequestCancellation.taskEnded)

  private[http] def canCancel: Boolean = task.nonEmpty

  private[http] def withRegisteredRequest[T](request: HttpRequestBase)(action: => T): T = {
    RequestCancellation.checkThread()
    checkCancelled()
    action
  }

  /** A bounded owner drains admitted async work; a Spark task alone owns no local worker pool. */
  private[http] def withAsyncAdmission[T](action: => T): T = {
    checkCancelled()
    action
  }

  private[http] def killReason: Option[String] =
    task.filter(_.isInterrupted()).flatMap(TaskContextUtils.getKillReason)

  private[http] def checkCancelled(): Unit = {
    if (isCancelled) throw cancellationException
  }

  private[http] def cancellationMessage: String = killReason.getOrElse {
    if (task.exists(_.isCompleted())) "The owning Spark task has completed." else "The request owner was cancelled."
  }

  private def cancellationException: CancellationException = new CancellationException(cancellationMessage)

  /** Observe cancellation once; callers must cancel the returned watch when work finishes normally. */
  def watch(executor: ScheduledExecutorService, initialDelayMs: Long, pollMs: Long)
           (onCancel: => Unit): Option[ScheduledFuture[_]] = {
    if (!canCancel) None else {
      class Watch extends Runnable {
        private var handle = Option.empty[ScheduledFuture[_]]
        def start(): ScheduledFuture[_] = synchronized {
          val scheduled = executor.scheduleWithFixedDelay(this, initialDelayMs, pollMs, TimeUnit.MILLISECONDS)
          handle = Some(scheduled)
          scheduled
        }
        override def run(): Unit = if (isCancelled) {
          // A scheduler that invokes run inline during registration can claim the next periodic tick.
          val claimed = synchronized { handle.exists(_.cancel(false)) }
          if (claimed) onCancel
        }
      }
      Some(new Watch().start())
    }
  }
}

private[ml] object RequestCancellation {
  private val Active = new ThreadLocal[RequestCancellation]()
  private val Unowned = new RequestCancellation(None)

  private def taskEnded(task: TaskContext): Boolean = task.isInterrupted() || task.isCompleted()

  private[http] def checkThread(): Unit = {
    if (Thread.currentThread().isInterrupted) throw new InterruptedException("HTTP request interrupted")
  }

  /** A propagated scope owns the work even when it has no Spark task. */
  def current: RequestCancellation = {
    val active = Active.get()
    if (active != null) active else Option(TaskContext.get()).fold(Unowned)(task => new RequestCancellation(Some(task)))
  }

  def isCancelled: Boolean = {
    val active = Active.get()
    if (active != null) active.isCancelled else {
      val task = TaskContext.get()
      task != null && taskEnded(task)
    }
  }

  def checkCancelled(cause: Option[Throwable] = None): Unit = {
    if (isCancelled) {
      val error = current.cancellationException
      cause.foreach(error.initCause)
      throw error
    }
  }

  private[http] def withOwner[T](owner: RequestCancellation)(action: => T): T = {
    val previous = Active.get()
    Active.set(owner)
    try action finally {
      if (previous == null) Active.remove() else Active.set(previous)
    }
  }
}
