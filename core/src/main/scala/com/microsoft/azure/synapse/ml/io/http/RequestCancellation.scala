// Copyright (C) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License. See LICENSE in project root for information.

package com.microsoft.azure.synapse.ml.io.http

import org.apache.spark.TaskContext
import org.apache.http.client.methods.HttpRequestBase

import java.util.concurrent.{ScheduledExecutorService, ScheduledFuture, TimeUnit}

private[ml] class RequestCancellation(val task: Option[TaskContext]) {
  def isCancelled: Boolean = task.exists(t => t.isInterrupted() || t.isCompleted())

  private[http] def canCancel: Boolean = task.nonEmpty

  private[http] def withRegisteredRequest[T](request: HttpRequestBase)(action: => T): T = action

  def watch(executor: ScheduledExecutorService, initialDelayMs: Long, pollMs: Long)
           (onCancel: => Unit): Option[ScheduledFuture[_]] = {
    if (!canCancel) None else Some(executor.scheduleWithFixedDelay(new Runnable {
      override def run(): Unit = if (isCancelled) onCancel
    }, initialDelayMs, pollMs, TimeUnit.MILLISECONDS))
  }
}

private[ml] object RequestCancellation {
  private val Active = new ThreadLocal[RequestCancellation]()
  private val Unowned = new RequestCancellation(None)

  def current: RequestCancellation = Option(Active.get()).getOrElse {
    Option(TaskContext.get()).fold(Unowned)(task => new RequestCancellation(Some(task)))
  }

  private[http] def withOwner[T](owner: RequestCancellation)(action: => T): T = {
    val previous = Active.get()
    Active.set(owner)
    try action finally {
      if (previous == null) Active.remove() else Active.set(previous)
    }
  }
}
