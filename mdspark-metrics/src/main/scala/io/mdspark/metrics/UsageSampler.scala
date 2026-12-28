package io.mdspark.metrics

import java.lang.management.ManagementFactory

import scala.collection.mutable.ArrayBuffer

/** What a container used while it was sampled. */
final case class Usage(
    samples: Int,
    cpuCoresMean: Double,
    cpuCoresP95: Double,
    memoryMibP95: Double,
    memoryMibPeak: Double,
    heapMibPeak: Double,
    cpuThrottledMs: Double,
    oomKills: Long
)

/** Samples a container's CPU and memory on a background thread, once per second by default. */
final class UsageSampler(cgroup: Cgroup, intervalMs: Long = 1000) {
  private val cores = ArrayBuffer.empty[Double]
  private val memory = ArrayBuffer.empty[Double]
  private val heap = ArrayBuffer.empty[Double]
  private val startedAt = System.nanoTime()
  private val startCpu = cgroup.cpuSeconds
  private val startThrottled = cgroup.throttledMs
  private val startOomKills = cgroup.oomKills
  private var lastAt = startedAt
  private var lastCpu = startCpu
  @volatile private var stopped = false

  private val thread = new Thread(() => loop(), "mdspark-usage")
  thread.setDaemon(true)
  thread.start()

  private def loop(): Unit =
    try
      while (!stopped) {
        Thread.sleep(intervalMs)
        if (!stopped) sample()
      }
    catch { case _: InterruptedException => () }

  private def sample(): Unit = synchronized {
    val (now, cpu) = (System.nanoTime(), cgroup.cpuSeconds)
    val elapsed = (now - lastAt) / 1e9
    if (elapsed > 0) {
      cores += (cpu - lastCpu) / elapsed
      memory += cgroup.memoryMib
      heap += ManagementFactory.getMemoryMXBean.getHeapMemoryUsage.getUsed / (1024.0 * 1024.0)
    }
    lastAt = now
    lastCpu = cpu
  }

  /** Takes a last sample and ends the thread. */
  def stop(): Usage = {
    stopped = true
    thread.interrupt()
    thread.join()
    sample()
    synchronized {
      Usage(
        samples = cores.size,
        cpuCoresMean = (lastCpu - startCpu) / ((lastAt - startedAt) / 1e9),
        cpuCoresP95 = UsageSampler.percentile(cores.toSeq, 0.95),
        memoryMibP95 = UsageSampler.percentile(memory.toSeq, 0.95),
        memoryMibPeak = memory.max,
        heapMibPeak = heap.max,
        cpuThrottledMs = cgroup.throttledMs - startThrottled,
        oomKills = cgroup.oomKills - startOomKills
      )
    }
  }
}

object UsageSampler {

  /** The smallest value that is at least as large as the share `p` of all values. */
  def percentile(values: Seq[Double], p: Double): Double =
    values.sorted.apply(math.max(0, math.ceil(p * values.size).toInt - 1))
}
