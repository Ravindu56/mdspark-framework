package io.mdspark.metrics

class UsageSamplerSuite extends munit.FunSuite {
  test("percentile takes the nearest rank") {
    val values = (1 to 100).map(_.toDouble).reverse
    assertEquals(UsageSampler.percentile(values, 0.95), 95.0)
    assertEquals(UsageSampler.percentile(Seq(3.0), 0.95), 3.0)
  }

  test("measures the change during the run, and always has a sample") {
    val started = System.nanoTime()
    val group = new Cgroup {
      def limits: Limits = Limits(None, None)
      def cpuSeconds: Double = 100 + 2 * (System.nanoTime() - started) / 1e9 // two busy cores
      def memoryMib: Double = 512
      def throttledMs: Double = 40
      def oomKills: Long = 3
    }
    assertEquals(new UsageSampler(group, intervalMs = 60000).stop().samples, 1)
    val sampler = new UsageSampler(group, intervalMs = 20)
    Thread.sleep(300)
    val usage = sampler.stop()
    assert(usage.samples > 3, usage)
    assertEqualsDouble(usage.cpuCoresMean, 2.0, 0.1)
    assertEquals((usage.memoryMibPeak, usage.cpuThrottledMs, usage.oomKills), (512.0, 0.0, 0L))
  }
}
