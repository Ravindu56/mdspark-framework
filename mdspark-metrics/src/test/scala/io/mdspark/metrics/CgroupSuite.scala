package io.mdspark.metrics

import java.nio.file.{Files, Path}

class CgroupSuite extends munit.FunSuite {
  private def folder(files: (String, String)*): Path = {
    val root = Files.createTempDirectory("cgroup")
    files.foreach { case (name, content) =>
      Files.createDirectories(root.resolve(name).getParent)
      Files.writeString(root.resolve(name), content)
    }
    root
  }

  private def v2(cpu: String, memory: String): Cgroup = Cgroup
    .ofContainer(
      folder(
        "cpu.max" -> cpu,
        "memory.max" -> memory,
        "memory.current" -> s"${300L << 20}\n",
        "memory.stat" -> s"anon 5\ninactive_file ${100L << 20}\n",
        "memory.events" -> "oom 1\noom_kill 2\n",
        "cpu.stat" -> "usage_usec 2500000\nthrottled_usec 7000\n"
      )
    )
    .get

  private def v1(quota: String, memory: String): Cgroup = Cgroup
    .ofContainer(
      folder(
        "cpu/cpu.cfs_quota_us" -> quota,
        "cpu/cpu.cfs_period_us" -> "100000\n",
        "cpu/cpu.stat" -> "nr_throttled 1\nthrottled_time 7000000\n",
        "cpuacct/cpuacct.usage" -> "2500000000\n",
        "memory/memory.limit_in_bytes" -> memory,
        "memory/memory.usage_in_bytes" -> s"${300L << 20}\n",
        "memory/memory.stat" -> s"inactive_file 1\ntotal_inactive_file ${100L << 20}\n",
        "memory/memory.oom_control" -> "under_oom 0\noom_kill 2\n"
      )
    )
    .get

  test("both cgroup versions give the same limits and usage") {
    val limit = s"${1L << 30}\n"
    for (group <- Seq(v2("150000 100000\n", limit), v1("150000\n", limit))) {
      assertEquals(group.limits, Limits(Some(1.5), Some(1024L)))
      assertEquals((group.cpuSeconds, group.memoryMib), (2.5, 200.0))
      assertEquals((group.throttledMs, group.oomKills), (7.0, 2L))
    }
  }

  test("no limit is None, not a large number") {
    for (group <- Seq(v2("max 100000\n", "max\n"), v1("-1\n", "9223372036854771712\n")))
      assertEquals(group.limits, Limits(None, None))
  }

  test("without cgroup files there is no group") {
    assertEquals(Cgroup.ofContainer(folder()), None)
  }
}
