package io.mdspark.sync

import io.mdspark.api.Transport

class AllreduceSuite extends munit.FunSuite {
  Allreduce.Topologies.foreach { topology =>
    test(s"$topology gives every rank the sum") {
      val results = InMemoryTransport.run(4) { t =>
        val sync = Allreduce(topology, t)
        (1 to 3).map(i => sync.sync(Array(t.rank.toDouble * i, 1.0)).toSeq)
      }
      results.foreach(r => assertEquals(r, (1 to 3).map(i => Seq(6.0 * i, 4.0))))
    }

    test(s"$topology does not change the caller's array") {
      InMemoryTransport.run(2) { t =>
        val update = Array(1.0)
        Allreduce(topology, t).sync(update)
        assertEquals(update.toSeq, Seq(1.0))
      }
    }
  }

  test("a topology that is not implemented is rejected") {
    val t = InMemoryTransport.create(1).head
    assert(intercept[IllegalArgumentException](Allreduce("ring", t)).getMessage.contains("ring"))
    assert(intercept[IllegalArgumentException](Allreduce("mesh", t)).getMessage.contains("mesh"))
  }

  test("a failing rank releases the others") {
    val error = intercept[IllegalStateException] {
      InMemoryTransport.run(3) { t =>
        if (t.rank == 2) throw new IllegalStateException("boom")
        t.barrier()
      }
    }
    assertEquals(error.getMessage, "boom")
  }

  test("a rank that arrives after a failure does not wait") {
    val calls = Seq[Transport => Any](
      _.barrier(),
      _.receive(1, 0),
      _.receiveBytes(0),
      _.allreduceSum(Array(1.0))
    )
    calls.foreach { call =>
      val ranks = InMemoryTransport.create(2)
      ranks(0).abort(1)
      val late = new Thread(() =>
        try { call(ranks(1)); () }
        catch { case _: IllegalStateException => () }
      )
      late.setDaemon(true)
      late.start()
      late.join(5000)
      assert(!late.isAlive, "the late rank is still waiting")
    }
  }

  test("broadcast sends the root's values and bytes") {
    InMemoryTransport.run(3) { t =>
      assertEquals(t.broadcast(Array(t.rank.toDouble), 1).toSeq, Seq(1.0))
      assertEquals(new String(t.broadcastBytes(s"r${t.rank}".getBytes, 0)), "r0")
    }
  }
}
