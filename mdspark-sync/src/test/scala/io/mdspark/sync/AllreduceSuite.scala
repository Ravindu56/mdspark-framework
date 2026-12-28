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

  test("every topology is exact for any rank count and length, with the same bits on all ranks") {
    for {
      topology <- Allreduce.Topologies
      size <- 1 to 9
      length <- Seq(0, 1, 5, 8, 9, 100)
    } {
      // Whole numbers add up exactly in any order.
      val exact = InMemoryTransport.run(size) { t =>
        Allreduce(topology, t).sync(Array.tabulate(length)(i => (t.rank + 1.0) * (i + 1))).toSeq
      }
      val expected = Seq.tabulate(length)(i => size * (size + 1) / 2.0 * (i + 1))
      exact.foreach(sum => assertEquals(sum, expected, s"$topology, $size ranks, $length values"))

      // Fractions do not, so ranks that added in different orders would differ.
      val rounded = InMemoryTransport.run(size) { t =>
        Allreduce(topology, t).sync(Array.tabulate(length)(i => 1.0 / (3 + t.rank * 7 + i))).toSeq
      }
      assertEquals(rounded.distinct.size, 1, s"$topology, $size ranks, $length values")
    }
  }

  test("an unknown topology is rejected") {
    val t = InMemoryTransport.create(1).head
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
      _.receiveAny(1),
      _.receiveBytes(0),
      _.sendReceive(Array(1.0), 0, 1, 0),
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

  test("receiveAny returns every message with its sender") {
    val received = InMemoryTransport
      .run(4) { t =>
        if (t.rank == 0) Seq.fill(6)(t.receiveAny(1)).map { case (from, v) => (from, v(0)) }
        else { (1 to 2).foreach(i => t.send(Array(t.rank * 10.0 + i), 0)); Nil }
      }
      .head
    // Messages of one rank stay in order.
    (1 to 3).foreach { rank =>
      assertEquals(received.filter(_._1 == rank).map(_._2), Seq(rank * 10.0 + 1, rank * 10.0 + 2))
    }
  }

  test("broadcast sends the root's values and bytes") {
    InMemoryTransport.run(3) { t =>
      assertEquals(t.broadcast(Array(t.rank.toDouble), 1).toSeq, Seq(1.0))
      assertEquals(new String(t.broadcastBytes(s"r${t.rank}".getBytes, 0)), "r0")
    }
  }

  test("the benchmark covers every topology and gives all ranks the same times") {
    val results = InMemoryTransport.run(3)(AllreduceBench.run(_, values = 50, rounds = 5))
    assertEquals(results.head.map(_.topology), Allreduce.Topologies)
    assertEquals(results.distinct.size, 1)
  }
}
