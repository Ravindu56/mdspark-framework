package io.mdspark.core

class CoreBudgetSuite extends munit.FunSuite {
  private val slots = Map("SLOTS_OVERRIDE" -> "3")

  test("SLOTS_OVERRIDE wins, then the argument, then the computed share") {
    assertEquals(CoreBudget.resolve(slots, Some(2), 8, 4), CoreBudget(3, "SLOTS_OVERRIDE"))
    assertEquals(CoreBudget.resolve(Map.empty, Some(2), 8, 4), CoreBudget(2, "--cores"))
    assertEquals(CoreBudget.resolve(Map.empty, None, 7, 2), CoreBudget(4, "computed"))
  }

  test("an unreadable value names the variable") {
    val e = intercept[IllegalArgumentException](
      CoreBudget.resolve(Map("SLOTS_OVERRIDE" -> "two"), None, 8, 4)
    )
    assert(e.getMessage.contains("SLOTS_OVERRIDE"))
  }
}
