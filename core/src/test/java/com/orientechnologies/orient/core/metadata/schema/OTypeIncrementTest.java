package com.orientechnologies.orient.core.metadata.schema;

import static org.junit.Assert.assertEquals;

import org.junit.Test;

/** Tests the integral branches of {@link OType#increment(Number, Number)}. */
public class OTypeIncrementTest {

  private static final int MAX = Integer.MAX_VALUE;
  private static final int MIN = Integer.MIN_VALUE;

  // assertEquals on boxed values also checks the result type: Integer never equals Long

  @Test
  public void testIntegerPositiveOverflow() {
    assertEquals(Long.valueOf(2147483648L), OType.increment(MAX, 1));
    assertEquals(Long.valueOf(2147483652L), OType.increment(5, MAX));
    assertEquals(Long.valueOf(4294967294L), OType.increment(MAX, MAX));
  }

  @Test
  public void testIntegerNegativeOverflow() {
    assertEquals(Long.valueOf(-2147483649L), OType.increment(MIN, -1));
    assertEquals(Long.valueOf(-2147483653L), OType.increment(-5, MIN));
    assertEquals(Long.valueOf(-4294967296L), OType.increment(MIN, MIN));
  }

  @Test
  public void testIntegerWithinRangeStaysInteger() {
    assertEquals(Integer.valueOf(5), OType.increment(2, 3));
    assertEquals(Integer.valueOf(-1), OType.increment(MAX, MIN));
    assertEquals(Integer.valueOf(MAX), OType.increment(MAX - 1, 1));
    assertEquals(Integer.valueOf(MIN), OType.increment(MIN + 1, -1));
  }

  @Test
  public void testMixedShortAndIntegerOverflow() {
    assertEquals(Long.valueOf(2147483648L), OType.increment(MAX, (short) 1));
    assertEquals(Long.valueOf(2147483648L), OType.increment((short) 1, MAX));
    assertEquals(Long.valueOf(-2147483649L), OType.increment(MIN, (short) -1));
    assertEquals(Long.valueOf(-2147483649L), OType.increment((short) -1, MIN));
  }

  @Test
  public void testMixedShortAndIntegerWithinRangeStaysInteger() {
    assertEquals(Integer.valueOf(MAX), OType.increment(MAX - 1, (short) 1));
    assertEquals(Integer.valueOf(MAX), OType.increment((short) 1, MAX - 1));
    assertEquals(Integer.valueOf(MIN), OType.increment(MIN + 1, (short) -1));
    assertEquals(Integer.valueOf(MIN), OType.increment((short) -1, MIN + 1));
  }

  @Test
  public void testShortSumIsInteger() {
    assertEquals(Integer.valueOf(3), OType.increment((short) 1, (short) 2));
    assertEquals(Integer.valueOf(65534), OType.increment(Short.MAX_VALUE, Short.MAX_VALUE));
    assertEquals(Integer.valueOf(-65536), OType.increment(Short.MIN_VALUE, Short.MIN_VALUE));
  }
}
