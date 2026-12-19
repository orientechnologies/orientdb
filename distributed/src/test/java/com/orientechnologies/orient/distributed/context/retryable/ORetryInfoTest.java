package com.orientechnologies.orient.distributed.context.retryable;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.util.Optional;
import org.junit.Test;

public class ORetryInfoTest {

  @Test
  public void testZeroDelayMeansNoDelay() {
    ORetryInfo retry = new ORetryInfo(4, 0);
    Optional<Integer> next;
    int attempts = 0;
    while ((next = retry.nextRetry()).isPresent()) {
      assertEquals(Integer.valueOf(0), next.get());
      attempts++;
    }
    assertTrue(attempts >= 3);
  }

  @Test
  public void testDelayInRange() {
    ORetryInfo retry = new ORetryInfo(4, 50);
    Optional<Integer> next = retry.nextRetry();
    assertTrue(next.isPresent());
    assertTrue(next.get() >= 0 && next.get() < 50);
  }
}
