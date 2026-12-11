package com.orientechnologies.common.profiler;

import org.junit.Assert;
import org.junit.Test;

public class OProfilerEntryTest {

  @Test
  public void toJSON_conPayload_separaPayloadYUsersConUnaComa() {
    // Given: una entrada con un payload y un usuario
    OProfilerEntry entry = new OProfilerEntry("test");
    entry.update(10, "mi payload", "admin");

    // When
    String json = entry.toJSON();

    // Then: el JSON contiene payload bien escrito, una coma y users
    Assert.assertTrue(json, json.contains("\"payload\":\"mi payload\",\"users\""));
  }
}
