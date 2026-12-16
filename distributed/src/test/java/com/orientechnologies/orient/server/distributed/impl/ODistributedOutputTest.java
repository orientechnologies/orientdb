/*
 * Copyright 2017 OrientDB LTD (http://orientdb.com)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.orientechnologies.orient.server.distributed.impl;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.junit.Test;

public class ODistributedOutputTest {

  @Test
  public void getRequestsStatusWithMissingSharedDatabase() {
    ODistributedPlugin manager = mock(ODistributedPlugin.class);
    when(manager.getDatabase("missing")).thenReturn(null);

    assertTrue(ODistributedOutput.getRequestsStatus(manager, "missing").isEmpty());
  }

  @Test
  public void formatNewRecordLocksWithMissingSharedDatabase() {
    ODistributedPlugin manager = mock(ODistributedPlugin.class);
    when(manager.getDatabase("missing")).thenReturn(null);

    String output = ODistributedOutput.formatNewRecordLocks(manager, "missing");

    assertEquals(
        "\nNEW RECORD LOCK MANAGER OF 'missing' DATABASE ON CURRENT NODE:\n", output);
  }
}
