/*
 * Copyright 2010-2016 OrientDB LTD (http://orientdb.com)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * For more information: http://orientdb.com
 */
package com.orientechnologies.agent.operation;

import static org.junit.Assert.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.orientechnologies.orient.core.id.ONodeId;
import com.orientechnologies.orient.distributed.context.coordination.OCoordinatedDistributedOps;
import com.orientechnologies.orient.distributed.context.coordination.ONetworkTopology;
import com.orientechnologies.orient.distributed.db.OrientDBDistributed;
import com.orientechnologies.orient.server.distributed.ODistributedMessageService;
import com.orientechnologies.orient.server.distributed.ODistributedRequest;
import com.orientechnologies.orient.server.distributed.ODistributedRequestId;
import com.orientechnologies.orient.server.distributed.ODistributedResponseManager;
import com.orientechnologies.orient.server.distributed.ORemoteServerController;
import com.orientechnologies.orient.server.distributed.ORemoteTaskFactoryManager;
import com.orientechnologies.orient.server.distributed.operation.NodeOperation;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;

/**
 * Regression tests for issue #11021: the response manager must be registered under the same
 * message id embedded in the outgoing {@link ODistributedRequest}.
 */
public class NodesManagerMessageIdTest {

  private static final ONodeId LOCAL_NODE = new ONodeId("node-a");
  private static final String REMOTE_NODE_NAME = "node-b";
  private static final ONodeId REMOTE_NODE = new ONodeId(REMOTE_NODE_NAME);

  private OrientDBDistributed context;
  private ODistributedMessageService messageService;
  private ORemoteServerController remoteServer;
  private AtomicLong messageIdCounter;
  private NodesManager nodesManager;

  @Before
  public void setUp() {
    context = mock(OrientDBDistributed.class);
    messageService = mock(ODistributedMessageService.class);
    remoteServer = mock(ORemoteServerController.class);
    messageIdCounter = new AtomicLong(0);

    when(context.getNodeId()).thenReturn(LOCAL_NODE);
    when(context.getTaskFactoryManager()).thenReturn(mock(ORemoteTaskFactoryManager.class));
    when(context.getMessageService()).thenReturn(messageService);
    when(context.getRemoteServer(REMOTE_NODE)).thenReturn(remoteServer);
    when(context.getNodeId(REMOTE_NODE_NAME)).thenReturn(REMOTE_NODE);

    when(context.getNextMessageIdCounter())
        .thenAnswer(invocation -> messageIdCounter.getAndIncrement());
    when(context.nextRequestId())
        .thenAnswer(
            invocation ->
                new ODistributedRequestId(LOCAL_NODE, messageIdCounter.getAndIncrement()));

    OCoordinatedDistributedOps ops = mock(OCoordinatedDistributedOps.class);
    ONetworkTopology topology = mock(ONetworkTopology.class);
    when(context.getOps()).thenReturn(ops);
    when(ops.getNetworkTopology()).thenReturn(topology);
    when(topology.getMembers()).thenReturn(Set.of(REMOTE_NODE));

    doAnswer(
            invocation -> {
              ODistributedResponseManager manager = invocation.getArgument(1);
              manager.cancel();
              return null;
            })
        .when(messageService)
        .registerRequest(anyLong(), any(ODistributedResponseManager.class));

    nodesManager = new NodesManager(context);
  }

  @Test
  public void sendRegistersResponseManagerUnderOutgoingRequestMessageId() {
    ArgumentCaptor<ODistributedRequest> requestCaptor =
        ArgumentCaptor.forClass(ODistributedRequest.class);
    ArgumentCaptor<Long> registeredIdCaptor = ArgumentCaptor.forClass(Long.class);

    messageIdCounter.set(0);

    nodesManager.send(REMOTE_NODE_NAME, mock(NodeOperation.class));

    org.mockito.Mockito.verify(remoteServer).sendRequest(requestCaptor.capture());
    org.mockito.Mockito.verify(messageService)
        .registerRequest(registeredIdCaptor.capture(), any(ODistributedResponseManager.class));

    long embeddedMessageId = requestCaptor.getValue().getId().getMessageId();
    long registeredMessageId = registeredIdCaptor.getValue();

    assertEquals(
        "Response manager must be registered under the request's message id (#11021)",
        embeddedMessageId,
        registeredMessageId);
  }

  @Test
  public void sendAllRegistersResponseManagerUnderOutgoingRequestMessageId() {
    ArgumentCaptor<ODistributedRequest> requestCaptor =
        ArgumentCaptor.forClass(ODistributedRequest.class);
    ArgumentCaptor<Long> registeredIdCaptor = ArgumentCaptor.forClass(Long.class);

    messageIdCounter.set(0);

    nodesManager.sendAll(mock(NodeOperation.class));

    org.mockito.Mockito.verify(remoteServer).sendRequest(requestCaptor.capture());
    org.mockito.Mockito.verify(messageService)
        .registerRequest(registeredIdCaptor.capture(), any(ODistributedResponseManager.class));

    long embeddedMessageId = requestCaptor.getValue().getId().getMessageId();
    long registeredMessageId = registeredIdCaptor.getValue();

    assertEquals(
        "Response manager must be registered under the request's message id",
        embeddedMessageId,
        registeredMessageId);
  }
}
