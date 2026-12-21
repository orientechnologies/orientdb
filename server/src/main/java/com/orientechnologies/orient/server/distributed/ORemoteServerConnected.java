package com.orientechnologies.orient.server.distributed;

import com.orientechnologies.orient.core.id.ONodeId;

public interface ORemoteServerConnected {
  void onConnect(ONodeId node);
}
