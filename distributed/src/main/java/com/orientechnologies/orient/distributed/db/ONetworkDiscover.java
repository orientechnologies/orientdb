package com.orientechnologies.orient.distributed.db;

import com.orientechnologies.orient.core.id.ONodeId;
import com.orientechnologies.orient.distributed.ONodeConfig;

public interface ONetworkDiscover {

  void connected(String host);

  void nodeLeft(ONodeId node);

  ONodeConfig getLocalNodeConfiguration();
}
