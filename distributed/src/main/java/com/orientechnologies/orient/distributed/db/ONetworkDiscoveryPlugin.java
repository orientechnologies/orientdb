package com.orientechnologies.orient.distributed.db;

import com.orientechnologies.orient.distributed.ONodeConfig;

public interface ONetworkDiscoveryPlugin {

  void startDiscover(ONetworkDiscover discover, ONodeConfig conf);

  void shutdown();
}
