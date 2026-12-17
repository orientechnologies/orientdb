package com.orientechnologies.orient.server.distributed.discovery;

import com.orientechnologies.orient.distributed.db.ODiscoveryHandle;
import com.orientechnologies.orient.distributed.db.ONetworkDiscover;

public class ONetworkDiscoveryStaticRun implements ODiscoveryHandle {

  public ONetworkDiscoveryStaticRun(
      ONetworkDiscover discover, ONetworkDiscoveryStaticConfig config) {}

  @Override
  public void shutdown() {}
}
