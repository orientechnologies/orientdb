package com.orientechnologies.orient.server.distributed.discovery;

import com.orientechnologies.orient.distributed.db.ODiscoveryHandle;
import com.orientechnologies.orient.distributed.db.ONetworkDiscover;
import com.orientechnologies.orient.distributed.db.ONetworkDiscoveryPlugin;

public class ONetworkDiscoveryStatic
    implements ONetworkDiscoveryPlugin<ONetworkDiscoveryStaticConfig> {

  @Override
  public String getName() {
    return "static";
  }

  @Override
  public Class<ONetworkDiscoveryStaticConfig> getConfigClass() {
    return ONetworkDiscoveryStaticConfig.class;
  }

  @Override
  public ODiscoveryHandle startDiscover(
      ONetworkDiscover discover, ONetworkDiscoveryStaticConfig config) {
    return new ONetworkDiscoveryStaticRun(discover, config);
  }
}
