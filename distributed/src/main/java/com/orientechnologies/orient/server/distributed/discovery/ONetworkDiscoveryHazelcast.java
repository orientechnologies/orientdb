package com.orientechnologies.orient.server.distributed.discovery;

import com.orientechnologies.common.exception.OException;
import com.orientechnologies.orient.core.exception.ODatabaseException;
import com.orientechnologies.orient.distributed.db.ODiscoveryHandle;
import com.orientechnologies.orient.distributed.db.ONetworkDiscover;
import com.orientechnologies.orient.distributed.db.ONetworkDiscoveryPlugin;
import com.orientechnologies.orient.server.hazelcast.OHazelcastClusterMetadataManager;
import java.io.IOException;

public class ONetworkDiscoveryHazelcast
    implements ONetworkDiscoveryPlugin<ONetworkDiscoveryHazelcastConfig> {

  @Override
  public String getName() {
    return "hazelcast";
  }

  @Override
  public Class<ONetworkDiscoveryHazelcastConfig> getConfigClass() {
    return ONetworkDiscoveryHazelcastConfig.class;
  }

  @Override
  public ODiscoveryHandle startDiscover(
      ONetworkDiscover discover, ONetworkDiscoveryHazelcastConfig config) {

    var clusterManager =
        new OHazelcastClusterMetadataManager(
            discover, discover.getLocalNodeConfiguration().getNodeId());

    try {
      clusterManager.configHazelcastPlugin(
          config.getHazelcast(), discover.getLocalNodeConfiguration().getName());
      clusterManager.startupHazelcastPlugin();
    } catch (IOException | InterruptedException e) {
      throw OException.wrapException(
          new ODatabaseException("Error loading hazelcast configuration"), e);
    }
    return clusterManager;
  }
}
