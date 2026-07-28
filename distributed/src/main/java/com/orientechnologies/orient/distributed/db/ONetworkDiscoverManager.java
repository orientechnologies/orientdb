package com.orientechnologies.orient.distributed.db;

import com.orientechnologies.common.util.OClassLoaderHelper;
import com.orientechnologies.orient.distributed.ONodeConfig;
import java.util.ArrayList;
import java.util.List;

public class ONetworkDiscoverManager {

  private final List<ONetworkDiscoveryPlugin> plugins = new ArrayList<>();
  private final ONetworkDiscover discover;

  public ONetworkDiscoverManager(ONetworkDiscover discover) {
    this.discover = discover;
  }

  public void start(ONodeConfig conf) {
    var plugins =
        OClassLoaderHelper.lookupProviderWithOrientClassLoader(ONetworkDiscoveryPlugin.class);
    while (plugins.hasNext()) {
      var plugin = plugins.next();
      plugin.startDiscover(discover, conf);
      this.plugins.add(plugin);
    }
  }

  public void shutdown() {
    for (var pl : plugins) {
      pl.shutdown();
    }
  }
}
