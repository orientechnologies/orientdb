package com.orientechnologies.orient.distributed.db;

import com.orientechnologies.orient.distributed.ONodeConfig;

public interface ONetworkDiscoveryPlugin<T> {

  String getName();

  Class<T> getConfigClass();

  ODiscoveryHandle startDiscover(ONetworkDiscover discover, ONodeConfig conf, T config);
}
