package com.orientechnologies.orient.distributed.db;

public interface ONetworkDiscoveryPlugin<T> {

  String getName();

  Class<T> getConfigClass();

  ODiscoveryHandle startDiscover(ONetworkDiscover discover, T config);
}
