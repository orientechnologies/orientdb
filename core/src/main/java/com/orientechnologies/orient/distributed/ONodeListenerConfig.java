package com.orientechnologies.orient.distributed;

import java.util.HashMap;
import java.util.Map;

public class ONodeListenerConfig {

  public enum Protocol {
    BINARY,
    HTTP,
  }

  private Protocol protocol;
  private String listen;

  public ONodeListenerConfig(Protocol protocol, String address) {
    super();
    this.protocol = protocol;
    this.listen = address;
  }

  public ONodeListenerConfig(Map<String, String> map) {
    super();
    this.protocol = Protocol.valueOf(map.get("protocol"));
    this.listen = map.get("listen");
  }

  public Protocol getProtocol() {
    return protocol;
  }

  public String getListen() {
    return listen;
  }

  public void setListen(String listen) {
    this.listen = listen;
  }

  public void setProtocol(Protocol protocol) {
    this.protocol = protocol;
  }

  public Map<String, String> toMap() {
    Map<String, String> map = new HashMap<>();
    map.put("protocol", protocol.name());
    map.put("listen", listen);
    return map;
  }
}
