package com.orientechnologies.orient.core.id;

import com.orientechnologies.orient.core.record.OElement;
import com.orientechnologies.orient.core.record.impl.ODocument;
import com.orientechnologies.orient.core.sql.executor.OResult;
import com.orientechnologies.orient.enterprise.channel.binary.OChannelDataInput;
import com.orientechnologies.orient.enterprise.channel.binary.OChannelDataOutput;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.Objects;

public class ONodeId implements Comparable<ONodeId> {
  // TODO: replace this with a uuid
  private final String node;

  public String getNode() {
    return node;
  }

  public ONodeId(String node) {
    Objects.nonNull(node);
    this.node = node;
  }

  public static ONodeId readNetwork(DataInput input) throws IOException {
    String node = input.readUTF();
    return new ONodeId(node);
  }

  public void writeNetwork(DataOutput out) throws IOException {
    out.writeUTF(node);
  }

  public static ONodeId readNetworkChannel(OChannelDataInput input) throws IOException {
    String node = input.readString();
    return new ONodeId(node);
  }

  public void writeNetworkChannel(OChannelDataOutput out) throws IOException {
    out.writeString(node);
  }

  @Override
  public int hashCode() {
    final int prime = 31;
    int result = 1;
    result = prime * result + ((node == null) ? 0 : node.hashCode());
    return result;
  }

  @Override
  public boolean equals(Object obj) {
    if (this == obj) return true;
    if (obj == null) return false;
    if (getClass() != obj.getClass()) return false;
    ONodeId other = (ONodeId) obj;
    if (node == null) {
      if (other.node != null) return false;
    } else if (!node.equals(other.node)) return false;
    return true;
  }

  @Override
  public String toString() {
    return "Node(" + node + ")";
  }

  public ODocument toDocument() {
    ODocument doc = new ODocument();
    doc.setProperty("serializationVersion", 1);
    doc.setProperty("node", node);
    return doc;
  }

  public static ONodeId readResult(OResult e) {
    assert (int) e.getProperty("serializationVersion") == 1;
    String node = e.getProperty("node");
    return new ONodeId(node);
  }

  public static ONodeId readElement(OElement e) {
    assert (int) e.getProperty("serializationVersion") == 1;
    String node = e.getProperty("node");
    return new ONodeId(node);
  }

  @Override
  public int compareTo(ONodeId o) {
    return this.node.compareTo(o.node);
  }
}
