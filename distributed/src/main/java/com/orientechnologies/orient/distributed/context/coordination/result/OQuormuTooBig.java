package com.orientechnologies.orient.distributed.context.coordination.result;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

public record OQuormuTooBig() implements OAcceptResult {

  public static OQuormuTooBig fromNetwork(DataInput input) throws IOException {
    return new OQuormuTooBig();
  }

  @Override
  public void serialize(DataOutput out) throws IOException {}

  @Override
  public short getType() {
    return 16;
  }
}
