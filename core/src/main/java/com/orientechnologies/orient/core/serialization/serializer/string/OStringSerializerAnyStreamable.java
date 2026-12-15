/*
 *
 *  *  Copyright 2010-2016 OrientDB LTD (http://orientdb.com)
 *  *
 *  *  Licensed under the Apache License, Version 2.0 (the "License");
 *  *  you may not use this file except in compliance with the License.
 *  *  You may obtain a copy of the License at
 *  *
 *  *       http://www.apache.org/licenses/LICENSE-2.0
 *  *
 *  *  Unless required by applicable law or agreed to in writing, software
 *  *  distributed under the License is distributed on an "AS IS" BASIS,
 *  *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  *  See the License for the specific language governing permissions and
 *  *  limitations under the License.
 *  *
 *  * For more information: http://orientdb.com
 *
 */
package com.orientechnologies.orient.core.serialization.serializer.string;

import com.orientechnologies.common.exception.OException;
import com.orientechnologies.common.log.OLogManager;
import com.orientechnologies.common.log.OLogger;
import com.orientechnologies.orient.core.exception.OSerializationException;
import com.orientechnologies.orient.core.record.impl.ODocument;
import com.orientechnologies.orient.core.serialization.OSerializableStream;
import java.util.Base64;

public class OStringSerializerAnyStreamable implements OStringSerializer {
  private static final OLogger logger =
      OLogManager.instance().logger(OStringSerializerAnyStreamable.class);
  public static final OStringSerializerAnyStreamable INSTANCE =
      new OStringSerializerAnyStreamable();
  public static final String NAME = "st";

  /**
   * Re-Create any object if the class has a public constructor that accepts a String as unique
   * parameter.
   */
  public Object fromStream(final String iStream) {
    if (iStream == null || iStream.length() == 0)
      // NULL VALUE
      return null;

    int propertyPos = iStream.indexOf(':');
    int pos = iStream.indexOf(OStringSerializerEmbedded.SEPARATOR);
    if (pos < 0 || propertyPos > -1 && pos > propertyPos) {
      ODocument instance = new ODocument();
      instance.fromStream(Base64.getDecoder().decode(iStream.substring(pos + 1)));
      pos = -1;
      return instance;
    } else {
      final String className = iStream.substring(0, pos);
      try {
        OSerializableStream instance = null;
        final Class<?> clazz = Class.forName(className);
        if (OSerializableStream.class.isAssignableFrom(clazz)) {
          instance = (OSerializableStream) clazz.newInstance();
          instance.fromStream(Base64.getDecoder().decode(iStream.substring(pos + 1)));
        } else {
          throw new OSerializationException(
              "Error on unmarshalling content. Class:"
                  + className
                  + " is not subclass off"
                  + OSerializableStream.class.getName());
        }
        return instance;
      } catch (Exception e) {
        final String message = "Error on unmarshalling content. Class: " + className;
        logger.error("%s", e, message);
        throw OException.wrapException(new OSerializationException(message), e);
      }
    }
  }

  /**
   * Serialize the class name size + class name + object content
   *
   * @param iValue
   */
  public StringBuilder toStream(final StringBuilder iOutput, Object iValue) {
    if (iValue != null) {
      if (!(iValue instanceof OSerializableStream))
        throw new OSerializationException(
            "Cannot serialize the object since it's not implements the OSerializableStream"
                + " interface");

      OSerializableStream stream = (OSerializableStream) iValue;
      iOutput.append(iValue.getClass().getName());
      iOutput.append(OStringSerializerEmbedded.SEPARATOR);
      iOutput.append(Base64.getEncoder().encodeToString(stream.toStream()));
    }
    return iOutput;
  }

  public String getName() {
    return NAME;
  }
}
