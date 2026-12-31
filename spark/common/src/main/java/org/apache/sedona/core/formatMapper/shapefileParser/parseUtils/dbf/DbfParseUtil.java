/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.sedona.core.formatMapper.shapefileParser.parseUtils.dbf;

import java.io.DataInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.apache.commons.io.EndianUtils;
import org.apache.hadoop.io.Text;
import org.apache.sedona.core.formatMapper.shapefileParser.parseUtils.shp.ShapeFileConst;

public class DbfParseUtil implements ShapeFileConst {

  /** number of record get from header */
  public int numRecord = 0;

  /** number of bytes per record */
  public int numBytesRecord = 0;

  /** number of records already read. Records that is ignored also counted in */
  public int numRecordRead;
  /** fieldDescriptors of current .dbf file */
  private List<FieldDescriptor> fieldDescriptors = null;

  public boolean isDone() {
    return numRecordRead >= numRecord;
  }

  public float getProgress() {
    return (float) numRecordRead / (float) numRecord;
  }

  public List<FieldDescriptor> getFieldDescriptors() {
    return fieldDescriptors;
  }

  /**
   * parse header of .dbf file and draw information for next step
   *
   * @param inputStream
   * @return
   * @throws IOException
   */
  public void parseFileHead(DataInputStream inputStream) throws IOException {
    // version
    inputStream.readByte();
    // date YYMMDD format
    byte[] date = new byte[3];
    inputStream.readFully(date);
    // number of records in file
    numRecord = EndianUtils.swapInteger(inputStream.readInt());
    // number of bytes in header
    int numBytes = EndianUtils.swapShort(inputStream.readShort());
    // number of bytes in file
    numBytesRecord = EndianUtils.swapShort(inputStream.readShort());
    // skip reserved 2 byte
    inputStream.skipBytes(2);
    // skip flag indicating incomplete transaction
    inputStream.skipBytes(1);
    // skip encryption flag
    inputStream.skipBytes(1);
    // skip reserved 12 bytes for DOS in a multi-user environment
    inputStream.skipBytes(12);
    // skip production .mdx file flag
    inputStream.skipBytes(1);
    // skip language driver id
    inputStream.skipBytes(1);
    // skip reserved 2 bytes
    inputStream.skipBytes(2);
    // parse n filed descriptors
    fieldDescriptors = new ArrayList<>();
    byte terminator = inputStream.readByte();
    while (terminator != ShapeFileConst.FIELD_DESCRIPTOR_TERMINATOR) {
      FieldDescriptor descriptor = new FieldDescriptor();
      // read field name
      byte[] nameBytes = new byte[ShapeFileConst.FIELD_NAME_LENGTH];
      nameBytes[0] = terminator;
      inputStream.readFully(nameBytes, 1, 10);
      int zeroId = 0;
      while (nameBytes[zeroId] != 0) {
        zeroId++;
      }
      Text fieldName = new Text();
      fieldName.append(nameBytes, 0, zeroId);
      descriptor.setFieldName(fieldName.toString());
      // read field type
      descriptor.setFieldType(inputStream.readByte());
      // skip reserved field
      inputStream.readInt();
      // read field length
      descriptor.setFieldLength(inputStream.readUnsignedByte());
      // read field decimal count
      descriptor.setFieldDecimalCount(inputStream.readByte());
      // skip the next 14 bytes
      inputStream.skipBytes(14);
      fieldDescriptors.add(descriptor);
      terminator = inputStream.readByte();
    }
  }

  /**
   * Parse the next record in the .dbf file
   *
   * @param inputStream input stream of .dbf file
   * @return a list of fields as their original representation in the dbf file
   * @throws IOException if an I/O error occurs
   */
  public List<byte[]> parse(DataInputStream inputStream) throws IOException {
    if (isDone()) {
      return null;
    }
    byte flag = inputStream.readByte();
    final int recordLength = numBytesRecord - 1; // exclude skip the record flag when read and skip
    while (flag == ShapeFileConst.RECORD_DELETE_FLAG) {
      inputStream.skipBytes(recordLength);
      numRecordRead++;
      flag = inputStream.readByte();
    }
    if (flag == ShapeFileConst.FILE_END_FLAG) {
      return null;
    }
    byte[] primitiveBytes = new byte[recordLength];
    inputStream.readFully(primitiveBytes);
    numRecordRead++; // update number of record read
    return extractFieldBytes(ByteBuffer.wrap(primitiveBytes));
  }

  /** Extract attributes from primitive bytes according to field descriptors. */
  private List<byte[]> extractFieldBytes(ByteBuffer buffer) {
    int numFields = fieldDescriptors.size();
    List<byte[]> fieldBytesList = new ArrayList<>(numFields);
    for (FieldDescriptor descriptor : fieldDescriptors) {
      byte[] fldBytes = new byte[descriptor.getFieldLength()];
      buffer.get(fldBytes, 0, fldBytes.length);
      fieldBytesList.add(fldBytes);
    }
    return fieldBytesList;
  }

  /**
   * abstract attributes from primitive bytes according to field descriptors.
   *
   * @param fieldBytesList a list of primitive bytes
   * @return string attributes delimited by '\t'
   */
  public static String fieldBytesToString(List<byte[]> fieldBytesList) {
    byte[] delimiter = {'\t'};
    Text attributes = new Text();
    for (int i = 0; i < fieldBytesList.size(); ++i) {
      byte[] fldBytes = fieldBytesList.get(i);
      String charset = System.getProperty("sedona.global.charset", "default");
      boolean utf8flag = charset.equalsIgnoreCase("utf8");
      // Each byte of a field is one character; ISO-8859-1 maps bytes 0-255 to the same code points.
      byte[] attr =
          utf8flag ? fldBytes : new String(fldBytes, StandardCharsets.ISO_8859_1).trim().getBytes();
      if (i > 0) {
        attributes.append(delimiter, 0, 1); // first attribute doesn't append '\t'
      }
      attributes.append(attr, 0, attr.length);
    }
    return attributes.toString();
  }
}
