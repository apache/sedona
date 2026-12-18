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
package org.locationtech.jts.index.quadtree;

import com.esotericsoftware.kryo.Kryo;
import com.esotericsoftware.kryo.io.Input;
import com.esotericsoftware.kryo.io.Output;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.ArrayList;
import java.util.List;
import org.apache.sedona.common.geometrySerde.GeometrySerde;
import org.locationtech.jts.geom.Envelope;
import org.locationtech.jts.geom.Geometry;

/**
 * Provides methods to efficiently serialize and deserialize the index. trees are serialized
 * recursively.
 */
public class IndexSerde {
  // Spark can load JTS in a parent loader, so package-private access is unavailable.
  // Preserve the original node layout, which cannot be recovered from queryAll().
  private static final VarHandle ROOT;
  private static final VarHandle ITEMS;
  private static final VarHandle SUBNODES;
  private static final VarHandle LEVEL;

  static {
    try {
      MethodHandles.Lookup lookup = MethodHandles.lookup();
      ROOT =
          MethodHandles.privateLookupIn(Quadtree.class, lookup)
              .findVarHandle(Quadtree.class, "root", Root.class);
      MethodHandles.Lookup nodeLookup = MethodHandles.privateLookupIn(NodeBase.class, lookup);
      ITEMS = nodeLookup.findVarHandle(NodeBase.class, "items", List.class);
      SUBNODES = nodeLookup.findVarHandle(NodeBase.class, "subnode", Node[].class);
      LEVEL =
          MethodHandles.privateLookupIn(Node.class, lookup)
              .findVarHandle(Node.class, "level", int.class);
    } catch (ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  GeometrySerde geometrySerde;

  public IndexSerde() {
    geometrySerde = new GeometrySerde();
  }

  public Object read(Kryo kryo, Input input) {
    Quadtree index = new Quadtree();
    boolean notEmpty = (input.readByte() & 0x01) == 1;
    if (!notEmpty) {
      return index;
    }
    readNodeContents(kryo, input, (Root) ROOT.get(index));
    return index;
  }

  public void write(Kryo kryo, Output output, Quadtree tree) {
    // serialize quadtree index
    if (tree.isEmpty()) {
      output.writeByte(0);
    } else {
      output.writeByte(1);
      writeNodeContents(kryo, output, (Root) ROOT.get(tree));
    }
  }

  private void writeNodeContents(Kryo kryo, Output output, NodeBase node) {
    List<?> items = node.getItems();
    output.writeInt(items.size());
    for (Object item : items) {
      geometrySerde.write(kryo, output, item);
    }
    for (Node child : (Node[]) SUBNODES.get(node)) {
      writeQuadTreeNode(kryo, output, child);
    }
  }

  private void writeQuadTreeNode(Kryo kryo, Output output, Node node) {
    // write head first
    if (node == null || node.isEmpty()) {
      output.writeByte(0);
    } else { // not empty
      output.writeByte(1);
      // write node information, envelope and level
      geometrySerde.write(kryo, output, node.getEnvelope());
      output.writeInt((int) LEVEL.get(node));
      writeNodeContents(kryo, output, node);
    }
  }

  private Node readQuadTreeNode(Kryo kryo, Input input) {
    boolean notEmpty = (input.readByte() & 0x01) == 1;
    if (!notEmpty) {
      return null;
    }
    Envelope envelope = (Envelope) geometrySerde.read(kryo, input, Envelope.class);
    int level = input.readInt();
    Node node = new Node(envelope, level);
    readNodeContents(kryo, input, node);
    return node;
  }

  private void readNodeContents(Kryo kryo, Input input, NodeBase node) {
    int itemSize = input.readInt();
    // JTS visitItems() already locks the list. Keep a plain ArrayList to avoid locking
    // again on every size() and get() during a query.
    List<Object> items = new ArrayList<>(itemSize);
    for (int i = 0; i < itemSize; ++i) {
      items.add(geometrySerde.read(kryo, input, Geometry.class));
    }
    ITEMS.set(node, items);
    Node[] children = (Node[]) SUBNODES.get(node);
    for (int i = 0; i < children.length; ++i) {
      children[i] = readQuadTreeNode(kryo, input);
    }
  }
}
