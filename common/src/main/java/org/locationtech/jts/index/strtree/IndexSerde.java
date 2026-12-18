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
package org.locationtech.jts.index.strtree;

import com.esotericsoftware.kryo.Kryo;
import com.esotericsoftware.kryo.io.Input;
import com.esotericsoftware.kryo.io.Output;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.lang.reflect.Constructor;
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
  // Spark can load JTS in a parent loader. Even in the same Java package, Sedona then
  // cannot link directly to JTS's package-private methods or its STRtreeNode class.
  private static final VarHandle ITEM_BOUNDABLES;
  private static final Constructor<? extends AbstractNode> NODE_CONSTRUCTOR;
  private static final Constructor<STRtree> TREE_CONSTRUCTOR;

  static {
    try {
      ITEM_BOUNDABLES =
          MethodHandles.privateLookupIn(AbstractSTRtree.class, MethodHandles.lookup())
              .findVarHandle(AbstractSTRtree.class, "itemBoundables", ArrayList.class);
      Class<? extends AbstractNode> nodeType = new STRtree().getRoot().getClass();
      NODE_CONSTRUCTOR = nodeType.getDeclaredConstructor(int.class);
      NODE_CONSTRUCTOR.setAccessible(true);
      TREE_CONSTRUCTOR = STRtree.class.getConstructor(int.class, nodeType);
    } catch (ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  GeometrySerde geometrySerde;

  public IndexSerde() {
    geometrySerde = new GeometrySerde();
  }

  public Object read(Kryo kryo, Input input) {
    int nodeCapacity = input.readInt();
    boolean notEmpty = (input.readByte() & 0x01) == 1;
    if (notEmpty) {
      boolean built = (input.readByte() & 0x01) == 1;
      if (built) {
        // if built, root is not null, set itemBoundables to null
        try {
          return TREE_CONSTRUCTOR.newInstance(nodeCapacity, readSTRtreeNode(kryo, input));
        } catch (ReflectiveOperationException e) {
          throw new IllegalStateException("Cannot restore JTS STRtree", e);
        }
      } else {
        // if not built, just read itemBoundables
        ArrayList itemBoundables = new ArrayList();
        int itemSize = input.readInt();
        for (int i = 0; i < itemSize; ++i) {
          itemBoundables.add(readItemBoundable(kryo, input));
        }
        STRtree index = new STRtree(nodeCapacity, itemBoundables);
        return index;
      }
    } else {
      return new STRtree(nodeCapacity);
    }
  }

  public void write(Kryo kryo, Output output, STRtree tree) {
    output.writeInt(tree.getNodeCapacity());
    if (tree.isEmpty()) {
      output.writeByte(0);
    } else {
      output.writeByte(1);
      // Calling getRoot() on an unbuilt tree would build it and prevent further inserts.
      ArrayList<?> itemBoundables = (ArrayList<?>) ITEM_BOUNDABLES.get(tree);
      boolean isBuilt = itemBoundables == null;
      output.writeByte(isBuilt ? 1 : 0);
      if (!isBuilt) {
        output.writeInt(itemBoundables.size());
        for (Object obj : itemBoundables) {
          if (!(obj instanceof ItemBoundable)) {
            throw new UnsupportedOperationException(
                " itemBoundables should only contain ItemBoundable objects ");
          }
          ItemBoundable itemBoundable = (ItemBoundable) obj;
          // write envelope
          writeItemBoundable(kryo, output, itemBoundable);
        }
      } else {
        // if built, write from root
        writeSTRTreeNode(kryo, output, tree.getRoot());
      }
    }
  }

  private void writeSTRTreeNode(Kryo kryo, Output output, AbstractNode node) {
    // write head
    output.writeInt(node.getLevel());
    // write children
    List children = node.getChildBoundables();
    int childrenSize = children.size();
    output.writeInt(childrenSize);
    // if children not empty, write children
    if (childrenSize > 0) {
      if (children.get(0) instanceof AbstractNode) {
        // write type as 0, non-leaf node
        output.writeByte(0);
        for (Object obj : children) {
          AbstractNode child = (AbstractNode) obj;
          writeSTRTreeNode(kryo, output, child);
        }
      } else if (children.get(0) instanceof ItemBoundable) {
        // write type as 1, leaf node
        output.writeByte(1);
        // for leaf node, write items
        for (Object obj : children) {
          writeItemBoundable(kryo, output, (ItemBoundable) obj);
        }
      } else {
        throw new UnsupportedOperationException("wrong node type of STRtree");
      }
    }
  }

  private AbstractNode readSTRtreeNode(Kryo kryo, Input input) throws ReflectiveOperationException {
    int level = input.readInt();
    AbstractNode node = NODE_CONSTRUCTOR.newInstance(level);
    int childrenSize = input.readInt();
    boolean isLeaf = (input.readByte() & 0x01) == 1;
    for (int i = 0; i < childrenSize; ++i) {
      node.addChildBoundable(
          isLeaf ? readItemBoundable(kryo, input) : readSTRtreeNode(kryo, input));
    }
    return node;
  }

  private void writeItemBoundable(Kryo kryo, Output output, ItemBoundable itemBoundable) {
    geometrySerde.write(kryo, output, itemBoundable.getBounds());
    geometrySerde.write(kryo, output, itemBoundable.getItem());
  }

  private ItemBoundable readItemBoundable(Kryo kryo, Input input) {
    return new ItemBoundable(
        geometrySerde.read(kryo, input, Envelope.class),
        geometrySerde.read(kryo, input, Geometry.class));
  }
}
