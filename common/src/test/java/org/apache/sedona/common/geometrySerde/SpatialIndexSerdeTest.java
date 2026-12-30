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
package org.apache.sedona.common.geometrySerde;

import static org.hamcrest.core.Is.is;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertThat;

import com.esotericsoftware.kryo.Kryo;
import com.esotericsoftware.kryo.Serializer;
import com.esotericsoftware.kryo.io.Input;
import com.esotericsoftware.kryo.io.Output;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInput;
import java.io.ObjectInputStream;
import java.io.ObjectOutput;
import java.io.ObjectOutputStream;
import java.lang.reflect.Field;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import org.junit.Test;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.Envelope;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.Point;
import org.locationtech.jts.index.SpatialIndex;
import org.locationtech.jts.index.quadtree.NodeBase;
import org.locationtech.jts.index.quadtree.Quadtree;
import org.locationtech.jts.index.strtree.STRtree;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class SpatialIndexSerdeTest {

  private static final Logger log = LoggerFactory.getLogger(SpatialIndexSerdeTest.class);

  private final Kryo kryo = new Kryo();

  private final GeometryFactory geometryFactory = new GeometryFactory();

  private final SpatialIndexSerde spatialIndexSerde = new SpatialIndexSerde();

  // Spark 4.1+ supplies JTS, while spark.jars loads Sedona (including the two IndexSerde
  // classes in JTS packages) in a child loader. Package-private access fails across that boundary.
  private <T extends SpatialIndex> T roundTripWithParentLoadedJts(T tree, Class<T> type)
      throws Exception {
    ClassLoader parent =
        new ClassLoader(SpatialIndexSerde.class.getClassLoader()) {
          @Override
          protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
            if (name.startsWith("org.apache.sedona.") || name.endsWith(".IndexSerde")) {
              throw new ClassNotFoundException(name);
            }
            return super.loadClass(name, resolve);
          }
        };
    URL classes = SpatialIndexSerde.class.getProtectionDomain().getCodeSource().getLocation();
    try (URLClassLoader loader = new URLClassLoader(new URL[] {classes}, parent)) {
      Serializer<?> serializer =
          loader
              .loadClass(SpatialIndexSerde.class.getName())
              .asSubclass(Serializer.class)
              .getDeclaredConstructor()
              .newInstance();
      assertNotSame(type.getClassLoader(), serializer.getClass().getClassLoader());
      kryo.register(type, serializer);
      Output output = new Output(256, -1);
      kryo.writeObject(output, tree);
      return kryo.readObject(new Input(output.toBytes()), type);
    }
  }

  @Test
  public void builtSTRtreeWithParentLoadedJts() throws Exception {
    STRtree tree = new STRtree(2);
    for (int i = 0; i < 5; i++) {
      Point point = geometryFactory.createPoint(new Coordinate(i, i));
      tree.insert(point.getEnvelopeInternal(), point);
    }
    tree.build();
    STRtree copy = roundTripWithParentLoadedJts(tree, STRtree.class);
    assertEquals(2, copy.getNodeCapacity());
    assertEquals(5, copy.size());
    Point expected = geometryFactory.createPoint(new Coordinate(3, 3));
    assertEquals(List.of(expected), copy.query(expected.getEnvelopeInternal()));
  }

  @Test
  public void unbuiltSTRtreeWithParentLoadedJtsRemainsMutable() throws Exception {
    STRtree tree = new STRtree();
    Point point = geometryFactory.createPoint(new Coordinate(1, 1));
    tree.insert(point.getEnvelopeInternal(), point);
    STRtree copy = roundTripWithParentLoadedJts(tree, STRtree.class);
    tree.insert(point.getEnvelopeInternal(), point);
    copy.insert(point.getEnvelopeInternal(), point);
    assertEquals(2, tree.size());
    assertEquals(2, copy.size());
  }

  @Test
  public void quadtreeWithParentLoadedJts() throws Exception {
    Quadtree tree = new Quadtree();
    Point left = geometryFactory.createPoint(new Coordinate(-5, -5));
    Point right = geometryFactory.createPoint(new Coordinate(5, 5));
    tree.insert(left.getEnvelopeInternal(), left);
    tree.insert(right.getEnvelopeInternal(), right);
    Quadtree copy = roundTripWithParentLoadedJts(tree, Quadtree.class);
    assertEquals(2, copy.size());
    assertEquals(List.of(right), copy.query(right.getEnvelopeInternal()));

    // A synchronized list adds a lock per size() and get() inside JTS's visitItems loop.
    Field root = Quadtree.class.getDeclaredField("root");
    root.setAccessible(true);
    Field subnodes = NodeBase.class.getDeclaredField("subnode");
    subnodes.setAccessible(true);
    assertPlainItemLists((NodeBase) root.get(copy), subnodes);
  }

  private static void assertPlainItemLists(NodeBase node, Field subnodes)
      throws IllegalAccessException {
    assertEquals(ArrayList.class, node.getItems().getClass());
    for (NodeBase child : (NodeBase[]) subnodes.get(node)) {
      if (child != null) {
        assertPlainItemLists(child, subnodes);
      }
    }
  }

  @Test
  public void test() throws Exception {

    kryo.register(Quadtree.class, spatialIndexSerde);
    kryo.register(STRtree.class, spatialIndexSerde);

    // test correctness
    testCorrectness(Quadtree.class);
    testCorrectness(STRtree.class);

    // workbench of compare size
    compareSize(Quadtree.class);
    compareSize(STRtree.class);

    //        // workbench of compare time
    compareTime(Quadtree.class);
    compareTime(STRtree.class);
  }

  public void testCorrectness(Class aClass) throws IOException {
    final int indexSize = 10000;

    SpatialIndex tree = generateIndex(indexSize, aClass);
    // get expect result
    SpatialIndex dtree = deserializeIndexKryo(serializeIndexKryo(tree));

    log.info("==== test correctness of {} ====", aClass);

    // test query all object
    assertThat(queryIndex(tree, null), is(queryIndex(dtree, null)));

    // test query window -90,90,-45,45
    Envelope envelope = new Envelope(-90, 90, -45, 45);
    assertThat(queryIndex(tree, envelope), is(queryIndex(dtree, envelope)));

    // test query window 0,90,-20,80
    envelope = new Envelope(0, 90, -20, 80);
    assertThat(queryIndex(tree, envelope), is(queryIndex(dtree, envelope)));
  }

  public void compareSize(Class aClass) throws IOException {
    final int indexSize = 10000;
    SpatialIndex tree = generateIndex(indexSize, aClass);

    // do without serde first
    byte[] noSerde = serializeIndexNoKryo(tree);

    // do with serde
    if (aClass == Quadtree.class) {
      kryo.register(Quadtree.class, new SpatialIndexSerde());
    } else {
      kryo.register(STRtree.class, new SpatialIndexSerde());
    }
    byte[] withSerde = serializeIndexKryo(tree);

    log.info("==== test size of {} ====", aClass);
    log.info("original size : {}", noSerde.length);
    log.info("with serde kryo size : {}", withSerde.length);
    log.info("percent : {}", (double) withSerde.length / (double) noSerde.length);
  }

  public void compareTime(Class aClass) throws Exception {
    log.info("==== test Serialize time of {} ====", aClass);
    final int indexSize = 1000000;
    SpatialIndex tree = generateIndex(indexSize, aClass);
    double before, after;

    // do without serde first
    before = System.currentTimeMillis();
    byte[] noSerde = serializeIndexNoKryo(tree);
    after = System.currentTimeMillis();
    log.info("original serialize time : {}", (after - before) / 1000);

    before = System.currentTimeMillis();
    deserializeIndexNoKryo(noSerde);
    after = System.currentTimeMillis();
    log.info("original deserialize time : {}", (after - before) / 1000);
    // do with serde
    if (aClass == Quadtree.class) {
      kryo.register(Quadtree.class, new SpatialIndexSerde());
    } else {
      kryo.register(STRtree.class, new SpatialIndexSerde());
    }

    before = System.currentTimeMillis();
    byte[] withSerde = serializeIndexKryo(tree);
    after = System.currentTimeMillis();
    log.info("with serde kryo serialize time : {}", (after - before) / 1000);

    before = System.currentTimeMillis();
    deserializeIndexKryo(withSerde);
    after = System.currentTimeMillis();
    log.info("with serde kryo deserialize time : {}", (after - before) / 1000);
  }

  private byte[] serializeIndexNoKryo(SpatialIndex index) throws IOException {
    ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
    ObjectOutput output = new ObjectOutputStream(outputStream);
    output.writeObject(index);
    output.close();
    outputStream.close();
    return outputStream.toByteArray();
  }

  private SpatialIndex deserializeIndexNoKryo(byte[] array)
      throws IOException, ClassNotFoundException {
    ByteArrayInputStream inputStream = new ByteArrayInputStream(array);
    ObjectInput input = new ObjectInputStream(inputStream);
    SpatialIndex res = (SpatialIndex) input.readObject();
    input.close();
    inputStream.close();
    return res;
  }

  private byte[] serializeIndexKryo(SpatialIndex index) throws IOException {
    ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
    Output output = new Output(outputStream);
    kryo.writeClassAndObject(output, index);
    output.close();
    outputStream.close();
    return outputStream.toByteArray();
  }

  private SpatialIndex deserializeIndexKryo(byte[] array) throws IOException {
    ByteArrayInputStream inputStream = new ByteArrayInputStream(array);
    Input input = new Input(inputStream);
    input.close();
    SpatialIndex res = (SpatialIndex) kryo.readClassAndObject(input);
    inputStream.close();
    return res;
  }

  private List queryIndex(SpatialIndex index, Envelope envelope) {
    if (index instanceof Quadtree) {
      Quadtree quadtree = (Quadtree) index;
      if (envelope == null) {
        return quadtree.queryAll();
      } else {
        return quadtree.query(envelope);
      }
    } else if (index instanceof STRtree) {
      STRtree strtree = (STRtree) index;
      if (envelope == null) {
        envelope = new Envelope(-180, 180, -90, 90);
      }
      return strtree.query(envelope);
    } else {
      throw new UnsupportedOperationException("unsupported index type");
    }
  }

  private SpatialIndex generateIndex(int geomNum, Class aClass) {
    Random random = new Random();
    SpatialIndex quadtree;
    // initialize according to class pointed
    if (aClass == Quadtree.class) {
      quadtree = new Quadtree();
    } else {
      quadtree = new STRtree();
    }

    for (int i = 0; i < geomNum; ++i) {
      Point point =
          geometryFactory.createPoint(
              new Coordinate(random.nextDouble() * 360 - 180, random.nextDouble() * 180 - 90));
      quadtree.insert(point.getEnvelopeInternal(), point);
    }
    return quadtree;
  }
}
