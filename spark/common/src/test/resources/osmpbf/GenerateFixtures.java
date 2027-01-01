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
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.zip.DeflaterOutputStream;
import org.apache.sedona.sql.datasources.osmpbf.build.Fileformat.Blob;
import org.apache.sedona.sql.datasources.osmpbf.build.Fileformat.BlobHeader;
import org.apache.sedona.sql.datasources.osmpbf.build.Osmformat.DenseNodes;
import org.apache.sedona.sql.datasources.osmpbf.build.Osmformat.HeaderBlock;
import org.apache.sedona.sql.datasources.osmpbf.build.Osmformat.Info;
import org.apache.sedona.sql.datasources.osmpbf.build.Osmformat.Node;
import org.apache.sedona.sql.datasources.osmpbf.build.Osmformat.PrimitiveBlock;
import org.apache.sedona.sql.datasources.osmpbf.build.Osmformat.PrimitiveGroup;
import org.apache.sedona.sql.datasources.osmpbf.build.Osmformat.Relation;
import org.apache.sedona.sql.datasources.osmpbf.build.Osmformat.Relation.MemberType;
import org.apache.sedona.sql.datasources.osmpbf.build.Osmformat.Way;
import proto4.ByteString;

/**
 * Generates fictional OSM data from a regular grid, without any inputs or downloads.
 *
 * <p>From this directory, use JDK 17 and a locally built Sedona Spark shaded JAR.
 *
 * <pre>java -cp /path/to/sedona-spark-shaded.jar GenerateFixtures.java</pre>
 */
class GenerateFixtures {
  private static final long NODE = 5_000_000_001L;
  private static final long WAY = 6_000_000_001L;
  private static final long RELATION = 7_000_000_001L;
  private static final Map<String, Integer> STRINGS = new LinkedHashMap<>();

  public static void main(String[] args) throws IOException {
    sid(""); // PBF string table index zero is reserved.
    // A headerless fragment like a single block from a planet file. Unlike the grid,
    // all eight groups share a block, and their ways omit optional metadata.
    try (DataOutputStream out =
        new DataOutputStream(Files.newOutputStream(Path.of("way-groups.pbf")))) {
      PrimitiveGroup.Builder[] groups = new PrimitiveGroup.Builder[8];
      for (int g = 0; g < groups.length; g++) {
        groups[g] = PrimitiveGroup.newBuilder();
        for (int i = 0; i < 8000; i++) {
          int index = g * 8000 + i;
          groups[g]
              .addWaysBuilder()
              .setId(WAY + index)
              .addRefs(NODE + index)
              .addRefs(i % 2 == 0 ? 1 : -1);
        }
      }
      data(out, groups);
    }

    PrimitiveGroup.Builder plain = PrimitiveGroup.newBuilder();
    for (int i = 0; i < 3; i++) {
      plain.addNodes(node(i));
    }
    try (DataOutputStream out = open("nodes.pbf", false)) {
      data(out, plain);
    }
    try (DataOutputStream out = open("dense.pbf", true)) {
      data(out, dense(0, 3));
    }
    try (DataOutputStream out = open("network.osm.pbf", true)) {
      for (int start = 0; start < 64000; start += 8000) {
        data(out, dense(start, 8000));
      }
      data(out, ways(), relations());
    }
  }

  private static int sid(String value) {
    return STRINGS.computeIfAbsent(value, key -> STRINGS.size());
  }

  private static Info edit(int i) {
    return Info.newBuilder()
        .setTimestamp(1_700_000_000L + i)
        .setChangeset(100000 + i)
        .setUid(42 + i % 2)
        .setUserSid(sid(i % 2 == 0 ? "writer-a" : "writer-b"))
        .setVersion(1 + i % 3)
        .build();
  }

  // A 320 x 200 grid in units of 10^-7 degrees (the default PBF granularity).
  private static Node node(int i) {
    Node.Builder node =
        Node.newBuilder()
            .setId(NODE + i)
            .setLat(121_234_567 + i / 320 * 10000)
            .setLon(-377_654_321 + i % 320 * 100000)
            .setInfo(edit(i));
    if (i % 320 == 0) {
      node.addKeys(sid("amenity")).addVals(sid("cafe"));
      node.addKeys(sid("name")).addVals(sid("Test Café"));
    } else if (i % 320 == 2) {
      node.addKeys(sid("amenity")).addVals(sid("bakery"));
    }
    return node.build();
  }

  private static PrimitiveGroup.Builder dense(int start, int count) {
    DenseNodes.Builder nodes = DenseNodes.newBuilder();
    Node last = Node.getDefaultInstance();
    for (int i = start; i < start + count; i++) {
      Node next = node(i);
      nodes
          .addId(next.getId() - last.getId())
          .addLat(next.getLat() - last.getLat())
          .addLon(next.getLon() - last.getLon());
      for (int k = 0; k < next.getKeysCount(); k++) {
        nodes.addKeysVals(next.getKeys(k)).addKeysVals(next.getVals(k));
      }
      nodes.addKeysVals(0);
      Info info = next.getInfo();
      nodes
          .getDenseinfoBuilder()
          .addVersion(info.getVersion())
          .addUid(info.getUid() - last.getInfo().getUid())
          .addUserSid(info.getUserSid() - last.getInfo().getUserSid())
          .addTimestamp(info.getTimestamp() - last.getInfo().getTimestamp())
          .addChangeset(info.getChangeset() - last.getInfo().getChangeset());
      last = next;
    }
    return PrimitiveGroup.newBuilder().setDense(nodes);
  }

  // Each way traverses 16 nodes, alternating direction to exercise signed reference deltas.
  private static PrimitiveGroup.Builder ways() {
    PrimitiveGroup.Builder ways = PrimitiveGroup.newBuilder();
    for (int i = 0; i < 4000; i++) {
      Way.Builder way = ways.addWaysBuilder().setId(WAY + i).setInfo(edit(i));
      way.addKeys(sid("name")).addVals(sid("Test Lane"));
      way.addKeys(sid("highway")).addVals(sid("service"));
      way.addKeys(sid("surface")).addVals(sid("gravel"));
      boolean reverse = i % 2 == 1;
      way.addRefs(NODE + 16 * i + (reverse ? 15 : 0));
      for (int j = 1; j < 16; j++) {
        way.addRefs(reverse ? -1 : 1);
      }
    }
    return ways;
  }

  private static PrimitiveGroup.Builder relations() {
    PrimitiveGroup.Builder relations = PrimitiveGroup.newBuilder();
    for (int i = 0; i < 100; i++) {
      long node = NODE + 32 * i;
      long way = WAY + 2 * i;
      Relation.Builder route = relations.addRelationsBuilder().setId(RELATION + i).setInfo(edit(i));
      route.addKeys(sid("type")).addVals(sid("route"));
      // Member IDs are deltas across all member types.
      route.addTypes(MemberType.NODE).addRolesSid(sid("start")).addMemids(node);
      route.addTypes(MemberType.WAY).addRolesSid(sid("forward")).addMemids(way - node);
      route.addTypes(MemberType.NODE).addRolesSid(sid("end")).addMemids(node + 31 - way);
      route.addTypes(MemberType.WAY).addRolesSid(sid("backward")).addMemids(way + 1 - (node + 31));
    }
    for (int i = 0; i < 100; i++) {
      Relation.Builder parent =
          relations.addRelationsBuilder().setId(RELATION + 100 + i).setInfo(edit(i));
      parent.addKeys(sid("type")).addVals(sid("route_master"));
      parent.addTypes(MemberType.RELATION).addRolesSid(sid("")).addMemids(RELATION + i);
    }
    return relations;
  }

  private static DataOutputStream open(String name, boolean dense) throws IOException {
    DataOutputStream out = new DataOutputStream(Files.newOutputStream(Path.of(name)));
    HeaderBlock.Builder header =
        HeaderBlock.newBuilder()
            .setWritingprogram("Sedona test fixtures")
            .addRequiredFeatures("OsmSchema-V0.6");
    if (dense) {
      header.addRequiredFeatures("DenseNodes");
    }
    write(out, "OSMHeader", Blob.newBuilder().setRaw(header.build().toByteString()).build());
    return out;
  }

  private static void data(DataOutputStream out, PrimitiveGroup.Builder... groups)
      throws IOException {
    PrimitiveBlock.Builder block = PrimitiveBlock.newBuilder();
    for (String value : STRINGS.keySet()) {
      block.getStringtableBuilder().addS(ByteString.copyFromUtf8(value));
    }
    for (PrimitiveGroup.Builder group : groups) {
      block.addPrimitivegroup(group);
    }
    byte[] raw = block.build().toByteArray();
    ByteArrayOutputStream compressed = new ByteArrayOutputStream();
    try (DeflaterOutputStream zlib = new DeflaterOutputStream(compressed)) {
      zlib.write(raw);
    }
    write(
        out,
        "OSMData",
        Blob.newBuilder()
            .setRawSize(raw.length)
            .setZlibData(ByteString.copyFrom(compressed.toByteArray()))
            .build());
  }

  private static void write(DataOutputStream out, String type, Blob blob) throws IOException {
    BlobHeader header =
        BlobHeader.newBuilder().setType(type).setDatasize(blob.getSerializedSize()).build();
    out.writeInt(header.getSerializedSize());
    header.writeTo(out);
    blob.writeTo(out);
  }
}
