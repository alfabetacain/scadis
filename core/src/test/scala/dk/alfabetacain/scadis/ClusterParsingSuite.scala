package dk.alfabetacain.scadis

import dk.alfabetacain.scadis.Cluster.{crc16, keyToSlot, parseNode, parseSlot}
import dk.alfabetacain.scadis.ClusterClient.MovedMatch
import dk.alfabetacain.scadis.parser.Value
import munit.FunSuite

import java.nio.charset.StandardCharsets

class ClusterParsingSuite extends FunSuite {

  // === CRC16 test vectors ===
  // CRC-16/CCITT-FALSE: poly=0x1021, init=0x0000
  // Known: CRC16("123456789") = 0x31C3 = 12739

  test("crc16: empty input is 0") {
    assertEquals(crc16(Array.empty), 0)
  }

  test("crc16: '123456789' equals 0x31C3 (12739)") {
    val bytes = "123456789".getBytes(StandardCharsets.UTF_8)
    assertEquals(crc16(bytes), 0x31C3)
  }

  test("crc16: single byte 0x00") {
    assertEquals(crc16(Array[Byte](0)), 0)
  }

  test("keyToSlot: result is always in 0-16383") {
    val keys = List("foo", "bar", "baz", "hello world", "", "a", "∞")
    keys.foreach { k =>
      val slot = keyToSlot(k.getBytes(StandardCharsets.UTF_8))
      assert(slot >= 0 && slot < 16384, s"key '$k' mapped to slot $slot, expected 0-16383")
    }
  }

  test("keyToSlot: deterministic — same key always maps to same slot") {
    val key = "my-key".getBytes(StandardCharsets.UTF_8)
    assertEquals(keyToSlot(key), keyToSlot(key))
  }

  // === MOVED parsing (cats-parse) ===

  test("MovedMatch: parses IPv4 MOVED error") {
    val err = Value.RError("MOVED 3999 127.0.0.1:6381")
    MovedMatch.unapply(err) match {
      case Some(moved) =>
        assertEquals(moved.hash, 3999)
        assertEquals(moved.host, Some("127.0.0.1"))
        assertEquals(moved.port, 6381)
      case None => fail("Expected MOVED to parse")
    }
  }

  test("MovedMatch: parses IPv6 bracketed MOVED error") {
    val err = Value.RError("MOVED 1234 [::1]:6379")
    MovedMatch.unapply(err) match {
      case Some(moved) =>
        assertEquals(moved.hash, 1234)
        assertEquals(moved.host, Some("[::1]"))
        assertEquals(moved.port, 6379)
      case None => fail("Expected MOVED to parse")
    }
  }

  test("MovedMatch: parses empty host") {
    val err = Value.RError("MOVED 0 :6379")
    MovedMatch.unapply(err) match {
      case Some(moved) =>
        assertEquals(moved.hash, 0)
        assertEquals(moved.host, None)
        assertEquals(moved.port, 6379)
      case None => fail("Expected MOVED to parse")
    }
  }

  test("MovedMatch: rejects non-MOVED errors") {
    assertEquals(MovedMatch.unapply(Value.RError("ERR unknown command")), None)
    assertEquals(MovedMatch.unapply(Value.RError("ASK 1234 127.0.0.1:6381")), None)
    assertEquals(MovedMatch.unapply(Value.RString("MOVED 1234 127.0.0.1:6381")), None)
  }

  test("MovedMatch: rejects malformed MOVED") {
    assertEquals(MovedMatch.unapply(Value.RError("MOVED")), None)
    assertEquals(MovedMatch.unapply(Value.RError("MOVED abc 127.0.0.1:6381")), None)
    assertEquals(MovedMatch.unapply(Value.RError("MOVED 1234 127.0.0.1")), None)
    assertEquals(MovedMatch.unapply(Value.RError("MOVED 1234 127.0.0.1:abc")), None)
  }

  // === parseSlot with replicas ===

  private def bs(s: String): Value.RBulkString =
    Value.RBulkString(s.getBytes(StandardCharsets.UTF_8))

  private def nodeArray(host: String, port: Int, id: String): Value.RArray =
    Value.RArray(List(bs(host), Value.RLong(port.toLong), bs(id)))

  test("parseSlot: master only, no replicas") {
    val input = Value.RArray(List(
      Value.RLong(0),
      Value.RLong(5460),
      nodeArray("127.0.0.1", 7000, "master-id")
    ))
    parseSlot(input) match {
      case Some(slot) =>
        assertEquals(slot.start, 0)
        assertEquals(slot.end, 5460)
        assertEquals(slot.master.port, 7000)
        assertEquals(slot.master.nodeId, "master-id")
        assertEquals(slot.replicas, List.empty)
      case None => fail("Expected slot to parse")
    }
  }

  test("parseSlot: master with replicas") {
    val input = Value.RArray(List(
      Value.RLong(0),
      Value.RLong(5460),
      nodeArray("127.0.0.1", 7000, "master-id"),
      nodeArray("127.0.0.1", 7001, "replica-1"),
      nodeArray("127.0.0.1", 7002, "replica-2")
    ))
    parseSlot(input) match {
      case Some(slot) =>
        assertEquals(slot.replicas.size, 2)
        assertEquals(slot.replicas.head.port, 7001)
        assertEquals(slot.replicas.head.nodeId, "replica-1")
        assertEquals(slot.replicas(1).port, 7002)
      case None => fail("Expected slot to parse")
    }
  }

  test("parseSlot: skips unparseable replicas") {
    val input = Value.RArray(List(
      Value.RLong(0),
      Value.RLong(5460),
      nodeArray("127.0.0.1", 7000, "master-id"),
      Value.RString("not-a-node-array"),  // malformed replica
      nodeArray("127.0.0.1", 7001, "replica-1")
    ))
    parseSlot(input) match {
      case Some(slot) =>
        assertEquals(slot.replicas.size, 1, "Should skip malformed replica")
        assertEquals(slot.replicas.head.nodeId, "replica-1")
      case None => fail("Expected slot to parse")
    }
  }

  test("parseSlot: rejects too-short input") {
    assertEquals(parseSlot(Value.RArray(List(Value.RLong(0)))), None)
    assertEquals(parseSlot(Value.RArray(List(Value.RLong(0), Value.RLong(100)))), None)
  }

  test("parseNode: empty host becomes None") {
    val input = Value.RArray(List(bs(""), Value.RLong(7000), bs("node-id")))
    parseNode(input) match {
      case Some(node) =>
        assertEquals(node.host, None)
        assertEquals(node.port, 7000)
      case None => fail("Expected node to parse")
    }
  }
}
