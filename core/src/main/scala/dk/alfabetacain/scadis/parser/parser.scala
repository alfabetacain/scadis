package dk.alfabetacain.scadis.parser

import cats.Show
import cats.kernel.Eq
import scodec.Attempt
import scodec.Codec
import scodec.DecodeResult
import scodec.Err
import scodec.SizeBound
import scodec.bits.BitVector
import scodec.bits.ByteVector
import scodec.codecs

import java.nio.charset.StandardCharsets

sealed trait Value

object Value {
  final case class RString(value: String)     extends Value
  final case class RArray(value: List[Value]) extends Value
  final case class RLong(value: Long)         extends Value

  final case class RBulkString(value: Array[Byte]) extends Value {

    override def equals(that: Any): Boolean = {
      that match {
        case thatBS: RBulkString =>
          value.toList == thatBS.value.toList
        case _ => false
      }
    }
  }
  final case class RError(value: String) extends Value
  case object RNull                      extends Value

  given eqValue: Eq[Value] = Eq.instance {
    case (Value.RNull, Value.RNull)                              => true
    case (Value.RString(leftString), Value.RString(rightString)) => Eq[String].eqv(leftString, rightString)
    case (Value.RLong(leftNumber), Value.RLong(rightNumber))     => Eq[Long].eqv(leftNumber, rightNumber)
    case (leftErr: Value.RError, rightErr: Value.RError)         => Eq[String].eqv(leftErr.value, rightErr.value)
    case (leftBS: Value.RBulkString, rightBS: Value.RBulkString) =>
      Eq[List[Byte]].eqv(leftBS.value.toList, rightBS.value.toList)
    case (leftArr: Value.RArray, rightArr: Value.RArray) =>
      leftArr.value.zip(rightArr.value).map(tuple => eqValue.eqv(tuple._1, tuple._2)).fold(true)(_ && _)
    case _ => false
  }

  given showValue: Show[Value] = Show.show {
    case s: RString      => s.value
    case bs: RBulkString => s"RBulkString(${ByteVector(bs.value).toHex})"
    case number: RLong   => number.value.toString
    case RNull           => "RNull"
    case error: RError   => error.value
    case array: RArray   => array.value.map(Show[Value].show).mkString("\n")
  }

  private val simpleStringMarker = BitVector("+".getBytes(StandardCharsets.US_ASCII))
  private val integerMarker      = BitVector(":".getBytes(StandardCharsets.US_ASCII))
  private val bulkStringMarker   = BitVector("$".getBytes(StandardCharsets.US_ASCII))
  private val arrayMarker        = BitVector("*".getBytes(StandardCharsets.US_ASCII))
  private val errorMarker        = BitVector("-".getBytes(StandardCharsets.US_ASCII))
  private val commandTerminator  = ByteVector("\r\n".getBytes(StandardCharsets.US_ASCII))

  /**
   * Matches a constant marker byte, then decodes the remainder with `codec`.
   * The marker is consumed on decode and prepended on encode.
   *
   * The codec parameter is by-name and memoized to support mutually recursive
   * codec definitions (e.g. arrayCodec referencing combined).
   */
  private def marked[A](marker: BitVector, context: String)(codec: => Codec[A]): Codec[A] = {
    lazy val right: Codec[A] = codec
    codecs.constant(marker).withContext(context).consume(_ => right)(_ => ())
  }

  /**
   * Appends a CRLF terminator after the value decoded by `codec`.
   * The terminator is consumed on decode and appended on encode.
   */
  private def crlfAfter[A](codec: Codec[A]): Codec[A] =
    codec
      .flatZip(_ => codecs.constant(commandTerminator))
      .xmap(_._1, a => (a, ()))

  /**
   * Reads bytes until `delimiter` is found, decodes them with `valueCodec`,
   * and consumes the delimiter. On encode, appends the delimiter.
   */
  private def delimited[A](delimiter: ByteVector)(valueCodec: Codec[A]): Codec[A] =
    codecs.filtered(
      valueCodec,
      new Codec[BitVector] {
        override def sizeBound: SizeBound = SizeBound.unknown

        override def encode(value: BitVector): Attempt[BitVector] =
          Attempt.successful(value ++ delimiter.bits)

        override def decode(bits: BitVector): Attempt[DecodeResult[BitVector]] = {
          bits.bytes.indexOfSlice(delimiter) match {
            case -1 => Attempt.failure(Err("Delimiter not found"))
            case idx =>
              Attempt.successful(DecodeResult(
                bits.take(idx * 8L),
                bits.drop(idx * 8L + delimiter.bits.size)
              ))
          }
        }
      }
    )

  private val crlfTerminated: Codec[String] =
    delimited(commandTerminator)(codecs.utf8)

  val simpleStringCodec: Codec[RString] =
    marked(simpleStringMarker, "simple string marker")(crlfTerminated)
      .xmap(RString.apply, _.value)

  val errorCodec: Codec[RError] =
    marked(errorMarker, "error marker")(crlfTerminated)
      .xmap(RError.apply, _.value)

  private val crlfTerminatedLong: Codec[Long] = crlfTerminated.xmap(_.toLong, _.toString)

  val integerCodec: Codec[RLong] =
    marked(integerMarker, "number marker")(crlfTerminated)
      .xmap(s => RLong(s.toLong), _.value.toString)

  val nullArrayCodec: Codec[Value] = {
    codecs.constant(ByteVector("*-1\r\n".getBytes(StandardCharsets.US_ASCII))).withContext("null array")
      .xmap(_ => RNull, _ => ())
  }

  val nullStringCodec: Codec[Value] = {
    codecs.constant(ByteVector("$-1\r\n".getBytes(StandardCharsets.US_ASCII))).withContext("null bulk string")
      .xmap(_ => RNull, _ => ())
  }

  val bulkStringCodec: Codec[RBulkString] =
    marked(bulkStringMarker, "bulk string marker")(
      crlfAfter(codecs.variableSizeBytesLong(crlfTerminatedLong, codecs.bytes))
    ).xmap(
      bv => RBulkString(bv.toArray),
      bs => ByteVector(bs.value)
    )

  lazy val arrayCodec: Codec[RArray] =
    marked(arrayMarker, "array marker")(
      codecs.listOfN(crlfTerminatedLong.xmap(_.toInt, _.toLong), combined)
    ).xmap(RArray.apply, _.value)

  /**
   * Widens a codec for a specific `Value` subtype to `Codec[Value]`.
   * Uses `Typeable` for the runtime type check during encoding.
   */
  private def alt[A <: Value: scala.reflect.Typeable](codec: Codec[A], name: String): Codec[Value] =
    codec.widen(identity, {
      case a: A   => Attempt.successful(a)
      case other  => Attempt.failure(Err(s"Expected $name, but got $other"))
    })

  lazy val combined: Codec[Value] = codecs.choice(
    alt(simpleStringCodec, "SimpleString"),
    alt(integerCodec, "Integer"),
    alt(bulkStringCodec, "BulkString"),
    alt(arrayCodec, "Array"),
    alt(errorCodec, "Error"),
    nullStringCodec,
    nullArrayCodec,
  )
}
