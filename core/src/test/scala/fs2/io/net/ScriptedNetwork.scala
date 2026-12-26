package fs2.io.net

import cats.effect.IO
import cats.effect.kernel.Resource
import com.comcast.ip4s.*
import fs2.Stream
import fs2.io.net.tls.TLSContext

import java.util.concurrent.ThreadFactory
import scala.annotation.nowarn

/**
 * Test-only factory for a scripted [[Network]][IO].
 *
 * `Network` is a sealed trait, so instances can only be created from inside
 * package `fs2`. `Network.UnsealedNetwork` (`private[fs2]`) is the extension
 * point fs2 itself uses for alternative implementations; this file lives in
 * `fs2.io.net` to reach it (nested packages share `private[fs2]` access, the
 * same way fs2's own `NetworkPlatform.scala` reaches `AsyncNetwork`).
 *
 * Only `connect` is implemented for real — it delegates to the supplied
 * function so tests can script per-address outcomes (succeed with a FakeSocket,
 * fail with a connect error, etc.). Every other member raises
 * UnsupportedOperationException: the cluster client under test never calls them.
 */
object ScriptedNetwork {

  @nowarn("cat=deprecation")
  def make(connectFn: GenSocketAddress => Resource[IO, Socket[IO]]): Network[IO] =
    new Network.UnsealedNetwork[IO] {

      override def connect(
          address: GenSocketAddress,
          options: List[SocketOption]
      ): Resource[IO, Socket[IO]] =
        connectFn(address)

      override def bind(
          address: GenSocketAddress,
          options: List[SocketOption]
      ): Resource[IO, ServerSocket[IO]] =
        unsupported("bind")

      override def bindAndAccept(
          address: GenSocketAddress,
          options: List[SocketOption]
      ): Stream[IO, Socket[IO]] =
        Stream.raiseError[IO](new UnsupportedOperationException("ScriptedNetwork.bindAndAccept"))

      override def bindDatagramSocket(
          address: GenSocketAddress,
          options: List[SocketOption]
      ): Resource[IO, DatagramSocket[IO]] =
        unsupported("bindDatagramSocket")

      override def tlsContext: TLSContext.Builder[IO] =
        throw new UnsupportedOperationException("ScriptedNetwork.tlsContext")

      override def dns: Dns[IO] =
        throw new UnsupportedOperationException("ScriptedNetwork.dns")

      override def interfaces: NetworkInterfaces[IO] =
        throw new UnsupportedOperationException("ScriptedNetwork.interfaces")

      override def client(
          to: SocketAddress[Host],
          options: List[SocketOption]
      ): Resource[IO, Socket[IO]] =
        connect(to, options)

      override def server(
          address: Option[Host],
          port: Option[Port],
          options: List[SocketOption]
      ): Stream[IO, Socket[IO]] =
        Stream.raiseError[IO](new UnsupportedOperationException("ScriptedNetwork.server"))

      override def serverResource(
          address: Option[Host],
          port: Option[Port],
          options: List[SocketOption]
      ): Resource[IO, (SocketAddress[IpAddress], Stream[IO, Socket[IO]])] =
        unsupported("serverResource")

      override def openDatagramSocket(
          address: Option[Host],
          port: Option[Port],
          options: List[DatagramSocketOption],
          protocolFamily: Option[DatagramSocketGroup.ProtocolFamily]
      ): Resource[IO, DatagramSocket[IO]] =
        unsupported("openDatagramSocket")

      override def socketGroup(
          threadCount: Int,
          threadFactory: ThreadFactory
      ): Resource[IO, SocketGroup[IO]] =
        unsupported("socketGroup")

      override def datagramSocketGroup(
          threadFactory: ThreadFactory
      ): Resource[IO, DatagramSocketGroup[IO]] =
        unsupported("datagramSocketGroup")

      private def unsupported[A](name: String): Resource[IO, A] =
        Resource.eval(IO.raiseError(new UnsupportedOperationException(s"ScriptedNetwork.$name")))
    }
}
