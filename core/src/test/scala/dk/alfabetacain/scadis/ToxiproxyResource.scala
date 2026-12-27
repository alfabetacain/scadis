package dk.alfabetacain.scadis

import cats.effect.IO
import cats.effect.kernel.Resource
import eu.rekawek.toxiproxy.Proxy
import eu.rekawek.toxiproxy.ToxiproxyClient
import eu.rekawek.toxiproxy.model.ToxicDirection
import org.testcontainers.containers.Network
import org.testcontainers.toxiproxy.ToxiproxyContainer
import org.testcontainers.utility.DockerImageName

/**
 * Cats Effect Resource wrapper for Toxiproxy.
 *
 * Toxiproxy is a TCP proxy that can simulate network failures via its
 * HTTP API. Used for testing reconnect behavior by placing it between
 * the client and Redis.
 *
 * Usage:
 * {{{
 *   for {
 *     network <- Resource.eval(IO(Network.newNetwork()))
 *     _       <- Resource.onFinalize(IO(network.close()))
 *     redis   <- RedisContainer.make(Some(network), Some("redis"))
 *     toxi    <- ToxiproxyResource.make(network)
 *     proxy   <- toxi.proxy("redis-proxy", 8666, "redis", 6379)
 *     // Connect client to localhost:toxi.proxyPort(8666)
 *     _       <- toxi.cut(proxy)     // Cut the connection
 *     _       <- toxi.restore(proxy) // Restore it
 *   } yield ()
 * }}}
 */
class ToxiproxyResource(container: ToxiproxyContainer, client: ToxiproxyClient) {

  /**
   * Create a proxy.
   *
   * @param name proxy name (unique identifier)
   * @param listenPort port the proxy listens on (inside the toxiproxy container)
   * @param targetHost hostname of the target (routable from toxiproxy container)
   * @param targetPort port of the target service
   */
  def proxy(
      name: String,
      listenPort: Int,
      targetHost: String,
      targetPort: Int
  ): Resource[IO, Proxy] = {
    Resource.eval(IO {
      client.createProxy(name, s"0.0.0.0:$listenPort", s"$targetHost:$targetPort")
    })
  }

  /** Cut the connection through this proxy (simulates network failure). */
  def cut(proxy: Proxy): IO[Unit] =
    IO {
      val _ = proxy.toxics().bandwidth("CUT_DOWNSTREAM", ToxicDirection.DOWNSTREAM, 0)
      val _ = proxy.toxics().bandwidth("CUT_UPSTREAM", ToxicDirection.UPSTREAM, 0)
    }

  /** Restore the connection through this proxy. */
  def restore(proxy: Proxy): IO[Unit] =
    IO {
      proxy.toxics().get("CUT_DOWNSTREAM").remove()
      proxy.toxics().get("CUT_UPSTREAM").remove()
    }

  /** Get the host-mapped port for connecting to a proxy. */
  def proxyPort(listenPort: Int): Int =
    container.getMappedPort(listenPort)
}

object ToxiproxyResource {

  def make(network: Network): Resource[IO, ToxiproxyResource] = {
    for {
      container <- Resource.eval(IO(
        new ToxiproxyContainer(DockerImageName.parse("ghcr.io/shopify/toxiproxy:2.9.0"))
          .withNetwork(network)
      ))
      _ <- Resource.make(IO(container.start()))(_ => IO(container.stop()))
      client <- Resource.eval(IO(
        new ToxiproxyClient(container.getHost, container.getControlPort)
      ))
    } yield new ToxiproxyResource(container, client)
  }
}
