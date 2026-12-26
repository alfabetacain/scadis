package dk.alfabetacain.scadis

import cats.effect.kernel.Async
import cats.effect.kernel.Resource
import dk.alfabetacain.scadis.codec.Decoder
import dk.alfabetacain.scadis.codec.Encoder
import fs2.io.net.Socket
import org.typelevel.log4cats.Logger

object Client {

  final case class Config(autoReconnect: Boolean)

  sealed trait KillClientFilter

  object KillClientFilter {
    final case class Id(value: Long) extends KillClientFilter
  }

  /** Single-node client. All commands go to one connection. */
  def make[F[_]: Async: Logger, I, O](
      connect: Resource[F, Socket[F]],
      config: Config,
      encoder: Encoder[I],
      decoder: Decoder[O]
  ): Resource[F, RedisClient[F, I, O]] = {
    Connection.make[F](connect, config.autoReconnect).map { conn =>
      new RedisClientImpl[F, I, O](new SingleNodeRouter[F](conn), encoder, decoder)
    }
  }
}
