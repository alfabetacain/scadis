package dk.alfabetacain.scadis

import dk.alfabetacain.scadis.parser.Value

/**
 * Base class for all exceptions thrown by scadis.
 *
 * Catch `ScadisException` to handle any error from this library,
 * or one of the subcategories (`ClusterException`, `ProtocolException`)
 * for more precise handling.
 */
sealed abstract class ScadisException(message: String, cause: Throwable = null)
    extends RuntimeException(message, cause)

// --- Connection-level ---

/** The connection was closed — either explicitly or due to a network error. */
final class ConnectionClosedException extends ScadisException("Connection closed")

// --- Protocol-level (encoding/decoding) ---

/** Base for errors in RESP encoding or decoding. */
sealed abstract class ProtocolException(message: String) extends ScadisException(message)

/** The server returned a response that doesn't match the expected type. */
final class UnexpectedResponseException(value: Value)
    extends ProtocolException(s"Unexpected response: $value")

/** Failed to encode a command into RESP bytes. */
final class EncodingException(message: String) extends ProtocolException(message)

/** Failed to decode a server response into the expected type. */
final class DecodingException(message: String) extends ProtocolException(message)

// --- Cluster-level ---

/** Base for all cluster-related errors. */
sealed abstract class ClusterException(message: String) extends ScadisException(message)

/** The cluster is down (CLUSTERDOWN error from Redis). */
final class ClusterDownException(message: String) extends ClusterException(message)

/**
 * A multi-key command was sent with keys that hash to different slots.
 * Use hash tags ({...}) to co-locate keys in the same slot.
 */
final class CrossSlotException(message: String) extends ClusterException(message)

/** Too many MOVED/ASK redirects — the slot map may be stale or the cluster is misconfigured. */
final class TooManyRedirectsException(message: String) extends ClusterException(message)

/** Failed to parse a MOVED or ASK redirect directive. */
final class RedirectParseException(message: String) extends ClusterException(message)

/** No slot mapping exists for the given slot — the slot map may not be initialized. */
final class SlotNotFoundException(slot: Int)
    extends ClusterException(s"No slot mapping found for slot $slot")

/** The cluster state is invalid — e.g. CLUSTER SLOTS returned unexpected data. */
final class ClusterStateException(message: String) extends ClusterException(message)
