package readren.consensus.persistence.nio2

/** Opaque 64-bit persistence-layer identifier distinguishing logical WAL streams multiplexed inside a shared [[engine.WalEngine]].\
 * Decouples durable storage from upper-layer consensus taxonomy: single-group deployments use [[WalStreamId.Default]], while Multi-Raft hosts map the Senate's consensus group and each Council onto disjoint [[WalStreamId]] values. */
opaque final type WalStreamId = Long

object WalStreamId {
	/** Default stream identifier (`0L`) used by single-group deployments. */
	val Default: WalStreamId = 0L

	/** Wraps a raw 64-bit integer as a [[WalStreamId]].
	 * @param value the raw 64-bit stream identifier.
	 * @return the wrapped [[WalStreamId]]. */
	inline def apply(value: Long): WalStreamId = value

	/** Structural equality evidence enabling strict equality checks between [[WalStreamId]] values. */
	given CanEqual[WalStreamId, WalStreamId] = CanEqual.derived

	/** Total ordering over [[WalStreamId]] values by signed 64-bit numeric value. */
	given Ordering[WalStreamId] = Ordering.Long

	extension (self: WalStreamId) {
		/** Returns the underlying 64-bit `Long` value without boxing. */
		inline def toLong: Long = self

		/** Formats this [[WalStreamId]] as a fixed-width 16-digit zero-padded lowercase hexadecimal string suitable for filenames. */
		def toHexString: String = f"${self}%016x"
	}
}
