package readren.channel.nio2

import java.nio.channels.AsynchronousSocketChannel

/** The origin of an [[AsynchronousSocketChannel]] connection managed by the NIO.2 transport layer. */
enum ChannelOrigin {
	/** The channel was initiated locally by an outbound connect (client side). */
	case INITIATED
	/** The channel was accepted locally from an inbound listener (server side). */
	case ACCEPTED
}