package shadow.pgsql;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSession;
import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;

/**
 * Created by zilence on 23.08.14.
 */
public class SSLSocketIO implements IO {
    private static final ByteBuffer EMPTY_BUF = ByteBuffer.allocate(0);

    private final SocketChannel channel;
    private final SSLEngine ssl;

    // Both sslIn and in are kept in READ mode (position..limit contains unread data)
    private ByteBuffer sslIn;
    private ByteBuffer in;

    // sslOut is kept in WRITE mode between operations
    private ByteBuffer sslOut;

    private final ByteBuffer frameHeader = ByteBuffer.allocate(5);
    private final ByteBuffer recvBuffer = ByteBuffer.allocate(16384);
    private final Frame frame = new Frame();

    public SSLSocketIO(SocketChannel channel, SSLEngine ssl) {
        this.channel = channel;
        this.ssl = ssl;

        SSLSession session = ssl.getSession();

        this.sslIn = ByteBuffer.allocateDirect(Math.max(16384, session.getPacketBufferSize()));
        this.sslIn.flip();

        this.in = ByteBuffer.allocateDirect(Math.max(16384, session.getApplicationBufferSize()));
        this.in.flip();

        this.sslOut = ByteBuffer.allocateDirect(Math.max(16384, session.getPacketBufferSize()));
    }

    private void runDelegatedTasks() {
        Runnable task;
        while ((task = ssl.getDelegatedTask()) != null) {
            task.run();
        }
    }

    private void writeAll(ByteBuffer buf) throws IOException {
        while (buf.hasRemaining()) {
            if (channel.write(buf) < 0) {
                throw new EOFException();
            }
        }
    }

    private void growSslOut() {
        int newSize = Math.max(sslOut.capacity() * 2, ssl.getSession().getPacketBufferSize());
        sslOut = ByteBuffer.allocateDirect(newSize);
    }

    private void growAppIn() {
        int newSize = Math.max(in.capacity() * 2, ssl.getSession().getApplicationBufferSize());
        ByteBuffer bigger = ByteBuffer.allocateDirect(newSize);
        bigger.put(in);
        bigger.flip();
        in = bigger;
    }

    private void readMoreSslIn() throws IOException {
        int packetSize = ssl.getSession().getPacketBufferSize();
        if (sslIn.capacity() < packetSize || sslIn.remaining() == sslIn.capacity()) {
            int newSize = Math.max(Math.max(sslIn.capacity() * 2, packetSize), sslIn.remaining() + 4096);
            ByteBuffer bigger = ByteBuffer.allocateDirect(newSize);
            bigger.put(sslIn);
            sslIn = bigger;
        } else {
            sslIn.compact();
        }

        int read = channel.read(sslIn);
        sslIn.flip();
        if (read < 0) {
            throw new EOFException("EOF while reading TLS stream");
        }
    }

    private void wrapHandshakeStep() throws IOException {
        while (true) {
            sslOut.clear();
            SSLEngineResult res = ssl.wrap(EMPTY_BUF, sslOut);
            switch (res.getStatus()) {
                case OK:
                    sslOut.flip();
                    writeAll(sslOut);
                    sslOut.clear();
                    return;
                case BUFFER_OVERFLOW:
                    growSslOut();
                    break;
                case CLOSED:
                    throw new EOFException("TLS engine closed during wrap");
                default:
                    throw new IOException("Unexpected SSLEngine wrap status: " + res.getStatus());
            }
        }
    }

    private void unwrapStep() throws IOException {
        // Put `in` into write mode while preserving any unread application bytes
        in.compact();
        try {
            while (true) {
                if (!sslIn.hasRemaining()) {
                    readMoreSslIn();
                }

                SSLEngineResult res = ssl.unwrap(sslIn, in);
                switch (res.getStatus()) {
                    case OK:
                        return;
                    case BUFFER_UNDERFLOW:
                        readMoreSslIn();
                        break;
                    case BUFFER_OVERFLOW:
                        in.flip();
                        growAppIn();
                        in.compact();
                        break;
                    case CLOSED:
                        throw new EOFException("TLS peer closed connection");
                    default:
                        throw new IOException("Unexpected SSLEngine unwrap status: " + res.getStatus());
                }
            }
        } finally {
            in.flip();
        }
    }

    private void driveHandshake(SSLEngineResult.HandshakeStatus hs) throws IOException {
        while (hs != SSLEngineResult.HandshakeStatus.FINISHED
                && hs != SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING) {
            switch (hs) {
                case NEED_TASK:
                    runDelegatedTasks();
                    break;
                case NEED_WRAP:
                    wrapHandshakeStep();
                    break;
                case NEED_UNWRAP:
                    unwrapStep();
                    break;
                default:
                    throw new IOException("Unexpected TLS handshake status: " + hs);
            }
            hs = ssl.getHandshakeStatus();
        }
    }

    public void handshake() throws IOException {
        ssl.beginHandshake();
        driveHandshake(ssl.getHandshakeStatus());
    }

    void putLimit(ByteBuffer src, ByteBuffer dest) {
        int available = src.remaining();
        int needed = dest.remaining();
        int limit = src.limit();

        if (available > needed) {
            src.limit(src.position() + needed);
        }

        dest.put(src);

        src.limit(limit);
    }

    @Override
    public void send(ByteBuffer buf) throws IOException {
        while (buf.hasRemaining()) {
            sslOut.clear();
            SSLEngineResult result = ssl.wrap(buf, sslOut);

            switch (result.getStatus()) {
                case OK:
                    sslOut.flip();
                    writeAll(sslOut);
                    sslOut.clear();
                    SSLEngineResult.HandshakeStatus hs = result.getHandshakeStatus();
                    if (hs != SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING
                            && hs != SSLEngineResult.HandshakeStatus.FINISHED) {
                        driveHandshake(hs);
                    }
                    break;
                case BUFFER_OVERFLOW:
                    growSslOut();
                    break;
                case CLOSED:
                    throw new EOFException("TLS connection closed");
                default:
                    throw new IOException("Unexpected SSLEngine send status: " + result.getStatus());
            }
        }
    }

    static class Frame implements ProtocolFrame {
        char type;
        int size;
        ByteBuffer buffer;

        @Override
        public char getType() {
            return type;
        }

        @Override
        public int getSize() {
            return size;
        }

        @Override
        public ByteBuffer getBuffer() {
            return buffer;
        }
    }

    public ProtocolFrame nextFrame() throws IOException {
        frameHeader.clear();
        recv(frameHeader);

        frame.type = (char) frameHeader.get();
        frame.size = frameHeader.getInt() - 4;
        if (frame.size < 0) {
            throw new IOException("invalid protocol frame size: " + (frame.size + 4));
        }

        ByteBuffer buf;
        if (frame.size <= recvBuffer.capacity()) {
            buf = recvBuffer;
            buf.clear();
            buf.limit(frame.size);
        } else {
            buf = ByteBuffer.allocate(frame.size);
        }

        recv(buf);

        frame.buffer = buf;
        return frame;
    }

    void recv(ByteBuffer buf) throws IOException {
        while (buf.hasRemaining()) {
            if (in.hasRemaining()) {
                putLimit(in, buf);
            } else {
                unwrapStep();
                SSLEngineResult.HandshakeStatus hs = ssl.getHandshakeStatus();
                if (hs != SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING
                        && hs != SSLEngineResult.HandshakeStatus.FINISHED) {
                    driveHandshake(hs);
                }
            }
        }

        buf.flip();
    }

    @Override
    public boolean isOpen() {
        return channel.isOpen() && !ssl.isOutboundDone() && !ssl.isInboundDone();
    }

    @Override
    public void close() throws IOException {
        try {
            if (channel.isOpen() && !ssl.isOutboundDone()) {
                ssl.closeOutbound();
                while (!ssl.isOutboundDone()) {
                    sslOut.clear();
                    SSLEngineResult res = ssl.wrap(EMPTY_BUF, sslOut);
                    if (res.getStatus() == SSLEngineResult.Status.BUFFER_OVERFLOW) {
                        growSslOut();
                        continue;
                    }
                    sslOut.flip();
                    if (sslOut.hasRemaining()) {
                        writeAll(sslOut);
                    }
                    if (res.getStatus() == SSLEngineResult.Status.CLOSED) {
                        break;
                    }
                }
            }
        } catch (IOException ignored) {
            // socket may already be closed/broken
        } finally {
            channel.close();
        }
    }

    public static SSLSocketIO start(SocketChannel channel, SSLContext context, String host, int port) throws IOException {
        return start(channel, context, host, port, true);
    }

    public static SSLSocketIO start(SocketChannel channel, SSLContext context, String host, int port, boolean verifyHostname) throws IOException {
        SSLEngine engine = context.createSSLEngine(host, port);

        engine.setUseClientMode(true);
        if (verifyHostname) {
            SSLParameters params = engine.getSSLParameters();
            params.setEndpointIdentificationAlgorithm("HTTPS");
            engine.setSSLParameters(params);
        }

        SSLSocketIO io = new SSLSocketIO(channel, engine);
        io.handshake();
        return io;
    }
}
