package shadow.pgsql;

import org.apache.commons.pool2.impl.DefaultPooledObject;
import org.junit.Test;
import shadow.pgsql.types.*;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.*;

public class ProtocolAndCodecUnitTest {

    /**
     * Minimal in-memory IO for protocol unit testing without a live PostgreSQL server.
     */
    static class MockIO implements IO {
        final Queue<ProtocolFrame> frames = new ArrayDeque<>();
        final List<byte[]> sent = new ArrayList<>();
        boolean open = true;
        IOException failOnSend = null;

        void enqueue(char type, byte[] payload) {
            ByteBuffer buf = ByteBuffer.wrap(payload);
            frames.add(new ProtocolFrame() {
                @Override
                public char getType() {
                    return type;
                }

                @Override
                public int getSize() {
                    return payload.length;
                }

                @Override
                public ByteBuffer getBuffer() {
                    return buf;
                }
            });
        }

        void enqueueReady(char txState) {
            enqueue('Z', new byte[]{(byte) txState});
        }

        void enqueueCommandComplete(String tag) {
            byte[] b = tag.getBytes(StandardCharsets.UTF_8);
            byte[] payload = Arrays.copyOf(b, b.length + 1);
            enqueue('C', payload);
        }

        void enqueueParameterStatus(String key, String value) {
            byte[] kb = key.getBytes(StandardCharsets.UTF_8);
            byte[] vb = value.getBytes(StandardCharsets.UTF_8);
            ByteBuffer buf = ByteBuffer.allocate(kb.length + 1 + vb.length + 1);
            buf.put(kb).put((byte) 0).put(vb).put((byte) 0);
            enqueue('S', buf.array());
        }

        void enqueueError(String severity, String code, String message) {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            writeField(out, 'S', severity);
            writeField(out, 'C', code);
            writeField(out, 'M', message);
            out.write(0);
            enqueue('E', out.toByteArray());
        }

        private void writeField(ByteArrayOutputStream out, char key, String val) {
            out.write((byte) key);
            byte[] b = val.getBytes(StandardCharsets.UTF_8);
            out.write(b, 0, b.length);
            out.write(0);
        }

        void enqueueRowDescription(String colName, int typeOid, short formatCode) {
            byte[] nb = colName.getBytes(StandardCharsets.UTF_8);
            ByteBuffer buf = ByteBuffer.allocate(2 + nb.length + 1 + 18);
            buf.putShort((short) 1);
            buf.put(nb).put((byte) 0);
            buf.putInt(0); // tableOid
            buf.putShort((short) 0); // attnum
            buf.putInt(typeOid);
            buf.putShort((short) -1); // typeSize
            buf.putInt(-1); // typeMod
            buf.putShort(formatCode);
            enqueue('T', buf.array());
        }

        void enqueueInt4Row(int value) {
            ByteBuffer buf = ByteBuffer.allocate(2 + 4 + 4);
            buf.putShort((short) 1);
            buf.putInt(4);
            buf.putInt(value);
            enqueue('D', buf.array());
        }

        @Override
        public ProtocolFrame nextFrame() throws IOException {
            ProtocolFrame f = frames.poll();
            if (f == null) {
                throw new EOFException("no more mock frames");
            }
            return f;
        }

        @Override
        public void send(ByteBuffer buf) throws IOException {
            if (failOnSend != null) {
                throw failOnSend;
            }
            byte[] bytes = new byte[buf.remaining()];
            buf.get(bytes);
            sent.add(bytes);
        }

        @Override
        public boolean isOpen() {
            return open;
        }

        @Override
        public void close() {
            open = false;
        }
    }

    private Database makeDummyDb() {
        return new Database(new DatabaseConfig("localhost", 5432).setUser("test").noSchema());
    }

    private Connection makeReadyConnection(MockIO io) throws IOException {
        Connection con = new Connection(makeDummyDb(), io);
        con.state = ConnectionState.READY;
        con.txState = TransactionStatus.IDLE;
        return con;
    }

    @Test
    public void testSqlParseParamCount() {
        assertEquals(0, SQL.parseParamCount("SELECT 1"));
        assertEquals(3, SQL.parseParamCount("UPDATE something SET a = $1, b=$2 WHERE a=$3"));
        assertEquals(1, SQL.parseParamCount("SELECT 'Price: $100', $1"));
        assertEquals(0, SQL.parseParamCount("SELECT '$99999'"));
        assertEquals(1, SQL.parseParamCount("SELECT E'it\\'s $100', $1"));
        assertEquals(2, SQL.parseParamCount("SELECT $$hello $50 world$$, $2"));
        assertEquals(0, SQL.parseParamCount("SELECT $fn$ BEGIN RETURN $1; END; $fn$"));
        assertEquals(2, SQL.parseParamCount("SELECT /* $99 /* nested $88 */ $77 */ $1 -- $66\n + $2"));
        assertEquals(1, SQL.parseParamCount("SELECT \"$9\" FROM t WHERE a = $1"));
        assertEquals(0, SQL.parseParamCount("SELECT foo$1 FROM bar"));

        try {
            SQL.parseParamCount("SELECT $40000");
            fail("expected overflow for > 32767 params");
        } catch (IllegalStateException expected) {
        }
    }

    @Test
    public void testStatementResultRowsAffected() {
        assertEquals(0, new StatementResult("CREATE TABLE").getRowsAffected());
        assertEquals(0, new StatementResult("DROP TABLE").getRowsAffected());
        assertEquals(0, new StatementResult("ALTER TABLE").getRowsAffected());
        assertEquals(0, new StatementResult("TRUNCATE TABLE").getRowsAffected());
        assertEquals(0, new StatementResult("DISCARD ALL").getRowsAffected());
        assertEquals(0, new StatementResult("DO").getRowsAffected());
        assertEquals(0, new StatementResult("").getRowsAffected());
        assertEquals(5, new StatementResult("INSERT 0 5").getRowsAffected());
        assertEquals(3, new StatementResult("UPDATE 3").getRowsAffected());
        assertEquals(0, new StatementResult("DELETE 0").getRowsAffected());
        assertEquals(3_000_000_000L, new StatementResult("DELETE 3000000000").getRowsAffectedLong());
    }

    @Test
    public void testHelpersOneRowAndOneColumnWithNull() {
        // Single NULL value is valid
        Object s1 = Helpers.ONE_ROW.init();
        s1 = Helpers.ONE_ROW.add(s1, null);
        assertNull(Helpers.ONE_ROW.complete(s1));

        // NULL followed by second row must throw
        try {
            Helpers.ONE_ROW.add(s1, "second");
            fail("expected IllegalStateException for second row after null");
        } catch (IllegalStateException expected) {
        }

        // Single NULL column is valid
        ColumnInfo col = new ColumnInfo("a", 0, 0, Types.OID_INT4, 4, -1);
        Object c1 = Helpers.ONE_COLUMN.init();
        c1 = Helpers.ONE_COLUMN.add(c1, col, 0, null);
        assertNull(Helpers.ONE_COLUMN.complete(c1));

        // NULL column followed by second column must throw
        try {
            Helpers.ONE_COLUMN.add(c1, col, 1, 42);
            fail("expected IllegalStateException for second column after null");
        } catch (IllegalStateException expected) {
        }
    }

    @Test
    public void testUtf8ReadStringAndCstring() throws IOException {
        MockIO io = new MockIO();
        String expected = "äöü ß 日本語 🚀";
        io.enqueueParameterStatus("test_param", expected);
        io.enqueueReady('I');

        Connection con = makeReadyConnection(io);
        char next = con.input.readNextCommand();
        assertEquals('Z', next);
        assertEquals(expected, con.getParameterValue("test_param"));

        // cstring rejects NUL bytes
        try {
            con.output.cstring("abc\0def");
            fail("expected IllegalArgumentException for embedded NUL");
        } catch (IllegalArgumentException expectedEx) {
            con.output.reset();
        }
    }

    @Test
    public void testAuthHandlerInvokedForCleartextAndMd5() throws IOException {
        // Cleartext auth (code = 3, 0 extra bytes)
        MockIO io1 = new MockIO();
        ByteBuffer authCleartext = ByteBuffer.allocate(4).putInt(3);
        io1.enqueue('R', authCleartext.array());
        io1.enqueue('R', ByteBuffer.allocate(4).putInt(0).array());
        io1.enqueueReady('I');

        AtomicInteger seenCode = new AtomicInteger(-1);
        Connection con1 = new Connection(makeDummyDb(), io1);
        con1.startup(Collections.singletonMap("user", "u"), (con, type, buf) -> {
            seenCode.set(type);
            assertEquals(0, buf.remaining());
        });
        assertEquals(3, seenCode.get());
        assertTrue(con1.isReady());

        // MD5 auth (code = 5, 4-byte salt)
        MockIO io2 = new MockIO();
        ByteBuffer authMd5 = ByteBuffer.allocate(8).putInt(5).put(new byte[]{1, 2, 3, 4});
        io2.enqueue('R', authMd5.array());
        io2.enqueue('R', ByteBuffer.allocate(4).putInt(0).array());
        io2.enqueueReady('I');

        byte[] capturedSalt = new byte[4];
        Connection con2 = new Connection(makeDummyDb(), io2);
        con2.startup(Collections.singletonMap("user", "u"), (con, type, buf) -> {
            assertEquals(5, type);
            assertEquals(4, buf.remaining());
            buf.get(capturedSalt);
        });
        assertArrayEquals(new byte[]{1, 2, 3, 4}, capturedSalt);
        assertTrue(con2.isReady());
    }

    @Test
    public void testAsyncParameterStatusMidExecute() throws IOException {
        MockIO io = new MockIO();
        io.enqueue('1', new byte[0]);
        io.enqueue('2', new byte[0]);
        io.enqueueParameterStatus("TimeZone", "UTC");
        io.enqueueCommandComplete("SET");
        io.enqueueReady('I');

        Connection con = makeReadyConnection(io);
        StatementResult res = con.execute(SQL.statement("SET TimeZone = 'UTC'").create());
        assertEquals("SET", res.getTag());
        assertEquals("UTC", con.getParameterValue("TimeZone"));
        assertTrue(con.isReady());
    }

    @Test
    public void testUnsupportedColumnTypeDrainsAndKeepsConnectionReady() throws IOException {
        MockIO io = new MockIO();
        io.enqueue('1', new byte[0]);
        io.enqueue('2', new byte[0]);
        io.enqueueRowDescription("bad_col", 999999, (short) 1); // unknown OID
        io.enqueueInt4Row(42);
        io.enqueueCommandComplete("SELECT 1");
        io.enqueueReady('I');

        Connection con = makeReadyConnection(io);
        try {
            con.query(SQL.query("SELECT bad_col FROM t").create());
            fail("expected exception for unknown OID");
        } catch (IllegalStateException expected) {
            assertTrue(expected.getCause() instanceof IllegalArgumentException);
        }

        // All frames drained up to 'Z' and connection is still READY!
        assertTrue(io.frames.isEmpty());
        assertTrue(con.isReady());
    }

    @Test
    public void testTextOnlyDecoderInOneShotQueryFailsCleanly() throws IOException {
        TypeHandler textOnly = new TypeHandler() {
            @Override public int getTypeOid() { return Types.OID_INT4; }
            @Override public String getTypeName() { return "int4"; }
            @Override public boolean supportsBinary() { return false; }
            @Override public void encodeBinary(Connection con, ProtocolOutput output, Object param) {}
            @Override public Object decodeBinary(Connection con, ColumnInfo field, ByteBuffer buf, int size) { return null; }
            @Override public String encodeToString(Connection con, Object param) { return param.toString(); }
            @Override public Object decodeString(Connection con, ColumnInfo field, String value) { return Integer.valueOf(value); }
        };

        TypeRegistry reg = TypeRegistry.copyDefault().registerTypeHandler(textOnly).build();
        MockIO io = new MockIO();
        io.enqueue('1', new byte[0]);
        io.enqueue('2', new byte[0]);
        io.enqueueRowDescription("x", Types.OID_INT4, (short) 1); // server sending binary
        io.enqueueInt4Row(123);
        io.enqueueCommandComplete("SELECT 1");
        io.enqueueReady('I');

        Connection con = makeReadyConnection(io);
        try {
            con.query(SQL.query("SELECT 1").withTypeRegistry(reg).create());
            fail("expected failure for text-only decoder on binary response");
        } catch (IllegalStateException expected) {
            assertTrue(expected.getCause().getMessage().contains("does not support binary"));
        }
        assertTrue(io.frames.isEmpty());
        assertTrue(con.isReady());
    }

    @Test
    public void testMidStreamIoFailureMarksConnectionError() throws IOException {
        MockIO io = new MockIO();
        io.enqueue('1', new byte[0]);
        io.enqueue('2', new byte[0]);
        // EOF before 'Z'

        Connection con = makeReadyConnection(io);
        try {
            con.query(SQL.query("SELECT 1").create());
            fail("expected EOFException");
        } catch (EOFException expected) {
        }
        assertEquals(ConnectionState.ERROR, con.state);
        assertFalse(con.isReady());
    }

    @Test
    public void testPrepareErrorDoesNotLeakOpenStatementsAndCloseIsIdempotent() throws IOException {
        MockIO io = new MockIO();
        io.enqueueError("ERROR", "42P01", "relation does not exist");
        io.enqueueReady('I');

        Connection con = makeReadyConnection(io);
        try {
            con.prepare(SQL.query("SELECT * FROM nope").create());
            fail("expected CommandException");
        } catch (CommandException expected) {
            assertTrue(expected.getMessage().contains("Code: 42P01"));
        }
        assertEquals(0, con.openStatements);
        assertTrue(con.isReady());

        // Successful prepare + double close
        io.enqueue('1', new byte[0]);
        io.enqueue('t', new byte[]{0, 0}); // 0 params
        io.enqueue('n', new byte[0]); // NoData
        io.enqueueReady('I');

        PreparedSQL ps = con.prepare(SQL.statement("DELETE FROM t").create());
        assertEquals(1, con.openStatements);

        io.enqueue('3', new byte[0]);
        io.enqueueReady('I');
        ps.close();
        assertEquals(0, con.openStatements);
        assertTrue(con.isReady());

        // Second close must be a no-op (no frames needed!)
        ps.close();
        assertEquals(0, con.openStatements);
        assertTrue(con.isReady());
    }

    @Test
    public void testEmptyQueryResponse() throws IOException {
        MockIO io = new MockIO();
        io.enqueue('1', new byte[0]);
        io.enqueue('2', new byte[0]);
        io.enqueue('I', new byte[0]);
        io.enqueueReady('I');

        Connection con = makeReadyConnection(io);
        StatementResult res = con.execute(SQL.statement("").create());
        assertEquals("", res.getTag());
        assertEquals(0, res.getRowsAffected());
        assertTrue(con.isReady());
    }

    @Test
    public void testNBaseNanAndInfinityThrow() throws IOException {
        MockIO io = new MockIO();
        Connection con = makeReadyConnection(io);
        for (int specialSign : new int[]{0xC000, 0xD000, 0xF000}) {
            ByteBuffer buf = ByteBuffer.allocate(8);
            buf.putShort((short) 0); // ndigits
            buf.putShort((short) 0); // weight
            buf.putShort((short) specialSign); // sign
            buf.putShort((short) 0); // dscale
            buf.flip();
            try {
                Types.NUMERIC.decodeBinary(con, null, buf, 8);
                fail("expected ArithmeticException for sign 0x" + Integer.toHexString(specialSign));
            } catch (ArithmeticException expected) {
            }
        }
    }

    @Test
    public void testNumericBinaryAcceptsVariousNumbers() throws IOException {
        MockIO io = new MockIO();
        Connection con = makeReadyConnection(io);
        for (Object num : Arrays.asList(1, 2L, (short) 3, 4.5d, 1.25f, BigInteger.TEN, new BigDecimal("123.45"))) {
            con.output.reset();
            Types.NUMERIC.encodeBinary(con, con.output, num);
        }
        con.output.reset();
    }

    @Test
    public void testIntBoundsAndDecodeString() throws IOException {
        MockIO io = new MockIO();
        Connection con = makeReadyConnection(io);

        // Int2 overflow throws
        try {
            Types.INT2.encodeBinary(con, con.output, 40000L);
            fail("expected overflow for int2");
        } catch (IllegalArgumentException expected) {
            con.output.reset();
        }
        assertEquals((short) 42, Types.INT2.decodeString(con, null, "42"));

        // Int4 overflow throws
        try {
            Types.INT4.encodeBinary(con, con.output, 3_000_000_000L);
            fail("expected overflow for int4");
        } catch (IllegalArgumentException expected) {
            con.output.reset();
        }

        // OID allows unsigned 32-bit values
        Types.OID.encodeBinary(con, con.output, 3_000_000_000L);
        con.output.reset();

        // Int8 decodeString returns Long (even > Integer.MAX_VALUE)
        assertEquals(Long.valueOf(5_000_000_000L), Types.INT8.decodeString(con, null, "5000000000"));
    }

    @Test
    public void testTimestampAndDateInfinityThrow() throws IOException {
        MockIO io = new MockIO();
        Connection con = makeReadyConnection(io);

        ByteBuffer posInfTs = ByteBuffer.allocate(8).putLong(Long.MAX_VALUE);
        posInfTs.flip();
        try {
            Types.TIMESTAMPTZ.decodeBinary(con, null, posInfTs, 8);
            fail("expected ArithmeticException for timestamp infinity");
        } catch (ArithmeticException expected) {
        }

        ByteBuffer negInfDate = ByteBuffer.allocate(4).putInt(Integer.MIN_VALUE);
        negInfDate.flip();
        try {
            Types.DATE.decodeBinary(con, null, negInfDate, 4);
            fail("expected ArithmeticException for date -infinity");
        } catch (ArithmeticException expected) {
        }
    }

    @Test
    public void testTypedArrayNullsAndEmptyAndNewOids() throws IOException {
        // New OIDs supported
        assertEquals(1000, TypedArray.arrayOidForType(Types.BOOL));
        assertEquals(2951, TypedArray.arrayOidForType(Types.UUID));
        assertEquals(1182, TypedArray.arrayOidForType(Types.DATE));
        assertEquals(-1, TypedArray.arrayOidForType(Types.HSTORE));

        // Empty string array decodeString
        String[] empty = (String[]) Types.TEXT_ARRAY.decodeString(null, null, "{}");
        assertEquals(0, empty.length);

        // Encode/decode binary array containing null
        MockIO io = new MockIO();
        Connection con = makeReadyConnection(io);
        Types.TEXT_ARRAY.encodeBinary(con, con.output, Arrays.asList("a", null, "b"));
        con.output.flushAndReset();
        byte[] encoded = io.sent.get(0);

        ByteBuffer buf = ByteBuffer.wrap(encoded);
        String[] decoded = (String[]) Types.TEXT_ARRAY.decodeBinary(con, null, buf, encoded.length);
        assertArrayEquals(new String[]{"a", null, "b"}, decoded);
        assertFalse(buf.hasRemaining());

        // Encode/decode empty binary array
        io.sent.clear();
        Types.TEXT_ARRAY.encodeBinary(con, con.output, Collections.emptyList());
        con.output.flushAndReset();
        byte[] emptyEncoded = io.sent.get(0);
        String[] emptyDecoded = (String[]) Types.TEXT_ARRAY.decodeBinary(con, null, ByteBuffer.wrap(emptyEncoded), emptyEncoded.length);
        assertEquals(0, emptyDecoded.length);
    }

    @Test
    public void testStreamIOFragmentedReadInt() throws IOException {
        // Build a valid frame: type='Z', len=5 (4 + 1), payload='I'
        byte[] wire = new byte[]{'Z', 0, 0, 0, 5, 'I'};
        // InputStream returning strictly 1 byte per read() call
        InputStream oneByteAtATime = new ByteArrayInputStream(wire) {
            @Override
            public synchronized int read(byte[] b, int off, int len) {
                return super.read(b, off, Math.min(1, len));
            }
        };
        ByteArrayOutputStream sink = new ByteArrayOutputStream();
        Socket fakeSocket = new Socket() {
            @Override public InputStream getInputStream() { return oneByteAtATime; }
            @Override public OutputStream getOutputStream() { return sink; }
        };

        try (StreamIO streamIO = new StreamIO(fakeSocket)) {
            ProtocolFrame f = streamIO.nextFrame();
            assertEquals('Z', f.getType());
            assertEquals(1, f.getSize());
            assertEquals('I', (char) f.getBuffer().get());

            // Test send with sliced ByteBuffer (non-zero arrayOffset)
            ByteBuffer backing = ByteBuffer.wrap(new byte[]{9, 9, 1, 2, 3, 9});
            backing.position(2);
            backing.limit(5);
            ByteBuffer slice = backing.slice();
            streamIO.send(slice);
            assertArrayEquals(new byte[]{1, 2, 3}, sink.toByteArray());
            assertFalse(slice.hasRemaining());
        }
    }

    @Test
    public void testProtocolOutputShrinksAfterLargePayload() throws IOException {
        MockIO io = new MockIO();
        Connection con = makeReadyConnection(io);
        byte[] big = new byte[200_000];
        con.output.write(big);
        con.output.flushAndReset();
        assertEquals(1, io.sent.size());
        assertEquals(200_000, io.sent.get(0).length);

        // Subsequent small write works fine after shrink
        con.output.int32(42);
        con.output.flushAndReset();
        assertEquals(4, io.sent.get(1).length);
    }

    @Test
    public void testDatabasePoolValidateObjectDoesNotThrow() throws IOException {
        Database db = makeDummyDb();
        DatabasePool pool = new DatabasePool(db);
        try {
            MockIO io = new MockIO();
            Connection con = new Connection(db, io);
            con.state = ConnectionState.ERROR;
            con.txState = TransactionStatus.IDLE;
            assertFalse(pool.getFactory().validateObject(new DefaultPooledObject<>(con)));
        } finally {
            pool.close();
        }
    }
}
