package shadow.pgsql.types;

import shadow.pgsql.ColumnInfo;
import shadow.pgsql.Connection;
import shadow.pgsql.ProtocolOutput;
import shadow.pgsql.TypeHandler;

import java.io.IOException;
import java.nio.ByteBuffer;

/**
 * Created by zilence on 10.08.14.
 */
public class Int2 implements TypeHandler {
    private final int oid;
    private final String name;

    public Int2(int oid, String name) {
        this.oid = oid;
        this.name = name;
    }

    @Override
    public int getTypeOid() {
        return oid;
    }

    @Override
    public String getTypeName() {
        return name;
    }

    @Override
    public boolean supportsBinary() {
        return true;
    }

    @Override
    public void encodeBinary(Connection con, ProtocolOutput output, Object param) {
        if (param instanceof Short) {
            output.int16((Short) param);
        } else if (param instanceof Long || param instanceof Integer) {
            long v = ((Number) param).longValue();
            if (v < Short.MIN_VALUE || v > Short.MAX_VALUE) {
                throw new IllegalArgumentException(String.format("Value %d out of range for int2", v));
            }
            output.int16((short) v);
        } else {
            throw new IllegalArgumentException(String.format("Unsupported int2 type: %s [%s]", param.getClass().getName(), param.toString()));
        }
    }

    @Override
    public String encodeToString(Connection con, Object param) {
        return param.toString();
    }

    @Override
    public Object decodeBinary(Connection con, ColumnInfo field, ByteBuffer buf, int colSize) throws IOException {
        return buf.getShort();
    }

    @Override
    public Object decodeString(Connection con, ColumnInfo field, String value) {
        return Short.valueOf(value);
    }
}
