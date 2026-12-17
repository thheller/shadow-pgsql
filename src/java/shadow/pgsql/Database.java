package shadow.pgsql;

import io.dropwizard.metrics5.Counter;
import io.dropwizard.metrics5.MetricRegistry;
import io.dropwizard.metrics5.Timer;
import shadow.pgsql.utils.RowProcessor;

import javax.net.ssl.SSLContext;
import java.io.EOFException;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.StandardSocketOptions;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Describes a remote Postgresql Database backend which you can
 * connect to.
 * <p/>
 * Can and should be shared between threads once constructed, use DatabaseBuilder or setup shortcut
 *
 * @author Thomas Heller
 */
public class Database {
    private static final class SchemaSnapshot {
        final Map<Integer, String> typeOid2Name;
        final Map<String, Integer> name2oid;
        final Map<Integer, String> tableOid2Name;
        final Map<ColumnByTableIndex, String> columnNames;
        final Map<ColumnByOidIndex, String> columnNamesByOid;

        SchemaSnapshot(Map<Integer, String> typeOid2Name,
                       Map<String, Integer> name2oid,
                       Map<Integer, String> tableOid2Name,
                       Map<ColumnByTableIndex, String> columnNames,
                       Map<ColumnByOidIndex, String> columnNamesByOid) {
            this.typeOid2Name = Collections.unmodifiableMap(typeOid2Name);
            this.name2oid = Collections.unmodifiableMap(name2oid);
            this.tableOid2Name = Collections.unmodifiableMap(tableOid2Name);
            this.columnNames = Collections.unmodifiableMap(columnNames);
            this.columnNamesByOid = Collections.unmodifiableMap(columnNamesByOid);
        }

        static SchemaSnapshot empty() {
            return new SchemaSnapshot(
                    Collections.emptyMap(),
                    Collections.emptyMap(),
                    Collections.emptyMap(),
                    Collections.emptyMap(),
                    Collections.emptyMap());
        }
    }

    private volatile SchemaSnapshot schema = SchemaSnapshot.empty();

    private final String host;
    private final int port;
    private final Map<String, String> connectParams;
    private final AuthHandler authHandler;
    private final boolean ssl;
    private final boolean sslVerifyHostname;
    private final SSLContext sslContext;
    private final int connectTimeoutMs;

    final MetricRegistry metricRegistry;
    final Timer connectTimer;
    final Counter preparedCounter;

    final Timer unnamedPrepareTimer;
    final Timer unnamedExecuteTimer;

    final MetricCollector metricCollector;

    public Database(DatabaseConfig config) {
        if (config.getHost() == null) {
            throw new IllegalArgumentException("host cannot be null");
        }
        if (config.getConnectParam("user") == null) {
            throw new IllegalArgumentException("user cannot be null");
        }
        this.host = config.host;
        this.port = config.port;
        this.connectParams = Collections.unmodifiableMap(new HashMap<>(config.connectParams));
        this.authHandler = config.authHandler;
        this.ssl = config.ssl;
        this.sslVerifyHostname = config.sslVerifyHostname;
        this.sslContext = config.sslContext;
        this.connectTimeoutMs = config.connectTimeoutMs;

        this.metricRegistry = config.getMetricRegistry();
        this.metricCollector = config.metricCollector;

        this.connectTimer = metricRegistry.timer(MetricRegistry.name("shadow-pgsql", "connect"));
        this.preparedCounter = metricRegistry.counter(MetricRegistry.name("shadow-pgsql", "prepared"));
        this.unnamedPrepareTimer = metricRegistry.timer(MetricRegistry.name("shadow-pgsql", "query", "unnamed", "prepare"));
        this.unnamedExecuteTimer = metricRegistry.timer(MetricRegistry.name("shadow-pgsql", "query", "unnamed", "execute"));
    }

    public static Database setup(String host, int port, String user, String databaseName) throws IOException {
        DatabaseConfig db = new DatabaseConfig(host, port);

        db.setUser(user);
        db.setDatabase(databaseName);

        return db.get();
    }

    public MetricRegistry getMetricRegistry() {
        return metricRegistry;
    }

    private SocketChannel openChannel() throws IOException {
        SocketChannel channel = SocketChannel.open();
        try {
            channel.setOption(StandardSocketOptions.TCP_NODELAY, true);
            channel.setOption(StandardSocketOptions.SO_KEEPALIVE, true);
            InetSocketAddress addr = new InetSocketAddress(host, port);
            if (connectTimeoutMs > 0) {
                channel.socket().connect(addr, connectTimeoutMs);
            } else {
                channel.connect(addr);
            }
            channel.configureBlocking(true);
            return channel;
        } catch (Throwable t) {
            try {
                channel.close();
            } catch (IOException closeEx) {
                t.addSuppressed(closeEx);
            }
            throw t;
        }
    }

    public Connection connect() throws IOException {
        Timer.Context timerContext = connectTimer.time();

        SocketChannel channel = openChannel();
        IO io = null;
        try {
            if (ssl) {
                // http://www.postgresql.org/docs/9.0/static/protocol-flow.html#AEN84692
                ByteBuffer buf = ByteBuffer.allocate(8);
                buf.putInt(8);
                buf.putInt(80877103);
                buf.flip();
                while (buf.hasRemaining()) {
                    if (channel.write(buf) < 0) {
                        throw new EOFException();
                    }
                }
                buf.clear();
                buf.limit(1);

                while (buf.hasRemaining()) {
                    if (channel.read(buf) < 0) {
                        throw new EOFException();
                    }
                }

                buf.flip();

                if (buf.get() != 'S') {
                    throw new IllegalStateException("ssl not accepted");
                }

                io = SSLSocketIO.start(channel, sslContext, host, port, sslVerifyHostname);
            } else {
                io = new SocketIO(channel);
            }

            Connection pg = new Connection(this, io);
            pg.startup(connectParams, authHandler);

            timerContext.stop();

            return pg;
        } catch (Throwable t) {
            try {
                if (io != null) {
                    io.close();
                } else {
                    channel.close();
                }
            } catch (IOException closeEx) {
                t.addSuppressed(closeEx);
            }
            throw t;
        }
    }

    public void refreshSchemaInfo() throws IOException {
        fetchSchemaInfo();
    }

    void fetchSchemaInfo() throws IOException {
        final Map<Integer, String> typeOid2Name = new HashMap<>();
        final Map<String, Integer> name2oid = new HashMap<>();
        final Map<Integer, String> tableOid2Name = new HashMap<>();
        final Map<ColumnByTableIndex, String> columnNames = new HashMap<>();
        final Map<ColumnByOidIndex, String> columnNamesByOid = new HashMap<>();

        // fetch schema related things
        try (Connection con = connect()) {

            SQL pg_types = SQL.query("SELECT oid, typname FROM pg_type")
                    .withName("schema.types")
                    .buildRowsWith(Helpers.ROW_AS_LIST)
                    .buildResultsWith(
                            new RowProcessor<List>() {
                                @Override
                                public void process(List row) {
                                    int oid = (int) row.get(0);
                                    String name = (String) row.get(1);
                                    typeOid2Name.put(oid, name);
                                    name2oid.put(name, oid);
                                }
                            })
                    .create();

            int results = (int) con.queryWith(pg_types);

            if (results == 0) {
                throw new IllegalStateException("no types?");
            }

            SQL schemaQuery = SQL.query("SELECT" +
                    "  a.attname," + // column name
                    "  a.attnum," + // column index
                    "  b.oid," + // table oid
                    "  b.relname" + // table name
                    " FROM pg_class b" +
                    " JOIN pg_attribute a" +
                    " ON a.attrelid = b.oid" +
                    " WHERE b.relkind IN ('r', 'p', 'm', 'f')" +
                    " AND a.attnum > 0" +
                    " AND NOT a.attisdropped" +
                    " AND b.relname NOT LIKE 'pg_%'" +
                    " AND b.relname NOT LIKE 'sql_%'")
                    .withName("schema.names")
                    .buildRowsWith(Helpers.ROW_AS_LIST)
                    .buildResultsWith(
                            new RowProcessor<List>() {
                                @Override
                                public void process(List row) {
                                    String colName = (String) row.get(0);
                                    short colIndex = (short) row.get(1);
                                    int tableOid = (int) row.get(2);
                                    String tableName = (String) row.get(3);

                                    columnNames.put(new ColumnByTableIndex(tableName, colIndex), colName);
                                    columnNamesByOid.put(new ColumnByOidIndex(tableOid, colIndex), colName);
                                    tableOid2Name.putIfAbsent(tableOid, tableName);
                                }
                            })
                    .create();

            con.queryWith(schemaQuery);
        }

        this.schema = new SchemaSnapshot(typeOid2Name, name2oid, tableOid2Name, columnNames, columnNamesByOid);
    }

    public String getNameForColumn(String tableName, int positionInTable) {
        return this.schema.columnNames.get(new ColumnByTableIndex(tableName, positionInTable));
    }

    public String getNameForColumn(int tableOid, int positionInTable) {
        return this.schema.columnNamesByOid.get(new ColumnByOidIndex(tableOid, positionInTable));
    }

    public String getTypeNameForOid(int oid) {
        return this.schema.typeOid2Name.get(oid);
    }

    public String getTableNameForOid(int oid) {
        return this.schema.tableOid2Name.get(oid);
    }

    public String getNameForOid(int oid) {
        SchemaSnapshot snap = this.schema;
        String name = snap.typeOid2Name.get(oid);
        if (name == null) {
            name = snap.tableOid2Name.get(oid);
        }
        return name;
    }

    public int getOidForName(String typeName) {
        Integer i = this.schema.name2oid.get(typeName);
        if (i == null) {
            throw new IllegalArgumentException(String.format("unknown type: %s", typeName));
        }

        return i;
    }

    private static class ColumnByOidIndex {
        final int tableOid;
        final int index;

        private ColumnByOidIndex(int tableOid, int index) {
            this.tableOid = tableOid;
            this.index = index;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            ColumnByOidIndex that = (ColumnByOidIndex) o;
            return tableOid == that.tableOid && index == that.index;
        }

        @Override
        public int hashCode() {
            return 31 * tableOid + index;
        }
    }

    private static class ColumnByTableIndex {
        final String table;
        final int index;

        private ColumnByTableIndex(String table, int index) {
            this.table = table;
            this.index = index;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;

            ColumnByTableIndex columnByTableIndex = (ColumnByTableIndex) o;

            if (index != columnByTableIndex.index) return false;
            if (!table.equals(columnByTableIndex.table)) return false;

            return true;
        }

        @Override
        public int hashCode() {
            int result = table.hashCode();
            result = 31 * result + index;
            return result;
        }

        @Override
        public String toString() {
            return "ColumnKey{" +
                    "table='" + table + '\'' +
                    ", index=" + index +
                    '}';
        }
    }
}
