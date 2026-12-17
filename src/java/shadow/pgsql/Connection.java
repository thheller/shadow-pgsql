package shadow.pgsql;

import io.dropwizard.metrics5.MetricRegistry;
import io.dropwizard.metrics5.Timer;

import java.io.IOException;
import java.util.*;

/**
 * Primary Inteface to talk to the backend, usually obtained via Database
 * <p/>
 * NOT THREAD-SAFE! Should be closed after use.
 *
 * @author Thomas Heller
 */
public class Connection implements AutoCloseable {
    final static List EMPTY_LIST = Collections.unmodifiableList(new ArrayList());

    private int queryId = 0;
    private int savepointId = 0;

    int openStatements = 0;

    final Database db;
    private final IO io;

    public ProtocolOutput output;
    public ProtocolInput input;

    final Map<String, String> parameters = new HashMap<>();

    ConnectionState state;
    TransactionStatus txState;

    Connection(Database db, IO io) throws IOException {
        this.db = db;
        this.io = io;

        this.input = new ProtocolInput(this, io);
        this.output = new ProtocolOutput(this, io);

        this.state = ConnectionState.CONNECTED;
    }

    public Database getDatabase() {
        return this.db;
    }

    public String getParameterValue(String key) {
        return this.parameters.get(key);
    }

    void handleNotice(Map<String, String> notice) {
        // FIXME: delegate to database or some interface
        System.out.format("NOTICE: %s%n", notice.toString());
    }

    void handleNotify(int processId, String channel, String payload) {
        // FIXME: delegate to database or some interface
        System.out.format("NOTIFY: %d %s -> %s%n", processId, channel, payload);
    }

    void checkReady() {
        if (state != ConnectionState.READY) {
            throw new IllegalStateException(String.format("Connection not READY (%s)", state));
        }
    }

    void startup(Map<String, String> opts, AuthHandler authHandler) throws IOException {
        output.checkReset();
        output.writeStartup(opts);
        this.state = ConnectionState.START_UP;
        try {
            output.flushAndReset();
        } catch (Throwable t) {
            this.state = ConnectionState.ERROR;
            throw t;
        }

        Map<String, String> errorData = null;

        // read until ReadyForQuery
        try {
            STARTUP_LOOP:
            while (true) {
                final char type = input.readNextCommand();
                switch (type) {
                    case 'R': // Authentication
                    {
                        final int code = input.getInt();
                        if (code != 0) {
                            if (authHandler == null) {
                                throw new IllegalStateException("authentication requires AuthHandler");
                            }
                            this.state = ConnectionState.AUTHENTICATING;
                            authHandler.doAuth(this, code, input.current);
                        }

                        this.state = ConnectionState.START_UP;
                        break;
                    }
                    case 'K': // BackendKeyData
                    {
                        final int processId = input.getInt();
                        final int secretKey = input.getInt();

                        // FIXME: store this somewhere, needed for query cancel
                        break;
                    }
                    case 'E': {
                        errorData = input.readMessages();
                        // server closes immediately after sending errors on connect
                        // don't continue loop as it will EOF
                        break STARTUP_LOOP;
                    }
                    case 'Z': {
                        input.readReadyForQuery();
                        break STARTUP_LOOP;
                    }
                    default:
                        throw new IllegalStateException(String.format("illegal protocol message during startup: %s%n", type));
                }
            }
        } catch (Throwable t) {
            if (this.state != ConnectionState.READY) {
                this.state = ConnectionState.ERROR;
            }
            throw t;
        }

        if (errorData != null) {
            this.state = ConnectionState.ERROR;
            throw new CommandException("Error during startup", errorData);
        }

        // startup complete, ready for query
    }

    public boolean isInTransaction() {
        return this.txState == TransactionStatus.TRANSACTION;
    }

    // FIXME: make public? should only be used for simple commands
    // simple only supports string encoding for types
    StatementResult simpleStatement(String query) throws IOException {
        checkReady();

        output.checkReset();
        try {
            output.writeSimpleQuery(query);
        } catch (Exception e) {
            output.reset();
            throw e;
        }

        this.state = ConnectionState.QUERY_RESULT;
        try {
            output.flushAndReset();
        } catch (Throwable t) {
            this.state = ConnectionState.ERROR;
            throw t;
        }

        return input.readStatementResult(query);
    }

    // FIXME: transaction mode
    // http://www.postgresql.org/docs/9.3/static/sql-begin.html
    public void begin() throws IOException {
        checkReady();

        switch (txState) {
            case IDLE:
                this.simpleStatement("BEGIN");
                break;
            case TRANSACTION:
                break;
            default:
                throw new IllegalStateException(String.format("can't start transaction while in %s state", txState));
        }
    }

    public Savepoint savepoint() throws IOException {
        final String name = String.format("P%d", savepointId++);
        simpleStatement(String.format("SAVEPOINT %s", name));
        return new Savepoint(this, name);
    }

    public void commit() throws IOException {
        checkReady();

        if (txState != TransactionStatus.TRANSACTION) {
            throw new IllegalStateException(String.format("not in a transaction, in %s", txState));
        }

        this.simpleStatement("COMMIT");
        this.savepointId = 0;
    }

    public void rollback() throws IOException {
        this.simpleStatement("ROLLBACK");
        this.savepointId = 0;
    }

    public Object queryWith(SQL sql, Object... params) throws IOException {
        return query(sql, Arrays.asList(params));
    }

    public Object query(SQL sql) throws IOException {
        return query(sql, EMPTY_LIST);
    }

    /**
     * execute a query once
     *
     * uses the optimized path of P/B/D/E/S
     *
     * sacrifices some verification for performance
     * since we don't get a ParameterDescription 't' we cannot know the type of parameters
     * so they must be provided
     *
     * saves one network roundtrip since the prepare flow is
     * P/D/S -> network -> B/E/S -> network (repeat-able)
     *
     * @param sql
     * @param params
     * @return result constructed via sql row/result builders
     * @throws IOException
     */
    public Object query(SQL sql, List<Object> params) throws IOException {
        final List<TypeHandler> paramEncoders = sql.getParameterTypes();
        if (paramEncoders.size() != sql.getParamCount()) {
            throw new IllegalArgumentException(String.format("SQL expects %d parameters, must specify their types. Only got %d types", sql.getParamCount(), paramEncoders.size()));
        }
        if (params.size() != paramEncoders.size()) {
            throw new IllegalArgumentException(String.format("SQL expects %d parameters, got %d", paramEncoders.size(), params.size()));
        }

        checkReady();
        output.checkReset();

        try {
            output.writeParse(sql.getSQLString(), paramEncoders, null);
            output.writeBind(paramEncoders.toArray(new TypeHandler[paramEncoders.size()]), params, sql, null, null, new short[]{1}); // all binary
            output.writeDescribePortal(null);
            output.writeExecute(null, 0);
            output.writeSync();
        } catch (Exception e) {
            output.reset();
            throw e;
        }

        this.state = ConnectionState.QUERY_RESULT;
        try {
            output.flushAndReset();
        } catch (Throwable t) {
            this.state = ConnectionState.ERROR;
            throw t;
        }

        Exception invalidRow = null; // set if a row or column setup fails parsing

        ColumnInfo[] columnInfos = null; // created by 'T'
        TypeHandler[] columnDecoders = null;

        boolean parsed = false; // set by '1'
        boolean noData = false; // set by 'n'
        boolean complete = false; // set by 'C'

        // success flow usually is 1/2/(n|T)/D*/C/Z

        Map<String, String> errorData = null;

        ResultBuilder resultBuilder = null;
        RowBuilder rowBuilder = null;

        Object queryResult = null;

        try {
            PREPARE_LOOP:
            while (true) {
                final char type = input.readNextCommand();

                switch (type) {
                    case '1': // ParseComplete
                    {
                        input.checkSize("ParseComplete", 0);
                        parsed = true;
                        break;
                    }
                    case '2': // BindComplete
                    {
                        input.checkSize("BindComplete", 0);
                        break;
                    }
                    case 'T': // RowDescription
                    {
                        columnInfos = input.readRowDescription();

                        try {
                            columnDecoders = new TypeHandler[columnInfos.length];
                            for (int i = 0; i < columnInfos.length; i++) {
                                ColumnInfo f = columnInfos[i];
                                TypeHandler decoder = sql.getTypeRegistry().getTypeHandlerForField(db, f);
                                if (f.formatCode == 1 && !decoder.supportsBinary()) {
                                    throw new IllegalStateException(String.format(
                                            "Column \"%s\" requested in binary format, but TypeHandler %s does not support binary. Use prepare() for text-only types.",
                                            f.name, decoder.getClass().getName()));
                                }
                                columnDecoders[i] = decoder;
                            }

                            resultBuilder = sql.getResultBuilder().create(columnInfos);
                            rowBuilder = sql.getRowBuilder().create(columnInfos);

                            queryResult = resultBuilder.init();
                        } catch (Exception e) {
                            invalidRow = e;
                        }
                        break;
                    }
                    case 'n': // NoData
                    {
                        noData = true;
                        break;
                    }
                    case 'D': // DataRow
                    {
                        // if one row (or RowDescription setup) failed we discard the rest
                        // so the query completes and the connection remains usable
                        if (invalidRow != null) {
                            input.skipFrame();
                        } else {
                            try {
                                final Object row = input.readRow(columnDecoders, columnInfos, rowBuilder);
                                queryResult = resultBuilder.add(queryResult, row);
                            } catch (Exception e) {
                                input.skipFrame();
                                invalidRow = e;
                            }
                        }
                        break;
                    }
                    case 'C': { // CommandComplete
                        final String tag = input.readString();
                        complete = true;

                        // FIXME: losing information (tag)
                        break;
                    }
                    case 'I': { // EmptyQueryResponse
                        input.checkSize("EmptyQueryResponse", 0);
                        noData = true;
                        complete = true;
                        break;
                    }
                    case 'Z': // ReadyForQuery
                    {
                        input.readReadyForQuery();
                        break PREPARE_LOOP;
                    }
                    case 'E': // Error
                    {
                        errorData = input.readMessages();
                        break;
                    }
                    default:
                        throw new IllegalStateException(String.format("protocol violation, received '%s' after Parse", type));
                }
            }
        } catch (Throwable t) {
            if (this.state != ConnectionState.READY) {
                this.state = ConnectionState.ERROR;
            }
            throw t;
        }

        if (errorData != null) {
            throw new CommandException(String.format("Failed to execute Query\nsql: %s", sql.getSQLString()), errorData);
        } else if (invalidRow != null) {
            throw new IllegalStateException("query completed successfully but failed reading results", invalidRow);
        } else {
            if (!complete) {
                throw new IllegalStateException("not complete");
            }
            if (noData) {
                throw new IllegalStateException("backend did not send data, use statement instead of query when defining your SQL");
            } else {
                return resultBuilder.complete(queryResult);
            }
        }
    }

    public StatementResult executeWith(SQL sql, Object... params) throws IOException {
        return execute(sql, Arrays.asList(params));
    }

    public StatementResult execute(SQL sql) throws IOException {
        return execute(sql, EMPTY_LIST);
    }

    public StatementResult execute(SQL sql, List params) throws IOException {
        if (sql.expectsData()) {
            throw new IllegalArgumentException("use .query instead of .execute for queries");
        }

        final List<TypeHandler> paramEncoders = sql.getParameterTypes();
        if (paramEncoders.size() != sql.getParamCount()) {
            throw new IllegalArgumentException(String.format("SQL expects %d parameters, must specify their types. Only got %d types", sql.getParamCount(), paramEncoders.size()));
        }
        if (params.size() != paramEncoders.size()) {
            throw new IllegalArgumentException(String.format("SQL expects %d parameters, got %d", paramEncoders.size(), params.size()));
        }

        checkReady();
        output.checkReset();

        try {
            output.writeParse(sql.getSQLString(), paramEncoders, null);
            output.writeBind(paramEncoders.toArray(new TypeHandler[paramEncoders.size()]), params, sql, null, null, new short[]{1}); // all binary
            // output.writeDescribePortal(null); // would only get a NoData 'n' or some data which is discarded so just skip it
            output.writeExecute(null, 0);
            output.writeSync();
        } catch (Exception e) {
            output.reset();
            throw e;
        }

        this.state = ConnectionState.QUERY_RESULT;
        try {
            output.flushAndReset();
        } catch (Throwable t) {
            this.state = ConnectionState.ERROR;
            throw t;
        }

        StatementResult result = null;

        Map<String, String> errorData = null;

        boolean gotSomeData = false;

        try {
            RESULT_LOOP:
            while (true) {
                final char type = input.readNextCommand();

                switch (type) {
                    case '1': // ParseComplete
                    {
                        input.checkSize("ParseComplete", 0);
                        break;
                    }
                    case '2': // BindComplete
                    {
                        input.checkSize("BindComplete", 0);
                        break;
                    }
                    case 'C': { // CommandComplete
                        final String tag = input.readString();

                        result = new StatementResult(tag);
                        break;
                    }
                    case 'I': { // EmptyQueryResponse
                        input.checkSize("EmptyQueryResponse", 0);
                        result = new StatementResult("");
                        break;
                    }
                    case 'D': {
                        // discard
                        input.skipFrame();
                        gotSomeData = true;
                        break;
                    }
                    case 'Z': {
                        input.readReadyForQuery();
                        break RESULT_LOOP;
                    }
                    case 'E': {
                        errorData = input.readMessages();
                        break;
                    }
                    default: {
                        throw new IllegalStateException(String.format("invalid protocol action while reading statement results: '%s'", type));
                    }
                }
            }
        } catch (Throwable t) {
            if (this.state != ConnectionState.READY) {
                this.state = ConnectionState.ERROR;
            }
            throw t;
        }

        if (errorData != null) {
            throw new CommandException(String.format("Failed to execute Statement\n[sql]: %s", sql), errorData);
        }

        if (gotSomeData) {
            throw new IllegalStateException("backend did send results, use a query instead of a statement. QUERY DID COMPLETE SUCCESSFULLY!");
        }

        return result;
    }

    public PreparedSQL prepare(SQL sql) throws IOException {
        Timer.Context timerContext = startPrepareTimer(sql.getName());

        final List<TypeHandler> typeHints = sql.getParameterTypes();

        final String statementId = String.format("s%d", queryId++);

        writeParseDescribeSync(sql.getSQLString(), typeHints, statementId);

        int[] paramInfo = null; // created by 't'
        ColumnInfo[] columnInfos = null; // created by 'T'
        boolean parsed = false; // set by '1'
        boolean noData = false; // set by 'n'

        // success flow usually is 1/t/(n|T)/Z

        Map<String, String> errorData = null;

        try {
            PREPARE_LOOP:
            while (true) {
                final char type = input.readNextCommand();

                switch (type) {
                    case '1': // ParseComplete
                    {
                        input.checkSize("ParseComplete", 0);
                        parsed = true;
                        break;
                    }
                    case 't': // ParameterDescription
                    {
                        paramInfo = input.readParameterDescription();
                        break;
                    }
                    case 'T': // RowDescription
                    {
                        columnInfos = input.readRowDescription();
                        break;
                    }
                    case 'n': // NoData
                    {
                        noData = true;
                        break;
                    }
                    case 'Z': // ReadyForQuery
                    {
                        input.readReadyForQuery();
                        break PREPARE_LOOP;
                    }
                    case 'E': // Error
                    {
                        errorData = input.readMessages();
                        break;
                    }
                    default:
                        throw new IllegalStateException(String.format("protocol violation, received '%s' after Parse", type));
                }
            }
        } catch (Throwable t) {
            if (this.state != ConnectionState.READY) {
                this.state = ConnectionState.ERROR;
            }
            throw t;
        }

        if (parsed) {
            openStatements += 1;
        }

        if (errorData != null) {
            CommandException cmdEx = new CommandException(String.format("Failed to prepare Statement\nsql: %s", sql.getSQLString()), errorData);
            if (parsed) {
                try {
                    closeStatement(statementId);
                } catch (Exception closeEx) {
                    cmdEx.addSuppressed(closeEx);
                }
            }
            throw cmdEx;
        }


        try {
            final TypeHandler[] encoders = getParamTypes(paramInfo, typeHints, sql.getTypeRegistry());

            db.metricCollector.collectPrepareTime(sql.getName(), sql.getSQLString(), timerContext.stop());

            if (noData) {
                if (!parsed || paramInfo == null) {
                    throw new IllegalStateException("backend did not send ParseComplete, ParameterDescription");
                }

                if (sql.expectsData()) {
                    throw new IllegalStateException("backend will not send data, use statement instead of query when defining your SQL");
                }

                return new PreparedSQL(this, statementId, encoders, sql);
            } else {
                if (!parsed || paramInfo == null || columnInfos == null) {
                    throw new IllegalStateException("backend did not send ParseComplete, ParameterDescription and RowDescription");
                }

                if (!sql.expectsData()) {
                    throw new IllegalStateException("backend will send data, use query instead of statement when defining your SQL");
                }

                TypeHandler[] decoders = new TypeHandler[columnInfos.length];

                for (int i = 0; i < columnInfos.length; i++) {
                    ColumnInfo f = columnInfos[i];
                    decoders[i] = sql.getTypeRegistry().getTypeHandlerForField(db, f);
                }

                ResultBuilder resultBuilder = sql.getResultBuilder().create(columnInfos);
                RowBuilder rowBuilder = sql.getRowBuilder().create(columnInfos);

                return new PreparedSQL(this, statementId, encoders, sql, columnInfos, decoders, resultBuilder, rowBuilder);
            }
        } catch (Exception e) {
            if (parsed) {
                try {
                    closeStatement(statementId);
                } catch (Exception closeEx) {
                    e.addSuppressed(closeEx);
                }
            }
            throw e;
        }
    }

    private TypeHandler[] getParamTypes(int[] paramInfo, List<TypeHandler> typeHints, TypeRegistry typeRegistry) {
        final TypeHandler[] encoders = new TypeHandler[paramInfo.length];
        for (int i = 0; i < encoders.length; i++) {
            TypeHandler encoder = null;

            if (typeHints.size() > i) {
                encoder = typeHints.get(i);
            }

            if (encoder == null) {
                encoder = typeRegistry.getTypeHandlerForOid(db, paramInfo[i]);
            }

            encoders[i] = encoder;
        }

        return encoders;
    }

    private Timer.Context startPrepareTimer(String name) {
        Timer prepareTimer = null;

        if (name != null) {
            prepareTimer = this.db.metricRegistry.timer(MetricRegistry.name("shadow-pgsql", "query", name, "prepare"));
        } else {
            prepareTimer = this.db.unnamedPrepareTimer;
        }

        return prepareTimer.time();
    }


    private void writeParseDescribeSync(String query, List<TypeHandler> typeHints, String statementId) throws IOException {
        checkReady();
        output.checkReset();

        try {
            // Parse
            output.writeParse(query, typeHints, statementId);

            // Describe - want ParameterDescription + RowDescription
            output.writeDescribeStatement(statementId);

            // Sync
            output.writeSync();
        } catch (Exception e) {
            output.reset();
            throw e;
        }

        this.state = ConnectionState.QUERY_OPEN;
        try {
            output.flushAndReset();
        } catch (Throwable t) {
            this.state = ConnectionState.ERROR;
            throw t;
        }
    }

    public void close() throws IOException {
        try {
            if (this.state != ConnectionState.CLOSED) {
                output.reset();
                output.writeCloseConnection();
                output.flushAndReset();
            }
        } catch (IOException ignored) {
            // socket may already be broken/closed; still close io below
        } finally {
            this.state = ConnectionState.CLOSED;
            io.close();
        }
    }

    void closeStatement(String statementId) throws IOException {
        checkReady();
        output.checkReset();

        try {
            // Close
            output.writeCloseStatement(statementId);

            // Sync
            output.writeSync();
        } catch (Exception e) {
            output.reset();
            throw e;
        }

        state = ConnectionState.QUERY_CLOSE;
        try {
            output.flushAndReset();
        } catch (Throwable t) {
            this.state = ConnectionState.ERROR;
            throw t;
        }

        Map<String, String> errorData = null;
        boolean closed = false;

        // CloseComplete + Ready
        try {
            CLOSE_LOOP:
            while (true) {
                final char type = input.readNextCommand();
                switch (type) {
                    case '3': // CloseComplete
                    {
                        input.checkSize("CloseComplete", 0);
                        closed = true;
                        break;
                    }
                    case 'E': {
                        errorData = input.readMessages();
                        break;
                    }
                    case 'Z': // ReadyForQuery
                    {
                        input.readReadyForQuery();
                        break CLOSE_LOOP;
                    }
                    default: {
                        throw new IllegalStateException(String.format("protocol violation while closing query, did not expect '%s'", type));
                    }
                }
            }
        } catch (Throwable t) {
            if (this.state != ConnectionState.READY) {
                this.state = ConnectionState.ERROR;
            }
            throw t;
        }

        openStatements -= 1;

        if (errorData != null) {
            throw new CommandException("Failed to close Statement", errorData);
        }

        if (!closed) {
            throw new IllegalStateException("Close didn't Close!");
        }
    }

    public boolean isReady() {
        return state == ConnectionState.READY && txState == TransactionStatus.IDLE && openStatements == 0 && io.isOpen();
    }
}
