package shadow.pgsql;

import io.dropwizard.metrics5.MetricRegistry;
import io.dropwizard.metrics5.Timer;

import java.io.IOException;
import java.util.*;

/**
 * Created by zilence on 12.08.14.
 */
public class PreparedSQL implements AutoCloseable {
    private final static TypeHandler[] NO_COLUMNS = new TypeHandler[0];

    protected final Connection pg;
    protected final String statementId;

    protected final SQL sql;
    protected final ColumnInfo[] columnInfos;
    protected final TypeHandler[] columnDecoders;

    private final ResultBuilder resultBuilder;
    private final RowBuilder rowBuilder;

    protected final TypeHandler[] paramEncoders;

    final Timer executeTimer;

    private boolean closed = false;

    // statement
    PreparedSQL(Connection pg, String statementId, TypeHandler[] paramEncoders, SQL sql) {
        this(pg, statementId, paramEncoders, sql, null, null, null, null);
    }

    // query
    PreparedSQL(Connection pg, String statementId, TypeHandler[] paramEncoders, SQL sql, ColumnInfo[] columnInfos, TypeHandler[] columnDecoders, ResultBuilder resultBuilder, RowBuilder rowBuilder) {
        this.pg = pg;
        this.statementId = statementId;
        this.paramEncoders = paramEncoders;
        this.executeTimer = getExecuteTimer(pg, sql.getName());
        this.sql = sql;

        this.columnInfos = columnInfos;
        this.columnDecoders = columnDecoders;
        this.resultBuilder = resultBuilder;
        this.rowBuilder = rowBuilder;

        pg.db.preparedCounter.inc();
    }

    public SQL getSQL() {
        return sql;
    }

    public StatementResult executeWith(Object... queryParams) throws IOException {
        return execute(Arrays.asList(queryParams));
    }

    public StatementResult execute(List queryParams) throws IOException {
        if (closed) {
            throw new IllegalStateException("PreparedSQL is already closed");
        }
        if (sql.expectsData()) {
            throw new IllegalStateException("SQL expects data, use query");
        }
        Timer.Context timerContext = executeTimer.time();

        // flow -> B/E/S
        executeWithParams(NO_COLUMNS, queryParams);

        // flow <- 2/C/Z
        final StatementResult result = pg.input.readStatementResult(sql.getSQLString());

        pg.db.metricCollector.collectExecuteTime(sql.getName(), sql.getSQLString(), timerContext.stop());

        return result;
    }

    public Object queryWith(Object... params) throws IOException {
        return query(Arrays.asList(params));
    }

    public Object query() throws IOException {
        return query(Connection.EMPTY_LIST);
    }

    public Object query(final List queryParams) throws IOException {
        if (closed) {
            throw new IllegalStateException("PreparedSQL is already closed");
        }
        if (!sql.expectsData()) {
            throw new IllegalStateException("SQL expects no data, use execute");
        }
        final Timer.Context timerContext = executeTimer.time();

        executeWithParams(columnDecoders, queryParams);

        Object queryResult = resultBuilder.init();

        Map<String, String> errorData = null;
        Exception invalidRow = null;

        boolean complete = false;

        // flow <- 2/D*/n?/C/Z
        try {
            RESULT_LOOP:
            while (true) {
                final char type = pg.input.readNextCommand();

                switch (type) {
                    case '2': // BindComplete
                    {
                        pg.input.checkSize("BindComplete", 0);
                        break;
                    }
                    case 'D':  // DataRow
                    {
                        if (invalidRow != null) {
                            pg.input.skipFrame();
                        } else {
                            try {
                                final Object row = pg.input.readRow(columnDecoders, columnInfos, rowBuilder);
                                queryResult = resultBuilder.add(queryResult, row);
                            } catch (Exception e) {
                                pg.input.skipFrame();
                                invalidRow = e;
                            }
                        }
                        break;
                    }
                    case 'C': { // CommandComplete
                        final String tag = pg.input.readString();
                        complete = true;

                        // FIXME: losing information (tag)
                        break;
                    }
                    case 'I': { // EmptyQueryResponse
                        pg.input.checkSize("EmptyQueryResponse", 0);
                        complete = true;
                        break;
                    }
                    case 'Z': // ReadyForQuery
                    {
                        pg.input.readReadyForQuery();
                        break RESULT_LOOP;
                    }
                    case 'E': {
                        errorData = pg.input.readMessages();
                        break;
                    }
                    default: {
                        throw new IllegalStateException(String.format("invalid protocol action while reading query results: '%s'", type));
                    }
                }
            }
        } catch (Throwable t) {
            if (pg.state != ConnectionState.READY) {
                pg.state = ConnectionState.ERROR;
            }
            throw t;
        }

        if (errorData != null) {
            throw new CommandException(String.format("Failed to execute Query\nsql: %s\n", sql.getSQLString()), errorData);
        }

        if (invalidRow != null) {
            throw new IllegalStateException("query completed successfully but failed reading results", invalidRow);
        }

        if (!complete) {
            throw new IllegalStateException("Command did not complete");
        }

        final Object result = resultBuilder.complete(queryResult);

        pg.db.metricCollector.collectExecuteTime(sql.getName(), sql.getSQLString(), timerContext.stop());

        return result;
    }


    protected void executeWithParams(TypeHandler[] typeDecoders, List queryParams) throws IOException {
        if (queryParams.size() != paramEncoders.length) {
            throw new IllegalArgumentException(String.format("Incorrect params provided to Statement, expected %d got %d", paramEncoders.length, queryParams.size()));
        }

        pg.checkReady();
        pg.output.checkReset();

        try {
            // flow -> B/E/S
            pg.output.writeBind(paramEncoders, queryParams, sql, statementId, null, typeDecoders);
            pg.output.writeExecute(null, 0);
            pg.output.writeSync();
        } catch (Exception e) {
            // nothing on the wire, no harm done
            pg.output.reset();
            throw e;
        }

        pg.state = ConnectionState.QUERY_RESULT;
        try {
            pg.output.flushAndReset();
        } catch (Throwable t) {
            pg.state = ConnectionState.ERROR;
            throw t;
        }
    }

    public void close() throws IOException {
        if (closed) {
            return;
        }
        closed = true;
        try {
            pg.closeStatement(statementId);
        } finally {
            pg.db.preparedCounter.dec();
        }
    }

    static Timer getExecuteTimer(Connection pg, String metricsName) {
        // FIXME: don't like that this is constructed every time, Query/Statement maybe a better place to keep these?
        if (metricsName != null) {
            return pg.db.metricRegistry.timer(MetricRegistry.name("shadow-pgsql", "query", metricsName, "execute"));
        } else {
            return pg.db.unnamedExecuteTimer;
        }
    }
}
