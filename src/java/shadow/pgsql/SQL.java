package shadow.pgsql;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Desribes your SQL string and how results should be handled, should then be prepared and executed via Connection.
 * <p/>
 * Contains information about parameter types
 * <p/>
 * Create with SQL.query or SQL.statement
 * <p/>
 * Query returns Data
 * Statement only returns the StatementResult (usually how many rows were affected)
 */
public final class SQL {
    public enum Type {
        QUERY,
        STATEMENT
    }

    private final Type type;
    private final String name;
    private final String sql;
    private final int paramCount;
    private final List<TypeHandler> parameterTypes;
    private final TypeRegistry typeRegistry;
    private final ResultBuilder.Factory resultBuilder;
    private final RowBuilder.Factory rowBuilder;

    public SQL(Type type, String name, String sql, int paramCount, List<TypeHandler> parameterTypes, TypeRegistry typeRegistry, ResultBuilder.Factory resultBuilder, RowBuilder.Factory rowBuilder) {
        this.type = type;
        this.name = name;
        this.sql = sql;
        this.paramCount = paramCount;
        this.parameterTypes = parameterTypes;
        this.typeRegistry = typeRegistry;
        this.resultBuilder = resultBuilder;
        this.rowBuilder = rowBuilder;
    }

    public Type getType() {
        return type;
    }

    public int getParamCount() {
        return paramCount;
    }

    public String getName() {
        return name;
    }

    public TypeRegistry getTypeRegistry() {
        return typeRegistry;
    }

    public String getSQLString() {
        return sql;
    }

    public List<TypeHandler> getParameterTypes() {
        return parameterTypes;
    }

    public ResultBuilder.Factory getResultBuilder() {
        return resultBuilder;
    }

    public RowBuilder.Factory getRowBuilder() {
        return rowBuilder;
    }

    public boolean expectsData() {
        return type == Type.QUERY;
    }

    @Override
    public String toString() {
        return "SQL{" +
                "type=" + type +
                ", name='" + name + '\'' +
                ", sql='" + sql + '\'' +
                ", paramCount=" + paramCount +
                '}';
    }

    public static class Builder {
        final Type type;
        final String sql;
        private String name = null;
        private TypeRegistry typeRegistry = TypeRegistry.DEFAULT;
        private ResultBuilder.Factory resultBuilder = null;
        private RowBuilder.Factory rowBuilder = null;
        private List<TypeHandler> paramTypes = new ArrayList<>();

        Builder(Type type, String sql) {
            this.type = type;
            this.sql = sql;
        }

        public Type getType() {
            return type;
        }

        public String getSQLString() {
            return sql;
        }

        public String getName() {
            return name;
        }

        public TypeRegistry getTypeRegistry() {
            return typeRegistry;
        }

        public ResultBuilder.Factory getResultBuilder() {
            return resultBuilder;
        }

        public RowBuilder.Factory getRowBuilder() {
            return rowBuilder;
        }

        public List<TypeHandler> getParamTypes() {
            return paramTypes;
        }

        public Builder withName(String name) {
            this.name = name;
            return this;
        }

        public Builder withTypeRegistry(TypeRegistry types) {
            this.typeRegistry = types;
            return this;
        }

        public Builder withParamTypes(List<TypeHandler> paramTypes) {
            this.paramTypes = paramTypes;
            return this;
        }

        public Builder withResultBuilder(ResultBuilder.Factory rbf) {
            if (type != Type.QUERY) {
                throw new IllegalStateException("not building a Query");
            }

            this.resultBuilder = rbf;
            return this;
        }

        public Builder buildResultsWith(final ResultBuilder rb) {
            return withResultBuilder(new ResultBuilder.Factory() {
                @Override
                public ResultBuilder create(ColumnInfo[] columns) {
                    return rb;
                }
            });
        }

        public Builder withRowBuilder(RowBuilder.Factory rbf) {
            if (type != Type.QUERY) {
                throw new IllegalStateException("not building a Query");
            }
            this.rowBuilder = rbf;
            return this;
        }

        public Builder buildRowsWith(final RowBuilder rb) {
            return withRowBuilder(new RowBuilder.Factory() {
                @Override
                public RowBuilder create(ColumnInfo[] columns) {
                    return rb;
                }
            });
        }

        public Builder addParameterType(TypeHandler typeHandler) {
            this.paramTypes.add(typeHandler);
            return this;
        }

        public int getParamCount() {
            return parseParamCount(sql);
        }

        public SQL create() {
            int paramCount = getParamCount();
            List<TypeHandler> copiedParamTypes = Collections.unmodifiableList(new ArrayList<>(paramTypes));

            if (type == Type.QUERY) {
                return new SQL(type, name, sql, paramCount, copiedParamTypes, typeRegistry, resultBuilder, rowBuilder);
            } else {
                return new SQL(type, name, sql, paramCount, copiedParamTypes, typeRegistry, null, null);
            }
        }

        public PreparedSQL prepare(Connection con) throws IOException {
            return con.prepare(this.create());
        }

    }

    public static Builder query(String sql) {
        return new Builder(Type.QUERY, sql)
                .buildResultsWith(Helpers.RESULT_AS_LIST)
                .buildRowsWith(Helpers.ROW_AS_MAP);
    }

    public static Builder statement(String sql) {
        return new Builder(Type.STATEMENT, sql);
    }

    private static boolean isIdentChar(char c) {
        return (c >= 'a' && c <= 'z')
                || (c >= 'A' && c <= 'Z')
                || (c >= '0' && c <= '9')
                || c == '_'
                || c == '$'
                || c >= 0x80;
    }

    private static boolean isDollarTagStart(char c) {
        return (c >= 'a' && c <= 'z')
                || (c >= 'A' && c <= 'Z')
                || c == '_'
                || c >= 0x80;
    }

    private static boolean isDollarTagPart(char c) {
        return isDollarTagStart(c) || (c >= '0' && c <= '9');
    }

    public static int parseParamCount(final String sql) {
        final int length = sql.length();
        int paramCount = 0;

        int i = 0;
        while (i < length) {
            final char c = sql.charAt(i);

            // Single-quoted string literal (including E'...' escape strings)
            if (c == '\'') {
                final boolean isEscapeString = i > 0
                        && (sql.charAt(i - 1) == 'e' || sql.charAt(i - 1) == 'E')
                        && (i == 1 || !isIdentChar(sql.charAt(i - 2)));
                i++;
                while (i < length) {
                    char sc = sql.charAt(i);
                    if (isEscapeString && sc == '\\') {
                        i += 2;
                    } else if (sc == '\'') {
                        if (i + 1 < length && sql.charAt(i + 1) == '\'') {
                            i += 2; // escaped ''
                        } else {
                            i++;
                            break;
                        }
                    } else {
                        i++;
                    }
                }
                continue;
            }

            // Double-quoted identifier
            if (c == '"') {
                i++;
                while (i < length) {
                    if (sql.charAt(i) == '"') {
                        if (i + 1 < length && sql.charAt(i + 1) == '"') {
                            i += 2; // escaped ""
                        } else {
                            i++;
                            break;
                        }
                    } else {
                        i++;
                    }
                }
                continue;
            }

            // Line comment -- ...
            if (c == '-' && i + 1 < length && sql.charAt(i + 1) == '-') {
                i += 2;
                while (i < length && sql.charAt(i) != '\n' && sql.charAt(i) != '\r') {
                    i++;
                }
                continue;
            }

            // Block comment /* ... */ (PostgreSQL supports nesting)
            if (c == '/' && i + 1 < length && sql.charAt(i + 1) == '*') {
                int depth = 1;
                i += 2;
                while (i < length && depth > 0) {
                    if (sql.charAt(i) == '/' && i + 1 < length && sql.charAt(i + 1) == '*') {
                        depth++;
                        i += 2;
                    } else if (sql.charAt(i) == '*' && i + 1 < length && sql.charAt(i + 1) == '/') {
                        depth--;
                        i += 2;
                    } else {
                        i++;
                    }
                }
                continue;
            }

            // Dollar-quoted string ($tag$...$tag$) or positional parameter ($1, $2, ...)
            if (c == '$') {
                if (i + 1 < length) {
                    char next = sql.charAt(i + 1);
                    // Positional parameter $N (not preceded by an identifier character)
                    if (next >= '0' && next <= '9' && (i == 0 || !isIdentChar(sql.charAt(i - 1)))) {
                        int current = 0;
                        i++;
                        while (i < length) {
                            char d = sql.charAt(i);
                            if (d >= '0' && d <= '9') {
                                current = (current * 10) + (d - '0');
                                if (current > Short.MAX_VALUE) {
                                    throw new IllegalStateException("exceeded maximum parameter count");
                                }
                                i++;
                            } else {
                                break;
                            }
                        }
                        paramCount = Math.max(paramCount, current);
                        continue;
                    }

                    // Dollar-quoted string: $$ or $tag$
                    int tagEnd = -1;
                    if (next == '$') {
                        tagEnd = i + 1;
                    } else if (isDollarTagStart(next)) {
                        int j = i + 2;
                        while (j < length && isDollarTagPart(sql.charAt(j))) {
                            j++;
                        }
                        if (j < length && sql.charAt(j) == '$') {
                            tagEnd = j;
                        }
                    }

                    if (tagEnd != -1) {
                        String tag = sql.substring(i, tagEnd + 1);
                        int closeIdx = sql.indexOf(tag, tagEnd + 1);
                        if (closeIdx == -1) {
                            break; // unclosed dollar quote runs to end of SQL
                        }
                        i = closeIdx + tag.length();
                        continue;
                    }
                }
            }

            i++;
        }

        return paramCount;
    }
}
