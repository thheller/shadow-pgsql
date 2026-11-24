package shadow.pgsql;

/**
 * Created by zilence on 13.08.14.
 */
public class StatementResult {
    final String tag;

    public StatementResult(String tag) {
        this.tag = tag;
    }

    public String getTag() {
        return tag;
    }

    public int getRowsAffected() {
        long rows = getRowsAffectedLong();
        if (rows > Integer.MAX_VALUE) {
            throw new ArithmeticException("rows affected exceeds int range: " + rows);
        }
        return (int) rows;
    }

    public long getRowsAffectedLong() {
        if (tag == null || tag.isEmpty()) {
            return 0;
        }
        int i = tag.lastIndexOf(' ');
        if (i != -1 && i + 1 < tag.length()) {
            String suffix = tag.substring(i + 1);
            for (int j = 0; j < suffix.length(); j++) {
                char c = suffix.charAt(j);
                if (c < '0' || c > '9') {
                    return 0;
                }
            }
            return Long.parseLong(suffix);
        }
        return 0;
    }

    @Override
    public String toString() {
        return tag;
    }
}
