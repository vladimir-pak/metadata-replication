package com.gpb.replication.utils;

import java.sql.SQLException;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;
import java.util.regex.Pattern;

public final class ReplicationError {

    private static final int MAX_FIELD_LENGTH = 240;
    private static final Pattern WHITESPACE = Pattern.compile("[\\p{javaWhitespace}\\p{Cntrl}\\u0085]+");

    private ReplicationError() {
    }

    /** Normalize names and driver messages before inserting them into a log record. */
    public static String field(String value) {
        if (value == null) {
            return "-";
        }
        String text = WHITESPACE.matcher(value).replaceAll(" ").trim();
        if (text.isEmpty()) {
            return "-";
        }
        return text.length() <= MAX_FIELD_LENGTH
                ? text
                : text.substring(0, MAX_FIELD_LENGTH - 3) + "...";
    }

    public static String describe(Throwable error) {
        Throwable root = error;
        SQLException sql = null;
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        for (Throwable cause = error; cause != null && seen.add(cause); cause = cause.getCause()) {
            root = cause;
            if (cause instanceof SQLException sqlCause) {
                sql = sqlCause;
            }
        }

        StringBuilder result = new StringBuilder(label(error));
        if (root != error) {
            result.append(", cause=").append(label(root));
        }
        if (sql != null) {
            if (sql.getSQLState() != null) {
                result.append(", sqlState=").append(field(sql.getSQLState()));
            }
            if (sql.getErrorCode() != 0) {
                result.append(", vendorCode=").append(sql.getErrorCode());
            }
        }
        return result.toString();
    }

    private static String label(Throwable error) {
        String type = error.getClass().getSimpleName();
        if (type.isEmpty()) {
            type = error.getClass().getName();
        }
        String message = field(error.getMessage());
        return "-".equals(message) ? type : type + ": " + message;
    }
}
