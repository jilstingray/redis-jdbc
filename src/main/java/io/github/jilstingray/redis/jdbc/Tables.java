package io.github.jilstingray.redis.jdbc;

import java.sql.*;
import java.util.*;

import javax.sql.rowset.*;

final class Tables {
    record Table(String name, List<String> fields, int keyCount) {
        List<String> keys() {
            return fields.subList(0, keyCount);
        }

        boolean writable(String field) {
            return switch (name) {
                case "redis_keys" -> field.equals("ttl");
                case "redis_strings", "redis_hashes" -> field.equals("value");
                default -> false;
            };
        }
    }

    static final List<Table> ALL =
            List.of(
                    new Table("redis_keys", List.of("key_name", "key_type", "ttl", "size"), 1),
                    new Table("redis_strings", List.of("key_name", "value", "ttl"), 1),
                    new Table("redis_hashes", List.of("key_name", "field_name", "value"), 2),
                    new Table("redis_lists", List.of("key_name", "item_index", "value"), 2),
                    new Table("redis_sets", List.of("key_name", "member"), 2),
                    new Table("redis_zsets", List.of("key_name", "member", "score"), 2));

    static int type(String field) {
        return switch (field) {
            case "score" -> Types.DOUBLE;
            case "item_index", "ttl", "size", "row_count" -> Types.BIGINT;
            case "DATA_TYPE",
                    "COLUMN_SIZE",
                    "DECIMAL_DIGITS",
                    "NUM_PREC_RADIX",
                    "NULLABLE",
                    "ORDINAL_POSITION",
                    "CHAR_OCTET_LENGTH",
                    "PRECISION",
                    "SQL_DATA_TYPE",
                    "SQL_DATETIME_SUB",
                    "BUFFER_LENGTH" -> Types.INTEGER;
            case "KEY_SEQ", "TYPE", "PSEUDO_COLUMN", "SOURCE_DATA_TYPE" -> Types.SMALLINT;
            case "NON_UNIQUE",
                    "CASE_SENSITIVE",
                    "UNSIGNED_ATTRIBUTE",
                    "FIXED_PREC_SCALE",
                    "AUTO_INCREMENT" -> Types.BOOLEAN;
            default -> Types.VARCHAR;
        };
    }

    static CachedRowSet rows(
            String catalog, Table table, List<String> fields, List<Object[]> values)
            throws SQLException {
        return rows(
                catalog, table, fields, values, fields.stream().map(Tables::type).toList(), fields);
    }

    static CachedRowSet rows(
            String catalog,
            Table table,
            List<String> fields,
            List<Object[]> values,
            List<Integer> types,
            List<String> labels)
            throws SQLException {
        var md =
                new RowSetMetaDataImpl() {
                    public boolean isWritable(int i) throws SQLException {
                        return table != null && table.writable(getColumnName(i));
                    }

                    public boolean isReadOnly(int i) throws SQLException {
                        return !isWritable(i);
                    }

                    public boolean isDefinitelyWritable(int i) throws SQLException {
                        return isWritable(i);
                    }
                };
        md.setColumnCount(fields.size());
        for (int i = 1; i <= fields.size(); i++) {
            String f = fields.get(i - 1);
            int t = types.get(i - 1);
            md.setColumnName(i, f);
            md.setColumnLabel(i, labels.get(i - 1));
            md.setColumnType(i, t);
            md.setColumnTypeName(i, JDBCType.valueOf(t).name());
            md.setTableName(i, table == null ? "" : table.name());
            md.setCatalogName(i, table == null ? "" : catalog);
            md.setSchemaName(i, "");
            md.setNullable(i, table != null && table.keys().contains(f) ? 0 : 1);
            md.setPrecision(i, t == Types.VARCHAR ? 1048576 : 19);
            md.setColumnDisplaySize(i, t == Types.VARCHAR ? 80 : 20);
            md.setSigned(i, t != Types.VARCHAR);
            md.setSearchable(i, true);
            md.setCaseSensitive(i, true);
        }
        var rs = RowSetProvider.newFactory().createCachedRowSet();
        rs.setMetaData(md);
        for (int j = values.size() - 1; j >= 0; j--) {
            rs.moveToInsertRow();
            Object[] row = values.get(j);
            for (int i = 0; i < fields.size(); i++) {
                if (i >= row.length || row[i] == null) rs.updateNull(i + 1);
                else rs.updateObject(i + 1, row[i]);
            }
            rs.insertRow();
            rs.moveToCurrentRow();
        }
        rs.beforeFirst();
        return rs;
    }

    static ResultSet metadata(String cat, String op, Object[] args) throws SQLException {
        List<Object[]> data = new ArrayList<>();
        String names =
                switch (op) {
                    case "getCatalogs" -> {
                        data.add(new Object[] {cat});
                        yield "TABLE_CAT";
                    }
                    case "getSchemas" -> "TABLE_SCHEM TABLE_CATALOG";
                    case "getTableTypes" -> {
                        data.add(new Object[] {"TABLE"});
                        yield "TABLE_TYPE";
                    }
                    case "getTables" -> "TABLE_CAT TABLE_SCHEM TABLE_NAME TABLE_TYPE REMARKS"
                            + " TYPE_CAT TYPE_SCHEM TYPE_NAME"
                            + " SELF_REFERENCING_COL_NAME REF_GENERATION";
                    case "getColumns" -> "TABLE_CAT TABLE_SCHEM TABLE_NAME COLUMN_NAME DATA_TYPE"
                            + " TYPE_NAME COLUMN_SIZE BUFFER_LENGTH DECIMAL_DIGITS"
                            + " NUM_PREC_RADIX NULLABLE REMARKS COLUMN_DEF"
                            + " SQL_DATA_TYPE SQL_DATETIME_SUB CHAR_OCTET_LENGTH"
                            + " ORDINAL_POSITION IS_NULLABLE SCOPE_CATALOG"
                            + " SCOPE_SCHEMA SCOPE_TABLE SOURCE_DATA_TYPE"
                            + " IS_AUTOINCREMENT IS_GENERATEDCOLUMN";
                    case "getPrimaryKeys" -> "TABLE_CAT TABLE_SCHEM TABLE_NAME COLUMN_NAME KEY_SEQ"
                            + " PK_NAME";
                    case "getIndexInfo" -> "TABLE_CAT TABLE_SCHEM TABLE_NAME NON_UNIQUE"
                            + " INDEX_QUALIFIER INDEX_NAME TYPE ORDINAL_POSITION"
                            + " COLUMN_NAME ASC_OR_DESC CARDINALITY PAGES"
                            + " FILTER_CONDITION";
                    case "getTypeInfo" -> {
                        for (int t : new int[] {Types.VARCHAR, Types.BIGINT, Types.DOUBLE})
                            data.add(
                                    new Object[] {
                                        JDBCType.valueOf(t).name(),
                                        t,
                                        t == Types.VARCHAR ? 1048576 : 19,
                                        "'",
                                        "'",
                                        null,
                                        1,
                                        true,
                                        3,
                                        false,
                                        false,
                                        false,
                                        null,
                                        0,
                                        0,
                                        null,
                                        null,
                                        10
                                    });
                        yield "TYPE_NAME DATA_TYPE PRECISION LITERAL_PREFIX LITERAL_SUFFIX"
                                + " CREATE_PARAMS NULLABLE CASE_SENSITIVE SEARCHABLE"
                                + " UNSIGNED_ATTRIBUTE FIXED_PREC_SCALE AUTO_INCREMENT"
                                + " LOCAL_TYPE_NAME MINIMUM_SCALE MAXIMUM_SCALE SQL_DATA_TYPE"
                                + " SQL_DATETIME_SUB NUM_PREC_RADIX";
                    }
                    case "getImportedKeys",
                            "getExportedKeys",
                            "getCrossReference" -> "PKTABLE_CAT PKTABLE_SCHEM PKTABLE_NAME"
                            + " PKCOLUMN_NAME FKTABLE_CAT FKTABLE_SCHEM"
                            + " FKTABLE_NAME FKCOLUMN_NAME KEY_SEQ"
                            + " UPDATE_RULE DELETE_RULE FK_NAME PK_NAME"
                            + " DEFERRABILITY";
                    case "getProcedures" -> "PROCEDURE_CAT PROCEDURE_SCHEM PROCEDURE_NAME RESERVED1"
                            + " RESERVED2 RESERVED3 REMARKS PROCEDURE_TYPE"
                            + " SPECIFIC_NAME";
                    case "getFunctions" -> "FUNCTION_CAT FUNCTION_SCHEM FUNCTION_NAME REMARKS"
                            + " FUNCTION_TYPE SPECIFIC_NAME";
                    default -> throw new SQLFeatureNotSupportedException(op);
                };
        for (Table t : ALL) {
            if (args == null
                    || args.length < 3
                    || args[0] != null && !cat.equalsIgnoreCase(args[0].toString())
                    || !matches(t.name, (String) args[2])) continue;
            switch (op) {
                case "getTables" -> {
                    if (args[3] == null || Arrays.asList((String[]) args[3]).contains("TABLE"))
                        data.add(new Object[] {cat, null, t.name, "TABLE", "Redis"});
                }
                case "getColumns" -> {
                    int pos = 0;
                    for (String f : t.fields) {
                        pos++;
                        if (!matches(f, (String) args[3])) continue;
                        int n = t.keys().contains(f) ? 0 : 1;
                        int type = type(f);
                        data.add(
                                new Object[] {
                                    cat,
                                    null,
                                    t.name,
                                    f,
                                    type,
                                    JDBCType.valueOf(type).name(),
                                    type == Types.VARCHAR ? 1048576 : 19,
                                    null,
                                    0,
                                    10,
                                    n,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    pos,
                                    n == 0 ? "NO" : "YES",
                                    null,
                                    null,
                                    null,
                                    null,
                                    "NO",
                                    "NO"
                                });
                    }
                }
                case "getPrimaryKeys" -> {
                    short i = 0;
                    for (String f : t.keys())
                        data.add(new Object[] {cat, null, t.name, f, ++i, "pk_" + t.name});
                }
            }
        }
        return rows(cat, null, List.of(names.split(" ")), data);
    }

    static boolean matches(String value, String pattern) {
        if (pattern == null) return true;
        StringBuilder re = new StringBuilder("(?is)");
        for (int i = 0; i < pattern.length(); i++) {
            char c = pattern.charAt(i);
            if (c == '%') re.append(".*");
            else if (c == '_') re.append(".");
            else {
                if (c == '\\' && i + 1 < pattern.length()) c = pattern.charAt(++i);
                re.append(java.util.regex.Pattern.quote(String.valueOf(c)));
            }
        }
        return value.matches(re.toString());
    }
}
