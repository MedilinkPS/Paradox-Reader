using System;
using System.Collections.Generic;
using System.Data;
using System.IO;
using System.Linq;

namespace ParadoxReader.Sql
{
    /// <summary>
    /// Executes parsed <see cref="SqlStatement"/> trees against
    /// <see cref="ParadoxTableFile"/>s: SELECT (with INNER/LEFT JOINs,
    /// expressions, aggregates, GROUP BY, HAVING, DISTINCT and ORDER BY) plus
    /// single-table INSERT/UPDATE/DELETE.
    ///
    /// Table paths in FROM/INTO/UPDATE/DELETE FROM are resolved relative to
    /// an optional <see cref="BaseDirectory"/> (bare table names, e.g.
    /// "testtab" or "testtab.db") or used as-is when they already look like
    /// a full/relative path.
    /// </summary>
    internal sealed partial class ParadoxSqlExecutor : IDisposable
    {
        /// <summary>
        /// Base directory used to resolve bare table names (no directory
        /// separator) that aren't already a full path. May be null, in which
        /// case bare names are resolved relative to the current directory.
        /// </summary>
        public string BaseDirectory { get; set; }

        // Tables opened during this executor's lifetime, keyed by resolved
        // full path, so repeated statements against the same table within one
        // "connection" reuse the same open ParadoxTableFile (and its index
        // state) rather than re-opening on every statement.
        private readonly Dictionary<string, ParadoxTableFile> openTables =
            new Dictionary<string, ParadoxTableFile>(StringComparer.OrdinalIgnoreCase);

        public ParadoxSqlExecutor(string baseDirectory = null)
        {
            BaseDirectory = baseDirectory;
        }

        public void Dispose()
        {
            foreach (var t in openTables.Values)
                t.Dispose();
            openTables.Clear();
            tableCache.Clear();
        }

        /// <summary>
        /// Parses and executes a single SQL statement. For SELECT, returns an
        /// open <see cref="IDataReader"/> the caller must dispose/enumerate.
        /// For INSERT/UPDATE/DELETE, executes immediately and returns the
        /// number of affected rows via <paramref name="rowsAffected"/>,
        /// returning null.
        /// </summary>
        /// <param name="sql">SQL text, optionally containing "@name"/"?" parameter placeholders.</param>
        /// <param name="rowsAffected">Number of rows affected by INSERT/UPDATE/DELETE, or -1 for SELECT.</param>
        /// <param name="parameters">
        /// Bound parameter values keyed by name (case-insensitive, without a
        /// leading '@'/':'), or by synthetic "?N" keys for positional
        /// placeholders in declaration order. May be null if the statement has
        /// no placeholders.
        /// </param>
        public IDataReader Execute(string sql, out int rowsAffected, IDictionary<string, object> parameters = null)
        {
            var stmt = new SqlParser(sql).Parse();
            switch (stmt)
            {
                case SelectStatement select:
                    rowsAffected = -1;
                    return ExecuteSelect(select, parameters);

                case InsertStatement insert:
                    rowsAffected = ExecuteInsert(insert, parameters);
                    return null;

                case UpdateStatement update:
                    rowsAffected = ExecuteUpdate(update, parameters);
                    return null;

                case DeleteStatement delete:
                    rowsAffected = ExecuteDelete(delete, parameters);
                    return null;

                default:
                    throw new SqlExecutionException($"Unsupported statement type '{stmt.GetType().Name}'.");
            }
        }

        /// <summary>Convenience overload for INSERT/UPDATE/DELETE statements.</summary>
        public int ExecuteNonQuery(string sql, IDictionary<string, object> parameters = null)
        {
            Execute(sql, out int rowsAffected, parameters);
            return rowsAffected;
        }

        /// <summary>Convenience overload for SELECT statements.</summary>
        public IDataReader ExecuteReader(string sql, IDictionary<string, object> parameters = null) =>
            Execute(sql, out _, parameters);

        // ----------------------------------------------------------------
        // Table resolution
        // ----------------------------------------------------------------

        private ParadoxTableFile ResolveTable(TableRef tableRef)
        {
            string resolvedPath = ResolvePath(tableRef.Path);

            if (openTables.TryGetValue(resolvedPath, out var existing))
                return existing;

            var table = new ParadoxTableFile(resolvedPath);
            openTables[resolvedPath] = table;
            return table;
        }

        private string ResolvePath(string rawPath)
        {
            string path = rawPath;
            if (!path.EndsWith(".db", StringComparison.OrdinalIgnoreCase) &&
                !Path.HasExtension(path))
            {
                path += ".db";
            }

            if (!Path.IsPathRooted(path) && !path.Contains(Path.DirectorySeparatorChar) &&
                !path.Contains(Path.AltDirectorySeparatorChar) && BaseDirectory != null)
            {
                path = Path.Combine(BaseDirectory, path);
            }

            return Path.GetFullPath(path);
        }

        // ----------------------------------------------------------------
        // SELECT
        // ----------------------------------------------------------------

        private IDataReader ExecuteSelect(SelectStatement stmt, IDictionary<string, object> parameters)
        {
            if (!stmt.IsSimpleProjection)
                return ExecuteGeneralSelect(stmt, parameters);

            if (stmt.Joins == null || stmt.Joins.Count == 0)
                return ExecuteSingleTableSelect(stmt, parameters);

            return ExecuteJoinedSelect(stmt, parameters);
        }

        private IDataReader ExecuteSingleTableSelect(SelectStatement stmt, IDictionary<string, object> parameters)
        {
            var table = ResolveTable(stmt.Table);

            int[] columnIndices = stmt.IsSelectStar
                ? Enumerable.Range(0, table.FieldTypes.Length).ToArray()
                : stmt.Columns.Select(c => WhereTranslator.ResolveFieldIndex(table, c.ColumnName)).ToArray();

            IEnumerable<ParadoxRecord> rows = ExecuteWhereRead(table, stmt.Where, parameters);

            return new SqlDataReader(table, rows, columnIndices);
        }

        // ----------------------------------------------------------------
        // SELECT ... JOIN
        // ----------------------------------------------------------------

        /// <summary>
        /// Executes a multi-table SELECT with one or more INNER/LEFT JOINs.
        /// Joins are always evaluated left-to-right as nested-loop equality
        /// joins over each table's full contents (no index acceleration),
        /// which is sufficient for the small/medium tables this library
        /// targets; see remarks on WhereTranslator for why full-scan
        /// filtering is already the safe default for single-table WHERE.
        /// </summary>
        private IDataReader ExecuteJoinedSelect(SelectStatement stmt, IDictionary<string, object> parameters)
        {
            var tables = new List<ParadoxFile>();
            var aliasToTableIndex = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);
            var rows = BuildJoinedRows(stmt, parameters, tables, aliasToTableIndex);

            var tablesArray = tables.ToArray();
            List<(int tableIndex, int fieldIndex, string name)> projection = BuildJoinProjection(stmt, aliasToTableIndex, tablesArray);

            return new JoinedSqlDataReader(
                tablesArray,
                rows,
                projection.Select(p => p.tableIndex).ToArray(),
                projection.Select(p => p.fieldIndex).ToArray(),
                projection.Select(p => p.name).ToArray());
        }

        /// <summary>
        /// Builds the FROM/JOIN row set (one record per table, null for an
        /// unmatched LEFT JOIN side) and applies the WHERE clause.
        /// </summary>
        private IEnumerable<ParadoxRecord[]> BuildJoinedRows(SelectStatement stmt, IDictionary<string, object> parameters,
            List<ParadoxFile> tables, Dictionary<string, int> aliasToTableIndex)
        {
            // aliasToTableIndex maps each FROM/JOIN alias (or bare table path,
            // if unaliased) to its position in `tables`/`rows`.
            var baseTable = ResolveTable(stmt.Table);
            tables.Add(baseTable);
            RegisterAlias(aliasToTableIndex, stmt.Table, 0);

            // rows accumulates the joined result set as we process each JOIN
            // clause in order; each element is one row across all tables
            // processed so far, with null entries for the unmatched side of a
            // LEFT JOIN.
            IEnumerable<ParadoxRecord[]> rows = ScanTable(baseTable).Select(r => new[] { r });

            for (int j = 0; stmt.Joins != null && j < stmt.Joins.Count; j++)
            {
                var join = stmt.Joins[j];
                var joinTable = ResolveTable(join.Table);
                int joinTableIndex = tables.Count;
                tables.Add(joinTable);
                RegisterAlias(aliasToTableIndex, join.Table, joinTableIndex);

                var conditions = join.Conditions
                    .Select(c => ResolveJoinEquality(c, aliasToTableIndex, tables))
                    .ToList();

                var joinScan = ScanTable(joinTable);
                var allJoinRows = joinScan as List<ParadoxRecord> ?? joinScan.ToList(); // materialized once per JOIN clause (cached across statements when memory allows)
                rows = JoinRows(rows, allJoinRows, conditions, join.Type, joinTableIndex);
            }

            if (stmt.Where != null)
            {
                var predicate = JoinWhereTranslator.ToPredicate(stmt.Where, aliasToTableIndex, tables, parameters);
                rows = rows.Where(predicate);
            }

            return rows;
        }


        private static void RegisterAlias(Dictionary<string, int> aliasToTableIndex, TableRef tableRef, int tableIndex)
        {
            // Register both the explicit alias (if any) and the bare table
            // path/name, so unqualified single-table-style references and
            // "path.column" references (without an alias) keep working.
            if (!string.IsNullOrEmpty(tableRef.Alias))
                aliasToTableIndex[tableRef.Alias] = tableIndex;
            aliasToTableIndex[tableRef.Path] = tableIndex;
        }

        private static (int tableIndex, int fieldIndex) ResolveQualifiedColumn(SqlColumnRef col,
            Dictionary<string, int> aliasToTableIndex, List<ParadoxFile> tables)
        {
            if (col.TableAlias == null)
            {
                if (tables.Count != 1)
                    throw new SqlExecutionException($"Column '{col.ColumnName}' must be qualified with a table alias in a multi-table statement.");
                return (0, WhereTranslator.ResolveFieldIndex(tables[0], col.ColumnName));
            }

            if (!aliasToTableIndex.TryGetValue(col.TableAlias, out int tableIndex))
                throw new SqlExecutionException($"Unknown table alias '{col.TableAlias}'.");

            return (tableIndex, WhereTranslator.ResolveFieldIndex(tables[tableIndex], col.ColumnName));
        }

        private static ((int tableIndex, int fieldIndex) Left, (int tableIndex, int fieldIndex) Right) ResolveJoinEquality(
            JoinEquality eq, Dictionary<string, int> aliasToTableIndex, List<ParadoxFile> tables)
        {
            var left = ResolveQualifiedColumn(eq.Left, aliasToTableIndex, tables);
            var right = ResolveQualifiedColumn(eq.Right, aliasToTableIndex, tables);
            return (left, right);
        }

        /// <summary>
        /// Hash equality join: builds a hash table over the newly-joined
        /// table's ON-clause key fields once, then probes it for each
        /// accumulated left-hand row, yielding one combined row per match. For
        /// a LEFT JOIN, a left-hand row with no matches yields a single row
        /// with a null right-hand slot. NULL keys never match (SQL semantics).
        /// </summary>
        private static IEnumerable<ParadoxRecord[]> JoinRows(IEnumerable<ParadoxRecord[]> leftRows,
            List<ParadoxRecord> rightTableRows,
            List<((int tableIndex, int fieldIndex) Left, (int tableIndex, int fieldIndex) Right)> conditions,
            JoinType joinType, int joinTableIndex)
        {
            // Split each condition into (field on the joined table, field on an
            // already-accumulated table), regardless of ON clause ordering.
            var rightFields = new int[conditions.Count];
            var leftRefs = new (int tableIndex, int fieldIndex)[conditions.Count];
            for (int i = 0; i < conditions.Count; i++)
            {
                var cond = conditions[i];
                if (cond.Left.tableIndex == joinTableIndex && cond.Right.tableIndex != joinTableIndex)
                {
                    rightFields[i] = cond.Left.fieldIndex;
                    leftRefs[i] = cond.Right;
                }
                else if (cond.Right.tableIndex == joinTableIndex && cond.Left.tableIndex != joinTableIndex)
                {
                    rightFields[i] = cond.Right.fieldIndex;
                    leftRefs[i] = cond.Left;
                }
                else
                {
                    throw new SqlExecutionException("JOIN ON condition must compare the joined table with a previously listed table.");
                }
            }

            var hash = new Dictionary<SqlValueKey, List<ParadoxRecord>>();
            foreach (var rightRec in rightTableRows)
            {
                var keyValues = new object[rightFields.Length];
                bool hasNull = false;
                for (int i = 0; i < rightFields.Length; i++)
                {
                    keyValues[i] = rightRec.DataValues[rightFields[i]];
                    if (keyValues[i] == null) { hasNull = true; break; }
                }
                if (hasNull) continue;

                var key = SqlValueKey.ForJoin(keyValues);
                if (!hash.TryGetValue(key, out var bucket))
                {
                    bucket = new List<ParadoxRecord>(1);
                    hash[key] = bucket;
                }
                bucket.Add(rightRec);
            }

            foreach (var leftRow in leftRows)
            {
                List<ParadoxRecord> matches = null;
                var probe = new object[leftRefs.Length];
                bool hasNull = false;
                for (int i = 0; i < leftRefs.Length; i++)
                {
                    probe[i] = leftRow[leftRefs[i].tableIndex]?.DataValues[leftRefs[i].fieldIndex];
                    if (probe[i] == null) { hasNull = true; break; }
                }
                if (!hasNull)
                    hash.TryGetValue(SqlValueKey.ForJoin(probe), out matches);

                if (matches != null)
                {
                    foreach (var rightRec in matches)
                    {
                        var combined = new ParadoxRecord[joinTableIndex + 1];
                        Array.Copy(leftRow, combined, leftRow.Length);
                        combined[joinTableIndex] = rightRec;
                        yield return combined;
                    }
                }
                else if (joinType == JoinType.Left)
                {
                    var combined = new ParadoxRecord[joinTableIndex + 1];
                    Array.Copy(leftRow, combined, leftRow.Length);
                    combined[joinTableIndex] = null;
                    yield return combined;
                }
            }
        }

        private List<(int tableIndex, int fieldIndex, string name)> BuildJoinProjection(SelectStatement stmt,
            Dictionary<string, int> aliasToTableIndex, ParadoxFile[] tables)
        {
            var projection = new List<(int, int, string)>();

            if (stmt.IsSelectStar)
            {
                // Bare 'SELECT *' with a JOIN: project every table's every field, in FROM/JOIN order.
                for (int t = 0; t < tables.Length; t++)
                    for (int f = 0; f < tables[t].FieldTypes.Length; f++)
                        projection.Add((t, f, tables[t].FieldNames[f]));
                return projection;
            }

            foreach (var col in stmt.Columns)
            {
                if (col.IsStar)
                {
                    if (col.TableAlias == null)
                        throw new SqlExecutionException("'*' must be qualified with a table alias (e.g. 'A.*') in a multi-table statement.");
                    if (!aliasToTableIndex.TryGetValue(col.TableAlias, out int tableIndex))
                        throw new SqlExecutionException($"Unknown table alias '{col.TableAlias}'.");

                    var table = tables[tableIndex];
                    for (int f = 0; f < table.FieldTypes.Length; f++)
                        projection.Add((tableIndex, f, table.FieldNames[f]));
                }
                else
                {
                    var (tableIndex, fieldIndex) = ResolveQualifiedColumn(col, aliasToTableIndex, tables.ToList());
                    projection.Add((tableIndex, fieldIndex, tables[tableIndex].FieldNames[fieldIndex]));
                }
            }

            return projection;
        }

        /// <summary>
        /// Chooses between index-accelerated and full-scan enumeration for a
        /// read-only (SELECT) statement's WHERE clause. Falls back to a
        /// full-table scan whenever no eligible index is found.
        /// </summary>
        private IEnumerable<ParadoxRecord> ExecuteWhereRead(ParadoxTableFile table, WhereExpr where,
            IDictionary<string, object> parameters)
        {
            if (where == null)
                return table.Enumerate();

            if (!table.IndexOutOfDate)
            {
                var pkCondition = WhereTranslator.TryBuildPrimaryIndexCondition(where, table, parameters);
                if (pkCondition != null && table.PrimaryKeyIndex != null && !table.PrimaryKeyIndex.IsOutOfDate)
                    return table.PrimaryKeyIndex.Enumerate(pkCondition);

                // Secondary-index-accelerated SELECT is intentionally not used
                // here: SecondaryIndexFile.Enumerate has known reliability gaps
                // (see SecondaryIndexFile remarks on pxLevelCount/block-range
                // leaf detection) that can silently under-return matching rows.
                // Full-table-scan filtering below is always correct even though
                // it's O(n), so it's the safe default until that read path is
                // hardened separately.
            }

            var predicate = WhereTranslator.ToPredicate(where, table, parameters);
            return table.Enumerate(predicate);
        }

        // ----------------------------------------------------------------
        // INSERT
        // ----------------------------------------------------------------

        private int ExecuteInsert(InsertStatement stmt, IDictionary<string, object> parameters)
        {
            var table = ResolveTable(stmt.Table);
            var fieldTypes = table.FieldTypes;
            var fieldValues = new object[fieldTypes.Length];

            List<int> targetIndices;
            if (stmt.Columns != null)
            {
                targetIndices = stmt.Columns.Select(c => WhereTranslator.ResolveFieldIndex(table, c)).ToList();
                if (targetIndices.Count != stmt.Values.Count)
                    throw new SqlExecutionException("Column list and VALUES list have different lengths.");
            }
            else
            {
                targetIndices = Enumerable.Range(0, fieldTypes.Length).ToList();
                if (targetIndices.Count != stmt.Values.Count)
                    throw new SqlExecutionException(
                        $"VALUES list has {stmt.Values.Count} value(s) but table has {fieldTypes.Length} field(s); " +
                        "specify an explicit column list to insert a subset of fields.");
            }

            for (int i = 0; i < targetIndices.Count; i++)
            {
                int fieldIndex = targetIndices[i];
                fieldValues[fieldIndex] = SqlValueCoercion.Coerce(stmt.Values[i], fieldTypes[fieldIndex], parameters);
            }

            // AutoInc fields are always assigned by AppendRecord itself, matching
            // BDE's own behavior of silently ignoring any user-supplied AUTOINC value
            // (see BuildInsertSql remarks in ParadoxTest/MiscTests.cs).
            table.AppendRecord(fieldValues);
            tableCache.Invalidate(table.FilePath);
            return 1;
        }

        // ----------------------------------------------------------------
        // UPDATE
        // ----------------------------------------------------------------

        private int ExecuteUpdate(UpdateStatement stmt, IDictionary<string, object> parameters)
        {
            var table = ResolveTable(stmt.Table);

            // Writes must never use a stale index for matching (ThrowIfOutOfDate
            // inside IndexManager/PrimaryIndexFile/SecondaryIndexFile guards actual
            // index writes performed as part of UpdateRecord, but the matching scan
            // here should also avoid index reads before that write is attempted).
            var predicate = WhereTranslator.ToPredicate(stmt.Where, table, parameters);
            var matches = table.Enumerate(predicate).ToList(); // materialize before mutating

            int count = 0;
            foreach (var rec in matches)
            {
                var newValues = rec.CloneDataValues();
                foreach (var assignment in stmt.Assignments)
                {
                    int fieldIndex = WhereTranslator.ResolveFieldIndex(table, assignment.ColumnName);
                    var existing = newValues[fieldIndex];
                    newValues[fieldIndex] = SqlValueCoercion.Coerce(assignment.Value, table.FieldTypes[fieldIndex], parameters, existing);
                }
                table.UpdateRecord(rec, newValues);
                count++;
            }
            tableCache.Invalidate(table.FilePath);
            return count;
        }

        // ----------------------------------------------------------------
        // DELETE
        // ----------------------------------------------------------------

        private int ExecuteDelete(DeleteStatement stmt, IDictionary<string, object> parameters)
        {
            var table = ResolveTable(stmt.Table);

            var predicate = WhereTranslator.ToPredicate(stmt.Where, table, parameters);
            var matches = table.Enumerate(predicate).ToList(); // materialize before mutating

            // Delete from the end backwards: ParadoxTableFile.DeleteRecord shifts
            // subsequent records within the same block down by one slot, which
            // would invalidate later (already-collected) RecordIndex values within
            // the same block if we deleted front-to-back instead.
            var ordered = matches
                .OrderByDescending(r => r.BlockNumber)
                .ThenByDescending(r => r.RecordIndex)
                .ToList();

            int count = 0;
            foreach (var rec in ordered)
            {
                table.DeleteRecord(rec);
                count++;
            }
            tableCache.Invalidate(table.FilePath);
            return count;
        }
    }
}
